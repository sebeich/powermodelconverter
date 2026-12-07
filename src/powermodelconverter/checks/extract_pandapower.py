"""Branch flows and admittance matrices from pandapower (the hub).

Balanced
    flows: res_line, res_trafo, res_trafo3w, res_impedance (pandapower already
    reports power *into* the element at each terminal).
    Y-bus: ``to_ppc`` on a copy of the net, then pandapower's ``makeYbus``; the
    transformer model ("t" or "pi") is a parameter so the hub side can be built
    with the model the target route uses. The external grid is
    a voltage source in the ppc and contributes nothing to Y; loads and static
    generators are not in Y; shunts and wards' constant-impedance parts are.

Unbalanced (runpp_3ph)
    flows: res_line_3ph, res_trafo_3ph per phase.
    Y-bus: the sequence matrices pandapower solved with (``net._ppc0/1/2``),
    with the external-grid source impedance removed, transformed to the phase
    frame per bus pair: Y_abc = A diag(Y0, Y1, Y2) A^-1.
"""

from __future__ import annotations

import copy
import math
from typing import Any

import numpy as np
import pandas as pd
import scipy.sparse as sp

from powermodelconverter.checks.state import BranchFlowSet, BranchTerminalFlow, NamedAdmittance, node_name

_A = np.array([[1, 1, 1], [1, np.exp(-2j * np.pi / 3), np.exp(2j * np.pi / 3)],
               [1, np.exp(2j * np.pi / 3), np.exp(-2j * np.pi / 3)]], dtype=np.complex128)
_A_INV = np.linalg.inv(_A)
PHASES = ("a", "b", "c")


def bus_name(net: Any, bus_idx: int) -> str:
    """Same key the dV check uses (engine._bus_key), normalised."""
    value = net.bus.loc[bus_idx, "name"] if "name" in net.bus.columns else None
    if value is None or (isinstance(value, float) and math.isnan(value)) or not str(value).strip():
        return f"bus{bus_idx}"
    return str(value).strip().lower()


def _element_name(row: pd.Series, table: str, idx: Any) -> str:
    value = row.get("name")
    if value is None or (isinstance(value, float) and math.isnan(value)) or not str(value).strip():
        return f"{table}_{idx}"
    return str(value)


def _finite(*values: float) -> bool:
    return all(isinstance(v, (int, float, np.floating)) and math.isfinite(float(v)) for v in values)


def _terminals(net: Any, table: str, result_table: str, specs: list[tuple[str, str, str]]):
    """Yield (name, buses, terminal_bus, s) for each in-service element of a table.

    specs: (bus column, p column, q column) per terminal.
    """
    frame = getattr(net, table, None)
    results = getattr(net, result_table, None)
    if frame is None or results is None or frame.empty or results.empty:
        return
    for idx, row in frame.iterrows():
        if "in_service" in row and not bool(row["in_service"]):
            continue
        if idx not in results.index:
            continue
        res = results.loc[idx]
        buses = tuple(bus_name(net, int(row[bus_col])) for bus_col, _, _ in specs)
        name = _element_name(row, table, idx)
        for bus_col, p_col, q_col in specs:
            p, q = res[p_col], res[q_col]
            if not _finite(p, q):
                continue
            yield name, buses, bus_name(net, int(row[bus_col])), complex(float(p), float(q))


BALANCED_SPECS = {
    "line": ("res_line", [("from_bus", "p_from_mw", "q_from_mvar"), ("to_bus", "p_to_mw", "q_to_mvar")]),
    "trafo": ("res_trafo", [("hv_bus", "p_hv_mw", "q_hv_mvar"), ("lv_bus", "p_lv_mw", "q_lv_mvar")]),
    "trafo3w": ("res_trafo3w", [("hv_bus", "p_hv_mw", "q_hv_mvar"), ("mv_bus", "p_mv_mw", "q_mv_mvar"),
                                ("lv_bus", "p_lv_mw", "q_lv_mvar")]),
    "impedance": ("res_impedance", [("from_bus", "p_from_mw", "q_from_mvar"), ("to_bus", "p_to_mw", "q_to_mvar")]),
}


def branch_flows_balanced(net: Any) -> BranchFlowSet:
    flows: list[BranchTerminalFlow] = []
    for table, (result_table, specs) in BALANCED_SPECS.items():
        element_type = "transformer" if table.startswith("trafo") else table
        for name, buses, terminal, s in _terminals(net, table, result_table, specs):
            flows.append(BranchTerminalFlow(element_type, name, buses, terminal, s))
    return BranchFlowSet(flows=flows, frame="balanced", source="pandapower")


def branch_flows_3ph(net: Any) -> BranchFlowSet:
    flows: list[BranchTerminalFlow] = []
    for phase in PHASES:
        line_specs = [("from_bus", f"p_{phase}_from_mw", f"q_{phase}_from_mvar"),
                      ("to_bus", f"p_{phase}_to_mw", f"q_{phase}_to_mvar")]
        trafo_specs = [("hv_bus", f"p_{phase}_hv_mw", f"q_{phase}_hv_mvar"),
                       ("lv_bus", f"p_{phase}_lv_mw", f"q_{phase}_lv_mvar")]
        for table, result_table, specs, element_type in (
            ("line", "res_line_3ph", line_specs, "line"),
            ("trafo", "res_trafo_3ph", trafo_specs, "transformer"),
        ):
            for name, buses, terminal, s in _terminals(net, table, result_table, specs):
                flows.append(BranchTerminalFlow(element_type, name, buses, terminal, s, phase=phase))
    notes = ["neutral conductor excluded (covered by the voltage check)"]
    return BranchFlowSet(flows=flows, frame="phase", source="pandapower", notes=notes)


def _ppc_node_names(net: Any, n_ppc: int, lookup: np.ndarray) -> list[str]:
    names: list[list[str]] = [[] for _ in range(n_ppc)]
    for bus_idx in net.bus.index:
        position = int(bus_idx)
        if position >= len(lookup):
            continue
        ppc_idx = int(lookup[position])
        if 0 <= ppc_idx < n_ppc:
            names[ppc_idx].append(bus_name(net, int(bus_idx)))
    # Buses fused by closed bus-bus switches share one ppc node; auxiliary ppc
    # nodes (3W star points, xward internals) have no pandapower bus.
    return ["|".join(sorted(group)) if group else f"__pp_aux_{i}" for i, group in enumerate(names)]


def build_ppc(net: Any, *, trafo_model: str = "t") -> tuple[Any, dict[str, Any]]:
    """The full ppc pandapower would solve, without solving it.

    ``to_ppc`` is not used: it returns the reduced internal case and deletes the
    extended branch columns (asymmetric impedances, BR_G) that makeYbus needs.
    """
    from pandapower.auxiliary import _add_ppc_options
    from pandapower.pd2ppc import _pd2ppc

    work = copy.deepcopy(net)
    work["_options"] = {}
    _add_ppc_options(work, calculate_voltage_angles=True, trafo_model=trafo_model,
                     check_connectivity=True, mode="pf", switch_rx_ratio=2, init_vm_pu="flat",
                     init_va_degree="flat", enforce_q_lims=False, enforce_p_lims=False,
                     recycle=None, voltage_depend_loads=False)
    ppc, _ = _pd2ppc(work)
    return work, ppc


MAGNETISING_AT_LV = "pi_magnetising_lv"


def _move_magnetising_to_lv(work: Any, ppc: dict[str, Any], ybus: Any) -> Any:
    """pi model with each transformer's magnetising admittance moved entirely to the LV terminal.

    pandapower's pi model puts half of y_m at each end (the HV half divided by
    |tap|^2, the HV bus being the branch's from bus). OpenDSS connects the whole
    magnetising admittance at winding 2 (the LV terminal of the written
    transformers), measured on its YPrim.
    """
    from pandapower.pypower.idx_brch import BR_B, BR_G, BR_STATUS, F_BUS, SHIFT, T_BUS, TAP

    rows = work._pd2ppc_lookups.get("branch", {}).get("trafo")
    if rows is None:
        return ybus
    ybus = sp.lil_matrix(ybus)
    branch = ppc["branch"]
    for k in range(int(rows[0]), int(rows[1])):
        if branch[k, BR_STATUS].real == 0:
            continue
        half = (branch[k, BR_G].real + 1j * branch[k, BR_B].real) / 2.0
        tap = branch[k, TAP].real or 1.0
        tap_c = tap * np.exp(1j * np.deg2rad(branch[k, SHIFT].real))
        f, t = int(branch[k, F_BUS].real), int(branch[k, T_BUS].real)
        ybus[f, f] -= half / abs(tap_c) ** 2
        ybus[t, t] += half
    return sp.csc_matrix(ybus)


def admittance_balanced(net: Any, *, trafo_model: str = "t") -> NamedAdmittance:
    """Hub Y-bus with the transformer model of the target: "t", "pi", or
    ``MAGNETISING_AT_LV`` (pi with the magnetising branch at the LV terminal, OpenDSS)."""
    from pandapower.pypower.idx_bus import BUS_TYPE, NONE
    from pandapower.pypower.makeYbus import makeYbus

    model = "pi" if trafo_model == MAGNETISING_AT_LV else trafo_model
    work, ppc = build_ppc(net, trafo_model=model)
    lookup = np.asarray(work._pd2ppc_lookups["bus"])
    ybus, _, _ = makeYbus(ppc["baseMVA"], ppc["bus"], ppc["branch"])
    if trafo_model == MAGNETISING_AT_LV:
        ybus = _move_magnetising_to_lv(work, ppc, ybus)
    nodes = _ppc_node_names(work, ppc["bus"].shape[0], lookup)
    active = ppc["bus"][:, BUS_TYPE] != NONE
    keep = np.flatnonzero(active)
    matrix = sp.csc_matrix(ybus)[keep][:, keep]
    return NamedAdmittance(
        matrix=matrix,
        nodes=[nodes[i] for i in keep],
        frame="balanced",
        source="pandapower",
        transformer_model=trafo_model,
        notes=[f"pandapower to_ppc/makeYbus, trafo_model={trafo_model}, base {ppc['baseMVA']} MVA"],
    )


def _external_grid_admittance(net: Any, base_mva: float) -> tuple[np.ndarray, np.ndarray]:
    """The source admittance pandapower adds in pf_3ph mode (build_bus._add_ext_grid_sc_impedance)."""
    eg = net.ext_grid[net.ext_grid.in_service.astype(bool)]
    s_sc = eg["s_sc_max_mva"].to_numpy(dtype=float) / base_mva
    rx = eg["rx_max"].to_numpy(dtype=float)
    z = 1.1 / (s_sc / 3.0)
    x = z / np.sqrt(rx**2 + 1.0)
    r = rx * x
    return eg.bus.to_numpy(dtype=int), 1.0 / (r + 1j * x)


def admittance_3ph(net: Any) -> NamedAdmittance:
    """Phase-frame Y of a net solved with runpp_3ph."""
    from pandapower.pypower.idx_bus import BS, BUS_TYPE, GS, NONE
    from pandapower.pypower.makeYbus import makeYbus

    for key in ("_ppc0", "_ppc1", "_ppc2"):
        if key not in net or net[key] is None:
            raise ValueError("admittance_3ph needs a net solved with runpp_3ph")
    lookup = np.asarray(net._pd2ppc_lookups["bus"])
    ppc1 = net["_ppc1"]
    base_mva = float(ppc1["baseMVA"])
    eg_buses, _ = _external_grid_admittance(net, base_mva)
    eg_ppc = lookup[eg_buses]
    sequence: list[sp.csc_matrix] = []
    for key in ("_ppc0", "_ppc1", "_ppc2"):
        ppc = net[key]
        bus = ppc["bus"].copy()
        if key != "_ppc1":
            # In pf_3ph mode pandapower overwrites GS/BS at the external-grid bus
            # with the source admittance in the zero and negative sequence. The
            # source is excluded from Y (it is the ideal slack): restore the shunt the
            # positive sequence carries at that bus.
            bus[eg_ppc, GS] = ppc1["bus"][eg_ppc, GS]
            bus[eg_ppc, BS] = ppc1["bus"][eg_ppc, BS]
        y, _, _ = makeYbus(ppc["baseMVA"], bus, ppc["branch"])
        sequence.append(sp.csc_matrix(y))
    n = sequence[0].shape[0]
    big = sp.csc_matrix((3 * n, 3 * n), dtype=np.complex128)
    for s in range(3):
        unit = sp.csc_matrix(([1.0], ([s], [s])), shape=(3, 3))
        big = big + sp.kron(sequence[s], unit, format="csc")
    transform = sp.kron(sp.identity(n, format="csc"), sp.csc_matrix(_A), format="csc")
    inverse = sp.kron(sp.identity(n, format="csc"), sp.csc_matrix(_A_INV), format="csc")
    # runpp_3ph works per phase with S_base = sn_mva per phase and V_LN, i.e.
    # Z_base = V_LL^2 / (3 sn_mva). The hub phase frame uses S_base/3 per phase,
    # Z_base = V_LL^2 / sn_mva (the balanced impedance base), hence the factor 3.
    y_abc = (3.0 * (transform @ big @ inverse)).tocsc()
    y_abc.data[np.abs(y_abc.data) < 1e-14 * max(np.abs(y_abc.data).max(initial=0.0), 1.0)] = 0.0
    y_abc.eliminate_zeros()

    bus_nodes = _ppc_node_names(net, n, lookup)
    active = ppc1["bus"][:, BUS_TYPE] != NONE
    keep_bus = np.flatnonzero(active)
    keep = np.array([3 * i + k for i in keep_bus for k in range(3)], dtype=int)
    nodes = [node_name(bus_nodes[i], PHASES[k]) for i in keep_bus for k in range(3)]
    return NamedAdmittance(
        matrix=y_abc[keep][:, keep],
        nodes=nodes,
        frame="phase",
        source="pandapower",
        transformer_model="t",
        notes=["pandapower runpp_3ph sequence Ybus -> phase frame; external-grid source impedance removed"],
        transformer_buses=transformer_buses(net),
    )


def transformer_buses(net: Any) -> frozenset[str]:
    """Names of the buses at a terminal of an in-service two- or three-winding transformer."""
    names: set[str] = set()
    for table, columns in (("trafo", ("hv_bus", "lv_bus")), ("trafo3w", ("hv_bus", "mv_bus", "lv_bus"))):
        frame = net[table] if table in net else None
        if frame is None or frame.empty:
            continue
        for _, row in frame[frame.in_service.astype(bool)].iterrows():
            names.update(bus_name(net, int(row[column])) for column in columns)
    return frozenset(names)


__all__ = [
    "admittance_3ph",
    "MAGNETISING_AT_LV",
    "transformer_buses",
    "admittance_balanced",
    "branch_flows_3ph",
    "branch_flows_balanced",
    "bus_name",
]
