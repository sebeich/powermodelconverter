"""Branch flows and admittance matrix from the active OpenDSS circuit.

Call right after ``Solution.Solve()`` on the circuit the route compares.

Flows: ``CktElement.Powers`` of every enabled power-delivery element with two or
more connected terminals (lines, transformers, series reactors). OpenDSS
reports kW/kvar flowing *into* the element at each terminal conductor, the
same convention as the hub. Shunt capacitors and shunt reactors (second
terminal grounded) are not branches; they are part of Y.

Y-bus: the sum of the YPrim matrices of all power-delivery elements, i.e.
``Circuit.SystemY`` minus the YPrim of the power-conversion elements (loads,
generators, PV, storage) and of the voltage source. Loads and generators are
not part of the hub's Y, and the source is the hub's ideal slack. Checked
equal to ``SystemY`` minus PC YPrims on the native test circuits.

Units: OpenDSS works in Siemens. With the per-phase hub base S_base/3 and the
phase-to-neutral base voltage of each bus,

    y_pu[i, j] = Y_S[i, j] * V_LN,i[kV] * V_LN,j[kV] / (S_base[MVA] / 3).

Phase frame: nodes ``bus.a/b/c``; neutral and other nodes (4, 5, ...) are kept
under their own name, so the comparison Kron-eliminates them. Ground (node 0)
is the reference and has no row.

Balanced frame: the phase-frame matrix is reduced to the buses that carry all
three phases and transformed per bus pair to sequence components,
Y_012 = A^-1 Y_abc A; the positive-sequence entry is compared with the hub's
balanced matrix (same per-unit base, see :mod:`powermodelconverter.checks.state`).
Flows are summed over the conductors of a terminal.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any

import numpy as np
import scipy.sparse as sp

from powermodelconverter.checks.admittance import KronReductionError, kron_reduce
from powermodelconverter.checks.state import (
    BranchFlowSet,
    BranchTerminalFlow,
    NamedAdmittance,
    ToolState,
    normalize_name,
)

_A = np.array([[1, 1, 1], [1, np.exp(-2j * np.pi / 3), np.exp(2j * np.pi / 3)],
               [1, np.exp(2j * np.pi / 3), np.exp(-2j * np.pi / 3)]], dtype=np.complex128)
_A_INV = np.linalg.inv(_A)
_PHASE = {1: "a", 2: "b", 3: "c"}
_ELEMENT_TYPES = {"line": "line", "transformer": "transformer", "reactor": "reactor",
                  "capacitor": "capacitor", "autotrans": "transformer"}


def _complex(values: Any) -> np.ndarray:
    array = np.asarray(values)
    if np.iscomplexobj(array):
        return array.astype(np.complex128)
    return array[0::2].astype(float) + 1j * array[1::2].astype(float)


def _node_key(bus: str, node: int) -> str:
    return f"{bus}.{_PHASE[node]}" if node in _PHASE else f"{bus}.n{node}"


def _element_terminals(dss: Any) -> list[tuple[str, list[int]]]:
    """(bus, node per conductor) for each terminal of the active element."""
    n_cond = int(dss.CktElement.NumConductors())
    node_order = list(dss.CktElement.NodeOrder())
    buses = [normalize_name(b.split(".")[0]) for b in dss.CktElement.BusNames()]
    return [(buses[t], [int(n) for n in node_order[t * n_cond:(t + 1) * n_cond]])
            for t in range(int(dss.CktElement.NumTerminals()))]


def _pd_elements(dss: Any):
    """Yield (class, name) of each enabled power-delivery element, active in turn."""
    if not dss.PDElements.First():
        return
    while True:
        full = dss.PDElements.Name()
        dss.Circuit.SetActiveElement(full)
        if dss.CktElement.Enabled():
            cls, _, name = full.partition(".")
            yield cls.lower(), normalize_name(name)
        if not dss.PDElements.Next():
            break


def _bus_kv_ln(dss: Any) -> dict[str, float]:
    bases: dict[str, float] = {}
    for bus in dss.Circuit.AllBusNames():
        dss.Circuit.SetActiveBus(bus)
        bases[normalize_name(bus)] = float(dss.Bus.kVBase())
    return bases


def opendss_state(
    dss: Any,
    *,
    frame: str,
    hub_base_mva: float,
    kv_ln_base: dict[str, float] | None = None,
) -> ToolState:
    """Extract branch flows and Y-bus from the active, solved OpenDSS circuit.

    frame: "phase" (unbalanced routes) or "balanced" (positive sequence).
    kv_ln_base: phase-to-neutral base voltage per (normalised) bus name; the
    hub's ``vn_kv / sqrt(3)`` when the hub side defines it, otherwise OpenDSS's
    own ``Bus.kVBase``.
    """
    if frame not in ("phase", "balanced"):
        raise ValueError(f"frame must be 'phase' or 'balanced', got {frame!r}")
    state = ToolState(source="opendss")
    bases = _bus_kv_ln(dss)
    if kv_ln_base:
        bases.update({normalize_name(k): float(v) for k, v in kv_ln_base.items()})

    flows: list[BranchTerminalFlow] = []
    neutral_power = 0.0
    nodes: dict[str, int] = {}
    rows: list[int] = []
    cols: list[int] = []
    values: list[complex] = []
    transformer_buses: set[str] = set()
    for cls, name in _pd_elements(dss):
        terminals = _element_terminals(dss)
        if _ELEMENT_TYPES.get(cls) == "transformer":
            transformer_buses.update(bus for bus, _ in terminals)
        keys = [None if node == 0 else _node_key(bus, node) for bus, conductors in terminals for node in conductors]
        yprim = _complex(dss.CktElement.YPrim())
        size = int(round(np.sqrt(yprim.size)))
        yprim = yprim.reshape(size, size)
        for a, key_a in enumerate(keys):
            if key_a is None:
                continue
            ia = nodes.setdefault(key_a, len(nodes))
            for b, key_b in enumerate(keys):
                if key_b is None or yprim[a, b] == 0:
                    continue
                rows.append(ia)
                cols.append(nodes.setdefault(key_b, len(nodes)))
                values.append(yprim[a, b])

        connected = [(bus, conductors) for bus, conductors in terminals if any(n != 0 for n in conductors)]
        if len(connected) < 2:
            continue  # shunt element (capacitor/reactor to ground): in Y, not a branch
        powers = _complex(dss.CktElement.Powers()) / 1000.0  # kW + j kvar -> MVA
        n_cond = int(dss.CktElement.NumConductors())
        element_type = _ELEMENT_TYPES.get(cls, cls)
        buses = tuple(bus for bus, _ in terminals)
        for t, (bus, conductors) in enumerate(terminals):
            terminal_powers = powers[t * n_cond:(t + 1) * n_cond]
            if frame == "balanced":
                flows.append(BranchTerminalFlow(element_type, name, buses, bus, complex(terminal_powers.sum())))
                continue
            for node, s in zip(conductors, terminal_powers):
                if node in _PHASE:
                    flows.append(BranchTerminalFlow(element_type, name, buses, bus, complex(s), phase=_PHASE[node]))
                elif node != 0:
                    neutral_power += abs(s)
    notes = []
    if neutral_power > 0:
        notes.append(f"power on neutral/auxiliary conductors not compared: sum |S| = {neutral_power:.3e} MVA")
    state.branch_flows = BranchFlowSet(flows=flows, frame=frame, source="opendss", notes=notes)

    if not nodes:
        state.na_reasons["admittance"] = "OpenDSS circuit has no power-delivery element"
        return state
    names = list(nodes)
    y_si = sp.csc_matrix((np.asarray(values), (rows, cols)), shape=(len(names), len(names)))
    kv = np.array([bases.get(key.rsplit(".", 1)[0], 0.0) for key in names])
    missing = sorted({key.rsplit(".", 1)[0] for key, v in zip(names, kv) if not v > 0})
    if missing:
        state.na_reasons["admittance"] = f"OpenDSS: no base voltage for buses {missing[:5]} (set voltagebases)"
        return state
    scale = sp.diags(kv)
    y_pu = (scale @ y_si @ scale) / (float(hub_base_mva) / 3.0)
    note = (f"sum of PD-element YPrim (SystemY without loads, generators and Vsource), "
            f"S -> pu with V_LN base and S_base/3 = {hub_base_mva / 3.0:.6g} MVA")
    if frame == "phase":
        state.admittance = NamedAdmittance(matrix=sp.csc_matrix(y_pu), nodes=names, frame="phase",
                                           source="opendss", transformer_model="native", notes=[note],
                                           transformer_buses=frozenset(transformer_buses))
        return state

    per_bus: dict[str, set[str]] = defaultdict(set)
    for key in names:
        bus, _, phase = key.rpartition(".")
        per_bus[bus].add(phase)
    three_phase = [bus for bus in dict.fromkeys(key.rpartition(".")[0] for key in names)
                   if {"a", "b", "c"} <= per_bus[bus]]
    if not three_phase:
        state.na_reasons["admittance"] = "OpenDSS: no three-phase bus for a positive-sequence matrix"
        return state
    keep = [f"{bus}.{p}" for bus in three_phase for p in "abc"]
    try:
        y_abc = kron_reduce(y_pu, names, keep)
    except KronReductionError as exc:
        state.na_reasons["admittance"] = f"OpenDSS: eliminating non-phase nodes failed: {exc}"
        return state
    n = len(three_phase)
    transform = np.kron(np.eye(n), _A)
    inverse = np.kron(np.eye(n), _A_INV)
    y_012 = inverse @ y_abc @ transform
    positive = y_012[1::3, 1::3]
    coupling = np.abs(y_012).copy()
    coupling[1::3, 1::3] = 0.0
    coupling[0::3, 0::3] = 0.0
    coupling[2::3, 2::3] = 0.0
    state.admittance = NamedAdmittance(
        matrix=sp.csc_matrix(positive), nodes=three_phase, frame="balanced", source="opendss",
        transformer_model="native",
        notes=[note, "positive-sequence entries of A^-1 Y_abc A after eliminating non-phase nodes",
               f"max |inter-sequence coupling| = {coupling.max():.3e} pu (ignored in the balanced frame)"],
    )
    return state


__all__ = ["opendss_state"]
