"""Solve a mutant and compare it with the unmutated reference of its case.

Raw metrics only; detection against tolerances is derived later (evaluate.py),
so one run serves every check set and route-class tolerance.

Classification, independent of the checks:
- equivalent: the full hub admittance matrix (auxiliary nodes included, not
  reduced) equals the reference within 1e-12 relative, every injection
  setpoint, bus type and voltage setpoint is equal, and every in-service
  branch keeps its parameters (lines compared orientation-free). The last
  condition separates parallel branches, which the bus matrix cannot: swapping
  the parameters of two parallel lines leaves Y unchanged but not the flows;
- operationally relevant: at any lambda in {0.25, 1, 1.25} some branch
  loading differs by more than 1 percentage point or some bus voltage by more
  than 1e-3 p.u.
"""

from __future__ import annotations

import copy
import math
import time
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from powermodelconverter.checks.admittance import KronReductionError, compare_admittance
from powermodelconverter.checks.branch_flow import compare_branch_flows
from powermodelconverter.checks.multi_op import scale_net
from powermodelconverter.checks.routes import hub_state

LAMBDAS = (0.25, 1.25)
EQUIVALENCE_REL = 1e-12
RELEVANT_LOADING_PCT = 1.0
RELEVANT_VOLTAGE_PU = 1e-3


def solve(net: Any, unbalanced: bool) -> bool:
    import pandapower as pp

    try:
        if unbalanced:
            pp.runpp_3ph(net, numba=False)
        else:
            pp.runpp(net, numba=False)
    except Exception:  # noqa: BLE001 - non-convergence and invalid data are both "no solution"
        return False
    return bool(getattr(net, "converged", False))


def bus_voltages(net: Any, unbalanced: bool) -> dict[str, complex]:
    from powermodelconverter.checks.extract_pandapower import bus_name

    out: dict[str, complex] = {}
    if unbalanced:
        for idx, row in net.res_bus_3ph.iterrows():
            for phase in "abc":
                vm, va = float(row[f"vm_{phase}_pu"]), math.radians(float(row[f"va_{phase}_degree"]))
                out[f"{bus_name(net, int(idx))}.{phase}"] = complex(vm * math.cos(va), vm * math.sin(va))
    else:
        for idx, row in net.res_bus.iterrows():
            vm, va = float(row.vm_pu), math.radians(float(row.va_degree))
            out[bus_name(net, int(idx))] = complex(vm * math.cos(va), vm * math.sin(va))
    return out


def slack_power(net: Any, unbalanced: bool) -> complex:
    if unbalanced:
        frame = net.res_ext_grid_3ph
        return complex(float(sum(frame[f"p_{p}_mw"].sum() for p in "abc")),
                       float(sum(frame[f"q_{p}_mvar"].sum() for p in "abc")))
    p = float(net.res_ext_grid.p_mw.sum())
    q = float(net.res_ext_grid.q_mvar.sum())
    if len(net.gen) and "slack" in net.gen.columns:
        mask = net.gen.slack.fillna(False).astype(bool) & net.gen.in_service.astype(bool)
        p += float(net.res_gen.p_mw[mask].sum())
        q += float(net.res_gen.q_mvar[mask].sum())
    return complex(p, q)


def loadings(net: Any, unbalanced: bool) -> dict[str, float]:
    out: dict[str, float] = {}
    for table in ("line", "trafo", "trafo3w"):
        res = getattr(net, f"res_{table}_3ph" if unbalanced else f"res_{table}", None)
        if res is None or res.empty:
            continue
        column = "loading_percent"
        if column not in res.columns:
            continue
        for idx, value in res[column].items():
            if value is not None and not (isinstance(value, float) and math.isnan(value)):
                out[f"{table}:{idx}"] = float(value)
    return out


@dataclass(slots=True)
class OperatingPoint:
    converged: bool
    voltages: dict[str, complex] = field(default_factory=dict)
    slack: complex = 0j
    loadings: dict[str, float] = field(default_factory=dict)
    state: Any = None  # ToolState (flows, Y) for lambda = 1 only, flows for the others


def operating_point(net: Any, unbalanced: bool, *, with_admittance: bool) -> OperatingPoint:
    work = copy.deepcopy(net)
    if not solve(work, unbalanced):
        return OperatingPoint(False)
    state = hub_state(work, frame="phase" if unbalanced else "balanced")
    if not with_admittance:
        state.admittance = None
    return OperatingPoint(True, bus_voltages(work, unbalanced), slack_power(work, unbalanced),
                          loadings(work, unbalanced), state)


@dataclass(slots=True)
class Reference:
    case_id: str
    net: Any
    unbalanced: bool
    points: dict[float, OperatingPoint]
    full_admittance: Any  # the unreduced hub Y at lambda = 1 (auxiliary nodes included)
    signature: dict[str, Any]
    branches: dict[str, Any]


def _canonical(value: Any) -> Any:
    """Hashable, NaN-free form of a setpoint (NaN never equals itself)."""
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, (int, float, np.integer, np.floating)):
        number = float(value)
        return None if math.isnan(number) else round(number, 12)
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return None
    try:
        import pandas as pd

        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return value


def injection_signature(net: Any) -> dict[str, Any]:
    """Setpoints that, with Y, fix the operating point: injections, bus types, voltage setpoints."""
    signature: dict[str, Any] = {}
    for table, columns in (("load", ("bus", "p_mw", "q_mvar", "const_z_p_percent", "const_i_p_percent")),
                           ("asymmetric_load", ("bus", "p_a_mw", "q_a_mvar", "p_b_mw", "q_b_mvar", "p_c_mw", "q_c_mvar")),
                           ("sgen", ("bus", "p_mw", "q_mvar")),
                           ("asymmetric_sgen", ("bus", "p_a_mw", "q_a_mvar", "p_b_mw", "q_b_mvar", "p_c_mw", "q_c_mvar")),
                           ("gen", ("bus", "p_mw", "vm_pu", "slack", "max_q_mvar", "min_q_mvar")),
                           ("ext_grid", ("bus", "vm_pu", "va_degree")),
                           ("storage", ("bus", "p_mw", "q_mvar")),
                           ("ward", ("bus", "ps_mw", "qs_mvar")), ("xward", ("bus", "ps_mw", "qs_mvar", "vm_pu"))):
        frame = getattr(net, table, None)
        if frame is None or frame.empty:
            continue
        live = frame[frame.in_service.astype(bool)] if "in_service" in frame.columns else frame
        cols = [c for c in columns if c in live.columns]
        rows = sorted((tuple(_canonical(v) for v in row) for row in live[cols].itertuples(index=False, name=None)),
                      key=repr)
        signature[table] = rows
    return signature


LINE_PARAMETERS = ("length_km", "r_ohm_per_km", "x_ohm_per_km", "c_nf_per_km", "g_us_per_km", "parallel",
                   "r0_ohm_per_km", "x0_ohm_per_km", "c0_nf_per_km")
TRAFO_PARAMETERS = ("hv_bus", "lv_bus", "sn_mva", "vn_hv_kv", "vn_lv_kv", "vk_percent", "vkr_percent", "pfe_kw",
                    "i0_percent", "shift_degree", "tap_side", "tap_pos", "tap_neutral", "tap_step_percent",
                    "tap_step_degree", "tap_changer_type", "parallel", "vector_group", "vk0_percent", "vkr0_percent",
                    "mag0_percent", "mag0_rx", "si0_hv_partial")


def branch_signature(net: Any) -> dict[str, Any]:
    """Per-branch electrical parameters of the in-service branches.

    The bus admittance matrix alone cannot tell parallel branches apart: swapping
    the parameters of two parallel lines leaves Y unchanged while the current
    splits differently. Lines are compared orientation-free (a line is symmetric).
    """
    signature: dict[str, Any] = {}
    for table, columns in (("line", LINE_PARAMETERS), ("trafo", TRAFO_PARAMETERS)):
        frame = getattr(net, table, None)
        if frame is None or frame.empty:
            continue
        live = frame[frame.in_service.astype(bool)] if "in_service" in frame.columns else frame
        entries = []
        for idx, row in live.iterrows():
            params = tuple(_canonical(row[c]) if c in row.index else None for c in columns)
            if table == "line":
                ends = tuple(sorted((int(row.from_bus), int(row.to_bus))))
                entries.append((str(row.get("name")), ends, params))
            else:
                entries.append((str(row.get("name")), params))
        signature[table] = sorted(entries, key=repr)
    for table in ("trafo3w", "impedance", "shunt", "switch"):
        frame = getattr(net, table, None)
        if frame is not None and not frame.empty:
            signature[table] = sorted((tuple(_canonical(v) for v in row)
                                       for row in frame.itertuples(index=False, name=None)), key=repr)
    return signature


def build_reference(case_id: str, net: Any, unbalanced: bool) -> Reference:
    points = {1.0: operating_point(net, unbalanced, with_admittance=True)}
    if not points[1.0].converged:
        raise RuntimeError(f"reference of {case_id} does not converge")
    for lam in LAMBDAS:
        points[lam] = operating_point(scale_net(net, lam), unbalanced, with_admittance=False)
    return Reference(case_id, net, unbalanced, points, points[1.0].state.admittance, injection_signature(net),
                     branch_signature(net))


def _max_voltage_delta(a: dict[str, complex], b: dict[str, complex]) -> tuple[float, int]:
    common = set(a) & set(b)
    if not common:
        return math.inf, 0
    return max(abs(a[k] - b[k]) for k in common), len(common)


def is_equivalent(reference: Reference, mutant_net: Any, mutant_point: OperatingPoint) -> bool:
    """Equivalent mutants converge like the reference, so their lambda = 1 Y is available."""
    if not mutant_point.converged or mutant_point.state is None or mutant_point.state.admittance is None:
        return False
    y_mut = mutant_point.state.admittance
    y_ref = reference.full_admittance
    if list(y_ref.nodes) != list(y_mut.nodes) or y_ref.matrix.shape != y_mut.matrix.shape:
        return False
    a, b = y_ref.matrix.toarray(), y_mut.matrix.toarray()
    scale = max(float(np.max(np.abs(a))), 1e-300)
    if float(np.max(np.abs(a - b))) > EQUIVALENCE_REL * scale:
        return False
    return injection_signature(mutant_net) == reference.signature and branch_signature(mutant_net) == reference.branches


def compare_points(reference: OperatingPoint, mutant: OperatingPoint, *, admittance: bool) -> dict[str, Any]:
    dv, n_v = _max_voltage_delta(reference.voltages, mutant.voltages)
    row: dict[str, Any] = {"dS": abs(mutant.slack - reference.slack), "dV": dv, "n_voltage_points": n_v}
    flows = compare_branch_flows(reference.state.branch_flows, mutant.state.branch_flows)
    unmatched = flows.n_unmatched_reference + flows.n_unmatched_candidate
    row.update(dS_br=flows.dS_br, dS_br_rel=flows.dS_br_rel, dP_loss=flows.dP_loss,
               n_branch_points=flows.n_branch_points, n_unmatched=unmatched)
    if admittance:
        try:
            comparison = compare_admittance(reference.state.admittance, mutant.state.admittance,
                                            sequence=reference.state.admittance.frame == "phase")
            row.update(dY_rel=comparison.dY_rel, dY_abs=comparison.dY_abs, n_struct=comparison.n_struct,
                       dY_diag_rel=comparison.dY_diag_rel, dY_offdiag_rel=comparison.dY_offdiag_rel,
                       dY_shunt_rel=comparison.dY_shunt_rel, dY_zero_rel=comparison.dY_zero_rel,
                       dY_zero_line_rel=comparison.dY_zero_line_rel)
        except KronReductionError as exc:
            row.update(dY_rel=None, dY_note=f"Kron reduction not possible: {exc}"[:200])
    return row


def relevant(reference: OperatingPoint, mutant: OperatingPoint) -> bool:
    if not mutant.converged:
        return True
    dv, _ = _max_voltage_delta(reference.voltages, mutant.voltages)
    if dv > RELEVANT_VOLTAGE_PU:
        return True
    common = set(reference.loadings) & set(mutant.loadings)
    if set(reference.loadings) != set(mutant.loadings):
        return True
    return any(abs(reference.loadings[k] - mutant.loadings[k]) > RELEVANT_LOADING_PCT for k in common)


def evaluate(reference: Reference, mutant_net: Any) -> dict[str, Any]:
    """All raw metrics and classification flags of one mutant."""
    started = time.monotonic()
    row: dict[str, Any] = {"ref_converged": True}
    base = operating_point(mutant_net, reference.unbalanced, with_admittance=True)
    row["mut_converged"] = base.converged
    row["equivalent"] = is_equivalent(reference, mutant_net, base)
    relevant_any = False
    if base.converged:
        row.update(compare_points(reference.points[1.0], base, admittance=True))
        relevant_any = relevant(reference.points[1.0], base)
    else:
        row["detected_by_divergence"] = True
        relevant_any = True
    for lam in LAMBDAS:
        tag = "l025" if lam == 0.25 else "l125"
        ref_point = reference.points[lam]
        if not ref_point.converged:
            row[f"lambda_{tag}"] = "n/a: reference does not converge"
            continue
        point = operating_point(scale_net(mutant_net, lam), reference.unbalanced, with_admittance=False)
        if not point.converged:
            row[f"lambda_{tag}"] = "mutant does not converge"
            row[f"diverged_{tag}"] = True
            relevant_any = True
            continue
        compared = compare_points(ref_point, point, admittance=False)
        row[f"dS_{tag}"], row[f"dV_{tag}"], row[f"dSbr_{tag}"] = compared["dS"], compared["dV"], compared["dS_br"]
        relevant_any = relevant_any or relevant(ref_point, point)
    row["operationally_relevant"] = bool(relevant_any and not row["equivalent"])
    row["detected_by_divergence"] = bool(row.get("detected_by_divergence", False))
    row["runtime_s"] = time.monotonic() - started
    return row


__all__ = ["Reference", "build_reference", "evaluate", "injection_signature", "is_equivalent", "solve"]
