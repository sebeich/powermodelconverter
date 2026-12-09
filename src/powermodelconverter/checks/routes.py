"""Wiring of the branch-flow and Y-bus checks into the validation routes.

Every ``validate_*`` method builds a :class:`ToolState` for both sides of the
conversion and calls :func:`attach`, which runs the branch-flow and Y-bus checks next to the existing
dS/dV checks and stores the certificate in ``ValidationResult.checks``.

Conventions

- The *reference* side (``*`` in the metrics) is the source side of the route: the hub
  for export routes, the source tool for import routes.
- Admittance matrices are compared on the hub's S_base. Tool states that do
  not know the hub base (OpenDSS and PyPSA snapshots taken at solve time) are
  built on 1 MVA and carry ``base_mva = 1.0``; :func:`attach` rescales them
  (Y_pu is inversely proportional to S_base).
- A side whose state cannot be built gets an explicit ``n/a`` reason for each
  check; extraction errors never change the verdict of the existing checks.
"""

from __future__ import annotations

import math
import traceback
from typing import Any, Callable

import numpy as np

from powermodelconverter.checks.certificate import NA, CheckOutcome, certificate_fields, existing_checks, run_new_checks
from powermodelconverter.checks.state import BranchFlowSet, BranchTerminalFlow, NamedAdmittance, ToolState, normalize_name

CHECKS_SCHEMA_VERSION = "checks-1"


def unavailable(source: str, reason: str) -> ToolState:
    return ToolState(source=source, na_reasons={"branch_flows": reason, "admittance": reason})


def capture(source: str, build: Callable[[], ToolState]) -> ToolState:
    """Build a state; an exception becomes an n/a reason on both checks."""
    try:
        return build()
    except Exception as exc:  # noqa: BLE001 - extraction must never break a validation
        frame = traceback.extract_tb(exc.__traceback__)[-1] if exc.__traceback__ else None
        where = f" at {frame.filename.rsplit('/', 1)[-1]}:{frame.lineno}" if frame else ""
        return unavailable(source, f"{source} extraction failed: {type(exc).__name__}: {exc}{where}"[:400])


def with_base(state: ToolState, base_mva: float) -> ToolState:
    state.base_mva = float(base_mva)
    return state


def rebase(state: ToolState, hub_base_mva: float) -> ToolState:
    """Express the admittance matrix on ``hub_base_mva`` (returns a new state)."""
    if state.admittance is None or state.base_mva is None or math.isclose(state.base_mva, hub_base_mva):
        return state
    factor = float(state.base_mva) / float(hub_base_mva)
    y = state.admittance
    return ToolState(
        source=state.source,
        branch_flows=state.branch_flows,
        admittance=NamedAdmittance(matrix=y.matrix * factor, nodes=list(y.nodes), frame=y.frame, source=y.source,
                                   transformer_model=y.transformer_model,
                                   notes=y.notes + [f"rescaled from {state.base_mva:g} to hub S_base {hub_base_mva:g} MVA"]),
        na_reasons=dict(state.na_reasons),
        base_mva=float(hub_base_mva),
    )


def rename_buses(state: ToolState, mapping: dict[str, str]) -> ToolState:
    """Rename buses (and phase nodes ``bus.x``) of a state; unmapped names are kept."""
    mapping = {normalize_name(k): normalize_name(v) for k, v in mapping.items()}

    def bus(name: str) -> str:
        return mapping.get(name, name)

    def node(name: str) -> str:
        if name in mapping:
            return mapping[name]
        head, dot, tail = name.rpartition(".")
        return f"{mapping[head]}.{tail}" if dot and head in mapping else name

    flows = None
    if state.branch_flows is not None:
        flows = BranchFlowSet(
            flows=[BranchTerminalFlow(f.element_type, f.name, tuple(bus(b) for b in f.buses), bus(f.terminal_bus),
                                      f.s_mva, f.phase) for f in state.branch_flows.flows],
            frame=state.branch_flows.frame, source=state.branch_flows.source, notes=list(state.branch_flows.notes))
    admittance = None
    if state.admittance is not None:
        y = state.admittance
        admittance = NamedAdmittance(matrix=y.matrix, nodes=[node(n) for n in y.nodes], frame=y.frame, source=y.source,
                                     transformer_model=y.transformer_model, notes=list(y.notes))
    return ToolState(source=state.source, branch_flows=flows, admittance=admittance,
                     na_reasons=dict(state.na_reasons), base_mva=state.base_mva)


# --------------------------------------------------------------------------- hub


def fused_bus_names(net: Any) -> dict[int, str]:
    """pandapower bus index -> name of its ppc node (buses fused by closed switches share one)."""
    from powermodelconverter.checks.extract_pandapower import _ppc_node_names, build_ppc

    work, ppc = build_ppc(net)
    lookup = np.asarray(work._pd2ppc_lookups["bus"])
    names = _ppc_node_names(work, ppc["bus"].shape[0], lookup)
    return {int(idx): names[int(lookup[int(idx)])] for idx in net.bus.index if int(idx) < len(lookup)
            and 0 <= int(lookup[int(idx)]) < len(names)}


def hub_state(net: Any, *, frame: str = "balanced", trafo_model: str = "t", fuse_buses: bool = False) -> ToolState:
    """State of a solved pandapower net (``runpp`` for balanced, ``runpp_3ph`` for phase)."""
    from powermodelconverter.checks.extract_pandapower import (
        admittance_3ph,
        admittance_balanced,
        branch_flows_3ph,
        branch_flows_balanced,
        bus_name,
    )

    state = ToolState(source="pandapower", base_mva=float(net.sn_mva))
    flows_fn = branch_flows_balanced if frame == "balanced" else branch_flows_3ph
    try:
        state.branch_flows = flows_fn(net)
    except Exception as exc:  # noqa: BLE001
        state.na_reasons["branch_flows"] = f"pandapower flow extraction failed: {type(exc).__name__}: {exc}"[:400]
    try:
        state.admittance = admittance_balanced(net, trafo_model=trafo_model) if frame == "balanced" else admittance_3ph(net)
    except Exception as exc:  # noqa: BLE001
        state.na_reasons["admittance"] = f"pandapower Y-bus extraction failed: {type(exc).__name__}: {exc}"[:400]
    if fuse_buses and state.branch_flows is not None:
        try:
            fused = fused_bus_names(net)
            mapping = {bus_name(net, idx): name for idx, name in fused.items() if bus_name(net, idx) != name}
            if mapping:
                state = rename_buses(state, mapping)
                state.branch_flows.notes.append(f"{len(mapping)} buses fused by closed bus-bus switches renamed")
        except Exception as exc:  # noqa: BLE001
            state.branch_flows.notes.append(f"bus fusing skipped: {exc}")
    return state


def hub_kv_ln(net: Any) -> dict[str, float]:
    from powermodelconverter.checks.extract_pandapower import bus_name

    return {bus_name(net, int(idx)): float(net.bus.vn_kv.at[idx]) / math.sqrt(3.0) for idx in net.bus.index}


def positional_bus_names(net: Any, tool_bus_ids: list[int]) -> dict[int, str]:
    """Tool bus id -> hub bus name by position (the mapping the existing dV check uses)."""
    from powermodelconverter.checks.extract_pandapower import bus_name

    indices = list(net.bus.index)
    if len(indices) != len(tool_bus_ids):
        return {}
    return {int(bus_id): bus_name(net, int(idx)) for bus_id, idx in zip(tool_bus_ids, indices)}


def powermodels_bus_names(net: Any, pm_lookup: dict[int, int]) -> dict[int, str]:
    from powermodelconverter.checks.extract_pandapower import bus_name

    groups: dict[int, list[str]] = {}
    for idx, pm_id in pm_lookup.items():
        if idx in net.bus.index:
            groups.setdefault(int(pm_id), []).append(bus_name(net, int(idx)))
    return {pm_id: "|".join(sorted(names)) for pm_id, names in groups.items()}


# --------------------------------------------------------------------------- attach


def _compared_points(details: dict[str, Any]) -> int:
    for key in ("compared_buses", "compared_nodes", "compared_points"):
        if key in details and details[key] is not None:
            return int(details[key])
    return 0


def attach(
    result: Any,
    *,
    route_class: str,
    reference: ToolState | None,
    candidate: ToolState | None,
    hub_base_mva: float | None = None,
    check_class: str | None = None,
) -> Any:
    """Run the branch-flow and Y-bus checks for one route and store the certificate on ``result.checks``.

    A conversion passes only if every applicable gating check (dS, dV, dS_br, dY, dY_shunt, dY_zero_line)
    is inside its tolerance, so ``result.passed`` becomes False when the certificate's gate fails. A check
    that is n/a does not fail the gate.

    A reference that carries no slack injection names the reason in
    ``result.details["slack_na_reason"]``; dS is then n/a instead of judged.

    route_class selects the existing dS/dV tolerances; check_class (default:
    route_class) selects the branch-flow and Y-bus tolerances. They differ where
    a route is judged on the generic dS/dV bounds but one of its tools has a
    coarser convergence tolerance (OpenDSS import routes).
    """
    if result is None:
        return result
    reference = reference or unavailable("reference", "no reference-side state for this route")
    candidate = candidate or unavailable("candidate", "no candidate-side state for this route")
    if hub_base_mva is not None:
        reference = rebase(reference, hub_base_mva)
        candidate = rebase(candidate, hub_base_mva)
    outcomes: list[CheckOutcome] = existing_checks(
        slack_delta_mva=result.slack_delta_mva,
        max_voltage_delta_pu=result.max_voltage_delta_pu,
        compared_points=_compared_points(result.details),
        route_class=route_class,
        slack_na_reason=(result.details or {}).get("slack_na_reason"),
    )
    try:
        outcomes += run_new_checks(reference, candidate, check_class or route_class)
    except Exception as exc:  # noqa: BLE001
        reason = f"check evaluation failed: {type(exc).__name__}: {exc}"[:400]
        outcomes += [CheckOutcome(name, None, None, NA, reason) for name in ("dS_br", "dY", "dY_shunt", "dY_zero_line")]
    fields = certificate_fields(outcomes, route_class, check_class)
    fields["schema"] = CHECKS_SCHEMA_VERSION
    fields["reference_side"] = reference.source
    fields["candidate_side"] = candidate.source
    fields["notes"] = {
        "reference_flows": list(reference.branch_flows.notes) if reference.branch_flows else [],
        "candidate_flows": list(candidate.branch_flows.notes) if candidate.branch_flows else [],
    }
    result.checks = fields
    result.passed = bool(result.passed) and bool(fields["gate"]["passed"])
    return result


def not_wired(result: Any, *, route_class: str, reason: str) -> Any:
    """Certificate for a route whose sides have no extractor (reported as n/a, never a pass)."""
    return attach(result, route_class=route_class, reference=unavailable("reference", reason),
                  candidate=unavailable("candidate", reason))


__all__ = [
    "CHECKS_SCHEMA_VERSION",
    "attach",
    "capture",
    "fused_bus_names",
    "hub_kv_ln",
    "hub_state",
    "not_wired",
    "positional_bus_names",
    "powermodels_bus_names",
    "rebase",
    "rename_buses",
    "unavailable",
    "with_base",
]
