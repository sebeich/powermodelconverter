"""Per-conversion check results, certificate fields and gating.

Every check yields one ``CheckOutcome`` with its metric value, tolerance, ratio
(value / tolerance) and a status in {pass, fail, n/a}. ``n/a`` always carries a
reason and is never counted as a pass.

Gating: dS, dV, dS_br and dY gate a conversion; it fails if any
applicable one fails. A check whose tolerance is not calibrated yet reports
``n/a`` with that reason and does not gate. The multi-operating-point check is
reported next to the gate; it does not gate a single conversion.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from typing import Any

from powermodelconverter.checks.admittance import KronReductionError, compare_admittance
from powermodelconverter.checks.branch_flow import compare_branch_flows
from powermodelconverter.checks.state import ToolState
from powermodelconverter.validation.tolerances import route_class_tolerances

PASS = "pass"
FAIL = "fail"
NA = "n/a"
GATING_CHECKS = ("dS", "dV", "dS_br", "dY", "dY_shunt", "dY_zero_line")


@dataclass(slots=True)
class CheckOutcome:
    name: str
    value: float | None
    tolerance: float | None
    status: str
    na_reason: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    @property
    def ratio(self) -> float | None:
        if self.value is None or self.tolerance in (None, 0):
            return None
        return self.value / self.tolerance

    def as_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["ratio"] = self.ratio
        return payload


def _judge(name: str, value: float | None, tolerance: float | None, details: dict[str, Any]) -> CheckOutcome:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return CheckOutcome(name, None, tolerance, NA, "metric not available", details)
    if tolerance is None:
        return CheckOutcome(name, value, None, NA, "tolerance not calibrated yet", details)
    return CheckOutcome(name, value, tolerance, PASS if value <= tolerance else FAIL, None, details)


def existing_checks(
    *,
    slack_delta_mva: float | None,
    max_voltage_delta_pu: float,
    compared_points: int,
    route_class: str,
    slack_na_reason: str | None = None,
) -> list[CheckOutcome]:
    """Judge dS and dV. A reference without a slack injection gives dS as n/a with slack_na_reason."""
    tol = route_class_tolerances(route_class)
    if slack_na_reason:
        ds = CheckOutcome("dS", None, tol["slack_mva"], NA, slack_na_reason)
    else:
        ds = _judge("dS", slack_delta_mva, tol["slack_mva"], {})
    if compared_points <= 0:
        dv = CheckOutcome("dV", max_voltage_delta_pu, tol["voltage_pu"], FAIL, None, {"compared_points": 0,
                          "reason": "no voltage point matched by name"})
    else:
        dv = _judge("dV", max_voltage_delta_pu, tol["voltage_pu"], {"compared_points": compared_points})
    return [ds, dv]


def branch_flow_check(reference: ToolState, candidate: ToolState, route_class: str) -> CheckOutcome:
    tol = route_class_tolerances(route_class)["tau_Sbr"]
    for side in (reference, candidate):
        if side.branch_flows is None:
            reason = side.na_reasons.get("branch_flows", f"{side.source}: branch flows not extracted")
            return CheckOutcome("dS_br", None, tol, NA, reason)
    comparison = compare_branch_flows(reference.branch_flows, candidate.branch_flows)
    details = comparison.as_dict()
    if comparison.n_branch_points == 0:
        return CheckOutcome("dS_br", None, tol, FAIL, None, {**details, "reason": "no branch terminal matched"})
    if comparison.n_unmatched_reference or comparison.n_unmatched_candidate:
        # An unmatched branch fails the check, as an empty bus key does for dV.
        return CheckOutcome("dS_br", comparison.dS_br, tol, FAIL, None, {**details, "reason": "unmatched branch terminals"})
    return _judge("dS_br", comparison.dS_br, tol, details)


def admittance_checks(reference: ToolState, candidate: ToolState, route_class: str) -> list[CheckOutcome]:
    """The Y-bus entry check (dY), the effective-shunt check (dY_shunt) and the
    zero-sequence check without transformers (dY_zero_line) from one comparison.

    dY_rel is relative per entry, and diagonal entries are dominated by series
    admittances, so shunt errors (line charging, shunts, magnetising branches)
    hardly move it; dY_shunt compares the row sums of the reduced matrix.
    """
    tolerances = route_class_tolerances(route_class)
    tol, tol_shunt, tol_zero = tolerances["tau_Yrel"], tolerances["tau_Yshunt"], tolerances["tau_Yzero"]

    def not_applicable(reason: str) -> list[CheckOutcome]:
        return [CheckOutcome("dY", None, tol, NA, reason), CheckOutcome("dY_shunt", None, tol_shunt, NA, reason),
                CheckOutcome("dY_zero_line", None, tol_zero, NA, reason)]

    for side in (reference, candidate):
        if side.admittance is None:
            return not_applicable(side.na_reasons.get("admittance", f"{side.source}: admittance matrix not extracted"))
    try:
        sequence = reference.admittance.frame == "phase" and candidate.admittance.frame == "phase"
        comparison = compare_admittance(reference.admittance, candidate.admittance, sequence=sequence)
    except KronReductionError as exc:
        return not_applicable(f"Kron reduction not possible: {exc}")
    details = {
        **comparison.as_dict(),
        "reference_transformer_model": reference.admittance.transformer_model,
        "candidate_transformer_model": candidate.admittance.transformer_model,
        "notes": reference.admittance.notes + candidate.admittance.notes,
    }
    if comparison.n_struct > 0:
        entries = CheckOutcome("dY", comparison.dY_rel, tol, FAIL, None,
                               {**details, "reason": "structural mismatch (n_struct > 0)"})
    else:
        entries = _judge("dY", comparison.dY_rel, tol, details)
    shunt = _judge("dY_shunt", comparison.dY_shunt_rel, tol_shunt,
                   {"dY_shunt_argmax": comparison.shunt_argmax, "n_common_nodes": comparison.n_common_nodes})
    return [entries, shunt, zero_line_check(comparison, tol_zero)]


def zero_line_check(comparison: Any, tolerance: float | None) -> CheckOutcome:
    """dY_zero_line: n/a outside the sequence comparison or without a line-only zero-sequence entry."""
    if comparison.comparison_frame != "sequence":
        return CheckOutcome("dY_zero_line", None, tolerance, NA, "no zero sequence compared (balanced frame or "
                            "bus without all three phases)")
    if comparison.dY_zero_line_rel is None:
        return CheckOutcome("dY_zero_line", None, tolerance, NA, comparison.zero_line_note)
    return _judge("dY_zero_line", comparison.dY_zero_line_rel, tolerance, {"dY_zero_rel": comparison.dY_zero_rel})


def admittance_check(reference: ToolState, candidate: ToolState, route_class: str) -> CheckOutcome:
    """The dY outcome alone (see admittance_checks)."""
    return admittance_checks(reference, candidate, route_class)[0]


def run_new_checks(reference: ToolState, candidate: ToolState, route_class: str) -> list[CheckOutcome]:
    return [branch_flow_check(reference, candidate, route_class), *admittance_checks(reference, candidate, route_class)]


def gate(outcomes: list[CheckOutcome]) -> dict[str, Any]:
    """Overall decision: fail if any applicable gating check fails."""
    gating = [o for o in outcomes if o.name in GATING_CHECKS]
    failed = [o.name for o in gating if o.status == FAIL]
    not_applicable = [o.name for o in gating if o.status == NA]
    return {
        "passed": not failed,
        "failed_checks": failed,
        "not_applicable_checks": not_applicable,
        "gating_checks": list(GATING_CHECKS),
    }


def certificate_fields(outcomes: list[CheckOutcome], route_class: str,
                       check_class: str | None = None) -> dict[str, Any]:
    """route_class: class of the existing dS/dV tolerances; check_class: class of the
    branch-flow and Y-bus tolerances (defaults to route_class)."""
    return {
        "route_class": route_class,
        "check_class": check_class or route_class,
        "checks": {o.name: o.as_dict() for o in outcomes},
        "gate": gate(outcomes),
    }


__all__ = [
    "CheckOutcome",
    "FAIL",
    "GATING_CHECKS",
    "NA",
    "PASS",
    "admittance_check",
    "admittance_checks",
    "zero_line_check",
    "branch_flow_check",
    "certificate_fields",
    "existing_checks",
    "gate",
    "run_new_checks",
]
