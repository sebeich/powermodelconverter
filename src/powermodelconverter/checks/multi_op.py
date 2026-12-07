"""The checks at several operating points.

In addition to the base operating point (lambda = 1), all loads and all
non-slack generation are scaled by lambda in {0.25, 1.25} on *both* sides, the
AC power flow is solved natively on both sides, and dS, dV and dS_br are
applied at every lambda. The reported metric is the maximum ratio over the
three lambdas.

Rules: a lambda that does not converge on the source side is
``n/a`` for that lambda, not a failure; non-convergence on the target side
only is a failure.

"Both sides" is achieved by scaling the *source* model and running the whole
route on it: for an export route the hub case is scaled before export, for a
core-subset import route the core case is scaled before it is materialised in
the source tool's format. The route then solves both sides natively, exactly
as at lambda = 1.
"""

from __future__ import annotations

import math
from typing import Any, Callable

from powermodelconverter.checks.certificate import FAIL, NA, PASS
from powermodelconverter.core.model import CanonicalCase

LAMBDAS = (0.25, 1.0, 1.25)
SCALED_LAMBDAS = (0.25, 1.25)
MULTI_OP_CHECKS = ("dS", "dV", "dS_br")

# (table, columns scaled by lambda). Slack units (ext_grid, gen with slack=True)
# are not scaled: they balance the system.
_LOAD_TABLES = {
    "load": ("p_mw", "q_mvar"),
    "asymmetric_load": ("p_a_mw", "q_a_mvar", "p_b_mw", "q_b_mvar", "p_c_mw", "q_c_mvar"),
    "sgen": ("p_mw", "q_mvar"),
    "asymmetric_sgen": ("p_a_mw", "q_a_mvar", "p_b_mw", "q_b_mvar", "p_c_mw", "q_c_mvar"),
    "storage": ("p_mw", "q_mvar"),
    "ward": ("ps_mw", "qs_mvar"),
    "xward": ("ps_mw", "qs_mvar"),
}


def scale_net(net: Any, lam: float) -> Any:
    """Copy of a pandapower net with loads and non-slack generation scaled by ``lam``."""
    import copy

    scaled = copy.deepcopy(net)
    for table, columns in _LOAD_TABLES.items():
        frame = getattr(scaled, table, None)
        if frame is None or frame.empty:
            continue
        for column in columns:
            if column in frame.columns:
                frame[column] = frame[column] * lam
    gen = getattr(scaled, "gen", None)
    if gen is not None and not gen.empty:
        slack = gen["slack"].fillna(False).astype(bool) if "slack" in gen.columns else False
        mask = ~slack if not isinstance(slack, bool) else slice(None)
        gen.loc[mask, "p_mw"] = gen.loc[mask, "p_mw"] * lam
    return scaled


def scale_case(case: CanonicalCase, lam: float) -> CanonicalCase:
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    adapter = PandapowerAdapter()
    net = scale_net(adapter.to_net(case), lam)
    metadata = {k: v for k, v in case.metadata.items() if k != "pandapower_json"}
    metadata["operating_point_lambda"] = lam
    return adapter.to_canonical(net, case_id=case.case_id, source_format=case.source_format,
                                metadata=metadata, source_path=None)


def _outcome_at(result: Any) -> dict[str, Any]:
    checks = (getattr(result, "checks", None) or {}).get("checks") or {}
    row: dict[str, Any] = {}
    for name in MULTI_OP_CHECKS:
        outcome = checks.get(name)
        if outcome is None:
            row[name] = {"status": NA, "value": None, "ratio": None,
                         "na_reason": "check not evaluated on this route"}
        else:
            row[name] = {key: outcome.get(key) for key in ("status", "value", "tolerance", "ratio", "na_reason")}
    return row


def evaluate(
    base_result: Any,
    run_at: Callable[[float], Any],
    *,
    source_converges: Callable[[float], bool] | None = None,
    lambdas: tuple[float, ...] = SCALED_LAMBDAS,
) -> dict[str, Any]:
    """Run a route at each scaled lambda and summarise (the certificate's ``multi_op`` field).

    run_at(lam) runs the complete route on the lambda-scaled source and returns
    its ValidationResult (with ``checks``). source_converges(lam) says whether
    the source side alone solves at lam; when it does not, that lambda is n/a.
    An exception or a pending result from run_at counts as target-side
    non-convergence (a failure) when the source converged.
    """
    if getattr(base_result, "status", "validated") == "pending":
        # The route is not evaluated at lambda = 1 (unsupported feature, missing
        # reference): the same cause at another lambda is not a new failure.
        reason = f"route pending at lambda = 1: {getattr(base_result, 'notes', '')}"[:300]
        na = {name: {"status": NA, "value": None, "ratio": None, "na_reason": reason} for name in MULTI_OP_CHECKS}
        return {"lambdas": list(LAMBDAS), "per_lambda": {}, "na_reason": reason,
                "summary": {name: {"max_ratio": None, "max_value": None, "status": NA,
                                   "n_lambda_na": len(LAMBDAS)} for name in MULTI_OP_CHECKS},
                "per_check_na": na}
    per_lambda: dict[str, Any] = {"1.0": _outcome_at(base_result)}
    for lam in lambdas:
        key = repr(float(lam))
        if source_converges is not None:
            try:
                converged = bool(source_converges(lam))
            except Exception:  # noqa: BLE001
                converged = False
            if not converged:
                per_lambda[key] = {name: {"status": NA, "value": None, "ratio": None,
                                          "na_reason": "source side does not converge at this lambda"}
                                   for name in MULTI_OP_CHECKS}
                continue
        try:
            result = run_at(lam)
        except Exception as exc:  # noqa: BLE001
            reason = f"target side failed: {type(exc).__name__}: {exc}"[:300]
            per_lambda[key] = {name: {"status": FAIL, "value": None, "ratio": None, "na_reason": None,
                                      "reason": reason} for name in MULTI_OP_CHECKS}
            continue
        if getattr(result, "status", "validated") == "pending":
            reason = f"target side pending: {getattr(result, 'notes', '')}"[:300]
            per_lambda[key] = {name: {"status": FAIL, "value": None, "ratio": None, "na_reason": None,
                                      "reason": reason} for name in MULTI_OP_CHECKS}
            continue
        per_lambda[key] = _outcome_at(result)

    summary: dict[str, Any] = {}
    for name in MULTI_OP_CHECKS:
        entries = [row[name] for row in per_lambda.values()]
        ratios = [e["ratio"] for e in entries if e.get("ratio") is not None and math.isfinite(e["ratio"])]
        statuses = [e["status"] for e in entries]
        if FAIL in statuses:
            status = FAIL
        elif all(s == NA for s in statuses):
            status = NA
        elif PASS in statuses and NA not in statuses:
            status = PASS
        else:
            status = PASS if PASS in statuses else NA
        summary[name] = {
            "max_ratio": max(ratios) if ratios else None,
            "max_value": max((e["value"] for e in entries if e.get("value") is not None), default=None),
            "status": status,
            "n_lambda_na": statuses.count(NA),
        }
    return {"lambdas": list(LAMBDAS), "per_lambda": per_lambda, "summary": summary}


def not_applicable(reason: str) -> dict[str, Any]:
    """The certificate's ``multi_op`` field for a route whose source cannot be scaled, with the reason."""
    na = {name: {"status": NA, "value": None, "ratio": None, "na_reason": reason} for name in MULTI_OP_CHECKS}
    return {"lambdas": list(LAMBDAS), "per_lambda": {}, "na_reason": reason,
            "summary": {name: {"max_ratio": None, "max_value": None, "status": NA, "n_lambda_na": len(LAMBDAS)}
                        for name in MULTI_OP_CHECKS},
            "per_check_na": na}


__all__ = ["LAMBDAS", "MULTI_OP_CHECKS", "SCALED_LAMBDAS", "evaluate", "not_applicable", "scale_case", "scale_net"]
