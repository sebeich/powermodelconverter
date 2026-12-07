"""False-positive calibration of the check tolerances on the validation inventory.

Input: a validation report produced with the branch-flow and Y-bus checks
(``results/study/inventory/validation_report.json``).

Outputs (``results/study/calibration/`` by default):

``inventory_residuals.csv``
    every metric per record, its ratio to the current tolerance, the record's
    solver floor, and whether it enters the calibration (with the exclusion
    reason when not).
``calibration_stats.csv``
    per route class and metric: n, min, median, p95, max of the values and of
    the ratios to the current tolerance.
``proposed_tolerances.json`` and ``tolerance_derivation.md``
    the rule applied per route class, and retrospectively to the existing
    dS and dV tolerances.

Rule: tau = max over the route class's passing inventory x k, k = 10, rounded
*up* to the 1-2-5 series, never below the solver convergence tolerance
propagated to the metric (``SOLVER_FLOORS``).

Nothing here edits ``validation/tolerances.py``; applying a proposal is a
separate, reviewed change.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
SAFETY_FACTOR = 10.0

# Metric -> (certificate check, detail key or None for the check value, unit).
METRICS: dict[str, tuple[str, str | None, str]] = {
    "dS": ("dS", None, "MVA"),
    "dV": ("dV", None, "p.u."),
    "dS_br": ("dS_br", None, "MVA"),
    "dS_br_rel": ("dS_br", "dS_br_rel", "-"),
    "dP_loss": ("dS_br", "dP_loss", "MW"),
    "dY_rel": ("dY", None, "-"),
    "dY_abs": ("dY", "dY_abs", "p.u."),
    "dY_diag_rel": ("dY", "dY_diag_rel", "-"),
    "dY_offdiag_rel": ("dY", "dY_offdiag_rel", "-"),
    "dY_shunt_rel": ("dY_shunt", None, "-"),
    "dY_zero_line_rel": ("dY_zero_line", None, "-"),
}
# Metrics that get a tolerance (the gating set) and the tolerance key they set.
TOLERANCE_KEYS = {"dS": "slack_mva", "dV": "voltage_pu", "dS_br": "tau_Sbr", "dY_rel": "tau_Yrel",
                  "dY_shunt_rel": "tau_Yshunt", "dY_zero_line_rel": "tau_Yzero"}
NEW_METRICS = ("dS_br", "dY_rel", "dY_shunt_rel", "dY_zero_line_rel")
RETROSPECTIVE_METRICS = ("dS", "dV")

# ---------------------------------------------------------------------------
# Solver floors: the convergence tolerance of each tool, propagated to each
# metric. Defaults verified in pmc:pinned (2026-12-04): pandapower runpp/runpp_3ph
# tolerance_mva = 1e-8; PyPSA Network.pf x_tol = 1e-6 (power mismatch, 1 MVA
# base, i.e. MW); OpenDSS Solution.Convergence = 1e-4 (p.u. voltage change);
# Ipopt tol = 1e-8 (scaled NLP error; PowerModels and PMD call Ipopt.Optimizer
# without options) on a 100 MVA base; MATPOWER pf.tol = 1e-8 p.u. mismatch on
# baseMVA = 100; PYPOWER NR tol = 1e-8 p.u.
#
# Propagation (a stated approximation, to be confirmed by the authors):
#   power metrics (dS, dS_br) [MVA] = mismatch tolerance in MVA;
#   dV [p.u.]: the voltage tolerance where the solver stops on a voltage step
#     (OpenDSS), otherwise 1e-8 p.u. (Newton/Ipopt converge quadratically; a
#     1e-8 p.u. power mismatch leaves voltage errors of that order);
#   Y-bus metrics are assembled, not solved. Their floor is the precision of
#   the exchange formats: the text writers print 12 significant digits
#   (relative rounding <= 5e-13 per parameter); Y_FLOOR = 1e-10 leaves a factor
#   200 so that cases outside the inventory cannot fail on print rounding.
# A route's floor is the largest floor of the two tools it compares (solving_tools).
SOLVER_FLOORS: dict[str, dict[str, float]] = {
    "pandapower": {"power": 1e-8, "voltage": 1e-8},
    "pypsa": {"power": 1e-6, "voltage": 1e-8},
    "opendss": {"power": 1e-4, "voltage": 1e-4},  # power: 1e-4 p.u. voltage step on a ~1 MVA scale; see note
    "powermodels": {"power": 1e-6, "voltage": 1e-8},
    "powermodelsdistribution": {"power": 1e-6, "voltage": 1e-8},
    "matpower": {"power": 1e-6, "voltage": 1e-8},
    "pypower": {"power": 1e-6, "voltage": 1e-8},
    "cgmes": {"power": 1e-8, "voltage": 1e-8},  # solved by pandapower after re-import
}
TOOL_ALIASES = {"pm.jl": "matpower", "powersystems.jl": "powermodels", "powersystems": "powermodels",
                "pypsa-eur": "pypsa"}
Y_FLOOR = 1e-10


def tool_floor(tool: str, kind: str) -> float:
    key = TOOL_ALIASES.get(tool, tool)
    return SOLVER_FLOORS.get(key, SOLVER_FLOORS["pandapower"])[kind]


def solving_tools(record: dict[str, Any]) -> tuple[str, ...]:
    """The tools whose solutions a route compares (the certificate's two sides).

    An export route compares the hub (pandapower) with the target tool; the
    source format's own solver does not run. Falls back to source and export
    tool for records without a certificate.
    """
    sides = tuple(t for t in (record.get("reference_side"), record.get("candidate_side"))
                  if t and t not in ("reference", "candidate"))
    if len(sides) == 2:
        return sides
    return (record["source_tool"], record["export_tool"])


def record_floor(record: dict[str, Any], metric: str) -> float:
    if metric.startswith("dY"):
        return Y_FLOOR
    if metric in ("dS_br_rel",):
        return 0.0
    kind = "voltage" if metric == "dV" else "power"
    return max([tool_floor(tool, kind) for tool in solving_tools(record)] + [tool_floor("pandapower", kind)])


# ---------------------------------------------------------------------------
# 1-2-5 rounding


def round_up_125(value: float) -> float:
    """Smallest number of the form {1, 2, 5} x 10^n that is >= value."""
    if value <= 0 or not math.isfinite(value):
        return value
    exponent = math.floor(math.log10(value))
    for mantissa in (1.0, 2.0, 5.0, 10.0):
        candidate = mantissa * 10.0**exponent
        if candidate >= value * (1 - 1e-12):
            return float(f"{candidate:.12g}")
    return float(f"{10.0 ** (exponent + 1):.12g}")


# ---------------------------------------------------------------------------
# Exclusions


@dataclass(slots=True)
class Exclusion:
    finding: str
    reason: str
    source_tool: str | None = None
    export_tool: str | None = None
    case_id: str | None = None  # regular expression
    model_type: str | None = None
    metrics: tuple[str, ...] | None = None  # None = the whole record

    def matches(self, record: dict[str, Any]) -> bool:
        if self.source_tool and record["source_tool"] != self.source_tool:
            return False
        if self.export_tool and record["export_tool"] != self.export_tool:
            return False
        if self.model_type and record["model_type"] != self.model_type:
            return False
        if self.case_id and not re.search(self.case_id, record["case_id"]):
            return False
        return True


def load_exclusions(path: Path | None) -> list[Exclusion]:
    if path is None or not path.exists():
        return []
    entries = json.loads(path.read_text())
    exclusions = []
    for entry in entries:
        if not entry.get("reason") or not entry.get("finding"):
            raise SystemExit(f"exclusion without finding/reason: {entry}")
        metrics = entry.get("metrics")
        exclusions.append(Exclusion(finding=entry["finding"], reason=entry["reason"],
                                    source_tool=entry.get("source_tool"), export_tool=entry.get("export_tool"),
                                    case_id=entry.get("case_id"), model_type=entry.get("model_type"),
                                    metrics=tuple(metrics) if metrics else None))
    return exclusions


# ---------------------------------------------------------------------------
# Residual table


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def residual_rows(report: dict[str, Any], exclusions: list[Exclusion]) -> list[dict[str, Any]]:
    from powermodelconverter.validation.tolerances import ROUTE_CLASS_TOLERANCES

    rows = []
    for record in report["records"]:
        certificate = record.get("checks") or {}
        checks = certificate.get("checks") or {}
        route_class = certificate.get("route_class")
        row: dict[str, Any] = {key: record.get(key) for key in ("case_id", "source_tool", "export_tool",
                                                               "model_type", "status")}
        row["route_class"] = route_class
        row["check_class"] = certificate.get("check_class") or route_class
        row["reference_side"] = certificate.get("reference_side")
        row["candidate_side"] = certificate.get("candidate_side")
        row["passing"] = record.get("status") == "validated"
        for metric, (check, key, _unit) in METRICS.items():
            outcome = checks.get(check) or {}
            value = outcome.get("value") if key is None else (outcome.get("details") or {}).get(key)
            row[metric] = _number(value)
            row[f"{metric}_floor"] = record_floor(row, metric)
            if outcome.get("status") == "n/a" and outcome.get("na_reason") and "not calibrated" not in outcome["na_reason"]:
                row[f"{metric}_na_reason"] = outcome["na_reason"]
        for metric in ("dS_br", "dY_rel"):
            check = METRICS[metric][0]
            details = (checks.get(check) or {}).get("details") or {}
            if metric == "dY_rel":
                row["n_struct"] = details.get("n_struct")
            else:
                row["n_branch_points"] = details.get("n_branch_points")
                row["n_unmatched"] = (details.get("n_unmatched_reference") or 0) + (details.get("n_unmatched_candidate") or 0)
        current = ROUTE_CLASS_TOLERANCES.get(route_class) if route_class else None
        for metric in RETROSPECTIVE_METRICS:
            tolerance = current[TOLERANCE_KEYS[metric]] if current else None
            row[f"{metric}_ratio_current"] = (row[metric] / tolerance) if (row[metric] is not None and tolerance) else None
        multi = (record.get("multi_op") or {}).get("summary") or {}
        for metric in ("dS", "dV", "dS_br"):
            row[f"{metric}_max_over_lambda"] = _number((multi.get(metric) or {}).get("max_value"))
        matched = [e for e in exclusions if e.matches(row)]
        row["excluded_metrics"] = "all" if any(e.metrics is None for e in matched) else \
            "|".join(sorted({m for e in matched for m in (e.metrics or ())}))
        row["exclusion"] = "; ".join(f"{e.finding}: {e.reason}" for e in matched)
        rows.append(row)
    return rows


def metric_class(row: dict[str, Any], metric: str) -> str | None:
    """dS and dV are judged per route class; the new checks per check class."""
    return row["route_class"] if metric in RETROSPECTIVE_METRICS else row.get("check_class") or row["route_class"]


def included(row: dict[str, Any], metric: str) -> bool:
    if not row["passing"] or row[metric] is None or not metric_class(row, metric):
        return False
    excluded = row["excluded_metrics"]
    return not (excluded == "all" or (excluded and metric in excluded.split("|")))


# ---------------------------------------------------------------------------
# Statistics and rule


def _percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * q
    low = math.floor(position)
    high = math.ceil(position)
    return ordered[low] + (ordered[high] - ordered[low]) * (position - low)


def statistics(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = []
    classes = sorted({metric_class(row, metric) for row in rows for metric in METRICS} - {None})
    for route_class in classes:
        for metric in METRICS:
            members = [row for row in rows if metric_class(row, metric) == route_class]
            if not members:
                continue
            values = [row[metric] for row in members if included(row, metric)]
            stat = {"route_class": route_class, "metric": metric, "unit": METRICS[metric][2],
                    "n_records": len(members), "n_used": len(values),
                    "n_excluded": sum(1 for row in members if row["passing"] and row[metric] is not None
                                      and not included(row, metric))}
            if values:
                stat.update(min=min(values), median=_percentile(values, 0.5), p95=_percentile(values, 0.95),
                            max=max(values))
            if metric in RETROSPECTIVE_METRICS:
                ratios = [row[f"{metric}_ratio_current"] for row in members
                          if included(row, metric) and row[f"{metric}_ratio_current"] is not None]
                if ratios:
                    stat.update(ratio_median=_percentile(ratios, 0.5), ratio_p95=_percentile(ratios, 0.95),
                                ratio_max=max(ratios))
            if metric in ("dS", "dV", "dS_br"):
                lam = [row[f"{metric}_max_over_lambda"] for row in members
                       if included(row, metric) and row[f"{metric}_max_over_lambda"] is not None]
                if lam:
                    stat["max_over_lambda"] = max(lam)
            out.append(stat)
    return out


def apply_rule(stats: list[dict[str, Any]], rows: list[dict[str, Any]], k: float = SAFETY_FACTOR) -> dict[str, Any]:
    from powermodelconverter.validation.tolerances import ROUTE_CLASS_TOLERANCES

    proposal: dict[str, Any] = {}
    by_key = {(s["route_class"], s["metric"]): s for s in stats}
    for route_class in sorted({s["route_class"] for s in stats}):
        entry: dict[str, Any] = {}
        for metric in NEW_METRICS + RETROSPECTIVE_METRICS:
            stat = by_key.get((route_class, metric), {})
            floors = [row[f"{metric}_floor"] for row in rows
                      if metric_class(row, metric) == route_class and included(row, metric)]
            floor = max(floors) if floors else None
            observed = stat.get("max")
            if observed is None:
                entry[metric] = {"tau": None, "reason": "no passing record with this metric in the route class",
                                 "n_used": stat.get("n_used", 0)}
                continue
            scaled = observed * k
            rounded = round_up_125(scaled) if scaled > 0 else 0.0
            tau = max(rounded, floor or 0.0)
            item = {"max_observed": observed, "k": k, "max_x_k": scaled, "rounded_125": rounded,
                    "solver_floor": floor, "tau": tau, "floor_binding": bool(floor and floor > rounded),
                    "n_used": stat.get("n_used"), "n_excluded": stat.get("n_excluded")}
            if "max_over_lambda" in stat:
                item["max_over_lambda"] = stat["max_over_lambda"]
                item["tau_if_lambda_included"] = max(round_up_125(stat["max_over_lambda"] * k), floor or 0.0)
            if metric in RETROSPECTIVE_METRICS and route_class in ROUTE_CLASS_TOLERANCES:
                current = ROUTE_CLASS_TOLERANCES[route_class][TOLERANCE_KEYS[metric]]
                item["current"] = current
                item["current_over_rule"] = current / tau if tau else None
            entry[metric] = item
        proposal[route_class] = entry
    return proposal


# ---------------------------------------------------------------------------
# Output


def _fmt(value: Any) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.3g}"
    return str(value)


def write_outputs(rows, stats, proposal, exclusions, out_dir: Path, report_path: Path, k: float) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    columns: list[str] = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    with (out_dir / "inventory_residuals.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    stat_columns = ["route_class", "metric", "unit", "n_records", "n_used", "n_excluded", "min", "median", "p95",
                    "max", "ratio_median", "ratio_p95", "ratio_max", "max_over_lambda"]
    with (out_dir / "calibration_stats.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=stat_columns)
        writer.writeheader()
        writer.writerows(stats)
    (out_dir / "proposed_tolerances.json").write_text(json.dumps(
        {"rule": f"tau = roundup_125(max over passing inventory x {k:g}), never below the solver floor",
         "safety_factor": k, "input_report": str(report_path), "route_classes": proposal},
        indent=2, sort_keys=True) + "\n")

    lines = [
        "# Tolerance derivation",
        "",
        "**Status:** PROPOSAL, not frozen. The values are not applied to `validation/tolerances.py`.",
        "",
        f"- **Input:** `{report_path}`",
        f"- **Rule:** tau = max over the route class's passing inventory × k, with k = {k:g}. "
        "The result is rounded up to the 1-2-5 series and is never below the solver floor.",
        "- **Solver floors:** see `SOLVER_FLOORS` in `experiments/fault_injection/calibrate.py`. "
        "A route's floor is the largest floor of the tools on its two sides.",
        "",
        "## Exclusions",
        "",
    ]
    if exclusions:
        lines += ["| Finding | Source -> export | Case | Metrics | Reason |", "|---|---|---|---|---|"]
        for e in exclusions:
            lines.append(f"| {e.finding} | {e.source_tool or '*'} -> {e.export_tool or '*'} | `{e.case_id or '*'}` | "
                         f"{', '.join(e.metrics) if e.metrics else 'all'} | {e.reason} |")
        n_excl = sum(1 for row in rows if row["exclusion"])
        lines += ["", f"{n_excl} records are affected (see `inventory_residuals.csv`, column `exclusion`)."]
    else:
        lines.append("None.")
    lines += ["", "## New tolerances", "",
              "| Route class | Metric | n used | n excl. | max observed | × k | 1-2-5 | floor | **tau** | "
              "max over λ | tau if λ included |",
              "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for route_class, entry in proposal.items():
        for metric in NEW_METRICS:
            item = entry.get(metric, {})
            if item.get("tau") is None:
                lines.append(f"| {route_class} | {metric} | {item.get('n_used', 0)} | - | - | - | - | - | "
                             f"**n/a** ({item.get('reason')}) | - | - |")
                continue
            lines.append(
                f"| {route_class} | {metric} | {item['n_used']} | {item['n_excluded']} | {_fmt(item['max_observed'])} | "
                f"{_fmt(item['max_x_k'])} | {_fmt(item['rounded_125'])} | {_fmt(item['solver_floor'])} | "
                f"**{_fmt(item['tau'])}**{' (floor)' if item['floor_binding'] else ''} | "
                f"{_fmt(item.get('max_over_lambda'))} | {_fmt(item.get('tau_if_lambda_included'))} |")
    lines += ["", "## Retrospective: the same rule applied to the existing tolerances", "",
              "| Route class | Metric | n used | max observed | rule gives | current | current / rule |",
              "|---|---|---:|---:|---:|---:|---:|"]
    for route_class, entry in proposal.items():
        for metric in RETROSPECTIVE_METRICS:
            item = entry.get(metric, {})
            if item.get("tau") is None:
                lines.append(f"| {route_class} | {metric} | 0 | - | n/a | - | - |")
                continue
            lines.append(f"| {route_class} | {metric} | {item['n_used']} | {_fmt(item['max_observed'])} | "
                         f"{_fmt(item['tau'])} | {_fmt(item['current'])} | {_fmt(item['current_over_rule'])} |")
    lines += ["", "Report only: the existing dS and dV tolerances are kept as defined; this table shows what the "
              "rule would give. `current / rule` > 1: the existing bound is looser than the rule would give. "
              "< 1: the rule would be looser than the existing bound, i.e. some passing records sit within a "
              "factor k of the existing bound.", ""]
    (out_dir / "tolerance_derivation.md").write_text("\n".join(lines) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--report", type=Path, default=REPO_ROOT / "results/study/inventory/validation_report.json")
    parser.add_argument("--exclusions", type=Path, default=None,
                        help="JSON list of {finding, reason, source_tool?, export_tool?, case_id?, model_type?, metrics?}")
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "results/study/calibration")
    parser.add_argument("-k", type=float, default=SAFETY_FACTOR)
    args = parser.parse_args(argv)

    report = json.loads(args.report.read_text())
    exclusions = load_exclusions(args.exclusions)
    rows = residual_rows(report, exclusions)
    stats = statistics(rows)
    proposal = apply_rule(stats, rows, k=args.k)
    write_outputs(rows, stats, proposal, exclusions, args.out, args.report, args.k)
    print(f"wrote {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
