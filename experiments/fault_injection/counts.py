"""Inventory counts: records by status and route class, old (dS/dV) vs new (all checks) gating.

    python experiments/fault_injection/counts.py --report .../validation_report.json \\
        [--baseline .../older_validation_report.json] --out results/study/counts

Per report:
- records by status, model type, route class and check class;
- gating: validated on dS and dV (the existing verdict) and passing every gating
  check (dS, dV, dS_br, dY, dY_shunt, dY_zero_line), with the records that pass the first but
  not the second;
- per check: pass / fail / n/a, and the n/a reasons grouped;
- several-operating-point summary statuses;
- reasons of the records that were not validated.
With ``--baseline``: the same counts for the baseline and the records whose
status differs between the two reports.
"""

from __future__ import annotations

import argparse
import json
import re
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

GATING = ("dS", "dV", "dS_br", "dY", "dY_shunt", "dY_zero_line")


def _key(record: dict[str, Any]) -> tuple[str, str, str, str]:
    return record["case_id"], record["source_tool"], record["export_tool"], record["model_type"]


def _reason(text: Any) -> str:
    """An n/a or skip reason with case-specific numbers and paths removed, for grouping."""
    text = re.sub(r"'[^']*'|\"[^\"]*\"", "'…'", str(text or ""))
    text = re.sub(r"/\S+", "<path>", text)
    text = re.sub(r"\d+(\.\d+)?(e-?\d+)?", "#", text)
    return text.strip()[:160]


def counts(report: dict[str, Any]) -> dict[str, Any]:
    records = report["records"]
    checks_of = [(r, (r.get("checks") or {})) for r in records]
    out: dict[str, Any] = {
        "records": len(records),
        "by_status": dict(Counter(r["status"] for r in records)),
        "by_model_type": dict(Counter(r["model_type"] for r in records)),
        "by_route_class": dict(Counter(c.get("route_class") or "-" for _, c in checks_of)),
        "by_check_class": dict(Counter(c.get("check_class") or "-" for _, c in checks_of)),
    }
    validated = [(r, c) for r, c in checks_of if r["status"] == "validated"]
    has_gate = [(r, c) for r, c in validated if (c.get("gate") or {}).get("passed") is not None]
    passing_all = [(r, c) for r, c in has_gate if c["gate"]["passed"]]
    out["gating"] = {
        "validated_dS_dV": len(validated),
        "with_certificate": len(has_gate),
        "passing_all_gating_checks": len(passing_all),
        "validated_but_failing_new_checks": [
            {"record": list(_key(r)), "failed_checks": c["gate"].get("failed_checks", [])}
            for r, c in has_gate if not c["gate"]["passed"]],
        "validated_with_not_applicable_checks": dict(Counter(
            name for _, c in has_gate for name in (c["gate"].get("not_applicable_checks") or []))),
    }
    per_check: dict[str, Counter] = defaultdict(Counter)
    na_reasons: dict[str, Counter] = defaultdict(Counter)
    for r, c in checks_of:
        for name in GATING:
            check = (c.get("checks") or {}).get(name)
            if check is None:
                per_check[name]["absent"] += 1
                continue
            per_check[name][check.get("status") or "-"] += 1
            if check.get("status") == "n/a":
                na_reasons[name][_reason(check.get("na_reason"))] += 1
    out["per_check"] = {name: dict(per_check[name]) for name in GATING}
    out["not_applicable_reasons"] = {name: dict(na_reasons[name].most_common()) for name in GATING if na_reasons[name]}
    multi = Counter()
    for r in records:
        summary = (r.get("multi_op") or {}).get("summary") or {}
        statuses = {s.get("status") for s in summary.values() if isinstance(s, dict)}
        multi["fail" if "fail" in statuses else "pass" if statuses == {"pass"} or statuses <= {"pass", "n/a"} and
              "pass" in statuses else "n/a" if statuses else "absent"] += 1
    out["multi_operating_point"] = dict(multi)
    out["not_validated_reasons"] = dict(Counter(_reason(r.get("notes")) for r in records
                                                if r["status"] == "not_validated"))
    out["failed_records"] = [list(_key(r)) for r in records if r["status"] == "failed"]
    return out


def status_changes(baseline: dict[str, Any], current: dict[str, Any]) -> list[dict[str, Any]]:
    old = {_key(r): r["status"] for r in baseline["records"]}
    new = {_key(r): r["status"] for r in current["records"]}
    rows = []
    for key in sorted(set(old) | set(new)):
        if old.get(key) != new.get(key):
            rows.append({"record": list(key), "baseline": old.get(key), "current": new.get(key)})
    return rows


def write_markdown(result: dict[str, Any], path: Path) -> None:
    current = result["current"]
    lines = ["# Inventory counts", "", f"Records: {current['records']}", "",
             "| status | current |" + (" baseline |" if "baseline" in result else ""),
             "|---|---:|" + ("---:|" if "baseline" in result else "")]
    statuses = sorted(set(current["by_status"]) | set((result.get("baseline") or {}).get("by_status", {})))
    for status in statuses:
        row = f"| {status} | {current['by_status'].get(status, 0)} |"
        if "baseline" in result:
            row += f" {result['baseline']['by_status'].get(status, 0)} |"
        lines.append(row)
    gating = current["gating"]
    lines += ["", "## Gating", "",
              f"- validated on dS and dV: {gating['validated_dS_dV']}",
              f"- with a check certificate: {gating['with_certificate']}",
              f"- passing every gating check ({', '.join(GATING)}): {gating['passing_all_gating_checks']}",
              f"- validated on dS/dV but failing a new check: {len(gating['validated_but_failing_new_checks'])}"]
    lines += [f"  - {' / '.join(item['record'])}: {', '.join(item['failed_checks'])}"
              for item in gating["validated_but_failing_new_checks"]]
    lines += ["", "## Per check", "", "| check | " + " | ".join(("pass", "fail", "n/a", "absent")) + " |",
              "|---|---:|---:|---:|---:|"]
    for name, statuses_ in current["per_check"].items():
        lines.append(f"| {name} | " + " | ".join(str(statuses_.get(s, 0)) for s in ("pass", "fail", "n/a", "absent"))
                     + " |")
    if current["not_applicable_reasons"]:
        lines += ["", "## Not-applicable reasons", ""]
        for name, reasons in current["not_applicable_reasons"].items():
            lines += [f"- {name}: {count} x {reason}" for reason, count in reasons.items()]
    lines += ["", "## Several operating points", "", ", ".join(f"{k}: {v}" for k, v in
                                                               sorted(current["multi_operating_point"].items()))]
    if current["not_validated_reasons"]:
        lines += ["", "## Not validated", ""] + [f"- {count} x {reason}" for reason, count in
                                                 current["not_validated_reasons"].items()]
    if result.get("status_changes"):
        lines += ["", "## Status changes against the baseline", ""]
        lines += [f"- {' / '.join(c['record'])}: {c['baseline']} -> {c['current']}" for c in result["status_changes"]]
    path.write_text("\n".join(lines) + "\n")


def main(argv: list[str] | None = None) -> int:
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--report", type=Path, default=root / "results/study/inventory/validation_report.json")
    parser.add_argument("--baseline", type=Path, default=None)
    parser.add_argument("--out", type=Path, default=root / "results/study/counts")
    args = parser.parse_args(argv)
    current = json.loads(args.report.read_text())
    result: dict[str, Any] = {"report": str(args.report), "current": counts(current)}
    if args.baseline is not None:
        baseline = json.loads(args.baseline.read_text())
        result["baseline_report"] = str(args.baseline)
        result["baseline"] = counts(baseline)
        result["status_changes"] = status_changes(baseline, current)
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "inventory_counts.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    write_markdown(result, args.out / "inventory_counts.md")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
