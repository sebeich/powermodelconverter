"""Compare two validation_report.json files record by record.

    python experiments/fault_injection/compare_reports.py OLD.json NEW.json [--out diff.json]

Records are keyed by (case_id, source_tool, export_tool, model_type). For each record the
status, compared points and both residuals are compared. A residual counts as
"equal" when both values are at or below 1e-9 (numerical noise far below every
tolerance) or when they agree to 1e-6 relative.
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from typing import Any

NOISE = 1e-9
REL = 1e-6


def _key(record: dict[str, Any]) -> tuple[str, str, str, str]:
    return (str(record.get("case_id")), str(record.get("source_tool")), str(record.get("export_tool")),
            str(record.get("model_type")))


def _index(records: list[dict[str, Any]]) -> dict[tuple[str, str, str, str], dict[str, Any]]:
    index: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for record in records:
        key = _key(record)
        if key in index:
            raise ValueError(f"duplicate record key {key}")
        index[key] = record
    return index


def _same(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is b
    a, b = float(a), float(b)
    if abs(a) <= NOISE and abs(b) <= NOISE:
        return True
    return math.isclose(a, b, rel_tol=REL, abs_tol=NOISE)


def compare(old: dict[str, Any], new: dict[str, Any]) -> dict[str, Any]:
    old_records = _index(old["records"])
    new_records = _index(new["records"])
    rows = []
    for key in sorted(set(old_records) | set(new_records)):
        o, n = old_records.get(key), new_records.get(key)
        row: dict[str, Any] = {"case_id": key[0], "source_tool": key[1], "export_tool": key[2], "model_type": key[3]}
        if o is None or n is None:
            row["difference"] = "only_in_old" if n is None else "only_in_new"
            rows.append(row)
            continue
        diffs = []
        if o.get("status") != n.get("status"):
            diffs.append(f"status {o.get('status')} -> {n.get('status')}")
        if o.get("compared_points") != n.get("compared_points"):
            diffs.append(f"points {o.get('compared_points')} -> {n.get('compared_points')}")
        for field in ("slack_delta_mva", "max_voltage_delta_pu"):
            if not _same(o.get(field), n.get(field)):
                diffs.append(f"{field} {o.get(field)!r} -> {n.get(field)!r}")
        if diffs:
            row["difference"] = "; ".join(diffs)
            rows.append(row)
    return {
        "summary_old": old.get("summary"),
        "summary_new": new.get("summary"),
        "n_old": len(old_records),
        "n_new": len(new_records),
        "n_differing": len(rows),
        "differences": rows,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("old", type=Path)
    parser.add_argument("new", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    result = compare(json.loads(args.old.read_text()), json.loads(args.new.read_text()))
    text = json.dumps(result, indent=2)
    if args.out:
        args.out.write_text(text + "\n")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
