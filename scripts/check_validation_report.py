"""Gate on a validation report: every validated route passes every gating check.

    python scripts/check_validation_report.py <validation_report.json> [--min-validated N]

Exits non-zero, listing the offending records, when
- a record has status ``failed``,
- a validated record carries a check certificate whose gate did not pass, or
- fewer than ``--min-validated`` records are validated (catches routes that
  silently stop running).

Records that were not validated because an input is missing (``not_validated``)
are listed but do not fail the gate.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any


def _label(record: dict[str, Any]) -> str:
    return f"{record.get('case_id')} ({record.get('source_tool')} -> {record.get('export_tool')})"


def problems(report: dict[str, Any], min_validated: int = 0) -> list[str]:
    """Human-readable reasons the report fails the gate; empty when it passes."""
    records = report.get("records", [])
    found: list[str] = []
    validated = 0
    for record in records:
        status = record.get("status")
        if status == "failed":
            found.append(f"failed: {_label(record)}: {str(record.get('notes') or '')[:200]}")
            continue
        if status != "validated":
            continue
        validated += 1
        gate = (record.get("checks") or {}).get("gate")
        if gate is not None and not gate.get("passed", False):
            failed = ", ".join(gate.get("failed_checks") or []) or "unknown"
            found.append(f"check gate: {_label(record)}: {failed}")
    if validated < min_validated:
        found.append(f"only {validated} validated records, expected at least {min_validated}")
    return found


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("report", type=Path)
    parser.add_argument("--min-validated", type=int, default=0)
    args = parser.parse_args(argv)
    report = json.loads(args.report.read_text())
    records = report.get("records", [])
    counts: dict[str, int] = {}
    for record in records:
        counts[str(record.get("status"))] = counts.get(str(record.get("status")), 0) + 1
    print(f"{len(records)} records: " + ", ".join(f"{k} {v}" for k, v in sorted(counts.items())))
    for record in records:
        if record.get("status") == "not_validated":
            print(f"not validated: {_label(record)}: {str(record.get('notes') or '')[:160]}")
    found = problems(report, args.min_validated)
    for line in found:
        print(line, file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    raise SystemExit(main())
