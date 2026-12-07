"""Run the validation inventory with the branch-flow, Y-bus and several-operating-point checks.

Runs ``scripts/generate_validation_report.py`` with the report redirected to
``results/study/<label>/`` (the committed ``docs/`` report is not touched) and
the several-operating-point check enabled, then flattens every route's certificate into
``inventory_checks.csv``: one row per route with each check's value,
tolerance, ratio, status and na_reason, plus the multi-operating-point summary.
Provenance goes into ``provenance.json`` next to it.
"""

from __future__ import annotations

import csv
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]

CHECK_NAMES = ("dS", "dV", "dS_br", "dY", "dY_shunt", "dY_zero_line")
DETAIL_FIELDS = {
    "dS_br": ("dS_br_rel", "dP_loss", "n_branch_points", "n_unmatched_reference", "n_unmatched_candidate"),
    "dY": ("dY_abs", "dY_diag_rel", "dY_offdiag_rel", "n_struct", "n_common_nodes", "dY_argmax", "dY_shunt_rel",
           "dY_shunt_argmax"),
}


def run_inventory(out_dir: Path, *, multi_op: bool = True) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, "PMC_REPORT_DIR": str(out_dir), "PMC_MULTI_OP": "1" if multi_op else "0"}
    started = time.monotonic()
    log_path = out_dir / "generate_validation_report.log"
    with log_path.open("w") as log:
        completed = subprocess.run([sys.executable, str(REPO_ROOT / "scripts/generate_validation_report.py")],
                                   cwd=REPO_ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, check=False)
    elapsed = time.monotonic() - started
    if completed.returncode != 0:
        raise SystemExit(f"report generation failed (exit {completed.returncode}), see {log_path}")
    report = json.loads((out_dir / "validation_report.json").read_text())
    csv_path = write_checks_csv(report["records"], out_dir / "inventory_checks.csv")
    return {"elapsed_seconds": elapsed, "records": len(report["records"]), "csv": str(csv_path)}


def _flat(value: Any) -> Any:
    if isinstance(value, (list, tuple)):
        return "|".join(str(v) for v in value)
    return value


def write_checks_csv(records: list[dict[str, Any]], path: Path) -> Path:
    columns = ["case_id", "source_tool", "export_tool", "model_type", "status", "route_class", "check_class",
               "gate_passed",
               "failed_checks", "na_checks", "reference_side", "candidate_side"]
    for name in CHECK_NAMES:
        columns += [f"{name}_value", f"{name}_tolerance", f"{name}_ratio", f"{name}_status", f"{name}_na_reason"]
        columns += [f"{name}_{field}" if not field.startswith(name) else field for field in DETAIL_FIELDS.get(name, ())]
    for name in ("dS", "dV", "dS_br"):
        columns += [f"multi_op_{name}_max_ratio", f"multi_op_{name}_max_value", f"multi_op_{name}_status"]
    columns += ["multi_op_lambda_0.25", "multi_op_lambda_1.25"]

    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for record in records:
            certificate = record.get("checks") or {}
            checks = certificate.get("checks") or {}
            gate = certificate.get("gate") or {}
            row: dict[str, Any] = {key: record.get(key) for key in ("case_id", "source_tool", "export_tool",
                                                                   "model_type", "status")}
            row.update({
                "route_class": certificate.get("route_class"),
                "check_class": certificate.get("check_class"),
                "gate_passed": gate.get("passed"),
                "failed_checks": _flat(gate.get("failed_checks", [])),
                "na_checks": _flat(gate.get("not_applicable_checks", [])),
                "reference_side": certificate.get("reference_side"),
                "candidate_side": certificate.get("candidate_side"),
            })
            for name in CHECK_NAMES:
                outcome = checks.get(name)
                if outcome is None:
                    row[f"{name}_status"] = "n/a"
                    row[f"{name}_na_reason"] = certificate.get("na_reason", "check not evaluated")
                    continue
                for key in ("value", "tolerance", "ratio", "status", "na_reason"):
                    row[f"{name}_{key}"] = outcome.get(key)
                details = outcome.get("details") or {}
                for field in DETAIL_FIELDS.get(name, ()):
                    column = field if field.startswith(name) else f"{name}_{field}"
                    row[column] = _flat(details.get(field))
            multi = record.get("multi_op") or {}
            for name, summary in (multi.get("summary") or {}).items():
                for key in ("max_ratio", "max_value", "status"):
                    row[f"multi_op_{name}_{key}"] = summary.get(key)
            for lam in ("0.25", "1.25"):
                entry = (multi.get("per_lambda") or {}).get(lam)
                if entry:
                    row[f"multi_op_lambda_{lam}"] = json.dumps(
                        {name: [v.get("status"), v.get("value")] for name, v in entry.items()})
            writer.writerow(row)
    return path


__all__ = ["run_inventory", "write_checks_csv"]
