"""The validation-report gate used by CI."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("check_validation_report",
                                              REPO_ROOT / "scripts/check_validation_report.py")
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)


def _record(status="validated", passed=True, failed=(), case="c"):
    record = {"case_id": case, "source_tool": "a", "export_tool": "b", "status": status, "notes": "n"}
    if status == "validated":
        record["checks"] = {"gate": {"passed": passed, "failed_checks": list(failed)}}
    return record


def test_clean_report_passes():
    assert gate.problems({"records": [_record(), _record(case="d")]}, min_validated=2) == []


def test_failed_record_is_reported():
    found = gate.problems({"records": [_record(), _record(status="failed", case="bad")]})
    assert len(found) == 1 and found[0].startswith("failed: bad")


def test_failed_check_gate_is_reported():
    found = gate.problems({"records": [_record(passed=False, failed=["dY", "dS_br"], case="x")]})
    assert found == ["check gate: x (a -> b): dY, dS_br"]


def test_missing_input_does_not_fail_but_counts_against_minimum():
    report = {"records": [_record(), _record(status="not_validated", case="other")]}
    assert gate.problems(report) == []
    assert gate.problems(report, min_validated=2) == ["only 1 validated records, expected at least 2"]


def test_record_without_certificate_is_not_a_failure():
    record = _record()
    del record["checks"]
    assert gate.problems({"records": [record]}) == []


def test_main_exit_codes(tmp_path, capsys):
    good, bad = tmp_path / "good.json", tmp_path / "bad.json"
    good.write_text(json.dumps({"records": [_record(), _record(status="not_validated", case="other")]}))
    bad.write_text(json.dumps({"records": [_record(passed=False, failed=["dV"])]}))
    assert gate.main([str(good), "--min-validated", "1"]) == 0
    assert "not validated: other" in capsys.readouterr().out
    assert gate.main([str(bad)]) == 1
    assert "check gate" in capsys.readouterr().err
    assert gate.main([str(REPO_ROOT / "docs/validation_report.json")]) in (0, 1)  # parses the shipped report
