"""Tests for the OpenDSS/PMD tolerance study helpers (no solver runs)."""

from __future__ import annotations

import pytest

from experiments.fault_injection import tolerance_study as ts


def _record(case, source, export, model, ds, dv, route_class=None, status="validated"):
    return {"case_id": case, "source_tool": source, "export_tool": export, "model_type": model,
            "slack_delta_mva": ds, "max_voltage_delta_pu": dv, "status": status,
            "checks": {"route_class": route_class} if route_class else {}}


def test_opendss_balanced_slack_pairs_before_and_after():
    before = {"records": [_record("core_bal_ring_4bus", "matpower", "opendss", "balanced", 0.106, 4e-5)]}
    after = {"records": [_record("core_bal_ring_4bus", "matpower", "opendss", "balanced", 2.9e-5, 4e-5),
                         _record("x", "pandapower", "opendss", "unbalanced_3ph", 1e-5, 1e-4)]}
    rows = ts.opendss_balanced_slack(before, after, 0.11)
    assert len(rows) == 1 and rows[0]["dS_before"] == 0.106
    assert rows[0]["ratio_after"] == pytest.approx(2.9e-5 / 0.11) and rows[0]["buses"] == 4


def test_unbalanced_voltage_sorted_by_ratio():
    report = {"records": [_record("a", "p", "o", "unbalanced_3ph", 0, 4e-4, "opendss_unbalanced"),
                          _record("b", "p", "o", "unbalanced_3ph", 0, 8e-4, "opendss_unbalanced"),
                          _record("c", "p", "o", "unbalanced_3ph", 0, 9e-4, "opendss_unbalanced", status="failed"),
                          _record("d", "p", "m", "balanced", 0, 1e-4, "balanced")]}
    rows = ts.unbalanced_voltage(report, {"opendss_unbalanced": 1.6e-3})
    assert [r["case_id"] for r in rows] == ["b", "a"] and rows[0]["ratio"] == pytest.approx(0.5)


def test_max_delta_and_node_voltages():
    payload = {"node_results": {"A.1": {"vm_pu_real": 1.0, "vm_pu_imag": 0.0}}}
    assert ts._node_voltages(payload) == {"a.1": 1 + 0j}
    assert ts._max_delta({"a": 1 + 0j, "b": 1j}, {"a": 1.1 + 0j}) == pytest.approx(0.1)
    assert ts._max_delta({"a": 1}, {"b": 1}) is None


def test_report_is_written(tmp_path):
    ts.write_report([], [], [{"case_id": "x", "error": "boom"}], tmp_path)
    assert "boom" in (tmp_path / "tolerance_study.md").read_text()
