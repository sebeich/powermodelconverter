"""Unit tests for the check columns and helpers added to scripts/generate_validation_report.py."""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

import pandapower as pp
import pytest

from powermodelconverter.core.model import CanonicalCase
from powermodelconverter.validation.result import ValidationResult
from test_checks_core import ring_4bus

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


@pytest.fixture(scope="module")
def report():
    if str(SCRIPTS) not in sys.path:
        sys.path.insert(0, str(SCRIPTS))
    return importlib.import_module("generate_validation_report")


def _result(status="validated", checks=None, notes=""):
    result = ValidationResult(case_id="c", passed=status == "validated", slack_delta_mva=1e-6,
                              max_voltage_delta_pu=1e-7, details={"compared_buses": 3}, status=status, notes=notes)
    if checks is not None:
        result.checks = checks
    return result


def _certificate():
    return {"route_class": "balanced", "gate": {"passed": True},
            "checks": {"dS_br": {"value": 1e-7, "status": "pass", "na_reason": None,
                                 "details": {"n_branch_points": 8}},
                       "dY": {"value": None, "status": "n/a", "na_reason": "no extractor",
                              "details": {"n_struct": 0, "dY_shunt_rel": 1e-11}}}}


def test_validation_record_carries_the_certificate_and_explains_missing_ones(report):
    record = report.validation_record(case_id="c", source_tool="a", export_tool="b", model_type="balanced",
                                      result=_result(checks=_certificate()), notes="n", multi_op={"summary": {}})
    assert record.checks["route_class"] == "balanced" and record.multi_op == {"summary": {}}
    unwired = report.validation_record(case_id="c", source_tool="a", export_tool="b", model_type="balanced",
                                       result=_result(), notes="n")
    assert "not wired" in unwired.checks["na_reason"] and unwired.multi_op is None
    pending = report.validation_record(case_id="c", source_tool="a", export_tool="b", model_type="balanced",
                                       result=_result(status="pending", notes="vector group"), notes="n")
    assert pending.checks["na_reason"] == "route pending: vector group"


def test_check_cell_and_table(report):
    record = report.validation_record(case_id="c", source_tool="a", export_tool="b", model_type="balanced",
                                      result=_result(checks=_certificate()), notes="n")
    assert report.check_cell(record, "dS_br") == ("1e-07", "pass")
    assert report.check_cell(record, "dY") == ("-", "n/a (no extractor)")
    assert report.check_cell(record, "missing")[1].startswith("n/a (")
    lines = report.render_checks_table([record])
    assert lines[2].startswith("| Source | Export | Case |")
    assert lines[-1].startswith("| a | b | c | 1e-07 | pass | 8 | - | n/a (no extractor) | 0 | - | n/a (")


def test_markdown_contains_the_checks_section(report):
    record = report.validation_record(case_id="c", source_tool="a", export_tool="b", model_type="balanced",
                                      result=_result(checks=_certificate()), notes="n")
    text = report.render_markdown(report.build_summary([record]), [record])
    assert "## Branch-Flow and Admittance-Matrix Checks" in text


def test_lambda_dir(report, tmp_path):
    path = report._lambda_dir(tmp_path, 0.25)
    assert path == tmp_path / "lambda_0.25" and path.is_dir()
    assert report._lambda_dir(tmp_path, 0.25) == path  # idempotent


def test_run_multi_op_is_off_by_default_and_runs_when_enabled(report, monkeypatch):
    case = CanonicalCase.from_pandapower(case_id="ring", source_format="pandapower", net=ring_4bus())
    base = _result(checks={"checks": {"dS": {"status": "pass", "value": 0.0, "ratio": 0.0}}})
    monkeypatch.setattr(report, "MULTI_OP_ENABLED", False)
    assert report.run_multi_op(base, lambda lam: base, case, three_phase=False) is None
    monkeypatch.setattr(report, "MULTI_OP_ENABLED", True)
    seen = []
    summary = report.run_multi_op(base, lambda lam: seen.append(lam) or base, case, three_phase=False)
    assert seen == [0.25, 1.25] and summary["summary"]["dS"]["status"] == "pass"


def test_reimported_bus_names_maps_by_position_only_when_names_differ(report):
    reference = ring_4bus()
    same = CanonicalCase.from_pandapower(case_id="r", source_format="cgmes", net=ring_4bus())
    assert report._reimported_bus_names(reference, same) == {}
    renamed_net = ring_4bus()
    renamed_net.bus["name"] = [f"mrid{i}" for i in range(4)]
    renamed = CanonicalCase.from_pandapower(case_id="r", source_format="cgmes", net=renamed_net)
    assert report._reimported_bus_names(reference, renamed) == {f"b{i}": f"mrid{i}" for i in range(4)}
    shorter_net = pp.create_empty_network()
    for i in range(3):
        pp.create_bus(shorter_net, 110, name=f"m{i}")
    shorter = CanonicalCase.from_pandapower(case_id="r", source_format="cgmes", net=shorter_net)
    assert report._reimported_bus_names(reference, shorter) == {}


def test_core_route_tasks_cover_the_grid_in_report_order(report):
    tasks = report.core_route_tasks()
    n_bal = len(report.BALANCED_SOURCE_TOOLS) * len(report.build_balanced_core_cases()) * len(report.BALANCED_EXPORT_TOOLS)
    n_unb = (len(report.UNBALANCED_SOURCE_TOOLS) * len(report.build_unbalanced_core_cases())
             * len(report.UNBALANCED_EXPORT_TOOLS))
    assert len(tasks) == n_bal + n_unb == len(set(tasks))
    assert tasks[0] == ("balanced", report.BALANCED_SOURCE_TOOLS[0], 0, report.BALANCED_EXPORT_TOOLS[0])
    assert tasks[n_bal][0] == "unbalanced"


def test_parallel_core_routes_equal_sequential(report, tmp_path, monkeypatch):
    tasks = [("balanced", "pandapower", 0, "pandapower"), ("balanced", "matpower", 1, "pandapower"),
             ("balanced", "pandapower", 2, "pypsa"), ("unbalanced", "pandapower", 0, "pandapower")]
    monkeypatch.setenv("PMC_WORKERS", "1")
    sequential = report.run_core_routes(tasks, tmp_path / "seq")
    monkeypatch.setenv("PMC_WORKERS", "3")
    parallel = report.run_core_routes(tasks, tmp_path / "par")
    def comparable(rows):
        return [(r.case_id, r.source_tool, r.export_tool, r.status, r.slack_delta_mva, r.max_voltage_delta_pu,
                 key, (r.checks or {}).get("checks", {}).get("dY", {}).get("value")) for r, key, _ in rows]
    assert comparable(sequential) == comparable(parallel)
    assert sequential[0][1] is not None and sequential[2][1] is None  # one diagnostic per (case, source)


def test_multi_op_helpers_scale_the_source_and_run_the_route(report, tmp_path, monkeypatch):
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    monkeypatch.setattr(report, "MULTI_OP_ENABLED", True)
    case = CanonicalCase.from_pandapower(case_id="ring", source_format="pandapower", net=ring_4bus())
    seen = []

    def route(scaled, directory):
        seen.append((round(float(PandapowerAdapter().to_net(scaled).load.p_mw.sum()), 9), directory.name))
        return _result(checks=_certificate())

    base_load = float(ring_4bus().load.p_mw.sum())
    multi = report.hub_multi_op(_result(checks=_certificate()), case, route, tmp_path / "hub")
    assert sorted(seen) == sorted([(round(0.25 * base_load, 9), "lambda_0.25"), (round(1.25 * base_load, 9), "lambda_1.25")])
    assert set(multi["per_lambda"]) == {"1.0", "0.25", "1.25"}

    source = tmp_path / "src.txt"
    source.write_text("1")
    scaled_files = []

    def scale(src, lam, destination):
        destination.write_text(str(lam))

    def file_route(path, directory):
        scaled_files.append(path.read_text())
        return _result(checks=_certificate())

    def solve(path):
        if path.read_text() == "1.25":
            raise RuntimeError("diverged")

    multi = report.file_multi_op(_result(checks=_certificate()), source, scale, file_route, solve, tmp_path / "file")
    assert scaled_files == ["0.25"]  # 1.25: the source does not converge, so the route is not run
    assert multi["per_lambda"]["1.25"]["dS"]["na_reason"] == "source side does not converge at this lambda"
    assert multi["per_lambda"]["0.25"]["dS_br"]["status"] == "pass"


def test_multi_op_helpers_are_off_without_the_switch(report, monkeypatch):
    monkeypatch.setattr(report, "MULTI_OP_ENABLED", False)
    assert report.multi_op_not_applicable("why") is None
    assert report.multi_op_record(_result(), lambda lam: None, None) is None
    monkeypatch.setattr(report, "MULTI_OP_ENABLED", True)
    na = report.multi_op_not_applicable("no scaling")
    assert na["na_reason"] == "no scaling" and na["summary"]["dV"]["status"] == "n/a"


def test_validation_record_accepts_a_multi_op_callable(report):
    record = report.validation_record(case_id="c", source_tool="pandapower", export_tool="pandapower",
                                      model_type="balanced", result=_result(checks=_certificate()), notes="",
                                      multi_op=lambda result: {"from": result.case_id})
    assert record.multi_op == {"from": "c"}


def test_record_is_failed_when_an_applicable_check_fails(report):
    from powermodelconverter.checks import routes
    from test_checks_routes import _mismatched_state, _state

    result = routes.attach(_result(), route_class="balanced", reference=_state(), candidate=_mismatched_state())
    record = report.validation_record(case_id="c", source_tool="a", export_tool="b", model_type="balanced",
                                      result=result, notes="n")
    assert record.status == "failed"
    assert record.checks["gate"]["passed"] is False

    result = routes.attach(_result(), route_class="balanced", reference=_state(), candidate=_state())
    record = report.validation_record(case_id="c", source_tool="a", export_tool="b", model_type="balanced",
                                      result=result, notes="n")
    assert record.status == "validated"
