"""Unit tests for the experiment scripts (calibration, inventory export, runner, report comparison)."""

from __future__ import annotations

import csv
import json
import math
import subprocess
from pathlib import Path

import pytest

from experiments.fault_injection import calibrate, compare_reports, inventory, run


# --------------------------------------------------------------------------- synthetic reports


def _check(value, status="n/a", tolerance=None, na_reason="tolerance not calibrated yet", details=None):
    return {"value": value, "status": status, "tolerance": tolerance, "ratio": None, "na_reason": na_reason,
            "details": details or {}}


def _record(case_id, source="pandapower", export="matpower", route_class="balanced", status="validated",
            ds=1e-7, dv=1e-8, dsbr=1e-7, dy=1e-12, shunt=1e-11, multi=None):
    checks = {
        "dS": _check(ds, "pass", 1e-3, None),
        "dV": _check(dv, "pass", 1e-3, None),
        "dS_br": _check(dsbr, details={"dS_br_rel": dsbr / 10, "dP_loss": dsbr / 100, "n_branch_points": 4,
                                       "n_unmatched_reference": 0, "n_unmatched_candidate": 0}),
        "dY": _check(dy, details={"dY_abs": dy, "dY_diag_rel": dy, "dY_offdiag_rel": dy / 2, "n_struct": 0,
                                  "n_common_nodes": 4, "dY_argmax": ["a", "b"], "dY_shunt_rel": shunt,
                                  "dY_shunt_argmax": "a"}),
        "dY_shunt": _check(shunt, details={"dY_shunt_argmax": "a"}),
    }
    record = {"case_id": case_id, "source_tool": source, "export_tool": export, "model_type": "balanced",
              "status": status, "slack_delta_mva": ds, "max_voltage_delta_pu": dv, "compared_points": 4,
              "checks": {"route_class": route_class, "checks": checks, "gate": {"passed": True, "failed_checks": [],
                                                                               "not_applicable_checks": ["dS_br", "dY"]},
                         "reference_side": "pandapower", "candidate_side": export}}
    if multi is not None:
        record["multi_op"] = multi
    return record


def _report(*records):
    return {"summary": {"validated_routes": len(records)}, "records": list(records)}


# --------------------------------------------------------------------------- calibrate


@pytest.mark.parametrize("value, expected", [(1, 1), (1.01, 2), (2, 2), (2.5, 5), (5, 5), (5.0001, 10),
                                             (0.0123, 0.02), (3e-7, 5e-7), (9.9e-3, 1e-2), (0.11, 0.2)])
def test_round_up_125(value, expected):
    assert calibrate.round_up_125(value) == pytest.approx(expected, rel=1e-12)


def test_round_up_125_passes_through_non_positive_and_non_finite():
    assert calibrate.round_up_125(0.0) == 0.0
    assert calibrate.round_up_125(-1.0) == -1.0
    assert math.isinf(calibrate.round_up_125(math.inf))


def test_tool_and_record_floors():
    assert calibrate.tool_floor("opendss", "voltage") == 1e-4
    assert calibrate.tool_floor("pm.jl", "power") == calibrate.SOLVER_FLOORS["matpower"]["power"]
    assert calibrate.tool_floor("unknown", "power") == calibrate.SOLVER_FLOORS["pandapower"]["power"]
    record = {"source_tool": "pandapower", "export_tool": "opendss"}
    assert calibrate.record_floor(record, "dS_br") == 1e-4
    assert calibrate.record_floor(record, "dV") == 1e-4
    assert calibrate.record_floor(record, "dY_rel") == calibrate.Y_FLOOR == 1e-10
    assert calibrate.record_floor(record, "dY_shunt_rel") == calibrate.Y_FLOOR
    assert calibrate.record_floor(record, "dS_br_rel") == 0.0
    assert calibrate.record_floor({"source_tool": "pandapower", "export_tool": "pandapower"}, "dS") == 1e-8


def test_exclusion_matching_and_loading(tmp_path):
    exclusion = calibrate.Exclusion(finding="F", reason="r", export_tool="opendss", case_id="^core_")
    assert exclusion.matches({"source_tool": "x", "export_tool": "opendss", "model_type": "b", "case_id": "core_1"})
    assert not exclusion.matches({"source_tool": "x", "export_tool": "opendss", "model_type": "b", "case_id": "c1"})
    assert not exclusion.matches({"source_tool": "x", "export_tool": "pypsa", "model_type": "b", "case_id": "core_1"})
    by_type = calibrate.Exclusion(finding="F", reason="r", model_type="unbalanced_3ph", source_tool="pandapower")
    assert not by_type.matches({"source_tool": "pandapower", "export_tool": "x", "model_type": "balanced",
                                "case_id": "c"})
    assert calibrate.load_exclusions(None) == []
    assert calibrate.load_exclusions(tmp_path / "missing.json") == []
    good = tmp_path / "ok.json"
    good.write_text(json.dumps([{"finding": "F1", "reason": "r", "export_tool": "opendss", "metrics": ["dY_rel"]}]))
    loaded = calibrate.load_exclusions(good)
    assert loaded[0].metrics == ("dY_rel",) and loaded[0].export_tool == "opendss"
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps([{"finding": "F1", "export_tool": "opendss"}]))
    with pytest.raises(SystemExit):
        calibrate.load_exclusions(bad)


def test_number_conversion():
    assert calibrate._number("1.5") == 1.5
    assert calibrate._number(None) is None and calibrate._number(True) is None
    assert calibrate._number("x") is None and calibrate._number(math.inf) is None


def test_percentile():
    assert calibrate._percentile([3.0], 0.95) == 3.0
    assert calibrate._percentile([1.0, 2.0, 3.0, 4.0, 5.0], 0.5) == 3.0
    assert calibrate._percentile([0.0, 10.0], 0.95) == pytest.approx(9.5)


def test_residual_rows_inclusion_statistics_and_rule():
    multi = {"summary": {"dS": {"max_value": 3e-7}, "dV": {"max_value": 2e-8}, "dS_br": {"max_value": 4e-6}}}
    report = _report(
        _record("a", dsbr=1e-7, dy=1e-12, multi=multi),
        _record("b", dsbr=3e-7, dy=2.5e-12),
        _record("c", dsbr=9.0, dy=0.5),  # excluded below
        _record("d", status="failed", dsbr=50.0, dy=0.9),  # not passing: never calibrates
    )
    exclusions = [calibrate.Exclusion(finding="F9", reason="known defect", case_id="^c$")]
    rows = calibrate.residual_rows(report, exclusions)
    assert [r["case_id"] for r in rows] == ["a", "b", "c", "d"]
    assert rows[2]["excluded_metrics"] == "all" and rows[2]["exclusion"] == "F9: known defect"
    assert rows[0]["dS_ratio_current"] == pytest.approx(1e-7 / 1e-3)
    assert rows[0]["dS_br_max_over_lambda"] == 4e-6 and rows[1]["dS_br_max_over_lambda"] is None
    assert rows[0]["n_struct"] == 0 and rows[0]["n_branch_points"] == 4
    assert calibrate.included(rows[0], "dS_br") and not calibrate.included(rows[2], "dS_br")
    assert not calibrate.included(rows[3], "dS_br")

    stats = calibrate.statistics(rows)
    dsbr = next(s for s in stats if s["metric"] == "dS_br")
    assert (dsbr["n_records"], dsbr["n_used"], dsbr["n_excluded"]) == (4, 2, 1)
    assert dsbr["max"] == 3e-7 and dsbr["max_over_lambda"] == 4e-6

    proposal = calibrate.apply_rule(stats, rows)["balanced"]
    # max 3e-7 x 10 = 3e-6 -> 5e-6; floor for pandapower <-> matpower is 1e-6 MVA
    assert proposal["dS_br"]["rounded_125"] == pytest.approx(5e-6)
    assert proposal["dS_br"]["tau"] == pytest.approx(5e-6) and not proposal["dS_br"]["floor_binding"]
    assert proposal["dS_br"]["tau_if_lambda_included"] == pytest.approx(5e-5)
    # max 2.5e-12 x 10 = 2.5e-11 -> 5e-11, below the 1e-10 format-precision floor
    assert proposal["dY_rel"]["rounded_125"] == pytest.approx(5e-11)
    assert proposal["dY_rel"]["tau"] == pytest.approx(1e-10) and proposal["dY_rel"]["floor_binding"]
    assert "dY_shunt_rel" in proposal
    # dS: max 1e-7 x 10 = 1e-6 -> 1e-6 = floor; current 1e-3 is 1000x looser than the rule
    assert proposal["dS"]["tau"] == pytest.approx(1e-6)
    assert proposal["dS"]["current_over_rule"] == pytest.approx(1e3)


def test_rule_uses_the_floor_and_reports_empty_classes():
    rows = calibrate.residual_rows(_report(_record("z", source="pandapower", export="pandapower",
                                                    route_class="unbalanced_pp", ds=0.0, dv=0.0, dsbr=0.0, dy=0.0)), [])
    proposal = calibrate.apply_rule(calibrate.statistics(rows), rows)["unbalanced_pp"]
    assert proposal["dS_br"]["tau"] == 1e-8 and proposal["dS_br"]["floor_binding"]
    empty_rows = calibrate.residual_rows(_report(_record("y", status="failed")), [])
    empty = calibrate.apply_rule(calibrate.statistics(empty_rows), empty_rows)["balanced"]
    assert empty["dS_br"]["tau"] is None and "no passing record" in empty["dS_br"]["reason"]


def test_calibrate_main_writes_all_outputs(tmp_path):
    report_path = tmp_path / "report.json"
    report_path.write_text(json.dumps(_report(_record("a"), _record("b", dsbr=2e-7))))
    exclusions = tmp_path / "exclusions.json"
    exclusions.write_text(json.dumps([{"finding": "F1", "reason": "test", "case_id": "^b$"}]))
    out = tmp_path / "out"
    assert calibrate.main(["--report", str(report_path), "--out", str(out), "--exclusions", str(exclusions),
                           "-k", "5"]) == 0
    for name in ("inventory_residuals.csv", "calibration_stats.csv", "proposed_tolerances.json",
                 "tolerance_derivation.md"):
        assert (out / name).exists()
    proposal = json.loads((out / "proposed_tolerances.json").read_text())
    assert proposal["safety_factor"] == 5.0
    assert proposal["route_classes"]["balanced"]["dS_br"]["n_used"] == 1
    text = (out / "tolerance_derivation.md").read_text()
    assert "| F1 |" in text and "1 records are affected" in text
    with (out / "inventory_residuals.csv").open() as handle:
        assert len(list(csv.DictReader(handle))) == 2


# --------------------------------------------------------------------------- inventory export


def test_flat():
    assert inventory._flat(["a", 1]) == "a|1"
    assert inventory._flat(("x",)) == "x"
    assert inventory._flat(3) == 3


def test_write_checks_csv_flattens_certificates_and_multi_op(tmp_path):
    multi = {"summary": {"dS": {"max_ratio": 0.1, "max_value": 1e-4, "status": "pass"}},
             "per_lambda": {"1.25": {"dS": {"status": "pass", "value": 1e-4}}}}
    records = [_record("a", multi=multi),
               {"case_id": "b", "source_tool": "x", "export_tool": "y", "model_type": "balanced", "status": "failed",
                "checks": {"na_reason": "not wired"}}]
    path = inventory.write_checks_csv(records, tmp_path / "checks.csv")
    with path.open() as handle:
        rows = list(csv.DictReader(handle))
    assert rows[0]["dY_n_struct"] == "0" and rows[0]["dS_br_n_branch_points"] == "4"
    assert rows[0]["dY_argmax"] == "a|b" and rows[0]["gate_passed"] == "True"
    assert rows[0]["multi_op_dS_max_ratio"] == "0.1"
    assert json.loads(rows[0]["multi_op_lambda_1.25"]) == {"dS": ["pass", 0.0001]}
    assert rows[1]["dS_br_status"] == "n/a" and rows[1]["dS_br_na_reason"] == "not wired"


def test_run_inventory_redirects_the_report_and_exports_the_checks(tmp_path, monkeypatch):
    seen = {}

    def fake_run(command, cwd, env, stdout, stderr, check):
        seen.update(env=env, command=command)
        Path(env["PMC_REPORT_DIR"], "validation_report.json").write_text(json.dumps(_report(_record("a"))))
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(inventory.subprocess, "run", fake_run)
    summary = inventory.run_inventory(tmp_path / "inv", multi_op=False)
    assert seen["env"]["PMC_MULTI_OP"] == "0" and seen["env"]["PMC_REPORT_DIR"] == str(tmp_path / "inv")
    assert summary["records"] == 1 and Path(summary["csv"]).exists()

    def failing_run(command, cwd, env, stdout, stderr, check):
        return subprocess.CompletedProcess(command, 3)

    monkeypatch.setattr(inventory.subprocess, "run", failing_run)
    with pytest.raises(SystemExit):
        inventory.run_inventory(tmp_path / "inv2")


# --------------------------------------------------------------------------- runner


def test_runner_env_unknown_and_calibrate(tmp_path, monkeypatch, capsys):
    assert run.main(["--experiment", "env"], results_dir=tmp_path) == 0
    env = json.loads((tmp_path / "env.json").read_text())
    assert env["global_seed"] == run.GLOBAL_SEED and "pmc_git" in env
    import experiments.fault_injection.counts as counts_module
    import experiments.fault_injection.roundtrip as roundtrip_module

    seen = []
    monkeypatch.setattr(roundtrip_module, "main", lambda argv: seen.append(("attributes", argv)) or 0)
    monkeypatch.setattr(counts_module, "main", lambda argv: seen.append(("counts", argv)) or 0)
    assert run.main(["--experiment", "attributes"], results_dir=tmp_path) == 0
    assert run.main(["--experiment", "counts", "--baseline", "b.json"], results_dir=tmp_path) == 0
    assert seen == [("attributes", ["--out", str(tmp_path / "attributes")]),
                    ("counts", ["--out", str(tmp_path / "counts"), "--baseline", "b.json"])]
    assert json.loads((tmp_path / "counts" / "provenance.json").read_text())["experiment"] == "counts"

    calls = []
    monkeypatch.setattr(calibrate, "main", lambda argv: calls.append(argv) or 0)
    assert run.main(["--experiment", "calibrate", "-k", "10"], results_dir=tmp_path) == 0
    assert calls == [["--out", str(tmp_path / "calibration"), "-k", "10"]]
    stamp = json.loads((tmp_path / "calibration" / "provenance.json").read_text())
    assert stamp["experiment"] == "calibrate" and stamp["arguments"] == ["-k", "10"]
    with pytest.raises(SystemExit):
        run.main(["--experiment", "nope"], results_dir=tmp_path)


def test_runner_inventory(tmp_path, monkeypatch):
    monkeypatch.setattr(inventory, "run_inventory", lambda out_dir, multi_op: {"records": 0, "out": str(out_dir),
                                                                               "multi_op": multi_op})
    assert run.main(["--experiment", "inventory"], results_dir=tmp_path) == 0
    stamp = json.loads((tmp_path / "inventory" / "provenance.json").read_text())
    assert stamp["multi_op"] is True and stamp["experiment"] == "inventory"


# --------------------------------------------------------------------------- report comparison


def test_same_tolerates_noise_and_relative_rounding():
    assert compare_reports._same(None, None) and not compare_reports._same(None, 0.0)
    assert compare_reports._same(1e-12, -5e-10)
    assert compare_reports._same(1.0, 1.0 + 1e-8)
    assert not compare_reports._same(1.0, 1.001)


def test_compare_reports_and_main(tmp_path, capsys):
    old = _report(_record("a"), _record("b"), _record("c"))
    changed = _record("b", ds=2e-3)
    changed["status"] = "failed"
    new = _report(_record("a"), changed, _record("d"))
    result = compare_reports.compare(old, new)
    kinds = {row["case_id"]: row["difference"] for row in result["differences"]}
    assert kinds["c"] == "only_in_old" and kinds["d"] == "only_in_new"
    assert kinds["b"].startswith("status validated -> failed") and "slack_delta_mva" in kinds["b"]
    assert "a" not in kinds and result["n_differing"] == 3
    with pytest.raises(ValueError):
        compare_reports.compare(_report(_record("a"), _record("a")), new)
    old_path, new_path, out = tmp_path / "o.json", tmp_path / "n.json", tmp_path / "diff.json"
    old_path.write_text(json.dumps(old))
    new_path.write_text(json.dumps(new))
    assert compare_reports.main([str(old_path), str(new_path), "--out", str(out)]) == 0
    assert json.loads(out.read_text())["n_differing"] == 3


def test_new_metrics_are_grouped_by_check_class():
    record = _record("o", source="opendss", export="pandapower", dsbr=2e-4)
    record["checks"]["check_class"] = "opendss_balanced"
    rows = calibrate.residual_rows(_report(record, _record("p")), [])
    assert calibrate.metric_class(rows[0], "dS") == "balanced"
    assert calibrate.metric_class(rows[0], "dS_br") == "opendss_balanced"
    proposal = calibrate.apply_rule(calibrate.statistics(rows), rows)
    assert proposal["opendss_balanced"]["dS_br"]["max_observed"] == 2e-4
    assert proposal["balanced"]["dS_br"]["max_observed"] == 1e-7  # the OpenDSS record does not loosen it
    assert proposal["balanced"]["dS"]["n_used"] == 2


def test_runner_historical(tmp_path, monkeypatch):
    from experiments.fault_injection import historical

    calls = []
    monkeypatch.setattr(historical, "main", lambda argv: calls.append(argv) or 0)
    assert run.main(["--experiment", "historical", "--only", "H5"], results_dir=tmp_path) == 0
    assert calls == [["--out", str(tmp_path / "historical"), "--only", "H5"]]
    assert json.loads((tmp_path / "historical" / "provenance.json").read_text())["experiment"] == "historical"


def test_campaign_requires_frozen_tolerances(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(run, "freeze_problem", lambda repo=run.REPO_ROOT: "no tag")
    assert run.main(["--experiment", "campaign"], results_dir=tmp_path) == 3
    assert "campaign refused: no tag" in capsys.readouterr().err


def test_freeze_problem_on_a_scratch_repository(tmp_path):
    import subprocess

    def git(*args):
        subprocess.run(["git", "-C", str(tmp_path), *args], check=True, capture_output=True)

    git("init", "-q")
    git("config", "user.email", "t@example.invalid")
    git("config", "user.name", "t")
    tolerance = tmp_path / run.TOLERANCE_FILE
    tolerance.parent.mkdir(parents=True)
    tolerance.write_text("A = 1\n")
    git("add", "-A")
    git("commit", "-qm", "x")
    assert "does not exist" in run.freeze_problem(tmp_path)
    git("tag", run.FREEZE_TAG)
    assert f"does not contain {run.FIRST_FREEZE_TAG}" in run.freeze_problem(tmp_path)
    git("tag", run.FIRST_FREEZE_TAG)
    assert run.freeze_problem(tmp_path) is None
    tolerance.write_text("A = 2\n")
    git("commit", "-qam", "retune")
    assert "changed since" in run.freeze_problem(tmp_path)


def test_runner_sweep_uses_calibration_and_campaign_outputs(tmp_path, monkeypatch):
    from experiments.fault_injection import sweep

    calls = []
    monkeypatch.setattr(sweep, "main", lambda argv: calls.append(argv) or 0)
    assert run.main(["--experiment", "sweep"], results_dir=tmp_path) == 0
    assert calls[0][:4] == ["--inventory", str(tmp_path / "calibration_current" / "inventory_residuals.csv"),
                            "--mutants", str(tmp_path / "campaign" / "mutants.csv")]


def test_floors_use_the_tools_a_route_compares():
    export_route = {"source_tool": "opendss", "export_tool": "pypsa", "reference_side": "pandapower",
                    "candidate_side": "pypsa"}
    assert calibrate.solving_tools(export_route) == ("pandapower", "pypsa")
    assert calibrate.record_floor(export_route, "dS_br") == calibrate.SOLVER_FLOORS["pypsa"]["power"]
    opendss_pmd = {"source_tool": "opendss", "export_tool": "powermodelsdistribution", "reference_side": "opendss",
                   "candidate_side": "powermodelsdistribution"}
    assert calibrate.record_floor(opendss_pmd, "dS_br") == 1e-4
    no_certificate = {"source_tool": "opendss", "export_tool": "pypsa", "reference_side": "reference",
                      "candidate_side": "pandapower"}
    assert calibrate.solving_tools(no_certificate) == ("opendss", "pypsa")


def test_residual_rows_floor_follows_the_certificate_sides():
    record = _record("a", source="opendss", export="pypsa")
    record["checks"]["reference_side"], record["checks"]["candidate_side"] = "pandapower", "pypsa"
    row = calibrate.residual_rows(_report(record), [])[0]
    assert row["dS_br_floor"] == calibrate.SOLVER_FLOORS["pypsa"]["power"]
