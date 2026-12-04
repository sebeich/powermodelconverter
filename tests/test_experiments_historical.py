"""Tests for experiments/fault_injection/historical.py (historical defects as positive controls)."""

from __future__ import annotations

import csv
import json
import zipfile
from pathlib import Path

import pandapower as pp
import pytest

from experiments.fault_injection import historical
from powermodelconverter.validation.result import ValidationResult


def _result(values: dict[str, tuple[float | None, str]], status: str = "validated", passed: bool = True):
    result = ValidationResult(case_id="c", passed=passed, slack_delta_mva=0.0, max_voltage_delta_pu=0.0,
                              status=status)
    result.checks = {"checks": {name: {"value": v, "status": s, "na_reason": None if s != "n/a" else "r"}
                                for name, (v, s) in values.items()},
                     "gate": {"passed": all(s != "fail" for _, s in values.values())}}
    return result


def test_historical_module_loads_the_old_source():
    old = historical.historical_module("src/powermodelconverter/validation/tolerances.py", historical.PRE_FIX,
                                       "test_old_tolerances")
    assert old.BALANCED_TOLERANCES["slack_mva"] == 1e-3
    assert not hasattr(old, "NEW_CHECK_TOLERANCES")
    assert old.__file__ == f"git:{historical.PRE_FIX}:src/powermodelconverter/validation/tolerances.py"


def test_outcome_row_lists_detecting_checks():
    row = historical.outcome_row(_result({"dS": (0.5, "fail"), "dV": (0.0, "pass"), "dY": (0.1, "fail"),
                                          "dS_br": (None, "n/a")}, passed=False))
    assert row["detected_by"] == "dS|dY" and row["existing_passed"] is False and row["gate_passed"] is False
    assert row["dS_br_status"] == "n/a" and row["dY_shunt_status"] == "n/a"
    pending = historical.outcome_row(_result({}, status="pending"))
    assert pending["detected_by"] == "route_pending"


def test_run_control_records_missing_tools_errors_and_values(tmp_path):
    def ok(workdir):
        return _result({"dS": (0.0, "pass")})

    def broken(workdir):
        raise RuntimeError("no solution")

    control = historical.Control("X", "defect", "a -> b", "case", "rev", {"good": ok, "bad": broken})
    rows = historical.run_control(control, tmp_path, available=lambda tool: True)
    assert rows[0].values["dS_status"] == "pass" and rows[0].error is None
    assert rows[1].error.startswith("RuntimeError: no solution (at test_experiments_historical.py:")
    gated = historical.Control("Y", "d", "r", "c", "rev", {"v": ok}, requires=("julia",))
    rows = historical.run_control(gated, tmp_path, available=lambda tool: tool != "julia")
    assert rows[0].error == "not run: julia not available"
    flat = rows[0].flat()
    assert flat["control_id"] == "Y" and flat["variant"] == "v"


def test_package_edits_and_rewrite(tmp_path):
    ssh = '<cim:RotatingMachine.p>12.5</cim:RotatingMachine.p><cim:RotatingMachine.q>-3</cim:RotatingMachine.q>'
    assert historical.revert_machine_sign("x_SSH.xml", ssh) == (
        '<cim:RotatingMachine.p>-12.5</cim:RotatingMachine.p><cim:RotatingMachine.q>3</cim:RotatingMachine.q>')
    assert historical.revert_machine_sign("x_EQ.xml", ssh) == ssh
    eq = '<cim:PowerTransformerEnd.g>1e-6</cim:PowerTransformerEnd.g><cim:PowerTransformerEnd.b>-2.5e-5</cim:PowerTransformerEnd.b>'
    assert historical.zero_magnetising("x_EQ.xml", eq) == (
        '<cim:PowerTransformerEnd.g>0</cim:PowerTransformerEnd.g><cim:PowerTransformerEnd.b>0</cim:PowerTransformerEnd.b>')
    source = tmp_path / "in.zip"
    with zipfile.ZipFile(source, "w") as zf:
        zf.writestr("a_SSH.xml", ssh)
        zf.writestr("b_EQ.xml", eq)
        zf.writestr("readme.txt", "x")
    out, changed = historical.rewrite_package(source, tmp_path / "out" / "o.zip", historical.revert_machine_sign)
    assert changed == ["a_SSH.xml"]
    with zipfile.ZipFile(out) as zf:
        assert "-12.5" in zf.read("a_SSH.xml").decode() and zf.read("readme.txt") == b"x"


def test_test_networks_solve():
    for builder in (historical.charging_ring, historical.transformer_feeder):
        net = builder()
        pp.runpp(net)
        assert net.converged
    assert float(historical.charging_ring().line.c_nf_per_km.iloc[0]) > 0
    assert float(historical.transformer_feeder().trafo.i0_percent.iloc[0]) > 0


def test_positional_names_and_reference_voltages():
    from powermodelconverter.core.model import CanonicalCase
    from powermodelconverter.validation.engine import ValidationService

    reference = historical.charging_ring()
    pp.runpp(reference)
    same = CanonicalCase.from_pandapower(case_id="s", source_format="cgmes", net=historical.charging_ring())
    assert historical._positional_names(reference, same) == {}
    renamed_net = historical.charging_ring()
    renamed_net.bus["name"] = [f"m{i}" for i in range(4)]
    renamed = CanonicalCase.from_pandapower(case_id="s", source_format="cgmes", net=renamed_net)
    assert historical._positional_names(reference, renamed) == {f"r{i}": f"m{i}" for i in range(4)}
    voltages = historical.reference_voltages(reference, renamed, ValidationService(attach_diagnostics=False))
    assert set(voltages) == {f"m{i}" for i in range(4)} and abs(voltages["m0"]) == pytest.approx(1.0)


def test_write_outputs_and_main(tmp_path, monkeypatch):
    rows = [historical.ControlRow("X", "d", "r", "c", "rev", "v", values={"dS_value": 1.0}),
            historical.ControlRow("X", "d", "r", "c", "rev", "w", error="boom")]
    csv_path, json_path = historical.write_outputs(rows, tmp_path)
    with csv_path.open() as handle:
        assert [r["variant"] for r in csv.DictReader(handle)] == ["v", "w"]
    assert json.loads(json_path.read_text())["revisions"]["pre_fix"] == historical.PRE_FIX

    fake = historical.Control("Z", "d", "r", "c", "rev", {"only": lambda workdir: _result({"dS": (0.0, "pass")})})
    monkeypatch.setattr(historical, "all_controls", lambda: [fake, historical.Control("Q", "d", "r", "c", "rev", {})])
    assert historical.main(["--out", str(tmp_path / "out"), "--only", "Z"]) == 0
    data = json.loads((tmp_path / "out" / "historical_defects.json").read_text())
    assert [row["control_id"] for row in data["rows"]] == ["Z"]


def test_control_ids_are_unique():
    ids = [control.control_id for control in historical.all_controls()]
    assert len(ids) == len(set(ids))


@pytest.mark.parametrize("make, metric, defective_min, fixed_max", [
    (historical.control_pypsa_shunt_sign, "dY_value", 1e-3, 1e-9),
    (lambda: historical.control_opendss_export("H7", "f", "charging_ring", historical.charging_ring),
     "dY_shunt_value", 0.1, 1e-6),
    # 3e-8 remains: OpenDSS adds a 1 ppm anti-float capacitance to transformer windings
    (historical.control_opendss_xhl_import, "dY_value", 1e-3, 1e-6),
])
def test_controls_reproduce_the_defect_and_its_fix(tmp_path, make, metric, defective_min, fixed_max):
    rows = {row.variant: row for row in historical.run_control(make(), tmp_path, available=lambda tool: True)}
    assert rows["defective"].error is None and rows["fixed"].error is None, (rows["defective"].error, rows["fixed"].error)
    assert rows["defective"].values[metric] > defective_min
    assert rows["fixed"].values[metric] < fixed_max


def test_divergence_counts_as_detection(tmp_path):
    class LoadflowNotConverged(Exception):
        pass

    def diverges(workdir):
        raise LoadflowNotConverged("Power Flow nr did not converge after 10 iterations!")

    rows = historical.run_control(historical.Control("D", "d", "r", "c", "rev", {"defective": diverges}), tmp_path,
                                  available=lambda tool: True)
    assert rows[0].values["detected_by"] == "divergence" and "did not converge" in rows[0].error
    assert historical.is_divergence(RuntimeError("PowerModels AC power flow did not converge: INFEASIBLE"))
    assert not historical.is_divergence(KeyError("bus"))
