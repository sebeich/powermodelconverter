"""Tests for the tolerance sensitivity sweep."""

from __future__ import annotations

import csv

import pytest

from experiments.fault_injection import sweep

TOL = {"slack_mva": 1e-3, "voltage_pu": 1e-3, "tau_Sbr": 1e-4, "tau_Yrel": 1e-9, "tau_Yshunt": 1e-9}


def _mutant(**kw):
    row = {"status": "ok", "in_scope": "True", "equivalent": "False", "model_type": "bal", "dS": "0", "dV": "0",
           "dS_br": "0", "dY_rel": "0", "dY_shunt_rel": "0", "n_struct": "0", "n_unmatched": "0"}
    row.update({k: str(v) for k, v in kw.items()})
    return row


def test_scales_and_scaling():
    assert sweep.SCALES[0] == pytest.approx(0.1) and sweep.SCALES[10] == pytest.approx(1.0)
    assert sweep.SCALES[-1] == pytest.approx(10.0) and len(sweep.SCALES) == 21
    assert sweep.scaled(TOL, 2.0, "all")["tau_Yrel"] == pytest.approx(2e-9)
    one = sweep.scaled(TOL, 2.0, "voltage_pu")
    assert one["voltage_pu"] == pytest.approx(2e-3) and one["slack_mva"] == 1e-3
    assert sweep.scaled({"tau_Sbr": None}, 2.0, "all") == {"tau_Sbr": None}


def test_inventory_fails():
    row = {"dS": "5e-4", "dV": "2e-3", "dS_br": "1e-3", "dY_rel": "0", "dY_shunt_rel": "0", "n_struct": "0"}
    assert sweep.inventory_fails(row, TOL, "C2")
    assert not sweep.inventory_fails({**row, "dV": "1e-4"}, TOL, "C2")
    assert sweep.inventory_fails({**row, "dV": "1e-4"}, TOL, "C6")  # dS_br above tau_Sbr
    assert sweep.inventory_fails({"dS_max_over_lambda": "2e-3"}, TOL, "C2")
    assert not sweep.inventory_fails({"dY_rel": "1"}, {**TOL, "tau_Yrel": None}, "C6")


def test_sweep_rates_and_stable_range():
    inventory = [{"passing": "True", "route_class": "balanced", "check_class": "balanced", "dS": "4e-4", "dV": "0"},
                 {"passing": "False", "route_class": "balanced", "dS": "1"}]
    mutants = [_mutant(dV="3e-3"), _mutant(dY_rel="1e-6"), _mutant(equivalent="True", dV="1")]
    rows = sweep.sweep(inventory, mutants, {"balanced": TOL})
    nominal = next(r for r in rows if r["check_set"] == "C2" and r["which_tolerance_scaled"] == "all"
                   and r["s"] == pytest.approx(1.0))
    assert (nominal["n_inventory"], nominal["n_mutants"], nominal["fp_rate"], nominal["detection_rate"]) == (1, 2, 0.0, 0.5)
    tight = next(r for r in rows if r["check_set"] == "C2" and r["which_tolerance_scaled"] == "all"
                 and r["s"] == pytest.approx(0.1))
    assert tight["fp_rate"] == 1.0  # 4e-4 > 1e-4
    c6 = next(r for r in rows if r["check_set"] == "C6" and r["which_tolerance_scaled"] == "all"
              and r["s"] == pytest.approx(1.0))
    assert c6["detection_rate"] == 1.0
    ranges = sweep.stable_ranges(rows)
    c2 = next(r for r in ranges if r["check_set"] == "C2" and r["which_tolerance_scaled"] == "all")
    # grid points: fp appears at s = 0.398 (4e-4 / 1e-3); the dV detection (3e-3) is lost at s = 3.16
    assert c2["s_low_identical"] == pytest.approx(0.501187) and c2["s_high_identical"] == pytest.approx(2.51189)


def test_main_writes_both_files(tmp_path):
    inventory = tmp_path / "inv.csv"
    with inventory.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["passing", "route_class", "check_class", "dS", "dV"])
        writer.writeheader()
        writer.writerow({"passing": "True", "route_class": "balanced", "check_class": "balanced", "dS": "1e-5", "dV": "0"})
    mutants = tmp_path / "m.csv"
    with mutants.open("w", newline="") as handle:
        row = _mutant(dV="3e-3")
        writer = csv.DictWriter(handle, fieldnames=list(row))
        writer.writeheader()
        writer.writerow(row)
    assert sweep.main(["--inventory", str(inventory), "--mutants", str(mutants), "--out", str(tmp_path / "o")]) == 0
    assert (tmp_path / "o" / "tolerance_sweep.csv").exists() and (tmp_path / "o" / "tolerance_stable_ranges.csv").exists()


def test_record_tolerances_use_route_class_for_dS_dV_and_check_class_for_new_checks():
    tolerances = {"balanced": TOL, "opendss_balanced": {**TOL, "tau_Sbr": 5e-4}}
    row = {"route_class": "balanced", "check_class": "opendss_balanced"}
    tol = sweep.record_tolerances(row, tolerances, "balanced", 2.0, "all")
    assert tol["slack_mva"] == pytest.approx(2e-3) and tol["tau_Sbr"] == pytest.approx(5e-4)  # only balanced scaled
    tol = sweep.record_tolerances(row, tolerances, "opendss_balanced", 2.0, "tau_Sbr")
    assert tol["tau_Sbr"] == pytest.approx(1e-3) and tol["slack_mva"] == pytest.approx(1e-3)
