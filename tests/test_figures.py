"""Data preparation of the figures."""

from __future__ import annotations

import pytest

from experiments.fault_injection import figures

TOL = {"balanced": {"slack_mva": 1e-3, "voltage_pu": 1e-3, "tau_Sbr": 1e-5, "tau_Yrel": 1e-10, "tau_Yshunt": 1e-9},
       "opendss_balanced": {"slack_mva": 0.11, "voltage_pu": 1e-3, "tau_Sbr": 5e-4, "tau_Yrel": 1e-10,
                            "tau_Yshunt": 2e-9}}


def test_heatmap_table_counts_each_mutant_once():
    rows = [
        {"defect_class": "D01", "scope": "S", "magnitude": "0.9", "route_class": "balanced", "check_set": "C2",
         "n_detected": "1", "n_effective": "2"},
        {"defect_class": "D01", "scope": "S", "magnitude": "all", "route_class": "balanced", "check_set": "C2",
         "n_detected": "1", "n_effective": "2"},
        {"defect_class": "D01", "scope": "G", "magnitude": "2.0", "route_class": "balanced", "check_set": "C2",
         "n_detected": "2", "n_effective": "2"},
        {"defect_class": "D01", "scope": "G", "magnitude": "all", "route_class": "balanced", "check_set": "C2",
         "n_detected": "2", "n_effective": "2"},
        {"defect_class": "D01", "scope": "", "magnitude": "", "route_class": "balanced", "check_set": "C2",
         "n_detected": "0", "n_effective": "0"},
        {"defect_class": "D02", "scope": "S", "magnitude": "0.9", "route_class": "balanced", "check_set": "C2",
         "n_detected": "0", "n_effective": "0"},
    ]
    assert figures.heatmap_table(rows) == {("D01", "balanced", "C2"): (0.75, 4)}


def test_residual_ratios_use_the_class_of_each_metric():
    rows = [{"passing": "True", "route_class": "balanced", "check_class": "opendss_balanced", "dS": "5e-4",
             "dV": "0", "dS_br": "1e-4", "dY_rel": "", "dY_shunt_rel": "1e-9"},
            {"passing": "False", "route_class": "balanced", "check_class": "balanced", "dS": "1"}]
    ratios, zeros = figures.residual_ratios(rows, TOL)
    assert ratios["dS"]["balanced"] == [pytest.approx(0.5)]  # dS: route class
    assert ratios["dS_br"]["opendss_balanced"] == [pytest.approx(0.2)]  # new checks: check class
    assert ratios["dY_shunt_rel"]["opendss_balanced"] == [pytest.approx(0.5)]
    assert zeros["dV"] == 1 and "dY_rel" not in ratios


def test_magnitude_curves_count_effective_single_element_mutants():
    base = {"status": "ok", "in_scope": "True", "equivalent": "False", "model_type": "bal", "scope": "S",
            "dV": "0", "dS_br": "0", "dY_rel": "0", "dY_shunt_rel": "0", "n_struct": "0", "n_unmatched": "0"}
    rows = [{**base, "magnitude": "0.9", "dS": "0.01"},  # C2 detects in balanced, not in OpenDSS balanced
            {**base, "magnitude": "1.1", "dS": "0", "dS_br": "1e-3"},  # only C6
            {**base, "magnitude": "0.9", "scope": "G", "dS": "1"},  # global scope: left out
            {**base, "magnitude": "0.9", "equivalent": "True", "dS": "1"}]  # not effective
    curves = figures.magnitude_curves(rows, TOL)
    assert curves["balanced"]["C2"][0.1] == [1, 2]
    assert curves["balanced"]["C6"][0.1] == [2, 2]
    assert curves["opendss_balanced"]["C2"][0.1] == [0, 2]


def test_c7_panels_and_the_zero_sequence_metric():
    assert [panel for panel, _ in figures.HEATMAP_PANELS] == ["C2", "C6", "C7"]
    assert figures.CURVE_SETS == ("C2", "C6", "C7")
    tol = {"unbalanced_pmd": {"slack_mva": 1e-3, "voltage_pu": 5e-3, "tau_Sbr": 5e-2, "tau_Yrel": 5e-10,
                              "tau_Yshunt": 2e-8, "tau_Yzero": 1e-10}}
    ratios, _ = figures.residual_ratios([{"passing": "True", "route_class": "unbalanced_pmd",
                                          "check_class": "unbalanced_pmd", "dY_zero_line_rel": "5e-12"}], tol)
    assert ratios["dY_zero_line_rel"]["unbalanced_pmd"] == [pytest.approx(0.05)]
    base = {"status": "ok", "in_scope": "True", "equivalent": "False", "model_type": "unb", "scope": "S",
            "magnitude": "1.1", "dS": "0", "dV": "0", "dS_br": "0", "dY_rel": "0", "dY_shunt_rel": "0",
            "n_struct": "0", "n_unmatched": "0", "dY_zero_line_rel": "1e-3"}
    tolerances = {name: {**tol["unbalanced_pmd"]} for name in ("unbalanced_pp", "unbalanced_pmd", "opendss_unbalanced")}
    curves = figures.magnitude_curves([base], tolerances)
    assert curves["unbalanced_pmd"]["C6"][0.1] == [0, 1]
    assert curves["unbalanced_pmd"]["C7"][0.1] == [1, 1]  # only the zero-sequence check sees it
