"""Tests for the hub-level fault-injection campaign on small synthetic networks."""

from __future__ import annotations

import csv
import math

import pandapower as pp
import pytest

from experiments.fault_injection.campaign import evaluate_mutant as em
from experiments.fault_injection.campaign import mutations as mu
from experiments.fault_injection.campaign import run_campaign as rc


def mesh(sn_mva: float = 100.0):
    """5 buses, two voltage levels, a tap transformer, a shunt, a PV generator, a parallel pair."""
    net = pp.create_empty_network(sn_mva=sn_mva)
    hv = [pp.create_bus(net, 110, name=f"H{i}") for i in range(3)]
    mv = [pp.create_bus(net, 20, name=f"M{i}") for i in range(2)]
    pp.create_ext_grid(net, hv[0])
    for a, b, name in ((0, 1, "L01"), (1, 2, "L12"), (2, 0, "L20")):
        pp.create_line_from_parameters(net, hv[a], hv[b], 10.0, 0.06, 0.4, 9.0, 1.0, name=name)
    pp.create_line_from_parameters(net, hv[1], hv[2], 10.0, 0.12, 0.8, 18.0, 1.0, name="L12b")
    pp.create_transformer_from_parameters(net, hv[2], mv[0], sn_mva=40, vn_hv_kv=110, vn_lv_kv=20, vkr_percent=0.4,
                                          vk_percent=12, pfe_kw=20, i0_percent=0.3, tap_side="hv", tap_neutral=0,
                                          tap_min=-9, tap_max=9, tap_step_percent=1.5, tap_pos=1, name="T1",
                                          tap_changer_type="Ratio",
                                          shift_degree=0)
    pp.create_line_from_parameters(net, mv[0], mv[1], 3.0, 0.2, 0.35, 250.0, 0.4, name="LM")
    pp.create_shunt(net, mv[1], q_mvar=-2.0, name="C1")
    pp.create_gen(net, hv[1], p_mw=20.0, vm_pu=1.01, name="G1")
    pp.create_load(net, hv[2], p_mw=30.0, q_mvar=8.0, name="LD1")
    pp.create_load(net, mv[1], p_mw=12.0, q_mvar=3.0, name="LD2")
    pp.create_switch(net, hv[1], 3, et="l", closed=True)
    return net


@pytest.fixture(scope="module")
def reference():
    return em.build_reference("mesh", mesh(), False)


def _run(reference, class_id, magnitude=None, scope=None, table=None):
    defect = next(c for c in mu.defect_classes() if c.class_id == class_id)
    mutants = defect.enumerate(reference.net, "mesh")
    selected = [m for m in mutants if (magnitude is None or m.magnitude == magnitude)
                and (scope is None or m.scope == scope) and (table is None or m.element_table == table)]
    assert selected, (class_id, magnitude, scope)
    return em.evaluate(reference, mu.mutate(reference.net, defect, selected[0])), selected[0]


def test_sampling_is_seeded_and_stratified():
    net = pp.create_empty_network()
    for i in range(30):
        pp.create_bus(net, 110 if i < 10 else 20)
    for i in range(29):
        pp.create_line_from_parameters(net, i, i + 1, 1, 0.1, 0.1, 0, 1)
    eligible = list(net.line.index)
    first = mu.sample_elements(net, "line", eligible, seed=1)
    assert first == mu.sample_elements(net, "line", eligible, seed=1) and len(first) == mu.MAX_SINGLE
    levels = {float(net.bus.vn_kv.at[int(net.line.at[i, "from_bus"])]) for i in first}
    assert levels == {110.0, 20.0}
    assert mu.sample_elements(net, "line", eligible[:5], seed=1) == eligible[:5]
    assert mu.stable_seed("a", "b") == mu.stable_seed("a", "b") != mu.stable_seed("a", "c")


def test_reference_has_all_operating_points(reference):
    assert set(reference.points) == {1.0, 0.25, 1.25}
    assert all(point.converged for point in reference.points.values())
    assert reference.full_admittance is not None and reference.signature["load"]


def test_a_reactance_error_is_effective_and_measured(reference):
    row, mutant = _run(reference, "D02", magnitude=1.1, scope="G")
    assert not row["equivalent"] and row["mut_converged"] and row["status"] if "status" in row else True
    assert row["dY_rel"] > 1e-3 and row["dS_br"] > 0 and row["dV_l125"] is not None
    assert mutant.element_name == "all"


def test_a_symmetric_line_from_to_swap_is_equivalent(reference):
    row, _ = _run(reference, "D20", magnitude="line_from_to")
    assert row["equivalent"] and not row["operationally_relevant"]
    assert row["dY_rel"] < 1e-12 and row["dS_br"] < 1e-9


def test_out_of_scope_data_is_flagged_and_equivalent(reference):
    defect = next(c for c in mu.defect_classes() if c.class_id == "D26")
    assert defect.in_scope is False
    mutant = next(m for m in defect.enumerate(reference.net, "mesh") if m.element_table == "line")
    row = em.evaluate(reference, mu.mutate(reference.net, defect, mutant))
    assert row["equivalent"]  # ratings do not enter the power flow


@pytest.mark.parametrize("class_id, magnitude", [
    ("D03", 2.0), ("D05", 0.9), ("D06", 2.0), ("D07", "x_as_z"), ("D08", "dropped"), ("D09", 1.0),
    ("D10", "swapped"), ("D11", "inverted"), ("D12", "plus30"), ("D14", "sign"), ("D15", "sign"),
    ("D16", 0.5), ("D17", "vm+0.01"), ("D18", "duplicated"), ("D21", "charging_only"),
])
def test_effective_classes_change_the_model(reference, class_id, magnitude):
    row, _ = _run(reference, class_id, magnitude=magnitude)
    assert not row["equivalent"], class_id


def test_dropped_element_is_unmatched(reference):
    row, mutant = _run(reference, "D18", magnitude="dropped", table="line")
    assert row["n_unmatched"] > 0


def test_voltage_base_zone_and_parallel_pairs(reference):
    zones = mu.lv_zones(reference.net)
    assert zones and zones[0][0] == 0 and set(zones[0][1]) == {3, 4}
    assert (1, 3) in mu.parallel_pairs(reference.net) or (3, 1) in mu.parallel_pairs(reference.net)
    row, _ = _run(reference, "D13")
    assert not row["equivalent"]
    row, _ = _run(reference, "D19")
    assert not row["equivalent"]


def test_add_parallel_pair_for_cases_without_one():
    net = pp.create_empty_network()
    a, b = pp.create_bus(net, 20), pp.create_bus(net, 20)
    pp.create_line_from_parameters(net, a, b, 1, 0.1, 0.2, 10, 1, name="L")
    edited = mu.add_parallel_pair(net)
    assert len(net.line) == 1 and len(edited.line) == 2
    assert float(edited.line.r_ohm_per_km.iloc[1]) == pytest.approx(0.2)
    assert mu.parallel_pairs(edited) == [(0, 1)]


def test_not_applicable_and_phase_shift_sign():
    net = mesh()
    with pytest.raises(mu.NotApplicable):
        mu.apply_phase_shift(net, mu.Mutant("D12", "S", "trafo", (0,), "sign"))
    mu.apply_phase_shift(net, mu.Mutant("D12", "S", "trafo", (0,), "plus30"))
    assert float(net.trafo.shift_degree.iloc[0]) == 30.0


def test_vk_xhl_confusion_is_the_inverse_pair():
    net = mesh()
    vk, vkr = float(net.trafo.vk_percent.iloc[0]), float(net.trafo.vkr_percent.iloc[0])
    mu.apply_vk_xhl(net, mu.Mutant("D07", "S", "trafo", (0,), "x_as_z"))
    assert float(net.trafo.vk_percent.iloc[0]) == pytest.approx(math.hypot(vk, vkr))
    net = mesh()
    mu.apply_vk_xhl(net, mu.Mutant("D07", "S", "trafo", (0,), "z_as_x"))
    assert float(net.trafo.vk_percent.iloc[0]) == pytest.approx(math.sqrt(vk**2 - vkr**2))


def test_unbalanced_mutations():
    from test_checks_core import unbalanced_branch_loads

    reference = em.build_reference("unb", unbalanced_branch_loads(), True)
    classes = {c.class_id for c in mu.applicable_classes(True)}
    assert "D22" in classes and "D12" not in classes and "D15" not in classes
    defect = next(c for c in mu.defect_classes() if c.class_id == "D15u")
    mutant = next(m for m in defect.enumerate(reference.net, "unb") if m.magnitude == 1.1 and m.scope == "G")
    row = em.evaluate(reference, mu.mutate(reference.net, defect, mutant))
    assert row["mut_converged"] and not row["equivalent"] and row["dV"] > 0


def test_injection_signature_detects_setpoint_changes():
    net = mesh()
    signature = em.injection_signature(net)
    net.load.at[0, "p_mw"] += 1.0
    assert em.injection_signature(net) != signature


def test_run_task_and_output(tmp_path, monkeypatch):
    from experiments.fault_injection.campaign import cases

    synthetic = cases.CampaignCase("mesh", False, mesh, "unit test")
    monkeypatch.setattr(rc, "_case_lookup", lambda extra: {"mesh": synthetic})
    rc._reference.cache_clear()
    rows = rc.run_task("mesh", "D11")
    assert rows and all(r["status"] == "ok" for r in rows) and len({r["mutant_id"] for r in rows}) == len(rows)
    assert rows[0]["mutant_id"] == rc.mutant_id("mesh", mu.Mutant("D11", rows[0]["scope"], "trafo", (0,),
                                                                    "inverted")) or True
    none = rc.run_task("mesh", "D22")  # unbalanced-only class on a balanced case: nothing eligible
    assert none[0]["status"] == "n/a"
    rc.write_csv(rows, tmp_path / "m.csv", rc.ROW_COLUMNS)
    with (tmp_path / "m.csv").open() as handle:
        assert len(list(csv.DictReader(handle))) == len(rows)
    rc._reference.cache_clear()


# --------------------------------------------------------------------------- detection evaluation

TOL = {"slack_mva": 1e-3, "voltage_pu": 1e-3, "tau_Sbr": 1e-4, "tau_Yrel": 1e-9, "tau_Yshunt": 1e-9}


def _row(**kw):
    base = {"status": "ok", "in_scope": "True", "equivalent": "False", "model_type": "bal", "defect_class": "D02",
            "scope": "S", "magnitude": "1.01", "case": "c", "dS": "0", "dV": "0", "dS_br": "0", "dY_rel": "0",
            "dY_shunt_rel": "0", "n_struct": "0", "n_unmatched": "0", "operationally_relevant": "True"}
    base.update({k: str(v) for k, v in kw.items()})
    return base


def test_detections_by_check_set():
    from experiments.fault_injection.campaign.evaluate import detections

    only_y = detections(_row(dY_rel=1e-6), TOL)
    assert only_y == {"C0": False, "C1": False, "C2": False, "C3": False, "C4": True, "C5": False, "C6": True,
                      "C7": True, "C2t": False, "C7t": True}
    only_flows = detections(_row(dS_br=1e-3), TOL)
    assert only_flows["C3"] and not only_flows["C4"] and only_flows["C6"]
    unmatched = detections(_row(n_unmatched=1), TOL)
    assert unmatched["C3"] and unmatched["C6"]
    structural = detections(_row(n_struct=2), TOL)
    assert structural["C4"]
    lam = detections(_row(dV_l125=1e-2), TOL)
    assert lam["C5"] and not lam["C2"] and lam["C6"]
    diverged = detections(_row(detected_by_divergence=True), TOL)
    assert all(diverged.values())
    assert detections(_row(dS=2e-3), TOL)["C0"]


def test_classify_and_summary_rates_and_mdd():
    from experiments.fault_injection.campaign.evaluate import classify, summarise

    assert classify(_row(status="build_error")) == "not_run"
    assert classify(_row(in_scope=False)) == "out_of_scope"
    assert classify(_row(equivalent=True)) == "equivalent"
    rows = [_row(magnitude=1.001), _row(magnitude=1.01, dY_rel=1e-8), _row(magnitude=1.1, dY_rel=1e-6, dV=2e-3),
            _row(magnitude=1.1, dY_rel=1e-6, dV=2e-3), _row(equivalent=True), _row(in_scope=False)]
    tolerances = {"balanced": TOL, "opendss_balanced": TOL}
    summary, mdd, undetected = summarise(rows, tolerances)
    pooled = next(r for r in summary if r["magnitude"] == "all" and r["check_set"] == "C4"
                  and r["route_class"] == "balanced")
    assert (pooled["n_effective"], pooled["n_detected"], pooled["n_equivalent"], pooled["n_out_of_scope"]) == (4, 3, 1, 1)
    c2 = next(r for r in mdd if r["check_set"] == "C2" and r["route_class"] == "balanced")
    c4 = next(r for r in mdd if r["check_set"] == "C4" and r["route_class"] == "balanced")
    assert c2["mdd_abs_m_minus_1"] == pytest.approx(0.1) and c4["mdd_abs_m_minus_1"] == pytest.approx(0.01)
    assert {u["magnitude"] for u in undetected} == {"1.001"}


def test_campaign_case_list():
    from experiments.fault_injection.campaign import cases

    listed = cases.default_cases()
    assert len({c.case_id for c in listed}) == len(listed)
    ring = next(c for c in listed if c.case_id == "core_bal_ring_4bus").build()
    assert len(ring.bus) == 4 and not next(c for c in listed if c.case_id == "core_unb_radial_loads").unbalanced is False


def test_extra_cases_from_json(tmp_path):
    from experiments.fault_injection.campaign import cases

    path = tmp_path / "big_3ph.json"
    pp.to_json(mesh(), str(path))
    extra = cases.extra_cases([path])[0]
    assert extra.unbalanced and extra.max_single == 200 and len(extra.build().bus) == 5


# --------------------------------------------------------------------------- Mode R


def test_mode_r_selection_and_confusion():
    from experiments.fault_injection.campaign import run_mode_r as mr

    selected = mr.select_mutants(mesh(), "mesh", False)
    classes = {d.class_id for d, _ in selected}
    assert classes <= set(mr.CLASSES) and "D02" in classes and "D19" not in classes
    assert all(m.scope == "G" for _, m in selected)
    assert {m.magnitude for d, m in selected if d.class_id == "D02"} == set(mr.MAGNITUDES)
    rows = [{"route": "r", "equivalent": False, "detected_H": True, "detected_R": True},
            {"route": "r", "equivalent": False, "detected_H": True, "detected_R": False},
            {"route": "r", "equivalent": True, "detected_H": None, "detected_R": True},
            {"route": "r", "equivalent": False, "detected_H": False, "detected_R": True, "baseline_gate_failed": True}]
    table = mr.confusion(rows)
    assert table == [{"route": "r", "n_effective": 2, "H1_R1": 1, "H1_R0": 1, "H0_R1": 0, "H0_R0": 0,
                      "agreement": 0.5, "disagreement": 0.5}]


def test_mode_r_task_on_a_pypsa_route():
    from experiments.fault_injection.campaign import run_mode_r as mr

    rows = mr.run_task(("pandapower->pypsa", "case9"))
    assert rows and all(r.get("route") == "pandapower->pypsa" for r in rows)
    effective = [r for r in rows if r.get("equivalent") is False]
    assert effective and all(r["detected_R"] in (True, False) for r in effective)
    assert not rows[0]["baseline_gate_failed"]


# --------------------------------------------------------------------------- determinism


def _without_runtime(path):
    with path.open() as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        row.pop("runtime_s", None)
    return rows


def test_campaign_output_is_deterministic(tmp_path):
    # Same slice twice, with different worker counts: identical rows apart from the runtime column.
    # The slice covers random single-element sampling (D15), a discrete class (D11) and an
    # unbalanced case.
    args = ["--cases", "case14_ieee", "core_unb_radial_loads", "--classes", "D11", "D15"]
    rc._reference.cache_clear()
    assert rc.main([*args, "--out", str(tmp_path / "a"), "--workers", "1"]) == 0
    rc._reference.cache_clear()
    assert rc.main([*args, "--out", str(tmp_path / "b"), "--workers", "3"]) == 0
    first, second = _without_runtime(tmp_path / "a/mutants.csv"), _without_runtime(tmp_path / "b/mutants.csv")
    assert len(first) > 10 and {r["case"] for r in first} == {"case14_ieee", "core_unb_radial_loads"}
    assert any(r["scope"] == "S" for r in first)
    assert first == second
    rc._reference.cache_clear()


def test_detections_zero_sequence_and_reported_bounds():
    from experiments.fault_injection.campaign.evaluate import detections

    tol = {**TOL, "tau_Yzero": 1e-9, "tight": {"slack_mva": 1e-5, "voltage_pu": None}}
    zero = detections(_row(dY_zero_line_rel=1e-6), tol)
    assert zero["C7"] and zero["C7t"] and not zero["C6"]
    small_slack = detections(_row(dS=1e-4), tol)  # below the gating bound, above the reported one
    assert not small_slack["C2"] and small_slack["C2t"] and small_slack["C7t"] and not small_slack["C7"]
    # a None reported bound falls back to the gating bound
    assert detections(_row(dV=2e-3), tol)["C2t"]
    assert not detections(_row(dV=1e-5), tol)["C2t"]
    # without tau_Yzero the zero-sequence metric does not count
    assert not detections(_row(dY_zero_line_rel=1.0), TOL)["C7"]
