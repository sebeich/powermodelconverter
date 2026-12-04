"""Attribute round trip and inventory counts."""

from __future__ import annotations

import copy
import json
import math

import pandapower as pp
import pytest

from experiments.fault_injection import counts as inventory_counts
from experiments.fault_injection import roundtrip


def _net():
    net = pp.create_empty_network(sn_mva=1.0)
    hv = pp.create_bus(net, 110.0, name="HV")
    a = pp.create_bus(net, 20.0, name="A")
    b = pp.create_bus(net, 20.0, name="B")
    pp.create_ext_grid(net, hv)
    pp.create_transformer_from_parameters(net, hv, a, 40.0, 110.0, 20.0, 0.4, 12.0, 20.0, 0.05, name="T",
                                          tap_pos=2, tap_step_percent=1.25, tap_neutral=0, tap_side="hv")
    pp.create_line_from_parameters(net, a, b, 2.0, 0.1, 0.3, 10.0, 0.4, name="L", parallel=2)
    pp.create_load(net, b, p_mw=3.0, q_mvar=1.0, name="LD")
    pp.create_sgen(net, b, p_mw=1.0, q_mvar=0.0, name="PV")
    return net


def test_identical_nets_are_exact_everywhere():
    net = _net()
    attributes, counts = roundtrip.compare(net, copy.deepcopy(net))
    assert {row["class"] for row in attributes} == {"exact"}
    assert all(c["n_before"] == c["n_after"] for c in counts)


def test_reparameterisations_are_not_reported_as_loss():
    before = _net()
    after = copy.deepcopy(before)
    # same line as one circuit of per-km values / 2, capacitance x 2
    after.line.loc[0, ["r_ohm_per_km", "x_ohm_per_km", "c_nf_per_km", "parallel"]] = [0.05, 0.15, 20.0, 1]
    after.line.loc[0, "max_i_ka"] = 0.8
    # same transformer impedance on another rating, same tap ratio by position on the other side
    after.trafo.loc[0, ["sn_mva", "vk_percent", "vkr_percent"]] = [100.0, 30.0, 1.0]
    after.trafo.loc[0, ["pfe_kw", "i0_percent"]] = [20.0, 0.02]
    attributes, _ = roundtrip.compare(before, after)
    classes = {(r["table"], r["attribute"]): r["class"] for r in attributes}
    for attribute in ("r_ohm", "x_ohm", "c_nf", "max_i_ka"):
        assert classes[("line", attribute)] == "exact", attribute
    for attribute in ("z_k_ohm_lv", "r_k_ohm_lv", "pfe_kw", "i0_mva", "tap_ratio"):
        assert classes[("trafo", attribute)] == "exact", attribute
    assert classes[("trafo", "sn_mva")] == "changed"


def test_split_or_moved_injections_are_compared_per_bus():
    before = _net()
    after = copy.deepcopy(before)
    after.load.loc[0, ["p_mw", "q_mvar"]] = [1.0, 0.4]
    pp.create_load(after, 2, p_mw=2.0, q_mvar=0.6, name="LD2")  # same bus total
    attributes, counts = roundtrip.compare(before, after)
    classes = {(r["table"], r["attribute"]): r["class"] for r in attributes}
    assert classes[("load", "p_mw")] == classes[("load", "q_mvar")] == "exact"
    assert {"table": "load", "n_before": 1, "n_after": 2} in counts
    # a static generator turned into a negative load keeps the bus injection
    moved = copy.deepcopy(before)
    moved.sgen.drop(index=0, inplace=True)
    moved.load.loc[0, "p_mw"] = 2.0
    attributes, _ = roundtrip.compare(before, moved)
    classes = {(r["table"], r["attribute"]): r["class"] for r in attributes}
    assert classes[("bus_injection", "p_mw")] == "exact"
    assert classes[("sgen", "p_mw")] == "not_representable"


def test_bus_map_falls_back_to_position_and_flags_unmapped():
    before = _net()
    after = copy.deepcopy(before)
    after.bus["name"] = ["1", "2", "3"]
    mapping, how = roundtrip.bus_map(before, after)
    assert how == "position" and mapping == {0: 0, 1: 1, 2: 2}
    fused = copy.deepcopy(after)
    fused.bus.drop(index=2, inplace=True)
    mapping, how = roundtrip.bus_map(before, fused)
    assert how == "partial_name" and set(mapping.values()) == {None}


def test_classify():
    assert roundtrip.classify([1.0, 2.0], [1.0, 2.0]) == ("exact", 0.0)
    assert roundtrip.classify([1.0], [1.0004])[0] == "approximated"
    assert roundtrip.classify([1.0, 2.0], [1.5, 1.5])[0] == "defaulted"
    assert roundtrip.classify([1.0], [3.0])[0] == "changed"
    assert roundtrip.classify([1.0], [math.nan]) == ("dropped", None)
    assert roundtrip.classify([math.nan], [2.0])[0] == "filled"
    assert roundtrip.classify([math.nan], [0.0])[0] == "exact"
    assert roundtrip.classify(["Dyn"], ["Dyn"])[0] == "exact"
    assert roundtrip.classify([], []) == ("not_compared", None)
    assert roundtrip.classify([0.0, 5.0], [-1e-10, 5.0])[0] == "exact"


def test_match_branches_by_end_buses_when_names_are_lost():
    before = _net()
    after = copy.deepcopy(before)
    after.line["name"] = [None]
    pairs, how = roundtrip.match_branches(before.line, after.line, ("from_bus", "to_bus"), {0: 0, 1: 1, 2: 2})
    assert how == "end_buses" and pairs == [(0, 0)]
    unmapped = {0: None, 1: None, 2: None}
    assert roundtrip.match_branches(before.line, after.line, ("from_bus", "to_bus"), unmapped) == ([], "none")


def test_worst_class_ignores_cases_that_could_not_be_compared():
    rows = [{"route": "r", "table": "line", "attribute": "r_ohm", "class": c} for c in ("not_compared", "exact")]
    worst, routes = roundtrip.worst_classes(rows)
    assert worst[("line.r_ohm", "r")] == "exact" and routes == ["r"]
    rows.append({"route": "r", "table": "line", "attribute": "r_ohm", "class": "dropped"})
    assert roundtrip.worst_classes(rows)[0][("line.r_ohm", "r")] == "dropped"


def test_write_matrix_lists_refusals_and_count_changes(tmp_path):
    rows = [{"route": "r", "case": "c", "table": "line", "attribute": "r_ohm", "class": "exact"}]
    counts = [{"route": "r", "case": "c", "table": "switch", "n_before": 4, "n_after": 0},
              {"route": "r", "case": "d", "table": "*", "n_before": None, "n_after": None, "note": "refused: X"}]
    roundtrip.write_matrix(rows, counts, tmp_path / "m.md")
    text = (tmp_path / "m.md").read_text()
    assert "| line.r_ohm | exact |" in text and "r / d: refused: X" in text and "switch 4 -> 0" in text


def _record(case, status, gate=None, checks=None, notes=""):
    record = {"case_id": case, "source_tool": "a", "export_tool": "b", "model_type": "balanced", "status": status,
              "notes": notes, "checks": {"route_class": "balanced", "check_class": "balanced",
                                         "checks": checks or {}}}
    if gate is not None:
        record["checks"]["gate"] = gate
    return record


def test_counts_and_status_changes(tmp_path):
    na = {"status": "n/a", "na_reason": "no Y-bus for /tmp/x.zip (3 nodes)"}
    report = {"records": [
        _record("c1", "validated", {"passed": True, "failed_checks": []}, {"dS": {"status": "pass"}}),
        _record("c2", "validated", {"passed": False, "failed_checks": ["dY"]}, {"dY": {"status": "fail"}}),
        _record("c3", "validated", {"passed": True, "failed_checks": [], "not_applicable_checks": ["dY"]},
                {"dY": na}),
        _record("c4", "not_validated", notes="missing /data/x.m"),
    ]}
    result = inventory_counts.counts(report)
    assert result["by_status"] == {"validated": 3, "not_validated": 1}
    assert result["gating"]["passing_all_gating_checks"] == 2
    assert result["gating"]["validated_but_failing_new_checks"] == [
        {"record": ["c2", "a", "b", "balanced"], "failed_checks": ["dY"]}]
    assert result["per_check"]["dY"] == {"fail": 1, "n/a": 1, "absent": 2}
    assert list(result["not_applicable_reasons"]["dY"]) == ["no Y-bus for <path> (# nodes)"]
    baseline = {"records": [_record("c1", "failed"), _record("c5", "validated")]}
    changes = inventory_counts.status_changes(baseline, report)
    assert {"record": ["c1", "a", "b", "balanced"], "baseline": "failed", "current": "validated"} in changes
    assert {"record": ["c5", "a", "b", "balanced"], "baseline": "validated", "current": None} in changes
    (tmp_path / "r.json").write_text(json.dumps(report))
    (tmp_path / "b.json").write_text(json.dumps(baseline))
    assert inventory_counts.main(["--report", str(tmp_path / "r.json"), "--baseline", str(tmp_path / "b.json"),
                                  "--out", str(tmp_path / "out")]) == 0
    text = (tmp_path / "out" / "inventory_counts.md").read_text()
    assert "c1 / a / b / balanced: failed -> validated" in text


@pytest.mark.parametrize("experiment", ["attributes", "counts"])
def test_experiments_are_registered(experiment):
    from experiments.fault_injection.run import EXPERIMENTS

    assert experiment in EXPERIMENTS
