"""Unit tests for the containers, the certificate logic, the tolerance lookup and
the internals of the branch-flow and admittance comparisons."""

from __future__ import annotations

import math

import numpy as np
import pytest
import scipy.sparse as sp

from powermodelconverter.checks import admittance as admittance_module
from powermodelconverter.checks import certificate as cert
from powermodelconverter.checks.admittance import (
    KronReductionError,
    _drop_disconnected,
    compare_admittance,
    kron_reduce,
)
from powermodelconverter.checks.branch_flow import _aux_resolver, _group, _pair, compare_branch_flows
from powermodelconverter.checks.state import (
    BranchFlowSet,
    BranchTerminalFlow,
    NamedAdmittance,
    ToolState,
    node_name,
    normalize_name,
    normalize_phase,
)
from powermodelconverter.validation.tolerances import (
    BALANCED_TOLERANCES,
    NEW_CHECK_TOLERANCES,
    ROUTE_CLASS_TOLERANCES,
    route_class_tolerances,
)


def flow(name, buses, terminal, s, phase=None, element_type="line"):
    return BranchTerminalFlow(element_type, name, buses, terminal, s, phase)


def flows(*items, source="x"):
    return BranchFlowSet(flows=list(items), frame="balanced", source=source)


def matrix_state(source, matrix, nodes, **kwargs):
    return ToolState(source, admittance=NamedAdmittance(sp.csc_matrix(matrix), nodes, "balanced", source), **kwargs)


# --------------------------------------------------------------------------- state


def test_name_and_phase_normalisation():
    assert normalize_name("  Bus 1 ") == "bus 1"
    assert normalize_name(7) == "7"
    assert [normalize_phase(p) for p in (1, "2", "C", "a")] == ["a", "b", "c", "a"]
    assert normalize_phase("N") == "n"
    assert node_name(" B1 ") == "b1"
    assert node_name("B1", 3) == "b1.c"


def test_branch_terminal_flow_normalises_names():
    f = flow("L1", ("A", "B"), "A", 1 + 1j, phase="1")
    assert (f.buses, f.terminal_bus, f.name, f.phase) == (("a", "b"), "a", "l1", "a")
    assert flow(None, ("A",), "A", 0j).name is None


def test_total_losses_sum_active_power_into_branches():
    fs = flows(flow("l", ("a", "b"), "a", 2 + 1j), flow("l", ("a", "b"), "b", -1.9 - 1.2j))
    assert fs.total_losses_mw == pytest.approx(0.1)
    assert flows().total_losses_mw == 0.0


def test_named_admittance_checks_shape_and_dtype():
    with pytest.raises(ValueError):
        NamedAdmittance(sp.eye(2), ["a"], "balanced", "x")
    y = NamedAdmittance(sp.eye(2, dtype=float), ["A", "B"], "balanced", "x")
    assert y.matrix.dtype == np.complex128
    assert y.nodes == ["a", "b"]


def test_tool_state_defaults():
    state = ToolState("x")
    assert state.branch_flows is None and state.admittance is None
    assert state.na_reasons == {} and state.base_mva is None


# --------------------------------------------------------------------------- tolerances


def test_route_class_tolerances_merge_existing_and_new_entries():
    for route_class, existing in ROUTE_CLASS_TOLERANCES.items():
        merged = route_class_tolerances(route_class)
        assert merged["slack_mva"] == existing["slack_mva"]
        assert merged["voltage_pu"] == existing["voltage_pu"]
        assert merged["tau_Sbr"] == NEW_CHECK_TOLERANCES[route_class]["tau_Sbr"]
        assert merged["tau_Yrel"] == NEW_CHECK_TOLERANCES[route_class]["tau_Yrel"]
    assert set(NEW_CHECK_TOLERANCES) == set(ROUTE_CLASS_TOLERANCES)
    with pytest.raises(KeyError):
        route_class_tolerances("no_such_class")


def test_zero_sequence_tolerance_and_reported_bounds_cover_every_route_class():
    from powermodelconverter.validation.tolerances import (
        REPORTED_DATA_DRIVEN_BOUNDS,
        ZERO_SEQUENCE_TOLERANCES,
        reported_bounds,
    )

    assert set(ZERO_SEQUENCE_TOLERANCES) == set(REPORTED_DATA_DRIVEN_BOUNDS) == set(ROUTE_CLASS_TOLERANCES)
    for route_class in ROUTE_CLASS_TOLERANCES:
        assert route_class_tolerances(route_class)["tau_Yzero"] == ZERO_SEQUENCE_TOLERANCES[route_class]["tau_Yzero"]
        bounds = reported_bounds(route_class)
        assert set(bounds) == {"slack_mva", "voltage_pu"}
        bounds["slack_mva"] = -1.0  # a copy: the frozen table is untouched
        assert REPORTED_DATA_DRIVEN_BOUNDS[route_class]["slack_mva"] != -1.0
        for key, value in REPORTED_DATA_DRIVEN_BOUNDS[route_class].items():
            # reported bounds are never looser than the gating ones
            assert value is None or value <= ROUTE_CLASS_TOLERANCES[route_class][key]
    for balanced in ("balanced", "opendss_balanced"):
        assert ZERO_SEQUENCE_TOLERANCES[balanced]["tau_Yzero"] is None  # no zero sequence


# --------------------------------------------------------------------------- certificate


def test_check_outcome_ratio_and_serialisation():
    outcome = cert.CheckOutcome("dS", 0.5, 2.0, cert.PASS)
    assert outcome.ratio == 0.25
    assert outcome.as_dict()["ratio"] == 0.25 and outcome.as_dict()["name"] == "dS"
    assert cert.CheckOutcome("dS", None, 1.0, cert.NA).ratio is None
    assert cert.CheckOutcome("dS", 1.0, None, cert.NA).ratio is None
    assert cert.CheckOutcome("dS", 1.0, 0, cert.NA).ratio is None


def test_judge_statuses_and_reasons():
    assert cert._judge("x", 1.0, 2.0, {}).status == cert.PASS
    assert cert._judge("x", 2.0, 2.0, {}).status == cert.PASS  # bound is inclusive
    assert cert._judge("x", 3.0, 2.0, {}).status == cert.FAIL
    missing = cert._judge("x", None, 2.0, {})
    assert missing.status == cert.NA and missing.na_reason == "metric not available"
    assert cert._judge("x", math.nan, 2.0, {}).status == cert.NA
    uncalibrated = cert._judge("x", 1.0, None, {"k": 1})
    assert uncalibrated.status == cert.NA and "not calibrated" in uncalibrated.na_reason
    assert uncalibrated.details == {"k": 1}


def test_existing_checks_use_the_route_class_tolerances():
    slack, voltage = BALANCED_TOLERANCES["slack_mva"], BALANCED_TOLERANCES["voltage_pu"]
    ds, dv = cert.existing_checks(slack_delta_mva=slack / 2, max_voltage_delta_pu=voltage * 2, compared_points=3,
                                  route_class="balanced")
    assert (ds.name, ds.status, ds.tolerance) == ("dS", cert.PASS, slack)
    assert (dv.name, dv.status, dv.tolerance) == ("dV", cert.FAIL, voltage)
    _, dv_empty = cert.existing_checks(slack_delta_mva=0.0, max_voltage_delta_pu=0.0, compared_points=0,
                                       route_class="balanced")
    assert dv_empty.status == cert.FAIL and dv_empty.details["compared_points"] == 0


def test_branch_flow_check_reports_missing_side_and_no_match():
    ok = ToolState("a", branch_flows=flows(flow("l", ("x", "y"), "x", 1 + 0j)))
    missing = ToolState("b", na_reasons={"branch_flows": "tool cannot report flows"})
    outcome = cert.branch_flow_check(ok, missing, "balanced")
    assert outcome.status == cert.NA and outcome.na_reason == "tool cannot report flows"
    outcome = cert.branch_flow_check(ok, ToolState("c"), "balanced")
    assert outcome.status == cert.NA and "c: branch flows not extracted" in outcome.na_reason
    disjoint = ToolState("d", branch_flows=flows(flow("m", ("p", "q"), "p", 1 + 0j)))
    outcome = cert.branch_flow_check(ok, disjoint, "balanced")
    assert outcome.status == cert.FAIL and outcome.details["reason"] == "no branch terminal matched"


def test_admittance_check_reports_missing_side_structure_and_no_common_node():
    y = matrix_state("a", [[2, -1], [-1, 2]], ["x", "y"])
    assert cert.admittance_check(y, ToolState("b", na_reasons={"admittance": "why"}), "balanced").na_reason == "why"
    other_names = matrix_state("b", [[2, -1], [-1, 2]], ["p", "q"])
    outcome = cert.admittance_check(y, other_names, "balanced")
    assert outcome.status == cert.NA and "Kron reduction not possible" in outcome.na_reason
    structural = matrix_state("b", [[2, 0], [0, 2]], ["x", "y"])
    outcome = cert.admittance_check(y, structural, "balanced")
    assert outcome.status == cert.FAIL and outcome.details["n_struct"] == 2
    same = cert.admittance_check(y, matrix_state("b", [[2, -1], [-1, 2]], ["x", "y"]), "balanced")
    assert same.value == 0.0 and same.status in (cert.PASS, cert.NA)  # NA while the tolerance is uncalibrated
    assert same.details["reference_transformer_model"] is None


def test_run_new_checks_gate_and_certificate_fields():
    y = matrix_state("a", [[1]], ["x"])
    outcomes = cert.run_new_checks(y, y, "balanced")
    assert [o.name for o in outcomes] == ["dS_br", "dY", "dY_shunt", "dY_zero_line"]
    failing = [cert.CheckOutcome("dS", 1.0, 0.5, cert.FAIL), cert.CheckOutcome("dV", 0.0, 1.0, cert.PASS),
               cert.CheckOutcome("dY", None, None, cert.NA, "r"), cert.CheckOutcome("other", 9.0, 1.0, cert.FAIL)]
    decision = cert.gate(failing)
    assert decision["passed"] is False
    assert decision["failed_checks"] == ["dS"]  # "other" is not a gating check
    assert decision["not_applicable_checks"] == ["dY"]
    assert cert.gate([cert.CheckOutcome("dS", 0.0, 1.0, cert.PASS)])["passed"] is True
    fields = cert.certificate_fields(failing, "balanced")
    assert fields["route_class"] == "balanced" and fields["check_class"] == "balanced"
    assert cert.certificate_fields(failing, "balanced", "opendss_balanced")["check_class"] == "opendss_balanced"
    assert set(fields["checks"]) == {"dS", "dV", "dY", "other"}
    assert fields["checks"]["dS"]["ratio"] == 2.0


# --------------------------------------------------------------------------- admittance internals


def test_drop_disconnected_removes_isolated_nodes():
    matrix = sp.csc_matrix(np.array([[1, 0, -1], [0, 0, 0], [-1, 0, 1]], dtype=complex))
    reduced, nodes, dropped = _drop_disconnected(matrix, ["a", "b", "c"])
    assert nodes == ["a", "c"] and dropped == ["b"] and reduced.shape == (2, 2)


def test_kron_reduce_rejects_unknown_nodes_and_singular_eliminated_block():
    matrix = sp.csc_matrix(np.array([[1, -1], [-1, 1]], dtype=complex))
    with pytest.raises(KronReductionError):
        kron_reduce(matrix, ["a", "b"], ["z"])
    floating = sp.csc_matrix(np.array([[1, -1, 0, 0], [-1, 1, 0, 0], [0, 0, 1, -1], [0, 0, -1, 1]], dtype=complex))
    with pytest.raises(KronReductionError):
        kron_reduce(floating, ["a", "b", "c", "d"], ["a"])  # eliminating c, d leaves a singular block


def test_kron_reduce_sparse_path_equals_dense_path(monkeypatch):
    rng = np.random.default_rng(20261130)
    n = 8
    series = rng.uniform(1, 5, size=n - 1) - 1j * rng.uniform(5, 20, size=n - 1)
    y = np.zeros((n, n), dtype=complex)
    for i, value in enumerate(series):
        y[i, i] += value
        y[i + 1, i + 1] += value
        y[i, i + 1] -= value
        y[i + 1, i] -= value
    y += np.diag(1j * rng.uniform(0.01, 0.1, size=n))
    nodes = [f"n{i}" for i in range(n)]
    dense = kron_reduce(sp.csc_matrix(y), nodes, ["n0", "n7"])
    monkeypatch.setattr(admittance_module, "DENSE_LIMIT", 0)
    sparse = kron_reduce(sp.csc_matrix(y), nodes, ["n0", "n7"])
    assert np.allclose(dense, sparse, rtol=1e-12, atol=1e-12)


def test_compare_admittance_shunt_metric_isolates_shunt_errors():
    def pi_line(shunt):
        series = 10 - 40j
        return np.array([[series + shunt, -series], [-series, series + shunt]])

    reference = matrix_state("a", pi_line(0.01j), ["x", "y"]).admittance
    candidate = matrix_state("b", pi_line(0.012j), ["x", "y"]).admittance
    result = compare_admittance(reference, candidate)
    assert result.dY_shunt_rel == pytest.approx(0.2)
    assert result.dY_rel < 1e-3  # the entry-wise metric barely sees a 20 % shunt error
    assert result.shunt_argmax in ("x", "y")
    assert result.as_dict()["dY_shunt_rel"] == result.dY_shunt_rel
    assert result.n_common_nodes == 2 and result.n_struct == 0


def test_compare_admittance_reports_eliminated_nodes_and_argmax():
    reference = matrix_state("a", [[2, -1, 0], [-1, 2, -1], [0, -1, 2]], ["x", "mid", "y"]).admittance
    candidate = matrix_state("b", [[2, -1.1], [-1.1, 2]], ["x", "y"]).admittance
    result = compare_admittance(reference, candidate)
    assert result.n_eliminated_reference == 1 and result.n_eliminated_candidate == 0
    assert result.argmax is not None and set(result.argmax) <= {"x", "y"}


# --------------------------------------------------------------------------- branch-flow internals


def test_aux_resolver_resolves_chains_of_auxiliary_nodes():
    chain = [flow("t1", ("hv", "star"), "hv", 0j), flow("t2", ("star", "aux2"), "star", 0j),
             flow("t3", ("aux2", "lv"), "aux2", 0j)]
    resolve = _aux_resolver(chain, named={"hv", "lv"})
    assert resolve("hv") == frozenset({"hv"})
    assert resolve("star") == frozenset({"hv", "lv"})
    assert resolve("aux2") == frozenset({"hv", "lv"})


def test_group_skips_terminals_on_auxiliary_nodes_and_keys_by_far_end():
    star = flows(flow("w1", ("hv", "star"), "hv", 1j), flow("w1", ("hv", "star"), "star", -1j),
                 flow("w2", ("star", "lv"), "lv", 2j))
    grouped = _group(star, {"hv", "lv"})
    assert set(grouped) == {("hv", None, frozenset({"lv"})), ("lv", None, frozenset({"hv"}))}


def test_pair_by_name_sorted_names_and_order():
    a1, a2 = flow("p", ("x", "y"), "x", 1j), flow("q", ("x", "y"), "x", 2j)
    b1, b2 = flow("q", ("x", "y"), "x", 2j), flow("p", ("x", "y"), "x", 1j)
    pairs, left_ref, left_cand = _pair([[a1], [a2]], [[b1], [b2]])
    assert [(r.name, c.name) for r, c in pairs] == [("p", "p"), ("q", "q")] and not left_ref and not left_cand
    renamed = [[flow("z1", ("x", "y"), "x", 1j)], [flow("z2", ("x", "y"), "x", 2j)]]
    pairs, _, _ = _pair([[a2], [a1]], renamed)
    assert [(r.name, c.name) for r, c in pairs] == [("p", "z1"), ("q", "z2")]
    unnamed = [[flow(None, ("x", "y"), "x", 1j)]]
    pairs, left_ref, left_cand = _pair([[a1], [a2]], unnamed)
    assert len(pairs) == 1 and [f.name for f in left_ref] == ["q"] and not left_cand


def test_compare_branch_flows_relative_metric_and_loss_difference():
    reference = flows(flow("l", ("x", "y"), "x", 10 + 0j), flow("l", ("x", "y"), "y", -9.9 + 0j))
    candidate = flows(flow("l", ("x", "y"), "x", 10.5 + 0j), flow("l", ("x", "y"), "y", -9.9 + 0j))
    result = compare_branch_flows(reference, candidate)
    assert result.dS_br == pytest.approx(0.5)
    assert result.dS_br_rel == pytest.approx(0.05)
    assert result.dP_loss == pytest.approx(0.5)
    assert result.n_branch_points == 2
    assert result.argmax["terminal_bus"] == "x"
    assert result.as_dict()["n_unmatched_reference"] == 0


# --------------------------------------------------------------------------- sequence-domain comparison


def _phase_matrix(y0, y1, y2):
    """Two buses joined by a branch with sequence admittances (y0, y1, y2), in the phase frame."""
    from powermodelconverter.checks.admittance import _A, _A_INV

    branch = _A @ np.diag([y0, y1, y2]) @ _A_INV
    return np.block([[branch, -branch], [-branch, branch]])


PHASE_NODES = ["p.a", "p.b", "p.c", "q.a", "q.b", "q.c"]


def _phase_state(source, y0, y1, y2):
    y = NamedAdmittance(sp.csc_matrix(_phase_matrix(y0, y1, y2)), PHASE_NODES, "phase", source)
    return ToolState(source, admittance=y)


def test_three_phase_bus_detection():
    from powermodelconverter.checks.admittance import _three_phase_buses

    assert _three_phase_buses(PHASE_NODES) == ["p", "q"]
    assert _three_phase_buses(["p.a", "p.b"]) is None
    assert _three_phase_buses(["p.a", "p.b", "p.c", "p.n4"]) is None
    assert _three_phase_buses(["plain"]) is None


def test_to_sequence_recovers_the_sequence_admittances():
    from powermodelconverter.checks.admittance import _to_sequence

    y012 = _to_sequence(_phase_matrix(1 - 3j, 2 - 8j, 2 - 8j), ["p", "q"], PHASE_NODES)
    assert np.allclose(np.diag(y012)[:3], [1 - 3j, 2 - 8j, 2 - 8j])
    assert np.allclose(y012[:3, :3] - np.diag(np.diag(y012[:3, :3])), 0)


def test_sequence_comparison_separates_zero_sequence_differences():
    reference = _phase_state("a", 1 - 3j, 2 - 8j, 2 - 8j).admittance
    zero_only = _phase_state("b", 0.5 - 1j, 2 - 8j, 2 - 8j).admittance
    result = compare_admittance(reference, zero_only, sequence=True)
    assert result.comparison_frame == "sequence"
    assert result.dY_rel < 1e-12 and result.n_struct == 0
    assert result.dY_zero_rel == pytest.approx(abs(0.5 - 1j - (1 - 3j)) / abs(1 - 3j))
    assert result.dY_phase_rel > 0.1
    positive = _phase_state("c", 1 - 3j, 2.2 - 8j, 2.2 - 8j).admittance
    result = compare_admittance(reference, positive, sequence=True)
    assert result.dY_rel == pytest.approx(abs(0.2) / abs(2 - 8j))
    assert compare_admittance(reference, zero_only).comparison_frame == "nodes"


def test_sequence_comparison_falls_back_without_complete_buses():
    reduced = NamedAdmittance(sp.csc_matrix(np.array([[2, -1], [-1, 2]], dtype=complex)), ["p.a", "q.a"], "phase", "x")
    result = compare_admittance(reduced, reduced, sequence=True)
    assert result.comparison_frame == "nodes" and "not possible" in result.frame_note
    assert result.dY_phase_rel == result.dY_rel == 0.0


def test_admittance_check_uses_the_sequence_frame_for_phase_matrices():
    outcome = cert.admittance_check(_phase_state("a", 1 - 3j, 2 - 8j, 2 - 8j),
                                    _phase_state("b", 0.5 - 1j, 2 - 8j, 2 - 8j), "unbalanced_pmd")
    assert outcome.details["comparison_frame"] == "sequence"
    assert outcome.value < 1e-12 and outcome.details["dY_zero_rel"] > 0.1


def test_admittance_checks_report_entries_and_shunts_together():
    y = matrix_state("a", [[2, -1], [-1, 2]], ["x", "y"])
    shunted = matrix_state("b", [[2.1, -1], [-1, 2]], ["x", "y"])
    dy, dy_shunt, dy_zero = cert.admittance_checks(y, shunted, "balanced")
    assert (dy.name, dy_shunt.name, dy_zero.name) == ("dY", "dY_shunt", "dY_zero_line")
    assert dy_zero.status == cert.NA and "no zero sequence compared" in dy_zero.na_reason
    assert dy_shunt.value == pytest.approx(0.1 / 1.0) and dy_shunt.details["dY_shunt_argmax"] == "x"
    missing = cert.admittance_checks(y, ToolState("c"), "balanced")
    assert [o.status for o in missing] == [cert.NA, cert.NA, cert.NA]
    assert cert.admittance_check(y, shunted, "balanced").name == "dY"


def test_existing_tolerances_are_unchanged():
    """The dS/dV bounds are fixed; only the new checks' tolerances are calibrated."""
    from powermodelconverter.validation import tolerances as t

    assert t.BALANCED_TOLERANCES == {"slack_mva": 1e-3, "voltage_pu": 1e-3}
    assert t.UNBALANCED_PP_TOLERANCES == {"slack_mva": 1e-3, "voltage_pu": 1e-3}
    assert t.UNBALANCED_PMD_TOLERANCES == {"slack_mva": 1e-3, "voltage_pu": 5e-3}
    assert t.OPENDSS_BALANCED_TOLERANCES == {"slack_mva": 1.1e-1, "voltage_pu": 1e-3}
    assert t.OPENDSS_UNBALANCED_TOLERANCES == {"slack_mva": 1e-3, "voltage_pu": 1.6e-3}


def test_sequence_shunt_metric_ignores_zero_sequence_shunts():
    from powermodelconverter.checks.admittance import _A, _A_INV

    def with_shunt(y0_shunt, y1_shunt):
        m = _phase_matrix(1 - 3j, 2 - 8j, 2 - 8j)
        shunt = _A @ np.diag([y0_shunt, y1_shunt, y1_shunt]) @ _A_INV
        m[:3, :3] += shunt
        return NamedAdmittance(sp.csc_matrix(m), PHASE_NODES, "phase", "x")

    reference = with_shunt(0.01j, 0.02j)
    zero_only = compare_admittance(reference, with_shunt(0.05j, 0.02j), sequence=True)
    assert zero_only.dY_shunt_rel < 1e-9 and zero_only.dY_zero_rel > 0
    positive = compare_admittance(reference, with_shunt(0.01j, 0.024j), sequence=True)
    assert positive.dY_shunt_rel == pytest.approx(0.2, rel=1e-6) and positive.shunt_argmax in ("p.1", "p.2")


def test_new_check_tolerances_are_the_calibrated_values():
    """Set once from the calibration (tag tolerances-frozen); changing them invalidates later results."""
    from powermodelconverter.validation.tolerances import NEW_CHECK_TOLERANCES as t

    assert t["balanced"] == {"tau_Sbr": 1e-5, "tau_Yrel": 1e-10, "tau_Yshunt": 1e-9}
    assert t["unbalanced_pp"] == {"tau_Sbr": 1e-8, "tau_Yrel": 1e-10, "tau_Yshunt": 1e-10}
    assert t["unbalanced_pmd"] == {"tau_Sbr": 5e-2, "tau_Yrel": 5e-10, "tau_Yshunt": 2e-8}
    assert t["opendss_balanced"] == {"tau_Sbr": 5e-4, "tau_Yrel": 1e-10, "tau_Yshunt": 2e-9}
    assert t["opendss_unbalanced"] == {"tau_Sbr": 5e-2, "tau_Yrel": 1e-10, "tau_Yshunt": 5e-9}


def test_parallel_branches_with_duplicate_names_pair_by_closest_flow():
    ref = flows(flow("89-92", ("a", "b"), "a", 200 + 5j), flow("89-92", ("a", "b"), "a", 60 + 6j))
    cand = flows(flow("89-92", ("a", "b"), "a", 60 + 6j), flow("89-92", ("a", "b"), "a", 200 + 5j))
    assert compare_branch_flows(ref, cand).dS_br == 0.0
    shifted = flows(flow("89-92", ("a", "b"), "a", 61 + 6j), flow("89-92", ("a", "b"), "a", 199 + 5j))
    assert compare_branch_flows(ref, shifted).dS_br == pytest.approx(1.0)
    # unique names still pair by name, so a swap between named parallel branches stays visible
    named_ref = flows(flow("p", ("a", "b"), "a", 200j), flow("q", ("a", "b"), "a", 60j))
    named_swap = flows(flow("p", ("a", "b"), "a", 60j), flow("q", ("a", "b"), "a", 200j))
    assert compare_branch_flows(named_ref, named_swap).dS_br == pytest.approx(140.0)


def test_closest_pairing_greedy_beyond_seven():
    from powermodelconverter.checks.branch_flow import _closest_pairing

    ref = [flow("x", ("a", "b"), "a", complex(i)) for i in range(9)]
    cand = [flow("x", ("a", "b"), "a", complex(8 - i)) for i in range(9)]
    pairs = _closest_pairing(ref, cand)
    assert all(r.s_mva == c.s_mva for r, c in pairs)


# --------------------------------------------------------------------------- zero sequence without transformers


def _sequence_branch(y0, y1):
    from powermodelconverter.checks.admittance import _A, _A_INV

    return _A @ np.diag([y0, y1, y1]) @ _A_INV


def _chain(trafo_y0, line_y0, transformer_buses=None):
    """s --transformer-- p --line-- q in the phase frame (positive sequence fixed)."""
    t, l = _sequence_branch(trafo_y0, 5 - 20j), _sequence_branch(line_y0, 2 - 4j)
    z = np.zeros((3, 3), dtype=complex)
    matrix = np.block([[t, -t, z], [-t, t + l, -l], [z, -l, l]])
    nodes = [f"{bus}.{phase}" for bus in "spq" for phase in "abc"]
    return NamedAdmittance(sp.csc_matrix(matrix), nodes, "phase", "x", transformer_buses=transformer_buses)


def test_named_admittance_normalises_transformer_buses():
    assert _chain(1, 1, transformer_buses={" S ", "P"}).transformer_buses == frozenset({"s", "p"})
    assert _chain(1, 1).transformer_buses is None


def test_zero_line_metric_leaves_out_entries_between_transformer_terminals():
    known = {"s", "p"}
    reference = _chain(1 - 3j, 0.5 - 2j, known)
    trafo_only = compare_admittance(reference, _chain(0.2 - 1j, 0.5 - 2j), sequence=True)
    assert trafo_only.dY_zero_rel > 0.1 and trafo_only.dY_zero_line_rel == pytest.approx(0.0, abs=1e-12)
    assert trafo_only.dY_rel < 1e-12  # positive/negative sequence untouched
    line = compare_admittance(reference, _chain(1 - 3j, 0.6 - 2j), sequence=True)
    assert line.dY_zero_line_rel == pytest.approx(abs(0.1) / abs(0.5 - 2j), rel=1e-9)
    assert line.as_dict()["dY_zero_line_rel"] == line.dY_zero_line_rel
    # the candidate's transformer buses are enough
    assert compare_admittance(_chain(1 - 3j, 0.5 - 2j), _chain(1 - 3j, 0.6 - 2j, known),
                              sequence=True).dY_zero_line_rel > 0


def test_zero_line_metric_is_none_without_transformer_buses_or_line_entries():
    unknown = compare_admittance(_chain(1 - 3j, 0.5 - 2j), _chain(1 - 3j, 0.6 - 2j), sequence=True)
    assert unknown.dY_zero_line_rel is None and "unknown" in unknown.zero_line_note
    everywhere = {"s", "p", "q"}
    none_left = compare_admittance(_chain(1 - 3j, 0.5 - 2j, everywhere), _chain(1 - 3j, 0.6 - 2j), sequence=True)
    assert none_left.dY_zero_line_rel is None and "no zero-sequence entry" in none_left.zero_line_note


def test_zero_line_check_statuses():
    reference = ToolState("a", admittance=_chain(1 - 3j, 0.5 - 2j, {"s", "p"}))
    changed = ToolState("b", admittance=_chain(1 - 3j, 0.6 - 2j))
    comparison = compare_admittance(reference.admittance, changed.admittance, sequence=True)
    assert cert.zero_line_check(comparison, 1e-3).status == cert.FAIL
    assert cert.zero_line_check(comparison, 1.0).status == cert.PASS
    assert cert.zero_line_check(comparison, None).na_reason == "tolerance not calibrated yet"
    no_line = compare_admittance(_chain(1 - 3j, 0.5 - 2j), _chain(1 - 3j, 0.5 - 2j), sequence=True)
    assert cert.zero_line_check(no_line, 1.0).status == cert.NA
    outcomes = cert.admittance_checks(reference, changed, "unbalanced_pmd")
    assert outcomes[2].name == "dY_zero_line" and outcomes[2].value > 0
    assert outcomes[2].details["dY_zero_rel"] == comparison.dY_zero_rel
    assert "dY_zero_line" in cert.GATING_CHECKS


def test_second_freeze_values():
    """Set once from the second calibration (tag tolerances-frozen-2); changing them invalidates later results."""
    from powermodelconverter.validation.tolerances import REPORTED_DATA_DRIVEN_BOUNDS as r
    from powermodelconverter.validation.tolerances import ZERO_SEQUENCE_TOLERANCES as z

    assert {k: v["tau_Yzero"] for k, v in z.items()} == {
        "balanced": None, "unbalanced_pp": 1e-10, "unbalanced_pmd": 1e-10, "opendss_balanced": None,
        "opendss_unbalanced": 1e-10}
    assert r == {
        "balanced": {"slack_mva": 1e-4, "voltage_pu": 1e-3},
        "unbalanced_pp": {"slack_mva": 1e-8, "voltage_pu": 1e-8},
        "unbalanced_pmd": {"slack_mva": 5e-4, "voltage_pu": 5e-3},
        "opendss_balanced": {"slack_mva": 5e-4, "voltage_pu": 5e-4},
        "opendss_unbalanced": {"slack_mva": 5e-4, "voltage_pu": 1.6e-3},
    }


def test_existing_checks_give_ds_as_not_applicable_with_a_slack_reason():
    ds, dv = cert.existing_checks(slack_delta_mva=None, max_voltage_delta_pu=1e-5, compared_points=3,
                                  route_class="balanced", slack_na_reason="no slack injection in the reference")
    assert ds.status == cert.NA and ds.value is None
    assert ds.na_reason == "no slack injection in the reference"
    assert ds.tolerance == cert.route_class_tolerances("balanced")["slack_mva"]
    assert dv.status == cert.PASS
