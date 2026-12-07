"""Unit tests for the branch-flow, Y-bus, several-operating-point and certificate checks."""

from __future__ import annotations

import numpy as np
import pandapower as pp
import pytest
import scipy.sparse as sp

from powermodelconverter.checks.admittance import compare_admittance, kron_reduce
from powermodelconverter.checks.branch_flow import compare_branch_flows
from powermodelconverter.checks.certificate import FAIL, NA, PASS, admittance_check, branch_flow_check, gate
from powermodelconverter.checks.extract_pandapower import (
    _A,
    _A_INV,
    admittance_3ph,
    admittance_balanced,
    branch_flows_3ph,
    branch_flows_balanced,
)
from powermodelconverter.checks.state import BranchFlowSet, BranchTerminalFlow, NamedAdmittance, ToolState


def ring_4bus():
    """core_bal_ring_4bus from the validation inventory."""
    net = pp.create_empty_network(sn_mva=100)
    buses = [pp.create_bus(net, vn_kv=110, name=f"B{i}") for i in range(4)]
    pp.create_ext_grid(net, buses[0], vm_pu=1.0, va_degree=0.0, name="Slack")
    for i, (fb, tb, r, x) in enumerate(((0, 1, 0.03, 0.12), (1, 2, 0.04, 0.15), (2, 3, 0.05, 0.18), (3, 0, 0.06, 0.21)), start=1):
        pp.create_line_from_parameters(
            net, buses[fb], buses[tb], length_km=5.0, r_ohm_per_km=r, x_ohm_per_km=x,
            c_nf_per_km=7.0, max_i_ka=1.0, r0_ohm_per_km=r * 3.0, x0_ohm_per_km=x * 3.0,
            c0_nf_per_km=3.5, g_us_per_km=0.0, g0_us_per_km=0.0, name=f"L{i}")
    pp.create_load(net, buses[1], p_mw=15.0, q_mvar=4.0, name="LD1")
    pp.create_load(net, buses[2], p_mw=20.0, q_mvar=5.5, name="LD2")
    pp.create_load(net, buses[3], p_mw=12.0, q_mvar=3.0, name="LD3")
    return net


def unbalanced_branch_loads():
    """core_unb_branch_loads from the validation inventory."""
    net = pp.create_empty_network(sn_mva=1.0)
    b0 = pp.create_bus(net, vn_kv=20.0, name="USRC")
    b1 = pp.create_bus(net, vn_kv=0.4, name="UB1")
    b2 = pp.create_bus(net, vn_kv=0.4, name="UB2")
    pp.create_ext_grid(net, b0, vm_pu=1.0, va_degree=0.0, name="Slack", s_sc_max_mva=1000.0,
                       rx_max=0.1, x0x_max=1.0, r0x0_max=0.1)
    pp.create_transformer_from_parameters(
        net, hv_bus=b0, lv_bus=b1, sn_mva=1.0, vn_hv_kv=20.0, vn_lv_kv=0.4, vk_percent=6.0,
        vkr_percent=1.0, pfe_kw=0.0, i0_percent=0.0, shift_degree=0.0, vector_group="YNyn",
        vk0_percent=6.0, vkr0_percent=1.0, mag0_percent=100.0, mag0_rx=0.0, si0_hv_partial=0.9)
    pp.create_line_from_parameters(
        net, b1, b2, length_km=0.2, r_ohm_per_km=0.4, x_ohm_per_km=0.08, c_nf_per_km=0.0,
        max_i_ka=0.4, r0_ohm_per_km=1.2, x0_ohm_per_km=0.24, c0_nf_per_km=0.0, g_us_per_km=0.0,
        g0_us_per_km=0.0, name="UL")
    pp.create_asymmetric_load(net, b1, p_a_mw=0.02, q_a_mvar=0.006, p_b_mw=0.0, q_b_mvar=0.0,
                              p_c_mw=0.03, q_c_mvar=0.009, name="AL1", type="wye")
    pp.create_asymmetric_load(net, b2, p_a_mw=0.0, q_a_mvar=0.0, p_b_mw=0.025, q_b_mvar=0.007,
                              p_c_mw=0.015, q_c_mvar=0.004, name="AL2", type="wye")
    return net


# --- Kron reduction and Y comparison -------------------------------------------------

def _chain_y(y1: complex, y2: complex) -> sp.csc_matrix:
    return sp.csc_matrix(np.array([[y1, -y1, 0], [-y1, y1 + y2, -y2], [0, -y2, y2]], dtype=complex))


def test_kron_reduction_of_series_chain_gives_series_admittance():
    y1, y2 = 1 / (0.01 + 0.1j), 1 / (0.02 + 0.05j)
    reduced = kron_reduce(_chain_y(y1, y2), ["a", "m", "b"], ["a", "b"])
    y_series = 1 / (1 / y1 + 1 / y2)
    np.testing.assert_allclose(reduced, [[y_series, -y_series], [-y_series, y_series]], rtol=1e-12)


def test_compare_admittance_identical_and_perturbed():
    y = _chain_y(1 / (0.01 + 0.1j), 1 / (0.02 + 0.05j))
    ref = NamedAdmittance(y, ["a", "m", "b"], "balanced", "ref")
    same = compare_admittance(ref, NamedAdmittance(y.copy(), ["A", "M", "B"], "balanced", "cand"))
    assert same.dY_rel < 1e-14 and same.n_struct == 0
    perturbed = compare_admittance(ref, NamedAdmittance(_chain_y(1.01 / (0.01 + 0.1j), 1 / (0.02 + 0.05j)),
                                                        ["a", "m", "b"], "balanced", "cand"))
    assert perturbed.dY_rel == pytest.approx(0.01, rel=1e-9)
    assert perturbed.n_struct == 0


def test_compare_admittance_counts_structural_defects():
    y = _chain_y(1 / (0.01 + 0.1j), 1 / (0.02 + 0.05j)).toarray()
    broken = y.copy()
    broken[0, 2] = broken[2, 0] = -1.0  # a branch that does not exist on the reference side
    result = compare_admittance(NamedAdmittance(sp.csc_matrix(y), ["a", "m", "b"], "balanced", "ref"),
                                NamedAdmittance(sp.csc_matrix(broken), ["a", "m", "b"], "balanced", "cand"))
    assert result.n_struct == 2


def test_kron_reduction_eliminates_auxiliary_star_point():
    """A 3-winding star expansion and its Kron-reduced form compare equal."""
    ys = [1 / (0.01 + 0.08j), 1 / (0.02 + 0.1j), 1 / (0.015 + 0.09j)]
    full = np.zeros((4, 4), dtype=complex)  # hv, mv, lv, star
    for k, y in enumerate(ys):
        full[k, k] += y
        full[3, 3] += y
        full[k, 3] -= y
        full[3, k] -= y
    reduced = kron_reduce(sp.csc_matrix(full), ["hv", "mv", "lv", "star"], ["hv", "mv", "lv"])
    ref = NamedAdmittance(sp.csc_matrix(reduced), ["hv", "mv", "lv"], "balanced", "ref")
    cand = NamedAdmittance(sp.csc_matrix(full), ["hv", "mv", "lv", "__aux_star"], "balanced", "cand")
    result = compare_admittance(ref, cand)
    assert result.dY_rel < 1e-12 and result.n_eliminated_candidate == 1


# --- branch flows ---------------------------------------------------------------------

def test_pandapower_sign_convention_on_ring_4bus():
    """Power into the line at both terminals sums to the line losses, which are >= 0."""
    net = ring_4bus()
    pp.runpp(net)
    flows = branch_flows_balanced(net)
    by_line: dict[str, float] = {}
    for flow in flows.flows:
        by_line[flow.name] = by_line.get(flow.name, 0.0) + flow.s_mva.real
    assert set(by_line) == {"l1", "l2", "l3", "l4"}
    for name, loss in by_line.items():
        assert loss >= 0.0
        assert loss == pytest.approx(float(net.res_line.loc[net.line.name.str.lower() == name, "pl_mw"].iloc[0]), abs=1e-9)


def test_branch_flow_comparison_matches_reversed_orientation_and_detects_swap():
    def flow(name, buses, terminal, s):
        return BranchTerminalFlow("line", name, buses, terminal, s)

    reference = BranchFlowSet([flow("L1", ("A", "B"), "A", 10 + 2j), flow("L1", ("A", "B"), "B", -9.9 - 1.8j)],
                              "balanced", "ref")
    reversed_candidate = BranchFlowSet([flow(None, ("B", "A"), "B", -9.9 - 1.8j), flow(None, ("B", "A"), "A", 10 + 2j)],
                                       "balanced", "cand")
    result = compare_branch_flows(reference, reversed_candidate)
    assert result.n_branch_points == 2 and result.dS_br == 0.0

    # Two parallel lines whose parameters are swapped: voltages identical, flows exchanged.
    ref_parallel = BranchFlowSet([flow("P1", ("A", "B"), "A", 6 + 1j), flow("P2", ("A", "B"), "A", 4 + 1j)],
                                 "balanced", "ref")
    swapped = BranchFlowSet([flow("P1", ("A", "B"), "A", 4 + 1j), flow("P2", ("A", "B"), "A", 6 + 1j)],
                            "balanced", "cand")
    assert compare_branch_flows(ref_parallel, swapped).dS_br == pytest.approx(2.0)


def test_unmatched_branch_fails_the_check():
    reference = ToolState("ref", branch_flows=BranchFlowSet(
        [BranchTerminalFlow("line", "L1", ("A", "B"), "A", 1 + 0j),
         BranchTerminalFlow("line", "L2", ("A", "C"), "A", 1 + 0j)], "balanced", "ref"))
    candidate = ToolState("cand", branch_flows=BranchFlowSet(
        [BranchTerminalFlow("line", "L1", ("A", "B"), "A", 1 + 0j)], "balanced", "cand"))
    outcome = branch_flow_check(reference, candidate, "balanced")
    assert outcome.status == FAIL and outcome.details["n_unmatched_reference"] == 1


def test_uncalibrated_tolerance_is_reported_as_not_applicable_and_does_not_gate(monkeypatch):
    from powermodelconverter.validation import tolerances

    net = ring_4bus()
    pp.runpp(net)
    state = ToolState("pp", branch_flows=branch_flows_balanced(net), admittance=admittance_balanced(net))
    calibrated = [branch_flow_check(state, state, "balanced"), admittance_check(state, state, "balanced")]
    assert [o.status for o in calibrated] == [PASS, PASS]
    monkeypatch.setitem(tolerances.NEW_CHECK_TOLERANCES, "balanced",
                        {"tau_Sbr": None, "tau_Yrel": None, "tau_Yshunt": None})
    outcomes = [branch_flow_check(state, state, "balanced"), admittance_check(state, state, "balanced")]
    assert [o.status for o in outcomes] == [NA, NA]
    assert all("not calibrated" in o.na_reason for o in outcomes)
    assert outcomes[0].value == 0.0 and outcomes[1].value == 0.0
    assert gate(outcomes)["passed"] and PASS not in [o.status for o in outcomes]


# --- pandapower admittance --------------------------------------------------------------

def test_pandapower_ybus_of_single_line_matches_hand_calculation():
    net = pp.create_empty_network(sn_mva=100, f_hz=50)
    a = pp.create_bus(net, vn_kv=110, name="A")
    b = pp.create_bus(net, vn_kv=110, name="B")
    pp.create_ext_grid(net, a)
    pp.create_line_from_parameters(net, a, b, length_km=10, r_ohm_per_km=0.1, x_ohm_per_km=0.4,
                                   c_nf_per_km=10, max_i_ka=1, name="L")
    y = admittance_balanced(net)
    z_base = 110.0**2 / 100.0
    y_series = 1 / ((1.0 + 4.0j) / z_base)
    b_half = 2 * np.pi * 50 * 10e-9 * 10 * z_base / 2
    expected = np.array([[y_series + 1j * b_half, -y_series], [-y_series, y_series + 1j * b_half]])
    index = [y.nodes.index("a"), y.nodes.index("b")]
    np.testing.assert_allclose(y.matrix.toarray()[np.ix_(index, index)], expected, rtol=1e-10)


def test_phase_frame_ybus_decomposes_back_to_the_balanced_positive_sequence():
    net = unbalanced_branch_loads()
    pp.runpp_3ph(net, numba=False)
    y_abc = admittance_3ph(net)
    assert y_abc.transformer_buses == frozenset({"usrc", "ub1"})
    y1 = admittance_balanced(net)
    # Positive-sequence block of each bus pair equals the balanced Y-bus entry.
    for i, bus_i in enumerate(["usrc", "ub1", "ub2"]):
        for j, bus_j in enumerate(["usrc", "ub1", "ub2"]):
            rows = [y_abc.nodes.index(f"{bus_i}.{p}") for p in "abc"]
            cols = [y_abc.nodes.index(f"{bus_j}.{p}") for p in "abc"]
            block = y_abc.matrix.toarray()[np.ix_(rows, cols)]
            seq = _A_INV @ block @ _A
            expected = y1.matrix.toarray()[y1.nodes.index(bus_i), y1.nodes.index(bus_j)]
            assert seq[1, 1] == pytest.approx(expected, rel=1e-9, abs=1e-9)


def test_pandapower_3ph_flows_per_phase_sum_to_losses():
    net = unbalanced_branch_loads()
    pp.runpp_3ph(net, numba=False)
    flows = branch_flows_3ph(net)
    assert {f.phase for f in flows.flows} == {"a", "b", "c"}
    line_total = sum(f.s_mva.real for f in flows.flows if f.name == "ul")
    expected = float(net.res_line_3ph[["pl_a_mw", "pl_b_mw", "pl_c_mw"]].sum(axis=1).iloc[0])
    assert line_total == pytest.approx(expected, abs=1e-9)
    assert line_total >= 0.0


def test_multi_op_scales_loads_and_non_slack_generation_only():
    from powermodelconverter.checks.multi_op import scale_net

    net = ring_4bus()
    pp.create_gen(net, 2, p_mw=10.0, vm_pu=1.0, name="G")
    pp.create_gen(net, 3, p_mw=5.0, vm_pu=1.0, slack=True, name="S")
    pp.create_sgen(net, 1, p_mw=2.0, q_mvar=1.0)
    scaled = scale_net(net, 0.25)
    assert scaled.load.p_mw.tolist() == [v * 0.25 for v in net.load.p_mw]
    assert scaled.load.q_mvar.tolist() == [v * 0.25 for v in net.load.q_mvar]
    assert scaled.sgen.p_mw.iloc[0] == 0.5
    assert scaled.gen.p_mw.tolist() == [2.5, 5.0]  # slack generator untouched
    assert net.load.p_mw.iloc[0] == 15.0  # original not modified


def test_multi_op_source_non_convergence_is_na_and_target_failure_is_fail():
    from powermodelconverter.checks.multi_op import evaluate
    from powermodelconverter.validation.result import ValidationResult

    def result_with(value):
        result = ValidationResult(case_id="x", passed=True, slack_delta_mva=value, max_voltage_delta_pu=value)
        result.checks = {"checks": {
            name: {"status": PASS, "value": value, "tolerance": 1.0, "ratio": value, "na_reason": None}
            for name in ("dS", "dV", "dS_br")}}
        return result

    def run_at(lam):
        if lam == 1.25:
            raise RuntimeError("target diverged")
        return result_with(0.5)

    summary = evaluate(result_with(0.1), run_at, source_converges=lambda lam: lam != 0.25)
    assert summary["per_lambda"]["0.25"]["dS"]["status"] == NA
    assert summary["per_lambda"]["1.25"]["dS"]["status"] == FAIL
    assert summary["summary"]["dS"]["status"] == FAIL
    summary = evaluate(result_with(0.1), lambda lam: result_with(0.5), source_converges=lambda lam: True)
    assert summary["summary"]["dV"] == {"max_ratio": 0.5, "max_value": 0.5, "status": PASS, "n_lambda_na": 0}


def test_t_versus_pi_transformer_gap_is_small_and_vanishes_without_magnetising_branch():
    """The hub side must use the target's transformer model; quantify the T vs pi gap."""

    def trafo_net(i0_percent: float, pfe_kw: float):
        net = pp.create_empty_network(sn_mva=100)
        hv = pp.create_bus(net, 110, name="HV")
        lv = pp.create_bus(net, 20, name="LV")
        pp.create_ext_grid(net, hv)
        pp.create_transformer_from_parameters(net, hv, lv, sn_mva=40, vn_hv_kv=110, vn_lv_kv=20, vkr_percent=0.5,
                                              vk_percent=12, pfe_kw=pfe_kw, i0_percent=i0_percent, name="T1")
        return net

    for i0, pfe, expect_gap in ((0.0, 0.0, False), (0.5, 30.0, True)):
        net = trafo_net(i0, pfe)
        comparison = compare_admittance(admittance_balanced(net, trafo_model="pi"),
                                        admittance_balanced(net, trafo_model="t"))
        if expect_gap:
            assert 1e-8 < comparison.dY_rel < 1e-2, comparison.as_dict()
        else:
            assert comparison.dY_rel < 1e-12, comparison.as_dict()


def test_multi_op_of_a_route_pending_at_base_is_not_applicable():
    from powermodelconverter.checks.multi_op import evaluate
    from powermodelconverter.validation.result import ValidationResult

    pending = ValidationResult(case_id="x", passed=False, slack_delta_mva=float("inf"),
                               max_voltage_delta_pu=float("inf"), status="pending", notes="unsupported vector group")
    summary = evaluate(pending, lambda lam: pending, source_converges=lambda lam: True)
    assert all(entry["status"] == NA for entry in summary["summary"].values())
    assert "route pending" in summary["na_reason"]
