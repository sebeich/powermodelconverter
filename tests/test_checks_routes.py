"""Unit tests for checks.routes (wiring of the checks into the validation routes)."""

from __future__ import annotations

import math

import numpy as np
import pandapower as pp
import pytest
import scipy.sparse as sp

from powermodelconverter.checks import routes
from powermodelconverter.checks.certificate import NA
from powermodelconverter.checks.state import BranchFlowSet, BranchTerminalFlow, NamedAdmittance, ToolState
from powermodelconverter.validation.result import ValidationResult
from test_checks_core import ring_4bus, unbalanced_branch_loads


def _state(base=None):
    flows = BranchFlowSet([BranchTerminalFlow("line", "l", ("a", "b"), "a", 1 + 1j, "a")], "phase", "t")
    y = NamedAdmittance(sp.csc_matrix(np.array([[2, -1], [-1, 2]], dtype=complex)), ["a.a", "b.a"], "phase", "t")
    return ToolState("t", branch_flows=flows, admittance=y, base_mva=base)


def _result(**details):
    return ValidationResult(case_id="c", passed=True, slack_delta_mva=1e-6, max_voltage_delta_pu=1e-7,
                            details=details or {"compared_buses": 4})


def test_unavailable_sets_both_reasons():
    state = routes.unavailable("tool", "why")
    assert state.source == "tool"
    assert state.na_reasons == {"branch_flows": "why", "admittance": "why"}


def test_capture_passes_states_through_and_turns_errors_into_reasons():
    state = _state()
    assert routes.capture("t", lambda: state) is state

    def broken():
        raise RuntimeError("boom")

    failed = routes.capture("t", broken)
    assert failed.branch_flows is None and failed.admittance is None
    assert "RuntimeError: boom" in failed.na_reasons["admittance"]
    assert "test_checks_routes.py" in failed.na_reasons["branch_flows"]


def test_with_base_and_rebase():
    state = routes.with_base(_state(), 1.0)
    assert state.base_mva == 1.0
    rebased = routes.rebase(state, 100.0)
    assert rebased is not state
    assert np.allclose(rebased.admittance.matrix.toarray(), state.admittance.matrix.toarray() / 100.0)
    assert rebased.base_mva == 100.0 and rebased.branch_flows is state.branch_flows
    assert "rescaled from 1 to hub S_base 100 MVA" in rebased.admittance.notes[-1]
    assert routes.rebase(rebased, 100.0) is rebased  # already on that base
    assert routes.rebase(_state(base=None), 100.0).base_mva is None  # unknown base: unchanged
    no_matrix = ToolState("t", base_mva=1.0)
    assert routes.rebase(no_matrix, 100.0) is no_matrix


def test_rename_buses_renames_buses_terminals_and_phase_nodes():
    renamed = routes.rename_buses(_state(base=5.0), {"A": "X"})
    flow = renamed.branch_flows.flows[0]
    assert flow.buses == ("x", "b") and flow.terminal_bus == "x"
    assert renamed.admittance.nodes == ["x.a", "b.a"]
    assert renamed.base_mva == 5.0
    plain = NamedAdmittance(sp.eye(1, dtype=complex), ["a"], "balanced", "t")
    assert routes.rename_buses(ToolState("t", admittance=plain), {"a": "z"}).admittance.nodes == ["z"]
    assert routes.rename_buses(ToolState("t"), {"a": "z"}).branch_flows is None


def test_hub_state_balanced_and_phase_frames():
    net = ring_4bus()
    pp.runpp(net)
    state = routes.hub_state(net)
    assert state.base_mva == float(net.sn_mva)
    assert len(state.branch_flows.flows) == 8 and state.admittance.frame == "balanced"
    unsolved_3ph = routes.hub_state(net, frame="phase")
    assert "admittance" in unsolved_3ph.na_reasons  # runpp, not runpp_3ph: no sequence matrices
    net3 = unbalanced_branch_loads()
    pp.runpp_3ph(net3)
    phase = routes.hub_state(net3, frame="phase")
    assert phase.admittance.frame == "phase" and {f.phase for f in phase.branch_flows.flows} == {"a", "b", "c"}


def _switched_net():
    net = pp.create_empty_network(sn_mva=10)
    a = pp.create_bus(net, 20, name="A")
    b = pp.create_bus(net, 20, name="B")
    c = pp.create_bus(net, 20, name="C")
    pp.create_switch(net, a, b, et="b", closed=True)
    pp.create_ext_grid(net, a)
    pp.create_line_from_parameters(net, b, c, 1.0, 0.1, 0.3, 10.0, 1.0, name="L")
    pp.create_load(net, c, p_mw=1.0)
    pp.runpp(net)
    return net


def test_fused_bus_names_and_fused_hub_flows():
    net = _switched_net()
    fused = routes.fused_bus_names(net)
    assert fused[0] == fused[1] == "a|b" and fused[2] == "c"
    plain = routes.hub_state(net)
    assert {f.terminal_bus for f in plain.branch_flows.flows} == {"b", "c"}
    merged = routes.hub_state(net, fuse_buses=True)
    assert {f.terminal_bus for f in merged.branch_flows.flows} == {"a|b", "c"}
    assert any("fused" in note for note in merged.branch_flows.notes)
    assert "a|b" in merged.admittance.nodes


def test_hub_kv_ln_positional_and_powermodels_names():
    net = _switched_net()
    assert routes.hub_kv_ln(net)["a"] == pytest.approx(20 / math.sqrt(3))
    assert routes.positional_bus_names(net, [10, 20, 30]) == {10: "a", 20: "b", 30: "c"}
    assert routes.positional_bus_names(net, [10, 20]) == {}
    assert routes.powermodels_bus_names(net, {0: 1, 1: 1, 2: 2, 99: 3}) == {1: "a|b", 2: "c"}


def test_compared_points_prefers_buses_then_nodes_then_points():
    assert routes._compared_points({"compared_buses": 3, "compared_nodes": 9}) == 3
    assert routes._compared_points({"compared_nodes": 9}) == 9
    assert routes._compared_points({"compared_points": 2}) == 2
    assert routes._compared_points({}) == 0


def test_attach_writes_the_certificate():
    reference = routes.with_base(_state(), 1.0)
    candidate = routes.with_base(_state(), 1.0)
    result = routes.attach(_result(), route_class="unbalanced_pp", reference=reference, candidate=candidate,
                           hub_base_mva=2.0)
    checks = result.checks
    assert checks["route_class"] == "unbalanced_pp" and checks["schema"] == routes.CHECKS_SCHEMA_VERSION
    assert set(checks["checks"]) == {"dS", "dV", "dS_br", "dY", "dY_shunt", "dY_zero_line"}
    assert checks["check_class"] == "unbalanced_pp"
    assert checks["checks"]["dS_br"]["value"] == 0.0 and checks["checks"]["dY"]["value"] == 0.0
    assert checks["reference_side"] == "t" and checks["gate"]["passed"] is True
    assert checks["checks"]["dV"]["details"]["compared_points"] == 4
    assert routes.attach(None, route_class="balanced", reference=None, candidate=None) is None


def test_attach_without_states_and_with_a_failing_check(monkeypatch):
    result = routes.attach(_result(), route_class="balanced", reference=None, candidate=_state())
    assert result.checks["checks"]["dY"]["status"] == NA
    assert "no reference-side state" in result.checks["checks"]["dY"]["na_reason"]

    def explode(*args, **kwargs):
        raise ValueError("bad")

    monkeypatch.setattr(routes, "run_new_checks", explode)
    result = routes.attach(_result(), route_class="balanced", reference=_state(), candidate=_state())
    assert result.checks["checks"]["dS_br"]["na_reason"].startswith("check evaluation failed: ValueError")


def test_not_wired_reports_the_reason_on_both_new_checks():
    result = routes.not_wired(_result(), route_class="balanced", reason="no extractor")
    for name in ("dS_br", "dY", "dY_shunt", "dY_zero_line"):
        assert result.checks["checks"][name]["status"] == NA
        assert result.checks["checks"][name]["na_reason"] == "no extractor"


def test_attach_uses_the_check_class_for_the_new_checks_only():
    result = routes.attach(_result(), route_class="balanced", check_class="opendss_balanced",
                           reference=_state(), candidate=_state())
    assert result.checks["route_class"] == "balanced" and result.checks["check_class"] == "opendss_balanced"
    assert result.checks["checks"]["dS"]["tolerance"] == 1e-3  # balanced dS bound, not the OpenDSS one


def _mismatched_state():
    """Like _state(), but the admittance differs by 10 % on one diagonal entry, so dY and dY_shunt fail."""
    state = _state()
    y = NamedAdmittance(sp.csc_matrix(np.array([[2.2, -1], [-1, 2]], dtype=complex)), ["a.a", "b.a"], "phase", "t")
    return ToolState("t", branch_flows=state.branch_flows, admittance=y, base_mva=state.base_mva)


def test_attach_fails_the_route_when_an_applicable_check_fails():
    result = routes.attach(_result(), route_class="balanced", reference=_state(), candidate=_mismatched_state())
    assert result.checks["gate"]["passed"] is False
    assert "dY" in result.checks["gate"]["failed_checks"]
    assert result.passed is False


def test_attach_keeps_a_passing_route_when_every_check_passes():
    result = routes.attach(_result(), route_class="balanced", reference=_state(), candidate=_state())
    assert result.checks["gate"]["passed"] is True
    assert result.passed is True


def test_attach_does_not_fail_a_route_on_checks_that_are_not_applicable():
    result = routes.not_wired(_result(), route_class="balanced", reason="no extractor")
    assert result.checks["gate"]["not_applicable_checks"] == ["dS_br", "dY", "dY_shunt", "dY_zero_line"]
    assert result.passed is True


def test_attach_never_turns_a_failed_route_into_a_passing_one():
    failed = _result()
    failed.passed = False
    result = routes.attach(failed, route_class="balanced", reference=_state(), candidate=_state())
    assert result.checks["gate"]["passed"] is True
    assert result.passed is False


def test_attach_reports_ds_as_not_applicable_when_the_reference_has_no_slack_injection():
    result = _result(compared_buses=4, slack_na_reason="reference carries no slack injection")
    result.slack_delta_mva = None
    result = routes.not_wired(result, route_class="balanced", reason="no extractor")
    ds = result.checks["checks"]["dS"]
    assert ds["status"] == NA and ds["value"] is None
    assert ds["na_reason"] == "reference carries no slack injection"
    assert result.checks["checks"]["dV"]["status"] == "pass"
    assert "dS" in result.checks["gate"]["not_applicable_checks"]
    assert result.passed is True


def test_attach_judges_ds_when_no_slack_reason_is_given():
    result = routes.not_wired(_result(), route_class="balanced", reason="no extractor")
    assert result.checks["checks"]["dS"]["status"] == "pass"
    assert result.checks["checks"]["dS"]["na_reason"] is None
