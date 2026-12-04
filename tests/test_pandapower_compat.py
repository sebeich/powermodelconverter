"""Shunts at the external-grid bus in pandapower's three-phase power flow."""

from __future__ import annotations

import warnings

import numpy as np
import pandapower as pp
import pytest

from powermodelconverter.core.model import CanonicalCase
from powermodelconverter.core.pandapower_backend import PandapowerAdapter
from powermodelconverter.core.pandapower_compat import additive_bus_shunts

PHASES = ["p_a_mw", "q_a_mvar", "p_b_mw", "q_b_mvar", "p_c_mw", "q_c_mvar"]
TRAFO_HV = ["p_a_hv_mw", "q_a_hv_mvar", "p_b_hv_mw", "q_b_hv_mvar", "p_c_hv_mw", "q_c_hv_mvar"]


def _net(shunt_q: float | None = None, in_service: bool = True, shunt_bus: int = 0):
    net = pp.create_empty_network(sn_mva=1.0)
    hv = pp.create_bus(net, 20.0, name="hv")
    lv = pp.create_bus(net, 0.4, name="lv")
    pp.create_ext_grid(net, hv, s_sc_max_mva=1e4, rx_max=0.1, x0x_max=1.0, r0x0_max=0.1)
    pp.create_transformer_from_parameters(net, hv, lv, 1.0, 20.0, 0.4, 1.0, 6.0, 0.0, 0.0, vector_group="YNyn",
                                          vk0_percent=6.0, vkr0_percent=1.0, mag0_percent=100.0, mag0_rx=0.0,
                                          si0_hv_partial=0.9)
    pp.create_asymmetric_load(net, lv, p_a_mw=0.04, q_a_mvar=0.01, p_b_mw=0.03, q_b_mvar=0.008,
                              p_c_mw=0.05, q_c_mvar=0.012)
    if shunt_q is not None:
        pp.create_shunt(net, [hv, lv][shunt_bus], q_mvar=shunt_q, p_mw=0.0, in_service=in_service)
    return net


def _solve(net, shim: bool = True):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        if shim:
            with additive_bus_shunts():
                pp.runpp_3ph(net, numba=False)
        else:
            pp.runpp_3ph(net, numba=False)
    return net


def _slack(net) -> np.ndarray:
    return net.res_ext_grid_3ph[PHASES].to_numpy().ravel()


@pytest.mark.parametrize("shunt_q, in_service", [(0.0, True), (5e-7, False), (0.0, False)])
def test_zero_or_out_of_service_slack_bus_shunt_changes_nothing(shunt_q, in_service):
    reference = _solve(_net())
    with_shunt = _solve(_net(shunt_q, in_service))
    np.testing.assert_allclose(_slack(with_shunt), _slack(reference), atol=1e-12)
    np.testing.assert_allclose(with_shunt.res_trafo_3ph[TRAFO_HV].to_numpy(),
                               reference.res_trafo_3ph[TRAFO_HV].to_numpy(), atol=1e-12)


def test_slack_bus_shunt_only_adds_its_own_power():
    """The external-grid bus is held at 1 p.u. (positive sequence), so a shunt there
    leaves the downstream flows (nearly) unchanged and adds ~q to the slack."""
    q = 0.05
    reference = _solve(_net())
    with_shunt = _solve(_net(-q))  # pandapower: q_mvar < 0 is capacitive
    np.testing.assert_allclose(with_shunt.res_trafo_3ph[TRAFO_HV].to_numpy(),
                               reference.res_trafo_3ph[TRAFO_HV].to_numpy(), atol=1e-6)
    dq = with_shunt.res_ext_grid_3ph[["q_a_mvar", "q_b_mvar", "q_c_mvar"]].to_numpy().sum() \
        - reference.res_ext_grid_3ph[["q_a_mvar", "q_b_mvar", "q_c_mvar"]].to_numpy().sum()
    assert dq == pytest.approx(-q, rel=1e-3)


def test_shunt_away_from_the_slack_is_unchanged_by_the_shim():
    plain = _solve(_net(0.02, shunt_bus=1), shim=False)
    shimmed = _solve(_net(0.02, shunt_bus=1))
    np.testing.assert_allclose(_slack(shimmed), _slack(plain), atol=1e-12)


def test_balanced_power_flow_is_unchanged_by_the_shim():
    plain, shimmed = _net(0.03), _net(0.03)
    pp.runpp(plain)
    with additive_bus_shunts():
        pp.runpp(shimmed)
    np.testing.assert_allclose(shimmed.res_ext_grid.to_numpy(), plain.res_ext_grid.to_numpy(), atol=1e-12)
    np.testing.assert_allclose(shimmed.res_bus.to_numpy(), plain.res_bus.to_numpy(), atol=1e-12)


def test_patch_is_removed_after_the_context_also_on_error():
    import pandapower.pd2ppc as pd2ppc
    import pandapower.pf.runpp_3ph as runpp_3ph

    shunts, source = pd2ppc._calc_shunts_and_add_on_ppc, runpp_3ph._add_ext_grid_sc_impedance
    with pytest.raises(RuntimeError):
        with additive_bus_shunts():
            assert pd2ppc._calc_shunts_and_add_on_ppc is not shunts
            raise RuntimeError("boom")
    assert pd2ppc._calc_shunts_and_add_on_ppc is shunts
    assert runpp_3ph._add_ext_grid_sc_impedance is source


def test_adapter_three_phase_run_uses_the_shim():
    reference = PandapowerAdapter().run_power_flow_3ph(
        CanonicalCase.from_pandapower(case_id="r", source_format="pandapower", net=_net()))
    with_shunt = PandapowerAdapter().run_power_flow_3ph(
        CanonicalCase.from_pandapower(case_id="s", source_format="pandapower", net=_net(0.0)))
    np.testing.assert_allclose(_slack(with_shunt), _slack(reference), atol=1e-12)
