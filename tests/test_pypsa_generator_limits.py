"""Generator active-power limits through PyPSA."""

from __future__ import annotations

import pandapower as pp
import pandas as pd
import pytest

from powermodelconverter.core.model import CanonicalCase
from powermodelconverter.importers.pypsa import PypsaAdapter, PypsaImportAdapter, _pypsa_generator_limits


def test_fixed_unit_capacity_is_p_nom_not_the_default_p_nom_opt():
    row = pd.Series({"p_nom": 300.0, "p_nom_opt": 0.0, "p_nom_extendable": False, "p_min_pu": 0.1,
                     "p_max_pu": 1.0, "p_set": 163.0})
    limits = _pypsa_generator_limits(row)
    assert limits["max_p_mw"] == pytest.approx(300.0)
    assert limits["min_p_mw"] == pytest.approx(30.0)


def test_extendable_unit_uses_the_optimised_capacity():
    row = pd.Series({"p_nom": 100.0, "p_nom_opt": 250.0, "p_nom_extendable": True, "p_set": 50.0})
    assert _pypsa_generator_limits(row)["max_p_mw"] == pytest.approx(250.0)


def test_active_power_box_survives_a_round_trip(tmp_path):
    net = pp.create_empty_network(sn_mva=100.0)
    a, b = pp.create_bus(net, 110.0, name="A"), pp.create_bus(net, 110.0, name="B")
    pp.create_ext_grid(net, a)
    pp.create_line_from_parameters(net, a, b, 10.0, 0.1, 0.3, 10.0, 1.0, name="L")
    pp.create_gen(net, b, p_mw=163.0, vm_pu=1.02, min_p_mw=10.0, max_p_mw=300.0, name="G")
    pp.create_load(net, b, p_mw=100.0, q_mvar=20.0)
    case = CanonicalCase.from_pandapower(case_id="g", source_format="pandapower", net=net)
    path = PypsaAdapter().export_netcdf(case, tmp_path / "g.nc")
    back = PypsaImportAdapter().import_case(path).net
    gen = back.gen.iloc[0]
    assert float(gen.max_p_mw) == pytest.approx(300.0)
    assert float(gen.min_p_mw) == pytest.approx(10.0)
    assert float(gen.p_mw) == pytest.approx(163.0)


def test_line_rating_is_three_phase_in_both_directions(tmp_path):
    """S = sqrt(3) V I. Both directions dropped the sqrt(3); being inverse, a round trip hid it."""
    import math

    net = pp.create_empty_network(sn_mva=100.0)
    a, b = pp.create_bus(net, 110.0, name="A"), pp.create_bus(net, 110.0, name="B")
    pp.create_ext_grid(net, a)
    pp.create_line_from_parameters(net, a, b, 10.0, 0.1, 0.3, 10.0, 1.0, name="L", parallel=2)
    pp.create_load(net, b, p_mw=50.0, q_mvar=10.0)
    case = CanonicalCase.from_pandapower(case_id="r", source_format="pandapower", net=net)
    network = PypsaAdapter().to_net(case)
    assert float(network.lines.at["L", "s_nom"]) == pytest.approx(math.sqrt(3) * 110.0 * 1.0 * 2)
    back = PypsaAdapter().pypsa_to_pandapower(network)
    assert float(back.line.iloc[0].max_i_ka) == pytest.approx(1.0)
