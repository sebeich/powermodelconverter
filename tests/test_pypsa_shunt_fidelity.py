"""PyPSA shunt and transformer-magnetising sign conventions.

Regression tests: the pandapower -> PyPSA writer wrote shunt susceptances and
the transformer magnetising susceptance with the wrong sign (a capacitor
became an inductor of the same size), and the reader inverted the shunt sign
again, so round trips through PyPSA hid the error. The admittance-matrix
check against PyPSA's own Y-bus exposes it.
"""

from __future__ import annotations

import pandapower as pp
import pandapower.networks as pn
import pytest

from powermodelconverter.checks.admittance import compare_admittance
from powermodelconverter.checks.extract_pypsa import pypsa_state
from powermodelconverter.checks.routes import hub_state
from powermodelconverter.core.model import CanonicalCase
from powermodelconverter.core.pandapower_backend import PandapowerAdapter
from powermodelconverter.importers.pypsa import PypsaAdapter, PypsaImportAdapter


def _shunt_net():
    net = pp.create_empty_network(sn_mva=100)
    hv = pp.create_bus(net, 110, name="HV")
    lv = pp.create_bus(net, 20, name="LV")
    pp.create_ext_grid(net, hv)
    pp.create_transformer_from_parameters(net, hv, lv, sn_mva=40, vn_hv_kv=110, vn_lv_kv=20, vkr_percent=0.4,
                                          vk_percent=12, pfe_kw=25, i0_percent=0.5, name="T1")
    pp.create_shunt(net, lv, q_mvar=-5.0, p_mw=0.1, name="CAP")  # capacitor: generates 5 Mvar
    pp.create_shunt(net, hv, q_mvar=3.0, name="REACTOR")  # reactor: consumes 3 Mvar
    pp.create_load(net, lv, p_mw=20, q_mvar=6)
    return net


def _export(net):
    adapter = PypsaAdapter()
    named = adapter._normalize_pandapower_names(net)
    case = CanonicalCase.from_pandapower(case_id="s", source_format="pandapower", net=named)
    return adapter, named, case, adapter.to_net(case)


def test_shunt_and_magnetising_signs_follow_the_pypsa_convention():
    _, named, _, network = _export(_shunt_net())
    cap = network.shunt_impedances.loc["CAP"]
    reactor = network.shunt_impedances.loc["REACTOR"]
    assert cap.b == pytest.approx(5.0 / 20**2) and cap.g == pytest.approx(0.1 / 20**2)
    assert reactor.b == pytest.approx(-3.0 / 110**2)
    assert network.transformers.loc["T1"].b < 0  # inductive magnetising branch


def test_pypsa_admittance_matrix_matches_the_hub_with_shunts_and_magnetising_branch():
    _, named, _, network = _export(_shunt_net())
    network.pf()
    pp.runpp(named)
    result = compare_admittance(hub_state(named).admittance,
                                pypsa_state(network, hub_base_mva=float(named.sn_mva)).admittance)
    assert result.n_struct == 0 and result.dY_rel < 1e-9 and result.dY_shunt_rel < 1e-9


def test_case14_bus9_capacitor_is_exported_as_a_capacitor():
    _, named, _, network = _export(pn.case14())
    network.pf()
    pp.runpp(named)
    result = compare_admittance(hub_state(named).admittance,
                                pypsa_state(network, hub_base_mva=float(named.sn_mva)).admittance)
    assert result.dY_rel < 1e-9, result.as_dict()


def test_shunts_survive_a_pypsa_round_trip(tmp_path):
    adapter, named, case, _ = _export(_shunt_net())
    path = adapter.export_netcdf(case, tmp_path / "s.nc")
    back = PandapowerAdapter().to_net(PypsaImportAdapter().import_case(path))
    by_name = back.shunt.set_index("name")
    assert by_name.loc["CAP", "q_mvar"] == pytest.approx(-5.0)
    assert by_name.loc["REACTOR", "q_mvar"] == pytest.approx(3.0)
    assert by_name.loc["CAP", "p_mw"] == pytest.approx(0.1)
