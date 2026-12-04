"""Exporters write active elements only and refuse what they cannot represent."""

from __future__ import annotations

import math

import pandapower as pp
import pandas as pd
import pytest

from powermodelconverter.core.model import CanonicalCase
from powermodelconverter.exporters.dss_common import (
    bus_switch_lines,
    line_dss_parameters,
    transformer_kva,
)
from powermodelconverter.exporters.support import active_elements, refuse_unsupported, unsupported_elements


def _net():
    net = pp.create_empty_network(sn_mva=1.0)
    buses = [pp.create_bus(net, 20.0, name=n) for n in ("A", "B", "C", "D")]
    pp.create_ext_grid(net, buses[0])
    pp.create_line_from_parameters(net, buses[0], buses[1], 1.0, 0.2, 0.4, 10.0, 0.3, name="L1")
    pp.create_line_from_parameters(net, buses[1], buses[2], 1.0, 0.2, 0.4, 10.0, 0.3, name="L2")
    pp.create_load(net, buses[1], p_mw=0.5, q_mvar=0.1, name="LD")
    return net, buses


def test_active_elements_drops_out_of_service_rows_and_dead_buses():
    net, buses = _net()
    net.line.loc[1, "in_service"] = False
    pp.create_load(net, buses[3], p_mw=0.1, name="ON_DEAD_BUS")
    net.bus.loc[buses[3], "in_service"] = False
    pp.create_switch(net, buses[1], 1, et="l", closed=True)  # switch of the dropped line
    out = active_elements(net)
    assert out.line.name.tolist() == ["L1"]
    assert out.load.name.tolist() == ["LD"]
    assert buses[3] not in out.bus.index
    assert out.switch.empty
    assert len(net.line) == 2 and len(net.bus) == 4  # input untouched


def test_unsupported_elements_lists_tables_and_switch_states():
    net, buses = _net()
    assert unsupported_elements(net, ("line", "load", "ext_grid")) == []
    pp.create_sgen(net, buses[2], p_mw=0.1)
    pp.create_switch(net, buses[2], buses[3], et="b", closed=True)
    pp.create_switch(net, buses[1], 0, et="l", closed=False)
    problems = unsupported_elements(net, ("line", "load", "ext_grid"))
    assert problems == ["static generators", "open switches", "closed bus-bus switches"]
    with pytest.raises(ValueError, match="X export does not support static generators"):
        refuse_unsupported(net, ("line", "load", "ext_grid"), "X")


def test_closed_line_switches_are_accepted():
    net, buses = _net()
    pp.create_switch(net, buses[1], 0, et="l", closed=True)
    assert unsupported_elements(net, ("line", "load", "ext_grid")) == []


def test_line_parameters_fold_parallel_circuits_and_default_zero_sequence():
    row = pd.Series({"r_ohm_per_km": 0.2, "x_ohm_per_km": 0.4, "c_nf_per_km": 10.0, "length_km": 3.0,
                     "parallel": 2, "r0_ohm_per_km": math.nan, "x0_ohm_per_km": 1.2, "c0_nf_per_km": 4.0,
                     "g_us_per_km": 0.0, "max_i_ka": 0.4})
    v = line_dss_parameters(row)
    assert v == pytest.approx({"r1": 0.1, "x1": 0.2, "r0": 0.1, "x0": 0.6, "c1": 20.0, "c0": 8.0, "length_km": 3.0,
                               "normamps": 800.0})
    with pytest.raises(ValueError, match="shunt conductance"):
        line_dss_parameters({**row.to_dict(), "g_us_per_km": 1.0})


def test_transformer_kva_scales_with_parallel_units():
    assert transformer_kva(pd.Series({"sn_mva": 0.63, "parallel": 2})) == pytest.approx(1260.0)
    assert transformer_kva(pd.Series({"sn_mva": 0.63})) == pytest.approx(630.0)


def test_bus_switch_lines_write_closed_bus_bus_switches_only():
    net, buses = _net()
    pp.create_switch(net, buses[2], buses[3], et="b", closed=True, name="S1")
    pp.create_switch(net, buses[1], buses[3], et="b", closed=False, name="S2")
    pp.create_switch(net, buses[1], 0, et="l", closed=True, name="S3")
    lines = bus_switch_lines(net, lambda name, idx: str(name), lambda s: s)
    assert lines == ["New Line.sw_S1 phases=3 bus1=C.1.2.3 bus2=D.1.2.3 switch=yes"]


def _solve_opendss(path):
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter

    return OpenDSSImportAdapter().solve_source_case(path)


def test_opendss_export_matches_pandapower_with_out_of_service_parallel_and_switch(tmp_path):
    from powermodelconverter.exporters.opendss import OpenDSSExportAdapter

    net, buses = _net()
    net.line.loc[0, "parallel"] = 2
    pp.create_line_from_parameters(net, buses[0], buses[2], 1.0, 0.2, 0.4, 10.0, 0.3, name="OFF", in_service=False)
    pp.create_load(net, buses[2], p_mw=0.4, q_mvar=0.1, name="OFF_LOAD", in_service=False)
    pp.create_switch(net, buses[2], buses[3], et="b", closed=True, name="S1")
    pp.create_load(net, buses[3], p_mw=0.3, q_mvar=0.05, name="BEHIND_SWITCH")
    case = CanonicalCase.from_pandapower(case_id="sup", source_format="pandapower", net=net)
    path = OpenDSSExportAdapter().export_case(case, tmp_path / "sup.dss", from_hub=True)
    text = path.read_text()
    assert "OFF" not in text and "switch=yes" in text
    pp.runpp(net)
    snapshot = _solve_opendss(path)
    assert snapshot.slack_p_mw == pytest.approx(float(net.res_ext_grid.p_mw.sum()), abs=1e-4)
    assert snapshot.slack_q_mvar == pytest.approx(float(net.res_ext_grid.q_mvar.sum()), abs=1e-4)


def test_pypsa_export_refuses_instead_of_dropping(tmp_path):
    from powermodelconverter.importers.pypsa import PypsaAdapter

    net, buses = _net()
    pp.create_switch(net, buses[2], buses[3], et="b", closed=True)
    case = CanonicalCase.from_pandapower(case_id="p", source_format="pandapower", net=net)
    with pytest.raises(ValueError, match="PyPSA export does not support closed bus-bus switches"):
        PypsaAdapter().export_netcdf(case, tmp_path / "p.nc")
    net, buses = _net()
    pp.create_ward(net, buses[2], ps_mw=0.1, qs_mvar=0.0, pz_mw=0.0, qz_mvar=0.0)
    case = CanonicalCase.from_pandapower(case_id="w", source_format="pandapower", net=net)
    with pytest.raises(ValueError, match="wards"):
        PypsaAdapter().export_netcdf(case, tmp_path / "w.nc")


def test_pypsa_export_leaves_out_out_of_service_lines(tmp_path):
    from powermodelconverter.importers.pypsa import PypsaAdapter

    net, buses = _net()
    net.line.loc[1, "in_service"] = False
    case = CanonicalCase.from_pandapower(case_id="o", source_format="pandapower", net=net)
    network = PypsaAdapter().to_net(case)
    assert list(network.lines.index) == ["L1"]


def test_pmd_export_writes_no_antifloat_and_refuses_wards(tmp_path):
    from powermodelconverter.exporters.powermodels_distribution import PowerModelsDistributionAdapter

    net = pp.create_empty_network(sn_mva=1.0)
    a, b = pp.create_bus(net, 20.0, name="A"), pp.create_bus(net, 0.4, name="B")
    pp.create_ext_grid(net, a)
    pp.create_transformer_from_parameters(net, a, b, 0.4, 20.0, 0.4, 1.0, 4.0, 0.0, 0.0, vector_group="Dyn",
                                          shift_degree=150, parallel=2)
    pp.create_asymmetric_load(net, b, p_a_mw=0.01, p_b_mw=0.02, p_c_mw=0.015)
    case = CanonicalCase.from_pandapower(case_id="m", source_format="pandapower", net=net)
    text = PowerModelsDistributionAdapter().export_input(case, tmp_path / "m.dss", from_hub=True).read_text()
    assert "ppm_antifloat=0" in text and "kva=800" in text
    pp.create_ward(net, b, ps_mw=0.01, qs_mvar=0.0, pz_mw=0.0, qz_mvar=0.0)
    case = CanonicalCase.from_pandapower(case_id="m2", source_format="pandapower", net=net)
    with pytest.raises(ValueError, match="wards"):
        PowerModelsDistributionAdapter().export_input(case, tmp_path / "m2.dss", from_hub=True)
