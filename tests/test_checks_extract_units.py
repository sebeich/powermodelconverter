"""Unit tests for the extractor helpers on synthetic inputs (no external solver)."""

from __future__ import annotations

import math
import os
from pathlib import Path

import numpy as np
import pandapower as pp
import pandas as pd
import pytest

from powermodelconverter.checks import extract_opendss, extract_pandapower, extract_payloads, extract_pmd, extract_pypsa
from test_checks_core import ring_4bus

OPENDSS_CASES = Path(__file__).resolve().parents[1] / "validation_cases/native/opendss"


# --------------------------------------------------------------------------- PowerModels / MATPOWER payloads


def _pm_payload(admittance=None):
    return {
        "branch_flows": {
            "2": {"f_bus": 2, "t_bus": 3, "br_status": 1, "transformer": True,
                  "pf_mw": 5.0, "qf_mvar": 1.0, "pt_mw": -4.9, "qt_mvar": -0.8},
            "1": {"f_bus": 1, "t_bus": 2, "br_status": 1, "transformer": False,
                  "pf_mw": 10.0, "qf_mvar": 2.0, "pt_mw": -9.8, "qt_mvar": -1.5},
            "3": {"f_bus": 1, "t_bus": 3, "br_status": 0, "transformer": False,
                  "pf_mw": 0.0, "qf_mvar": 0.0, "pt_mw": 0.0, "qt_mvar": 0.0},
        },
        "admittance": admittance if admittance is not None else {
            "idx_to_bus": [1, 2, 3], "rows": [1, 2, 1, 2, 3], "cols": [1, 2, 2, 1, 3],
            "real": [1.0, 1.0, -1.0, -1.0, 0.5], "imag": [-4.0, -4.0, 4.0, 4.0, -1.0]},
    }


def test_namer_uses_hub_names_and_marks_auxiliary_buses():
    name = extract_payloads._namer({1: "a"}, "pm")
    assert name(1) == "a" and name(7) == "__pm_aux_7"


def test_powermodels_state_flows_and_one_based_admittance():
    state = extract_payloads.powermodels_state(_pm_payload(), {1: "a", 2: "b"})
    flows = state.branch_flows.flows
    assert len(flows) == 4  # the out-of-service branch is skipped
    assert [f.element_type for f in flows] == ["branch", "branch", "transformer", "transformer"]  # sorted by id
    assert flows[0].terminal_bus == "a" and flows[0].s_mva == complex(10.0, 2.0)
    assert flows[2].buses == ("b", "__pm_aux_3")
    y = state.admittance
    assert y.nodes == ["a", "b", "__pm_aux_3"]
    assert y.matrix[0, 1] == complex(-1.0, 4.0) and y.matrix[2, 2] == complex(0.5, -1.0)


def test_powermodels_state_reports_missing_parts():
    state = extract_payloads.powermodels_state({"admittance": {"error": "singular"}}, {})
    assert "no branch flows" in state.na_reasons["branch_flows"]
    assert state.na_reasons["admittance"] == "PowerModels: singular"
    assert "no admittance" in extract_payloads.powermodels_state({}, {}).na_reasons["admittance"]


def test_matpower_state_uses_branch_and_ybus_fields():
    payload = {"branch": list(_pm_payload()["branch_flows"].values()),
               "ybus": {"bus_ids": [1, 2], "rows": [1, 2], "cols": [1, 2], "real": [1.0, 2.0], "imag": [0.0, 0.0]}}
    state = extract_payloads.matpower_state(payload, {1: "a", 2: "b"})
    assert len(state.branch_flows.flows) == 4 and state.branch_flows.source == "matpower"
    assert state.admittance.matrix[1, 1] == 2.0
    empty = extract_payloads.matpower_state({}, {})
    assert set(empty.na_reasons) == {"branch_flows", "admittance"}


# --------------------------------------------------------------------------- PowerModelsDistribution payload


def _pmd_payload():
    nodes = [{"bus": "SrcBus", "terminal": 1, "vbase_v": 11547.0},
             {"bus": "LV", "terminal": 1, "vbase_v": 230.0},
             {"virtual": 4}]
    return {
        "branch_flows": {"flows": [
            {"element_type": "line", "name": "L1", "buses": ["SrcBus", "LV"], "bus": "SrcBus", "terminals": [1, 4],
             "p_kw": [12.0, 0.3], "q_kvar": [3.0, 0.1]}]},
        "admittance": {"nodes": nodes, "sbase_va": 1e8, "disabled": ["_virtual_branch.voltage_source.source"],
                       "rows": [1, 2, 3], "cols": [1, 2, 3], "real": [2.0, 4.0, 1.0], "imag": [0.0, 0.0, 0.0]},
    }


def test_pmd_node_names():
    assert extract_pmd._node({"virtual": 7}) == "__pmd_virtual_7"
    assert extract_pmd._node({"bus": "B", "terminal": 2}) == "b.b"
    assert extract_pmd._node({"bus": "B", "terminal": 4}) == "b.n4"


def test_pmd_state_units_and_neutral_handling():
    state = extract_pmd.pmd_state(_pmd_payload(), hub_base_mva=1.0)
    flows = state.branch_flows.flows
    assert len(flows) == 1 and flows[0].phase == "a"  # neutral terminal 4 not compared
    assert flows[0].s_mva == pytest.approx(complex(0.012, 0.003))
    y = state.admittance
    assert y.nodes == ["srcbus.a", "lv.a", "__pmd_virtual_4"]
    # pu on 100 MVA three-phase sbase, per phase vbase^2/sbase -> hub phase frame: x 3 sbase / S_hub
    assert y.matrix[0, 0] == pytest.approx(2.0 * 3 * 100.0)
    scaled = extract_pmd.pmd_state(_pmd_payload(), hub_base_mva=1.0, kv_ln_base={"lv": 0.46})
    assert scaled.admittance.matrix[1, 1] == pytest.approx(4.0 * 300.0 * (0.46 / 0.23) ** 2)
    assert scaled.admittance.matrix[2, 2] == pytest.approx(1.0 * 300.0)  # virtual nodes keep factor 1


def test_pmd_state_reports_errors():
    state = extract_pmd.pmd_state({"branch_flows": {"error": "no solution"}, "admittance": {"error": "x"}},
                                  hub_base_mva=1.0)
    assert state.na_reasons["branch_flows"] == "PMD: no solution" and state.na_reasons["admittance"] == "PMD: x"
    empty = extract_pmd.pmd_state({}, hub_base_mva=1.0)
    assert set(empty.na_reasons) == {"branch_flows", "admittance"}


# --------------------------------------------------------------------------- OpenDSS helpers


def test_opendss_complex_and_node_keys():
    assert np.allclose(extract_opendss._complex([1.0, 2.0, 3.0, 4.0]), [1 + 2j, 3 + 4j])
    assert np.allclose(extract_opendss._complex(np.array([1 + 1j])), [1 + 1j])
    assert extract_opendss._node_key("b", 3) == "b.c" and extract_opendss._node_key("b", 4) == "b.n4"


def _compile(name: str):
    import opendssdirect as dss

    cwd = Path.cwd()
    try:
        os.chdir(OPENDSS_CASES)
        dss.Basic.ClearAll()
        dss.Command(f"Compile [{name}]")
        dss.Solution.Solve()
    finally:
        os.chdir(cwd)
    return dss


def test_opendss_element_iteration_terminals_and_bases():
    dss = _compile("minimal_radial.dss")
    elements = list(extract_opendss._pd_elements(dss))
    assert ("transformer", "sub") in elements and ("line", "feeder") in elements
    dss.Circuit.SetActiveElement("Line.feeder")
    assert extract_opendss._element_terminals(dss) == [("mvbus", [1, 2, 3]), ("loadbus", [1, 2, 3])]
    bases = extract_opendss._bus_kv_ln(dss)
    assert bases["sourcebus"] == pytest.approx(20 / math.sqrt(3)) and bases["mvbus"] == pytest.approx(10 / math.sqrt(3))


def test_opendss_state_frames_and_base_override():
    dss = _compile("minimal_radial.dss")
    with pytest.raises(ValueError):
        extract_opendss.opendss_state(dss, frame="sequence", hub_base_mva=1.0)
    phase = extract_opendss.opendss_state(dss, frame="phase", hub_base_mva=1.0)
    balanced = extract_opendss.opendss_state(dss, frame="balanced", hub_base_mva=1.0)
    assert {f.phase for f in phase.branch_flows.flows} == {"a", "b", "c"}
    assert all(f.phase is None for f in balanced.branch_flows.flows)
    assert sorted(balanced.admittance.nodes) == ["loadbus", "mvbus", "sourcebus"]
    assert phase.admittance.transformer_buses == frozenset({"sourcebus", "mvbus"})  # Transformer.sub
    # the balanced terminal power is the sum of the three phase powers
    total = sum(f.s_mva for f in phase.branch_flows.flows if f.name == "feeder" and f.terminal_bus == "mvbus")
    balanced_feeder = [f.s_mva for f in balanced.branch_flows.flows if f.name == "feeder" and f.terminal_bus == "mvbus"]
    assert balanced_feeder == [pytest.approx(total)]
    doubled = extract_opendss.opendss_state(dss, frame="phase", hub_base_mva=1.0,
                                            kv_ln_base={"loadbus": 2 * 10 / math.sqrt(3)})
    i = phase.admittance.nodes.index("loadbus.a")
    assert doubled.admittance.matrix[i, i] == pytest.approx(4 * phase.admittance.matrix[i, i])


# --------------------------------------------------------------------------- PyPSA


def test_pypsa_state_without_sub_networks():
    import pypsa

    network = pypsa.Network()
    network.add("Bus", "a", v_nom=20.0)
    assert extract_pypsa._sub_networks(network) == []
    state = extract_pypsa.pypsa_state(network, hub_base_mva=1.0)
    assert state.branch_flows.flows == []
    assert "no AC sub-network" in state.na_reasons["admittance"]


# --------------------------------------------------------------------------- pandapower helpers


def test_bus_and_element_names():
    net = pp.create_empty_network()
    pp.create_bus(net, 20, name=" Bus A ")
    pp.create_bus(net, 20, name="")
    pp.create_bus(net, 20)
    net.bus.loc[2, "name"] = float("nan")
    assert [extract_pandapower.bus_name(net, i) for i in range(3)] == ["bus a", "bus1", "bus2"]
    assert extract_pandapower._element_name(pd.Series({"name": "L"}), "line", 0) == "L"
    assert extract_pandapower._element_name(pd.Series({"name": None}), "line", 4) == "line_4"
    assert extract_pandapower._element_name(pd.Series({"name": float("nan")}), "trafo", 2) == "trafo_2"


def test_finite():
    assert extract_pandapower._finite(1.0, np.float64(2.0), 3)
    assert not extract_pandapower._finite(1.0, float("nan"))
    assert not extract_pandapower._finite("x")


def test_terminals_skip_out_of_service_and_unsolved_elements():
    net = ring_4bus()
    pp.runpp(net)
    net.line.loc[0, "in_service"] = False
    terminals = list(extract_pandapower._terminals(net, "line", "res_line",
                                                   extract_pandapower.BALANCED_SPECS["line"][1]))
    assert len(terminals) == 6 and all(name != "L1" for name, *_ in terminals)
    assert list(extract_pandapower._terminals(net, "impedance", "res_impedance", [])) == []


def test_ppc_node_names_fused_and_auxiliary():
    net = pp.create_empty_network()
    pp.create_bus(net, 20, name="A")
    pp.create_bus(net, 20, name="B")
    lookup = np.array([0, 0])
    assert extract_pandapower._ppc_node_names(net, 2, lookup) == ["a|b", "__pp_aux_1"]


def test_external_grid_admittance_matches_the_short_circuit_definition():
    net = pp.create_empty_network(sn_mva=100)
    b = pp.create_bus(net, 110)
    pp.create_ext_grid(net, b, s_sc_max_mva=1000.0, rx_max=0.1)
    buses, y = extract_pandapower._external_grid_admittance(net, 100.0)
    z = 1.1 / (10.0 / 3.0)
    x = z / math.sqrt(1.01)
    assert buses.tolist() == [0] and y[0] == pytest.approx(1.0 / complex(0.1 * x, x))


def test_three_winding_transformer_flows_and_star_point():
    net = pp.create_empty_network(sn_mva=10)
    hv, mv, lv = (pp.create_bus(net, v, name=n) for v, n in ((110, "HV"), (20, "MV"), (10, "LV")))
    pp.create_ext_grid(net, hv)
    pp.create_transformer3w_from_parameters(net, hv, mv, lv, 110, 20, 10, 40, 20, 20, 10, 10, 10, 0.5, 0.5, 0.5,
                                            20.0, 0.1, name="T3")
    pp.create_load(net, mv, p_mw=5.0)
    pp.create_load(net, lv, p_mw=3.0)
    pp.runpp(net)
    flows = extract_pandapower.branch_flows_balanced(net)
    t3 = [f for f in flows.flows if f.name == "t3"]
    assert len(t3) == 3 and {f.terminal_bus for f in t3} == {"hv", "mv", "lv"}
    assert sum(f.s_mva.real for f in t3) == pytest.approx(float(net.res_trafo3w.pl_mw.iloc[0]))
    y = extract_pandapower.admittance_balanced(net)
    assert any(node.startswith("__pp_aux_") for node in y.nodes)  # the star point


def test_build_ppc_leaves_the_net_untouched_and_admittance_3ph_needs_a_3ph_solution():
    net = ring_4bus()
    before = net.line.copy()
    work, ppc = extract_pandapower.build_ppc(net)
    assert work is not net and ppc["bus"].shape[0] == 4
    pd.testing.assert_frame_equal(net.line, before)
    with pytest.raises(ValueError):
        extract_pandapower.admittance_3ph(net)


def test_transformer_buses_of_a_pandapower_net():
    import pandapower as pp

    net = pp.create_empty_network()
    buses = [pp.create_bus(net, vn_kv=kv, name=name) for kv, name in
             [(110, "HV"), (20, "MV"), (10, "LV"), (0.4, "X"), (0.4, "Y"), (20, "Z")]]
    pp.create_transformer(net, buses[0], buses[1], std_type="25 MVA 110/20 kV")
    pp.create_transformer3w(net, buses[0], buses[2], buses[3], std_type="63/25/38 MVA 110/20/10 kV")
    pp.create_transformer(net, buses[5], buses[4], std_type="0.4 MVA 20/0.4 kV", in_service=False)
    assert extract_pandapower.transformer_buses(net) == frozenset({"hv", "mv", "lv", "x"})
    assert extract_pandapower.transformer_buses(pp.create_empty_network()) == frozenset()
