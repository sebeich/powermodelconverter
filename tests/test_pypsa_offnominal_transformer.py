"""PyPSA export of transformers whose rated voltages differ from the bus nominal voltages.

pandapower applies an off-nominal ratio (vn_hv_kv / vn_lv_kv against the bus ratio) and refers the
leakage impedance and the magnetising branch to the tapped low-voltage rating. The PyPSA export must
reproduce that model, so every applicable check passes on the route.
"""

from __future__ import annotations

import math

import pandapower as pp
import pypsa
import pytest

from powermodelconverter.checks.certificate import GATING_CHECKS
from powermodelconverter.core.model import CanonicalCase
from powermodelconverter.core.pandapower_backend import PandapowerAdapter
from powermodelconverter.importers.pypsa import PypsaAdapter, PypsaImportAdapter
from powermodelconverter.validation.engine import ValidationService


def _net(*, vn_hv_kv=110.0, vn_lv_kv=21.0, tap_side=None, tap_pos=0, parallel=1, changer="Ratio", step_degree=0.0,
         shift_degree=0.0):
    net = pp.create_empty_network(sn_mva=1.0)
    hv = pp.create_bus(net, vn_kv=110.0, name="hv")
    lv = pp.create_bus(net, vn_kv=20.0, name="lv")
    far = pp.create_bus(net, vn_kv=20.0, name="far")
    pp.create_ext_grid(net, hv, vm_pu=1.0, name="grid")
    tap = {}
    if tap_side is not None:
        tap = dict(tap_side=tap_side, tap_pos=tap_pos, tap_neutral=0, tap_min=-9, tap_max=9,
                   tap_step_percent=float("nan") if changer == "Ideal" else 1.5, tap_step_degree=step_degree,
                   tap_changer_type=changer)
    pp.create_transformer_from_parameters(
        net, hv, lv, sn_mva=25.0, vn_hv_kv=vn_hv_kv, vn_lv_kv=vn_lv_kv, vk_percent=12.0, vkr_percent=0.4,
        pfe_kw=14.0, i0_percent=0.07, shift_degree=shift_degree, parallel=parallel, name="t1", **tap)
    pp.create_line_from_parameters(net, lv, far, length_km=3.0, r_ohm_per_km=0.12, x_ohm_per_km=0.35,
                                   c_nf_per_km=250.0, max_i_ka=0.4, name="l1")
    pp.create_load(net, far, p_mw=15.0, q_mvar=4.0, name="load")
    return net


def _route(net, tmp_path):
    case = CanonicalCase.from_pandapower(case_id="offnominal", source_format="pandapower", net=net)
    path = PypsaAdapter().export_netcdf(case, tmp_path / "offnominal.nc")
    return ValidationService(attach_diagnostics=False).validate_pypsa_export(case, pypsa_path=path)


CASES = {
    "lv rating off nominal": dict(vn_lv_kv=21.0),
    "hv rating off nominal": dict(vn_hv_kv=115.0, vn_lv_kv=20.0),
    "both off nominal": dict(vn_hv_kv=112.0, vn_lv_kv=20.5),
    "hv tap on an off-nominal unit": dict(vn_lv_kv=21.0, tap_side="hv", tap_pos=3),
    "lv tap on an off-nominal unit": dict(vn_lv_kv=21.0, tap_side="lv", tap_pos=-2),
    "lv tap on a nominal unit": dict(vn_lv_kv=20.0, tap_side="lv", tap_pos=4),
    "two parallel units": dict(vn_lv_kv=21.0, parallel=2),
    "vector-group shift 30 degrees": dict(vn_lv_kv=21.0, shift_degree=30.0),
    "symmetrical phase-shifting tap": dict(vn_lv_kv=20.0, tap_side="hv", tap_pos=3, changer="Symmetrical",
                                           step_degree=2.0),
    "ideal phase-shifting tap": dict(vn_lv_kv=21.0, tap_side="lv", tap_pos=2, changer="Ideal", step_degree=2.0),
}


@pytest.mark.parametrize("kwargs", CASES.values(), ids=CASES.keys())
def test_off_nominal_transformer_passes_every_applicable_check(kwargs, tmp_path):
    result = _route(_net(**kwargs), tmp_path)
    checks = result.checks["checks"]
    applicable = [name for name in GATING_CHECKS if checks[name]["status"] != "n/a"]
    assert {"dS", "dV", "dS_br", "dY", "dY_shunt"} <= set(applicable)
    failed = {name: checks[name]["value"] for name in applicable if checks[name]["status"] != "pass"}
    assert not failed
    assert result.passed is True


def test_large_vector_group_shift_is_written_exactly_but_pypsa_does_not_converge_from_a_flat_start(tmp_path):
    """150 degrees: the admittance matrix matches the hub, but PyPSA's Newton solve from a flat start
    diverges, so the route is not validated. The export is not the cause; the check reports it."""
    result = _route(_net(vn_lv_kv=21.0, shift_degree=150.0), tmp_path)
    checks = result.checks["checks"]
    assert checks["dY"]["status"] == "pass" and checks["dY_shunt"]["status"] == "pass"
    assert checks["dV"]["status"] == "fail"
    assert result.passed is False


def test_the_off_nominal_ratio_changes_the_operating_point(tmp_path):
    """Guard: the 21 kV rating moves the LV voltage by about 5 %, so the cases above are not trivial."""
    nominal, off = _net(vn_lv_kv=20.0), _net(vn_lv_kv=21.0)
    pp.runpp(nominal)
    pp.runpp(off)
    assert abs(off.res_bus.vm_pu.at[1] - nominal.res_bus.vm_pu.at[1]) > 0.04


def test_export_writes_the_off_nominal_ratio_and_the_lv_referred_impedance():
    network = PypsaAdapter().to_net(CanonicalCase.from_pandapower(
        case_id="offnominal", source_format="pandapower", net=_net(vn_hv_kv=110.0, vn_lv_kv=21.0)))
    t = network.transformers.loc["t1"]
    k = 21.0 / 20.0
    assert t.tap_side == 0
    assert math.isclose(t.tap_ratio, 1.0 / k, rel_tol=1e-12)
    assert math.isclose(t.s_nom, 25.0, rel_tol=1e-12)
    assert math.isclose(t.r, 0.004 * k**2, rel_tol=1e-12)
    assert math.isclose(t.x, math.sqrt(0.12**2 - 0.004**2) * k**2, rel_tol=1e-12)
    g = 0.014 / 25.0
    assert math.isclose(t.g, g / k**2, rel_tol=1e-12)
    assert math.isclose(t.b, -math.sqrt(0.0007**2 - g**2) / k**2, rel_tol=1e-12)


def test_nominal_transformer_is_written_as_before():
    """Rated = nominal: factor 1, tap ratio 1, impedances on s_nom straight from the nameplate."""
    network = PypsaAdapter().to_net(CanonicalCase.from_pandapower(
        case_id="nominal", source_format="pandapower", net=_net(vn_lv_kv=20.0)))
    t = network.transformers.loc["t1"]
    assert t.tap_ratio == pytest.approx(1.0, abs=1e-15)
    assert t.r == pytest.approx(0.004, rel=1e-14)
    assert t.x == pytest.approx(math.sqrt(0.12**2 - 0.004**2), rel=1e-14)


def test_parallel_units_are_one_pypsa_transformer_of_the_combined_rating():
    network = PypsaAdapter().to_net(CanonicalCase.from_pandapower(
        case_id="parallel", source_format="pandapower", net=_net(vn_lv_kv=20.0, parallel=2)))
    t = network.transformers.loc["t1"]
    assert t.s_nom == pytest.approx(50.0)
    assert t.r == pytest.approx(0.004, rel=1e-14)


@pytest.mark.parametrize("column", ["leakage_resistance_ratio_hv", "leakage_reactance_ratio_hv"])
def test_export_refuses_an_asymmetric_t_split(column):
    net = _net(vn_lv_kv=20.0)
    net.trafo[column] = 0.3
    case = CanonicalCase.from_pandapower(case_id="refused", source_format="pandapower", net=net)
    with pytest.raises(ValueError, match="PyPSA export does not support transformers with " + column):
        PypsaAdapter().to_net(case)


@pytest.mark.parametrize("kwargs", [CASES["lv rating off nominal"], CASES["hv rating off nominal"],
                                    CASES["lv tap on an off-nominal unit"], CASES["two parallel units"],
                                    CASES["symmetrical phase-shifting tap"]],
                         ids=["lv rating", "hv rating", "lv tap", "parallel", "phase-shifting tap"])
def test_off_nominal_transformer_survives_a_pypsa_round_trip(kwargs, tmp_path):
    """Export and re-import: the pandapower model read back solves to the same state as the source."""
    net = _net(**kwargs)
    case = CanonicalCase.from_pandapower(case_id="roundtrip", source_format="pandapower", net=net)
    back = PypsaImportAdapter().import_case(PypsaAdapter().export_netcdf(case, tmp_path / "rt.nc"))
    again = PandapowerAdapter().to_net(back)
    pp.runpp(net)
    pp.runpp(again)
    by_name = again.bus.reset_index().set_index("name")["index"]
    for idx, row in net.bus.iterrows():
        j = by_name[row["name"]]
        assert again.res_bus.vm_pu.at[j] == pytest.approx(net.res_bus.vm_pu.at[idx], abs=1e-9)
        assert again.res_bus.va_degree.at[j] == pytest.approx(net.res_bus.va_degree.at[idx], abs=1e-7)
    assert again.res_ext_grid.p_mw.sum() == pytest.approx(net.res_ext_grid.p_mw.sum(), abs=1e-7)
    assert again.res_ext_grid.q_mvar.sum() == pytest.approx(net.res_ext_grid.q_mvar.sum(), abs=1e-7)


@pytest.mark.parametrize("tap_side,tau", [(0, 0.97), (1, 1.04)])
def test_reader_maps_a_pypsa_tap_ratio_onto_the_rated_voltage_of_its_side(tap_side, tau, tmp_path):
    n = pypsa.Network()
    n.add("Bus", "a", v_nom=110.0)
    n.add("Bus", "b", v_nom=20.0)
    n.add("Generator", "g", bus="a", control="Slack")
    n.add("Transformer", "t", bus0="a", bus1="b", s_nom=25.0, r=0.004, x=0.12, g=0.0005, b=-0.0006,
          tap_ratio=tau, tap_side=tap_side, model="t")
    n.add("Load", "l", bus="b", p_set=10.0, q_set=3.0)
    n.pf()
    net = PandapowerAdapter().to_net(_import_network(n, tmp_path))
    t = net.trafo.iloc[0]
    assert (t.vn_hv_kv, t.vn_lv_kv) == pytest.approx((110.0 * tau, 20.0) if tap_side == 0 else (110.0, 20.0 * tau))
    pp.runpp(net)
    lv = net.bus.index[net.bus.name == "b"][0]
    assert net.res_bus.vm_pu.at[lv] == pytest.approx(float(n.buses_t.v_mag_pu.loc["now", "b"]), abs=1e-9)
    assert net.res_bus.va_degree.at[lv] == pytest.approx(
        math.degrees(float(n.buses_t.v_ang.loc["now", "b"])), abs=1e-7)


def _import_network(n, tmp_path):
    path = tmp_path / "n.nc"
    n.export_to_netcdf(path)
    return PypsaImportAdapter().import_case(path)


def test_export_names_the_pandapower_dependency_when_the_branch_functions_are_missing(monkeypatch):
    import builtins

    real_import = builtins.__import__

    def no_build_branch(name, *args, **kwargs):
        if name == "pandapower.build_branch":
            raise ImportError("gone")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_build_branch)
    case = CanonicalCase.from_pandapower(case_id="dep", source_format="pandapower", net=_net(vn_lv_kv=20.0))
    with pytest.raises(ValueError, match="pandapower's internal branch functions"):
        PypsaAdapter().to_net(case)
