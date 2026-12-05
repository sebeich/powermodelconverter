"""The DTU 7k-bus case builder (validation_cases/native/pypower/DTU7K.py) and its CLI source mapping."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
CASE = REPO_ROOT / "validation_cases/native/pypower/DTU7K.py"
DTU_ADN_INPUT = REPO_ROOT / "input/DTU_ADN.py"
needs_dtu_data = pytest.mark.skipif(
    not (DTU_ADN_INPUT.exists() and (REPO_ROOT / "input/DTU_ADN").is_dir()),
    reason="input/DTU_ADN.py and input/DTU_ADN/ are not shipped; they come from the dtu-adn package on PyPI "
    "(see the CI workflow).",
)


def _load_case():
    from powermodelconverter.importers.pypower import PypowerImportAdapter

    adapter = PypowerImportAdapter()
    adapter._install_pypower_aliases()
    adapter._install_optional_dependency_stubs()
    spec = importlib.util.spec_from_file_location("dtu7k_case_under_test", CASE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def case():
    return _load_case()


@pytest.fixture(scope="module")
def net27(case):
    return case.make_connected_net(27)


def test_cli_maps_route_ids_to_subnets():
    from powermodelconverter.cli.main import dtu7k_source

    assert dtu7k_source("DTU7K_27") == f"{CASE}::27"
    assert dtu7k_source("DTU7K_26") == f"{CASE}::26"
    assert dtu7k_source("DTU7K") == f"{CASE}::26"


def test_missing_input_is_reported(tmp_path, monkeypatch):
    if not DTU_ADN_INPUT.exists():
        pytest.skip("module import itself needs the dtu-adn input")
    module = _load_case()
    monkeypatch.setenv("PMC_DTU_ADN_DIR", str(tmp_path))
    assert module.dtu_adn_dir() == tmp_path
    with pytest.raises(FileNotFoundError, match="dtu-adn input not found"):
        module._load_dtu_adn_class()


@needs_dtu_data
def test_parse_args_defaults_to_subnet_26(case):
    assert case.parse_args([]).network_id == 26
    assert case.parse_args(["--network-id", "27"]).network_id == 27


@needs_dtu_data
def test_quiet_call_suppresses_output_and_returns(case, capsys):
    def noisy(x, y=1):
        print("progress")
        return x + y

    assert case.quiet_call(noisy, 2, y=3) == 5
    assert capsys.readouterr().out == ""


@needs_dtu_data
def test_connected_net_attaches_the_subnet(case, net27):
    # 48 buses of the 60 kV grid plus the 147 buses of subnet 27.
    assert net27.net["bus"].shape[0] == 195
    assert net27.connected_LV_nets == [27]
    case.DTU_ADN.init_timeseries_index(case.pd.Timestamp(2015, 7, 1, 0).to_pydatetime(),
                                       case.pd.Timestamp(2015, 7, 1, 1).to_pydatetime())
    t0 = int(case.DTU_ADN.start_idx[0])
    net27.gen_and_demand_net(t0, np.array([27]))  # the subnet list is accepted
    assert np.isfinite(net27.net["bus"][:, case.PD]).all()


@needs_dtu_data
def test_topology_tables_split_subnet_buses_by_voltage_and_transformer(case, net27):
    from pypower.idx_brch import F_BUS, T_BUS, TAP
    from pypower.idx_bus import BASE_KV

    topology, groups, mv = case.build_topology_tables(net27, 27)
    kv = dict(zip(net27.net["bus"][:, 0].astype(int), net27.net["bus"][:, BASE_KV]))
    lv = topology["lv_bus_connected"].tolist()
    assert lv and all(kv[b] == 0.4 for b in lv) and all(b >= net27.n_bus_60 for b in lv)
    assert mv and all(kv[b] == 10.0 and b >= net27.n_bus_60 for b in mv)
    assert sorted(np.concatenate(groups).tolist()) == list(range(len(lv)))  # groups partition the 0.4 kV buses
    lv_set = set(lv)
    mvlv = [r for r in net27.net["branch"] if r[TAP] != 0 and (int(r[F_BUS]) in lv_set) != (int(r[T_BUS]) in lv_set)]
    assert len(groups) == len(mvlv)  # one 0.4 kV feeder group per 10/0.4 kV transformer
    for members in groups:  # no 0.4 kV line joins two groups
        assert len(set(topology["group"].iloc[members])) == 1


@needs_dtu_data
def test_profiles_have_the_requested_shape_range_and_seed(case):
    kwargs = dict(total_samples=400, lv_groups=[np.arange(0, 3), np.arange(3, 5)], mv_count=4, gen_count=6,
                  lv_range=(-0.2, 0.2), mv_range=(0.75, 1.35), gen_range=(0.55, 1.55), time_correlation=0.9,
                  shared_correlation=0.15, transformer_correlation=0.15, local_noise=0.2)
    lv_p, lv_q, mv, gen = case.build_correlated_profiles(rng=np.random.default_rng(7), **kwargs)
    assert lv_p.shape == lv_q.shape == (400, 5) and mv.shape == (400, 4) and gen.shape == (400, 6)
    assert lv_p.min() >= -0.2 and lv_p.max() <= 0.2
    assert mv.min() >= 0.75 and mv.max() <= 1.35 and gen.min() >= 0.55 and gen.max() <= 1.55
    np.testing.assert_allclose(lv_q, case.LV_TAN_PHI * lv_p)  # power factor 0.95
    again = case.build_correlated_profiles(rng=np.random.default_rng(7), **kwargs)
    for a, b in zip((lv_p, lv_q, mv, gen), again):
        np.testing.assert_array_equal(a, b)
    lag1 = np.corrcoef(gen[:-1, 0], gen[1:, 0])[0, 1]
    assert lag1 > 0.6  # time-correlated samples


@needs_dtu_data
def test_apply_scales_sets_lv_and_scales_mv_and_generation(case, net27):
    import copy

    net = copy.copy(net27)
    net.net = copy.deepcopy(net27.net)
    bus0, gen0 = net.net["bus"].copy(), net.net["gen"].copy()
    lv_rows, mv_rows, gen_rows = np.array([60, 61]), np.array([50]), np.array([5, 6])
    case.apply_scales(net, lv_rows, mv_rows, gen_rows, np.array([0.01, -0.02]), np.array([0.003, -0.006]),
                      np.array([1.2]), np.array([0.5, 2.0]))
    np.testing.assert_allclose(net.net["bus"][lv_rows, case.PD], [0.01, -0.02])
    np.testing.assert_allclose(net.net["bus"][lv_rows, case.QD], [0.003, -0.006])
    np.testing.assert_allclose(net.net["bus"][mv_rows, case.PD], bus0[mv_rows, case.PD] * 1.2)
    np.testing.assert_allclose(net.net["gen"][gen_rows, case.PG], gen0[gen_rows, case.PG] * [0.5, 2.0])
    untouched = np.setdiff1d(np.arange(bus0.shape[0]), np.r_[lv_rows, mv_rows])
    np.testing.assert_array_equal(net.net["bus"][untouched], bus0[untouched])
