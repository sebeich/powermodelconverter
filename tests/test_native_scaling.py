"""Scaling a source in its own format (checks/native_scaling.py) for the checks at several operating points."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from powermodelconverter.checks import native_scaling as ns

OPENDSS_CASES = Path(__file__).resolve().parents[1] / "validation_cases/native/opendss"
MATPOWER_CASE9 = Path(__file__).resolve().parents[1] / "validation_cases/native/matpower/case9.m"


def test_scale_dss_text_scales_loads_and_generators_only():
    text = ("New Circuit.c basekv=10\n"
            "New Load.L1 bus1=b.1 kW=10 kvar=2.5 kv=10\n"
            "~ model=1\n"
            "new generator.G1 bus1=b kw=4\n"
            "~ kvar=-1\n"
            "New Line.ab bus1=a bus2=b length=2 kw=7\n"
            "Solve\n")
    scaled = ns.scale_dss_text(text, 0.25)
    lines = scaled.splitlines()
    assert "kW=2.5" in lines[1] and "kvar=0.625" in lines[1] and "kv=10" in lines[1]
    assert "kw=1" in lines[3] and "kvar=-0.25" in lines[4]
    assert lines[5] == "New Line.ab bus1=a bus2=b length=2 kw=7"  # not a power-conversion element
    assert lines[0] == "New Circuit.c basekv=10" and lines[6] == "Solve"
    assert ns.scale_dss_text(text, 1.0).splitlines()[1] == "New Load.L1 bus1=b.1 kW=10 kvar=2.5 kv=10"


def test_scale_dss_text_refuses_elements_without_kw_setpoints():
    with pytest.raises(ValueError, match="pvsystem"):
        ns.scale_dss_text("New PVSystem.pv bus1=b Pmpp=5\n", 2.0)


def test_scale_dss_file_refuses_redirects_and_scales_the_solution(tmp_path):
    redirecting = tmp_path / "master.dss"
    redirecting.write_text("Redirect lines.dss\n")
    with pytest.raises(ValueError, match="redirects"):
        ns.scale_dss_file(redirecting, 2.0, tmp_path / "out.dss")
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter

    source = OPENDSS_CASES / "minimal_chain.dss"
    scaled = ns.scale_dss_file(source, 1.25, tmp_path / "scaled" / source.name)
    assert source.read_text() != scaled.read_text()
    adapter = OpenDSSImportAdapter()
    base, more = adapter.solve_source_case(source), adapter.solve_source_case(scaled)
    assert 1.2 < more.slack_p_mw / base.slack_p_mw < 1.3  # loads x 1.25 plus slightly higher losses
    loads = adapter.import_case(scaled)
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    net = PandapowerAdapter().to_net(loads)
    assert net.load.p_mw.sum() == pytest.approx(1.25 * (0.7 + 0.95), rel=1e-9)


def test_scale_pypsa_network_scales_loads_and_non_slack_generators():
    pypsa = pytest.importorskip("pypsa")
    import pandas as pd

    network = pypsa.Network()
    network.set_snapshots(pd.Index([0, 1]))
    for bus in ("a", "b"):
        network.add("Bus", bus, v_nom=110.0)
    network.add("Generator", "slack", bus="a", control="Slack", p_set=5.0)
    network.add("Generator", "pv", bus="b", control="PV", p_set=40.0)
    network.add("Load", "load", bus="b", p_set=60.0, q_set=20.0)
    network.loads_t.p_set = pd.DataFrame({"load": [60.0, 30.0]}, index=network.snapshots)
    ns.scale_pypsa_network(network, 0.25)
    assert network.loads.at["load", "p_set"] == 15.0 and network.loads.at["load", "q_set"] == 5.0
    assert list(network.loads_t.p_set["load"]) == [15.0, 7.5]
    assert network.generators.at["pv", "p_set"] == 10.0
    assert network.generators.at["slack", "p_set"] == 5.0  # the slack balances the system


def test_scale_pypsa_file_writes_a_new_network(tmp_path):
    pypsa = pytest.importorskip("pypsa")
    network = pypsa.Network()
    network.add("Bus", "a", v_nom=20.0)
    network.add("Generator", "slack", bus="a", control="Slack")
    network.add("Load", "load", bus="a", p_set=2.0, q_set=0.5)
    source = tmp_path / "n.nc"
    network.export_to_netcdf(str(source))
    scaled = pypsa.Network(str(ns.scale_pypsa_file(source, 1.25, tmp_path / "s" / "n.nc")))
    assert scaled.loads.at["load", "p_set"] == 2.5
    assert pypsa.Network(str(source)).loads.at["load", "p_set"] == 2.0  # the source is untouched


@pytest.mark.skipif(shutil.which("octave-cli") is None, reason="needs Octave with MATPOWER")
def test_scale_matpower_file_uses_matpower(tmp_path):
    from powermodelconverter.importers.matpower import MatpowerImportAdapter
    from powermodelconverter.validation.matpower_native import solve_matpower_reference

    scaled = ns.scale_matpower_file(MATPOWER_CASE9, 0.25, tmp_path / "case9.m")
    base = MatpowerImportAdapter().import_case(MATPOWER_CASE9)
    low = MatpowerImportAdapter().import_case(scaled)
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    adapter = PandapowerAdapter()
    net_base, net_low = adapter.to_net(base), adapter.to_net(low)
    assert net_low.load.p_mw.sum() == pytest.approx(0.25 * net_base.load.p_mw.sum(), rel=1e-9)
    assert net_low.gen.p_mw.sum() == pytest.approx(0.25 * net_base.gen.p_mw.sum(), rel=1e-9)
    assert solve_matpower_reference(scaled)["success"]
    broken = tmp_path / "broken.m"
    broken.write_text("function mpc = broken\nmpc = 1;\n")
    with pytest.raises(RuntimeError, match="could not scale"):
        ns.scale_matpower_file(broken, 2.0, tmp_path / "x.m")
