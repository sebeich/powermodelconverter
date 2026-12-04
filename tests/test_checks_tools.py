"""Per-tool extractor tests for the branch-flow and Y-bus checks (sign conventions, units).

Each tool solves ``core_bal_ring_4bus`` (or the unbalanced starter feeder) as
exported by pmc, and its extracted state must

- report power *into* the branch at both terminals (so every branch's two
  terminal powers sum to its losses, P_loss >= 0 for these passive lines), and
- agree with the pandapower hub on branch flows and on the Kron-reduced Y-bus
  at solver precision.

Tests that need Julia or Octave are skipped when the tool is not installed
(they run in the pmc:pinned image).
"""

from __future__ import annotations

import os
import shutil
from collections import defaultdict
from pathlib import Path

import pytest

from powermodelconverter.checks.admittance import compare_admittance
from powermodelconverter.checks.branch_flow import compare_branch_flows
from powermodelconverter.checks.extract_pandapower import (
    admittance_3ph,
    admittance_balanced,
    branch_flows_3ph,
    branch_flows_balanced,
    bus_name,
)
from powermodelconverter.checks.state import BranchFlowSet
from powermodelconverter.core.model import CanonicalCase
from powermodelconverter.core.pandapower_backend import PandapowerAdapter
from test_checks_core import ring_4bus

REPO_ROOT = Path(__file__).resolve().parents[1]
OPENDSS_CASES = REPO_ROOT / "validation_cases/native/opendss"


def _julia_available() -> bool:
    from powermodelconverter.runtime import resolve_julia_binary

    try:
        binary = resolve_julia_binary()
    except Exception:
        return False
    return bool(shutil.which(binary) or Path(binary).exists())


def _octave_available() -> bool:
    return bool(os.environ.get("MATPOWER_HOME")) and shutil.which("octave-cli") is not None


needs_julia = pytest.mark.skipif(not _julia_available(), reason="Julia not installed")
needs_octave = pytest.mark.skipif(not _octave_available(), reason="Octave/MATPOWER not installed")


def _ring_case() -> CanonicalCase:
    return CanonicalCase.from_pandapower(case_id="core_bal_ring_4bus", source_format="pandapower", net=ring_4bus())


def _hub_balanced(case: CanonicalCase, trafo_model: str = "t"):
    net = PandapowerAdapter().run_power_flow(case)
    return net, branch_flows_balanced(net), admittance_balanced(net, trafo_model=trafo_model)


def assert_into_branch_convention(flows: BranchFlowSet) -> None:
    """Both terminals report power into the branch: their sum is the branch loss >= 0."""
    per_branch: dict[tuple, complex] = defaultdict(complex)
    for flow in flows.flows:
        per_branch[(flow.element_type, flow.name, flow.buses, flow.phase if flow.phase else "")] += flow.s_mva
    assert per_branch
    for key, loss in per_branch.items():
        if key[3]:  # per phase: mutual coupling can move loss between phases
            continue
        assert loss.real >= -1e-9, f"{key}: terminal powers sum to {loss} (not into-branch convention)"


def assert_states_agree(hub_flows, hub_y, flows, y, *, s_tol=1e-6, y_tol=1e-8):
    flow_cmp = compare_branch_flows(hub_flows, flows)
    assert flow_cmp.n_unmatched_reference == 0 and flow_cmp.n_unmatched_candidate == 0, flow_cmp.unmatched_examples
    assert flow_cmp.n_branch_points > 0
    assert flow_cmp.dS_br < s_tol, flow_cmp.as_dict()
    y_cmp = compare_admittance(hub_y, y)
    assert y_cmp.n_struct == 0, y_cmp.as_dict()
    assert y_cmp.dY_rel < y_tol, y_cmp.as_dict()


def test_pypsa_extractor_on_ring_4bus():
    from powermodelconverter.checks.extract_pypsa import pypsa_state
    from powermodelconverter.importers.pypsa import PypsaAdapter

    adapter = PypsaAdapter()
    net = adapter._normalize_pandapower_names(ring_4bus())
    case = CanonicalCase.from_pandapower(case_id="ring", source_format="pandapower", net=net)
    _, hub_flows, hub_y = _hub_balanced(case)
    network = adapter.to_net(case)
    network.pf()
    state = pypsa_state(network, hub_base_mva=float(net.sn_mva))
    assert_into_branch_convention(state.branch_flows)
    assert_states_agree(hub_flows, hub_y, state.branch_flows, state.admittance)


def test_opendss_extractor_on_ring_4bus(tmp_path):
    import opendssdirect as dss

    from powermodelconverter.checks.extract_opendss import opendss_state
    from powermodelconverter.exporters.opendss import OpenDSSExportAdapter
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter

    case = _ring_case()
    net, hub_flows, hub_y = _hub_balanced(case)
    path = Path(OpenDSSExportAdapter().export_case(case, tmp_path / "ring.dss"))
    # The exporter does not set the base frequency (OpenDSS then assumes 60 Hz,
    # pandapower's net is 50 Hz): a known exporter defect. Set it here so that this test checks
    # the extractor, not the exporter.
    text = path.read_text()
    assert "basefrequency" not in text.lower(), "exporter now sets the frequency: drop this workaround"
    path.write_text(text.replace("Clear\n", f"Clear\nSet DefaultBaseFrequency={float(net.f_hz)}\n", 1))
    importer = OpenDSSImportAdapter()
    with importer._prepared_source_path(Path(path).resolve()) as prepared:
        importer._compile(prepared)
        dss.Solution.Solve()
        kv = {bus_name(net, idx): float(net.bus.vn_kv.at[idx]) / 3**0.5 for idx in net.bus.index}
        state = opendss_state(dss, frame="balanced", hub_base_mva=float(net.sn_mva), kv_ln_base=kv)
    assert_into_branch_convention(state.branch_flows)
    # The exported Vsource has a finite short-circuit power (mvasc3 = 1e6) and
    # OpenDSS stops at its own convergence tolerance, hence the looser flow bound.
    assert_states_agree(hub_flows, hub_y, state.branch_flows, state.admittance, s_tol=1e-2)


def test_opendss_extractor_on_unbalanced_feeder_matches_pandapower_3ph():
    import opendssdirect as dss

    from powermodelconverter.checks.extract_opendss import opendss_state
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter

    source = OPENDSS_CASES / "minimal_unbalanced_branch.dss"
    importer = OpenDSSImportAdapter()
    case = importer.import_case(source)
    net = PandapowerAdapter().run_power_flow_3ph(case)
    with importer._prepared_source_path(source.resolve()) as prepared:
        importer._compile(prepared)
        dss.Solution.Solve()
        state = opendss_state(dss, frame="phase", hub_base_mva=float(net.sn_mva))
    assert all(flow.phase in ("a", "b", "c") for flow in state.branch_flows.flows)
    # Same-side reference: the OpenDSS source is the reference for this import route.
    assert_states_agree(state.branch_flows, state.admittance, branch_flows_3ph(net), admittance_3ph(net),
                        s_tol=1e-6, y_tol=1e-10)


def test_opendss_ybus_equals_systemy_without_power_conversion_elements():
    import numpy as np
    import opendssdirect as dss

    from powermodelconverter.checks.extract_opendss import _complex, opendss_state

    cwd = Path.cwd()
    try:
        os.chdir(OPENDSS_CASES)
        dss.Basic.ClearAll()
        dss.Command("Compile [minimal_radial.dss]")
        dss.Solution.Solve()
    finally:
        os.chdir(cwd)
    order = [name.lower() for name in dss.Circuit.YNodeOrder()]
    n = len(order)
    system = _complex(dss.Circuit.SystemY()).reshape(n, n)
    index = {name: i for i, name in enumerate(order)}
    for element in dss.Circuit.AllElementNames():
        if element.split(".")[0].lower() not in ("load", "generator", "pvsystem", "storage", "vsource"):
            continue
        dss.Circuit.SetActiveElement(element)
        yprim = _complex(dss.CktElement.YPrim())
        size = int(round(np.sqrt(yprim.size)))
        yprim = yprim.reshape(size, size)
        n_cond = dss.CktElement.NumConductors()
        keys = []
        for t, bus in enumerate(dss.CktElement.BusNames()):
            nodes = dss.CktElement.NodeOrder()[t * n_cond:(t + 1) * n_cond]
            keys.extend(f"{bus.split('.')[0].lower()}.{node}" if node else None for node in nodes)
        for a, ka in enumerate(keys):
            for b, kb in enumerate(keys):
                if ka in index and kb in index:
                    system[index[ka], index[kb]] -= yprim[a, b]
    state = opendss_state(dss, frame="phase", hub_base_mva=1.0)
    # back to Siemens: undo the V_i V_j / (S/3) scaling with OpenDSS's own bases
    kv = {}
    for bus in dss.Circuit.AllBusNames():
        dss.Circuit.SetActiveBus(bus)
        kv[bus.lower()] = dss.Bus.kVBase()
    phase_to_node = {"a": "1", "b": "2", "c": "3"}
    y = state.admittance.matrix.toarray()
    for i, ni in enumerate(state.admittance.nodes):
        for j, nj in enumerate(state.admittance.nodes):
            bi, pi = ni.rsplit(".", 1)
            bj, pj = nj.rsplit(".", 1)
            siemens = y[i, j] * (1.0 / 3.0) / (kv[bi] * kv[bj])
            expected = system[index[f"{bi}.{phase_to_node[pi]}"], index[f"{bj}.{phase_to_node[pj]}"]]
            assert abs(siemens - expected) <= 1e-9 * max(1.0, abs(expected))


@needs_julia
def test_powermodels_extractor_on_ring_4bus(tmp_path):
    from powermodelconverter.checks.extract_payloads import powermodels_state
    from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot
    from powermodelconverter.validation.runners import run_julia_powermodels

    case = _ring_case()
    adapter = PandapowerAdapter()
    net, hub_flows, hub_y = _hub_balanced(case)
    path = adapter.export_powermodels_json(case, tmp_path / "ring.json")
    payload = run_julia_powermodels(
        path, julia_binary=resolve_julia_binary(),
        julia_script=REPO_ROOT / "src/powermodelconverter/julia/run_powermodels_pf.jl",
        julia_depot=resolve_julia_depot())
    names = {pm_id: bus_name(net, idx) for idx, pm_id in adapter.get_pm_bus_lookup(case).items() if idx in net.bus.index}
    state = powermodels_state(payload, names)
    assert_into_branch_convention(state.branch_flows)
    assert_states_agree(hub_flows, hub_y, state.branch_flows, state.admittance, s_tol=1e-4)


@needs_octave
def test_matpower_extractor_on_ring_4bus(tmp_path):
    from powermodelconverter.checks.extract_payloads import matpower_state
    from powermodelconverter.exporters.matpower import export_matpower
    from powermodelconverter.validation.matpower_native import solve_matpower_reference

    case = _ring_case()
    net, hub_flows, hub_y = _hub_balanced(case, trafo_model="pi")
    payload = solve_matpower_reference(export_matpower(case, tmp_path / "ring.m"))
    ids = [record["bus_i"] for record in payload["bus"]]
    names = {bus_id: bus_name(net, net.bus.index[i]) for i, bus_id in enumerate(ids)}
    state = matpower_state(payload, names)
    assert_into_branch_convention(state.branch_flows)
    assert_states_agree(hub_flows, hub_y, state.branch_flows, state.admittance)


@needs_julia
def test_pmd_extractor_matches_opendss_on_the_same_file():
    import opendssdirect as dss

    from powermodelconverter.checks.extract_opendss import opendss_state
    from powermodelconverter.checks.extract_pmd import pmd_state
    from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot
    from powermodelconverter.validation.runners import run_julia_pmd

    source = OPENDSS_CASES / "minimal_unbalanced_branch.dss"
    cwd = Path.cwd()
    try:
        os.chdir(OPENDSS_CASES)
        dss.Basic.ClearAll()
        dss.Command(f"Compile [{source.name}]")
        dss.Solution.Solve()
    finally:
        os.chdir(cwd)
    reference = opendss_state(dss, frame="phase", hub_base_mva=1.0)
    payload = run_julia_pmd(
        source, julia_binary=resolve_julia_binary(),
        julia_script=REPO_ROOT / "src/powermodelconverter/julia_pmd/run_powermodels_distribution_pf.jl",
        julia_depot=resolve_julia_depot(), julia_project=REPO_ROOT / "src/powermodelconverter/julia_pmd")
    state = pmd_state(payload, hub_base_mva=1.0)
    assert_into_branch_convention(state.branch_flows)
    assert_states_agree(reference.branch_flows, reference.admittance, state.branch_flows, state.admittance,
                        s_tol=1e-6, y_tol=1e-10)
