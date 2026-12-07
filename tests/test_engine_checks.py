"""Every validator attaches a check certificate; snapshots carry the tool state.

These are integration tests of the wiring in validation.engine, validation.matpower_native
and the OpenDSS/PyPSA importers. Numerical agreement per tool is covered in
test_checks_tools.py; here the certificates' structure, route class and sides are checked.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from powermodelconverter.checks import routes
from powermodelconverter.core.model import CanonicalCase
from powermodelconverter.core.pandapower_backend import PandapowerAdapter
from powermodelconverter.validation.engine import ValidationService
from test_checks_core import ring_4bus, unbalanced_branch_loads
from test_checks_tools import needs_julia, needs_octave

REPO_ROOT = Path(__file__).resolve().parents[1]
OPENDSS_CASES = REPO_ROOT / "validation_cases/native/opendss"


@pytest.fixture(scope="module")
def service():
    return ValidationService(attach_diagnostics=False)


def _ring_case():
    return CanonicalCase.from_pandapower(case_id="ring", source_format="pandapower", net=ring_4bus())


def _assert_certificate(result, route_class, reference_side, candidate_side):
    checks = result.checks
    assert checks["route_class"] == route_class
    assert set(checks["checks"]) == {"dS", "dV", "dS_br", "dY", "dY_shunt", "dY_zero_line"}
    assert checks["reference_side"] == reference_side and checks["candidate_side"] == candidate_side
    assert result.passed in (True, False)  # the existing verdict is still computed
    return checks["checks"]


def test_validate_against_pandapower_with_and_without_reference_state(service):
    case = _ring_case()
    net = PandapowerAdapter().run_power_flow(case)
    voltages = {str(name): complex(1, 0) for name in net.bus.name}
    hub = routes.hub_state(net)
    result = service.validate_against_pandapower(case, reference_slack_p_mw=0.0, reference_slack_q_mvar=0.0,
                                                 reference_voltages=voltages, reference_state=hub)
    checks = _assert_certificate(result, "balanced", "pandapower", "pandapower")
    assert checks["dS_br"]["value"] == 0.0 and checks["dY"]["value"] == 0.0
    plain = service.validate_against_pandapower(case, reference_slack_p_mw=0.0, reference_slack_q_mvar=0.0,
                                                reference_voltages=voltages, reference_state_note="no extractor X")
    checks = _assert_certificate(plain, "balanced", "reference", "pandapower")
    assert checks["dY"]["na_reason"] == "no extractor X"
    renamed = routes.rename_buses(hub, {f"b{i}": f"x{i}" for i in range(4)})
    back = service.validate_against_pandapower(case, reference_slack_p_mw=0.0, reference_slack_q_mvar=0.0,
                                               reference_voltages=voltages, reference_state=renamed,
                                               reference_bus_names={f"x{i}": f"b{i}" for i in range(4)},
                                               checks_route_class="opendss_balanced")
    assert back.checks["route_class"] == "opendss_balanced"
    assert back.checks["checks"]["dS_br"]["value"] == 0.0


def test_pandapower_unbalanced_roundtrip_certificate(service):
    case = CanonicalCase.from_pandapower(case_id="ub", source_format="pandapower", net=unbalanced_branch_loads())
    result = service.validate_pandapower_unbalanced_roundtrip(case)
    checks = _assert_certificate(result, "unbalanced_pp", "pandapower", "pandapower")
    assert checks["dS_br"]["value"] == 0.0 and checks["dY"]["value"] == 0.0


def test_opendss_snapshot_states_and_export_route(service, tmp_path):
    from powermodelconverter.exporters.opendss import OpenDSSExportAdapter
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter

    importer = OpenDSSImportAdapter()
    snapshot = importer.solve_source_case(OPENDSS_CASES / "minimal_unbalanced_branch.dss")
    assert set(snapshot.check_states) == {"phase", "balanced"}
    assert snapshot.check_states["phase"].base_mva == 1.0 and snapshot.check_states["phase"].admittance is not None

    case = _ring_case()
    path = OpenDSSExportAdapter().export_case(case, tmp_path / "ring.dss")
    reference = importer.solve_source_case(path)
    result = service.validate_pandapower_case_against_opendss(case, reference)
    checks = _assert_certificate(result, "opendss_balanced", "pandapower", "opendss")
    assert checks["dS_br"]["value"] is not None and checks["dY"]["value"] is not None


def test_opendss_import_routes(service):
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter

    importer = OpenDSSImportAdapter()
    balanced = OPENDSS_CASES / "minimal_radial.dss"
    result = service.validate_opendss_roundtrip(importer.import_case(balanced), importer.solve_source_case(balanced))
    _assert_certificate(result, "balanced", "opendss", "pandapower")
    assert result.checks["check_class"] == "opendss_balanced"
    unbalanced = OPENDSS_CASES / "minimal_unbalanced_branch.dss"
    result = service.validate_opendss_unbalanced_roundtrip(importer.import_case(unbalanced),
                                                           importer.solve_source_case(unbalanced))
    checks = _assert_certificate(result, "opendss_unbalanced", "opendss", "pandapower")
    assert checks["dY"]["value"] < 1e-9


def test_pypsa_snapshot_and_export_route(service, tmp_path):
    from powermodelconverter.importers.pypsa import PypsaAdapter

    pypsa = PypsaAdapter()
    case = _ring_case()
    path = pypsa.export_netcdf(case, tmp_path / "ring.nc")
    snapshot = pypsa.solve_network_file(path)
    assert snapshot.check_state.base_mva == 1.0 and snapshot.check_state.admittance is not None
    result = service.validate_pypsa_export(case, pypsa_path=path)
    checks = _assert_certificate(result, "balanced", "pandapower", "pypsa")
    assert checks["dY"]["value"] < 1e-9


@needs_octave
def test_matpower_routes_choose_the_reference_side(tmp_path):
    from powermodelconverter.exporters.matpower import MatpowerExportAdapter
    from powermodelconverter.validation.matpower_native import validate_against_matpower

    case = _ring_case()
    path = MatpowerExportAdapter().export_case(case, tmp_path / "ring.m")
    net = PandapowerAdapter().run_power_flow(case)
    export = validate_against_matpower(case, path, net, hub_is_reference=True)
    checks = _assert_certificate(export, "balanced", "pandapower", "matpower")
    assert checks["dY"]["value"] < 1e-9 and checks["dY"]["details"]["reference_transformer_model"] == "pi"
    imported = validate_against_matpower(case, path, net)
    _assert_certificate(imported, "balanced", "matpower", "pandapower")


@needs_julia
def test_powermodels_export_route(service, tmp_path):
    from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot

    case = _ring_case()
    path = PandapowerAdapter().export_powermodels_json(case, tmp_path / "ring.json")
    result = service.validate_powermodels_export(
        case, powermodels_json=path, julia_binary=resolve_julia_binary(),
        julia_script=REPO_ROOT / "src/powermodelconverter/julia/run_powermodels_pf.jl",
        julia_depot=resolve_julia_depot())
    checks = _assert_certificate(result, "balanced", "pandapower", "powermodels")
    assert checks["dY"]["value"] < 1e-9


@needs_julia
def test_powermodelsdistribution_export_route(service):
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter
    from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot

    source = OPENDSS_CASES / "minimal_unbalanced_branch.dss"
    importer = OpenDSSImportAdapter()
    reference = importer.solve_source_case(source)
    result = service.validate_powermodelsdistribution_export(
        importer.import_case(source), pmd_input_path=source, julia_binary=resolve_julia_binary(),
        julia_script=REPO_ROOT / "src/powermodelconverter/julia_pmd/run_powermodels_distribution_pf.jl",
        julia_depot=resolve_julia_depot(), julia_project=REPO_ROOT / "src/powermodelconverter/julia_pmd",
        reference_slack_p_mw=reference.slack_p_mw, reference_slack_q_mvar=reference.slack_q_mvar,
        reference_node_voltages=reference.node_voltages, reference_state=reference.check_states["phase"])
    checks = _assert_certificate(result, "unbalanced_pmd", "opendss", "powermodelsdistribution")
    assert checks["dY"]["value"] < 1e-9 and checks["dS_br"]["value"] < 1e-6


@needs_julia
@pytest.mark.parametrize("bus, q_mvar", [(2, -0.01), (2, 0.01), (0, 0.01)],
                         ids=["capacitor", "reactor", "reactor_at_slack_bus"])
def test_powermodelsdistribution_export_carries_shunts(service, tmp_path, bus, q_mvar):
    """Inductive shunts too (PMD reads a kvar-rated shunt Reactor as capacitive), and a
    shunt at the external-grid bus (pandapower runpp_3ph lost the zero-sequence source there)."""
    import pandapower as pp

    from powermodelconverter.checks import routes as checks_routes
    from powermodelconverter.exporters.powermodels_distribution import PowerModelsDistributionAdapter
    from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot

    net = unbalanced_branch_loads()
    pp.create_shunt(net, bus, q_mvar=q_mvar, name="SH")
    case = CanonicalCase.from_pandapower(case_id="ubs", source_format="pandapower", net=net)
    path = PowerModelsDistributionAdapter().export_input(case, tmp_path / "ubs.dss", from_hub=True)
    reference = PandapowerAdapter().run_power_flow_3ph(case)
    slack = service._extract_3ph_slack(reference)
    result = service.validate_powermodelsdistribution_export(
        case, pmd_input_path=path, julia_binary=resolve_julia_binary(),
        julia_script=REPO_ROOT / "src/powermodelconverter/julia_pmd/run_powermodels_distribution_pf.jl",
        julia_depot=resolve_julia_depot(), julia_project=REPO_ROOT / "src/powermodelconverter/julia_pmd",
        reference_slack_p_mw=sum(slack[k] for k in ("p_a_mw", "p_b_mw", "p_c_mw")),
        reference_slack_q_mvar=sum(slack[k] for k in ("q_a_mvar", "q_b_mvar", "q_c_mvar")),
        reference_node_voltages=service._extract_3ph_node_voltages(reference),
        reference_state=checks_routes.hub_state(reference, frame="phase"))
    checks = result.checks["checks"]
    assert checks["dY_shunt"]["value"] < 1e-6, checks["dY_shunt"]
    assert result.slack_delta_mva < 1e-3 and result.max_voltage_delta_pu < 5e-3


def test_powermodelsdistribution_export_refuses_lossy_shunts(tmp_path):
    import pandapower as pp

    from powermodelconverter.exporters.powermodels_distribution import PowerModelsDistributionAdapter

    net = unbalanced_branch_loads()
    pp.create_shunt(net, 2, q_mvar=-0.01, p_mw=0.0005, name="LOSSY")
    case = CanonicalCase.from_pandapower(case_id="ubl", source_format="pandapower", net=net)
    with pytest.raises(ValueError, match="active part"):
        PowerModelsDistributionAdapter().export_input(case, tmp_path / "ubl.dss", from_hub=True)


def test_reference_rotation_aligns_only_the_angle_reference():
    import cmath

    from powermodelconverter.validation.engine import _reference_rotation

    shift = cmath.exp(1j * cmath.pi / 6)
    reference = {"s": 1.0 * shift, "a": 0.98 * cmath.exp(1j * 0.1) * shift}
    candidate = {"s": 1.0 + 0j, "a": 0.98 * cmath.exp(1j * 0.1) + 0.01}
    rotation = _reference_rotation(reference, candidate, ["s"])
    assert abs(candidate["s"] * rotation - reference["s"]) < 1e-12
    assert abs(candidate["a"] * rotation - reference["a"]) == pytest.approx(0.01)  # real deviation kept
    assert _reference_rotation(reference, candidate, ["missing"]) == 1.0


def test_pypsa_route_with_a_nonzero_slack_angle(service, tmp_path):
    from powermodelconverter.importers.pypsa import PypsaAdapter

    net = ring_4bus()
    net.ext_grid.loc[0, "va_degree"] = 30.0
    case = CanonicalCase.from_pandapower(case_id="ring30", source_format="pandapower", net=net)
    pypsa = PypsaAdapter()
    result = service.validate_pypsa_export(case, pypsa_path=pypsa.export_netcdf(case, tmp_path / "r.nc"))
    assert result.max_voltage_delta_pu < 1e-8 and result.passed
