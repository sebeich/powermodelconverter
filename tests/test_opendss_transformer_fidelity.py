"""OpenDSS / PowerModelsDistribution transformer and frequency fidelity.

Regression tests for:
- XHL is the leakage reactance: export writes sqrt(vk^2 - vkr^2), import reads
  vk = sqrt(XHL^2 + %r^2) (both directions used vk = XHL before);
- the base frequency is written on export and read on import (OpenDSS assumes
  60 Hz when a file sets none, which scaled the line charging by 6/5);
- the magnetising branch (pfe_kw, i0_percent <-> %noloadloss, %imag) survives
  both directions.
"""

from __future__ import annotations

import math
from pathlib import Path

import pandapower as pp
import pandas as pd
import pytest

from powermodelconverter.core.model import CanonicalCase
from powermodelconverter.exporters.dss_common import transformer_dss_percentages
from powermodelconverter.exporters.opendss import OpenDSSExportAdapter
from powermodelconverter.exporters.powermodels_distribution import PowerModelsDistributionAdapter
from powermodelconverter.importers.opendss import OpenDSSImportAdapter

OPENDSS_CASES = Path(__file__).resolve().parents[1] / "validation_cases/native/opendss"


def _trafo_net(f_hz: float = 50.0, unbalanced: bool = False):
    net = pp.create_empty_network(sn_mva=1.0, f_hz=f_hz)
    hv = pp.create_bus(net, 20.0, name="HV")
    lv = pp.create_bus(net, 0.4, name="LV")
    far = pp.create_bus(net, 0.4, name="FAR")
    pp.create_ext_grid(net, hv)
    pp.create_transformer_from_parameters(net, hv, lv, sn_mva=0.63, vn_hv_kv=20.0, vn_lv_kv=0.4, vkr_percent=1.2,
                                          vk_percent=6.0, pfe_kw=1.4, i0_percent=0.6, name="T1",
                                          vector_group="Dyn", shift_degree=150)
    pp.create_line_from_parameters(net, lv, far, 0.3, 0.2, 0.08, 260.0, 0.3, name="L1", r0_ohm_per_km=0.6,
                                   x0_ohm_per_km=0.24, c0_nf_per_km=130.0)
    if unbalanced:
        pp.create_asymmetric_load(net, far, p_a_mw=0.08, q_a_mvar=0.02, p_b_mw=0.05, q_b_mvar=0.01,
                                  p_c_mw=0.07, q_c_mvar=0.02)
    else:
        pp.create_load(net, far, p_mw=0.2, q_mvar=0.05)
    return net


def test_transformer_dss_percentages():
    row = pd.Series({"vk_percent": 6.0, "vkr_percent": 1.2, "sn_mva": 0.63, "pfe_kw": 1.4, "i0_percent": 0.6})
    x, noloadloss, imag = transformer_dss_percentages(row)
    assert x == pytest.approx(math.sqrt(6.0**2 - 1.2**2))
    assert noloadloss == pytest.approx(100 * 1.4 / 630.0)
    assert imag == pytest.approx(math.sqrt(0.6**2 - noloadloss**2))
    lossless = pd.Series({"vk_percent": 4.0, "vkr_percent": 0.0, "sn_mva": 1.0})
    assert transformer_dss_percentages(lossless) == (4.0, 0.0, 0.0)
    # i0 smaller than the loss current (inconsistent data): no negative magnetising current
    odd = pd.Series({"vk_percent": 4.0, "vkr_percent": 5.0, "sn_mva": 1.0, "pfe_kw": 10.0, "i0_percent": 0.1})
    assert transformer_dss_percentages(odd) == (0.0, 1.0, 0.0)


@pytest.mark.parametrize("exporter, suffix", [(OpenDSSExportAdapter, "dss"), (PowerModelsDistributionAdapter, "pmd")])
def test_exported_dss_sets_frequency_reactance_and_magnetising_branch(tmp_path, exporter, suffix):
    unbalanced = exporter is PowerModelsDistributionAdapter  # the PMD writer handles unbalanced cases only
    case = CanonicalCase.from_pandapower(case_id="t", source_format="pandapower", net=_trafo_net(unbalanced=unbalanced))
    adapter = exporter()
    write = adapter.export_case if hasattr(adapter, "export_case") else adapter.export_input
    text = Path(write(case, tmp_path / f"t.{suffix}.dss")).read_text()
    lines = text.splitlines()
    frequency = next(i for i, line in enumerate(lines) if line.startswith("Set DefaultBaseFrequency="))
    circuit = next(i for i, line in enumerate(lines) if line.startswith("New Circuit."))
    assert frequency < circuit and lines[frequency] == "Set DefaultBaseFrequency=50"
    trafo = next(line for line in lines if line.startswith("New Transformer.T1"))
    assert f"XHL={math.sqrt(36 - 1.44):.12g}" in trafo
    assert "%noloadloss=" in trafo and "%imag=" in trafo
    if exporter is OpenDSSExportAdapter:  # no artificial winding capacitance in the hub model
        assert "ppm_antifloat=0" in trafo


def test_importer_reads_impedance_magnitude_and_frequency_of_a_native_file():
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    net = PandapowerAdapter().to_net(OpenDSSImportAdapter().import_case(OPENDSS_CASES / "minimal_radial.dss"))
    trafo = net.trafo.iloc[0]
    # minimal_radial.dss: XHL=6, %r=0.5 per winding, no frequency set -> 60 Hz
    assert trafo.vk_percent == pytest.approx(math.hypot(6.0, 1.0))
    assert trafo.vkr_percent == pytest.approx(1.0)
    assert trafo.i0_percent == 0.0
    assert float(net.f_hz) == 60.0


def test_pandapower_opendss_pandapower_round_trip_preserves_the_transformer(tmp_path):
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    source = _trafo_net(f_hz=50.0)
    case = CanonicalCase.from_pandapower(case_id="t", source_format="pandapower", net=source)
    path = OpenDSSExportAdapter().export_case(case, tmp_path / "t.dss")
    back = PandapowerAdapter().to_net(OpenDSSImportAdapter().import_case(path))
    assert float(back.f_hz) == 50.0
    original, reimported = source.trafo.iloc[0], back.trafo.iloc[0]
    for column in ("vk_percent", "vkr_percent", "pfe_kw", "i0_percent", "sn_mva", "vn_hv_kv", "vn_lv_kv"):
        assert float(reimported[column]) == pytest.approx(float(original[column]), rel=1e-9), column
    line = back.line.iloc[0]
    assert float(line.c_nf_per_km) == pytest.approx(260.0, rel=1e-9)


def test_base_frequency_does_not_leak_between_files(tmp_path):
    """OpenDSS keeps DefaultBaseFrequency across ClearAll; the importer must reset it."""
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    case = CanonicalCase.from_pandapower(case_id="t", source_format="pandapower", net=_trafo_net(f_hz=50.0))
    importer = OpenDSSImportAdapter()
    importer.import_case(OpenDSSExportAdapter().export_case(case, tmp_path / "fifty.dss"))  # sets 50 Hz
    native = PandapowerAdapter().to_net(importer.import_case(OPENDSS_CASES / "minimal_radial.dss"))
    assert float(native.f_hz) == 60.0
    snapshot = importer.solve_source_case(OPENDSS_CASES / "minimal_radial.dss")
    import opendssdirect as dss

    assert dss.Solution.Frequency() == 60.0 and snapshot.voltages


def test_from_hub_converts_instead_of_copying_the_source_file(tmp_path):
    source = OPENDSS_CASES / "minimal_radial.dss"
    case = OpenDSSImportAdapter().import_case(source)
    copied = OpenDSSExportAdapter().export_case(case, tmp_path / "copy.dss")
    assert Path(copied).read_bytes() == source.read_bytes()
    converted = Path(OpenDSSExportAdapter().export_case(case, tmp_path / "hub.dss", from_hub=True)).read_text()
    assert converted != source.read_text() and "Set DefaultBaseFrequency=60" in converted


def test_validation_routes_export_from_the_hub(tmp_path):
    """The report's OpenDSS and PMD routes must exercise the conversion, not copy the source."""
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
    import generate_validation_report as report
    from powermodelconverter.validation.engine import ValidationService

    source = OPENDSS_CASES / "minimal_radial.dss"
    case = OpenDSSImportAdapter().import_case(source)
    result = report.validate_opendss_from_pandapower(case, ValidationService(attach_diagnostics=False), tmp_path)
    written = (tmp_path / f"{case.case_id}.dss").read_text()
    assert written != source.read_text() and result.checks["checks"]["dY"]["value"] is not None


def test_antifloat_capacitance_of_a_source_file_is_imported_as_shunts():
    """OpenDSS connects 0.5 * ppm * 1e-6 * S_rated (inductive) to ground per winding; pandapower gets shunts."""
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter
    from powermodelconverter.validation.engine import ValidationService

    source = OPENDSS_CASES / "minimal_radial.dss"  # default ppm_antifloat = 1, 10 MVA transformer
    importer = OpenDSSImportAdapter()
    case = importer.import_case(source)
    shunts = PandapowerAdapter().to_net(case).shunt.set_index("name")
    assert shunts.loc["sub_antifloat_hv", "q_mvar"] == pytest.approx(0.5 * 1e-6 * 10.0)
    assert shunts.loc["sub_antifloat_lv", "p_mw"] == 0.0
    result = ValidationService(attach_diagnostics=False).validate_opendss_roundtrip(case, importer.solve_source_case(source))
    assert result.checks["checks"]["dY"]["value"] < 1e-12
    assert result.checks["checks"]["dY_shunt"]["value"] < 1e-8


@pytest.mark.parametrize("connections", [("wye", "wye"), ("delta", "wye"), ("wye", "delta")])
def test_antifloat_shunts_match_opendss_yprim_for_wye_and_delta_windings(tmp_path, connections):
    """The imported antifloat shunts equal OpenDSS's own antifloat admittance (2/3 of the wye value on delta)."""
    import numpy as np
    import opendssdirect as dss

    from powermodelconverter.core.pandapower_backend import PandapowerAdapter
    from types import SimpleNamespace

    from powermodelconverter.importers.opendss import antifloat_q_mvar

    def yprim(ppm):
        dss.Basic.ClearAll()
        dss.Command("New Circuit.t basekv=0.416 phases=3 bus1=src")
        dss.Command(f"New Transformer.T phases=3 windings=2 xhl=4 ppm_antifloat={ppm}")
        dss.Command(f"~ wdg=1 bus=a conn={connections[0]} kv=0.416 kva=800 %r=0.2")
        dss.Command(f"~ wdg=2 bus=b conn={connections[1]} kv=0.416 kva=800 %r=0.2")
        dss.Command("Set VoltageBases=[0.416]")
        dss.Command("CalcVoltageBases")  # builds the element matrices
        dss.Circuit.SetActiveElement("Transformer.T")
        y = np.array(dss.CktElement.YPrim())
        y = y[0::2] + 1j * y[1::2]
        n = int(round(np.sqrt(y.size)))
        return y.reshape(n, n)

    extra = (yprim(1.0) - yprim(0.0)).sum(axis=1)  # antifloat admittance per conductor (rows: wdg 1 a,b,c,n; wdg 2 ...)
    v_ln_kv = 0.416 / np.sqrt(3)
    spec = SimpleNamespace(ppm_antifloat=1.0, sn_mva=0.8)
    for winding, connection in enumerate(connections):
        q_opendss = -float(np.imag(extra[4 * winding:4 * winding + 3]).sum()) * v_ln_kv**2
        assert antifloat_q_mvar(spec, connection) == pytest.approx(q_opendss, rel=1e-8)

    source = tmp_path / "t.dss"
    source.write_text("Clear\nNew Circuit.t basekv=0.416 phases=3 bus1=src pu=1.0\n"
                      "New Transformer.T phases=3 windings=2 xhl=4\n"
                      f"~ wdg=1 bus=src conn={connections[0]} kv=0.416 kva=800 %r=0.2\n"
                      f"~ wdg=2 bus=b conn={connections[1]} kv=0.416 kva=800 %r=0.2\n"
                      "New Load.L bus1=b phases=3 kv=0.416 kw=50 kvar=10 model=1\n"
                      "Set VoltageBases=[0.416]\nCalcVoltageBases\nSolve\n")
    importer = OpenDSSImportAdapter()
    case = importer.import_case(source)
    shunts = PandapowerAdapter().to_net(case).shunt.set_index("name")
    expected = {"wye": 0.5e-6 * 0.8, "delta": 1e-6 * 0.8 / 3}
    assert shunts.loc["t_antifloat_hv", "q_mvar"] == pytest.approx(expected[connections[0]])
    assert shunts.loc["t_antifloat_lv", "q_mvar"] == pytest.approx(expected[connections[1]])


def _shunt_net():
    import pandapower as pp

    net = pp.create_empty_network(sn_mva=10.0, f_hz=50.0)
    a = pp.create_bus(net, 20.0, name="A")
    b = pp.create_bus(net, 20.0, name="B")
    pp.create_ext_grid(net, a)
    pp.create_line_from_parameters(net, a, b, 2.0, 0.1, 0.3, 10.0, 0.4, name="L")
    pp.create_shunt(net, b, q_mvar=-1.5, p_mw=0.02, name="CAP")  # capacitor with losses
    pp.create_shunt(net, a, q_mvar=0.4, name="REAC")
    pp.create_load(net, b, p_mw=3.0, q_mvar=1.0)
    return net


def test_shunts_are_exported_to_opendss_and_match_the_hub(tmp_path):
    from powermodelconverter.validation.engine import ValidationService

    case = CanonicalCase.from_pandapower(case_id="s", source_format="pandapower", net=_shunt_net())
    path = OpenDSSExportAdapter().export_case(case, tmp_path / "s.dss")
    text = Path(path).read_text()
    assert "New Capacitor.shunt_CAP_q" in text and "New Reactor.shunt_REAC_q" in text and "New Reactor.shunt_CAP_p" in text
    result = ValidationService(attach_diagnostics=False).validate_pandapower_case_against_opendss(
        case, OpenDSSImportAdapter().solve_source_case(path))
    checks = result.checks["checks"]
    assert checks["dY"]["value"] < 1e-9 and checks["dY_shunt"]["value"] < 1e-9, checks["dY_shunt"]
    assert result.slack_delta_mva < 1e-3


def test_shunt_lines_skip_out_of_service_and_use_the_step():
    from powermodelconverter.exporters.dss_common import shunt_dss_lines

    net = _shunt_net()
    net.shunt.loc[1, "in_service"] = False
    net.shunt.loc[0, "step"] = 2
    lines = shunt_dss_lines(net, lambda name, idx: str(name), lambda s: s)
    assert lines == ["New Capacitor.shunt_CAP_q phases=3 bus1=B kv=20 kvar=3000",
                     "New Reactor.shunt_CAP_p phases=3 bus1=B R=10000 X=0"]


def test_inductive_shunts_can_be_written_as_negative_capacitors():
    from powermodelconverter.exporters.dss_common import shunt_dss_lines

    net = _shunt_net()
    default = shunt_dss_lines(net, lambda name, idx: str(name), lambda s: s)
    assert "New Reactor.shunt_REAC_q phases=3 bus1=A kv=20 kvar=400" in default
    pmd = shunt_dss_lines(net, lambda name, idx: str(name), lambda s: s, inductive_as_capacitor=True)
    assert "New Capacitor.shunt_REAC_q phases=3 bus1=A kv=20 kvar=-400" in pmd
    assert "New Capacitor.shunt_CAP_q phases=3 bus1=B kv=20 kvar=1500" in pmd  # capacitors unchanged


def test_negative_capacitor_has_the_reactor_admittance_in_opendss(tmp_path):
    import numpy as np
    import opendssdirect as dss

    def yprim(element: str) -> np.ndarray:
        dss.Circuit.SetActiveElement(element)
        y = np.asarray(dss.CktElement.YPrim())
        return y[0::2] + 1j * y[1::2]

    head = "Clear\nNew Circuit.t basekv=20 bus1=A\n"
    (tmp_path / "r.dss").write_text(head + "New Reactor.x phases=3 bus1=A kv=20 kvar=400\nSolve\n")
    (tmp_path / "c.dss").write_text(head + "New Capacitor.x phases=3 bus1=A kv=20 kvar=-400\nSolve\n")
    dss.Text.Command(f"Redirect {tmp_path / 'r.dss'}")
    reactor = yprim("Reactor.x")
    dss.Text.Command(f"Redirect {tmp_path / 'c.dss'}")
    np.testing.assert_allclose(yprim("Capacitor.x"), reactor, rtol=1e-12, atol=1e-15)
    assert reactor[0].imag < 0  # inductive


def test_loads_stay_constant_power_at_low_voltage(tmp_path):
    """OpenDSS turns a model=1 load into constant impedance below Vminpu (default 0.95); pandapower does not."""
    import pandapower as pp

    from powermodelconverter.validation.engine import ValidationService

    net = pp.create_empty_network(sn_mva=1.0, f_hz=50.0)
    a, b = pp.create_bus(net, 0.4, name="A"), pp.create_bus(net, 0.4, name="B")
    pp.create_ext_grid(net, a)
    pp.create_line_from_parameters(net, a, b, 0.3, 0.2, 0.08, 0.0, 0.6, name="L")
    pp.create_load(net, b, p_mw=0.3, q_mvar=0.1)  # far end well below 0.95 p.u.
    case = CanonicalCase.from_pandapower(case_id="low", source_format="pandapower", net=net)
    path = OpenDSSExportAdapter().export_case(case, tmp_path / "low.dss")
    assert "Vminpu=0.5 Vmaxpu=1.5" in Path(path).read_text()
    result = ValidationService(attach_diagnostics=False).validate_pandapower_case_against_opendss(
        case, OpenDSSImportAdapter().solve_source_case(path))
    assert result.max_voltage_delta_pu < 1e-3 and result.slack_delta_mva < 1e-3


@pytest.mark.parametrize("tap_side, tap_pos, i0, pfe", [("hv", 0, 0.0, 0.0), ("hv", 2, 0.6, 1.4), ("lv", -3, 0.6, 1.4),
                                                       ("hv", -1, 0.0, 0.0)])
def test_tapped_transformer_with_magnetising_branch_matches_opendss(tmp_path, tap_side, tap_pos, i0, pfe):
    """Taps are written per winding, and the hub side places the magnetising branch where OpenDSS does."""
    import pandapower as pp

    from powermodelconverter.validation.engine import ValidationService

    net = pp.create_empty_network(sn_mva=1.0, f_hz=50.0)
    hv, lv, far = (pp.create_bus(net, v, name=n) for v, n in ((20.0, "HV"), (0.4, "LV"), (0.4, "FAR")))
    pp.create_ext_grid(net, hv)
    pp.create_transformer_from_parameters(net, hv, lv, sn_mva=0.63, vn_hv_kv=20.0, vn_lv_kv=0.4, vkr_percent=1.2,
                                          vk_percent=6.0, pfe_kw=pfe, i0_percent=i0, tap_side=tap_side,
                                          tap_neutral=0, tap_min=-5, tap_max=5, tap_step_percent=2.5,
                                          tap_pos=tap_pos, tap_changer_type="Ratio", name="T1")
    pp.create_line_from_parameters(net, lv, far, 0.2, 0.2, 0.08, 0.0, 0.4, name="L1")
    pp.create_load(net, far, p_mw=0.15, q_mvar=0.05)
    case = CanonicalCase.from_pandapower(case_id="tap", source_format="pandapower", net=net)
    path = OpenDSSExportAdapter().export_case(case, tmp_path / "tap.dss")
    result = ValidationService(attach_diagnostics=False).validate_pandapower_case_against_opendss(
        case, OpenDSSImportAdapter().solve_source_case(path))
    checks = result.checks["checks"]
    assert checks["dY"]["value"] < 1e-9 and checks["dY_shunt"]["value"] < 1e-9, (checks["dY"], checks["dY_shunt"])
    assert result.max_voltage_delta_pu < 1e-3


def test_winding_taps_and_refusals():
    import pandas as pd

    from powermodelconverter.exporters.dss_common import transformer_winding_taps

    base = {"tap_step_percent": 2.5, "tap_pos": 2, "tap_neutral": 0, "tap_side": "hv", "tap_changer_type": "Ratio"}
    assert transformer_winding_taps(pd.Series(base)) == (1.05, 1.0)
    assert transformer_winding_taps(pd.Series({**base, "tap_side": "lv", "tap_pos": -2})) == (1.0, 0.95)
    assert transformer_winding_taps(pd.Series({**base, "tap_pos": float("nan")})) == (1.0, 1.0)
    with pytest.raises(ValueError, match="phase-shifting"):
        transformer_winding_taps(pd.Series({**base, "tap_step_degree": 1.0}))


@pytest.mark.parametrize("spec, phases, grounded", [
    ("lv", 3, True), ("lv.1.2.3", 3, True), ("lv.1.2.3.0", 3, True), ("lv.1.2.3.4", 3, False),
    ("lv.1.0", 1, True), ("lv.1.4", 1, False),
])
def test_neutral_grounded_reads_the_node_after_the_phases(spec, phases, grounded):
    assert OpenDSSImportAdapter._neutral_grounded(spec, phases) is grounded


@pytest.mark.parametrize("conns, grounded, group", [
    (("wye", "wye"), (True, True), "YNyn"), (("wye", "wye"), (False, True), "Yyn"),
    (("wye", "wye"), (True, False), "YNy"), (("wye", "delta"), (True, True), "YNd"),
    (("wye", "delta"), (False, True), "Yd"), (("delta", "wye"), (True, True), "Dyn"),
    (("delta", "wye"), (True, False), "Dy"), (("delta", "delta"), (True, True), "Dd"),
])
def test_vector_group_follows_connection_and_grounding(conns, grounded, group):
    assert OpenDSSImportAdapter()._transformer_vector_group(*conns, grounded) == group


def test_grounded_wye_wye_transformer_imports_as_ynyn_and_solves_three_phase(tmp_path):
    """OpenDSS grounds a wye neutral on node 0 by default; the import labelled it Yyn,
    which pandapower's three-phase power flow refuses."""
    net = _trafo_net(unbalanced=True)
    net.trafo.loc[:, ["vector_group", "shift_degree"]] = ["YNyn", 0.0]
    for column, value in (("vk0_percent", 6.0), ("vkr0_percent", 1.2), ("mag0_percent", 100.0), ("mag0_rx", 0.0),
                          ("si0_hv_partial", 0.9)):
        net.trafo[column] = value
    net.ext_grid["s_sc_max_mva"], net.ext_grid["rx_max"] = 1000.0, 0.1
    net.ext_grid["x0x_max"], net.ext_grid["r0x0_max"] = 1.0, 0.1
    case = CanonicalCase.from_pandapower(case_id="ynyn", source_format="pandapower", net=net)
    path = OpenDSSExportAdapter().export_case(case, tmp_path / "ynyn.dss", from_hub=True)
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    imported = OpenDSSImportAdapter().import_case(path)
    assert PandapowerAdapter().to_net(imported).trafo.vector_group.tolist() == ["YNyn"]
    PandapowerAdapter().run_power_flow_3ph(imported)  # raised NotImplementedError for "Yyn"


def test_sequence_from_phase_matrix_matches_the_symmetrical_components():
    import numpy as np

    z = np.array([[0.35 + 1.02j, 0.16 + 0.50j, 0.16 + 0.42j],
                  [0.16 + 0.50j, 0.34 + 1.05j, 0.15 + 0.38j],
                  [0.16 + 0.42j, 0.15 + 0.38j, 0.35 + 1.04j]])
    a = np.exp(2j * np.pi / 3)
    t = np.array([[1, 1, 1], [1, a, a * a], [1, a * a, a]])
    z012 = np.linalg.inv(t) @ z @ t
    z1, z0 = OpenDSSImportAdapter._sequence_from_phase_matrix(z)
    assert z1 == pytest.approx(z012[1, 1]) and z0 == pytest.approx(z012[0, 0])
    # a matrix built from sequence values gives them back
    zs, zm = (2 * (0.2 + 0.4j) + (0.6 + 1.2j)) / 3, ((0.6 + 1.2j) - (0.2 + 0.4j)) / 3
    built = np.full((3, 3), zm) + np.eye(3) * (zs - zm)
    assert OpenDSSImportAdapter._sequence_from_phase_matrix(built) == (pytest.approx(0.2 + 0.4j),
                                                                       pytest.approx(0.6 + 1.2j))
    assert OpenDSSImportAdapter._sequence_from_phase_matrix(np.array([[0.3 + 0.6j]])) == (0.3 + 0.6j, 0.3 + 0.6j)


def test_matrix_defined_lines_import_their_matrix_impedance(tmp_path):
    """Lines.R1/X1 keep OpenDSS's defaults when a LineCode is given as matrices."""
    (tmp_path / "m.dss").write_text(
        "Clear\nSet DefaultBaseFrequency=60\n"
        "New Circuit.m basekv=4.16 pu=1 phases=3 bus1=A\n"
        "New LineCode.mtx nphases=3 units=mi rmatrix=[0.3465 | 0.1560 0.3375 | 0.1580 0.1535 0.3414] "
        "xmatrix=[1.0179 | 0.5017 1.0478 | 0.4236 0.3849 1.0348] cmatrix=[0 | 0 0 | 0 0 0]\n"
        "New Line.L1 phases=3 bus1=A bus2=B linecode=mtx length=1 units=mi\n"
        "New Load.LD bus1=B phases=3 kv=4.16 kW=500 kvar=200 model=1\n"
        "Set Voltagebases=[4.16]\nCalcVoltageBases\nSolve\n")
    importer = OpenDSSImportAdapter()
    net = importer.import_case(tmp_path / "m.dss").net
    line = net.line[net.line.name.str.lower() == "l1"].iloc[0]
    km = float(line.length_km)
    self_r, mutual_r = (0.3465 + 0.3375 + 0.3414) / 3, (0.1560 + 0.1580 + 0.1535) / 3
    self_x, mutual_x = (1.0179 + 1.0478 + 1.0348) / 3, (0.5017 + 0.4236 + 0.3849) / 3
    assert float(line.r_ohm_per_km) * km == pytest.approx(self_r - mutual_r, rel=1e-6)
    assert float(line.x_ohm_per_km) * km == pytest.approx(self_x - mutual_x, rel=1e-6)
    assert float(line.r0_ohm_per_km) * km == pytest.approx(self_r + 2 * mutual_r, rel=1e-6)
    assert float(line.x0_ohm_per_km) * km == pytest.approx(self_x + 2 * mutual_x, rel=1e-6)


def test_single_phase_wye_regulators_aggregate_to_the_line_to_line_rating():
    net = OpenDSSImportAdapter().import_case(OPENDSS_CASES / "IEEE13Nodeckt.dss").net
    regulator = net.trafo[net.trafo.name.str.lower() == "reg"].iloc[0] if (net.trafo.name.str.lower() == "reg").any() \
        else net.trafo[net.trafo.name.str.lower().str.startswith("reg")].iloc[0]
    assert float(regulator.vn_hv_kv) == pytest.approx(2.4 * 3 ** 0.5, rel=1e-9)
    assert float(regulator.vn_lv_kv) == pytest.approx(2.4 * 3 ** 0.5, rel=1e-9)
    bus650 = net.bus[net.bus.name.astype(str).str.lower() == "650"].iloc[0]
    assert float(bus650.vn_kv) == pytest.approx(4.16, rel=1e-3)


def test_sequence_defined_lines_import_exactly(tmp_path):
    """OpenDSS stores r1/x1/c1 lines as matrices; the import gives the given values back bit for bit."""
    (tmp_path / "s.dss").write_text(
        "Clear\nSet DefaultBaseFrequency=50\nNew Circuit.s basekv=0.4 pu=1 phases=3 bus1=A\n"
        "New Line.L1 phases=3 bus1=A bus2=B r1=0.642 x1=0.083 r0=2.568 x0=0.332 c1=210 c0=105 length=0.3 units=km\n"
        "New Load.LD bus1=B phases=3 kv=0.4 kW=20 kvar=5 model=1\nSet Voltagebases=[0.4]\nCalcVoltageBases\nSolve\n")
    lines = OpenDSSImportAdapter().import_case(tmp_path / "s.dss").net.line
    line = lines[lines.name.str.lower() == "l1"].iloc[0]
    assert (float(line.r_ohm_per_km), float(line.x_ohm_per_km)) == (0.642, 0.083)
    assert (float(line.r0_ohm_per_km), float(line.x0_ohm_per_km)) == (2.568, 0.332)
    assert (float(line.c_nf_per_km), float(line.c0_nf_per_km)) == (210.0, 105.0)


def test_significant_rounding():
    from powermodelconverter.importers.opendss import _significant

    assert _significant(0.6420000000000001) == 0.642
    assert _significant(-1.2345678901234e-7) == -1.23456789012e-7
    assert _significant(0.0) == 0.0


@pytest.mark.parametrize("z1, kv, finite", [(complex(0.0485, 0.194), 20.0, True), (complex(1e-8, 1e-8), 20.0, False),
                                            (0j, 20.0, False), (complex(0.0, 0.004), 20.0, False)])
def test_finite_source_threshold(z1, kv, finite):
    from powermodelconverter.importers.opendss import finite_source

    assert finite_source(z1, kv) is finite


def test_finite_vsource_is_imported_behind_its_impedance():
    """OpenDSS's default Vsource (2000 MVA) is an EMF behind Z1/Z0; an ideal external
    grid put the hub 8.7e-4 p.u. away from OpenDSS on a 1.65 MW feeder."""
    import numpy as np

    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    path = OPENDSS_CASES / "minimal_chain.dss"
    importer = OpenDSSImportAdapter()
    snapshot = importer.solve_source_case(path)
    case = importer.import_case(path)
    net = case.net
    source_line = net.line[net.line.name == "vsource_source"].iloc[0]
    assert str(net.bus.at[int(net.ext_grid.bus.iloc[0]), "name"]).endswith("__vsource")
    assert float(source_line.r_ohm_per_km) == pytest.approx(0.048507125, rel=1e-6)
    solved = PandapowerAdapter().run_power_flow(case)
    reference = {k.lower(): v for k, v in snapshot.node_voltages.items()}
    worst = 0.0
    for bus, row in solved.bus.iterrows():
        for phase, shift in ((1, 0.0), (2, -120.0), (3, 120.0)):
            key = f"{str(row['name']).lower()}.{phase}"
            if key in reference:
                v = solved.res_bus.vm_pu[bus] * np.exp(1j * np.radians(solved.res_bus.va_degree[bus] + shift))
                worst = max(worst, abs(reference[key] - v))
    assert worst < 1e-8
    slack = complex(solved.res_ext_grid.p_mw.sum(), solved.res_ext_grid.q_mvar.sum())
    assert abs(slack - complex(snapshot.slack_p_mw, snapshot.slack_q_mvar)) < 1e-6


def test_source_impedance_branches_are_not_network_branches():
    from powermodelconverter.checks.branch_flow import compare_branch_flows, network_flows
    from powermodelconverter.checks.state import BranchFlowSet, BranchTerminalFlow

    line = BranchTerminalFlow("line", "l1", ("a", "b"), "a", 1 + 0.5j)
    source = BranchTerminalFlow("line", "vsource_source", ("a__vsource", "a"), "a", -1 - 0.5j)
    hub = BranchFlowSet(flows=[line, source], frame="balanced", source="pandapower")
    tool = BranchFlowSet(flows=[BranchTerminalFlow("line", "l1", ("a", "b"), "a", 1 + 0.5j)], frame="balanced",
                         source="opendss")
    assert [f.name for f in network_flows(hub).flows] == ["l1"]
    result = compare_branch_flows(tool, hub)
    assert result.n_unmatched_candidate == 0 and result.dS_br == 0.0
