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
