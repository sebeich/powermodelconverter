import math
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pandapower as pp

from powermodelconverter.checks import routes
from powermodelconverter.validation.cgmes_sv import SLACK_NA_REASON, parse_sv_profile, validate_against_sv_profile

RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
CIM = "http://iec.ch/TC57/2013/CIM-schema-cim16#"


def _sv_package(tmp_path: Path, voltages: dict[str, tuple[float, float]]) -> Path:
    body = "".join(
        f'<cim:SvVoltage rdf:ID="sv{i}"><cim:SvVoltage.v>{v}</cim:SvVoltage.v>'
        f'<cim:SvVoltage.angle>{a}</cim:SvVoltage.angle>'
        f'<cim:SvVoltage.TopologicalNode rdf:resource="#{node}"/></cim:SvVoltage>'
        for i, (node, (v, a)) in enumerate(voltages.items())
    )
    xml = f'<?xml version="1.0"?><rdf:RDF xmlns:rdf="{RDF}" xmlns:cim="{CIM}">{body}</rdf:RDF>'
    package = tmp_path / "sv.zip"
    with zipfile.ZipFile(package, "w") as archive:
        archive.writestr("SV.xml", xml)
    return package


def _solved_two_bus_net():
    net = pp.create_empty_network()
    a = pp.create_bus(net, vn_kv=110.0)
    b = pp.create_bus(net, vn_kv=110.0)
    pp.create_ext_grid(net, a, vm_pu=1.0)
    pp.create_line_from_parameters(net, a, b, length_km=10.0, r_ohm_per_km=0.1, x_ohm_per_km=0.4,
                                   c_nf_per_km=0.0, max_i_ka=1.0)
    pp.create_load(net, b, p_mw=10.0, q_mvar=2.0)
    net.bus["origin_id"] = ["node_a", "node_b"]
    pp.runpp(net)
    return net


def _sv_of(net) -> dict[str, tuple[float, float]]:
    return {str(net.bus.at[i, "origin_id"]): (float(net.res_bus.at[i, "vm_pu"]) * 110.0,
                                              float(net.res_bus.at[i, "va_degree"]))
            for i in net.bus.index}


def test_parse_sv_profile_reads_voltage_and_angle_per_node(tmp_path):
    records = parse_sv_profile(_sv_package(tmp_path, {"n1": (110.5, -1.5)}))
    assert records == {"n1": {"v_kv": 110.5, "angle_degree": -1.5}}


def test_sv_anchor_compares_voltages_and_gives_no_slack_value(tmp_path):
    net = _solved_two_bus_net()
    result = validate_against_sv_profile(SimpleNamespace(case_id="c"), _sv_package(tmp_path, _sv_of(net)), net)
    assert result.passed is True
    assert result.details["compared_buses"] == 2
    assert result.max_voltage_delta_pu < 1e-9
    assert result.slack_delta_mva is None
    assert result.details["slack_na_reason"] == SLACK_NA_REASON


def test_sv_anchor_certificate_reports_ds_as_not_applicable(tmp_path):
    net = _solved_two_bus_net()
    result = validate_against_sv_profile(SimpleNamespace(case_id="c"), _sv_package(tmp_path, _sv_of(net)), net)
    result = routes.attach(result, route_class="balanced", reference=routes.unavailable("cgmes_sv", "no Y-bus"),
                           candidate=routes.hub_state(net), hub_base_mva=float(net.sn_mva))
    ds = result.checks["checks"]["dS"]
    assert ds["status"] == "n/a" and ds["value"] is None and ds["na_reason"] == SLACK_NA_REASON
    assert result.checks["checks"]["dV"]["status"] == "pass"
    assert result.passed is True


def test_sv_anchor_fails_on_a_voltage_beyond_tolerance(tmp_path):
    net = _solved_two_bus_net()
    sv = _sv_of(net)
    v, a = sv["node_b"]
    sv["node_b"] = (v * 1.01, a)
    result = validate_against_sv_profile(SimpleNamespace(case_id="c"), _sv_package(tmp_path, sv), net)
    assert result.passed is False
    assert math.isclose(result.max_voltage_delta_pu, 0.01 * float(net.res_bus.at[1, "vm_pu"]), rel_tol=1e-6)
