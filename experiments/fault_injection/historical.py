"""Historical converter defects as positive controls for the validation checks.

Each control reruns one validation route with the defective adapter: either
the historical source of the adapter module, loaded out of git and substituted
for today's, or (where the defect sits in a written file) the emitted file with
the fix reverted. The same route is then run with the current adapter. Case,
reference solver, comparison code and tolerances are the current ones; only the
conversion differs. Every check of the certificate is recorded for both
variants (dS, dV, dS_br, dY, dY_shunt, dY_zero_line), so the table shows which check detects
which defect.

Revisions:
- ``9b209ae``: last revision before the early adapter fixes (PowerModels per-unit
  normalisation, explicit PyPSA element mapping, OpenDSS voltage bases and
  vector groups);
- ``a2922b9``: last revision before the transformer, frequency, shunt-sign and
  tap-side fixes found with the branch-flow and admittance checks.

A control that cannot be run (missing input or tool) is recorded with its
reason, never dropped.

    python experiments/fault_injection/historical.py --out results/study/historical
"""

from __future__ import annotations

import argparse
import copy
import csv
import importlib.util
import json
import math
import re
import subprocess
import sys
import traceback
import types
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parents[2]
for path in (REPO_ROOT / "src", REPO_ROOT):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

EARLY_DEFECTS = "9b209ae"
PRE_FIX = "a2922b9"
CHECKS = ("dS", "dV", "dS_br", "dY", "dY_shunt", "dY_zero_line")
OPENDSS_CASES = REPO_ROOT / "validation_cases/native/opendss"
GIT = ["git", "-c", f"safe.directory={REPO_ROOT}"]


# --------------------------------------------------------------------------- helpers


def historical_module(path_in_repo: str, revision: str, alias: str) -> types.ModuleType:
    """Import a module exactly as it stood at ``revision`` (current packages for its imports)."""
    source = subprocess.run(GIT + ["show", f"{revision}:{path_in_repo}"], cwd=REPO_ROOT, capture_output=True,
                            text=True, check=True).stdout
    origin = f"git:{revision}:{path_in_repo}"
    spec = importlib.util.spec_from_loader(alias, loader=None)
    module = importlib.util.module_from_spec(spec)
    module.__file__ = origin
    sys.modules[alias] = module
    exec(compile(source, origin, "exec"), module.__dict__)  # noqa: S102 - our own repository history
    return module


def outcome_row(result: Any) -> dict[str, Any]:
    """Values and statuses of every check of a ValidationResult."""
    row: dict[str, Any] = {"existing_passed": bool(result.passed), "status": getattr(result, "status", None)}
    checks = (getattr(result, "checks", None) or {}).get("checks") or {}
    for name in CHECKS:
        outcome = checks.get(name) or {}
        row[f"{name}_value"] = outcome.get("value")
        row[f"{name}_status"] = outcome.get("status", "n/a")
        row[f"{name}_na_reason"] = outcome.get("na_reason")
    gate = (getattr(result, "checks", None) or {}).get("gate") or {}
    row["gate_passed"] = gate.get("passed")
    row["detected_by"] = "|".join(name for name in CHECKS if row[f"{name}_status"] == "fail")
    if row["status"] == "pending":
        row["detected_by"] = (row["detected_by"] + "|" if row["detected_by"] else "") + "route_pending"
    return row


@dataclass(slots=True)
class Control:
    control_id: str
    defect: str
    route: str
    case: str
    revision: str
    variants: dict[str, Callable[[Path], Any]]  # variant name -> run(workdir) -> ValidationResult
    notes: str = ""
    requires: tuple[str, ...] = ()


@dataclass(slots=True)
class ControlRow:
    control_id: str
    defect: str
    route: str
    case: str
    revision: str
    variant: str
    values: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    notes: str = ""

    def flat(self) -> dict[str, Any]:
        return {"control_id": self.control_id, "defect": self.defect, "route": self.route, "case": self.case,
                "revision": self.revision, "variant": self.variant, "error": self.error, "notes": self.notes,
                **self.values}


def run_control(control: Control, workdir: Path, available: Callable[[str], bool]) -> list[ControlRow]:
    rows = []
    missing = [tool for tool in control.requires if not available(tool)]
    for variant, run in control.variants.items():
        row = ControlRow(control.control_id, control.defect, control.route, control.case, control.revision, variant,
                         notes=control.notes)
        if missing:
            row.error = f"not run: {', '.join(missing)} not available"
        else:
            try:
                row.values = outcome_row(run(workdir / control.control_id / variant))
            except Exception as exc:  # noqa: BLE001 - a control that fails is recorded, not dropped
                frame = traceback.extract_tb(exc.__traceback__)[-1]
                row.error = f"{type(exc).__name__}: {exc} (at {Path(frame.filename).name}:{frame.lineno})"[:500]
                if is_divergence(exc):
                    # The converted model has no power-flow solution where the source
                    # has one: detected, by divergence (no residual to report).
                    row.values = {"existing_passed": False, "status": "diverged", "gate_passed": False,
                                  "detected_by": "divergence"}
        rows.append(row)
    return rows


def is_divergence(exc: BaseException) -> bool:
    """A power-flow non-convergence (as opposed to a harness or data error)."""
    text = f"{type(exc).__name__} {exc}".lower()
    return "notconverged" in text or "did not converge" in text or "not converge" in text


def tool_available(tool: str) -> bool:
    import shutil

    if tool == "julia":
        from powermodelconverter.runtime import resolve_julia_binary

        try:
            binary = resolve_julia_binary()
        except Exception:  # noqa: BLE001
            return False
        return bool(shutil.which(binary) or Path(binary).exists())
    if tool == "octave":
        import os

        return bool(os.environ.get("MATPOWER_HOME")) and shutil.which("octave-cli") is not None
    return True


def _workdir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path


# --------------------------------------------------------------------------- shared route runners


def _validator():
    from powermodelconverter.validation.engine import ValidationService

    return ValidationService(attach_diagnostics=False)


def _hub(case):
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    return PandapowerAdapter().run_power_flow(case)


def _pp_case(case_id: str, net) -> Any:
    from powermodelconverter.core.model import CanonicalCase

    return CanonicalCase.from_pandapower(case_id=case_id, source_format="pandapower", net=net)


def _against_opendss(case, dss_path: Path):
    """pandapower -> OpenDSS route: OpenDSS solves the written file (current solver)."""
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter

    reference = OpenDSSImportAdapter().solve_source_case(dss_path)
    validator = _validator()
    if case.is_unbalanced:
        return validator.validate_pandapower_unbalanced_against_opendss(case, reference)
    return validator.validate_pandapower_case_against_opendss(case, reference)


def _opendss_import_route(importer_cls, dss_path: Path):
    """OpenDSS -> pandapower route: import with ``importer_cls``, reference = current OpenDSS solve."""
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter

    case = importer_cls().import_case(dss_path)
    reference = OpenDSSImportAdapter().solve_source_case(dss_path)
    validator = _validator()
    if case.is_unbalanced:
        return validator.validate_opendss_unbalanced_roundtrip(case, reference)
    return validator.validate_opendss_roundtrip(case, reference)


def _pypsa_export_route(case, write: Callable[[Any, Path], Path], workdir: Path):
    path = write(case, _workdir(workdir) / f"{case.case_id}.nc")
    return _validator().validate_pypsa_export(case, pypsa_path=path)


# --------------------------------------------------------------------------- test networks


def charging_ring():
    """Four 110 kV cable sections with significant charging, no transformer."""
    import pandapower as pp

    net = pp.create_empty_network(sn_mva=100, f_hz=50.0)
    buses = [pp.create_bus(net, 110, name=f"R{i}") for i in range(4)]
    pp.create_ext_grid(net, buses[0])
    for i in range(4):
        pp.create_line_from_parameters(net, buses[i], buses[(i + 1) % 4], 12.0, 0.05, 0.12, 250.0, 1.0,
                                       name=f"C{i}")
    for i in (1, 2, 3):
        pp.create_load(net, buses[i], p_mw=25.0, q_mvar=6.0)
    return net


def transformer_feeder():
    """20/0.4 kV transformer with resistance and magnetising current, no line charging."""
    import pandapower as pp

    net = pp.create_empty_network(sn_mva=1.0, f_hz=50.0)
    hv = pp.create_bus(net, 20.0, name="HV")
    lv = pp.create_bus(net, 0.4, name="LV")
    far = pp.create_bus(net, 0.4, name="FAR")
    pp.create_ext_grid(net, hv)
    pp.create_transformer_from_parameters(net, hv, lv, sn_mva=0.63, vn_hv_kv=20.0, vn_lv_kv=0.4, vkr_percent=1.2,
                                          vk_percent=6.0, pfe_kw=1.4, i0_percent=0.6, name="T1")
    pp.create_line_from_parameters(net, lv, far, 0.3, 0.2, 0.08, 0.0, 0.4, name="L1")
    pp.create_load(net, far, p_mw=0.35, q_mvar=0.1)
    return net


# --------------------------------------------------------------------------- controls


def control_powermodels_per_unit() -> Control:
    """pandapower -> PowerModels: convert_pp_to_pm output written without per-unit normalisation."""
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    case_path = REPO_ROOT / "validation_cases/pglib/source/pglib_opf_case5_pjm.m"

    class Defective(PandapowerAdapter):
        def export_powermodels_json(self, case, destination):
            from pandapower.converter.pandamodels.to_pm import convert_pp_to_pm

            path = Path(destination)
            path.parent.mkdir(parents=True, exist_ok=True)
            convert_pp_to_pm(self.to_net(case), pm_file_path=str(path))
            return path

    def run(adapter_cls):
        def variant(workdir: Path):
            from powermodelconverter.importers.matpower import MatpowerImportAdapter
            from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot

            case = MatpowerImportAdapter().import_case(case_path)
            out = adapter_cls().export_powermodels_json(case, _workdir(workdir) / "case5.json")
            return _validator().validate_powermodels_export(
                case, powermodels_json=out, julia_binary=resolve_julia_binary(),
                julia_script=REPO_ROOT / "src/powermodelconverter/julia/run_powermodels_pf.jl",
                julia_depot=resolve_julia_depot())
        return variant

    return Control("H1", "per-unit mixing in the PowerModels export", "pandapower -> PowerModels.jl",
                   "pglib_opf_case5_pjm", EARLY_DEFECTS, {"defective": run(Defective), "fixed": run(PandapowerAdapter)},
                   requires=("julia",),
                   notes="Rescaling injections and branch terms by the same base leaves voltages unchanged.")


def control_pypsa_generic_import(case_id: str = "case14") -> Control:
    """pandapower -> PyPSA through pypsa's own import_from_pandapower_net (transformer impedances off)."""
    import pandapower.networks as pn

    from powermodelconverter.importers.pypsa import PypsaAdapter

    builders = {"case14": pn.case14, "case39": pn.case39}

    class Defective(PypsaAdapter):
        def export_netcdf(self, case, destination):
            import pypsa

            path = Path(destination)
            path.parent.mkdir(parents=True, exist_ok=True)
            network = pypsa.Network()
            network.import_from_pandapower_net(self._normalize_pandapower_names(self._pandapower.to_net(case)),
                                               extra_line_data=True)
            network.export_to_netcdf(str(path))
            return path

    def run(adapter_cls):
        def variant(workdir: Path):
            case = _pp_case(case_id, builders[case_id]())
            return _pypsa_export_route(case, adapter_cls().export_netcdf, workdir)
        return variant

    return Control(f"H2-{case_id}", "PyPSA transformer impedances (generic pandapower import)",
                   "pandapower -> PyPSA", case_id, EARLY_DEFECTS,
                   {"defective": run(Defective), "fixed": run(PypsaAdapter)},
                   notes="Transformer-carrying case with significant transformer flow.")


def control_opendss_voltage_base_vector_group() -> Control:
    """OpenDSS -> pandapower with the early importer (LV voltage bases inherited, vector-group shift dropped)."""
    deck = OPENDSS_CASES / "IEEE13Nodeckt.dss"

    def defective(workdir: Path):
        hist = historical_module("src/powermodelconverter/importers/opendss.py", EARLY_DEFECTS, "historical_opendss_early")
        return _opendss_import_route(hist.OpenDSSImportAdapter, deck)

    def fixed(workdir: Path):
        from powermodelconverter.importers.opendss import OpenDSSImportAdapter

        return _opendss_import_route(OpenDSSImportAdapter, deck)

    return Control("H3", "LV voltage base and vector-group shift (OpenDSS import)", "OpenDSS -> pandapower",
                   "IEEE13Nodeckt", EARLY_DEFECTS, {"defective": defective, "fixed": fixed})


def control_matpower_tap_side() -> Control:
    """MATPOWER -> pandapower: off-nominal ratio on the HV winding instead of MATPOWER's from bus."""

    def source() -> Path:
        from powermodelconverter.runtime import resolve_julia_depot

        matches = sorted(Path(resolve_julia_depot()).glob("packages/PowerModels/*/test/data/matpower/case24.m"))
        if not matches:
            raise FileNotFoundError("PowerModels test case24.m not found in the Julia depot")
        return matches[0]

    def run(import_fn):
        def variant(workdir: Path):
            from powermodelconverter.validation.matpower_native import validate_against_matpower

            path = source()
            case = import_fn(path)
            return validate_against_matpower(case, path, _hub(case))
        return variant

    def defective_import(path):
        hist = historical_module("src/powermodelconverter/importers/matpower.py", PRE_FIX, "historical_matpower")
        return hist.MatpowerImportAdapter().import_case(path)

    def fixed_import(path):
        from powermodelconverter.importers.matpower import MatpowerImportAdapter

        return MatpowerImportAdapter().import_case(path)

    return Control("H4", "RTS-24 tap placement (MATPOWER import)", "MATPOWER -> pandapower", "case24 (RTS-24)",
                   PRE_FIX, {"defective": run(defective_import), "fixed": run(fixed_import)}, requires=("octave",))


def control_opendss_xhl_import() -> Control:
    """OpenDSS -> pandapower: XHL read as vk_percent."""
    deck = OPENDSS_CASES / "minimal_radial.dss"

    def defective(workdir: Path):
        hist = historical_module("src/powermodelconverter/importers/opendss.py", PRE_FIX, "historical_opendss_prefix")
        return _opendss_import_route(hist.OpenDSSImportAdapter, deck)

    def fixed(workdir: Path):
        from powermodelconverter.importers.opendss import OpenDSSImportAdapter

        return _opendss_import_route(OpenDSSImportAdapter, deck)

    return Control("H5", "OpenDSS XHL read as vk (import)", "OpenDSS -> pandapower", "minimal_radial", PRE_FIX,
                   {"defective": defective, "fixed": fixed})


def _historical_opendss_exporter():
    return historical_module("src/powermodelconverter/exporters/opendss.py", PRE_FIX, "historical_opendss_export")


def control_opendss_export(control_id: str, defect: str, case_id: str, builder: Callable[[], Any]) -> Control:
    """pandapower -> OpenDSS with the pre-fix writer (XHL = vk, no base frequency, no magnetising branch)."""

    def defective(workdir: Path):
        case = _pp_case(case_id, builder())
        path = _historical_opendss_exporter().OpenDSSExportAdapter().export_case(case, _workdir(workdir) / f"{case_id}.dss")
        return _against_opendss(case, Path(path))

    def fixed(workdir: Path):
        from powermodelconverter.exporters.opendss import OpenDSSExportAdapter

        case = _pp_case(case_id, builder())
        path = OpenDSSExportAdapter().export_case(case, _workdir(workdir) / f"{case_id}.dss", from_hub=True)
        return _against_opendss(case, Path(path))

    return Control(control_id, defect, "pandapower -> OpenDSS", case_id, PRE_FIX,
                   {"defective": defective, "fixed": fixed})


def control_pypsa_shunt_sign() -> Control:
    """pandapower -> PyPSA: shunt and magnetising susceptance written with the wrong sign."""
    import pandapower.networks as pn

    def defective(workdir: Path):
        hist = historical_module("src/powermodelconverter/importers/pypsa.py", PRE_FIX, "historical_pypsa")
        case = _pp_case("case14", pn.case14())
        return _pypsa_export_route(case, hist.PypsaAdapter().export_netcdf, workdir)

    def fixed(workdir: Path):
        from powermodelconverter.importers.pypsa import PypsaAdapter

        case = _pp_case("case14", pn.case14())
        return _pypsa_export_route(case, PypsaAdapter().export_netcdf, workdir)

    return Control("H8", "PyPSA shunt and magnetising susceptance sign (export)", "pandapower -> PyPSA", "case14",
                   PRE_FIX, {"defective": defective, "fixed": fixed},
                   notes="The pre-fix reader inverts the shunt sign again, so a PyPSA round trip hides it.")


def control_dss_source_copy() -> Control:
    """Route design: an OpenDSS-origin case exported by copying the source file exercises no conversion.

    The pre-fix OpenDSS writer has defects in its conversion code (H6, H7). On an
    OpenDSS-origin case the route copied the source file instead, so no check can
    see them; forcing the same writer to convert from the hub exposes them.
    """
    deck = OPENDSS_CASES / "minimal_radial.dss"

    def imported():
        from powermodelconverter.importers.opendss import OpenDSSImportAdapter

        return OpenDSSImportAdapter().import_case(deck)

    def copied(workdir: Path):
        case = imported()
        path = _historical_opendss_exporter().OpenDSSExportAdapter().export_case(case, _workdir(workdir) / "copy.dss")
        return _against_opendss(case, Path(path))

    def converted_prefix(workdir: Path):
        case = imported()
        writer = _historical_opendss_exporter().OpenDSSExportAdapter()
        from powermodelconverter.core.pandapower_backend import PandapowerAdapter

        hub = PandapowerAdapter()
        net = hub.to_net(case)
        path = _workdir(workdir) / "converted.dss"
        path.write_text(writer._render_dss(case.case_id, net, hub.run_power_flow(case)))
        return _against_opendss(case, path)

    def converted_current(workdir: Path):
        from powermodelconverter.exporters.opendss import OpenDSSExportAdapter

        case = imported()
        path = OpenDSSExportAdapter().export_case(case, _workdir(workdir) / "converted.dss", from_hub=True)
        return _against_opendss(case, Path(path))

    return Control("H9", "source-file copy on OpenDSS-origin routes (validation design)",
                   "OpenDSS-origin case -> OpenDSS", "minimal_radial", PRE_FIX,
                   {"copied (pre-fix route)": copied, "converted with pre-fix writer": converted_prefix,
                    "converted with current writer": converted_current},
                   notes="The same mechanism applied to the PowerModelsDistribution writer.")


def _frozen_smallgrid():
    """CGMES SmallGrid with shunts and wards replaced by loads at their solved PQ (exporter subset)."""
    import pandapower as pp

    from powermodelconverter.core.pandapower_backend import PandapowerAdapter
    from powermodelconverter.importers.cgmes import CGMESImportAdapter

    case = CGMESImportAdapter().import_case(REPO_ROOT / "validation_cases/native/cgmes").copy_with(
        case_id="cgmes_smallgrid")
    net = copy.deepcopy(PandapowerAdapter().run_power_flow(case))
    for table, res in (("shunt", "res_shunt"), ("ward", "res_ward")):
        frame = getattr(net, table, None)
        if frame is None or not len(frame):
            continue
        for idx, row in frame.iterrows():
            live = bool(row.get("in_service", True))
            pp.create_load(net, int(row.bus), p_mw=float(getattr(net, res).at[idx, "p_mw"]) if live else 0.0,
                           q_mvar=float(getattr(net, res).at[idx, "q_mvar"]) if live else 0.0,
                           name=f"frozen_{table}_{idx}")
        frame.drop(frame.index, inplace=True)
    return _pp_case("cgmes_smallgrid_frozen", net)


_MACHINE_PQ = re.compile(r"(<cim:RotatingMachine\.[pq]>)(-?[0-9.eE+\-]+)(</cim:RotatingMachine\.[pq]>)")


def revert_machine_sign(name: str, text: str) -> str:
    """Flip RotatingMachine.p/q in the SSH profile (the historical sign convention)."""
    if "_SSH." not in name.upper():
        return text
    return _MACHINE_PQ.sub(lambda m: f"{m.group(1)}{-float(m.group(2)):.12g}{m.group(3)}", text)


def zero_magnetising(name: str, text: str) -> str:
    """Zero PowerTransformerEnd.g/b in the EQ profile (the historical exporter's omission)."""
    if "_EQ." not in name.upper():
        return text
    for tag in ("g", "b"):
        text = re.sub(rf"(<cim:PowerTransformerEnd\.{tag}>)(-?[0-9.eE+\-]+)(</cim:PowerTransformerEnd\.{tag}>)",
                      r"\g<1>0\g<3>", text)
    return text


def rewrite_package(source: Path, destination: Path, edit: Callable[[str, str], str]) -> tuple[Path, list[str]]:
    """Copy a CGMES zip, applying ``edit(name, text)`` to every XML member; return the changed members."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    changed: list[str] = []
    with zipfile.ZipFile(source) as zin, zipfile.ZipFile(destination, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            payload = zin.read(item.filename)
            if item.filename.lower().endswith(".xml"):
                edited = edit(item.filename, payload.decode("utf-8")).encode("utf-8")
                if edited != payload:
                    changed.append(item.filename)
                payload = edited
            zout.writestr(item, payload)
    return destination, changed


def control_cgmes(control_id: str, defect: str, edit: Callable[[str, str], str] | None) -> Control:
    """pandapower -> CGMES -> pandapower with one fix reverted in the written package."""

    def run(workdir: Path):
        from powermodelconverter.checks.routes import hub_state
        from powermodelconverter.exporters.cgmes import CGMESExportAdapter
        from powermodelconverter.importers.cgmes import CGMESImportAdapter

        projection = _frozen_smallgrid()
        package = CGMESExportAdapter().export_case(projection, _workdir(workdir) / "export.zip")
        if edit is not None:
            package, _ = rewrite_package(Path(package), workdir / "edited.zip", edit)
        reimported = CGMESImportAdapter().import_case(package)
        reference = _hub(projection)
        validator = _validator()
        slack_p, slack_q = validator._extract_balanced_slack(reference)
        voltages = reference_voltages(reference, reimported, validator)
        names = _positional_names(reference, reimported)
        return validator.validate_against_pandapower(
            reimported, reference_slack_p_mw=slack_p, reference_slack_q_mvar=slack_q, reference_voltages=voltages,
            reference_state=hub_state(reference), reference_bus_names=names)

    variants = {"defective": run} if edit is not None else {"control (current exporter)": run}
    return Control(control_id, defect, "pandapower -> CGMES -> pandapower", "SmallGrid (shunts/wards frozen)",
                   "emitted package edited", variants)


def reference_voltages(reference_net, reimported_case, validator) -> dict[str, complex]:
    """Reference bus voltages keyed by the re-imported bus keys (positional when the names differ)."""
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    reimported = PandapowerAdapter().to_net(reimported_case)
    rows = sorted(reference_net.res_bus.iterrows(), key=lambda item: int(item[0]))
    ref_keys = [validator._bus_key(reference_net, int(idx)) for idx, _ in rows]
    new_keys = [validator._bus_key(reimported, int(idx)) for idx in sorted(reimported.bus.index)]
    keys = ref_keys if set(ref_keys) & set(new_keys) or len(ref_keys) != len(new_keys) else new_keys
    return {key: complex(float(row.vm_pu) * math.cos(math.radians(float(row.va_degree))),
                         float(row.vm_pu) * math.sin(math.radians(float(row.va_degree))))
            for key, (_, row) in zip(keys, rows)}


def _positional_names(reference_net, reimported_case) -> dict[str, str]:
    from powermodelconverter.checks.extract_pandapower import bus_name
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    reimported = PandapowerAdapter().to_net(reimported_case)
    ref = [bus_name(reference_net, int(i)) for i in sorted(reference_net.bus.index)]
    new = [bus_name(reimported, int(i)) for i in sorted(reimported.bus.index)]
    if set(ref) & set(new) or len(ref) != len(new):
        return {}
    return dict(zip(ref, new))


def all_controls() -> list[Control]:
    return [
        control_powermodels_per_unit(),
        control_pypsa_generic_import("case14"),
        control_pypsa_generic_import("case39"),
        control_opendss_voltage_base_vector_group(),
        control_matpower_tap_side(),
        control_opendss_xhl_import(),
        control_opendss_export("H6", "OpenDSS XHL written as vk; magnetising branch dropped (export)",
                               "transformer_feeder", transformer_feeder),
        control_opendss_export("H7", "OpenDSS base frequency not written (export)", "charging_ring", charging_ring),
        control_pypsa_shunt_sign(),
        control_dss_source_copy(),
        control_cgmes("H10-control", "CGMES round trip, current exporter", None),
        control_cgmes("H10", "CGMES machine sign convention", revert_machine_sign),
        control_cgmes("H11", "CGMES transformer magnetising branch zeroed", zero_magnetising),
    ]


# --------------------------------------------------------------------------- output


def write_outputs(rows: list[ControlRow], out_dir: Path) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    flat = [row.flat() for row in rows]
    columns: list[str] = []
    for row in flat:
        for key in row:
            if key not in columns:
                columns.append(key)
    csv_path = out_dir / "historical_defects.csv"
    with csv_path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(flat)
    json_path = out_dir / "historical_defects.json"
    json_path.write_text(json.dumps({"revisions": {"early": EARLY_DEFECTS, "pre_fix": PRE_FIX}, "rows": flat},
                                    indent=2, default=str) + "\n")
    return csv_path, json_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "results/study/historical")
    parser.add_argument("--only", nargs="*", help="control ids to run (default: all)")
    args = parser.parse_args(argv)
    work = args.out / "work"
    rows: list[ControlRow] = []
    for control in all_controls():
        if args.only and control.control_id not in args.only:
            continue
        rows.extend(run_control(control, work, tool_available))
        for row in rows[-len(control.variants):]:
            print(json.dumps({"control": row.control_id, "variant": row.variant, "error": row.error,
                              "detected_by": row.values.get("detected_by")}), flush=True)
    write_outputs(rows, args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
