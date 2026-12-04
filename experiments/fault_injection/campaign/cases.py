"""Test cases for the campaign: hub models after a validated import.

Every case is built from data in this repository, from pandapower's bundled
networks or from the Julia depot of the pinned image. Further cases can be
added with ``extra_cases`` as pandapower JSON files; a case that cannot be
built is reported with the reason.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parents[3]


@dataclass(slots=True)
class CampaignCase:
    case_id: str
    unbalanced: bool
    build: Callable[[], Any]  # -> pandapower net (unsolved)
    why: str
    max_single: int | None = None  # override of the single-element sample size


def _core(builder_name: str):
    def build():
        import sys

        scripts = str(REPO_ROOT / "scripts")
        if scripts not in sys.path:
            sys.path.insert(0, scripts)
        import generate_validation_report as report

        return copy.deepcopy(getattr(report, builder_name)())
    return build


def _matpower(path: Path):
    def build():
        from powermodelconverter.core.pandapower_backend import PandapowerAdapter
        from powermodelconverter.importers.matpower import MatpowerImportAdapter

        return PandapowerAdapter().to_net(MatpowerImportAdapter().import_case(path))
    return build


def _julia_matpower(name: str):
    def build():
        from powermodelconverter.runtime import resolve_julia_depot

        matches = sorted(Path(resolve_julia_depot()).glob(f"packages/PowerModels/*/test/data/matpower/{name}.m"))
        if not matches:
            raise FileNotFoundError(f"{name}.m not in the Julia depot")
        return _matpower(matches[0])()
    return build


def _pandapower(factory: str):
    def build():
        import pandapower.networks as pn

        return getattr(pn, factory)()
    return build


def _smallgrid():
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter
    from powermodelconverter.importers.cgmes import CGMESImportAdapter

    return PandapowerAdapter().to_net(CGMESImportAdapter().import_case(REPO_ROOT / "validation_cases/native/cgmes"))


def _ieee13_fixed_taps():
    """IEEE 13 node feeder through the OpenDSS importer, regulator control removed (taps fixed)."""
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter

    return PandapowerAdapter().to_net(OpenDSSImportAdapter().import_case(
        REPO_ROOT / "validation_cases/native/opendss/IEEE13Nodeckt.dss"))


def _unbalanced_core(index: int):
    def build():
        import sys

        scripts = str(REPO_ROOT / "scripts")
        if scripts not in sys.path:
            sys.path.insert(0, scripts)
        import generate_validation_report as report
        from powermodelconverter.core.pandapower_backend import PandapowerAdapter

        return PandapowerAdapter().to_net(report.build_unbalanced_core_cases()[index])
    return build


def default_cases() -> list[CampaignCase]:
    pglib = REPO_ROOT / "validation_cases/pglib/source"
    return [
        CampaignCase("core_bal_star_3bus", False, _core("_build_balanced_case_star_3bus"), "common subset"),
        CampaignCase("core_bal_radial_3bus", False, _core("_build_balanced_case_radial_3bus"), "common subset"),
        CampaignCase("core_bal_ring_4bus", False, _core("_build_balanced_case_ring_4bus"), "common subset"),
        CampaignCase("case9", False, _matpower(REPO_ROOT / "validation_cases/native/matpower/case9.m"),
                     "small meshed network with generators"),
        CampaignCase("case14_ieee", False, _matpower(pglib / "pglib_opf_case14_ieee.m"),
                     "transformers with taps, shunt"),
        CampaignCase("case30_ieee", False, _matpower(pglib / "pglib_opf_case30_ieee__api.m"), "30-bus network"),
        CampaignCase("case118", False, _pandapower("case118"), "parallel branches, many transformers"),
        CampaignCase("case24_ieee_rts", False, _julia_matpower("case24"),
                     "tap side, several machines per bus, parallel lines"),
        CampaignCase("example_multivoltage", False, _pandapower("example_multivoltage"),
                     "3W transformer, switches, shunts, xward, impedance"),
        CampaignCase("cgmes_smallgrid", False, _smallgrid, "3W/2W transformers, equivalents"),
        CampaignCase("core_unb_radial_loads", True, _unbalanced_core(0), "common subset (unbalanced)"),
        CampaignCase("core_unb_branch_loads", True, _unbalanced_core(1), "common subset (unbalanced)"),
        CampaignCase("ieee13_fixed_taps", True, _ieee13_fixed_taps,
                     "Dyn/Yy transformers, untransposed lines, single-phase laterals"),
    ]


def extra_cases(paths: list[Path]) -> list[CampaignCase]:
    """Additional pandapower JSON cases (e.g. large models kept outside the repository)."""
    out = []
    for path in paths:
        def build(path=path):
            import pandapower as pp

            return pp.from_json(str(path))
        unbalanced = path.stem.endswith("_3ph")
        out.append(CampaignCase(path.stem, unbalanced, build, f"extra case {path.name}", max_single=200))
    return out


__all__ = ["CampaignCase", "default_cases", "extra_cases"]
