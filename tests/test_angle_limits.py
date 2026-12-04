"""Branch angle-difference limits through MATPOWER -> pandapower -> PowerModels / MATPOWER."""

from __future__ import annotations

import json
import math
from pathlib import Path

import pytest

from powermodelconverter.core import angle_limits
from powermodelconverter.core.pandapower_backend import PandapowerAdapter
from powermodelconverter.exporters.matpower import MatpowerExportAdapter
from powermodelconverter.importers.matpower import MatpowerImportAdapter

REPO_ROOT = Path(__file__).resolve().parents[1]
PGLIB14 = REPO_ROOT / "validation_cases/pglib/source/pglib_opf_case14_ieee.m"
PGLIB30 = REPO_ROOT / "validation_cases/pglib/source/pglib_opf_case30_ieee__api.m"
CASE9 = REPO_ROOT / "validation_cases/native/matpower/case9.m"


@pytest.mark.parametrize("pair, expected", [((-30.0, 30.0), True), ((0.0, 0.0), False), ((-360.0, 360.0), False),
                                            ((-360.0, 40.0), True), ((float("nan"), 30.0), False)])
def test_limited(pair, expected):
    assert angle_limits.limited(*pair) is expected


@pytest.mark.skipif(not PGLIB14.exists(), reason="PGLib case not in the checkout")
def test_pglib_limits_reach_powermodels_and_matpower(tmp_path):
    case = MatpowerImportAdapter().import_case(PGLIB14)
    limits = angle_limits.element_limits(case.net)
    assert len(limits) == 20 and set(limits.values()) == {(-30.0, 30.0)}
    path = PandapowerAdapter().export_powermodels_json(case, tmp_path / "c14.json")
    branches = json.loads(path.read_text())["branch"].values()
    assert {(round(math.degrees(b["angmin"]), 9), round(math.degrees(b["angmax"]), 9)) for b in branches} == \
        {(-30.0, 30.0)}
    back = MatpowerImportAdapter().import_case(MatpowerExportAdapter().export_case(case, tmp_path / "c14.m"))
    assert set(angle_limits.element_limits(back.net).values()) == {(-30.0, 30.0)}


def test_unlimited_branches_keep_the_default(tmp_path):
    case = MatpowerImportAdapter().import_case(CASE9)  # ANGMIN/ANGMAX = -360/360
    assert angle_limits.element_limits(case.net) == {}
    path = PandapowerAdapter().export_powermodels_json(case, tmp_path / "c9.json")
    angles = {(round(math.degrees(b["angmin"])), round(math.degrees(b["angmax"])))
              for b in json.loads(path.read_text())["branch"].values()}
    assert angles == {(-60, 60)}


def test_limits_survive_the_hub_json(tmp_path):
    from powermodelconverter.importers.pandapower_json import PandapowerImportAdapter

    if not PGLIB14.exists():
        pytest.skip("PGLib case not in the checkout")
    case = MatpowerImportAdapter().import_case(PGLIB14)
    reread = PandapowerImportAdapter().import_case(PandapowerAdapter().export_json(case, tmp_path / "h.json"))
    assert angle_limits.element_limits(reread.net) == angle_limits.element_limits(case.net)


def test_a_misplaced_limit_raises():
    import pandapower as pp

    net = pp.create_empty_network()
    a, b, c = (pp.create_bus(net, 110.0) for _ in range(3))
    pp.create_ext_grid(net, a)
    pp.create_line_from_parameters(net, a, b, 1.0, 0.1, 0.3, 10.0, 1.0)
    pp.create_line_from_parameters(net, b, c, 1.0, 0.1, 0.3, 10.0, 1.0)
    net.line[angle_limits.MIN_COLUMN] = [-30.0, float("nan")]
    net.line[angle_limits.MAX_COLUMN] = [30.0, float("nan")]
    from pandapower.converter.pandamodels.to_pm import convert_pp_to_pm

    data = convert_pp_to_pm(net)
    data["branch"]["1"]["f_bus"], data["branch"]["1"]["t_bus"] = 3, 2  # corrupt the target branch
    with pytest.raises(ValueError, match="cannot place the angle limits"):
        angle_limits.apply_to_powermodels(data, net)


@pytest.mark.skipif(not PGLIB30.exists(), reason="PGLib case not in the checkout")
def test_branches_imported_as_impedances_keep_their_limits(tmp_path):
    """case30: three equal-voltage branches with an off-nominal ratio become pandapower impedances."""
    case = MatpowerImportAdapter().import_case(PGLIB30)
    assert len(case.net.impedance) == 3
    assert len(angle_limits.element_limits(case.net)) == 41
    path = PandapowerAdapter().export_powermodels_json(case, tmp_path / "c30.json")
    branches = json.loads(path.read_text())["branch"].values()
    assert {round(math.degrees(b["angmax"]), 9) for b in branches} == {30.0}
    back = MatpowerImportAdapter().import_case(MatpowerExportAdapter().export_case(case, tmp_path / "c30.m"))
    assert len(angle_limits.element_limits(back.net)) == 41
