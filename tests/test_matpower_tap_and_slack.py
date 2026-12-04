"""MATPOWER import: off-nominal ratio side and reference-bus generation.

Regression tests:
- MATPOWER applies TAP at the branch's *from* bus. A transformer whose from bus
  is the LV bus (RTS-24's 138 kV -> 230 kV branches) was converted with the
  ratio on the HV winding, which put 1/TAP^2 on the wrong diagonal of Y.
- The slack comparison summed the external grid and gen units at the
  reference bus but not sgen units, into which pandapower's converter turns
  further co-located units (RTS-24 bus 13: 1 of 3 units counted).
"""

from __future__ import annotations

import numpy as np
import pandapower as pp
import pytest

from powermodelconverter.checks.extract_pandapower import admittance_balanced
from powermodelconverter.core.pandapower_backend import PandapowerAdapter
from powermodelconverter.importers.matpower import MatpowerImportAdapter, matpower_tap_sides
from powermodelconverter.validation.matpower_native import _slack_generation

CASE = """function mpc = tapside
mpc.version = '2';
mpc.baseMVA = 100;
mpc.bus = [
	1	3	0	0	0	0	1	1	0	230	1	1.1	0.9;
	2	1	50	10	0	0	1	1	0	138	1	1.1	0.9;
	3	1	40	5	0	0	1	1	0	230	1	1.1	0.9;
];
mpc.gen = [
	1	0	0	300	-300	1	100	1	250	0;
];
mpc.branch = [
	2	1	0.002	0.08	0	400	400	400	1.03	0	1	-360	360;
	1	3	0.002	0.08	0	400	400	400	1.05	0	1	-360	360;
];
"""


def _branch_y(r, x, tap):
    y = 1 / complex(r, x)
    return {"ff": y / tap**2, "ft": -y / tap, "tt": y}


def test_tap_sides_follow_the_from_bus():
    ppc = {"bus": np.array([[1, 3, 0, 0, 0, 0, 1, 1, 0, 230, 1, 1.1, 0.9],
                            [2, 1, 0, 0, 0, 0, 1, 1, 0, 138, 1, 1.1, 0.9]], dtype=float),
           "branch": np.array([[2, 1, 0.002, 0.08, 0, 400, 400, 400, 1.03, 0, 1, -360, 360],
                               [1, 2, 0.002, 0.08, 0, 400, 400, 400, 1.05, 0, 1, -360, 360],
                               [1, 1, 0.002, 0.08, 0, 400, 400, 400, 0.0, 0, 1, -360, 360]], dtype=float)}
    assert matpower_tap_sides(ppc) == ["lv", "hv"]  # the third branch is a line


def test_lv_side_tap_gives_matpowers_admittance_matrix(tmp_path):
    path = tmp_path / "tapside.m"
    path.write_text(CASE)
    net = PandapowerAdapter().to_net(MatpowerImportAdapter().import_case(path))
    assert list(net.trafo.tap_side) == ["lv", "hv"]
    y = admittance_balanced(net, trafo_model="pi")
    index = {name: i for i, name in enumerate(y.nodes)}
    m = y.matrix.toarray()
    names = {bus: f"bus{bus - 1}" for bus in (1, 2, 3)}
    first = _branch_y(0.002, 0.08, 1.03)  # from bus 2 (138 kV) to bus 1 (230 kV)
    second = _branch_y(0.002, 0.08, 1.05)  # from bus 1 (230 kV) to bus 3 (230 kV)
    b1, b2, b3 = (index[names[b]] for b in (1, 2, 3))
    assert m[b2, b2] == pytest.approx(first["ff"], rel=1e-9)
    assert m[b2, b1] == pytest.approx(first["ft"], rel=1e-9)
    assert m[b1, b1] == pytest.approx(first["tt"] + second["ff"], rel=1e-9)
    assert m[b3, b3] == pytest.approx(second["tt"], rel=1e-9)


def test_slack_generation_counts_every_unit_at_the_reference_bus():
    net = pp.create_empty_network()
    a = pp.create_bus(net, 110)
    b = pp.create_bus(net, 110)
    pp.create_ext_grid(net, a)
    pp.create_sgen(net, a, p_mw=10.0, q_mvar=2.0)
    pp.create_sgen(net, b, p_mw=5.0)  # not at the reference bus
    pp.create_sgen(net, a, p_mw=7.0, in_service=False)
    pp.create_line_from_parameters(net, a, b, 1.0, 0.1, 0.3, 0.0, 1.0)
    pp.create_load(net, b, p_mw=30.0, q_mvar=5.0)
    pp.runpp(net)
    p, q = _slack_generation(net)
    assert p == pytest.approx(float(net.res_ext_grid.p_mw.sum()) + 10.0)
    assert q == pytest.approx(float(net.res_ext_grid.q_mvar.sum()) + 2.0)
