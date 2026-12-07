"""experiments/fault_injection/native_reference.py: pairs, error rows, outputs and the runner entry."""

from __future__ import annotations

import csv
from types import SimpleNamespace

from experiments.fault_injection import native_reference as nr
from experiments.fault_injection import run


def _result(ds, dv, points=6, passed=True):
    return SimpleNamespace(slack_delta_mva=ds, max_voltage_delta_pu=dv, details={"compared_nodes": points},
                           passed=passed)


def test_compare_case_runs_every_pair_and_reports_failures(tmp_path):
    case = SimpleNamespace(case_id="feeder")
    calls = []

    def route(value):
        def run_pair(c, directory):
            calls.append(directory.name)
            if value is None:
                raise RuntimeError("PMD did not converge")
            return _result(*value)
        return run_pair

    routes = {"hub_vs_opendss": route((1e-4, 6e-4)), "hub_vs_pmd": route((1e-4, 6e-4)), "opendss_vs_pmd": route(None)}
    rows = nr.compare_case(case, tmp_path, routes=routes)
    assert calls == list(nr.PAIRS)
    assert [row["pair"] for row in rows] == list(nr.PAIRS)
    assert rows[0]["dV_pu"] == 6e-4 and rows[0]["compared_points"] == 6 and rows[0]["passed"] is True
    assert rows[2]["dV_pu"] is None and "PMD did not converge" in rows[2]["note"]


def test_write_outputs(tmp_path):
    rows = [{"case": "c", "pair": "opendss_vs_pmd", "dS_mva": 1e-9, "dV_pu": 2e-9, "compared_points": 6,
             "passed": True, "note": ""},
            {"case": "c", "pair": "hub_vs_pmd", "dS_mva": None, "dV_pu": None, "compared_points": None,
             "passed": None, "note": "failed"}]
    nr.write_outputs(rows, tmp_path)
    with (tmp_path / "native_reference.csv").open() as handle:
        assert [r["pair"] for r in csv.DictReader(handle)] == ["opendss_vs_pmd", "hub_vs_pmd"]
    text = (tmp_path / "native_reference.md").read_text()
    assert "| `c` | opendss_vs_pmd | 1e-09 | 2e-09 | 6 |  |" in text and "| - | - | - | failed |" in text


def test_runner_registers_the_experiment(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(nr, "main", lambda argv: calls.append(argv) or 0)
    assert "native-reference" in run.EXPERIMENTS
    assert run.main(["--experiment", "native-reference"], results_dir=tmp_path) == 0
    assert calls == [["--out", str(tmp_path / "native_reference")]]
    assert (tmp_path / "native_reference" / "provenance.json").exists()


def test_default_cases_are_the_pmc_built_unbalanced_sources():
    cases = nr.default_cases()
    ids = [case.case_id for case in cases]
    assert ids[-1] == "ieee_european_lv_asymmetric" and len(ids) == 4
    assert all(case.is_unbalanced for case in cases)
