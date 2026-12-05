"""The PowerModels OPF runner solves on a well-scaled per-unit base without changing the problem."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from test_checks_tools import needs_julia

REPO_ROOT = Path(__file__).resolve().parents[1]
OPF_SCRIPT = REPO_ROOT / "src/powermodelconverter/julia/run_powermodels_opf.jl"
CASE14 = REPO_ROOT / "validation_cases/pglib/source/pglib_opf_case14_ieee.m"


def _julia(code: str) -> str:
    from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot

    env = {**os.environ, "JULIA_DEPOT_PATH": str(resolve_julia_depot()), "JULIA_PROJECT": str(OPF_SCRIPT.parent)}
    out = subprocess.run([resolve_julia_binary(), "-e", code], env=env, capture_output=True, text=True, check=True)
    return out.stdout.strip().splitlines()[-1]


def _run_opf(*args: str) -> dict:
    from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot

    env = {**os.environ, "JULIA_DEPOT_PATH": str(resolve_julia_depot()), "JULIA_PROJECT": str(OPF_SCRIPT.parent)}
    out = subprocess.run([resolve_julia_binary(), str(OPF_SCRIPT), *args], env=env,
                         capture_output=True, text=True, check=True).stdout
    return json.loads([line for line in out.splitlines() if line.startswith("{")][-1])


def test_usage_names_the_base_option():
    text = OPF_SCRIPT.read_text()
    assert "--base-mva" in text and "SOLVE_BASE_MVA = 100.0" in text


@needs_julia
@pytest.mark.parametrize("new_base", [1.0, 1000.0])
def test_rebase_leaves_the_power_flow_unchanged(new_base):
    # Same case on two bases: the AC power flow must give the same voltages, and
    # the same voltages must give the same branch flows and nodal balance in MW.
    code = f"""
    using JSON3, PowerModels
    PowerModels.silence()
    include({json.dumps(str(OPF_SCRIPT))})
    a = PowerModels.parse_file({json.dumps(str(CASE14))})
    b = rebase!(deepcopy(a), {new_base})
    ra = PowerModels.compute_ac_pf(a); rb = PowerModels.compute_ac_pf(b)
    dv = maximum(max(abs(ra["solution"]["bus"][k]["vm"] - rb["solution"]["bus"][k]["vm"]),
                     abs(ra["solution"]["bus"][k]["va"] - rb["solution"]["bus"][k]["va"])) for k in keys(a["bus"]))
    for (k, s) in ra["solution"]["bus"], d in (a, b)
        d["bus"][k]["vm"] = s["vm"]; d["bus"][k]["va"] = s["va"]
    end
    fa = PowerModels.calc_branch_flow_ac(a); fb = PowerModels.calc_branch_flow_ac(b)
    df = maximum(max(abs(fa["branch"][k]["pf"] * a["baseMVA"] - fb["branch"][k]["pf"] * b["baseMVA"]),
                     abs(fa["branch"][k]["qt"] * a["baseMVA"] - fb["branch"][k]["qt"] * b["baseMVA"])) for k in keys(a["branch"]))
    charging = sum(abs(br["b_fr"]) for br in values(a["branch"]))
    print(JSON3.write(Dict("dv" => dv, "df_mw" => df, "base" => b["baseMVA"], "charging" => charging)))
    """
    result = json.loads(_julia(code))
    assert result["base"] == new_base
    assert result["charging"] > 0  # the case exercises the branch shunt scaling
    assert result["dv"] < 1e-9
    assert result["df_mw"] < 1e-8


@needs_julia
@pytest.mark.parametrize("problem", ["dc_opf", "ac_opf"])
def test_opf_result_does_not_depend_on_the_solve_base(problem):
    kept = _run_opf(str(CASE14), problem, "--base-mva", "keep")
    low = _run_opf(str(CASE14), problem, "--base-mva", "1")
    default = _run_opf(str(CASE14), problem)
    assert kept["solve_base_mva"] == 100.0 and low["solve_base_mva"] == 1.0 and default["solve_base_mva"] == 100.0
    for result in (low, default):
        assert result["solved"]
        assert result["objective"] == pytest.approx(kept["objective"], rel=1e-6)
        assert result["total_pg_mw"] == pytest.approx(kept["total_pg_mw"], rel=1e-6)
        assert result["load_mw"] == pytest.approx(kept["load_mw"], rel=1e-12)


@needs_julia
def test_loss_slack_is_found_on_any_base(tmp_path):
    # The loss slack is named by its capacity in MW, which must survive the rebase.
    code = f"""
    using JSON3, PowerModels
    PowerModels.silence()
    d = PowerModels.parse_file({json.dumps(str(CASE14))})
    g = deepcopy(d["gen"]["1"]); g["index"] = 99; g["pmax"] = 500.0; g["pmin"] = 0.0
    d["gen"]["99"] = g
    PowerModels.export_file({json.dumps(str(tmp_path / "slack.json"))}, d)
    print("ok")
    """
    assert _julia(code) == "ok"
    result = _run_opf(str(tmp_path / "slack.json"), "ac_opf", "--loss-slack-capacity", "50000", "--base-mva", "1")
    assert "loss_slack_mw" in result
