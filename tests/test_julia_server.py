"""The persistent Julia worker returns the same payload as a fresh Julia process."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from powermodelconverter.core.exceptions import ValidationError
from powermodelconverter.validation import julia_server
from test_checks_tools import needs_julia

REPO_ROOT = Path(__file__).resolve().parents[1]
PM_SCRIPT = REPO_ROOT / "src/powermodelconverter/julia/run_powermodels_pf.jl"
PMD_SCRIPT = REPO_ROOT / "src/powermodelconverter/julia_pmd/run_powermodels_distribution_pf.jl"
OPENDSS = REPO_ROOT / "validation_cases/native/opendss/minimal_unbalanced_branch.dss"


def test_switch_reads_the_environment(monkeypatch):
    monkeypatch.delenv(julia_server.ENV_SWITCH, raising=False)
    assert not julia_server.enabled()
    monkeypatch.setenv(julia_server.ENV_SWITCH, "1")
    assert julia_server.enabled()


def _ring_json(tmp_path):
    from powermodelconverter.core.model import CanonicalCase
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter
    from test_checks_core import ring_4bus

    case = CanonicalCase.from_pandapower(case_id="ring", source_format="pandapower", net=ring_4bus())
    return PandapowerAdapter().export_powermodels_json(case, tmp_path / "ring.json")


@needs_julia
def test_server_payloads_equal_subprocess_payloads(tmp_path, monkeypatch):
    from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot
    from powermodelconverter.validation.runners import run_julia_pmd, run_julia_powermodels

    kwargs = dict(julia_binary=resolve_julia_binary(), julia_depot=resolve_julia_depot())
    path = _ring_json(tmp_path)
    monkeypatch.setenv(julia_server.ENV_SWITCH, "0")
    fresh_pm = run_julia_powermodels(path, julia_script=PM_SCRIPT, **kwargs)
    fresh_pmd = run_julia_pmd(OPENDSS, julia_script=PMD_SCRIPT, julia_project=PMD_SCRIPT.parent, **kwargs)
    monkeypatch.setenv(julia_server.ENV_SWITCH, "1")
    try:
        served_pm = [run_julia_powermodels(path, julia_script=PM_SCRIPT, **kwargs) for _ in range(2)]
        served_pmd = run_julia_pmd(OPENDSS, julia_script=PMD_SCRIPT, julia_project=PMD_SCRIPT.parent, **kwargs)
        assert served_pm[0] == fresh_pm and served_pm[1] == fresh_pm
        assert served_pmd == fresh_pmd
        server = julia_server.server_for(kwargs["julia_binary"], PM_SCRIPT.parent, Path(kwargs["julia_depot"]))
        assert server is julia_server.server_for(kwargs["julia_binary"], PM_SCRIPT.parent, Path(kwargs["julia_depot"]))
        with pytest.raises(ValidationError, match="PowerModels validation failed"):
            julia_server.call(PM_SCRIPT, [str(tmp_path / "missing.json")], julia_binary=kwargs["julia_binary"],
                              project=PM_SCRIPT.parent, depot=Path(kwargs["julia_depot"]), backend_name="PowerModels")
        # the server survives a failed request
        assert run_julia_powermodels(path, julia_script=PM_SCRIPT, **kwargs) == fresh_pm
    finally:
        julia_server.shutdown()


@needs_julia
def test_scripts_still_run_from_the_command_line(tmp_path):
    import subprocess

    from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot

    env = {**os.environ, "JULIA_DEPOT_PATH": str(resolve_julia_depot()), "JULIA_PROJECT": str(PM_SCRIPT.parent)}
    out = subprocess.run([resolve_julia_binary(), str(PM_SCRIPT), str(_ring_json(tmp_path))], env=env,
                         capture_output=True, text=True, check=True).stdout
    assert '"slack_p_mw"' in out.strip().splitlines()[-1]
