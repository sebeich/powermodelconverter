"""Provenance stamp for experiment output files.

Each certificate, CSV and Markdown output carries the PMC commit, whether the
working tree was dirty, the container image id and the tool versions the run
actually used, so that every result can be traced to the code and tools that made it.

The image is never pushed to a registry, so there is no registry digest. The
immutable identifier is the local image id (``sha256:...`` of the image config),
which the launcher passes in as ``PMC_IMAGE_ID``.
"""

from __future__ import annotations

import os
import re
import subprocess
from functools import lru_cache
from importlib import metadata
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
JULIA_PROJECTS = {
    "julia_pm": REPO_ROOT / "src" / "powermodelconverter" / "julia" / "Manifest.toml",
    "julia_pmd": REPO_ROOT / "src" / "powermodelconverter" / "julia_pmd" / "Manifest.toml",
}
PYTHON_PACKAGES = (
    "pandapower",
    "pypsa",
    "numpy",
    "scipy",
    "pandas",
    "opendssdirect.py",
    "dss-python",
    "matpowercaseframes",
    "highspy",
    "pyomo",
)
JULIA_PACKAGES = ("PowerModels", "PowerModelsDistribution", "JuMP", "Ipopt", "Ipopt_jll", "InfrastructureModels")


def _git(*args: str) -> str | None:
    try:
        out = subprocess.run(
            ["git", "-C", str(REPO_ROOT), *args],
            check=True,
            capture_output=True,
            text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return None
    return out.stdout.strip()


def git_state() -> dict[str, Any]:
    commit = _git("rev-parse", "HEAD")
    status = _git("status", "--porcelain", "--untracked-files=no")
    return {
        "commit": commit,
        "dirty": None if status is None else bool(status),
        "branch": _git("rev-parse", "--abbrev-ref", "HEAD"),
    }


def python_versions() -> dict[str, str | None]:
    versions: dict[str, str | None] = {}
    for name in PYTHON_PACKAGES:
        try:
            versions[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            versions[name] = None
    return versions


def julia_manifest_versions(manifest: Path) -> dict[str, Any]:
    if not manifest.exists():
        return {"manifest": str(manifest), "missing": True}
    text = manifest.read_text(encoding="utf-8")
    result: dict[str, Any] = {}
    match = re.search(r'^julia_version\s*=\s*"([^"]+)"', text, re.MULTILINE)
    result["julia_version"] = match.group(1) if match else None
    for name in JULIA_PACKAGES:
        block = re.search(
            rf'^\[\[deps\.{re.escape(name)}\]\]\n(?:(?!^\[\[).*\n)*?version\s*=\s*"([^"]+)"',
            text,
            re.MULTILINE,
        )
        if block:
            result[name] = block.group(1)
    return result


def opendss_engine_version() -> str | None:
    try:
        import opendssdirect as dss  # type: ignore[import-untyped]

        return str(dss.Basic.Version())
    except Exception:  # noqa: BLE001 - provenance must never break a run
        return None


@lru_cache(maxsize=1)
def provenance() -> dict[str, Any]:
    """Return the provenance block, computed once per process."""
    return {
        "pmc_git": git_state(),
        "image_id": os.environ.get("PMC_IMAGE_ID"),
        "image_tag": os.environ.get("PMC_IMAGE_TAG"),
        "python": python_versions(),
        "julia": {key: julia_manifest_versions(path) for key, path in JULIA_PROJECTS.items()},
        "opendss_engine": opendss_engine_version(),
        "matpower_home": os.environ.get("MATPOWER_HOME"),
    }


__all__ = ["provenance", "git_state", "python_versions", "julia_manifest_versions"]
