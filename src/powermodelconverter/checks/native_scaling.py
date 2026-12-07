"""Scale a source model in its own format, for the checks at several operating points.

The multi-operating-point check runs a whole route on a source whose loads and
non-slack generation are scaled by lambda. For a source that pmc builds itself
(a pandapower net or a canonical case) ``multi_op.scale_case`` does that. For a
source that is a file in another tool's format, the file itself is scaled here,
in that format, so both sides of the route read and solve the scaled model
natively, exactly as at lambda = 1:

- OpenDSS: ``kW``/``kvar`` of every ``New Load.`` and ``New Generator.`` line;
  any other power-conversion element (PVSystem, Storage, ...) is refused;
- MATPOWER: ``Pd``/``Qd`` of every bus and ``Pg`` of every generator not at a
  reference bus, by MATPOWER itself (``loadcase``/``savecase`` on Octave);
- PyPSA: ``p_set``/``q_set`` of every load and ``p_set`` of every generator
  that is not the slack, static and per snapshot.

Each function writes a new file and leaves the source untouched.
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path
from typing import Any

_DSS_SCALED = ("load", "generator")
_DSS_REFUSED = ("pvsystem", "storage", "storagecontroller", "indmach012", "upfc", "vccs", "windgen")
_DSS_NEW = re.compile(r"^\s*new\s+(?:object\s*=\s*)?([A-Za-z0-9_]+)\.", re.IGNORECASE)
_DSS_POWER = re.compile(r"(?<![A-Za-z0-9_])(kw|kvar)\s*=\s*([-+0-9.eE]+)", re.IGNORECASE)


def scale_dss_text(text: str, lam: float) -> str:
    """The DSS script with the kW/kvar of loads and generators multiplied by ``lam``.

    Continuation lines (``~``) of a scaled element are scaled too. Refuses
    elements whose output is not set by kW/kvar.
    """
    out: list[str] = []
    scaling = False
    for line in text.splitlines(keepends=True):
        stripped = line.lstrip()
        match = _DSS_NEW.match(line)
        if match:
            kind = match.group(1).lower()
            if kind in _DSS_REFUSED:
                raise ValueError(f"scaling a DSS {kind} is not supported")
            scaling = kind in _DSS_SCALED
        elif not stripped.startswith("~"):
            scaling = False
        if scaling:
            line = _DSS_POWER.sub(lambda m: f"{m.group(1)}={float(m.group(2)) * lam:.12g}", line)
        out.append(line)
    return "".join(out)


def scale_dss_file(source: str | Path, lam: float, destination: str | Path) -> Path:
    """Write the scaled copy of a self-contained DSS file (no ``Redirect``/``Compile`` of other files)."""
    source, destination = Path(source), Path(destination)
    text = source.read_text()
    if re.search(r"^\s*(redirect|compile)\b", text, re.IGNORECASE | re.MULTILINE):
        raise ValueError(f"{source.name} redirects to other files; scale those instead")
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(scale_dss_text(text, lam))
    return destination


_OCTAVE_SCALE = """
addpath(genpath(getenv('MATPOWER_HOME')));
define_constants;
mpc = loadcase('{source}');
lam = {lam:.17g};
ref = mpc.bus(mpc.bus(:, BUS_TYPE) == REF, BUS_I);
mpc.bus(:, [PD QD]) = lam * mpc.bus(:, [PD QD]);
free = ~ismember(mpc.gen(:, GEN_BUS), ref);
mpc.gen(free, PG) = lam * mpc.gen(free, PG);
savecase('{destination}', mpc);
disp('scaled');
"""


def scale_matpower_file(source: str | Path, lam: float, destination: str | Path, *,
                        octave_binary: str | None = None) -> Path:
    """Scale a MATPOWER case with MATPOWER itself and save it as a new case file."""
    import tempfile

    from powermodelconverter.validation.matpower_native import _sanitized_case_copy, detect_octave_binary

    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="pmc_scale_") as staging:
        prepared = _sanitized_case_copy(Path(source), Path(staging))
        script = _OCTAVE_SCALE.format(source=prepared, lam=float(lam), destination=destination)
        completed = subprocess.run(
            [octave_binary or detect_octave_binary(), "--no-gui", "--quiet", "--eval", script],
            capture_output=True, text=True, check=False,
            env={**os.environ, "MATPOWER_HOME": os.environ.get("MATPOWER_HOME", "/opt/matpower")},
        )
    if "scaled" not in completed.stdout or not destination.exists():
        raise RuntimeError(f"MATPOWER could not scale {Path(source).name}: "
                           f"{completed.stderr.strip() or completed.stdout.strip()}")
    return destination


def scale_pypsa_network(network: Any, lam: float) -> Any:
    """Scale loads and non-slack generator setpoints of a PyPSA network in place (static and per snapshot)."""
    for column in ("p_set", "q_set"):
        if column in network.loads.columns:
            network.loads[column] = network.loads[column] * lam
        series = getattr(network.loads_t, column, None)
        if series is not None and not series.empty:
            setattr(network.loads_t, column, series * lam)
    generators = network.generators
    if "control" in generators.columns:
        free = generators.index[generators["control"].astype(str).str.lower() != "slack"]
    else:
        free = generators.index
    for column in ("p_set", "q_set"):
        if column in generators.columns:
            generators.loc[free, column] = generators.loc[free, column] * lam
        series = getattr(network.generators_t, column, None)
        if series is not None and not series.empty:
            cols = [c for c in series.columns if c in set(free)]
            series.loc[:, cols] = series.loc[:, cols] * lam
    return network


def scale_pypsa_file(source: str | Path, lam: float, destination: str | Path) -> Path:
    import pypsa

    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    network = scale_pypsa_network(pypsa.Network(str(source)), lam)
    network.export_to_netcdf(str(destination))
    return destination


__all__ = ["scale_dss_file", "scale_dss_text", "scale_matpower_file", "scale_pypsa_file", "scale_pypsa_network"]
