"""Single entry point for the experiments on the validation checks.

    docker compose run --rm experiments --experiment calibrate
    scripts/run_experiment.sh --experiment inventory

Every experiment writes to ``results/study/<experiment>/`` and stamps its
outputs with ``powermodelconverter.provenance.provenance()``. Experiments that
are not implemented yet exit with a non-zero status instead of producing
partial output. Arguments after the known options are passed on to the
experiment's own command line.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
for path in (REPO_ROOT / "src", REPO_ROOT):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

from powermodelconverter.provenance import provenance  # noqa: E402

RESULTS_DIR = REPO_ROOT / "results" / "study"
GLOBAL_SEED = 20261130

EXPERIMENTS = {
    "env": "write the provenance block (versions, commit, image id) to results/study/env.json",
    "inventory": "validation inventory with the branch-flow, Y-bus and several-operating-point checks",
    "calibrate": "tolerance calibration on the validation inventory (proposal; never edits tolerances.py)",
    "historical": "historical converter defects as positive controls",
    "campaign": "fault-injection campaign on the hub model",
    "campaign-adapters": "fault-injection campaign inside the exporters and importers",
    "sweep": "tolerance sensitivity sweep",
    "tolerance-study": "OpenDSS / PowerModelsDistribution tolerance investigation",
    "attributes": "attribute round-trip matrix",
    "counts": "inventory counts",
}


def _stamp(out_dir: Path, experiment: str, extra: dict[str, Any]) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "provenance.json"
    path.write_text(json.dumps({"global_seed": GLOBAL_SEED, "experiment": experiment, **extra, **provenance()},
                               indent=2, sort_keys=True) + "\n")
    return path


def write_env(results_dir: Path = RESULTS_DIR) -> Path:
    results_dir.mkdir(parents=True, exist_ok=True)
    path = results_dir / "env.json"
    path.write_text(json.dumps({"global_seed": GLOBAL_SEED, **provenance()}, indent=2, sort_keys=True) + "\n")
    return path


def main(argv: list[str] | None = None, *, results_dir: Path = RESULTS_DIR) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--experiment", required=True, choices=sorted(EXPERIMENTS), help="experiment to run")
    args, rest = parser.parse_known_args(argv)

    if args.experiment == "env":
        print(write_env(results_dir))
        return 0

    if args.experiment == "inventory":
        from experiments.fault_injection.inventory import run_inventory

        out_dir = results_dir / "inventory"
        summary = run_inventory(out_dir, multi_op=True)
        _stamp(out_dir, "inventory", summary)
        print(json.dumps(summary, indent=2))
        return 0

    if args.experiment == "calibrate":
        from experiments.fault_injection.calibrate import main as calibrate

        out_dir = results_dir / "calibration"
        status = calibrate(["--out", str(out_dir), *rest])
        _stamp(out_dir, "calibrate", {"arguments": rest})
        return status

    if args.experiment == "historical":
        from experiments.fault_injection.historical import main as historical

        out_dir = results_dir / "historical"
        status = historical(["--out", str(out_dir), *rest])
        _stamp(out_dir, "historical", {"arguments": rest})
        return status

    print(f"experiment {args.experiment} ({EXPERIMENTS[args.experiment]}) is not implemented yet", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
