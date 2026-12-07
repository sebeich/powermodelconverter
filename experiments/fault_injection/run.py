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
    "native-reference": "native cross-reference of the unbalanced export routes (OpenDSS vs PMD without the hub)",
}


# The first freeze fixed the branch-flow and Y-bus tolerances; the second added
# the zero-sequence tolerance and the reported data-driven bounds without
# changing any earlier value. Both are fixed on the unmutated inventory.
FIRST_FREEZE_TAG = "tolerances-frozen"
FREEZE_TAG = "tolerances-frozen-2"
TOLERANCE_FILE = "src/powermodelconverter/validation/tolerances.py"


def freeze_problem(repo: Path = REPO_ROOT) -> str | None:
    """Why the campaign may not run yet, or None.

    Tolerances are fixed on the unmutated inventory and tagged before any
    mutation result exists; they may not change afterwards.
    """
    import subprocess

    git = ["git", "-c", f"safe.directory={repo}", "-C", str(repo)]
    tags = subprocess.run(git + ["tag", "--list", FREEZE_TAG], capture_output=True, text=True).stdout.split()
    if FREEZE_TAG not in tags:
        return f"git tag {FREEZE_TAG} does not exist: calibrate and freeze the tolerances first"
    if subprocess.run(git + ["merge-base", "--is-ancestor", FREEZE_TAG, "HEAD"]).returncode != 0:
        return f"HEAD does not contain {FREEZE_TAG}"
    first = subprocess.run(git + ["tag", "--list", FIRST_FREEZE_TAG], capture_output=True, text=True).stdout.split()
    if FIRST_FREEZE_TAG not in first or subprocess.run(
            git + ["merge-base", "--is-ancestor", FIRST_FREEZE_TAG, FREEZE_TAG]).returncode != 0:
        return f"{FREEZE_TAG} does not contain {FIRST_FREEZE_TAG}"
    changed = subprocess.run(git + ["diff", "--name-only", FREEZE_TAG, "--", TOLERANCE_FILE],
                             capture_output=True, text=True).stdout.strip()
    if changed:
        return f"{TOLERANCE_FILE} changed since {FREEZE_TAG}"
    return None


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

    from powermodelconverter.fetch_data import ensure

    ensure()  # third-party test networks that are not shipped (THIRD_PARTY_DATA.md)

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

    if args.experiment == "campaign":
        problem = freeze_problem()
        if problem:
            print(f"campaign refused: {problem}", file=sys.stderr)
            return 3
        from experiments.fault_injection.campaign.evaluate import main as evaluate
        from experiments.fault_injection.campaign.run_campaign import main as campaign

        out_dir = results_dir / "campaign"
        status = campaign(["--out", str(out_dir), *rest])
        if status == 0:
            status = evaluate(["--mutants", str(out_dir / "mutants.csv"), "--out", str(out_dir)])
        _stamp(out_dir, "campaign", {"arguments": rest})
        return status

    if args.experiment == "sweep":
        from experiments.fault_injection.sweep import main as sweep

        out_dir = results_dir / "sweep"
        status = sweep(["--inventory", str(results_dir / "calibration_current" / "inventory_residuals.csv"),
                        "--mutants", str(results_dir / "campaign" / "mutants.csv"), "--out", str(out_dir), *rest])
        _stamp(out_dir, "sweep", {"arguments": rest})
        return status

    if args.experiment == "tolerance-study":
        from experiments.fault_injection.tolerance_study import main as study

        out_dir = results_dir / "tolerance_study"
        status = study(["--out", str(out_dir), *rest])
        _stamp(out_dir, "tolerance-study", {"arguments": rest})
        return status

    if args.experiment == "campaign-adapters":
        problem = freeze_problem()
        if problem:
            print(f"campaign refused: {problem}", file=sys.stderr)
            return 3
        from experiments.fault_injection.campaign.run_mode_r import main as mode_r

        out_dir = results_dir / "campaign_adapters"
        status = mode_r(["--out", str(out_dir), *rest])
        _stamp(out_dir, "campaign-adapters", {"arguments": rest})
        return status

    if args.experiment == "attributes":
        from experiments.fault_injection.roundtrip import main as roundtrip

        out_dir = results_dir / "attributes"
        status = roundtrip(["--out", str(out_dir), *rest])
        _stamp(out_dir, "attributes", {"arguments": rest})
        return status

    if args.experiment == "counts":
        from experiments.fault_injection.counts import main as counts

        out_dir = results_dir / "counts"
        status = counts(["--out", str(out_dir), *rest])
        _stamp(out_dir, "counts", {"arguments": rest})
        return status

    if args.experiment == "native-reference":
        from experiments.fault_injection.native_reference import main as native_reference

        out_dir = results_dir / "native_reference"
        status = native_reference(["--out", str(out_dir), *rest])
        _stamp(out_dir, "native-reference", {"arguments": rest})
        return status

    print(f"experiment {args.experiment} ({EXPERIMENTS[args.experiment]}) is not implemented yet", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
