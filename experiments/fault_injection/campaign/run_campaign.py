"""Run the hub-level fault-injection campaign.

    python -m experiments.fault_injection.campaign.run_campaign --out results/study/campaign [--workers 96]

One row per mutant, whatever its outcome (ok, build_error, solver_error, n/a),
in ``mutants.csv`` sorted by mutant id; per-case status in ``cases.csv``.
Detection is evaluated separately (evaluate.py) from the raw metrics.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
import time
import traceback
from concurrent.futures import ProcessPoolExecutor, as_completed
from functools import lru_cache
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
for path in (REPO_ROOT / "src", REPO_ROOT):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

from experiments.fault_injection.campaign import cases as case_module  # noqa: E402
from experiments.fault_injection.campaign import mutations  # noqa: E402

RUNTIME_COLUMNS = ("runtime_s",)
ROW_COLUMNS = [
    "mutant_id", "mode", "case", "model_type", "defect_class", "defect_name", "scope", "element_table",
    "element_name", "magnitude", "seed", "in_scope", "equivalent", "operationally_relevant", "ref_converged",
    "mut_converged", "detected_by_divergence", "dS", "dV", "n_voltage_points", "dS_br", "dS_br_rel", "dP_loss",
    "n_branch_points", "n_unmatched", "dY_rel", "dY_abs", "n_struct", "dY_diag_rel", "dY_offdiag_rel",
    "dY_shunt_rel", "dY_zero_rel", "dY_zero_line_rel", "dS_l025", "dV_l025", "dSbr_l025", "dS_l125", "dV_l125", "dSbr_l125",
    "lambda_l025", "lambda_l125", "diverged_l025", "diverged_l125", "reference_edit", "status", "note",
    "runtime_s",
]


def mutant_id(case_id: str, mutant: mutations.Mutant) -> str:
    key = json.dumps([case_id, mutant.defect_class, mutant.scope, mutant.element_table,
                      [str(e) for e in mutant.elements], str(mutant.magnitude)])
    return hashlib.sha256(key.encode()).hexdigest()[:16]


@lru_cache(maxsize=None)
def _case_lookup(extra: tuple[str, ...]) -> dict[str, case_module.CampaignCase]:
    cases = case_module.default_cases() + case_module.extra_cases([Path(p) for p in extra])
    return {case.case_id: case for case in cases}


@lru_cache(maxsize=8)
def _reference(case_id: str, extra: tuple[str, ...], edit_class: str | None):
    from experiments.fault_injection.campaign.evaluate_mutant import build_reference

    case = _case_lookup(extra)[case_id]
    net = case.build()
    if edit_class is not None:
        defect = next(c for c in mutations.defect_classes() if c.class_id == edit_class)
        net = defect.reference_edit(net)
    return build_reference(case_id, net, case.unbalanced)


def _base_row(case: case_module.CampaignCase, defect: mutations.DefectClass, mutant: mutations.Mutant | None):
    row = {column: None for column in ROW_COLUMNS}
    row.update(mode="H", case=case.case_id, model_type="unb" if case.unbalanced else "bal",
               defect_class=defect.class_id, defect_name=defect.name, in_scope=defect.in_scope)
    if mutant is not None:
        row.update(mutant_id=mutant_id(case.case_id, mutant), scope=mutant.scope,
                   element_table=mutant.element_table, element_name=mutant.element_name,
                   magnitude=json.dumps(mutant.magnitude) if isinstance(mutant.magnitude, (list, tuple))
                   else str(mutant.magnitude), seed=mutant.seed)
    return row


def run_task(case_id: str, class_id: str, extra: tuple[str, ...] = ()) -> list[dict[str, Any]]:
    """All mutants of one defect class on one case."""
    from experiments.fault_injection.campaign.evaluate_mutant import evaluate

    case = _case_lookup(extra)[case_id]
    defect = next(c for c in mutations.defect_classes() if c.class_id == class_id)
    rows: list[dict[str, Any]] = []
    edit = None
    try:
        reference = _reference(case_id, extra, None)
        mutants = defect.enumerate(reference.net, case_id)
        if not mutants and defect.reference_edit is not None:
            edit = class_id
            reference = _reference(case_id, extra, class_id)
            mutants = defect.enumerate(reference.net, case_id)
    except Exception as exc:  # noqa: BLE001
        row = _base_row(case, defect, None)
        row.update(status="n/a", note=f"enumeration failed: {type(exc).__name__}: {exc}"[:300])
        return [row]
    if not mutants:
        row = _base_row(case, defect, None)
        row.update(status="n/a", note="no eligible element in this case")
        return [row]
    for mutant in mutants:
        row = _base_row(case, defect, mutant)
        row["reference_edit"] = f"{class_id}: parallel pair created in the reference" if edit else None
        try:
            mutant_net = mutations.mutate(reference.net, defect, mutant)
        except mutations.NotApplicable as exc:
            row.update(status="n/a", note=str(exc)[:300])
            rows.append(row)
            continue
        except Exception as exc:  # noqa: BLE001
            row.update(status="build_error", note=f"{type(exc).__name__}: {exc}"[:300])
            rows.append(row)
            continue
        try:
            row.update(evaluate(reference, mutant_net))
            row["status"] = "ok" if row["mut_converged"] else "solver_error"
        except Exception as exc:  # noqa: BLE001
            frame = traceback.extract_tb(exc.__traceback__)[-1]
            row.update(status="build_error",
                       note=f"{type(exc).__name__}: {exc} (at {Path(frame.filename).name}:{frame.lineno})"[:300])
        rows.append(row)
    return rows


def case_status(extra: tuple[str, ...] = ()) -> list[dict[str, Any]]:
    out = []
    for case in _case_lookup(extra).values():
        started = time.monotonic()
        try:
            reference = _reference(case.case_id, extra, None)
            net = reference.net
            out.append({"case": case.case_id, "model_type": "unb" if case.unbalanced else "bal", "status": "ok",
                        "buses": len(net.bus), "lines": len(net.line), "trafos": len(net.trafo),
                        "why": case.why, "note": "", "runtime_s": time.monotonic() - started})
        except Exception as exc:  # noqa: BLE001
            out.append({"case": case.case_id, "model_type": "unb" if case.unbalanced else "bal", "status": "n/a",
                        "why": case.why, "note": f"{type(exc).__name__}: {exc}"[:300],
                        "runtime_s": time.monotonic() - started})
    return out


def write_csv(rows: list[dict[str, Any]], path: Path, columns: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "results/study/campaign")
    parser.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) - 8))
    parser.add_argument("--cases", nargs="*", help="case ids to run (default: all that build)")
    parser.add_argument("--classes", nargs="*", help="defect class ids to run (default: all)")
    parser.add_argument("--extra-case", nargs="*", default=[], type=Path, help="additional pandapower JSON cases")
    args = parser.parse_args(argv)
    extra = tuple(str(p) for p in args.extra_case)

    started = time.monotonic()
    statuses = case_status(extra)
    write_csv(statuses, args.out / "cases.csv",
              ["case", "model_type", "status", "buses", "lines", "trafos", "why", "note", "runtime_s"])
    runnable = [s for s in statuses if s["status"] == "ok" and (not args.cases or s["case"] in args.cases)]
    tasks = []
    for status in runnable:
        unbalanced = status["model_type"] == "unb"
        for defect in mutations.applicable_classes(unbalanced):
            if args.classes and defect.class_id not in args.classes:
                continue
            tasks.append((status["case"], defect.class_id))
    rows: list[dict[str, Any]] = []
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(run_task, case_id, class_id, extra): (case_id, class_id) for case_id, class_id in tasks}
        for done, future in enumerate(as_completed(futures), start=1):
            case_id, class_id = futures[future]
            try:
                rows.extend(future.result())
            except Exception as exc:  # noqa: BLE001 - a crashed task is a row, not a crash
                rows.append({"mode": "H", "case": case_id, "defect_class": class_id, "status": "build_error",
                             "note": f"task failed: {type(exc).__name__}: {exc}"[:300]})
            if done % 25 == 0 or done == len(tasks):
                print(f"{done}/{len(tasks)} tasks, {len(rows)} rows, {time.monotonic() - started:.0f} s", flush=True)
    rows.sort(key=lambda r: (str(r.get("case")), str(r.get("defect_class")), str(r.get("mutant_id"))))
    write_csv(rows, args.out / "mutants.csv", ROW_COLUMNS)
    (args.out / "run_summary.json").write_text(json.dumps(
        {"tasks": len(tasks), "rows": len(rows), "workers": args.workers,
         "elapsed_s": time.monotonic() - started, "cases": [s["case"] for s in runnable]}, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
