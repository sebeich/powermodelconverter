"""Route-level fault injection (Mode R): the defect inside an adapter.

For an export route the real writer converts the *mutated* hub model while the
validation compares the target tool's solution with the *unmutated* hub model,
so the defect reaches the target tool exactly as an exporter bug would. For
the import route (OpenDSS -> pandapower 3-ph) the imported hub model is mutated
and compared with the untouched OpenDSS solution of the source, as an importer
bug would. The real two-sided validation, with the frozen tolerances, decides.

Every mutant is also evaluated at hub level (Mode H) on the same model at the
route's tolerance class, so the two decisions form a confusion matrix.

    python -m experiments.fault_injection.campaign.run_mode_r --out results/study/campaign_adapters
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import tempfile
import time
import traceback
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parents[3]
for path in (REPO_ROOT / "src", REPO_ROOT, REPO_ROOT / "scripts"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

from experiments.fault_injection.campaign import mutations  # noqa: E402

CLASSES = ("D01", "D02", "D03", "D05", "D07", "D08", "D10", "D12", "D12u", "D13", "D15", "D15u", "D16", "D21", "D22")
MAGNITUDES = (1.01, 1.1, 10.0)
ROUTES = {
    "pandapower->powermodels": ("balanced", ("case9", "case14_ieee", "case118")),
    "pandapower->matpower": ("balanced", ("case9", "case14_ieee", "case118")),
    "pandapower->pypsa": ("balanced", ("case9", "case14_ieee", "case118")),
    "pandapower->opendss": ("opendss_balanced", ("core_bal_ring_4bus", "core_bal_radial_3bus", "core_bal_star_3bus")),
    # pandapower 3-ph cannot solve the transformer vector groups of the core
    # unbalanced cases after an OpenDSS import; the native OpenDSS feeders are used.
    "opendss->pandapower_3ph": ("opendss_unbalanced", ("native:minimal_unbalanced_3ph", "native:minimal_unbalanced_branch")),
    "pandapower_3ph->powermodelsdistribution": ("unbalanced_pmd", ("core_unb_radial_loads", "core_unb_branch_loads")),
}


def _case(case_id: str):
    from experiments.fault_injection.campaign.cases import default_cases

    return next(c for c in default_cases() if c.case_id == case_id)


def _canonical(case_id: str, net: Any, unbalanced: bool):
    from powermodelconverter.core.model import CanonicalCase

    return CanonicalCase.from_pandapower(case_id=case_id, source_format="pandapower", net=net)


def select_mutants(net: Any, case_id: str, unbalanced: bool) -> list[tuple[mutations.DefectClass, mutations.Mutant]]:
    """Global-scope mutants of the Mode R classes at magnitudes {1.01, 1.1, 10} (or the class's labels)."""
    out = []
    for defect in mutations.applicable_classes(unbalanced):
        if defect.class_id not in CLASSES:
            continue
        try:
            candidates = defect.enumerate(net, case_id)
        except Exception:  # noqa: BLE001
            continue
        for mutant in candidates:
            if mutant.scope != "G" and defect.class_id not in ("D22",):
                continue
            if isinstance(mutant.magnitude, float) and mutant.magnitude not in MAGNITUDES:
                continue
            out.append((defect, mutant))
    return out


def _route_runner(route: str) -> Callable[[Any, Any, Path], Any]:
    """route -> run(reference_case, mutated_case, workdir) -> ValidationResult."""
    from powermodelconverter.validation.engine import ValidationService

    validator = ValidationService(attach_diagnostics=False)

    def powermodels(case, mutated, workdir):
        from powermodelconverter.core.pandapower_backend import PandapowerAdapter
        from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot

        path = PandapowerAdapter().export_powermodels_json(mutated, workdir / "m.json")
        return validator.validate_powermodels_export(
            case, powermodels_json=path, julia_binary=resolve_julia_binary(),
            julia_script=REPO_ROOT / "src/powermodelconverter/julia/run_powermodels_pf.jl",
            julia_depot=resolve_julia_depot())

    def matpower(case, mutated, workdir):
        from powermodelconverter.core.pandapower_backend import PandapowerAdapter
        from powermodelconverter.exporters.matpower import MatpowerExportAdapter
        from powermodelconverter.validation.matpower_native import validate_against_matpower

        path = MatpowerExportAdapter().export_case(mutated, workdir / "m.m")
        return validate_against_matpower(case, path, PandapowerAdapter().run_power_flow(case), hub_is_reference=True)

    def pypsa(case, mutated, workdir):
        from powermodelconverter.importers.pypsa import PypsaAdapter

        path = PypsaAdapter().export_netcdf(mutated, workdir / "m.nc")
        return validator.validate_pypsa_export(case, pypsa_path=path)

    def opendss_export(case, mutated, workdir):
        from powermodelconverter.exporters.opendss import OpenDSSExportAdapter
        from powermodelconverter.importers.opendss import OpenDSSImportAdapter

        path = OpenDSSExportAdapter().export_case(mutated, workdir / "m.dss", from_hub=True)
        return validator.validate_pandapower_case_against_opendss(case, OpenDSSImportAdapter().solve_source_case(path))

    def opendss_import(case, mutated, workdir):
        # `case` is the OpenDSS source file's pandapower import; the source solution is the reference.
        from powermodelconverter.importers.opendss import OpenDSSImportAdapter

        return validator.validate_opendss_unbalanced_roundtrip(
            mutated, OpenDSSImportAdapter().solve_source_case(case.source_path))

    def pmd(case, mutated, workdir):
        from powermodelconverter.checks import routes as checks_routes
        from powermodelconverter.core.pandapower_backend import PandapowerAdapter
        from powermodelconverter.exporters.powermodels_distribution import PowerModelsDistributionAdapter
        from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot

        path = PowerModelsDistributionAdapter().export_input(mutated, workdir / "m.dss", from_hub=True)
        reference = PandapowerAdapter().run_power_flow_3ph(case)
        slack = validator._extract_3ph_slack(reference)
        script = REPO_ROOT / "src/powermodelconverter/julia_pmd/run_powermodels_distribution_pf.jl"
        return validator.validate_powermodelsdistribution_export(
            case, pmd_input_path=path, julia_binary=resolve_julia_binary(), julia_script=script,
            julia_depot=resolve_julia_depot(), julia_project=script.parent,
            reference_slack_p_mw=sum(slack[k] for k in ("p_a_mw", "p_b_mw", "p_c_mw")),
            reference_slack_q_mvar=sum(slack[k] for k in ("q_a_mvar", "q_b_mvar", "q_c_mvar")),
            reference_node_voltages=validator._extract_3ph_node_voltages(reference),
            reference_state=checks_routes.hub_state(reference, frame="phase"))

    return {"pandapower->powermodels": powermodels, "pandapower->matpower": matpower, "pandapower->pypsa": pypsa,
            "pandapower->opendss": opendss_export, "opendss->pandapower_3ph": opendss_import,
            "pandapower_3ph->powermodelsdistribution": pmd}[route]


def _reference_case(route: str, case_id: str, workdir: Path):
    """The hub model a route starts from (for the import route: the import of an OpenDSS source file)."""
    if case_id.startswith("native:"):
        from powermodelconverter.importers.opendss import OpenDSSImportAdapter

        return OpenDSSImportAdapter().import_case(REPO_ROOT / "validation_cases/native/opendss" / f"{case_id[7:]}.dss")
    case = _case(case_id)
    net = case.build()
    canonical = _canonical(case_id, net, case.unbalanced)
    if route == "opendss->pandapower_3ph":
        from powermodelconverter.exporters.opendss import OpenDSSExportAdapter
        from powermodelconverter.importers.opendss import OpenDSSImportAdapter

        source = OpenDSSExportAdapter().export_case(canonical, workdir / f"{case_id}.source.dss", from_hub=True)
        canonical = OpenDSSImportAdapter().import_case(source)
    return canonical


def run_task(task: tuple[str, str]) -> list[dict[str, Any]]:
    """All Mode R mutants of one (route, case)."""
    from experiments.fault_injection.campaign.evaluate import detections
    from experiments.fault_injection.campaign.evaluate_mutant import build_reference, evaluate
    from experiments.fault_injection.campaign.run_campaign import mutant_id
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter
    from powermodelconverter.validation.tolerances import route_class_tolerances

    route, case_id = task
    route_class, _ = ROUTES[route]
    tolerances = route_class_tolerances(route_class)
    unbalanced = route_class in ("opendss_unbalanced", "unbalanced_pmd")
    rows: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="pmc_mode_r_") as tmp:
        root = Path(tmp)
        try:
            case = _reference_case(route, case_id, root)
            net = PandapowerAdapter().to_net(case)
            reference_h = build_reference(case_id, net, unbalanced)
            baseline = _route_runner(route)(case, case, _mk(root / "baseline"))
        except Exception as exc:  # noqa: BLE001
            return [{"route": route, "case": case_id, "status": "n/a",
                     "note": f"route setup failed: {type(exc).__name__}: {exc}"[:300]}]
        baseline_failed = not bool(((baseline.checks or {}).get("gate") or {}).get("passed", True))
        for defect, mutant in select_mutants(net, case_id, unbalanced):
            row = {"route": route, "route_class": route_class, "case": case_id, "defect_class": defect.class_id,
                   "scope": mutant.scope, "element_table": mutant.element_table, "magnitude": str(mutant.magnitude),
                   "mutant_id": mutant_id(case_id, mutant), "baseline_gate_failed": baseline_failed}
            started = time.monotonic()
            try:
                mutated_net = mutations.mutate(net, defect, mutant)
            except mutations.NotApplicable as exc:
                rows.append({**row, "status": "n/a", "note": str(exc)[:200]})
                continue
            h = evaluate(reference_h, mutated_net)
            row["equivalent"] = h["equivalent"]
            row["detected_H"] = detections({**{k: str(v) for k, v in h.items()}, "detected_by_divergence": h.get(
                "detected_by_divergence")}, tolerances)["C6"] if not h["equivalent"] else None
            try:
                mutated = _canonical(case_id, mutated_net, unbalanced)
                result = _route_runner(route)(case, mutated, _mk(root / row["mutant_id"]))
                gate = (result.checks or {}).get("gate") or {}
                row.update(status=result.status, existing_passed=result.passed, gate_passed=gate.get("passed"),
                           failed_checks="|".join(gate.get("failed_checks", [])))
                row["detected_R"] = bool(result.status == "pending" or not gate.get("passed", True))
                row["detected_R_existing"] = bool(result.status == "pending" or not result.passed)
            except Exception as exc:  # noqa: BLE001 - target tool refuses or does not converge: detected
                row.update(status="error", detected_R=True, detected_R_existing=True,
                           note=f"{type(exc).__name__}: {exc}"[:200])
            row["runtime_s"] = time.monotonic() - started
            rows.append(row)
    return rows


def _mk(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path


def confusion(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Per route: H vs R detection on effective mutants (all checks).

    Route/case pairs whose unmutated baseline already fails the gate are left
    out (an R "detection" there says nothing about the mutant); they are listed
    in mode_R_mutants.csv with baseline_gate_failed = True.
    """
    out = []
    by_route: dict[str, Counter] = {}
    for row in rows:
        if row.get("equivalent") is not False or row.get("detected_R") is None or row.get("detected_H") is None:
            continue
        if str(row.get("baseline_gate_failed")) == "True":
            continue
        counter = by_route.setdefault(row["route"], Counter())
        counter[(bool(row["detected_H"]), bool(row["detected_R"]))] += 1
    for route, c in sorted(by_route.items()):
        n = sum(c.values())
        agree = c[(True, True)] + c[(False, False)]
        out.append({"route": route, "n_effective": n, "H1_R1": c[(True, True)], "H1_R0": c[(True, False)],
                    "H0_R1": c[(False, True)], "H0_R0": c[(False, False)],
                    "agreement": agree / n if n else None, "disagreement": 1 - agree / n if n else None})
    return out


def _write(rows: list[dict[str, Any]], path: Path) -> None:
    columns: list[str] = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns or ["empty"])
        writer.writeheader()
        writer.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "results/study/campaign_adapters")
    parser.add_argument("--workers", type=int, default=int(os.environ.get("PMC_WORKERS", "16")))
    args = parser.parse_args(argv)
    tasks = [(route, case) for route, (_, cases) in ROUTES.items() for case in cases]
    started = time.monotonic()
    with ProcessPoolExecutor(max_workers=max(1, min(args.workers, len(tasks)))) as pool:
        results = list(pool.map(run_task, tasks))
    rows = sorted((row for batch in results for row in batch),
                  key=lambda r: (r.get("route", ""), r.get("case", ""), r.get("defect_class", ""), r.get("mutant_id", "")))
    _write(rows, args.out / "mode_R_mutants.csv")
    _write(confusion(rows), args.out / "mode_R_confusion.csv")
    (args.out / "run_summary.json").write_text(json.dumps({"tasks": len(tasks), "rows": len(rows),
                                                           "elapsed_s": time.monotonic() - started}, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
