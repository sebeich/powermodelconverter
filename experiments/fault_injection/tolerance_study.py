"""Investigation of the OpenDSS and PowerModelsDistribution tolerances (report only).

Changes no tolerance. Writes ``tolerance_study.md`` and CSV tables:

1. ``opendss_balanced_slack.csv``: for every balanced route into OpenDSS, the
   slack residual dS before (an earlier report) and after (the current report)
   the converter fixes, with network size, total load and losses, and the
   ratio to the OpenDSS balanced slack bound.
2. ``unbalanced_voltage.csv``: the largest dV per case on the routes judged
   against the OpenDSS-unbalanced and PMD voltage bounds.
3. ``pmd_formulation_spread.csv``: for the unbalanced common-subset cases, the
   spread of node voltages between PowerModelsDistribution's ACP, ACR and IVR
   formulations, and between OpenDSS and pandapower runpp_3ph, on the same
   hub model.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
import tempfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
for path in (REPO_ROOT / "src", REPO_ROOT / "scripts", REPO_ROOT):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

FORMULATIONS = ("ACPU", "ACRU", "IVRU")


def _records(report: dict[str, Any]) -> dict[tuple, dict[str, Any]]:
    return {(r["case_id"], r["source_tool"], r["export_tool"], r["model_type"]): r for r in report["records"]}


def _core_net(case_id: str):
    """The pandapower model of a core case, by its id prefix."""
    import generate_validation_report as report

    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    base = case_id.split(".")[0]
    for builder in (report.build_balanced_core_cases, report.build_unbalanced_core_cases):
        for case in builder():
            if case.case_id == base:
                return PandapowerAdapter().to_net(case)
    return None


def network_figures(case_id: str) -> dict[str, Any]:
    import pandapower as pp

    net = _core_net(case_id)
    if net is None:
        return {}
    pp.runpp(net)
    return {"buses": len(net.bus), "load_mw": float(net.load.p_mw.sum()),
            "losses_mw": float(net.res_line.pl_mw.sum() + (net.res_trafo.pl_mw.sum() if len(net.trafo) else 0.0)),
            "slack_mw": float(net.res_ext_grid.p_mw.sum())}


def opendss_balanced_slack(before: dict[str, Any], after: dict[str, Any], bound: float) -> list[dict[str, Any]]:
    old, new = _records(before), _records(after)
    rows = []
    for key, record in sorted(new.items()):
        if record["export_tool"] != "opendss" or "unbalanced" in record["model_type"]:
            continue
        row = {"case_id": key[0], "source_tool": key[1], "dS_before": (old.get(key) or {}).get("slack_delta_mva"),
               "dS_after": record["slack_delta_mva"], "bound": bound}
        row["ratio_before"] = row["dS_before"] / bound if row["dS_before"] is not None else None
        row["ratio_after"] = row["dS_after"] / bound if row["dS_after"] is not None else None
        row.update(network_figures(key[0]))
        rows.append(row)
    return rows


def unbalanced_voltage(after: dict[str, Any], bounds: dict[str, float]) -> list[dict[str, Any]]:
    rows = []
    for record in after["records"]:
        route_class = (record.get("checks") or {}).get("route_class")
        if route_class not in bounds or record.get("status") != "validated":
            continue
        rows.append({"route_class": route_class, "case_id": record["case_id"], "source_tool": record["source_tool"],
                     "export_tool": record["export_tool"], "dV": record["max_voltage_delta_pu"],
                     "bound": bounds[route_class], "ratio": record["max_voltage_delta_pu"] / bounds[route_class]})
    return sorted(rows, key=lambda r: (r["route_class"], -r["ratio"]))


def _node_voltages(payload: dict[str, Any]) -> dict[str, complex]:
    return {key.lower(): complex(v["vm_pu_real"], v["vm_pu_imag"]) for key, v in payload["node_results"].items()}


def _max_delta(a: dict[str, complex], b: dict[str, complex]) -> float | None:
    common = set(a) & set(b)
    return max(abs(a[k] - b[k]) for k in common) if common else None


def formulation_spread(cases: list[Any], workdir: Path) -> list[dict[str, Any]]:
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter
    from powermodelconverter.exporters.opendss import OpenDSSExportAdapter
    from powermodelconverter.exporters.powermodels_distribution import PowerModelsDistributionAdapter
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter
    from powermodelconverter.runtime import resolve_julia_binary, resolve_julia_depot
    from powermodelconverter.validation.engine import ValidationService
    from powermodelconverter.validation.runners import run_julia_pmd

    script = REPO_ROOT / "src/powermodelconverter/julia_pmd/run_powermodels_distribution_pf.jl"
    rows = []
    for case in cases:
        row: dict[str, Any] = {"case_id": case.case_id}
        try:
            path = PowerModelsDistributionAdapter().export_input(case, workdir / f"{case.case_id}.dss", from_hub=True)
            voltages = {}
            for formulation in FORMULATIONS:
                payload = run_julia_pmd(path, julia_binary=resolve_julia_binary(), julia_script=script,
                                        julia_depot=resolve_julia_depot(), julia_project=script.parent,
                                        formulation=formulation)
                voltages[formulation] = _node_voltages(payload)
            for a, b in (("ACPU", "ACRU"), ("ACPU", "IVRU"), ("ACRU", "IVRU")):
                row[f"dV_{a}_vs_{b}"] = _max_delta(voltages[a], voltages[b])
            validator = ValidationService(attach_diagnostics=False)
            hub = validator._extract_3ph_node_voltages(PandapowerAdapter().run_power_flow_3ph(case))
            row["dV_PMD_ACPU_vs_pandapower"] = _max_delta(voltages["ACPU"], hub)
            dss_path = OpenDSSExportAdapter().export_case(case, workdir / f"{case.case_id}.opendss.dss", from_hub=True)
            snapshot = OpenDSSImportAdapter().solve_source_case(dss_path)
            row["dV_OpenDSS_vs_pandapower"] = _max_delta({k.lower(): v for k, v in snapshot.node_voltages.items()}, hub)
            row["dV_OpenDSS_vs_PMD_ACPU"] = _max_delta({k.lower(): v for k, v in snapshot.node_voltages.items()},
                                                       voltages["ACPU"])
        except Exception as exc:  # noqa: BLE001 - reported, not dropped
            row["error"] = f"{type(exc).__name__}: {exc}"[:300]
        rows.append(row)
    return rows


def _write(rows: list[dict[str, Any]], path: Path) -> None:
    columns: list[str] = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns or ["empty"])
        writer.writeheader()
        writer.writerows(rows)


def _fmt(value: Any) -> str:
    return "-" if value is None else (f"{value:.3g}" if isinstance(value, float) else str(value))


def write_report(slack: list[dict], voltage: list[dict], spread: list[dict], out: Path) -> None:
    lines = ["# OpenDSS and PowerModelsDistribution tolerance study", "",
             "Report only: no tolerance is changed by this study.", "",
             "## OpenDSS balanced slack residuals", "",
             "| Case | Source | buses | load [MW] | losses [MW] | dS before [MVA] | dS after [MVA] | after / bound |",
             "|---|---|---:|---:|---:|---:|---:|---:|"]
    for r in slack:
        lines.append(f"| {r['case_id']} | {r['source_tool']} | {_fmt(r.get('buses'))} | {_fmt(r.get('load_mw'))} | "
                     f"{_fmt(r.get('losses_mw'))} | {_fmt(r['dS_before'])} | {_fmt(r['dS_after'])} | {_fmt(r['ratio_after'])} |")
    lines += ["", "## Largest voltage residuals on the unbalanced OpenDSS and PMD routes", "",
              "| Route class | Case | Source -> export | dV [p.u.] | bound | dV / bound |", "|---|---|---|---:|---:|---:|"]
    for r in voltage:
        lines.append(f"| {r['route_class']} | {r['case_id']} | {r['source_tool']} -> {r['export_tool']} | "
                     f"{_fmt(r['dV'])} | {_fmt(r['bound'])} | {_fmt(r['ratio'])} |")
    lines += ["", "## Formulation spread on the same hub model (max node-voltage difference, p.u.)", "",
              "| Case | ACP vs ACR | ACP vs IVR | ACR vs IVR | PMD ACP vs pandapower | OpenDSS vs pandapower | OpenDSS vs PMD | note |",
              "|---|---:|---:|---:|---:|---:|---:|---|"]
    for r in spread:
        lines.append(f"| {r['case_id']} | {_fmt(r.get('dV_ACPU_vs_ACRU'))} | {_fmt(r.get('dV_ACPU_vs_IVRU'))} | "
                     f"{_fmt(r.get('dV_ACRU_vs_IVRU'))} | {_fmt(r.get('dV_PMD_ACPU_vs_pandapower'))} | "
                     f"{_fmt(r.get('dV_OpenDSS_vs_pandapower'))} | {_fmt(r.get('dV_OpenDSS_vs_PMD_ACPU'))} | "
                     f"{r.get('error', '')} |")
    (out / "tolerance_study.md").write_text("\n".join(lines) + "\n")


def main(argv: list[str] | None = None) -> int:
    from powermodelconverter.validation.tolerances import ROUTE_CLASS_TOLERANCES

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--before", type=Path, required=True, help="validation report before the fixes")
    parser.add_argument("--after", type=Path, required=True, help="current validation report")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--skip-formulations", action="store_true")
    args = parser.parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)
    before, after = json.loads(args.before.read_text()), json.loads(args.after.read_text())
    slack = opendss_balanced_slack(before, after, ROUTE_CLASS_TOLERANCES["opendss_balanced"]["slack_mva"])
    voltage = unbalanced_voltage(after, {c: ROUTE_CLASS_TOLERANCES[c]["voltage_pu"]
                                         for c in ("opendss_unbalanced", "unbalanced_pmd")})
    spread: list[dict[str, Any]] = []
    if not args.skip_formulations:
        import generate_validation_report as report

        from powermodelconverter.core.model import CanonicalCase
        from powermodelconverter.importers.pandapower_json import PandapowerImportAdapter

        cases = list(report.build_unbalanced_core_cases())
        european = REPO_ROOT / "validation_cases/native/pandapower/ieee_european_lv_asymmetric.json"
        if european.exists():
            cases.append(PandapowerImportAdapter().import_case(european))
        with tempfile.TemporaryDirectory(prefix="pmc_tolerance_study_") as tmp:
            spread = formulation_spread(cases, Path(tmp))
    _write(slack, args.out / "opendss_balanced_slack.csv")
    _write(voltage, args.out / "unbalanced_voltage.csv")
    _write(spread, args.out / "pmd_formulation_spread.csv")
    write_report(slack, voltage, spread, args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
