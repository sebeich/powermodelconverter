"""Native cross-reference of the unbalanced export routes (report only; nothing here gates).

The unbalanced routes from a pmc-built source (the unbalanced core cases, the
pandapower IEEE European LV feeder) compare OpenDSS and PowerModelsDistribution
with the hub, which solves three sequence networks (pandapower ``runpp_3ph``)
while both targets solve the phase frame. This experiment solves the same hub
case three ways and compares every pair:

- ``hub_vs_opendss``: the hub against OpenDSS on pmc's OpenDSS export (the route);
- ``hub_vs_pmd``: the hub against PMD on pmc's PMD export (the route);
- ``opendss_vs_pmd``: OpenDSS against PMD, both on pmc's exports, without the hub.

Routes from a native OpenDSS source already compare the target with OpenDSS's
own solution of the source file; the inventory lists those.

    python experiments/fault_injection/native_reference.py --out results/study/native_reference

Output: ``native_reference.csv`` (case, pair, dS [MVA], dV [p.u.], compared
points, passed at the pair's route-class bounds) and ``native_reference.md``.
"""

from __future__ import annotations

import argparse
import csv
import sys
import tempfile
from pathlib import Path
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = REPO_ROOT / "scripts"
PAIRS = ("hub_vs_opendss", "hub_vs_pmd", "opendss_vs_pmd")
COLUMNS = ("case", "pair", "dS_mva", "dV_pu", "compared_points", "passed", "note")


def _report() -> Any:
    if str(SCRIPTS) not in sys.path:
        sys.path.insert(0, str(SCRIPTS))
    import generate_validation_report as report

    return report


def default_cases() -> list[Any]:
    """The pmc-built unbalanced sources of the inventory: the core cases and the European LV feeder."""
    from powermodelconverter.importers.pandapower_json import PandapowerImportAdapter

    report = _report()
    cases = list(report.build_unbalanced_core_cases())
    cases.append(PandapowerImportAdapter().import_case(
        REPO_ROOT / "validation_cases/native/pandapower/ieee_european_lv_asymmetric.json"))
    return cases


def compare_case(case: Any, directory: Path, *, routes: dict[str, Callable[[Any, Path], Any]] | None = None
                 ) -> list[dict[str, Any]]:
    """One row per pair; ``routes`` maps a pair to route(case, directory) -> ValidationResult."""
    routes = routes or default_routes()
    rows = []
    for pair in PAIRS:
        pair_dir = directory / pair
        pair_dir.mkdir(parents=True, exist_ok=True)
        try:
            result = routes[pair](case, pair_dir)
        except Exception as exc:  # noqa: BLE001 - reported, not fatal
            rows.append({"case": case.case_id, "pair": pair, "dS_mva": None, "dV_pu": None, "compared_points": None,
                         "passed": None, "note": f"{type(exc).__name__}: {exc}"[:300]})
            continue
        details = getattr(result, "details", {}) or {}
        points = details.get("compared_nodes", details.get("compared_buses"))
        rows.append({"case": case.case_id, "pair": pair, "dS_mva": result.slack_delta_mva,
                     "dV_pu": result.max_voltage_delta_pu, "compared_points": points, "passed": result.passed,
                     "note": ""})
    return rows


def default_routes() -> dict[str, Callable[[Any, Path], Any]]:
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter
    from powermodelconverter.exporters.opendss import OpenDSSExportAdapter
    from powermodelconverter.importers.opendss import OpenDSSImportAdapter
    from powermodelconverter.validation.powerflow import ValidationService

    report = _report()
    validator = ValidationService(attach_diagnostics=False)
    pandapower = PandapowerAdapter()

    def opendss_vs_pmd(case: Any, directory: Path) -> Any:
        path = OpenDSSExportAdapter().export_case(case, directory / f"{case.case_id}.dss", from_hub=True)
        reference = OpenDSSImportAdapter().solve_source_case(path)
        return report.validate_powermodelsdistribution(case, reference, validator, directory)

    return {
        "hub_vs_opendss": lambda case, directory: report.validate_opendss_from_pandapower(case, validator, directory),
        "hub_vs_pmd": lambda case, directory: report.validate_powermodelsdistribution_from_pandapower(
            case, pandapower, validator, directory),
        "opendss_vs_pmd": opendss_vs_pmd,
    }


def write_outputs(rows: list[dict[str, Any]], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    with (out_dir / "native_reference.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    def fmt(value: Any) -> str:
        return "-" if value is None else f"{value:.3g}" if isinstance(value, float) else str(value)

    lines = ["# Native cross-reference of the unbalanced export routes", "",
             "Report only. The hub solves three sequence networks (pandapower runpp_3ph); OpenDSS and "
             "PowerModelsDistribution solve the phase frame. `opendss_vs_pmd` compares the two targets "
             "without the hub.", "",
             "| Case | Pair | dS [MVA] | dV [p.u.] | points | note |", "|---|---|---:|---:|---:|---|"]
    for row in rows:
        lines.append(f"| `{row['case']}` | {row['pair']} | {fmt(row['dS_mva'])} | {fmt(row['dV_pu'])} | "
                     f"{fmt(row['compared_points'])} | {row['note']} |")
    (out_dir / "native_reference.md").write_text("\n".join(lines) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "results/study/native_reference")
    args = parser.parse_args(argv)
    rows: list[dict[str, Any]] = []
    routes = default_routes()
    with tempfile.TemporaryDirectory(prefix="pmc_native_reference_") as tmp:
        for case in default_cases():
            rows += compare_case(case, Path(tmp) / case.case_id, routes=routes)
    write_outputs(rows, args.out)
    print(f"wrote {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
