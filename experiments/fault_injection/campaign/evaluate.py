"""Detection of the campaign's mutants by check set and route-class tolerance.

Check sets:
    C0  dS                    C4  C2 + Y-bus (dY entries, structure, effective shunt)
    C1  dV                    C5  C2 + several operating points (dS, dV at lambda 0.25, 1.25)
    C2  dS or dV              C6  all: C2 + branch flows + Y-bus + several operating points
    C3  C2 + branch flows (dS_br, unmatched branches)
    C7  C6 + zero sequence without transformers (dY_zero_line_rel, second freeze)
    C2t, C7t  C2 and C7 with the data-driven slack/voltage bounds instead of the
              gating ones (``tolerances.REPORTED_DATA_DRIVEN_BOUNDS``; reported only)

A mutant that does not converge where the reference does is detected by every
set (``detected_by_divergence``). Tolerances are read from
``validation.tolerances`` at run time, so this is evaluated after they are
fixed; balanced cases are evaluated at every balanced route-class tolerance,
unbalanced ones at every unbalanced one.

Outputs: detection_summary.csv, mdd.csv, undetected_effective.csv.
"""

from __future__ import annotations

import argparse
import csv
import math
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

CHECK_SETS = ("C0", "C1", "C2", "C3", "C4", "C5", "C6", "C7", "C2t", "C7t")
BALANCED_CLASSES = ("balanced", "opendss_balanced")
UNBALANCED_CLASSES = ("unbalanced_pp", "unbalanced_pmd", "opendss_unbalanced")
MDD_CLASSES = ("D01", "D02", "D03", "D04", "D05", "D05b", "D06", "D14", "D15", "D15u", "D16", "D16s", "D23")
MDD_LEVEL = 0.95


def _number(value: Any) -> float | None:
    if value in (None, "", "None"):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(number) else number


def _flag(value: Any) -> bool:
    return str(value).strip().lower() in ("true", "1", "yes")


def _exceeds(value: Any, tolerance: float | None) -> bool:
    number = _number(value)
    return number is not None and tolerance is not None and number > tolerance


def ratios(row: dict[str, Any], tol: dict[str, float | None]) -> dict[str, float]:
    """value / tolerance of every metric that has both."""
    pairs = {"dS": "slack_mva", "dV": "voltage_pu", "dS_br": "tau_Sbr", "dY_rel": "tau_Yrel",
             "dY_shunt_rel": "tau_Yshunt", "dY_zero_line_rel": "tau_Yzero", "dS_l025": "slack_mva", "dV_l025": "voltage_pu",
             "dS_l125": "slack_mva", "dV_l125": "voltage_pu", "dSbr_l025": "tau_Sbr", "dSbr_l125": "tau_Sbr"}
    out = {}
    for metric, key in pairs.items():
        value, tolerance = _number(row.get(metric)), tol.get(key)
        if value is not None and tolerance:
            out[metric] = value / tolerance
    return out


def detections(row: dict[str, Any], tol: dict[str, Any]) -> dict[str, bool]:
    """Which check sets detect the mutant at the given tolerances.

    ``tol["tight"]`` (optional): the reported data-driven slack/voltage bounds for
    C2t and C7t; without them (or where one is None) the gating bound is used.
    """
    if _flag(row.get("detected_by_divergence")):
        return {name: True for name in CHECK_SETS}
    base = _base_detections(row, tol)
    tight = {key: value for key, value in (tol.get("tight") or {}).items() if value is not None}
    tightened = _base_detections(row, {**tol, **tight})
    return {**base, "C2t": tightened["C2"], "C7t": tightened["C7"]}


def _base_detections(row: dict[str, Any], tol: dict[str, Any]) -> dict[str, bool]:
    c0 = _exceeds(row.get("dS"), tol["slack_mva"])
    c1 = _exceeds(row.get("dV"), tol["voltage_pu"])
    c2 = c0 or c1
    flows = _exceeds(row.get("dS_br"), tol["tau_Sbr"]) or (_number(row.get("n_unmatched")) or 0) > 0
    admittance = (_exceeds(row.get("dY_rel"), tol["tau_Yrel"]) or (_number(row.get("n_struct")) or 0) > 0
                  or _exceeds(row.get("dY_shunt_rel"), tol["tau_Yshunt"]))
    multi = (any(_exceeds(row.get(f"dS_{t}"), tol["slack_mva"]) or _exceeds(row.get(f"dV_{t}"), tol["voltage_pu"])
                 for t in ("l025", "l125"))
             or _flag(row.get("diverged_l025")) or _flag(row.get("diverged_l125")))
    multi_flows = any(_exceeds(row.get(f"dSbr_{t}"), tol["tau_Sbr"]) for t in ("l025", "l125"))
    zero = _exceeds(row.get("dY_zero_line_rel"), tol.get("tau_Yzero"))
    c6 = c2 or flows or admittance or multi or multi_flows
    return {"C0": c0, "C1": c1, "C2": c2, "C3": c2 or flows, "C4": c2 or admittance, "C5": c2 or multi,
            "C6": c6, "C7": c6 or zero}


def route_classes(row: dict[str, Any]) -> tuple[str, ...]:
    return UNBALANCED_CLASSES if row.get("model_type") == "unb" else BALANCED_CLASSES


def classify(row: dict[str, Any]) -> str:
    if row.get("status") not in ("ok", "solver_error"):
        return "not_run"
    if not _flag(row.get("in_scope")):
        return "out_of_scope"
    if _flag(row.get("equivalent")):
        return "equivalent"
    return "effective"


def magnitude_distance(magnitude: Any) -> float | None:
    number = _number(magnitude)
    return None if number is None else abs(number - 1.0)


def summarise(rows: Iterable[dict[str, Any]], tolerances: dict[str, dict[str, float | None]]):
    """detection_summary rows, mdd rows and undetected rows."""
    summary: dict[tuple, dict[str, Any]] = defaultdict(lambda: defaultdict(int))
    per_level: dict[tuple, list[bool]] = defaultdict(list)
    undetected: list[dict[str, Any]] = []
    for row in rows:
        kind = classify(row)
        for route_class in route_classes(row):
            tol = tolerances[route_class]
            detected = detections(row, tol) if kind == "effective" else {}
            for magnitude in ("all", str(row.get("magnitude"))):
                base = (row.get("defect_class"), row.get("scope"), magnitude, route_class)
                for check_set in CHECK_SETS:
                    entry = summary[base + (check_set,)]
                    entry["n_total"] += 1
                    entry[f"n_{kind}"] += 1
                    if kind == "effective":
                        entry["n_detected"] += int(detected[check_set])
                        entry["n_divergence"] += int(_flag(row.get("detected_by_divergence")))
                        if _flag(row.get("operationally_relevant")):
                            entry["n_relevant"] += 1
                            entry["n_relevant_detected"] += int(detected[check_set])
            if kind == "effective":
                distance = magnitude_distance(row.get("magnitude"))
                if row.get("scope") == "S" and distance is not None and row.get("defect_class") in MDD_CLASSES:
                    for check_set in CHECK_SETS:
                        per_level[(row.get("defect_class"), row.get("case"), route_class, check_set, distance)].append(
                            detected[check_set])
                if not detected["C6"]:
                    rat = ratios(row, tol)
                    worst = max(rat.items(), key=lambda item: item[1]) if rat else (None, None)
                    undetected.append({"route_class": route_class, "case": row.get("case"),
                                       "defect_class": row.get("defect_class"), "scope": row.get("scope"),
                                       "element_table": row.get("element_table"),
                                       "element_name": row.get("element_name"), "magnitude": row.get("magnitude"),
                                       "operationally_relevant": row.get("operationally_relevant"),
                                       "max_ratio": worst[1], "max_ratio_metric": worst[0],
                                       "mutant_id": row.get("mutant_id")})
    summary_rows = []
    for (defect_class, scope, magnitude, route_class, check_set), entry in sorted(summary.items(), key=str):
        n_eff = entry.get("n_effective", 0)
        n_rel = entry.get("n_relevant", 0)
        summary_rows.append({
            "defect_class": defect_class, "scope": scope, "magnitude": magnitude, "route_class": route_class,
            "check_set": check_set, "n_effective": n_eff, "n_detected": entry.get("n_detected", 0),
            "rate": entry.get("n_detected", 0) / n_eff if n_eff else None,
            "n_relevant": n_rel, "n_relevant_detected": entry.get("n_relevant_detected", 0),
            "rate_relevant": entry.get("n_relevant_detected", 0) / n_rel if n_rel else None,
            "n_equivalent": entry.get("n_equivalent", 0), "n_out_of_scope": entry.get("n_out_of_scope", 0),
            "n_not_run": entry.get("n_not_run", 0), "n_divergence": entry.get("n_divergence", 0)})
    mdd_rows = []
    grouped: dict[tuple, dict[float, list[bool]]] = defaultdict(dict)
    for (defect_class, case, route_class, check_set, distance), hits in per_level.items():
        grouped[(defect_class, case, route_class, check_set)][distance] = hits
    for key, levels in sorted(grouped.items(), key=str):
        mdd = None
        for distance in sorted(levels):
            hits = levels[distance]
            if hits and sum(hits) / len(hits) >= MDD_LEVEL:
                mdd = distance
                break
        mdd_rows.append({"defect_class": key[0], "case": key[1], "route_class": key[2], "check_set": key[3],
                         "mdd_abs_m_minus_1": mdd, "levels_evaluated": len(levels)})
    return summary_rows, mdd_rows, undetected


def write(rows: list[dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    columns: list[str] = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns or ["empty"])
        writer.writeheader()
        writer.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    from powermodelconverter.validation.tolerances import (
        ROUTE_CLASS_TOLERANCES,
        reported_bounds,
        route_class_tolerances,
    )

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mutants", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    with args.mutants.open() as handle:
        rows = list(csv.DictReader(handle))
    tolerances = {name: {**route_class_tolerances(name), "tight": reported_bounds(name)}
                  for name in ROUTE_CLASS_TOLERANCES}
    summary_rows, mdd_rows, undetected = summarise(rows, tolerances)
    write(summary_rows, args.out / "detection_summary.csv")
    write(mdd_rows, args.out / "mdd.csv")
    write(undetected, args.out / "undetected_effective.csv")
    return 0


__all__ = ["CHECK_SETS", "classify", "detections", "main", "ratios", "summarise"]
