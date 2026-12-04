"""Sensitivity of the results to the tolerances.

For each route class and scale s in logspace(-1, 1, 21) (0.1x to 10x), with all
tolerances scaled together and with each one scaled alone:

- false-positive rate: the fraction of the passing, unmutated inventory that
  would fail (from ``inventory_residuals.csv`` of the calibration);
- detection rate: the fraction of effective campaign mutants detected by C2
  (slack and voltage) and C6 (all checks) (from the campaign's ``mutants.csv``).

Also reports, per route class and check set, the range of s around 1 within
which no inventory or mutant decision changes.

    python experiments/fault_injection/sweep.py --inventory .../inventory_residuals.csv \\
        --mutants .../mutants.csv --out results/study/sweep
"""

from __future__ import annotations

import argparse
import csv
import math
from pathlib import Path
from typing import Any

import numpy as np

from experiments.fault_injection.campaign.evaluate import classify, detections, route_classes

SCALES = tuple(float(f"{s:.6g}") for s in np.logspace(-1, 1, 21))
TOLERANCE_KEYS = ("slack_mva", "voltage_pu", "tau_Sbr", "tau_Yrel", "tau_Yshunt")
INVENTORY_METRICS = {"slack_mva": ("dS", "dS_max_over_lambda"), "voltage_pu": ("dV", "dV_max_over_lambda"),
                     "tau_Sbr": ("dS_br", "dS_br_max_over_lambda"), "tau_Yrel": ("dY_rel",),
                     "tau_Yshunt": ("dY_shunt_rel",)}
C2_KEYS = ("slack_mva", "voltage_pu")


def scaled(base: dict[str, float | None], s: float, which: str) -> dict[str, float | None]:
    """Tolerances with ``which`` (a key, or "all") multiplied by s."""
    return {key: (value * s if value is not None and (which == "all" or which == key) else value)
            for key, value in base.items()}


def _number(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(number) else number


def inventory_fails(row: dict[str, Any], tol: dict[str, float | None], check_set: str) -> bool:
    """Would this passing inventory record fail at ``tol`` (C2: dS/dV; C6: every gating metric)?"""
    keys = C2_KEYS if check_set == "C2" else TOLERANCE_KEYS
    for key in keys:
        tolerance = tol.get(key)
        if tolerance is None:
            continue
        for metric in INVENTORY_METRICS[key]:
            value = _number(row.get(metric))
            if value is not None and value > tolerance:
                return True
    if check_set == "C6" and (_number(row.get("n_struct")) or 0) > 0:
        return True
    return False


def _inventory_class(row: dict[str, Any], key: str) -> str | None:
    return row.get("route_class") if key in C2_KEYS else (row.get("check_class") or row.get("route_class"))


def record_tolerances(row: dict[str, Any], tolerances: dict[str, dict[str, float | None]], route_class: str,
                      s: float, which: str) -> dict[str, float | None]:
    """An inventory record's tolerances: dS/dV from its route class, the new checks from its
    check class; only the tolerances of ``route_class`` are scaled."""
    out: dict[str, float | None] = {}
    for key in TOLERANCE_KEYS:
        cls = _inventory_class(row, key)
        base = tolerances.get(cls, {}).get(key)
        out[key] = base * s if (base is not None and cls == route_class and which in ("all", key)) else base
    return out


def sweep(inventory: list[dict[str, Any]], mutants: list[dict[str, Any]],
          tolerances: dict[str, dict[str, float | None]]) -> list[dict[str, Any]]:
    passing = [r for r in inventory if str(r.get("passing")).lower() == "true" and r.get("route_class")]
    effective = [r for r in mutants if classify(r) == "effective"]
    out = []
    for route_class, base in tolerances.items():
        inv = [r for r in passing if route_class in (r.get("route_class"), r.get("check_class"))]
        muts = [r for r in effective if route_class in route_classes(r)]
        for which in ("all",) + TOLERANCE_KEYS:
            for s in SCALES:
                tol = scaled(base, s, which)
                for check_set in ("C2", "C6"):
                    if check_set == "C2" and which not in ("all",) + C2_KEYS:
                        continue
                    fails = [inventory_fails(r, record_tolerances(r, tolerances, route_class, s, which), check_set)
                             for r in inv]
                    hits = [detections(r, tol)[check_set] for r in muts]
                    out.append({"route_class": route_class, "check_set": check_set, "which_tolerance_scaled": which,
                                "s": s, "fp_rate": sum(fails) / len(fails) if fails else None,
                                "detection_rate": sum(hits) / len(hits) if hits else None,
                                "n_inventory": len(fails), "n_mutants": len(hits),
                                "_fails": fails, "_hits": hits})
    return out


def stable_ranges(rows: list[dict[str, Any]], detection_band: float = 0.01) -> list[dict[str, Any]]:
    """Per (route class, check set, scaled tolerance): the s-range around 1 within which the
    false-positive rate stays as at s = 1 and the detection rate within +/- detection_band
    (absolute) of its value at s = 1. Also the narrower range with every decision unchanged."""
    groups: dict[tuple, list[dict[str, Any]]] = {}
    for row in rows:
        groups.setdefault((row["route_class"], row["check_set"], row["which_tolerance_scaled"]), []).append(row)
    out = []
    for key, members in sorted(groups.items()):
        members.sort(key=lambda r: r["s"])
        nominal = min(members, key=lambda r: abs(math.log(r["s"])))
        def span(ok: list[bool]) -> tuple[float, float]:
            i = members.index(nominal)
            low = i
            while low > 0 and ok[low - 1]:
                low -= 1
            high = i
            while high < len(members) - 1 and ok[high + 1]:
                high += 1
            return members[low]["s"], members[high]["s"]

        identical = [r["_fails"] == nominal["_fails"] and r["_hits"] == nominal["_hits"] for r in members]
        banded = [r["fp_rate"] == nominal["fp_rate"]
                  and (r["detection_rate"] is None or nominal["detection_rate"] is None
                       or abs(r["detection_rate"] - nominal["detection_rate"]) <= detection_band)
                  for r in members]
        s_low, s_high = span(banded)
        exact_low, exact_high = span(identical)
        out.append({"route_class": key[0], "check_set": key[1], "which_tolerance_scaled": key[2],
                    "detection_band": detection_band, "s_low": s_low, "s_high": s_high,
                    "s_low_identical": exact_low, "s_high_identical": exact_high,
                    "fp_rate_at_1": nominal["fp_rate"], "detection_rate_at_1": nominal["detection_rate"]})
    return out


def _write(rows: list[dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [{k: v for k, v in row.items() if not k.startswith("_")} for row in rows]
    columns = list(rows[0]) if rows else ["empty"]
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    from powermodelconverter.validation.tolerances import ROUTE_CLASS_TOLERANCES, route_class_tolerances

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--mutants", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    with args.inventory.open() as handle:
        inventory = list(csv.DictReader(handle))
    with args.mutants.open() as handle:
        mutants = list(csv.DictReader(handle))
    tolerances = {name: route_class_tolerances(name) for name in ROUTE_CLASS_TOLERANCES}
    rows = sweep(inventory, mutants, tolerances)
    _write(rows, args.out / "tolerance_sweep.csv")
    _write(stable_ranges(rows), args.out / "tolerance_stable_ranges.csv")
    return 0


__all__ = ["SCALES", "inventory_fails", "scaled", "stable_ranges", "sweep"]
