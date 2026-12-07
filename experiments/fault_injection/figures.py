"""Figures of the campaign, the tolerance sweep and the inventory residuals.

    python experiments/fault_injection/figures.py --results results/study --out results/study/figures

Writes PDF and PNG files:

- ``detection_heatmap``: detection rate per defect class and route class for
  the existing checks (C2: slack and voltage), with branch flows, Y-bus and
  several operating points (C6), and with the zero-sequence check (C7);
- ``detection_vs_magnitude``: detection rate of single-element mutants against
  the distance |m - 1| of the multiplicative magnitude, C2, C6 and C7, per route class;
- ``tolerance_sweep``: detection rate (top) and false-positive rate on the
  passing inventory (bottom) against the common tolerance scale s;
- ``residual_margins``: every passing inventory record's metric divided by the
  tolerance it is judged against (1 = at the bound).
"""

from __future__ import annotations

import argparse
import csv
import math
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
for path in (REPO_ROOT / "src", REPO_ROOT):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

ROUTE_CLASSES = ("balanced", "opendss_balanced", "unbalanced_pp", "unbalanced_pmd", "opendss_unbalanced")
LABELS = {"balanced": "balanced", "opendss_balanced": "OpenDSS bal.", "unbalanced_pp": "pandapower 3-ph",
          "unbalanced_pmd": "PMD", "opendss_unbalanced": "OpenDSS unbal."}
SERIES = ("#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac")  # categorical, fixed order
MARKERS = ("o", "s", "^", "D", "v")
SEQUENTIAL = ("#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e")
TEXT, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
METRICS = (("dS", "slack_mva", "route_class"), ("dV", "voltage_pu", "route_class"),
           ("dS_br", "tau_Sbr", "check_class"), ("dY_rel", "tau_Yrel", "check_class"),
           ("dY_shunt_rel", "tau_Yshunt", "check_class"), ("dY_zero_line_rel", "tau_Yzero", "check_class"))
HEATMAP_PANELS = (("C2", "slack and voltage (C2)"), ("C6", "+ branch flows, Y-bus, op. points (C6)"),
                  ("C7", "+ zero sequence (C7)"))
CURVE_SETS = ("C2", "C6", "C7")


def _read(path: Path) -> list[dict[str, Any]]:
    with path.open() as handle:
        return list(csv.DictReader(handle))


def _number(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(number) else number


def _style(plt) -> None:
    plt.rcParams.update({"font.size": 8, "axes.edgecolor": MUTED, "axes.labelcolor": TEXT, "xtick.color": MUTED,
                         "ytick.color": MUTED, "text.color": TEXT, "axes.grid": True, "grid.color": GRID,
                         "grid.linewidth": 0.6, "axes.spines.top": False, "axes.spines.right": False,
                         "legend.frameon": False, "figure.dpi": 150, "savefig.bbox": "tight"})


def _save(fig, out: Path, name: str) -> list[Path]:
    out.mkdir(parents=True, exist_ok=True)
    paths = [out / f"{name}.pdf", out / f"{name}.png"]
    for path in paths:
        fig.savefig(path)
    return paths


def heatmap_table(summary: list[dict[str, Any]]) -> dict[tuple[str, str, str], tuple[float, int]]:
    """(defect class, route class, check set) -> (rate, n_effective), summed over the scopes.

    The summary lists every mutant under its magnitude and again under magnitude "all";
    only the "all" rows are used, so each mutant counts once."""
    sums: dict[tuple[str, str, str], list[int]] = defaultdict(lambda: [0, 0])
    for row in summary:
        if not row["scope"] or row["magnitude"] != "all":
            continue
        cell = sums[(row["defect_class"], row["route_class"], row["check_set"])]
        cell[0] += int(row["n_detected"] or 0)
        cell[1] += int(row["n_effective"] or 0)
    return {key: (hit / n, n) for key, (hit, n) in sums.items() if n}


def detection_heatmap(summary: list[dict[str, Any]], out: Path) -> list[Path]:
    import matplotlib.pyplot as plt
    from matplotlib.colors import LinearSegmentedColormap

    table = heatmap_table(summary)
    classes = sorted({k[0] for k in table}, key=lambda c: (int("".join(ch for ch in c if ch.isdigit())), c))
    cmap = LinearSegmentedColormap.from_list("seq", SEQUENTIAL)
    fig, axes = plt.subplots(1, len(HEATMAP_PANELS), figsize=(9.8, 0.22 * len(classes) + 1.2), sharey=True)
    for ax, (check_set, title) in zip(axes, HEATMAP_PANELS):
        ax.grid(False)
        for i, defect in enumerate(classes):
            for j, route_class in enumerate(ROUTE_CLASSES):
                cell = table.get((defect, route_class, check_set))
                if cell is None:
                    ax.add_patch(plt.Rectangle((j, i), 1, 1, facecolor="#f5f5f5", edgecolor="white", linewidth=2))
                    continue
                rate, _ = cell
                ax.add_patch(plt.Rectangle((j, i), 1, 1, facecolor=cmap(rate), edgecolor="white", linewidth=2))
                ax.text(j + 0.5, i + 0.5, f"{100 * rate:.0f}", ha="center", va="center", fontsize=6,
                        color="white" if rate > 0.55 else TEXT)
        ax.set_xlim(0, len(ROUTE_CLASSES))
        ax.set_ylim(len(classes), 0)
        ax.set_xticks([j + 0.5 for j in range(len(ROUTE_CLASSES))], [LABELS[c] for c in ROUTE_CLASSES],
                      rotation=35, ha="right")
        ax.set_yticks([i + 0.5 for i in range(len(classes))], classes)
        ax.set_title(title, fontsize=8)
        ax.tick_params(length=0)
        for spine in ax.spines.values():
            spine.set_visible(False)
    fig.text(0.5, -0.02, "detection rate of effective mutants [%]; grey: no effective mutant", ha="center",
             color=MUTED)
    paths = _save(fig, out, "detection_heatmap")
    plt.close(fig)
    return paths


def magnitude_curves(mutants: list[dict[str, Any]], tolerances: dict[str, dict[str, float | None]]):
    """route class -> check set -> {|m-1|: (detected, n)} for effective single-element mutants."""
    from experiments.fault_injection.campaign.evaluate import classify, detections, magnitude_distance, route_classes

    curves: dict[str, dict[str, dict[float, list[int]]]] = defaultdict(lambda: defaultdict(lambda: defaultdict(
        lambda: [0, 0])))
    for row in mutants:
        if row.get("scope") != "S" or classify(row) != "effective":
            continue
        distance = magnitude_distance(row.get("magnitude"))
        if distance is None or distance <= 0:
            continue
        for route_class in route_classes(row):
            hits = detections(row, tolerances[route_class])
            for check_set in CURVE_SETS:
                cell = curves[route_class][check_set][round(distance, 6)]
                cell[0] += int(hits[check_set])
                cell[1] += 1
    return curves


def detection_vs_magnitude(mutants, tolerances, out: Path) -> list[Path]:
    import matplotlib.pyplot as plt

    curves = magnitude_curves(mutants, tolerances)
    fig, axes = plt.subplots(1, len(ROUTE_CLASSES), figsize=(9.0, 2.2), sharey=True)
    for ax, route_class in zip(axes, ROUTE_CLASSES):
        for k, check_set in enumerate(CURVE_SETS):
            label = check_set
            points = sorted(curves[route_class][check_set].items())
            if not points:
                continue
            xs = [x for x, _ in points]
            ys = [hit / n for _, (hit, n) in points]
            ax.plot(xs, ys, color=SERIES[k], linewidth=2, marker=MARKERS[k], markersize=4, label=label)
        ax.set_xscale("log")
        ax.set_ylim(-0.03, 1.03)
        ax.set_title(LABELS[route_class], fontsize=8)
        ax.set_xlabel("|m - 1|")
    axes[0].set_ylabel("detection rate")
    axes[0].legend(loc="lower right")
    paths = _save(fig, out, "detection_vs_magnitude")
    plt.close(fig)
    return paths


def tolerance_sweep(rows: list[dict[str, Any]], out: Path) -> list[Path]:
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(2, len(ROUTE_CLASSES), figsize=(9.0, 3.6), sharex=True)
    for col, route_class in enumerate(ROUTE_CLASSES):
        for k, check_set in enumerate(("C2", "C6")):
            series = sorted((float(r["s"]), _number(r["detection_rate"]), _number(r["fp_rate"])) for r in rows
                            if r["route_class"] == route_class and r["check_set"] == check_set
                            and r["which_tolerance_scaled"] == "all")
            if not series:
                continue
            xs = [s for s, _, _ in series]
            for row, index in ((0, 1), (1, 2)):
                ys = [v[index] for v in series]
                axes[row][col].plot(xs, [y if y is not None else math.nan for y in ys], color=SERIES[k],
                                    linewidth=2, marker=MARKERS[k], markersize=3, label=check_set)
        axes[0][col].set_title(LABELS[route_class], fontsize=8)
        for row in (0, 1):
            axes[row][col].axvline(1.0, color=MUTED, linewidth=0.8, linestyle=":")
            axes[row][col].set_xscale("log")
            axes[row][col].set_ylim(-0.03, 1.03)
        axes[1][col].set_xlabel("tolerance scale s")
    axes[0][0].set_ylabel("detection rate")
    axes[1][0].set_ylabel("false-positive rate")
    axes[0][0].legend(loc="lower left")
    paths = _save(fig, out, "tolerance_sweep")
    plt.close(fig)
    return paths


def residual_ratios(residuals: list[dict[str, Any]], tolerances: dict[str, dict[str, float | None]]):
    """metric -> route class -> ratios (value / tolerance) of the passing records; zero residuals are counted apart."""
    ratios: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    zeros: dict[str, int] = defaultdict(int)
    for row in residuals:
        if str(row.get("passing")).lower() != "true":
            continue
        for metric, key, class_column in METRICS:
            cls = row.get(class_column) or row.get("route_class")
            tolerance = (tolerances.get(cls) or {}).get(key)
            value = _number(row.get(metric))
            if tolerance is None or value is None:
                continue
            if value == 0.0:
                zeros[metric] += 1
                continue
            ratios[metric][cls].append(value / tolerance)
    return ratios, zeros


def residual_margins(residuals, tolerances, out: Path) -> list[Path]:
    import matplotlib.pyplot as plt

    ratios, zeros = residual_ratios(residuals, tolerances)
    fig, ax = plt.subplots(figsize=(6.5, 2.6))
    labels = []
    for i, (metric, _, _) in enumerate(METRICS):
        for k, route_class in enumerate(ROUTE_CLASSES):
            values = ratios[metric].get(route_class, [])
            if not values:
                continue
            offset = (k - 2) * 0.12
            ax.scatter(values, [i + offset] * len(values), s=10, color=SERIES[k], marker=MARKERS[k],
                       edgecolors="white", linewidths=0.4, label=LABELS[route_class] if i == 0 else None)
        labels.append(f"{metric} ({zeros[metric]} exact)")
    ax.axvline(1.0, color=TEXT, linewidth=1)
    ax.text(1.05, -0.6, "tolerance", color=TEXT, fontsize=7)
    ax.set_xscale("log")
    ax.set_yticks(range(len(METRICS)), labels)
    ax.set_ylim(len(METRICS) - 0.5, -0.8)
    ax.set_xlabel("residual / tolerance (passing inventory records)")
    ax.legend(loc="lower left", fontsize=6, ncol=5, bbox_to_anchor=(0, -0.45))
    paths = _save(fig, out, "residual_margins")
    plt.close(fig)
    return paths


def main(argv: list[str] | None = None) -> int:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    from powermodelconverter.validation.tolerances import ROUTE_CLASS_TOLERANCES, route_class_tolerances

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--results", type=Path, default=REPO_ROOT / "results/study")
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--residuals", type=Path, default=None,
                        help="inventory_residuals.csv of the calibration (default: <results>/calibration_current/)")
    args = parser.parse_args(argv)
    out = args.out or args.results / "figures"
    _style(plt)
    tolerances = {name: route_class_tolerances(name) for name in ROUTE_CLASS_TOLERANCES}
    written = detection_heatmap(_read(args.results / "campaign/detection_summary.csv"), out)
    mutants = _read(args.results / "campaign/mutants.csv")
    written += detection_vs_magnitude(mutants, tolerances, out)
    written += tolerance_sweep(_read(args.results / "sweep/tolerance_sweep.csv"), out)
    residuals = args.residuals or args.results / "calibration_current/inventory_residuals.csv"
    written += residual_margins(_read(residuals), tolerances, out)
    for path in written:
        print(path)
    return 0


__all__ = ["CURVE_SETS", "HEATMAP_PANELS", "heatmap_table", "magnitude_curves", "residual_ratios"]

if __name__ == "__main__":
    raise SystemExit(main())
