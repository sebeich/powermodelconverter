"""Attribute round trip: which hub attributes survive pandapower -> tool -> pandapower.

For every route and case the hub model is written by pmc's exporter and read back
by pmc's importer. Buses are put in correspondence first (by name, else by
position when the bus count is unchanged); bus references are compared through
that map. Then every electrical attribute is classified:

    exact             equal (relative 1e-9)
    approximated      within 1e-3 relative
    changed           differs by more
    defaulted         a constant after the round trip where the source varied
    dropped           missing (NaN) after the round trip
    filled            unset (NaN) in the source, set after the round trip
    not_representable the element table is gone (count 0 after the round trip)
    not_compared      the elements could not be put in correspondence

Branches (line, trafo, impedance) are matched by name, else by their mapped end
buses. Injections (load, sgen, storage, shunt, asymmetric_load, ward, xward) are
compared as per-bus totals, so a load split into per-phase loads or several loads
merged at one bus are not reported as loss; ``bus_injection`` additionally sums
the specified P/Q of all injection tables per bus, independent of element type.
Quantities are physical (line length times per-km values, tap ratio instead of
tap position), so re-parameterisations are not reported as loss.

Outputs: attribute_roundtrip.csv, element_counts.csv, hub_preservation_matrix.md.
"""

from __future__ import annotations

import argparse
import csv
import math
import sys
import tempfile
from collections import defaultdict
from pathlib import Path
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parents[2]
for path in (REPO_ROOT / "src", REPO_ROOT, REPO_ROOT / "scripts"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

EXACT, APPROX = 1e-9, 1e-3
ABS_FLOOR = 1e-9  # absolute difference below which values are equal (in the attribute's unit)
BRANCH_TABLES = {"line": ("from_bus", "to_bus"), "trafo": ("hv_bus", "lv_bus"), "impedance": ("from_bus", "to_bus"),
                 "trafo3w": ("hv_bus", "mv_bus", "lv_bus")}
INJECTION_TABLES = ("load", "sgen", "storage", "shunt", "asymmetric_load", "ward", "xward")
NODE_TABLES = ("gen", "ext_grid")
TABLES = ("bus",) + tuple(BRANCH_TABLES) + NODE_TABLES + INJECTION_TABLES + ("switch",)
ORDER = ("not_representable", "not_compared", "dropped", "changed", "defaulted", "filled", "approximated", "exact")


def _num(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return math.nan


def _get(row: Any, name: str, default: Any = math.nan) -> Any:
    value = row.get(name, default) if hasattr(row, "get") else default
    return default if value is None else value


def _bus_names(net: Any) -> list[str]:
    from powermodelconverter.checks.extract_pandapower import bus_name

    return [bus_name(net, int(i)) for i in net.bus.index]


def bus_map(before: Any, after: Any) -> tuple[dict[int, int | None], str]:
    """before bus index -> after bus index (None where no counterpart), and how it was found."""
    names_b, names_a = _bus_names(before), _bus_names(after)
    index_a = dict(zip(names_a, after.bus.index))
    unique = len(set(names_b)) == len(names_b) and len(set(names_a)) == len(names_a)
    if unique and all(name in index_a for name in names_b):
        return {int(i): int(index_a[n]) for i, n in zip(before.bus.index, names_b)}, "name"
    if len(before.bus) == len(after.bus):
        return {int(b): int(a) for b, a in zip(before.bus.index, after.bus.index)}, "position"
    mapping = {int(i): (int(index_a[n]) if n in index_a else None) for i, n in zip(before.bus.index, names_b)}
    return mapping, "partial_name"


def _tap_ratio(row: Any) -> float:
    step, pos, neutral = _num(_get(row, "tap_step_percent")), _num(_get(row, "tap_pos")), _num(_get(row, "tap_neutral"))
    if math.isnan(step) or math.isnan(pos):
        return 1.0
    factor = 1.0 + (pos - (0.0 if math.isnan(neutral) else neutral)) * step / 100.0
    return factor if str(_get(row, "tap_side", "hv")).lower() == "hv" else 1.0 / factor


def _parallel(row: Any) -> float:
    return max(_num(_get(row, "parallel", 1)) or 1.0, 1.0)


def element_quantities(table: str) -> dict[str, Callable[[Any], Any]]:
    """Physical attributes of a matched element (row -> value); bus references are compared separately."""
    def col(name: str):
        return lambda row: _num(_get(row, name))

    def series(name: str):  # n parallel circuits: impedance / n
        return lambda row: _num(_get(row, name)) * _num(_get(row, "length_km")) / _parallel(row)

    def shunt(name: str, default: Any = math.nan):  # n parallel circuits: admittance x n
        return lambda row: _num(_get(row, name, default)) * _num(_get(row, "length_km")) * _parallel(row)

    if table == "bus":
        return {"vn_kv": col("vn_kv"), "in_service": lambda r: bool(_get(r, "in_service", True))}
    if table == "line":
        return {"r_ohm": series("r_ohm_per_km"), "x_ohm": series("x_ohm_per_km"),
                "c_nf": shunt("c_nf_per_km"), "g_us": shunt("g_us_per_km", 0.0),
                "r0_ohm": series("r0_ohm_per_km"), "x0_ohm": series("x0_ohm_per_km"),
                "c0_nf": shunt("c0_nf_per_km"),
                "max_i_ka": lambda r: _num(_get(r, "max_i_ka")) * _parallel(r)}
    if table == "trafo":
        def z_lv(percent: str):
            # short-circuit impedance in ohm referred to the LV side: independent of the rating
            # the tool stores it on (MATPOWER keeps it in per unit of the system base)
            return lambda r: _num(_get(r, percent)) / 100.0 * _num(_get(r, "vn_lv_kv")) ** 2 / _num(_get(r, "sn_mva"))

        def mag(column: str):
            return lambda r: (_num(_get(r, column)) / 100.0 * _num(_get(r, "sn_mva")) if column == "i0_percent"
                              else _num(_get(r, column)))

        return {**{k: col(k) for k in ("sn_mva", "vn_hv_kv", "vn_lv_kv", "shift_degree")},
                "z_k_ohm_lv": z_lv("vk_percent"), "r_k_ohm_lv": z_lv("vkr_percent"),
                "pfe_kw": mag("pfe_kw"), "i0_mva": mag("i0_percent"),
                "tap_ratio": _tap_ratio, "vector_group": lambda r: str(_get(r, "vector_group", "")).lower()}
    if table == "trafo3w":
        return {k: col(k) for k in ("sn_hv_mva", "sn_mv_mva", "sn_lv_mva", "vk_hv_percent", "vk_mv_percent",
                                    "vk_lv_percent", "vkr_hv_percent", "pfe_kw", "i0_percent")}
    if table == "impedance":
        return {k: col(k) for k in ("rft_pu", "xft_pu", "rtf_pu", "xtf_pu", "sn_mva")}
    if table == "gen":
        return {k: col(k) for k in ("p_mw", "vm_pu", "max_q_mvar", "min_q_mvar", "max_p_mw", "min_p_mw")}
    if table == "ext_grid":
        return {"vm_pu": col("vm_pu"), "va_degree": col("va_degree")}
    if table == "switch":
        return {"closed": lambda r: bool(_get(r, "closed", True)), "et": lambda r: str(_get(r, "et", ""))}
    return {}


def injection_quantities(table: str) -> dict[str, Callable[[Any], float]]:
    """Per-element contributions to the per-bus totals."""
    def col(name: str, sign: float = 1.0):
        return lambda row: sign * _num(_get(row, name, 0.0)) * _scaling(row)

    if table in ("load", "sgen", "storage"):
        return {"p_mw": col("p_mw"), "q_mvar": col("q_mvar")}
    if table == "shunt":
        steps = lambda r: _num(_get(r, "step", 1)) or 1.0  # noqa: E731
        return {"p_mw": lambda r: _num(r.p_mw) * steps(r), "q_mvar": lambda r: _num(r.q_mvar) * steps(r)}
    if table == "asymmetric_load":
        return {f"{q}_{p}": col(f"{q}_{p}_{'mw' if q == 'p' else 'mvar'}") for p in "abc" for q in ("p", "q")}
    if table in ("ward", "xward"):
        return {k: col(k) for k in ("ps_mw", "qs_mvar", "pz_mw", "qz_mvar")}
    return {}


def _scaling(row: Any) -> float:
    value = _num(_get(row, "scaling", 1.0))
    return 1.0 if math.isnan(value) else value


def bus_injection(net: Any) -> dict[int, tuple[float, float]]:
    """Specified P/Q consumption per bus over all injection tables (generation counts negative)."""
    totals: dict[int, list[float]] = defaultdict(lambda: [0.0, 0.0])
    for table, sign in (("load", 1.0), ("sgen", -1.0), ("storage", 1.0), ("asymmetric_load", 1.0), ("gen", -1.0),
                        ("ward", 1.0), ("xward", 1.0)):
        frame = _frame(net, table)
        if frame is None:
            continue
        for _, row in frame.iterrows():
            bus = int(row.bus)
            if table == "asymmetric_load":
                p = sum(_num(_get(row, f"p_{x}_mw", 0.0)) for x in "abc") * _scaling(row)
                q = sum(_num(_get(row, f"q_{x}_mvar", 0.0)) for x in "abc") * _scaling(row)
            elif table in ("ward", "xward"):
                p, q = _num(_get(row, "ps_mw", 0.0)), _num(_get(row, "qs_mvar", 0.0))
            elif table == "gen":
                if bool(_get(row, "slack", False)):
                    continue  # a slack generator's set point is not an injection
                p, q = _num(_get(row, "p_mw", 0.0)) * _scaling(row), 0.0
            else:
                p, q = _num(_get(row, "p_mw", 0.0)) * _scaling(row), _num(_get(row, "q_mvar", 0.0)) * _scaling(row)
            totals[bus][0] += sign * p
            totals[bus][1] += sign * q
    return {bus: (p, q) for bus, (p, q) in totals.items()}


def _frame(net: Any, table: str):
    frame = getattr(net, table, None)
    if frame is None or not hasattr(frame, "columns"):
        return None
    if "in_service" in frame.columns and table != "bus":
        frame = frame[frame.in_service.astype(bool)]
    return frame


def _names(frame) -> list[str] | None:
    if "name" not in frame.columns:
        return None
    names = [str(n).strip().lower() for n in frame["name"]]
    if len(set(names)) != len(names) or any(n in ("none", "nan", "") for n in names):
        return None
    return names


def match_branches(fb, fa, ends: tuple[str, ...], buses: dict[int, int | None]) -> tuple[list[tuple], str]:
    """Pairs (before index, after index): by name, else by mapped end buses, else by position
    (only when every bus has a counterpart, otherwise positions say nothing)."""
    names_b, names_a = _names(fb), _names(fa)
    if names_b and names_a and set(names_b) <= set(names_a):
        index_a = dict(zip(names_a, fa.index))
        return [(ib, index_a[n]) for ib, n in zip(fb.index, names_b)], "name"
    pool: dict[frozenset, list] = defaultdict(list)
    for ia, row in fa.iterrows():
        pool[frozenset(int(row[e]) for e in ends)].append(ia)
    pairs = []
    for ib, row in fb.iterrows():
        mapped = [buses.get(int(row[e])) for e in ends]
        if None in mapped:
            continue
        candidates = pool.get(frozenset(mapped))
        if candidates:
            pairs.append((ib, candidates.pop(0)))
    if pairs:
        return pairs, "end_buses"
    if len(fb) == len(fa) and all(target is not None for target in buses.values()):
        return list(zip(fb.index, fa.index)), "position"
    return [], "none"


def match_nodes(fb, fa, buses: dict[int, int | None]) -> list[tuple]:
    by_bus: dict[int, list] = defaultdict(list)
    for ia, row in fa.iterrows():
        by_bus[int(row.bus)].append(ia)
    pairs = []
    for ib, row in fb.iterrows():
        target = buses.get(int(row.bus))
        if target is not None and by_bus.get(target):
            pairs.append((ib, by_bus[target].pop(0)))
    return pairs


def classify(values_before: list[Any], values_after: list[Any]) -> tuple[str, float | None]:
    if not values_before:
        return "not_compared", None
    numeric = all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in values_before + values_after)
    if not numeric:
        if all(str(a) == str(b) for a, b in zip(values_before, values_after)):
            return "exact", 0.0
        if len(set(map(str, values_after))) == 1 and len(set(map(str, values_before))) > 1:
            return "defaulted", None
        return "changed", None
    worst, filled = 0.0, False
    for a, b in zip(values_before, values_after):
        a, b = float(a), float(b)
        if math.isnan(a) and (math.isnan(b) or b == 0.0):
            continue  # unset in the source, unset or zero after
        if math.isnan(b):
            return "dropped", None
        if math.isnan(a):
            filled = True
            continue
        scale = max(abs(a), abs(b))
        if abs(a - b) <= ABS_FLOOR:
            continue  # e.g. 0 written back as +/-1e-10 by a converter
        worst = max(worst, abs(a - b) / scale)
    if worst <= EXACT:
        return ("filled" if filled else "exact"), worst
    if worst <= APPROX:
        return "approximated", worst
    after_set = {round(float(v), 9) for v in values_after if not math.isnan(float(v))}
    before_set = {round(float(v), 9) for v in values_before if not math.isnan(float(v))}
    if len(after_set) == 1 and len(before_set) > 1:
        return "defaulted", worst
    return "changed", worst


def _row(table: str, attribute: str, cls: str, diff: float | None, n: int, note: str = "") -> dict[str, Any]:
    return {"table": table, "attribute": attribute, "class": cls, "max_rel_diff": diff, "n_compared": n, "match": note}


def _compare_pairs(table: str, fb, fa, pairs, note: str) -> list[dict[str, Any]]:
    rows = []
    for name, getter in element_quantities(table).items():
        try:
            vb = [getter(fb.loc[ib]) for ib, _ in pairs]
            va = [getter(fa.loc[ia]) for _, ia in pairs]
        except (KeyError, AttributeError):
            rows.append(_row(table, name, "dropped", None, len(pairs), note))
            continue
        cls, diff = classify(vb, va)
        rows.append(_row(table, name, cls, diff, len(pairs), note))
    return rows


def _mapped(buses: dict[int, int | None], bus: int) -> Any:
    """The after-side index of a before-side bus; an unmatched bus keeps a key of its own."""
    target = buses.get(bus)
    return f"unmapped{bus}" if target is None else target


def _per_bus(frame, getter, buses: dict[int, int | None] | None) -> dict[Any, float]:
    totals: dict[Any, float] = defaultdict(float)
    for _, row in frame.iterrows():
        bus = int(row.bus)
        value = getter(row)
        totals[bus if buses is None else _mapped(buses, bus)] += 0.0 if math.isnan(value) else value
    return totals


def _compare_totals(table: str, attribute: str, before: dict, after: dict, note: str) -> dict[str, Any]:
    keys = sorted(set(before) | set(after), key=str)
    keys = [k for k in keys if abs(before.get(k, 0.0)) > 1e-12 or abs(after.get(k, 0.0)) > 1e-12]
    cls, diff = classify([before.get(k, 0.0) for k in keys], [after.get(k, 0.0) for k in keys])
    return _row(table, attribute, "exact" if not keys else cls, diff, len(keys), note)


def compare(before: Any, after: Any) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Attribute rows and element-count rows for one round trip."""
    buses, how = bus_map(before, after)
    mapped = sum(v is not None for v in buses.values())
    attributes, counts = [], []
    for table in TABLES:
        fb, fa = _frame(before, table), _frame(after, table)
        n_before, n_after = (0 if fb is None else len(fb)), (0 if fa is None else len(fa))
        if n_before == 0 and n_after == 0:
            continue
        counts.append({"table": table, "n_before": n_before, "n_after": n_after})
        if n_before == 0:
            continue
        quantities = injection_quantities(table) if table in INJECTION_TABLES else element_quantities(table)
        if n_after == 0:
            attributes += [_row(table, q, "not_representable", None, 0) for q in quantities]
            continue
        if table == "bus":
            pairs = [(b, a) for b, a in buses.items() if a is not None]
            attributes += _compare_pairs(table, fb, fa, pairs, f"bus map by {how}, {mapped}/{len(buses)} mapped")
        elif table in BRANCH_TABLES:
            ends = BRANCH_TABLES[table]
            pairs, note = match_branches(fb, fa, ends, buses)
            attributes += _compare_pairs(table, fb, fa, pairs, f"by {note}, {len(pairs)}/{n_before} matched")
            if pairs:
                same = [tuple(buses.get(int(fb.loc[ib][e])) for e in ends) == tuple(int(fa.loc[ia][e]) for e in ends)
                        for ib, ia in pairs]
                attributes.append(_row(table, "end_buses", "exact" if all(same) else "changed",
                                       None, len(pairs), "oriented end buses through the bus map"))
        elif table in NODE_TABLES:
            pairs = match_nodes(fb, fa, buses)
            note = f"by bus, {len(pairs)}/{n_before} matched"
            attributes += _compare_pairs(table, fb, fa, pairs, note) if pairs else \
                [_row(table, q, "not_compared", None, 0, note) for q in quantities]
            if table == "gen" and "slack" in fb.columns and pairs:
                vb = [bool(_get(fb.loc[ib], "slack", False)) for ib, _ in pairs]
                va = [bool(_get(fa.loc[ia], "slack", False)) for _, ia in pairs]
                attributes.append(_row(table, "slack", *classify(vb, va), len(pairs), note))
        elif table in INJECTION_TABLES:
            complete = all(buses.get(int(b)) is not None for b in fb.bus.values)
            for name, getter in quantities.items():
                before_totals, after_totals = _per_bus(fb, getter, buses), _per_bus(fa, getter, None)
                if complete:
                    attributes.append(_compare_totals(table, name, before_totals, after_totals, "per-bus totals"))
                else:
                    attributes.append(_compare_totals(table, name, {"system": sum(before_totals.values())},
                                                      {"system": sum(after_totals.values())},
                                                      "system total (bus map incomplete)"))
        elif table == "switch":
            pairs = list(zip(fb.index, fa.index)) if n_before == n_after else []
            attributes += _compare_pairs(table, fb, fa, pairs, "by position") if pairs else \
                [_row(table, q, "not_compared", None, 0, "switch count changed") for q in quantities]
    inj_b = {_mapped(buses, b): v for b, v in bus_injection(before).items()}
    inj_a = bus_injection(after)
    if any(isinstance(k, str) for k in inj_b):  # bus map incomplete: compare the system totals
        inj_b = {"system": tuple(sum(v[i] for v in inj_b.values()) for i in range(2))}
        inj_a = {"system": tuple(sum(v[i] for v in inj_a.values()) for i in range(2))}
    for i, attribute in enumerate(("p_mw", "q_mvar")):
        attributes.append(_compare_totals("bus_injection", attribute, {k: v[i] for k, v in inj_b.items()},
                                          {k: v[i] for k, v in inj_a.items()}, "all injection tables per bus"))
    return attributes, counts


def routes() -> dict[str, tuple[bool, Callable[[Any, Path], Any]]]:
    """route -> (unbalanced, roundtrip(case, workdir) -> pandapower net after the round trip).

    PowerModels (balanced) is export-only in pmc and has no round trip."""
    from powermodelconverter.core.pandapower_backend import PandapowerAdapter

    def to_net(case):
        return PandapowerAdapter().to_net(case)

    def matpower(case, d):
        from powermodelconverter.exporters.matpower import MatpowerExportAdapter
        from powermodelconverter.importers.matpower import MatpowerImportAdapter

        return to_net(MatpowerImportAdapter().import_case(MatpowerExportAdapter().export_case(case, d / "c.m")))

    def pypsa(case, d):
        from powermodelconverter.importers.pypsa import PypsaAdapter, PypsaImportAdapter

        return to_net(PypsaImportAdapter().import_case(PypsaAdapter().export_netcdf(case, d / "c.nc")))

    def opendss(case, d):
        from powermodelconverter.exporters.opendss import OpenDSSExportAdapter
        from powermodelconverter.importers.opendss import OpenDSSImportAdapter

        path = OpenDSSExportAdapter().export_case(case, d / "c.dss", from_hub=True)
        return to_net(OpenDSSImportAdapter().import_case(path))

    def cgmes(case, d):
        from powermodelconverter.exporters.cgmes import CGMESExportAdapter
        from powermodelconverter.importers.cgmes import CGMESImportAdapter

        return to_net(CGMESImportAdapter().import_case(CGMESExportAdapter().export_case(case, d / "c.zip")))

    def pmd(case, d):
        from powermodelconverter.exporters.powermodels_distribution import PowerModelsDistributionAdapter
        from powermodelconverter.importers.powermodels_distribution import PowerModelsDistributionImportAdapter

        path = PowerModelsDistributionAdapter().export_input(case, d / "c.dss", from_hub=True)
        return to_net(PowerModelsDistributionImportAdapter().import_case(path))

    def pandapower_json(case, d):
        from powermodelconverter.importers.pandapower_json import PandapowerImportAdapter

        return to_net(PandapowerImportAdapter().import_case(PandapowerAdapter().export_json(case, d / "c.json")))

    return {"pandapower_json": (False, pandapower_json), "matpower": (False, matpower), "pypsa": (False, pypsa),
            "opendss": (False, opendss), "cgmes": (False, cgmes), "opendss_3ph": (True, opendss),
            "powermodelsdistribution": (True, pmd)}


CASES = ("core_bal_ring_4bus", "case9", "case14_ieee", "example_multivoltage", "cgmes_smallgrid",
         "core_unb_radial_loads", "core_unb_branch_loads")


def cases() -> list[tuple[str, bool, Callable[[], Any]]]:
    from experiments.fault_injection.campaign.cases import default_cases

    return [(c.case_id, c.unbalanced, c.build) for c in default_cases() if c.case_id in CASES]


def run(out: Path) -> None:
    from powermodelconverter.core.model import CanonicalCase

    attribute_rows, count_rows = [], []
    with tempfile.TemporaryDirectory(prefix="pmc_roundtrip_") as tmp:
        for route, (route_unbalanced, roundtrip) in routes().items():
            for case_id, unbalanced, build in cases():
                if unbalanced != route_unbalanced:
                    continue
                workdir = Path(tmp) / f"{route}_{case_id}"
                workdir.mkdir(parents=True)
                before = build()
                case = CanonicalCase.from_pandapower(case_id=case_id, source_format="pandapower", net=before)
                try:
                    after = roundtrip(case, workdir)
                except Exception as exc:  # noqa: BLE001 - a refused route is a result
                    count_rows.append({"route": route, "case": case_id, "table": "*", "n_before": None,
                                       "n_after": None, "note": f"refused: {type(exc).__name__}: {exc}"[:240]})
                    continue
                attributes, counts = compare(before, after)
                attribute_rows += [{"route": route, "case": case_id, **row} for row in attributes]
                count_rows += [{"route": route, "case": case_id, **row} for row in counts]
    write_csv(attribute_rows, out / "attribute_roundtrip.csv")
    write_csv(count_rows, out / "element_counts.csv")
    write_matrix(attribute_rows, count_rows, out / "hub_preservation_matrix.md")


def worst_classes(attribute_rows: list[dict[str, Any]]) -> tuple[dict[tuple[str, str], str], list[str]]:
    """Worst class per (table.attribute, route) over the cases, and the routes in order of appearance."""
    worst: dict[tuple[str, str], str] = {}
    routes_seen: list[str] = []
    for row in attribute_rows:
        key, route = f"{row['table']}.{row['attribute']}", row["route"]
        if route not in routes_seen:
            routes_seen.append(route)
        current = worst.get((key, route))
        # a case that could not be compared does not hide what the other cases measured
        if current is None or current == "not_compared" or (
                row["class"] != "not_compared" and ORDER.index(row["class"]) < ORDER.index(current)):
            worst[(key, route)] = row["class"]
    return worst, routes_seen


def write_matrix(attribute_rows: list[dict[str, Any]], count_rows: list[dict[str, Any]], path: Path) -> None:
    worst, routes_seen = worst_classes(attribute_rows)
    keys = sorted({k for k, _ in worst})
    lines = ["# Hub preservation matrix", "",
             "Worst class over the cases per attribute and route (pandapower -> tool -> pandapower). "
             "`-`: attribute not present in the cases of that route. Injections are per-bus totals. "
             "`not_compared` only where no case of the route could be put in correspondence.", "",
             "| attribute | " + " | ".join(routes_seen) + " |", "|---|" + "---|" * len(routes_seen)]
    for key in keys:
        lines.append(f"| {key} | " + " | ".join(worst.get((key, r), "-") for r in routes_seen) + " |")
    lines += ["", "## Cases per route", ""]
    by_route: dict[str, list[str]] = defaultdict(list)
    for r in count_rows:
        if r["case"] not in by_route[r["route"]]:
            by_route[r["route"]].append(r["case"])
    lines += [f"- {route}: " + ", ".join(cs) for route, cs in by_route.items()]
    refused = [r for r in count_rows if r.get("table") == "*"]
    if refused:
        lines += ["", "## Round trips refused by the exporter or importer", ""]
        lines += [f"- {r['route']} / {r['case']}: {r['note']}" for r in refused]
    lines += ["", "## Element counts that changed", ""]
    lines += [f"- {r['route']} / {r['case']}: {r['table']} {r['n_before']} -> {r['n_after']}"
              for r in count_rows if r.get("table") != "*" and r["n_before"] != r["n_after"]]
    path.write_text("\n".join(lines) + "\n")


def write_csv(rows: list[dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    columns: list[str] = []
    for row in rows:
        columns += [key for key in row if key not in columns]
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns or ["empty"])
        writer.writeheader()
        writer.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "results/study/attributes")
    args = parser.parse_args(argv)
    run(args.out)
    return 0


__all__ = ["bus_injection", "bus_map", "classify", "compare", "match_branches", "worst_classes"]

if __name__ == "__main__":
    raise SystemExit(main())
