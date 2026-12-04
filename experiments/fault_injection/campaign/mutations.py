"""Defect classes for the hub-level campaign.

Each class enumerates its mutants for a net (element selection x magnitude)
and applies one to a copy of the net. Magnitudes are multiplicative factors
(``MULTIPLICATIVE``) or discrete labels. Scope "G" mutates every eligible
element (a systematic adapter bug), scope "S" one element.

Element sampling for scope S: every eligible element if there are at most
``MAX_SINGLE`` of them, otherwise ``MAX_SINGLE`` drawn without replacement with
a seeded generator, stratified by nominal voltage.
"""

from __future__ import annotations

import copy
import hashlib
import math
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

import numpy as np

MULTIPLICATIVE = (0.5, 0.9, 0.99, 0.999, 1.001, 1.01, 1.1, 2.0, 10.0)
MAX_SINGLE = 20
GLOBAL_SEED = 20261130


@dataclass(frozen=True, slots=True)
class Mutant:
    defect_class: str
    scope: str  # "G" or "S"
    element_table: str
    elements: tuple[Any, ...]  # element indices (empty for whole-net mutations)
    magnitude: Any  # float factor or label
    seed: int | None = None

    @property
    def element_name(self) -> str:
        return "all" if self.scope == "G" else "|".join(str(e) for e in self.elements)


@dataclass(slots=True)
class DefectClass:
    class_id: str
    name: str
    in_scope: bool
    enumerate: Callable[[Any, str], list[Mutant]]
    apply: Callable[[Any, Mutant], None]  # mutates the net in place
    unbalanced_only: bool = False
    balanced_only: bool = False
    notes: str = ""
    reference_edit: Callable[[Any], Any] | None = field(default=None)


class NotApplicable(Exception):
    """The mutation cannot be applied to this net (reason in the message)."""


# --------------------------------------------------------------------------- selection


def stable_seed(*parts: Any) -> int:
    digest = hashlib.sha256("|".join(str(p) for p in parts).encode()).hexdigest()
    return GLOBAL_SEED + int(digest[:8], 16)


def _voltage_of(net: Any, table: str, idx: Any) -> float:
    frame = getattr(net, table)
    for column in ("from_bus", "hv_bus", "bus"):
        if column in frame.columns:
            return float(net.bus.vn_kv.at[int(frame.at[idx, column])])
    return 0.0


def sample_elements(net: Any, table: str, eligible: list[Any], seed: int, limit: int = MAX_SINGLE) -> list[Any]:
    """All eligible elements, or ``limit`` of them drawn per voltage level (seeded)."""
    if len(eligible) <= limit:
        return list(eligible)
    rng = np.random.default_rng(seed)
    by_level: dict[float, list[Any]] = {}
    for idx in eligible:
        by_level.setdefault(round(_voltage_of(net, table, idx), 6), []).append(idx)
    levels = sorted(by_level)
    quota = {level: max(1, round(limit * len(by_level[level]) / len(eligible))) for level in levels}
    while sum(quota.values()) > limit:
        largest = max(quota, key=lambda level: (quota[level], level))
        quota[largest] -= 1
    chosen: list[Any] = []
    for level in levels:
        members = by_level[level]
        picks = rng.choice(len(members), size=min(quota[level], len(members)), replace=False)
        chosen.extend(members[int(i)] for i in sorted(picks))
    return chosen


def in_service(net: Any, table: str) -> list[Any]:
    frame = getattr(net, table, None)
    if frame is None or frame.empty:
        return []
    if "in_service" in frame.columns:
        return list(frame.index[frame.in_service.astype(bool)])
    return list(frame.index)


def _multiplicative(class_id: str, table: str, eligible_fn: Callable[[Any], list[Any]],
                    levels: Iterable[float] = MULTIPLICATIVE, scopes: tuple[str, ...] = ("G", "S")):
    def enumerate_(net: Any, case_id: str) -> list[Mutant]:
        eligible = eligible_fn(net)
        if not eligible:
            return []
        mutants = []
        for magnitude in levels:
            if "G" in scopes:
                mutants.append(Mutant(class_id, "G", table, tuple(eligible), magnitude))
            if "S" in scopes:
                seed = stable_seed(case_id, class_id, table)
                for idx in sample_elements(net, table, eligible, seed):
                    mutants.append(Mutant(class_id, "S", table, (idx,), magnitude, seed))
        return mutants
    return enumerate_


def _discrete(class_id: str, table: str, eligible_fn: Callable[[Any], list[Any]], labels: Iterable[str],
              scopes: tuple[str, ...] = ("G", "S")):
    return _multiplicative(class_id, table, eligible_fn, levels=tuple(labels), scopes=scopes)


def _scale(columns: tuple[str, ...]):
    def apply(net: Any, mutant: Mutant) -> None:
        frame = getattr(net, mutant.element_table)
        for column in columns:
            if column in frame.columns:
                frame.loc[list(mutant.elements), column] = frame.loc[list(mutant.elements), column] * float(mutant.magnitude)
    return apply


# --------------------------------------------------------------------------- eligibility


def lines(net):
    return in_service(net, "line")


def trafos(net):
    return in_service(net, "trafo")


def trafos3w(net):
    return in_service(net, "trafo3w")


def tap_trafos(net):
    frame = net.trafo
    return [i for i in trafos(net) if "tap_step_percent" in frame and not math.isnan(float(frame.at[i, "tap_step_percent"] or math.nan))
            and float(frame.at[i, "tap_step_percent"]) != 0.0]


def shunts(net):
    return in_service(net, "shunt")


def loads(net):
    return in_service(net, "load")


def asym_loads(net):
    return in_service(net, "asymmetric_load")


def gens(net):
    return in_service(net, "gen")


def sgens(net):
    return in_service(net, "sgen")


def switches(net):
    return list(net.switch.index) if hasattr(net, "switch") and not net.switch.empty else []


# --------------------------------------------------------------------------- appliers for discrete classes


def apply_vk_xhl(net: Any, mutant: Mutant) -> None:
    """D07: reactance written as impedance magnitude ("x_as_z") or the inverse ("z_as_x")."""
    frame = net.trafo
    for idx in mutant.elements:
        vk, vkr = float(frame.at[idx, "vk_percent"]), float(frame.at[idx, "vkr_percent"])
        if mutant.magnitude == "x_as_z":  # the writer took vk for the reactance: x' = vk
            frame.at[idx, "vk_percent"] = math.hypot(vk, vkr)
        else:  # "z_as_x": the reader took the reactance for vk
            frame.at[idx, "vk_percent"] = max(math.sqrt(max(vk**2 - vkr**2, 0.0)), vkr * 1.0001 + 1e-9)


def apply_drop_magnetising(net: Any, mutant: Mutant) -> None:
    frame = getattr(net, mutant.element_table)
    frame.loc[list(mutant.elements), ["i0_percent", "pfe_kw"]] = 0.0


def apply_tap_pos(net: Any, mutant: Mutant) -> None:
    frame = net.trafo
    for idx in mutant.elements:
        current = frame.at[idx, "tap_pos"]
        current = float(current) if current is not None and not (isinstance(current, float) and math.isnan(current)) else float(frame.at[idx, "tap_neutral"] or 0.0)
        frame.at[idx, "tap_pos"] = current + float(mutant.magnitude)


def apply_tap_side(net: Any, mutant: Mutant) -> None:
    frame = net.trafo
    for idx in mutant.elements:
        frame.at[idx, "tap_side"] = "lv" if str(frame.at[idx, "tap_side"]).lower() == "hv" else "hv"


def apply_tap_sign(net: Any, mutant: Mutant) -> None:
    net.trafo.loc[list(mutant.elements), "tap_step_percent"] *= -1.0


def apply_phase_shift(net: Any, mutant: Mutant) -> None:
    frame = getattr(net, mutant.element_table)
    columns = ["shift_degree"] if mutant.element_table == "trafo" else ["shift_mv_degree", "shift_lv_degree"]
    for idx in mutant.elements:
        for column in columns:
            if column not in frame.columns:
                continue
            value = float(frame.at[idx, column] or 0.0)
            if mutant.magnitude == "plus30":
                frame.at[idx, column] = value + 30.0
            elif mutant.magnitude == "sign":
                if value == 0.0:
                    raise NotApplicable("shift is zero: sign flip is an identity")
                frame.at[idx, column] = -value


def apply_vector_group(net: Any, mutant: Mutant) -> None:
    """D12 (unbalanced): Dyn <-> YNyn."""
    frame = net.trafo
    for idx in mutant.elements:
        group = str(frame.at[idx, "vector_group"])
        if group.lower() == "dyn":
            frame.at[idx, "vector_group"], frame.at[idx, "shift_degree"] = "YNyn", 0.0
        elif group.lower() == "ynyn":
            frame.at[idx, "vector_group"], frame.at[idx, "shift_degree"] = "Dyn", 150.0
        else:
            raise NotApplicable(f"vector group {group} not swapped")


def lv_zones(net: Any) -> list[tuple[int, tuple[int, ...]]]:
    """(transformer, LV-side buses reachable through lines without crossing a transformer)."""
    import pandapower.topology as top

    graph = top.create_nxgraph(net, include_trafos=False, include_trafo3ws=False, respect_switches=True)
    import networkx as nx

    zones = []
    for idx in trafos(net):
        lv = int(net.trafo.at[idx, "lv_bus"])
        zone = tuple(sorted(nx.node_connected_component(graph, lv))) if lv in graph else (lv,)
        if net.ext_grid.bus.isin(zone).any():
            continue
        zones.append((idx, zone))
    return zones


def enumerate_voltage_base(net: Any, case_id: str) -> list[Mutant]:
    return [Mutant("D13", "G", "bus", zone, f"zone_of_trafo_{idx}") for idx, zone in lv_zones(net)]


def apply_voltage_base(net: Any, mutant: Mutant) -> None:
    trafo = int(str(mutant.magnitude).rsplit("_", 1)[1])
    hv_kv = float(net.bus.vn_kv.at[int(net.trafo.at[trafo, "hv_bus"])])
    net.bus.loc[list(mutant.elements), "vn_kv"] = hv_kv


def apply_shunt(net: Any, mutant: Mutant) -> None:
    frame = net.shunt
    rows = list(mutant.elements)
    if mutant.magnitude == "sign":
        frame.loc[rows, "q_mvar"] *= -1.0
    elif mutant.magnitude == "dropped":
        frame.loc[rows, "in_service"] = False
    else:
        frame.loc[rows, "q_mvar"] *= float(mutant.magnitude)


def apply_power(columns: tuple[str, ...]):
    def apply(net: Any, mutant: Mutant) -> None:
        frame = getattr(net, mutant.element_table)
        rows = list(mutant.elements)
        factor = -1.0 if mutant.magnitude == "sign" else float(mutant.magnitude)
        for column in columns:
            if column in frame.columns:
                frame.loc[rows, column] = frame.loc[rows, column] * factor
    return apply


def apply_gen_control(net: Any, mutant: Mutant) -> None:
    frame = net.gen
    idx = mutant.elements[0]
    label = mutant.magnitude
    if label in ("vm+0.001", "vm-0.001", "vm+0.01", "vm-0.01"):
        frame.at[idx, "vm_pu"] = float(frame.at[idx, "vm_pu"]) + float(label[2:])
    elif label == "pv_to_pq":
        import pandapower as pp

        q = float(net.res_gen.q_mvar.at[idx]) if "res_gen" in net and idx in net.res_gen.index else 0.0
        pp.create_sgen(net, int(frame.at[idx, "bus"]), p_mw=float(frame.at[idx, "p_mw"]), q_mvar=q,
                       name=f"pq_{frame.at[idx, 'name']}")
        frame.at[idx, "in_service"] = False
    elif label.startswith("qlim_x"):
        factor = float(label[6:])
        for column in ("max_q_mvar", "min_q_mvar"):
            if column in frame.columns:
                frame.at[idx, column] = float(frame.at[idx, column]) * factor
    else:
        raise NotApplicable(label)


def _non_bridging(net: Any, table: str, candidates: list[Any]) -> list[Any]:
    import networkx as nx
    import pandapower.topology as top

    keep = []
    base = top.create_nxgraph(net, respect_switches=True)
    n_components = nx.number_connected_components(base)
    for idx in candidates:
        work = copy.deepcopy(net)
        getattr(work, table).at[idx, "in_service"] = False
        if nx.number_connected_components(top.create_nxgraph(work, respect_switches=True)) == n_components:
            keep.append(idx)
    return keep


def enumerate_drop_duplicate(net: Any, case_id: str) -> list[Mutant]:
    mutants = []
    for table in ("line", "trafo"):
        eligible = _non_bridging(net, table, in_service(net, table))
        seed = stable_seed(case_id, "D18", table)
        for idx in sample_elements(net, table, eligible, seed):
            mutants.append(Mutant("D18", "S", table, (idx,), "dropped", seed))
    seed = stable_seed(case_id, "D18", "line_dup")
    for idx in sample_elements(net, "line", lines(net), seed):
        mutants.append(Mutant("D18", "S", "line", (idx,), "duplicated", seed))
    return mutants


def apply_drop_duplicate(net: Any, mutant: Mutant) -> None:
    frame = getattr(net, mutant.element_table)
    idx = mutant.elements[0]
    if mutant.magnitude == "dropped":
        frame.at[idx, "in_service"] = False
    else:
        new = frame.index.max() + 1
        frame.loc[new] = frame.loc[idx]
        frame.at[new, "name"] = f"{frame.at[idx, 'name']}_dup"


def parallel_pairs(net: Any) -> list[tuple[int, int]]:
    frame = net.line[net.line.in_service.astype(bool)]
    pairs = []
    for key, group in frame.groupby(frame.apply(lambda r: tuple(sorted((int(r.from_bus), int(r.to_bus)))), axis=1)):
        idx = list(group.index)
        for i in range(len(idx)):
            for j in range(i + 1, len(idx)):
                a, b = frame.loc[idx[i]], frame.loc[idx[j]]
                if any(not math.isclose(float(a[c]) * float(a.length_km), float(b[c]) * float(b.length_km))
                       for c in ("r_ohm_per_km", "x_ohm_per_km", "c_nf_per_km")):
                    pairs.append((idx[i], idx[j]))
    return pairs


def add_parallel_pair(net: Any) -> Any:
    """Reference edit for D19 when a case has no parallel pair: duplicate the line with the
    largest loading-independent impedance and scale the copy's parameters by 2."""
    work = copy.deepcopy(net)
    idx = work.line.index[work.line.in_service.astype(bool)][0]
    new = work.line.index.max() + 1
    work.line.loc[new] = work.line.loc[idx]
    for column in ("r_ohm_per_km", "x_ohm_per_km", "c_nf_per_km"):
        work.line.at[new, column] = float(work.line.at[idx, column]) * 2.0
    work.line.at[new, "name"] = f"{work.line.at[idx, 'name']}_parallel"
    return work


def enumerate_parallel_swap(net: Any, case_id: str) -> list[Mutant]:
    return [Mutant("D19", "S", "line", pair, "swap") for pair in parallel_pairs(net)[:MAX_SINGLE]]


def apply_parallel_swap(net: Any, mutant: Mutant) -> None:
    a, b = mutant.elements
    columns = ["r_ohm_per_km", "x_ohm_per_km", "c_nf_per_km", "length_km"]
    values_a, values_b = net.line.loc[a, columns].copy(), net.line.loc[b, columns].copy()
    net.line.loc[a, columns] = values_b.values
    net.line.loc[b, columns] = values_a.values


def enumerate_terminal_swaps(net: Any, case_id: str) -> list[Mutant]:
    mutants = []
    for table, label in (("line", "line_from_to"), ("trafo", "trafo_hv_lv")):
        seed = stable_seed(case_id, "D20", table)
        for idx in sample_elements(net, table, in_service(net, table), seed):
            mutants.append(Mutant("D20", "S", table, (idx,), label, seed))
    load_ids = loads(net)
    seed = stable_seed(case_id, "D20", "load")
    rng = np.random.default_rng(seed)
    pairs = [(load_ids[i], load_ids[j]) for i in range(len(load_ids)) for j in range(i + 1, len(load_ids))
             if net.load.at[load_ids[i], "bus"] != net.load.at[load_ids[j], "bus"]]
    if len(pairs) > MAX_SINGLE:
        pairs = [pairs[int(i)] for i in sorted(rng.choice(len(pairs), size=MAX_SINGLE, replace=False))]
    mutants.extend(Mutant("D20", "S", "load", pair, "load_bus_exchange", seed) for pair in pairs)
    return mutants


def apply_terminal_swap(net: Any, mutant: Mutant) -> None:
    frame = getattr(net, mutant.element_table)
    if mutant.magnitude == "line_from_to":
        idx = mutant.elements[0]
        frame.at[idx, "from_bus"], frame.at[idx, "to_bus"] = frame.at[idx, "to_bus"], frame.at[idx, "from_bus"]
    elif mutant.magnitude == "trafo_hv_lv":
        idx = mutant.elements[0]
        frame.at[idx, "hv_bus"], frame.at[idx, "lv_bus"] = frame.at[idx, "lv_bus"], frame.at[idx, "hv_bus"]
    else:
        a, b = mutant.elements
        frame.at[a, "bus"], frame.at[b, "bus"] = frame.at[b, "bus"], frame.at[a, "bus"]


def apply_per_unit_mixing(net: Any, mutant: Mutant) -> None:
    """D21: per-unit quantities read on the wrong base (S_base = net.sn_mva)."""
    s_base = float(net.sn_mva)
    if mutant.magnitude in ("series_and_charging",):
        for column in ("r_ohm_per_km", "x_ohm_per_km"):
            net.line[column] = net.line[column] / s_base
        for column in ("vk_percent", "vkr_percent"):
            if not net.trafo.empty:
                net.trafo[column] = net.trafo[column] / s_base
    net.line["c_nf_per_km"] = net.line["c_nf_per_km"] * s_base


def apply_phase_assignment(net: Any, mutant: Mutant) -> None:
    """D22: a single-phase load moved to the next phase (a -> b -> c -> a)."""
    frame = net.asymmetric_load
    idx = mutant.elements[0]
    values = [(float(frame.at[idx, f"p_{p}_mw"]), float(frame.at[idx, f"q_{p}_mvar"])) for p in "abc"]
    rotated = [values[2], values[0], values[1]]
    for p, (pv, qv) in zip("abc", rotated):
        frame.at[idx, f"p_{p}_mw"], frame.at[idx, f"q_{p}_mvar"] = pv, qv


def single_phase_loads(net):
    frame = getattr(net, "asymmetric_load", None)
    if frame is None or frame.empty:
        return []
    out = []
    for idx in in_service(net, "asymmetric_load"):
        active = sum(1 for p in "abc" if abs(float(frame.at[idx, f"p_{p}_mw"])) + abs(float(frame.at[idx, f"q_{p}_mvar"])) > 0)
        if active < 3:
            out.append(idx)
    return out


def apply_zero_sequence(net: Any, mutant: Mutant) -> None:
    """D23: r0, x0, c0 x m ("zero") or the mutual part z0 - z1 x m ("mutual")."""
    frame = net.line
    rows = list(mutant.elements)
    label, factor = mutant.magnitude
    if label == "zero":
        for column in ("r0_ohm_per_km", "x0_ohm_per_km", "c0_nf_per_km"):
            frame.loc[rows, column] = frame.loc[rows, column] * factor
    else:
        for z0, z1 in (("r0_ohm_per_km", "r_ohm_per_km"), ("x0_ohm_per_km", "x_ohm_per_km")):
            frame.loc[rows, z0] = frame.loc[rows, z1] + factor * (frame.loc[rows, z0] - frame.loc[rows, z1])


def enumerate_zero_sequence(net: Any, case_id: str) -> list[Mutant]:
    eligible = [i for i in lines(net) if "r0_ohm_per_km" in net.line.columns]
    mutants = []
    for label in ("zero", "mutual"):
        for factor in MULTIPLICATIVE:
            mutants.append(Mutant("D23", "G", "line", tuple(eligible), (label, factor)))
            seed = stable_seed(case_id, "D23", label)
            for idx in sample_elements(net, "line", eligible, seed):
                mutants.append(Mutant("D23", "S", "line", (idx,), (label, factor), seed))
    return mutants if eligible else []


def apply_grounding(net: Any, mutant: Mutant) -> None:
    """D24: source grounding impedance x m (x0/x1 and r0/x0 of the external grid)."""
    factor = float(mutant.magnitude)
    for column in ("x0x_max",):
        if column in net.ext_grid.columns:
            net.ext_grid[column] = net.ext_grid[column] * factor


def enumerate_switches(net: Any, case_id: str) -> list[Mutant]:
    import networkx as nx
    import pandapower.topology as top

    candidates = []
    base_components = nx.number_connected_components(top.create_nxgraph(net, respect_switches=True))
    for idx in switches(net):
        work = copy.deepcopy(net)
        work.switch.at[idx, "closed"] = not bool(work.switch.at[idx, "closed"])
        if nx.number_connected_components(top.create_nxgraph(work, respect_switches=True)) == base_components:
            candidates.append(idx)
    seed = stable_seed(case_id, "D25", "switch")
    return [Mutant("D25", "S", "switch", (idx,), "toggled", seed)
            for idx in sample_elements(net, "switch", candidates, seed)] if candidates else []


def apply_switch(net: Any, mutant: Mutant) -> None:
    idx = mutant.elements[0]
    net.switch.at[idx, "closed"] = not bool(net.switch.at[idx, "closed"])


def apply_non_electrical(net: Any, mutant: Mutant) -> None:
    table, column = mutant.element_table, {"line": "max_i_ka", "gen": "max_p_mw", "poly_cost": "cp1_eur_per_mw"}[mutant.element_table]
    frame = getattr(net, table)
    if column in frame.columns:
        frame[column] = frame[column] * float(mutant.magnitude)


def enumerate_non_electrical(net: Any, case_id: str) -> list[Mutant]:
    mutants = []
    for table in ("line", "gen", "poly_cost"):
        frame = getattr(net, table, None)
        if frame is None or frame.empty:
            continue
        mutants.extend(Mutant("D26", "G", table, tuple(frame.index), m) for m in MULTIPLICATIVE)
    return mutants


# --------------------------------------------------------------------------- registry


def defect_classes() -> list[DefectClass]:
    M = MULTIPLICATIVE
    return [
        DefectClass("D01", "series resistance", True, _multiplicative("D01", "line", lines), _scale(("r_ohm_per_km",))),
        DefectClass("D02", "series reactance", True, _multiplicative("D02", "line", lines), _scale(("x_ohm_per_km",))),
        DefectClass("D03", "line charging", True, _multiplicative("D03", "line", lines), _scale(("c_nf_per_km",))),
        DefectClass("D04", "line length", True, _multiplicative("D04", "line", lines), _scale(("length_km",))),
        DefectClass("D05", "transformer impedance", True, _multiplicative("D05", "trafo", trafos),
                    _scale(("vk_percent",))),
        DefectClass("D05b", "3W transformer impedance", True, _multiplicative("D05b", "trafo3w", trafos3w),
                    _scale(("vk_hv_percent", "vk_mv_percent", "vk_lv_percent"))),
        DefectClass("D06", "transformer resistance", True, _multiplicative("D06", "trafo", trafos),
                    _scale(("vkr_percent",))),
        DefectClass("D07", "vk / XHL confusion", True, _discrete("D07", "trafo", trafos, ("x_as_z", "z_as_x")),
                    apply_vk_xhl),
        DefectClass("D08", "magnetising branch dropped", True,
                    _discrete("D08", "trafo", trafos, ("dropped",)), apply_drop_magnetising),
        DefectClass("D09", "tap position offset", True,
                    _multiplicative("D09", "trafo", tap_trafos, levels=(-2.0, -1.0, 1.0, 2.0)), apply_tap_pos),
        DefectClass("D10", "tap on wrong side", True, _discrete("D10", "trafo", tap_trafos, ("swapped",)),
                    apply_tap_side),
        DefectClass("D11", "tap sign inverted", True, _discrete("D11", "trafo", tap_trafos, ("inverted",)),
                    apply_tap_sign),
        DefectClass("D12", "phase shift", True, _discrete("D12", "trafo", trafos, ("plus30", "sign")),
                    apply_phase_shift, balanced_only=True),
        DefectClass("D12u", "vector group Dyn <-> YNyn", True, _discrete("D12u", "trafo", trafos, ("swapped",)),
                    apply_vector_group, unbalanced_only=True),
        DefectClass("D13", "wrong voltage base (LV zone)", True, enumerate_voltage_base, apply_voltage_base),
        DefectClass("D14", "shunt error", True,
                    _multiplicative("D14", "shunt", shunts, levels=M + ("sign", "dropped")), apply_shunt),
        DefectClass("D15", "load error", True, _multiplicative("D15", "load", loads, levels=M + ("sign",)),
                    apply_power(("p_mw", "q_mvar")), balanced_only=True),
        DefectClass("D15u", "unbalanced load error", True,
                    _multiplicative("D15u", "asymmetric_load", asym_loads, levels=M + ("sign",)),
                    apply_power(("p_a_mw", "q_a_mvar", "p_b_mw", "q_b_mvar", "p_c_mw", "q_c_mvar")),
                    unbalanced_only=True),
        DefectClass("D16", "generation error (gen)", True, _multiplicative("D16", "gen", gens, levels=M + ("sign",)),
                    apply_power(("p_mw",))),
        DefectClass("D16s", "generation error (sgen)", True,
                    _multiplicative("D16s", "sgen", sgens, levels=M + ("sign",)), apply_power(("p_mw", "q_mvar"))),
        DefectClass("D17", "generator control", True,
                    _discrete("D17", "gen", gens, ("vm+0.001", "vm-0.001", "vm+0.01", "vm-0.01", "pv_to_pq",
                                                   "qlim_x0.5", "qlim_x2"), scopes=("S",)),
                    apply_gen_control, balanced_only=True,
                    notes="Q limits inactive at the operating point: expected undetected"),
        DefectClass("D18", "element dropped / duplicated", True, enumerate_drop_duplicate, apply_drop_duplicate),
        DefectClass("D19", "parallel-branch parameter swap", True, enumerate_parallel_swap, apply_parallel_swap,
                    reference_edit=add_parallel_pair),
        DefectClass("D20", "terminal swaps", True, enumerate_terminal_swaps, apply_terminal_swap),
        DefectClass("D21", "per-unit base mixing", True,
                    lambda net, case_id: [Mutant("D21", "G", "line", tuple(lines(net)), label)
                                          for label in ("series_and_charging", "charging_only")] if lines(net) else [],
                    apply_per_unit_mixing, balanced_only=True),
        DefectClass("D22", "phase assignment", True,
                    _discrete("D22", "asymmetric_load", single_phase_loads, ("rotated",), scopes=("S",)),
                    apply_phase_assignment, unbalanced_only=True),
        DefectClass("D23", "zero sequence / mutual coupling", True, enumerate_zero_sequence, apply_zero_sequence,
                    unbalanced_only=True),
        DefectClass("D24", "grounding impedance", True,
                    lambda net, case_id: [Mutant("D24", "G", "ext_grid", tuple(net.ext_grid.index), m)
                                          for m in (0.5, 2.0, 10.0)] if "x0x_max" in net.ext_grid.columns else [],
                    apply_grounding, unbalanced_only=True),
        DefectClass("D25", "switch state", True, enumerate_switches, apply_switch),
        DefectClass("D26", "non-electrical data", False, enumerate_non_electrical, apply_non_electrical,
                    notes="outside the scope of the electrical checks"),
    ]


def applicable_classes(unbalanced: bool) -> list[DefectClass]:
    return [c for c in defect_classes()
            if not (unbalanced and c.balanced_only) and not (not unbalanced and c.unbalanced_only)]


def mutate(net: Any, defect: DefectClass, mutant: Mutant) -> Any:
    work = copy.deepcopy(net)
    defect.apply(work, mutant)
    return work


__all__ = ["DefectClass", "MULTIPLICATIVE", "Mutant", "NotApplicable", "applicable_classes", "defect_classes",
           "mutate", "sample_elements", "stable_seed"]
