"""Per-terminal branch-flow comparison.

    dS_br     = max_{b,t} |S_bt - S*_bt|                        [MVA]
    dS_br_rel = max_{b,t} |S_bt - S*_bt| / max(|S*_bt|, S_floor),  S_floor = 1e-3 max|S*|
    dP_loss   = |sum losses - sum losses*|                       [MW]

``*`` marks the reference side.

Matching. Tools disagree on branch names, on branch orientation and on how a
three-winding transformer is represented (one element, or three two-winding
branches around an internal star bus). Terminals are therefore matched on a
topological key built from *named* buses only:

    (terminal bus, phase, set of named buses at the other end(s), parallel index)

A bus that exists on one side only (a star point, an xward or open-switch
auxiliary bus, an OpenDSS source bus) is an auxiliary node. The "other end" of a
branch that runs into auxiliary nodes is replaced by the named buses reachable
through them, so a 3W transformer and its star expansion get the same keys.
Terminals sitting on an auxiliary node are not compared (they have no partner).

Within a group of parallel branches with the same key, branches are paired by
name when both sides carry the same set of unique names, by the sorted names when
both sides are named differently, and by order of appearance when one side has no
names (the exporters keep pandapower's element order). Where names are not
unique (two parallel lines with the same name), the branches are paired by the
smallest total flow difference: neither side distinguishes them. A terminal without a
partner on the other side fails the check, as an empty bus key does for dV.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Any

from powermodelconverter.checks.state import BranchFlowSet, BranchTerminalFlow

S_FLOOR_FRACTION = 1e-3

Key = tuple[str, str | None, frozenset[str]]


@dataclass(slots=True)
class BranchFlowComparison:
    dS_br: float
    dS_br_rel: float
    dP_loss: float
    n_branch_points: int
    n_unmatched_reference: int
    n_unmatched_candidate: int
    argmax: dict[str, Any] | None
    unmatched_examples: list[str]

    def as_dict(self) -> dict[str, Any]:
        return {
            "dS_br": self.dS_br,
            "dS_br_rel": self.dS_br_rel,
            "dP_loss": self.dP_loss,
            "n_branch_points": self.n_branch_points,
            "n_unmatched_reference": self.n_unmatched_reference,
            "n_unmatched_candidate": self.n_unmatched_candidate,
            "argmax": self.argmax,
            "unmatched_examples": self.unmatched_examples,
        }


def _aux_resolver(flows: list[BranchTerminalFlow], named: set[str]):
    """Map an auxiliary bus to the named buses reachable through auxiliary nodes."""
    adjacency: dict[str, set[str]] = defaultdict(set)
    for flow in flows:
        for bus in flow.buses:
            adjacency[bus].update(b for b in flow.buses if b != bus)
    cache: dict[str, frozenset[str]] = {}

    def resolve(bus: str) -> frozenset[str]:
        if bus in named:
            return frozenset({bus})
        if bus in cache:
            return cache[bus]
        seen = {bus}
        stack = [bus]
        reached: set[str] = set()
        while stack:
            node = stack.pop()
            for neighbour in adjacency[node]:
                if neighbour in seen:
                    continue
                seen.add(neighbour)
                if neighbour in named:
                    reached.add(neighbour)
                else:
                    stack.append(neighbour)
        cache[bus] = frozenset(reached)
        return cache[bus]

    return resolve


def _group(flow_set: BranchFlowSet, named: set[str]) -> dict[Key, list[list[BranchTerminalFlow]]]:
    """Group terminal flows by key; each group is a list of branches (in pairing order)."""
    resolve = _aux_resolver(flow_set.flows, named)
    # Collect terminals per (branch identity, key) first, so that the parallel
    # index is assigned per branch, not per terminal.
    per_key: dict[Key, dict[tuple[str, str | None, int], BranchTerminalFlow]] = defaultdict(dict)
    order: dict[Key, list[tuple[str, str | None, int]]] = defaultdict(list)
    for position, flow in enumerate(flow_set.flows):
        if flow.terminal_bus not in named:
            continue
        far: set[str] = set()
        for bus in flow.buses:
            if bus == flow.terminal_bus:
                continue
            far.update(resolve(bus))
        far.discard(flow.terminal_bus)
        key: Key = (flow.terminal_bus, flow.phase, frozenset(far))
        identity = (flow.element_type, flow.name, position if flow.name is None else -1)
        if identity in per_key[key]:
            # Same element, same key, twice (e.g. both terminals on the same
            # named bus): keep both by disambiguating on position.
            identity = (flow.element_type, flow.name, position)
        per_key[key][identity] = flow
        order[key].append(identity)
    grouped: dict[Key, list[list[BranchTerminalFlow]]] = {}
    for key, members in per_key.items():
        grouped[key] = [[members[identity]] for identity in order[key]]
    return grouped


def _closest_pairing(reference: list[BranchTerminalFlow], candidate: list[BranchTerminalFlow]):
    """Pairs with the smallest total |S - S*| (exhaustive up to 7 branches, greedy beyond)."""
    import itertools

    n = len(reference)
    if n <= 7:
        best = min(itertools.permutations(range(n)),
                   key=lambda perm: sum(abs(candidate[j].s_mva - reference[i].s_mva) for i, j in enumerate(perm)))
        return [(reference[i], candidate[j]) for i, j in enumerate(best)]
    remaining = list(range(n))
    pairs = []
    for flow in reference:
        j = min(remaining, key=lambda k: abs(candidate[k].s_mva - flow.s_mva))
        remaining.remove(j)
        pairs.append((flow, candidate[j]))
    return pairs


def _pair(reference: list[list[BranchTerminalFlow]], candidate: list[list[BranchTerminalFlow]]):
    ref_flows = [group[0] for group in reference]
    cand_flows = [group[0] for group in candidate]
    ref_names = [flow.name for flow in ref_flows]
    cand_names = [flow.name for flow in cand_flows]
    if (
        all(ref_names)
        and all(cand_names)
        and len(set(ref_names)) == len(ref_names)
        and set(ref_names) == set(cand_names)
    ):
        by_name = {flow.name: flow for flow in cand_flows}
        return [(flow, by_name[flow.name]) for flow in ref_flows], [], []
    ambiguous = (len(set(ref_names)) < len(ref_names) or len(set(cand_names)) < len(cand_names))
    if ambiguous and len(ref_flows) == len(cand_flows):
        # Parallel branches that names cannot tell apart (duplicate names, e.g.
        # two lines both called "89-92"): neither side identifies them, and a
        # re-import may list them in another order. Pair them so that the total
        # flow difference is smallest.
        return _closest_pairing(ref_flows, cand_flows), [], []
    if all(ref_names) and all(cand_names):
        # Both sides named, but differently (a tool renamed the branches):
        # pair in the order of the sorted names.
        ref_flows = sorted(ref_flows, key=lambda flow: flow.name)
        cand_flows = sorted(cand_flows, key=lambda flow: flow.name)
    # Otherwise one side has no names: pair in order of appearance. The
    # exporters keep pandapower's element order, so this is the element order.
    n = min(len(ref_flows), len(cand_flows))
    return list(zip(ref_flows[:n], cand_flows[:n])), ref_flows[n:], cand_flows[n:]


SOURCE_BUS_SUFFIX = "__vsource"


def network_flows(flow_set: BranchFlowSet) -> BranchFlowSet:
    """``flow_set`` without the branches that model a source's internal impedance.

    An importer represents a non-ideal source (e.g. an OpenDSS Vsource) as an ideal
    external grid on an internal bus ``<bus>__vsource`` behind a branch carrying the
    source impedance. That branch belongs to the source, not to the network: the
    source tool reports no flow for it, and the slack power already covers it."""
    flows = [flow for flow in flow_set.flows if not any(bus.endswith(SOURCE_BUS_SUFFIX) for bus in flow.buses)]
    if len(flows) == len(flow_set.flows):
        return flow_set
    return BranchFlowSet(flows=flows, frame=flow_set.frame, source=flow_set.source,
                         notes=[*flow_set.notes, "source-impedance branches left out"])


def compare_branch_flows(reference: BranchFlowSet, candidate: BranchFlowSet) -> BranchFlowComparison:
    reference, candidate = network_flows(reference), network_flows(candidate)
    ref_buses = {bus for flow in reference.flows for bus in flow.buses}
    cand_buses = {bus for flow in candidate.flows for bus in flow.buses}
    named = ref_buses & cand_buses
    ref_groups = _group(reference, named)
    cand_groups = _group(candidate, named)

    s_max = max((abs(flow.s_mva) for flow in reference.flows), default=0.0)
    s_floor = max(S_FLOOR_FRACTION * s_max, 1e-12)

    worst_abs = 0.0
    worst_rel = 0.0
    argmax: dict[str, Any] | None = None
    compared = 0
    unmatched_ref = 0
    unmatched_cand = 0
    examples: list[str] = []

    for key in sorted(set(ref_groups) | set(cand_groups), key=lambda k: (k[0], k[1] or "", sorted(k[2]))):
        pairs, left_ref, left_cand = _pair(ref_groups.get(key, []), cand_groups.get(key, []))
        for ref_flow, cand_flow in pairs:
            delta = abs(cand_flow.s_mva - ref_flow.s_mva)
            compared += 1
            rel = delta / max(abs(ref_flow.s_mva), s_floor)
            worst_rel = max(worst_rel, rel)
            if delta >= worst_abs:
                worst_abs = delta
                argmax = {
                    "terminal_bus": key[0],
                    "phase": key[1],
                    "far_end": sorted(key[2]),
                    "reference_element": f"{ref_flow.element_type}:{ref_flow.name}",
                    "candidate_element": f"{cand_flow.element_type}:{cand_flow.name}",
                    "s_reference_mva": [ref_flow.s_mva.real, ref_flow.s_mva.imag],
                    "s_candidate_mva": [cand_flow.s_mva.real, cand_flow.s_mva.imag],
                }
        for flow in left_ref:
            unmatched_ref += 1
            if len(examples) < 10:
                examples.append(f"reference {flow.element_type}:{flow.name} at {key[0]}{'.' + key[1] if key[1] else ''}")
        for flow in left_cand:
            unmatched_cand += 1
            if len(examples) < 10:
                examples.append(f"candidate {flow.element_type}:{flow.name} at {key[0]}{'.' + key[1] if key[1] else ''}")

    return BranchFlowComparison(
        dS_br=worst_abs,
        dS_br_rel=worst_rel,
        dP_loss=abs(candidate.total_losses_mw - reference.total_losses_mw),
        n_branch_points=compared,
        n_unmatched_reference=unmatched_ref,
        n_unmatched_candidate=unmatched_cand,
        argmax=argmax,
        unmatched_examples=examples,
    )


__all__ = ["BranchFlowComparison", "compare_branch_flows", "S_FLOOR_FRACTION"]
