"""Branch flows and admittance matrices from external solvers' JSON payloads.

PowerModels.jl (``run_powermodels_pf.jl``) and MATPOWER (``matpower_reference.m``)
both report bus-indexed data. The caller supplies ``bus_names``: the hub bus
name for each tool bus id. Tool buses without a hub name (pandapower's 3W star
points exported as buses, for instance) become auxiliary nodes, which the
comparison eliminates or resolves through.
"""

from __future__ import annotations

from typing import Any, Callable

import numpy as np
import scipy.sparse as sp

from powermodelconverter.checks.state import BranchFlowSet, BranchTerminalFlow, NamedAdmittance


def _namer(bus_names: dict[int, str], prefix: str) -> Callable[[int], str]:
    def name(bus_id: int) -> str:
        return bus_names.get(int(bus_id), f"__{prefix}_aux_{int(bus_id)}")

    return name


def _bus_pair_flows(records: list[dict[str, Any]], name, source: str) -> BranchFlowSet:
    flows: list[BranchTerminalFlow] = []
    for record in records:
        if int(record.get("br_status", 1)) == 0:
            continue
        f_name, t_name = name(record["f_bus"]), name(record["t_bus"])
        element_type = "transformer" if record.get("transformer") else "branch"
        flows.append(BranchTerminalFlow(element_type, None, (f_name, t_name), f_name,
                                        complex(record["pf_mw"], record["qf_mvar"])))
        flows.append(BranchTerminalFlow(element_type, None, (f_name, t_name), t_name,
                                        complex(record["pt_mw"], record["qt_mvar"])))
    return BranchFlowSet(flows=flows, frame="balanced", source=source)


def _triplet_matrix(payload: dict[str, Any], bus_ids: list[int], name, source: str, note: str,
                    one_based: bool) -> NamedAdmittance:
    offset = 1 if one_based else 0
    rows = np.asarray(payload["rows"], dtype=int) - offset
    cols = np.asarray(payload["cols"], dtype=int) - offset
    values = np.asarray(payload["real"], dtype=float) + 1j * np.asarray(payload["imag"], dtype=float)
    n = len(bus_ids)
    matrix = sp.csc_matrix((values, (rows, cols)), shape=(n, n))
    return NamedAdmittance(matrix=matrix, nodes=[name(b) for b in bus_ids], frame="balanced",
                           source=source, transformer_model="pi", notes=[note])


def powermodels_state(payload: dict[str, Any], bus_names: dict[int, str]):
    from powermodelconverter.checks.state import ToolState

    name = _namer(bus_names, "pm")
    state = ToolState(source="powermodels")
    branch_flows = payload.get("branch_flows") or {}
    records = [branch_flows[key] for key in sorted(branch_flows, key=int)]
    if records:
        state.branch_flows = _bus_pair_flows(records, name, "powermodels")
    else:
        state.na_reasons["branch_flows"] = "PowerModels payload carries no branch flows"
    admittance = payload.get("admittance")
    if admittance and "error" not in admittance:
        state.admittance = _triplet_matrix(admittance, [int(b) for b in admittance["idx_to_bus"]], name,
                                           "powermodels", "PowerModels.calc_admittance_matrix (pi model, per unit)",
                                           one_based=True)
    else:
        reason = (admittance or {}).get("error", "PowerModels payload carries no admittance matrix")
        state.na_reasons["admittance"] = f"PowerModels: {reason}"[:300]
    return state


def matpower_state(payload: dict[str, Any], bus_names: dict[int, str]):
    from powermodelconverter.checks.state import ToolState

    name = _namer(bus_names, "mp")
    state = ToolState(source="matpower")
    records = payload.get("branch") or []
    if records:
        state.branch_flows = _bus_pair_flows(records, name, "matpower")
    else:
        state.na_reasons["branch_flows"] = "MATPOWER payload carries no branch flows"
    admittance = payload.get("ybus")
    if admittance:
        state.admittance = _triplet_matrix(admittance, [int(b) for b in admittance["bus_ids"]], name,
                                           "matpower", "MATPOWER makeYbus on ext2int(case) (pi model, per unit)",
                                           one_based=True)
    else:
        state.na_reasons["admittance"] = "MATPOWER payload carries no admittance matrix"
    return state


__all__ = ["matpower_state", "powermodels_state"]
