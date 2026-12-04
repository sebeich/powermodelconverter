"""Branch flows and admittance matrix from a PyPSA network after ``pf()``.

Flows: ``lines_t.p0/q0/p1/q1`` and ``transformers_t``; p0 is the power
withdrawn from bus0 into the branch, i.e. already "into the branch".

Y-bus: ``sub_network.Y`` of every AC sub-network (built by ``pf()`` through
``calculate_Y``; transformers with model "t" are already converted to their
pi equivalent by ``apply_transformer_t_model``), in bus order
``sub_network.buses_o``. PyPSA per-unit quantities are on a 1 MVA base
(``x_pu = x / v_nom^2`` for lines, ``x / s_nom`` for transformers), so
Y_hub = Y_pypsa / S_base_hub.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import scipy.sparse as sp

from powermodelconverter.checks.state import BranchFlowSet, BranchTerminalFlow, NamedAdmittance, ToolState


def _sub_networks(network: Any):
    table = getattr(network, "sub_networks", None)
    if table is None or len(table) == 0:
        return []
    return list(table["obj"])


def pypsa_state(network: Any, *, hub_base_mva: float, snapshot: Any | None = None) -> ToolState:
    state = ToolState(source="pypsa")
    snapshot = network.snapshots[0] if snapshot is None else snapshot

    flows: list[BranchTerminalFlow] = []
    for component, element_type in (("lines", "line"), ("transformers", "transformer")):
        static = getattr(network, component)
        dynamic = getattr(network, f"{component}_t")
        for name, row in static.iterrows():
            if "active" in row and not bool(row["active"]):
                continue
            buses = (str(row.bus0), str(row.bus1))
            for end, bus in ((0, row.bus0), (1, row.bus1)):
                p = float(dynamic[f"p{end}"].loc[snapshot, name])
                q = float(dynamic[f"q{end}"].loc[snapshot, name])
                flows.append(BranchTerminalFlow(element_type, str(name), buses, str(bus), complex(p, q)))
    state.branch_flows = BranchFlowSet(flows=flows, frame="balanced", source="pypsa")

    blocks: list[sp.csc_matrix] = []
    nodes: list[str] = []
    for sub_network in _sub_networks(network):
        y = getattr(sub_network, "Y", None)
        if y is None:
            sub_network.calculate_Y()
            y = sub_network.Y
        blocks.append(sp.csc_matrix(y))
        nodes.extend(str(bus) for bus in sub_network.buses_o)
    if not blocks:
        state.na_reasons["admittance"] = "PyPSA network has no AC sub-network with an admittance matrix"
        return state
    matrix = sp.block_diag(blocks, format="csc") / float(hub_base_mva)
    state.admittance = NamedAdmittance(
        matrix=matrix,
        nodes=nodes,
        frame="balanced",
        source="pypsa",
        transformer_model="t (converted to pi by PyPSA)",
        notes=[f"PyPSA sub_network.Y (1 MVA base) divided by hub S_base {hub_base_mva} MVA"],
    )
    return state


__all__ = ["pypsa_state"]
