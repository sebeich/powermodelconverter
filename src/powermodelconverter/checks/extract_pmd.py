"""Branch flows and admittance matrix from PowerModelsDistribution's payload.

``run_powermodels_distribution_pf.jl`` adds two fields to its JSON output:

``branch_flows``
    per-conductor kW/kvar into each line, switch and transformer terminal of
    the ENGINEERING model (SI solution), with the bus name and terminal of each
    conductor. Terminals 1, 2, 3 are phases a, b, c; others (neutral) are not
    compared.

``admittance``
    Y0 of PMD's native power-flow data (every component except loads and
    generators; the voltage source's internal impedance switched off), indexed
    by (bus name, terminal) of the kron-reduced MATHEMATICAL model, plus PMD's
    integer virtual nodes (transformer internals), which become auxiliary
    nodes. Y0 is per unit on PMD's ``sbase`` (three-phase VA) and each bus's
    phase-to-neutral ``vbase``; the conversion to the hub base is calibrated in
    ``tests/test_checks_tools.py`` against OpenDSS on the same .dss file.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import scipy.sparse as sp

from powermodelconverter.checks.state import (
    BranchFlowSet,
    BranchTerminalFlow,
    NamedAdmittance,
    ToolState,
    normalize_name,
)

_PHASE = {1: "a", 2: "b", 3: "c"}


def _node(record: dict[str, Any]) -> str:
    if "virtual" in record:
        return f"__pmd_virtual_{record['virtual']}"
    bus = normalize_name(record["bus"])
    terminal = int(record["terminal"])
    return f"{bus}.{_PHASE[terminal]}" if terminal in _PHASE else f"{bus}.n{terminal}"


def pmd_state(payload: dict[str, Any], *, hub_base_mva: float, kv_ln_base: dict[str, float] | None = None) -> ToolState:
    """kv_ln_base: hub phase-to-neutral base per bus; PMD's own vbase otherwise."""
    state = ToolState(source="powermodelsdistribution")

    flow_payload = payload.get("branch_flows") or {}
    if "error" in flow_payload or not flow_payload.get("flows"):
        state.na_reasons["branch_flows"] = f"PMD: {flow_payload.get('error', 'payload carries no branch flows')}"[:300]
    else:
        flows: list[BranchTerminalFlow] = []
        for record in flow_payload["flows"]:
            buses = tuple(str(b) for b in record["buses"])
            for terminal, p, q in zip(record["terminals"], record["p_kw"], record["q_kvar"]):
                if int(terminal) not in _PHASE:
                    continue
                flows.append(BranchTerminalFlow(record["element_type"], str(record["name"]), buses,
                                                str(record["bus"]), complex(p, q) / 1000.0,
                                                phase=_PHASE[int(terminal)]))
        state.branch_flows = BranchFlowSet(flows=flows, frame="phase", source="powermodelsdistribution")

    admittance = payload.get("admittance") or {}
    if "error" in admittance or not admittance.get("nodes"):
        state.na_reasons["admittance"] = f"PMD: {admittance.get('error', 'payload carries no admittance matrix')}"[:300]
        return state
    records = admittance["nodes"]
    names = [_node(record) for record in records]
    n = len(names)
    rows = np.asarray(admittance["rows"], dtype=int) - 1
    cols = np.asarray(admittance["cols"], dtype=int) - 1
    values = np.asarray(admittance["real"], dtype=float) + 1j * np.asarray(admittance["imag"], dtype=float)
    y_pmd = sp.csc_matrix((values, (rows, cols)), shape=(n, n))

    # PMD pu -> Siemens -> hub pu, on real (bus) nodes. PMD's per-unit system
    # uses z_base = vbase^2 / sbase per phase (vbase phase-to-neutral, sbase NOT
    # divided by three; calibrated against OpenDSS, a factor 3 off otherwise):
    #   Y_S = Y_pmd * sbase / (vbase_i vbase_j)
    # and the hub phase-frame pu is Y_S * V_i V_j / (S_base_hub / 3).
    # Virtual nodes keep factor 1: they are eliminated, and a diagonal scaling of
    # eliminated nodes does not change the Kron-reduced matrix.
    pmd_v = np.array([float(r.get("vbase_v", 0.0)) / 1000.0 if "virtual" not in r else 1.0 for r in records])
    hub_v = pmd_v.copy()
    if kv_ln_base:
        lookup = {normalize_name(k): float(v) for k, v in kv_ln_base.items()}
        for i, record in enumerate(records):
            if "virtual" not in record and normalize_name(record["bus"]) in lookup:
                hub_v[i] = lookup[normalize_name(record["bus"])]
    sbase_mva = float(admittance["sbase_va"]) / 1e6
    ratio = hub_v / pmd_v
    scale = sp.diags(ratio)
    y_hub = (scale @ y_pmd @ scale) * (3.0 * sbase_mva / float(hub_base_mva))
    state.admittance = NamedAdmittance(
        matrix=sp.csc_matrix(y_hub), nodes=names, frame="phase", source="powermodelsdistribution",
        transformer_model="native (PMD virtual nodes)",
        notes=[f"PowerFlowData.Y0, virtual source branch disabled ({admittance.get('disabled')}); "
               f"pu on PMD sbase {sbase_mva:g} MVA rescaled to hub S_base {hub_base_mva:g} MVA"],
    )
    return state


__all__ = ["pmd_state"]
