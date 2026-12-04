"""Name-keyed, Kron-reduced admittance-matrix (Y-bus) comparison.

    dY_rel = max_{i,j in union of nonzero pattern} |Y_ij - Y*_ij| / max(|Y*_ij|, y_floor)
    y_floor = 1e-6 * max_ij |Y*_ij|

Both matrices are reduced to the nodes that exist by name on both sides,

    Y_red = Y_kk - Y_ke Y_ee^-1 Y_ek,

so auxiliary nodes (3W star points, xward and open-switch buses, OpenDSS
source buses, PMD virtual nodes) drop out exactly instead of being matched.
The full complex matrix is compared, not its symmetric part: a phase shifter
makes Y non-symmetric, and that asymmetry is what reveals a shift-sign error.

Also recorded: dY_abs, the structural count n_struct (entries that are nonzero
on one side and zero on the other; any value > 0 fails), separate diagonal and
off-diagonal relative errors, and the node pair of the maximum.

Shunt metric: dY_shunt_rel, the
relative error of the row sums of the reduced matrix, i.e. of the effective
shunt admittance to ground at each node,

    dY_shunt_rel = max_i |sum_j Y_ij - sum_j Y*_ij| / max(|sum_j Y*_ij|, y_floor).

A diagonal entry is dominated by the series admittances, so a 20 % error in
line charging moves dY_rel by only ~1e-6 on a 110 kV line; the row sum isolates
it. (Found on the OpenDSS export written without a base frequency, which
OpenDSS then solves at 60 Hz.)
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np
import scipy.sparse as sp
import scipy.sparse.linalg as spla

from powermodelconverter.checks.state import NamedAdmittance

Y_FLOOR_FRACTION = 1e-6
DENSE_LIMIT = 4000


class KronReductionError(RuntimeError):
    pass


def _drop_disconnected(matrix: sp.csc_matrix, nodes: list[str]) -> tuple[sp.csc_matrix, list[str], list[str]]:
    """Remove nodes whose row and column are entirely zero (isolated buses)."""
    absolute = abs(matrix)
    activity = np.asarray(absolute.sum(axis=0)).ravel() + np.asarray(absolute.sum(axis=1)).ravel()
    keep = np.flatnonzero(activity > 0)
    dropped = [nodes[i] for i in range(len(nodes)) if activity[i] == 0]
    return matrix[keep][:, keep].tocsc(), [nodes[i] for i in keep], dropped


def kron_reduce(matrix: sp.spmatrix, nodes: list[str], keep: list[str]) -> np.ndarray:
    """Eliminate every node not in ``keep``; return the dense reduced matrix in ``keep`` order."""
    index = {name: i for i, name in enumerate(nodes)}
    missing = [name for name in keep if name not in index]
    if missing:
        raise KronReductionError(f"nodes to keep are not in the matrix: {missing[:5]}")
    k = np.array([index[name] for name in keep], dtype=int)
    keep_set = set(k.tolist())
    e = np.array([i for i in range(len(nodes)) if i not in keep_set], dtype=int)
    csc = sp.csc_matrix(matrix)
    y_kk = csc[k][:, k].toarray()
    if e.size == 0:
        return y_kk
    y_ke = csc[k][:, e]
    y_ek = csc[e][:, k]
    y_ee = csc[e][:, e]
    try:
        if e.size <= DENSE_LIMIT:
            solved = np.linalg.solve(y_ee.toarray(), y_ek.toarray())
        else:
            solved = spla.splu(y_ee.tocsc()).solve(y_ek.toarray())
    except (np.linalg.LinAlgError, RuntimeError) as exc:
        raise KronReductionError(f"Y_ee is singular ({e.size} eliminated nodes): {exc}") from exc
    return y_kk - (y_ke @ solved if sp.issparse(y_ke) else y_ke.dot(solved))


@dataclass(slots=True)
class AdmittanceComparison:
    dY_rel: float
    dY_abs: float
    dY_diag_rel: float
    dY_offdiag_rel: float
    n_struct: int
    n_common_nodes: int
    n_eliminated_reference: int
    n_eliminated_candidate: int
    argmax: tuple[str, str] | None
    y_floor: float
    struct_examples: list[tuple[str, str]]
    dY_shunt_rel: float = 0.0
    shunt_argmax: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "dY_rel": self.dY_rel,
            "dY_abs": self.dY_abs,
            "dY_diag_rel": self.dY_diag_rel,
            "dY_offdiag_rel": self.dY_offdiag_rel,
            "n_struct": self.n_struct,
            "n_common_nodes": self.n_common_nodes,
            "n_eliminated_reference": self.n_eliminated_reference,
            "n_eliminated_candidate": self.n_eliminated_candidate,
            "dY_argmax": list(self.argmax) if self.argmax else None,
            "y_floor": self.y_floor,
            "struct_examples": [list(pair) for pair in self.struct_examples],
            "dY_shunt_rel": self.dY_shunt_rel,
            "dY_shunt_argmax": self.shunt_argmax,
        }


def compare_admittance(reference: NamedAdmittance, candidate: NamedAdmittance) -> AdmittanceComparison:
    ref_matrix, ref_nodes, _ = _drop_disconnected(reference.matrix, reference.nodes)
    cand_matrix, cand_nodes, _ = _drop_disconnected(candidate.matrix, candidate.nodes)
    common = sorted(set(ref_nodes) & set(cand_nodes))
    if not common:
        raise KronReductionError("no node exists by name on both sides")
    y_ref = kron_reduce(ref_matrix, ref_nodes, common)
    y_cand = kron_reduce(cand_matrix, cand_nodes, common)

    y_floor = Y_FLOOR_FRACTION * float(np.max(np.abs(y_ref))) if y_ref.size else 0.0
    nonzero_ref = np.abs(y_ref) > y_floor
    nonzero_cand = np.abs(y_cand) > y_floor
    pattern = nonzero_ref | nonzero_cand
    structural = nonzero_ref ^ nonzero_cand

    diff = np.abs(y_cand - y_ref)
    rel = np.where(pattern, diff / np.maximum(np.abs(y_ref), y_floor), 0.0)
    diag_mask = np.eye(len(common), dtype=bool)
    flat = int(np.argmax(rel)) if rel.size else 0
    i, j = divmod(flat, len(common)) if rel.size else (0, 0)
    struct_idx = np.argwhere(structural)[:10]
    shunt_ref = y_ref.sum(axis=1)
    shunt_cand = y_cand.sum(axis=1)
    shunt_rel = np.abs(shunt_cand - shunt_ref) / np.maximum(np.abs(shunt_ref), max(y_floor, 1e-300))
    shunt_i = int(np.argmax(shunt_rel)) if shunt_rel.size else 0
    return AdmittanceComparison(
        dY_rel=float(rel.max()) if rel.size else 0.0,
        dY_abs=float(diff.max()) if diff.size else 0.0,
        dY_diag_rel=float(rel[diag_mask].max()) if rel.size else 0.0,
        dY_offdiag_rel=float(rel[~diag_mask].max()) if rel.size > 1 else 0.0,
        n_struct=int(structural.sum()),
        n_common_nodes=len(common),
        n_eliminated_reference=len(ref_nodes) - len(common),
        n_eliminated_candidate=len(cand_nodes) - len(common),
        argmax=(common[i], common[j]) if rel.size else None,
        y_floor=y_floor,
        struct_examples=[(common[a], common[b]) for a, b in struct_idx],
        dY_shunt_rel=float(shunt_rel.max()) if shunt_rel.size else 0.0,
        shunt_argmax=common[shunt_i] if shunt_rel.size else None,
    )


__all__ = ["AdmittanceComparison", "KronReductionError", "compare_admittance", "kron_reduce", "Y_FLOOR_FRACTION"]
