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


_A = np.array([[1, 1, 1], [1, np.exp(-2j * np.pi / 3), np.exp(2j * np.pi / 3)],
               [1, np.exp(2j * np.pi / 3), np.exp(-2j * np.pi / 3)]], dtype=np.complex128)
_A_INV = np.linalg.inv(_A)
SEQUENCES = ("0", "1", "2")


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
    # "nodes": entries of the reduced matrix as named; "sequence": positive and
    # negative sequence of a phase-frame matrix (see compare_admittance).
    comparison_frame: str = "nodes"
    dY_zero_rel: float | None = None
    dY_phase_rel: float | None = None
    frame_note: str | None = None
    # Zero-sequence entries without a transformer at both ends (see compare_admittance).
    dY_zero_line_rel: float | None = None
    zero_line_note: str | None = None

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
            "comparison_frame": self.comparison_frame,
            "dY_zero_rel": self.dY_zero_rel,
            "dY_phase_rel": self.dY_phase_rel,
            "frame_note": self.frame_note,
            "dY_zero_line_rel": self.dY_zero_line_rel,
            "zero_line_note": self.zero_line_note,
        }


def _entry_metrics(y_ref: np.ndarray, y_cand: np.ndarray, labels: list[str],
                   mask: np.ndarray | None = None) -> dict[str, Any]:
    """Entry-wise metrics over ``mask`` (default: every entry), relative to the reference."""
    n = len(labels)
    mask = np.ones((n, n), dtype=bool) if mask is None else mask
    y_floor = Y_FLOOR_FRACTION * float(np.max(np.abs(y_ref[mask]))) if mask.any() else 0.0
    nonzero_ref = (np.abs(y_ref) > y_floor) & mask
    nonzero_cand = (np.abs(y_cand) > y_floor) & mask
    pattern = nonzero_ref | nonzero_cand
    structural = nonzero_ref ^ nonzero_cand
    diff = np.where(mask, np.abs(y_cand - y_ref), 0.0)
    rel = np.where(pattern, diff / np.maximum(np.abs(y_ref), max(y_floor, 1e-300)), 0.0)
    diag = np.eye(n, dtype=bool)
    flat = int(np.argmax(rel)) if rel.size else 0
    i, j = divmod(flat, n) if rel.size else (0, 0)
    return {
        "dY_rel": float(rel.max()) if rel.size else 0.0,
        "dY_abs": float(diff.max()) if diff.size else 0.0,
        "dY_diag_rel": float(rel[diag].max()) if rel.size else 0.0,
        "dY_offdiag_rel": float(rel[~diag].max()) if n > 1 else 0.0,
        "n_struct": int(structural.sum()),
        "argmax": (labels[i], labels[j]) if rel.size else None,
        "y_floor": y_floor,
        "struct_examples": [(labels[a], labels[b]) for a, b in np.argwhere(structural)[:10]],
    }


def _three_phase_buses(nodes: list[str]) -> list[str] | None:
    """Buses in order if every node is ``bus.a/b/c`` and every bus has all three; else None."""
    phases: dict[str, set[str]] = {}
    order: list[str] = []
    for node in nodes:
        bus, dot, phase = node.rpartition(".")
        if not dot or phase not in ("a", "b", "c"):
            return None
        if bus not in phases:
            phases[bus] = set()
            order.append(bus)
        phases[bus].add(phase)
    return order if all(p == {"a", "b", "c"} for p in phases.values()) else None


def _to_sequence(y_abc: np.ndarray, buses: list[str], nodes: list[str]) -> np.ndarray:
    """A^-1 Y_abc A per bus pair, rows/columns ordered (bus, sequence 0/1/2)."""
    index = {node: k for k, node in enumerate(nodes)}
    perm = [index[f"{bus}.{phase}"] for bus in buses for phase in "abc"]
    ordered = y_abc[np.ix_(perm, perm)]
    n = len(buses)
    return np.kron(np.eye(n), _A_INV) @ ordered @ np.kron(np.eye(n), _A)


def compare_admittance(reference: NamedAdmittance, candidate: NamedAdmittance, *,
                       sequence: bool = False) -> AdmittanceComparison:
    """Compare two admittance matrices after Kron reduction to their common nodes.

    sequence=True (phase-frame matrices): when every common node belongs to a
    bus with all three phases, the reduced matrices are transformed to symmetrical
    components and the metrics are taken over the positive- and negative-sequence
    entries. The zero-sequence entries (and the couplings into the zero
    sequence) are reported separately as ``dY_zero_rel``, and the phase-frame
    result as ``dY_phase_rel``. Tools model the zero sequence of transformers
    differently (pandapower's zero-sequence magnetising branch has no OpenDSS
    counterpart), while positive/negative-sequence errors (impedances, taps,
    vector groups) remain fully visible. Otherwise the phase-frame entries are
    compared, with a note.

    ``dY_zero_line_rel`` is the zero-sequence metric without the transformers:
    the entries of the zero-sequence rows and columns (couplings included)
    except those whose two buses are both transformer terminals, i.e. every
    entry a transformer's zero-sequence model contributes to. It needs the
    transformer buses of at least one side (``NamedAdmittance.transformer_buses``)
    and is ``None`` otherwise, or when no such entry exists.
    """
    ref_matrix, ref_nodes, _ = _drop_disconnected(reference.matrix, reference.nodes)
    cand_matrix, cand_nodes, _ = _drop_disconnected(candidate.matrix, candidate.nodes)
    common = sorted(set(ref_nodes) & set(cand_nodes))
    if not common:
        raise KronReductionError("no node exists by name on both sides")
    y_ref = kron_reduce(ref_matrix, ref_nodes, common)
    y_cand = kron_reduce(cand_matrix, cand_nodes, common)

    shunt_ref = y_ref.sum(axis=1)
    shunt_cand = y_cand.sum(axis=1)
    node_metrics = _entry_metrics(y_ref, y_cand, common)
    shunt_rel = np.abs(shunt_cand - shunt_ref) / np.maximum(np.abs(shunt_ref), max(node_metrics["y_floor"], 1e-300))
    shunt_i = int(np.argmax(shunt_rel)) if shunt_rel.size else 0
    shared = {
        "n_common_nodes": len(common),
        "n_eliminated_reference": len(ref_nodes) - len(common),
        "n_eliminated_candidate": len(cand_nodes) - len(common),
        "dY_shunt_rel": float(shunt_rel.max()) if shunt_rel.size else 0.0,
        "shunt_argmax": common[shunt_i] if shunt_rel.size else None,
    }
    if not sequence:
        return AdmittanceComparison(**node_metrics, **shared)

    buses = _three_phase_buses(common)
    if buses is None:
        return AdmittanceComparison(**node_metrics, **shared, dY_phase_rel=node_metrics["dY_rel"],
                                    frame_note="sequence comparison not possible (bus without all three "
                                               "phases); phase-frame entries compared")
    labels = [f"{bus}.{s}" for bus in buses for s in SEQUENCES]
    s_ref = _to_sequence(y_ref, buses, common)
    s_cand = _to_sequence(y_cand, buses, common)
    is_zero = np.array([label.endswith(".0") for label in labels])
    positive_negative = ~is_zero[:, None] & ~is_zero[None, :]
    pn = _entry_metrics(s_ref, s_cand, labels, positive_negative)
    zero = _entry_metrics(s_ref, s_cand, labels, ~positive_negative)
    # Effective shunt of the positive- and negative-sequence networks (row sums
    # over their own columns); the zero-sequence shunt is part of dY_zero_rel.
    pn_rows = np.flatnonzero(~is_zero)
    shunt_ref_pn = (s_ref[np.ix_(pn_rows, pn_rows)]).sum(axis=1)
    shunt_cand_pn = (s_cand[np.ix_(pn_rows, pn_rows)]).sum(axis=1)
    shunt_floor = max(pn["y_floor"], 1e-300)
    shunt_pn = np.abs(shunt_cand_pn - shunt_ref_pn) / np.maximum(np.abs(shunt_ref_pn), shunt_floor)
    shunt_i = int(np.argmax(shunt_pn)) if shunt_pn.size else 0
    shared["dY_shunt_rel"] = float(shunt_pn.max()) if shunt_pn.size else 0.0
    shared["shunt_argmax"] = labels[pn_rows[shunt_i]] if shunt_pn.size else None
    zero_line, zero_line_note = _zero_line_metric(s_ref, s_cand, labels, ~positive_negative,
                                                  reference.transformer_buses, candidate.transformer_buses)
    return AdmittanceComparison(**pn, **shared, comparison_frame="sequence", dY_zero_rel=zero["dY_rel"],
                                dY_phase_rel=node_metrics["dY_rel"],
                                frame_note="positive/negative sequence compared; zero sequence reported "
                                           "as dY_zero_rel (not gating)",
                                dY_zero_line_rel=zero_line, zero_line_note=zero_line_note)


def _zero_line_metric(s_ref: np.ndarray, s_cand: np.ndarray, labels: list[str], zero_mask: np.ndarray,
                      ref_transformers: frozenset[str] | None,
                      cand_transformers: frozenset[str] | None) -> tuple[float | None, str | None]:
    """dY_zero_line_rel over the zero-sequence entries that no transformer contributes to."""
    if ref_transformers is None and cand_transformers is None:
        return None, "transformer buses unknown on both sides"
    transformers = (ref_transformers or frozenset()) | (cand_transformers or frozenset())
    at_transformer = np.array([label.rpartition(".")[0] in transformers for label in labels])
    mask = zero_mask & ~(at_transformer[:, None] & at_transformer[None, :])
    if not mask.any():
        return None, "no zero-sequence entry without a transformer at both ends"
    return _entry_metrics(s_ref, s_cand, labels, mask)["dY_rel"], None


__all__ = ["AdmittanceComparison", "KronReductionError", "compare_admittance", "kron_reduce", "Y_FLOOR_FRACTION"]
