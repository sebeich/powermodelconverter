"""Tool-neutral containers for the quantities the branch-flow and Y-bus checks compare.

Every extractor (one per tool) fills these from a solved model, so the
comparison code never sees tool-specific data structures.

Conventions:

- Branch flows are the complex power flowing *into* the branch at a terminal,
  in MVA. For unbalanced models one entry per phase conductor.
- Admittance matrices are in per unit of the hub base: S_base of the hub net
  and the nominal voltage of each named bus. For phase-frame (unbalanced)
  matrices the per-phase base is S_base/3 with the phase-to-neutral voltage,
  which gives the same impedance base V_LL^2/S_base as the balanced model.
- Bus and node names are normalised with :func:`normalize_name` before any
  matching.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import numpy as np
import scipy.sparse as sp

PHASE_ALIASES = {"1": "a", "2": "b", "3": "c", "a": "a", "b": "b", "c": "c"}


def normalize_name(name: Any) -> str:
    return str(name).strip().lower()


def normalize_phase(phase: Any) -> str:
    key = str(phase).strip().lower()
    return PHASE_ALIASES.get(key, key)


def node_name(bus: Any, phase: Any | None = None) -> str:
    """Name of a matrix node: the bus, or ``bus.phase`` in the phase frame."""
    bus_key = normalize_name(bus)
    return bus_key if phase is None else f"{bus_key}.{normalize_phase(phase)}"


@dataclass(slots=True)
class BranchTerminalFlow:
    """Complex power into one branch at one terminal (one phase if unbalanced)."""

    element_type: str
    name: str | None
    buses: tuple[str, ...]
    terminal_bus: str
    s_mva: complex
    phase: str | None = None

    def __post_init__(self) -> None:
        self.buses = tuple(normalize_name(bus) for bus in self.buses)
        self.terminal_bus = normalize_name(self.terminal_bus)
        self.name = None if self.name is None else normalize_name(self.name)
        self.phase = None if self.phase is None else normalize_phase(self.phase)


@dataclass(slots=True)
class BranchFlowSet:
    flows: list[BranchTerminalFlow]
    frame: str  # "balanced" or "phase"
    source: str  # tool that produced the flows
    notes: list[str] = field(default_factory=list)

    @property
    def total_losses_mw(self) -> float:
        return float(sum(flow.s_mva.real for flow in self.flows))


@dataclass(slots=True)
class NamedAdmittance:
    """A bus (or phase-node) admittance matrix with named rows/columns."""

    matrix: sp.csc_matrix
    nodes: list[str]
    frame: str  # "balanced" or "phase"
    source: str
    transformer_model: str | None = None
    notes: list[str] = field(default_factory=list)
    # Buses at a transformer terminal (normalised names); None when the extractor
    # does not know them. Used to separate transformer entries in the zero sequence.
    transformer_buses: frozenset[str] | None = None

    def __post_init__(self) -> None:
        self.matrix = sp.csc_matrix(self.matrix, dtype=np.complex128)
        self.nodes = [normalize_name(node) for node in self.nodes]
        if self.transformer_buses is not None:
            self.transformer_buses = frozenset(normalize_name(bus) for bus in self.transformer_buses)
        if self.matrix.shape != (len(self.nodes), len(self.nodes)):
            raise ValueError(
                f"admittance matrix shape {self.matrix.shape} does not match {len(self.nodes)} node names"
            )


@dataclass(slots=True)
class ToolState:
    """Everything a check needs from one side of a conversion."""

    source: str
    branch_flows: BranchFlowSet | None = None
    admittance: NamedAdmittance | None = None
    na_reasons: dict[str, str] = field(default_factory=dict)
    # S_base (MVA) the admittance matrix is expressed on; None = already on the hub base.
    base_mva: float | None = None


__all__ = [
    "BranchFlowSet",
    "BranchTerminalFlow",
    "NamedAdmittance",
    "ToolState",
    "node_name",
    "normalize_name",
    "normalize_phase",
]
