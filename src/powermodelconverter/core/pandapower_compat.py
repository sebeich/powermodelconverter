"""Workarounds for pandapower behaviour that affects pmc's results.

``additive_bus_shunts``: in ``runpp_3ph`` (pandapower 3.5.4) two steps *assign*
the shunt conductance/susceptance of a bus instead of adding to it:

- ``_calc_shunts_and_add_on_ppc`` writes the sum of the shunt, ward and xward
  admittances to every bus that has such an element (in or out of service).
  In the zero-sequence model the external grid's source admittance is already
  stored there, so any shunt row at the external-grid bus removes the zero-
  sequence source and the unbalanced solution is wrong (slack powers off by
  orders of magnitude for a 0.5 var shunt);
- ``_add_ext_grid_sc_impedance`` (negative sequence) overwrites the shunts at
  the external-grid bus with the source admittance.

Inside the context both steps add to what is already stored, which is what
the surrounding code expects. Balanced ``runpp`` is not affected (neither step
assigns over a non-zero value there).
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

import numpy as np

_SHUNT_TABLES = ("shunt", "ward", "xward")


def _ppc_rows(net: Any, tables: tuple[str, ...], in_service_only: bool = False) -> np.ndarray:
    lookup = net["_pd2ppc_lookups"]["bus"]
    buses: list[int] = []
    for table in tables:
        frame = net[table] if table in net else None
        if frame is None or len(frame) == 0:
            continue
        if in_service_only and "in_service" in frame.columns:
            frame = frame[frame.in_service.astype(bool)]
        buses.extend(int(b) for b in frame.bus.values)
    if not buses:
        return np.array([], dtype=np.int64)
    return np.unique(lookup[np.asarray(buses, dtype=np.int64)])


def _keep_previous(original, tables: tuple[str, ...], in_service_only: bool, skip_sc: bool):
    from pandapower.pypower.idx_bus import BS, GS

    def wrapper(net: Any, ppc: dict[str, Any], *args: Any, **kwargs: Any):
        if skip_sc and net._options.get("mode") == "sc":
            return original(net, ppc, *args, **kwargs)
        before = ppc["bus"][:, [GS, BS]].copy()
        result = original(net, ppc, *args, **kwargs)
        rows = _ppc_rows(net, tables, in_service_only)
        if rows.size:
            ppc["bus"][rows, GS] += before[rows, 0]
            ppc["bus"][rows, BS] += before[rows, 1]
        return result

    return wrapper


@contextmanager
def additive_bus_shunts() -> Iterator[None]:
    """Run pandapower with additive bus-shunt assignment (see the module docstring)."""
    import pandapower.pd2ppc as pd2ppc
    import pandapower.pf.runpp_3ph as runpp_3ph

    original_shunts = pd2ppc._calc_shunts_and_add_on_ppc
    original_source = runpp_3ph._add_ext_grid_sc_impedance
    pd2ppc._calc_shunts_and_add_on_ppc = _keep_previous(original_shunts, _SHUNT_TABLES, False, False)
    runpp_3ph._add_ext_grid_sc_impedance = _keep_previous(original_source, ("ext_grid",), True, True)
    try:
        yield
    finally:
        pd2ppc._calc_shunts_and_add_on_ppc = original_shunts
        runpp_3ph._add_ext_grid_sc_impedance = original_source


__all__ = ["additive_bus_shunts"]
