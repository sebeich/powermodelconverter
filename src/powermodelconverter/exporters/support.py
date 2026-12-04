"""What an exporter can write: active elements only, and refusals instead of silent loss.

``active_elements`` returns a copy of a pandapower net without the elements
that do not take part in a power flow (``in_service`` False, or connected to an
out-of-service bus), so exporters that write every row of a table do not turn
out-of-service elements into live ones.

``refuse_unsupported`` raises for populated element tables an exporter does
not write and for switch states it cannot represent (an open switch changes
the topology, a closed bus-bus switch fuses two buses); closed line and
transformer switches do not change the model and are accepted.
"""

from __future__ import annotations

from copy import deepcopy
from typing import Any, Iterable

ELEMENT_TABLES: dict[str, str] = {
    "line": "lines", "trafo": "two-winding transformers", "trafo3w": "three-winding transformers",
    "impedance": "impedances", "dcline": "DC lines", "load": "loads", "asymmetric_load": "asymmetric loads",
    "sgen": "static generators", "asymmetric_sgen": "asymmetric static generators", "gen": "generators",
    "ext_grid": "external grids", "shunt": "shunts", "ward": "wards", "xward": "extended wards",
    "storage": "storage units", "motor": "motors", "svc": "SVCs", "tcsc": "TCSCs", "ssc": "SSCs", "vsc": "VSCs",
}
BUS_COLUMNS = ("bus", "from_bus", "to_bus", "hv_bus", "mv_bus", "lv_bus")


def _table(net: Any, name: str):
    frame = net[name] if name in net else None
    return frame if frame is not None and hasattr(frame, "columns") else None


def active_elements(net: Any) -> Any:
    """Copy of ``net`` without out-of-service elements and buses (and the elements on those buses)."""
    out = deepcopy(net)
    bus = out.bus
    dead_buses = set(bus.index[~bus.in_service.astype(bool)]) if "in_service" in bus.columns else set()
    removed: dict[str, set] = {}
    for name in ELEMENT_TABLES:
        frame = _table(out, name)
        if frame is None or frame.empty:
            continue
        drop = ~frame.in_service.astype(bool) if "in_service" in frame.columns else frame.index.isin([])
        for column in BUS_COLUMNS:
            if column in frame.columns:
                drop |= frame[column].isin(dead_buses)
        removed[name] = set(frame.index[drop])
        out[name] = frame[~drop]
    switch = _table(out, "switch")
    if switch is not None and not switch.empty:
        stale = switch.bus.isin(dead_buses)
        for et, table in (("l", "line"), ("t", "trafo"), ("t3", "trafo3w")):
            stale |= (switch.et == et) & switch.element.isin(removed.get(table, set()))
        stale |= (switch.et == "b") & switch.element.isin(dead_buses)
        out["switch"] = switch[~stale]
    if dead_buses:
        out["bus"] = bus.drop(index=list(dead_buses))
    return out


def unsupported_elements(net: Any, supported: Iterable[str]) -> list[str]:
    """Descriptions of what ``net`` contains that an exporter writing ``supported`` cannot represent."""
    supported = set(supported)
    problems = [ELEMENT_TABLES[name] for name in ELEMENT_TABLES
                if name not in supported and (frame := _table(net, name)) is not None and len(frame)]
    switch = _table(net, "switch")
    if switch is not None and len(switch):
        closed = switch.closed.astype(bool) if "closed" in switch.columns else switch.index.notna()
        if (~closed).any():
            problems.append("open switches")
        if (closed & (switch.et == "b")).any():
            problems.append("closed bus-bus switches")
    return problems


def refuse_unsupported(net: Any, supported: Iterable[str], target: str) -> None:
    problems = unsupported_elements(net, supported)
    if problems:
        raise ValueError(f"{target} export does not support {', '.join(problems)}; refusing instead of dropping them.")


__all__ = ["ELEMENT_TABLES", "active_elements", "refuse_unsupported", "unsupported_elements"]
