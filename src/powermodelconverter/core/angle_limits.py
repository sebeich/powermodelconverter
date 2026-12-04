"""Branch voltage-angle-difference limits, which pandapower has no field for.

MATPOWER and PowerModels carry ANGMIN/ANGMAX per branch; pandapower's MATPOWER
reader drops them and its PowerModels writer then clamps its +/-360 deg default
to +/-60 deg, so e.g. PGLib's +/-30 deg limits silently became +/-60 deg. pmc
keeps them in two extra columns of the line, trafo and impedance tables and writes them
back on export. MATPOWER's encodings of "no limit" (both 0, or |limit| >= 360)
are not stored.
"""

from __future__ import annotations

import math
from typing import Any

import numpy as np

MIN_COLUMN, MAX_COLUMN = "pmc_angmin_degree", "pmc_angmax_degree"
TABLES = ("line", "trafo", "impedance")
_ANGMIN, _ANGMAX = 11, 12  # MATPOWER branch columns (0-based)


def limited(angmin: float, angmax: float) -> bool:
    """Whether a MATPOWER (angmin, angmax) pair in degrees is an actual limit."""
    if any(math.isnan(v) for v in (angmin, angmax)):
        return False
    if angmin == 0.0 and angmax == 0.0:
        return False
    return angmin > -360.0 or angmax < 360.0


def carry_from_ppc(net: Any, ppc: dict[str, Any]) -> int:
    """Store the ppc branch angle limits on the elements pandapower's from_ppc created.

    Uses from_ppc's own branch lookup (ppc branch row -> line / trafo index).
    Returns the number of limited branches."""
    branch = np.asarray(ppc["branch"])
    lookup = getattr(net, "_from_ppc_lookups", {}).get("branch") if hasattr(net, "_from_ppc_lookups") else None
    if lookup is None or branch.shape[1] <= _ANGMAX:
        return 0
    count = 0
    for row, (element, element_type) in enumerate(zip(lookup["element"], lookup["element_type"])):
        if element_type not in TABLES or int(element) < 0:
            continue
        angmin, angmax = float(branch[row, _ANGMIN]), float(branch[row, _ANGMAX])
        if not limited(angmin, angmax):
            continue
        table = net[element_type]
        for column in (MIN_COLUMN, MAX_COLUMN):
            if column not in table.columns:
                table[column] = np.nan
        table.at[int(element), MIN_COLUMN] = angmin
        table.at[int(element), MAX_COLUMN] = angmax
        count += 1
    return count


def element_limits(net: Any) -> dict[tuple[str, int], tuple[float, float]]:
    """(table, index) -> (angmin, angmax) in degrees for every element with a stored limit."""
    out = {}
    for table in TABLES:
        frame = net[table] if table in net else None
        if frame is None or MIN_COLUMN not in frame.columns:
            continue
        for idx, row in frame.iterrows():
            angmin, angmax = row.get(MIN_COLUMN), row.get(MAX_COLUMN)
            if angmin is None or angmax is None or (isinstance(angmin, float) and math.isnan(angmin)):
                continue
            out[(table, int(idx))] = (float(angmin), float(angmax))
    return out


def _ends(net: Any, table: str, idx: int) -> tuple[int, int]:
    row = net[table].loc[idx]
    return (int(row.hv_bus), int(row.lv_bus)) if table == "trafo" else (int(row.from_bus), int(row.to_bus))


def apply_to_powermodels(data: dict[str, Any], net: Any) -> int:
    """Write the stored limits into a PowerModels dict built by convert_pp_to_pm on ``net``.

    The branch of element k of a table is found with pandapower's own lookup
    (table start + position) and checked against the element's end buses; a
    mismatch raises instead of writing a limit onto the wrong branch."""
    limits = element_limits(net)
    if not limits:
        return 0
    branch_lookup = net._pd2pm_lookups["branch"]
    bus_lookup = net._pd2pm_lookups["bus"]
    written = 0
    for (table, idx), (angmin, angmax) in limits.items():
        if table not in branch_lookup:
            continue
        position = list(net[table].index).index(idx)
        key = str(int(branch_lookup[table][0]) + position)
        branch = data.get("branch", {}).get(key)
        expected = {int(bus_lookup[b]) for b in _ends(net, table, idx)}
        if branch is None or {int(branch["f_bus"]), int(branch["t_bus"])} != expected:
            raise ValueError(f"cannot place the angle limits of {table} {idx} on a PowerModels branch "
                             f"(branch {key} does not connect its buses)")
        branch["angmin"], branch["angmax"] = math.radians(angmin), math.radians(angmax)
        written += 1
    return written


def apply_to_mpc(mpc: dict[str, Any], net: Any) -> int:
    """Write the stored limits into the branch matrix of a MATPOWER dict built by to_mpc on ``net``."""
    limits = element_limits(net)
    if not limits:
        return 0
    branch = np.asarray(mpc["branch"], dtype=float)
    ranges = net._pd2ppc_lookups["branch"]
    bus_lookup = net._pd2ppc_lookups["bus"]
    bus_ids = np.asarray(mpc["bus"])[:, 0]
    written = 0
    for (table, idx), (angmin, angmax) in limits.items():
        if table not in ranges:
            continue
        row = int(ranges[table][0]) + list(net[table].index).index(idx)
        expected = {float(bus_ids[int(bus_lookup[b])]) for b in _ends(net, table, idx)}
        if row >= len(branch) or {float(branch[row, 0]), float(branch[row, 1])} != expected:
            raise ValueError(f"cannot place the angle limits of {table} {idx} on MATPOWER branch row {row}")
        branch[row, _ANGMIN], branch[row, _ANGMAX] = angmin, angmax
        written += 1
    mpc["branch"] = branch
    return written


__all__ = ["MAX_COLUMN", "MIN_COLUMN", "apply_to_mpc", "apply_to_powermodels", "carry_from_ppc", "element_limits",
           "limited"]
