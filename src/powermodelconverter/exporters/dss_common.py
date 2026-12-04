"""Helpers shared by the writers of OpenDSS-format files (OpenDSS, PowerModelsDistribution)."""

from __future__ import annotations

import math
from typing import Any, Callable


def transformer_dss_percentages(row: object) -> tuple[float, float, float]:
    """(XHL, %noloadloss, %imag) of a pandapower two-winding transformer row.

    XHL is the leakage reactance: sqrt(vk^2 - vkr^2) (vk_percent is the
    short-circuit impedance magnitude). The no-load current i0_percent splits
    into the core-loss part pfe / sn and the magnetising part
    sqrt(i0^2 - (pfe / sn)^2).
    """
    vk = float(row.vk_percent)
    vkr = float(row.vkr_percent)
    x_percent = math.sqrt(max(vk**2 - vkr**2, 0.0))
    sn_kva = float(row.sn_mva) * 1000.0
    pfe_kw = float(getattr(row, "pfe_kw", 0.0) or 0.0)
    i0 = float(getattr(row, "i0_percent", 0.0) or 0.0)
    noloadloss = 100.0 * pfe_kw / sn_kva if sn_kva > 0 else 0.0
    imag = math.sqrt(max(i0**2 - noloadloss**2, 0.0))
    return x_percent, noloadloss, imag




def shunt_dss_lines(net: Any, bus_name: Callable[[Any, int], str], sanitize: Callable[[str], str], *,
                    allow_active: bool = True) -> list[str]:
    """OpenDSS elements for the in-service pandapower shunts (balanced, wye-grounded).

    A pandapower shunt consumes p_mw + j q_mvar at its rated voltage (vn_kv, else
    the bus voltage), times its step. The reactive part becomes a Capacitor
    (q < 0, generating) or a Reactor (q > 0); a non-zero active part becomes a
    purely resistive Reactor to ground with R = V^2 / P per phase.

    allow_active=False refuses shunts with an active part (PowerModelsDistribution
    misreads a resistive Reactor) instead of writing them wrongly.
    """
    lines: list[str] = []
    frame = getattr(net, "shunt", None)
    if frame is None or frame.empty:
        return lines
    for idx, row in frame.iterrows():
        if "in_service" in row and not bool(row["in_service"]):
            continue
        bus = int(row["bus"])
        vn = row.get("vn_kv")
        kv = float(vn) if vn is not None and not (isinstance(vn, float) and math.isnan(vn)) and float(vn) > 0 \
            else float(net.bus.at[bus, "vn_kv"])
        step = float(row.get("step", 1) or 1)
        p_mw, q_mvar = float(row["p_mw"]) * step, float(row["q_mvar"]) * step
        base = sanitize(f"shunt_{row.get('name') or idx}")
        target = bus_name(net.bus.loc[bus].get("name"), bus)
        if q_mvar < 0:
            lines.append(f"New Capacitor.{base}_q phases=3 bus1={target} kv={kv:.12g} kvar={-q_mvar * 1000.0:.12g}")
        elif q_mvar > 0:
            lines.append(f"New Reactor.{base}_q phases=3 bus1={target} kv={kv:.12g} kvar={q_mvar * 1000.0:.12g}")
        if p_mw != 0.0:
            if not allow_active:
                raise ValueError(f"shunt {row.get('name') or idx} has an active part (p_mw={p_mw:g}), "
                                 "which this target cannot represent")
            lines.append(f"New Reactor.{base}_p phases=3 bus1={target} R={kv * kv / p_mw:.12g} X=0")
    return lines




def transformer_winding_taps(row: Any) -> tuple[float, float]:
    """(tap of winding 1 = HV, tap of winding 2 = LV) in p.u. for a pandapower 2W transformer.

    pandapower's ratio tap changer scales the tapped winding's rated voltage by
    1 + (tap_pos - tap_neutral) * tap_step_percent / 100; OpenDSS's per-winding
    ``tap`` is that factor. Phase-shifting taps cannot be written this way.
    """
    def number(name: str, default: float) -> float:
        value = getattr(row, name, default) if hasattr(row, name) else row.get(name, default) if hasattr(row, "get") else default
        try:
            value = float(value)
        except (TypeError, ValueError):
            return default
        return default if math.isnan(value) else value

    step = number("tap_step_percent", 0.0)
    position = number("tap_pos", math.nan)
    neutral = number("tap_neutral", 0.0)
    if step == 0.0 or math.isnan(position) or position == neutral:
        return 1.0, 1.0
    if number("tap_step_degree", 0.0) != 0.0:
        raise ValueError(f"transformer {getattr(row, 'name', '')}: phase-shifting taps are not supported")
    changer = str(row.get("tap_changer_type", "Ratio") if hasattr(row, "get") else "Ratio")
    if changer not in ("Ratio", "None", "nan"):
        raise ValueError(f"transformer {getattr(row, 'name', '')}: tap changer type {changer} is not supported")
    factor = 1.0 + (position - neutral) * step / 100.0
    side = str(row.get("tap_side", "hv") if hasattr(row, "get") else "hv").lower()
    return (factor, 1.0) if side == "hv" else (1.0, factor)


__all__ = ["shunt_dss_lines", "transformer_dss_percentages", "transformer_winding_taps"]
