"""Helpers shared by the writers of OpenDSS-format files (OpenDSS, PowerModelsDistribution)."""

from __future__ import annotations

import math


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


__all__ = ["transformer_dss_percentages"]
