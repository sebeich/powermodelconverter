BALANCED_TOLERANCES = {"slack_mva": 1e-3, "voltage_pu": 1e-3}
UNBALANCED_PP_TOLERANCES = {"slack_mva": 1e-3, "voltage_pu": 1e-3}
UNBALANCED_PMD_TOLERANCES = {"slack_mva": 1e-3, "voltage_pu": 5e-3}
OPENDSS_BALANCED_TOLERANCES = {"slack_mva": 1.1e-1, "voltage_pu": 1e-3}
OPENDSS_UNBALANCED_TOLERANCES = {"slack_mva": 1e-3, "voltage_pu": 1.6e-3}

# Branch-flow and Y-bus checks. One entry per route class.
#
# tau_Sbr  [MVA]  bound on dS_br, the largest per-terminal branch-flow mismatch
# tau_Yrel [-]    bound on dY_rel, the largest relative Y-bus entry mismatch
# tau_Yshunt [-]  bound on dY_shunt_rel, the largest relative error of the
#                 effective shunt to ground per node (row sums of Y)
#
# None would mean "not calibrated": the metric is reported, the check is n/a
# and does not gate. The values come from the
# calibration on the validation inventory (experiments/fault_injection/calibrate.py:
# largest observed value x 10, rounded up to the 1-2-5 series, never below the
# solver convergence tolerance).
NEW_CHECK_TOLERANCES = {
    "balanced": {"tau_Sbr": 1e-05, "tau_Yrel": 1e-10, "tau_Yshunt": 1e-09},
    "unbalanced_pp": {"tau_Sbr": 1e-08, "tau_Yrel": 1e-10, "tau_Yshunt": 1e-10},
    "unbalanced_pmd": {"tau_Sbr": 5e-02, "tau_Yrel": 5e-10, "tau_Yshunt": 2e-08},
    "opendss_balanced": {"tau_Sbr": 5e-04, "tau_Yrel": 1e-10, "tau_Yshunt": 2e-09},
    "opendss_unbalanced": {"tau_Sbr": 5e-02, "tau_Yrel": 1e-10, "tau_Yshunt": 5e-09},
}

# Zero-sequence check of the phase-frame routes (second calibration, tag
# tolerances-frozen-2). tau_Yzero [-] bounds dY_zero_line_rel: the zero-sequence
# entries of the reduced matrix except those between two transformer terminals.
# The transformers are left out because pandapower solves three sequence
# networks while OpenDSS and PowerModelsDistribution solve the phase frame, and
# their transformer zero-sequence models differ. Balanced classes have no zero
# sequence (None: n/a).
ZERO_SEQUENCE_TOLERANCES = {
    "balanced": {"tau_Yzero": None},
    "unbalanced_pp": {"tau_Yzero": 1e-10},
    "unbalanced_pmd": {"tau_Yzero": 1e-10},
    "opendss_balanced": {"tau_Yzero": None},
    "opendss_unbalanced": {"tau_Yzero": 1e-10},
}

# Data-driven slack and voltage bounds, REPORTED ONLY (they never gate; the
# bounds above stay the only dS/dV gates). Each is the smaller of the bound
# above and the calibration rule applied to it retrospectively (largest
# inventory value x 10, rounded up to the 1-2-5 series, not below the solver
# floor), from the same inventory as ZERO_SEQUENCE_TOLERANCES.
REPORTED_DATA_DRIVEN_BOUNDS = {
    "balanced": {"slack_mva": 1e-4, "voltage_pu": 1e-3},
    "unbalanced_pp": {"slack_mva": 1e-8, "voltage_pu": 1e-8},
    "unbalanced_pmd": {"slack_mva": 5e-4, "voltage_pu": 5e-3},
    "opendss_balanced": {"slack_mva": 5e-4, "voltage_pu": 5e-4},
    "opendss_unbalanced": {"slack_mva": 5e-4, "voltage_pu": 1.6e-3},
}

ROUTE_CLASS_TOLERANCES = {
    "balanced": BALANCED_TOLERANCES,
    "unbalanced_pp": UNBALANCED_PP_TOLERANCES,
    "unbalanced_pmd": UNBALANCED_PMD_TOLERANCES,
    "opendss_balanced": OPENDSS_BALANCED_TOLERANCES,
    "opendss_unbalanced": OPENDSS_UNBALANCED_TOLERANCES,
}


def reported_bounds(route_class: str) -> dict[str, float | None]:
    """The data-driven slack and voltage bounds of one route class (reported, never gating)."""
    return dict(REPORTED_DATA_DRIVEN_BOUNDS[route_class])


def route_class_tolerances(route_class: str) -> dict[str, float | None]:
    """All tolerances of one route class: slack_mva, voltage_pu, tau_Sbr, tau_Yrel."""
    return {**ROUTE_CLASS_TOLERANCES[route_class], **NEW_CHECK_TOLERANCES[route_class],
            **ZERO_SEQUENCE_TOLERANCES[route_class]}
