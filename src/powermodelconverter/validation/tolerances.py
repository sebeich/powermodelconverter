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
# None means "not calibrated yet": the metric is computed and reported, but the
# check reports status n/a and does not gate. The values come from the
# calibration on the validation inventory (experiments/fault_injection/calibrate.py:
# largest observed value x 10, rounded up to the 1-2-5 series, never below the
# solver convergence tolerance).
NEW_CHECK_TOLERANCES = {
    "balanced": {"tau_Sbr": None, "tau_Yrel": None, "tau_Yshunt": None},
    "unbalanced_pp": {"tau_Sbr": None, "tau_Yrel": None, "tau_Yshunt": None},
    "unbalanced_pmd": {"tau_Sbr": None, "tau_Yrel": None, "tau_Yshunt": None},
    "opendss_balanced": {"tau_Sbr": None, "tau_Yrel": None, "tau_Yshunt": None},
    "opendss_unbalanced": {"tau_Sbr": None, "tau_Yrel": None, "tau_Yshunt": None},
}

ROUTE_CLASS_TOLERANCES = {
    "balanced": BALANCED_TOLERANCES,
    "unbalanced_pp": UNBALANCED_PP_TOLERANCES,
    "unbalanced_pmd": UNBALANCED_PMD_TOLERANCES,
    "opendss_balanced": OPENDSS_BALANCED_TOLERANCES,
    "opendss_unbalanced": OPENDSS_UNBALANCED_TOLERANCES,
}


def route_class_tolerances(route_class: str) -> dict[str, float | None]:
    """All tolerances of one route class: slack_mva, voltage_pu, tau_Sbr, tau_Yrel."""
    return {**ROUTE_CLASS_TOLERANCES[route_class], **NEW_CHECK_TOLERANCES[route_class]}
