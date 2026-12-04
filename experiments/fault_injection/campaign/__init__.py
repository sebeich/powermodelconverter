"""Fault-injection campaign on the hub model.

A mutation (one defect class, magnitude and scope) is applied to the solved hub
model of a case; the mutant is solved and compared with the unmutated reference
by every check. Mutants are classified (in scope, equivalent, operationally
relevant) independently of the checks; detection is evaluated afterwards for
several check sets and every route-class tolerance.
"""
