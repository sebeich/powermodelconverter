"""Validation checks beyond slack power and bus voltages.

- ``branch_flow``: per-terminal branch-flow mismatch (dS_br, dS_br_rel, dP_loss)
- ``admittance``: name-keyed, Kron-reduced admittance-matrix comparison (dY)
- ``multi_op``: the checks at several operating points (load/generation scaling)
- ``certificate``: per-conversion certificate with value, tolerance, ratio and
  pass / fail / n/a status for every check, and the gating decision
- ``routes``: wiring of the checks into the validation routes
- ``extract_*``: one extractor per tool (pandapower, PowerModels, MATPOWER,
  PyPSA, OpenDSS, PowerModelsDistribution)

The existing slack (dS) and voltage (dV) checks in ``validation.engine`` are
left unchanged.
"""
