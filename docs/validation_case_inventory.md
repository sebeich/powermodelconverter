# Validation Case Inventory

The validation cases now live under `validation_cases/`. The Python package under `src/powermodelconverter/` contains converter code only; generated or large network artifacts are kept out of the package tree.

## Canonical Layout

| Path | Role |
| --- | --- |
| `src/powermodelconverter/` | Hub-and-spoke converter code. The hub is the canonical pandapower-backed case. |
| `validation_cases/native/` | Small source fixtures grouped by native source tool. |
| `validation_cases/pglib/` | Selected PGLib MATPOWER source cases for MATPOWER validation. |
| `docs/validation_report.*` | Generated validation report: every route of the inventory with its check certificate. |
| `artifacts/exports/` | Ignored scratch output from CLI runs. |
| `input/` | Ignored scratch/download/build area. Full upstream repositories may live here locally, but are not validation cases. |

## Current Cases

| Case | Source | Type | Main files |
| --- | --- | --- | --- |
| `case9` | MATPOWER | balanced | `validation_cases/native/matpower/case9.m` (downloaded, see below) |
| `cgmes_small_grid` | CGMES | balanced | `validation_cases/native/cgmes/*.zip` (downloaded, see below) |
| `minimal_radial` | OpenDSS | balanced | `validation_cases/native/opendss/minimal_radial.dss` |
| `minimal_chain` | OpenDSS | balanced | `validation_cases/native/opendss/minimal_chain.dss` |
| `minimal_unbalanced_3ph` | OpenDSS | unbalanced | `validation_cases/native/opendss/minimal_unbalanced_3ph.dss` |
| `minimal_unbalanced_branch` | OpenDSS | unbalanced | `validation_cases/native/opendss/minimal_unbalanced_branch.dss` |
| `ieee13_opendss` | OpenDSS | unbalanced | `validation_cases/native/opendss/IEEE13Nodeckt.dss` plus bus XY and line-code files |
| `ieee_european_lv_asymmetric` | pandapower | unbalanced | `validation_cases/native/pandapower/ieee_european_lv_asymmetric.json` (generated, see below) |
| `DTU7K_26`, `DTU7K_27` | PYPOWER | balanced | `validation_cases/native/pypower/DTU7K.py` (case builder; the network data come from the public `dtu-adn` package, fetched into `input/`, see the CI workflow) |
| `pglib_opf_case5_pjm` | MATPOWER/PGLib | balanced | `validation_cases/pglib/source/pglib_opf_case5_pjm.m` |
| `pglib_opf_case14_ieee` | MATPOWER/PGLib | balanced | `validation_cases/pglib/source/pglib_opf_case14_ieee.m` |
| `pglib_opf_case30_ieee__api` | MATPOWER/PGLib | balanced | `validation_cases/pglib/source/pglib_opf_case30_ieee__api.m` |

Further routes of the report are built at run time: pmc's common-subset cases (`core_*`), pandapower's bundled networks, the MATPOWER cases of the PowerModels.jl package, and small PyPSA networks built in code.

## Downloaded And Generated Cases

MATPOWER's `case9.m`, ENTSO-E's CGMES SmallGrid test configuration and pandapower's IEEE European LV network are not shipped. `scripts/fetch_test_data.py` downloads the first two from their publishers and checks their SHA-256, and writes the third from the installed pandapower; the tests, the report generator and the experiment runner call it when a file is missing. Sources and terms: [THIRD_PARTY_DATA.md](../THIRD_PARTY_DATA.md).

## Large Cases Built Locally

Large network data are not shipped. PyPSA-Eur cases are built locally with `scripts/retrieve_pypsa_eur_osm_de_chunked.py`, `scripts/build_pypsa_eur_hv_de_mv_overlay.py` and `scripts/import_pypsa_eur_to_pandapower.py`; their files go to the ignored `input/` and `validation_cases/` subfolders. When their validation outputs are present, `scripts/generate_validation_report.py` adds their records to the report; the committed report covers the shipped, downloaded, generated and run-time cases.
