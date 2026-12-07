# Third-Party Data

The code of PowerModelConverter is released under the BSD 3-Clause License ([LICENSE](LICENSE)). That license does not cover the third-party network data below, which the tests, the validation report and the experiments use. Each file keeps the terms of its source; the copyright holders are named here and, where the source provides it, in the file itself.

## Shipped in this repository

| File(s) | Source | Terms | Changes |
| --- | --- | --- | --- |
| `validation_cases/pglib/source/pglib_opf_case5_pjm.m`, `pglib_opf_case14_ieee.m`, `pglib_opf_case30_ieee__api.m` | IEEE PES Power Grid Library – Optimal Power Flow (PGLib-OPF) v23.07, <https://github.com/power-grid-lib/pglib-opf> | Data: Creative Commons Attribution 4.0 International (<https://creativecommons.org/licenses/by/4.0/>); copyright holders as stated in each case file. Repository software: MIT. | None (identical to v23.07) |
| `validation_cases/native/opendss/IEEE13Nodeckt.dss` | IEEE 13 Node Test Feeder script of the OpenDSS distribution (EPRI), <https://sourceforge.net/projects/electricdss/>; feeder data: IEEE PES Distribution Test Feeders, <https://cmte.ieee.org/pes-testfeeders/resources/> | OpenDSS license (BSD 3-Clause, Electric Power Research Institute, Inc.), reproduced below | Taken from an earlier revision of the distribution; the redirect target is written as `IEEELineCodes.dss` (lower case). `IEEELineCodes.dss` and `IEEE13Node_BusXY.csv` next to it are written for this repository. |
| `validation_cases/native/pandapower/ieee_european_lv_asymmetric.json` | pandapower's `pandapower.networks.ieee_european_lv_asymmetric()` network, <https://github.com/e2nIEE/pandapower>, saved as pandapower JSON; network data: IEEE PES European Low Voltage Test Feeder, <https://cmte.ieee.org/pes-testfeeders/resources/> | pandapower license (BSD 3-Clause, University of Kassel and Fraunhofer IEE), reproduced below | Saved from the pandapower network, otherwise unchanged |

## Downloaded from the publisher, not shipped

`scripts/fetch_test_data.py` downloads these files to the git-ignored paths below and checks them against a pinned SHA-256; the tests, the report generator and the experiment runner call it when a file is missing. They are not redistributed with this repository.

| File(s) | Downloaded from | Terms |
| --- | --- | --- |
| `validation_cases/native/matpower/case9.m` | MATPOWER 8.0, `data/case9.m`, <https://github.com/MATPOWER/matpower> (SHA-256 `ee50fc7b…b358623`); data from J. H. Chow (ed.), *Time-Scale Modeling of Dynamic Networks with Applications to Power Systems*, Springer, 1982, as cited in the file | Per MATPOWER's license, its case files are not covered by MATPOWER's BSD license; see the source cited in the file. |
| `validation_cases/native/cgmes/CGMES_v2.4.15_SmallGridTestConfiguration_BaseCase_Complete_v3.0.0.zip`, `CGMES_v2.4.15_SmallGridTestConfiguration_Boundary_v3.0.0.zip` | ENTSO-E, CGMES conformity test configurations `TestConfigurations_packageCASv2.0.zip`, folder `SmallGrid/BusBranch`, <https://www.entsoe.eu> (package SHA-256 `c5832f92…5b53343a`) | The model is owned by ENTSO-E; terms as stated in the model files (quoted below). |

Other data that is not shipped:

- **DTU 7k-bus network** (routes `DTU7K_26`, `DTU7K_27`): read from the `dtu-adn` 0.0.1 package on PyPI (MIT; data: DTU Data, CC BY 4.0, DOI 10.11583/DTU.c.5389910). CI downloads it into the ignored `input/` folder and checks its SHA-256; see `validation_cases/native/pypower/DTU7K.py`.
- **Cases loaded at run time** from the installed packages (pandapower's bundled networks, the MATPOWER cases of the PowerModels.jl package) are not redistributed here.
- **PyPSA-Eur networks** are built locally and not shipped; see [docs/validation_case_inventory.md](docs/validation_case_inventory.md).

## ENTSO-E terms (from the model description in the CGMES files)

> CGMES Conformity Assessment: Small Grid Base Case Test Configuration. The model is owned by ENTSO-E and is provided by ENTSO-E "as it is". To the fullest extent permitted by law, ENTSO-E shall not be liable for any damages of any kind arising out of the use of the model (including any of its subsequent modifications). ENTSO-E neither warrants, nor represents that the use of the model will not infringe the rights of third parties. Any use of the model shall include a reference to ENTSO-E. ENTSO-E web site is the only official source of information related to the model.

## OpenDSS license

```
Copyright (c) 2008-2024, Electric Power Research Institute, Inc.
All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:
    * Redistributions of source code must retain the above copyright
      notice, this list of conditions and the following disclaimer.
    * Redistributions in binary form must reproduce the above copyright
      notice, this list of conditions and the following disclaimer in the
      documentation and/or other materials provided with the distribution.
    * Neither the name of the Electric Power Research Institute, Inc., nor
      the names of its contributors may be used to endorse or promote
      products derived from this software without specific prior written
      permission.

THIS SOFTWARE IS PROVIDED BY Electric Power Research Institute, Inc., "AS IS"
AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL Electric Power Research Institute, Inc., OR ANY OTHER
ENTITY CONTRIBUTING TO OR INVOLVED IN THE PROVISION OF THE SOFTWARE, BE
LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
POSSIBILITY OF SUCH DAMAGE.
```

## pandapower license

```
BSD 3-Clause License

Copyright (c)
    2016-2026 University of Kassel
    2016-2026 Fraunhofer Institute for Energy Economics
    2016-2026 Energy System Technology (IEE) Kassel
    2016-2026 individual contributors (see AUTHORS file for details)
    All rights reserved.

Redistribution and use in source and binary forms, with or without modification, are permitted
provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this list of conditions
and the following disclaimer.

2. Redistributions in binary form must reproduce the above copyright notice, this list of
conditions and the following disclaimer in the documentation and/or other materials provided
with the distribution.

3. Neither the name of the copyright holder nor the names of its contributors may be used to
endorse or promote products derived from this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR
CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY,
WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY
WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```
