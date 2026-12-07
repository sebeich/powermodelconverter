from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
import math
import os
from pathlib import Path
import re
import shutil
import tempfile
from typing import Any

import opendssdirect as dss
import pandapower as pp

from powermodelconverter.core.contracts import ImportAdapter
from powermodelconverter.core.pandapower_backend import PandapowerAdapter
from powermodelconverter.core.exceptions import ConversionError
from powermodelconverter.core.model import CanonicalCase


SOURCE_BUS_SUFFIX = "__vsource"
STIFF_SOURCE_MVA = 1e5  # short-circuit power above which a Vsource is treated as ideal


def finite_source(z1_ohm: complex, kv_ll: float) -> bool:
    """Whether a source with positive-sequence impedance Z1 (ohm) at kv_ll is modelled
    as finite (short-circuit power below STIFF_SOURCE_MVA) rather than ideal."""
    if abs(z1_ohm) == 0.0 or kv_ll <= 0.0:
        return False
    return kv_ll * kv_ll / abs(z1_ohm) < STIFF_SOURCE_MVA


def _significant(value: float, digits: int = 12) -> float:
    """``value`` rounded to ``digits`` significant digits (0 stays 0)."""
    if value == 0.0 or not math.isfinite(value):
        return value
    return round(value, digits - 1 - int(math.floor(math.log10(abs(value)))))


_LENGTH_FACTORS_TO_KM = {
    0: 1.0,
    1: 1.609344,
    2: 0.3048 / 1000.0,
    3: 1.0,
    4: 0.001,
    5: 0.3048,
    6: 0.0254 / 1000.0,
    7: 0.01 / 1000.0,
}

_PHASE_BY_NODE = {1: "a", 2: "b", 3: "c"}
_DSS_PATH_COMMAND = re.compile(r"^\s*(redirect|compile)\s+(.+?)\s*$", re.IGNORECASE)


@dataclass(slots=True)
class OpenDSSResultSnapshot:
    slack_p_mw: float
    slack_q_mvar: float
    voltages: dict[str, complex]
    node_voltages: dict[str, complex]
    # Branch-flow and Y-bus checks: state of the solved circuit, per frame
    # ("phase", "balanced"), on a 1 MVA base (rescaled to the hub base later).
    check_states: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class _TransformerSpec:
    name: str
    buses: tuple[str, str]
    sn_mva: float
    vn_hv_kv: float
    vn_lv_kv: float
    vk_percent: float
    vkr_percent: float
    pfe_kw: float
    tap_pos: float
    tap_neutral: float
    tap_min: float
    tap_max: float
    tap_step_percent: float
    phase_count: int
    is_regulator: bool
    shift_degree: float
    vector_group: str
    i0_percent: float = 0.0
    ppm_antifloat: float = 0.0
    connections: tuple[str, str] = ("wye", "wye")


def antifloat_q_mvar(spec: "_TransformerSpec", connection: str) -> float:
    """Reactive power of OpenDSS's antifloat admittance of one winding at 1 p.u. (see _create_antifloat_shunts)."""
    share = 1.0 / 3.0 if connection == "delta" else 0.5
    return share * spec.ppm_antifloat * 1e-6 * spec.sn_mva


class OpenDSSImportAdapter(ImportAdapter):
    source_format = "opendss"

    def __init__(self) -> None:
        self._pandapower = PandapowerAdapter()

    def import_case(self, source: str | Path, **kwargs: Any) -> CanonicalCase:
        path = Path(source).resolve()
        with self._prepared_source_path(path) as prepared:
            self._compile(prepared)
            dss.Solution.Solve()
            is_unbalanced = self._is_unbalanced_circuit()
            net = self._build_pandapower_net(case_id=path.stem, is_unbalanced=is_unbalanced)
        return self._pandapower.to_canonical(
            net,
            case_id=path.stem,
            source_format=self.source_format,
            metadata={
                "import_backend": "opendssdirect",
                "is_unbalanced": is_unbalanced,
                "phase_count": 3,
            },
            source_path=path,
        )

    def solve_source_case(self, source: str | Path) -> OpenDSSResultSnapshot:
        path = Path(source).resolve()
        with self._prepared_source_path(path) as prepared:
            self._compile(prepared)
            dss.Solution.Solve()
            total_power = dss.Circuit.TotalPower()
            # The import models a finite Vsource as an ideal external grid behind its
            # impedance, so the slack is the power of the EMF: the terminal power
            # (TotalPower) plus the losses in the source impedance.
            internal = self._vsource_internal_losses_mva()
            return OpenDSSResultSnapshot(
                slack_p_mw=-float(total_power[0]) / 1000.0 + internal.real,
                slack_q_mvar=-float(total_power[1]) / 1000.0 + internal.imag,
                voltages=self._extract_bus_voltages(),
                node_voltages=self._extract_node_voltages(),
                check_states=self._extract_check_states(),
            )

    def _vsource_internal_losses_mva(self) -> complex:
        """Complex power absorbed by the impedances of the finite Vsources (MVA).

        With Z_abc = A diag(Z0, Z1, Z1) A^-1: S = I_abc^H Z_abc I_abc = 3 (Z0 |I0|^2 + Z1 (|I1|^2 + |I2|^2))."""
        import numpy as np

        total = 0j
        if not dss.Vsources.First():
            return total
        a = np.exp(2j * np.pi / 3)
        inverse = np.linalg.inv(np.array([[1, 1, 1], [1, a, a * a], [1, a * a, a]]))
        while True:
            z1, z0 = self._vsource_impedance()
            if finite_source(z1, float(dss.Vsources.BasekV())):
                phases = int(dss.CktElement.NumPhases())
                raw = np.asarray(dss.CktElement.Currents(), dtype=float)
                currents = raw[0::2] + 1j * raw[1::2]
                i_abc = currents[:phases]
                if phases == 3:
                    i0, i1, i2 = inverse @ i_abc
                    total += 3 * ((z0 or z1) * abs(i0) ** 2 + z1 * (abs(i1) ** 2 + abs(i2) ** 2))
                else:
                    total += z1 * float(np.sum(np.abs(i_abc) ** 2))
            if not dss.Vsources.Next():
                break
        return total / 1e6

    def _extract_check_states(self) -> dict[str, Any]:
        from powermodelconverter.checks.extract_opendss import opendss_state
        from powermodelconverter.checks.routes import capture, with_base

        return {
            frame: with_base(capture("opendss", lambda frame=frame: opendss_state(dss, frame=frame, hub_base_mva=1.0)), 1.0)
            for frame in ("phase", "balanced")
        }

    def _compile(self, path: Path) -> None:
        dss.Basic.ClearAll()
        # DefaultBaseFrequency is global to the OpenDSS engine and survives
        # ClearAll: a file that sets none must still get OpenDSS's documented
        # 60 Hz, not whatever the previously compiled file set.
        dss.Command("Set DefaultBaseFrequency=60")
        previous_cwd = Path.cwd()
        try:
            os.chdir(path.parent)
            command = f"Compile [{path.name}]"
            result = dss.Command(command)
            if "error" in str(result).lower():
                raise ConversionError(f"OpenDSS compile failed for {path}: {result}")
            if int(dss.Basic.NumCircuits()) < 1:
                raise ConversionError(f"OpenDSS did not create an active circuit for {path}.")
        finally:
            os.chdir(previous_cwd)

    @contextmanager
    def _prepared_source_path(self, path: Path):
        with tempfile.TemporaryDirectory(prefix="pmc_opendss_") as tmpdir:
            temp_root = Path(tmpdir) / path.parent.name
            shutil.copytree(path.parent, temp_root)
            self._add_case_insensitive_redirect_aliases(temp_root)
            yield temp_root / path.name

    def _add_case_insensitive_redirect_aliases(self, root: Path) -> None:
        for dss_file in sorted(root.rglob("*")):
            if not dss_file.is_file() or dss_file.suffix.lower() != ".dss":
                continue
            for reference in _extract_dss_path_references(dss_file.read_text()):
                if _is_absolute_dss_reference(reference):
                    continue
                requested = (dss_file.parent / reference).resolve()
                if requested.exists():
                    continue
                resolved = _resolve_case_insensitive_path(dss_file.parent, reference)
                if resolved is None:
                    continue
                requested.parent.mkdir(parents=True, exist_ok=True)
                if not requested.exists():
                    requested.symlink_to(resolved)

    def _build_pandapower_net(self, case_id: str, *, is_unbalanced: bool) -> Any:
        # The circuit's base frequency (OpenDSS defaults to 60 Hz when a file sets
        # none); line capacitances are given in nF, so pandapower needs the same f.
        net = pp.create_empty_network(sn_mva=1.0, f_hz=float(dss.Solution.Frequency()) or 60.0, name=case_id)
        bus_lookup = self._create_buses(net)
        self._create_ext_grids(net, bus_lookup)
        self._create_lines(net, bus_lookup, is_unbalanced=is_unbalanced)
        self._create_transformers(net, bus_lookup)
        self._reconcile_bus_nominal_voltages(net)
        self._create_capacitors(net, bus_lookup)
        self._create_loads(net, bus_lookup)
        if not len(net.bus):
            raise ConversionError("No buses were discovered in the OpenDSS circuit.")
        return net

    def _create_buses(self, net: Any) -> dict[str, int]:
        lookup: dict[str, int] = {}
        for bus_name in dss.Circuit.AllBusNames():
            dss.Circuit.SetActiveBus(bus_name)
            vn_kv = float(dss.Bus.kVBase()) * (3 ** 0.5)
            if vn_kv == 0.0:
                vn_kv = 0.4
            lookup[bus_name.lower()] = pp.create_bus(net, vn_kv=vn_kv, name=bus_name)
        return lookup

    @staticmethod
    def _vsource_impedance() -> tuple[complex, complex]:
        """(Z1, Z0) in ohm of the active Vsource."""
        def parse(name: str) -> complex:
            values = [float(v) for v in re.findall(r"[-+0-9.eE]+", str(dss.Properties.Value(name) or ""))]
            return complex(values[0], values[1]) if len(values) >= 2 else 0j

        return parse("Z1"), parse("Z0")

    def _create_ext_grids(self, net: Any, bus_lookup: dict[str, int]) -> None:
        if not dss.Vsources.First():
            return
        while True:
            bus_name = dss.CktElement.BusNames()[0].split(".")[0].lower()
            if bus_name not in bus_lookup:
                raise ConversionError(f"OpenDSS source bus {bus_name} not found in bus lookup.")
            grid_bus = bus_lookup[bus_name]
            z1, z0 = self._vsource_impedance()
            kv = float(dss.Vsources.BasekV())
            if finite_source(z1, kv):
                # The Vsource is an EMF behind Z1/Z0; pandapower's external grid is
                # ideal. Keep the impedance as a branch from an internal bus.
                vn_kv = float(net.bus.at[grid_bus, "vn_kv"])
                grid_bus = pp.create_bus(net, vn_kv=vn_kv, name=f"{bus_name}{SOURCE_BUS_SUFFIX}")
                pp.create_line_from_parameters(
                    net, from_bus=grid_bus, to_bus=bus_lookup[bus_name], length_km=1.0,
                    r_ohm_per_km=z1.real, x_ohm_per_km=z1.imag, c_nf_per_km=0.0,
                    r0_ohm_per_km=(z0 or z1).real, x0_ohm_per_km=(z0 or z1).imag, c0_nf_per_km=0.0,
                    max_i_ka=1e3, name=f"vsource_{dss.Vsources.Name()}")
            pp.create_ext_grid(
                net,
                bus=grid_bus,
                vm_pu=float(dss.Vsources.PU()),
                va_degree=float(dss.Vsources.AngleDeg()),
                name=dss.Vsources.Name(),
                s_sc_max_mva=10000.0,
                s_sc_min_mva=8000.0,
                rx_max=0.1,
                rx_min=0.1,
                r0x0_max=0.1,
                r0x0_min=0.1,
                x0x_max=1.0,
                x0x_min=1.0,
            )
            if not dss.Vsources.Next():
                break

    def _create_lines(self, net: Any, bus_lookup: dict[str, int], *, is_unbalanced: bool) -> None:
        if not dss.Lines.First():
            return
        while True:
            name = dss.Lines.Name()
            bus1 = dss.Lines.Bus1().split(".")[0].lower()
            bus2 = dss.Lines.Bus2().split(".")[0].lower()
            length = float(dss.Lines.Length())
            length_km = length * _LENGTH_FACTORS_TO_KM.get(int(dss.Lines.Units()), 1.0)
            if length_km <= 0:
                length_km = 0.001
            (z1, z0), (c1, c0) = self._line_sequence_parameters()
            r_ohm, x_ohm, c_nf = z1.real * length, z1.imag * length, c1 * length
            r0_ohm, x0_ohm, c0_nf = z0.real * length, z0.imag * length, c0 * length
            if self._is_switch_like_line(name, r_ohm, x_ohm, c_nf):
                if is_unbalanced:
                    # runpp_3ph cannot robustly solve through zero-impedance bus-bus switches,
                    # so represent OpenDSS switch-like links as tiny physical lines instead.
                    tiny_length_km = 0.001
                    tiny_series_ohm = 1e-6
                    pp.create_line_from_parameters(
                        net,
                        from_bus=bus_lookup[bus1],
                        to_bus=bus_lookup[bus2],
                        length_km=tiny_length_km,
                        r_ohm_per_km=tiny_series_ohm / tiny_length_km,
                        x_ohm_per_km=tiny_series_ohm / tiny_length_km,
                        c_nf_per_km=0.0,
                        max_i_ka=max(float(dss.Lines.NormAmps()) / 1000.0, 0.001),
                        name=name,
                        r0_ohm_per_km=tiny_series_ohm / tiny_length_km,
                        x0_ohm_per_km=tiny_series_ohm / tiny_length_km,
                        c0_nf_per_km=0.0,
                    )
                    if not dss.Lines.Next():
                        break
                    continue
                pp.create_switch(
                    net,
                    bus=bus_lookup[bus1],
                    element=bus_lookup[bus2],
                    et="b",
                    closed=True,
                    type="LBS",
                    name=name,
                )
                if not dss.Lines.Next():
                    break
                continue
            pp.create_line_from_parameters(
                net,
                from_bus=bus_lookup[bus1],
                to_bus=bus_lookup[bus2],
                length_km=length_km,
                r_ohm_per_km=r_ohm / length_km,
                x_ohm_per_km=x_ohm / length_km,
                c_nf_per_km=c_nf / length_km,
                max_i_ka=max(float(dss.Lines.NormAmps()) / 1000.0, 0.001),
                name=name,
                r0_ohm_per_km=r0_ohm / length_km,
                x0_ohm_per_km=x0_ohm / length_km,
                c0_nf_per_km=c0_nf / length_km,
            )
            if not dss.Lines.Next():
                break

    @staticmethod
    def _sequence_from_phase_matrix(matrix: Any) -> tuple[complex, complex]:
        """(positive, zero) sequence value of an n-phase matrix (per unit length).

        Self value s = mean of the diagonal, mutual m = mean of the off-diagonal:
        positive = s - m, zero = s + 2 m (for 3 x 3 the diagonal of the
        symmetrical-component transform; exact for a transposed line, the
        transposition average for an untransposed one). A single conductor has
        positive = zero = its self value.
        """
        import numpy as np

        matrix = np.asarray(matrix, dtype=complex)
        n = matrix.shape[0]
        self_value = complex(np.trace(matrix) / n)
        if n == 1:
            return self_value, self_value
        mutual = complex((matrix.sum() - np.trace(matrix)) / (n * (n - 1)))
        return self_value - mutual, self_value + 2 * mutual

    def _line_sequence_parameters(self) -> tuple[tuple[complex, complex], tuple[float, float]]:
        """((z1, z0), (c1, c0)) per unit length of the active line, from its phase matrices.

        Lines.R1/X1/C1 keep their defaults when a line (or its LineCode) is
        defined by matrices, so they cannot be used; the matrices always hold
        the impedance OpenDSS solves with (also when r1/x1 were given)."""
        import numpy as np

        n = int(dss.Lines.Phases())
        z = (np.asarray(dss.Lines.RMatrix(), dtype=float) + 1j * np.asarray(dss.Lines.XMatrix(), dtype=float))
        c = np.asarray(dss.Lines.CMatrix(), dtype=float)
        z1, z0 = self._sequence_from_phase_matrix(z.reshape(n, n))
        c1, c0 = self._sequence_from_phase_matrix(c.reshape(n, n))
        # A DSS file carries at most ~12 significant digits; rounding removes the
        # round-off of the matrix arithmetic, so a line given by r1/x1/c1 imports
        # with exactly those values.
        return ((complex(_significant(z1.real), _significant(z1.imag)),
                 complex(_significant(z0.real), _significant(z0.imag))),
                (_significant(c1.real), _significant(c0.real)))

    def _is_switch_like_line(self, name: str, r_ohm: float, x_ohm: float, c_nf: float) -> bool:
        if name.lower().startswith("sw"):
            return True
        return abs(x_ohm) < 1e-12 and abs(c_nf) < 1e-12 and abs(r_ohm) <= 1e-3

    def _create_transformers(self, net: Any, bus_lookup: dict[str, int]) -> None:
        specs = self._collect_transformer_specs()
        if not specs:
            return
        for spec in self._aggregate_regulator_specs(specs):
            hv_bus_name, lv_bus_name = spec.buses
            pp.create_transformer_from_parameters(
                net,
                hv_bus=bus_lookup[hv_bus_name],
                lv_bus=bus_lookup[lv_bus_name],
                sn_mva=spec.sn_mva,
                vn_hv_kv=spec.vn_hv_kv,
                vn_lv_kv=spec.vn_lv_kv,
                vk_percent=spec.vk_percent,
                vkr_percent=spec.vkr_percent,
                pfe_kw=spec.pfe_kw,
                i0_percent=spec.i0_percent,
                tap_pos=spec.tap_pos,
                tap_neutral=spec.tap_neutral,
                tap_min=spec.tap_min,
                tap_max=spec.tap_max,
                tap_step_percent=spec.tap_step_percent,
                tap_side="lv",
                tap_changer_type="Ratio" if spec.tap_step_percent else None,
                name=spec.name,
                vector_group=spec.vector_group,
                vk0_percent=spec.vk_percent,
                vkr0_percent=spec.vkr_percent,
                mag0_percent=100.0,
                mag0_rx=0.0,
                si0_hv_partial=0.9,
                shift_degree=spec.shift_degree,
            )
            self._create_antifloat_shunts(net, bus_lookup, spec)

    @staticmethod
    def _create_antifloat_shunts(net: Any, bus_lookup: dict[str, int], spec: "_TransformerSpec") -> None:
        """OpenDSS's ppm_antifloat as explicit shunts.

        OpenDSS connects a small inductive admittance to ground at every winding
        terminal so that no winding floats. Measured on its YPrim (pinned DSS C-API):
        a pure susceptance consuming Q = 0.5 * ppm * 1e-6 * S_rated at 1 p.u. per
        wye winding, and two thirds of that per delta winding. pandapower has no
        such element, so it becomes a shunt.
        """
        if spec.ppm_antifloat <= 0:
            return
        for side, bus, connection in zip(("hv", "lv"), spec.buses, spec.connections):
            pp.create_shunt(net, bus=bus_lookup[bus], p_mw=0.0, q_mvar=antifloat_q_mvar(spec, connection),
                            name=f"{spec.name}_antifloat_{side}")

    def _reconcile_bus_nominal_voltages(self, net: Any) -> None:
        if not len(net.bus):
            return

        adjacency: dict[int, set[int]] = {int(idx): set() for idx in net.bus.index}
        if hasattr(net, "line"):
            for _, row in net.line.iterrows():
                from_bus = int(row.from_bus)
                to_bus = int(row.to_bus)
                adjacency.setdefault(from_bus, set()).add(to_bus)
                adjacency.setdefault(to_bus, set()).add(from_bus)
        if hasattr(net, "switch"):
            for _, row in net.switch.iterrows():
                if str(row.et).strip().lower() != "b":
                    continue
                bus = int(row.bus)
                other_bus = int(row.element)
                adjacency.setdefault(bus, set()).add(other_bus)
                adjacency.setdefault(other_bus, set()).add(bus)

        seeded_vn_kv: dict[int, float] = {}
        if hasattr(net, "ext_grid"):
            for _, row in net.ext_grid.iterrows():
                bus = int(row.bus)
                seeded_vn_kv.setdefault(bus, float(net.bus.at[bus, "vn_kv"]))
        if hasattr(net, "trafo"):
            for _, row in net.trafo.iterrows():
                seeded_vn_kv[int(row.hv_bus)] = float(row.vn_hv_kv)
                seeded_vn_kv[int(row.lv_bus)] = float(row.vn_lv_kv)

        visited: set[int] = set()
        for bus_idx in net.bus.index:
            start = int(bus_idx)
            if start in visited:
                continue

            component: list[int] = []
            stack = [start]
            while stack:
                current = stack.pop()
                if current in visited:
                    continue
                visited.add(current)
                component.append(current)
                stack.extend(neighbor for neighbor in adjacency.get(current, set()) if neighbor not in visited)

            component_seeds = {round(seeded_vn_kv[bus], 9) for bus in component if bus in seeded_vn_kv}
            if len(component_seeds) != 1:
                continue
            target_vn_kv = component_seeds.pop()
            for bus in component:
                net.bus.at[bus, "vn_kv"] = target_vn_kv

    def _collect_transformer_specs(self) -> list[_TransformerSpec]:
        specs: list[_TransformerSpec] = []
        if not dss.Transformers.First():
            return specs
        while True:
            name = dss.Transformers.Name()
            buses = tuple(entry.split(".")[0].lower() for entry in dss.CktElement.BusNames()[:2])
            if len(buses) < 2:
                raise ConversionError(f"Transformer {name} does not have two windings.")
            phase_count = int(dss.CktElement.NumPhases())
            kva = float(dss.Transformers.kVA())
            dss.Transformers.Wdg(1)
            vn_hv_kv = float(dss.Transformers.kV())
            percent_r_hv = float(dss.Transformers.R())
            dss.Transformers.Wdg(2)
            vn_lv_kv = float(dss.Transformers.kV())
            percent_r_lv = float(dss.Transformers.R())
            tap_pos = float(dss.Transformers.Tap())
            min_tap = float(dss.Transformers.MinTap())
            max_tap = float(dss.Transformers.MaxTap())
            num_taps = max(int(dss.Transformers.NumTaps()), 1)
            percent_r = percent_r_hv + percent_r_lv
            xhl = float(dss.Transformers.Xhl())
            try:
                noloadloss_pct = float(dss.Properties.Value("%noloadloss") or 0.0)
            except Exception:
                noloadloss_pct = 0.0
            try:
                imag_pct = float(dss.Properties.Value("%imag") or 0.0)
            except Exception:
                imag_pct = 0.0
            try:
                ppm_antifloat = float(dss.Properties.Value("ppm_antifloat") or 0.0)
            except Exception:
                ppm_antifloat = 0.0
            pfe_kw = max(kva / 1000.0, 0.001) * noloadloss_pct / 100.0 * 1000.0
            conn_pri, conn_sec = self._transformer_connections()
            shift_degree = self._transformer_shift_degree(conn_pri, conn_sec)
            bus_specs = dss.CktElement.BusNames()[:2]
            grounded = tuple(self._neutral_grounded(spec, phase_count) for spec in bus_specs)
            vector_group = self._transformer_vector_group(conn_pri, conn_sec, grounded)
            tap_step_percent = ((max_tap - min_tap) / num_taps) * 100.0 if num_taps else 0.0
            tap_pos_steps = int(round((tap_pos - 1.0) / (tap_step_percent / 100.0))) if tap_step_percent else 0
            tap_min = int(round((min_tap - 1.0) / (tap_step_percent / 100.0))) if tap_step_percent else 0
            tap_max = int(round((max_tap - 1.0) / (tap_step_percent / 100.0))) if tap_step_percent else 0
            specs.append(
                _TransformerSpec(
                    name=name,
                    buses=buses,
                    sn_mva=max(kva / 1000.0, 0.001),
                    vn_hv_kv=vn_hv_kv,
                    vn_lv_kv=vn_lv_kv,
                    # XHL is the leakage reactance; pandapower's vk_percent is the
                    # short-circuit impedance magnitude including the winding resistance.
                    vk_percent=max(math.hypot(xhl, percent_r), 0.001),
                    vkr_percent=max(percent_r, 0.0),
                    pfe_kw=pfe_kw,
                    # %imag is the magnetising (reactive) current and %noloadloss the
                    # core-loss current; pandapower's i0_percent is their magnitude.
                    i0_percent=math.hypot(imag_pct, noloadloss_pct),
                    ppm_antifloat=ppm_antifloat,
                    connections=(self._normalize_transformer_connection(conn_pri),
                                 self._normalize_transformer_connection(conn_sec)),
                    tap_pos=float(tap_pos_steps),
                    tap_neutral=0.0,
                    tap_min=float(tap_min),
                    tap_max=float(tap_max),
                    tap_step_percent=tap_step_percent,
                    phase_count=phase_count,
                    is_regulator=bool(re.match(r"reg\d+[a-z]?$", name, re.IGNORECASE)),
                    shift_degree=shift_degree,
                    vector_group=vector_group,
                )
            )
            if not dss.Transformers.Next():
                break
        return specs

    def _aggregate_regulator_specs(self, specs: list[_TransformerSpec]) -> list[_TransformerSpec]:
        aggregated: list[_TransformerSpec] = []
        grouped: dict[tuple[str, str], list[_TransformerSpec]] = {}
        for spec in specs:
            if spec.is_regulator and spec.phase_count < 3:
                grouped.setdefault(spec.buses, []).append(spec)
                continue
            aggregated.append(spec)

        for group in grouped.values():
            first = group[0]
            # A single-phase unit's kV is its winding voltage; wye-connected units are
            # line-to-neutral, so the three-phase equivalent is rated at sqrt(3) times it.
            line_to_line = 3 ** 0.5 if first.phase_count == 1 and first.vector_group.upper().startswith("Y") else 1.0
            aggregated.append(
                _TransformerSpec(
                    name=re.sub(r"[a-z]$", "", first.name, flags=re.IGNORECASE),
                    buses=first.buses,
                    sn_mva=sum(item.sn_mva for item in group),
                    vn_hv_kv=first.vn_hv_kv * line_to_line,
                    vn_lv_kv=first.vn_lv_kv * line_to_line,
                    vk_percent=max(max(item.vk_percent for item in group), 0.3),
                    vkr_percent=max(max(item.vkr_percent for item in group), 0.003),
                    pfe_kw=sum(item.pfe_kw for item in group),
                    i0_percent=max(item.i0_percent for item in group),
                    tap_pos=sum(item.tap_pos for item in group) / len(group),
                    tap_neutral=0.0,
                    tap_min=min(item.tap_min for item in group),
                    tap_max=max(item.tap_max for item in group),
                    tap_step_percent=first.tap_step_percent,
                    phase_count=3,
                    is_regulator=True,
                    shift_degree=first.shift_degree,
                    vector_group=first.vector_group,
                )
            )
        return aggregated

    def _transformer_connections(self) -> tuple[str, str]:
        raw = str(dss.Properties.Value("conns") or "")
        values = [entry.strip().lower() for entry in raw.strip("[]").split(",") if entry.strip()]
        if len(values) >= 2:
            return values[0], values[1]
        normalized = [self._normalize_transformer_connection(value) for value in values]
        if len(normalized) >= 2:
            return normalized[0], normalized[1]
        return "wye", "wye"

    def _normalize_transformer_connection(self, value: str) -> str:
        text = value.strip().lower()
        if text.startswith("delta"):
            return "delta"
        if text.startswith("wye") or text.startswith("ln") or text.startswith("star"):
            return "wye"
        return text

    def _transformer_shift_degree(self, primary: str, secondary: str) -> float:
        primary = self._normalize_transformer_connection(primary)
        secondary = self._normalize_transformer_connection(secondary)
        if primary == "delta" and secondary == "wye":
            return 30.0
        if primary == "wye" and secondary == "delta":
            return -30.0
        return 0.0

    @staticmethod
    def _neutral_grounded(bus_spec: str, phases: int) -> bool:
        """Whether a wye winding's neutral is on node 0 (ground).

        OpenDSS connects the conductor after the phase conductors to node 0 unless
        the bus specification names another node (``bus.1.2.3.4``)."""
        nodes = [node for node in str(bus_spec).split(".")[1:] if node.strip()]
        neutral = nodes[phases] if len(nodes) > phases else "0"
        return neutral.strip() == "0"

    def _transformer_vector_group(
        self, primary: str, secondary: str, grounded: tuple[bool, ...] = (True, True)
    ) -> str:
        primary = self._normalize_transformer_connection(primary)
        secondary = self._normalize_transformer_connection(secondary)
        hv_grounded = grounded[0] if grounded else True
        lv_grounded = grounded[1] if len(grounded) > 1 else True
        hv = "D" if primary == "delta" else ("YN" if hv_grounded else "Y")
        lv = "d" if secondary == "delta" else ("yn" if lv_grounded else "y")
        return hv + lv

    def _create_loads(self, net: Any, bus_lookup: dict[str, int]) -> None:
        if not dss.Loads.First():
            return
        while True:
            bus_name, nodes = self._parse_bus_spec(dss.CktElement.BusNames()[0])
            p_mw = float(dss.Loads.kW()) / 1000.0
            q_mvar = float(dss.Loads.kvar()) / 1000.0
            phases = int(dss.Loads.Phases())
            is_delta = bool(dss.Loads.IsDelta())

            if phases == 3 and sorted(nodes)[:3] == [1, 2, 3] and not is_delta:
                pp.create_load(
                    net,
                    bus=bus_lookup[bus_name],
                    p_mw=p_mw,
                    q_mvar=q_mvar,
                    name=dss.Loads.Name(),
                )
            else:
                phase_nodes = [node for node in nodes if node in _PHASE_BY_NODE]
                phase_count = max(1, len(phase_nodes))
                per_phase_p = p_mw / phase_count
                per_phase_q = q_mvar / phase_count
                kwargs = {
                    "p_a_mw": 0.0,
                    "q_a_mvar": 0.0,
                    "p_b_mw": 0.0,
                    "q_b_mvar": 0.0,
                    "p_c_mw": 0.0,
                    "q_c_mvar": 0.0,
                }
                for node in phase_nodes:
                    phase = _PHASE_BY_NODE[node]
                    kwargs[f"p_{phase}_mw"] = per_phase_p
                    kwargs[f"q_{phase}_mvar"] = per_phase_q
                pp.create_asymmetric_load(
                    net,
                    bus=bus_lookup[bus_name],
                    name=dss.Loads.Name(),
                    type="delta" if is_delta else "wye",
                    pmc_model=1,
                    pmc_nodes=",".join(str(node) for node in phase_nodes),
                    pmc_vminpu=float(dss.Loads.Vminpu()),
                    pmc_vmaxpu=float(dss.Loads.Vmaxpu()),
                    pmc_base_p_a_mw=kwargs["p_a_mw"],
                    pmc_base_q_a_mvar=kwargs["q_a_mvar"],
                    pmc_base_p_b_mw=kwargs["p_b_mw"],
                    pmc_base_q_b_mvar=kwargs["q_b_mvar"],
                    pmc_base_p_c_mw=kwargs["p_c_mw"],
                    pmc_base_q_c_mvar=kwargs["q_c_mvar"],
                    **kwargs,
                )
            if not dss.Loads.Next():
                break

    def _create_capacitors(self, net: Any, bus_lookup: dict[str, int]) -> None:
        if not dss.Capacitors.First():
            return
        while True:
            name = dss.Capacitors.Name()
            bus_name, nodes = self._parse_bus_spec(dss.CktElement.BusNames()[0])
            phases = int(dss.CktElement.NumPhases())
            is_delta = bool(dss.Capacitors.IsDelta())
            q_mvar_total = float(dss.Capacitors.kvar()) / 1000.0
            phase_nodes = [node for node in nodes if node in _PHASE_BY_NODE]
            if phases >= 3 and not phase_nodes:
                phase_nodes = [1, 2, 3]
            phase_count = max(1, len(phase_nodes))
            per_phase_q = q_mvar_total / phase_count
            kwargs = {
                "p_a_mw": 0.0,
                "p_b_mw": 0.0,
                "p_c_mw": 0.0,
                "q_a_mvar": 0.0,
                "q_b_mvar": 0.0,
                "q_c_mvar": 0.0,
            }
            for node in phase_nodes:
                phase = _PHASE_BY_NODE[node]
                kwargs[f"q_{phase}_mvar"] = per_phase_q
            pp.create_asymmetric_sgen(
                net,
                bus=bus_lookup[bus_name],
                name=name,
                type="delta" if is_delta else "wye",
                **kwargs,
            )
            if not dss.Capacitors.Next():
                break

    def _extract_bus_voltages(self) -> dict[str, complex]:
        voltages: dict[str, complex] = {}
        for bus_name in dss.Circuit.AllBusNames():
            dss.Circuit.SetActiveBus(bus_name)
            values = dss.Bus.puVmagAngle()
            if len(values) < 2:
                continue
            vm_pu = float(values[0])
            va_rad = math.radians(float(values[1]))
            voltages[bus_name] = complex(vm_pu * math.cos(va_rad), vm_pu * math.sin(va_rad))
        return voltages

    def _extract_node_voltages(self) -> dict[str, complex]:
        node_voltages: dict[str, complex] = {}
        for bus_name in dss.Circuit.AllBusNames():
            dss.Circuit.SetActiveBus(bus_name)
            nodes = dss.Bus.Nodes()
            values = dss.Bus.puVmagAngle()
            for idx, node in enumerate(nodes):
                offset = idx * 2
                if offset + 1 >= len(values):
                    continue
                vm_pu = float(values[offset])
                va_rad = math.radians(float(values[offset + 1]))
                node_voltages[f"{bus_name}.{int(node)}"] = complex(
                    vm_pu * math.cos(va_rad),
                    vm_pu * math.sin(va_rad),
                )
        return node_voltages

    def _is_unbalanced_circuit(self) -> bool:
        for bus_name in dss.Circuit.AllBusNames():
            dss.Circuit.SetActiveBus(bus_name)
            if len(dss.Bus.Nodes()) != 3:
                return True
        if dss.Loads.First():
            while True:
                _, nodes = self._parse_bus_spec(dss.CktElement.BusNames()[0])
                if int(dss.Loads.Phases()) != 3 or sorted(nodes)[:3] != [1, 2, 3]:
                    return True
                if not dss.Loads.Next():
                    break
        return False

    def _parse_bus_spec(self, value: str) -> tuple[str, list[int]]:
        parts = [part.strip() for part in value.split(".") if part.strip()]
        bus_name = parts[0].lower()
        nodes: list[int] = []
        for part in parts[1:]:
            try:
                nodes.append(int(part))
            except ValueError:
                continue
        return bus_name, nodes


def import_opendss(path: str | Path, **kwargs: Any) -> CanonicalCase:
    return OpenDSSImportAdapter().import_case(path, **kwargs)


def solve_opendss_reference(path: str | Path) -> OpenDSSResultSnapshot:
    return OpenDSSImportAdapter().solve_source_case(path)


def _extract_dss_path_references(contents: str) -> list[str]:
    references: list[str] = []
    for line in contents.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("!") or stripped.startswith("//"):
            continue
        match = _DSS_PATH_COMMAND.match(stripped)
        if not match:
            continue
        candidate = match.group(2).split("!")[0].strip()
        candidate = candidate.strip("\"'()[]")
        if candidate:
            references.append(candidate)
    return references


def _is_absolute_dss_reference(reference: str) -> bool:
    pure = Path(reference)
    return pure.is_absolute() or re.match(r"^[A-Za-z]:[/\\\\]", reference) is not None


def _resolve_case_insensitive_path(base_dir: Path, reference: str) -> Path | None:
    current = base_dir
    for part in Path(reference).parts:
        try:
            current = next(entry for entry in current.iterdir() if entry.name.lower() == part.lower())
        except StopIteration:
            return None
    return current


__all__ = [
    "OpenDSSImportAdapter",
    "OpenDSSResultSnapshot",
    "_TransformerSpec",
    "_extract_dss_path_references",
    "_is_absolute_dss_reference",
    "_resolve_case_insensitive_path",
    "import_opendss",
    "solve_opendss_reference",
]
