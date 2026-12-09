from __future__ import annotations

from dataclasses import dataclass
import math
from pathlib import Path
from typing import Any

import pandas as pd
import pandapower as pp
from pandapower.plotting.geo import convert_geodata_to_geojson
import pypsa

from powermodelconverter.core.contracts import ImportAdapter
from powermodelconverter.core.pandapower_backend import PandapowerAdapter
from powermodelconverter.core.model import CanonicalCase
from powermodelconverter.exporters.support import active_elements, refuse_unsupported

# element tables the PyPSA writer represents
PYPSA_TABLES = ("line", "trafo", "shunt", "load", "ext_grid", "gen", "sgen")


@dataclass(slots=True)
class PypsaResultSnapshot:
    slack_p_mw: float
    slack_q_mvar: float
    voltages: dict[str, complex]
    # Branch-flow and Y-bus checks: state after pf(), Y on a 1 MVA base.
    check_state: Any = None


class PypsaAdapter:
    format_name = "pypsa"

    def __init__(self) -> None:
        self._pandapower = PandapowerAdapter()

    def import_case(self, source: str | Path) -> CanonicalCase:
        path = Path(source)
        network = self.load_network(path)
        self._assert_supported_pypsa_network(network)
        net = self.pypsa_to_pandapower(network)
        return self._pandapower.to_canonical(
            net,
            case_id=path.stem if path.is_file() else path.name,
            source_format=self.format_name,
            metadata={
                "import_backend": f"pypsa:{self._detect_storage_format(path)}",
                "pypsa_snapshot": str(network.snapshots[0]),
            },
            source_path=path,
        )

    def load_network(self, source: str | Path) -> pypsa.Network:
        path = Path(source)
        network = pypsa.Network()
        if path.is_dir():
            network.import_from_csv_folder(path)
            return network
        suffix = path.suffix.lower()
        if suffix in {".nc", ".netcdf"}:
            network.import_from_netcdf(path)
            return network
        if suffix in {".h5", ".hdf5"}:
            network.import_from_hdf5(path)
            return network
        raise ValueError(f"Unsupported PyPSA source format for {path}. Use a .nc/.netcdf, .h5/.hdf5, or CSV folder.")

    def solve_source_case(self, source: str | Path) -> PypsaResultSnapshot:
        network = self.load_network(source)
        self._assert_supported_pypsa_network(network)
        return self._solve_network(network)

    def export_netcdf(self, case: CanonicalCase, destination: str | Path) -> Path:
        path = Path(destination)
        path.parent.mkdir(parents=True, exist_ok=True)
        network = self.to_net(case)
        network.export_to_netcdf(path)
        return path

    def to_net(self, case: CanonicalCase) -> pypsa.Network:
        if case.is_unbalanced:
            raise ValueError("PyPSA export is only supported for balanced cases.")
        net = active_elements(self._pandapower.to_net(case))
        refuse_unsupported(net, PYPSA_TABLES, "PyPSA")
        normalized = self._normalize_pandapower_names(net)
        network = self.pandapower_to_pypsa(normalized)
        self._assert_supported_pypsa_network(network)
        return network

    def pandapower_to_pypsa(self, net: Any) -> pypsa.Network:
        network = pypsa.Network()
        network.set_snapshots(["now"])
        network.name = str(getattr(net, "name", "") or "Unnamed Network")
        network.f_hz = float(getattr(net, "f_hz", 50.0) or 50.0)
        network.sn_mva = float(getattr(net, "sn_mva", 1.0) or 1.0)

        bus_names: dict[int, str] = {}
        for bus_idx, row in net.bus.iterrows():
            bus_name = str(row["name"])
            network.add(
                "Bus",
                bus_name,
                v_nom=float(row.vn_kv),
                type="" if "type" not in row or pd.isna(row.type) else str(row.type),
                carrier="AC",
                v_mag_pu_set=1.0,
                v_mag_pu_min=0.0,
                v_mag_pu_max=float("inf"),
            )
            bus_names[int(bus_idx)] = bus_name

        if hasattr(net, "bus_geodata") and net.bus_geodata is not None and not net.bus_geodata.empty:
            for bus_idx, row in net.bus_geodata.iterrows():
                if bus_idx not in bus_names:
                    continue
                if "x" in row and pd.notna(row.x):
                    network.buses.at[bus_names[int(bus_idx)], "x"] = float(row.x)
                if "y" in row and pd.notna(row.y):
                    network.buses.at[bus_names[int(bus_idx)], "y"] = float(row.y)

        for line_name, row in net.line.iterrows():
            parallel = max(int(row.parallel), 1) if "parallel" in row and pd.notna(row.parallel) else 1
            length_km = float(row.length_km) if float(row.length_km) > 0 else 1.0
            b = 2.0 * math.pi * network.f_hz * float(row.c_nf_per_km) * 1e-9 * length_km * parallel
            g = float(row.g_us_per_km) * 1e-6 * length_km * parallel if "g_us_per_km" in row and pd.notna(row.g_us_per_km) else 0.0
            max_i_ka = float(row.max_i_ka) if "max_i_ka" in row and pd.notna(row.max_i_ka) else 1.0
            v_nom = float(net.bus.at[int(row.from_bus), "vn_kv"])
            network.add(
                "Line",
                str(row["name"]),
                bus0=bus_names[int(row.from_bus)],
                bus1=bus_names[int(row.to_bus)],
                r=float(row.r_ohm_per_km) * length_km / parallel,
                x=float(row.x_ohm_per_km) * length_km / parallel,
                b=b,
                g=g,
                # three-phase rating: S = sqrt(3) * V_LL * I
                s_nom=math.sqrt(3) * max_i_ka * v_nom * parallel,
                num_parallel=float(parallel),
                length=length_km,
            )

        for name, params in _pypsa_transformer_parameters(net).items():
            row = net.trafo.loc[name]
            network.add(
                "Transformer",
                str(row["name"]),
                bus0=bus_names[int(row.hv_bus)],
                bus1=bus_names[int(row.lv_bus)],
                model="t",
                **params,
            )

        for _, row in net.shunt.iterrows() if hasattr(net, "shunt") else []:
            vn_kv = float(row.vn_kv) if "vn_kv" in row and pd.notna(row.vn_kv) and float(row.vn_kv) > 0 else float(net.bus.at[int(row.bus), "vn_kv"])
            base = vn_kv * vn_kv
            network.add(
                "ShuntImpedance",
                str(row["name"]),
                bus=bus_names[int(row.bus)],
                # pandapower p_mw/q_mvar are consumption at 1 p.u.; an admittance
                # g + jb to ground consumes P = g V^2 and Q = -b V^2.
                g=float(row.p_mw) / base,
                b=-float(row.q_mvar) / base,
            )

        for _, row in net.load.iterrows():
            network.add(
                "Load",
                str(row["name"]),
                bus=bus_names[int(row.bus)],
                p_set=float(row.p_mw),
                q_set=float(row.q_mvar),
            )

        for _, row in net.ext_grid.iterrows():
            generator_name = str(row["name"])
            bus_name = bus_names[int(row.bus)]
            network.add(
                "Generator",
                generator_name,
                bus=bus_name,
                control="Slack",
                p_nom=max(float(row.max_p_mw), 0.0) if "max_p_mw" in row and pd.notna(row.max_p_mw) else 0.0,
                p_set=0.0,
                q_set=0.0,
            )
            network.buses.at[bus_name, "v_mag_pu_set"] = float(row.vm_pu) if "vm_pu" in row and pd.notna(row.vm_pu) else 1.0

        for _, row in net.gen.iterrows():
            generator_name = str(row["name"])
            bus_name = bus_names[int(row.bus)]
            p_nom = max(float(row.max_p_mw), abs(float(row.p_mw)), 0.0) if "max_p_mw" in row and pd.notna(row.max_p_mw) else abs(float(row.p_mw))
            # the active-power box as per-unit of p_nom (PyPSA's representation)
            p_min_pu = (float(row.min_p_mw) / p_nom if "min_p_mw" in row and pd.notna(row.min_p_mw) and p_nom > 0
                        else 0.0)
            network.add(
                "Generator",
                generator_name,
                bus=bus_name,
                control="PV",
                p_nom=p_nom,
                p_min_pu=p_min_pu,
                p_set=float(row.p_mw),
                q_set=0.0,
            )
            network.buses.at[bus_name, "v_mag_pu_set"] = float(row.vm_pu) if "vm_pu" in row and pd.notna(row.vm_pu) else 1.0

        for _, row in net.sgen.iterrows():
            network.add(
                "Generator",
                str(row["name"]),
                bus=bus_names[int(row.bus)],
                control="PQ",
                p_nom=max(abs(float(row.p_mw)), 1e-9),
                p_set=float(row.p_mw),
                q_set=float(row.q_mvar),
            )

        return network

    def pypsa_to_pandapower(self, network: pypsa.Network) -> Any:
        self._assert_supported_pypsa_network(network)
        net = pp.create_empty_network(
            sn_mva=float(getattr(network, "sn_mva", 1.0) or 1.0),
            f_hz=float(getattr(network, "f_hz", 50.0) or 50.0),
        )
        bus_lookup: dict[str, int] = {}

        for bus_name, row in network.buses.iterrows():
            idx = pp.create_bus(
                net,
                vn_kv=float(row.v_nom),
                name=str(bus_name),
                type=str(row.type) if "type" in row and pd.notna(row.type) else "b",
            )
            bus_lookup[str(bus_name)] = idx

        self._apply_bus_geodata_from_pypsa(network=network, net=net, bus_lookup=bus_lookup)

        for line_name, row in network.lines.iterrows():
            length_km = float(row.length) if "length" in row and float(row.length) > 0 else 1.0
            parallel = max(int(round(float(row.num_parallel))), 1) if "num_parallel" in row else 1
            c_nf_per_km = float(row.b) / (2 * math.pi * net.f_hz) * 1e9 / (length_km * parallel) if float(row.b) else 0.0
            g_us_per_km = float(row.g) * 1e6 / (length_km * parallel) if float(row.g) else 0.0
            # three-phase rating: I = S / (sqrt(3) * V_LL)
            max_i_ka_total = (float(row.s_nom) / (math.sqrt(3) * float(network.buses.loc[row.bus0, "v_nom"]))
                              if float(row.s_nom) else 1.0)
            max_i_ka = max_i_ka_total / parallel
            pp.create_line_from_parameters(
                net,
                from_bus=bus_lookup[str(row.bus0)],
                to_bus=bus_lookup[str(row.bus1)],
                length_km=length_km,
                r_ohm_per_km=float(row.r) * parallel / length_km,
                x_ohm_per_km=float(row.x) * parallel / length_km,
                c_nf_per_km=c_nf_per_km,
                g_us_per_km=g_us_per_km,
                max_i_ka=max_i_ka,
                parallel=parallel,
                name=str(line_name),
                # PyPSA's s_nom is the rating itself, so the element is loaded to
                # 100 % at its own limit. pandapower needs this second field to
                # emit a thermal limit at all: build_branch sets RATE_A from
                # max_i_ka *and* max_loading_percent, and without the latter it
                # writes RATE_A = 0, which PowerModels reads as unlimited. The
                # rating then silently disappears between the hub and any OPF
                # built on it -- a DC OPF on the converted model becomes
                # unconstrained apart from power balance.
                max_loading_percent=100.0,
            )

        for trafo_name, row in network.transformers.iterrows():
            z = math.hypot(float(row.r), float(row.x))
            y = math.hypot(float(row.g), float(row.b))
            sn_mva = float(row.s_nom)
            raw_tap_side = None if "tap_side" not in row or pd.isna(row.tap_side) else str(row.tap_side).strip().lower()
            tap_side = None
            if raw_tap_side in {"0", "hv", "high", "high_voltage"}:
                tap_side = "hv"
            elif raw_tap_side in {"1", "lv", "low", "low_voltage"}:
                tap_side = "lv"
            # PyPSA puts tap_ratio on bus0 (tap_side 0) or bus1 (tap_side 1) with r, x, g, b per unit on
            # s_nom at the bus nominal voltages. pandapower expresses the same transformer through its
            # rated winding voltages: the ratio on the tapped side's rating. On the LV side pandapower
            # also refers the impedances to that rating (x tau**2), which is where PyPSA has them.
            tau = float(row.tap_ratio) if "tap_ratio" in row and pd.notna(row.tap_ratio) else 1.0
            if not tau > 0.0:
                raise ValueError(f"PyPSA transformer {trafo_name} has tap_ratio={row.tap_ratio}; refusing.")
            vn_hv_kv = float(network.buses.loc[row.bus0, "v_nom"])
            vn_lv_kv = float(network.buses.loc[row.bus1, "v_nom"])
            if tap_side == "lv":
                vn_lv_kv *= tau
            else:
                vn_hv_kv *= tau
            pp.create_transformer_from_parameters(
                net,
                hv_bus=bus_lookup[str(row.bus0)],
                lv_bus=bus_lookup[str(row.bus1)],
                sn_mva=sn_mva,
                vn_hv_kv=vn_hv_kv,
                vn_lv_kv=vn_lv_kv,
                vkr_percent=float(row.r) * 100.0,
                vk_percent=z * 100.0,
                pfe_kw=float(row.g) * sn_mva * 1000.0,
                i0_percent=y * 100.0,
                shift_degree=float(row.phase_shift) if "phase_shift" in row else 0.0,
                tap_side=tap_side,
                name=str(trafo_name),
                max_loading_percent=100.0,
            )

        for shunt_name, row in network.shunt_impedances.iterrows():
            vn_kv = float(network.buses.loc[row.bus, "v_nom"])
            pp.create_shunt(
                net,
                bus=bus_lookup[str(row.bus)],
                p_mw=float(row.g) * vn_kv * vn_kv,
                q_mvar=-float(row.b) * vn_kv * vn_kv,
                vn_kv=vn_kv,
                name=str(shunt_name),
            )

        for load_name, row in network.loads.iterrows():
            pp.create_load(
                net,
                bus=bus_lookup[str(row.bus)],
                p_mw=float(row.p_set),
                q_mvar=float(row.q_set),
                name=str(load_name),
            )

        demoted_slacks = _demoted_slack_generators(network)
        for generator_name, row in network.generators.iterrows():
            control = str(row.control)
            # At most one reference per AC island, exactly as PyPSA's own
            # find_slack_bus decides it (see _demoted_slack_generators).
            if control == "Slack" and str(generator_name) in demoted_slacks:
                control = "PV"
            vm_pu = float(row.vm_pu) if "vm_pu" in row and pd.notna(row.vm_pu) else float(
                network.buses.loc[row.bus, "v_mag_pu_set"]
            )
            if control == "Slack":
                index = pp.create_ext_grid(
                    net,
                    bus=bus_lookup[str(row.bus)],
                    vm_pu=vm_pu,
                    name=str(generator_name),
                    **_pypsa_generator_limits(row),
                )
                # A PyPSA Slack is an ordinary priced, capacity-bounded machine
                # that also sets the angle reference. Mapping it to a bare
                # ext_grid keeps the reference but discards both, leaving an
                # unbounded zero-cost source: an OPF on the converted model then
                # dispatches it ahead of everything else and reconstructs a
                # different problem from the one the source tool solved.
                _carry_marginal_cost(net, row, element=index, et="ext_grid")
            elif control == "PV":
                index = pp.create_gen(
                    net,
                    bus=bus_lookup[str(row.bus)],
                    p_mw=float(row.p_set),
                    vm_pu=vm_pu,
                    name=str(generator_name),
                    **_pypsa_generator_limits(row),
                )
                _carry_marginal_cost(net, row, element=index, et="gen")
            else:
                index = pp.create_sgen(
                    net,
                    bus=bus_lookup[str(row.bus)],
                    p_mw=float(row.p_set),
                    q_mvar=float(row.q_set),
                    name=str(generator_name),
                    **_pypsa_generator_limits(row),
                )
                _carry_marginal_cost(net, row, element=index, et="sgen")

        return net

    def _apply_bus_geodata_from_pypsa(
        self,
        *,
        network: pypsa.Network,
        net: Any,
        bus_lookup: dict[str, int],
    ) -> None:
        if "x" not in network.buses.columns or "y" not in network.buses.columns:
            return

        geodata_rows: list[dict[str, float | int]] = []
        for bus_name in network.buses.index:
            x_raw = network.buses.at[bus_name, "x"]
            y_raw = network.buses.at[bus_name, "y"]
            if pd.isna(x_raw) or pd.isna(y_raw):
                continue
            try:
                x_val = float(x_raw)
                y_val = float(y_raw)
            except Exception:
                continue
            if not math.isfinite(x_val) or not math.isfinite(y_val):
                continue
            geodata_rows.append(
                {
                    "bus": int(bus_lookup[str(bus_name)]),
                    "x": x_val,
                    "y": y_val,
                }
            )

        if not geodata_rows:
            return

        geodata_df = pd.DataFrame(geodata_rows).drop_duplicates(subset=["bus"]).set_index("bus")
        net.bus_geodata = geodata_df.reindex(net.bus.index)

        try:
            convert_geodata_to_geojson(net)
        except Exception:
            pass

    def run_power_flow(self, case: CanonicalCase) -> PypsaResultSnapshot:
        network = self.to_net(case)
        return self._solve_network(network)

    def solve_network_file(self, path: Path) -> PypsaResultSnapshot:
        network = self.load_network(path)
        self._assert_supported_pypsa_network(network)
        return self._solve_network(network)

    def _solve_network(self, network: pypsa.Network) -> PypsaResultSnapshot:
        self._assert_supported_pypsa_network(network)
        snapshot = network.snapshots[0]
        network.pf()
        voltages: dict[str, complex] = {}
        for bus_name in network.buses.index:
            vm = float(network.buses_t.v_mag_pu.loc[snapshot, bus_name])
            va = float(network.buses_t.v_ang.loc[snapshot, bus_name])
            voltages[str(bus_name)] = complex(vm * math.cos(va), vm * math.sin(va))

        slack_names = network.generators.index[network.generators.control == "Slack"]
        slack_p = 0.0
        slack_q = 0.0
        for generator_name in slack_names:
            slack_p += float(network.generators_t.p.loc[snapshot, generator_name])
            slack_q += float(network.generators_t.q.loc[snapshot, generator_name])

        from powermodelconverter.checks.extract_pypsa import pypsa_state
        from powermodelconverter.checks.routes import capture, with_base

        check_state = with_base(capture("pypsa", lambda: pypsa_state(network, hub_base_mva=1.0, snapshot=snapshot)), 1.0)
        return PypsaResultSnapshot(slack_p_mw=slack_p, slack_q_mvar=slack_q, voltages=voltages, check_state=check_state)

    def _assert_supported_pypsa_network(self, network: pypsa.Network) -> None:
        unsupported = []
        for component_name in ("links", "stores", "storage_units"):
            component = getattr(network, component_name, None)
            if component is not None and not component.empty:
                unsupported.append(component_name)
        if unsupported:
            names = ", ".join(unsupported)
            raise ValueError(
                f"PyPSA support currently targets AC transmission-style networks only. Unsupported populated components: {names}."
            )

    def _normalize_pandapower_names(self, net: Any) -> Any:
        normalized = pp.from_json_string(pp.to_json(net, filename=None))
        for table_name in ("bus", "line", "trafo", "load", "gen", "sgen", "ext_grid", "shunt"):
            table = getattr(normalized, table_name, None)
            if table is None or table.empty or "name" not in table.columns:
                continue
            names = []
            counts: dict[str, int] = {}
            for idx, value in table["name"].items():
                if pd.isna(value) or not str(value).strip():
                    base = f"{table_name}_{idx}"
                else:
                    base = str(value).strip()
                counts[base] = counts.get(base, 0) + 1
                suffix = counts[base]
                names.append(base if suffix == 1 else f"{base}_{suffix}")
            table["name"] = names
        return normalized

    def _detect_storage_format(self, path: Path) -> str:
        if path.is_dir():
            return "csv_folder"
        suffix = path.suffix.lower()
        if suffix in {".nc", ".netcdf"}:
            return "netcdf"
        if suffix in {".h5", ".hdf5"}:
            return "hdf5"
        return suffix.lstrip(".") or "unknown"



def _pypsa_transformer_parameters(net: Any) -> dict[Any, dict[str, float]]:
    """PyPSA parameters of every two-winding transformer, taken from pandapower's own branch model.

    pandapower applies the ratio of the (tapped) rated winding voltages against the bus nominal
    voltages on the high-voltage side and refers the leakage impedance and the magnetising branch to
    the tapped low-voltage rating: both scale with k**2, k = vn_lv_kv (tapped) / bus vn_kv on the LV
    side. PyPSA's ``tap_side=0`` puts the ratio on ``bus0`` with the impedance behind it, which is the
    same arrangement. Rated voltages equal to the bus voltages give k = 1 and the ratio of the tap
    changer alone. Parallel units become one transformer of the combined rating, whose per-unit
    values are those of one unit. The T split must be symmetric, as in PyPSA's T model.
    """
    try:
        from pandapower.build_branch import _calc_r_x_from_dataframe, _calc_tap_from_dataframe, _calc_y_from_dataframe
    except ImportError as exc:  # internal pandapower API, checked with 3.4.0 to 3.5.4
        raise ValueError(
            f"PyPSA export needs pandapower's internal branch functions (pandapower.build_branch), which "
            f"pandapower {pp.__version__} does not provide; it was checked with pandapower 3.4.0 to 3.5.4.") from exc

    trafo = net.trafo
    if trafo.empty:
        return {}
    for column in ("leakage_resistance_ratio_hv", "leakage_reactance_ratio_hv"):
        if column in trafo.columns:
            ratios = trafo[column].dropna().astype(float)
            asymmetric = ratios[(ratios - 0.5).abs() > 1e-12]
            if not asymmetric.empty:
                raise ValueError(
                    f"PyPSA export does not support transformers with {column} != 0.5 "
                    f"({', '.join(str(trafo.at[i, 'name']) for i in asymmetric.index)}); PyPSA's T model splits "
                    "the leakage impedance equally. Refusing instead of changing the model.")

    had_options = "_options" in net
    previous = net["_options"] if had_options else None
    net["_options"] = {"calculate_voltage_angles": True, "mode": "pf"}
    try:
        vn_trafo_hv, vn_trafo_lv, shift = _calc_tap_from_dataframe(net, trafo)
    finally:
        if had_options:
            net["_options"] = previous
        else:
            del net["_options"]
    vn_bus_hv = net.bus.vn_kv.loc[trafo.hv_bus.values].to_numpy(dtype=float)
    vn_bus_lv = net.bus.vn_kv.loc[trafo.lv_bus.values].to_numpy(dtype=float)
    sn_net = float(net.sn_mva)
    table = net.get("trafo_characteristic_table") if "trafo_characteristic_table" in net else None
    if table is not None and getattr(table, "empty", True):
        table = None
    # On the network base, as pandapower builds the branch: impedance x k**2 / parallel, admittance / k**2 x parallel.
    r_net, x_net = _calc_r_x_from_dataframe("pf", trafo, vn_bus_lv, vn_trafo_lv, sn_net,
                                            trafo_characteristic_table=table)
    g_net, b_net = _calc_y_from_dataframe("pf", trafo, vn_bus_lv, vn_trafo_lv, sn_net)
    ratio = (vn_trafo_hv / vn_trafo_lv) / (vn_bus_hv / vn_bus_lv)

    parallel = trafo.parallel.fillna(1).astype(float).clip(lower=1.0).to_numpy() if "parallel" in trafo else 1.0
    s_nom = trafo.sn_mva.astype(float).to_numpy() * parallel
    out: dict[Any, dict[str, float]] = {}
    for i, name in enumerate(trafo.index):
        to_snom = s_nom[i] / sn_net  # per unit on the network base -> per unit on s_nom
        out[name] = {
            "s_nom": float(s_nom[i]),
            "r": float(r_net[i] * to_snom),
            "x": float(x_net[i] * to_snom),
            "g": float(g_net[i] / to_snom),
            "b": float(b_net[i] / to_snom),
            "tap_ratio": float(ratio[i]),
            "tap_side": 0,
            "phase_shift": float(shift[i]),
        }
    return out


class PypsaImportAdapter(ImportAdapter):
    source_format = "pypsa"

    def __init__(self) -> None:
        self._pypsa = PypsaAdapter()

    def import_case(self, source: str | Path, **kwargs: Any) -> CanonicalCase:
        return self._pypsa.import_case(source)


def import_pypsa(path: str | Path, **kwargs: Any) -> CanonicalCase:
    return PypsaImportAdapter().import_case(path, **kwargs)


def solve_pypsa_reference(path: str | Path) -> PypsaResultSnapshot:
    return PypsaAdapter().solve_source_case(path)


__all__ = [
    "PypsaAdapter",
    "PypsaImportAdapter",
    "PypsaResultSnapshot",
    "import_pypsa",
    "solve_pypsa_reference",
]



def _ac_island_labels(network: Any) -> dict[str, str]:
    """Group buses into galvanically connected AC islands.

    Union-find over lines and transformers only. DC links are deliberately not
    traversed: PyPSA splits sub-networks at them, and each side carries its own
    voltage-angle reference.

    Computed here rather than read from ``network.buses.sub_network`` because
    that column is only populated once ``determine_network_topology()`` has run,
    and an importer must not depend on -- or trigger -- a mutation of the caller's
    network.
    """
    parent: dict[str, str] = {}

    def find(node: str) -> str:
        parent.setdefault(node, node)
        root = node
        while parent[root] != root:
            root = parent[root]
        while parent[node] != root:
            parent[node], node = root, parent[node]
        return root

    def union(left: str, right: str) -> None:
        left_root, right_root = find(left), find(right)
        if left_root != right_root:
            parent[left_root] = right_root

    for bus_name in network.buses.index:
        find(str(bus_name))
    for frame in (network.lines, network.transformers):
        if frame is None or frame.empty:
            continue
        for bus0, bus1 in zip(frame.bus0.astype(str), frame.bus1.astype(str)):
            union(bus0, bus1)
    return {str(bus_name): find(str(bus_name)) for bus_name in network.buses.index}


def _demoted_slack_generators(network: Any) -> set[str]:
    """Slack generators PyPSA would itself demote to PV control.

    A PyPSA sub-network has exactly one voltage-angle reference:
    ``sub_network.find_slack_bus`` keeps the first ``control="Slack"`` generator
    it encounters and rewrites every further one on the same sub-network to
    ``control="PV"``. Mapping each Slack generator to its own pandapower
    ``ext_grid`` gives the converted model more reference buses than the network
    PyPSA solves, and the two tools stop answering the same question: PyPSA books
    the island's whole mismatch on one machine while pandapower shares it out
    over several, so the slack injections disagree by construction.

    The PyPSA-Eur staging path only avoided this by accident of ordering -- it
    converts after ``pf()`` has already applied the demotion -- so a network
    converted before being solved was the broken case.

    First-wins, in ``network.generators`` order, to match PyPSA's own choice.
    """
    islands = _ac_island_labels(network)
    claimed: set[str] = set()
    demoted: set[str] = set()
    for generator_name, row in network.generators.iterrows():
        if str(row.control) != "Slack":
            continue
        island = islands.get(str(row.bus))
        if island in claimed:
            demoted.add(str(generator_name))
        else:
            claimed.add(island)
    return demoted

# PyPSA has no reactive capability at all: its optimisation is active-power only
# and `p_nom` is the whole rating a generator carries. Exporting no reactive bound
# makes pandapower substitute its own "no limit" default of 1e9 MVAr, which is
# then written into the PowerModels model as if it were data -- and an
# interior-point solver puts a barrier term on every bound, so a limit 1e9 wide
# against dispatches of ~1e2 destroys the conditioning. On the 333-bus island it
# is the difference between ITERATION_LIMIT and a solution in 28 s.
#
# So a capability has to be assumed, and the assumption is recorded here rather
# than buried in a solver default: each machine may exchange reactive power up to
# this fraction of its active rating, i.e. roughly cos(phi) >= 0.96.
REACTIVE_CAPABILITY_FRACTION = 0.3


def _pypsa_generator_limits(row: Any) -> dict[str, float]:
    """Carry a PyPSA generator's active-power box into pandapower.

    Without this the converted model has no active-power limits at all, and the
    PowerModels writer emits +/-1e9 bounds -- which makes any OPF on the exported
    model a different problem from the one PyPSA solved. The capacity bound is
    `p_nom_opt` where an optimisation has sized the unit, `p_nom` otherwise.
    """
    limits: dict[str, float] = {}
    capacity = None
    # p_nom_opt is the optimised capacity of an extendable unit; for a fixed unit
    # (and in any network that was never optimised) it is PyPSA's default 0.
    extendable = "p_nom_extendable" in row and pd.notna(row["p_nom_extendable"]) and bool(row["p_nom_extendable"])
    for attribute in (("p_nom_opt", "p_nom") if extendable else ("p_nom",)):
        if attribute in row and pd.notna(row[attribute]):
            capacity = float(row[attribute])
            break
    if capacity is None:
        return limits
    # Zero is a bound, not missing information. An optimisation that built no
    # capacity at a site says that site cannot generate; emitting no bound instead
    # lets the downstream writer default to +/-1e9, which hands an OPF an
    # unbounded machine. Normalise -0.0 so the bound reads as a clean zero.
    capacity = 0.0 if capacity == 0.0 else capacity
    minimum_pu = float(row["p_min_pu"]) if "p_min_pu" in row and pd.notna(row["p_min_pu"]) else 0.0
    maximum_pu = float(row["p_max_pu"]) if "p_max_pu" in row and pd.notna(row["p_max_pu"]) else 1.0
    # Never bind below the dispatch the model already carries: a setpoint above a
    # stated capacity is a contradiction in the source, and clamping it here would
    # make the converted case infeasible rather than surfacing the inconsistency.
    setpoint = abs(float(row["p_set"])) if "p_set" in row and pd.notna(row["p_set"]) else 0.0
    limits["max_p_mw"] = max(capacity * maximum_pu, setpoint)
    limits["min_p_mw"] = min(capacity * minimum_pu, setpoint)
    # Assumed, not converted -- see REACTIVE_CAPABILITY_FRACTION. Written even
    # when it evaluates to zero: a machine of zero rating has no reactive
    # capability either, and leaving the field unset is not neutral -- pandapower
    # fills it with 1e9 MVAr, which is both untrue and numerically ruinous.
    reactive = REACTIVE_CAPABILITY_FRACTION * abs(limits["max_p_mw"])
    limits["max_q_mvar"] = reactive
    limits["min_q_mvar"] = -reactive
    return limits


def _carry_marginal_cost(net: Any, row: Any, *, element: int, et: str) -> None:
    """Record a PyPSA marginal cost as a pandapower linear polynomial cost.

    PyPSA prices dispatch per MWh through `marginal_cost`; pandapower expresses
    the same thing as the first-order term of a polynomial cost. Dropping it
    leaves every generator with an identical objective, so an OPF on the
    converted model is degenerate and its dispatch says nothing about the
    dispatch PyPSA computed.
    """
    if "marginal_cost" not in row or pd.isna(row["marginal_cost"]):
        return
    # A zero cost is written, not skipped. Omitting the row does not mean "free
    # of charge" to a downstream OPF -- it means no cost term at all, which an LP
    # reads as a free source and will load up without limit. That is how a DC OPF
    # on the exported model found a dispatch 45 % cheaper than the one PyPSA
    # computed: it pushed 113 GW through unpriced generators.
    pp.create_poly_cost(net, element=element, et=et,
                        cp1_eur_per_mw=float(row["marginal_cost"]))

