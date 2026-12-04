using JSON3
using Ipopt
using PowerModelsDistribution

function build_node_results(solution)
    node_results = Dict{String, Any}()
    for (bus_id, bus_data) in solution["bus"]
        if haskey(bus_data, "vm")
            vm = bus_data["vm"]
            va = bus_data["va"]
            for (idx, (vm_phase, va_phase)) in enumerate(zip(vm, va))
                angle = deg2rad(Float64(va_phase))
                node_results["$(bus_id).$(idx)"] = Dict(
                    "vm_pu_real" => Float64(vm_phase) * cos(angle),
                    "vm_pu_imag" => Float64(vm_phase) * sin(angle),
                )
            end
        else  # rectangular formulations report vr, vi
            for (idx, (vr, vi)) in enumerate(zip(bus_data["vr"], bus_data["vi"]))
                node_results["$(bus_id).$(idx)"] = Dict("vm_pu_real" => Float64(vr), "vm_pu_imag" => Float64(vi))
            end
        end
    end
    return node_results
end

function run_case(args::Vector{String}=ARGS)
    if !(1 <= length(args) <= 2)
        error("Usage: run_powermodels_distribution_pf.jl <distribution_input_path> [ACPU|ACRU|IVRU]")
    end

    case_path = args[1]
    # Power-flow formulation; ACPU (polar voltages, power balance) is the default.
    formulations = Dict("ACPU" => PowerModelsDistribution.ACPUPowerModel,
                        "ACRU" => PowerModelsDistribution.ACRUPowerModel,
                        "IVRU" => PowerModelsDistribution.IVRUPowerModel)
    formulation = formulations[length(args) == 2 ? args[2] : "ACPU"]
    result_si = PowerModelsDistribution.solve_mc_pf(
        case_path,
        formulation,
        Ipopt.Optimizer,
    )
    status = string(get(result_si, "termination_status", ""))
    if status ∉ ("LOCALLY_SOLVED", "SOLVED", "ALMOST_LOCALLY_SOLVED", "ALMOST_SOLVED")
        error("PowerModelsDistribution AC power flow did not converge: $(status)")
    end

    result_pu = PowerModelsDistribution.solve_mc_pf(
        case_path,
        formulation,
        Ipopt.Optimizer;
        make_si=false,
    )

    source = result_si["solution"]["voltage_source"]["source"]
    slack_p_kw = sum(Float64.(source["pg"]))
    slack_q_kvar = sum(Float64.(source["qg"]))

    branch_flows = Dict{String, Any}()
    admittance = nothing
    try
        branch_flows = build_branch_flows(case_path, result_si["solution"])
    catch err
        branch_flows = Dict("error" => sprint(showerror, err))
    end
    try
        admittance = build_admittance(case_path)
    catch err
        admittance = Dict("error" => sprint(showerror, err))
    end

    return Dict(
        "slack_p_mw" => slack_p_kw / 1000.0,
        "slack_q_mvar" => slack_q_kvar / 1000.0,
        "node_results" => build_node_results(result_pu["solution"]),
        "branch_flows" => branch_flows,
        "admittance" => admittance,
    )
end

# Branch-flow check: per-conductor power into each line, switch and transformer
# terminal (kW/kvar from the SI solution; PMD reports power into the element),
# tagged with the ENGINEERING bus name and terminal of each conductor.
function build_branch_flows(case_path, solution)
    eng = PowerModelsDistribution.parse_file(case_path)
    flows = Dict{String, Any}[]
    for comp in ("line", "switch")
        haskey(eng, comp) || continue
        haskey(solution, comp) || continue
        for (name, element) in eng[comp]
            haskey(solution[comp], name) || continue
            s = solution[comp][name]
            for (bus, conns, p, q) in ((element["f_bus"], element["f_connections"], s["pf"], s["qf"]),
                                       (element["t_bus"], element["t_connections"], s["pt"], s["qt"]))
                push!(flows, Dict("element_type" => comp, "name" => name,
                                  "buses" => [element["f_bus"], element["t_bus"]], "bus" => bus,
                                  "terminals" => conns, "p_kw" => Float64.(p), "q_kvar" => Float64.(q)))
            end
        end
    end
    if haskey(eng, "transformer") && haskey(solution, "transformer")
        for (name, element) in eng["transformer"]
            haskey(solution["transformer"], name) || continue
            s = solution["transformer"][name]
            for (w, bus) in enumerate(element["bus"])
                push!(flows, Dict("element_type" => "transformer", "name" => name,
                                  "buses" => element["bus"], "bus" => bus,
                                  "terminals" => element["connections"][w],
                                  "p_kw" => Float64.(s["p"][w]), "q_kvar" => Float64.(s["q"][w])))
            end
        end
    end
    return Dict("flows" => flows)
end

# Y-bus check: the admittance matrix PMD's native power flow builds (Y0 of
# PowerFlowData: every component except loads and generators), with the
# voltage source's internal impedance (the virtual source branch) switched off,
# since the hub treats the source as an ideal slack. Nodes are (bus, terminal)
# of the kron-reduced MATHEMATICAL model; integer nodes are PMD's virtual
# nodes (transformer internals). Y0 is per unit on sbase and the math bus
# vbase (z_base = vbase^2 / sbase per phase; see checks/extract_pmd.py).
function build_admittance(case_path)
    eng = PowerModelsDistribution.parse_file(case_path)
    math = PowerModelsDistribution.transform_data_model(eng)
    disabled = String[]
    for (_, branch) in math["branch"]
        if startswith(string(branch["name"]), "_virtual_branch.voltage_source")
            branch["br_status"] = 0
            push!(disabled, string(branch["name"]))
        end
    end
    PowerModelsDistribution.add_start_voltage!(math, coordinates=:rectangular, epsilon=0, explicit_neutral=false)
    v_start = PowerModelsDistribution._bts_to_start_voltage(math)
    pfd = PowerModelsDistribution.PowerFlowData(math, v_start, false)
    # The math bus "vbase" (kV, phase-to-neutral) is the base Y0 is built on;
    # calc_voltage_bases() does not step through PMD's virtual transformers.
    vscale = Float64(math["settings"]["voltage_scale_factor"])
    nodes = Any[]
    for node in pfd.indexed_nodes
        if node isa Tuple
            bus = math["bus"][string(node[1])]
            push!(nodes, Dict("bus" => string(bus["name"]), "terminal" => node[2],
                              "vbase_v" => Float64(bus["vbase"]) * vscale))
        else
            push!(nodes, Dict("virtual" => node))
        end
    end
    rows, cols, vals = PowerModelsDistribution.SparseArrays.findnz(pfd.Y0)
    return Dict(
        "nodes" => nodes,
        "sbase_va" => Float64(math["settings"]["sbase_default"] * math["settings"]["power_scale_factor"]),
        "disabled" => disabled,
        "rows" => rows, "cols" => cols, "real" => real.(vals), "imag" => imag.(vals),
    )
end

main() = print(JSON3.write(run_case(ARGS)))

# Run as a script (julia run_x.jl ...); when included by the persistent server
# (powermodelconverter/julia_server.jl) only `run_case` is defined and called.
if abspath(PROGRAM_FILE) == @__FILE__
    main()
end
