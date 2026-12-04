using JSON3
using Ipopt
using PowerModels

function run_case(args::Vector{String}=ARGS)
    if length(args) != 1
        error("Usage: run_powermodels_pf.jl <powermodels_json_path>")
    end

    case_path = args[1]
    data = PowerModels.parse_file(case_path)
    result = PowerModels.solve_ac_pf(data, Ipopt.Optimizer)
    status = string(get(result, "termination_status", ""))

    if status ∉ ("LOCALLY_SOLVED", "SOLVED", "ALMOST_LOCALLY_SOLVED", "ALMOST_SOLVED")
        error("PowerModels AC power flow did not converge: $(status)")
    end

    solution = result["solution"]
    bus_results = Dict{String, Any}()
    for (bus_id, bus_data) in solution["bus"]
        vm = Float64(bus_data["vm"])
        va = Float64(bus_data["va"])
        bus_results[string(bus_id)] = Dict(
            "vm_pu_real" => vm * cos(va),
            "vm_pu_imag" => vm * sin(va),
        )
    end

    ref_buses = Set(
        bus_id for (bus_id, bus_data) in data["bus"] if Int(bus_data["bus_type"]) == 3
    )
    base_mva = Float64(get(data, "baseMVA", 1.0))
    slack_p = 0.0
    slack_q = 0.0
    for (gen_id, gen_solution) in solution["gen"]
        gen_bus = string(data["gen"][gen_id]["gen_bus"])
        if gen_bus in ref_buses
            slack_p += Float64(get(gen_solution, "pg", 0.0)) * base_mva
            slack_q += Float64(get(gen_solution, "qg", 0.0)) * base_mva
        end
    end

    # Branch-flow and Y-bus checks: branch flows at the solved operating point (power into the
    # branch at each end, MW/Mvar) and the admittance matrix PowerModels builds
    # from the same data (per unit on baseMVA, loads and generators excluded).
    PowerModels.update_data!(data, solution)
    flows = PowerModels.calc_branch_flow_ac(data)
    branch_flows = Dict{String, Any}()
    for (branch_id, flow) in flows["branch"]
        branch = data["branch"][branch_id]
        branch_flows[branch_id] = Dict(
            "f_bus" => Int(branch["f_bus"]),
            "t_bus" => Int(branch["t_bus"]),
            "br_status" => Int(branch["br_status"]),
            "transformer" => Bool(get(branch, "transformer", false)),
            "pf_mw" => Float64(flow["pf"]) * base_mva,
            "qf_mvar" => Float64(flow["qf"]) * base_mva,
            "pt_mw" => Float64(flow["pt"]) * base_mva,
            "qt_mvar" => Float64(flow["qt"]) * base_mva,
        )
    end

    admittance = nothing
    try
        am = PowerModels.calc_admittance_matrix(data)
        rows, cols, vals = PowerModels.SparseArrays.findnz(am.matrix)
        admittance = Dict(
            "idx_to_bus" => am.idx_to_bus,
            "rows" => rows,
            "cols" => cols,
            "real" => real.(vals),
            "imag" => imag.(vals),
        )
    catch err
        admittance = Dict("error" => sprint(showerror, err))
    end

    return Dict(
        "slack_p_mw" => slack_p,
        "slack_q_mvar" => slack_q,
        "bus_results" => bus_results,
        "base_mva" => base_mva,
        "branch_flows" => branch_flows,
        "admittance" => admittance,
    )
end

main() = print(JSON3.write(run_case(ARGS)))

# Run as a script (julia run_x.jl ...); when included by the persistent server
# (powermodelconverter/julia_server.jl) only `run_case` is defined and called.
if abspath(PROGRAM_FILE) == @__FILE__
    main()
end
