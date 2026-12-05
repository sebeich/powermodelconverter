# Solve an optimisation problem on a converted model in PowerModels.jl.
#
#   run_powermodels_opf.jl <powermodels_json> <dc_opf|ac_opf> \
#       [--vbounds <vmin> <vmax>] [--loss-slack-capacity <mw>] \
#       [--base-mva <mva>|keep]
#
# The PyPSA-Eur workflow uses this twice on the same island, for two different questions:
#
#   dc_opf  reconstructs the linear problem PyPSA-Eur itself solved, so the
#           objective can be compared against PyPSA's optimum directly. The
#           injected power-flow slacks must already be stripped from the model,
#           or the LP dispatches an unbounded zero-cost unit and answers a
#           cheaper question than the one that was asked.
#
#   ac_opf  is a genuinely new result rather than a check: the source tool never
#           posed it. Bus voltage bounds are optional arguments because a PyPSA
#           network carries none, so any limit here is a choice and belongs with
#           the caller, not buried in this script.
#
# The problem is solved on a 100 MVA per-unit base unless --base-mva says
# otherwise (`keep` solves on the file's own base). Exports of pandapower and
# PyPSA networks carry their `sn_mva`, often 1 MVA; on that base the per-unit
# impedances of a transmission grid reach 1e-6 and the flows 1e3, and Ipopt
# stalls at its iteration limit or stops at its acceptable tolerance well short
# of the optimum. Changing the base is an exact re-expression of the same
# problem; every reported quantity is in MW and EUR, independent of the base.
#
# Emits one JSON object on stdout.

using JSON3
using Ipopt
using PowerModels

const SOLVED = ("LOCALLY_SOLVED", "SOLVED", "ALMOST_LOCALLY_SOLVED", "ALMOST_SOLVED")
const SOLVE_BASE_MVA = 100.0

"""
    rebase!(data, base_mva)

Re-express a per-unit PowerModels data dictionary on another MVA base. Powers,
costs and limits go through PowerModels' own unit conversion; branch (and
storage) impedances stay per unit in PowerModels' mixed units, so they are
scaled here: z by new/old, the branch shunt admittances by old/new.
"""
function rebase!(data::Dict{String, Any}, base_mva::Float64)
    base_mva > 0 || error("--base-mva must be positive, got $(base_mva)")
    old = Float64(get(data, "baseMVA", 1.0))
    old == base_mva && return data
    PowerModels.make_mixed_units!(data)
    data["baseMVA"] = base_mva
    PowerModels.make_per_unit!(data)
    for (_, br) in get(data, "branch", Dict())
        for f in ("br_r", "br_x")
            haskey(br, f) && (br[f] *= base_mva / old)
        end
        for f in ("g_fr", "g_to", "b_fr", "b_to")
            haskey(br, f) && (br[f] *= old / base_mva)
        end
    end
    for (_, st) in get(data, "storage", Dict())
        for f in ("r", "x")
            haskey(st, f) && (st[f] *= base_mva / old)
        end
    end
    return data
end

function run_case(args::Vector{String}=ARGS)
    if length(args) < 2
        error("Usage: run_powermodels_opf.jl <powermodels_json> <dc_opf|ac_opf> " *
              "[--vbounds <vmin> <vmax>] [--loss-slack-capacity <mw>] [--base-mva <mva>|keep]")
    end
    case_path, problem = args[1], args[2]

    # The loss slack is named by the caller rather than guessed at from the data:
    # a capacity threshold picked here would misfire on any model that legitimately
    # contains a very large machine.
    vbounds = nothing
    loss_slack_capacity = nothing
    solve_base = SOLVE_BASE_MVA
    argi = 3
    while argi <= length(args)
        if args[argi] == "--vbounds"
            vbounds = [parse(Float64, args[argi + 1]), parse(Float64, args[argi + 2])]
            argi += 3
        elseif args[argi] == "--loss-slack-capacity"
            loss_slack_capacity = parse(Float64, args[argi + 1])
            argi += 2
        elseif args[argi] == "--base-mva"
            solve_base = args[argi + 1] == "keep" ? nothing : parse(Float64, args[argi + 1])
            argi += 2
        else
            error("Unknown argument '$(args[argi])'")
        end
    end

    data = PowerModels.parse_file(case_path)
    solve_base === nothing || rebase!(data, solve_base)
    base_mva = Float64(get(data, "baseMVA", 1.0))
    if vbounds !== nothing
        for (_, bus) in data["bus"]
            bus["vmin"] = vbounds[1]
            bus["vmax"] = vbounds[2]
        end
    end

    optimizer = optimizer_with_attributes(
        # Headroom for large cases; on a well-scaled base a 3,281-bus
        # transmission AC OPF needs a few hundred iterations.
        Ipopt.Optimizer, "print_level" => 0, "sb" => "yes", "max_iter" => 10000)
    result = if problem == "dc_opf"
        PowerModels.solve_dc_opf(data, optimizer)
    elseif problem == "ac_opf"
        # Rectangular, not polar: it keeps the power balance quadratic, where
        # polar puts a trigonometric term in every constraint.
        PowerModels.solve_opf(data, PowerModels.ACRPowerModel, optimizer)
    else
        error("Unknown problem '$(problem)': expected dc_opf or ac_opf")
    end

    status = string(get(result, "termination_status", ""))
    payload = Dict{String, Any}(
        "problem" => problem,
        "termination_status" => status,
        "solved" => status in SOLVED,
        "solve_time_s" => Float64(get(result, "solve_time", NaN)),
        "objective" => Float64(get(result, "objective", NaN)),
        "load_mw" => sum(load["pd"] for (_, load) in data["load"]; init = 0.0) * base_mva,
        "solve_base_mva" => base_mva,
    )
    if vbounds !== nothing
        payload["voltage_bounds_pu"] = vbounds
    end

    solution = get(result, "solution", Dict())
    if haskey(solution, "gen") && !isempty(solution["gen"])
        total_pg = sum(gen["pg"] for (_, gen) in solution["gen"]; init = 0.0) * base_mva
        payload["total_pg_mw"] = total_pg
        payload["losses_mw"] = total_pg - payload["load_mw"]
        # Report the loss slack separately: an AC OPF that leans on it is not
        # reproducing the source dispatch, and that has to be visible.
        if loss_slack_capacity !== nothing
            for (gen_id, gen) in data["gen"]
                if isapprox(get(gen, "pmax", 0.0) * base_mva, loss_slack_capacity; rtol = 1e-6)
                    payload["loss_slack_mw"] = Float64(solution["gen"][gen_id]["pg"]) * base_mva
                    break
                end
            end
        end
    end
    if haskey(solution, "bus") && !isempty(solution["bus"])
        # The rectangular formulation reports vr/vi rather than a magnitude.
        vms = [haskey(bus, "vm") ? Float64(bus["vm"]) : hypot(Float64(bus["vr"]), Float64(bus["vi"]))
               for (_, bus) in solution["bus"] if haskey(bus, "vm") || haskey(bus, "vr")]
        if !isempty(vms)
            payload["vm_min_pu"] = minimum(vms)
            payload["vm_max_pu"] = maximum(vms)
            if vbounds !== nothing
                payload["buses_at_vmin"] = count(v -> v <= vbounds[1] + 1e-6, vms)
                payload["buses_at_vmax"] = count(v -> v >= vbounds[2] - 1e-6, vms)
            end
        end
    end
    return payload
end

main() = print(JSON3.write(run_case(ARGS)))

# Run as a script (julia run_x.jl ...); when included by the persistent server
# (powermodelconverter/julia_server.jl) only `run_case` is defined and called.
if abspath(PROGRAM_FILE) == @__FILE__
    main()
end
