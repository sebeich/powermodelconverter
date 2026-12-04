# Persistent Julia worker for the runner scripts.
#
# Started once per Julia project (JULIA_PROJECT selects it) by
# powermodelconverter.validation.julia_server. Reads one JSON request per line on
# stdin, {"script": "<path to run_*.jl>", "args": ["..."]}, includes each script
# once into its own module and calls its `run_case(args)`. Packages are loaded and
# compiled once instead of on every call.
#
# Solver output (e.g. Ipopt's banner) may also appear on stdout; every response
# is one line that starts with the sentinel below:
#   @@PMC-JULIA-RESULT@@{"ok": true, "result": {...}}
#   @@PMC-JULIA-RESULT@@{"ok": false, "error": "..."}

using JSON3

const SENTINEL = "@@PMC-JULIA-RESULT@@"
const MODULES = Dict{String,Module}()

function script_module(path::String)
    get!(MODULES, path) do
        mod = Module(Symbol("pmc_script_", length(MODULES) + 1))
        Base.include(mod, path)
        mod
    end
end

function handle(line::AbstractString)
    request = JSON3.read(line)
    try
        mod = script_module(abspath(String(request.script)))
        args = String[String(a) for a in request.args]
        result = Base.invokelatest(getfield(mod, :run_case), args)
        return Dict("ok" => true, "result" => result)
    catch err
        return Dict("ok" => false, "error" => sprint(showerror, err))
    end
end

println(stdout, SENTINEL, JSON3.write(Dict("ok" => true, "result" => "ready")))
flush(stdout)
for line in eachline(stdin)
    isempty(strip(line)) && continue
    response = handle(line)
    println(stdout, SENTINEL, JSON3.write(response))
    flush(stdout)
end
