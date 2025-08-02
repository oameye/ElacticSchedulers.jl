using Distributed, Logging, Random, Schedulers, Test

ENV["JULIA_WORKER_TIMEOUT"] = "120"

function safe_addprocs(n)
    try
        length(addprocs(n))
    catch e
        Schedulers.logerror(e)
        @warn "problem calling addprocs, nworkers=$(nworkers())"
    end
end

# Include all test modules
# include("test_epmap.jl")
# include("test_epmapreduce.jl")
# include("test_timeouts.jl")
# include("test_checkpoints.jl")
# include("test_error_handling.jl")
# include("test_utilities.jl")
include("test_epmap_collect.jl")
