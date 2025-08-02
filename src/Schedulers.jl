module Schedulers

using Dates, Distributed, JSON, Logging, Printf, Random, Serialization, Statistics

# Include all component modules
include("utils.jl")
include("types.jl")
include("journal.jl")
include("workers.jl")
include("timeouts.jl")
include("checkpoints.jl")
include("elastic_loop.jl")
include("epmap.jl")
include("epmapreduce.jl")
include("epmap_collect.jl")

# Export main API functions and types
export SchedulerOptions,
    epmap,
    epmapreduce!,
    trigger_reduction!,
    total_tasks,
    pending_tasks,
    complete_tasks,
    reduced_tasks,
    epmap_collect

end
