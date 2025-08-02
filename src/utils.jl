# Utility functions for Schedulers.jl

function logerror(e, loglevel = Logging.Debug)
    io = IOBuffer()
    showerror(io, e)
    write(io, "\n\terror type: $(typeof(e))\n")
    if VERSION >= v"1.7"
        show(io, current_exceptions())
    else
        for (exc, bt) in Base.catch_stack()
            showerror(io, exc, bt)
            println(io)
        end
    end
    @logmsg loglevel String(take!(io))
end

# see https://github.com/JuliaTime/TimeZones.jl/issues/374
now_formatted() = Dates.format(now(Dates.UTC), dateformat"yyyy-mm-dd\THH:MM:SS\Z")

# Default functions
epmap_default_addprocs = n->addprocs(n)
epmap_default_preempt_channel_future = pid->nothing
epmap_default_checkpoint_task = pid->nothing
epmap_default_restart_task = pid->nothing
epmap_default_init = pid->nothing

# Default reducer function
default_reducer!(x, y) = (x .+= y; nothing)

# For performance metrics, track when the pid is started
const _pid_up_timestamp = Dict{Int,Float64}()

# Process management utilities
function robust_rmprocs(pids; waitfor)
    try
        rmprocs(pids; waitfor)
    catch e
        @warn "unable to run rmprocs on $pids, using fall-back strategy"
        logerror(e, Logging.Warn)
        try
            rmprocset = Union{Distributed.LocalProcess,Distributed.Worker}[]
            for pid in pids
                if pid != 1 && haskey(Distributed.map_pid_wrkr, pid)
                    w = Distributed.map_pid_wrkr[pid]
                    push!(rmprocset, w)
                end
            end
            unremoved = [
                wrkr.id for
                wrkr in filter(w -> w.state !== Distributed.W_TERMINATED, rmprocset)
            ]

            lock(Distributed.worker_lock)
            try
                for pid in unremoved
                    @debug "robust_rmprocs, setting worker state, and calling kill"
                    if haskey(Distributed.map_pid_wrkr, pid)
                        w = Distributed.map_pid_wrkr[pid]
                        Distributed.set_worker_state(w, Distributed.W_TERMINATED)
                        Distributed.deregister_worker(pid)
                        Distributed.kill(w.manager, pid, w.config)
                    end
                end
            catch
            finally
                unlock(Distributed.worker_lock)
            end
        catch e
            @warn "rmprocs fall-back strategy failed."
            logerror(e, Logging.Error)
        end
    end
end
