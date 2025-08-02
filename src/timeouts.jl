# Timeout handling and exception management

maximum_task_time(tsk_times, tsk_count, timeout_multiplier) =
    length(tsk_times) > max(0, floor(Int, 0.5*tsk_count)) ?
    maximum(tsk_times)*timeout_multiplier : Inf

function default_threadpool_checkpoint_call(
    preempt_channel_future,
    checkpoint_task,
    restart_task,
    tsk,
    f,
    args...;
    kwargs...,
)
    # see: https://github.com/JuliaLang/julia/issues/53217
    # We explicitly use a default thread here.  If we don't do this, then the work is sent to the
    # interactive thread pool, and we do not want to block an interactive thread.  For example,
    # in AzManagers.jl we use the interactive thread pool to poll for spot evictions.
    t = Threads.@spawn begin
        try
            restart_task(tsk)
        catch e
            @warn "error restarting task $tsk"
            logerror(e, Logging.Warn)
        end
        f(args...; kwargs...)
    end

    if preempt_channel_future !== nothing
        preempt_channel = fetch(preempt_channel_future)::Channel{Bool}
        # this loop runs on the interactive thread
        while !istaskdone(t)
            if isready(preempt_channel)
                checkpoint_task(tsk)
                throw(PreemptException())
            end
            sleep(0.1)
        end
    end

    fetch(t)
end

function remotecall_wait_timeout(
    tsk_times,
    tsk_count,
    timeout_multiplier,
    preempt_channel_future,
    checkpoint_task,
    restart_task,
    tsk,
    f,
    pid,
    args...;
    kwargs...,
)
    t = @async remotecall_wait(
        default_threadpool_checkpoint_call,
        pid,
        preempt_channel_future,
        checkpoint_task,
        restart_task,
        tsk,
        f,
        args...;
        kwargs...,
    )
    tic = time()
    while !istaskdone(t)
        if time() - tic > maximum_task_time(tsk_times, tsk_count, timeout_multiplier)
            throw(TimeoutException(pid, time() - tic))
        end
        sleep(1)
    end
    isa(tsk_times, AbstractArray) && push!(tsk_times, time() - tic)
    if istaskfailed(t)
        fetch(t)
    end
    nothing
end

function remotecall_fetch_timeout(
    tsk_times,
    tsk_count,
    timeout_multiplier,
    preempt_channel_future,
    checkpoint_task,
    restart_task,
    tsk,
    f,
    pid,
    args...;
    kwargs...,
)
    t = @async remotecall_fetch(
        default_threadpool_checkpoint_call,
        pid,
        preempt_channel_future,
        checkpoint_task,
        restart_task,
        tsk,
        f,
        args...;
        kwargs...,
    )
    tic = time()
    while !istaskdone(t)
        if time() - tic > maximum_task_time(tsk_times, tsk_count, timeout_multiplier)
            throw(TimeoutException(pid, time() - tic))
        end
        sleep(1)
    end
    isa(tsk_times, AbstractArray) && push!(tsk_times, time() - tic)
    fetch(t)
end

function robust_average(tsk_times, null_tsk_runtime_threshold, tsk_count)
    tsk_times_robust = filter(tsk_time->tsk_time > null_tsk_runtime_threshold, tsk_times)
    if length(tsk_times_robust) >= 0.3 * tsk_count     # Start statistics after 30% of the tasks are done
        return sum(tsk_times_robust) / length(tsk_times_robust)
    else
        return Inf
    end
end

function check_timeout_status(
    tic,
    tsk_times,
    tsk_count,
    timeout_function_multiplier,
    grace_period_start_time,
    null_tsk_runtime_threshold,
    grace_period_ratio,
)
    toc = time()
    average_task_time = robust_average(tsk_times, null_tsk_runtime_threshold, tsk_count)
    if toc - tic > average_task_time * timeout_function_multiplier
        is_timeout = true
    elseif toc - grace_period_start_time > grace_period_ratio * average_task_time
        is_timeout = true
    else
        is_timeout = false
    end
    return is_timeout
end

function remotecall_func_wait_timeout(
    tsk_times,
    eloop,
    options,
    preempt_channel_future,
    checkpoint_task,
    restart_task,
    tsk,
    f,
    pid,
    args...;
    kwargs...,
)
    t = @async remotecall_wait(
        default_threadpool_checkpoint_call,
        pid,
        preempt_channel_future,
        checkpoint_task,
        restart_task,
        tsk,
        f,
        args...;
        kwargs...,
    )
    tic = time()
    while !istaskdone(t)
        if check_timeout_status(
            tic,
            tsk_times,
            eloop.tsk_count,
            options.timeout_function_multiplier,
            eloop.grace_period_start_time,
            options.null_tsk_runtime_threshold,
            options.grace_period_ratio,
        )
            throw(TimeoutException(pid, time() - tic))
        end
        sleep(1)
    end
    isa(tsk_times, AbstractArray) && push!(tsk_times, time() - tic)
    if istaskfailed(t)
        fetch(t)
    end
    nothing
end

remotecall_default_threadpool(f, pid, args...; kwargs...) = remotecall(
    default_threadpool_checkpoint_call,
    pid,
    nothing,
    tsk->nothing,
    tsk->nothing,
    0,
    f,
    args...;
    kwargs...,
)

function handle_exception(
    e::PreemptException,
    pid,
    hostname,
    fails,
    epmap_maxerrors,
    epmap_retries,
)
    @warn "preempt exception caught on process with id=$pid ($hostname)"
    (bad_pid = true, do_break = true, do_interrupt = false, do_error = true)
end

function handle_exception(
    e::TimeoutException,
    pid,
    hostname,
    fails,
    epmap_maxerrors,
    epmap_retries,
)
    @warn "timeout exception caught on process with id=$pid ($hostname), elapsed=$(e.elapsed)s"
    logerror(e, Logging.Warn)

    fails[pid] += 1
    nerrors = sum(values(fails))

    # If the task times out than we make the conservative assumption that there might be something
    # wrong with the machine it is running on, hence we set bad_pid=true.
    r = (bad_pid = true, do_break = true, do_interrupt = false, do_error = false)

    if nerrors >= epmap_maxerrors
        @error "too many total errors, $nerrors errors"
        r = (bad_pid = true, do_break = true, do_interrupt = true, do_error = true)
    end

    r
end

function handle_exception(e, pid, hostname, fails, epmap_maxerrors, epmap_retries)
    @warn "exception caught on process with id=$pid ($hostname)"
    logerror(e, Logging.Warn)

    fails[pid] += 1
    nerrors = sum(values(fails))

    r = (bad_pid = false, do_break = false, do_interrupt = false, do_error = false)

    if isa(e, InterruptException)
        r = (bad_pid = false, do_break = false, do_interrupt = true, do_error = false)
    elseif isa(e, ProcessExitedException)
        @warn "process with id=$pid ($hostname) exited, marking as bad for removal."
        r = (bad_pid = true, do_break = true, do_interrupt = false, do_error = false)
    elseif fails[pid] > epmap_retries
        @warn "too many failures on process with id=$pid ($hostname), removing from process list"
        r = (bad_pid = true, do_break = true, do_interrupt = false, do_error = false)
    end

    if nerrors >= epmap_maxerrors
        @error "too many total errors, $nerrors errors"
        r = (bad_pid = false, do_break = true, do_interrupt = true, do_error = true)
    end

    r
end
