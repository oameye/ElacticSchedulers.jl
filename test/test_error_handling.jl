# Tests for error handling and exception scenarios

@testset "pmapreduce, cluster with ErrorException during checkpoint" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere wrkrs = workers()

    s = randstring(6)
    @everywhere function foo7b(x, tsk, a, b)
        fetch(x)::Vector{Float32} .+= a*b*tsk
        sleep(1)
        nothing
    end

    @everywhere function test_save_checkpoint(checkpoint, localresult)
        x = rand()
        if x > 0.8
            error("foo,x=$x")
        end
        Schedulers.default_save_checkpoint(checkpoint, localresult)
    end

    @everywhere function test_load_checkpoint(checkpoint)
        x = rand()
        if x > 0.8
            error("bar,x=$x")
        end
        Schedulers.default_load_checkpoint(checkpoint)
    end

    a, b = 2, 3

    tmpdir = mktempdir(; cleanup = false)

    options = SchedulerOptions(;
        maxworkers = 5,
        scratch = tmpdir,
        load_checkpoint = test_load_checkpoint,
        save_checkpoint = test_save_checkpoint,
        retries = 0,
    )
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo7b, 1:100, a, b)

    rmprocs(workers())

    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true, force = true)
end

@testset "pmapreduce, cluster with ErrorException during checkpoint and retries=1" begin
    # important to test with retries=1 since we need to ensure that we don't reduce things twice
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere wrkrs = workers()

    s = randstring(6)
    @everywhere function foo7b(x, tsk, a, b)
        fetch(x)::Vector{Float32} .+= a*b*tsk
        sleep(1)
        nothing
    end

    @everywhere function test_save_checkpoint(checkpoint, localresult)
        x = rand()
        if x > 0.8
            error("foo,x=$x")
        end
        Schedulers.default_save_checkpoint(checkpoint, localresult)
    end

    @everywhere function test_load_checkpoint(checkpoint)
        x = rand()
        if x > 0.8
            error("bar,x=$x")
        end
        Schedulers.default_load_checkpoint(checkpoint)
    end

    a, b = 2, 3

    tmpdir = mktempdir(; cleanup = false)

    options = SchedulerOptions(;
        maxworkers = 5,
        scratch = tmpdir,
        load_checkpoint = test_load_checkpoint,
        save_checkpoint = test_save_checkpoint,
        retries = 1,
    )
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo7b, 1:100, a, b)

    rmprocs(workers())

    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true, force = true)
end

@testset "pmapreduce, cluster with RemoteException during tasks" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    s = randstring(6)
    @everywhere function foo8(x, tsk, a, b)
        r = rand()
        if r > 0.9
            error("throwing a task error because $r is larger than 0.9")
        end

        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    a, b = 2, 3

    tmpdir = mktempdir(; cleanup = false)

    options = SchedulerOptions(;
        minworkers = 5,
        maxworkers = 5,
        scratch = tmpdir,
        retries = 0,
        maxerrors = typemax(Int),
    )
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo8, 1:10, a, b)

    rmprocs(workers())

    @test x ≈ sum(a*b*[1:10;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true, force = true)
end

@testset "pmapreduce, cluster with RemoteException during tasks, and max errors triggered" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    s = randstring(6)
    @everywhere function foo9(x, tsk, a, b, toggle, fault_id)
        _toggle = fetch(toggle)
        if myid() == fault_id && _toggle[1]
            _toggle[1] = false
            error("throwing an error")
        end

        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    a, b = 2, 3

    tmpdir = mktempdir(; cleanup = false)

    _pid = workers()[randperm(nworkers())[1]]
    toggle = remotecall_wait(()->[true], _pid)
    options =
        SchedulerOptions(; maxworkers = 5, scratch = tmpdir, retries = 1, maxerrors = 1)
    @test_throws Exception epmapreduce!(
        zeros(Float32, 10),
        options,
        foo9,
        1:10,
        a,
        b,
        toggle,
        _pid,
    )
    rmprocs(workers())

    rm(tmpdir; recursive = true, force = true)
end

@testset "pmapreduce, cluster with ProcessExitedException during reduce" begin
    function foo9b(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    function myreducer!(x, y)
        r = rand()
        @info "myreducer, r=$r"
        if r > 0.5
            pids = randperm(nworkers())
            if pids[1] != 1
                @info "removing process $(pids[1])"
                remotecall_fetch(rmprocs, 1, pids[1])
            end
        end
        x .+= y
        nothing
    end

    a, b = 2, 3
    tmpdir = mktempdir(; cleanup = false)
    options = SchedulerOptions(; maxworkers = 5, scratch = tmpdir, reducer! = myreducer!)
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo9b, 1:10, a, b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:10;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true)
end

@testset "pmapreduce, cluster with RemoteException during reduce" begin
    function foo9c(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    function myreducer!(x, y)
        r = rand()
        R = 0.5
        if r > R && myid() != 1
            error("this is an error because $r is greater than $R")
        end
        x .+= y
        nothing
    end

    a, b = 2, 3
    tmpdir = mktempdir(; cleanup = false)
    options = SchedulerOptions(; maxworkers = 5, scratch = tmpdir, reducer! = myreducer!)
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo9c, 1:10, a, b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:10;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true)
end

@testset "pmapreduce, cluster with RemoteException during delete checkpoints" begin
    function foo9d(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    function myrm(checkpoint)
        r = rand()
        R = 0.5
        if r > R && myid() != 1
            error("this is an error because $r is greater than $R")
        end
        isfile(checkpoint) && rm(checkpoint)
        nothing
    end

    a, b = 2, 3
    tmpdir = mktempdir(; cleanup = false)
    options = SchedulerOptions(; maxworkers = 5, scratch = tmpdir, rm_checkpoint = myrm)
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo9d, 1:10, a, b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:10;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true)
end
