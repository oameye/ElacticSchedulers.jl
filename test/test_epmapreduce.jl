# Tests for epmapreduce functionality - map-reduce operations with various scenarios

@testset "pmapreduce, stable cluster test, backwards compatibility" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere function foo6(x, tsk, a; b)
        fetch(x)::Vector{Float32} .+= a*b*tsk
        nothing
    end

    tmpdir = mktempdir(; cleanup = false)

    a, b = 2, 3
    options = SchedulerOptions(; scratch = tmpdir)
    options_init = deepcopy(options)
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo6, 1:100, a; b = b)

    rmprocs(workers())
    for field ∈ fieldnames(SchedulerOptions)
        @test getfield(options_init, field) == getfield(options, field)
    end
    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true, force = true)
end

@testset "pmapreduce, stable cluster test" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere function foo6b(x, tsk, a; b)
        x .+= a*b*tsk
        nothing
    end

    tmpdir = mktempdir(; cleanup = false)

    a, b = 2, 3
    options = SchedulerOptions(; scratch = tmpdir)
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo6b, 1:100, a; b = b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true, force = true)
end

@testset "pmapreduce, cluster with ProcessExitedException during tasks" begin
    safe_addprocs(5)
    wrkrs = workers()
    @everywhere using Distributed, Schedulers, Random
    s = randstring(6)
    @everywhere function foo7(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    a, b = 2, 3

    tmpdir = mktempdir(; cleanup = false)

    options = SchedulerOptions(; maxworkers = 5, scratch = tmpdir)
    tsk = @async epmapreduce!(zeros(Float32, 10), options, foo7, 1:100, a, b)

    sleep(10)
    rmprocs(workers()[randperm(nworkers())[1]])

    x, tsks = fetch(tsk)
    @test nworkers() == 5
    _wrkrs = workers()
    @test wrkrs != _wrkrs

    rmprocs(workers())

    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true, force = true)
end

@testset "pmapreduce, force overlap of map and reduce" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere wrkrs = workers()

    s = randstring(6)
    @everywhere function foo7c(x, tsk, a, b)
        fetch(x)::Vector{Float32} .+= a*b*tsk
        if tsk ∈ (97, 98, 99, 100)
            sleep(60) # this should force the reduction to start before all tasks are finished.
        else
            sleep(1)
        end
        nothing
    end

    a, b = 2, 3

    tmpdir = mktempdir(; cleanup = false)

    options = SchedulerOptions(;
        maxworkers = 5,
        scratch = tmpdir,
        retries = 0,
        timeout_function_multiplier = 70,
    )
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo7c, 1:100, a, b)

    rmprocs(workers())

    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true, force = true)
end

@testset "pmapreduce, growing cluster test" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random, Test
    s = randstring(6)
    @everywhere function foo12(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(5)
        nothing
    end

    a, b = 2, 3

    tmpdir = mktempdir(; cleanup = false)

    options = SchedulerOptions(;
        minworkers = 5,
        maxworkers = 11,
        scratch = tmpdir,
        addprocs = safe_addprocs,
    )
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo12, 1:100, a, b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:100;]) * ones(10)

    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true, force = true)
end

@testset "pmapreduce, interactive growing cluster test" begin
    safe_addprocs(5)
    sleep(2)
    @everywhere using Distributed, Schedulers, Random
    s = randstring(6)
    @everywhere function foo13(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(5)
        nothing
    end

    a, b = 2, 3

    tmpdir = mktempdir(; cleanup = false)

    _nworkers = 5

    local x
    options = SchedulerOptions(;
        maxworkers = ()->_nworkers,
        scratch = tmpdir,
        nworkers = ()->nprocs()-1,
    )
    tsk = @async epmapreduce!(zeros(Float32, 10), options, foo13, 1:100, a, b)

    sleep(20)
    _nworkers = 10
    sleep(20)
    @test nworkers() > 5

    x, tsks = fetch(tsk)

    rmprocs(workers())
    @test x ≈ sum(a*b*[1:100;]) * ones(10)

    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true, force = true)
end

@testset "pmapreduce, structured data test" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    s = randstring(6)
    @everywhere function foo14(x, tsk, a, b)
        x.y .+= a*tsk
        x.z .+= b*tsk
        sleep(1)
        nothing
    end

    a, b = 2, 3

    tmpdir = mktempdir(; cleanup = false)

    my_zeros() = (y = zeros(Float32, 10), z = zeros(Float32, 10))
    x = my_zeros()

    options = SchedulerOptions(;
        maxworkers = 10,
        scratch = tmpdir,
        zeros = my_zeros,
        reducer! = (x, y)->(x.y .+= y.y; x.z .+= y.z; nothing),
    )
    epmapreduce!(x, options, foo14, 1:100, a, b)

    rmprocs(workers())

    @test x.y ≈ sum([a*tsk for tsk = 1:100])*ones(Float32, 10)
    @test x.z ≈ sum([b*tsk for tsk = 1:100])*ones(Float32, 10)
end

@testset "pmapreduce, multiple scratch locations" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere function foo15(x, tsk, a; b)
        x .+= a*b*tsk
        nothing
    end

    tmpdirs = [mktempdir(; cleanup = false) for i = 1:3]

    a, b = 2, 3
    options = SchedulerOptions(; scratch = tmpdirs, keepcheckpoints = true)
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo15, 1:100, a; b = b)

    ncheckpoints = [length(readdir(tmpdir)) for tmpdir in tmpdirs]
    ncheckpoints_average = sum(ncheckpoints) / 3
    for i = 1:3
        @test ncheckpoints[i] > 0
        @test (ncheckpoints[i] - ncheckpoints_average) < 0.1*ncheckpoints_average
    end

    rmprocs(workers())
    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    rm.(tmpdirs; recursive = true, force = true)
end

@testset "pmapreduce, partial reduction" begin
    using Distributed, Schedulers

    function foo16(r, i)
        r .+= i
        sleep(5)
        nothing
    end

    function my_reduce_trigger(eloop, ntasks)
        if length(complete_tasks(eloop)) - ntasks[] > 50
            trigger_reduction!(eloop)
            ntasks[] = length(complete_tasks(eloop))
        end
    end

    tmpdir = mktempdir(; cleanup = false)
    tmpfile = tempname()

    ntasks = Ref(0)
    options = SchedulerOptions(;
        maxworkers = 10,
        scratch = tmpdir,
        reduce_trigger = eloop->my_reduce_trigger(eloop, ntasks),
        save_partial_reduction = input->write(tmpfile, input),
    )
    r, tsks = epmapreduce!(zeros(10), options, foo16, 1:100)

    @test r ≈ sum([1:100;]) * ones(10)

    x = read!(tmpfile, zeros(10))
    @test x[1] >= sum([1:50;])
    for i in eachindex(x)
        @test x[i] ≈ x[1]
    end

    rm(tmpfile)
    rm(tmpdir; recursive = true, force = true)
end

@testset "epmapreduce! hostname lookup failure" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere function foo6(x, tsk, a; b)
        x .+= a*b*tsk
        nothing
    end

    tmpdir = mktempdir(; cleanup = false)

    a, b = 2, 3
    options = SchedulerOptions(;
        scratch = tmpdir,
        gethostname = ()->rand() > 0.8 ? error("error") : gethostname(),
    )
    x, tsks = epmapreduce!(zeros(Float32, 10), options, foo6, 1:100, a; b = b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x"; readdir(tmpdir)]) == 0
    rm(tmpdir; recursive = true, force = true)
end

@testset "epmapreduce! no tasks completed" begin
    tmpdir = mktempdir(; cleanup = false)

    function foo7(x, tsk, iter)
        @show iter
        if iter < 3
            sleep(2)
        else
            sleep(10)
        end
        error("I don't want the task to complete, iteration=$iter")
    end

    options = SchedulerOptions(;
        scratch = tmpdir,
        skip_tasks_that_timeout = true,
        minworkers = 0,
        maxworkers = 1,
        timeout_function_multiplier = 2,
    )

    global it = Ref{Int}(1)
    function getiter(it)
        it[] = it[] + 1
    end
    x, tsks = epmapreduce!(
        zeros(Float32, 10),
        options,
        (x, i)->(getiter(it); foo7(x, i, it[])),
        1:1,
    )
    rmprocs(workers())
    rm(tmpdir; recursive = true, force = true)
    @test x ≈ zeros(Float32, 10)
    @test tsks == [1]
end

@testset "epmapreduce! slow/late task termination" begin
    safe_addprocs(5)

    @everywhere function fg!(g, ishot, c)
        tsk_len = [30, 1, 15, 1]
        tsk_num = [1, 10, 1, 10]
        timetable = vcat([fill(tsk_len[i], tsk_num[i]) for i = 1:length(tsk_len)]...)
        sleep(timetable[ishot])
        g .+= ishot * c
        nothing
    end

    tmpdir = mktempdir(; cleanup = false)

    options = SchedulerOptions(;
        scratch = tmpdir,
        maxworkers = 5,
        timeout_function_multiplier = 2.0,
        null_tsk_runtime_threshold = 0.1,
        skip_tsk_tol_ratio = 0.3,
        grace_period_ratio = 0.1,
        skip_tasks_that_timeout = true,
    )

    g = zeros(Float32, 5)
    g, tsks = epmapreduce!(g, options, fg!, 1:22, 2)
    rmprocs(workers())
    rm(tmpdir; recursive = true, force = true)

    @test 1 ∈ tsks
    @test 12 ∈ tsks
    @test length(tsks) > 2
    @test g == ones(size(g)) .* (sum([1:22;]) - sum(tsks)) * 2
end
