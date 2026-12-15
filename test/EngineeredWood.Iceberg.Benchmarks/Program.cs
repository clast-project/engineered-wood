// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics;
using BenchmarkDotNet.Running;
using EngineeredWood.Iceberg.Benchmarks;

// profile-shared <push down: true|false> <delete keys> <seconds>: SharedDeleteFileBenchmarks' read in a loop, local, for a
// profiler to attach to; prints the mean of the last half of the runs.
if (args.Length > 0 && args[0] == "profile-shared")
{
    var bench = new SharedDeleteFileBenchmarks
    {
        PushDown = bool.Parse(args[1]),
        DeleteKeys = int.Parse(args[2], System.Globalization.CultureInfo.InvariantCulture),
        Store = Store.Local,
    };
    bench.Setup();
#if NET
    // Setup reads the files once (and may write them): count only what the timed runs allocate.
    long allocatedBefore = GC.GetTotalAllocatedBytes();
#endif
    var times = new List<double>();
    var until = Stopwatch.StartNew();
    while (until.Elapsed.TotalSeconds < double.Parse(args[3], System.Globalization.CultureInfo.InvariantCulture))
    {
        var one = Stopwatch.StartNew();
        bench.Read();
        times.Add(one.Elapsed.TotalMilliseconds);
    }
    var tail = times.Skip(times.Count / 2).ToList();
#if NET
    Console.WriteLine($"push down {bench.PushDown}: {tail.Average():F1} ms over {tail.Count} runs; allocated {(GC.GetTotalAllocatedBytes() - allocatedBefore) / times.Count / 1e6:F1} MB per run");
#else
    Console.WriteLine($"push down {bench.PushDown}: {tail.Average():F1} ms over {tail.Count} runs");
#endif
    return 0;
}

// BenchmarkDotNet finds this project from the current directory: run it from this project's directory.
BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
return 0;
