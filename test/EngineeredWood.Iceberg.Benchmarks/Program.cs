// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics;
using BenchmarkDotNet.Running;
using EngineeredWood.Iceberg.Benchmarks;

// nv1210-profile [repeats]: #1210's nested-view cases, timed (NestedViewIcebergCase.Profile).
if (args.Length > 0 && args[0] == "nv1210-profile")
    return NestedViewIcebergCase.Profile(args.Skip(1).ToArray());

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

// profile-read <long|string> <unique|groupeddictionary|groupedplain> <delete keys> <push down: true|false> <seconds>:
// EqualityDeleteReadBenchmarks' read (key returned, local) in a loop, for a profiler to attach to; prints the mean of
// the last half of the runs. The reader keeps the delete set, so after the first run only the probes and the read remain.
if (args.Length > 0 && args[0] == "profile-read")
{
    var key = (KeyType)Enum.Parse(typeof(KeyType), args[1], ignoreCase: true);
    var layout = (KeyLayout)Enum.Parse(typeof(KeyLayout), args[2], ignoreCase: true);
    int keys = int.Parse(args[3], System.Globalization.CultureInfo.InvariantCulture);
    bool push = bool.Parse(args[4]);
    var (reader, task, schema) = EqualityDeleteSetup.Prepare(Store.Local, key, layout, keys, keyReturned: true, push);
    var times = new List<double>();
    var until = Stopwatch.StartNew();
    while (until.Elapsed.TotalSeconds < double.Parse(args[5], System.Globalization.CultureInfo.InvariantCulture))
    {
        var one = Stopwatch.StartNew();
        EqualityDeleteData.CountAsync(reader, task, schema).GetAwaiter().GetResult();
        times.Add(one.Elapsed.TotalMilliseconds);
    }
    var tail = times.Skip(times.Count / 2).ToList();
    Console.WriteLine($"{key}/{layout}/{keys} keys, push down {push}: {tail.Average():F1} ms over {tail.Count} runs");
    return 0;
}

// set-size <long|string> <delete keys>: the managed memory one loaded delete set holds on to (#1057 part 4: what
// caching it would retain), measured after a full collection with the set alive.
if (args.Length > 0 && args[0] == "set-size")
{
    var key = (KeyType)Enum.Parse(typeof(KeyType), args[1], ignoreCase: true);
    int keys = int.Parse(args[2], System.Globalization.CultureInfo.InvariantCulture);
    await EqualityDeleteData.EnsureDeleteFileAsync(key, KeyLayout.Unique, keys);
    string name = EqualityDeleteData.DeleteFileName(key, KeyLayout.Unique, keys);
    var files = new List<EngineeredWood.Iceberg.Manifest.DataFile> { EqualityDeleteData.DeleteFileEntry(name, keys) };
    var resolver = BenchmarkStores.Resolver(Store.Local, [name]);
    var field = EqualityDeleteData.Schema(key).Fields[0];
    async Task<object?> Load() =>
        await EngineeredWood.Iceberg.Data.EqualityDeletes.ReadAsync(files, "data.parquet", id => id == 1 ? field : null, resolver, cache: null, CancellationToken.None);
    // Each set is held in a list, so the difference between consecutive totals is one set, whatever else the
    // first load leaves behind (pools, JIT, statics).
    var held = new List<object?>();
    var totals = new List<long>();
    for (int i = 0; i < 3; i++)
    {
        held.Add(await Load());
        totals.Add(GC.GetTotalMemory(forceFullCollection: true));
    }
    long one = totals[2] - totals[1];
    Console.WriteLine($"{key} x {keys:N0}: {one / 1e6:F1} MB retained, {(double)one / keys:F0} B per key (first load: {(totals[1] - totals[0]) / 1e6:F1} MB)");
    GC.KeepAlive(held);
    var cache = new EngineeredWood.Iceberg.Data.EqualityDeleteCache();
    await EngineeredWood.Iceberg.Data.EqualityDeletes.ReadAsync(files, "data.parquet", id => id == 1 ? field : null, resolver, cache, CancellationToken.None);
    Console.WriteLine($"  the cache's estimate: {cache.Bytes / 1e6:F1} MB");
    return 0;
}

// BenchmarkDotNet finds this project from the current directory: run it from this project's directory.
BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
return 0;
