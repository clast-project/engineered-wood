// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

#if NET8_0_OR_GREATER
#pragma warning disable EWDELTA0001 // codec seam is experimental

using System.Diagnostics;
using EngineeredWood.DeltaLake.Table;

namespace EngineeredWood.DeltaLake.Benchmarks.Dg1208;

/// <summary>
/// #1208: one of <see cref="SparseDeleteScanBenchmarks"/>' scans in a loop, to profile under <c>dotnet-trace</c>:
/// <c>dg1208-profile &lt;shape&gt; &lt;case&gt; &lt;seconds&gt; [scan|tracked|cdf]</c>. Prints the scans run, their mean
/// time, and the managed bytes each allocated.
/// </summary>
internal static class SparseDeleteProfile
{
    public static async Task<int> RunAsync(string[] args)
    {
        var shape = Enum.Parse<GatherShape>(args[0]);
        var c = Enum.Parse<DeleteCase>(args[1]);
        double seconds = double.Parse(args[2], System.Globalization.CultureInfo.InvariantCulture);
        string what = args.Length > 3 ? args[3] : "scan";

        string dir = what == "cdf" ? SparseDeleteFixtures.CdfTable(shape, c) : SparseDeleteFixtures.Table(shape, c);
        await using var table = await DeltaTable.OpenAsync(SparseDeleteFixtures.Open(GatherStore.Local, dir));
        long version = table.CurrentSnapshot.Version;
        Func<Task<long>> run = what switch
        {
            "scan" => () => SparseDeleteScanBenchmarks.Count(table, new DeltaReadOptions()),
            "tracked" => () => SparseDeleteScanBenchmarks.Count(table, new DeltaReadOptions
            {
                Metadata = DeltaRowMetadata.RowTracking | DeltaRowMetadata.RowAddress,
            }),
            "cdf" => async () =>
            {
                long rows = 0;
                await foreach (var batch in table.ReadChangesAsync(
                                   new DeltaChangeReadOptions { StartVersion = version, EndVersion = version }))
                {
                    rows += batch.Length;
                    batch.Dispose();
                }

                return rows;
            },
            _ => throw new ArgumentException(what),
        };

        for (int i = 0; i < 20; i++)
            await run();

        long allocated = GC.GetTotalAllocatedBytes(precise: true);
        var clock = Stopwatch.StartNew();
        int scans = 0;
        while (clock.Elapsed.TotalSeconds < seconds)
        {
            await run();
            scans++;
        }

        clock.Stop();
        allocated = GC.GetTotalAllocatedBytes(precise: true) - allocated;
        Console.WriteLine(
            $"{shape} {c} {what}: {scans} runs, {clock.Elapsed.TotalMilliseconds / scans:F2} ms each, "
            + $"{allocated / scans / 1024.0 / 1024.0:F2} MB managed each");
        return 0;
    }
}
#endif
