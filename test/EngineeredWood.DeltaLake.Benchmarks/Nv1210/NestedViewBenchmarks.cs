// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

#if NET8_0_OR_GREATER
using System.Globalization;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using EngineeredWood.Benchmarks.Nv1210;
using Perfolizer.Horology;

namespace EngineeredWood.DeltaLake.Benchmarks.Nv1210;

/// <summary>Short enough for the matrix, long enough to see 5%.</summary>
public sealed class Nv1210Config : ManualConfig
{
    public Nv1210Config()
    {
        AddJob(Job.Default
            .WithWarmupCount(3)
            .WithIterationCount(8)
            .WithMinIterationTime(TimeInterval.FromMilliseconds(250)));
        AddDiagnoser(MemoryDiagnoser.Default);
    }
}

/// <summary>
/// #1210: Delta reads of tables whose row groups are decoded whole and returned as 16 views (the nested reader), and a
/// flat control, under the default budget and one of three decodes, with a fast and a slow caller. Run from this
/// project's directory with <c>--filter *NestedViewBenchmarks*</c>; <c>EW_BENCH_AZURITE=1</c> adds Azurite. Each case's
/// budget figures (its cap, Peak, what was left at its close) are appended to <c>%TEMP%\ew-nv1210\bdn-&lt;label&gt;.csv</c>,
/// <c>EW_NV1210_LABEL</c> naming the build.
/// </summary>
[Config(typeof(Nv1210Config))]
public class NestedViewBenchmarks
{
    [ParamsSource(nameof(Shapes))]
    public ViewShape Shape { get; set; }

    public static IEnumerable<ViewShape> Shapes => NestedViewProfile.Filter(Enum.GetValues<ViewShape>(), "SHAPES");

    [ParamsSource(nameof(DeletesValues))]
    public ViewDeletes Deletes { get; set; }

    public static IEnumerable<ViewDeletes> DeletesValues => NestedViewProfile.Filter(Enum.GetValues<ViewDeletes>(), "DELETES");

    [ParamsSource(nameof(Paths))]
    public ViewPath Path { get; set; }

    public static IEnumerable<ViewPath> Paths => NestedViewProfile.Filter(Enum.GetValues<ViewPath>(), "PATHS");

    [ParamsSource(nameof(Budgets))]
    public ViewBudget Budget { get; set; }

    public static IEnumerable<ViewBudget> Budgets => NestedViewProfile.Filter(Enum.GetValues<ViewBudget>(), "BUDGETS");

    [ParamsSource(nameof(Consumers))]
    public ViewConsumer Consumer { get; set; }

    public static IEnumerable<ViewConsumer> Consumers => NestedViewProfile.Filter(Enum.GetValues<ViewConsumer>(), "CONSUMERS");

    [ParamsSource(nameof(Stores))]
    public ViewStore Store { get; set; }

    public static IEnumerable<ViewStore> Stores => NestedViewProfile.Filter(NestedViewFixtures.Stores, "STORES");

    private NestedViewCase _case = null!;
    private ViewRun? _last;

    [GlobalSetup]
    public void Setup()
    {
        _case = NestedViewCase.OpenAsync(Shape, Deletes, Path, Budget, Consumer, Store).GetAwaiter().GetResult();
        _last = _case.RunAsync().GetAwaiter().GetResult();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        if (_last is { } run)
            NestedViewProfile.Append($"bdn-{NestedViewProfile.Label}.csv", Shape, Deletes, Path, Budget, Consumer, Store, run, run.Ms);
        _case.DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    [Benchmark]
    public long Read()
    {
        _last = _case.RunAsync().GetAwaiter().GetResult();
        return _last.Rows;
    }
}

/// <summary>
/// <c>nv1210-profile</c>: every case once to warm, then three times, printing the median time and the last run's budget
/// figures, and appending them to <c>%TEMP%\ew-nv1210\profile-&lt;label&gt;.csv</c>. <c>EW_NV1210_SHAPES</c>,
/// <c>_DELETES</c>, <c>_PATHS</c>, <c>_BUDGETS</c>, <c>_CONSUMERS</c> (comma-separated names) narrow the matrix;
/// <c>EW_NV1210_BATCH</c> sets the view rows.
/// </summary>
internal static class NestedViewProfile
{
    public static string Label => Environment.GetEnvironmentVariable("EW_NV1210_LABEL") is { Length: > 0 } l ? l : "run";

    public static IEnumerable<T> Filter<T>(IEnumerable<T> all, string name) where T : struct, Enum =>
        Environment.GetEnvironmentVariable("EW_NV1210_" + name) is { Length: > 0 } names
            ? all.Where(v => names.Split(',').Contains(v.ToString()))
            : all;

    private static readonly object FileGate = new();

    public static void Append(
        string file, ViewShape shape, ViewDeletes deletes, ViewPath path, ViewBudget budget, ViewConsumer consumer,
        ViewStore store, ViewRun run, double ms)
    {
        string csv = System.IO.Path.Combine(NestedViewFixtures.Root, file);
        lock (FileGate)
        {
            if (!File.Exists(csv))
            {
                File.AppendAllText(csv,
                    "shape,deletes,path,budget,consumer,store,ms,rows,batches,decode,maxBytes,peak,leftAtClose\n");
            }
            File.AppendAllText(csv, string.Join(",",
                shape, deletes, path, budget, consumer, store,
                ms.ToString("F1", CultureInfo.InvariantCulture), run.Rows, run.Batches, NestedViewFixtures.DecodeBytes(shape),
                run.MaxBytes, run.Peak, run.LeftAtClose) + "\n");
        }
    }

    public static async Task<int> RunAsync(string[] args)
    {
        int batchRows = Environment.GetEnvironmentVariable("EW_NV1210_BATCH") is { Length: > 0 } b
            ? int.Parse(b, CultureInfo.InvariantCulture)
            : NestedViewData.ViewRows;
        int repeats = args.Length > 0 ? int.Parse(args[0], CultureInfo.InvariantCulture) : 3;
        foreach (var store in Filter(NestedViewFixtures.Stores, "STORES"))
        foreach (var shape in Filter(Enum.GetValues<ViewShape>(), "SHAPES"))
        foreach (var deletes in Filter(Enum.GetValues<ViewDeletes>(), "DELETES"))
        foreach (var path in Filter(Enum.GetValues<ViewPath>(), "PATHS"))
        foreach (var budget in Filter(Enum.GetValues<ViewBudget>(), "BUDGETS"))
        foreach (var consumer in Filter(Enum.GetValues<ViewConsumer>(), "CONSUMERS"))
        {
            await using var c = await NestedViewCase.OpenAsync(shape, deletes, path, budget, consumer, store, batchRows);
            await c.RunAsync();
            var times = new List<double>();
            ViewRun last = null!;
            for (int i = 0; i < repeats; i++)
            {
                last = await c.RunAsync();
                times.Add(last.Ms);
            }
            times.Sort();
            double median = times[times.Count / 2];
            Append($"profile-{Label}.csv", shape, deletes, path, budget, consumer, store, last, median);
            Console.WriteLine(
                $"{store,-7} {shape,-12} {deletes,-8} {path,-8} {budget,-12} {consumer,-4} {median,8:F1} ms  "
                + $"batches {last.Batches,4}  max {last.MaxBytes / 1048576.0,7:F0} MiB  peak {last.Peak / 1048576.0,7:F0}  "
                + $"left {last.LeftAtClose}");
        }
        return 0;
    }
}
#endif
