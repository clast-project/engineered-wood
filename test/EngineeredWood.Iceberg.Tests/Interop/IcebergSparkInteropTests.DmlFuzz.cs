// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics;
using System.Globalization;
using EngineeredWood.Iceberg.Tests.DmlFuzz;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using Xunit.Abstractions;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// <para>#1109 (the exit criteria of #956): the differential DML fuzz test. A seed gives a random sequence of appends,
/// DELETEs, UPDATEs and MERGEs (see <see cref="DmlFuzzGenerator"/>). The MERGEs include not-matched-by-source,
/// insert-only and delete-only ones. The table is v2 or v3, partitioned or not, and created by EW or by Spark. Its
/// mode is set per table and changed by Spark's ALTER TABLE, and EW overrides it per call. Each step runs on EW or on
/// Spark, at random. After every step both engines read the table, and the rows must agree with each other and with
/// the model. On v3 so must <c>_row_id</c> and <c>_last_updated_sequence_number</c> (see
/// <see cref="DmlFuzzRunner"/>).</para>
///
/// <para>Three entry points: a short fixed set of seeds here, which runs with the rest of this tier; many seeds
/// nightly (<see cref="DmlFuzz_Nightly"/>); and one seed replayed (<see cref="DmlFuzz_Replay"/>). A failure prints its
/// seed, the steps up to the failing one, and the line that replays it.</para>
/// </summary>
public sealed partial class IcebergSparkInteropTests(ITestOutputHelper output)
{
    /// <summary>The tail every fixed seed runs after the coverage steps; the nightly default is longer.</summary>
    private const int FixedTail = 4;

    private const int NightlyTail = 16;

    /// <summary>Seeds 0-3: v2 and v3, unpartitioned and partitioned (the seed's low bits pick them).</summary>
    public static TheoryData<long> FixedSeeds => [0L, 1L, 2L, 3L];

    [SkippableTheory]
    [MemberData(nameof(FixedSeeds))]
    public async Task DmlFuzz_FixedSeeds(long seed)
    {
        IcebergSpark.Require();
        await RunSeedsAsync([seed], FixedTail);
    }

    /// <summary>
    /// The nightly run: <c>EW_ICEBERG_DML_FUZZ_SEEDS</c> seeds from <c>EW_ICEBERG_DML_FUZZ_SEED_BASE</c> on (the
    /// workflow passes its run id), each with <c>EW_ICEBERG_DML_FUZZ_TAIL</c> random steps after the coverage steps
    /// (default 16). Skips without <c>EW_ICEBERG_DML_FUZZ_SEEDS</c>. Every seed runs; the failures are reported
    /// together.
    /// </summary>
    [SkippableFact]
    public async Task DmlFuzz_Nightly()
    {
        string? count = Environment.GetEnvironmentVariable("EW_ICEBERG_DML_FUZZ_SEEDS");
        Skip.If(string.IsNullOrEmpty(count), "EW_ICEBERG_DML_FUZZ_SEEDS is not set (the nightly sets it)");
        IcebergSpark.Require();
        long seedBase = long.Parse(Environment.GetEnvironmentVariable("EW_ICEBERG_DML_FUZZ_SEED_BASE") ?? "0", CultureInfo.InvariantCulture);
        int seeds = int.Parse(count!, CultureInfo.InvariantCulture);
        await RunSeedsAsync([.. Enumerable.Range(0, seeds).Select(i => seedBase + i)], Tail(NightlyTail));
    }

    /// <summary>Replays one seed: <c>EW_ICEBERG_DML_FUZZ_REPLAY=&lt;seed&gt;</c>, with <c>EW_ICEBERG_DML_FUZZ_TAIL</c> as
    /// the failure printed it. Skips without <c>EW_ICEBERG_DML_FUZZ_REPLAY</c>.</summary>
    [SkippableFact]
    public async Task DmlFuzz_Replay()
    {
        string? seed = Environment.GetEnvironmentVariable("EW_ICEBERG_DML_FUZZ_REPLAY");
        Skip.If(string.IsNullOrEmpty(seed), "EW_ICEBERG_DML_FUZZ_REPLAY is not set");
        IcebergSpark.Require();
        await RunSeedsAsync([long.Parse(seed!, CultureInfo.InvariantCulture)], Tail(NightlyTail));
    }

    private static int Tail(int fallback) =>
        Environment.GetEnvironmentVariable("EW_ICEBERG_DML_FUZZ_TAIL") is { Length: > 0 } tail
            ? int.Parse(tail, CultureInfo.InvariantCulture)
            : fallback;

    private async Task RunSeedsAsync(IReadOnlyList<long> seeds, int tail)
    {
        output.WriteLine($"DML fuzz: {seeds.Count} seed(s) from {seeds[0]}, tail {tail}");
        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));

        var failures = new List<string>();
        int steps = 0;
        var clock = Stopwatch.StartNew();
        foreach (long seed in seeds)
        {
            var plan = DmlFuzzGenerator.Generate(seed, tail);
            var runner = new DmlFuzzRunner(_warehouse, catalog, plan, spark: true);
            try
            {
                await runner.RunAsync();
            }
            catch (DmlFuzzFailure failure)
            {
                failures.Add(failure.Message);
                output.WriteLine(failure.Message);
            }

            steps += runner.StepsChecked;
            output.WriteLine($"seed {seed}: {runner.StepsChecked}/{plan.Steps.Count} steps checked "
                + $"({plan.Steps.Count(s => s.Engine == FuzzEngine.Spark)} on Spark), {clock.Elapsed.TotalSeconds:F0} s so far");
        }

        output.WriteLine($"DML fuzz: {seeds.Count} seed(s), {steps} steps checked, {failures.Count} failed, {clock.Elapsed.TotalSeconds:F0} s");
        Assert.True(failures.Count == 0, $"{failures.Count} of {seeds.Count} seeds failed:{Environment.NewLine}"
            + string.Join(Environment.NewLine + Environment.NewLine, failures));
    }
}
