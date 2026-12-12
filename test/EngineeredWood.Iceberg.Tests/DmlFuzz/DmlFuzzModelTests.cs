// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.DmlFuzz;

/// <summary>
/// The DML fuzz test's generator and model, without Spark (#1109): a plan is a pure function of its seed, every plan
/// opens with the coverage steps, and EW running every step of a plan reads exactly the model's rows and lineage.
/// The Spark tier (<c>IcebergSparkInteropTests.DmlFuzz_*</c>) runs the same plans with the steps split between
/// engines.
/// </summary>
public sealed class DmlFuzzModelTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ewfz_" + Guid.NewGuid().ToString("N").Substring(0, 8));

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    /// <summary>The same seed gives the same plan, and another seed another one. The steps are compared without the
    /// config line, which names the seed and would differ anyway. 42 and 46 share their low bits, so the same table:
    /// only the steps can tell them apart.</summary>
    [Fact]
    public void APlanIsAFunctionOfItsSeed()
    {
        var a = DmlFuzzGenerator.Generate(42, 10);
        var b = DmlFuzzGenerator.Generate(42, 10);
        Assert.Equal(Steps(a), Steps(b));
        Assert.Equal(Rows(a), Rows(b));
        Assert.Equal(a.Config.ToString(), b.Config.ToString());

        var sameTable = DmlFuzzGenerator.Generate(46, 10);
        Assert.Equal((a.Config.FormatVersion, a.Config.Partitioned), (sameTable.Config.FormatVersion, sameTable.Config.Partitioned));
        Assert.NotEqual(Steps(a), Steps(sameTable));
        Assert.NotEqual(Rows(a), Rows(sameTable));
        Assert.NotEqual(Steps(a), Steps(DmlFuzzGenerator.Generate(43, 10)));

        static List<string> Steps(FuzzPlan plan) => [.. plan.Steps.Select(s => s.ToString())];

        static List<string> Rows(FuzzPlan plan) => [.. plan.Expected.Select(e => string.Join(",", e.Rows))];
    }

    /// <summary>Every plan has each engine run each command and MERGE shape, a per-call mode on EW and an ALTER TABLE
    /// on Spark; MERGE sources never repeat a key, and Spark's DELETEs never negate (the known Spark differences the
    /// generator stays clear of).</summary>
    [Theory]
    [InlineData(0L)]
    [InlineData(1L)]
    [InlineData(2L)]
    [InlineData(3L)]
    [InlineData(987654321L)]
    public void EveryPlanCoversEachEngineCommandAndShape(long seed)
    {
        var plan = DmlFuzzGenerator.Generate(seed, 0);
        Assert.Equal((seed & 1) == 0 ? 2 : 3, plan.Config.FormatVersion);
        Assert.Equal((seed & 2) != 0, plan.Config.Partitioned);
        foreach (var (engine, command, shape) in DmlFuzzGenerator.Coverage)
            Assert.Contains(plan.Steps, s => s.Engine == engine && s.Command == command && s.Shape == shape);
        Assert.Contains(plan.Steps, s => s.Engine == FuzzEngine.Ew && s.ModeOverride is not null);
        Assert.Contains(plan.Steps, s => s.Engine == FuzzEngine.Spark && s.SetProperties.Count > 0);
        Assert.All(plan.Steps.Where(s => s.Command == FuzzCommand.Merge), s => Assert.Equal(s.Rows.Count, s.Rows.Select(r => r.Id).Distinct().Count()));
        // #1124: a DELETE or UPDATE Spark runs has no negation in its filter; EW's still may.
        Assert.All(plan.Steps.Where(s => s.Engine == FuzzEngine.Spark && s.Command is FuzzCommand.Delete or FuzzCommand.Update), s =>
        {
            string sql = s.Filter!.Sql(spark: true);
            Assert.DoesNotContain("<>", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("NOT ", sql.Replace("IS NOT NULL", ""), StringComparison.Ordinal);
        });
        // The model changes rows: the plan is not a run of no-ops.
        Assert.Contains(plan.Expected, e => e.Updated.Count > 0);
    }

    /// <summary>Whatever throws during a run, not only a failed check, is reported as the seed's failure, with the
    /// steps so far and the replay line, so the nightly loop goes on to the next seed.</summary>
    [Fact]
    public async Task AnExceptionOutsideAStepsChangeNamesTheSeedAndStep()
    {
        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var runner = new DmlFuzzRunner(_warehouse, catalog, DmlFuzzGenerator.Generate(7, 0), spark: false)
        {
            AfterEwStep = step => step == 3 ? throw new IOException("a reader failed") : Task.CompletedTask,
        };

        var failure = await Assert.ThrowsAsync<DmlFuzzFailure>(runner.RunAsync);
        Assert.StartsWith("DML fuzz failure at step 3: IOException outside a step's own change: a reader failed", failure.Message, StringComparison.Ordinal);
        Assert.Contains("seed 7 (tail 0)", failure.Message, StringComparison.Ordinal);
        Assert.Contains("  [3] ", failure.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("  [4] ", failure.Message, StringComparison.Ordinal);
        Assert.Contains("EW_ICEBERG_DML_FUZZ_REPLAY=7 EW_ICEBERG_DML_FUZZ_TAIL=0", failure.Message, StringComparison.Ordinal);
    }

    /// <summary>A failure to create the table is reported the same way, before any step: the seed, its config and
    /// the replay line.</summary>
    [Fact]
    public async Task AFailureCreatingTheTableNamesTheSeed()
    {
        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var plan = DmlFuzzGenerator.Generate(7, 0);
        var first = new DmlFuzzRunner(_warehouse, catalog, plan, spark: false);
        await catalog.CreateTableAsync(new TableIdentifier(Namespace.Of("db"), first.TableName),
            new Schema(0, [new NestedField(1, "id", IcebergType.Long, true)]));

        var failure = await Assert.ThrowsAsync<DmlFuzzFailure>(first.RunAsync);
        Assert.StartsWith("DML fuzz failure creating the table: ", failure.Message, StringComparison.Ordinal);
        Assert.Contains("seed 7 (tail 0)", failure.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("  [0] ", failure.Message, StringComparison.Ordinal);
        Assert.Contains("EW_ICEBERG_DML_FUZZ_REPLAY=7 EW_ICEBERG_DML_FUZZ_TAIL=0", failure.Message, StringComparison.Ordinal);
    }

    /// <summary>A step may commit no snapshot only when it changes nothing: Spark commits nothing for a DELETE whose
    /// filter matches no file. A step that deletes, inserts or updates a row, even to its own values, must commit.</summary>
    [Fact]
    public void OnlyAStepThatChangesNothingMayCommitNothing()
    {
        var properties = new Dictionary<string, string>();
        FuzzRow Row(long id, long? n) => new(id, "r" + id, 1, n);
        var before = new FuzzExpected([Row(1, 1), Row(2, 2)], [], [], properties);

        Assert.True(DmlFuzzRunner.ChangesNothing(before, new FuzzExpected([Row(1, 1), Row(2, 2)], [], [], properties)));
        Assert.False(DmlFuzzRunner.ChangesNothing(before, new FuzzExpected([Row(1, 1)], [], [], properties)));
        Assert.False(DmlFuzzRunner.ChangesNothing(before, new FuzzExpected([Row(1, 1), Row(2, 2), Row(3, 3)], [], [3], properties)));
        Assert.False(DmlFuzzRunner.ChangesNothing(before, new FuzzExpected([Row(1, 1), Row(2, 3)], [2], [], properties)));
        Assert.False(DmlFuzzRunner.ChangesNothing(before, new FuzzExpected([Row(1, 1), Row(2, 2)], [2], [], properties)));
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(1L)]
    [InlineData(2L)]
    [InlineData(3L)]
    public async Task EwAloneReadsTheModelsRowsAndLineage(long seed)
    {
        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var runner = new DmlFuzzRunner(_warehouse, catalog, DmlFuzzGenerator.Generate(seed, 8), spark: false);
        await runner.RunAsync();
        Assert.True(runner.StepsChecked > 20);
    }
}
