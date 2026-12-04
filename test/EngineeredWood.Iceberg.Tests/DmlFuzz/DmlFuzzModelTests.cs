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

    [Fact]
    public void APlanIsAFunctionOfItsSeed()
    {
        var a = DmlFuzzGenerator.Generate(42, 10);
        var b = DmlFuzzGenerator.Generate(42, 10);
        Assert.Equal(a.Describe(a.Steps.Count - 1), b.Describe(b.Steps.Count - 1));
        Assert.Equal(a.Expected.Select(e => string.Join(",", e.Rows)), b.Expected.Select(e => string.Join(",", e.Rows)));
        Assert.NotEqual(a.Describe(a.Steps.Count - 1), DmlFuzzGenerator.Generate(43, 10).Describe(0));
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
        // #1124: a DELETE Spark runs has no negation in its filter; EW's still may.
        Assert.All(plan.Steps.Where(s => s.Engine == FuzzEngine.Spark && s.Command == FuzzCommand.Delete), s =>
        {
            string sql = s.Filter!.Sql(spark: true);
            Assert.DoesNotContain("<>", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("NOT ", sql.Replace("IS NOT NULL", ""), StringComparison.Ordinal);
        });
        // The model changes rows: the plan is not a run of no-ops.
        Assert.Contains(plan.Expected, e => e.Updated.Count > 0);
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
