// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO.Local;
using Ex = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Expressions;

/// <summary>
/// Iceberg's manifest-level filtering goes through the shared
/// <see cref="StatisticsEvaluator"/> using an Iceberg-specific
/// <see cref="IStatisticsAccessor{T}"/>. These tests exercise that
/// integration end-to-end via <see cref="Iceberg.Expressions.TableScan.PlanFilesAsync"/>.
///
/// Per-predicate evaluation logic lives in
/// <c>EngineeredWood.Expressions.Tests.StatisticsEvaluatorTests</c>; tests
/// here cover Iceberg-specific concerns (field ID translation, schema-based
/// binding, multi-file pruning).
/// </summary>
public class ManifestEvaluatorTests : IDisposable
{
    private readonly string _tempDir;
    private readonly LocalTableFileSystem _fs;
    private readonly Schema _schema = new(0, [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(2, "name", IcebergType.String, true),
        new NestedField(3, "score", IcebergType.Double, false),
    ]);

    public ManifestEvaluatorTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"iceberg-eval-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
        _fs = new LocalTableFileSystem(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private TableMetadata Meta() =>
        TableMetadata.Create(_schema, location: Path.Combine(_tempDir, "table"));

    private static DataFile File(string path, long recordCount,
        Dictionary<int, LiteralValue>? lower = null,
        Dictionary<int, LiteralValue>? upper = null,
        Dictionary<int, long>? nullCounts = null) =>
        new()
        {
            FilePath = path, RecordCount = recordCount, FileSizeInBytes = 1000,
            ColumnLowerBounds = lower,
            ColumnUpperBounds = upper,
            NullValueCounts = nullCounts,
        };

    [Fact]
    public async Task Eq_ValueOutsideRange_FilePruned()
    {
        var f = File("a.parquet", 100,
            lower: new() { [1] = LiteralValue.Of(10L) },
            upper: new() { [1] = LiteralValue.Of(100L) },
            nullCounts: new() { [1] = 0 });

        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [f], s => s.Filter(Ex.Equal("id", 200L)));

        Assert.Empty(result.Tasks);
        Assert.Equal(1, result.Metrics.SkippedDataFiles);
    }

    [Fact]
    public async Task Eq_ValueInRange_FileKept()
    {
        var f = File("a.parquet", 100,
            lower: new() { [1] = LiteralValue.Of(10L) },
            upper: new() { [1] = LiteralValue.Of(100L) });

        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [f], s => s.Filter(Ex.Equal("id", 50L)));

        Assert.Single(result.Tasks);
    }

    [Fact]
    public async Task IsNull_NoNulls_FilePruned()
    {
        var f = File("a.parquet", 100, nullCounts: new() { [3] = 0 });

        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [f], s => s.Filter(Ex.IsNull("score")));

        Assert.Empty(result.Tasks);
        Assert.Equal(1, result.Metrics.SkippedDataFiles);
    }

    [Fact]
    public async Task NotNull_AllNulls_FilePruned()
    {
        var f = File("a.parquet", 100, nullCounts: new() { [3] = 100 });

        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [f], s => s.Filter(Ex.NotNull("score")));

        Assert.Empty(result.Tasks);
        Assert.Equal(1, result.Metrics.SkippedDataFiles);
    }

    [Fact]
    public async Task StringEq_OutOfRange_FilePruned()
    {
        var f = File("a.parquet", 100,
            lower: new() { [2] = LiteralValue.Of("alice") },
            upper: new() { [2] = LiteralValue.Of("dave") },
            nullCounts: new() { [2] = 0 });

        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [f], s => s.Filter(Ex.Equal("name", "zoe")));

        Assert.Empty(result.Tasks);
    }

    [Fact]
    public async Task In_NoValuesInRange_FilePruned()
    {
        var f = File("a.parquet", 100,
            lower: new() { [1] = LiteralValue.Of(10L) },
            upper: new() { [1] = LiteralValue.Of(20L) });

        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [f], s => s.Filter(Ex.In("id", 1L, 25L)));

        Assert.Empty(result.Tasks);
    }

    [Fact]
    public async Task In_SomeValuesInRange_FileKept()
    {
        var f = File("a.parquet", 100,
            lower: new() { [1] = LiteralValue.Of(10L) },
            upper: new() { [1] = LiteralValue.Of(20L) });

        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [f], s => s.Filter(Ex.In("id", 1L, 15L, 25L)));

        Assert.Single(result.Tasks);
    }

    [Fact]
    public async Task NoStats_FileKept()
    {
        // Conservative: with no stats, can't prove file is empty.
        var f = File("a.parquet", 100);

        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [f], s => s.Filter(Ex.Equal("id", 42L)));

        Assert.Single(result.Tasks);
    }

    [Fact]
    public async Task And_OneSubpredicateFalsifies_FilePruned()
    {
        var f = File("a.parquet", 100,
            lower: new() { [1] = LiteralValue.Of(10L) },
            upper: new() { [1] = LiteralValue.Of(100L) });

        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [f], s => s.Filter(Ex.And(
                Ex.GreaterThan("id", 5L),
                Ex.LessThan("id", 5L))));

        Assert.Empty(result.Tasks);
    }
}
