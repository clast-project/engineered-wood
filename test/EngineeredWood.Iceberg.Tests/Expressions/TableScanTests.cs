// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.IO.Local;
using EngineeredWood.Iceberg.Manifest;
using Ex = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Expressions;

public class TableScanTests : IDisposable
{
    private readonly string _tempDir;
    private readonly LocalTableFileSystem _fs;
    private readonly TestTableOps _ops;
    private readonly Schema _schema = new(0, [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(2, "region", IcebergType.String, true),
        new NestedField(3, "score", IcebergType.Double, false),
    ]);

    public TableScanTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"iceberg-scan-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
        _fs = new LocalTableFileSystem(_tempDir);
        _ops = new TestTableOps(TestResolvers.For(_fs));
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    // Test data files with known bounds
    private readonly DataFile[] _testFiles =
    [
        // File 1: ids 1-100, region a-m, scores 0-50
        new()
        {
            FilePath = "s3://bucket/t/data/file1.parquet", RecordCount = 100, FileSizeInBytes = 50000,
            NullValueCounts = new Dictionary<int, long> { [1] = 0, [2] = 0, [3] = 0 },
            ColumnLowerBounds = new Dictionary<int, LiteralValue>
                { [1] = LiteralValue.Of(1L), [2] = LiteralValue.Of("a"), [3] = LiteralValue.Of(0.0) },
            ColumnUpperBounds = new Dictionary<int, LiteralValue>
                { [1] = LiteralValue.Of(100L), [2] = LiteralValue.Of("m"), [3] = LiteralValue.Of(50.0) },
        },
        // File 2: ids 101-200, region n-z, scores 50-100
        new()
        {
            FilePath = "s3://bucket/t/data/file2.parquet", RecordCount = 100, FileSizeInBytes = 50000,
            NullValueCounts = new Dictionary<int, long> { [1] = 0, [2] = 0, [3] = 0 },
            ColumnLowerBounds = new Dictionary<int, LiteralValue>
                { [1] = LiteralValue.Of(101L), [2] = LiteralValue.Of("n"), [3] = LiteralValue.Of(50.0) },
            ColumnUpperBounds = new Dictionary<int, LiteralValue>
                { [1] = LiteralValue.Of(200L), [2] = LiteralValue.Of("z"), [3] = LiteralValue.Of(100.0) },
        },
        // File 3: ids 201-300, region a-z, all nulls for score
        new()
        {
            FilePath = "s3://bucket/t/data/file3.parquet", RecordCount = 100, FileSizeInBytes = 50000,
            NullValueCounts = new Dictionary<int, long> { [1] = 0, [2] = 0, [3] = 100 },
            ColumnLowerBounds = new Dictionary<int, LiteralValue>
                { [1] = LiteralValue.Of(201L), [2] = LiteralValue.Of("a") },
            ColumnUpperBounds = new Dictionary<int, LiteralValue>
                { [1] = LiteralValue.Of(300L), [2] = LiteralValue.Of("z") },
        },
    ];

    private TableMetadata CreateMetadata() =>
        TableMetadata.Create(_schema, location: Path.Combine(_tempDir, "table"));

    [Fact]
    public async Task NoFilter_ReturnsAllFiles()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles);
        Assert.Equal(3, result.Tasks.Count);
        Assert.Equal(0, result.Metrics.SkippedDataFiles);
    }

    [Fact]
    public async Task Filter_Eq_PrunesFiles()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles, s => s.Filter(Ex.Equal("id", 50L)));

        Assert.Single(result.Tasks);
        Assert.Equal(2, result.Metrics.SkippedDataFiles);
        Assert.Equal("s3://bucket/t/data/file1.parquet", result.Tasks[0].File.FilePath);
    }

    [Fact]
    public async Task Filter_Gt_PrunesFiles()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles, s => s.Filter(Ex.GreaterThan("id", 200L)));

        Assert.Single(result.Tasks);
        Assert.Equal(2, result.Metrics.SkippedDataFiles);
        Assert.Equal("s3://bucket/t/data/file3.parquet", result.Tasks[0].File.FilePath);
    }

    [Fact]
    public async Task Filter_Lt_PrunesFiles()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles, s => s.Filter(Ex.LessThan("id", 50L)));

        Assert.Single(result.Tasks);
        Assert.Equal(2, result.Metrics.SkippedDataFiles);
    }

    [Fact]
    public async Task Filter_String_PrunesFiles()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles, s => s.Filter(Ex.Equal("region", "xyz")));

        // "xyz" between "n"-"z" (file2), between "a"-"z" (file3). Not in file1 "a"-"m".
        Assert.Equal(2, result.Tasks.Count);
        Assert.Equal(1, result.Metrics.SkippedDataFiles);
    }

    [Fact]
    public async Task Filter_And_NarrowsResults()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles, s => s.Filter(Ex.GreaterThanOrEqual("id", 101L))
            .Filter(Ex.LessThanOrEqual("id", 200L)));

        Assert.Single(result.Tasks);
        Assert.Equal(2, result.Metrics.SkippedDataFiles);
        Assert.Equal("s3://bucket/t/data/file2.parquet", result.Tasks[0].File.FilePath);
    }

    [Fact]
    public async Task Filter_IsNull_PrunesFiles()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles, s => s.Filter(Ex.IsNull("score")));

        Assert.Single(result.Tasks);
        Assert.Equal(2, result.Metrics.SkippedDataFiles);
        Assert.Equal("s3://bucket/t/data/file3.parquet", result.Tasks[0].File.FilePath);
    }

    [Fact]
    public async Task Filter_NotNull_PrunesAllNullFiles()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles, s => s.Filter(Ex.NotNull("score")));

        Assert.Equal(2, result.Tasks.Count);
        Assert.Equal(1, result.Metrics.SkippedDataFiles);
    }

    [Fact]
    public async Task Filter_In_PrunesFiles()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles, s => s.Filter(Ex.In("id", 50L, 150L)));

        Assert.Equal(2, result.Tasks.Count);
        Assert.Equal(1, result.Metrics.SkippedDataFiles);
    }

    // Iceberg Java refuses a filter on a column the scan's schema does not have (a ValidationException); keeping
    // every file instead would hide a typo, and a time-travel scan naming a column added later.
    [Fact]
    public async Task Filter_UnknownColumn_IsRefused()
    {
        var e = await Assert.ThrowsAsync<UnboundReferenceException>(() =>
            ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles, s => s.Filter(Ex.Equal("nonexistent", 1))));
        Assert.Equal("nonexistent", e.Name);
    }

    [Fact]
    public async Task Filter_UnknownColumn_IsRefusedOnAnEmptyTable()
    {
        await Assert.ThrowsAsync<UnboundReferenceException>(() =>
            ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [], s => s.Filter(Ex.Equal("nonexistent", 1))));
    }

    [Fact]
    public async Task EmptyFiles_ReturnsEmpty()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), [], s => s.Filter(Ex.Equal("id", 1L)));

        Assert.Empty(result.Tasks);
    }

    [Fact]
    public async Task PlanFiles_FromManifests_NoFilter()
    {
        var metadata = CreateMetadata();
        var after = await _ops.AppendFilesAsync(metadata, [
            new DataFile { FilePath = "s3://bucket/t/data/v1.parquet", RecordCount = 100, FileSizeInBytes = 5000 },
            new DataFile { FilePath = "s3://bucket/t/data/v2.parquet", RecordCount = 100, FileSizeInBytes = 5000 },
        ]);

        var result = await new TableScan(after, TestResolvers.For(_fs)).PlanFilesAsync();
        Assert.Equal(2, result.Tasks.Count);
    }

    [Fact]
    public async Task UseSnapshot_ScansSpecificSnapshot()
    {
        var metadata = CreateMetadata();

        var after1 = await _ops.AppendFilesAsync(metadata, [
            new DataFile { FilePath = "s3://bucket/t/data/v1.parquet", RecordCount = 100, FileSizeInBytes = 5000 },
        ]);
        var snap1 = after1.CurrentSnapshotId!.Value;

        var after2 = await _ops.AppendFilesAsync(after1, [
            new DataFile { FilePath = "s3://bucket/t/data/v2.parquet", RecordCount = 100, FileSizeInBytes = 5000 },
        ]);

        var result = await new TableScan(after2, TestResolvers.For(_fs))
            .UseSnapshot(snap1)
            .PlanFilesAsync();

        Assert.Single(result.Tasks);
        Assert.Equal("s3://bucket/t/data/v1.parquet", result.Tasks[0].File.FilePath);
    }

    [Fact]
    public async Task ScanResult_ReportsTotalAndSkipped()
    {
        var result = await ScanTestTables.PlanAsync(_fs, _schema, Path.Combine(_tempDir, "table"), _testFiles, s => s.Filter(Ex.Equal("id", 50L)));

        Assert.Equal(3, result.Metrics.ResultDataFiles + result.Metrics.SkippedDataFiles);
        Assert.Equal(2, result.Metrics.SkippedDataFiles);
        Assert.Single(result.Tasks);
    }

    // #776: a top-level column literally named "s.x" beside a struct "s" with
    // field "x". The backticked name must prune by the top-level column's
    // bounds; the struct path must never borrow them. The struct path prunes
    // by field 12's own bounds, which admit 500 in d1 and are absent from d2
    // and d3, so it keeps every file.
    private static readonly Schema DottedSchema = new(0, [
        new NestedField(1, "s.x", IcebergType.Long, false),
        new NestedField(10, "s", new StructType([
            new NestedField(12, "x", IcebergType.Long, false),
        ]), false),
    ]);

    private static readonly DataFile[] DottedFiles =
    [
        // Top-level s.x in 1-100 (rules out 500); struct s.x in 0-1000.
        new()
        {
            FilePath = "s3://bucket/t/data/d1.parquet", RecordCount = 10, FileSizeInBytes = 1000,
            NullValueCounts = new Dictionary<int, long> { [1] = 0, [12] = 0 },
            ColumnLowerBounds = new Dictionary<int, LiteralValue>
                { [1] = LiteralValue.Of(1L), [12] = LiteralValue.Of(0L) },
            ColumnUpperBounds = new Dictionary<int, LiteralValue>
                { [1] = LiteralValue.Of(100L), [12] = LiteralValue.Of(1000L) },
        },
        // Top-level s.x in 101-200 (rules out 500); no stats for the struct field.
        new()
        {
            FilePath = "s3://bucket/t/data/d2.parquet", RecordCount = 10, FileSizeInBytes = 1000,
            NullValueCounts = new Dictionary<int, long> { [1] = 0 },
            ColumnLowerBounds = new Dictionary<int, LiteralValue> { [1] = LiteralValue.Of(101L) },
            ColumnUpperBounds = new Dictionary<int, LiteralValue> { [1] = LiteralValue.Of(200L) },
        },
        // Top-level s.x in 400-600 (admits 500).
        new()
        {
            FilePath = "s3://bucket/t/data/d3.parquet", RecordCount = 10, FileSizeInBytes = 1000,
            NullValueCounts = new Dictionary<int, long> { [1] = 0 },
            ColumnLowerBounds = new Dictionary<int, LiteralValue> { [1] = LiteralValue.Of(400L) },
            ColumnUpperBounds = new Dictionary<int, LiteralValue> { [1] = LiteralValue.Of(600L) },
        },
    ];

    private Task<ScanPlan> PlanDotted(string sql) =>
        ScanTestTables.PlanAsync(_fs, DottedSchema, Path.Combine(_tempDir, "dotted"), DottedFiles,
            s => s.Filter(SparkSqlParser.ParsePredicate(sql)));

    [Fact]
    public async Task Filter_BacktickedDottedTopLevelColumn_PrunesByItsOwnBounds()
    {
        var result = await PlanDotted("`s.x` = 500");

        Assert.Single(result.Tasks);
        Assert.Equal(2, result.Metrics.SkippedDataFiles);
        Assert.Equal("s3://bucket/t/data/d3.parquet", result.Tasks[0].File.FilePath);
    }

    [Fact]
    public async Task Filter_StructFieldPath_NeverUsesDottedTopLevelColumnBounds()
    {
        var result = await PlanDotted("s.x = 500");

        Assert.Equal(3, result.Tasks.Count);
        Assert.Equal(0, result.Metrics.SkippedDataFiles);
    }
}
