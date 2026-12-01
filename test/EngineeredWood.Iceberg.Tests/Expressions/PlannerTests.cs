// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO.Local;
using Ex = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Expressions;

/// <summary>
/// The planner's choice of schema, its binding of struct fields, and the tasks' shape (#954 item 8). The corpus
/// checks the same against Iceberg Java (<c>SparkPlannerCorpusTests</c>); these pin each rule on its own.
/// </summary>
public class PlannerTests : IDisposable
{
    private readonly string _tempDir;
    private readonly LocalTableFileSystem _fs;
    private readonly TestTableOps _ops;

    private static readonly Schema Base = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public PlannerTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"iceberg-planner-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
        _fs = new LocalTableFileSystem(_tempDir);
        _ops = new TestTableOps(TestResolvers.For(_fs));
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private static DataFile File(string name, long? lowerId = null, long? upperId = null) => new()
    {
        FilePath = "s3://bucket/t/data/" + name, RecordCount = 10, FileSizeInBytes = 100,
        LowerBounds = lowerId is { } l ? new Dictionary<int, byte[]> { [1] = BitConverter.GetBytes(l) } : null,
        UpperBounds = upperId is { } u ? new Dictionary<int, byte[]> { [1] = BitConverter.GetBytes(u) } : null,
    };

    /// <summary>A table with one file under schema 0, then column <c>c</c> added (schema 1) and a second file.</summary>
    private async Task<(TableMetadata Table, long First)> EvolvedTableAsync()
    {
        var md = TableMetadata.Create(Base, location: Path.Combine(_tempDir, "t"));
        md = await _ops.AppendFilesAsync(md, [File("a.parquet")]);
        long first = md.CurrentSnapshotId!.Value;
        md = new SchemaUpdate(md).AddColumn("c", IcebergType.Int).Apply();
        md = await _ops.AppendFilesAsync(md, [File("b.parquet")]);
        return (md, first);
    }

    [Fact]
    public async Task TimeTravel_BindsToTheSnapshotsSchema()
    {
        var (md, first) = await EvolvedTableAsync();

        var plan = await new TableScan(md, TestResolvers.For(_fs)).UseSnapshot(first).PlanFilesAsync();
        Assert.Equal(0, plan.Schema.SchemaId);
        Assert.Equal(["s3://bucket/t/data/a.parquet"], plan.Tasks.Select(t => t.File.FilePath));

        // Column c did not exist yet, as Java refuses it.
        await Assert.ThrowsAsync<UnboundReferenceException>(async () =>
            await new TableScan(md, TestResolvers.For(_fs)).UseSnapshot(first).Filter(Ex.Equal("c", 1)).PlanFilesAsync());

        var current = await new TableScan(md, TestResolvers.For(_fs)).Filter(Ex.Equal("c", 1)).PlanFilesAsync();
        Assert.Equal(md.CurrentSchemaId, current.Schema.SchemaId);
        Assert.Equal(2, current.Tasks.Count);
    }

    [Fact]
    public async Task AsOfTime_BindsToTheSnapshotsSchema()
    {
        var (md, first) = await EvolvedTableAsync();
        long at = md.Snapshots.Single(s => s.SnapshotId == first).TimestampMs;
        // Two commits in one millisecond: AsOfTime picks the later one, which has the later schema too.
        var expected = md.Snapshots.Where(s => s.TimestampMs <= at).OrderBy(s => s.SequenceNumber).Last();

        var plan = await new TableScan(md, TestResolvers.For(_fs)).AsOfTime(at).PlanFilesAsync();
        Assert.Equal(expected.SnapshotId, plan.Snapshot!.SnapshotId);
        Assert.Equal(expected.SchemaId, plan.Schema.SchemaId);
    }

    // Iceberg Java's SnapshotUtil.schemaFor(table, ref): a tag reads its snapshot's schema, a branch the table's.
    [Fact]
    public async Task Refs_TagUsesTheSnapshotsSchema_BranchTheTables()
    {
        var (md, first) = await EvolvedTableAsync();
        md = SnapshotRefs.SetTag(md, "t1", first);
        md = SnapshotRefs.SetBranch(md, "b1", first);

        var tag = await new TableScan(md, TestResolvers.For(_fs)).UseRef("t1").PlanFilesAsync();
        Assert.Equal(0, tag.Schema.SchemaId);
        Assert.Equal(first, tag.Snapshot!.SnapshotId);

        var branch = await new TableScan(md, TestResolvers.For(_fs)).UseRef("b1").Filter(Ex.Equal("c", 1)).PlanFilesAsync();
        Assert.Equal(md.CurrentSchemaId, branch.Schema.SchemaId);
        Assert.Equal(first, branch.Snapshot!.SnapshotId);

        var main = await new TableScan(md, TestResolvers.For(_fs)).UseRef("main").PlanFilesAsync();
        Assert.Equal(md.CurrentSnapshotId, main.Snapshot!.SnapshotId);

        Assert.Throws<ArgumentException>(() => new TableScan(md, TestResolvers.For(_fs)).UseRef("nope"));
    }

    [Fact]
    public async Task ChoosingTheSnapshotTwice_IsRefused()
    {
        var (md, first) = await EvolvedTableAsync();
        var scan = new TableScan(md, TestResolvers.For(_fs)).UseSnapshot(first);
        Assert.Throws<InvalidOperationException>(() => scan.UseSnapshot(first));
        Assert.Throws<InvalidOperationException>(() => scan.UseRef("main"));
    }

    private static readonly Schema Nested = new(0, [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(10, "st", new StructType([new NestedField(11, "a", IcebergType.Long, false)]), false),
        new NestedField(20, "l", new ListType(21, new StructType([new NestedField(22, "x", IcebergType.Long, false)]), false), false),
    ]);

    [Fact]
    public async Task StructField_PrunesByItsOwnBounds()
    {
        DataFile Nest(string name, long lower, long upper) => new()
        {
            FilePath = "s3://bucket/t/data/" + name, RecordCount = 10, FileSizeInBytes = 100,
            ColumnLowerBounds = new Dictionary<int, LiteralValue> { [11] = LiteralValue.Of(lower) },
            ColumnUpperBounds = new Dictionary<int, LiteralValue> { [11] = LiteralValue.Of(upper) },
        };

        var plan = await ScanTestTables.PlanAsync(_fs, Nested, Path.Combine(_tempDir, "n"),
            [Nest("a.parquet", 0, 9), Nest("b.parquet", 10, 19)],
            s => s.Filter(SparkSqlParser.ParsePredicate("st.a = 12")));

        var task = Assert.Single(plan.Tasks);
        Assert.Equal("s3://bucket/t/data/b.parquet", task.File.FilePath);
        Assert.Equal(1, plan.Metrics.SkippedDataFiles);
        // The residual names the field by its path, which a row evaluator resolves into the struct.
        var residual = Assert.IsType<ComparisonPredicate>(task.Residual);
        Assert.Equal(["st", "a"], Assert.IsType<UnboundReference>(residual.Left).NameParts);
    }

    // A field inside a list has no single value per row, so it is not a column a row filter can name.
    [Fact]
    public async Task FieldInsideAList_IsRefused()
    {
        await Assert.ThrowsAsync<UnboundReferenceException>(() =>
            ScanTestTables.PlanAsync(_fs, Nested, Path.Combine(_tempDir, "n"), [File("a.parquet")],
                s => s.Filter(SparkSqlParser.ParsePredicate("l.element.x = 1"))));
        await Assert.ThrowsAsync<UnboundReferenceException>(() =>
            ScanTestTables.PlanAsync(_fs, Nested, Path.Combine(_tempDir, "n2"), [File("a.parquet")],
                s => s.Filter(SparkSqlParser.ParsePredicate("st.nope = 1"))));
    }

    // A struct, list or map column binds, as it does in Java, but has no metrics, so it never prunes.
    [Fact]
    public async Task NonPrimitiveColumns_Bind_AndKeepTheFile()
    {
        foreach (var sql in new[] { "st IS NULL", "st IS NOT NULL", "l IS NULL", "l IS NOT NULL" })
        {
            var plan = await ScanTestTables.PlanAsync(_fs, Nested, Path.Combine(_tempDir, Guid.NewGuid().ToString("N")),
                [File("a.parquet")], s => s.Filter(SparkSqlParser.ParsePredicate(sql)));
            Assert.Single(plan.Tasks);
        }
    }

    // A top-level column named "s.x#12" must not take the alias of struct field s.x (id 12), whose full name
    // collides with top-level column "s.x": the struct path would then read the other column's bounds.
    [Fact]
    public async Task Aliases_NeverTakeAnotherFieldsName()
    {
        var schema = new Schema(0, [
            new NestedField(1, "s.x", IcebergType.Long, false),
            new NestedField(10, "s", new StructType([new NestedField(12, "x", IcebergType.Long, false)]), false),
            new NestedField(2, "s.x#12", IcebergType.Long, false),
        ]);
        var file = new DataFile
        {
            FilePath = "s3://bucket/t/data/a.parquet", RecordCount = 10, FileSizeInBytes = 100,
            ColumnLowerBounds = new Dictionary<int, LiteralValue> { [12] = LiteralValue.Of(0L), [2] = LiteralValue.Of(1L) },
            ColumnUpperBounds = new Dictionary<int, LiteralValue> { [12] = LiteralValue.Of(1000L), [2] = LiteralValue.Of(5L) },
        };

        var plan = await ScanTestTables.PlanAsync(_fs, schema, Path.Combine(_tempDir, "t"), [file],
            s => s.Filter(SparkSqlParser.ParsePredicate("s.x = 500")));
        Assert.Single(plan.Tasks);

        var pruned = await ScanTestTables.PlanAsync(_fs, schema, Path.Combine(_tempDir, "t2"), [file],
            s => s.Filter(SparkSqlParser.ParsePredicate("`s.x#12` = 500")));
        Assert.Empty(pruned.Tasks);
    }

    /// <summary>
    /// A task's residual evaluates over rows of the scan schema: a struct field's path reaches into the struct,
    /// and a top-level column whose name collides with that path is still its own column. The names the
    /// statistics accessor keys on (<c>s.x#12</c>) never reach the residual.
    /// </summary>
    [Fact]
    public async Task Residuals_EvaluateOverRowsOfTheScanSchema()
    {
        var schema = new Schema(0, [
            new NestedField(1, "s.x", IcebergType.Long, false),
            new NestedField(10, "s", new StructType([new NestedField(12, "x", IcebergType.Long, false)]), false),
        ]);
        var file = new DataFile { FilePath = "s3://bucket/t/data/a.parquet", RecordCount = 2, FileSizeInBytes = 100 };

        // Row 0: top-level s.x = 500, struct s.x = 1. Row 1: top-level s.x = 1, struct s.x = 500.
        var topLevel = new Apache.Arrow.Int64Array.Builder().Append(500).Append(1).Build();
        var inner = new Apache.Arrow.Int64Array.Builder().Append(1).Append(500).Build();
        var structType = new Apache.Arrow.Types.StructType([new Apache.Arrow.Field("x", Apache.Arrow.Types.Int64Type.Default, true)]);
        var structColumn = new Apache.Arrow.StructArray(structType, 2, [inner], Apache.Arrow.ArrowBuffer.Empty, nullCount: 0);
        var batch = new Apache.Arrow.RecordBatch(
            new Apache.Arrow.Schema([
                new Apache.Arrow.Field("s.x", Apache.Arrow.Types.Int64Type.Default, true),
                new Apache.Arrow.Field("s", structType, true),
            ], null),
            [topLevel, structColumn], 2);

        async Task<bool[]> Rows(string sql)
        {
            var plan = await ScanTestTables.PlanAsync(_fs, schema, Path.Combine(_tempDir, Guid.NewGuid().ToString("N")), [file],
                s => s.Filter(SparkSqlParser.ParsePredicate(sql)));
            var mask = new EngineeredWood.Expressions.Arrow.ArrowRowEvaluator().EvaluatePredicate(Assert.Single(plan.Tasks).Residual, batch);
            return [mask.GetValue(0) == true, mask.GetValue(1) == true];
        }

        Assert.Equal(new[] { false, true }, await Rows("s.x = 500"));
        Assert.Equal(new[] { true, false }, await Rows("`s.x` = 500"));
    }

    // Binding is case-sensitive, as Iceberg Java's scans are by default.
    [Fact]
    public async Task Binding_IsCaseSensitive()
    {
        await Assert.ThrowsAsync<UnboundReferenceException>(() =>
            ScanTestTables.PlanAsync(_fs, Base, Path.Combine(_tempDir, "t"), [File("a.parquet")], s => s.Filter(Ex.Equal("ID", 1L))));
    }

    [Fact]
    public async Task ValueCounts_DecideAllNull_NotTheRecordCount()
    {
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        // 10 rows; the value count says 4 values, all null. (A writer writes the value count for every column;
        // here it is smaller only to show which count decides.)
        var file = new DataFile
        {
            FilePath = "s3://bucket/t/data/a.parquet", RecordCount = 10, FileSizeInBytes = 100,
            ValueCounts = new Dictionary<int, long> { [1] = 4 },
            NullValueCounts = new Dictionary<int, long> { [1] = 4 },
        };

        var plan = await ScanTestTables.PlanAsync(_fs, schema, Path.Combine(_tempDir, "t"), [file], s => s.Filter(Ex.NotNull("id")));
        Assert.Empty(plan.Tasks);
    }

    [Fact]
    public async Task NanCounts_PruneIsNaN()
    {
        var schema = new Schema(0, [new NestedField(1, "d", IcebergType.Double, false)]);
        DataFile F(string name, long nans) => new()
        {
            FilePath = "s3://bucket/t/data/" + name, RecordCount = 10, FileSizeInBytes = 100,
            ValueCounts = new Dictionary<int, long> { [1] = 10 },
            NullValueCounts = new Dictionary<int, long> { [1] = 0 },
            NanValueCounts = new Dictionary<int, long> { [1] = nans },
        };

        var plan = await ScanTestTables.PlanAsync(_fs, schema, Path.Combine(_tempDir, "t"), [F("a.parquet", 0), F("b.parquet", 3)],
            s => s.Filter(EngineeredWood.Expressions.Expressions.IsNaN(Ex.Ref("d"))));
        Assert.Equal(["s3://bucket/t/data/b.parquet"], plan.Tasks.Select(t => t.File.FilePath));
    }

    [Fact]
    public async Task NoFilter_ResidualIsTrue_AndMetricsCountTheManifests()
    {
        var md = TableMetadata.Create(Base, location: Path.Combine(_tempDir, "t"));
        md = await _ops.AppendFilesAsync(md, [File("a.parquet")]);
        md = await _ops.AppendFilesAsync(md, [File("b.parquet")]);

        var plan = await new TableScan(md, TestResolvers.For(_fs)).PlanFilesAsync();
        Assert.All(plan.Tasks, t => Assert.IsType<TruePredicate>(t.Residual));
        Assert.Equal(2, plan.Metrics.ResultDataFiles);
        Assert.Equal(200, plan.Metrics.TotalFileSizeInBytes);
        Assert.Equal(plan.Metrics.TotalDataManifests, plan.Metrics.ScannedDataManifests + plan.Metrics.SkippedDataManifests);
        Assert.Equal(0, plan.Metrics.TotalDeleteManifests);
    }

    [Fact]
    public async Task EmptyTable_PlansNothing()
    {
        var md = TableMetadata.Create(Base, location: Path.Combine(_tempDir, "t"));
        var plan = await new TableScan(md, TestResolvers.For(_fs)).Filter(Ex.Equal("id", 1L)).PlanFilesAsync();
        Assert.Null(plan.Snapshot);
        Assert.Empty(plan.Tasks);
        Assert.Equal(0, plan.Schema.SchemaId);
    }

    /// <summary>
    /// Delete files are pruned by the filter through their own metrics: a position delete by the deleted rows'
    /// values it stores, an equality delete by its key columns only. An equality delete that also stores another
    /// column of the deleted rows still deletes every row with its key, whatever that column holds, so a filter
    /// on the other column cannot rule it out (Iceberg Java's InclusiveMetricsEvaluator does, unsoundly).
    /// </summary>
    [Fact]
    public async Task DeleteFiles_PruneByTheirOwnMetrics_AnEqualityDeleteByItsKeysOnly()
    {
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false), new NestedField(2, "s", IcebergType.String, false)]);
        DataFile Metrics(string name, FileContent content, long idLow, long idHigh, string sLow, string sHigh, int[]? keys = null) =>
            ScanTestTables.WithRawBounds(new DataFile
            {
                Content = content, FilePath = "s3://bucket/t/data/" + name, RecordCount = 10, FileSizeInBytes = 100,
                EqualityIds = keys,
                ValueCounts = new Dictionary<int, long> { [1] = 10, [2] = 10 },
                NullValueCounts = new Dictionary<int, long> { [1] = 0, [2] = 0 },
                ColumnLowerBounds = new Dictionary<int, LiteralValue> { [1] = LiteralValue.Of(idLow), [2] = LiteralValue.Of(sLow) },
                ColumnUpperBounds = new Dictionary<int, LiteralValue> { [1] = LiteralValue.Of(idHigh), [2] = LiteralValue.Of(sHigh) },
            }, schema);

        var md = TableMetadata.Create(schema, location: Path.Combine(_tempDir, "t"));
        md = await _ops.AppendFilesAsync(md, [Metrics("a.parquet", FileContent.Data, 0, 9, "a", "c")]);
        md = await _ops.AppendDeleteFilesAsync(md, [
            // Keyed on id, which overlaps the data; s ("x" to "z") is a stored column of the deleted rows.
            Metrics("eq-id.parquet", FileContent.EqualityDeletes, 0, 9, "x", "z", keys: [1]),
            // Keyed on s, whose deleted values cannot be "b".
            Metrics("eq-s.parquet", FileContent.EqualityDeletes, 0, 9, "x", "z", keys: [2]),
            // The deleted rows' values, none of which is "b".
            Metrics("pos.parquet", FileContent.PositionDeletes, 0, 9, "x", "z"),
        ]);

        var plan = await new TableScan(md, TestResolvers.For(_fs)).Filter(SparkSqlParser.ParsePredicate("s = 'b'")).PlanFilesAsync();

        var task = Assert.Single(plan.Tasks);
        Assert.Equal(["s3://bucket/t/data/eq-id.parquet"], task.Deletes.Select(d => d.File.FilePath));
        Assert.Equal(2, plan.Metrics.SkippedDeleteFiles);
        Assert.Equal(1, plan.Metrics.IndexedDeleteFiles);
        Assert.Equal(1, plan.Metrics.EqualityDeleteFiles);
        Assert.Equal(0, plan.Metrics.PositionalDeleteFiles);
    }
}
