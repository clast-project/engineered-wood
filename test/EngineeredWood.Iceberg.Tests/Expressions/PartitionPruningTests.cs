// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Expressions;

/// <summary>
/// Partition pruning and residuals (#954 item 8, PR 2): manifests pruned by their partition summaries, data files
/// by their partition tuples, and each task's residual simplified by its partition. The corpus checks the same
/// against Iceberg Java (<c>SparkPlannerCorpusTests</c>); these pin each rule on its own.
/// </summary>
public class PartitionPruningTests : IDisposable
{
    private readonly string _tempDir;
    private readonly LocalTableFileSystem _fs;
    private readonly TestTableOps _ops;

    private static readonly Schema TableSchema = new(0, [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(2, "p", IcebergType.Int, false),
        new NestedField(3, "f", IcebergType.Double, false),
        new NestedField(4, "dt", IcebergType.Date, false),
    ]);

    private static readonly PartitionSpec ByP = new(0, [new PartitionField(2, 1000, "p", new IdentityTransform())]);

    public PartitionPruningTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"iceberg-partition-pruning-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
        _fs = new LocalTableFileSystem(_tempDir);
        _ops = new TestTableOps(TestResolvers.For(_fs));
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private static DataFile File(string name, int? p) => new()
    {
        FilePath = ScanTestTables.DataDirectory + name,
        RecordCount = 10,
        FileSizeInBytes = 100,
        Partition = new PartitionData([new PartitionValue(1000, "p", IcebergType.Int, p)]),
    };

    /// <summary>A table partitioned by <c>p</c>, one commit (so one manifest) per group of files.</summary>
    private async Task<TableMetadata> TableAsync(params DataFile[][] commits)
    {
        var md = TableMetadata.Create(TableSchema, ByP, location: Path.Combine(_tempDir, "t"));
        foreach (var files in commits)
            md = await _ops.AppendFilesAsync(md, files);
        return md;
    }

    private Task<ScanPlan> PlanAsync(TableMetadata md, string filter) =>
        new TableScan(md, TestResolvers.For(_fs)).Filter(SparkSqlParser.ParsePredicate(filter)).PlanFilesAsync().AsTask();

    private static LiteralValue Date(int year, int month, int day) =>
        IcebergLiterals.DateLiteral((new DateTime(year, month, day) - new DateTime(1970, 1, 1)).Days);

    private static IEnumerable<string> Names(ScanPlan plan) =>
        plan.Tasks.Select(t => t.File.FilePath.Substring(ScanTestTables.DataDirectory.Length)).OrderBy(n => n, StringComparer.Ordinal);

    [Fact]
    public async Task ManifestsArePrunedByTheirPartitionSummaries()
    {
        var md = await TableAsync([File("a", 1)], [File("b", 5), File("c", 9)], [File("n", null)]);

        var plan = await PlanAsync(md, "p = 1");

        Assert.Equal(["a"], Names(plan));
        Assert.Equal(3, plan.Metrics.TotalDataManifests);
        Assert.Equal(1, plan.Metrics.ScannedDataManifests);
        Assert.Equal(2, plan.Metrics.SkippedDataManifests);
        Assert.Equal(0, plan.Metrics.SkippedDataFiles);
    }

    [Fact]
    public async Task AManifestOfNullsIsKeptOnlyForIsNull()
    {
        var md = await TableAsync([File("a", 1)], [File("n", null)]);

        var isNull = await PlanAsync(md, "p IS NULL");
        Assert.Equal(["n"], Names(isNull));
        Assert.Equal(1, isNull.Metrics.SkippedDataManifests);

        var notNull = await PlanAsync(md, "p IS NOT NULL");
        Assert.Equal(["a"], Names(notNull));
        Assert.Equal(1, notNull.Metrics.SkippedDataManifests);

        // Inside the bounds, so the summary cannot prune; the files' tuples do.
        Assert.Equal(["a"], Names(await PlanAsync(md, "p > 0")));
    }

    [Fact]
    public async Task FilesArePrunedByTheirPartitionTuples()
    {
        var md = await TableAsync([File("a", 1), File("b", 2), File("n", null)]);

        var plan = await PlanAsync(md, "p >= 2");

        Assert.Equal(["b"], Names(plan));
        Assert.Equal(1, plan.Metrics.ScannedDataManifests);
        Assert.Equal(2, plan.Metrics.SkippedDataFiles);
    }

    [Fact]
    public async Task ALeafThePartitionProvesBecomesTrue()
    {
        var md = await TableAsync([File("a", 1), File("b", 2)]);

        var plan = await PlanAsync(md, "p = 1 AND id > 5");

        var task = Assert.Single(plan.Tasks);
        // The residual is the caller's unbound leaf, by column path.
        var residual = Assert.IsType<ComparisonPredicate>(task.Residual);
        Assert.Equal("id", Assert.IsType<UnboundReference>(residual.Left).Name);
    }

    [Fact]
    public async Task ALeafNoRowOfThePartitionMatchesBecomesFalse()
    {
        var md = await TableAsync([File("a", 1), File("b", 7)]);

        var plan = await PlanAsync(md, "p > 5 OR id > 5");

        var byName = plan.Tasks.ToDictionary(t => t.File.FilePath.Substring(ScanTestTables.DataDirectory.Length));
        Assert.Equal(["a", "b"], byName.Keys.OrderBy(k => k, StringComparer.Ordinal));
        Assert.IsType<TruePredicate>(byName["b"].Residual);
        var a = Assert.IsType<ComparisonPredicate>(byName["a"].Residual);
        Assert.Equal("id", Assert.IsType<UnboundReference>(a.Left).Name);
    }

    [Fact]
    public async Task AFilterThePartitionProvesNothingAboutIsTheCallersFilter()
    {
        var md = await TableAsync([File("a", 1)]);
        var filter = SparkSqlParser.ParsePredicate("id > 5");

        var plan = await new TableScan(md, TestResolvers.For(_fs)).Filter(filter).PlanFilesAsync();

        Assert.Same(filter, Assert.Single(plan.Tasks).Residual);
    }

    /// <summary>
    /// NOTs are pushed to the leaves before a residual is simplified. <c>p = 1</c> is null for a null
    /// partition, so simplifying the leaf to false and then negating it would select the partition's rows.
    /// </summary>
    [Fact]
    public async Task ANegatedLeafIsSimplifiedAfterTheNotIsPushedDown()
    {
        var md = await TableAsync([File("a", 1), File("b", 2), File("n", null)]);

        var plan = await PlanAsync(md, "NOT (p = 1) OR id > 5");

        var byName = plan.Tasks.ToDictionary(t => t.File.FilePath.Substring(ScanTestTables.DataDirectory.Length));
        Assert.Equal(["a", "b", "n"], byName.Keys.OrderBy(k => k, StringComparer.Ordinal));
        Assert.IsType<TruePredicate>(byName["b"].Residual);
        foreach (var name in new[] { "a", "n" })
        {
            var residual = Assert.IsType<ComparisonPredicate>(byName[name].Residual);
            Assert.Equal("id", Assert.IsType<UnboundReference>(residual.Left).Name);
        }

        Assert.Equal(["b"], Names(await PlanAsync(md, "NOT (p = 1)")));
    }

    [Fact]
    public async Task AStringComparedWithADateIsReadAsADate()
    {
        var md = TableMetadata.Create(TableSchema, location: Path.Combine(_tempDir, "dates"));
        var file = new DataFile
        {
            FilePath = ScanTestTables.DataDirectory + "2000s", RecordCount = 10, FileSizeInBytes = 100,
            ColumnLowerBounds = new Dictionary<int, LiteralValue> { [4] = Date(2000, 1, 1) },
            ColumnUpperBounds = new Dictionary<int, LiteralValue> { [4] = Date(2009, 12, 31) },
            NullValueCounts = new Dictionary<int, long> { [4] = 0 },
        };
        md = await _ops.AppendFilesAsync(md, [ScanTestTables.WithRawBounds(file, TableSchema)]);

        Assert.Empty((await PlanAsync(md, "dt < '1990-01-01'")).Tasks);
        Assert.Single((await PlanAsync(md, "dt > '1990-01-01'")).Tasks);
        // Spark reads these as dates and Java refuses them, so they are not converted, and prune nothing.
        Assert.Single((await PlanAsync(md, "dt < '1990-1-1'")).Tasks);
        Assert.Single((await PlanAsync(md, "dt < '1990'")).Tasks);
    }

    [Fact]
    public async Task ADecimalComparedWithADoubleIsReadAsADoubleOnlyWhenExact()
    {
        var md = TableMetadata.Create(TableSchema, location: Path.Combine(_tempDir, "doubles"));
        var file = new DataFile
        {
            FilePath = ScanTestTables.DataDirectory + "small", RecordCount = 10, FileSizeInBytes = 100,
            ColumnLowerBounds = new Dictionary<int, LiteralValue> { [3] = LiteralValue.Of(0.0) },
            ColumnUpperBounds = new Dictionary<int, LiteralValue> { [3] = LiteralValue.Of(0.1) },
            NullValueCounts = new Dictionary<int, long> { [3] = 0 },
            NanValueCounts = new Dictionary<int, long> { [3] = 0 },
        };
        md = await _ops.AppendFilesAsync(md, [ScanTestTables.WithRawBounds(file, TableSchema)]);

        // Spark parses 1.0 as a decimal, and compares it with a double as a double.
        Assert.Empty((await PlanAsync(md, "f > 1.0")).Tasks);
        // 0.1 has no exact double, so the comparison is left to the row evaluator.
        Assert.Single((await PlanAsync(md, "f > 0.1")).Tasks);
    }
    /// <summary>
    /// Spark compares <c>d = 0</c> over a <c>decimal(38,38)</c> in <c>decimal(38,37)</c>, where <c>1e-38</c> rounds to
    /// 0, so the row matches. The partition must be kept and the leaf left in the residual.
    /// </summary>
    [Fact]
    public async Task ADecimalComparisonSparkRoundsDoesNotProjectOntoThePartition()
    {
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "d", new DecimalType(38, 38), false),
        ]);
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "d", new IdentityTransform())]);
        var md = TableMetadata.Create(schema, spec, location: Path.Combine(_tempDir, "wide"));
        md = await _ops.AppendFilesAsync(md, [new DataFile
        {
            FilePath = ScanTestTables.DataDirectory + "tiny", RecordCount = 1, FileSizeInBytes = 100,
            Partition = new PartitionData([new PartitionValue(1000, "d", new DecimalType(38, 38), new System.Numerics.BigInteger(1))]),
        }]);

        Assert.Single((await PlanAsync(md, "d = 0")).Tasks);
        var residual = Assert.Single((await PlanAsync(md, "d > 0 OR id = 1")).Tasks).Residual;
        Assert.IsType<OrPredicate>(residual);
    }

    [Fact]
    public async Task ADecimalComparisonThatDoesNotRoundStillProjects()
    {
        var schema = new Schema(0, [new NestedField(2, "d", new DecimalType(10, 2), false)]);
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "d", new IdentityTransform())]);
        var md = TableMetadata.Create(schema, spec, location: Path.Combine(_tempDir, "narrow"));
        md = await _ops.AppendFilesAsync(md, [new DataFile
        {
            FilePath = ScanTestTables.DataDirectory + "one-fifty", RecordCount = 1, FileSizeInBytes = 100,
            Partition = new PartitionData([new PartitionValue(1000, "d", new DecimalType(10, 2), new System.Numerics.BigInteger(150))]),
        }]);

        Assert.Empty((await PlanAsync(md, "d = 2.5")).Tasks);
        Assert.IsType<TruePredicate>(Assert.Single((await PlanAsync(md, "d = 1.5")).Tasks).Residual);
    }

    /// <summary>Spark's cast refuses these spellings, which java.time reads, so they are not converted.</summary>
    [Theory]
    [InlineData("2000-01-01t00:00:00")]
    [InlineData("2000-01-01T00:00")]
    [InlineData("2000-01-01T00:00:00.0000000")]
    [InlineData("2000-01-01T00:00:00\n")]
    public async Task ATimestampOnlyOneGrammarReadsIsNotConverted(string text)
    {
        var schema = new Schema(0, [new NestedField(2, "ts", IcebergType.Timestamp, false)]);
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "ts", new IdentityTransform())]);
        var md = TableMetadata.Create(schema, spec, location: Path.Combine(_tempDir, "ts"));
        md = await _ops.AppendFilesAsync(md, [new DataFile
        {
            FilePath = ScanTestTables.DataDirectory + "midnight", RecordCount = 1, FileSizeInBytes = 100,
            Partition = new PartitionData([new PartitionValue(1000, "ts", IcebergType.Timestamp, 946684800000000L)]),
        }]);
        var filter = new ComparisonPredicate(
            new UnboundReference("ts"), ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(text)));

        var task = Assert.Single((await new TableScan(md, TestResolvers.For(_fs)).Filter(filter).PlanFilesAsync()).Tasks);
        Assert.Same(filter, task.Residual);

        // The strict spelling is converted, and proves the leaf.
        Assert.IsType<TruePredicate>(Assert.Single((await PlanAsync(md, "ts = '2000-01-01T00:00:00'")).Tasks).Residual);
    }

    [Fact]
    public async Task ADecimalComparedWithAFloatPartitionProjectsAsAFloat()
    {
        var schema = new Schema(0, [new NestedField(2, "f", IcebergType.Float, false)]);
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "f", new IdentityTransform())]);
        var md = TableMetadata.Create(schema, spec, location: Path.Combine(_tempDir, "floats"));
        md = await _ops.AppendFilesAsync(md, [
            new DataFile
            {
                FilePath = ScanTestTables.DataDirectory + "half", RecordCount = 1, FileSizeInBytes = 100,
                Partition = new PartitionData([new PartitionValue(1000, "f", IcebergType.Float, 0.5f)]),
            },
            new DataFile
            {
                FilePath = ScanTestTables.DataDirectory + "two", RecordCount = 1, FileSizeInBytes = 100,
                Partition = new PartitionData([new PartitionValue(1000, "f", IcebergType.Float, 2f)]),
            },
        ]);

        var plan = await PlanAsync(md, "f > 1.0");
        Assert.Equal(["two"], Names(plan));
        Assert.IsType<TruePredicate>(Assert.Single(plan.Tasks).Residual);
    }
    /// <summary>
    /// A UUID partition value is exact, so a range on it is decided in the row evaluator's order, unsigned
    /// big-endian bytes (#978). The values are those that separate it from Java's signed halves and from .NET's
    /// mixed-endian byte layout.
    /// </summary>
    [Fact]
    public async Task AUuidPartitionIsPrunedByARangeInUnsignedByteOrder()
    {
        var schema = new Schema(0, [new NestedField(2, "u", IcebergType.Uuid, false)]);
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "u", new IdentityTransform())]);
        var md = TableMetadata.Create(schema, spec, location: Path.Combine(_tempDir, "uuids"));
        (string Name, string Uuid)[] files =
        [
            ("lowByte8", "00000000-0000-0000-8000-000000000000"),
            ("byte7", "00000000-0000-0001-0000-000000000000"),
            ("highBit", "80000000-0000-0000-0000-000000000000"),
            ("allOnes", "ffffffff-ffff-ffff-ffff-ffffffffffff"),
        ];
        md = await _ops.AppendFilesAsync(md, files.Select(f => new DataFile
        {
            FilePath = ScanTestTables.DataDirectory + f.Name, RecordCount = 1, FileSizeInBytes = 100,
            Partition = new PartitionData([new PartitionValue(1000, "u", IcebergType.Uuid, Guid.Parse(f.Uuid))]),
        }).ToList());

        // Java's signed order puts highBit and allOnes (negative first halves) below everything else. A string
        // literal stays text (Spark compares a UUID as its text), so the filters use Guid literals.
        Predicate Range(ComparisonOperator op, string uuid) => new ComparisonPredicate(
            new UnboundReference("u"), op, new LiteralExpression(LiteralValue.Of(Guid.Parse(uuid))));
        Task<ScanPlan> Plan(Predicate filter) =>
            new TableScan(md, TestResolvers.For(_fs)).Filter(filter).PlanFilesAsync().AsTask();

        var above = await Plan(Range(ComparisonOperator.GreaterThan, "00000000-0000-0000-8000-000000000000"));
        Assert.Equal(["allOnes", "byte7", "highBit"], Names(above));
        Assert.All(above.Tasks, t => Assert.IsType<TruePredicate>(t.Residual));

        Assert.Equal(["byte7", "lowByte8"],
            Names(await Plan(Range(ComparisonOperator.LessThan, "80000000-0000-0000-0000-000000000000"))));
        Assert.Equal(["allOnes", "highBit"],
            Names(await Plan(Range(ComparisonOperator.GreaterThanOrEqual, "80000000-0000-0000-0000-000000000000"))));
    }

    /// <summary>Java's <c>uniqueValue</c>: a manifest every row of which holds the excluded value is skipped.</summary>
    [Fact]
    public async Task AManifestOfOneValueIsPrunedByNotEqualAndNotIn()
    {
        var md = await TableAsync([File("a", 1)], [File("b", 2), File("c", 2)], [File("d", 3), File("n", null)]);

        var notEqual = await PlanAsync(md, "p != 2");
        Assert.Equal(["a", "d"], Names(notEqual));
        Assert.Equal(1, notEqual.Metrics.SkippedDataManifests);

        var notIn = await PlanAsync(md, "p NOT IN (1, 2)");
        Assert.Equal(["d"], Names(notIn));
        Assert.Equal(2, notIn.Metrics.SkippedDataManifests);

        // A manifest holding a null is not one value (as in Java), though its file tuples still prune.
        var withNull = await PlanAsync(md, "p != 3");
        Assert.Equal(["a", "b", "c"], Names(withNull));
        Assert.Equal(0, withNull.Metrics.SkippedDataManifests);
    }

    private static bool SummaryMayMatch(string filter, PartitionFieldSummary summary)
    {
        var schema = new EngineeredWood.Iceberg.Planning.ScanSchema(TableSchema);
        var unbound = SparkSqlParser.ParsePredicate(filter);
        var partitions = new EngineeredWood.Iceberg.Planning.PartitionFilter(
            TableSchema, unbound, schema.Bind(unbound), schema.Bind, id => id == ByP.SpecId ? ByP : null);
        return partitions.MayMatch(new ManifestListEntry
        {
            ManifestPath = "m.avro", ManifestLength = 1, AddedSnapshotId = 1, PartitionSpecId = ByP.SpecId,
            Partitions = [summary],
        });
    }

    private static byte[] Int(int value) => EngineeredWood.Iceberg.Values.SingleValueBinary.Encode(IcebergType.Int, LiteralValue.Of(value));

    /// <summary>Only a summary with neither bound means "all null"; one bound, or an unusable one, proves nothing.</summary>
    [Fact]
    public void ASummaryWithOneBoundIsUnknown()
    {
        Assert.True(SummaryMayMatch("p = 5", new PartitionFieldSummary(false, null, null, Int(9))));
        Assert.True(SummaryMayMatch("p = 5", new PartitionFieldSummary(false, null, Int(1), null)));
        Assert.True(SummaryMayMatch("p IS NOT NULL", new PartitionFieldSummary(true, null, null, Int(9))));
        Assert.True(SummaryMayMatch("p = 5", new PartitionFieldSummary(false, null, [1, 2, 3], Int(9))));

        Assert.False(SummaryMayMatch("p = 5", new PartitionFieldSummary(true, null, null, null)));
        Assert.False(SummaryMayMatch("p = 5", new PartitionFieldSummary(false, null, Int(6), Int(9))));
    }

    [Fact]
    public void AUniqueValueNeedsNoNullsAndEqualBounds()
    {
        Assert.False(SummaryMayMatch("p != 4", new PartitionFieldSummary(false, null, Int(4), Int(4))));
        Assert.True(SummaryMayMatch("p != 4", new PartitionFieldSummary(true, null, Int(4), Int(4))));
        Assert.True(SummaryMayMatch("p != 4", new PartitionFieldSummary(false, null, Int(4), Int(5))));
        Assert.True(SummaryMayMatch("p != 5", new PartitionFieldSummary(false, null, Int(4), Int(4))));
        Assert.False(SummaryMayMatch("p NOT IN (3, 4)", new PartitionFieldSummary(false, null, Int(4), Int(4))));
        Assert.True(SummaryMayMatch("p NOT IN (3, 5)", new PartitionFieldSummary(false, null, Int(4), Int(4))));
    }
}
