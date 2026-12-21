// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.Iceberg.Values;
using Ex = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// Planning prunes by a Spark-written variant column's path-keyed bounds (#1240). <c>variant_shred</c> has one data
/// file of 22 rows: <c>n</c> is an int8 1..20, <c>price</c> a decimal(4, 2) 1.25..25.00, <c>event</c> a string in every
/// row but one, where it is an int (so it has no bound), and <c>tags</c> an array; row 21 has no <c>n</c> and row 22 a
/// null variant.
/// </summary>
public class VariantBoundsCorpusTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.Spark;

    private static Expression Get(string path, string type, bool tryForm = false) =>
        Ex.Apply(tryForm ? "try_variant_get" : "variant_get", Ex.Ref("v"), Ex.Lit(path), Ex.Lit(type));

    private static Predicate Compare(Expression left, ComparisonOperator op, LiteralValue value) =>
        new ComparisonPredicate(left, op, new LiteralExpression(value));

    private static async Task<int> PlannedAsync(Predicate filter, string table = "variant_shred")
    {
        var md = Corpus.Metadata(table);
        return (await new TableScan(md, Corpus.Resolver).Filter(filter).PlanFilesAsync()).Tasks.Count;
    }

    public static TheoryData<string, string, ComparisonOperator, object, int> Filters => new()
    {
        // The int8 path, read at several integer widths.
        { "$.n", "int", ComparisonOperator.GreaterThan, 20, 0 },
        { "$.n", "int", ComparisonOperator.GreaterThan, 19, 1 },
        { "$.n", "bigint", ComparisonOperator.LessThan, 1L, 0 },
        { "$.n", "tinyint", ComparisonOperator.Equal, 5, 1 },
        { "$.n", "int", ComparisonOperator.Equal, 21, 0 },
        // The decimal path, at its own scale; a bigger precision pads exactly.
        { "$.price", "decimal(4,2)", ComparisonOperator.GreaterThan, 25.00m, 0 },
        { "$.price", "decimal(10,2)", ComparisonOperator.LessThan, 1.25m, 0 },
        { "$.price", "decimal(10,2)", ComparisonOperator.Equal, 25.00m, 1 },
        // A decimal does not convert exactly to an int or a double, so it bounds neither.
        { "$.price", "int", ComparisonOperator.GreaterThan, 100, 1 },
        { "$.price", "double", ComparisonOperator.GreaterThan, 100.0, 1 },
        // An int8 is no string, and a mixed-type path has no bound.
        { "$.n", "string", ComparisonOperator.Equal, "zzz", 1 },
        { "$.event", "string", ComparisonOperator.GreaterThan, "zzz", 1 },
        // Through an array, and a path nothing bounds.
        { "$.tags[0]", "string", ComparisonOperator.GreaterThan, "zzz", 1 },
        { "$.missing", "int", ComparisonOperator.GreaterThan, 1_000, 1 },
    };

    [Theory]
    [MemberData(nameof(Filters))]
    public async Task PlanningPrunesByVariantPathBounds(string path, string type, ComparisonOperator op, object value, int expected)
    {
        var literal = value switch
        {
            int i => LiteralValue.Of(i),
            long l => LiteralValue.Of(l),
            decimal d => LiteralValue.Of(d),
            double d => LiteralValue.Of(d),
            string s => LiteralValue.Of(s),
            _ => throw new ArgumentException(value.GetType().Name),
        };
        Assert.Equal(expected, await PlannedAsync(Compare(Get(path, type), op, literal)));
        Assert.Equal(expected, await PlannedAsync(Compare(Get(path, type, tryForm: true), op, literal)));
    }

    [Fact]
    public async Task CastOfAVariantGetPrunesToo()
    {
        var cast = Ex.Apply("cast", Get("$.n", "variant"), Ex.Lit("int"));
        Assert.Equal(0, await PlannedAsync(Compare(cast, ComparisonOperator.GreaterThan, LiteralValue.Of(20))));
        Assert.Equal(1, await PlannedAsync(Compare(cast, ComparisonOperator.GreaterThan, LiteralValue.Of(10))));
    }

    [Fact]
    public async Task UnshreddedVariantHasNoBoundsAndPrunesNothing()
    {
        Assert.Equal(1, await PlannedAsync(Compare(Get("$.a", "int"), ComparisonOperator.GreaterThan, LiteralValue.Of(int.MaxValue)), "variant"));
    }

    [Fact]
    public async Task BoundsNeverProveEveryRowTrue()
    {
        // Row 21 has no n and row 22 is null: their results are NULL, so n >= 1 does not hold for every row, though
        // every bound says so.
        var md = Corpus.Metadata("variant_shred");
        var schema = new ScanSchema(md.Schemas.Single(s => s.SchemaId == md.CurrentSchemaId));
        var file = await SingleDataFileAsync(md);
        var filter = schema.Bind(Compare(Get("$.n", "int"), ComparisonOperator.GreaterThanOrEqual, LiteralValue.Of(1)));
        Assert.NotEqual(FilterResult.AlwaysFalse, StatisticsEvaluator.Evaluate(filter, file, schema.Accessor));
        Assert.False(StatisticsEvaluator.ProvesEveryRowTrue(filter, file, schema.Accessor));
    }

    [Fact]
    public async Task PathAccessorReadsTheBoundsAsTheTargetType()
    {
        var md = Corpus.Metadata("variant_shred");
        var schema = new ScanSchema(md.Schemas.Single(s => s.SchemaId == md.CurrentSchemaId));
        var file = await SingleDataFileAsync(md);
        var bound = (FunctionCall)((ComparisonPredicate)schema.Bind(
            Compare(Get("$.price", "decimal(10,2)"), ComparisonOperator.Equal, LiteralValue.Of(1m)))).Left;
        Assert.True(VariantGetCall.TryMatch(bound, out var call));
        var accessor = schema.Accessor.ForVariantGet(call)!;
        Assert.NotNull(accessor);
        IReadOnlyList<string> column = call.Column.NameParts;
        Assert.Equal(0, LiteralValue.Of(1.25m).CompareTo(accessor.GetMinValue(file, column)!.Value));
        Assert.Equal(0, LiteralValue.Of(25.00m).CompareTo(accessor.GetMaxValue(file, column)!.Value));
        Assert.Equal(22, accessor.GetValueCount(file, column));
        Assert.Null(accessor.GetNullCount(file, column)); // one null variant, and an unknown number of missing paths
        Assert.True(accessor.IsMinExact(file, column));

        Assert.Null(schema.Accessor.ForVariantGet(call with { TargetType = "binary" }));
        Assert.Null(schema.Accessor.ForVariantGet(call with { TargetType = VariantGetCall.VariantTypeName }));
        Assert.False(schema.Accessor.ForVariantGet(call with { TargetType = "string" })!.IsMaxExact(file, column));
    }

    [Fact]
    public void AFloatingPointPathKeepsTheFilesANaNRowWouldMatch()
    {
        // A NaN sorts above every number, and a Java bound can leave one out with no NaN count to tell: d > 3 may match.
        var schema = new ScanSchema(new Schema(0, [new NestedField(1, "v", IcebergType.Variant, false)]));
        var lower = new Dictionary<string, byte[]> { ["$['d']"] = VariantBounds.EncodeDouble(1.5), ["$['i']"] = VariantBounds.EncodeInteger(VariantBounds.Int32, 1) };
        var upper = new Dictionary<string, byte[]> { ["$['d']"] = VariantBounds.EncodeDouble(2.5), ["$['i']"] = VariantBounds.EncodeInteger(VariantBounds.Int32, 2) };
        var (lo, hi) = VariantBounds.Encode(lower, upper)!.Value;
        var file = new DataFile
        {
            FilePath = "f.parquet",
            RecordCount = 10,
            FileSizeInBytes = 100,
            LowerBounds = new Dictionary<int, byte[]> { [1] = lo },
            UpperBounds = new Dictionary<int, byte[]> { [1] = hi },
        };

        FilterResult Evaluate(string path, string type, ComparisonOperator op, LiteralValue value) =>
            StatisticsEvaluator.Evaluate(schema.Bind(Compare(Get(path, type), op, value)), file, schema.Accessor);

        Assert.Equal(FilterResult.AlwaysFalse, Evaluate("$.d", "double", ComparisonOperator.LessThan, LiteralValue.Of(1.0)));
        Assert.NotEqual(FilterResult.AlwaysFalse, Evaluate("$.d", "double", ComparisonOperator.GreaterThan, LiteralValue.Of(3.0)));
        Assert.Equal(FilterResult.AlwaysFalse, Evaluate("$.i", "int", ComparisonOperator.GreaterThan, LiteralValue.Of(3)));
    }

    [Fact]
    public void AnEqualityDeleteIsNotPrunedByTheVariantBoundsOfANonKeyColumn()
    {
        // An equality delete keyed on id deletes every row with one of its ids, whatever v holds in the data file; v's
        // stored bounds describe only the delete's own copy (#1253 review). Its key column still prunes it.
        var schema = new ScanSchema(new Schema(0,
            [new NestedField(1, "id", IcebergType.Long, true), new NestedField(2, "v", IcebergType.Variant, false)]));
        var bounds = new Dictionary<string, byte[]> { ["$['n']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 20) };
        var (lo, hi) = VariantBounds.Encode(bounds, bounds)!.Value;
        var delete = new DataFile
        {
            Content = FileContent.EqualityDeletes,
            FilePath = "d.parquet",
            RecordCount = 1,
            FileSizeInBytes = 100,
            EqualityIds = [1],
            LowerBounds = new Dictionary<int, byte[]> { [1] = BitConverter.GetBytes(7L), [2] = lo },
            UpperBounds = new Dictionary<int, byte[]> { [1] = BitConverter.GetBytes(7L), [2] = hi },
            ColumnLowerBounds = new Dictionary<int, LiteralValue> { [1] = LiteralValue.Of(7L) },
            ColumnUpperBounds = new Dictionary<int, LiteralValue> { [1] = LiteralValue.Of(7L) },
        };

        FilterResult Evaluate(Predicate p) =>
            StatisticsEvaluator.Evaluate(schema.Bind(p), TableScan.DeleteMetrics(delete), schema.Accessor);

        Assert.NotEqual(FilterResult.AlwaysFalse, Evaluate(Compare(Get("$.n", "int"), ComparisonOperator.GreaterThan, LiteralValue.Of(20))));
        Assert.Equal(FilterResult.AlwaysFalse, Evaluate(Ex.GreaterThan("id", 7L)));
        // A data file, or a position delete, keeps all of its bounds.
        Assert.Equal(FilterResult.AlwaysFalse, StatisticsEvaluator.Evaluate(
            schema.Bind(Compare(Get("$.n", "int"), ComparisonOperator.GreaterThan, LiteralValue.Of(20))),
            delete with { Content = FileContent.Data, EqualityIds = null }, schema.Accessor));
    }

    private static async Task<DataFile> SingleDataFileAsync(TableMetadata md)
    {
        var current = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        var files = new List<DataFile>();
        foreach (var mle in await ManifestIO.ReadSnapshotManifestListAsync(Corpus.FileSystem, md, current, default))
        {
            if (mle.Content != ManifestContent.Data)
                continue;
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(Corpus.FileSystem, md, current, mle, default))
            {
                if (entry.Status != ManifestEntryStatus.Deleted)
                    files.Add(entry.DataFile);
            }
        }

        return Assert.Single(files);
    }
}
