// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;
using Apache.Arrow.Operations.VariantJson;
using Apache.Arrow.Scalars.Variant;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Expressions;
using EngineeredWood.Parquet;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;
using IceExpressions = global::EngineeredWood.Iceberg.Expressions;
using IceValues = global::EngineeredWood.Iceberg.Values;

/// <summary>#1269: a <c>variant</c> column of an IcebergCompatV3 table is an Iceberg <c>variant</c>, shredded or not, with
/// the per-path bounds Delta's statistics hold.</summary>
public sealed partial class IcebergConversionTests
{
    private static readonly Apache.Arrow.Schema Documents = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field("v", VariantType.Default, true))
        .Build();

    /// <summary>One row per JSON text, ids counting from <paramref name="from"/>; a null text is a null variant.</summary>
    private static RecordBatch Docs(long from, params string?[] json)
    {
        var ids = new Int64Array.Builder();
        for (int i = 0; i < json.Length; i++)
            ids.Append(from + i);
        return new RecordBatch(Documents, [ids.Build(), Variants(json)], json.Length);
    }

    private static VariantArray Variants(params string?[] json)
    {
        var variants = new VariantArray.Builder();
        foreach (string? text in json)
        {
            if (text is null)
            {
                variants.AppendNull();
                continue;
            }
            var (metadata, value) = VariantJsonReader.Parse(text);
            variants.Append(new VariantReader(metadata, value).ToVariantValue());
        }
        return variants.Build(allocator: null);
    }

    private async Task<(DeltaTable Table, List<PostCommitMaintenanceFailure> Failures)> CreateDocumentsAsync(
        bool shredded, Apache.Arrow.Schema? schema = null)
    {
        var configuration = UniForm(Delta.IcebergCompat.EnableV3Key);
        if (shredded)
            configuration["delta.enableVariantShredding"] = "true";
        var failures = new List<PostCommitMaintenanceFailure>();
        var options = Options(failures, Converter());
        if (shredded)
            options = options with { ParquetWriteOptions = ParquetWriteOptions.Default with { ShredVariants = ShredOptions.Default } };
        var table = await DeltaTable.CreateAsync(_fs, schema ?? Documents, options, configuration: configuration,
            enableDeletionVectors: true);
        return (table, failures);
    }

    private static Predicate VariantGet(string path, string type, ComparisonOperator op, LiteralValue value) =>
        new ComparisonPredicate(Expressions.VariantGet("v", path, type), op, new LiteralExpression(value));

    private async Task<int> PlannedAsync(Predicate filter)
    {
        var metadata = (await IcebergAsync()).Metadata;
        return (await new IceExpressions.TableScan(metadata, _resolver).Filter(filter).PlanFilesAsync()).Tasks.Count;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AVariantColumn_ReadsAsTheDeltaTable_AfterEveryCommit(bool shredded)
    {
        var (table, failures) = await CreateDocumentsAsync(shredded);
        await using (table)
        {
            await table.WriteAsync([Docs(1, """{"n":1,"s":"a","o":{"x":1.5}}""", null, "null", """{"n":2,"s":"b","o":{"x":2.5}}""")]);
            await AssertConvertedV3Async(table, failures);
            await table.WriteAsync([Docs(10, """{"n":1000,"s":"y","o":{"x":-1.5}}""", """{"n":2000,"s":"z","o":{"x":0.5}}""")]);
            await AssertConvertedV3Async(table, failures);
            await table.DeleteAsync(b => Equals(b, "id", 2));
            await AssertConvertedV3Async(table, failures);
            await table.CompactAsync();
            await AssertConvertedV3Async(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            var field = metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId).Fields.Single(f => f.Name == "v");
            Assert.Equal(Ice.IcebergType.Variant, field.Type);
        }
    }

    [Fact]
    public async Task AShreddedVariantsDeltaBounds_AreItsIcebergBounds_AndPrune()
    {
        var (table, failures) = await CreateDocumentsAsync(shredded: true);
        await using (table)
        {
            await table.WriteAsync([Docs(1, """{"n":1,"s":"a","o":{"x":1.5}}""", null, """{"n":20,"s":"b","o":{"x":2.5}}""")]);
            await table.WriteAsync([Docs(10, """{"n":1000,"s":"y","o":{"x":7.5}}""", """{"n":2000,"s":"z","o":{"x":9.5}}""")]);
            await AssertConvertedV3Async(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            int id = metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId).Fields.Single(f => f.Name == "v").Id;
            var file = (await IcebergFilesAsync(metadata)).Single(f => f.RecordCount == 3);
            Assert.Equal(1, file.NullValueCounts![id]);
            Assert.True(IceValues.VariantBounds.TryGetBounds(file.LowerBounds![id], out var lower));
            Assert.True(IceValues.VariantBounds.TryGetBounds(file.UpperBounds![id], out var upper));
            Assert.Equal(["$['n']", "$['o']['x']", "$['s']"], lower.Keys.OrderBy(k => k, StringComparer.Ordinal));
            Assert.Equal((1L, 20L), (lower["$['n']"].Bound.AsInteger, upper["$['n']"].Bound.AsInteger));
            Assert.Equal(("a", "b"), (lower["$['s']"].Bound.AsString, upper["$['s']"].Bound.AsString));

            Assert.Equal(1, await PlannedAsync(VariantGet("$.n", "int", ComparisonOperator.GreaterThan, 50)));
            Assert.Equal(1, await PlannedAsync(VariantGet("$.s", "string", ComparisonOperator.LessThan, "c")));
            Assert.Equal(0, await PlannedAsync(VariantGet("$.n", "int", ComparisonOperator.GreaterThan, 2000)));
            Assert.Equal(2, await PlannedAsync(VariantGet("$.n", "int", ComparisonOperator.GreaterThan, 0)));
            Assert.Equal(2, await PlannedAsync(VariantGet("$.missing", "int", ComparisonOperator.GreaterThan, 0)));
        }
    }

    [Fact]
    public async Task AnUnshreddedVariant_HasANullCountAndNoBounds()
    {
        var (table, failures) = await CreateDocumentsAsync(shredded: false);
        await using (table)
        {
            await table.WriteAsync([Docs(1, """{"n":1}""", null)]);
            await AssertConvertedV3Async(table, failures);
            var metadata = (await IcebergAsync()).Metadata;
            int id = metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId).Fields.Single(f => f.Name == "v").Id;
            var file = Assert.Single(await IcebergFilesAsync(metadata));
            Assert.Equal(1, file.NullValueCounts![id]);
            Assert.False(file.LowerBounds?.ContainsKey(id) ?? false);
        }
    }

    [Fact]
    public async Task ANestedVariant_ReadsAsTheDeltaTable()
    {
        var inner = new StructType([new Field("k", Int64Type.Default, true), new Field("w", VariantType.Default, true)]);
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("st", inner, true))
            .Field(new Field("l", new ListType(new Field("element", VariantType.Default, true)), true))
            .Build();
        var (table, failures) = await CreateDocumentsAsync(shredded: false, schema);
        await using (table)
        {
            var st = new StructArray(inner, 2,
                [new Int64Array.Builder().Append(7).AppendNull().Build(), Variants("""{"a":1}""", null)], ArrowBuffer.Empty, 0);
            var l = new ListArray((ListType)schema.GetFieldByName("l").DataType, 2,
                new ArrowBuffer.Builder<int>().Append(0).Append(2).Append(3).Build(), Variants("1", "[2]", "\"x\""), ArrowBuffer.Empty, 0);
            await table.WriteAsync([new RecordBatch(schema, [new Int64Array.Builder().Append(1).Append(2).Build(), st, l], 2)]);
            await AssertConvertedV3Async(table, failures);
        }
    }

    [Fact]
    public async Task AVariantColumnAddedLater_IsReplayed()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
        {
            await table.WriteAsync([Ids(1, 2)]);
            await table.AddColumnAsync(new Field("v", VariantType.Default, true));
            await table.WriteAsync([new RecordBatch(
                new Apache.Arrow.Schema([.. Events.FieldsList, new Field("v", VariantType.Default, true)], null),
                [.. Ids(3, 1).Arrays, Variants("""{"n":3}""")], 1)]);
            await AssertConvertedV3Async(table, failures);
            Assert.Equal(IcebergConversionMode.Incremental, results[results.Count - 1].Mode);
        }
    }

    [Fact]
    public async Task V3AndAVariantColumn_AmongMissedCommits_UpgradeAConvertedV2Table()
    {
        // The missed commits hold a schema version 2 cannot. They are not replayed: an Iceberg table below the target's
        // format version is converted in one snapshot, which upgrades it first (#1279 review).
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Ids(0, 10)]);
            await AssertConvertedAsync(table, failures);
            Assert.Equal(2, (await IcebergAsync()).Metadata.FormatVersion);

            converter.On = false;
            await EnableV3Async(table);
            await table.AddColumnAsync(new Field("v", VariantType.Default, true));
            Assert.Equal(2, failures.Count);
            failures.Clear();

            converter.On = true;
            await table.WriteAsync([new RecordBatch(
                new Apache.Arrow.Schema([.. Events.FieldsList, new Field("v", VariantType.Default, true)], null),
                [.. Ids(100, 1).Arrays, Variants("""{"n":3}""")], 1)]);
            await AssertConvertedV3Async(table, failures);
            Assert.Equal(IcebergFullConversionReason.RowTrackingEnabled, results[^1].FullConversionReason);
        }
    }

    [Fact]
    public async Task AVariantUnderIcebergCompatV1_IsReported_AsNeedingV3()
    {
        // IcebergCompatV1 lets a variant through, as delta-spark's does, but its Iceberg table is format version 2.
        var (table, failures) = await CreateAsync(
            configuration: UniForm(Delta.IcebergCompat.EnableV1Key), schema: Documents);
        await using (table)
        {
            var failure = Assert.Single(failures);
            var ex = Assert.IsType<NotSupportedException>(failure.Exception);
            Assert.Contains("'v'", ex.Message);
            Assert.Contains("IcebergCompatV3", ex.Message);
        }
    }
}
