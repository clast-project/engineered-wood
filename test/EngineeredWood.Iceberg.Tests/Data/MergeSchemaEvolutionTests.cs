// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using static EngineeredWood.Iceberg.Tests.Data.EvolutionRows;
using A = Apache.Arrow.Types;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <see cref="MergeOptions.MergeSchema"/> on <see cref="IcebergTable.MergeAsync"/> (#1121). The schemas (ids included) and
/// rows expected are what Spark 4.1.2 with Iceberg 1.12 gave for the same MERGE, unless a test says it differs; the live
/// comparison is <c>IcebergSparkInteropTests.MergeSchema</c>.
/// </summary>
public sealed class MergeSchemaEvolutionTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-mergeschema-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public MergeSchemaEvolutionTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    private static readonly A.IArrowType Long = A.Int64Type.Default, Int = A.Int32Type.Default, Str = A.StringType.Default;

    private static readonly NestedField[] IdV = [new(1, "id", IcebergType.Long, false), new(2, "v", IcebergType.String, false)];

    // (1, 's1', 10, 'x'), (3, 's3', 30, 'y'): the table has neither w nor z.
    private static RecordBatch SourceWZ() => Batch(
        [("id", Long), ("v", Str), ("w", Int), ("z", Str)], [1L, "s1", 10, "x"], [3L, "s3", 30, "y"]);

    // ── Which columns evolve the schema ──

    [Theory]
    [InlineData(1, RowDeleteMode.CopyOnWrite)]
    [InlineData(2, RowDeleteMode.CopyOnWrite)]
    [InlineData(2, RowDeleteMode.DeletionVector)]
    [InlineData(3, RowDeleteMode.CopyOnWrite)]
    [InlineData(3, RowDeleteMode.DeletionVector)]
    public async Task StarAddsTheSourcesColumns_InOneCommit(int version, RowDeleteMode mode)
    {
        var table = await CreateAsync(IdV, [[1L, "a"], [2L, "b"]], version);
        var before = await MetadataAsync();
        var result = await table.MergeAsync([SourceWZ()], new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.Update], WhenNotMatched = [MergeAction.Insert],
            MergeSchema = true, DeleteMode = mode,
        });
        var after = await MetadataAsync();
        Assert.Equal("1:id long, 2:v string, 3:w int, 4:z string", Show(after));
        Assert.Equal(4, after.LastColumnId);
        Assert.Equal(["1|s1|10|x", "2|b|null|null", "3|s3|30|y"], await RowsAsync(after));
        // One commit: Spark makes two, the schema first.
        Assert.Equal(before.Snapshots.Count + 1, after.Snapshots.Count);
        Assert.Equal(before.MetadataLog.Count + 1, after.MetadataLog.Count);
        Assert.Equal(after.CurrentSchemaId, after.Snapshots.Single(s => s.SnapshotId == result.SnapshotId).SchemaId);
        Assert.NotEqual(before.CurrentSchemaId, after.CurrentSchemaId);
    }

    public static TheoryData<string, string, string[]> Clauses() => new()
    {
        { "update *", "3:w int, 4:z string", ["1|s1|10|x", "2|b|null|null"] },
        { "insert *", "3:w int, 4:z string", ["1|a|null|null", "2|b|null|null", "3|s3|30|y"] },
        { "w = source.w", "3:w int", ["1|a|10", "2|b|null"] },
        { "w = w", "3:w int", ["1|a|10", "2|b|null"] },
        { "update (w)", "3:w int", ["1|a|10", "2|b|null"] },
        { "insert (id, w)", "3:w int", ["1|a|null", "2|b|null", "3|null|30"] },
        { "values (id, w)", "3:w int", ["1|a|null", "2|b|null", "3|null|30"] },
        { "v = source.v", "", ["1|s1", "2|b"] },
        { "v = source.v when source.w > 5", "", ["1|s1", "2|b"] },
        { "delete", "", ["2|b"] },
        // The bare name still names the source's column once the table has one.
        { "update * when w > 5", "3:w int, 4:z string", ["1|s1|10|x", "2|b|null|null"] },
        { "update * when target.w is null", "3:w int, 4:z string", ["1|s1|10|x", "2|b|null|null"] },
        { "w = source.w, v = concat(z, '!')", "3:w int", ["1|x!|10", "2|b|null"] },
        // No row reaches the clause: the schema evolves all the same.
        { "update * when source.id > 100", "3:w int, 4:z string", ["1|a|null|null", "2|b|null|null"] },
        // A column added by one clause is there for another to assign.
        { "update *; by source w = 7", "3:w int, 4:z string", ["1|s1|10|x", "2|b|7|null"] },
    };

    [Theory]
    [MemberData(nameof(Clauses))]
    public async Task OnlyColumnsWrittenUnderTheirOwnNameEvolve(string clauses, string added, string[] rows)
    {
        var table = await CreateAsync(IdV, [[1L, "a"], [2L, "b"]]);
        Expression w = Side("source", "w");
        MergeOptions options = clauses switch
        {
            "update *" => Matched(MergeAction.Update),
            "insert *" => NotMatched(MergeAction.Insert),
            "w = source.w" => Matched(MergeAction.UpdateSet(("w", w))),
            "w = w" => Matched(MergeAction.UpdateSet(("w", X.Ref("w")))),
            "update (w)" => Matched(MergeAction.UpdateColumns("w")),
            "insert (id, w)" => NotMatched(MergeAction.InsertColumns("id", "w")),
            "values (id, w)" => NotMatched(MergeAction.InsertValues(("id", Side("source", "id")), ("w", w))),
            "v = source.v" => Matched(MergeAction.UpdateSet(("v", Side("source", "v")))),
            "v = source.v when source.w > 5" => Matched(MergeAction.UpdateSet(("v", Side("source", "v"))).When(X.GreaterThan(w, Lit(5)))),
            "delete" => Matched(MergeAction.Delete),
            "update * when w > 5" => Matched(MergeAction.Update.When(X.GreaterThan(X.Ref("w"), Lit(5)))),
            "update * when target.w is null" => Matched(MergeAction.Update.When(X.IsNull(Side("target", "w")))),
            "w = source.w, v = concat(z, '!')" => Matched(MergeAction.UpdateSet(
                ("w", w), ("v", new FunctionCall("concat", [X.Ref("z"), new LiteralExpression(LiteralValue.Of("!"))])))),
            "update * when source.id > 100" => Matched(MergeAction.Update.When(
                X.GreaterThan(Side("source", "id"), new LiteralExpression(LiteralValue.Of(100L))))),
            _ => new MergeOptions
            {
                Keys = ["id"], WhenMatched = [MergeAction.Update], MergeSchema = true,
                WhenNotMatchedBySource = [MergeAction.UpdateSet(("w", Lit(7)))],
            },
        };
        await table.MergeAsync([SourceWZ()], options);
        var after = await MetadataAsync();
        Assert.Equal("1:id long, 2:v string" + (added == "" ? "" : ", " + added), Show(after));
        Assert.Equal(rows, await RowsAsync(after));
        if (added == "")
            Assert.Single(after.Schemas);
    }

    [Fact]
    public async Task AnAssignmentThatIsNotTheSourcesOwnColumnDoesNotAddOne()
    {
        var table = await CreateAsync(IdV, [[1L, "a"]]);
        int before = (await MetadataAsync()).MetadataLog.Count;
        foreach (var value in new Expression[] { Lit(5), Side("source", "z"), new FunctionCall("+", [Side("source", "w"), Lit(1)]) })
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(() =>
                table.MergeAsync([SourceWZ()], Matched(MergeAction.UpdateSet(("w", value)))));
            Assert.Contains("updates 'w', which is not a top-level column of the table", e.Message);
        }
        Assert.Equal(before, (await MetadataAsync()).MetadataLog.Count);
    }

    [Fact]
    public async Task NewColumnsComeInTheSourcesOrder_WhateverTheClausesOrder()
    {
        var table = await CreateAsync(IdV, [[1L, "a"]]);
        var source = Batch([("z", Int), ("v", Str), ("y", Int), ("id", Long), ("x", Int)], [5, "s", 6, 1L, 7]);
        await table.MergeAsync([source], new MergeOptions
        {
            Keys = ["id"], MergeSchema = true,
            WhenMatched = [MergeAction.UpdateColumns("x", "z")],
            WhenNotMatched = [MergeAction.InsertColumns("id", "y")],
        });
        var after = await MetadataAsync();
        Assert.Equal("1:id long, 2:v string, 3:z int, 4:y int, 5:x int", Show(after));
        Assert.Equal(["1|a|5|null|7"], await RowsAsync(after));
    }

    [Fact]
    public async Task ASourceWithNoRowsStillEvolves_AndNoBatchesDoNot()
    {
        var table = await CreateAsync(IdV, [[1L, "a"]]);
        await table.MergeAsync([], Upsert);
        Assert.Single((await MetadataAsync()).Schemas);
        await table.MergeAsync([Batch([("id", Long), ("w", Int)])], Upsert);
        Assert.Equal("1:id long, 2:v string, 3:w int", Show(await MetadataAsync()));
    }

    [Fact]
    public async Task AFailedMergeLeavesTheSchemaAlone()
    {
        // Spark has committed the schema by then.
        var table = await CreateAsync(IdV, [[1L, "a"]]);
        int before = (await MetadataAsync()).MetadataLog.Count;
        await Assert.ThrowsAsync<MergeCardinalityException>(() => table.MergeAsync(
            [Batch([("id", Long), ("w", Int)], [1L, 1], [1L, 2])], Upsert));
        var after = await MetadataAsync();
        Assert.Equal(before, after.MetadataLog.Count);
        Assert.Equal("1:id long, 2:v string", Show(after));
    }

    // ── Columns the source lacks ──

    [Fact]
    public async Task StarKeepsOrDefaultsAColumnTheSourceLacks()
    {
        var table = await CreateAsync(
            [.. IdV, new NestedField(3, "d", IcebergType.Int, false, WriteDefault: System.Text.Json.JsonDocument.Parse("4").RootElement)],
            [[1L, "a", 9]]);
        await table.MergeAsync([Batch([("id", Long), ("w", Int)], [1L, 10], [3L, 30])], Upsert);
        Assert.Equal(["1|a|9|10", "3|null|4|30"], await RowsAsync(await MetadataAsync()));
    }

    [Fact]
    public async Task InsertStarNeedsEveryRequiredColumn_UpdateStarDoesNot()
    {
        var table = await CreateAsync([IdV[0], IdV[1] with { IsRequired = true }], [[1L, "a"]]);
        var source = Batch([("id", Long), ("w", Int)], [1L, 10]);
        var e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([source], Upsert));
        Assert.Contains("inserts no value for 'v'", e.Message);
        await table.MergeAsync([source], Matched(MergeAction.Update));
        Assert.Equal(["1|a|10"], await RowsAsync(await MetadataAsync()));
    }

    [Fact]
    public async Task WithoutEvolution_StarStillNeedsEveryColumn_AndIgnoresTheOthers()
    {
        var table = await CreateAsync(IdV, [[1L, "a"]]);
        var plain = new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Update], WhenNotMatched = [MergeAction.Insert] };
        await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Batch([("id", Long)], [1L])], plain));
        await table.MergeAsync([SourceWZ()], plain);
        Assert.Equal("1:id long, 2:v string", Show(await MetadataAsync()));
    }

    [Theory]
    [InlineData("false", false)]
    [InlineData("TRUE", true)]
    public async Task TheTablePropertyTurnsEvolutionOff(string value, bool evolves)
    {
        var table = await CreateAsync(IdV, [[1L, "a"]], properties: new() { ["write.spark.auto-schema-evolution.enabled"] = value });
        await table.MergeAsync([SourceWZ()], Upsert);
        Assert.Equal(evolves ? 4 : 2, MergeOperation.CurrentSchema(await MetadataAsync()).Fields.Count);
    }

    // ── Types ──

    public static TheoryData<IcebergType, A.IArrowType, object, object, string, string> Types() => new()
    {
        { IcebergType.Int, Long, 1, 5_000_000_000L, "long", "5000000000" },
        { IcebergType.Float, A.DoubleType.Default, 1.5f, 0.1, "double", "0.1" },
        { new DecimalType(5, 2), new A.Decimal128Type(10, 2), 1.5m, 12345678.12m, "decimal(10, 2)", "12345678.12" },
        // Not promotions: Spark refuses these MERGEs; EW stores the value as it would without evolution.
        { IcebergType.Long, Int, 1L, 7, "long", "7" },
        { IcebergType.Int, A.Int16Type.Default, 1, (short)7, "int", "7" },
        { IcebergType.Double, A.FloatType.Default, 1.0, 2.5f, "double", "2.5" },
        { new DecimalType(10, 2), new A.Decimal128Type(5, 2), 1.5m, 3.12m, "decimal(10, 2)", "3.12" },
        { IcebergType.String, Int, "a", 7, "string", "7" },
    };

    [Theory]
    [MemberData(nameof(Types))]
    public async Task AWrittenColumnIsWidenedWhereIcebergAllowsIt(
        IcebergType table, A.IArrowType source, object old, object value, string type, string stored)
    {
        var t = await CreateAsync([IdV[0], new NestedField(2, "v", table, false)], [[1L, old], [2L, old]]);
        await t.MergeAsync([Batch([("id", Long), ("v", source)], [1L, value], [3L, value])], Upsert);
        var after = await MetadataAsync();
        Assert.Equal($"1:id long, 2:v {type}", Show(after));
        Assert.Equal([$"1|{stored}", $"2|{Text(old)}", $"3|{stored}"], await RowsAsync(after));
    }

    [Fact]
    public async Task AValueStoredThroughAnExpressionDoesNotWiden()
    {
        var t = await CreateAsync([IdV[0], new NestedField(2, "v", IcebergType.Int, false)], [[1L, 1]]);
        var options = Matched(MergeAction.UpdateSet(("v", new FunctionCall("+", [Side("source", "v"), new LiteralExpression(LiteralValue.Of(1L))]))));
        await t.MergeAsync([Batch([("id", Long), ("v", Long)], [1L, 7L])], options);
        Assert.Equal("1:id long, 2:v int", Show(await MetadataAsync()));
        Assert.Equal(["1|8"], await RowsAsync(await MetadataAsync()));
        await Assert.ThrowsAsync<OverflowException>(() =>
            t.MergeAsync([Batch([("id", Long), ("v", Long)], [1L, 5_000_000_000L])], options));
    }

    [Theory]
    [InlineData(RowDeleteMode.CopyOnWrite)]
    [InlineData(RowDeleteMode.DeletionVector)]
    public async Task AKeyAPartitionColumnAndAnIdentifierFieldAreWidened(RowDeleteMode mode)
    {
        var table = await CreateAsync(
            [new NestedField(1, "id", IcebergType.Int, true), new NestedField(2, "p", IcebergType.Int, false)],
            [[1, 1], [2, 2]], identifiers: [1],
            spec: new PartitionSpec(0, [new PartitionField(2, 1000, "p", Transform.Identity), new PartitionField(1, 1001, "b", Transform.Bucket(4))]));
        var source = Batch([("id", Long), ("p", Long)], [1L, 5_000_000_000L], [6_000_000_000L, 2L]);
        var options = new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.Update], WhenNotMatched = [MergeAction.Insert], MergeSchema = true, DeleteMode = mode,
        };
        await table.MergeAsync([source], options);
        var after = await MetadataAsync();
        Assert.Equal("1:id! long, 2:p long", Show(after));
        Assert.Equal([1], MergeOperation.CurrentSchema(after).IdentifierFieldIds!);
        Assert.Equal(["1|5000000000", "2|2", "6000000000|2"], await RowsAsync(after));
        // And again over files of both types.
        await table.MergeAsync([Batch([("id", Long), ("p", Long)], [2L, 3L], [6_000_000_000L, 4L])], options);
        Assert.Equal(["1|5000000000", "2|3", "6000000000|4"], await RowsAsync(await MetadataAsync()));
    }

    [Fact]
    public async Task NewColumnTypes()
    {
        var table = await CreateAsync(IdV, [[1L, "a"]]);
        var nested = new A.StructType([new Field("x", Int, false), new Field("y",
            new A.ListType(new Field("item", new A.StructType([new Field("q", Long, true)]), true)), true)]);
        var map = new A.MapType(new Field("key", Str, false), new Field("value", new A.StructType([new Field("p", Int, true)]), true));
        await table.MergeAsync([Batch([("id", Long), ("s", A.Int16Type.Default), ("a", nested), ("m", map), ("w", Int)],
            [1L, (short)4, new object?[] { 1, new object?[] { new object?[] { 1L } } }, new object?[] { ("k", new object?[] { 2 }) }, 3])],
            Matched(MergeAction.Update));
        var after = await MetadataAsync();
        // Ids as Iceberg Java's assignFreshIds gives them.
        Assert.Equal("1:id long, 2:v string, 3:s int, 4:a struct<5:x! int, 6:y list<7: struct<8:q long>>>, " +
            "9:m map<10: string, 11: struct<12:p int>>, 13:w int", Show(after));
        Assert.Equal(["1|a|4|{1,[{1}]}|[k={2}]|3"], await RowsAsync(after));
    }

    [Fact]
    public async Task ANewColumnTheFormatOrIcebergCannotHoldIsRefused()
    {
        var table = await CreateAsync(IdV, [[1L, "a"]], version: 2);
        int before = (await MetadataAsync()).MetadataLog.Count;
        await Assert.ThrowsAsync<InvalidOperationException>(() => table.MergeAsync(
            [Batch([("id", Long), ("t", new A.TimestampType(A.TimeUnit.Nanosecond, (string?)null))])], Upsert));
        await Assert.ThrowsAsync<NotSupportedException>(() => table.MergeAsync([Batch([("id", Long), ("n", A.NullType.Default)])], Upsert));
        await Assert.ThrowsAsync<NotSupportedException>(() => table.MergeAsync(
            [Batch([("id", Long), ("d", new A.Decimal256Type(50, 2))])], Upsert));
        foreach (var name in new[] { "V", "_row_id", "_file", "_ROW_ID", "_File" })
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Batch([("id", Long), (name, Long)])], Upsert));
            Assert.Contains(name, e.Message);
        }
        Assert.Equal(before, (await MetadataAsync()).MetadataLog.Count);
    }

    [Theory]
    [InlineData(5, -1)]
    [InlineData(5, 6)]
    public async Task ADecimalIcebergCannotNameIsRefused_EvenWithNoRows(int precision, int scale)
    {
        // Its type would be written to the metadata, which could then not be read.
        var table = await CreateAsync(IdV, [[1L, "a"]]);
        var type = new A.Decimal128Type(precision, scale);
        foreach (var column in new A.IArrowType[] { type, List(type), Struct(("d", type)) })
            await Assert.ThrowsAsync<NotSupportedException>(() => table.MergeAsync([Batch([("id", Long), ("d", column)])], Upsert));
        Assert.Equal(["1|a"], await RowsAsync(await MetadataAsync()));
    }

    // ── Nested fields ──

    private static readonly StructType AB = new([new NestedField(3, "a", IcebergType.Int, false), new NestedField(4, "b", IcebergType.String, false)]);

    private static A.StructType Struct(params (string Name, A.IArrowType Type)[] fields) =>
        new(fields.Select(f => new Field(f.Name, f.Type, true)).ToList());

    private static A.ListType List(A.IArrowType element) => new(new Field("item", element, true));

    public static TheoryData<string, A.IArrowType, object?, string, string> StructSources() => new()
    {
        { "new field, not last", Struct(("a", Int), ("c", Int), ("b", Str)), new object?[] { 10, 5, "n" }, "struct<3:a int, 4:b string, 5:c int>", "{10,n,5}" },
        { "reordered", Struct(("b", Str), ("a", Int)), new object?[] { "n", 10 }, "struct<3:a int, 4:b string>", "{10,n}" },
        { "widened", Struct(("a", Long), ("b", Str)), new object?[] { 5_000_000_000L, "n" }, "struct<3:a long, 4:b string>", "{5000000000,n}" },
        { "null", Struct(("a", Long), ("b", Str), ("c", Int)), null, "struct<3:a long, 4:b string, 5:c int>", "null" },
    };

    [Theory]
    [MemberData(nameof(StructSources))]
    public async Task AStructsFieldsAreMatchedByName(string name, A.IArrowType source, object? value, string type, string stored)
    {
        _ = name;
        var table = await CreateAsync([IdV[0], new NestedField(2, "s", AB, false)], [[1L, new object?[] { 1, "x" }], [2L, new object?[] { 2, "y" }]]);
        await table.MergeAsync([Batch([("id", Long), ("s", source)], [1L, value], [3L, value])], Upsert);
        var after = await MetadataAsync();
        Assert.Equal($"1:id long, 2:s {type}", Show(after));
        string kept = type.Contains("5:c") ? "{2,y,null}" : "{2,y}";
        Assert.Equal([$"1|{stored}", $"2|{kept}", $"3|{stored}"], await RowsAsync(after));
    }

    [Fact]
    public async Task NewFieldsInsideListsMapsAndStructs_TakeIdsBeforeNewColumns()
    {
        var table = await CreateAsync(
            [
                IdV[0], new NestedField(2, "l", new ListType(4, new StructType([new NestedField(5, "a", IcebergType.Int, false)]), false), false),
                new NestedField(3, "m", new MapType(6, IcebergType.String, 7, new StructType([new NestedField(8, "a", IcebergType.Int, false)]), false), false),
            ],
            [[1L, new object?[] { new object?[] { 1 } }, new object?[] { ("k", new object?[] { 1 }) }], [2L, null, null]]);
        var source = Batch(
            [("w", Int), ("m", new A.MapType(new Field("key", Str, false), new Field("value", Struct(("c", Int), ("a", Int)), true))),
             ("l", List(Struct(("n", Struct(("q", Int))), ("a", Long)))), ("id", Long)],
            [7, new object?[] { ("j", new object?[] { 5, 4 }), ("k", (object?)null) }, new object?[] { new object?[] { new object?[] { 3 }, 2L }, null }, 1L],
            [8, null, new object?[0], 3L]);
        await table.MergeAsync([source], Upsert);
        var after = await MetadataAsync();
        Assert.Equal("1:id long, 2:l list<4: struct<5:a long, 9:n struct<10:q int>>>, " +
            "3:m map<6: string, 7: struct<8:a int, 11:c int>>, 12:w int", Show(after));
        Assert.Equal(["1|[{2,{3}},null]|[j={4,5},k=null]|7", "2|null|null|null", "3|[]|null|8"], await RowsAsync(after));
    }

    [Fact]
    public async Task AFieldTheSourcesStructLacksIsRefused_AndNothingEvolves()
    {
        var table = await CreateAsync([IdV[0], new NestedField(2, "s", AB, false)], [[1L, null]]);
        int before = (await MetadataAsync()).MetadataLog.Count;
        foreach (var options in new[] { Upsert, Matched(MergeAction.UpdateSet(("s", Side("source", "s")))) })
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync(
                [Batch([("id", Long), ("s", Struct(("a", Int), ("c", Int)))], [1L, null])], options));
            Assert.Contains("no field for 's.b'", e.Message);
        }
        var kind = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Batch([("id", Long), ("s", Int), ("w", Int)])], Upsert));
        Assert.Contains("'s'", kind.Message);
        var cased = await Assert.ThrowsAsync<ArgumentException>(() =>
            table.MergeAsync([Batch([("id", Long), ("s", Struct(("A", Int), ("b", Str)))])], Upsert));
        Assert.Contains("'s.A'", cased.Message);
        Assert.Equal(before, (await MetadataAsync()).MetadataLog.Count);
    }

    [Fact]
    public async Task WithoutEvolution_AListWhoseElementArrowCallsItemIsStored()
    {
        // Arrow's own name for a list's element; IcebergArrowSchema's is "element".
        var table = await CreateAsync([IdV[0], new NestedField(2, "l", new ListType(3, IcebergType.Int, false), false)], [[1L, null]]);
        var plain = new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Update], WhenNotMatched = [MergeAction.Insert] };
        await table.MergeAsync([Batch([("id", Long), ("l", List(Int))], [1L, new object?[] { 1, null }], [3L, new object?[] { 3 }])], plain);
        Assert.Equal(["1|[1,null]", "3|[3]"], await RowsAsync(await MetadataAsync()));
        // Another element type is still refused.
        await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Batch([("id", Long), ("l", List(Long))])], plain));
    }

    [Fact]
    public async Task AMapsKeyIsNotChanged()
    {
        var table = await CreateAsync(
            [IdV[0], new NestedField(2, "m", new MapType(3, IcebergType.Int, 4, IcebergType.Int, false), false)], [[1L, new object?[] { (1, 1) }]]);
        A.MapType Map(A.IArrowType key) => new(new Field("key", key, false), new Field("value", Long, true));
        await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Batch([("id", Long), ("m", Map(Long))])], Upsert));
        // A narrower key is stored; the value is widened.
        await table.MergeAsync([Batch([("id", Long), ("m", Map(A.Int16Type.Default))], [1L, new object?[] { ((short)2, 5_000_000_000L) }])], Upsert);
        Assert.Equal("1:id long, 2:m map<3: int, 4: long>", Show(await MetadataAsync()));
        Assert.Equal(["1|[2=5000000000]"], await RowsAsync(await MetadataAsync()));
    }

    // A list of structs as another Iceberg table's reader gives it: with that table's field ids, here the wrong way round.
    private static IcebergType Pairs(int element, int a, int b) => new ListType(element, new StructType(
        [new NestedField(a, "a", IcebergType.Int, false), new NestedField(b, "b", IcebergType.Int, false)]), false);

    public static TheoryData<string, bool> ForeignIds() => new()
    {
        { "list", false }, { "list", true }, { "list named item", false }, { "list named item", true },
        { "struct of list", false }, { "struct of list", true }, { "map", false }, { "map", true },
    };

    [Theory]
    [MemberData(nameof(ForeignIds))]
    public async Task ASourcesOwnFieldIdsAreNotTheTables(string shape, bool evolve)
    {
        IcebergType Shape(int a, int b) => shape switch
        {
            "struct of list" => new StructType([new NestedField(3, "l", Pairs(4, a, b), false)]),
            "map" => new MapType(3, IcebergType.Int, 4, ((ListType)Pairs(9, a, b)).ElementType, false),
            _ => Pairs(3, a, b),
        };
        int first = shape.StartsWith("list", StringComparison.Ordinal) ? 4 : 5;
        var source = IcebergArrowSchema.ToArrowType(Shape(first + 1, first));
        if (shape == "list named item")
            source = List(((A.ListType)source).ValueDataType);
        object?[] pair = [1, 2];
        object?[] value = shape switch { "struct of list" => [new object?[] { pair }], "map" => [(7, (object?)pair)], _ => [pair] };
        string stored = shape switch { "struct of list" => "{[{1,2}]}", "map" => "[7={1,2}]", _ => "[{1,2}]" };

        var table = await CreateAsync([IdV[0], new NestedField(2, "c", Shape(first, first + 1), false)], [[1L, null]]);
        await table.MergeAsync([Batch([("id", Long), ("c", source)], [1L, value], [3L, value])], UpsertWith(evolve));
        Assert.Equal([$"1|{stored}", $"3|{stored}"], await RowsAsync(await MetadataAsync()));
    }

    [Fact]
    public async Task AnUpdateMayAssignOneNestedColumnToAnother()
    {
        var table = await CreateAsync(
            [IdV[0], new NestedField(2, "l", Pairs(4, 5, 6), false), new NestedField(3, "m", Pairs(7, 8, 9), false)],
            [[1L, null, new object?[] { new object?[] { 1, 2 } }]]);
        await table.UpdateAsync(X.Equal("id", LiteralValue.Of(1L)), [("l", X.Ref("m"))]);
        Assert.Equal(["1|[{1,2}]|[{1,2}]"], await RowsAsync(await MetadataAsync()));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AListOfRequiredElementsTakesOneArrowCallsItem_ButNoNull(bool evolve)
    {
        var element = new StructType([new NestedField(4, "a", IcebergType.Int, true)]);
        var table = await CreateAsync([IdV[0], new NestedField(2, "l", new ListType(3, element, true), false)], [[1L, null]]);
        var options = UpsertWith(evolve);
        RecordBatch Source(object? a) => Batch(
            [("id", Long), ("l", List(Struct(("a", Int))))], [1L, new object?[] { new object?[] { a } }]);
        await table.MergeAsync([Source(5)], options);
        Assert.Equal(["1|[{5}]"], await RowsAsync(await MetadataAsync()));
        var e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Source(null)], options));
        Assert.Contains("is required", e.Message);
    }

    [Fact]
    public async Task ABareNameInAnInsertIsTheSourcesColumn()
    {
        // An insert sees only the source row, so the name evolves the schema though the table has the column too.
        var table = await CreateAsync(
            [IdV[0], new NestedField(2, "n", IcebergType.Int, false), new NestedField(3, "s", new StructType([new NestedField(4, "a", IcebergType.Int, false)]), false)],
            [[1L, 1, new object?[] { 1 }]]);
        var source = Batch(
            [("id", Long), ("n", Long), ("s", Struct(("a", Long), ("b", Int)))], [3L, 6_000_000_000L, new object?[] { 5_000_000_000L, 7 }]);
        await table.MergeAsync([source], NotMatched(MergeAction.InsertValues(("id", X.Ref("id")), ("n", X.Ref("n")), ("s", X.Ref("s")))));
        var after = await MetadataAsync();
        Assert.Equal("1:id long, 2:n long, 3:s struct<4:a long, 5:b int>", Show(after));
        Assert.Equal(["1|1|{1,null}", "3|6000000000|{5000000000,7}"], await RowsAsync(after));
    }

    [Theory]
    [InlineData(5, 2, true)]
    [InlineData(4, 1, true)]
    [InlineData(10, 1, false)] // nine digits before the point, and the key holds eight
    [InlineData(5, 3, false)]
    public async Task AMapsDecimalKeyIsStoredWhenNoDigitIsLost(int precision, int scale, bool stored)
    {
        var table = await CreateAsync(
            [IdV[0], new NestedField(2, "m", new MapType(3, new DecimalType(10, 2), 4, IcebergType.Int, false), false)], [[1L, null]]);
        var map = new A.MapType(new Field("key", new A.Decimal128Type(precision, scale), false), new Field("value", Int, true));
        var merge = table.MergeAsync([Batch([("id", Long), ("m", map)], [1L, new object?[] { (2.5m, 5) }])], Upsert);
        if (stored)
            await merge;
        else
            await Assert.ThrowsAsync<ArgumentException>(() => merge);
        var after = await MetadataAsync();
        Assert.Equal("1:id long, 2:m map<3: decimal(10, 2), 4: int>", Show(after));
        Assert.Equal([stored ? "1|[2.50=5]" : "1|null"], await RowsAsync(after));
    }

    [Fact]
    public async Task AKeyTheTableLacksIsRefused()
    {
        // Spark adds the column and matches nothing: every source row is inserted, and a not-matched-by-source delete
        // removes every row the table had.
        var table = await CreateAsync(IdV, [[1L, "a"], [2L, "b"]]);
        int before = (await MetadataAsync()).MetadataLog.Count;
        var e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([SourceWZ()], new MergeOptions
        {
            Keys = ["w"], WhenMatched = [MergeAction.Update], WhenNotMatched = [MergeAction.Insert],
            WhenNotMatchedBySource = [MergeAction.Delete], MergeSchema = true,
        }));
        Assert.Contains("key 'w' is not a top-level column of the table", e.Message);
        Assert.Equal(before, (await MetadataAsync()).MetadataLog.Count);
    }

    public static TheoryData<string, A.IArrowType> RepeatedNames()
    {
        var data = new TheoryData<string, A.IArrowType> { { "s", Struct(("a", Int), ("a", Int)) }, { "s", Struct(("a", Int), ("b", Str), ("b", Str)) } };
        foreach (string second in new[] { "x", "X" })
        {
            var pair = Struct(("x", Int), (second, Int));
            foreach (var type in new A.IArrowType[] { pair, List(pair), Struct(("n", pair)),
                new A.MapType(new Field("key", Str, false), new Field("value", pair, true)),
                new A.MapType(new Field("key", pair, false), new Field("value", Int, true)) })
                data.Add("new", type);
            data.Add("s", Struct(("a", Int), ("b", Str), ("n", pair)));
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(RepeatedNames))]
    public async Task AStructWithARepeatedFieldNameIsRefused(string column, A.IArrowType type)
    {
        var table = await CreateAsync([IdV[0], new NestedField(2, "s", AB, false)], [[1L, null]]);
        int before = (await MetadataAsync()).MetadataLog.Count;
        await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Batch([("id", Long), (column, type)], [1L, null])],
            Matched(MergeAction.Update)));
        // The same struct by another name, which adds nothing.
        if (column == "s")
        {
            await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Batch([("id", Long), ("t", type)], [1L, null])],
                Matched(MergeAction.UpdateSet(("s", Side("source", "t"))))));
        }
        Assert.Equal(before, (await MetadataAsync()).MetadataLog.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TimesAndNanosecondsAreCopied(bool evolve)
    {
        // The evaluator computes with neither, but copying the source's column computes nothing.
        var time = new A.Time64Type(A.TimeUnit.Microsecond);
        var ns = new A.TimestampType(A.TimeUnit.Nanosecond, (string?)null);
        var nsUtc = new A.TimestampType(A.TimeUnit.Nanosecond, "UTC");
        NestedField[] times = [new(2, "t", IcebergType.Time, false), new(3, "n", new TimestampNsType(), false), new(4, "z", new TimestamptzNsType(), false)];
        var table = await CreateAsync(evolve ? [IdV[0]] : [IdV[0], .. times], [evolve ? [1L] : [1L, null, null, null]]);
        await table.MergeAsync([Batch([("id", Long), ("t", time), ("n", ns), ("z", nsUtc)],
            [1L, 7L, 1_234_567_891L, 1_234_567_893L], [3L, null, 5L, null])], UpsertWith(evolve));
        var after = await MetadataAsync();
        Assert.Equal(times.Select(t => t.Type), MergeOperation.CurrentSchema(after).Fields.Skip(1).Select(f => f.Type));
        Assert.Equal(["1|7|1234567891|1234567893", "3|null|5|null"], await RowsAsync(after));
        // Computing with one is still refused.
        await Assert.ThrowsAsync<NotSupportedException>(() => table.MergeAsync([Batch([("id", Long), ("t", time)])],
            Matched(MergeAction.UpdateSet(("t", new FunctionCall("coalesce", [Side("source", "t"), Side("source", "t")]))))));
    }

    [Fact]
    public async Task NestedVariantsAreStored()
    {
        var table = await CreateAsync(
            [
                IdV[0], new NestedField(2, "l", new ListType(3, new VariantType(), false), false),
                new NestedField(4, "s", new StructType([new NestedField(5, "a", IcebergType.Int, false), new NestedField(6, "v", new VariantType(), false)]), false),
            ], []);
        await table.MergeAsync([Batch([("id", Long), ("l", List(Apache.Arrow.VariantType.Default)), ("s", Struct(("v", Apache.Arrow.VariantType.Default), ("a", Int)))],
            [1L, new object?[] { 5, null }, new object?[] { 6, 7 }], [2L, null, null])], Upsert);
        Assert.Equal(["1|[variant 5,null]|{7,variant 6}", "2|null|null"], await RowsAsync(await MetadataAsync()));
    }

    public static TheoryData<IcebergType, A.IArrowType, object, string?> MapKeys() => new()
    {
        { IcebergType.Double, Int, int.MaxValue, "2147483647" },
        { IcebergType.Float, A.Int16Type.Default, (short)3, "3" },
        { new DecimalType(12, 2), Int, 3, "3.00" },
        // Two of these can become one key.
        { IcebergType.Float, Int, 3, null },
        { IcebergType.Double, Long, 3L, null },
        { new DecimalType(10, 2), Int, 3, null }, // an int has ten digits, and the key holds eight before the point
    };

    [Theory]
    [MemberData(nameof(MapKeys))]
    public async Task AMapsIntegerKeyIsStoredWhenNoDigitIsLost(IcebergType key, A.IArrowType source, object value, string? stored)
    {
        var table = await CreateAsync(
            [IdV[0], new NestedField(2, "m", new MapType(3, key, 4, IcebergType.Int, false), false)], [[1L, null]]);
        var map = new A.MapType(new Field("key", source, false), new Field("value", Int, true));
        var merge = table.MergeAsync([Batch([("id", Long), ("m", map)], [1L, new object?[] { (value, 5) }])], Upsert);
        if (stored is not null)
            await merge;
        else
            await Assert.ThrowsAsync<ArgumentException>(() => merge);
        Assert.Equal([stored is null ? "1|null" : $"1|[{stored}=5]"], await RowsAsync(await MetadataAsync()));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ASlicedMapKeepsItsRows(bool widened)
    {
        // Slices at each level: the map's rows, its entries within their struct, and the key and value arrays.
        var type = new A.MapType(new Field("key", A.Int16Type.Default, false), new Field("value", Int, true));
        var whole = Batch([("m", type)],
            [new object?[] { ((short)1, 10), ((short)2, 20) }], [null], [new object?[] { ((short)3, 30), ((short)4, (object?)null) }],
            [new object?[0]], [new object?[] { ((short)5, 50) }]).Column(0).Data;
        var entries = whole.Children[0];
        // The entries again behind two more, which the struct's offset skips, one of them skipped by the children's own.
        var keys = new Int16Array.Builder().Append(97).Append(98).Append(99).AppendRange([1, 2, 3, 4, 5]).Build().Data.Slice(1, 7);
        var values = new Int32Array.Builder().Append(97).Append(98).Append(99).Append(10).Append(20).Append(30).AppendNull().Append(50)
            .Build().Data.Slice(1, 7);
        var shifted = new ArrayData(entries.DataType, 5, 0, 2, [ArrowBuffer.Empty], [keys, values]);
        var map = ArrowArrayFactory.BuildArray(
            new ArrayData(type, whole.Length, whole.NullCount, whole.Offset, whole.Buffers, [shifted]).Slice(1, 4));

        var column = new NestedField(2, "m", new MapType(3, widened ? IcebergType.Long : IcebergType.Int, 4, widened ? IcebergType.Long : IcebergType.Int, false), false);
        using var stored = StoreAssignment.Conform(map, column, IcebergArrowSchema.ToArrowType(column.Type), "MERGE");
        Assert.Equal(["null", "[3=30,4=null]", "[]", "[5=50]"], Enumerable.Range(0, stored.Length).Select(i => Cell(stored, i)));

        var table = await CreateAsync([IdV[0], column], []);
        var source = new RecordBatch(new Apache.Arrow.Schema([new Field("id", Long, true), new Field("m", type, true)], null),
            [new Int64Array.Builder().AppendRange([1L, 2L, 3L, 4L]).Build(), map], 4);
        await table.MergeAsync([source], Upsert);
        Assert.Equal(["1|null", "2|[3=30,4=null]", "3|[]", "4|[5=50]"], await RowsAsync(await MetadataAsync()));
    }

    public static TheoryData<string, bool> UntypedNulls()
    {
        var data = new TheoryData<string, bool>();
        foreach (string column in new[] { "v", "s", "s.b", "l", "l.element", "m", "m.value", "other name", "unused" })
        {
            data.Add(column, false);
            data.Add(column, true);
        }
        return data;
    }

    /// <summary>A source column, or a field in one, of Arrow's null type is NULL in whatever column takes it, as in Spark's
    /// plain MERGE (measured). Spark refuses it under schema evolution; here a type that is no promotion is stored.</summary>
    [Theory]
    [MemberData(nameof(UntypedNulls))]
    public async Task AnUntypedNullIsStoredAsNull(string column, bool evolve)
    {
        var table = await CreateAsync(
            [
                IdV[0], new NestedField(2, "v", IcebergType.String, false), new NestedField(3, "s", new StructType(
                    [new NestedField(4, "a", IcebergType.Int, false), new NestedField(5, "b", IcebergType.String, false)]), false),
                new NestedField(6, "l", new ListType(7, IcebergType.Int, false), false),
                new NestedField(8, "m", new MapType(9, IcebergType.String, 10, IcebergType.Int, false), false),
            ],
            [[1L, "a", new object?[] { 1, "x" }, new object?[] { 1 }, new object?[] { ("k", 1) }]]);
        var none = A.NullType.Default;
        (A.IArrowType, object?[]?, string, string) test = column switch
        {
            "s.b" => (Struct(("a", Int), ("b", none)), new object?[] { 5, null }, "s", "1|a|{5,null}|[1]|[k=1]"),
            "l.element" => (List(none), new object?[] { null, null }, "l", "1|a|{1,x}|[null,null]|[k=1]"),
            "m.value" => (new A.MapType(new Field("key", Str, false), new Field("value", none, true)),
                new object?[] { ("j", (object?)null) }, "m", "1|a|{1,x}|[1]|[j=null]"),
            "v" or "other name" => ((A.IArrowType)none, null, "v", "1|null|{1,x}|[1]|[k=1]"),
            "s" => (none, null, "s", "1|a|null|[1]|[k=1]"),
            "l" => (none, null, "l", "1|a|{1,x}|null|[k=1]"),
            "m" => (none, null, "m", "1|a|{1,x}|[1]|null"),
            _ => (none, null, "v", "1|z|{1,x}|[1]|[k=1]"),
        };
        var (type, value, field, stored) = test;
        string name = column is "other name" or "unused" ? "q" : field;
        Expression assigned = column == "unused" ? new LiteralExpression(LiteralValue.Of("z")) : Side("source", name);
        string schema = Show(await MetadataAsync());
        await table.MergeAsync([Batch([("id", Long), (name, type)], [1L, value])], new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.UpdateSet((field, assigned))], MergeSchema = evolve,
        });
        var after = await MetadataAsync();
        Assert.Equal(schema, Show(after));
        Assert.Equal([stored], await RowsAsync(after));
    }

    [Fact]
    public async Task AnUntypedNullIsNoKeyAndNoNewField()
    {
        var none = A.NullType.Default;
        var table = await CreateAsync([IdV[0], new NestedField(2, "s", AB, false), new NestedField(5, "r", IcebergType.Int, true)],
            [[1L, null, 1]]);
        await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Batch([("id", none), ("r", Int)])], Upsert));
        foreach (var column in new (string, A.IArrowType)[]
            { ("w", none), ("w", List(none)), ("w", Struct(("n", none))), ("s", Struct(("a", Int), ("b", Str), ("n", none))) })
            await Assert.ThrowsAsync<NotSupportedException>(() => table.MergeAsync([Batch([("id", Long), column, ("r", Int)])], Upsert));
        // A required column takes no null.
        await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync(
            [Batch([("id", Long), ("r", none)], [1L, null])], Matched(MergeAction.Update)));
        Assert.Equal(["1|null|1"], await RowsAsync(await MetadataAsync()));
    }

    [Fact]
    public void ANullStructAddsNoElements()
    {
        // One struct of 4096 is there, with a list too long for its elements to be copied for each of the others.
        const int rows = 4096, elements = 600_000;
        var type = Struct(("l", List(Int)));
        var offsets = new ArrowBuffer.Builder<int>().Append(0).AppendRange(Enumerable.Repeat(elements, rows)).Build();
        var list = new ListArray((A.ListType)type.Fields[0].DataType, rows, offsets,
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, elements)).Build(), ArrowBuffer.Empty);
        var validity = new byte[rows / 8];
        validity[0] = 1;
        var column = new NestedField(2, "s", new StructType([new NestedField(3, "l", new ListType(4, IcebergType.Long, false), false)]), false);
        using var stored = (StructArray)StoreAssignment.Conform(
            new StructArray(type, rows, [list], new ArrowBuffer(validity), rows - 1), column, IcebergArrowSchema.ToArrowType(column.Type), "MERGE");
        Assert.Equal(rows - 1, stored.NullCount);
        var values = Assert.IsType<Int64Array>(((ListArray)stored.Fields[0]).Values);
        Assert.Equal(elements, values.Length);
        Assert.Equal(elements - 1L, values.GetValue(elements - 1));
    }

    [Fact]
    public async Task WhatANullStructHoldsIsNotConverted()
    {
        // Row 1's struct is null over a long its int column could not hold; the field is not a promotion (it goes narrower).
        var table = await CreateAsync(
            [IdV[0], new NestedField(2, "s", new StructType([new NestedField(3, "a", IcebergType.Int, false)]), false)], []);
        var a = new DoubleArray.Builder().Append(1e300).Append(2).Build();
        var type = Struct(("a", A.DoubleType.Default));
        var s = new StructArray(type, 2, [a], new ArrowBuffer(new byte[] { 0b10 }), 1);
        var source = new RecordBatch(
            new Apache.Arrow.Schema([new Field("id", Long, true), new Field("s", type, true)], null),
            [new Int64Array.Builder().Append(1).Append(2).Build(), s], 2);
        await table.MergeAsync([source], Upsert);
        Assert.Equal(["1|null", "2|{2}"], await RowsAsync(await MetadataAsync()));
    }

    // ── Races ──

    [Theory]
    [InlineData(false, RowDeleteMode.CopyOnWrite)]
    [InlineData(false, RowDeleteMode.DeletionVector)]
    [InlineData(true, RowDeleteMode.CopyOnWrite)]
    public async Task ARetryCarriesTheSchemaChangeOverAnotherCommit(bool insertOnly, RowDeleteMode mode)
    {
        await CreateAsync(IdV, [[1L, "a"]]);
        var table = Racing(async rival => await rival.AppendAsync([Batch([("id", Long), ("v", Str)], [9L, "rival"])]));
        await table.MergeAsync([SourceWZ()], new MergeOptions
        {
            Keys = ["id"], WhenMatched = insertOnly ? [] : [MergeAction.Update], WhenNotMatched = [MergeAction.Insert],
            MergeSchema = true, DeleteMode = mode,
        }, IsolationLevel.Snapshot);
        var after = await MetadataAsync();
        Assert.Equal("1:id long, 2:v string, 3:w int, 4:z string", Show(after));
        Assert.Equal([insertOnly ? "1|a|null|null" : "1|s1|10|x", "3|s3|30|y", "9|rival|null|null"], await RowsAsync(after));
    }

    /// <summary>Records the requirements of each commit, after a rival's.</summary>
    private sealed class RecordingCatalog(ICatalog inner, Func<ICatalog, Task> rival) : ValidatingCatalog(inner, null)
    {
        public List<TableRequirement[]> Requirements { get; } = [];

        public override Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default) =>
            CommitTableAsync(baseTable, newMetadata, [], ct);

        public override async Task<Table> CommitTableAsync(
            Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default)
        {
            Requirements.Add([.. requirements]);
            if (Requirements.Count == 1)
                await rival(Inner);
            return await Inner.CommitTableAsync(baseTable, newMetadata, requirements, ct);
        }
    }

    [Fact]
    public async Task AnEvolvingCommitRequiresTheSchemaItWasDecidedFrom()
    {
        // The second attempt finds the rival's identical change and adds no schema, so nothing else in it says that the
        // new columns' ids must still be the table's when a REST server applies it.
        await CreateAsync(IdV, [[1L, "a"]]);
        int first = (await MetadataAsync()).CurrentSchemaId;
        var catalog = new RecordingCatalog(_catalog, async inner => await new IcebergTable(inner, _id, _catalog.Resolver).MergeAsync(
            [Batch([("id", Long), ("w", Int), ("z", Str)], [9L, 90, "r"])], NotMatched(MergeAction.Insert)));
        await new IcebergTable(catalog, _id, _catalog.Resolver).MergeAsync([SourceWZ()], Upsert, IsolationLevel.Snapshot);
        int second = (await MetadataAsync()).CurrentSchemaId;
        Assert.NotEqual(first, second);
        Assert.Equal([first, second], catalog.Requirements.Select(r => Assert.IsType<TableRequirement.AssertCurrentSchemaId>(Assert.Single(r)).CurrentSchemaId));

        // One that evolves nothing commits as a plain MERGE does, which names the schema its columns were checked against
        // (#1284).
        catalog.Requirements.Clear();
        await new IcebergTable(catalog, _id, _catalog.Resolver).MergeAsync([SourceWZ()], Matched(MergeAction.UpdateColumns("v")));
        Assert.NotEmpty(catalog.Requirements);
        Assert.All(catalog.Requirements, r => Assert.Equal(
            second, Assert.IsType<TableRequirement.AssertCurrentSchemaId>(Assert.Single(r)).CurrentSchemaId));
    }

    [Fact]
    public async Task ARivalThatMadeTheSameChangeIsNoConflict()
    {
        await CreateAsync(IdV, [[1L, "a"]]);
        var table = Racing(async rival => await rival.MergeAsync(
            [Batch([("id", Long), ("w", Int), ("z", Str)], [9L, 90, "r"])], NotMatched(MergeAction.Insert)));
        await table.MergeAsync([SourceWZ()], Upsert, IsolationLevel.Snapshot);
        var after = await MetadataAsync();
        Assert.Equal(2, after.Schemas.Count);
        Assert.Equal(["1|s1|10|x", "3|s3|30|y", "9|null|90|r"], await RowsAsync(after));
    }

    [Theory]
    [InlineData("add")]
    [InlineData("add and drop")]
    [InlineData("rename")]
    public async Task ARivalsOtherSchemaChangeIsRefused(string change)
    {
        await CreateAsync(IdV, [[1L, "a"]]);
        async Task Alter(Action<SchemaUpdate> alter)
        {
            var t = await _catalog.LoadTableAsync(_id);
            var update = new SchemaUpdate(t.Metadata);
            alter(update);
            await _catalog.CommitTableAsync(t, update.Apply());
        }
        var table = Racing(async _ =>
        {
            if (change == "rename")
            {
                await Alter(u => u.RenameColumn("v", "vv"));
                return;
            }
            await Alter(u => u.AddColumn("other", IcebergType.Long)); // takes the id the MERGE gave w
            if (change == "add and drop")
                await Alter(u => u.DropColumn("other")); // the schema is as it was, but the id is used
        });
        var e = await Assert.ThrowsAsync<CommitValidationException>(() => table.MergeAsync([SourceWZ()], Upsert));
        Assert.Contains("schema was changed since", e.Message);
        Assert.Equal(["1|a"], (await RowsAsync(await MetadataAsync())).Select(r => string.Join("|", r.Split('|').Take(2))));
    }

    [Fact]
    public async Task ABranchsMergeEvolvesTheTablesSchema()
    {
        var table = await CreateAsync(IdV, [[1L, "a"]]);
        var result = await table.MergeAsync([SourceWZ()], Upsert, branch: "dev");
        var after = await MetadataAsync();
        Assert.Equal("1:id long, 2:v string, 3:w int, 4:z string", Show(after));
        Assert.Equal(["1|a|null|null"], await RowsAsync(after));
        Assert.Equal(["1|s1|10|x", "3|s3|30|y"], await RowsAsync(after, "dev"));
        Assert.Equal(after.CurrentSchemaId, after.Snapshots.Single(s => s.SnapshotId == result.SnapshotId).SchemaId);
    }

    [Fact]
    public async Task TheCommitIsExpressedAsRestUpdates()
    {
        var table = await CreateAsync(IdV, [[1L, "a"]]);
        var before = await MetadataAsync();
        await table.MergeAsync([SourceWZ()], Upsert);
        var commit = TableCommit.Diff(before, await MetadataAsync());
        Assert.Contains(commit.Requirements, r => r is TableRequirement.AssertLastAssignedFieldId { LastAssignedFieldId: 2 });
        Assert.Contains(commit.Requirements, r => r is TableRequirement.AssertCurrentSchemaId);
        int schema = commit.Updates.ToList().FindIndex(u => u is TableUpdate.AddSchema);
        int snapshot = commit.Updates.ToList().FindIndex(u => u is TableUpdate.AddSnapshot);
        Assert.InRange(schema, 0, snapshot);
    }

    // ── Helpers ──

    private static readonly MergeOptions Upsert = UpsertWith(evolve: true);

    private static MergeOptions UpsertWith(bool evolve) => new()
    {
        Keys = ["id"], WhenMatched = [MergeAction.Update], WhenNotMatched = [MergeAction.Insert], MergeSchema = evolve,
    };

    private static MergeOptions Matched(MergeAction action) => new() { Keys = ["id"], WhenMatched = [action], MergeSchema = true };

    private static MergeOptions NotMatched(MergeAction action) => new() { Keys = ["id"], WhenNotMatched = [action], MergeSchema = true };

    private static UnboundReference Side(string side, string column) => UnboundReference.FromParts([side, column]);

    private static LiteralExpression Lit(int value) => new(LiteralValue.Of(value));

    private IcebergTable Racing(Func<IcebergTable, Task> rival) => new(
        new Commits.SnapshotProducerTests.RacingCatalog(_catalog, inner => rival(new IcebergTable(inner, _id, _catalog.Resolver))),
        _id, _catalog.Resolver);

    private async Task<TableMetadata> MetadataAsync() => (await _catalog.LoadTableAsync(_id)).Metadata;

    private Task<List<string>> RowsAsync(TableMetadata metadata, string? branch = null) => ReadAsync(metadata, _catalog.Resolver, branch);

    private async Task<IcebergTable> CreateAsync(
        NestedField[] fields, object?[][] rows, int version = 3, Dictionary<string, string>? properties = null,
        PartitionSpec? spec = null, int[]? identifiers = null)
    {
        var all = TestCatalogs.FormatVersion(version).ToDictionary(kv => kv.Key, kv => kv.Value);
        foreach (var kv in properties ?? [])
            all[kv.Key] = kv.Value;
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, new Schema(0, fields, identifiers), spec ?? PartitionSpec.Unpartitioned, properties: all);
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        if (rows.Length > 0)
        {
            // The catalog gives the schema its own ids.
            var created = MergeOperation.CurrentSchema(await MetadataAsync());
            Assert.Equal(fields.Select(f => f.Id), created.Fields.Select(f => f.Id));
            await table.AppendAsync([Batch(fields.Select(f => (f.Name, IcebergArrowSchema.ToArrowType(f.Type))).ToArray(), rows)]);
        }
        return table;
    }
}
