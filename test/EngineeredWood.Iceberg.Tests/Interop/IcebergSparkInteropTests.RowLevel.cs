// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    private static readonly TableIdentifier RowLevel = new(Namespace.Of("db"), "rowlevel");

    public static TheoryData<int, string> RowLevelCases() => new()
    {
        { 2, "copy-on-write" }, { 2, "merge-on-read" }, { 3, "copy-on-write" }, { 3, "merge-on-read" },
    };

    /// <summary>
    /// <para>#1107: EW's row-level DELETE and UPDATE and Spark's, in turn, on one table (<c>id long, s string, part
    /// int</c>, identity-partitioned by <c>part</c>), in the table's mode (<c>write.delete.mode</c> and
    /// <c>write.update.mode</c>) and format version. Each engine changes rows the other wrote or last changed, over the
    /// other's deletion vectors, position deletes or rewritten files:</para>
    /// <list type="number">
    ///   <item>EW appends ids 0-29, deletes 5-7 and updates 10-12.</item>
    ///   <item>Spark deletes 20 and updates 21 and 10 (a row EW updated).</item>
    ///   <item>EW deletes 21 (a row Spark updated), updates 22 and 11, and deletes <c>part = 1</c> (whole files, without
    ///   reading them).</item>
    ///   <item>Spark deletes 0.</item>
    /// </list>
    /// <para>After each step Spark and EW read exactly the rows expected, and in v3 the same lineage: an untouched row
    /// keeps its <c>_row_id</c> and <c>_last_updated_sequence_number</c>, and an updated one keeps its <c>_row_id</c>
    /// and takes the step's sequence number. Spark's metadata passes the lineage validator, and EW's commits are
    /// checked by the validating catalog.</para>
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(RowLevelCases))]
    public async Task EwAndSpark_DeleteAndUpdateEachOthersRows(int formatVersion, string mode)
    {
        IcebergSpark.Require();
        bool v3 = formatVersion == 3;
        var expectedMode = mode == "copy-on-write" ? RowDeleteMode.CopyOnWrite : RowDeleteMode.DeletionVector;
        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(RowLevel.Namespace);
        var properties = TestCatalogs.FormatVersion(formatVersion).ToDictionary(kv => kv.Key, kv => kv.Value);
        properties["write.delete.mode"] = mode;
        properties["write.update.mode"] = mode;
        await catalog.CreateTableAsync(RowLevel,
            new Schema(0,
            [
                new NestedField(1, "id", IcebergType.Long, true),
                new NestedField(2, "s", IcebergType.String, false),
                new NestedField(3, "part", IcebergType.Int, false),
            ]),
            new PartitionSpec(0, [new PartitionField(3, 1000, "part", Transform.Identity)]),
            properties: properties);
        var table = new IcebergTable(catalog, RowLevel, catalog.Resolver);
        var expected = new SortedDictionary<long, string>();
        var state = new AlternationState(catalog, RowLevel, _warehouse, v3);

        // 1. EW appends, deletes and updates.
        await state.StartStepAsync();
        await table.AppendAsync([EwRows(Enumerable.Range(0, 30))]);
        foreach (int id in Enumerable.Range(0, 30))
            expected[id] = "ew" + id.ToString(CultureInfo.InvariantCulture);
        await state.EndEwStepAsync(expected, "EW append");

        await state.StartStepAsync();
        var deleted = await table.DeleteAsync(Between(5, 8));
        Assert.Equal((expectedMode, 3L), (deleted.Mode, deleted.RowsAffected));
        foreach (long id in new long[] { 5, 6, 7 })
            expected.Remove(id);
        await state.EndEwStepAsync(expected, "EW delete");

        await state.StartStepAsync();
        var updated = await table.UpdateAsync(Between(10, 13), [("s", Suffix("!"))]);
        Assert.Equal((expectedMode, 3L), (updated.Mode, updated.RowsAffected));
        foreach (long id in new long[] { 10, 11, 12 })
            expected[id] += "!";
        await state.EndEwStepAsync(expected, "EW update", [10, 11, 12]);

        // 2. Spark deletes and updates, over EW's changes.
        await state.StartStepAsync();
        var spark = IcebergSpark.Steps(_warehouse, RowLevel.Name, v3,
        [
            new { kind = "delete", where = "id = 20" },
            new { kind = "update", set = "s = concat(s, '?')", where = "id = 21 OR id = 10" },
        ]);
        expected.Remove(20);
        expected[21] += "?";
        expected[10] += "?";
        await state.EndSparkStepAsync(expected, spark, "Spark delete and update", [21, 10]);

        // 3. EW deletes and updates Spark's rows, then deletes a partition whole.
        await state.StartStepAsync();
        await table.DeleteAsync(IcebergExpressions.Equal("id", 21L));
        expected.Remove(21);
        await state.EndEwStepAsync(expected, "EW delete of Spark's row");

        await state.StartStepAsync();
        await table.UpdateAsync(IcebergExpressions.Or(IcebergExpressions.Equal("id", 22L), IcebergExpressions.Equal("id", 11L)),
            [("s", Suffix("#"))]);
        expected[22] += "#";
        expected[11] += "#";
        await state.EndEwStepAsync(expected, "EW update of Spark's rows", [22, 11]);

        await state.StartStepAsync();
        var partition = await table.DeleteAsync(IcebergExpressions.Equal("part", 1));
        Assert.Null(partition.RowsAffected);
        foreach (long id in expected.Keys.Where(id => id % 3 == 1).ToList())
            expected.Remove(id);
        await state.EndEwStepAsync(expected, "EW delete of a partition");

        // 4. Spark deletes again, on top of EW's changes.
        await state.StartStepAsync();
        spark = IcebergSpark.Steps(_warehouse, RowLevel.Name, v3, [new { kind = "delete", where = "id = 0" }]);
        expected.Remove(0);
        await state.EndSparkStepAsync(expected, spark, "Spark delete again");

        // Merge-on-read left delete files behind it; copy-on-write left none.
        int deleteFiles = Items(spark, "files").Count(f => f.GetProperty("content").GetInt32() != 0);
        Assert.Equal(expectedMode == RowDeleteMode.DeletionVector, deleteFiles > 0);

        static Predicate Between(long from, long to) =>
            IcebergExpressions.And(IcebergExpressions.GreaterThanOrEqual("id", from), IcebergExpressions.LessThan("id", to));

        static Expression Suffix(string suffix) =>
            new FunctionCall("concat", [new UnboundReference("s"), new LiteralExpression(LiteralValue.Of(suffix))]);
    }
}
