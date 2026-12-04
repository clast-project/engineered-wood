// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    private static readonly TableIdentifier MergeTable = new(Namespace.Of("db"), "merged");

    /// <summary>
    /// <para>#1108: EW's MERGE and Spark's, in turn, on one table (<c>id long, s string, part int</c>, identity-partitioned
    /// by <c>part</c>), in the table's <c>write.merge.mode</c> and format version. Each engine merges into rows the other
    /// wrote or last changed, over the other's deletion vectors, position deletes or rewritten files:</para>
    /// <list type="number">
    ///   <item>EW appends ids 0-29, then MERGEs: deletes 5, updates 6 and 7, inserts 40 and 41.</item>
    ///   <item>Spark MERGEs: updates 6 (a row EW updated) and 41 (one EW inserted), deletes 20, inserts 50.</item>
    ///   <item>EW MERGEs with not-matched-by-source clauses: updates 50 (Spark's insert) and 6 again, deletes every
    ///   other row of partition 1, and appends '~' to the rest.</item>
    ///   <item>Spark MERGEs insert-only: inserts 60, leaves 0 alone.</item>
    /// </list>
    /// <para>After each step Spark and EW read exactly the rows expected, and in v3 the same lineage: an untouched row
    /// keeps its <c>_row_id</c> and <c>_last_updated_sequence_number</c>, an updated one keeps its <c>_row_id</c> and
    /// takes the step's sequence number, and an inserted one takes new ones.</para>
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(RowLevelCases))]
    public async Task EwAndSpark_MergeIntoEachOthersRows(int formatVersion, string mode)
    {
        IcebergSpark.Require();
        bool v3 = formatVersion == 3;
        var expectedMode = mode == "copy-on-write" ? RowDeleteMode.CopyOnWrite : RowDeleteMode.DeletionVector;
        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(MergeTable.Namespace);
        var properties = TestCatalogs.FormatVersion(formatVersion).ToDictionary(kv => kv.Key, kv => kv.Value);
        properties["write.merge.mode"] = mode;
        await catalog.CreateTableAsync(MergeTable,
            new Schema(0,
            [
                new NestedField(1, "id", IcebergType.Long, true),
                new NestedField(2, "s", IcebergType.String, false),
                new NestedField(3, "part", IcebergType.Int, false),
            ]),
            new PartitionSpec(0, [new PartitionField(3, 1000, "part", Transform.Identity)]),
            properties: properties);
        var table = new IcebergTable(catalog, MergeTable, catalog.Resolver);
        var expected = new SortedDictionary<long, string>();
        var state = new AlternationState(catalog, MergeTable, _warehouse, v3);

        // 1. EW appends, then merges.
        await state.StartStepAsync();
        await table.AppendAsync([EwRows(Enumerable.Range(0, 30))]);
        foreach (int id in Enumerable.Range(0, 30))
            expected[id] = "ew" + id.ToString(CultureInfo.InvariantCulture);
        await state.EndEwStepAsync(expected, "EW append");

        await state.StartStepAsync();
        var merged = await table.MergeAsync([Source((5, "d"), (6, "u"), (7, "u"), (40, "n40"), (41, "n41"))], new MergeOptions
        {
            Keys = ["id"],
            WhenMatched =
            [
                MergeAction.Delete.When(X.Equal(Side("source", "s"), Lit("d"))),
                MergeAction.UpdateSet(("s", Concat(Side("target", "s"), "!"))),
            ],
            WhenNotMatched = [MergeAction.Insert],
        });
        Assert.Equal(expectedMode, merged.Mode);
        Assert.Equal((2L, 1L, 2L), (merged.Metrics.NumTargetRowsInserted, merged.Metrics.NumTargetRowsDeleted,
            merged.Metrics.NumTargetRowsUpdated));
        expected.Remove(5);
        expected[6] += "!";
        expected[7] += "!";
        expected[40] = "n40";
        expected[41] = "n41";
        await state.EndEwStepAsync(expected, "EW merge", [6, 7]);

        // 2. Spark merges over EW's changes.
        await state.StartStepAsync();
        var spark = IcebergSpark.Steps(_warehouse, MergeTable.Name, v3,
        [
            new
            {
                kind = "merge",
                source = "SELECT * FROM VALUES (6L, 'u', 0), (41L, 'u', 2), (20L, 'd', 2), (50L, 'n50', 2) AS v(id, s, part)",
                clauses = "WHEN MATCHED AND s.s = 'd' THEN DELETE WHEN MATCHED THEN UPDATE SET t.s = concat(t.s, '?') "
                    + "WHEN NOT MATCHED THEN INSERT *",
            },
        ]);
        expected.Remove(20);
        expected[6] += "?";
        expected[41] += "?";
        expected[50] = "n50";
        await state.EndSparkStepAsync(expected, spark, "Spark merge", [6, 41]);

        // 3. EW merges over Spark's rows, with not-matched-by-source clauses over the whole table.
        await state.StartStepAsync();
        var sourceless = await table.MergeAsync([Source((50, "x"), (6, "x"))], new MergeOptions
        {
            Keys = ["id"],
            WhenMatched = [MergeAction.UpdateSet(("s", Concat(Side("target", "s"), "#")))],
            WhenNotMatchedBySource =
            [
                MergeAction.Delete.When(X.Equal(Side("target", "part"), new LiteralExpression(LiteralValue.Of(1)))),
                MergeAction.UpdateSet(("s", Concat(Side("target", "s"), "~"))),
            ],
        });
        Assert.Equal(expected.Keys.Count(id => id % 3 == 1), sourceless.Metrics.NumTargetRowsNotMatchedBySourceDeleted);
        var touched = new List<long>();
        foreach (long id in expected.Keys.ToList())
        {
            if (id is 50 or 6)
                expected[id] += "#";
            else if (id % 3 == 1)
            {
                expected.Remove(id);
                continue;
            }
            else
                expected[id] += "~";
            touched.Add(id);
        }
        await state.EndEwStepAsync(expected, "EW merge with not-matched-by-source", touched);

        // 4. Spark merges insert-only, on top of EW's changes.
        await state.StartStepAsync();
        spark = IcebergSpark.Steps(_warehouse, MergeTable.Name, v3,
        [
            new
            {
                kind = "merge",
                source = "SELECT * FROM VALUES (60L, 'n60', 0), (0L, 'x', 0) AS v(id, s, part)",
                clauses = "WHEN NOT MATCHED THEN INSERT *",
            },
        ]);
        expected[60] = "n60";
        await state.EndSparkStepAsync(expected, spark, "Spark insert-only merge");

        // Merge-on-read left delete files behind it; copy-on-write left none.
        int deleteFiles = Items(spark, "files").Count(f => f.GetProperty("content").GetInt32() != 0);
        Assert.Equal(expectedMode == RowDeleteMode.DeletionVector, deleteFiles > 0);

        static Expression Side(string side, string column) => UnboundReference.FromParts([side, column]);

        static Expression Lit(string value) => new LiteralExpression(LiteralValue.Of(value));

        static Expression Concat(Expression value, string suffix) =>
            new FunctionCall("concat", [value, new LiteralExpression(LiteralValue.Of(suffix))]);

        // Source rows with part = id % 3, as every row of the table has.
        static RecordBatch Source(params (long Id, string S)[] rows)
        {
            var id = new Int64Array.Builder();
            var s = new StringArray.Builder();
            var part = new Int32Array.Builder();
            foreach (var (i, value) in rows)
            {
                id.Append(i);
                s.Append(value);
                part.Append((int)(i % 3));
            }
            return new RecordBatch(new Apache.Arrow.Schema(
                [
                    new Field("id", Apache.Arrow.Types.Int64Type.Default, false),
                    new Field("s", Apache.Arrow.Types.StringType.Default, true),
                    new Field("part", Apache.Arrow.Types.Int32Type.Default, true),
                ], null),
                [id.Build(), s.Build(), part.Build()], rows.Length);
        }
    }
}
