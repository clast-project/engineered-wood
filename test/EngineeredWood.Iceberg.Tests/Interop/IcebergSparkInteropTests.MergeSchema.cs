// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    /// <summary>
    /// <para>#1121: the same MERGE with schema evolution by EW and by Spark, each on its own copy of one table, gives the same
    /// schema (field ids included) and the same rows, as both engines read them. The source adds a column, a struct field
    /// and a field inside a list, and widens an <c>int</c> column.</para>
    /// <para>Then each engine merges again into the table the other evolved, adding another column.</para>
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(RowLevelCases))]
    public async Task EwAndSpark_EvolveTheSchemaAlike(int formatVersion, string mode)
    {
        IcebergSpark.Require();
        bool v3 = formatVersion == 3;
        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var properties = TestCatalogs.FormatVersion(formatVersion).ToDictionary(kv => kv.Key, kv => kv.Value);
        properties["write.merge.mode"] = mode;

        A.IArrowType bigint = A.Int64Type.Default, integer = A.Int32Type.Default, text = A.StringType.Default;
        static A.StructType Struct(params (string Name, A.IArrowType Type)[] fields) =>
            new(fields.Select(f => new Field(f.Name, f.Type, true)).ToList());
        static A.ListType List(A.IArrowType element) => new(new Field("item", element, true));

        var ids = (Ew: new TableIdentifier(Namespace.Of("db"), "evolved_ew"), Spark: new TableIdentifier(Namespace.Of("db"), "evolved_spark"));
        foreach (var id in new[] { ids.Ew, ids.Spark })
        {
            await catalog.CreateTableAsync(id,
                new Schema(0,
                [
                    new NestedField(1, "id", IcebergType.Long, false),
                    new NestedField(2, "part", IcebergType.Int, false),
                    new NestedField(3, "n", IcebergType.Int, false),
                    new NestedField(4, "st", new StructType([new NestedField(6, "a", IcebergType.Int, false), new NestedField(7, "b", IcebergType.String, false)]), false),
                    new NestedField(5, "l", new ListType(8, new StructType([new NestedField(9, "a", IcebergType.Int, false)]), false), false),
                ]),
                new PartitionSpec(0, [new PartitionField(2, 1000, "part", Transform.Identity)]), properties: properties);
            await new IcebergTable(catalog, id, catalog.Resolver).AppendAsync([EvolutionRows.Batch(
                [("id", bigint), ("part", integer), ("n", integer), ("st", Struct(("a", integer), ("b", text))), ("l", List(Struct(("a", integer))))],
                [1L, 1, 1, new object?[] { 1, "x" }, new object?[] { new object?[] { 1 } }],
                [2L, 2, 2, new object?[] { 2, "y" }, null],
                [3L, 0, 3, null, new object?[0]])]);
        }

        var upsert = new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.Update], WhenNotMatched = [MergeAction.Insert], MergeSchema = true,
        };
        const string star = "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *";

        await new IcebergTable(catalog, ids.Ew, catalog.Resolver).MergeAsync([EvolutionRows.Batch(
            [("w", text), ("id", bigint), ("part", integer), ("n", bigint), ("st", Struct(("a", integer), ("c", integer), ("b", text))),
             ("l", List(Struct(("a", integer), ("d", text))))],
            ["w1", 1L, 1, 5_000_000_000L, new object?[] { 10, 11, "xx" }, new object?[] { new object?[] { 5, "d" } }],
            ["w4", 4L, 1, 4L, null, null])], upsert);
        IcebergSpark.Steps(_warehouse, ids.Spark.Name, v3,
        [
            new
            {
                kind = "merge", evolve = true, clauses = star,
                source = "SELECT * FROM VALUES "
                    + "('w1', 1L, 1, 5000000000L, named_struct('a', 10, 'c', 11, 'b', 'xx'), array(named_struct('a', 5, 'd', 'd'))), "
                    + "('w4', 4L, 1, 4L, NULL, NULL) AS v(w, id, part, n, st, l)",
            },
        ]);
        await AssertAlikeAsync(
            "1:id long, 2:part int, 3:n long, 4:st struct<6:a int, 7:b string, 10:c int>, 5:l list<8: struct<9:a int, 11:d string>>, 12:w string",
            ["1|1|5000000000|{10,xx,11}|[{5,d}]|w1", "2|2|2|{2,y,null}|null|null", "3|0|3|null|[]|null", "4|1|4|null|null|w4"]);

        // Each into the other's table.
        await new IcebergTable(catalog, ids.Spark, catalog.Resolver).MergeAsync(
            [EvolutionRows.Batch([("id", bigint), ("z", integer)], [1L, 100], [3L, 300])], new MergeOptions
            {
                Keys = ["id"], WhenMatched = [MergeAction.Update], MergeSchema = true,
            });
        IcebergSpark.Steps(_warehouse, ids.Ew.Name, v3,
        [
            new
            {
                kind = "merge", evolve = true, clauses = "WHEN MATCHED THEN UPDATE SET *",
                source = "SELECT * FROM VALUES (1L, 100), (3L, 300) AS v(id, z)",
            },
        ]);
        await AssertAlikeAsync(
            "1:id long, 2:part int, 3:n long, 4:st struct<6:a int, 7:b string, 10:c int>, 5:l list<8: struct<9:a int, 11:d string>>, 12:w string, 13:z int",
            ["1|1|5000000000|{10,xx,11}|[{5,d}]|w1|100", "2|2|2|{2,y,null}|null|null|null", "3|0|3|null|[]|null|300", "4|1|4|null|null|w4|null"]);

        async Task AssertAlikeAsync(string schema, string[] rows)
        {
            var read = new List<string>();
            foreach (var id in new[] { ids.Ew, ids.Spark })
            {
                var metadata = (await catalog.LoadTableAsync(id)).Metadata;
                Assert.Equal(schema, EvolutionRows.Show(metadata));
                Assert.Equal(rows, await EvolutionRows.ReadAsync(metadata, catalog.Resolver));
                var spark = IcebergSpark.Read(_warehouse, id.Name, v3);
                AssertPrunesAsItScans(spark);
                read.Add(string.Join("\n", Items(spark, "rows").Select(r => r.GetRawText())));
            }
            Assert.Equal(rows.Length, read[0].Split('\n').Length);
            Assert.Equal(read[1], read[0]); // Spark reads both tables alike
        }
    }
}
