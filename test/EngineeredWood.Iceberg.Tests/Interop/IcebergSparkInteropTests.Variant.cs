// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Operations.VariantJson;
using Apache.Arrow.Scalars.Variant;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Values;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using A = Apache.Arrow.Types;
using Ex = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    /// <summary>
    /// <para>Variant writes (#1252): a table with <c>write.parquet.shred-variants</c>, one file Spark wrote and one EW
    /// appended, each with its own range of <c>$.n</c>. Spark reads EW's rows as EW wrote them, and Iceberg Java's file
    /// pruning (<c>InclusiveMetricsEvaluator</c> on an <c>Expressions.extract</c> predicate) prunes EW's file by the
    /// variant bounds EW wrote for it, as it prunes Spark's; a file is kept only where a row matches.</para>
    /// <para>Spark 4.1 does not push <c>variant_get</c> down to Iceberg, and Java 1.12's own table scan cannot take an
    /// <c>extract</c> filter (it throws "Unsupported term" logging it), so the driver calls the evaluator directly, each
    /// file's bounds re-wrapped little-endian: Java 1.12 cannot parse a variant bound read from a manifest otherwise,
    /// Spark's or EW's ("Unsupported byte order: big endian").</para>
    /// <para>EW's planner keeps the same files.</para>
    /// </summary>
    [SkippableFact]
    public async Task JavaPrunesEwsVariantFiles_AndSparkReadsTheirRows()
    {
        IcebergSpark.Require();
        const string table = "vwrite";
        var id = new TableIdentifier(Namespace.Of("db"), table);

        var spark = IcebergSpark.VariantPlan(_warehouse, table, "v",
        [
            "CREATE TABLE {t} (id BIGINT, v VARIANT) USING iceberg TBLPROPERTIES ('format-version' = '3', " +
            "'write.parquet.shred-variants' = 'true')",
            "INSERT INTO {t} SELECT id, parse_json(concat('{\"n\":', CAST(id AS STRING), ',\"s\":\"spark', " +
            "CAST(id AS STRING), '\"}')) FROM range(1, 21) ORDER BY id",
        ], []);
        string sparkFile = Assert.Single(spark.GetProperty("files").EnumerateArray()).GetString()!;

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var icebergTable = new IcebergTable(catalog, id, catalog.Resolver);
        var expected = Enumerable.Range(100, 21).Select(i => (Id: (long)i, Json: $"{{\"n\":{i},\"s\":\"ew{i}\"}}")).ToList();
        var variants = new VariantArray.Builder();
        foreach (var (_, json) in expected)
        {
            var (metadata, value) = VariantJsonReader.Parse(json);
            variants.Append(new VariantReader(metadata, value).ToVariantValue());
        }
        var v = variants.Build(allocator: null);
        var ids = new Int64Array.Builder().AppendRange(expected.Select(e => e.Id)).Build();
        var batch = new RecordBatch(new Apache.Arrow.Schema(
            [new Field("id", A.Int64Type.Default, true), new Field("v", v.Data.DataType, true)], null), [ids, v], v.Length);
        var appended = await icebergTable.AppendAsync([batch]);
        string ewFile = Assert.Single(appended.AddedFiles).FilePath;

        (string Path, string Type, string Op, object Value, string[] Kept)[] filters =
        [
            ("$.n", "int", "=", 5, [sparkFile]),
            ("$.n", "int", "=", 110, [ewFile]),
            ("$.n", "long", ">", 19L, [sparkFile, ewFile]),
            ("$.n", "int", ">", 120, []),
            ("$.n", "int", "<", 1, []),
            ("$.s", "string", ">", "f", [sparkFile]),
            ("$.s", "string", "<", "f", [ewFile]),
        ];
        var after = IcebergSpark.VariantPlan(_warehouse, table, "v", [],
            filters.Select(f => (f.Path, f.Type, f.Op, f.Value)).ToList());

        var plans = after.GetProperty("plans").EnumerateArray().ToList();
        string Local(string path) => path.StartsWith("file:///", StringComparison.Ordinal) ? "file:/" + path.Substring("file:///".Length) : path;
        for (int i = 0; i < filters.Length; i++)
        {
            var kept = plans[i].GetProperty("files").EnumerateArray().Select(f => Local(f.GetString()!)).OrderBy(f => f).ToList();
            Assert.True(filters[i].Kept.Select(Local).OrderBy(f => f).SequenceEqual(kept),
                $"{filters[i].Op} {filters[i].Path} {filters[i].Value}: Java kept [{string.Join(", ", kept)}]");
            Assert.Equal(filters[i].Kept.Length > 0, plans[i].GetProperty("matching").GetInt64() > 0);

            // EW plans the same files with variant_get.
            var (path, type, op, value, _) = filters[i];
            var literal = value switch
            {
                int n => LiteralValue.Of(n),
                long n => LiteralValue.Of(n),
                string text => LiteralValue.Of(text),
                _ => throw new ArgumentException(value.GetType().Name),
            };
            var predicate = new ComparisonPredicate(
                Ex.Apply("variant_get", Ex.Ref("v"), Ex.Lit(path), Ex.Lit(type == "long" ? "bigint" : type)),
                op switch { "=" => ComparisonOperator.Equal, "<" => ComparisonOperator.LessThan, _ => ComparisonOperator.GreaterThan },
                new LiteralExpression(literal));
            var md = (await catalog.LoadTableAsync(id)).Metadata;
            var ewKept = (await new TableScan(md, catalog.Resolver).Filter(predicate).PlanFilesAsync()).Tasks
                .Select(t => Local(t.File.FilePath)).OrderBy(f => f).ToList();
            Assert.True(kept.SequenceEqual(ewKept), $"{op} {path} {value}: EW kept [{string.Join(", ", ewKept)}]");
        }

        var rows = after.GetProperty("rows").EnumerateArray()
            .Select(r => (Id: r.GetProperty("id").GetInt64(), Json: r.GetProperty("v").GetString()!))
            .Where(r => r.Id >= 100).ToList();
        Assert.Equal(expected, rows);
    }
}
