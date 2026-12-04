// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <para><see cref="IcebergTable.MergeAsync"/> replays the MERGEs Spark 4.1 with Iceberg 1.12 ran in
/// <c>TestData/row-level/spark_merge_probe.py</c> (#1108): v2 and v3, copy-on-write and merge-on-read, on a table of
/// three files A {1, 2, 3}, B {10, 11} and C {20, 21, 22}. After each step the new snapshot's operation and summary
/// (without the engine's identity and byte sizes), the table's <c>next-row-id</c>, and its rows with their lineage are
/// Spark's.</para>
/// <para>The steps cover a source no row matches (an empty overwrite), an upsert, a conditional delete beside an update,
/// not-matched-by-source delete and update, an insert-only MERGE (an append) and a delete-only one. Each changes a row in
/// every file it reads, so Spark's copy-on-write rewrites the files EW does.</para>
/// </summary>
public sealed class MergeSparkVectorTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-merge-vec-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public MergeSparkVectorTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    public static TheoryData<int, string> Scenarios()
    {
        var data = new TheoryData<int, string>();
        foreach (var scenario in Vectors().RootElement.GetProperty("scenarios").EnumerateArray())
            data.Add(scenario.GetProperty("format_version").GetInt32(), scenario.GetProperty("mode").GetString()!);
        return data;
    }

    [Theory]
    [MemberData(nameof(Scenarios))]
    public async Task EachStepCommitsWhatSparkCommitted(int formatVersion, string mode)
    {
        var scenario = Vectors().RootElement.GetProperty("scenarios").EnumerateArray().Single(s =>
            s.GetProperty("format_version").GetInt32() == formatVersion && s.GetProperty("mode").GetString() == mode);

        // The mode comes from the table's properties, as Spark's does.
        var properties = TestCatalogs.FormatVersion(formatVersion).ToDictionary(kv => kv.Key, kv => kv.Value);
        properties["write.merge.mode"] = mode;
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(), PartitionSpec.Unpartitioned, properties: properties);
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        foreach (long[] ids in new[] { new long[] { 1, 2, 3 }, [10, 11], [20, 21, 22] })
            await table.AppendAsync([RowLevelRows.Batch(ids.Select(i => (i, (string?)("v" + i), (int?)null)))]);

        foreach (var step in scenario.GetProperty("steps").EnumerateArray())
        {
            string name = step.GetProperty("step").GetString()!;
            if (name != "setup")
            {
                var expectedMode = mode == "copy-on-write" ? RowDeleteMode.CopyOnWrite : RowDeleteMode.DeletionVector;
                var source = step.GetProperty("source").EnumerateArray()
                    .Select(r => (r[0].GetInt64(), (string?)r[1].GetString(), (int?)null));
                var result = await table.MergeAsync([RowLevelRows.Batch(source)], Options(name));
                Assert.Equal(expectedMode, result.Mode);

                // Spark records its MERGE metrics in the summary as spark.merge-into.*; EW, not being Spark, writes no
                // spark.* keys, and returns the same counts as MergeMetrics.
                var sparkMetrics = step.GetProperty("summary").EnumerateObject()
                    .Where(p => p.Name.StartsWith(SparkMetricPrefix, StringComparison.Ordinal))
                    .ToDictionary(p => p.Name.Substring(SparkMetricPrefix.Length), p => p.Value.GetString()!);
                if (sparkMetrics.Count > 0)
                    Assert.Equal(Show(sparkMetrics), Show(Metrics(result.Metrics)));
            }

            var metadata = (await table.LoadAsync()).Metadata;
            var snapshot = metadata.Snapshots.Single(s => s.SnapshotId == metadata.CurrentSnapshotId);
            var expected = step.GetProperty("summary").EnumerateObject()
                .Where(p => !p.Name.StartsWith(SparkMetricPrefix, StringComparison.Ordinal))
                .ToDictionary(p => p.Name, p => p.Value.GetString()!);
            var actual = snapshot.Summary.Where(kv => expected.ContainsKey(kv.Key) || !Ignored(kv.Key))
                .ToDictionary(kv => kv.Key, kv => kv.Value);
            Assert.Equal(step.GetProperty("operation").GetString(), snapshot.Summary["operation"]);
            Assert.Equal(name + ": " + Show(expected), name + ": " + Show(actual));
            if (formatVersion >= 3)
                Assert.Equal(step.GetProperty("next_row_id").GetInt64(), metadata.NextRowId);

            var rows = await RowLevelRows.ReadAsync(metadata, _catalog.Resolver, lineage: formatVersion >= 3);
            var expectedRows = step.GetProperty("rows").EnumerateArray().Select(r => RowLevelRows.Show(
                r.GetProperty("id").GetInt64(), r.GetProperty("v").GetString(), null,
                formatVersion >= 3 ? r.GetProperty("_row_id").GetInt64() : null,
                formatVersion >= 3 ? r.GetProperty("_last_updated_sequence_number").GetInt64() : null));
            Assert.Equal(expectedRows, rows);
        }
    }

    /// <summary>The probe's clauses of each step, after <c>MERGE INTO t USING s ON t.id = s.id</c>.</summary>
    private static MergeOptions Options(string step) => step switch
    {
        "matches-nothing" => new() { Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("v", Concat(T("v"), "!")))] },
        "upsert-into-B" => new()
        {
            Keys = ["id"],
            WhenMatched = [MergeAction.UpdateSet(("v", Concat(T("v"), "!")))],
            WhenNotMatched = [MergeAction.Insert],
        },
        "delete-in-A-update-in-C" => new()
        {
            Keys = ["id"],
            WhenMatched =
            [
                MergeAction.Delete.When(X.Equal(S("v"), Lit("d"))),
                MergeAction.UpdateSet(("v", S("v"))),
            ],
        },
        "not-matched-by-source" => new()
        {
            Keys = ["id"],
            WhenMatched = [MergeAction.UpdateSet(("v", S("v")))],
            WhenNotMatchedBySource =
            [
                MergeAction.Delete.When(X.GreaterThanOrEqual(T("id"), new LiteralExpression(LiteralValue.Of(20L)))),
                MergeAction.UpdateSet(("v", Concat(T("v"), "?"))),
            ],
        },
        "insert-only" => new() { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] },
        "delete-only" => new() { Keys = ["id"], WhenMatched = [MergeAction.Delete] },
        _ => throw new ArgumentException(step),
    };

    private const string SparkMetricPrefix = "spark.merge-into.";

    /// <summary>The metrics under the names Spark's summary gives them.</summary>
    private static Dictionary<string, string> Metrics(MergeMetrics m) => new()
    {
        ["num-target-rows-copied"] = m.NumTargetRowsCopied.ToString(),
        ["num-target-rows-deleted"] = m.NumTargetRowsDeleted.ToString(),
        ["num-target-rows-inserted"] = m.NumTargetRowsInserted.ToString(),
        ["num-target-rows-matched-deleted"] = m.NumTargetRowsMatchedDeleted.ToString(),
        ["num-target-rows-matched-updated"] = m.NumTargetRowsMatchedUpdated.ToString(),
        ["num-target-rows-not-matched-by-source-deleted"] = m.NumTargetRowsNotMatchedBySourceDeleted.ToString(),
        ["num-target-rows-not-matched-by-source-updated"] = m.NumTargetRowsNotMatchedBySourceUpdated.ToString(),
        ["num-target-rows-updated"] = m.NumTargetRowsUpdated.ToString(),
    };

    private static Expression T(string column) => UnboundReference.FromParts(["target", column]);

    private static Expression S(string column) => UnboundReference.FromParts(["source", column]);

    private static Expression Lit(string value) => new LiteralExpression(LiteralValue.Of(value));

    internal static Expression Concat(Expression value, string suffix) =>
        new FunctionCall("concat", [value, new LiteralExpression(LiteralValue.Of(suffix))]);

    // Keys Spark's summaries carry that the vectors leave out: the engine's identity, and byte sizes.
    private static bool Ignored(string key) => key is "added-files-size" or "removed-files-size" or "total-files-size"
        or "engine-name" or "engine-version" or "iceberg-version" or "app-id" or "app-name" or "spark.app.id"
        or "created-by";

    private static string Show(Dictionary<string, string> summary) =>
        string.Join("\n", summary.OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key}={kv.Value}"));

    private static JsonDocument Vectors() =>
        JsonDocument.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "TestData", "row-level", "spark-merge-vectors.json")));
}
