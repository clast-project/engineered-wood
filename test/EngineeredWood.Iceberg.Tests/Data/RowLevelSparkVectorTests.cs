// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <para><see cref="IcebergTable.DeleteAsync"/> and <see cref="IcebergTable.UpdateAsync"/> replay the DELETEs and
/// UPDATEs Spark 4.1 with Iceberg 1.12 ran in <c>TestData/row-level/spark_row_level_probe.py</c> (#1107): v2 and v3,
/// copy-on-write and merge-on-read, on a table of three files A {1, 2, 3}, B {10, 11} and C {20, 21, 22}. After each
/// step the new snapshot's operation and summary (without the engine's identity and byte sizes), the table's
/// <c>next-row-id</c>, and its rows with their lineage are Spark's.</para>
/// <para>The steps cover a filter no file may match (an empty commit), one only statistics rule out, a whole file (which a
/// DELETE removes without reading it), a whole file plus part of another, and the rest of a file piece by piece.</para>
/// </summary>
public sealed class RowLevelSparkVectorTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-rowlevel-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public RowLevelSparkVectorTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    public static TheoryData<int, string, string> Scenarios()
    {
        var data = new TheoryData<int, string, string>();
        foreach (var scenario in Vectors().RootElement.GetProperty("scenarios").EnumerateArray())
            data.Add(scenario.GetProperty("format_version").GetInt32(), scenario.GetProperty("mode").GetString()!, scenario.GetProperty("command").GetString()!);
        return data;
    }

    [Theory]
    [MemberData(nameof(Scenarios))]
    public async Task EachStepCommitsWhatSparkCommitted(int formatVersion, string mode, string command)
    {
        var scenario = Vectors().RootElement.GetProperty("scenarios").EnumerateArray().Single(s =>
            s.GetProperty("format_version").GetInt32() == formatVersion && s.GetProperty("mode").GetString() == mode
            && s.GetProperty("command").GetString() == command);

        // The mode comes from the table's properties, as Spark's does.
        var properties = TestCatalogs.FormatVersion(formatVersion).ToDictionary(kv => kv.Key, kv => kv.Value);
        properties["write.delete.mode"] = mode;
        properties["write.update.mode"] = mode;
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
                var filter = Filter(name);
                var expectedMode = mode == "copy-on-write" ? RowDeleteMode.CopyOnWrite : RowDeleteMode.DeletionVector;
                var result = command == "DELETE"
                    ? await table.DeleteAsync(filter)
                    : await table.UpdateAsync(filter, [("v", Concat(new UnboundReference("v"), "!"))]);
                Assert.Equal(expectedMode, result.Mode);
            }

            var metadata = (await table.LoadAsync()).Metadata;
            var snapshot = metadata.Snapshots.Single(s => s.SnapshotId == metadata.CurrentSnapshotId);
            var expected = step.GetProperty("summary").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetString()!);
            var actual = snapshot.Summary.Where(kv => expected.ContainsKey(kv.Key) || !Ignored(kv.Key))
                .ToDictionary(kv => kv.Key, kv => kv.Value);
            Assert.Equal(step.GetProperty("operation").GetString(), snapshot.Summary["operation"]);
            Assert.Equal(Show(expected), Show(actual));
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

    /// <summary>The probe's WHERE clause of each step.</summary>
    private static Predicate Filter(string step) => step switch
    {
        "matches-nothing" => IcebergExpressions.Equal("id", 99L),
        "matches-nothing-by-stats-only" => IcebergExpressions.Equal("v", "zzz"),
        "whole-file-B" => IcebergExpressions.And(
            IcebergExpressions.GreaterThanOrEqual("id", 10L), IcebergExpressions.LessThanOrEqual("id", 11L)),
        "whole-C-and-part-of-A" => IcebergExpressions.Or(
            IcebergExpressions.GreaterThanOrEqual("id", 20L), IcebergExpressions.Equal("id", 2L)),
        "part-of-A-again" => IcebergExpressions.Equal("id", 3L),
        "rest-of-A" => IcebergExpressions.Equal("id", 1L),
        _ => throw new ArgumentException(step),
    };

    internal static Expression Concat(Expression value, string suffix) =>
        new FunctionCall("concat", [value, new LiteralExpression(LiteralValue.Of(suffix))]);

    // Keys Spark's summaries carry that the vectors leave out: the engine's identity, and byte sizes.
    private static bool Ignored(string key) => key is "added-files-size" or "removed-files-size" or "total-files-size"
        or "engine-name" or "engine-version" or "iceberg-version" or "app-id" or "app-name" or "spark.app.id"
        or "created-by";

    private static string Show(Dictionary<string, string> summary) =>
        string.Join("\n", summary.OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key}={kv.Value}"));

    private static JsonDocument Vectors() =>
        JsonDocument.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "TestData", "row-level", "spark-row-level-vectors.json")));
}
