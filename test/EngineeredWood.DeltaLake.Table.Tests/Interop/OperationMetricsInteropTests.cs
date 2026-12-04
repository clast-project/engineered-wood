// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Expressions;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using Ex = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.DeltaLake.Table.Tests.Interop;

/// <summary>
/// <c>commitInfo.operationMetrics</c> of a DELETE, UPDATE and MERGE against Spark's (#577). Twin tables get the
/// same operation, one from this library and one from Spark SQL, and every metric this library records must be
/// one Spark records for that operation. Row counts, removed files and deletion vectors must have the same
/// value. Added files, change files and bytes are compared only as zero or not: they describe the files each
/// writer chose to write, and this library writes one per rewritten file where Spark writes one per task.
/// <see cref="OperationMetricsTests"/> pins those against this library's own commits.
/// </summary>
[Collection("Interop")]
public class OperationMetricsInteropTests : IDisposable
{
    private readonly string _ours;
    private readonly string _theirs;

    public OperationMetricsInteropTests()
    {
        string root = Path.Combine(Path.GetTempPath(), $"delta_opmetrics_interop_{Guid.NewGuid():N}");
        _ours = Path.Combine(root, "ours");
        _theirs = Path.Combine(root, "theirs");
        Directory.CreateDirectory(_ours);
        Directory.CreateDirectory(_theirs);
    }

    public void Dispose()
    {
        GC.SuppressFinalize(this);
        string root = Path.GetDirectoryName(_ours)!;
        if (Directory.Exists(root))
        {
            try { Directory.Delete(root, recursive: true); } catch { }
        }
    }

    private static readonly Apache.Arrow.Schema TableSchema = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field("value", StringType.Default, true))
        .Build();

    private static RecordBatch Rows(params (long Id, string Value)[] rows)
    {
        var id = new Int64Array.Builder();
        var value = new StringArray.Builder();
        foreach (var (i, v) in rows)
        {
            id.Append(i);
            value.Append(v);
        }
        return new RecordBatch(TableSchema, [id.Build(), value.Build()], rows.Length);
    }

    /// <summary>Two identical tables of two files each: (1, 2, 3) and (4, 5). With
    /// <paramref name="existingVectors"/> rows 1 and 4 are then deleted, so each file already has a deletion vector
    /// for the operation under test to replace (or to remove with its file) (#703).</summary>
    private async Task CreateTwinsAsync(bool deletionVectors, bool changeDataFeed = false, bool existingVectors = false)
    {
        var configuration = new Dictionary<string, string>();
        if (changeDataFeed)
            configuration["delta.enableChangeDataFeed"] = "true";
        foreach (string dir in new[] { _ours, _theirs })
        {
            await using var table = await DeltaTable.CreateAsync(
                new LocalTableFileSystem(dir), TableSchema, enableDeletionVectors: deletionVectors,
                configuration: configuration);
            await table.WriteAsync([Rows((1, "a"), (2, "b"), (3, "c"))]);
            await table.WriteAsync([Rows((4, "d"), (5, "e"))]);
            if (existingVectors)
            {
                await table.DeleteAsync(Ex.Equal("id", 1L), RowDeleteMode.DeletionVector);
                await table.DeleteAsync(Ex.Equal("id", 4L), RowDeleteMode.DeletionVector);
            }
        }
    }

    private async Task<IReadOnlyDictionary<string, string>> OurMetricsAsync(long version)
    {
        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_ours));
        await foreach (var entry in table.GetHistoryAsync())
        {
            if (entry.Version == version)
                return entry.OperationMetrics ?? throw new InvalidOperationException($"v{version} has no metrics.");
        }
        throw new InvalidOperationException($"No version {version}.");
    }

    /// <summary>Runs Spark's statement on its twin and returns that commit's operationMetrics.</summary>
    private Dictionary<string, string> TheirMetrics(string sql, long version)
    {
        var result = Spark.Invoke("sql", new
        {
            path = _theirs,
            sql = new[] { sql, "DESCRIBE HISTORY delta.`{path}`" },
        });
        foreach (var row in result.GetProperty("statements")[1].GetProperty("rows").EnumerateArray())
        {
            if (row.GetProperty("version").GetInt64() != version)
                continue;
            return row.GetProperty("operationMetrics").EnumerateObject()
                .ToDictionary(p => p.Name, p => p.Value.ValueKind == JsonValueKind.String
                    ? p.Value.GetString()!
                    : p.Value.GetRawText());
        }
        throw new InvalidOperationException($"Spark's history has no version {version}.");
    }

    /// <param name="unsetBySpark">Keys Spark records but never sets for this operation, so its value is the
    /// metric's default of 0 whatever happened. Ours must still be a key Spark records.</param>
    private static void AssertMatchesSpark(
        IReadOnlyDictionary<string, string> ours, IReadOnlyDictionary<string, string> theirs,
        params string[] unsetBySpark)
    {
        Assert.NotEmpty(ours);
        // Every mismatch at once, so one run against Spark shows the whole difference.
        var mismatches = new List<string>();
        foreach (var (key, value) in ours)
        {
            if (!theirs.TryGetValue(key, out string? sparks))
                mismatches.Add($"Spark records no '{key}'");
            else if (unsetBySpark.Contains(key) ? sparks != "0"
                : DependsOnFileLayout(key) ? value == "0" != (sparks == "0")
                : value != sparks)
                mismatches.Add($"{key}: ours {value}, Spark's {sparks}");
        }
        Assert.True(mismatches.Count == 0, string.Join("; ", mismatches)
            + $". Spark's metrics: {string.Join(", ", theirs.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => $"{p.Key}={p.Value}"))}");
    }

    private static bool DependsOnFileLayout(string key) =>
        key.Contains("Bytes")
        || key.Contains("ChangeFiles")
        || key is "numAddedFiles" or "numTargetFilesAdded";

    [SkippableTheory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ADelete_RecordsSparksMetrics(bool deletionVectors, bool existingVectors)
    {
        Spark.Require();
        await CreateTwinsAsync(deletionVectors, changeDataFeed: !deletionVectors, existingVectors);

        long version;
        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_ours)))
            (_, version) = await table.DeleteAsync(Ex.In("id", LiteralValue.Of(2L), LiteralValue.Of(4L), LiteralValue.Of(5L)));

        // Spark's deletion-vector DELETE (DeleteCommand.performDelete, delta-spark 4.0.0) sets the row, vector and
        // removed-file counts and nothing else, so numRemovedBytes stays 0 even for the file (4, 5) it removes
        // whole. Its copy-on-write and metadata-only paths do set it, and this library reports the bytes in
        // both modes.
        AssertMatchesSpark(
            await OurMetricsAsync(version),
            TheirMetrics("DELETE FROM delta.`{path}` WHERE id IN (2, 4, 5)", version),
            unsetBySpark: deletionVectors ? ["numRemovedBytes"] : []);
    }

    /// <summary>With deletion vectors the file keeps its unchanged rows (#704): the vector masks the updated row 3 and
    /// its post-image goes to a new file, so the file stays in the table and no row is copied. The metrics still
    /// count it as removed: unlike its DELETE and MERGE, Spark's deletion-vector UPDATE reports the masked file in
    /// <c>numRemovedFiles</c> and <c>numRemovedBytes</c>, and so does this library.</summary>
    [SkippableTheory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task AnUpdate_RecordsSparksMetrics(bool deletionVectors, bool existingVectors)
    {
        Spark.Require();
        await CreateTwinsAsync(deletionVectors, changeDataFeed: true, existingVectors);

        long version;
        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_ours)))
        {
            (_, version) = await table.UpdateAsync(Ex.Equal("id", 3L), batch =>
            {
                var values = new StringArray.Builder();
                for (int i = 0; i < batch.Length; i++)
                    values.Append("x");
                return new RecordBatch(batch.Schema, [batch.Column(0), values.Build()], batch.Length);
            });
        }

        AssertMatchesSpark(
            await OurMetricsAsync(version),
            TheirMetrics("UPDATE delta.`{path}` SET value = 'x' WHERE id = 3", version));
    }

    /// <summary>With deletion vectors both files keep their unchanged rows (#574): the vector masks the updated row 2
    /// in the one and the deleted row 5 in the other, so no file is removed and no row copied.</summary>
    [SkippableTheory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task AMerge_RecordsSparksMetrics(bool deletionVectors, bool existingVectors)
    {
        Spark.Require();
        await CreateTwinsAsync(deletionVectors, changeDataFeed: true, existingVectors);

        long version;
        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_ours)))
        {
            (_, version) = await table.MergeAsync([Rows((2, "B"), (6, "f"))], new MergeOptions
            {
                Keys = ["id"],
                WhenMatched = [MergeAction.Update],
                WhenNotMatched = [MergeAction.Insert],
                WhenNotMatchedBySource = [MergeAction.Delete.When(Ex.Equal(
                    UnboundReference.FromParts(["target", "id"]), Ex.Lit(LiteralValue.Of(5L))))],
            });
        }

        AssertMatchesSpark(
            await OurMetricsAsync(version),
            TheirMetrics(
                "MERGE INTO delta.`{path}` t USING (SELECT * FROM VALUES (2L, 'B'), (6L, 'f') AS s(id, value)) s "
                + "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT * "
                + "WHEN NOT MATCHED BY SOURCE AND t.id = 5 THEN DELETE",
                version));
    }
}
