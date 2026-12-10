// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;

namespace EngineeredWood.DeltaLake.Table.Tests.Interop;

/// <summary>
/// SET / UNSET TBLPROPERTIES against Spark (#1147). Twin tables this library created get the same change from
/// <see cref="DeltaTable.AlterTablePropertiesAsync"/> and from Spark SQL, and must end with the same protocol,
/// configuration, schema and history parameters; the two refuse the same changes; and Spark reads and writes a
/// table this library altered.
/// </summary>
[Collection("Interop")]
public class AlterTablePropertiesInteropTests : IDisposable
{
    private readonly string _ours;
    private readonly string _theirs;

    public AlterTablePropertiesInteropTests()
    {
        string root = Path.Combine(Path.GetTempPath(), $"delta_alter_props_interop_{Guid.NewGuid():N}");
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
        .Field(new Field("id", Int64Type.Default, true))
        .Field(new Field("v", StringType.Default, true))
        .Build();

    private static readonly DeltaTableOptions Options = new() { CheckpointInterval = 0 };

    private static RecordBatch Rows(params long[] ids)
    {
        var id = new Int64Array.Builder();
        var v = new StringArray.Builder();
        foreach (long i in ids)
        {
            id.Append(i);
            v.Append($"v{i}");
        }
        return new RecordBatch(TableSchema, [id.Build(), v.Build()], ids.Length);
    }

    // Values that are generated or clock-derived, so twins never agree on them.
    private static readonly HashSet<string> Volatile = new(StringComparer.Ordinal)
    {
        "delta.inCommitTimestampEnablementTimestamp",
        "delta.rowTracking.materializedRowIdColumnName",
        "delta.rowTracking.materializedRowCommitVersionColumnName",
    };

    private async Task CreateTwinsAsync(IReadOnlyDictionary<string, string>? configuration = null)
    {
        foreach (string dir in new[] { _ours, _theirs })
        {
            await using var table = await DeltaTable.CreateAsync(
                new LocalTableFileSystem(dir), TableSchema, Options, configuration: configuration);
            await table.WriteAsync([Rows(1, 2)]);
        }
    }

    private static async Task<Snapshot.Snapshot> SnapshotAsync(string dir)
    {
        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(dir));
        return table.CurrentSnapshot;
    }

    private static void RequireDeltaSpark(int minMinor)
    {
        Spark.Require();
        // Spark.Version is "<pyspark>/<delta-spark>", e.g. "4.2.0/4.4.1".
        string version = Spark.Version ?? "";
        int slash = version.IndexOf('/');
        var parts = slash < 0 ? [] : version.Substring(slash + 1).Trim().Split('.');
        bool atLeast = parts.Length >= 2 && int.TryParse(parts[0], out int major)
            && int.TryParse(parts[1], out int minor) && (major > 4 || (major == 4 && minor >= minMinor));
        Skip.IfNot(atLeast, $"needs delta-spark 4.{minMinor}+; resolved {version}");
    }

    private static JsonElement Sql(string dir, params string[] statements) =>
        Spark.InvokeRaw("sql", new { path = dir, sql = statements });

    private static JsonElement SqlOk(string dir, params string[] statements)
    {
        var result = Sql(dir, statements);
        Assert.True(result.GetProperty("ok").GetBoolean(), Truncate(result.ToString()));
        return result;
    }

    private static string Truncate(string text) => text.Length <= 600 ? text : text.Substring(0, 600);

    private static string Error(JsonElement result)
    {
        Assert.False(result.GetProperty("ok").GetBoolean(), "Spark accepted what it was expected to refuse.");
        return result.GetProperty("error").GetString()!;
    }

    private static string SetStatement(IReadOnlyDictionary<string, string> set) =>
        "ALTER TABLE delta.`{path}` SET TBLPROPERTIES ("
        + string.Join(", ", set.Select(p => $"'{p.Key}' = '{p.Value}'")) + ")";

    private static Dictionary<string, string> Parse(string spec) =>
        spec.Split(';').Select(p => p.Split(['='], 2)).ToDictionary(p => p[0], p => p[1]);

    private static async Task AssertTwinsAgreeAsync(string dir1, string dir2)
    {
        var theirs = await SnapshotAsync(dir2);
        var ours = await SnapshotAsync(dir1);

        Assert.Equal((theirs.Protocol.MinReaderVersion, theirs.Protocol.MinWriterVersion),
            (ours.Protocol.MinReaderVersion, ours.Protocol.MinWriterVersion));
        Assert.Equal(Sorted(theirs.Protocol.ReaderFeatures), Sorted(ours.Protocol.ReaderFeatures));
        Assert.Equal(Sorted(theirs.Protocol.WriterFeatures), Sorted(ours.Protocol.WriterFeatures));

        Assert.Equal(Stable(theirs.Metadata.Configuration), Stable(ours.Metadata.Configuration));
        foreach (string key in Volatile)
        {
            Assert.Equal(theirs.Metadata.Configuration?.ContainsKey(key) ?? false,
                ours.Metadata.Configuration?.ContainsKey(key) ?? false);
        }

        string theirSchema = Normalized(theirs.Metadata.SchemaString);
        string ourSchema = Normalized(ours.Metadata.SchemaString);
        Assert.True(theirSchema == ourSchema, $"Spark: {theirSchema}\nEW:    {ourSchema}");

        // Spark writes an empty nested-ids map on every field of an IcebergCompatV2 table; EW writes one only where
        // there are ids, as delta-kernel does (ColumnMapping.AssignNestedIds). Physical names a twin's CREATE drew at
        // random differ between twins.
        static string Normalized(string schema) =>
            System.Text.RegularExpressions.Regex.Replace(
                schema.Replace(",\"delta.columnMapping.nested.ids\":{}", ""), "col-[0-9a-f]{32}", "col-*");

        static string[]? Sorted(IReadOnlyCollection<string>? features) =>
            features?.OrderBy(f => f, StringComparer.Ordinal).ToArray();

        static SortedDictionary<string, string> Stable(IReadOnlyDictionary<string, string>? configuration) =>
            new((configuration ?? new Dictionary<string, string>())
                .Where(p => !Volatile.Contains(p.Key))
                .ToDictionary(p => p.Key, p => p.Value), StringComparer.Ordinal);
    }

    // The operation and parameters of the newest commit, as Spark's DESCRIBE HISTORY renders them.
    private static (string Operation, Dictionary<string, string> Parameters) LastHistory(string dir)
    {
        var result = SqlOk(dir, "DESCRIBE HISTORY delta.`{path}` LIMIT 1");
        var row = result.GetProperty("statements")[0].GetProperty("rows")[0];
        var parameters = row.GetProperty("operationParameters").EnumerateObject()
            .ToDictionary(p => p.Name, p => p.Value.ToString());
        return (row.GetProperty("operation").GetString()!, parameters);
    }

    /// <summary>
    /// The same SET leaves both twins with the same protocol, configuration and schema, and the same history.
    /// </summary>
    [SkippableTheory]
    [InlineData("delta.enableDeletionVectors=true")]
    [InlineData("delta.ENABLECHANGEDATAFEED=true")]
    [InlineData("delta.enableTypeWidening=true")]
    [InlineData("delta.checkpointPolicy=v2")]
    [InlineData("delta.enableInCommitTimestamps=true")]
    [InlineData("delta.appendOnly=true")]
    [InlineData("delta.logRetentionDuration=interval 9 days;mine=1")]
    [InlineData("delta.universalFormat.config.iceberg.Write.Thing=x")]
    [InlineData("delta.feature.changeDataFeed=supported")]
    [InlineData("delta.minWriterVersion=4")]
    [InlineData("delta.minWriterVersion=7")]
    [InlineData("delta.columnMapping.mode=name")]
    [InlineData("delta.columnMapping.mode=name;delta.enableIcebergCompatV2=true")]
    [InlineData("delta.enableDeletionVectors=true;delta.columnMapping.mode=name")]
    public async Task Set_LeavesWhatSparkLeaves(string spec)
    {
        Spark.Require();
        await CreateTwinsAsync();
        var set = Parse(spec);

        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_ours), Options))
            await table.AlterTablePropertiesAsync(set);
        SqlOk(_theirs, SetStatement(set));

        await AssertTwinsAgreeAsync(_ours, _theirs);

        var ours = LastHistory(_ours);
        var theirs = LastHistory(_theirs);
        Assert.Equal(theirs.Operation, ours.Operation);
        Assert.Equal(
            JsonDocument.Parse(theirs.Parameters["properties"]).RootElement.EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetString()),
            JsonDocument.Parse(ours.Parameters["properties"]).RootElement.EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetString()));
    }

    /// <summary>The same UNSET, IF EXISTS of a key neither has included, leaves the same table and history.</summary>
    [SkippableFact]
    public async Task Unset_LeavesWhatSparkLeaves()
    {
        Spark.Require();
        await CreateTwinsAsync(new Dictionary<string, string>
        {
            ["mine"] = "1",
            ["delta.enableChangeDataFeed"] = "true",
            ["delta.logRetentionDuration"] = "interval 30 days",
        });

        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_ours), Options))
            await table.AlterTablePropertiesAsync(null, ["mine", "delta.enableChangeDataFeed", "nothere"], ifExists: true);
        SqlOk(_theirs, "ALTER TABLE delta.`{path}` UNSET TBLPROPERTIES IF EXISTS ('mine', 'delta.enableChangeDataFeed', 'nothere')");

        await AssertTwinsAgreeAsync(_ours, _theirs);
        Assert.Equal((await SnapshotAsync(_theirs)).Version, (await SnapshotAsync(_ours)).Version);

        var ours = LastHistory(_ours);
        var theirs = LastHistory(_theirs);
        Assert.Equal(theirs.Operation, ours.Operation);
        Assert.Equal(theirs.Parameters["ifExists"], ours.Parameters["ifExists"]);
        Assert.Equal(
            JsonDocument.Parse(theirs.Parameters["properties"]).RootElement.EnumerateArray().Select(e => e.GetString()),
            JsonDocument.Parse(ours.Parameters["properties"]).RootElement.EnumerateArray().Select(e => e.GetString()));
    }

    /// <summary>
    /// Turning IcebergCompatV2 off on a UniForm table also drops iceberg from the enabled formats, on both sides.
    /// </summary>
    [SkippableFact]
    public async Task TurningIcebergCompatV2Off_LeavesWhatSparkLeaves()
    {
        Spark.Require();
        await CreateTwinsAsync(new Dictionary<string, string>
        {
            ["delta.columnMapping.mode"] = "name",
            ["delta.enableIcebergCompatV2"] = "true",
        });

        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_ours), Options))
            await table.AlterTablePropertiesAsync(null, ["delta.enableIcebergCompatV2"]);
        SqlOk(_theirs, "ALTER TABLE delta.`{path}` UNSET TBLPROPERTIES ('delta.enableIcebergCompatV2')");

        await AssertTwinsAgreeAsync(_ours, _theirs);
    }

    /// <summary>What Spark refuses on an existing table, this library refuses too.</summary>
    [SkippableTheory]
    [InlineData("delta.columnMapping.mode=id", DeltaTableErrorCodes.UnsupportedColumnMappingModeChange,
        "DELTA_UNSUPPORTED_COLUMN_MAPPING_MODE_CHANGE")]
    [InlineData("delta.enableIcebergCompatV2=true", DeltaErrorCodes.IcebergCompatViolation,
        "DELTA_ICEBERG_COMPAT_VIOLATION")]
    [InlineData("delta.columnMapping.mode=name;delta.enableIcebergCompatV1=true;delta.enableIcebergCompatV2=true",
        DeltaErrorCodes.IcebergCompatViolation, "DELTA_ICEBERG_COMPAT_VIOLATION")]
    [InlineData("delta.constraints.c=id > 0", DeltaTableErrorCodes.UseAddConstraints, "DELTA_ADD_CONSTRAINTS")]
    // delta-spark 4.0.0 accepts a log retention below the deleted-file retention; 4.3.1 and 4.4.1 refuse it.
    [InlineData("delta.logRetentionDuration=interval 2 days", DeltaTableErrorCodes.LogRetentionBelowDeletedFileRetention,
        "needs to be greater than or equal to delta.deletedFileRetentionDuration", 3)]
    [InlineData("delta.feature.clustering=supported", DeltaTableErrorCodes.AlterClusteringFeatureViaProperty,
        "DELTA_ALTER_TABLE_SET_CLUSTERING_TABLE_FEATURE_NOT_ALLOWED")]
    public async Task Refusals_MatchSpark(string spec, string ourCode, string sparkText, int sparkMinMinor = 0)
    {
        RequireDeltaSpark(sparkMinMinor);
        await CreateTwinsAsync();
        var set = Parse(spec);

        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_ours), Options))
        {
            var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await table.AlterTablePropertiesAsync(set));
            Assert.Equal(ourCode, ex.ErrorCode);
        }
        Assert.Contains(sparkText, Error(Sql(_theirs, SetStatement(set))));
    }

    /// <summary>delta-spark 4.4 refuses turning IcebergCompatV3 off (4.3.1 enforces none of V3's checks).</summary>
    [SkippableFact]
    public async Task TurningIcebergCompatV3Off_IsRefusedAsSparkRefusesIt()
    {
        RequireDeltaSpark(4);
        await CreateTwinsAsync(new Dictionary<string, string> { ["delta.enableIcebergCompatV3"] = "true" });

        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_ours), Options))
        {
            var ex = await Assert.ThrowsAsync<DeltaFormatException>(
                async () => await table.AlterTablePropertiesAsync(null, ["delta.enableIcebergCompatV3"]));
            Assert.Equal(DeltaErrorCodes.IcebergCompatViolation, ex.ErrorCode);
        }
        Assert.Contains("IcebergCompat cannot be disabled",
            Error(Sql(_theirs, "ALTER TABLE delta.`{path}` UNSET TBLPROPERTIES ('delta.enableIcebergCompatV3')")));
    }

    /// <summary>
    /// A table this library turned column mapping on for is one Spark reads, rows written before and after, and
    /// writes through.
    /// </summary>
    [SkippableFact]
    public async Task SparkReadsAndWritesATableEwMapped()
    {
        Spark.Require();
        await using (var table = await DeltaTable.CreateAsync(new LocalTableFileSystem(_ours), TableSchema, Options))
        {
            await table.WriteAsync([Rows(1, 2)]);
            await table.AlterTablePropertiesAsync(new Dictionary<string, string>
            {
                ["delta.columnMapping.mode"] = "name",
                ["delta.enableDeletionVectors"] = "true",
            });
            await table.WriteAsync([Rows(3)]);
            await table.RenameColumnAsync("v", "w");
        }

        var result = SqlOk(_ours,
            "INSERT INTO delta.`{path}` VALUES (4, 'v4')",
            "DELETE FROM delta.`{path}` WHERE id = 1");
        var ids = result.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("id").GetInt64()).OrderBy(x => x);
        Assert.Equal([2L, 3L, 4L], ids);
        var ws = result.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("w").GetString()).OrderBy(x => x);
        Assert.Equal(["v2", "v3", "v4"], ws);

        await using var reopened = await DeltaTable.OpenAsync(new LocalTableFileSystem(_ours), Options);
        var ours = new List<long>();
        await foreach (var batch in reopened.ReadAllAsync())
        {
            var column = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
            for (int i = 0; i < column.Length; i++)
                ours.Add(column.GetValue(i)!.Value);
        }
        Assert.Equal([2L, 3L, 4L], ours.OrderBy(x => x));
    }
}
