// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;

namespace EngineeredWood.DeltaLake.Table.Tests.Interop;

/// <summary>
/// Table properties at creation against Spark's <c>CREATE TABLE ... TBLPROPERTIES</c> (#1149). Twin tables, one from
/// <see cref="DeltaTable.CreateAsync"/> and one from Spark SQL, are given the same properties in the same spellings
/// and must store the same configuration and description and declare the same protocol; and the two refuse the same
/// configurations.
/// </summary>
[Collection("Interop")]
public class CreateTablePropertyKeysInteropTests : IDisposable
{
    private readonly string _ours;
    private readonly string _theirs;

    public CreateTablePropertyKeysInteropTests()
    {
        string root = Path.Combine(Path.GetTempPath(), $"delta_create_keys_interop_{Guid.NewGuid():N}");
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

    // Keys given in order, so a spec can name two spellings of one key.
    private static List<KeyValuePair<string, string>> Parse(string spec) =>
        spec.Split(';').Select(p => p.Split(['='], 2)).Select(p => new KeyValuePair<string, string>(p[0], p[1])).ToList();

    private static string CreateStatement(IEnumerable<KeyValuePair<string, string>> properties) =>
        "CREATE TABLE delta.`{path}` (id BIGINT, v STRING) USING delta TBLPROPERTIES ("
        + string.Join(", ", properties.Select(p => $"'{p.Key}' = '{p.Value}'")) + ")";

    private static JsonElement Sql(string dir, params string[] statements) =>
        Spark.InvokeRaw("sql", new { path = dir, sql = statements });

    private static void SqlOk(string dir, params string[] statements)
    {
        var result = Sql(dir, statements);
        Assert.True(result.GetProperty("ok").GetBoolean(), Truncate(result.ToString()));
    }

    private static string Truncate(string text) => text.Length <= 600 ? text : text.Substring(0, 600);

    private static string Error(JsonElement result)
    {
        Assert.False(result.GetProperty("ok").GetBoolean(), "Spark accepted what it was expected to refuse.");
        return result.GetProperty("error").GetString()!;
    }

    private Task<DeltaTable> CreateOursAsync(IEnumerable<KeyValuePair<string, string>> properties) =>
        DeltaTable.CreateAsync(
            new LocalTableFileSystem(_ours), TableSchema, Options,
            configuration: properties.ToDictionary(p => p.Key, p => p.Value)).AsTask();

    private static async Task<Snapshot.Snapshot> SnapshotAsync(string dir)
    {
        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(dir));
        return table.CurrentSnapshot;
    }

    // "<pyspark>/<delta-spark>", e.g. "4.2.0/4.4.1": whether delta-spark is at least 4.<minMinor>.
    private static bool DeltaSparkAtLeast(int minMinor)
    {
        string version = Spark.Version ?? "";
        int slash = version.IndexOf('/');
        var parts = slash < 0 ? [] : version.Substring(slash + 1).Trim().Split('.');
        return parts.Length >= 2 && int.TryParse(parts[0], out int major)
            && int.TryParse(parts[1], out int minor) && (major > 4 || (major == 4 && minor >= minMinor));
    }

    /// <summary>The same properties, in the same spellings, make the same table on both sides.</summary>
    [SkippableTheory]
    [InlineData("DELTA.ENABLEDELETIONVECTORS=true")]
    [InlineData("delta.enablechangedatafeed=true;DELTA.LOGRETENTIONDURATION=interval 40 days")]
    [InlineData("Delta.EnableInCommitTimestamps=true")]
    [InlineData("delta.Universalformat.Config.Iceberg.Write.Thing=x;MyKey=v")]
    [InlineData("delta.feature.ChangeDataFeed=supported")]
    [InlineData("comment=the table;mine=1")]
    [InlineData("COMMENT=kept as a property")]
    [InlineData("delta.logRetentionDuration=interval 2 days;delta.DeletedFileRetentionDuration=interval 1 day")]
    public async Task Create_LeavesWhatSparkLeaves(string spec)
    {
        Spark.Require();
        var properties = Parse(spec);

        await using (await CreateOursAsync(properties)) { }
        SqlOk(_theirs, CreateStatement(properties));

        var theirs = await SnapshotAsync(_theirs);
        var ours = await SnapshotAsync(_ours);

        Assert.Equal((theirs.Protocol.MinReaderVersion, theirs.Protocol.MinWriterVersion),
            (ours.Protocol.MinReaderVersion, ours.Protocol.MinWriterVersion));
        Assert.Equal(Sorted(theirs.Protocol.ReaderFeatures), Sorted(ours.Protocol.ReaderFeatures));
        Assert.Equal(Sorted(theirs.Protocol.WriterFeatures), Sorted(ours.Protocol.WriterFeatures));
        Assert.Equal(Stable(theirs.Metadata.Configuration), Stable(ours.Metadata.Configuration));
        Assert.Equal(theirs.Metadata.Description, ours.Metadata.Description);

        static string[]? Sorted(IReadOnlyCollection<string>? features) =>
            features?.OrderBy(f => f, StringComparer.Ordinal).ToArray();

        // The in-commit-timestamp enablement timestamp is the clock at creation, so twins never agree on its value.
        static SortedDictionary<string, string> Stable(IReadOnlyDictionary<string, string>? configuration) =>
            new((configuration ?? new Dictionary<string, string>())
                .ToDictionary(
                    p => p.Key, p => p.Key == "delta.inCommitTimestampEnablementTimestamp" ? "*" : p.Value),
                StringComparer.Ordinal);
    }

    /// <summary>What Spark's CREATE TABLE refuses, creation here refuses too.</summary>
    [SkippableTheory]
    [InlineData("delta.columnMapping.mode=name;delta.enableIcebergCompatV1=true;delta.ENABLEICEBERGCOMPATV2=true",
        DeltaErrorCodes.IcebergCompatViolation, "DELTA_ICEBERG_COMPAT_VIOLATION.VERSION_MUTUAL_EXCLUSIVE")]
    [InlineData("DELTA.ISOLATIONLEVEL=Bogus", DeltaErrorCodes.InvalidIsolationLevel, "DELTA_INVALID_ISOLATION_LEVEL")]
    public async Task Refusals_MatchSpark(string spec, string ourCode, string sparkText)
    {
        Spark.Require();
        var properties = Parse(spec);

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await CreateOursAsync(properties));
        Assert.Equal(ourCode, ex.ErrorCode);
        Assert.Contains(sparkText, Error(Sql(_theirs, CreateStatement(properties))));
    }

    /// <summary>
    /// A log retention below the deleted-file retention: delta-spark 4.3.1 and 4.4.1 refuse it at creation, 4.0.0
    /// accepts it. This library refuses it, as current Spark does, so that Spark can ALTER the table later.
    /// </summary>
    [SkippableFact]
    public async Task ALogRetentionBelowTheDeletedFileRetention_IsRefusedAsDeltaSpark43Refuses()
    {
        Spark.Require();
        var properties = Parse("delta.LOGRETENTIONDURATION=interval 2 days");

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await CreateOursAsync(properties));
        Assert.Equal(DeltaTableErrorCodes.LogRetentionBelowDeletedFileRetention, ex.ErrorCode);

        var result = Sql(_theirs, CreateStatement(properties));
        if (DeltaSparkAtLeast(3))
        {
            Assert.Contains("needs to be greater than or equal to delta.deletedFileRetentionDuration", Error(result));
        }
        else
        {
            Assert.True(result.GetProperty("ok").GetBoolean(), Truncate(result.ToString()));
        }
    }

    /// <summary>
    /// Two spellings of one key: Spark accepts them and keeps one of the values, in its own spelling, but which one
    /// depends on the version (measured: 4.0.0 the last one given, 4.4.1 the same one in either order). This library
    /// refuses the call instead.
    /// </summary>
    [SkippableFact]
    public async Task TwoSpellingsOfOneKey_AreRefusedWhereSparkKeepsOne()
    {
        Spark.Require();
        var properties = Parse("delta.appendOnly=true;DELTA.APPENDONLY=false");

        var ex = await Assert.ThrowsAsync<ArgumentException>(async () => await CreateOursAsync(properties));
        Assert.Equal("configuration", ex.ParamName);

        SqlOk(_theirs, CreateStatement(properties));
        var configuration = (await SnapshotAsync(_theirs)).Metadata.Configuration!;
        Assert.Equal(["delta.appendOnly"], configuration.Keys.Where(k => k.StartsWith("delta.", StringComparison.OrdinalIgnoreCase)));
    }
}
