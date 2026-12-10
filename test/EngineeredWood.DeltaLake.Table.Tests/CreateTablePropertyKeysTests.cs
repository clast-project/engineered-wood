// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// Table creation stores known configs in Spark's spelling and checks what Spark's CREATE TABLE checks (#1149). Pinned
/// against Spark by <see cref="Interop.CreateTablePropertyKeysInteropTests"/>.
/// </summary>
public class CreateTablePropertyKeysTests : IDisposable
{
    private readonly string _tempDir;

    public CreateTablePropertyKeysTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_create_keys_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        GC.SuppressFinalize(this);
        if (Directory.Exists(_tempDir))
        {
            try { Directory.Delete(_tempDir, recursive: true); } catch { }
        }
    }

    private LocalTableFileSystem Fs => new(_tempDir);

    private static readonly Apache.Arrow.Schema TableSchema = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, true))
        .Build();

    private static readonly DeltaTableOptions Options = new() { CheckpointInterval = 0 };

    private Task<DeltaTable> CreateAsync(params (string Key, string Value)[] configuration) =>
        DeltaTable.CreateAsync(Fs, TableSchema, Options, configuration: Props(configuration)).AsTask();

    private static Dictionary<string, string> Props(params (string Key, string Value)[] pairs) =>
        pairs.ToDictionary(p => p.Key, p => p.Value);

    private static RecordBatch Rows(params long[] ids)
    {
        var id = new Int64Array.Builder();
        foreach (long i in ids)
            id.Append(i);
        return new RecordBatch(TableSchema, [id.Build()], ids.Length);
    }

    private bool LogExists => Directory.Exists(Path.Combine(_tempDir, "_delta_log"))
        && Directory.EnumerateFiles(Path.Combine(_tempDir, "_delta_log")).Any();

    [Fact]
    public async Task Keys_AreStoredInSparksSpelling()
    {
        await using var table = await CreateAsync(
            ("DELTA.LOGRETENTIONDURATION", "interval 40 days"),
            ("delta.Universalformat.Config.Iceberg.Write.Format.Default", "parquet"),
            ("delta.somethingUnknown", "1"),
            ("MyKey", "MyValue"),
            ("COMMENT", "only 'comment' is the description"));

        var config = table.CurrentSnapshot.Metadata.Configuration!;
        Assert.Equal(
            new SortedDictionary<string, string>(StringComparer.Ordinal)
            {
                ["delta.logRetentionDuration"] = "interval 40 days",
                ["delta.universalformat.config.iceberg.write.format.default"] = "parquet",
                ["delta.somethingUnknown"] = "1",
                ["MyKey"] = "MyValue",
                ["COMMENT"] = "only 'comment' is the description",
            },
            new SortedDictionary<string, string>(config.ToDictionary(p => p.Key, p => p.Value), StringComparer.Ordinal));
        Assert.Null(table.CurrentSnapshot.Metadata.Description);
    }

    [Fact]
    public async Task AFeatureConfigInAnotherSpelling_EnablesTheFeature()
    {
        await using var table = await CreateAsync(
            ("DELTA.ENABLEDELETIONVECTORS", "true"), ("delta.enablechangedatafeed", "true"));

        var snapshot = table.CurrentSnapshot;
        Assert.Equal("true", snapshot.Metadata.Configuration!["delta.enableDeletionVectors"]);
        Assert.Equal("true", snapshot.Metadata.Configuration!["delta.enableChangeDataFeed"]);
        Assert.Contains("deletionVectors", snapshot.Protocol.ReaderFeatures!);
        Assert.Contains("deletionVectors", snapshot.Protocol.WriterFeatures!);
        Assert.Contains("changeDataFeed", snapshot.Protocol.WriterFeatures!);
    }

    [Fact]
    public async Task AColumnMappingModeInAnotherCase_IsRead()
    {
        await using var table = await CreateAsync(("delta.COLUMNMAPPING.MODE", "NAME"));

        Assert.Equal("name", table.CurrentSnapshot.Metadata.Configuration!["delta.columnMapping.mode"]);
        Assert.Equal(2, table.CurrentSnapshot.Protocol.MinReaderVersion);
    }

    [Fact]
    public async Task AValueCheckReadsTheKeyInAnySpelling()
    {
        // Kept as given, the key was read by nothing, so the bad value went through.
        await Assert.ThrowsAsync<DeltaFormatException>(async () => await CreateAsync(("DELTA.ISOLATIONLEVEL", "Bogus")));
        Assert.False(LogExists);
    }

    [Fact]
    public async Task UniFormInAnotherSpelling_WithoutAConverter_IsRefused()
    {
        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await CreateAsync(
            ("delta.enableIcebergCompatV2", "true"), ("DELTA.UNIVERSALFORMAT.ENABLEDFORMATS", "iceberg")));
        Assert.Equal(DeltaTableErrorCodes.UniversalFormatNotMaintained, ex.ErrorCode);
        Assert.False(LogExists);
    }

    [Theory]
    [InlineData("delta.appendOnly", "DELTA.APPENDONLY")]
    [InlineData("delta.universalformat.config.a", "delta.UniversalFormat.Config.A")]
    [InlineData("delta.feature.changeDataFeed", "delta.feature.changedatafeed")]
    public async Task TwoSpellingsOfOneKey_AreAnArgumentError(string one, string other)
    {
        var ex = await Assert.ThrowsAsync<ArgumentException>(async () => await CreateAsync(
            (one, one.StartsWith("delta.feature.", StringComparison.Ordinal) ? "supported" : "true"),
            (other, other.StartsWith("delta.feature.", StringComparison.Ordinal) ? "supported" : "false")));
        Assert.Equal("configuration", ex.ParamName);
        Assert.False(LogExists);
    }

    [Fact]
    public async Task Comment_BecomesTheDescription()
    {
        await using var table = await CreateAsync(("comment", "the table"), ("mine", "1"));

        Assert.Equal("the table", table.CurrentSnapshot.Metadata.Description);
        Assert.False(table.CurrentSnapshot.Metadata.Configuration!.ContainsKey("comment"));
        Assert.Equal("1", table.CurrentSnapshot.Metadata.Configuration!["mine"]);
    }

    [Fact]
    public async Task Comment_ReplacesTheDescriptionOnAReplace()
    {
        await using (var table = await CreateAsync(("comment", "first"))) { }

        await using var replaced = await DeltaTable.CreateOrReplaceAsync(
            Fs, TableSchema, [Rows(1)], Options, configuration: Props(("comment", "second")));
        Assert.Equal("second", replaced.CurrentSnapshot.Metadata.Description);

        await using var again = await DeltaTable.CreateOrReplaceAsync(Fs, TableSchema, [Rows(2)], Options);
        Assert.Null(again.CurrentSnapshot.Metadata.Description);
    }

    [Fact]
    public async Task IcebergCompatV1AndV2Together_AreRefused()
    {
        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await CreateAsync(
            ("delta.columnMapping.mode", "name"),
            ("delta.enableIcebergCompatV1", "true"),
            ("delta.ENABLEICEBERGCOMPATV2", "true")));
        Assert.Equal(DeltaErrorCodes.IcebergCompatViolation, ex.ErrorCode);
        Assert.False(LogExists);
    }

    [Theory]
    [InlineData("interval 2 days", null)]
    [InlineData("interval 2 days", "interval 3 days")]
    [InlineData(null, "interval 31 days")]
    public async Task ALogRetentionShorterThanTheDeletedFileRetention_IsRefused(string? log, string? deleted)
    {
        var configuration = new List<(string, string)>();
        if (log is not null)
            configuration.Add(("delta.logRetentionDuration", log));
        if (deleted is not null)
            configuration.Add(("delta.DELETEDFILERETENTIONDURATION", deleted));

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await CreateAsync([.. configuration]));
        Assert.Equal(DeltaTableErrorCodes.LogRetentionBelowDeletedFileRetention, ex.ErrorCode);
        Assert.False(LogExists);
    }

    [Fact]
    public async Task ALogRetentionShorterThanTheDeletedFileRetention_IsRefusedOnAReplace()
    {
        await using (var table = await CreateAsync()) { }

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await DeltaTable.CreateOrReplaceAsync(
            Fs, TableSchema, [Rows(1)], Options, configuration: Props(("delta.logRetentionDuration", "interval 2 days"))));
        Assert.Equal(DeltaTableErrorCodes.LogRetentionBelowDeletedFileRetention, ex.ErrorCode);
    }

    [Fact]
    public async Task RetentionsInOrder_AreAccepted()
    {
        await using var table = await CreateAsync(
            ("delta.logRetentionDuration", "interval 2 days"), ("delta.deletedFileRetentionDuration", "interval 1 day"));
        Assert.Equal("interval 1 day", table.CurrentSnapshot.Metadata.Configuration!["delta.deletedFileRetentionDuration"]);
    }
}
