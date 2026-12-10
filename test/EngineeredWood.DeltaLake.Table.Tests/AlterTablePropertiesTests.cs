// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.IO.Local;
using Ex = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// SET / UNSET TBLPROPERTIES on an existing table (#1147): <see cref="DeltaTable.AlterTablePropertiesAsync"/>. The
/// rules follow delta-spark 4.4.1 (read from its bytecode, and pinned against Spark by
/// <see cref="Interop.AlterTablePropertiesInteropTests"/>), apart from what this library cannot do: back-filling row
/// ids and removing column mapping are refused.
/// </summary>
public class AlterTablePropertiesTests : IDisposable
{
    private readonly string _tempDir;

    public AlterTablePropertiesTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_alter_props_{Guid.NewGuid():N}");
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
        .Field(new Field("v", StringType.Default, true))
        .Build();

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

    private static readonly DeltaTableOptions Options = new() { CheckpointInterval = 0 };

    private static readonly DeltaTableOptions UnconvertedUniForm =
        new() { CheckpointInterval = 0, AllowWritesWithoutUniversalFormatConversion = true };

    private Task<DeltaTable> CreateAsync(
        IReadOnlyDictionary<string, string>? configuration = null, bool deletionVectors = false,
        DeltaTableOptions? options = null) =>
        DeltaTable.CreateAsync(
            Fs, TableSchema, options ?? Options, enableDeletionVectors: deletionVectors,
            configuration: configuration).AsTask();

    private static Dictionary<string, string> Props(params (string Key, string Value)[] pairs) =>
        pairs.ToDictionary(p => p.Key, p => p.Value);

    private static async Task<DeltaTable.DeltaHistoryEntry> LastHistoryAsync(DeltaTable table)
    {
        DeltaTable.DeltaHistoryEntry last = default;
        await foreach (var entry in table.GetHistoryAsync())
            last = entry;
        return last;
    }

    private static Dictionary<string, string> Parameters(DeltaTable.DeltaHistoryEntry entry) =>
        JsonDocument.Parse(entry.OperationParameters!).RootElement.EnumerateObject()
            .ToDictionary(p => p.Name, p => p.Value.GetString()!);

    private static async Task<DeltaFormatException> RefusedAsync(string code, Func<Task> action)
    {
        var ex = await Assert.ThrowsAsync<DeltaFormatException>(action);
        Assert.Equal(code, ex.ErrorCode);
        return ex;
    }

    private static async Task<long[]> IdsAsync(DeltaTable table)
    {
        var ids = new List<long>();
        await foreach (var batch in table.ReadAllAsync())
        {
            var column = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
            for (int i = 0; i < column.Length; i++)
                ids.Add(column.GetValue(i)!.Value);
        }
        ids.Sort();
        return [.. ids];
    }

    private static (int, int) Versions(ProtocolAction protocol) => (protocol.MinReaderVersion, protocol.MinWriterVersion);

    // ── Set and unset ──

    [Fact]
    public async Task SetAndUnset_KeepOtherPropertiesAndRecordSparksHistory()
    {
        await using var table = await CreateAsync(Props(("keep", "1"), ("drop", "2")));
        await table.WriteAsync([Rows(1)]);

        long set = await table.AlterTablePropertiesAsync(Props(("a", "x"), ("delta.logRetentionDuration", "interval 9 days")));
        var config = table.CurrentSnapshot.Metadata.Configuration!;
        Assert.Equal(set, table.CurrentSnapshot.Version);
        Assert.Equal(("1", "2", "x", "interval 9 days"),
            (config["keep"], config["drop"], config["a"], config["delta.logRetentionDuration"]));
        var entry = await LastHistoryAsync(table);
        Assert.Equal("SET TBLPROPERTIES", entry.Operation);
        Assert.Equal("{\"a\":\"x\",\"delta.logRetentionDuration\":\"interval 9 days\"}", Parameters(entry)["properties"]);

        await table.AlterTablePropertiesAsync(null, ["drop"]);
        config = table.CurrentSnapshot.Metadata.Configuration!;
        Assert.False(config.ContainsKey("drop"));
        Assert.Equal("1", config["keep"]);
        entry = await LastHistoryAsync(table);
        Assert.Equal("UNSET TBLPROPERTIES", entry.Operation);
        Assert.Equal(new Dictionary<string, string> { ["properties"] = "[\"drop\"]", ["ifExists"] = "false" },
            Parameters(entry));

        await table.AlterTablePropertiesAsync(Props(("b", "y")), ["a"]);
        config = table.CurrentSnapshot.Metadata.Configuration!;
        Assert.Equal("y", config["b"]);
        Assert.False(config.ContainsKey("a"));
        entry = await LastHistoryAsync(table);
        Assert.Equal("SET TBLPROPERTIES", entry.Operation);
        Assert.Equal(new Dictionary<string, string>
        {
            ["properties"] = "{\"b\":\"y\"}",
            ["unsetProperties"] = "[\"a\"]",
            ["ifExists"] = "false",
        }, Parameters(entry));

        Assert.Equal(new long[] { 1L }, await IdsAsync(table));
        Assert.Equal((1, 2), Versions(table.CurrentSnapshot.Protocol));
    }

    [Fact]
    public async Task UnsetOfAMissingKey_IsRefusedUnlessIfExists()
    {
        await using var table = await CreateAsync();
        long before = table.CurrentSnapshot.Version;

        await RefusedAsync(DeltaTableErrorCodes.UnsetNonExistentProperty,
            async () => await table.AlterTablePropertiesAsync(null, ["nothere"]));
        Assert.Equal(before, table.CurrentSnapshot.Version);

        // Spark's SQL always passes IF EXISTS, and still commits.
        long version = await table.AlterTablePropertiesAsync(null, ["nothere"], ifExists: true);
        Assert.Equal(before + 1, version);
        Assert.Equal("true", Parameters(await LastHistoryAsync(table))["ifExists"]);
    }

    [Fact]
    public async Task AnEmptyCall_OrAKeyOnBothSides_IsAnArgumentError()
    {
        await using var table = await CreateAsync();
        await Assert.ThrowsAsync<ArgumentException>(async () => await table.AlterTablePropertiesAsync(null));
        await Assert.ThrowsAsync<ArgumentException>(
            async () => await table.AlterTablePropertiesAsync(new Dictionary<string, string>(), []));
        await Assert.ThrowsAsync<ArgumentException>(
            async () => await table.AlterTablePropertiesAsync(Props(("a", "1")), ["a"]));
        // The same key once canonicalized.
        await Assert.ThrowsAsync<ArgumentException>(
            async () => await table.AlterTablePropertiesAsync(
                Props(("delta.APPENDONLY", "false")), ["delta.appendOnly"]));
    }

    [Fact]
    public async Task Keys_AreStoredInSparksSpelling()
    {
        await using var table = await CreateAsync();

        await table.AlterTablePropertiesAsync(Props(
            ("DELTA.LOGRETENTIONDURATION", "interval 9 days"),
            ("delta.Universalformat.Config.Iceberg.Write.Format.Default", "parquet"),
            ("delta.somethingUnknown", "1"),
            ("MyKey", "MyValue")));

        var config = table.CurrentSnapshot.Metadata.Configuration!;
        Assert.Equal("interval 9 days", config["delta.logRetentionDuration"]);
        Assert.Equal("parquet", config["delta.universalformat.config.iceberg.write.format.default"]);
        Assert.Equal("1", config["delta.somethingUnknown"]);
        Assert.Equal("MyValue", config["MyKey"]);
        Assert.False(config.ContainsKey("DELTA.LOGRETENTIONDURATION"));
    }

    /// <summary>
    /// A table as versions of this library before #1149 created it: commit 0 with <paramref name="configuration"/>
    /// stored exactly as the caller spelled it, a <c>comment</c> key included. CreateAsync now stores Spark's
    /// spelling, so the table is written by hand.
    /// </summary>
    private async Task<DeltaTable> CreatedByAnOlderVersionAsync(IReadOnlyDictionary<string, string> configuration)
    {
        string log = Path.Combine(_tempDir, "_delta_log");
        Directory.CreateDirectory(log);
        const string schema = "{\"type\":\"struct\",\"fields\":["
            + "{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"v\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}";
        var protocol = new { protocol = new { minReaderVersion = 1, minWriterVersion = 2 } };
        var metaData = new
        {
            metaData = new
            {
                id = Guid.NewGuid().ToString(),
                format = new { provider = "parquet", options = new Dictionary<string, string>() },
                schemaString = schema,
                partitionColumns = System.Array.Empty<string>(),
                configuration,
                createdTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            },
        };
        File.WriteAllText(
            Path.Combine(log, "00000000000000000000.json"),
            JsonSerializer.Serialize(protocol) + "\n" + JsonSerializer.Serialize(metaData) + "\n");
        var table = await DeltaTable.OpenAsync(Fs, Options);
        Assert.Equal(configuration.OrderBy(p => p.Key), table.CurrentSnapshot.Metadata.Configuration!.OrderBy(p => p.Key));
        return table;
    }

    [Fact]
    public async Task AKeyAnOlderVersionStoredInAnotherSpelling_IsReplacedAndUnsetInAnySpelling()
    {
        // Before #1149 CreateAsync kept a key as the caller spelled it; ALTER stores Spark's spelling.
        await using var table = await CreatedByAnOlderVersionAsync(Props(
            ("delta.universalformat.config.iceberg.Write.Thing", "a"),
            ("delta.UniversalFormat.Config.Iceberg.Other", "b"),
            ("delta.APPENDONLY", "false"),
            ("Unrelated.Key", "c")));

        // SET replaces the old spelling instead of leaving both.
        await table.AlterTablePropertiesAsync(Props(("delta.appendOnly", "true")));
        var config = table.CurrentSnapshot.Metadata.Configuration!;
        Assert.Equal("true", config["delta.appendOnly"]);
        Assert.False(config.ContainsKey("delta.APPENDONLY"));

        // UNSET finds the key in its original spelling, and in the canonical one.
        await table.AlterTablePropertiesAsync(null, ["delta.universalformat.config.iceberg.Write.Thing"]);
        await table.AlterTablePropertiesAsync(null, ["delta.universalformat.config.iceberg.other"]);

        config = table.CurrentSnapshot.Metadata.Configuration!;
        Assert.DoesNotContain(config.Keys, k => k.StartsWith("delta.universalformat.config", StringComparison.OrdinalIgnoreCase));
        Assert.Equal("c", config["Unrelated.Key"]);
    }

    [Fact]
    public async Task ACommentAnOlderVersionKeptInTheConfiguration_IsUnset()
    {
        // Before #1149 CreateAsync stored a "comment" key as configuration, not as the description.
        await using var table = await CreatedByAnOlderVersionAsync(Props(("comment", "kept")));

        await table.AlterTablePropertiesAsync(null, ["comment"]);
        Assert.False(table.CurrentSnapshot.Metadata.Configuration!.ContainsKey("comment"));
        Assert.Null(table.CurrentSnapshot.Metadata.Description);
    }

    [Fact]
    public async Task ACommentAnOlderVersionKeptInTheConfiguration_IsReplacedByTheDescription()
    {
        await using var table = await CreatedByAnOlderVersionAsync(Props(("comment", "kept")));

        await table.AlterTablePropertiesAsync(Props(("comment", "new")));
        Assert.False(table.CurrentSnapshot.Metadata.Configuration!.ContainsKey("comment"));
        Assert.Equal("new", table.CurrentSnapshot.Metadata.Description);
    }

    [Fact]
    public async Task TwoSpellingsOfOneKey_AreAnArgumentError()
    {
        await using var table = await CreateAsync();
        long before = table.CurrentSnapshot.Version;
        var ex = await Assert.ThrowsAsync<ArgumentException>(async () => await table.AlterTablePropertiesAsync(
            Props(("delta.appendOnly", "true"), ("DELTA.APPENDONLY", "false"))));
        Assert.Equal("set", ex.ParamName);
        Assert.Equal(before, table.CurrentSnapshot.Version);
    }

    [Fact]
    public async Task TwoSpellingsOfOneUnsetKey_AreAnArgumentError()
    {
        await using var table = await CreateAsync();
        await table.AlterTablePropertiesAsync(Props(("delta.appendOnly", "false")));
        long before = table.CurrentSnapshot.Version;

        var ex = await Assert.ThrowsAsync<ArgumentException>(async () =>
            await table.AlterTablePropertiesAsync(null, ["delta.appendOnly", "DELTA.APPENDONLY"]));
        Assert.Equal("unset", ex.ParamName);
        Assert.Equal(before, table.CurrentSnapshot.Version);
        Assert.Equal("false", table.CurrentSnapshot.Metadata.Configuration!["delta.appendOnly"]);
    }

    [Fact]
    public async Task TheSameUnsetKeyTwice_IsUnsetOnce()
    {
        await using var table = await CreateAsync();
        await table.AlterTablePropertiesAsync(Props(("delta.appendOnly", "false")));

        await table.AlterTablePropertiesAsync(null, ["delta.appendOnly", "delta.appendOnly"]);
        Assert.False(table.CurrentSnapshot.Metadata.Configuration?.ContainsKey("delta.appendOnly") ?? false);
    }

    [Fact]
    public async Task Comment_SetsAndClearsTheDescription()
    {
        await using var table = await CreateAsync();

        await table.AlterTablePropertiesAsync(Props(("comment", "the table")));
        Assert.Equal("the table", table.CurrentSnapshot.Metadata.Description);
        Assert.False(table.CurrentSnapshot.Metadata.Configuration?.ContainsKey("comment") ?? false);

        await table.AlterTablePropertiesAsync(null, ["comment"]);
        Assert.Null(table.CurrentSnapshot.Metadata.Description);
    }

    [Theory]
    [InlineData("delta.columnMapping.maxColumnId", DeltaTableErrorCodes.CannotModifyTableProperty)]
    [InlineData("delta.inCommitTimestampEnablementVersion", DeltaTableErrorCodes.CannotModifyTableProperty)]
    [InlineData("delta.rowTracking.materializedRowIdColumnName", DeltaTableErrorCodes.CannotModifyTableProperty)]
    [InlineData("location", DeltaTableErrorCodes.CannotModifyTableProperty)]
    [InlineData("delta.constraints.positive", DeltaTableErrorCodes.UseAddConstraints)]
    [InlineData("delta.feature.clustering", DeltaTableErrorCodes.AlterClusteringFeatureViaProperty)]
    public async Task ManagedKeys_AreRefused(string key, string code)
    {
        await using var table = await CreateAsync();
        await RefusedAsync(code, async () => await table.AlterTablePropertiesAsync(Props((key, "1"))));
    }

    [Fact]
    public async Task UnsettingAConstraint_DropsIt()
    {
        await using var table = await CreateAsync();
        await table.AddConstraintAsync("positive", "id > 0");

        await table.AlterTablePropertiesAsync(null, ["delta.constraints.positive"]);

        Assert.False(table.CurrentSnapshot.Metadata.Configuration!.ContainsKey("delta.constraints.positive"));
        await table.WriteAsync([Rows(-1)]);
    }

    // ── Features and the protocol ──

    [Fact]
    public async Task EnablingDeletionVectors_UpgradesTheProtocol()
    {
        await using var table = await CreateAsync();
        await table.WriteAsync([Rows(1, 2, 3)]);

        await table.AlterTablePropertiesAsync(Props(("delta.ENABLEDELETIONVECTORS", "true")));

        var snapshot = table.CurrentSnapshot;
        Assert.Equal("true", snapshot.Metadata.Configuration!["delta.enableDeletionVectors"]);
        Assert.Equal((3, 7), Versions(snapshot.Protocol));
        Assert.Equal(["deletionVectors"], snapshot.Protocol.ReaderFeatures!);
        Assert.Equal(["appendOnly", "deletionVectors", "invariants"], snapshot.Protocol.WriterFeatures!.OrderBy(x => x));

        // The DELETE path now writes a deletion vector.
        await table.DeleteAsync(Ex.Equal("id", 2L));
        Assert.Contains(table.CurrentSnapshot.ActiveFiles.Values, f => f.DeletionVector is not null);
        Assert.Equal(new long[] { 1L, 3L }, await IdsAsync(table));
    }

    [Fact]
    public async Task FeatureProperties_RaiseTheProtocolAndAreNotStored()
    {
        await using var table = await CreateAsync();

        await table.AlterTablePropertiesAsync(Props(("delta.feature.changeDataFeed", "supported")));
        Assert.Contains("delta.feature.changedatafeed", Parameters(await LastHistoryAsync(table))["properties"]);
        var snapshot = table.CurrentSnapshot;
        Assert.False(snapshot.Metadata.Configuration?.Keys.Any(k => k.StartsWith("delta.feature.")) ?? false);
        Assert.Equal((1, 7), Versions(snapshot.Protocol));
        Assert.Equal(["appendOnly", "changeDataFeed", "invariants"], snapshot.Protocol.WriterFeatures!.OrderBy(x => x));
    }

    [Theory]
    [InlineData("4", 1, 4)]
    [InlineData("7", 1, 2)] // a legacy version that describes the feature set exactly stays, as Spark keeps it
    [InlineData("1", 1, 2)] // never lowered
    public async Task MinWriterVersion_RaisesTheProtocol(string requested, int reader, int writer)
    {
        await using var table = await CreateAsync();

        await table.AlterTablePropertiesAsync(Props(("delta.minWriterVersion", requested)));

        var snapshot = table.CurrentSnapshot;
        Assert.Equal((reader, writer), Versions(snapshot.Protocol));
        Assert.False(snapshot.Metadata.Configuration?.ContainsKey("delta.minWriterVersion") ?? false);
    }

    /// <summary>
    /// A property set on an existing table declares the same features creation declares for it: the two paths
    /// compute them separately, and this pins them together.
    /// </summary>
    [Theory]
    [InlineData("delta.enableDeletionVectors", "true")]
    [InlineData("delta.enableChangeDataFeed", "true")]
    [InlineData("delta.enableInCommitTimestamps", "true")]
    [InlineData("delta.enableTypeWidening", "true")]
    [InlineData("delta.checkpointPolicy", "v2")]
    [InlineData("delta.enableVariantShredding", "true")]
    [InlineData("delta.enableRowTracking", "true")]
    // Spelled otherwise: both paths store Spark's spelling, so both read it (#1149).
    [InlineData("DELTA.ENABLEDELETIONVECTORS", "true")]
    [InlineData("delta.enablechangedatafeed", "true")]
    [InlineData("Delta.EnableInCommitTimestamps", "true")]
    [InlineData("delta.ENABLETYPEWIDENING", "true")]
    [InlineData("delta.CheckpointPolicy", "v2")]
    [InlineData("delta.EnableVariantShredding", "true")]
    [InlineData("delta.enablerowtracking", "true")]
    [InlineData("delta.feature.ChangeDataFeed", "supported")]
    // Not column mapping alone: creation gives it the legacy (2, 5), whose implied features Spark's ALTER does not
    // add (doc/known-issues.md, "Column-mapping protocol shape differs from Spark's"). The interop twins pin the
    // alter against Spark instead.
    public async Task AFeatureProperty_DeclaresWhatCreationDeclares(string key, string value)
    {
        Actions.ProtocolAction created;
        IReadOnlyDictionary<string, string>? createdConfiguration;
        string createdDir = Path.Combine(_tempDir, "created");
        await using (var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(createdDir), TableSchema, Options, configuration: Props((key, value))))
        {
            created = table.CurrentSnapshot.Protocol;
            createdConfiguration = table.CurrentSnapshot.Metadata.Configuration;
        }

        await using var altered = await CreateAsync();
        await altered.AlterTablePropertiesAsync(Props((key, value)));

        // Both store the key in one spelling, Spark's, or (a feature property) not at all.
        string canonical = TablePropertyKeys.Canonical(key);
        var alteredConfiguration = altered.CurrentSnapshot.Metadata.Configuration;
        Assert.Equal(alteredConfiguration?.ContainsKey(canonical) ?? false, createdConfiguration?.ContainsKey(canonical) ?? false);
        if (canonical != key)
        {
            Assert.False(createdConfiguration?.ContainsKey(key) ?? false);
            Assert.False(alteredConfiguration?.ContainsKey(key) ?? false);
        }

        var (createdReader, createdWriter) = Supported(created);
        var (alteredReader, alteredWriter) = Supported(altered.CurrentSnapshot.Protocol);
        Assert.Equal(createdReader, alteredReader);
        Assert.Equal(createdWriter, alteredWriter);
    }

    // The features a protocol supports, legacy versions expanded.
    private static (string[] Reader, string[] Writer) Supported(Actions.ProtocolAction protocol)
    {
        string[] writer = protocol.MinWriterVersion >= 7
            ? [.. protocol.WriterFeatures ?? []]
            : LegacyWriter(protocol.MinWriterVersion, protocol.MinReaderVersion);
        string[] reader = protocol.MinReaderVersion >= 3
            ? [.. protocol.ReaderFeatures ?? []]
            : protocol.MinReaderVersion >= 2 ? ["columnMapping"] : [];
        return ([.. reader.OrderBy(x => x)], [.. writer.OrderBy(x => x)]);

        static string[] LegacyWriter(int version, int reader)
        {
            var features = new List<string>();
            if (version >= 2) features.AddRange(["appendOnly", "invariants"]);
            if (version >= 3) features.Add("checkConstraints");
            if (version >= 4) features.AddRange(["changeDataFeed", "generatedColumns"]);
            if (version >= 5 && reader >= 2) features.Add("columnMapping");
            if (version >= 6) features.Add("identityColumns");
            return [.. features];
        }
    }

    [Fact]
    public async Task EnablingInCommitTimestamps_StampsTheEnablementVersion()
    {
        await using var table = await CreateAsync();
        await table.WriteAsync([Rows(1)]);

        long version = await table.AlterTablePropertiesAsync(Props(("delta.enableInCommitTimestamps", "true")));

        var config = table.CurrentSnapshot.Metadata.Configuration!;
        Assert.Equal(version.ToString(System.Globalization.CultureInfo.InvariantCulture),
            config[InCommitTimestamp.EnablementVersionKey]);
        Assert.True(config.ContainsKey(InCommitTimestamp.EnablementTimestampKey));
        Assert.Contains("inCommitTimestamp", table.CurrentSnapshot.Protocol.WriterFeatures!);
    }

    // ── Column mapping ──

    [Fact]
    public async Task ColumnMappingNoneToName_KeepsTheFilesReadable()
    {
        await using var table = await CreateAsync();
        await table.WriteAsync([Rows(1, 2)]);

        await table.AlterTablePropertiesAsync(Props(("delta.columnMapping.mode", "NAME")));

        var snapshot = table.CurrentSnapshot;
        Assert.Equal("name", snapshot.Metadata.Configuration![Schema.ColumnMapping.ModeKey]);
        Assert.Equal("2", snapshot.Metadata.Configuration[Schema.ColumnMapping.MaxColumnIdKey]);
        foreach (var field in snapshot.Schema.Fields)
        {
            Assert.Equal(field.Name, field.Metadata![Schema.ColumnMapping.PhysicalNameKey]);
            Assert.True(field.Metadata.ContainsKey(Schema.ColumnMapping.FieldIdKey));
        }
        Assert.Equal((2, 7), Versions(snapshot.Protocol));

        await table.WriteAsync([Rows(3)]);
        await table.RenameColumnAsync("v", "w");
        Assert.Equal(new long[] { 1L, 2L, 3L }, await IdsAsync(table));

        await using var reopened = await DeltaTable.OpenAsync(Fs);
        Assert.Equal(new long[] { 1L, 2L, 3L }, await IdsAsync(reopened));
    }

    [Theory]
    [InlineData(null, "id", DeltaTableErrorCodes.UnsupportedColumnMappingModeChange)]
    [InlineData("name", "id", DeltaTableErrorCodes.UnsupportedColumnMappingModeChange)]
    [InlineData("id", "name", DeltaTableErrorCodes.UnsupportedColumnMappingModeChange)]
    [InlineData("name", "none", DeltaTableErrorCodes.ColumnMappingRemovalNotSupported)]
    public async Task OtherColumnMappingChanges_AreRefused(string? from, string to, string code)
    {
        await using var table = await CreateAsync(
            from is null ? null : Props((Schema.ColumnMapping.ModeKey, from)));
        await RefusedAsync(code,
            async () => await table.AlterTablePropertiesAsync(Props((Schema.ColumnMapping.ModeKey, to))));
    }

    [Fact]
    public async Task UnsettingColumnMapping_IsRefused()
    {
        await using var table = await CreateAsync(Props((Schema.ColumnMapping.ModeKey, "name")));
        await RefusedAsync(DeltaTableErrorCodes.ColumnMappingRemovalNotSupported,
            async () => await table.AlterTablePropertiesAsync(null, [Schema.ColumnMapping.ModeKey]));
    }

    // ── Row tracking ──

    [Fact]
    public async Task RowTracking_OnATableWithFilesWithoutIds_IsRefused()
    {
        await using var table = await CreateAsync();
        await table.WriteAsync([Rows(1)]);

        await RefusedAsync(DeltaTableErrorCodes.RowTrackingBackfillNotSupported,
            async () => await table.AlterTablePropertiesAsync(Props(("delta.enableRowTracking", "true"))));
        await RefusedAsync(DeltaTableErrorCodes.RowTrackingBackfillNotSupported,
            async () => await table.AlterTablePropertiesAsync(Props(("delta.feature.rowTracking", "supported"))));
    }

    [Fact]
    public async Task RowTracking_OnAnEmptyTable_IsDeclaredWithItsColumnNames()
    {
        await using var table = await CreateAsync();

        await table.AlterTablePropertiesAsync(Props(("delta.enableRowTracking", "true")));
        await table.WriteAsync([Rows(1, 2)]);

        var snapshot = table.CurrentSnapshot;
        Assert.Contains("rowTracking", snapshot.Protocol.WriterFeatures!);
        Assert.Contains("domainMetadata", snapshot.Protocol.WriterFeatures!);
        Assert.True(snapshot.Metadata.Configuration!.ContainsKey(
            DeltaLake.RowTracking.RowTrackingConfig.MaterializedRowIdColumnNameKey));
        Assert.All(snapshot.ActiveFiles.Values, f => Assert.NotNull(f.BaseRowId));
    }

    [Fact]
    public async Task RowTracking_SupportedFromCreation_CanBeEnabledLater()
    {
        await using var table = await CreateAsync(Props(("delta.feature.rowTracking", "supported")));
        await table.WriteAsync([Rows(1)]);

        await table.AlterTablePropertiesAsync(Props(("delta.enableRowTracking", "true")));

        Assert.Equal("true", table.CurrentSnapshot.Metadata.Configuration!["delta.enableRowTracking"]);
    }

    // ── IcebergCompat and UniForm ──

    [Fact]
    public async Task TurningUniFormOn_ForATableWithData_InOneCall()
    {
        await using var table = await CreateAsync(options: UnconvertedUniForm);
        await table.WriteAsync([Rows(1, 2)]);

        await table.AlterTablePropertiesAsync(Props(
            ("delta.columnMapping.mode", "name"),
            (Schema.IcebergCompat.EnableV2Key, "true"),
            (Schema.UniversalFormat.EnabledFormatsKey, "iceberg")));

        var snapshot = table.CurrentSnapshot;
        Assert.Contains("icebergCompatV2", snapshot.Protocol.WriterFeatures!);
        Assert.Contains("columnMapping", snapshot.Protocol.WriterFeatures!);
        // Not on an existing table: Spark's autoSetValue applies to new ones only.
        Assert.False(snapshot.Metadata.Configuration!.ContainsKey(Schema.IcebergCompat.AtomicConversionSupportedKey));

        await table.WriteAsync([Rows(3)]);
        Assert.Equal(new long[] { 1L, 2L, 3L }, await IdsAsync(table));
    }

    [Fact]
    public async Task UniForm_WithoutAConverter_IsRefused()
    {
        await using var table = await CreateAsync(Props(("delta.columnMapping.mode", "name")));
        await RefusedAsync(DeltaTableErrorCodes.UniversalFormatNotMaintained,
            async () => await table.AlterTablePropertiesAsync(Props(
                (Schema.IcebergCompat.EnableV2Key, "true"), (Schema.UniversalFormat.EnabledFormatsKey, "iceberg"))));
    }

    [Fact]
    public async Task IcebergCompat_WithoutColumnMapping_IsRefused()
    {
        await using var table = await CreateAsync();
        await RefusedAsync(DeltaErrorCodes.IcebergCompatViolation,
            async () => await table.AlterTablePropertiesAsync(Props((Schema.IcebergCompat.EnableV2Key, "true"))));
    }

    [Fact]
    public async Task IcebergFormat_WithoutIcebergCompat_IsRefused()
    {
        await using var table = await CreateAsync(options: UnconvertedUniForm);
        await RefusedAsync(DeltaTableErrorCodes.UniversalFormatViolation,
            async () => await table.AlterTablePropertiesAsync(Props((Schema.UniversalFormat.EnabledFormatsKey, "iceberg"))));
    }

    [Fact]
    public async Task TurningIcebergCompatV2Off_AlsoTurnsUniFormIcebergOff()
    {
        await using var table = await CreateAsync(
            Props((Schema.IcebergCompat.EnableV2Key, "true"), (Schema.UniversalFormat.EnabledFormatsKey, "iceberg")),
            options: UnconvertedUniForm);

        await table.AlterTablePropertiesAsync(null, [Schema.IcebergCompat.EnableV2Key]);

        var config = table.CurrentSnapshot.Metadata.Configuration!;
        Assert.False(config.ContainsKey(Schema.IcebergCompat.EnableV2Key));
        Assert.False(config.ContainsKey(Schema.UniversalFormat.EnabledFormatsKey));
    }

    [Fact]
    public async Task IcebergCompatV3_CannotBeTurnedOff_NorItsRowTracking()
    {
        await using var table = await CreateAsync(Props((Schema.IcebergCompat.EnableV3Key, "true")));

        await RefusedAsync(DeltaErrorCodes.IcebergCompatViolation,
            async () => await table.AlterTablePropertiesAsync(null, [Schema.IcebergCompat.EnableV3Key]));
        await RefusedAsync(DeltaErrorCodes.IcebergCompatViolation,
            async () => await table.AlterTablePropertiesAsync(Props((Schema.IcebergCompat.EnableV3Key, "false"))));
        await RefusedAsync(DeltaErrorCodes.IcebergCompatViolation,
            async () => await table.AlterTablePropertiesAsync(null, ["delta.enableRowTracking"]));
    }

    [Fact]
    public async Task IcebergCompatV3_OnAnEmptyTable_TurnsRowTrackingOn()
    {
        await using var table = await CreateAsync(Props(("delta.columnMapping.mode", "name")));

        await table.AlterTablePropertiesAsync(Props((Schema.IcebergCompat.EnableV3Key, "true")));

        var snapshot = table.CurrentSnapshot;
        Assert.Equal("true", snapshot.Metadata.Configuration!["delta.enableRowTracking"]);
        Assert.Contains("icebergCompatV3", snapshot.Protocol.WriterFeatures!);
        Assert.Contains("rowTracking", snapshot.Protocol.WriterFeatures!);
    }

    [Fact]
    public async Task IcebergCompatV2_OverFilesStillCarryingDeletionVectors_IsRefused()
    {
        await using var table = await CreateAsync(Props(("delta.columnMapping.mode", "name")), deletionVectors: true);
        await table.WriteAsync([Rows(1, 2, 3)]);
        await table.DeleteAsync(Ex.Equal("id", 2L));
        Assert.Contains(table.CurrentSnapshot.ActiveFiles.Values, f => f.DeletionVector is not null);

        // V2 refuses a table whose deletion vectors are still enabled, as Spark does ...
        await RefusedAsync(DeltaErrorCodes.IcebergCompatViolation,
            async () => await table.AlterTablePropertiesAsync(Props((Schema.IcebergCompat.EnableV2Key, "true"))));
        // ... and, once they are off, one whose files still carry them.
        await table.AlterTablePropertiesAsync(Props(("delta.enableDeletionVectors", "false")));
        await RefusedAsync(DeltaErrorCodes.IcebergCompatViolation,
            async () => await table.AlterTablePropertiesAsync(Props((Schema.IcebergCompat.EnableV2Key, "true"))));
    }

    // ── Validation creation shares ──

    [Theory]
    [InlineData("delta.isolationLevel", "Bogus")]
    [InlineData("delta.dataSkippingStatsColumns", "nothere")]
    public async Task ValuesCreationRefuses_AreRefused(string key, string value)
    {
        await using var table = await CreateAsync();
        await Assert.ThrowsAsync<DeltaFormatException>(
            async () => await table.AlterTablePropertiesAsync(Props((key, value))));
    }

    [Fact]
    public async Task ALogRetentionShorterThanTheDeletedFileRetention_IsRefused()
    {
        await using var table = await CreateAsync();
        await RefusedAsync(DeltaTableErrorCodes.LogRetentionBelowDeletedFileRetention,
            async () => await table.AlterTablePropertiesAsync(Props(("delta.logRetentionDuration", "interval 2 days"))));

        await table.AlterTablePropertiesAsync(Props(
            ("delta.logRetentionDuration", "interval 2 days"), ("delta.deletedFileRetentionDuration", "interval 1 day")));
        await RefusedAsync(DeltaTableErrorCodes.LogRetentionBelowDeletedFileRetention,
            async () => await table.AlterTablePropertiesAsync(null, ["delta.deletedFileRetentionDuration"]));
    }

    // ── Concurrency ──

    [Fact]
    public async Task AStaleAlter_RebasesPastAConcurrentAppend()
    {
        await using var table = await CreateAsync();
        await table.WriteAsync([Rows(1)]);
        await using var stale = await DeltaTable.OpenAsync(Fs, Options);

        await table.WriteAsync([Rows(2)]);
        await stale.AlterTablePropertiesAsync(Props(("a", "1")));

        Assert.Equal("1", stale.CurrentSnapshot.Metadata.Configuration!["a"]);
        Assert.Equal(new long[] { 1L, 2L }, await IdsAsync(stale));
    }

    [Fact]
    public async Task AStaleAppend_ConflictsWithACommittedAlter()
    {
        await using var table = await CreateAsync();
        await using var stale = await DeltaTable.OpenAsync(Fs, Options);
        await table.AlterTablePropertiesAsync(Props(("a", "1")));

        var ex = await Assert.ThrowsAsync<DeltaConflictException>(async () => await stale.WriteAsync([Rows(1)]));
        Assert.Equal(DeltaErrorCodes.MetadataChanged, ex.ErrorCode);
    }

    [Fact]
    public async Task AStaleAlter_ConflictsWithAConcurrentAlter()
    {
        await using var table = await CreateAsync();
        await using var stale = await DeltaTable.OpenAsync(Fs, Options);
        await table.AlterTablePropertiesAsync(Props(("a", "1")));

        await Assert.ThrowsAsync<DeltaConflictException>(
            async () => await stale.AlterTablePropertiesAsync(Props(("b", "1"))));
    }

    [Fact]
    public async Task AStaleRowTrackingDeclaration_ConflictsWithAConcurrentAppend()
    {
        await using var table = await CreateAsync();
        await using var stale = await DeltaTable.OpenAsync(Fs, Options);
        await table.WriteAsync([Rows(1)]);

        await Assert.ThrowsAsync<DeltaConflictException>(
            async () => await stale.AlterTablePropertiesAsync(Props(("delta.enableRowTracking", "true"))));
    }
}
