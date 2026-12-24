// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Schema;
using EngineeredWood.IO.Local;
using ArrowListType = Apache.Arrow.Types.ListType;
using ArrowMapType = Apache.Arrow.Types.MapType;
using ArrowStructType = Apache.Arrow.Types.StructType;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// The delta-spark checks IcebergCompatV1 and V2 make beyond column mapping and deletion vectors (#1276): V2's type
/// allow-list, one version at a time, partition evolution and type changes. Every outcome was measured on delta-spark
/// 4.0.0 and 4.4.1, which agree; they make the checks on every commit.
/// </summary>
public class IcebergCompatSharedChecksTests : IDisposable
{
    private readonly string _tempDir;

    public IcebergCompatSharedChecksTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_iceberg_shared_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private LocalTableFileSystem Fs => new(_tempDir);

    private static Field VariantColumn(string shape)
    {
        var v = VariantType.Default;
        return shape switch
        {
            "top" => new Field("v", v, true),
            "struct" => new Field("v", new ArrowStructType([new Field("x", v, true)]), true),
            "array" => new Field("v", new ArrowListType(new Field("element", v, true)), true),
            "map" => new Field("v", new ArrowMapType(new Field("key", StringType.Default, false), new Field("value", v, true)), true),
            _ => throw new ArgumentOutOfRangeException(nameof(shape)),
        };
    }

    private static Apache.Arrow.Schema SchemaOf(params Field[] more)
    {
        var builder = new Apache.Arrow.Schema.Builder().Field(new Field("id", Int64Type.Default, true));
        foreach (var field in more)
            builder.Field(field);
        return builder.Build();
    }

    private static readonly Apache.Arrow.Schema IdK = SchemaOf(new Field("k", Int32Type.Default, true));

    private static RecordBatch Id(long id) =>
        new(SchemaOf(), [new Int64Array.Builder().Append(id).Build()], 1);

    private static RecordBatch IdKRow(long id, int k) =>
        new(IdK, [new Int64Array.Builder().Append(id).Build(), new Int32Array.Builder().Append(k).Build()], 1);

    private static Dictionary<string, string> Props(params string[] enabledKeys) =>
        enabledKeys.ToDictionary(key => key, _ => "true");

    private Task<DeltaTable> CreateAsync(
        Apache.Arrow.Schema schema, IReadOnlyList<string>? partitionColumns, params string[] enabledKeys) =>
        DeltaTable.CreateAsync(Fs, schema, partitionColumns: partitionColumns,
            columnMappingMode: ColumnMappingMode.Name, configuration: Props(enabledKeys)).AsTask();

    private static async Task<DeltaFormatException> RefusedAsync(Func<Task> action)
    {
        var ex = await Assert.ThrowsAsync<DeltaFormatException>(action);
        Assert.Equal(DeltaErrorCodes.IcebergCompatViolation, ex.ErrorCode);
        return ex;
    }

    private async Task<long> VersionAsync() => await new TransactionLog(Fs).GetLatestVersionAsync();

    private int DataFileCount() =>
        Directory.GetFiles(_tempDir, "*.parquet", SearchOption.AllDirectories).Length;

    // Commits metadata straight to the log, as a writer without the checks (EW before #1276) could have.
    private async Task<DeltaTable> WithUncheckedCompatAsync(DeltaTable table, params string[] enabledKeys)
    {
        var (version, metadata, protocol) =
            (table.CurrentSnapshot.Version, table.CurrentSnapshot.Metadata, table.CurrentSnapshot.Protocol);
        await table.DisposeAsync();
        var configuration = metadata.Configuration!.ToDictionary(pair => pair.Key, pair => pair.Value);
        foreach (string key in enabledKeys)
            configuration[key] = "true";
        await new TransactionLog(Fs).WriteCommitAsync(version + 1,
        [
            protocol with
            {
                MinWriterVersion = 7,
                WriterFeatures = [.. (protocol.WriterFeatures ?? ["columnMapping"])
                    .Union(enabledKeys.Select(key => key == IcebergCompat.EnableV1Key ? "icebergCompatV1" : "icebergCompatV2"))],
            },
            metadata with { Configuration = configuration },
        ]);
        return await DeltaTable.OpenAsync(Fs);
    }

    // ---- Types ---------------------------------------------------------------------------------------------

    [Theory]
    [InlineData("top", "'v'")]
    [InlineData("struct", "'v.x'")]
    [InlineData("array", "'v.element'")]
    [InlineData("map", "'v.value'")]
    public async Task V2_RefusesAVariantColumn_AtCreation_WhenAdded_AndWhenEnabledOverOne(string shape, string path)
    {
        var variant = VariantColumn(shape);
        var ex = await RefusedAsync(() => CreateAsync(SchemaOf(variant), null, IcebergCompat.EnableV2Key));
        Assert.Contains("variant", ex.Message);
        Assert.Contains(path, ex.Message);
        Assert.Equal(-1, await VersionAsync());

        await using (var v2 = await CreateAsync(SchemaOf(), null, IcebergCompat.EnableV2Key))
        {
            await RefusedAsync(async () => await v2.AddColumnAsync(variant));
            Assert.Equal(0, await VersionAsync());
            await v2.WriteAsync([Id(1)]);
        }

        await using var plain = await DeltaTable.CreateOrReplaceAsync(
            Fs, SchemaOf(variant), [], columnMappingMode: ColumnMappingMode.Name);
        long version = await VersionAsync();
        await RefusedAsync(async () => await plain.AlterTablePropertiesAsync(Props(IcebergCompat.EnableV2Key)));
        Assert.Equal(version, await VersionAsync());
    }

    [Fact]
    public async Task V2_RefusesATypeItDoesNotKnow()
    {
        await using var table = await CreateAsync(SchemaOf(), null, IcebergCompat.EnableV2Key);
        var snapshot = table.CurrentSnapshot;
        foreach (string type in new[] { "void", "interval" })
        {
            var metadata = snapshot.Metadata with
            {
                SchemaString = $$$"""{"type":"struct","fields":[{"name":"x","type":"{{{type}}}","nullable":true,"metadata":{}}]}""",
            };
            var ex = Assert.Throws<DeltaFormatException>(
                () => IcebergCompat.Validate(IcebergCompatVersion.V2, metadata, snapshot.Protocol));
            Assert.Equal(DeltaErrorCodes.IcebergCompatViolation, ex.ErrorCode);
        }
    }

    [Fact]
    public async Task V2_AllowsEveryTypeOnItsList()
    {
        var schema = SchemaOf(
            new Field("i8", Int8Type.Default, true), new Field("i16", Int16Type.Default, true),
            new Field("i32", Int32Type.Default, true), new Field("f", FloatType.Default, true),
            new Field("d", DoubleType.Default, true), new Field("dec", new Decimal128Type(10, 2), true),
            new Field("s", StringType.Default, true), new Field("b", BinaryType.Default, true),
            new Field("bo", BooleanType.Default, true), new Field("da", Date32Type.Default, true),
            new Field("ts", new TimestampType(TimeUnit.Microsecond, "UTC"), true),
            new Field("ntz", new TimestampType(TimeUnit.Microsecond, (string?)null), true),
            new Field("st", new ArrowStructType([new Field("x", Int32Type.Default, true)]), true),
            new Field("a", new ArrowListType(new Field("element", Int32Type.Default, true)), true),
            new Field("m", new ArrowMapType(
                new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true)), true));
        await using var table = await CreateAsync(schema, ["dec"], IcebergCompat.EnableV2Key);
        Assert.Equal(0, table.CurrentSnapshot.Version);
    }

    // delta-spark's V1 has no allow-list: it refuses arrays, maps and void, and commits a variant column.
    [Theory]
    [InlineData("top", true)]
    [InlineData("struct", true)]
    [InlineData("array", false)]
    [InlineData("map", false)]
    public async Task V1_LetsVariantThrough_ButNotInACollection(string shape, bool allowed)
    {
        Task<DeltaTable> Create() => CreateAsync(SchemaOf(VariantColumn(shape)), null, IcebergCompat.EnableV1Key);
        if (allowed)
            await (await Create()).DisposeAsync();
        else
            await RefusedAsync(Create);
    }

    /// <summary>
    /// A V2 table that already holds a variant column reads, and refuses every commit except one that puts it right:
    /// dropping the column, or turning V2 off.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AV2TableAlreadyHoldingVariant_RefusesCommits_UntilTheColumnIsDroppedOrV2IsOff(bool drop)
    {
        var plain = await CreateAsync(SchemaOf(VariantColumn("top")), null);
        await plain.WriteAsync([Id(1)]);
        await using var table = await WithUncheckedCompatAsync(plain, IcebergCompat.EnableV2Key);
        long version = await VersionAsync();
        int files = DataFileCount();

        var ex = await RefusedAsync(async () => await table.WriteAsync([Id(2)]));
        Assert.Contains("drop it", ex.Message);
        await RefusedAsync(async () => await table.DeleteAsync(Expressions.Expressions.Equal("id", 1L)));
        await RefusedAsync(async () => await table.AlterTablePropertiesAsync(
            new Dictionary<string, string> { ["foo"] = "bar" }));
        await RefusedAsync(async () => await table.AddColumnAsync(new Field("z", Int32Type.Default, true)));
        Assert.Equal(version, await VersionAsync());
        Assert.Equal(files, DataFileCount());

        if (drop)
            await table.DropColumnAsync("v");
        else
            await table.AlterTablePropertiesAsync(null, [IcebergCompat.EnableV2Key]);

        await table.WriteAsync([Id(2)]);
        int rows = 0;
        await foreach (var batch in table.ReadAllAsync())
            rows += batch.Length;
        Assert.Equal(2, rows);
    }

    // ---- One version at a time -----------------------------------------------------------------------------

    // A table holding both is as stuck as in delta-spark (VERSION_MUTUAL_EXCLUSIVE) until one of them is unset.
    [Theory]
    [InlineData(IcebergCompat.EnableV1Key)]
    [InlineData(IcebergCompat.EnableV2Key)]
    public async Task ATableWithV1AndV2_RefusesCommits_UntilOneIsUnset(string unset)
    {
        await using var table = await WithUncheckedCompatAsync(
            await CreateAsync(SchemaOf(), null), IcebergCompat.EnableV1Key, IcebergCompat.EnableV2Key);

        await RefusedAsync(async () => await table.WriteAsync([Id(1)]));
        await RefusedAsync(async () => await table.AlterTablePropertiesAsync(
            new Dictionary<string, string> { ["foo"] = "bar" }));

        await table.AlterTablePropertiesAsync(null, [unset]);
        await table.WriteAsync([Id(1)]);
    }

    [Fact]
    public async Task EnablingV1OnAV2Table_IsRefused_ByAnAlter_AndByAHostsMetadata()
    {
        await using var table = await CreateAsync(SchemaOf(), null, IcebergCompat.EnableV2Key);
        await RefusedAsync(async () => await table.AlterTablePropertiesAsync(Props(IcebergCompat.EnableV1Key)));

        var metadata = table.CurrentSnapshot.Metadata;
        var both = metadata.Configuration!.ToDictionary(pair => pair.Key, pair => pair.Value);
        both[IcebergCompat.EnableV1Key] = "true";
        await RefusedAsync(async () => await table.CommitDataFilesAsync(
            System.Array.Empty<WrittenDataFile>(), extraActions: [metadata with { Configuration = both }]));
        Assert.Equal(0, await VersionAsync());
    }

    // ---- Partition evolution -------------------------------------------------------------------------------

    [Theory]
    [InlineData(IcebergCompat.EnableV1Key)]
    [InlineData(IcebergCompat.EnableV2Key)]
    [InlineData(IcebergCompat.EnableV3Key)]
    public async Task APartitionedTable_KeepsItsPartitionColumns(string key)
    {
        await using var table = await CreateAsync(IdK, ["k"], key);
        await table.WriteAsync([IdKRow(1, 1)]);
        int files = DataFileCount();

        foreach (string[] partitionColumns in new[] { new[] { "id" }, [] })
        {
            await RefusedAsync(async () => await table.WriteAsync(
                [IdKRow(2, 2)], DeltaWriteMode.Overwrite, repartitionTo: partitionColumns));
            await RefusedAsync(async () => await DeltaTable.CreateOrReplaceAsync(Fs, IdK, [],
                partitionColumns: partitionColumns, columnMappingMode: ColumnMappingMode.Name, configuration: Props(key)));
        }
        Assert.Equal(1, await VersionAsync());
        // Refused before the overwrite wrote anything.
        Assert.Equal(files, DataFileCount());

        await table.WriteAsync([IdKRow(2, 2)], DeltaWriteMode.Overwrite, repartitionTo: ["k"]);
        Assert.Equal(2, await VersionAsync());
    }

    [Theory]
    [InlineData(IcebergCompat.EnableV1Key)]
    [InlineData(IcebergCompat.EnableV2Key)]
    public async Task AnUnpartitionedTable_MayBecomePartitioned(string key)
    {
        await using var table = await CreateAsync(IdK, null, key);
        await table.WriteAsync([IdKRow(1, 1)], DeltaWriteMode.Overwrite, repartitionTo: ["k"]);
        Assert.Equal(["k"], table.CurrentSnapshot.Metadata.PartitionColumns);
    }

    // delta-spark refuses this under every version, since it compares names. The protocol blocks only a replacement,
    // so V1 and V2 allow it.
    [Theory]
    [InlineData(IcebergCompat.EnableV1Key, true)]
    [InlineData(IcebergCompat.EnableV2Key, true)]
    [InlineData(IcebergCompat.EnableV3Key, false)]
    public async Task RenamingAPartitionColumn_IsAllowedUnderV1AndV2(string key, bool allowed)
    {
        await using var table = await CreateAsync(IdK, ["k"], key);
        await table.WriteAsync([IdKRow(1, 1)]);
        if (!allowed)
        {
            await RefusedAsync(async () => await table.RenameColumnAsync("k", "k2"));
            return;
        }

        await table.RenameColumnAsync("k", "k2");
        Assert.Equal(["k2"], table.CurrentSnapshot.Metadata.PartitionColumns);
        await RefusedAsync(async () => await table.WriteAsync(
            [new RecordBatch(SchemaOf(new Field("k2", Int32Type.Default, true)), IdKRow(2, 2).Arrays, 1)],
            DeltaWriteMode.Overwrite, repartitionTo: ["id"]));
    }

    // A replacement's columns take new ids but may reuse physical names (preAssignedSchema), so the physical name alone
    // does not make a rename.
    [Theory]
    [InlineData(IcebergCompat.EnableV1Key)]
    [InlineData(IcebergCompat.EnableV2Key)]
    public async Task ReplacingAPartitionColumn_WithOneThatReusesItsPhysicalName_IsRefused(string key)
    {
        int maxId;
        string physicalName;
        await using (var table = await CreateAsync(IdK, ["k"], key))
        {
            maxId = ColumnMapping.GetMaxColumnId(table.CurrentSnapshot.Schema);
            physicalName = table.CurrentSnapshot.Schema.Fields.Single(f => f.Name == "k")
                .Metadata![ColumnMapping.PhysicalNameKey];
        }

        StructField Column(string name, string type, int id, string physical) => new()
        {
            Name = name,
            Type = new PrimitiveType { TypeName = type },
            Nullable = true,
            Metadata = new Dictionary<string, string>
            {
                [ColumnMapping.FieldIdKey] = id.ToString(System.Globalization.CultureInfo.InvariantCulture),
                [ColumnMapping.PhysicalNameKey] = physical,
            },
        };
        var ex = await RefusedAsync(async () => await DeltaTable.CreateOrReplaceAsync(
            Fs, SchemaOf(new Field("k2", Int32Type.Default, true)), [], partitionColumns: ["k2"],
            columnMappingMode: ColumnMappingMode.Name, configuration: Props(key),
            preAssignedSchema: new DeltaLake.Schema.StructType
            {
                Fields = [Column("id", "long", maxId + 1, "col-new"), Column("k2", "integer", maxId + 2, physicalName)],
            }));
        Assert.Contains("partition columns", ex.Message);
        Assert.Equal(0, await VersionAsync());
    }

    // ---- Type changes --------------------------------------------------------------------------------------

    [Theory]
    [InlineData(IcebergCompatVersion.V1, "integer", "long", true)]
    [InlineData(IcebergCompatVersion.V2, "integer", "long", true)]
    [InlineData(IcebergCompatVersion.V1, "integer", "double", false)]
    [InlineData(IcebergCompatVersion.V2, "integer", "double", false)]
    [InlineData(IcebergCompatVersion.V2, "date", "timestamp_ntz", false)]
    public async Task ARecordedTypeChange_MustBeOneIcebergFollows(
        IcebergCompatVersion version, string from, string to, bool allowed)
    {
        await using var table = await CreateAsync(SchemaOf(), null,
            version == IcebergCompatVersion.V1 ? IcebergCompat.EnableV1Key : IcebergCompat.EnableV2Key);
        var metadata = table.CurrentSnapshot.Metadata;
        var protocol = table.CurrentSnapshot.Protocol;
        var id = table.CurrentSnapshot.Schema.Fields[0];
        var fieldMetadata = id.Metadata!.ToDictionary(pair => pair.Key, pair => pair.Value);
        fieldMetadata[Schema.TypeWidening.TypeChangesKey] =
            Schema.TypeWidening.SerializeTypeChanges([new TypeChange { FromType = from, ToType = to }]);
        var changed = metadata with
        {
            SchemaString = DeltaSchemaSerializer.Serialize(new DeltaLake.Schema.StructType
            {
                Fields =
                [
                    new StructField
                    {
                        Name = id.Name,
                        Type = new PrimitiveType { TypeName = to },
                        Nullable = id.Nullable,
                        Metadata = fieldMetadata,
                    },
                ],
            }),
        };
        var widening = protocol with { WriterFeatures = [.. protocol.WriterFeatures!, "typeWidening"] };

        void Validate(ProtocolAction p) => IcebergCompat.Validate(version, changed, p, metadata, protocol);
        if (allowed)
        {
            Validate(widening);
        }
        else
        {
            var ex = Assert.Throws<DeltaFormatException>(() => Validate(widening));
            Assert.Equal(DeltaErrorCodes.IcebergCompatViolation, ex.ErrorCode);
        }
        // Without the feature the recorded change is not looked at.
        Validate(protocol);
    }
}
