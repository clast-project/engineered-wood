// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Catalog;

/// <summary>
/// <para>A table's format version at create, through a property update, and through
/// <see cref="TableMetadata.UpgradeFormatVersion"/> (#1067), against Iceberg Java 1.12 itself.
/// <c>TestData/format-version/FormatVersionOracle.java</c> ran each case through Java's <c>InMemoryCatalog</c>,
/// <c>UpdateProperties</c> and <c>TableMetadata.Builder.upgradeFormatVersion</c>, and recorded the version, the stored
/// properties and <c>next-row-id</c>, or the exception. Every case is replayed through both catalogs
/// (<see cref="TestCatalogs"/>, so the lineage validator checks each commit).</para>
/// <para>Java's exceptions map to <see cref="ArgumentException"/>. One divergence is intended: Java creates and
/// upgrades to any version up to 4, including 0 and negative ones; EW writes versions 1 to 3 only, and refuses the
/// rest with <see cref="ArgumentOutOfRangeException"/>.</para>
/// </summary>
public class FormatVersionTests : IDisposable
{
    private static readonly Schema IdSchema = new(0, [new NestedField(1, "id", IcebergType.Int, true)]);

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-format-version-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private int _tables;

    public FormatVersionTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _resolver = TestResolvers.For(_fs);
    }

    public void Dispose()
    {
        if (Directory.Exists(_warehouse))
            Directory.Delete(_warehouse, recursive: true);
    }

    // ── The vectors ──

    private static readonly Lazy<JsonElement> Root = new(() =>
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "format-version", "format-version-vectors.json");
        using var doc = JsonDocument.Parse(System.IO.File.ReadAllText(path));
        return doc.RootElement.Clone();
    });

    private static List<JsonElement> Cases(string op) =>
        Root.Value.GetProperty("cases").EnumerateArray().Where(c => c.GetProperty("op").GetString() == op).ToList();

    private static TheoryData<int, string> Data(string op)
    {
        var data = new TheoryData<int, string>();
        var cases = Cases(op);
        for (int i = 0; i < cases.Count; i++)
        {
            var c = cases[i];
            var label = string.Join(" ", c.EnumerateObject()
                .Where(p => p.Name is "properties" or "from" or "to" or "set" or "remove")
                .Select(p => $"{p.Name}={p.Value.GetRawText()}"));
            data.Add(i, label);
        }
        return data;
    }

    public static TheoryData<int, string> CreateCases() => Data("create");
    public static TheoryData<int, string> UpdateCases() => Data("update");
    public static TheoryData<int, string> UpgradeCases() => Data("upgrade");
    public static TheoryData<int, string> LineageCases() => Data("lineage");
    public static TheoryData<int, string> UpgradeLoadedCases() => Data("upgrade_loaded");

    private static Dictionary<string, string> Strings(JsonElement obj) =>
        obj.EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetString()!);

    [Fact]
    public void ReservedPropertiesAreJavas()
    {
        var java = Root.Value.GetProperty("reserved_properties").EnumerateArray().Select(e => e.GetString()!);
        Assert.Equal(java.OrderBy(k => k, StringComparer.Ordinal),
            TableMetadata.ReservedProperties.OrderBy(k => k, StringComparer.Ordinal));
        // Regenerate with FormatVersionOracle.java if these change.
        Assert.Equal(30, Cases("create").Count);
        Assert.Equal(36, Cases("update").Count);
        Assert.Equal(15, Cases("upgrade").Count);
        Assert.Equal(3, Cases("lineage").Count);
        Assert.Equal(5, Cases("upgrade_loaded").Count);
        Assert.Equal(9, Cases("load_v1").Count);
    }

    /// <summary>
    /// A required member given as null is present, so <c>required</c> lets it through; it is refused like a missing
    /// one, with <see cref="JsonException"/>, on every framework (System.Text.Json 8 calls the metadata's
    /// deserialization hook before its own required-property check).
    /// </summary>
    [Theory]
    [InlineData("table-uuid")]
    [InlineData("location")]
    [InlineData("schemas")]
    [InlineData("partition-specs")]
    public void RequiredMemberGivenAsNull_IsRefused(string member)
    {
        var valid = new System.Text.Json.Nodes.JsonObject
        {
            ["format-version"] = 2,
            ["table-uuid"] = "f2421770-dd06-4eff-b004-b1a4f73a0468",
            ["location"] = "file:/t",
            ["last-sequence-number"] = 0,
            ["last-updated-ms"] = 1,
            ["last-column-id"] = 1,
            ["current-schema-id"] = 0,
            ["schemas"] = System.Text.Json.Nodes.JsonNode.Parse(
                """[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"int"}]}]"""),
            ["default-spec-id"] = 0,
            ["partition-specs"] = System.Text.Json.Nodes.JsonNode.Parse("""[{"spec-id":0,"fields":[]}]"""),
            ["last-partition-id"] = 999,
            ["default-sort-order-id"] = 0,
            ["sort-orders"] = System.Text.Json.Nodes.JsonNode.Parse("""[{"order-id":0,"fields":[]}]"""),
        };
        // The document is valid as it stands, so the refusal below is the null's alone.
        EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Deserialize<TableMetadata>(valid.ToJsonString());

        valid[member] = null;
        Assert.ThrowsAny<JsonException>(() =>
            EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Deserialize<TableMetadata>(valid.ToJsonString()));
    }

    public static TheoryData<int> LoadV1Cases()
    {
        var data = new TheoryData<int>();
        for (int i = 0; i < Cases("load_v1").Count; i++)
            data.Add(i);
        return data;
    }

    /// <summary>
    /// v1 metadata with only the singular <c>schema</c> and <c>partition-spec</c>, as older writers wrote it, loads
    /// as Java's parser loads it: the same schema and spec ids, field ids (assigned from 1000 when absent) and
    /// <c>last-partition-id</c>; what Java refuses, EW refuses. One divergence: Java loads v1 metadata without a
    /// <c>table-uuid</c> (optional in v1); EW refuses it.
    /// </summary>
    [Theory]
    [MemberData(nameof(LoadV1Cases))]
    public async Task LoadV1Metadata_MatchesJava(int index)
    {
        var java = Cases("load_v1")[index];
        string json = java.GetProperty("metadata").GetString()!;
        bool noUuid = !json.Contains("\"table-uuid\"");
        if (java.TryGetProperty("error", out _) || noUuid)
        {
            Assert.ThrowsAny<JsonException>(() => EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Deserialize<TableMetadata>(json));
            Assert.Equal(noUuid, !java.TryGetProperty("error", out _));
            return;
        }

        var md = EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Deserialize<TableMetadata>(json);
        Assert.Equal(java.GetProperty("uuid").GetString(), md.TableUuid);
        Assert.Equal(java.GetProperty("schema_ids").EnumerateArray().Select(e => e.GetInt32()), md.Schemas.Select(s => s.SchemaId));
        Assert.Equal(java.GetProperty("current_schema_id").GetInt32(), md.CurrentSchemaId);
        Assert.Equal(java.GetProperty("default_spec_id").GetInt32(), md.DefaultSpecId);
        Assert.Equal(java.GetProperty("last_partition_id").GetInt32(), md.LastPartitionId);
        var javaSpecs = java.GetProperty("specs").EnumerateArray().Select(s => (
            s.GetProperty("spec-id").GetInt32(),
            string.Join(",", s.GetProperty("fields").EnumerateArray().Select(f =>
                $"{f.GetProperty("field-id").GetInt32()}:{f.GetProperty("name").GetString()}:{f.GetProperty("source-id").GetInt32()}:{f.GetProperty("transform").GetString()}"))));
        Assert.Equal(javaSpecs, md.PartitionSpecs.Select(s => (s.SpecId,
            string.Join(",", s.Fields.Select(f => $"{f.FieldId}:{f.Name}:{f.SourceId}:{EngineeredWood.Iceberg.Serialization.TransformConverter.Format(f.Transform)}")))));

        // What it loads is a table EW writes and reads again, evolves (the next field id follows Java's
        // last-partition-id), and commits to.
        var text = EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Serialize(md);
        var again = EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Deserialize<TableMetadata>(text);
        Assert.Equal(text, EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Serialize(again));
        var evolved = new PartitionSpecUpdate(md).AddField("id", Transform.Bucket(3)).Apply();
        Assert.Equal(md.LastPartitionId + 1, evolved.PartitionSpecs.Single(s => s.SpecId == evolved.DefaultSpecId).Fields[^1].FieldId);
        if (md.PartitionSpecs.Single().Fields.Count > 0)
            return;
        var located = md with { Location = StorageLocation.Parse(_warehouse).Combine("v1-" + index).ToString() };
        var appended = await new TestTableOps(_resolver).AppendFilesAsync(located, [File("a", 5)]);
        await LineageValidator.ValidateAsync(_resolver, located, appended);
        Assert.Equal(1, appended.FormatVersion);
    }

    [Fact]
    public async Task V1MetadataACatalogWrote_LoadsWithAndWithoutThePluralFields()
    {
        // A v1 table created, its schema and spec evolved, through the file-system catalog: the metadata file it
        // wrote loads, through the catalog and on its own; and with only the singular fields (an older writer's
        // shape), it loads as the same table.
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        var id = new TableIdentifier(_ns, "v1_written");
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Int, true), new NestedField(2, "p", IcebergType.Int, false)]);
        var created = await catalog.CreateTableAsync(id, schema,
            new PartitionSpec(0, [new PartitionField(2, 1000, "p", Transform.Identity)]), properties: TestCatalogs.FormatVersion(1));
        var evolved = await catalog.CommitTableAsync(created, new SchemaUpdate(created.Metadata).AddColumn("z", IcebergType.Long).Apply());
        await catalog.CommitTableAsync(evolved, new PartitionSpecUpdate(evolved.Metadata).AddField("id", Transform.Bucket(2)).Apply());
        var loaded = (await TestCatalogs.FileSystem(_fs).LoadTableAsync(id)).Metadata;

        var file = Directory.GetFiles(_warehouse, "*.metadata.json", SearchOption.AllDirectories)
            .OrderBy(f => f, StringComparer.Ordinal).Last();
        string written = System.IO.File.ReadAllText(file);
        var root = System.Text.Json.Nodes.JsonNode.Parse(written)!.AsObject();
        Assert.True(root.ContainsKey("schema") && root.ContainsKey("partition-spec") && root.ContainsKey("schemas"));
        string Serialize(TableMetadata md) => EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Serialize(md);
        Assert.Equal(Serialize(loaded), Serialize(EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Deserialize<TableMetadata>(written)));

        // Without the plural fields, there is one schema (the current one) and one spec (the default one's fields,
        // as spec 0): the history an older writer did not keep.
        foreach (var key in new[] { "schemas", "current-schema-id", "partition-specs", "default-spec-id", "last-partition-id" })
            root.Remove(key);
        var singular = EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Deserialize<TableMetadata>(root.ToJsonString());
        Assert.Equal(loaded.CurrentSchemaId, singular.CurrentSchemaId);
        Assert.Equal(["id", "p", "z"], singular.Schemas.Single().Fields.Select(f => f.Name));
        Assert.Equal(0, singular.DefaultSpecId);
        Assert.Equal([1000, 1001], singular.PartitionSpecs.Single().Fields.Select(f => f.FieldId));
        Assert.Equal(1001, singular.LastPartitionId);
    }

    /// <summary>
    /// Requires Java's outcome of <paramref name="run"/>: its refusal (as an <see cref="ArgumentException"/>), or its
    /// format version, stored properties and <c>next-row-id</c>. A version Java accepts outside 1 to 3 must be refused.
    /// </summary>
    private static async Task AssertMatchesJavaAsync(JsonElement java, Func<Task<TableMetadata>> run)
    {
        if (java.TryGetProperty("error", out var error))
        {
            var ex = await Assert.ThrowsAnyAsync<ArgumentException>(run);
            if (error.GetString()!.Contains("Cannot downgrade") && ex is not ArgumentOutOfRangeException)
                Assert.Contains("Cannot downgrade", ex.Message);
            if (error.GetString()!.Contains("Cannot remove and update the same key"))
                Assert.Contains("Cannot remove and update the same key", ex.Message);
            return;
        }

        int version = java.GetProperty("format_version").GetInt32();
        if (version is < 1 or > TableMetadata.MaxSupportedFormatVersion)
        {
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(run);
            return;
        }

        var md = await run();
        Assert.Equal(version, md.FormatVersion);
        Assert.Equal(
            Strings(java.GetProperty("stored")).OrderBy(p => p.Key, StringComparer.Ordinal),
            md.Properties.OrderBy(p => p.Key, StringComparer.Ordinal));
        long? nextRowId = java.GetProperty("next_row_id").ValueKind == JsonValueKind.Null
            ? null
            : java.GetProperty("next_row_id").GetInt64();
        Assert.Equal(nextRowId, md.NextRowId);
    }

    private async Task<ICatalog> CatalogAsync(string kind)
    {
        ICatalog catalog = kind == "fs" ? TestCatalogs.FileSystem(_fs) : TestCatalogs.InMemory();
        await catalog.CreateNamespaceAsync(_ns);
        return catalog;
    }

    private TableIdentifier NextId() => new(_ns, $"t{_tables++}");

    // ── Create ──

    [Theory]
    [MemberData(nameof(CreateCases))]
    public async Task Create_MatchesJava(int index, string label)
    {
        _ = label;
        var java = Cases("create")[index];
        var properties = Strings(java.GetProperty("properties"));

        await AssertMatchesJavaAsync(java, () => Task.FromResult(TableMetadata.Create(IdSchema, properties: properties)));
        foreach (var kind in new[] { "fs", "memory" })
        {
            var catalog = await CatalogAsync(kind);
            var id = NextId();
            await AssertMatchesJavaAsync(java, async () =>
            {
                await catalog.CreateTableAsync(id, IdSchema, properties: properties);
                // What the catalog stored, not only what it returned.
                return (await catalog.LoadTableAsync(id)).Metadata;
            });
        }
    }

    [Fact]
    public void Create_ArgumentAndPropertyMustAgree()
    {
        var three = new Dictionary<string, string> { ["format-version"] = "3" };
        Assert.Equal(3, TableMetadata.Create(IdSchema, properties: three, formatVersion: 3).FormatVersion);
        Assert.Equal(1, TableMetadata.Create(IdSchema, formatVersion: 1).FormatVersion);
        Assert.Equal(2, TableMetadata.Create(IdSchema).FormatVersion);
        var ex = Assert.Throws<ArgumentException>(() => TableMetadata.Create(IdSchema, properties: three, formatVersion: 2));
        Assert.Contains("disagrees", ex.Message);
        Assert.Throws<ArgumentOutOfRangeException>(() => TableMetadata.Create(IdSchema, formatVersion: 4));
    }

    // ── Property updates ──

    [Theory]
    [MemberData(nameof(UpdateCases))]
    public async Task Update_MatchesJava(int index, string label)
    {
        _ = label;
        var java = Cases("update")[index];
        int from = java.GetProperty("from").GetInt32();
        var set = Strings(java.GetProperty("set"));
        var remove = java.GetProperty("remove").EnumerateArray().Select(e => e.GetString()!).ToList();

        foreach (var kind in new[] { "fs", "memory" })
        {
            var catalog = await CatalogAsync(kind);
            var id = NextId();
            var created = await catalog.CreateTableAsync(id, IdSchema, properties: TestCatalogs.FormatVersion(from));
            await AssertMatchesJavaAsync(java, async () =>
            {
                // As the oracle does: every set (in key order), then every remove.
                var update = new PropertiesUpdate(created.Metadata);
                foreach (var pair in set.OrderBy(p => p.Key, StringComparer.Ordinal))
                    update.Set(pair.Key, pair.Value);
                foreach (var key in remove)
                    update.Remove(key);
                await catalog.CommitTableAsync(created, update.Apply());
                return (await catalog.LoadTableAsync(id)).Metadata;
            });
        }
    }

    [Fact]
    public void Update_RefusesSetAndRemoveOfOneKey_InEitherOrder()
    {
        // Java's set and remove both check the other ("Cannot remove and update the same key"); the oracle runs every
        // set before every remove, so it records only the second.
        var md = TableMetadata.Create(IdSchema);
        var ex = Assert.Throws<ArgumentException>(() => new PropertiesUpdate(md).Remove("a").Set("a", "b"));
        Assert.Contains("Cannot remove and update the same key: a", ex.Message);
        ex = Assert.Throws<ArgumentException>(() => new PropertiesUpdate(md).Set("a", "b").Remove("a"));
        Assert.Contains("Cannot remove and update the same key: a", ex.Message);
    }

    [Fact]
    public async Task Update_ReappliesToNewerMetadataOnRetry()
    {
        var catalog = await CatalogAsync("fs");
        var id = NextId();
        await catalog.CreateTableAsync(id, IdSchema, properties: TestCatalogs.FormatVersion(2));
        var update = new PropertiesUpdate((await catalog.LoadTableAsync(id)).Metadata).Set("format-version", "3").Set("a", "b");

        // Another writer sets a property first; the retry applies the update on top of it.
        var current = await catalog.LoadTableAsync(id);
        await catalog.CommitTableAsync(current, new PropertiesUpdate(current.Metadata).Set("other", "x").Apply());
        var committed = await catalog.CommitWithRetryAsync(id, (md, _) => new ValueTask<TableMetadata>(update.Apply(md)));

        Assert.Equal(3, committed.Metadata.FormatVersion);
        Assert.Equal(0, committed.Metadata.NextRowId);
        Assert.Equal("x", committed.Metadata.Properties["other"]);
        Assert.Equal("b", committed.Metadata.Properties["a"]);
        Assert.False(committed.Metadata.Properties.ContainsKey("format-version"));
    }

    // ── UpgradeFormatVersion ──

    [Theory]
    [MemberData(nameof(UpgradeCases))]
    public async Task Upgrade_MatchesJava(int index, string label)
    {
        _ = label;
        var java = Cases("upgrade")[index];
        int from = java.GetProperty("from").GetInt32();
        int to = java.GetProperty("to").GetInt32();

        await AssertMatchesJavaAsync(java, () =>
            Task.FromResult(TableMetadata.Create(IdSchema, formatVersion: from).UpgradeFormatVersion(to)));
    }

    /// <summary>
    /// A v1 or v2 table that carries a <c>next-row-id</c> (meaningless below v3; Java's parser does not read it) starts
    /// row lineage at 0 when upgraded to v3, as Java's does. Carrying the stale value would give the first v3
    /// commit's rows ids from it.
    /// </summary>
    [Theory]
    [MemberData(nameof(UpgradeLoadedCases))]
    public async Task UpgradeOfLoadedMetadata_MatchesJava(int index, string label)
    {
        _ = label;
        var java = Cases("upgrade_loaded")[index];
        var loaded = EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Deserialize<TableMetadata>(java.GetProperty("metadata").GetString()!);
        int to = java.GetProperty("to").GetInt32();
        var upgraded = loaded.UpgradeFormatVersion(to);
        Assert.Equal(java.GetProperty("format_version").GetInt32(), upgraded.FormatVersion);
        // Java's next-row-id below v3 is no field at all: its parser does not read one, and its writer writes none.
        long? javaNext = java.GetProperty("next_row_id").ValueKind == JsonValueKind.Null ? null : java.GetProperty("next_row_id").GetInt64();
        Assert.Equal(javaNext, upgraded.NextRowId);
        Assert.Null(loaded.NextRowId);
        Assert.DoesNotContain("next-row-id", EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Serialize(loaded));
        if (to < 3)
            return;

        // The upgrade itself is a valid commit: the old table's next-row-id is no lineage to go back from.
        await LineageValidator.ValidateAsync(_resolver, loaded, upgraded);
        var md = (await new TestTableOps(_resolver).AppendFilesAsync(
            upgraded with { Location = StorageLocation.Parse(_warehouse).Combine("t").ToString() }, [File("a", 5)]));
        await LineageValidator.ValidateAsync(_resolver, upgraded, md);
        var snapshot = md.Snapshots.Single();
        Assert.Equal((0L, 5L, 5L), (snapshot.FirstRowId!.Value, snapshot.AddedRows!.Value, md.NextRowId!.Value));
    }

    [Fact]
    public void Upgrade_ToTheSameVersionChangesNothing()
    {
        var md = TableMetadata.Create(IdSchema, formatVersion: 3);
        Assert.Same(md, md.UpgradeFormatVersion(3));
    }

    // ── Row lineage across an upgrade ──

    private static DataFile File(string name, long rows) => new()
    {
        FilePath = $"s3://bucket/db/t/data/{name}.parquet",
        RecordCount = rows,
        FileSizeInBytes = 100,
        BlockSizeInBytes = 64L * 1024 * 1024,
    };

    [Theory]
    [MemberData(nameof(LineageCases))]
    public async Task UpgradeThenAppend_LineageMatchesJava(int index, string label)
    {
        _ = label;
        var java = Cases("lineage")[index];
        int from = java.GetProperty("from").GetInt32();
        int to = java.GetProperty("to").GetInt32();

        var catalog = await CatalogAsync("fs");
        var id = NextId();
        await catalog.CreateTableAsync(id, IdSchema, properties: TestCatalogs.FormatVersion(from));
        var table = await new AppendFiles(_resolver).AppendFile(File("a", 5)).CommitAsync(catalog, id);
        table = await catalog.CommitTableAsync(table, TestCatalogs.UpgradedTo(table.Metadata, to));
        table = await new AppendFiles(_resolver).AppendFile(File("b", 3)).CommitAsync(catalog, id);

        var md = table.Metadata;
        Assert.Equal(java.GetProperty("format_version").GetInt32(), md.FormatVersion);
        long? next = java.GetProperty("next_row_id").ValueKind == JsonValueKind.Null ? null : java.GetProperty("next_row_id").GetInt64();
        Assert.Equal(next, md.NextRowId);
        var javaSnapshots = java.GetProperty("snapshots").EnumerateArray().Select(s => (
            FirstRowId: s.GetProperty("first_row_id").ValueKind == JsonValueKind.Null ? (long?)null : s.GetProperty("first_row_id").GetInt64(),
            AddedRows: s.GetProperty("added_rows").ValueKind == JsonValueKind.Null ? (long?)null : s.GetProperty("added_rows").GetInt64()));
        Assert.Equal(javaSnapshots, md.Snapshots.Select(s => (s.FirstRowId, s.AddedRows)));
    }
}
