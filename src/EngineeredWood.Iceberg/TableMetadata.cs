// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.Json.Serialization;

namespace EngineeredWood.Iceberg;

/// <summary>
/// The immutable metadata for an Iceberg table at a specific version, including schemas,
/// partition specs, sort orders, snapshots, and table properties.
/// </summary>
public sealed record TableMetadata : IJsonOnDeserialized, IJsonOnSerializing
{
    /// <summary>The newest table format version this library reads and writes.</summary>
    public const int MaxSupportedFormatVersion = 3;

    /// <summary>The format version of a table created without a <c>format-version</c> property, as in Iceberg Java.</summary>
    public const int DefaultFormatVersion = 2;

    /// <summary>The table property that names the format version at create, and upgrades the table when set.</summary>
    public const string FormatVersionProperty = "format-version";

    /// <summary>
    /// Table properties that describe the metadata itself (Iceberg Java's <c>TableProperties.RESERVED_PROPERTIES</c>).
    /// They are never stored: creating a table, or updating its properties, drops them.
    /// </summary>
    public static IReadOnlyCollection<string> ReservedProperties { get; } = new HashSet<string>(StringComparer.Ordinal)
    {
        FormatVersionProperty, "uuid", "snapshot-count", "current-snapshot-id", "current-snapshot-summary",
        "current-snapshot-timestamp-ms", "current-schema", "default-partition-spec", "default-sort-order",
    };

    // Iceberg Java stores this on every table it creates (unless the caller names a codec): its writers' default
    // without the property is gzip, so the property is what keeps new tables on zstd for every writer.
    private const string ParquetCompressionCodecProperty = "write.parquet.compression-codec";

    /// <summary>
    /// <para>Creates a new <see cref="TableMetadata"/> for an initial table with the given schema and optional
    /// configuration.</para>
    /// <para>As in Iceberg Java's <c>TableMetadata.newTableMetadata</c>, the format version comes from the
    /// <c>format-version</c> property (default 2), the <see cref="ReservedProperties"/> are not stored, and
    /// <c>write.parquet.compression-codec</c> is stored as <c>zstd</c> unless the properties name a codec.</para>
    /// </summary>
    /// <param name="schema">The initial table schema.</param>
    /// <param name="partitionSpec">The partition spec, or <see langword="null"/> for unpartitioned.</param>
    /// <param name="sortOrder">The sort order, or <see langword="null"/> for unsorted.</param>
    /// <param name="location">The table root location URI.</param>
    /// <param name="properties">Optional table properties.</param>
    /// <param name="formatVersion">The Iceberg format version (1, 2, or 3), or <see langword="null"/> to take it from
    /// the <c>format-version</c> property. When both are given they must agree.</param>
    /// <returns>A new <see cref="TableMetadata"/> instance.</returns>
    /// <exception cref="ArgumentException">The <c>format-version</c> property is not an integer, the version is not
    /// 1, 2 or 3, or <paramref name="formatVersion"/> and the property disagree; or an identifier field of the schema is
    /// not a required primitive (not a float or a double) inside required structs only, as Java's <c>Schema</c>
    /// requires.</exception>
    /// <exception cref="InvalidOperationException">The schema has a type or a non-null <c>initial-default</c> the
    /// format version does not allow (Iceberg Java's <c>Schema.checkCompatibility</c>).</exception>
    /// <exception cref="InvalidDataException">A field's default is not a value of its type.</exception>
    public static TableMetadata Create(
        Schema schema,
        PartitionSpec? partitionSpec = null,
        SortOrder? sortOrder = null,
        string? location = null,
        IReadOnlyDictionary<string, string>? properties = null,
        int? formatVersion = null)
    {
        int? fromProperty = properties is not null && properties.TryGetValue(FormatVersionProperty, out var text)
            ? ParseFormatVersion(text)
            : null;
        if (formatVersion is { } given && fromProperty is { } named && given != named)
            throw new ArgumentException(
                $"The format version {given} disagrees with the table's {FormatVersionProperty} property '{named}'.",
                nameof(formatVersion));
        var version = formatVersion ?? fromProperty ?? DefaultFormatVersion;
        ThrowIfUnsupportedTarget(version, nameof(formatVersion));
        SchemaDefaults.Validate(schema);
        SchemaChecks.Validate(schema);
        SchemaDefaults.CheckCompatibility(schema, version);

        var stored = new Dictionary<string, string>(StringComparer.Ordinal) { [ParquetCompressionCodecProperty] = "zstd" };
        foreach (var pair in properties ?? new Dictionary<string, string>())
        {
            if (!ReservedProperties.Contains(pair.Key))
                stored[pair.Key] = pair.Value;
        }

        var spec = partitionSpec ?? PartitionSpec.Unpartitioned;
        var order = sortOrder ?? SortOrder.Unsorted;

        return new TableMetadata
        {
            FormatVersion = version,
            TableUuid = Guid.NewGuid().ToString(),
            Location = location ?? "",
            LastSequenceNumber = 0,
            LastUpdatedMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            LastColumnId = ComputeMaxFieldId(schema),
            CurrentSchemaId = schema.SchemaId,
            Schemas = [schema],
            DefaultSpecId = spec.SpecId,
            PartitionSpecs = [spec],
            // As Java's: partition field ids start at 1000, so an unpartitioned table's last one is 999.
            LastPartitionId = spec.Fields.Count > 0
                ? spec.Fields.Max(f => f.FieldId)
                : 999,
            DefaultSortOrderId = order.OrderId,
            SortOrders = [order],
            Properties = stored,
            // v3 row lineage: start assigning row IDs from 0
            NextRowId = version >= 3 ? 0 : null,
        };
    }

    /// <summary>
    /// <para>Upgrades the table to <paramref name="formatVersion"/>, as Iceberg Java's
    /// <c>TableMetadata.Builder.upgradeFormatVersion</c> does: only the version changes (and, for v3, row lineage
    /// starts at <c>next-row-id</c> 0, whatever <c>next-row-id</c> the older table carried). The same version returns this metadata unchanged. Setting the
    /// <c>format-version</c> property through <see cref="PropertiesUpdate"/> takes this path too.</para>
    /// <para>No file is rewritten. The first commit to a v3 table gives row ids to the data manifests it carries over,
    /// as Java's does.</para>
    /// </summary>
    /// <param name="formatVersion">The format version to upgrade to: 1, 2 or 3, and not below the current one.</param>
    /// <returns>The upgraded metadata.</returns>
    /// <exception cref="ArgumentException"><paramref name="formatVersion"/> is lower than the table's (Java: "Cannot
    /// downgrade"), or is not 1, 2 or 3.</exception>
    public TableMetadata UpgradeFormatVersion(int formatVersion)
    {
        ThrowIfUnsupportedTarget(formatVersion, nameof(formatVersion));
        if (formatVersion < FormatVersion)
            throw new ArgumentException(
                $"Cannot downgrade v{FormatVersion} table to v{formatVersion}.", nameof(formatVersion));
        if (formatVersion == FormatVersion)
            return this;

        return this with
        {
            FormatVersion = formatVersion,
            LastUpdatedMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            // Row lineage starts at 0. Below v3 there is none (NextRowId reads null there whatever was set).
            NextRowId = formatVersion >= 3 ? 0 : null,
        };
    }

    /// <summary>
    /// Replaces the table's properties, as Iceberg Java's <c>TableMetadata.replaceProperties</c> does: the
    /// <see cref="ReservedProperties"/> are dropped, and a <c>format-version</c> among them upgrades the table.
    /// </summary>
    internal TableMetadata ReplaceProperties(IReadOnlyDictionary<string, string> properties)
    {
        var upgraded = properties.TryGetValue(FormatVersionProperty, out var text)
            ? UpgradeFormatVersion(ParseFormatVersion(text))
            : this;
        var stored = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pair in properties)
        {
            if (!ReservedProperties.Contains(pair.Key))
                stored[pair.Key] = pair.Value;
        }

        return upgraded with
        {
            Properties = stored,
            LastUpdatedMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        };
    }

    /// <summary>
    /// Parses a <c>format-version</c> property as Java's <c>Integer.parseInt</c> does: an optional sign, then digits,
    /// with nothing around them. Java parses non-ASCII digits too; this accepts ASCII digits only.
    /// </summary>
    private static int ParseFormatVersion(string text)
    {
        // The grammar is checked here, not left to int.TryParse: .NET ignores trailing NUL characters whatever the
        // NumberStyles, so "3\0" would parse as 3, where Java refuses it.
        int start = text.Length > 0 && text[0] is '+' or '-' ? 1 : 0;
        bool digits = text.Length > start;
        for (int i = start; i < text.Length && digits; i++)
            digits = text[i] is >= '0' and <= '9';
        if (!digits || !int.TryParse(text, System.Globalization.NumberStyles.AllowLeadingSign,
                System.Globalization.CultureInfo.InvariantCulture, out var version))
            throw new ArgumentException(
                $"The {FormatVersionProperty} property must be an integer, not '{text}'.", "properties");
        return version;
    }

    // Iceberg Java accepts any version up to 4 here, including 0 and negative ones. This library writes 1 to 3 only,
    // and refuses anything else on read and write, so it refuses to create or upgrade to anything else as well.
    private static void ThrowIfUnsupportedTarget(int formatVersion, string paramName)
    {
        if (formatVersion is < 1 or > MaxSupportedFormatVersion)
            throw new ArgumentOutOfRangeException(paramName, formatVersion,
                $"Format version {formatVersion} is not supported; this library writes format versions 1 to " +
                $"{MaxSupportedFormatVersion}.");
    }

    /// <summary>The highest field id anywhere in <paramref name="schema"/> (Java's <c>Schema.highestFieldId</c>), 0 for none.</summary>
    internal static int ComputeMaxFieldId(Schema schema)
    {
        if (schema.Fields.Count == 0)
            return 0;

        return schema.Fields.Max(f => MaxFieldIdInType(f.Id, f.Type));
    }

    /// <summary>The highest id of a field and everything inside it. The field's own id counts too: a struct, list or
    /// map field may have an id above its contents' (Java's <c>highestFieldId</c> indexes every field).</summary>
    private static int MaxFieldIdInType(int fieldId, IcebergType type)
    {
        return Math.Max(fieldId, type switch
        {
            StructType s => s.Fields.Count > 0 ? s.Fields.Max(f => MaxFieldIdInType(f.Id, f.Type)) : fieldId,
            ListType l => MaxFieldIdInType(l.ElementId, l.ElementType),
            MapType m => Math.Max(MaxFieldIdInType(m.KeyId, m.KeyType), MaxFieldIdInType(m.ValueId, m.ValueType)),
            _ => fieldId,
        });
    }

    /// <summary>The Iceberg format version (1, 2, or 3).</summary>
    public required int FormatVersion { get; init; }

    /// <summary>A UUID that uniquely identifies this table.</summary>
    public required string TableUuid { get; init; }

    /// <summary>The root location URI for this table's data and metadata files.</summary>
    public required string Location { get; init; }

    /// <summary>The highest sequence number assigned to any snapshot in this table.</summary>
    public long LastSequenceNumber { get; init; }

    /// <summary>
    /// The sequence number a new snapshot takes: <see cref="LastSequenceNumber"/> + 1. A caller may number a snapshot
    /// itself (<c>UseSequenceNumber</c>), up to <see cref="long.MaxValue"/>, after which there is none to take.
    /// </summary>
    /// <exception cref="CommitValidationException">The last sequence number is <see cref="long.MaxValue"/>.</exception>
    internal long NextSequenceNumber() =>
        LastSequenceNumber < long.MaxValue
            ? LastSequenceNumber + 1
            : throw new CommitValidationException(
                $"Cannot add a snapshot to table {TableUuid}: its last sequence number is {long.MaxValue}, the largest " +
                "there is, so no sequence number is left for a new one.");

    /// <summary>Timestamp in milliseconds from epoch when this metadata was last updated.</summary>
    public required long LastUpdatedMs { get; init; }

    /// <summary>The highest field ID assigned across all schemas in this table.</summary>
    public required int LastColumnId { get; init; }

    /// <summary>The schema ID of the current active schema.</summary>
    public required int CurrentSchemaId { get; init; }

    /// <summary>All schema versions that have been part of this table.</summary>
    public required IReadOnlyList<Schema> Schemas { get; init; }

    /// <summary>The spec ID of the default partition spec for new data.</summary>
    public required int DefaultSpecId { get; init; }

    /// <summary>All partition specs that have been part of this table.</summary>
    public required IReadOnlyList<PartitionSpec> PartitionSpecs { get; init; }

    /// <summary>The highest partition field ID assigned across all partition specs.</summary>
    public required int LastPartitionId { get; init; }

    // The spec makes these optional, and System.Text.Json's source generator sets a missing init-only member to null,
    // over its initializer: iceberg-rust leaves `properties` out of a table that has none. Each reads as empty instead.
    private readonly IReadOnlyList<SortOrder> _sortOrders = [];
    private readonly IReadOnlyDictionary<string, string> _properties = new Dictionary<string, string>();
    private readonly IReadOnlyList<Snapshot> _snapshots = [];
    private readonly IReadOnlyList<SnapshotLogEntry> _snapshotLog = [];
    private readonly IReadOnlyList<MetadataLogEntry> _metadataLog = [];
    private IReadOnlyDictionary<string, SnapshotRef> _refs = new Dictionary<string, SnapshotRef>();
    // Whether Refs was given a map (an empty one included): the deserializer sets null, or nothing, when the refs field
    // is missing, which Iceberg Java's parser reads differently from an empty map.
    private bool _refsListed;

    /// <summary>The order ID of the default sort order for new data.</summary>
    public int DefaultSortOrderId { get; init; }

    /// <summary>All sort orders that have been part of this table.</summary>
    public IReadOnlyList<SortOrder> SortOrders { get => _sortOrders; init => _sortOrders = value ?? []; }

    /// <summary>User-defined key-value properties for this table.</summary>
    public IReadOnlyDictionary<string, string> Properties { get => _properties; init => _properties = value ?? new Dictionary<string, string>(); }

    /// <summary>The snapshot ID of the current table state, or <see langword="null"/> if no snapshots exist. Read
    /// from metadata, Iceberg Java's <c>-1</c> for none (what v1 and v2 writers write) is <see langword="null"/>.</summary>
    public long? CurrentSnapshotId { get => _currentSnapshotId; init => _currentSnapshotId = value; }

    private long? _currentSnapshotId;

    /// <summary>All snapshots in this table's history.</summary>
    public IReadOnlyList<Snapshot> Snapshots { get => _snapshots; init => _snapshots = value ?? []; }

    /// <summary>A log of snapshot changes, recording when each snapshot became current.</summary>
    public IReadOnlyList<SnapshotLogEntry> SnapshotLog { get => _snapshotLog; init => _snapshotLog = value ?? []; }

    /// <summary>A log of metadata file locations, recording each metadata version change.</summary>
    public IReadOnlyList<MetadataLogEntry> MetadataLog { get => _metadataLog; init => _metadataLog = value ?? []; }

    /// <summary>
    /// <para>Named snapshot references (branches and tags), as the metadata lists them. The <c>main</c> branch tracks
    /// the current snapshot, and every commit this library makes keeps it listed once the table has one.</para>
    /// <para>Read as Iceberg Java's parser reads them: metadata with no <c>refs</c> field (v1 writers older than refs)
    /// gets <c>main</c> at its current snapshot, but an explicitly empty map stays empty. So a v1 table can have a
    /// current snapshot and no <c>main</c> here, as a REST server holds it too. Look <c>main</c> up rather than assume
    /// it.</para>
    /// </summary>
    public IReadOnlyDictionary<string, SnapshotRef> Refs
    {
        get => _refs;
        init
        {
            _refs = value ?? new Dictionary<string, SnapshotRef>();
            _refsListed = value is not null;
        }
    }

    private readonly long? _nextRowId;

    /// <summary>
    /// The next row ID to assign for row-level lineage tracking. It exists from v3 on: below v3 it is always
    /// <see langword="null"/>, whatever the metadata JSON holds or the initializer gave, as Iceberg Java's parser reads
    /// <c>next-row-id</c> only from v3 on. So a stale value in a v1 or v2 table is neither written back nor carried into
    /// an upgrade.
    /// </summary>
    public long? NextRowId { get => FormatVersion >= 3 ? _nextRowId : null; init => _nextRowId = value; }

    /// <summary>Table-statistics (Puffin) files, or <see langword="null"/> when the metadata lists none.</summary>
    public IReadOnlyList<StatisticsFile>? Statistics { get; init; }

    /// <summary>Partition-statistics files, or <see langword="null"/> when the metadata lists none.</summary>
    public IReadOnlyList<PartitionStatisticsFile>? PartitionStatistics { get; init; }

    /// <summary>
    /// The table's encryption keys (v3), or <see langword="null"/> when it has none. A table with any is
    /// encrypted, and this library refuses to read or write its data.
    /// </summary>
    public IReadOnlyList<EncryptedKey>? EncryptionKeys { get; init; }

    /// <summary>The table's stats-only fields (v3), or <see langword="null"/> when it has none.</summary>
    public IReadOnlyList<StatsField>? StatsFields { get; init; }

    /// <summary>
    /// Top-level properties this library does not model, kept so that rewriting another engine's metadata
    /// does not drop them. <see langword="null"/> when there are none.
    /// </summary>
    [JsonExtensionData, JsonInclude]
    public IDictionary<string, JsonElement>? AdditionalProperties { get; internal set; }

    /// <summary>
    /// Whether the table is encrypted: it has <see cref="EncryptionKeys"/>, or a snapshot names a
    /// <see cref="Snapshot.KeyId"/>.
    /// </summary>
    [JsonIgnore]
    public bool IsEncrypted =>
        EncryptionKeys is { Count: > 0 } || Snapshots.Any(s => s.KeyId is not null);

    /// <summary>
    /// Throws <see cref="UnsupportedTableFeatureException"/> when <paramref name="snapshot"/>'s data (or, with
    /// none, the table's) cannot be read safely by this library: the table, or the snapshot, is encrypted. Reading an encrypted manifest
    /// list as plaintext would misread it.
    /// </summary>
    internal void ThrowIfDataInaccessible(Snapshot? snapshot)
    {
        // Metadata built in code (`with { FormatVersion = 4 }`) never passes through deserialization.
        ThrowIfUnsupportedVersion("read");
        // Table keys refuse every read, including one of an empty table: there is no plaintext view of it.
        ThrowIfTableKeys("read");
        if (snapshot?.KeyId is { } keyId)
            throw new UnsupportedTableFeatureException(
                $"Snapshot {snapshot.SnapshotId} of table {TableUuid} is encrypted (key-id '{keyId}'); " +
                "table encryption is not supported, so its data cannot be read.");
    }

    /// <summary>
    /// Throws <see cref="UnsupportedTableFeatureException"/> when the table is encrypted in any way: it has
    /// <see cref="EncryptionKeys"/>, or any snapshot has a <see cref="Snapshot.KeyId"/>. Writing plaintext
    /// manifests into an encrypted table would leave its data unprotected, so every write checks this before
    /// it writes anything. A <see cref="FormatVersion"/> outside 1 to 3 is refused here too.
    /// </summary>
    internal void ThrowIfNotWritable()
    {
        // Checked here, not only when the metadata is serialized: that happens after the commit has written
        // its manifests, which would then be files of a format version this library does not write.
        ThrowIfUnsupportedVersion("written");
        ThrowIfTableKeys("written");
        if (Snapshots.FirstOrDefault(s => s.KeyId is not null) is { } keyed)
            throw new UnsupportedTableFeatureException(
                $"Table {TableUuid} is encrypted (snapshot {keyed.SnapshotId} has key-id '{keyed.KeyId}'); " +
                "table encryption is not supported, so the table cannot be written.");
    }

    private void ThrowIfTableKeys(string verb)
    {
        if (EncryptionKeys is { Count: > 0 })
            throw new UnsupportedTableFeatureException(
                $"Table {TableUuid} is encrypted (its metadata lists encryption-keys); " +
                $"table encryption is not supported, so its data cannot be {verb}.");
    }

    /// <summary>
    /// The current snapshot, or <see langword="null"/> when the table has none. Throws
    /// <see cref="InvalidDataException"/> when <see cref="CurrentSnapshotId"/> names a snapshot the metadata
    /// does not hold: reading that as an empty table would silently drop every row.
    /// </summary>
    internal Snapshot? CurrentSnapshotOrNull()
    {
        if (CurrentSnapshotId is not { } id)
            return null;
        return Snapshots.FirstOrDefault(s => s.SnapshotId == id)
            ?? throw new InvalidDataException(
                $"Table {TableUuid}'s current-snapshot-id {id} names no snapshot in its metadata.");
    }

    void IJsonOnDeserialized.OnDeserialized()
    {
        // A required member is null here when the JSON gives it as null, which `required` (presence only) lets through,
        // or, on System.Text.Json 8 (the net8.0 build's), when it is missing: 8 calls this before it refuses missing
        // required properties, where 9 and later refuse first. Refuse both as the serializer refuses a missing one.
        if (TableUuid is null || Location is null || Schemas is null || PartitionSpecs is null)
            throw new JsonException(
                "Table metadata is missing table-uuid, location, schemas or partition-specs, or gives one as null.");
        ThrowIfUnsupportedVersion("read");
        // Java writes -1 for no current snapshot (and its parser reads it so); it names no snapshot.
        if (_currentSnapshotId == -1)
            _currentSnapshotId = null;
        // Metadata from writers older than refs (v1) has no refs field: Java's parser gives it main at the current
        // snapshot. An empty refs map stays empty, with no main, as Java keeps it (and a REST server checks
        // requirements against it so).
        if (!_refsListed && _currentSnapshotId is { } current)
            _refs = new Dictionary<string, SnapshotRef> { [SnapshotRefs.MainBranch] = SnapshotRef.Branch(current) };
        // As Iceberg Java's parser does, a default that is not a value of its field's type refuses the whole table,
        // in any schema: reading it, or writing with it, would go wrong later and further from the cause.
        foreach (var schema in Schemas)
        {
            SchemaDefaults.Validate(schema);
            // Java's Schema constructor refuses invalid identifier fields, so its parser refuses the table (any schema).
            try
            {
                SchemaChecks.Validate(schema);
            }
            catch (ArgumentException e)
            {
                throw new InvalidDataException(e.Message, e);
            }
        }

        // v1's schema and partition-spec stand for the current schema and the default spec, and are written from them
        // for v1. Kept as unmodelled properties, they would carry a stale copy into the table once it is upgraded. In
        // v2 and v3 they are not those aliases, so like any other unmodelled property they are kept.
        if (FormatVersion == 1 && AdditionalProperties is { } extra)
        {
            extra.Remove("schema");
            extra.Remove("partition-spec");
            if (extra.Count == 0)
                AdditionalProperties = null;
        }
    }

    // Writing is checked too: metadata built with `with { FormatVersion = 4 }` would otherwise be written as a
    // table this library (and any v3 reader) then refuses, while the files it describes follow v3 rules.
    void IJsonOnSerializing.OnSerializing() => ThrowIfUnsupportedVersion("written");

    private void ThrowIfUnsupportedVersion(string verb)
    {
        // "Implementations must throw an exception if a table's version is higher than the supported
        // version." Opening a newer table anyway would misread it, and a commit would corrupt it.
        if (FormatVersion is < 1 or > MaxSupportedFormatVersion)
            throw new UnsupportedTableFeatureException(
                $"Table format-version {FormatVersion} is not supported, so it cannot be {verb}; this library " +
                $"supports format versions 1 to {MaxSupportedFormatVersion}.");
    }
}
