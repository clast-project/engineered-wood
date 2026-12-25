// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Applies <see cref="TableUpdate"/>s to table metadata: a port of Iceberg Java 1.12's
/// <c>TableMetadata.Builder</c>, the code a REST server runs for each update of a commit. Each method below is the Java
/// method of the same name; their refusals carry Java's messages. <see cref="TableCommit.Apply(TableMetadata?, string?)"/>
/// drives it.</para>
/// <para>The builder records the changes that actually change something, as Java's does: an update that changes
/// nothing (setting a property to the same map, an existing ref to itself) still counts when Java's records it, so
/// that <see cref="Build"/> writes a new version exactly when Java would.</para>
/// </summary>
internal sealed class MetadataBuilder
{
    private const int UnpartitionedLastAssignedId = 999; // PartitionSpec.PARTITION_DATA_ID_START - 1
    private const long OneMinuteMs = 60_000;

    private readonly TableMetadata? _base;
    private readonly string? _previousFileLocation;
    private readonly Func<long> _clock;

    private int _formatVersion;
    private string _uuid;
    private string? _location;
    private long _lastSequenceNumber;
    private long? _lastUpdatedMs;
    private int _lastColumnId;
    private int _currentSchemaId;
    private readonly List<Schema> _schemas;
    private int _defaultSpecId;
    private readonly List<PartitionSpec> _specs;
    private int _lastPartitionId;
    private int _defaultSortOrderId;
    private readonly List<SortOrder> _sortOrders;
    private readonly Dictionary<string, string> _properties;
    private long _currentSnapshotId; // -1 for none, as in Java
    private readonly List<Snapshot> _snapshots;
    private readonly List<SnapshotLogEntry> _snapshotLog;
    private readonly Dictionary<string, SnapshotRef> _refs;
    private readonly List<StatisticsFile> _statistics;
    private readonly List<PartitionStatisticsFile> _partitionStatistics;
    private readonly List<EncryptedKey> _encryptionKeys;
    private long _nextRowId;

    private readonly List<TableUpdate> _changes = [];
    private int? _lastAddedSchemaId;
    private int? _lastAddedSpecId;
    private int? _lastAddedOrderId;

    private MetadataBuilder(TableMetadata? @base, string? previousFileLocation, Func<long> clock, int formatVersion)
    {
        _base = @base;
        _previousFileLocation = previousFileLocation;
        _clock = clock;
        if (@base is null)
        {
            // Java's buildFromEmpty: a fresh uuid, every id at 0, nothing added yet.
            _formatVersion = formatVersion;
            _uuid = Guid.NewGuid().ToString();
            _schemas = [];
            _specs = [];
            _sortOrders = [];
            _properties = new Dictionary<string, string>(StringComparer.Ordinal);
            _currentSnapshotId = -1;
            _snapshots = [];
            _snapshotLog = [];
            _refs = new Dictionary<string, SnapshotRef>(StringComparer.Ordinal);
            _statistics = [];
            _partitionStatistics = [];
            _encryptionKeys = [];
            return;
        }

        _formatVersion = @base.FormatVersion;
        _uuid = @base.TableUuid;
        _location = @base.Location;
        _lastSequenceNumber = @base.LastSequenceNumber;
        _lastColumnId = @base.LastColumnId;
        _currentSchemaId = @base.CurrentSchemaId;
        _schemas = [.. @base.Schemas];
        _defaultSpecId = @base.DefaultSpecId;
        _specs = [.. @base.PartitionSpecs];
        _lastPartitionId = @base.LastPartitionId;
        _defaultSortOrderId = @base.DefaultSortOrderId;
        _sortOrders = [.. @base.SortOrders];
        _properties = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pair in @base.Properties)
            _properties[pair.Key] = pair.Value;
        _currentSnapshotId = @base.CurrentSnapshotId ?? -1;
        _snapshots = [.. @base.Snapshots];
        _snapshotLog = [.. @base.SnapshotLog];
        _refs = new Dictionary<string, SnapshotRef>(StringComparer.Ordinal);
        foreach (var pair in @base.Refs)
            _refs[pair.Key] = pair.Value;
        // Java's parser gives metadata without refs (older v1 writers) a main branch at its current snapshot.
        if (_refs.Count == 0 && _currentSnapshotId >= 0)
            _refs[SnapshotRefs.MainBranch] = SnapshotRef.Branch(_currentSnapshotId);
        _statistics = [.. @base.Statistics ?? []];
        _partitionStatistics = [.. @base.PartitionStatistics ?? []];
        _encryptionKeys = [.. @base.EncryptionKeys ?? []];
        // Java reads next-row-id from v3 on; below that it is 0, and an upgrade keeps it.
        _nextRowId = @base.NextRowId ?? 0;
    }

    /// <summary>Java's <c>buildFrom(base)</c>: changes to <paramref name="base"/>, which was read from
    /// <paramref name="baseMetadataLocation"/> (logged in the new version's metadata log, when given).</summary>
    public static MetadataBuilder From(TableMetadata @base, string? baseMetadataLocation, Func<long> clock) =>
        new(@base, baseMetadataLocation, clock, @base.FormatVersion);

    /// <summary>Java's <c>buildFromEmpty(formatVersion)</c>: a new table.</summary>
    public static MetadataBuilder Empty(int formatVersion, Func<long> clock)
    {
        // Java's check is against its own ceiling (v4); this library writes up to v3.
        if (formatVersion is < 1 or > TableMetadata.MaxSupportedFormatVersion)
            throw Invalid($"Unsupported format version: v{formatVersion} (supported: v{TableMetadata.MaxSupportedFormatVersion})");
        return new MetadataBuilder(null, null, clock, formatVersion);
    }

    // --- updates ---------------------------------------------------------------------------------------------------

    public void AssignUuid(string uuid)
    {
        if (uuid is null)
            throw Invalid("Cannot set uuid to null");
        if (uuid == _uuid)
            return;
        _uuid = uuid;
        _changes.Add(new TableUpdate.AssignUuid(uuid));
    }

    public void UpgradeFormatVersion(int formatVersion)
    {
        // Java accepts up to v4; this library reads and writes up to v3, so it refuses v4 like any other version it
        // does not support.
        if (formatVersion > TableMetadata.MaxSupportedFormatVersion)
            throw Invalid($"Cannot upgrade table to unsupported format version: v{formatVersion} (supported: v{TableMetadata.MaxSupportedFormatVersion})");
        if (formatVersion < _formatVersion)
            throw Invalid($"Cannot downgrade v{_formatVersion} table to v{formatVersion}");
        if (formatVersion == _formatVersion)
            return;
        _formatVersion = formatVersion;
        _changes.Add(new TableUpdate.UpgradeFormatVersion(formatVersion));
    }

    public void AddSchema(Schema schema)
    {
        try
        {
            SchemaDefaults.Validate(schema);
        }
        catch (InvalidDataException e)
        {
            throw new CommitValidationException(e.Message, e);
        }
        // Java's Schema constructor checks these for any schema, including one built in code.
        Wrap(() => SchemaChecks.Validate(schema));

        AddSchemaInternal(schema, Math.Max(_lastColumnId, TableMetadata.ComputeMaxFieldId(schema)));
    }

    private int AddSchemaInternal(Schema schema, int newLastColumnId)
    {
        if (newLastColumnId < _lastColumnId)
            throw Invalid($"Invalid last column ID: {newLastColumnId} < {_lastColumnId} (previous last column ID)");
        try
        {
            SchemaDefaults.CheckCompatibility(schema, _formatVersion);
        }
        catch (InvalidOperationException e)
        {
            throw new CommitValidationException(e.Message, e);
        }

        int newSchemaId = ReuseOrCreateNewSchemaId(schema);
        bool schemaFound = _schemas.Any(s => s.SchemaId == newSchemaId);
        if (schemaFound && newLastColumnId == _lastColumnId)
        {
            // Nothing is added. It is still the last added schema if this commit added it.
            bool isNewSchema = _lastAddedSchemaId is not null &&
                               _changes.OfType<TableUpdate.AddSchema>().Any(a => a.Schema.SchemaId == newSchemaId);
            _lastAddedSchemaId = isNewSchema ? newSchemaId : null;
            return newSchemaId;
        }

        _lastColumnId = newLastColumnId;
        var newSchema = newSchemaId != schema.SchemaId ? schema with { SchemaId = newSchemaId } : schema;
        if (!schemaFound)
            _schemas.Add(newSchema);
        _changes.Add(new TableUpdate.AddSchema(newSchema));
        _lastAddedSchemaId = newSchemaId;
        return newSchemaId;
    }

    private int ReuseOrCreateNewSchemaId(Schema newSchema)
    {
        int newSchemaId = _currentSchemaId;
        foreach (var schema in _schemas)
        {
            if (SameSchema(schema, newSchema))
                return schema.SchemaId;
            if (schema.SchemaId >= newSchemaId)
                newSchemaId = schema.SchemaId + 1;
        }
        return newSchemaId;
    }

    public void SetCurrentSchema(int schemaId)
    {
        if (schemaId == TableUpdate.LastAdded)
        {
            if (_lastAddedSchemaId is not { } added)
                throw Invalid("Cannot set last added schema: no schema has been added");
            SetCurrentSchema(added);
            return;
        }

        if (_currentSchemaId == schemaId)
            return;
        if (!_schemas.Any(s => s.SchemaId == schemaId))
            throw Invalid($"Cannot set current schema to unknown schema: {schemaId}");

        // Java re-binds every spec and sort order to the new schema here. This library's are not bound (they name their
        // sources by id), but the re-binding also runs the partition-name checks against the new schema, which a
        // rename can break (a column now named like another column's partition field).
        var schema = _schemas.First(s => s.SchemaId == schemaId);
        foreach (var spec in _specs)
            Wrap(() => PartitionSpecUpdate.ValidateNames(spec.Fields, schema));
        _currentSchemaId = schemaId;
        _changes.Add(new TableUpdate.SetCurrentSchema(_lastAddedSchemaId == schemaId ? TableUpdate.LastAdded : schemaId));
    }

    public void AddPartitionSpec(PartitionSpec spec)
    {
        // UnboundPartitionSpec.bind against the current schema: the PartitionSpec.Builder's name checks.
        var schema = CurrentSchema()
            ?? throw Invalid("Cannot add a partition spec before a schema is added");
        Wrap(() => PartitionSpecUpdate.ValidateNames(spec.Fields, schema));
        AddPartitionSpecInternal(spec, schema);
    }

    private void AddPartitionSpecInternal(PartitionSpec spec, Schema schema)
    {
        int newSpecId = ReuseOrCreateNewSpecId(spec);
        if (_specs.Any(s => s.SpecId == newSpecId))
        {
            // Java compares the recorded additions with the last added id here, not with the reused one.
            bool isNewSpec = _lastAddedSpecId is { } lastAdded &&
                             _changes.OfType<TableUpdate.AddPartitionSpec>().Any(a => a.Spec.SpecId == lastAdded);
            _lastAddedSpecId = isNewSpec ? newSpecId : null;
            return;
        }

        Wrap(() => PartitionSpecUpdate.ThrowIfIncompatible(spec.Fields, schema));
        if (_formatVersion <= 1 && !HasSequentialIds(spec))
            throw Invalid($"Spec does not use sequential IDs that are required in v1: {JavaSpec(spec)}");

        // freshSpec: the same fields (ids kept) under the new spec id.
        var newSpec = new PartitionSpec(newSpecId, spec.Fields);
        _lastPartitionId = Math.Max(_lastPartitionId, LastAssignedFieldId(newSpec));
        _specs.Add(newSpec);
        _changes.Add(new TableUpdate.AddPartitionSpec(newSpec));
        _lastAddedSpecId = newSpecId;
    }

    private int ReuseOrCreateNewSpecId(PartitionSpec newSpec)
    {
        int newSpecId = 0;
        foreach (var spec in _specs)
        {
            if (PartitionSpecUpdate.Compatible(spec.Fields, newSpec.Fields))
                return spec.SpecId;
            if (newSpecId <= spec.SpecId)
                newSpecId = spec.SpecId + 1;
        }
        return newSpecId;
    }

    public void SetDefaultSpec(int specId)
    {
        if (specId == TableUpdate.LastAdded)
        {
            if (_lastAddedSpecId is not { } added)
                throw Invalid("Cannot set last added spec: no spec has been added");
            SetDefaultSpec(added);
            return;
        }

        if (_defaultSpecId == specId)
            return;
        // Java does not look the spec up here; Build refuses an unknown one.
        _defaultSpecId = specId;
        _changes.Add(new TableUpdate.SetDefaultSpec(_lastAddedSpecId == specId ? TableUpdate.LastAdded : specId));
    }

    public void AddSortOrder(SortOrder order)
    {
        // UnboundSortOrder.bind: the SortOrder.Builder's id rules.
        if (order.Fields.Count == 0 && order.OrderId != 0)
            throw Invalid("Unsorted order ID must be 0");
        if (order.Fields.Count > 0 && order.OrderId == 0)
            throw Invalid("Sort order ID 0 is reserved for unsorted order");
        var schema = CurrentSchema()
            ?? throw Invalid("Cannot add a sort order before a schema is added");

        int newOrderId = ReuseOrCreateNewSortOrderId(order);
        if (_sortOrders.Any(o => o.OrderId == newOrderId))
        {
            bool isNewOrder = _lastAddedOrderId is { } lastAdded &&
                              _changes.OfType<TableUpdate.AddSortOrder>().Any(a => a.SortOrder.OrderId == lastAdded);
            _lastAddedOrderId = isNewOrder ? newOrderId : null;
            return;
        }

        CheckCompatibility(order, schema);
        var newOrder = order.Fields.Count == 0 ? SortOrder.Unsorted : new SortOrder(newOrderId, order.Fields);
        _sortOrders.Add(newOrder);
        _changes.Add(new TableUpdate.AddSortOrder(newOrder));
        _lastAddedOrderId = newOrderId;
    }

    private int ReuseOrCreateNewSortOrderId(SortOrder newOrder)
    {
        if (newOrder.Fields.Count == 0)
            return SortOrder.Unsorted.OrderId;
        int newOrderId = 1;
        foreach (var order in _sortOrders)
        {
            if (SameOrder(order, newOrder))
                return order.OrderId;
            if (newOrderId <= order.OrderId)
                newOrderId = order.OrderId + 1;
        }
        return newOrderId;
    }

    public void SetDefaultSortOrder(int orderId)
    {
        if (orderId == TableUpdate.LastAdded)
        {
            if (_lastAddedOrderId is not { } added)
                throw Invalid("Cannot set last added sort order: no sort order has been added");
            SetDefaultSortOrder(added);
            return;
        }

        if (_defaultSortOrderId == orderId)
            return;
        _defaultSortOrderId = orderId;
        _changes.Add(new TableUpdate.SetDefaultSortOrder(_lastAddedOrderId == orderId ? TableUpdate.LastAdded : orderId));
    }

    public void AddSnapshot(Snapshot snapshot)
    {
        if (_schemas.Count == 0)
            throw Invalid("Attempting to add a snapshot before a schema is added");
        if (_specs.Count == 0)
            throw Invalid("Attempting to add a snapshot before a partition spec is added");
        if (_sortOrders.Count == 0)
            throw Invalid("Attempting to add a snapshot before a sort order is added");
        // Java cannot build a snapshot without one (its parser refuses a null manifest-list); one built in code here can.
        if (string.IsNullOrEmpty(snapshot.ManifestList))
            throw Invalid($"Cannot add snapshot {snapshot.SnapshotId} without a manifest list");
        if (_snapshots.Any(s => s.SnapshotId == snapshot.SnapshotId))
            throw Invalid($"Snapshot already exists for id: {snapshot.SnapshotId}");
        if (_formatVersion != 1 && snapshot.SequenceNumber <= _lastSequenceNumber && snapshot.ParentSnapshotId is not null)
            throw new RetryableCommitValidationException(
                $"Cannot add snapshot with sequence number {snapshot.SequenceNumber} older than last sequence number {_lastSequenceNumber}");

        // Unconditionally, as in Java: a parentless snapshot can move it back, which Build then refuses.
        _lastSequenceNumber = snapshot.SequenceNumber;
        _snapshots.Add(snapshot);
        _changes.Add(new TableUpdate.AddSnapshot(snapshot));

        if (_formatVersion >= 3)
        {
            if (snapshot.FirstRowId is not { } firstRowId)
                throw Invalid("Cannot add a snapshot: first-row-id is null");
            if (firstRowId < _nextRowId)
                throw new RetryableCommitValidationException(
                    $"Cannot add a snapshot, first-row-id is behind table next-row-id: {firstRowId} < {_nextRowId}");
            // Java advances by added-rows from where the table was, not from the snapshot's first-row-id.
            _nextRowId += snapshot.AddedRows
                ?? throw Invalid("Invalid added-rows (required when first-row-id is set): null");
        }
    }

    public void SetRef(string name, SnapshotRef @ref)
    {
        // SnapshotRef.Builder's checks, which Java's SetSnapshotRef runs when it builds the ref.
        bool isTag = @ref.Type == SnapshotRefType.Tag;
        if (@ref.MinSnapshotsToKeep is not null && isTag)
            throw Invalid("Tags do not support setting minSnapshotsToKeep");
        if (@ref.MinSnapshotsToKeep is <= 0)
            throw Invalid("Min snapshots to keep must be greater than 0");
        if (@ref.MaxSnapshotAgeMs is not null && isTag)
            throw Invalid("Tags do not support setting maxSnapshotAgeMs");
        if (@ref.MaxSnapshotAgeMs is <= 0)
            throw Invalid("Max snapshot age must be greater than 0 ms");
        if (@ref.MaxRefAgeMs is <= 0)
            throw Invalid("Max reference age must be greater than 0");

        if (_refs.TryGetValue(name, out var existing) && existing == @ref)
            return;
        var snapshot = _snapshots.FirstOrDefault(s => s.SnapshotId == @ref.SnapshotId)
            ?? throw Invalid($"Cannot set {name} to unknown snapshot: {@ref.SnapshotId}");
        if (name == SnapshotRefs.MainBranch && isTag)
            throw Invalid($"Cannot set {SnapshotRefs.MainBranch} to a tag, it must be a branch");

        if (name == SnapshotRefs.MainBranch)
        {
            _currentSnapshotId = @ref.SnapshotId;
            _lastUpdatedMs ??= _clock();
            // A snapshot this commit added is logged at its own time; an older one (a rollback) at the commit's.
            long timestamp = IsAddedSnapshot(@ref.SnapshotId) ? snapshot.TimestampMs : _lastUpdatedMs.Value;
            _snapshotLog.Add(new SnapshotLogEntry(timestamp, @ref.SnapshotId));
        }

        _refs[name] = @ref;
        _changes.Add(new TableUpdate.SetSnapshotRef(name, @ref));
    }

    public void RemoveRef(string name)
    {
        if (name == SnapshotRefs.MainBranch)
            _currentSnapshotId = -1;
        if (_refs.Remove(name))
            _changes.Add(new TableUpdate.RemoveSnapshotRef(name));
    }

    public void RemoveSnapshots(IReadOnlyCollection<long> snapshotIds)
    {
        var ids = new HashSet<long>(snapshotIds);
        var retained = new List<Snapshot>(_snapshots.Count);
        foreach (var snapshot in _snapshots)
        {
            if (!ids.Contains(snapshot.SnapshotId))
            {
                retained.Add(snapshot);
                continue;
            }

            _changes.Add(new TableUpdate.RemoveSnapshots([snapshot.SnapshotId]));
            RemoveStatistics(snapshot.SnapshotId);
            RemovePartitionStatistics(snapshot.SnapshotId);
        }

        _snapshots.Clear();
        _snapshots.AddRange(retained);

        // Refs to a removed snapshot go too (main's leaves no current snapshot).
        var live = new HashSet<long>(_snapshots.Select(s => s.SnapshotId));
        foreach (var name in _refs.Where(r => !live.Contains(r.Value.SnapshotId)).Select(r => r.Key).ToList())
            RemoveRef(name);
    }

    public void SetLocation(string location)
    {
        if (_location is not null && _location == location)
            return;
        _location = location;
        _changes.Add(new TableUpdate.SetLocation(location));
    }

    public void SetProperties(IReadOnlyDictionary<string, string> updates)
    {
        if (updates.Count == 0)
            return;
        // Stored as given: Java's builder treats no property specially (format-version included).
        foreach (var pair in updates)
            _properties[pair.Key] = pair.Value;
        _changes.Add(new TableUpdate.SetProperties(updates));
    }

    public void RemoveProperties(IReadOnlyCollection<string> removals)
    {
        if (removals.Count == 0)
            return;
        // Recorded even when no key was present, as Java's is: the commit still writes a new version.
        foreach (var key in removals)
            _properties.Remove(key);
        _changes.Add(new TableUpdate.RemoveProperties([.. removals]));
    }

    public void SetStatistics(StatisticsFile statistics)
    {
        // A snapshot's files are all replaced (metadata from elsewhere may list several for one snapshot).
        int index = _statistics.FindIndex(s => s.SnapshotId == statistics.SnapshotId);
        _statistics.RemoveAll(s => s.SnapshotId == statistics.SnapshotId);
        _statistics.Insert(index >= 0 ? index : _statistics.Count, statistics);
        _changes.Add(new TableUpdate.SetStatistics(statistics));
    }

    public void RemoveStatistics(long snapshotId)
    {
        if (_statistics.RemoveAll(s => s.SnapshotId == snapshotId) > 0)
            _changes.Add(new TableUpdate.RemoveStatistics(snapshotId));
    }

    public void SetPartitionStatistics(PartitionStatisticsFile statistics)
    {
        int index = _partitionStatistics.FindIndex(s => s.SnapshotId == statistics.SnapshotId);
        _partitionStatistics.RemoveAll(s => s.SnapshotId == statistics.SnapshotId);
        _partitionStatistics.Insert(index >= 0 ? index : _partitionStatistics.Count, statistics);
        _changes.Add(new TableUpdate.SetPartitionStatistics(statistics));
    }

    public void RemovePartitionStatistics(long snapshotId)
    {
        if (_partitionStatistics.RemoveAll(s => s.SnapshotId == snapshotId) > 0)
            _changes.Add(new TableUpdate.RemovePartitionStatistics(snapshotId));
    }

    public void RemoveSpecs(IReadOnlyCollection<int> specIds)
    {
        var ids = new HashSet<int>(specIds);
        if (ids.Contains(_defaultSpecId))
            throw Invalid("Cannot remove the default partition spec");
        if (ids.Count == 0)
            return;
        // Recorded even for ids the table does not have, as Java's is.
        _specs.RemoveAll(s => ids.Contains(s.SpecId));
        _changes.Add(new TableUpdate.RemovePartitionSpecs([.. ids]));
    }

    public void RemoveSchemas(IReadOnlyCollection<int> schemaIds)
    {
        var ids = new HashSet<int>(schemaIds);
        if (ids.Contains(_currentSchemaId))
            throw Invalid("Cannot remove the current schema");
        if (ids.Count == 0)
            return;
        _schemas.RemoveAll(s => ids.Contains(s.SchemaId));
        _changes.Add(new TableUpdate.RemoveSchemas([.. ids]));
    }

    public void AddEncryptionKey(EncryptedKey key)
    {
        if (_encryptionKeys.Any(k => k.KeyId == key.KeyId))
            return;
        _encryptionKeys.Add(key);
        _changes.Add(new TableUpdate.AddEncryptionKey(key));
    }

    public void RemoveEncryptionKey(string keyId)
    {
        if (_encryptionKeys.RemoveAll(k => k.KeyId == keyId) > 0)
            _changes.Add(new TableUpdate.RemoveEncryptionKey(keyId));
    }

    // --- build -----------------------------------------------------------------------------------------------------

    /// <summary>Whether any update changed the metadata (Java's <c>hasChanges</c>).</summary>
    public bool HasChanges => _changes.Count > 0;

    /// <summary>
    /// The metadata the updates give, or the base itself when none changed anything. Runs the checks Java's
    /// <c>build</c> and <c>TableMetadata</c> constructor run.
    /// </summary>
    public TableMetadata? Build()
    {
        if (!HasChanges)
            return _base;

        long lastUpdatedMs = _lastUpdatedMs ??= _clock();

        var schema = CurrentSchema()
            ?? throw Invalid($"The table has no schema {_currentSchemaId}; a table needs a current schema");
        var spec = _specs.FirstOrDefault(s => s.SpecId == _defaultSpecId)
            ?? throw Invalid($"Cannot set default partition spec to unknown spec: {_defaultSpecId}");
        Wrap(() => PartitionSpecUpdate.ThrowIfIncompatible(spec.Fields, schema));
        var order = _sortOrders.FirstOrDefault(o => o.OrderId == _defaultSortOrderId)
            ?? throw Invalid($"Cannot set default sort order to unknown sort order: {_defaultSortOrderId}");
        CheckCompatibility(order, schema);

        var metadataLog = _base is null
            ? []
            : AddPreviousFile(_base.MetadataLog, _previousFileLocation, _base.LastUpdatedMs, _properties);
        var snapshotLog = UpdateSnapshotLog();

        // The TableMetadata constructor's checks.
        if (_location is null)
            throw Invalid($"Table location is required in format v{_formatVersion}");
        if (_formatVersion == 1 && _lastSequenceNumber != 0)
            throw Invalid($"Sequence number must be 0 in v1: {_lastSequenceNumber}");
        foreach (var snapshot in _snapshots)
        {
            if (snapshot.SequenceNumber > _lastSequenceNumber)
                throw Invalid(
                    $"Invalid snapshot with sequence number {snapshot.SequenceNumber} greater than last sequence number {_lastSequenceNumber}");
        }
        CheckRefs();
        CheckTimestamps(snapshotLog.Select(e => e.TimestampMs), lastUpdatedMs,
            "[BUG] Expected sorted snapshot log entries.", "before last snapshot log entry at");
        CheckTimestamps(metadataLog.Select(e => e.TimestampMs), lastUpdatedMs,
            "[BUG] Expected sorted previous metadata log entries.", "before the latest metadata log entry timestamp");

        return new TableMetadata
        {
            FormatVersion = _formatVersion,
            TableUuid = _uuid,
            Location = StripTrailingSlash(_location),
            LastSequenceNumber = _lastSequenceNumber,
            LastUpdatedMs = lastUpdatedMs,
            LastColumnId = _lastColumnId,
            CurrentSchemaId = _currentSchemaId,
            Schemas = [.. _schemas],
            DefaultSpecId = _defaultSpecId,
            PartitionSpecs = [.. _specs],
            LastPartitionId = _lastPartitionId,
            DefaultSortOrderId = _defaultSortOrderId,
            SortOrders = [.. _sortOrders],
            Properties = new Dictionary<string, string>(_properties, StringComparer.Ordinal),
            CurrentSnapshotId = _currentSnapshotId >= 0 ? _currentSnapshotId : null,
            Snapshots = [.. _snapshots],
            SnapshotLog = snapshotLog,
            MetadataLog = metadataLog,
            Refs = new Dictionary<string, SnapshotRef>(_refs, StringComparer.Ordinal),
            NextRowId = _nextRowId,
            Statistics = _statistics.Count > 0 ? [.. _statistics] : null,
            PartitionStatistics = _partitionStatistics.Count > 0 ? [.. _partitionStatistics] : null,
            EncryptionKeys = _encryptionKeys.Count > 0 ? [.. _encryptionKeys] : null,
            StatsFields = _base?.StatsFields,
            AdditionalProperties = _base?.AdditionalProperties,
        };
    }

    private void CheckRefs()
    {
        foreach (var pair in _refs)
        {
            if (!_snapshots.Any(s => s.SnapshotId == pair.Value.SnapshotId))
                throw Invalid($"Snapshot for reference {pair.Key} does not exist in the existing snapshots list");
        }

        if (_refs.TryGetValue(SnapshotRefs.MainBranch, out var main))
        {
            if (_currentSnapshotId == -1)
                throw Invalid($"Current snapshot is not set, but main branch exists: {main.SnapshotId}");
            if (_currentSnapshotId != main.SnapshotId)
                throw Invalid($"Current snapshot ID does not match main branch ({_currentSnapshotId} != {main.SnapshotId})");
        }

        if (_currentSnapshotId != -1 && !_snapshots.Any(s => s.SnapshotId == _currentSnapshotId))
            throw Invalid("Invalid table metadata: Cannot find current version");
    }

    private static void CheckTimestamps(IEnumerable<long> log, long lastUpdatedMs, string unsorted, string before)
    {
        long? previous = null;
        foreach (var timestamp in log)
        {
            if (previous is { } p && timestamp - p < -OneMinuteMs)
                throw Invalid(unsorted);
            previous = timestamp;
        }
        if (previous is { } last && lastUpdatedMs - last < -OneMinuteMs)
            throw Invalid($"Invalid update timestamp {lastUpdatedMs}: {before} {last}");
    }

    /// <summary>Java's <c>addPreviousFile</c>: the base's file joins the log, which keeps at most
    /// <c>write.metadata.previous-versions-max</c> entries (from the NEW properties; at least 1, default 100).</summary>
    private static IReadOnlyList<MetadataLogEntry> AddPreviousFile(
        IReadOnlyList<MetadataLogEntry> previousFiles, string? previousFileLocation, long timestampMs,
        IReadOnlyDictionary<string, string> properties)
    {
        if (previousFileLocation is null)
            return previousFiles;
        int maxSize = Math.Max(1, properties.TryGetValue("write.metadata.previous-versions-max", out var text)
            ? ParseJavaInt(text)
            : 100);
        var log = previousFiles.Count >= maxSize
            ? previousFiles.Skip(previousFiles.Count - maxSize + 1).ToList()
            : previousFiles.ToList();
        log.Add(new MetadataLogEntry(timestampMs, previousFileLocation));
        return log;
    }

    /// <summary>
    /// Java's <c>updateSnapshotLog</c>: when a commit removed snapshots, an entry for a removed one drops the history
    /// before it (a gap would claim the next snapshot was current all along); a snapshot this commit made current and
    /// then superseded on <c>main</c> is left out.
    /// </summary>
    private IReadOnlyList<SnapshotLogEntry> UpdateSnapshotLog()
    {
        var added = new HashSet<long>();
        var intermediate = new HashSet<long>();
        foreach (var change in _changes)
        {
            if (change is TableUpdate.AddSnapshot add)
                added.Add(add.Snapshot.SnapshotId);
            else if (change is TableUpdate.SetSnapshotRef set && added.Contains(set.Ref.SnapshotId) &&
                     set.RefName == SnapshotRefs.MainBranch && set.Ref.SnapshotId != _currentSnapshotId)
                intermediate.Add(set.Ref.SnapshotId);
        }

        bool removed = _changes.Any(c => c is TableUpdate.RemoveSnapshots);
        if (intermediate.Count == 0 && !removed)
            return [.. _snapshotLog];

        var live = new HashSet<long>(_snapshots.Select(s => s.SnapshotId));
        var log = new List<SnapshotLogEntry>();
        foreach (var entry in _snapshotLog)
        {
            if (live.Contains(entry.SnapshotId))
            {
                if (!intermediate.Contains(entry.SnapshotId))
                    log.Add(entry);
            }
            else if (removed)
            {
                log.Clear();
            }
        }

        if (live.Contains(_currentSnapshotId) && (log.Count == 0 || log[^1].SnapshotId != _currentSnapshotId))
            throw Invalid("Cannot set invalid snapshot log: latest entry is not the current snapshot");
        return log;
    }

    // --- helpers ---------------------------------------------------------------------------------------------------

    private Schema? CurrentSchema() => _schemas.FirstOrDefault(s => s.SchemaId == _currentSchemaId);

    private bool IsAddedSnapshot(long snapshotId) =>
        _changes.OfType<TableUpdate.AddSnapshot>().Any(a => a.Snapshot.SnapshotId == snapshotId);

    private static CommitValidationException Invalid(string message) => new(message);

    /// <summary>Runs a check written for the evolution APIs, which throw <see cref="ArgumentException"/>, as a commit
    /// refusal.</summary>
    private static void Wrap(Action check)
    {
        try
        {
            check();
        }
        catch (ArgumentException e)
        {
            throw new CommitValidationException(e.Message, e);
        }
    }

    /// <summary>Java's <c>SortOrder.checkCompatibility</c>.</summary>
    private static void CheckCompatibility(SortOrder order, Schema schema)
    {
        foreach (var field in order.Fields)
        {
            var type = FindType(schema, field.SourceId)
                ?? throw Invalid($"Cannot find source column for sort field: {JavaSortField(field)}");
            if (type is NestedType)
                throw Invalid($"Cannot sort by non-primitive source field: {IcebergLiterals.JavaTypeText(type)}");
            if (field.Transform is not UnknownTransform && !field.Transform.CanTransform(type))
                throw Invalid(
                    $"Invalid source type {IcebergLiterals.JavaTypeText(type)} for transform: {PartitionSpecUpdate.TransformText(field.Transform)}");
        }
    }

    private static string JavaSortField(SortField field) =>
        $"{PartitionSpecUpdate.TransformText(field.Transform)}({field.SourceId}) " +
        $"{(field.Direction == SortDirection.Asc ? "ASC" : "DESC")} " +
        $"{(field.NullOrder == NullOrder.NullsFirst ? "NULLS FIRST" : "NULLS LAST")}";

    /// <summary>A partition spec as Java's <c>PartitionSpec.toString</c> writes it.</summary>
    private static string JavaSpec(PartitionSpec spec)
    {
        var text = new System.Text.StringBuilder("[");
        foreach (var field in spec.Fields)
            text.Append("\n  ").Append(PartitionSpecUpdate.JavaField(field));
        if (spec.Fields.Count > 0)
            text.Append('\n');
        return text.Append(']').ToString();
    }

    internal static IcebergType? FindType(Schema schema, int id)
    {
        return Find(schema.Fields);

        IcebergType? Find(IReadOnlyList<NestedField> fields)
        {
            foreach (var field in fields)
            {
                if (field.Id == id)
                    return field.Type;
                if (Within(field.Type) is { } inner)
                    return inner;
            }
            return null;
        }

        IcebergType? Within(IcebergType type) => type switch
        {
            StructType st => Find(st.Fields),
            ListType lt => lt.ElementId == id ? lt.ElementType : Within(lt.ElementType),
            MapType mt => mt.KeyId == id ? mt.KeyType : mt.ValueId == id ? mt.ValueType
                : Within(mt.KeyType) ?? Within(mt.ValueType),
            _ => null,
        };
    }

    private static bool HasSequentialIds(PartitionSpec spec)
    {
        for (int i = 0; i < spec.Fields.Count; i++)
        {
            if (spec.Fields[i].FieldId != UnpartitionedLastAssignedId + 1 + i)
                return false;
        }
        return true;
    }

    private static int LastAssignedFieldId(PartitionSpec spec) =>
        spec.Fields.Count == 0 ? UnpartitionedLastAssignedId : spec.Fields.Max(f => f.FieldId);

    /// <summary>Java's <c>LocationUtil.stripTrailingSlash</c>: trailing <c>/</c>s go, but not those of a bare
    /// <c>scheme://</c>.</summary>
    internal static string StripTrailingSlash(string location)
    {
        var result = location;
        while (result.EndsWith("/", StringComparison.Ordinal) && !result.EndsWith("://", StringComparison.Ordinal))
            result = result.Substring(0, result.Length - 1);
        return result;
    }

    /// <summary>Java's <c>Integer.parseInt</c> for a property, refusing what it refuses with its message.</summary>
    private static int ParseJavaInt(string text)
    {
        int start = text.Length > 0 && text[0] is '+' or '-' ? 1 : 0;
        bool digits = text.Length > start;
        for (int i = start; i < text.Length && digits; i++)
            digits = text[i] is >= '0' and <= '9';
        if (!digits || !int.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var value))
            throw Invalid($"For input string: \"{text}\"");
        return value;
    }

    /// <summary>Java's <c>Schema.sameSchema</c>: the same fields (ids, names, types, docs, defaults) and identifier
    /// fields; the schema id aside.</summary>
    internal static bool SameSchema(Schema a, Schema b) =>
        SameFields(a.Fields, b.Fields) &&
        new HashSet<int>(a.IdentifierFieldIds ?? []).SetEquals(b.IdentifierFieldIds ?? []);

    /// <summary>The same fields in the same order: ids, names, nullability, types, docs and defaults.</summary>
    internal static bool SameFields(IReadOnlyList<NestedField> a, IReadOnlyList<NestedField> b)
    {
        if (a.Count != b.Count)
            return false;
        for (int i = 0; i < a.Count; i++)
        {
            var (x, y) = (a[i], b[i]);
            if (x.Id != y.Id || x.Name != y.Name || x.IsRequired != y.IsRequired || x.Doc != y.Doc ||
                // The types first: a default is read as a value of its field's type, and need not be one of the other's.
                !SameType(x.Type, y.Type) ||
                !SameDefault(x.Type, x.InitialDefault, y.InitialDefault) || !SameDefault(x.Type, x.WriteDefault, y.WriteDefault))
                return false;
        }
        return true;
    }

    /// <summary>Whether two defaults are the same value, as Java compares its parsed literals: <c>"a"</c> and
    /// <c>"\u0061"</c> are one string. A default this library cannot parse as a value (a nested type's) compares by
    /// its JSON, and so does one outside what .NET's types hold (a date past the year 9999).</summary>
    private static bool SameDefault(IcebergType type, JsonElement? a, JsonElement? b)
    {
        bool aNull = a is null || a.Value.ValueKind == JsonValueKind.Null;
        bool bNull = b is null || b.Value.ValueKind == JsonValueKind.Null;
        if (aNull || bNull)
            return aNull && bNull;
        if (type is NestedType)
            return a!.Value.GetRawText() == b!.Value.GetRawText();
        try
        {
            if (!SingleValueJson.Parse(type, a!.Value).Equals(SingleValueJson.Parse(type, b!.Value)))
                return false;
        }
        catch (NotSupportedException)
        {
            return a!.Value.GetRawText() == b!.Value.GetRawText();
        }
        // Java compares a float or double default with Float.equals or Double.equals, which tell 0.0 from -0.0; .NET's
        // Equals does not. The values are equal here, so they differ only as zeros of two signs, which the text's sign
        // tells (.NET Framework's parser reads "-0.0" as 0.0).
        return type is not (FloatType or DoubleType) ||
               a.Value.ValueKind != JsonValueKind.Number || b.Value.ValueKind != JsonValueKind.Number ||
               a.Value.GetRawText().StartsWith("-", StringComparison.Ordinal) ==
               b.Value.GetRawText().StartsWith("-", StringComparison.Ordinal);
    }

    private static bool SameType(IcebergType a, IcebergType b) => (a, b) switch
    {
        (StructType x, StructType y) => SameFields(x.Fields, y.Fields),
        (ListType x, ListType y) => x.ElementId == y.ElementId && x.ElementRequired == y.ElementRequired &&
                                    SameType(x.ElementType, y.ElementType),
        (MapType x, MapType y) => x.KeyId == y.KeyId && x.ValueId == y.ValueId && x.ValueRequired == y.ValueRequired &&
                                  SameType(x.KeyType, y.KeyType) && SameType(x.ValueType, y.ValueType),
        _ => a.Equals(b),
    };

    /// <summary>Java's <c>SortOrder.sameOrder</c>: the same fields, the order id aside.</summary>
    internal static bool SameOrder(SortOrder a, SortOrder b)
    {
        if (a.Fields.Count != b.Fields.Count)
            return false;
        for (int i = 0; i < a.Fields.Count; i++)
        {
            var (x, y) = (a.Fields[i], b.Fields[i]);
            if (x.SourceId != y.SourceId || x.Direction != y.Direction || x.NullOrder != y.NullOrder ||
                PartitionSpecUpdate.TransformText(x.Transform) != PartitionSpecUpdate.TransformText(y.Transform) ||
                !(x.SourceIds ?? []).SequenceEqual(y.SourceIds ?? []))
                return false;
        }
        return true;
    }
}

/// <summary>
/// A refusal Iceberg Java raises as <c>RetryableValidationException</c>: the update is behind the table (an old
/// sequence number, a <c>first-row-id</c> behind <c>next-row-id</c>), so the client may succeed against newer metadata.
/// A server's commit turns it into <see cref="CommitFailedException"/>.
/// </summary>
internal sealed class RetryableCommitValidationException(string message) : CommitValidationException(message);
