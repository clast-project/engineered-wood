// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg;

using System.Globalization;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Checkpoint;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.RowTracking;
using EngineeredWood.DeltaLake.Snapshot;
using EngineeredWood.IO;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using DeltaSnapshot = global::EngineeredWood.DeltaLake.Snapshot.Snapshot;
using Ice = global::EngineeredWood.Iceberg;
using IceManifest = global::EngineeredWood.Iceberg.Manifest;

/// <summary>
/// UniForm for Iceberg: after each commit to a Delta table that enables <c>iceberg</c> in
/// <c>delta.universalFormat.enabledFormats</c>, writes Iceberg metadata describing the same data files, so that an
/// Iceberg reader sees the table as a Delta reader does.
/// </summary>
/// <remarks>
/// <para><b>Use.</b> Register one per table in <c>DeltaTableOptions.UniversalFormatConverters</c> (or the log
/// layer's <c>LogCommitOptions</c>), naming the table's location and a resolver that reaches it. The table must
/// enable IcebergCompatV1 or V2, as delta-spark requires.</para>
///
/// <para><b>Layout.</b> The Iceberg metadata goes under <c>&lt;table&gt;/metadata/</c>, in the Hadoop layout
/// (<c>vN.metadata.json</c> and <c>version-hint.text</c>), committed by create-if-absent. Any reader that opens a
/// table by its metadata file or by Hadoop path reads it; <see cref="Ice.FileSystemTables"/> opens it by location.
/// delta-spark keeps no such pointer outside Unity Catalog. Delta's VACUUM leaves <c>metadata/</c> alone.</para>
///
/// <para><b>What is converted.</b> The Iceberg table takes the Delta table's id as its <c>table-uuid</c> (and keeps it
/// when the Delta table is replaced, which gives it a new id, as Iceberg's own REPLACE keeps a table's uuid), format
/// version 2, the schema with the column-mapping ids as field ids (byte and short widened to int, Delta's
/// <c>timestamp</c> as <c>timestamptz</c>), identity partitioning on the Delta partition columns (partition field ids
/// from 1000), a name mapping, and the properties delta-spark sets: <c>delta-version</c>, <c>delta-timestamp</c>,
/// <c>schema.name-mapping.default</c>, and each <c>delta.universalformat.config.iceberg.&lt;key&gt;</c> table
/// property as <c>&lt;key&gt;</c>. Column metrics come from Delta's statistics; see
/// <see cref="IcebergDataFileConversion"/>.</para>
///
/// <para><b>Snapshots.</b> Each conversion brings the Iceberg table from the Delta version it was last converted at
/// (its <c>delta-version</c>) to the Delta snapshot it is given, by replaying the commits between, as delta-spark
/// does: each becomes its own Iceberg snapshot, an <c>append</c>, <c>delete</c>, <c>overwrite</c> or <c>replace</c>
/// (a rewrite: OPTIMIZE, REORG, a file listed again with new statistics), or none for a commit that changes no data
/// file. A commit's schema, partitioning and table properties are applied before its files. Each snapshot's sequence
/// number is its commit's Delta version (version 0 converts to sequence number 0), and its id is derived from the
/// version and the table-uuid (see <see cref="IcebergSnapshotIds"/>), so a conversion that is run again picks the
/// same ones. The replay is committed as one Iceberg metadata file, so a concurrent conversion sees all of it or none.
/// A conversion already done (<c>delta-version</c> at or past the version) does nothing.</para>
///
/// <para><b>In one snapshot.</b> Instead of replaying, a conversion brings the Iceberg table to the Delta snapshot in
/// one snapshot, adding the data files Iceberg does not list and removing those Delta no longer does, when the table
/// was never converted, more commits are pending than <see cref="IcebergConversionOptions.MaxPendingCommits"/>, a
/// commit file is gone, UniForm or IcebergCompat was off at a commit in between, or the replay would not end at the
/// Delta table's files. (A REPLACE of the Delta table is replayed like any commit: an overwrite, after its schema.) <see cref="IcebergConversionOptions.OnConverted"/> says which; see
/// <see cref="IcebergFullConversionReason"/>.</para>
///
/// <para><b>Not yet.</b> IcebergCompatV3 (row lineage, deletion vectors) is #1130.</para>
/// </remarks>
public sealed class IcebergUniversalFormatConverter : IUniversalFormatConverter
{
    /// <summary>The Iceberg table property holding the Delta version the table was last converted at.</summary>
    public const string DeltaVersionProperty = "delta-version";

    /// <summary>The Iceberg table property holding that version's commit timestamp, in milliseconds.</summary>
    public const string DeltaTimestampProperty = "delta-timestamp";

    /// <summary>Iceberg's default name-mapping property.</summary>
    public const string NameMappingProperty = "schema.name-mapping.default";

    /// <summary>
    /// The prefix of a Delta table property delta-spark copies to Iceberg: <c>&lt;prefix&gt;&lt;key&gt;</c> becomes
    /// the Iceberg property <c>&lt;key&gt;</c>. Matched without regard to case, as Spark's table properties are.
    /// </summary>
    public const string IcebergPropertyPrefix = "delta.universalformat.config.iceberg.";

    private const int FormatVersion = 2;
    private const int FirstPartitionFieldId = 1000;

    private readonly Ice.FileSystemTables _tables;
    private readonly StorageLocation _location;
    private readonly IcebergConversionOptions _options;

    /// <summary>Creates a converter for the Delta table at <paramref name="tableLocation"/>.</summary>
    /// <param name="resolver">Reaches the table's location: the Iceberg metadata is written there, and a data file
    /// whose row count the log does not record is read from there.</param>
    /// <param name="tableLocation">The Delta table's root, as an absolute location (<c>file:/...</c>,
    /// <c>s3://...</c>). Iceberg records data files by absolute location, so it must be the location readers reach
    /// the table at.</param>
    public IcebergUniversalFormatConverter(StorageResolver resolver, string tableLocation)
        : this(resolver, tableLocation, new IcebergConversionOptions())
    {
    }

    /// <summary>Creates a converter for the Delta table at <paramref name="tableLocation"/>, converting as
    /// <paramref name="options"/> say.</summary>
    /// <param name="resolver">Reaches the table's location.</param>
    /// <param name="tableLocation">The Delta table's root, as an absolute location.</param>
    /// <param name="options">How to convert.</param>
    public IcebergUniversalFormatConverter(StorageResolver resolver, string tableLocation, IcebergConversionOptions options)
    {
        if (resolver is null) throw new ArgumentNullException(nameof(resolver));
        if (options is null) throw new ArgumentNullException(nameof(options));
        if (options.MaxPendingCommits < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options), options.MaxPendingCommits, "MaxPendingCommits cannot be negative.");
        }
        _options = options;
        if (tableLocation is null) throw new ArgumentNullException(nameof(tableLocation));
        if (!StorageLocation.TryParse(tableLocation.TrimEnd('/'), out var location))
        {
            throw new ArgumentException(
                $"'{tableLocation}' is not an absolute location (s3://..., file:/...).", nameof(tableLocation));
        }
        _tables = new Ice.FileSystemTables(resolver);
        _location = location!;
    }

    /// <inheritdoc/>
    public string Format => "iceberg";

    /// <summary>The Delta table's location, which is also the Iceberg table's.</summary>
    public string TableLocation => _location.ToString();

    /// <inheritdoc/>
    public async ValueTask ConvertAsync(UniversalFormatConversionContext context, CancellationToken cancellationToken)
    {
        if (context is null) throw new ArgumentNullException(nameof(context));
        var snapshot = context.Snapshot;
        var metadata = snapshot.Metadata;

        var compat = Delta.IcebergCompat.GetVersion(metadata.Configuration);
        if (compat == Delta.IcebergCompatVersion.None)
        {
            throw new InvalidOperationException(
                "UniForm for Iceberg needs IcebergCompatV1 or V2 ('delta.enableIcebergCompatV2'), which keeps the " +
                "data files readable as Iceberg's; this table enables neither.");
        }
        if (compat == Delta.IcebergCompatVersion.V3)
        {
            throw new NotSupportedException(
                "Converting an IcebergCompatV3 table (format version 3, row lineage, deletion vectors) to Iceberg is " +
                "not supported yet (#1130).");
        }

        if (!Guid.TryParse(metadata.Id, out var tableId))
        {
            throw new InvalidOperationException(
                $"The Delta table's id '{metadata.Id}' is not a UUID; the Iceberg table takes it as its table-uuid.");
        }

        var target = Target.Of(snapshot);
        var properties = await PropertiesAsync(context, target.Schema, cancellationToken).ConfigureAwait(false);
        string location = _location.ToString();

        if (!await _tables.TableExistsAsync(location, cancellationToken).ConfigureAwait(false))
        {
            try
            {
                await _tables.CreateTableAsync(
                    CreateMetadata(tableId, target.Schema, target.PartitionColumns, properties), cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Ice.TableAlreadyExistsException)
            {
                // Another writer's conversion created it first; this one carries on from what it wrote.
            }
        }

        var current = await _tables.LoadTableAsync(location, cancellationToken).ConfigureAwait(false);
        if (IsConverted(current.Metadata, snapshot.Version))
        {
            Report(new IcebergConversionResult(
                ConvertedVersion(current.Metadata), snapshot.Version, IcebergConversionMode.AlreadyConverted,
                IcebergFullConversionReason.None, 0));
            return;
        }

        var conversion = new Conversion(context, tableId, target, properties);
        try
        {
            await _tables.CommitWithRetryAsync(
                location,
                (table, token) => UpdateAsync(table, conversion, token),
                options: null,
                cancellationToken).ConfigureAwait(false);
        }
        catch (AlreadyConvertedException ex)
        {
            // A concurrent conversion got there first.
            Report(new IcebergConversionResult(
                ex.ConvertedVersion, snapshot.Version, IcebergConversionMode.AlreadyConverted,
                IcebergFullConversionReason.None, 0));
            return;
        }
        Report(conversion.Result!);
    }

    private void Report(IcebergConversionResult result) => _options.OnConverted?.Invoke(result);

    /// <summary>The Delta table state a conversion brings Iceberg to, as Iceberg takes it.</summary>
    private sealed record Target(
        DeltaSnapshot Snapshot, IcebergSchemaConversion Schema, IReadOnlyList<string> PartitionColumns)
    {
        public static Target Of(DeltaSnapshot snapshot) => new(
            snapshot,
            IcebergSchemaConversion.Convert(snapshot.Schema, Delta.ColumnMapping.GetMode(snapshot.Metadata.Configuration)),
            snapshot.Metadata.PartitionColumns ?? []);
    }

    /// <summary>One conversion, across the attempts that commit it; <see cref="Result"/> is the last attempt's.</summary>
    private sealed class Conversion(
        UniversalFormatConversionContext context, Guid tableId, Target target,
        IReadOnlyDictionary<string, string> properties)
    {
        public UniversalFormatConversionContext Context { get; } = context;
        public Guid TableId { get; } = tableId;
        public Target Target { get; } = target;
        public IReadOnlyDictionary<string, string> Properties { get; } = properties;
        public IcebergConversionResult? Result { get; set; }

        // The commits read so far, by version, kept across attempts (a retry starts from a later version, or the same).
        public Dictionary<long, IReadOnlyList<DeltaAction>> Commits { get; } = [];
    }

    // ── One attempt ──

    private async ValueTask<Ice.TableMetadata> UpdateAsync(
        Ice.TableMetadata current, Conversion conversion, CancellationToken cancellationToken)
    {
        var snapshot = conversion.Target.Snapshot;

        // The Iceberg table is this Delta table's when its uuid is the Delta table's id, or when a conversion wrote it
        // (it records delta-version) and the Delta table was replaced since: a REPLACE gives a path-based Delta table
        // a new id (delta-spark keeps the id only for catalog-owned tables), and the Iceberg table, as Iceberg's own
        // REPLACE does, keeps its uuid and its history. Any other Iceberg table at the location is not this
        // conversion's to change. A table copied from elsewhere never gets here: its metadata names another location.
        bool converted = current.Properties.ContainsKey(DeltaVersionProperty);
        if (!Guid.TryParse(current.TableUuid, out var uuid) || (uuid != conversion.TableId && !converted))
        {
            throw new InvalidOperationException(
                $"The Iceberg table at '{_location}' is table {current.TableUuid}, not this Delta table " +
                $"({conversion.TableId}), and has no '{DeltaVersionProperty}': it was not written by a UniForm " +
                "conversion, and is left alone.");
        }
        long? from = ConvertedVersion(current);
        if (from >= snapshot.Version)
            throw new AlreadyConvertedException(from);

        var listed = await ListedFilesAsync(current, cancellationToken).ConfigureAwait(false);
        var (replay, reason) = await PlanReplayAsync(current, from, listed, conversion, cancellationToken)
            .ConfigureAwait(false);

        (Ice.TableMetadata Metadata, int Snapshots) updated = replay is not null
            ? await ReplayAsync(current, uuid, replay, conversion, cancellationToken).ConfigureAwait(false)
            : await ConvertFullAsync(current, uuid, listed, conversion, cancellationToken).ConfigureAwait(false);

        conversion.Result = new IcebergConversionResult(
            from, snapshot.Version,
            replay is not null ? IcebergConversionMode.Incremental : IcebergConversionMode.Full,
            reason, updated.Snapshots);
        return updated.Metadata;
    }

    /// <summary>
    /// Brings <paramref name="current"/> to the target in one snapshot: the files Delta lists and Iceberg does not are
    /// added, and the other way round.
    /// </summary>
    private async ValueTask<(Ice.TableMetadata, int)> ConvertFullAsync(
        Ice.TableMetadata current, Guid uuid, Listed listedFiles, Conversion conversion,
        CancellationToken cancellationToken)
    {
        var listed = listedFiles.DataFiles;
        var target = conversion.Target;
        var snapshot = target.Snapshot;

        // Schema, partitioning and properties first, so the snapshot below is written against them.
        var metadata = ApplyTableUpdates(current, target.Schema, target.PartitionColumns, conversion.Properties, full: true);
        var defaultSpec = metadata.PartitionSpecs.First(s => s.SpecId == metadata.DefaultSpecId);

        var wanted = WantedDataFiles(snapshot);
        var added = new List<IceManifest.DataFile>();
        foreach (var entry in wanted)
        {
            if (listed.Contains(entry.Key))
                continue;
            added.Add(await IcebergDataFileConversion.ConvertAsync(
                entry.Value, entry.Key, target.Schema, defaultSpec, target.PartitionColumns, _tables.Resolver,
                cancellationToken).ConfigureAwait(false));
        }
        var removed = listed.Where(path => !wanted.ContainsKey(path)).ToList();

        var deletes = listedFiles.DeleteFiles;
        if (added.Count == 0 && removed.Count == 0 && deletes.Count == 0)
            return (metadata, 0);

        // Delete files another writer committed would delete rows Delta has; only a row delta removes them.
        var producer = deletes.Count > 0 ? Mending(added, removed, deletes)
            : removed.Count == 0 ? Producer(IcebergCommitOperation.Append, added, removed, metadata)
            : Producer(IcebergCommitOperation.Overwrite, added, removed, metadata);
        return (await CommitSnapshotAsync(producer, metadata, snapshot.Version, uuid, cancellationToken)
            .ConfigureAwait(false), 1);
    }

    /// <summary>
    /// Replays <paramref name="replay"/> onto <paramref name="current"/>: each commit's table updates, then its snapshot.
    /// </summary>
    private async ValueTask<(Ice.TableMetadata, int)> ReplayAsync(
        Ice.TableMetadata current, Guid uuid, Replay replay, Conversion conversion, CancellationToken cancellationToken)
    {
        // The table as it was at the last conversion, before the first replayed snapshot: another Iceberg writer may
        // have changed its schema since.
        var initial = replay.Initial;
        var schema = initial.Schema;
        IReadOnlyList<string> partitionColumns = initial.PartitionColumns;
        var metadata = ApplyTableUpdates(
            current, schema, partitionColumns, CopiedProperties(initial.Snapshot.Metadata, schema), full: false);
        int snapshots = 0;
        foreach (var commit in replay.Commits)
        {
            if (commit.Metadata is { } changed)
            {
                schema = IcebergSchemaConversion.Convert(
                    Delta.DeltaSchemaSerializer.Parse(changed.SchemaString), Delta.ColumnMapping.GetMode(changed.Configuration));
                partitionColumns = changed.PartitionColumns ?? [];
                metadata = ApplyTableUpdates(
                    metadata, schema, partitionColumns, CopiedProperties(changed, schema), full: false);
            }

            var operation = commit.Operation;
            if (operation == IcebergCommitOperation.None)
                continue;

            var spec = metadata.PartitionSpecs.First(s => s.SpecId == metadata.DefaultSpecId);
            var added = new List<IceManifest.DataFile>(commit.Adds.Count);
            foreach (var add in commit.Adds)
            {
                added.Add(await IcebergDataFileConversion.ConvertAsync(
                    add.Value, add.Key, schema, spec, partitionColumns, _tables.Resolver, cancellationToken)
                    .ConfigureAwait(false));
            }
            var producer = Producer(operation, added, commit.Deleted, metadata);
            metadata = await CommitSnapshotAsync(producer, metadata, commit.Version, uuid, cancellationToken)
                .ConfigureAwait(false);
            snapshots++;
        }

        // The target's schema, partitioning and properties: delta-version and delta-timestamp, and anything the
        // commits' metadata did not set.
        var target = conversion.Target;
        metadata = ApplyTableUpdates(metadata, target.Schema, target.PartitionColumns, conversion.Properties, full: true);
        return (metadata, snapshots);
    }

    /// <summary>A row delta that adds <paramref name="added"/> and removes <paramref name="removed"/> and every delete
    /// file in <paramref name="deletes"/>.</summary>
    private Ice.RowDelta Mending(
        List<IceManifest.DataFile> added, List<string> removed, List<IceManifest.DataFile> deletes)
    {
        var delta = new Ice.RowDelta(_tables.Resolver);
        foreach (var file in added)
            delta.AddRows(file);
        foreach (string path in removed)
            delta.RemoveRows(Named(path));
        foreach (var file in deletes)
            delta.RemoveDeletes(file);
        return delta;
    }

    private static IceManifest.DataFile Named(string path) => new() { FilePath = path, RecordCount = 0, FileSizeInBytes = 0 };

    private Ice.SnapshotProducer Producer(
        IcebergCommitOperation operation, List<IceManifest.DataFile> added, IReadOnlyList<string> deleted,
        Ice.TableMetadata metadata)
    {
        switch (operation)
        {
            case IcebergCommitOperation.Append:
            {
                var append = new Ice.AppendFiles(_tables.Resolver);
                foreach (var file in added)
                    append.AppendFile(file);
                return append;
            }
            case IcebergCommitOperation.Delete:
            {
                var delete = new Ice.DeleteFiles(_tables.Resolver);
                foreach (string path in deleted)
                    delete.DeleteFile(path);
                return delete;
            }
            case IcebergCommitOperation.Rewrite:
            {
                // As delta-spark's RewriteHelper: no delete file may have come to apply to the files it replaces since
                // the snapshot it read.
                var rewrite = new Ice.RewriteFiles(_tables.Resolver);
                foreach (var file in added)
                    rewrite.AddFile(file);
                foreach (string path in deleted)
                    rewrite.DeleteFile(Named(path));
                if (metadata.CurrentSnapshotId is { } read)
                    rewrite.ValidateFromSnapshot(read);
                return rewrite;
            }
            case IcebergCommitOperation.Overwrite:
            {
                var overwrite = new Ice.OverwriteFiles(_tables.Resolver);
                foreach (var file in added)
                    overwrite.AddFile(file);
                foreach (string path in deleted)
                    overwrite.DeleteFile(Named(path));
                return overwrite;
            }
            default:
                throw new ArgumentOutOfRangeException(nameof(operation), operation, null);
        }
    }

    /// <summary>
    /// Commits <paramref name="producer"/>'s snapshot to <paramref name="metadata"/> at sequence number
    /// <paramref name="version"/>, with the id derived from the version (keyed on the Iceberg table's uuid, which
    /// outlives a REPLACE of the Delta table) unless the table holds it already. If another Iceberg writer has used
    /// that sequence number up, the snapshot takes the table's next one, as any Iceberg commit would.
    /// </summary>
    private static async ValueTask<Ice.TableMetadata> CommitSnapshotAsync(
        Ice.SnapshotProducer producer, Ice.TableMetadata metadata, long version, Guid uuid,
        CancellationToken cancellationToken)
    {
        long? snapshotId = IcebergSnapshotIds.For(version, uuid);
        if (snapshotId is { } id && metadata.Snapshots.Any(s => s.SnapshotId == id))
            snapshotId = null;
        bool first = version == 0 && metadata.LastSequenceNumber == 0 && metadata.Snapshots.Count == 0;
        long? sequenceNumber = version > metadata.LastSequenceNumber || first ? version : null;
        switch (producer)
        {
            case Ice.AppendFiles append:
                if (sequenceNumber is { } sa) append.UseSequenceNumber(sa);
                if (snapshotId is { } a) append.UseSnapshotId(a);
                break;
            case Ice.DeleteFiles delete:
                if (sequenceNumber is { } sd) delete.UseSequenceNumber(sd);
                if (snapshotId is { } d) delete.UseSnapshotId(d);
                break;
            case Ice.RewriteFiles rewrite:
                if (sequenceNumber is { } sr) rewrite.UseSequenceNumber(sr);
                if (snapshotId is { } r) rewrite.UseSnapshotId(r);
                break;
            case Ice.OverwriteFiles overwrite:
                if (sequenceNumber is { } so) overwrite.UseSequenceNumber(so);
                if (snapshotId is { } o) overwrite.UseSnapshotId(o);
                break;
            case Ice.RowDelta rowDelta:
                if (sequenceNumber is { } sm) rowDelta.UseSequenceNumber(sm);
                if (snapshotId is { } m) rowDelta.UseSnapshotId(m);
                break;
        }
        return await producer.ApplyAsync(metadata, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// <paramref name="current"/> with the schema, partitioning and properties set. A full update also removes a
    /// <c>delta-timestamp</c> the target has none for; a commit's own, part way through a replay, only sets.
    /// </summary>
    private static Ice.TableMetadata ApplyTableUpdates(
        Ice.TableMetadata current, IcebergSchemaConversion schema, IReadOnlyList<string> partitionColumns,
        IReadOnlyDictionary<string, string> properties, bool full)
    {
        var updates = new List<Ice.TableUpdate>();
        ThrowIfPartitionNameTaken(current, schema);
        AddSchemaUpdates(current, schema, updates);
        var spec = PartitionSpec(current, schema, partitionColumns);
        AddSpecUpdates(current, spec, updates);
        if (full)
        {
            AddPropertyUpdates(current.Properties, properties, updates);
        }
        else
        {
            var changed = properties.Where(p => !current.Properties.TryGetValue(p.Key, out string? v) || v != p.Value)
                .ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
            if (changed.Count > 0)
                updates.Add(new Ice.TableUpdate.SetProperties(changed));
        }
        return updates.Count > 0 ? new Ice.TableCommit([], updates).Apply(current) : current;
    }

    // ── Planning a replay ──

    /// <summary>The commits to replay, and the Delta table at the last conversion, which the first was written on.</summary>
    private sealed record Replay(IReadOnlyList<IcebergCommitReplay> Commits, Target Initial);

    /// <summary>
    /// The commits after <paramref name="from"/> to replay onto <paramref name="current"/>, or null and the reason to
    /// convert in one snapshot instead.
    /// </summary>
    private async ValueTask<(Replay? Replay, IcebergFullConversionReason Reason)> PlanReplayAsync(
        Ice.TableMetadata current, long? from, Listed listedFiles, Conversion conversion,
        CancellationToken cancellationToken)
    {
        var listed = listedFiles.DataFiles;
        var target = conversion.Target.Snapshot;
        if (from is not { } last)
            return (null, IcebergFullConversionReason.NotYetConverted);
        if (target.Version - last > _options.MaxPendingCommits)
            return (null, IcebergFullConversionReason.TooManyPendingCommits);
        if (Delta.IcebergCompat.GetVersion(target.Metadata.Configuration) >= Delta.IcebergCompatVersion.V3
            && RowTrackingConfig.IsEnabled(target.Metadata.Configuration)
            && current.FormatVersion <= 2)
        {
            // delta-spark's isRowTrackingJustEnabled (#1130: V3 is refused before this, for now).
            return (null, IcebergFullConversionReason.RowTrackingEnabled);
        }

        var log = conversion.Context.Log;
        var commits = new List<IcebergCommitReplay>((int)(target.Version - last));
        for (long version = last + 1; version <= target.Version; version++)
        {
            if (!conversion.Commits.TryGetValue(version, out var actions))
            {
                try
                {
                    actions = await log.ReadCommitAsync(version, cancellationToken).ConfigureAwait(false);
                }
                catch (FileNotFoundException)
                {
                    return (null, IcebergFullConversionReason.CommitsMissing);
                }
                conversion.Commits[version] = actions;
            }
            var commit = IcebergCommitReplay.From(version, actions, DataFileLocation);
            if (commit.Metadata is { } metadata)
            {
                if (!Delta.UniversalFormat.GetEnabledFormats(metadata.Configuration).Contains(Format)
                    || Delta.IcebergCompat.GetVersion(metadata.Configuration) == Delta.IcebergCompatVersion.None)
                {
                    return (null, IcebergFullConversionReason.UniversalFormatEnabled);
                }
            }
            commits.Add(commit);
        }

        // The replay starts from the Delta table at the last conversion, as delta-spark's (getSnapshotAt): Iceberg
        // must list that version's files, or something else changed the Iceberg table, and every snapshot replayed
        // onto it would be wrong; only a diff mends it.
        DeltaSnapshot before;
        try
        {
            before = await SnapshotBuilder.BuildAsync(
                log, new CheckpointReader(log.FileSystem), atVersion: last, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DeltaFormatException or InvalidOperationException)
        {
            return (null, IcebergFullConversionReason.CommitsMissing);
        }
        if (listedFiles.DeleteFiles.Count > 0 || !SameFiles(listed, WantedDataFiles(before)))
            return (null, IcebergFullConversionReason.ReplayDiverged);

        // And replayed, the commits must leave the files Delta lists now.
        var live = new HashSet<string>(listed, StringComparer.Ordinal);
        foreach (var commit in commits)
            commit.Apply(live);
        if (!SameFiles(live, WantedDataFiles(target)))
            return (null, IcebergFullConversionReason.ReplayDiverged);

        return (new Replay(commits, Target.Of(before)), default);
    }

    private static bool SameFiles(HashSet<string> files, IReadOnlyDictionary<string, AddFile> wanted) =>
        files.Count == wanted.Count && files.All(wanted.ContainsKey);

    /// <summary>The data files the Delta snapshot lists, by Iceberg location.</summary>
    private Dictionary<string, AddFile> WantedDataFiles(DeltaSnapshot snapshot)
    {
        var wanted = new Dictionary<string, AddFile>(StringComparer.Ordinal);
        foreach (var add in snapshot.ActiveFiles.Values)
            wanted[DataFileLocation(add.Path)] = add;
        return wanted;
    }

    private static long? ConvertedVersion(Ice.TableMetadata metadata) =>
        metadata.Properties.TryGetValue(DeltaVersionProperty, out string? text)
        && long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out long converted)
            ? converted
            : null;

    private static bool IsConverted(Ice.TableMetadata metadata, long version) =>
        ConvertedVersion(metadata) >= version;

    /// <summary>Thrown out of an attempt that finds the version converted already, so nothing is committed.</summary>
    private sealed class AlreadyConvertedException(long? convertedVersion) : Exception
    {
        public long? ConvertedVersion { get; } = convertedVersion;
    }

    // ── Creation ──

    private Ice.TableMetadata CreateMetadata(
        Guid tableId,
        IcebergSchemaConversion schema,
        IReadOnlyList<string> partitionColumns,
        IReadOnlyDictionary<string, string> properties)
    {
        // Created without delta-version: the first conversion's commit sets it, with the snapshot.
        var initial = properties.Where(p => p.Key != DeltaVersionProperty)
            .ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
        var spec = PartitionSpec(current: null, schema, partitionColumns);
        return new Ice.TableCommit(
            [new Ice.TableRequirement.AssertCreate()],
            [
                new Ice.TableUpdate.AssignUuid(tableId.ToString("D")),
                new Ice.TableUpdate.UpgradeFormatVersion(FormatVersion),
                new Ice.TableUpdate.AddSchema(new Ice.Schema(0, schema.Fields)),
                new Ice.TableUpdate.SetCurrentSchema(Ice.TableUpdate.LastAdded),
                new Ice.TableUpdate.AddPartitionSpec(spec),
                new Ice.TableUpdate.SetDefaultSpec(Ice.TableUpdate.LastAdded),
                new Ice.TableUpdate.AddSortOrder(Ice.SortOrder.Unsorted),
                new Ice.TableUpdate.SetDefaultSortOrder(Ice.TableUpdate.LastAdded),
                new Ice.TableUpdate.SetLocation(_location.ToString()),
                new Ice.TableUpdate.SetProperties(initial),
            ]).Apply(null);
    }

    // ── Schema ──

    /// <summary>
    /// Refuses a schema in which a column has the name of a partition field (of any spec, current or historical) whose
    /// source is another column still in the schema: a partition column renamed, then its old name given to a new
    /// column. Iceberg checks every spec's names against the current schema, as Java does when it re-binds them, and a
    /// spec cannot be changed once written, so no Iceberg table can follow this Delta schema. delta-spark names its
    /// identity fields after their columns as well, and its Iceberg refuses the same schema.
    /// </summary>
    private static void ThrowIfPartitionNameTaken(Ice.TableMetadata current, IcebergSchemaConversion schema)
    {
        var ids = new HashSet<int>(schema.Fields.Select(f => f.Id));
        foreach (var spec in current.PartitionSpecs)
        {
            foreach (var field in spec.Fields)
            {
                if (schema.TryGetTopLevel(field.Name, out var column) && column.Id != field.SourceId
                    && ids.Contains(field.SourceId))
                {
                    throw new NotSupportedException(
                        $"Column '{field.Name}' (field id {column.Id}) has the name of partition field '{field.Name}' of " +
                        $"Iceberg partition spec {spec.SpecId}, whose source is another column (field id " +
                        $"{field.SourceId}). Iceberg cannot rename a partition field once a spec is written, so it " +
                        "cannot take this schema; the Iceberg table stays at the last version converted.");
                }
            }
        }
    }

    private static void AddSchemaUpdates(
        Ice.TableMetadata current, IcebergSchemaConversion schema, List<Ice.TableUpdate> updates)
    {
        var currentSchema = current.Schemas.First(s => s.SchemaId == current.CurrentSchemaId);
        if (SameFields(currentSchema.Fields, schema.Fields))
            return;

        // An earlier schema can come back (a column dropped and the drop undone by a RESTORE): Iceberg reuses its id.
        foreach (var earlier in current.Schemas)
        {
            if (SameFields(earlier.Fields, schema.Fields))
            {
                updates.Add(new Ice.TableUpdate.SetCurrentSchema(earlier.SchemaId));
                return;
            }
        }

        int schemaId = current.Schemas.Max(s => s.SchemaId) + 1;
        updates.Add(new Ice.TableUpdate.AddSchema(new Ice.Schema(schemaId, schema.Fields)));
        updates.Add(new Ice.TableUpdate.SetCurrentSchema(Ice.TableUpdate.LastAdded));
    }

    private static bool SameFields(IReadOnlyList<Ice.NestedField> a, IReadOnlyList<Ice.NestedField> b)
    {
        if (a.Count != b.Count)
            return false;
        for (int i = 0; i < a.Count; i++)
        {
            var (x, y) = (a[i], b[i]);
            if (x.Id != y.Id || x.Name != y.Name || x.IsRequired != y.IsRequired || x.Doc != y.Doc
                || x.InitialDefault is not null || x.WriteDefault is not null || !SameType(x.Type, y.Type))
            {
                return false;
            }
        }
        return true;
    }

    private static bool SameType(Ice.IcebergType a, Ice.IcebergType b) => (a, b) switch
    {
        (Ice.StructType x, Ice.StructType y) => SameFields(x.Fields, y.Fields),
        (Ice.ListType x, Ice.ListType y) =>
            x.ElementId == y.ElementId && x.ElementRequired == y.ElementRequired && SameType(x.ElementType, y.ElementType),
        (Ice.MapType x, Ice.MapType y) =>
            x.KeyId == y.KeyId && x.ValueId == y.ValueId && x.ValueRequired == y.ValueRequired
            && SameType(x.KeyType, y.KeyType) && SameType(x.ValueType, y.ValueType),
        (Ice.PrimitiveType x, Ice.PrimitiveType y) => x.Equals(y),
        _ => false,
    };

    // ── Partitioning ──

    /// <summary>
    /// Identity partitioning on the Delta partition columns, in order, each field named after its column, as
    /// delta-spark's <c>createPartitionSpec</c> builds it. A field keeps the id an earlier spec gave the same column;
    /// a new one takes the next id from 1000.
    /// </summary>
    private static Ice.PartitionSpec PartitionSpec(
        Ice.TableMetadata? current, IcebergSchemaConversion schema, IReadOnlyList<string> partitionColumns)
    {
        if (partitionColumns.Count == 0)
            return Ice.PartitionSpec.Unpartitioned;

        int lastId = Math.Max(FirstPartitionFieldId - 1, current?.LastPartitionId ?? 0);
        var fields = new List<Ice.PartitionField>(partitionColumns.Count);
        foreach (string name in partitionColumns)
        {
            if (!schema.TryGetTopLevel(name, out var column))
            {
                throw new NotSupportedException(
                    $"Partition column '{name}' is not a top-level column of a type Iceberg can partition by.");
            }
            int? reused = current?.PartitionSpecs
                .SelectMany(s => s.Fields)
                .Where(f => f.SourceId == column.Id && f.Transform is Ice.IdentityTransform)
                .Select(f => (int?)f.FieldId)
                .FirstOrDefault();
            fields.Add(new Ice.PartitionField(column.Id, reused ?? ++lastId, name, Ice.Transform.Identity));
        }
        return new Ice.PartitionSpec(0, fields);
    }

    private static void AddSpecUpdates(Ice.TableMetadata current, Ice.PartitionSpec spec, List<Ice.TableUpdate> updates)
    {
        var defaultSpec = current.PartitionSpecs.First(s => s.SpecId == current.DefaultSpecId);
        if (SameSpec(defaultSpec, spec))
            return;
        foreach (var earlier in current.PartitionSpecs)
        {
            if (SameSpec(earlier, spec))
            {
                updates.Add(new Ice.TableUpdate.SetDefaultSpec(earlier.SpecId));
                return;
            }
        }
        updates.Add(new Ice.TableUpdate.AddPartitionSpec(spec));
        updates.Add(new Ice.TableUpdate.SetDefaultSpec(Ice.TableUpdate.LastAdded));
    }

    // Iceberg's own test for reusing a spec: the same source, transform and name, field by field.
    private static bool SameSpec(Ice.PartitionSpec a, Ice.PartitionSpec b)
    {
        if (a.Fields.Count != b.Fields.Count)
            return false;
        for (int i = 0; i < a.Fields.Count; i++)
        {
            var (x, y) = (a.Fields[i], b.Fields[i]);
            if (x.SourceId != y.SourceId || x.Name != y.Name || !x.Transform.Equals(y.Transform))
                return false;
        }
        return true;
    }

    // ── Properties ──

    private static async ValueTask<IReadOnlyDictionary<string, string>> PropertiesAsync(
        UniversalFormatConversionContext context, IcebergSchemaConversion schema, CancellationToken cancellationToken)
    {
        var snapshot = context.Snapshot;
        var properties = CopiedProperties(snapshot.Metadata, schema);
        properties[DeltaVersionProperty] = snapshot.Version.ToString(CultureInfo.InvariantCulture);
        if (await CommitTimestampAsync(context.Log, snapshot, cancellationToken).ConfigureAwait(false) is { } ms)
            properties[DeltaTimestampProperty] = ms.ToString(CultureInfo.InvariantCulture);
        return properties;
    }

    /// <summary>
    /// The Iceberg properties a Delta <c>metaData</c> sets: each <c>delta.universalformat.config.iceberg.&lt;key&gt;</c>
    /// as <c>&lt;key&gt;</c>, and the name mapping of its schema.
    /// </summary>
    private static Dictionary<string, string> CopiedProperties(MetadataAction metadata, IcebergSchemaConversion schema)
    {
        var properties = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var entry in metadata.Configuration ?? new Dictionary<string, string>())
        {
            if (entry.Key.Length > IcebergPropertyPrefix.Length
                && entry.Key.StartsWith(IcebergPropertyPrefix, StringComparison.OrdinalIgnoreCase))
            {
                string key = entry.Key.Substring(IcebergPropertyPrefix.Length);
                // Properties Iceberg derives from the metadata itself (format-version, ...) are not a table's to set.
                if (!Ice.TableMetadata.ReservedProperties.Contains(key))
                    properties[key] = entry.Value;
            }
        }
        properties[NameMappingProperty] = schema.NameMappingJson;
        return properties;
    }

    /// <summary>
    /// The commit's timestamp: its in-commit timestamp, or the <c>timestamp</c> its <c>commitInfo</c> records.
    /// delta-spark uses the snapshot's timestamp, which is the in-commit timestamp or the commit file's modification
    /// time; the commit info's is the writer's clock when it wrote that file.
    /// </summary>
    private static async ValueTask<long?> CommitTimestampAsync(
        TransactionLog log, DeltaSnapshot snapshot, CancellationToken cancellationToken)
    {
        if (snapshot.InCommitTimestamp is { } ict)
            return ict;
        try
        {
            var actions = await log.ReadCommitAsync(snapshot.Version, cancellationToken).ConfigureAwait(false);
            foreach (var action in actions)
            {
                if (action is CommitInfo info
                    && info.GetValue("timestamp") is { ValueKind: System.Text.Json.JsonValueKind.Number } ts
                    && ts.TryGetInt64(out long ms))
                {
                    return ms;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // A commit file cleaned up since, or one that cannot be read: the property is left out.
        }
        return null;
    }

    /// <summary>
    /// The updates that set <paramref name="wanted"/>: the properties that differ, and the removal of a
    /// <c>delta-timestamp</c> the version being converted has none for, so that it does not carry the previous
    /// version's commit time.
    /// </summary>
    internal static void AddPropertyUpdates(
        IReadOnlyDictionary<string, string> current, IReadOnlyDictionary<string, string> wanted, List<Ice.TableUpdate> updates)
    {
        var changed = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var entry in wanted)
        {
            if (!current.TryGetValue(entry.Key, out string? value) || value != entry.Value)
                changed[entry.Key] = entry.Value;
        }
        if (changed.Count > 0)
            updates.Add(new Ice.TableUpdate.SetProperties(changed));
        if (!wanted.ContainsKey(DeltaTimestampProperty) && current.ContainsKey(DeltaTimestampProperty))
            updates.Add(new Ice.TableUpdate.RemoveProperties([DeltaTimestampProperty]));
    }

    // ── Files ──

    /// <summary>
    /// The absolute location an <c>add</c> path names, as Iceberg records it: decoded, since Iceberg paths are not
    /// percent-encoded (an Iceberg reader takes <c>x%20y.parquet</c> as those nine characters).
    /// </summary>
    private string DataFileLocation(string path) => DataFileLocation(_location, path);

    internal static string DataFileLocation(StorageLocation table, string path)
    {
        if (!DeltaFileLocator.IsAbsolute(path))
            return table.Combine(DeltaPath.Decode(path)).ToString();

        // A StorageLocation parsed from a percent-encoded URI compares by its decoded segments but prints as given,
        // so the decoded text is rebuilt from its segments: under the table, in the table's spelling.
        var location = DeltaFileLocator.AbsoluteLocation(path);
        if (location.IsUnder(table))
            return table.Combine(location.RelativeTo(table)).ToString();
        if (location.IsFile)
            return location.LocalPath!;

        // Elsewhere (a shallow clone's source file), from the root of its scheme and authority.
        int colon = path.IndexOf(':');
        int pathStart = string.CompareOrdinal(path, colon, "://", 0, 3) == 0 ? path.IndexOf('/', colon + 3) : colon + 1;
        var root = StorageLocation.Parse(pathStart < 0 ? path : path.Substring(0, pathStart));
        return root.Combine(location.RelativeTo(root)).ToString();
    }

    /// <summary>The files the current Iceberg snapshot lists: its data files, by location, and its delete files.</summary>
    private sealed record Listed(HashSet<string> DataFiles, List<IceManifest.DataFile> DeleteFiles);

    /// <summary>The files the current Iceberg snapshot lists. A conversion writes no delete files (IcebergCompat V1 and
    /// V2 tables have no deletion vectors), so any it finds were committed by another writer.</summary>
    private async ValueTask<Listed> ListedFilesAsync(Ice.TableMetadata metadata, CancellationToken cancellationToken)
    {
        var files = new HashSet<string>(StringComparer.Ordinal);
        var deletes = new List<IceManifest.DataFile>();
        if (metadata.CurrentSnapshotId is not { } currentId)
            return new Listed(files, deletes);
        var snapshot = metadata.Snapshots.First(s => s.SnapshotId == currentId);

        var list = _tables.Resolver.Resolve(snapshot.ManifestList);
        var manifests = await IceManifest.ManifestIO.ReadManifestListAsync(list.FileSystem, list.Path, cancellationToken)
            .ConfigureAwait(false);
        foreach (var manifest in manifests)
        {
            var resolved = _tables.Resolver.Resolve(manifest.ManifestPath);
            var entries = await IceManifest.ManifestIO.ReadManifestAsync(resolved.FileSystem, resolved.Path, cancellationToken)
                .ConfigureAwait(false);
            foreach (var entry in entries)
            {
                if (entry.Status == IceManifest.ManifestEntryStatus.Deleted)
                    continue;
                if (manifest.Content == IceManifest.ManifestContent.Data)
                    files.Add(entry.DataFile.FilePath);
                else
                    deletes.Add(entry.DataFile);
            }
        }
        return new Listed(files, deletes);
    }
}
