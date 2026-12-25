// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg;

using System.Globalization;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Checkpoint;
using EngineeredWood.DeltaLake.DeletionVectors;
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
/// enable IcebergCompatV1, V2 or V3, as delta-spark requires.</para>
///
/// <para><b>Layout.</b> The Iceberg metadata goes under <c>&lt;table&gt;/metadata/</c>, in the Hadoop layout
/// (<c>vN.metadata.json</c> and <c>version-hint.text</c>), committed by create-if-absent. Any reader that opens a
/// table by its metadata file or by Hadoop path reads it; <see cref="Ice.FileSystemTables"/> opens it by location.
/// delta-spark keeps no such pointer outside Unity Catalog. Delta's VACUUM leaves <c>metadata/</c> alone.</para>
///
/// <para><b>What is converted.</b> The Iceberg table takes the Delta table's id as its <c>table-uuid</c> (and keeps it
/// when the Delta table is replaced, which gives it a new id, as Iceberg's own REPLACE keeps a table's uuid), format
/// version 2 (3 for IcebergCompatV3), the schema with the column-mapping ids as field ids (byte and short widened to int, Delta's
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
/// number is its commit's Delta version (version 0 converts to sequence number 0), and its id is Iceberg's random one,
/// as delta-spark's is: a snapshot is found by its sequence number, not its id. The replay is committed as one Iceberg metadata file, so a concurrent conversion sees all of it or none.
/// A conversion already done (<c>delta-version</c> at or past the version) does nothing.</para>
///
/// <para><b>In one snapshot.</b> Instead of replaying, a conversion brings the Iceberg table to the Delta snapshot in
/// one snapshot, adding the data files Iceberg does not list and removing those Delta no longer does, when the table
/// was never converted, more commits are pending than <see cref="IcebergConversionOptions.MaxPendingCommits"/>, a
/// commit file is gone, UniForm or IcebergCompat was off at a commit in between, a commit in between cannot be
/// converted (a column type Iceberg has no counterpart for, dropped since), or the replay would not end at the
/// Delta table's files. (A REPLACE of the Delta table is replayed like any commit: an overwrite, after its schema.) <see cref="IcebergConversionOptions.OnConverted"/> says which; see
/// <see cref="IcebergFullConversionReason"/>.</para>
///
/// <para><b>IcebergCompatV3.</b> The Iceberg table is format version 3, and its row lineage is Delta's row tracking:
/// each data file's <c>first_row_id</c> is its <c>baseRowId</c>, and its data sequence number its
/// <c>defaultRowCommitVersion</c>, so that a row's <c>_row_id</c> and <c>_last_updated_sequence_number</c> are its
/// Delta row id and row commit version (materialized ones, after an UPDATE, are read from the file, as Iceberg reads
/// its own). The table's <c>next-row-id</c> lies past Delta's high-water mark, which the property
/// <c>delta-high-water-mark</c> holds. A Delta deletion vector, file-backed or inline, is copied into a Puffin file under
/// <c>metadata/</c> (see <see cref="IcebergDeletionVectorConversion"/>), and a commit that changes one is a row delta
/// (<c>delete</c> or <c>overwrite</c>); a vector-only change keeps the data file listed as it was. An Iceberg table
/// older than version 3 is upgraded and its files listed again with Delta's row ids (a full conversion,
/// <see cref="IcebergFullConversionReason.RowTrackingEnabled"/>). A first commit at version 0 that adds deletion vectors
/// takes sequence number 1, since no delete file can be numbered 0; its files' data sequence numbers stay 0.</para>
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

    /// <summary>
    /// The Iceberg table property holding the Delta table's row-tracking high-water mark (the highest row id handed
    /// out), on an IcebergCompatV3 table, as delta-spark writes it.
    /// </summary>
    public const string DeltaHighWaterMarkProperty = "delta-high-water-mark";

    /// <summary>The Iceberg property bounding a snapshot's age when snapshots are expired.</summary>
    public const string MaxSnapshotAgeProperty = "history.expire.max-snapshot-age-ms";

    /// <summary>The Iceberg property for the snapshots expiry always keeps.</summary>
    public const string MinSnapshotsToKeepProperty = "history.expire.min-snapshots-to-keep";

    // Iceberg's defaults for the two (TableProperties.MAX_SNAPSHOT_AGE_MS_DEFAULT, MIN_SNAPSHOTS_TO_KEEP_DEFAULT).
    private const long DefaultMaxSnapshotAgeMs = 432_000_000;
    private const int DefaultMinSnapshotsToKeep = 1;

    // Delta's defaults for delta.logRetentionDuration and delta.deletedFileRetentionDuration.
    private static readonly TimeSpan DefaultLogRetention = TimeSpan.FromDays(30);
    private static readonly TimeSpan DefaultDeletedFileRetention = TimeSpan.FromDays(7);

    // The Delta operation after which a conversion expires snapshots, as delta-spark's does.
    private const string OptimizeOperation = "OPTIMIZE";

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
        // Delta may set write.metadata.path among the Iceberg properties; the converter keeps its metadata files under
        // <location>/metadata regardless, in the Hadoop layout (#1172).
        _tables = new Ice.FileSystemTables(resolver, allowsWriteMetadataPath: true);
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
                "UniForm for Iceberg needs IcebergCompatV1, V2 or V3 ('delta.enableIcebergCompatV1', " +
                "'delta.enableIcebergCompatV2' or 'delta.enableIcebergCompatV3'), which keeps the data files readable " +
                "as Iceberg's; this table enables none.");
        }
        int formatVersion = compat >= Delta.IcebergCompatVersion.V3 ? 3 : 2;

        if (!Guid.TryParse(metadata.Id, out var tableId))
        {
            throw new InvalidOperationException(
                $"The Delta table's id '{metadata.Id}' is not a UUID; the Iceberg table takes it as its table-uuid.");
        }

        var target = Target.Of(snapshot, formatVersion);
        var properties = await PropertiesAsync(context, target.Schema, formatVersion, cancellationToken).ConfigureAwait(false);
        string location = _location.ToString();

        if (!await _tables.TableExistsAsync(location, cancellationToken).ConfigureAwait(false))
        {
            try
            {
                await _tables.CreateTableAsync(
                    CreateMetadata(tableId, target, properties, formatVersion), cancellationToken)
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

        var conversion = new Conversion(context, tableId, target, properties, formatVersion,
            new DeletionVectorReader(context.Log.FileSystem, _tables.Resolver))
        {
            Expire = await OperationAsync(context.Log, snapshot.Version, cancellationToken).ConfigureAwait(false)
                == OptimizeOperation,
        };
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
        // The expired snapshots' files, once the commit that drops them has landed: before it, a failed commit would
        // leave the table naming files that are gone. A file left behind is only an orphan, so a failure to delete
        // one is not the conversion's.
        foreach (string file in conversion.ExpiredFiles)
        {
            try
            {
                var resolved = _tables.Resolver.Resolve(file);
                await resolved.FileSystem.DeleteAsync(resolved.Path, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
            }
        }
        Report(conversion.Result!);
    }

    private void Report(IcebergConversionResult result) => _options.OnConverted?.Invoke(result);

    /// <summary>The Delta table state a conversion brings Iceberg to, as Iceberg takes it.</summary>
    private sealed record Target(
        DeltaSnapshot Snapshot, IcebergSchemaConversion Schema, IReadOnlyList<string> PartitionColumns)
    {
        public static Target Of(DeltaSnapshot snapshot, int formatVersion) => new(
            snapshot,
            IcebergSchemaConversion.Convert(
                snapshot.Schema, Delta.ColumnMapping.GetMode(snapshot.Metadata.Configuration), formatVersion),
            snapshot.Metadata.PartitionColumns ?? []);
    }

    /// <summary>One conversion, across the attempts that commit it; <see cref="Result"/> is the last attempt's.</summary>
    private sealed class Conversion(
        UniversalFormatConversionContext context, Guid tableId, Target target,
        IReadOnlyDictionary<string, string> properties, int formatVersion, DeletionVectorReader vectorReader)
    {
        public UniversalFormatConversionContext Context { get; } = context;
        public Guid TableId { get; } = tableId;
        public Target Target { get; } = target;
        public IReadOnlyDictionary<string, string> Properties { get; } = properties;

        /// <summary>The Iceberg format version the target takes: 3 for IcebergCompatV3, else 2.</summary>
        public int FormatVersion { get; } = formatVersion;

        public DeletionVectorReader VectorReader { get; } = vectorReader;
        public IcebergConversionResult? Result { get; set; }

        /// <summary>Whether the converted commit is an OPTIMIZE, after which snapshots are expired.</summary>
        public bool Expire { get; set; }

        /// <summary>The files the last attempt's expiry leaves unreferenced, under the table's metadata directory.</summary>
        public IReadOnlyList<string> ExpiredFiles { get; set; } = [];

        // The deletion vectors written so far, by data file and Delta vector, kept across attempts so that a retry
        // does not copy them again.
        public Dictionary<(string DataFile, string Vector), IceManifest.DataFile> Vectors { get; } = [];

        // The footers of the Puffin files read so far, by location, kept across attempts (a Puffin file never changes).
        public Dictionary<string, Ice.Puffin.PuffinFile> Footers { get; } = new(StringComparer.Ordinal);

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
        var (replay, reason, previous) = await PlanReplayAsync(current, from, listed, conversion, cancellationToken)
            .ConfigureAwait(false);
        // The Delta metadata at the last conversion, to remove what it gave Iceberg and Delta no longer does.
        if (previous is null && from is { } lastConverted)
            previous = await MetadataAtAsync(conversion.Context.Log, lastConverted, cancellationToken).ConfigureAwait(false);

        (Ice.TableMetadata Metadata, int Snapshots) updated = (current, 0);
        Exception? replayFailure = null;
        if (replay is not null)
        {
            try
            {
                updated = await ReplayAsync(current, replay, listed, conversion, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // A commit on the way cannot be converted: a schema Iceberg refuses, a file VACUUM has deleted since.
                // Every later conversion would replay it again and fail again, though the target itself may convert. Any
                // failure counts, since a missing file has no common exception across object stores; if it is one the
                // target shares, the conversion below fails too, and reports it. What the replay wrote is left for
                // orphan-file removal, as a lost attempt's files are.
                (replay, reason, replayFailure) = (null, IcebergFullConversionReason.CommitNotConvertible, ex);
            }
        }
        if (replay is null)
            updated = await ConvertFullAsync(current, listed, conversion, previous, cancellationToken).ConfigureAwait(false);

        // Delta has given out every row id up to its high-water mark, some perhaps to rows Iceberg never listed (added
        // and removed in commits a full conversion passes over): Iceberg must not give them out again.
        if (updated.Metadata.NextRowId is { } nextRowId
            && RowTrackingConfig.TryReadHighWaterMark(snapshot.DomainMetadata) is { } highWaterMark
            && nextRowId <= highWaterMark)
        {
            updated.Metadata = updated.Metadata with { NextRowId = checked(highWaterMark + 1) };
        }

        int expired = 0;
        conversion.ExpiredFiles = [];
        if (conversion.Expire)
            (updated.Metadata, expired) = await ExpireAsync(updated.Metadata, conversion, cancellationToken).ConfigureAwait(false);

        conversion.Result = new IcebergConversionResult(
            from, snapshot.Version,
            replay is not null ? IcebergConversionMode.Incremental : IcebergConversionMode.Full,
            reason, updated.Snapshots)
        {
            SnapshotsExpired = expired,
            ReplayFailure = replayFailure,
        };
        return updated.Metadata;
    }

    /// <summary>
    /// <para>Expires the snapshots of <paramref name="metadata"/> older than <c>history.expire.max-snapshot-age-ms</c>
    /// (5 days by default), keeping the last <c>history.expire.min-snapshots-to-keep</c> (1), in the commit that
    /// converts an OPTIMIZE, as delta-spark's converter does (<c>IcebergConverter.expireIcebergSnapshot</c>).</para>
    /// <para>Of the files no kept snapshot reaches, only those under the table's <c>metadata/</c> directory are to be
    /// deleted (manifest lists, manifests, the Puffin files this converter copies deletion vectors into, and expired
    /// snapshots' statistics files), and
    /// none when <c>write.metadata.path</c> moves the metadata elsewhere, as delta-spark deletes them: a data file is
    /// the Delta table's, for VACUUM to delete.</para>
    /// </summary>
    private async ValueTask<(Ice.TableMetadata, int)> ExpireAsync(
        Ice.TableMetadata metadata, Conversion conversion, CancellationToken cancellationToken)
    {
        long maxAge = EffectiveMaxSnapshotAgeMs(metadata.Properties, conversion.Target.Snapshot.Metadata.Configuration);
        int minToKeep = metadata.Properties.TryGetValue(MinSnapshotsToKeepProperty, out string? keep)
            && int.TryParse(keep, NumberStyles.Integer, CultureInfo.InvariantCulture, out int parsedKeep)
            ? parsedKeep : DefaultMinSnapshotsToKeep;

        var plan = await new Ice.ExpireSnapshots()
            .ExpireOlderThan(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - maxAge)
            .RetainLast(minToKeep)
            .PlanAsync(metadata, _tables.Resolver, cancellationToken).ConfigureAwait(false);
        int expired = metadata.Snapshots.Count - plan.Metadata.Snapshots.Count;
        if (expired == 0)
            return (metadata, 0);

        var metadataDirectory = _location.Combine("metadata");
        bool defaultMetadataPath = !plan.Metadata.Properties.TryGetValue("write.metadata.path", out string? path)
            || (StorageLocation.TryParse(path.TrimEnd('/'), out var configured) && configured == metadataDirectory);
        if (defaultMetadataPath)
        {
            conversion.ExpiredFiles = plan.Files
                .Where(file => StorageLocation.TryParse(file, out var location) && location!.IsUnder(metadataDirectory))
                .ToList();
        }
        return (plan.Metadata, expired);
    }

    /// <summary>
    /// Brings <paramref name="current"/> to the target in one snapshot: the files Delta lists and Iceberg does not are
    /// added, and the other way round. In format version 3, a data file Iceberg lists with other row ids or another
    /// data sequence number than Delta's row tracking gives it (an Iceberg table upgraded from version 2, say) is listed
    /// again with Delta's. A deletion vector Iceberg lists that is not Delta's is replaced, and delete files another
    /// writer committed are removed.
    /// </summary>
    private async ValueTask<(Ice.TableMetadata, int)> ConvertFullAsync(
        Ice.TableMetadata current, Listed listed, Conversion conversion, MetadataAction? previous,
        CancellationToken cancellationToken)
    {
        var target = conversion.Target;
        var snapshot = target.Snapshot;

        // Schema, partitioning, properties and format version first, so the snapshot below is written against them.
        var metadata = ApplyTableUpdates(
            current, target.Schema, target.PartitionColumns, conversion.Properties, full: true, conversion.FormatVersion,
            DerivedProperties(previous));
        var defaultSpec = metadata.PartitionSpecs.First(s => s.SpecId == metadata.DefaultSpecId);
        bool lineage = metadata.FormatVersion >= 3;

        var wanted = WantedDataFiles(snapshot);
        var changes = new Changes(lineage);
        var vectors = new List<(IceManifest.DataFile Data, AddFile Add)>();
        changes.RemovedDeletes.AddRange(listed.ForeignDeletes);
        foreach (var entry in wanted)
        {
            string path = entry.Key;
            var add = entry.Value;
            bool listedHere = listed.DataFiles.TryGetValue(path, out var known);
            if (!listedHere || (lineage && !SameLineage(known!, add)))
            {
                // Listed again: its old vector, if any, leaves with the entry it removes (the producer drops the
                // deletion vectors of the data files it removes), and Delta's, if any, comes with the new one.
                if (listedHere)
                    changes.Deleted.Add(path);
                var file = await ConvertDataFileAsync(add, path, target.Schema, defaultSpec, target.PartitionColumns,
                    lineage, cancellationToken).ConfigureAwait(false);
                changes.Added.Add(file);
                if (add.DeletionVector is not null)
                    vectors.Add((file.File, add));
                continue;
            }

            listed.Vectors.TryGetValue(path, out var vector);
            if (!await IsDeltasVectorAsync(conversion, vector, add.DeletionVector, cancellationToken).ConfigureAwait(false))
            {
                if (vector is not null)
                    changes.RemovedDeletes.Add(vector);
                if (add.DeletionVector is not null)
                {
                    var file = await ConvertDataFileAsync(add, path, target.Schema, defaultSpec, target.PartitionColumns,
                        lineage, cancellationToken).ConfigureAwait(false);
                    vectors.Add((file.File, add));
                }
            }
        }
        // A data file that leaves takes its deletion vector with it.
        changes.Deleted.AddRange(listed.DataFiles.Keys.Where(path => !wanted.ContainsKey(path)));
        changes.AddedDeletes.AddRange(
            (await WriteVectorsAsync(conversion, vectors, snapshot.Version, cancellationToken).ConfigureAwait(false)).Values);

        if (changes.IsEmpty)
            return (metadata, 0);

        // Delete files only a row delta adds and removes.
        var operation = changes.AddedDeletes.Count > 0 || changes.RemovedDeletes.Count > 0 ? IcebergCommitOperation.RowDelta
            : changes.Deleted.Count == 0 ? IcebergCommitOperation.Append
            : IcebergCommitOperation.Overwrite;
        return (await CommitSnapshotAsync(Producer(operation, changes, metadata), metadata, snapshot.Version,
            cancellationToken).ConfigureAwait(false), 1);
    }

    /// <summary>
    /// Replays <paramref name="replay"/> onto <paramref name="current"/>: each commit's table updates, then its snapshot.
    /// </summary>
    private async ValueTask<(Ice.TableMetadata, int)> ReplayAsync(
        Ice.TableMetadata current, Replay replay, Listed listed, Conversion conversion,
        CancellationToken cancellationToken)
    {
        // The table as it was at the last conversion, before the first replayed snapshot: another Iceberg writer may
        // have changed its schema since.
        var initial = Target.Of(replay.Initial, current.FormatVersion);
        var schema = initial.Schema;
        IReadOnlyList<string> partitionColumns = initial.PartitionColumns;
        var metadata = ApplyTableUpdates(
            current, schema, partitionColumns, CopiedProperties(initial.Snapshot.Metadata, schema), full: false);
        bool lineage = metadata.FormatVersion >= 3;
        // The Delta metadata the Iceberg properties were last derived from, as the replay goes.
        var lastMetadata = initial.Snapshot.Metadata;
        // The deletion vectors Iceberg lists, by data file, as the replay goes.
        var vectors = new Dictionary<string, IceManifest.DataFile>(listed.Vectors, StringComparer.Ordinal);
        int snapshots = 0;
        foreach (var commit in replay.Commits)
        {
            if (commit.Metadata is { } changed)
            {
                schema = IcebergSchemaConversion.Convert(
                    Delta.DeltaSchemaSerializer.Parse(changed.SchemaString), Delta.ColumnMapping.GetMode(changed.Configuration),
                    metadata.FormatVersion);
                partitionColumns = changed.PartitionColumns ?? [];
                metadata = ApplyTableUpdates(
                    metadata, schema, partitionColumns, CopiedProperties(changed, schema), full: false,
                    derivedBefore: DerivedProperties(lastMetadata));
                lastMetadata = changed;
            }

            var operation = commit.Operation;
            if (operation == IcebergCommitOperation.None)
                continue;

            var spec = metadata.PartitionSpecs.First(s => s.SpecId == metadata.DefaultSpecId);
            var changes = new Changes(lineage);
            var converted = new Dictionary<string, Converted>(StringComparer.Ordinal);
            foreach (string path in commit.Added.Concat(commit.AddedVectors))
            {
                if (!converted.ContainsKey(path))
                {
                    converted[path] = await ConvertDataFileAsync(
                        commit.Adds[path], path, schema, spec, partitionColumns, lineage, cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            changes.Added.AddRange(commit.Added.Select(path => converted[path]));
            changes.Deleted.AddRange(commit.Deleted);
            var written = await WriteVectorsAsync(
                conversion, commit.AddedVectors.Select(path => (converted[path].File, commit.Adds[path])).ToList(),
                commit.Version, cancellationToken).ConfigureAwait(false);
            changes.AddedDeletes.AddRange(written.Values);
            // A data file listed again lists its vector again too: it would otherwise leave with the file.
            changes.RemovedDeletes.AddRange(commit.RemovedVectors.Concat(commit.RelistedVectors).Select(path => vectors[path]));
            var relisted = commit.RelistedVectors.ToDictionary(path => path, path => vectors[path], StringComparer.Ordinal);
            changes.AddedDeletes.AddRange(relisted.Values);

            metadata = await CommitSnapshotAsync(Producer(operation, changes, metadata), metadata, commit.Version,
                cancellationToken).ConfigureAwait(false);
            snapshots++;

            foreach (string path in commit.Deleted.Concat(commit.RemovedVectors))
                vectors.Remove(path);
            foreach (var entry in relisted.Concat(written))
                vectors[entry.Key] = entry.Value;
        }

        // The target's schema, partitioning and properties: delta-version and delta-timestamp, and anything the
        // commits' metadata did not set.
        var target = conversion.Target;
        metadata = ApplyTableUpdates(
            metadata, target.Schema, target.PartitionColumns, conversion.Properties, full: true, conversion.FormatVersion,
            DerivedProperties(initial.Snapshot.Metadata));
        return (metadata, snapshots);
    }

    /// <summary>A data file to add, and the data sequence number it keeps (format version 3), if any.</summary>
    private sealed record Converted(IceManifest.DataFile File, long? DataSequenceNumber);

    /// <summary>What one snapshot adds and removes.</summary>
    private sealed class Changes(bool lineage)
    {
        /// <summary>Whether the table is format version 3: added data files keep their row ids and data sequence
        /// numbers.</summary>
        public bool Lineage { get; } = lineage;
        public List<Converted> Added { get; } = [];
        public List<string> Deleted { get; } = [];
        public List<IceManifest.DataFile> AddedDeletes { get; } = [];
        public List<IceManifest.DataFile> RemovedDeletes { get; } = [];

        public bool IsEmpty => Added.Count == 0 && Deleted.Count == 0 && AddedDeletes.Count == 0 && RemovedDeletes.Count == 0;
    }

    /// <summary>
    /// The Iceberg data file for <paramref name="add"/>. In format version 3 it carries Delta's row tracking: its
    /// <c>baseRowId</c> as its first row id, and its <c>defaultRowCommitVersion</c> as its data sequence number, so that
    /// its rows' <c>_row_id</c> and <c>_last_updated_sequence_number</c> are Delta's row id and row commit version (as
    /// delta-spark gives them, measured: it numbers each snapshot with the Delta version and lists each file under the
    /// version that added it).
    /// </summary>
    private async ValueTask<Converted> ConvertDataFileAsync(
        AddFile add, string path, IcebergSchemaConversion schema, Ice.PartitionSpec spec,
        IReadOnlyList<string> partitionColumns, bool lineage, CancellationToken cancellationToken)
    {
        // Iceberg has deletion vectors from format version 3 (IcebergCompatV3), and IcebergCompatV1 and V2 forbid them;
        // converted below it, the rows the vector deletes would come back.
        if (add.DeletionVector is not null && !lineage)
        {
            throw new NotSupportedException(
                $"Data file '{add.Path}' has a deletion vector, which an Iceberg table below format version 3 cannot " +
                "hold: deletion vectors convert with IcebergCompatV3, and IcebergCompatV1 and V2 forbid them.");
        }
        var file = await IcebergDataFileConversion.ConvertAsync(
            add, path, schema, spec, partitionColumns, _tables.Resolver, cancellationToken).ConfigureAwait(false);
        return lineage
            ? new Converted(file with { FirstRowId = add.BaseRowId }, add.DefaultRowCommitVersion)
            : new Converted(file, null);
    }

    /// <summary>Whether Iceberg lists <paramref name="known"/> with the row ids and data sequence number Delta's row
    /// tracking gives <paramref name="add"/>. A file Delta gives none of either (added before row tracking was
    /// enabled, and not yet given its ids) keeps whatever Iceberg gave it.</summary>
    private static bool SameLineage(IceManifest.ManifestEntry known, AddFile add) =>
        (add.BaseRowId is not { } rowId || known.DataFile.FirstRowId == rowId)
        && (add.DefaultRowCommitVersion is not { } version || known.SequenceNumber == version);

    /// <summary>Whether <paramref name="vector"/>, a deletion vector Iceberg lists for a data file (or null), is a copy
    /// of <paramref name="delta"/>, the Delta vector of that file (or null). Only when they delete as many rows is the
    /// Delta id its Puffin blob records read: a RESTORE to before a DELETE, then another DELETE, gives a data file two
    /// vectors that delete as many rows.</summary>
    private async ValueTask<bool> IsDeltasVectorAsync(
        Conversion conversion, IceManifest.DataFile? vector, DeletionVector? delta, CancellationToken cancellationToken)
    {
        if (vector is null || delta is null)
            return vector is null && delta is null;
        if (vector.RecordCount != delta.Cardinality)
            return false;
        if (!conversion.Footers.TryGetValue(vector.FilePath, out var footer))
        {
            var resolved = _tables.Resolver.Resolve(vector.FilePath);
            var file = await resolved.FileSystem.OpenReadAsync(resolved.Path, cancellationToken).ConfigureAwait(false);
            using (var reader = new Ice.Puffin.PuffinReader(file))
                footer = await reader.ReadFileMetadataAsync(cancellationToken).ConfigureAwait(false);
            conversion.Footers[vector.FilePath] = footer;
        }
        var blob = footer.Blobs.FirstOrDefault(b => b.Offset == vector.ContentOffset);
        return blob is not null
            && blob.Properties.TryGetValue(IcebergDeletionVectorConversion.DeltaVectorProperty, out string? id)
            && id == delta.UniqueId;
    }

    /// <summary>Copies the deletion vectors of <paramref name="vectors"/> into a Puffin file, once per conversion.</summary>
    private async ValueTask<Dictionary<string, IceManifest.DataFile>> WriteVectorsAsync(
        Conversion conversion, IReadOnlyList<(IceManifest.DataFile Data, AddFile Add)> vectors, long version,
        CancellationToken cancellationToken)
    {
        var result = new Dictionary<string, IceManifest.DataFile>(StringComparer.Ordinal);
        var missing = new List<(IceManifest.DataFile Data, AddFile Add)>();
        foreach (var vector in vectors)
        {
            // Listed under the data file's partitioning now: an earlier attempt, or a replay given up, may have numbered
            // the partition specs otherwise.
            if (conversion.Vectors.TryGetValue((vector.Data.FilePath, vector.Add.DeletionVector!.UniqueId), out var done))
                result[vector.Data.FilePath] = done with { SpecId = vector.Data.SpecId, Partition = vector.Data.Partition };
            else
                missing.Add(vector);
        }
        var written = await IcebergDeletionVectorConversion.WriteAsync(
            missing, version, conversion.VectorReader, _tables.Resolver, MetadataDirectory, cancellationToken)
            .ConfigureAwait(false);
        foreach (var vector in missing)
        {
            var file = written[vector.Data.FilePath];
            conversion.Vectors[(vector.Data.FilePath, vector.Add.DeletionVector!.UniqueId)] = file;
            result[vector.Data.FilePath] = file;
        }
        return result;
    }

    /// <summary>The table's metadata directory, with a trailing <c>/</c>, as its files' locations spell it.</summary>
    private string MetadataDirectory => _location.Combine("metadata").ToString() + "/";

    private static IceManifest.DataFile Named(string path) => new() { FilePath = path, RecordCount = 0, FileSizeInBytes = 0 };

    private Ice.SnapshotProducer Producer(IcebergCommitOperation operation, Changes changes, Ice.TableMetadata metadata)
    {
        switch (operation)
        {
            case IcebergCommitOperation.Append:
            {
                var append = new Ice.AppendFiles(_tables.Resolver);
                if (changes.Lineage)
                    append.KeepRowIds();
                foreach (var file in changes.Added)
                {
                    if (file.DataSequenceNumber is { } seq) append.AppendFile(file.File, seq);
                    else append.AppendFile(file.File);
                }
                return append;
            }
            case IcebergCommitOperation.Delete:
            {
                var delete = new Ice.DeleteFiles(_tables.Resolver);
                foreach (string path in changes.Deleted)
                    delete.DeleteFile(path);
                return delete;
            }
            case IcebergCommitOperation.Rewrite:
            {
                // As delta-spark's RewriteHelper: no delete file may have come to apply to the files it replaces since
                // the snapshot it read.
                var rewrite = new Ice.RewriteFiles(_tables.Resolver);
                if (changes.Lineage)
                    rewrite.KeepRowIds();
                foreach (var file in changes.Added)
                {
                    if (file.DataSequenceNumber is { } seq) rewrite.AddFile(file.File, seq);
                    else rewrite.AddFile(file.File);
                }
                foreach (string path in changes.Deleted)
                    rewrite.DeleteFile(Named(path));
                foreach (var file in changes.RemovedDeletes)
                    rewrite.DeleteFile(file);
                foreach (var file in changes.AddedDeletes)
                    rewrite.AddFile(file);
                if (metadata.CurrentSnapshotId is { } read)
                    rewrite.ValidateFromSnapshot(read);
                return rewrite;
            }
            case IcebergCommitOperation.Overwrite:
            {
                var overwrite = new Ice.OverwriteFiles(_tables.Resolver);
                if (changes.Lineage)
                    overwrite.KeepRowIds();
                foreach (var file in changes.Added)
                {
                    if (file.DataSequenceNumber is { } seq) overwrite.AddFile(file.File, seq);
                    else overwrite.AddFile(file.File);
                }
                foreach (string path in changes.Deleted)
                    overwrite.DeleteFile(Named(path));
                return overwrite;
            }
            case IcebergCommitOperation.RowDelta:
            {
                var delta = new Ice.RowDelta(_tables.Resolver);
                if (changes.Lineage)
                    delta.KeepRowIds();
                foreach (var file in changes.Added)
                {
                    if (file.DataSequenceNumber is { } seq) delta.AddRows(file.File, seq);
                    else delta.AddRows(file.File);
                }
                foreach (string path in changes.Deleted)
                    delta.RemoveRows(Named(path));
                foreach (var file in changes.RemovedDeletes)
                    delta.RemoveDeletes(file);
                foreach (var file in changes.AddedDeletes)
                    delta.AddDeletes(file);
                return delta;
            }
            default:
                throw new ArgumentOutOfRangeException(nameof(operation), operation, null);
        }
    }

    /// <summary>
    /// Commits <paramref name="producer"/>'s snapshot to <paramref name="metadata"/> at sequence number
    /// <paramref name="version"/>, with a random id, as delta-spark's (see #1204). If another Iceberg writer has used
    /// that sequence number up, the snapshot takes the table's next one, as any Iceberg commit would; so does a first
    /// snapshot at version 0 that adds deletion vectors, since no delete file may be numbered 0. In format version 3
    /// the data files carry their own data sequence numbers, so their rows' lineage does not depend on the snapshot's.
    /// </summary>
    private static async ValueTask<Ice.TableMetadata> CommitSnapshotAsync(
        Ice.SnapshotProducer producer, Ice.TableMetadata metadata, long version,
        CancellationToken cancellationToken)
    {
        bool addsDeletes = producer is Ice.RowDelta or Ice.RewriteFiles;
        bool first = version == 0 && metadata.LastSequenceNumber == 0 && metadata.Snapshots.Count == 0 && !addsDeletes;
        long? sequenceNumber = version > metadata.LastSequenceNumber || first ? version : null;
        switch (producer)
        {
            case Ice.AppendFiles append:
                if (sequenceNumber is { } sa) append.UseSequenceNumber(sa);
                break;
            case Ice.DeleteFiles delete:
                if (sequenceNumber is { } sd) delete.UseSequenceNumber(sd);
                break;
            case Ice.RewriteFiles rewrite:
                if (sequenceNumber is { } sr) rewrite.UseSequenceNumber(sr);
                break;
            case Ice.OverwriteFiles overwrite:
                if (sequenceNumber is { } so) overwrite.UseSequenceNumber(so);
                break;
            case Ice.RowDelta rowDelta:
                if (sequenceNumber is { } sm) rowDelta.UseSequenceNumber(sm);
                break;
        }
        producer.IgnoresWriteMetadataPath = true;
        return await producer.ApplyAsync(metadata, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// <paramref name="current"/> with the schema, partitioning and properties set, and the format version raised to
    /// <paramref name="formatVersion"/> if it is below. A full update also removes a
    /// <c>delta-timestamp</c> the target has none for; a commit's own, part way through a replay, only sets. Either
    /// removes each property of <paramref name="derivedBefore"/> (what the Delta metadata the Iceberg table was last
    /// brought to gave it) that <paramref name="properties"/> no longer sets, as delta-spark's converter removes them.
    /// </summary>
    private static Ice.TableMetadata ApplyTableUpdates(
        Ice.TableMetadata current, IcebergSchemaConversion schema, IReadOnlyList<string> partitionColumns,
        IReadOnlyDictionary<string, string> properties, bool full, int formatVersion = 0,
        IReadOnlyCollection<string>? derivedBefore = null)
    {
        var updates = new List<Ice.TableUpdate>();
        // IcebergCompatV3 on a table converted before as version 2 (delta-spark rebuilds it). An Iceberg table cannot go
        // back down, so a version 3 one stays so.
        if (formatVersion > current.FormatVersion)
            updates.Add(new Ice.TableUpdate.UpgradeFormatVersion(formatVersion));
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
        var removed = (derivedBefore ?? [])
            .Where(key => !properties.ContainsKey(key) && current.Properties.ContainsKey(key))
            .ToList();
        if (removed.Count > 0)
            updates.Add(new Ice.TableUpdate.RemoveProperties(removed));
        return updates.Count > 0 ? new Ice.TableCommit([], updates).Apply(current) : current;
    }

    // ── Planning a replay ──

    /// <summary>The commits to replay, and the Delta table at the last conversion, which the first was written on.</summary>
    private sealed record Replay(IReadOnlyList<IcebergCommitReplay> Commits, DeltaSnapshot Initial);

    /// <summary>
    /// The commits after <paramref name="from"/> to replay onto <paramref name="current"/>, or null and the reason to
    /// convert in one snapshot instead.
    /// </summary>
    private async ValueTask<(Replay? Replay, IcebergFullConversionReason Reason, MetadataAction? Previous)> PlanReplayAsync(
        Ice.TableMetadata current, long? from, Listed listed, Conversion conversion,
        CancellationToken cancellationToken)
    {
        var target = conversion.Target.Snapshot;
        if (from is not { } last)
            return (null, IcebergFullConversionReason.NotYetConverted, null);
        if (target.Version - last > _options.MaxPendingCommits)
            return (null, IcebergFullConversionReason.TooManyPendingCommits, null);
        if (Delta.IcebergCompat.GetVersion(target.Metadata.Configuration) >= Delta.IcebergCompatVersion.V3
            && RowTrackingConfig.IsEnabled(target.Metadata.Configuration)
            && current.FormatVersion <= 2)
        {
            // delta-spark's isRowTrackingJustEnabled: every data file must be listed again with Delta's row ids.
            return (null, IcebergFullConversionReason.RowTrackingEnabled, null);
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
                    return (null, IcebergFullConversionReason.CommitsMissing, null);
                }
                conversion.Commits[version] = actions;
            }
            var commit = IcebergCommitReplay.From(version, actions, DataFileLocation);
            if (commit.Metadata is { } metadata)
            {
                if (!Delta.UniversalFormat.GetEnabledFormats(metadata.Configuration).Contains(Format)
                    || Delta.IcebergCompat.GetVersion(metadata.Configuration) == Delta.IcebergCompatVersion.None)
                {
                    return (null, IcebergFullConversionReason.UniversalFormatEnabled, null);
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
            return (null, IcebergFullConversionReason.CommitsMissing, null);
        }
        // With its deletion vectors, and in format version 3 its row ids and data sequence numbers; and no delete file
        // another writer committed.
        var initial = WantedDataFiles(before);
        if (listed.ForeignDeletes.Count > 0 || !SameFiles(listed.Live(), initial)
            || (current.FormatVersion >= 3 && listed.DataFiles.Any(e => !SameLineage(e.Value, initial[e.Key]))))
        {
            return (null, IcebergFullConversionReason.ReplayDiverged, before.Metadata);
        }
        // Each vector Iceberg lists is then a copy of that version's Delta vector of its data file.
        var live = initial.ToDictionary(e => e.Key, e => e.Value.DeletionVector, StringComparer.Ordinal);

        // And replayed, the commits must leave the files Delta lists now.
        foreach (var commit in commits)
            commit.Apply(live);
        if (!SameVectors(live, WantedDataFiles(target)))
            return (null, IcebergFullConversionReason.ReplayDiverged, before.Metadata);

        return (new Replay(commits, before), default, before.Metadata);
    }

    /// <summary>Whether <paramref name="live"/> (each data file with its deletion vector's cardinality) lists the
    /// files of <paramref name="wanted"/> with their deletion vectors.</summary>
    private static bool SameFiles(Dictionary<string, long?> live, IReadOnlyDictionary<string, AddFile> wanted) =>
        live.Count == wanted.Count
        && wanted.All(w => live.TryGetValue(w.Key, out long? vector) && vector == w.Value.DeletionVector?.Cardinality);

    /// <summary>Whether <paramref name="live"/> (each data file with its Delta deletion vector) lists the files of
    /// <paramref name="wanted"/> with their deletion vectors.</summary>
    private static bool SameVectors(Dictionary<string, DeletionVector?> live, IReadOnlyDictionary<string, AddFile> wanted) =>
        live.Count == wanted.Count
        && wanted.All(w => live.TryGetValue(w.Key, out var vector)
            && vector?.UniqueId == w.Value.DeletionVector?.UniqueId);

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
        Guid tableId, Target target, IReadOnlyDictionary<string, string> properties, int formatVersion)
    {
        var (schema, partitionColumns) = (target.Schema, target.PartitionColumns);
        // Created without delta-version: the first conversion's commit sets it, with the snapshot.
        var initial = properties.Where(p => p.Key != DeltaVersionProperty)
            .ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
        var spec = PartitionSpec(current: null, schema, partitionColumns);
        var created = new Ice.TableCommit(
            [new Ice.TableRequirement.AssertCreate()],
            [
                new Ice.TableUpdate.AssignUuid(tableId.ToString("D")),
                new Ice.TableUpdate.UpgradeFormatVersion(formatVersion),
                new Ice.TableUpdate.AddSchema(new Ice.Schema(0, schema.Fields)),
                new Ice.TableUpdate.SetCurrentSchema(Ice.TableUpdate.LastAdded),
                new Ice.TableUpdate.AddPartitionSpec(spec),
                new Ice.TableUpdate.SetDefaultSpec(Ice.TableUpdate.LastAdded),
                new Ice.TableUpdate.AddSortOrder(Ice.SortOrder.Unsorted),
                new Ice.TableUpdate.SetDefaultSortOrder(Ice.TableUpdate.LastAdded),
                new Ice.TableUpdate.SetLocation(_location.ToString()),
                new Ice.TableUpdate.SetProperties(initial),
            ]).Apply(null);
        // Past every row id Delta has given out, from the start: another Iceberg writer may append before the first
        // conversion's snapshot lands.
        return created.NextRowId is not null
            && RowTrackingConfig.TryReadHighWaterMark(target.Snapshot.DomainMetadata) is { } highWaterMark
            ? created with { NextRowId = checked(highWaterMark + 1) }
            : created;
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
        UniversalFormatConversionContext context, IcebergSchemaConversion schema, int formatVersion,
        CancellationToken cancellationToken)
    {
        var snapshot = context.Snapshot;
        var properties = CopiedProperties(snapshot.Metadata, schema);
        if (MaxSnapshotAge(snapshot.Metadata.Configuration, properties) is { } maxSnapshotAge)
            properties[MaxSnapshotAgeProperty] = maxSnapshotAge.ToString(CultureInfo.InvariantCulture);
        properties[DeltaVersionProperty] = snapshot.Version.ToString(CultureInfo.InvariantCulture);
        if (formatVersion >= 3 && RowTrackingConfig.TryReadHighWaterMark(snapshot.DomainMetadata) is { } highWaterMark)
            properties[DeltaHighWaterMarkProperty] = highWaterMark.ToString(CultureInfo.InvariantCulture);
        if (await CommitTimestampAsync(context.Log, snapshot, cancellationToken).ConfigureAwait(false) is { } ms)
            properties[DeltaTimestampProperty] = ms.ToString(CultureInfo.InvariantCulture);
        return properties;
    }

    /// <summary>
    /// <para>The <c>history.expire.max-snapshot-age-ms</c> Delta's retention sets, as delta-spark's
    /// <c>RetentionPeriodComputer</c> sets it: the shorter of <c>delta.logRetentionDuration</c> and
    /// <c>delta.deletedFileRetentionDuration</c> where the table sets them, when that is under Iceberg's default of 5
    /// days; otherwise null, and Iceberg's own (or the table's <c>delta.universalformat.config.iceberg.</c> one)
    /// holds. Expiring a snapshot sooner than Delta keeps its files would leave Iceberg naming files VACUUM may
    /// delete; later is harmless.</para>
    /// <para>An Iceberg value longer than the shorter of the two retentions, defaults included (30 days and 7), is
    /// refused, as delta-spark refuses it: Iceberg would keep snapshots whose data files Delta has deleted.</para>
    /// </summary>
    private static long? MaxSnapshotAge(IReadOnlyDictionary<string, string>? configuration, Dictionary<string, string> iceberg)
    {
        long allowed = AllowedMaxSnapshotAgeMs(configuration);
        if (iceberg.TryGetValue(MaxSnapshotAgeProperty, out string? set)
            && long.TryParse(set, NumberStyles.Integer, CultureInfo.InvariantCulture, out long configured)
            && configured > allowed)
        {
            throw new InvalidOperationException(
                $"Uniform iceberg's {MaxSnapshotAgeProperty} should be no less than the min of delta's " +
                $"delta.logRetentionDuration and delta.deletedFileRetentionDuration ({allowed} ms), but it is " +
                $"{configured} ms.");
        }

        return ComputedMaxSnapshotAgeMs(configuration);
    }

    /// <summary>The <c>history.expire.max-snapshot-age-ms</c> Delta's retention sets, or null; see
    /// <see cref="MaxSnapshotAge"/>.</summary>
    internal static long? ComputedMaxSnapshotAgeMs(IReadOnlyDictionary<string, string>? configuration)
    {
        var (log, deleted) = Retentions(configuration);
        TimeSpan? computed = log is { } l && deleted is { } d ? Min(l, d) : log ?? deleted;
        return computed is { } c && c.TotalMilliseconds < DefaultMaxSnapshotAgeMs ? (long)c.TotalMilliseconds : null;
    }

    /// <summary>
    /// The retentions the table sets: <c>delta.logRetentionDuration</c> and <c>delta.deletedFileRetentionDuration</c>,
    /// each null when unset, unparseable or negative. Zero is a retention: VACUUM honours <c>interval 0 seconds</c>,
    /// collecting a just-orphaned file at once (measured against delta-spark 4.0.0), so Iceberg must keep no snapshot
    /// for it either.
    /// </summary>
    private static (TimeSpan? Log, TimeSpan? DeletedFile) Retentions(IReadOnlyDictionary<string, string>? configuration)
    {
        TimeSpan? Explicit(string key) =>
            configuration is not null && configuration.TryGetValue(key, out string? raw)
            && IntervalParser.TryParse(raw, out var parsed) && parsed >= TimeSpan.Zero ? parsed : null;
        return (Explicit("delta.logRetentionDuration"), Explicit("delta.deletedFileRetentionDuration"));
    }

    /// <summary>
    /// The snapshot age expiry uses: the Iceberg table's <c>history.expire.max-snapshot-age-ms</c> (5 days by default),
    /// but never longer than Delta's retention allows. The value is checked against Delta's retention when a conversion
    /// copies it, and a conversion removes it once Delta stops giving it, but Iceberg can still hold one Delta's retention
    /// no longer allows: set on the Iceberg table directly, by another converter, or left by a conversion that could not
    /// read the Delta version it last converted (or by one before this library removed such properties). Refusing it
    /// would stop every conversion over a property no Delta change can remove; capping it keeps Iceberg from naming
    /// files VACUUM may have deleted.
    /// </summary>
    internal static long EffectiveMaxSnapshotAgeMs(
        IReadOnlyDictionary<string, string> iceberg, IReadOnlyDictionary<string, string>? delta)
    {
        long maxAge = iceberg.TryGetValue(MaxSnapshotAgeProperty, out string? age)
            && long.TryParse(age, NumberStyles.Integer, CultureInfo.InvariantCulture, out long parsed)
            ? parsed : DefaultMaxSnapshotAgeMs;
        return Math.Min(maxAge, AllowedMaxSnapshotAgeMs(delta));
    }

    /// <summary>The longest <c>history.expire.max-snapshot-age-ms</c> Delta's retention allows: the shorter of the two
    /// retentions, defaults included (30 days and 7).</summary>
    private static long AllowedMaxSnapshotAgeMs(IReadOnlyDictionary<string, string>? configuration)
    {
        var (log, deleted) = Retentions(configuration);
        return (long)Min(log ?? DefaultLogRetention, deleted ?? DefaultDeletedFileRetention).TotalMilliseconds;
    }

    private static TimeSpan Min(TimeSpan a, TimeSpan b) => a < b ? a : b;

    /// <summary>
    /// The Iceberg properties a Delta <c>metaData</c> sets: each <c>delta.universalformat.config.iceberg.&lt;key&gt;</c>
    /// as <c>&lt;key&gt;</c>, and the name mapping of its schema.
    /// </summary>
    private static Dictionary<string, string> CopiedProperties(MetadataAction metadata, IcebergSchemaConversion schema)
    {
        var properties = ConfiguredProperties(metadata);
        properties[NameMappingProperty] = schema.NameMappingJson;
        return properties;
    }

    /// <summary>Each <c>delta.universalformat.config.iceberg.&lt;key&gt;</c> of <paramref name="metadata"/>, as
    /// <c>&lt;key&gt;</c>.</summary>
    private static Dictionary<string, string> ConfiguredProperties(MetadataAction metadata)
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
        return properties;
    }

    /// <summary>
    /// The Iceberg properties a conversion takes from <paramref name="metadata"/> and nowhere else: its
    /// <c>delta.universalformat.config.iceberg.</c> ones, and the <c>history.expire.max-snapshot-age-ms</c> its
    /// retention sets. When a later Delta version no longer gives one, the conversion removes it from Iceberg. The
    /// properties every conversion sets (<c>delta-version</c>, the name mapping, ...) are not among them, nor is one set
    /// on the Iceberg table directly. Empty when <paramref name="metadata"/> is unknown: nothing is removed then.
    /// </summary>
    private static IReadOnlyCollection<string> DerivedProperties(MetadataAction? metadata)
    {
        if (metadata is null)
            return [];
        var keys = new HashSet<string>(ConfiguredProperties(metadata).Keys, StringComparer.Ordinal);
        if (ComputedMaxSnapshotAgeMs(metadata.Configuration) is not null)
            keys.Add(MaxSnapshotAgeProperty);
        return keys;
    }

    /// <summary>The Delta table's <c>metaData</c> at <paramref name="version"/>, or null when the log no longer has
    /// that version.</summary>
    private static async ValueTask<MetadataAction?> MetadataAtAsync(
        TransactionLog log, long version, CancellationToken cancellationToken)
    {
        try
        {
            var snapshot = await SnapshotBuilder.BuildAsync(
                log, new CheckpointReader(log.FileSystem), atVersion: version, cancellationToken).ConfigureAwait(false);
            return snapshot.Metadata;
        }
        catch (Exception ex) when (ex is FileNotFoundException or DeltaFormatException or InvalidOperationException)
        {
            return null;
        }
    }

    /// <summary>The operation the commit's <c>commitInfo</c> records, or null.</summary>
    private static async ValueTask<string?> OperationAsync(
        TransactionLog log, long version, CancellationToken cancellationToken)
    {
        try
        {
            foreach (var action in await log.ReadCommitAsync(version, cancellationToken).ConfigureAwait(false))
            {
                if (action is CommitInfo info
                    && info.GetValue("operation") is { ValueKind: System.Text.Json.JsonValueKind.String } operation)
                {
                    return operation.GetString();
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // A commit file cleaned up since, or one that cannot be read: no expiry.
        }
        return null;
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

    /// <summary>The files the current Iceberg snapshot lists.</summary>
    /// <param name="DataFiles">Its data files, by location, with their data sequence numbers and row ids.</param>
    /// <param name="Vectors">The deletion vectors a conversion wrote, by the data file each applies to.</param>
    /// <param name="ForeignDeletes">Every other delete file: another writer's.</param>
    private sealed record Listed(
        Dictionary<string, IceManifest.ManifestEntry> DataFiles,
        Dictionary<string, IceManifest.DataFile> Vectors,
        List<IceManifest.DataFile> ForeignDeletes)
    {
        /// <summary>Each data file with the cardinality of its deletion vector, or null.</summary>
        public Dictionary<string, long?> Live() => DataFiles.Keys.ToDictionary(
            path => path, path => Vectors.TryGetValue(path, out var vector) ? vector.RecordCount : (long?)null,
            StringComparer.Ordinal);
    }

    /// <summary>The files the current Iceberg snapshot lists, with the data sequence numbers and row ids its data files
    /// inherit from their manifests.</summary>
    private async ValueTask<Listed> ListedFilesAsync(Ice.TableMetadata metadata, CancellationToken cancellationToken)
    {
        var files = new Dictionary<string, IceManifest.ManifestEntry>(StringComparer.Ordinal);
        var deletes = new List<IceManifest.DataFile>();
        var listed = new Listed(files, new Dictionary<string, IceManifest.DataFile>(StringComparer.Ordinal), []);
        if (metadata.CurrentSnapshotId is not { } currentId)
            return listed;
        var snapshot = metadata.Snapshots.First(s => s.SnapshotId == currentId);

        var list = _tables.Resolver.Resolve(snapshot.ManifestList);
        var manifests = await IceManifest.ManifestIO.ReadManifestListAsync(list.FileSystem, list.Path, cancellationToken)
            .ConfigureAwait(false);
        foreach (var manifest in manifests)
        {
            var resolved = _tables.Resolver.Resolve(manifest.ManifestPath);
            var entries = await IceManifest.ManifestIO.ReadManifestAsync(resolved.FileSystem, resolved.Path, cancellationToken)
                .ConfigureAwait(false);
            // Inherited as the spec says: an ADDED entry's sequence number from its manifest, and a data file's row ids
            // from the manifest's first_row_id, in order, past those of the files before it with none of their own.
            long? nextRowId = manifest.Content == IceManifest.ManifestContent.Data ? manifest.FirstRowId : null;
            foreach (var entry in entries)
            {
                if (entry.Status == IceManifest.ManifestEntryStatus.Deleted)
                    continue;
                if (manifest.Content != IceManifest.ManifestContent.Data)
                {
                    deletes.Add(entry.DataFile);
                    continue;
                }
                var file = entry.DataFile;
                if (file.FirstRowId is null && nextRowId is { } rowId)
                {
                    file = file with { FirstRowId = rowId };
                    nextRowId = rowId + file.RecordCount;
                }
                long? sequenceNumber = entry.SequenceNumber
                    ?? (entry.Status == IceManifest.ManifestEntryStatus.Added ? manifest.SequenceNumber : null);
                files[file.FilePath] = entry with { DataFile = file, SequenceNumber = sequenceNumber };
            }
        }

        // A conversion's own vector of a listed data file (the first, should there be two) is Delta's to match; any
        // other delete file another writer's.
        foreach (var file in deletes)
        {
            if (IcebergDeletionVectorConversion.IsOwn(file, MetadataDirectory) && files.ContainsKey(file.ReferencedDataFile!)
                && !listed.Vectors.ContainsKey(file.ReferencedDataFile!))
            {
                listed.Vectors[file.ReferencedDataFile!] = file;
            }
            else
            {
                listed.ForeignDeletes.Add(file);
            }
        }
        return listed;
    }
}
