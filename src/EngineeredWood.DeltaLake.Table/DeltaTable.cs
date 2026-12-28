// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Checkpoint;
using EngineeredWood.DeltaLake.Concurrency;
using EngineeredWood.DeltaLake.DeletionVectors;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Schema;
using EngineeredWood.DeltaLake.Snapshot;
using EngineeredWood.Encodings;
using EngineeredWood.IO;
using EngineeredWood.Parquet;
using EngineeredWood.Scans;
using EngineeredWood.TableFormat;

namespace EngineeredWood.DeltaLake.Table;

/// <summary>
/// Main entry point for Delta Lake table operations.
/// Supports reading and writing Arrow <see cref="RecordBatch"/> data,
/// time travel, compaction, and vacuum.
/// </summary>
public sealed partial class DeltaTable : IAsyncDisposable, IDisposable
{
    private readonly ITableFileSystem _fs;

    /// <summary>Finds the file an action path names: under the table root, or anywhere through the resolver.</summary>
    private readonly DeltaFileLocator _locator;
    private readonly DeltaTableOptions _options;
    private readonly TransactionLog _log;
    private readonly CheckpointReader _checkpointReader;
    private readonly CheckpointWriter _checkpointWriter;
    private readonly DeletionVectorReader _dvReader;

    /// <summary>
    /// The size, in bytes, up to which a deletion vector this table writes is stored inline in the log rather
    /// than in a file of its own. Tests lower it to exercise vector files with few rows.
    /// </summary>
    internal int DeletionVectorInlineThreshold { get; set; } = 1024;

    private DeletionVectors.DeletionVectorWriter NewDeletionVectorWriter() =>
        new(_fs) { InlineThreshold = DeletionVectorInlineThreshold };

    /// <summary>
    /// The optimistic-concurrency commit loop, in the log layer. Every commit this table makes goes through
    /// it; what stays up here is the part that needs a data plane — re-deriving version-coupled actions on
    /// a rebase, and collecting the files a losing attempt left behind.
    /// </summary>
    private readonly LogCommitter _committer;

    /// <summary>
    /// The interval THIS table checkpoints at — its own <c>delta.checkpointInterval</c> where it declares
    /// one, else the caller's option. Resolved once and held, because there are TWO independent checkpoint
    /// triggers — the commit loop's <see cref="LogCommitOptions"/> and
    /// <see cref="AfterCommitAsync"/>, which the paths that still commit outside the committer —
    /// the overwrite family, table creation, and VACUUM's bookends — call, and
    /// a value read separately in each is a value that can drift: fixing only one leaves the property
    /// honoured on some write paths and ignored on others, which is harder to notice than ignoring it
    /// everywhere.
    /// </summary>
    private readonly int _checkpointInterval;

    /// <summary>
    /// Writes the post-commit version checksum, or null when
    /// <see cref="DeltaTableOptions.WriteVersionChecksums"/> is off. Used by
    /// <see cref="AfterCommitAsync"/> only — the commits that go through <see cref="LogCommitter"/> get
    /// their checksum from the committer's own writer instead, and must not be written twice.
    /// </summary>
    private readonly VersionChecksumWriter? _checksumWriter;

    private Snapshot.Snapshot? _currentSnapshot;
    private bool _disposed;

    private DeltaTable(
        ITableFileSystem fileSystem,
        DeltaTableOptions options,
        Snapshot.Snapshot? snapshot)
    {
        // Backstop only: the create path validates before it writes a commit, which this is too late for.
        ValidateOptions(options);

        _fs = fileSystem;
        _options = options;
        _locator = new DeltaFileLocator(fileSystem, options.StorageResolver);
        _dataFileReadOptions = DataFileReadOptions(options.ParquetReadOptions);
        _log = new TransactionLog(fileSystem);
        _checkpointReader = new CheckpointReader(fileSystem);
        _dvReader = new DeletionVectorReader(fileSystem, options.StorageResolver);
        _checkpointWriter = new CheckpointWriter(fileSystem, options.ParquetWriteOptions)
        {
            Format = options.CheckpointFormat,
        };
        _checkpointInterval = ResolveCheckpointInterval(options, snapshot);
        if (options.WriteVersionChecksums)
            _checksumWriter = new VersionChecksumWriter(fileSystem);
        _committer = new LogCommitter(_log, new LogCommitOptions
        {
            CheckpointInterval = _checkpointInterval,
            // Same switch on both commit routes. The committer builds its own writer over the same
            // filesystem; what must agree is the DECISION, and that is this option.
            WriteVersionChecksums = options.WriteVersionChecksums,
            // Shared with CheckpointAsync and with AfterCommitAsync, so every checkpoint this table
            // writes — on the interval, from either commit trigger, or because a caller asked — uses the
            // caller's parquet options and checkpoint format rather than the committer's defaults.
            CheckpointWriter = _checkpointWriter,
            PreferTypedCheckpointStats = options.PreferTypedCheckpointStats,
            // Same listener on both commit routes, for the same reason as the checksum switch above.
            OnPostCommitMaintenanceFailure = options.OnPostCommitMaintenanceFailure,
            // Same converters on both commit routes; AfterCommitAsync runs them on the other.
            UniversalFormatConverters = options.UniversalFormatConverters,
        });
        _currentSnapshot = snapshot;
    }

    /// <summary>
    /// The checkpoint interval this table actually commits at: its own <c>delta.checkpointInterval</c>
    /// where it declares one, otherwise the caller's <see cref="DeltaTableOptions.CheckpointInterval"/>.
    ///
    /// <para>The property is part of the Delta spec and a table's own statement about how often it wants
    /// checkpointing — a cost it pays per commit and a count another engine may be tuning deliberately.
    /// Reading only the code-level option meant a table declaring 100 was still checkpointed every 10,
    /// i.e. ten times the objects its owner asked for. The value is STORED by writers that accept the
    /// property, so ignoring it is not neutral: it is honouring someone else's declaration incorrectly.</para>
    ///
    /// <para><b>⚠ A caller that DISABLED checkpointing keeps it disabled.</b> <c>CheckpointInterval = 0</c>
    /// means "never checkpoint" and is an absolute caller override — a table property must not switch it
    /// back on, or a host that deliberately owns checkpointing on its own schedule would start racing one
    /// it did not ask for.</para>
    ///
    /// <para>Resolved once per open, from the snapshot the table was constructed with. A value changed by
    /// a later <c>set_tblproperties</c> therefore takes effect on the next open, which is the same
    /// granularity every other configuration read here has.</para>
    /// </summary>
    private static int ResolveCheckpointInterval(DeltaTableOptions options, Snapshot.Snapshot? snapshot)
    {
        // Checked BEFORE the property is read, not after: zero is the caller taking the decision, so there
        // is nothing for the table to declare over.
        if (options.CheckpointInterval <= 0)
            return options.CheckpointInterval;

        return Checkpoint.CheckpointIntervalProperty.TryGet(snapshot?.Metadata.Configuration)
            ?? options.CheckpointInterval;
    }

    /// <summary>
    /// The read options used for DATA files: the caller's options with the
    /// <c>arrow.parquet.variant</c> extension guaranteed to be registered.
    /// <para>Delta's <c>variant</c> type maps to that Arrow extension, and the parquet reader only
    /// materialises it (reassembling any shredding) when its registry knows it — with no registry a
    /// VARIANT-annotated group decodes as a bare <c>struct&lt;metadata, value&gt;</c>, which would not
    /// match the table's declared schema. Registering it is therefore a correctness requirement here,
    /// not a caller preference. A caller-supplied registry is CLONED rather than mutated, and any
    /// other extensions it carries are preserved.</para>
    /// <para>Applies to data files only; log and checkpoint parquet never contains variant.</para>
    /// </summary>
    private readonly ParquetReadOptions _dataFileReadOptions;

    /// <summary>
    /// Refuses options no table can honour. The create path calls this before it writes anything, so a
    /// refusal leaves no table behind.
    /// </summary>
    private static void ValidateOptions(DeltaTableOptions options)
    {
        // A reader-level filter would apply to EVERY read of a data file (compaction, CDF and the DML
        // rewrites included, where dropping a row group silently loses its rows) and would shift the file
        // positions that deletion vectors and row ids are keyed by. Scans push DeltaReadOptions.Filter down
        // per read instead (see ReadFileAsync).
        if (options.ParquetReadOptions.Filter is not null)
        {
            throw new ArgumentException(
                "DeltaTableOptions.ParquetReadOptions.Filter is not supported: it would apply to every read "
                + "of a data file, including compaction and DML rewrites. Set DeltaReadOptions.Filter on the "
                + "read instead, which prunes files and row groups.", nameof(options));
        }
        Log.UniversalFormatConversion.ValidateConverters(options.UniversalFormatConverters, nameof(options));
    }

    private (Schema.StructType Schema, ColumnMappingMode Mode, ParquetWriteOptions Options)? _dataFileWriteOptions;

    /// <summary>
    /// The write options for a data file of <paramref name="snapshot"/>: the table's
    /// <see cref="DeltaTableOptions.ParquetWriteOptions"/> with each per-column key translated from the
    /// logical column it names to the physical leaf the file carries (#416). Only data files: checkpoint
    /// files have a schema of their own and take the options untranslated. Cached per schema, so the
    /// translation is redone when a RENAME COLUMN changes the logical names.
    /// </summary>
    private ParquetWriteOptions DataFileWriteOptions(Snapshot.Snapshot snapshot) =>
        DataFileWriteOptions(snapshot.Schema, ColumnMapping.GetMode(snapshot.Metadata.Configuration), snapshot);

    /// <summary>
    /// As above, against a schema that need not be committed: a buffered transaction's pending schema
    /// carries added columns and their fresh physical names, which the committed snapshot does not.
    /// <paramref name="table"/> supplies the protocol and configuration that decide whether shredding is allowed.
    /// </summary>
    private ParquetWriteOptions DataFileWriteOptions(
        Schema.StructType schema, ColumnMappingMode mode, Snapshot.Snapshot table)
    {
        ParquetWriteOptions options;
        if (_dataFileWriteOptions is { } cached
            && ReferenceEquals(cached.Schema, schema) && cached.Mode == mode)
        {
            options = cached.Options;
        }
        else
        {
            options = ColumnMappingWriteOptions.ToPhysical(_options.ParquetWriteOptions, schema, mode);
            _dataFileWriteOptions = (schema, mode, options);
        }

        // Against the TRANSLATED options, the ones the writer will use: a key that names a physical column directly
        // passes through the translation unchanged and still shreds that column.
        ThrowIfShreddingDisallowed(options, schema, mode, table, _options.EmitVariantLogicalType);

        // An IcebergCompat table's files are an Iceberg table's too (UniForm), and Iceberg Java's vectorized Parquet
        // reader, Spark's default for Iceberg, refuses RLE booleans ("Cannot support vectorized reads for column ...
        // boolean ... with encoding RLE"; FOUND by the UniForm Spark reader tier, #1128). So they are written PLAIN, as
        // parquet-mr writes them and as EW's own Iceberg writer does (#1067). Not cached with the translation: the
        // table's configuration, not its schema, decides it.
        if (options.BooleanEncoding == BooleanEncoding.Rle
            && Schema.IcebergCompat.GetVersion(table.Metadata.Configuration) != IcebergCompatVersion.None)
        {
            options = options with { BooleanEncoding = BooleanEncoding.Plain };
        }

        return options;
    }

    /// <summary>
    /// Refuses a data-file write that would shred a variant column of a table that does not enable shredding (#671).
    /// PROTOCOL.md: without <c>delta.enableVariantShredding</c>, "a variant column must not be written as a shredded
    /// Variant". delta-spark refuses the same write (<c>OptimisticTransaction.assertShreddingStateConsistent</c>) with
    /// the code reused here. Nothing is refused when the options would shred nothing: the writer shreds only top-level
    /// variant columns, all of them under <see cref="ParquetWriteOptions.ShredVariants"/> or
    /// <see cref="ParquetWriteOptions.VariantShredSchemaInference"/> and only the ones it names under
    /// <see cref="ParquetWriteOptions.VariantShredSchemas"/>. <paramref name="physical"/> is the option set
    /// AFTER column-mapping translation, so its keys are compared with each variant column's PHYSICAL name, which is
    /// what the writer matches them against. A logical key has been translated by then; a key that already named the
    /// physical column passed through unchanged.
    /// <para>A shredded write is also refused when <paramref name="emitVariantLogicalType"/> is false, on any table:
    /// without the annotation the writer is handed the bare storage struct, which it never shreds, so the shredding
    /// options would be ignored silently and every file written unshredded.</para>
    /// </summary>
    private static void ThrowIfShreddingDisallowed(
        ParquetWriteOptions physical, Schema.StructType schema, ColumnMappingMode mode, Snapshot.Snapshot table,
        bool emitVariantLogicalType)
    {
        var parquet = physical;
        bool infers = parquet.ShredVariants is not null || parquet.VariantShredSchemaInference is not null;
        if (!infers && parquet.VariantShredSchemas is not { Count: > 0 })
            return;

        var variantColumns = schema.Fields
            .Where(static f => f.Type is Schema.PrimitiveType { TypeName: "variant" })
            .Select(f => ColumnMapping.GetPhysicalName(f, mode));
        bool shredsSomething = infers
            ? variantColumns.Any()
            : variantColumns.Any(name => parquet.VariantShredSchemas!.ContainsKey(name));
        if (!shredsSomething)
            return;
        if (VariantShreddingConfig.AllowsShreddedWrites(table.Protocol, table.Metadata.Configuration))
        {
            if (emitVariantLogicalType)
                return;
            throw new DeltaFormatException(
                DeltaTableErrorCodes.ShreddingWithoutVariantAnnotation,
                "Attempted to write shredded Variants without the VARIANT annotation: "
                + "DeltaTableOptions.ParquetWriteOptions sets ShredVariants or VariantShredSchemas, and "
                + "DeltaTableOptions.EmitVariantLogicalType is false. The unannotated layout (for Spark 4.0.x readers) is "
                + "written unshredded, so the shredding options would be ignored. Set EmitVariantLogicalType to true to "
                + "shred, or clear the shredding options to write the unannotated layout.");
        }

        throw new DeltaFormatException(
            DeltaTableErrorCodes.ShreddingTablePropertyDisabled,
            "Attempted to write shredded Variants but the table does not support shredded writes: "
            + "DeltaTableOptions.ParquetWriteOptions sets ShredVariants or VariantShredSchemas, and the table does not "
            + $"enable '{VariantShreddingConfig.EnableKey}' with the '{VariantShreddingConfig.FeatureName}' table "
            + "feature. Create the table with that property set to true, or clear the shredding options.");
    }

    /// <summary>
    /// The read options for a data file: the table's <see cref="DeltaTableOptions.ParquetReadOptions"/>, with
    /// what the table's schema decides rather than the caller. A Delta decimal is <c>Decimal128</c>
    /// (<see cref="SchemaConverter"/>), but the reader's default hands back the narrowest type that fits, so a
    /// column of precision 18 or less came back as Decimal32/64 whoever wrote the file (#469). Every read
    /// through the built-in ParquetFileReader takes these options: scans, CDF, compaction and the DML rewrites.
    /// A host <see cref="DeltaTableOptions.DataFileReader"/> decodes scans and compaction itself and is not
    /// given them, so its batches keep whatever decimal type it produces.
    /// <para>Row groups are read one at a time (<see cref="ParquetReadOptions.MaxConcurrentRowGroups"/> of 1)
    /// wherever a whole file is read through the reader's own loop. A scan schedules each file's row groups
    /// itself (#612), within the table's one window and budget, and <c>ReadRowsAsync</c> reads several FILES at
    /// once; a row-group window inside each file would multiply both the reads and the memory held.</para>
    /// <para>A read with neither <see cref="ParquetReadOptions.BatchSize"/> nor
    /// <see cref="ParquetReadOptions.MaxBatchByteSize"/> set is cut into batches of
    /// <see cref="DefaultReadBatchSize"/> rows (#652): one batch per row group held a whole row group decoded at once
    /// (about 2 GB for 6M lineitem rows) and could pass Arrow's 2 GB limit for one array.</para>
    /// </summary>
    private static ParquetReadOptions DataFileReadOptions(ParquetReadOptions options)
    {
        var read = WithVariantExtension(options) with { DecimalOutput = DecimalOutputKind.Decimal128, MaxConcurrentRowGroups = 1 };
        return read.BatchSize is null && read.MaxBatchByteSize is null ? read with { BatchSize = DefaultReadBatchSize } : read;
    }

    /// <summary>
    /// The rows of a data file's batches when <see cref="DeltaTableOptions.ParquetReadOptions"/> sets no batch limit.
    /// </summary>
    /// <remarks>
    /// Measured (#652: 12M lineitem rows in row groups of 1M and 6M rows, local disk and a simulated object store,
    /// at the default reads in flight): against one batch per row group, 262,144 rows is within noise on local
    /// disk, 15-20% faster for full scans from an object store, and 4-10% slower on 6M-row groups, while the scan
    /// holds 3-10x less (198 MiB rather than 2 GiB on 6M-row groups). 122,880 rows cost 15-30% more on local disk
    /// for narrow and filtered scans; 1M rows held twice as much and lost the object-store gain.
    /// </remarks>
    internal const int DefaultReadBatchSize = 262_144;

    /// <summary>
    /// How compaction reads its sources (#875). When the host sets no batch limit
    /// (<see cref="ParquetReadOptions.BatchSize"/>, <see cref="ParquetReadOptions.MaxBatchByteSize"/>), it reads
    /// batches of the output's <see cref="ParquetWriteOptions.RowGroupMaxRows"/>, and never fewer than
    /// <see cref="DefaultReadBatchSize"/>, rather than the scan default. The rolling writer then joins fewer slices
    /// into each row group it writes.
    /// </summary>
    /// <remarks>
    /// Measured (#875: 12M lineitem rows, 2 files, compacted into one; local disk and a simulated object store): with
    /// the 262,144-row default compaction took 4-17% longer than reading whole row groups and allocated 4.6 rather
    /// than 3.3-4.2 GiB. Reading 1M-row batches brings 1M-row sources to within 2% and 4.1 GiB, and 6M-row
    /// sources to 2-11%, while peak memory stays at the batched level (1.1-2.0 GiB, against 3.1-3.8 GiB unbatched).
    /// </remarks>
    internal ParquetReadOptions CompactionReadOptions(ParquetWriteOptions write) =>
        _options.ParquetReadOptions is { BatchSize: null, MaxBatchByteSize: null }
            ? _dataFileReadOptions with { BatchSize = Math.Max(DefaultReadBatchSize, write.RowGroupMaxRows) }
            : _dataFileReadOptions;

    private sealed record StatsSelectionEntry(
        Schema.StructType Schema, MetadataAction Metadata, Stats.StatsColumnSelection Selection);

    private StatsSelectionEntry? _statsSelection;

    /// <summary>
    /// Which columns of a data file get statistics (the table's data-skipping properties), for
    /// <paramref name="schema"/> under <paramref name="metadata"/>. Cached per pair, as the write options are: a
    /// write produces a file per partition, and the selection is the same for all of them. The entry is one
    /// reference, so a concurrent reader sees a whole pair or the previous one.
    /// </summary>
    private Stats.StatsColumnSelection StatsSelection(Schema.StructType schema, MetadataAction metadata)
    {
        if (_statsSelection is { } cached
            && ReferenceEquals(cached.Schema, schema) && ReferenceEquals(cached.Metadata, metadata))
        {
            return cached.Selection;
        }

        var selection = Stats.StatsColumnSelection.For(schema, metadata);
        _statsSelection = new StatsSelectionEntry(schema, metadata, selection);
        return selection;
    }

    private static ParquetReadOptions WithVariantExtension(ParquetReadOptions options)
    {
        var registry = options.ExtensionRegistry;
        if (registry is not null
            && registry.TryGetDefinition(VariantExtensionDefinition.Instance.ExtensionName, out _))
        {
            return options; // already registered — nothing to do
        }

        var augmented = registry?.Clone() ?? new ExtensionTypeRegistry();
        augmented.Register(VariantExtensionDefinition.Instance);
        return options with { ExtensionRegistry = augmented };
    }

    /// <summary>The current point-in-time table state.</summary>
    public Snapshot.Snapshot CurrentSnapshot =>
        _currentSnapshot ?? throw new InvalidOperationException("Table not initialized.");

    /// <summary>The Arrow schema of the table.</summary>
    public Apache.Arrow.Schema ArrowSchema => CurrentSnapshot.ArrowSchema;

    /// <summary>
    /// Opens an existing Delta table.
    /// </summary>
    public static async ValueTask<DeltaTable> OpenAsync(
        ITableFileSystem fileSystem,
        DeltaTableOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        options ??= DeltaTableOptions.Default;
        var log = new TransactionLog(fileSystem);

        long latestVersion = await log.GetLatestVersionAsync(cancellationToken)
            .ConfigureAwait(false);

        if (latestVersion < 0)
            throw new DeltaTableNotFoundException("No Delta table found (no commits in _delta_log/).");

        var checkpointReader = new CheckpointReader(fileSystem);
        var snapshot = await SnapshotBuilder.BuildAsync(
            log, checkpointReader, atVersion: null, cancellationToken)
            .ConfigureAwait(false);

        // Validate protocol compatibility
        ProtocolVersions.ValidateReadSupport(snapshot.Protocol);

        return new DeltaTable(fileSystem, options, snapshot);
    }

    /// <summary>
    /// Opens an existing Delta table starting from a snapshot the caller already holds, typically the
    /// <see cref="CurrentSnapshot"/> of an earlier handle on the same table. The log is listed once, and only the
    /// commits after <paramref name="startFrom"/> are replayed; when nothing has been committed since, that listing
    /// is the whole cost of the open (#740).
    /// </summary>
    /// <param name="fileSystem">The filesystem rooted at the table directory.</param>
    /// <param name="startFrom">A snapshot of THIS table (the one at <paramref name="fileSystem"/>), at any version. It
    /// is not modified, and can start any number of opens, concurrently: a <see cref="Snapshot.Snapshot"/> is
    /// immutable.</param>
    /// <param name="options">Table options.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>
    /// <para>The result is the table at its LATEST version, exactly what <see cref="OpenAsync(ITableFileSystem,
    /// DeltaTableOptions?, CancellationToken)"/> returns. It falls back to that full open where continuing from
    /// <paramref name="startFrom"/> would be wrong or cannot be shown right: log cleanup has removed commits after
    /// it, the table was dropped and re-created at this path, or <paramref name="startFrom"/> cannot be matched to
    /// the log (a snapshot built in memory, or a backend that identifies files by neither ETag nor modification
    /// time).</para>
    ///
    /// <para><b>⚠ A snapshot of a different table is the caller's error, and is recognised only as a side effect.</b>
    /// A snapshot does not know which table it came from: its log files are recorded by their paths in the log, and
    /// those are the same in every table. One taken from another table is rebuilt from when the files at its version
    /// differ from this table's, which they do whenever each table wrote its own: by ETag on Azure and GCS (whose tags
    /// name one object each), and by size or modification time elsewhere. They can match only for byte-identical
    /// commit files, e.g. a log copied with its times preserved, or on S3 (whose ETag is the content's MD5) two
    /// commits with identical bytes. Then the other table's state is kept. Key a snapshot cache by table location.</para>
    ///
    /// <para><b>Writers can use it too.</b> The handle's snapshot is the latest listed version, as after a fresh open,
    /// so a transaction begun on it has the same (normally empty) range of concurrent commits to check: a metadata
    /// change committed while <paramref name="startFrom"/> was held is already in the snapshot, not a conflict.</para>
    /// </remarks>
    /// <exception cref="DeltaTableNotFoundException">No table is at the path any longer.</exception>
    public static async ValueTask<DeltaTable> OpenAsync(
        ITableFileSystem fileSystem,
        Snapshot.Snapshot startFrom,
        DeltaTableOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        if (startFrom is null)
            throw new ArgumentNullException(nameof(startFrom));
        options ??= DeltaTableOptions.Default;

        // The reader refresh, deliberately: it rebuilds wherever continuing is not provably right, and that is also
        // what a writer needs. Its base is the latest listed version either way, and a base taken from a replaced
        // log is never one (#740).
        var snapshot = await SnapshotBuilder.UpdateOrRebuildAsync(
            startFrom, new TransactionLog(fileSystem), new CheckpointReader(fileSystem), cancellationToken)
            .ConfigureAwait(false);

        // Again, not trusted from startFrom: the protocol may have changed since it was taken.
        ProtocolVersions.ValidateReadSupport(snapshot.Protocol);

        return new DeltaTable(fileSystem, options, snapshot);
    }

    /// <summary>
    /// Creates a new Delta table with the given Arrow schema.
    /// </summary>
    /// <param name="fileSystem">The filesystem rooted at the table directory.</param>
    /// <param name="schema">The Arrow schema for the table.</param>
    /// <param name="options">Table options.</param>
    /// <param name="partitionColumns">Ordered list of partition column names.</param>
    /// <param name="columnMappingMode">
    /// Column mapping mode. When set to <see cref="ColumnMappingMode.Name"/> or
    /// <see cref="ColumnMappingMode.Id"/>, the protocol is upgraded to
    /// Reader v2 / Writer v5 and column mapping metadata is assigned.
    /// </param>
    /// <param name="configuration">
    /// Table properties (<c>delta.*</c>) to record in the table's metadata, e.g.
    /// <c>delta.checkpoint.writeStatsAsJson</c> or <c>delta.deletedFileRetentionDuration</c>.
    /// <para>The <c>delta.enable*</c> / mode properties in it ENABLE their feature exactly like the
    /// dedicated arguments do, and each is declared in the commit-0 protocol: column mapping
    /// (<c>delta.columnMapping.mode</c>), deletion vectors, row tracking, in-commit timestamps
    /// (<c>delta.enableInCommitTimestamps</c>), change data feed (<c>delta.enableChangeDataFeed</c>), variant
    /// shredding (<c>delta.enableVariantShredding</c>, without which a shredded write is refused) and
    /// Iceberg compatibility (<c>delta.enableIcebergCompatV1</c> / <c>…V2</c> / <c>…V3</c>; V3 also turns on row
    /// tracking unless <c>delta.enableRowTracking</c> is given, and every version turns on column mapping in
    /// <c>name</c> mode unless <c>delta.columnMapping.mode</c> is given, as delta-spark does). Enablement is
    /// one-directional — a property can turn a feature on, never off — so an argument and a property that
    /// disagree resolve to the argument. Internally-derived keys (the column-mapping mode and max id)
    /// overwrite caller-supplied ones; caller-supplied row-tracking materialized column names win.</para>
    /// <para>Keys are stored as Spark's CREATE TABLE stores them (#1149): a <c>delta.</c> key naming one of
    /// delta-spark's table configs in that config's own spelling, whatever case it is given in, and a
    /// <c>delta.universalformat.config.</c> or <c>delta.feature.</c> key lower-cased. Other keys are kept as given.
    /// Two spellings of one key are an <see cref="ArgumentException"/>. <c>comment</c> becomes the table's
    /// description rather than a property, as in Spark. As delta-spark 4.4 does, creation refuses IcebergCompat V1
    /// and V2 together, and a <c>delta.logRetentionDuration</c> shorter than <c>delta.deletedFileRetentionDuration</c>
    /// (defaults 30 days and 7; delta-spark 4.0 accepts that).</para>
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="preAssignedSchema">
    /// A Delta schema whose column-mapping field ids and physical names were assigned BEFORE this call, used
    /// verbatim in place of converting <paramref name="schema"/>. For a host that streams a CTAS's data files
    /// eagerly, before the table exists: physical names are random GUIDs, so letting the create mint fresh
    /// ones would orphan every file already written under the old names. Assign the mapping first, write the
    /// files against it, then create with the same schema here.
    /// <para><paramref name="schema"/> is ignored when this is supplied. Under column mapping the schema must
    /// already carry ids; the metadata's max-column-id is derived from it rather than reassigned.</para>
    /// </param>
    public static ValueTask<DeltaTable> CreateAsync(
        ITableFileSystem fileSystem,
        Apache.Arrow.Schema schema,
        DeltaTableOptions? options = null,
        IReadOnlyList<string>? partitionColumns = null,
        ColumnMappingMode columnMappingMode = ColumnMappingMode.None,
        IReadOnlyList<string>? clusteringColumns = null,
        bool enableDeletionVectors = false,
        bool enableRowTracking = false,
        IReadOnlyDictionary<string, string>? configuration = null,
        CancellationToken cancellationToken = default,
        Schema.StructType? preAssignedSchema = null,
        CommitProperties? commitProperties = null)
        => CreateCoreAsync(
            fileSystem,
            schema,
            initialBatches: null,
            replaceExisting: false,
            options,
            partitionColumns,
            columnMappingMode,
            clusteringColumns,
            enableDeletionVectors,
            enableRowTracking,
            configuration,
            cancellationToken,
            preAssignedSchema,
            commitProperties);

    /// <summary>
    /// Creates a Delta table with initial data, or atomically replaces an existing table and its active
    /// data. Protocol, metadata, removes, and initial adds are published in one commit: version 0 for a new
    /// table, or the next version for a replacement. Existing history is preserved.
    /// </summary>
    /// <param name="fileSystem">The filesystem rooted at the table directory.</param>
    /// <param name="schema">The Arrow schema for the replacement table.</param>
    /// <param name="initialBatches">The data made visible by the create-or-replace commit.</param>
    /// <param name="options">Table options.</param>
    /// <param name="partitionColumns">Ordered list of partition column names.</param>
    /// <param name="columnMappingMode">Column mapping mode for the replacement metadata.</param>
    /// <param name="clusteringColumns">Liquid-clustering columns for the replacement metadata.</param>
    /// <param name="enableDeletionVectors">Whether deletion vectors are enabled.</param>
    /// <param name="enableRowTracking">Whether row tracking is enabled.</param>
    /// <param name="configuration">Replacement table properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="preAssignedSchema">
    /// A Delta schema with preassigned column-mapping ids and physical names. See
    /// <see cref="CreateAsync"/>.
    /// </param>
    public static ValueTask<DeltaTable> CreateOrReplaceAsync(
        ITableFileSystem fileSystem,
        Apache.Arrow.Schema schema,
        IReadOnlyList<RecordBatch> initialBatches,
        DeltaTableOptions? options = null,
        IReadOnlyList<string>? partitionColumns = null,
        ColumnMappingMode columnMappingMode = ColumnMappingMode.None,
        IReadOnlyList<string>? clusteringColumns = null,
        bool enableDeletionVectors = false,
        bool enableRowTracking = false,
        IReadOnlyDictionary<string, string>? configuration = null,
        CancellationToken cancellationToken = default,
        Schema.StructType? preAssignedSchema = null,
        CommitProperties? commitProperties = null)
    {
        if (initialBatches is null)
            throw new ArgumentNullException(nameof(initialBatches));

        return CreateCoreAsync(
            fileSystem,
            schema,
            initialBatches,
            replaceExisting: true,
            options,
            partitionColumns,
            columnMappingMode,
            clusteringColumns,
            enableDeletionVectors,
            enableRowTracking,
            configuration,
            cancellationToken,
            preAssignedSchema,
            commitProperties);
    }

    private static async ValueTask<DeltaTable> CreateCoreAsync(
        ITableFileSystem fileSystem,
        Apache.Arrow.Schema schema,
        IReadOnlyList<RecordBatch>? initialBatches,
        bool replaceExisting,
        DeltaTableOptions? options,
        IReadOnlyList<string>? partitionColumns,
        ColumnMappingMode columnMappingMode,
        IReadOnlyList<string>? clusteringColumns,
        bool enableDeletionVectors,
        bool enableRowTracking,
        IReadOnlyDictionary<string, string>? configuration,
        CancellationToken cancellationToken,
        Schema.StructType? preAssignedSchema,
        CommitProperties? commitProperties)
    {
        options ??= DeltaTableOptions.Default;
        ValidateOptions(options);

        // Known configs are stored in Spark's spelling, as Spark's CREATE TABLE stores them (#1149): this library and
        // Spark both look a config up by its exact key, so 'delta.ENABLECHANGEDATAFEED' kept as given would be ignored
        // by every reader, and by the checks below. Done before anything reads the configuration.
        string? description = null;
        if (configuration is { Count: > 0 })
        {
            var canonical = TablePropertyKeys.Canonicalize(configuration, nameof(configuration));
            // Spark keeps 'comment' (that spelling only; 'COMMENT' stays a property) as the table's description.
            if (canonical.TryGetValue(CommentProperty, out description))
                canonical.Remove(CommentProperty);
            // Spark reads the mode without regard to case; this library reads it lower-case.
            if (canonical.TryGetValue(ColumnMapping.ModeKey, out string? mode))
                canonical[ColumnMapping.ModeKey] = mode.ToLowerInvariant();
            configuration = canonical;
        }

        EnsureUniversalFormatMaintained(configuration, options);
        var log = new TransactionLog(fileSystem);

        // Liquid clustering and partitioning are mutually exclusive (Spark's CLUSTER BY REPLACES
        // PARTITIONED BY; no engine creates a table carrying both, so readers' clustering-info resolution
        // is undefined on the combination). A partitioned table can still be physically SORTED at write
        // time — it just must not DECLARE clustering.
        if (clusteringColumns is { Count: > 0 } && partitionColumns is { Count: > 0 })
        {
            throw new DeltaFormatException(
                DeltaTableErrorCodes.ClusteringWithPartitioning,
                "Liquid clustering and partitioning are mutually exclusive — a partitioned table cannot "
                + "declare clustering columns.");
        }

        // Check that the table doesn't already exist. The clock is read first, so the version the listing finds was
        // the latest at or after this moment (the replace's freshness window, #698).
        var latestListedAt = DateTimeOffset.UtcNow;
        long latestVersion = await log.GetLatestVersionAsync(cancellationToken)
            .ConfigureAwait(false);

        if (latestVersion >= 0 && !replaceExisting)
            throw new InvalidOperationException("Delta table already exists.");

        Snapshot.Snapshot? previousSnapshot = null;
        if (latestVersion >= 0)
        {
            previousSnapshot = await SnapshotBuilder.BuildAsync(
                log, new CheckpointReader(fileSystem), latestVersion, cancellationToken)
                .ConfigureAwait(false);
            ProtocolVersions.ValidateWriteSupport(previousSnapshot.Protocol);
            // A REPLACE is a commit to the UniForm table too, whatever the new configuration says: one that
            // drops the property would freeze that metadata for good, and the caller may not know it was there.
            EnsureUniversalFormatMaintained(previousSnapshot.Metadata.Configuration, options);
        }

        // Convert Arrow schema to Delta schema — unless the caller assigned one ALREADY (see the parameter
        // doc: a CTAS whose data files were written before commit 0 exists).
        var deltaSchema = preAssignedSchema ?? SchemaConverter.FromArrowSchema(schema);
        CommitSchemaValidation.EnsureValid(deltaSchema);
        CommitSchemaValidation.EnsureNoVoidPartition(deltaSchema, partitionColumns);
        // Spark validates the property at CREATE TABLE and on every later metadata update, so a value it would
        // refuse makes the table one Spark can no longer ALTER.
        DataSkippingStatsColumns.Validate(deltaSchema, partitionColumns, configuration);
        Stats.StatsColumnSelection.Validate(configuration);
        // Spark refuses an unparseable delta.isolationLevel at CREATE TABLE too, data or none; a table created with
        // one here would refuse every later data-changing commit, so it is refused now, before anything is written.
        IsolationLevelProperty.Get(configuration);
        // Checks ALTER makes as well, against nothing: a REPLACE is validated as a new table, as Spark validates it.
        if (configuration is { Count: > 0 })
        {
            var none = new Dictionary<string, string>();
            EnsureRetentionOrder(none, configuration);
        }

        // Caller-supplied properties seed the configuration; the feature flags below overwrite their
        // own keys, so an argument and a property that disagree resolve to the argument.
        Dictionary<string, string>? configurationBuilder = configuration is { Count: > 0 }
            ? new Dictionary<string, string>(configuration.Count)
            : null;
        if (configurationBuilder is not null)
        {
            foreach (var kvp in configuration!)
                configurationBuilder[kvp.Key] = kvp.Value;
        }

        // delta.feature.<name> = supported declares a feature in the protocol without enabling it. The property is
        // consumed, as Spark consumes it: stored, it declared nothing, and a caller who asked for the feature did not
        // get it (#601). The features are added to the protocol just before it is built, below.
        var declaredFeatures = TableFeatureProperties.Extract(configurationBuilder);

        // delta.minReaderVersion / delta.minWriterVersion are a protocol floor, consumed the same way (#639). Without
        // them a table starts at (1, 2); with them, at the legacy protocol implying what they ask for, which can be
        // lower: writer 7 alone is (1, 1). The features below raise it as they would raise the default.
        // An explicit floor also turns the legacy-version raises below (a constraint, a generated column, column
        // mapping) into named features, as Spark does; see ExtractProtocolFloor.
        var (minReaderVersion, minWriterVersion, explicitFloor) =
            TableFeatureProperties.ExtractProtocolFloor(configurationBuilder);

        // A feature is enabled by EITHER its dedicated argument or its table property, symmetrically — a
        // caller translating CREATE TABLE ... TBLPROPERTIES gets the same table as one passing the flags.
        // Enablement is one-directional (a property turns a feature on, never off), so the argument stays
        // the source of truth where the two disagree. Everything enabled here MUST also be declared in the
        // protocol below: a delta.enable* property with no matching table feature is exactly what a strict
        // reader rejects as DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH.
        var mappingMode = columnMappingMode != ColumnMappingMode.None
            ? columnMappingMode
            : ColumnMapping.GetMode(configurationBuilder);
        bool dvEnabled = enableDeletionVectors
            || DeletionVectors.DeletionVectorConfig.IsEnabled(configurationBuilder);
        var icebergCompatVersion = Schema.IcebergCompat.GetVersion(configurationBuilder);
        // IcebergCompatV3 requires row tracking, and Spark turns it on when the caller leaves the property out
        // (RequireRowTracking's autoSetValue, measured on delta-spark 4.4.1). A caller's explicit 'false' stays, and
        // IcebergCompat.Validate refuses the table below, as Spark does.
        // Every IcebergCompat version requires column mapping, and Spark turns on 'name' mode when the caller leaves
        // delta.columnMapping.mode out (RequireColumnMapping's autoSetValue, measured on 4.0.0 / 4.3.1 / 4.4.1, #757).
        // Only an ABSENT key: an explicit 'none' stays and IcebergCompat.Validate refuses it below, as Spark does. The
        // argument's default None cannot say "explicitly off", so only the property can. Create and REPLACE only: on
        // an existing table Spark refuses instead (autoEnableOnExistingTable = false), and so does EW's ALTER path.
        bool columnMappingImpliedByIcebergCompat = false;
        if (mappingMode == ColumnMappingMode.None
            && icebergCompatVersion != IcebergCompatVersion.None
            && !(configurationBuilder?.ContainsKey(ColumnMapping.ModeKey) ?? false))
        {
            mappingMode = ColumnMappingMode.Name;
            columnMappingImpliedByIcebergCompat = true;
        }
        bool rowTrackingEnabled = enableRowTracking
            || DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(configurationBuilder)
            || (icebergCompatVersion == IcebergCompatVersion.V3
                && !(configurationBuilder?.ContainsKey(DeltaLake.RowTracking.RowTrackingConfig.EnableKey) ?? false));
        bool inCommitTimestampsEnabled = Log.InCommitTimestamp.IsEnabled(configurationBuilder);
        bool changeDataFeedEnabled = DeltaLake.ChangeDataFeed.CdfConfig.IsEnabled(configurationBuilder);
        bool typeWideningEnabled = Schema.TypeWidening.IsEnabled(configurationBuilder);
        bool v2CheckpointsEnabled = Checkpoint.CheckpointPolicy.WantsV2(configurationBuilder);
        bool variantShreddingEnabled = VariantShreddingConfig.IsEnabled(configurationBuilder);

        if (mappingMode != ColumnMappingMode.None)
        {
            if (explicitFloor)
            {
                AddDeclared(declaredFeatures, "columnMapping");
            }
            else
            {
                minReaderVersion = Math.Max(minReaderVersion, 2);
                minWriterVersion = Math.Max(minWriterVersion, 5);
            }

            int maxId;
            if (preAssignedSchema is not null)
            {
                // Re-assigning would mint FRESH physical names — random GUIDs — and every data file the
                // caller already wrote under the old ones would become unreadable. Keep what was assigned and
                // only derive the max id the metadata must record.
                // Checked on the column ids themselves: the max below counts nested ids too, and a schema
                // carrying only those would have nothing for id mode to bind.
                if (!ValidatePreAssignedColumnMappingIds(deltaSchema))
                {
                    throw new DeltaFormatException(
                        DeltaTableErrorCodes.InvalidPreAssignedSchema,
                        "preAssignedSchema declares no column-mapping field ids, but the table is being "
                        + $"created with column mapping '{mappingMode}'"
                        + (columnMappingImpliedByIcebergCompat
                            ? ", which Iceberg compatibility implies because it requires column mapping. Assign "
                              + "ids and physical names before writing the data files."
                            : ". Assign ids and physical names before writing the data files, or create without "
                              + "column mapping."));
                }
                maxId = ColumnMapping.GetMaxColumnId(deltaSchema);
                if (previousSnapshot is not null)
                {
                    int previousMaxId = GetColumnMappingHighWaterMark(previousSnapshot);
                    ValidateReplacementColumnMappingIds(deltaSchema, previousMaxId);
                }
            }
            else
            {
                // Assign column mapping IDs and physical names
                int startId = previousSnapshot is null
                    ? 0
                    : GetColumnMappingHighWaterMark(previousSnapshot);
                var (mappedSchema, assignedMaxId) =
                    ColumnMapping.AssignColumnMapping(deltaSchema, startId);
                deltaSchema = mappedSchema;
                maxId = assignedMaxId;
            }

            // After the column ids, as Spark does. A pre-assigned schema keeps whatever nested ids it carries.
            deltaSchema = WithIcebergNestedIds(deltaSchema, configurationBuilder, ref maxId);

            string modeStr = mappingMode switch
            {
                ColumnMappingMode.Id => "id",
                ColumnMappingMode.Name => "name",
                _ => "none",
            };

            configurationBuilder ??= new Dictionary<string, string>();
            configurationBuilder[ColumnMapping.ModeKey] = modeStr;
            configurationBuilder[ColumnMapping.MaxColumnIdKey] = maxId.ToString();
        }

        // Deletion vectors are opt-in: set the table property so the DELETE path knows it may soft-delete
        // rows with a DV, and declare the reader+writer feature below so foreign readers apply them.
        if (dvEnabled)
        {
            configurationBuilder ??= new Dictionary<string, string>();
            configurationBuilder[DeletionVectors.DeletionVectorConfig.EnableKey] = "true";
        }

        // Row tracking is opt-in: set the property and store the two spec-required hidden column names now
        // (they are fixed at enablement — a reader consults them to find the materialized id/version columns
        // an eventual rewrite writes). Fresh appends need neither column: a row's id is baseRowId + position.
        // Caller-supplied names (in `configuration`) WIN — a table being recreated, or one whose files were
        // already written against known names, must keep them; only an absent name is generated.
        // The rowTracking + domainMetadata writer features are declared below.
        //
        // The names are assigned whenever the table will SUPPORT row tracking, enabled or not, as Spark's
        // MaterializedRowTrackingColumn.updateMaterializedColumnName does: a table declared with
        // delta.feature.rowTracking = supported gets them, and so does a replacement of a table that supported it,
        // whose protocol keeps the feature. A replacement keeps the replaced table's names, as Spark's REPLACE does.
        bool rowTrackingSupported = rowTrackingEnabled
            || declaredFeatures.Contains("rowTracking")
            || DeltaLake.RowTracking.RowTrackingConfig.IsSupported(previousSnapshot?.Protocol);
        if (rowTrackingEnabled)
        {
            configurationBuilder ??= new Dictionary<string, string>();
            configurationBuilder[DeltaLake.RowTracking.RowTrackingConfig.EnableKey] = "true";
        }
        if (rowTrackingSupported)
        {
            configurationBuilder ??= new Dictionary<string, string>();
            string rowIdKey = DeltaLake.RowTracking.RowTrackingConfig.MaterializedRowIdColumnNameKey;
            string rowVersionKey =
                DeltaLake.RowTracking.RowTrackingConfig.MaterializedRowCommitVersionColumnNameKey;
            var previousConfiguration = previousSnapshot?.Metadata.Configuration;
            foreach (string key in new[] { rowIdKey, rowVersionKey })
            {
                if (!configurationBuilder.ContainsKey(key)
                    && previousConfiguration is not null
                    && previousConfiguration.TryGetValue(key, out var previousName))
                {
                    configurationBuilder[key] = previousName;
                }
            }
            if (!configurationBuilder.ContainsKey(rowIdKey)
                || !configurationBuilder.ContainsKey(rowVersionKey))
            {
                var (rowIdCol, rowCommitVersionCol) =
                    DeltaLake.RowTracking.RowTrackingConfig.GenerateMaterializedColumnNames();
                if (!configurationBuilder.ContainsKey(rowIdKey))
                    configurationBuilder[rowIdKey] = rowIdCol;
                if (!configurationBuilder.ContainsKey(rowVersionKey))
                    configurationBuilder[rowVersionKey] = rowCommitVersionCol;
            }
        }

        // Every IcebergCompat version sets delta.universalFormat.iceberg.atomicConversion.supported = true on a new
        // table (an OptionalDeltaTableProperty: autoSetValue "true", not on existing tables, an existing value kept;
        // read from delta-spark 4.4.1). A caller's own value stays, and a REPLACE keeps the replaced table's.
        if (icebergCompatVersion != IcebergCompatVersion.None
            && !(configurationBuilder?.ContainsKey(Schema.IcebergCompat.AtomicConversionSupportedKey) ?? false))
        {
            configurationBuilder ??= new Dictionary<string, string>();
            configurationBuilder[Schema.IcebergCompat.AtomicConversionSupportedKey] =
                previousSnapshot?.Metadata.Configuration is { } previous
                && previous.TryGetValue(Schema.IcebergCompat.AtomicConversionSupportedKey, out string? kept)
                    ? kept
                    : "true";
        }

        // The legacy protocol versions this table would carry if NO table feature forced it into
        // table-features mode. Captured before any feature escalates the versions below, because
        // switching to reader 3 / writer 7 means every capability the legacy versions IMPLIED must be
        // spelled out explicitly -- see the merge just before the ProtocolAction is built.
        // A CHECK constraint given in the configuration needs the checkConstraints writer feature, which writer
        // version 3 implies: raised here, before the legacy version is captured, so a table that also needs table
        // features enumerates it with the others. Without it the table declared constraints its protocol said
        // nothing about, and a writer that honours only the protocol would ignore them.
        if (configurationBuilder is not null
            && configurationBuilder.Keys.Any(k => k.StartsWith(ConstraintKeyPrefix, StringComparison.Ordinal)))
        {
            if (explicitFloor)
                AddDeclared(declaredFeatures, "checkConstraints");
            else
                minWriterVersion = Math.Max(minWriterVersion, 3);
        }

        // A generated column needs the generatedColumns writer feature (#582): a writer that honours only the protocol
        // (Spark's GeneratedColumn.enforcesGeneratedColumns asks the protocol first) would otherwise neither compute
        // nor check the column. It is NAMED, as Spark names it (measured on 4.0.0: a default table with a generated
        // column is writer 7, [generatedColumns, invariants, appendOnly]), rather than implied by raising to writer 4,
        // which would also claim changeDataFeed and checkConstraints. Declare reduces it to writer 4 where the rest of
        // the table already implies that version's other features.
        if (DeclaresGeneratedColumn(deltaSchema))
            AddDeclared(declaredFeatures, "generatedColumns");

        // The default floor (1, 2) already implies appendOnly and invariants; an explicit one may not, and a table
        // that uses them must declare them (measured: a writer-1 or writer-7 floor with delta.appendOnly = true is
        // writer 7, [appendOnly]).
        if (explicitFloor)
        {
            if (configurationBuilder is not null
                && configurationBuilder.TryGetValue("delta.appendOnly", out var appendOnly)
                && string.Equals(appendOnly, "true", StringComparison.OrdinalIgnoreCase))
            {
                AddDeclared(declaredFeatures, "appendOnly");
            }
            if (HasInvariants(deltaSchema))
                AddDeclared(declaredFeatures, "invariants");
        }

        int legacyReaderVersion = minReaderVersion;
        int legacyWriterVersion = minWriterVersion;

        // Schema-driven table features must be DECLARED at creation, else a strict reader (Spark,
        // delta-kernel) rejects the table with "feature enabled in metadata but not listed in protocol".
        var readerFeatures = new List<string>();
        var writerFeatures = new List<string>();

        // Schema-driven READER+WRITER features — currently 'timestampNtz' (a naive TIMESTAMP column) and
        // 'variantType' (a variant column), each required by the spec whenever the type appears at any
        // nesting depth. Both are reader-3 / writer-7 named features, so either puts the table in
        // table-features mode. This shares RequiredSchemaFeatures with the ALTER path
        // (AddColumnAsync/SetSchemaAsync) deliberately: when the two were separate, adding a type here
        // meant remembering to add it there too, and variant support was written against the ALTER path
        // while CREATE silently kept emitting a legacy protocol.
        foreach (var feature in RequiredSchemaFeatures(deltaSchema))
        {
            minReaderVersion = 3;
            minWriterVersion = 7;
            readerFeatures.Add(feature);
            writerFeatures.Add(feature);
        }

        // Deletion vectors — an opt-in reader+writer feature (reader 3 / writer 7). Declaring it is what
        // makes a conformant foreign reader APPLY the DVs a DELETE writes; without it they are silently
        // ignored (a reader returns rows the table considers deleted). The DELETE path refuses to write a DV
        // unless this feature is enabled — see ComputeDeleteActionsAsync.
        if (dvEnabled)
        {
            minReaderVersion = 3;
            minWriterVersion = 7;
            readerFeatures.Add(DeletionVectors.DeletionVectorConfig.FeatureName);
            writerFeatures.Add(DeletionVectors.DeletionVectorConfig.FeatureName);
        }

        // Type widening — a READER+WRITER feature ('typeWidening', reader 3 / writer 7) that the
        // delta.enableTypeWidening property enables, as Spark enables it (measured on 4.0.0: CREATE with the property
        // alone is (3, 7) [typeWidening] / [typeWidening, appendOnly, invariants]). Declared from version 0 so the
        // protocol matches the property before any column is widened; a reader that checks the feature before the
        // property would otherwise see a table that allows widening without declaring it (#605).
        if (typeWideningEnabled)
        {
            minReaderVersion = 3;
            minWriterVersion = 7;
            readerFeatures.Add(TypeWideningFeature);
            writerFeatures.Add(TypeWideningFeature);
        }

        // Row tracking — a WRITER-only feature ('rowTracking', writer 7) that depends on the 'domainMetadata'
        // writer feature (the row-id high-water mark rides the delta.rowTracking system domain). Readers see
        // ordinary data plus optional add.baseRowId metadata, so the reader version is untouched. The append
        // path assigns baseRowId + defaultRowCommitVersion and advances the HWM domain; a copy-on-write rewrite
        // (UPDATE / OVERWRITE / compaction) materializes each moved row's original id + commit version.
        if (rowTrackingEnabled)
        {
            minWriterVersion = 7;
            writerFeatures.Add("rowTracking");
            if (!writerFeatures.Contains(DomainMetadataFeature))
                writerFeatures.Add(DomainMetadataFeature);
        }

        // In-commit timestamps — a WRITER-only feature ('inCommitTimestamp'); readers read the table
        // normally and only consult commitInfo.inCommitTimestamp instead of the file modification time.
        // Because it is enabled AT CREATION (version 0), the spec requires NO
        // delta.inCommitTimestampEnablementVersion / …Timestamp pair: those exist to mark where a
        // mid-life enablement began, and here every commit in the table's history carries the field
        // (EnsureCommitInfo writes it, including for this creation commit).
        if (inCommitTimestampsEnabled)
        {
            minWriterVersion = 7;
            writerFeatures.Add("inCommitTimestamp");
        }

        // Change data feed — a WRITER-only feature ('changeDataFeed'); readers read data normally and the
        // change feed is a separate, opt-in read. Declaring it is what obliges every writer of this table
        // (including foreign ones) to emit _change_data for row-level changes, which is what makes the feed
        // COMPLETE — a feed with a silent gap is worse than no feed. The DML paths honor it from the table
        // property; ReadChangesAsync / table_changes then return the recorded changes.
        if (changeDataFeedEnabled)
        {
            minWriterVersion = 7;
            writerFeatures.Add("changeDataFeed");
        }

        // V2 checkpoints — a READER+WRITER feature ('v2Checkpoint', reader 3 / writer 7), enabled by the
        // delta.checkpointPolicy=v2 table property exactly as delta-spark does it. Both lists, because a
        // UUID-named checkpoint is a form readers must understand as well as writers. Declaring it here is
        // what makes the property mean anything: CheckpointWriter writes V2 only when the policy asks AND
        // the feature permits, so a table created with the property but without the feature would quietly
        // keep getting classic checkpoints. Nothing else about the table changes — a V2-checkpointed table
        // is read and written normally, and the spec's one further obligation (no multi-part checkpoints)
        // is already met, since this writer never produces them.
        if (v2CheckpointsEnabled)
        {
            minReaderVersion = 3;
            minWriterVersion = 7;
            readerFeatures.Add(Checkpoint.CheckpointPolicy.FeatureName);
            writerFeatures.Add(Checkpoint.CheckpointPolicy.FeatureName);
        }

        // Variant shredding — a READER+WRITER feature that delta.enableVariantShredding enables, as delta-spark 4.1+
        // enables it (#671): the GA 'variantShredding', with 'variantType' as the dependency it declares, unless the
        // table being replaced already has the preview name, which then stands for it (Spark's
        // metadataRequiresFeatureToBeEnabled skips the GA feature when the preview one is supported, and the replaced
        // protocol's features carry over below). The feature is what a strict reader checks before it accepts a
        // shredded file, and the property is what permits a writer to produce one.
        if (variantShreddingEnabled
            && !(previousSnapshot?.Protocol.WriterFeatures?.Contains(VariantShreddingConfig.PreviewFeatureName) ?? false))
        {
            minReaderVersion = 3;
            minWriterVersion = 7;
            foreach (string feature in new[] { "variantType", VariantShreddingConfig.FeatureName })
            {
                if (!readerFeatures.Contains(feature))
                    readerFeatures.Add(feature);
                if (!writerFeatures.Contains(feature))
                    writerFeatures.Add(feature);
            }
        }

        // Iceberg compatibility — WRITER-only features ('icebergCompatV1' / 'V2' / 'V3'); readers see
        // an ordinary Delta table. The constraints bind the WRITER (column mapping required, partition
        // values materialized into the data files, numRecords in every stats blob; V1 and V2 forbid
        // deletion vectors, V1 also array/map columns; V3 requires row tracking, declared above) so that an
        // external converter — UniForm — can generate Iceberg metadata over the very same parquet files.
        // Declaring it is what tells a foreign writer it must honor them too; the full constraint set is
        // validated against the finished commit-0 actions below. Only one version can be enabled: Validate
        // refuses any two together.
        if (icebergCompatVersion != IcebergCompatVersion.None)
        {
            minWriterVersion = 7;
            writerFeatures.Add(Schema.IcebergCompat.FeatureName(icebergCompatVersion));
        }

        // Identity columns (delta.identity.* field metadata) are a WRITER-only feature ('identityColumns',
        // legacy writer v6) — readers see an ordinary long column — so the reader version is untouched.
        if (deltaSchema.Fields.Any(IdentityColumn.IsIdentityColumn))
        {
            minWriterVersion = 7;
            writerFeatures.Add("identityColumns");
        }

        // Clustered (liquid-clustering) table: a WRITER-only feature ('clustering' — readers read normally)
        // whose clustering-columns spec rides the delta.clustering system domain, so domainMetadata is a
        // dependency. The domain action joins commit 0 below. This library does not WRITE clustered layouts;
        // a clustering engine's OPTIMIZE (Spark) uses the declaration to (re)cluster.
        if (clusteringColumns is { Count: > 0 })
        {
            minWriterVersion = 7;
            writerFeatures.Add("clustering");
            if (!writerFeatures.Contains(DomainMetadataFeature))
                writerFeatures.Add(DomainMetadataFeature);
        }

        // Column mapping is BOTH a reader and writer feature. Once any other feature has forced
        // table-features mode (reader v3 / writer v7) it MUST be listed in BOTH lists too — a v7 protocol
        // with no columnMapping entry reads as "column mapping not supported".
        //
        // Absent any other feature we emit the legacy pair (reader v2 / writer v5, no lists). NOTE that
        // this is NOT what Spark writes: measured against delta-spark 4.0.0, Spark emits a hybrid --
        // reader 2 (legacy) with writer 7 and writerFeatures [columnMapping, invariants, appendOnly].
        // Both are spec-legal and Spark reads ours (SparkInteropTests covers it); the difference is
        // cosmetic, because writer v5's extra implied features (checkConstraints, generatedColumns,
        // changeDataFeed) only impose obligations on a table that actually uses them, and EW meets those:
        // the paths that build or receive the rows (WriteAsync, UpdateAsync, UpdateRowsAsync, MergeAsync,
        // OverwriteWhereAsync, the initial data here) enforce constraints and compute generated columns, a
        // DELETE writes no new values and so has nothing to check, and HonorWriterFeatures refuses the rest:
        // the external-file commit and staging seams unless the caller asserts enforcement. The same holds
        // when another feature forces reader 3 / writer 7 below: the legacy (2, 5) implied features
        // are then NAMED, where Spark names only [columnMapping, invariants, appendOnly]. See
        // doc/known-issues.md, "Column-mapping protocol shape differs from Spark's".
        if (mappingMode != ColumnMappingMode.None && !explicitFloor &&
            (minReaderVersion >= 3 || minWriterVersion >= 7))
        {
            minReaderVersion = 3;
            minWriterVersion = 7;
            readerFeatures.Add("columnMapping");
            writerFeatures.Add("columnMapping");
        }

        // Table-features mode is all-or-nothing: at writer 7 / reader 3 there are no implicit
        // capabilities left, so every feature the LEGACY versions implied must be listed or the table
        // is self-inconsistent. Spark rejects it outright --
        //   DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH: ... enabled in metadata but not listed in
        //   protocol: invariants
        // -- which is exactly what happened to every clustered table this library wrote, because
        // clustering forces writer 7 from a writer-2 baseline whose implied appendOnly/invariants were
        // then dropped on the floor. UpgradeProtocolForFeatures already does this for ALTER; creation
        // has to do it too.
        if (minWriterVersion >= 7)
        {
            var legacy = new ProtocolAction
            {
                MinReaderVersion = legacyReaderVersion,
                MinWriterVersion = legacyWriterVersion,
            };
            foreach (string feature in TableFeatureProperties.LegacyWriterFeaturesAtReader(legacy, LegacyWriterFeatures))
            {
                if (!writerFeatures.Contains(feature))
                    writerFeatures.Add(feature);
            }
        }

        if (minReaderVersion >= 3)
        {
            foreach (string feature in LegacyReaderFeatures(legacyReaderVersion))
            {
                if (!readerFeatures.Contains(feature))
                    readerFeatures.Add(feature);
            }
        }

        string schemaString = DeltaSchemaSerializer.Serialize(deltaSchema);

        ProtocolAction protocolAction = new ProtocolAction
        {
            MinReaderVersion = minReaderVersion,
            MinWriterVersion = minWriterVersion,
            ReaderFeatures = readerFeatures.Count > 0 ? readerFeatures : null,
            WriterFeatures = writerFeatures.Count > 0 ? writerFeatures : null,
        };

        if (declaredFeatures.Count > 0 || explicitFloor)
        {
            protocolAction = TableFeatureProperties.Declare(
                protocolAction, declaredFeatures, LegacyWriterFeatures, LegacyReaderFeatures,
                fromScratch: explicitFloor);
        }

        if (previousSnapshot is not null)
            protocolAction = MergeReplacementProtocol(previousSnapshot.Protocol, protocolAction);

        var metadataAction = new MetadataAction
        {
            Id = Guid.NewGuid().ToString(),
            Format = Format.Parquet,
            SchemaString = schemaString,
            PartitionColumns = partitionColumns ?? [],
            Configuration = configurationBuilder,
            Description = description,
            CreatedTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        };

        // IcebergCompat's constraints are cross-cutting (configuration + schema + protocol), so they are
        // checked once against the FINISHED commit-0 actions rather than piecemeal. A violating table must
        // not be created at all: the alternative is a table that looks fine until UniForm tries to convert
        // it, long after data has been written into it.
        Schema.IcebergCompat.Validate(
            icebergCompatVersion, metadataAction, protocolAction,
            previousSnapshot?.Metadata, previousSnapshot?.Protocol);

        var actions = new List<DeltaAction> { protocolAction, metadataAction };

        if (clusteringColumns is { Count: > 0 })
        {
            actions.Add(BuildClusteringDomain(deltaSchema, clusteringColumns, mappingMode));
        }

        if (previousSnapshot is not null)
        {
            var replacementDomains = new HashSet<string>(
                actions.OfType<DomainMetadata>().Select(static action => action.Domain),
                StringComparer.Ordinal);
            // The row-id high-water mark stays while the table supports row tracking, enabled or not, as Spark's
            // REPLACE keeps it: a fresh one would hand out row ids the replaced table already used.
            if (DeltaLake.RowTracking.RowTrackingConfig.IsSupported(protocolAction))
                replacementDomains.Add(DeltaLake.RowTracking.RowTrackingConfig.DomainName);

            foreach (string domain in previousSnapshot.DomainMetadata.Keys)
            {
                if (!replacementDomains.Contains(domain))
                {
                    actions.Add(new DomainMetadata
                    {
                        Domain = domain,
                        Configuration = "{}",
                        Removed = true,
                    });
                }
            }

            // A tombstone is a `domainMetadata` action like any other, and the replacement protocol was
            // built from the NEW table's options, which know nothing about the domains being retired. So a
            // REPLACE that retires a domain has to declare the feature even though the finished table
            // carries no live domain at all.
            //
            // The protocol action is REPLACED rather than a second one appended: one commit carries at most
            // one. Doing it after IcebergCompat.Validate is sound because that reads the protocol for
            // exactly one thing — whether V1 sees deletion vectors — and this adds a writer feature without
            // removing anything, so it can neither introduce that violation nor hide one.
            if (actions.OfType<DomainMetadata>().Any()
                && UpgradeProtocolForWriterFeatures(protocolAction, [DomainMetadataFeature]) is { } upgrade)
            {
                actions[actions.IndexOf(protocolAction)] = upgrade;
            }
        }

        if (initialBatches is null)
        {
            // The creation commit gets a commitInfo like every other commit, so version 0 is dated and named
            // in history. Build the snapshot from the actions already in memory instead of listing and reading
            // back the commit we just wrote.
            // Based on no table: the configuration the commit installs is its own metaData's.
            var createActions = Log.InCommitTimestamp.EnsureCommitInfo(
                actions, configuration: null, version: 0, "CREATE TABLE", commitProperties: commitProperties);
            await log.WriteCommitAsync(0, createActions, cancellationToken).ConfigureAwait(false);

            var builder = new SnapshotBuilder();
            builder.ApplyCommit(0, createActions);
            var created = new DeltaTable(fileSystem, options, builder.Build());
            // The creation commit is a commit, so it gets the same post-commit treatment as any other —
            // which for version 0 means a checksum and (by delta-spark's own rule) no checkpoint. The
            // snapshot built above is already at version 0, so the seam's refresh is a no-op.
            await created.AfterCommitAsync(0, cancellationToken).ConfigureAwait(false);
            return created;
        }

        var provisionalBuilder = previousSnapshot is null
            ? new SnapshotBuilder()
            : SnapshotBuilder.FromSnapshot(previousSnapshot);
        provisionalBuilder.ApplyCommit(latestVersion, actions);
        Snapshot.Snapshot provisionalSnapshot = provisionalBuilder.Build();
        var provisionalTable = new DeltaTable(fileSystem, options, provisionalSnapshot);

        // Same single-attempt cleanup contract as the overwrite family (see WriteCoreAsync): there is no
        // transaction for a host to abort, so an operation that does not reach a committed version takes
        // back the parquet it wrote. Routed through the shared helper rather than hand-rolled, because the
        // ledger's invariant — cleared the instant the commit is durable, so anything left is uncommitted
        // BY CONSTRUCTION — is what makes catching everything safe, and a second copy of that reasoning is
        // a second place for it to drift.
        return await provisionalTable.CollectOnFailureAsync(async written =>
        {
            // Both gates guard a call to ComputeWriteActionsAsync below, which evaluates the
            // constraints against initialBatches.
            if (previousSnapshot is not null)
            {
                provisionalTable.ValidateWritable(
                    previousSnapshot, isAppend: false,
                    handling: WriteTimeExpressionHandling.ValidatedHere);
            }

            provisionalTable.ValidateWritable(
                provisionalSnapshot, isAppend: true,
                handling: WriteTimeExpressionHandling.ValidatedHere);
            var (writeActions, _) = await provisionalTable.ComputeWriteActionsAsync(
                provisionalSnapshot,
                initialBatches,
                DeltaWriteMode.Overwrite,
                overwritePartitions: null,
                dynamicPartitionOverwrite: false,
                repartitionTo: null,
                cancellationToken,
                written: written).ConfigureAwait(false);

            foreach (DeltaAction action in writeActions)
                AddOrReplaceCreateAction(actions, action);

            string operation = previousSnapshot is null
                ? "CREATE TABLE AS SELECT"
                : "CREATE OR REPLACE TABLE AS SELECT";
            long version = latestVersion + 1;
            // Based on the replaced table, if any: a REPLACE that turns in-commit timestamps on mid-life records
            // where they begin, as any other commit that enables them does (#598).
            var commitActions = Log.InCommitTimestamp.EnsureCommitInfo(
                actions, previousSnapshot?.Metadata.Configuration, version, operation,
                commitProperties: commitProperties,
                previousCommitTimestamp: await Log.InCommitTimestamp.ResolvePreviousTimestampAsync(
                    log, previousSnapshot, actions, cancellationToken).ConfigureAwait(false));

            // #698 review: a replace commits at the replaced version + 1 directly, after staging its data, which can
            // outlast the log retention. Refused like the other direct writers when cleanup has removed the commits
            // after that version; its actions are derived from the replaced snapshot, so it cannot move past them.
            if (previousSnapshot is not null)
            {
                await Log.CleanedBaseGuard.EnsureBaseNotOvertakenAsync(
                    log, latestVersion, latestListedAt, previousSnapshot.Metadata.Configuration, cancellationToken)
                    .ConfigureAwait(false);
            }

            await WriteCommitForgettingOnUnknownAsync(log, version, commitActions, written, cancellationToken)
                .ConfigureAwait(false);
            written.Clear();

            var committedBuilder = previousSnapshot is null
                ? new SnapshotBuilder()
                : SnapshotBuilder.FromSnapshot(previousSnapshot);
            committedBuilder.ApplyCommit(version, commitActions);
            var created = new DeltaTable(fileSystem, options, committedBuilder.Build());
            await created.AfterCommitAsync(version, cancellationToken).ConfigureAwait(false);
            return created;
        }, cancellationToken).ConfigureAwait(false);
    }

    private static void AddOrReplaceCreateAction(List<DeltaAction> actions, DeltaAction action)
    {
        int existingIndex = action switch
        {
            MetadataAction => actions.FindIndex(static candidate => candidate is MetadataAction),
            ProtocolAction => actions.FindIndex(static candidate => candidate is ProtocolAction),
            DomainMetadata domain => actions.FindIndex(
                candidate => candidate is DomainMetadata existing &&
                    string.Equals(existing.Domain, domain.Domain, StringComparison.Ordinal)),
            _ => -1,
        };

        if (existingIndex >= 0)
            actions[existingIndex] = action;
        else
            actions.Add(action);
    }

    private static ProtocolAction MergeReplacementProtocol(
        ProtocolAction existing, ProtocolAction replacement)
    {
        int minReaderVersion = Math.Max(existing.MinReaderVersion, replacement.MinReaderVersion);
        int minWriterVersion = Math.Max(existing.MinWriterVersion, replacement.MinWriterVersion);

        List<string>? readerFeatures = MergeFeatures(
            existing.ReaderFeatures, replacement.ReaderFeatures);
        List<string>? writerFeatures = MergeFeatures(
            existing.WriterFeatures, replacement.WriterFeatures);

        // Table-features mode is all-or-nothing, and BOTH inputs can arrive below the threshold carrying
        // capabilities only their legacy version implied. Expanding just one side loses the other's: a
        // replacement that asks for column mapping alone is the legacy (2, 5) pair with no feature lists,
        // so replacing a table already at reader 3 / writer 7 used to produce a v7 protocol with NO
        // columnMapping entry while the metadata still said delta.columnMapping.mode=name. That reads as
        // "column mapping not supported" — Spark rejects it with DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH
        // — and this library read it anyway, because it drives mapping off the metadata rather than the
        // protocol. Each side is expanded from its OWN version; a side already at the threshold has
        // nothing implied left to expand and enumerated its features when it was written.
        if (minReaderVersion >= 3)
        {
            foreach (int legacyReaderVersion in
                new[] { existing.MinReaderVersion, replacement.MinReaderVersion })
            {
                if (legacyReaderVersion >= 3)
                    continue;

                readerFeatures ??= [];
                foreach (string feature in LegacyReaderFeatures(legacyReaderVersion))
                {
                    if (!readerFeatures.Contains(feature))
                        readerFeatures.Add(feature);
                }
            }
        }

        if (minWriterVersion >= 7)
        {
            foreach (var side in new[] { existing, replacement })
            {
                if (side.MinWriterVersion >= 7)
                    continue;

                writerFeatures ??= [];
                foreach (string feature in LegacyWriterFeatures(side))
                {
                    if (!writerFeatures.Contains(feature))
                        writerFeatures.Add(feature);
                }
            }
        }

        return new ProtocolAction
        {
            MinReaderVersion = minReaderVersion,
            MinWriterVersion = minWriterVersion,
            ReaderFeatures = readerFeatures is { Count: > 0 } ? readerFeatures : null,
            WriterFeatures = writerFeatures is { Count: > 0 } ? writerFeatures : null,
        };
    }

    private static List<string>? MergeFeatures(
        IReadOnlyList<string>? existing, IReadOnlyList<string>? replacement)
    {
        if (existing is null && replacement is null)
            return null;

        var merged = new List<string>();
        if (existing is not null)
        {
            foreach (string feature in existing)
            {
                if (!merged.Contains(feature))
                    merged.Add(feature);
            }
        }
        if (replacement is not null)
        {
            foreach (string feature in replacement)
            {
                if (!merged.Contains(feature))
                    merged.Add(feature);
            }
        }
        return merged;
    }

    private static int GetColumnMappingHighWaterMark(Snapshot.Snapshot snapshot)
    {
        int maxId = ColumnMapping.GetMaxColumnId(snapshot.Schema);
        if (snapshot.Metadata.Configuration is not null &&
            snapshot.Metadata.Configuration.TryGetValue(
                ColumnMapping.MaxColumnIdKey, out string? configured) &&
            int.TryParse(configured, out int configuredMax))
        {
            maxId = Math.Max(maxId, configuredMax);
        }
        return maxId;
    }

    // Refuses an id a pre-assigned schema declares twice — two column ids, or a column id and an IcebergCompatV2
    // nested id, which come from the same sequence. Each becomes a Parquet field_id, and id-mode readers and
    // Iceberg resolve columns by it, so a repeat binds two columns to one. Returns whether the schema declares
    // any column id at all.
    private static bool ValidatePreAssignedColumnMappingIds(StructType schema)
    {
        var owners = new Dictionary<int, string>();
        bool anyColumnId = false;
        Walk(schema, "");
        return anyColumnId;

        void Walk(DeltaDataType type, string path)
        {
            switch (type)
            {
                case StructType structure:
                    foreach (var field in structure.Fields)
                    {
                        string fieldPath = path.Length == 0 ? field.Name : path + "." + field.Name;
                        if (ColumnMapping.GetFieldId(field) is int id)
                        {
                            anyColumnId = true;
                            Claim(id, $"column '{fieldPath}'");
                        }
                        foreach (var nested in ColumnMapping.GetNestedIds(field))
                            Claim(nested.Value, $"nested id '{nested.Key}' of '{fieldPath}'");
                        Walk(field.Type, fieldPath);
                    }
                    break;
                case ArrayType array:
                    Walk(array.ElementType, path);
                    break;
                case MapType map:
                    Walk(map.KeyType, path);
                    Walk(map.ValueType, path);
                    break;
            }
        }

        void Claim(int id, string owner)
        {
            if (owners.TryGetValue(id, out var first))
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.InvalidPreAssignedSchema,
                    $"preAssignedSchema gives column-mapping id {id} to both {first} and {owner}; "
                    + "every id must be distinct.");
            }
            owners[id] = owner;
        }
    }

    private static void ValidateReplacementColumnMappingIds(StructType schema, int previousMaxId)
    {
        foreach (StructField field in schema.Fields)
            ValidateReplacementColumnMappingIds(field, previousMaxId);
    }

    private static void ValidateReplacementColumnMappingIds(
        StructField field, int previousMaxId)
    {
        if (ColumnMapping.GetFieldId(field) is int id && id <= previousMaxId)
        {
            throw new DeltaFormatException(
                DeltaTableErrorCodes.InvalidPreAssignedSchema,
                $"preAssignedSchema reuses column-mapping id {id}; replacement ids must be greater "
                + $"than the existing table's maxColumnId ({previousMaxId}).");
        }

        // An IcebergCompatV2 nested id comes from the same sequence, so the same rule holds for it.
        foreach (var nested in ColumnMapping.GetNestedIds(field))
        {
            if (nested.Value <= previousMaxId)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.InvalidPreAssignedSchema,
                    $"preAssignedSchema reuses column-mapping id {nested.Value} (nested id '{nested.Key}'); "
                    + $"replacement ids must be greater than the existing table's maxColumnId ({previousMaxId}).");
            }
        }

        ValidateReplacementColumnMappingIds(field.Type, previousMaxId);
    }

    // Every depth: array<array<struct>> and map<k, array<struct>> carry ids as surely as array<struct> does.
    private static void ValidateReplacementColumnMappingIds(DeltaDataType type, int previousMaxId)
    {
        switch (type)
        {
            case StructType structure:
                foreach (StructField child in structure.Fields)
                    ValidateReplacementColumnMappingIds(child, previousMaxId);
                break;
            case ArrayType array:
                ValidateReplacementColumnMappingIds(array.ElementType, previousMaxId);
                break;
            case MapType map:
                ValidateReplacementColumnMappingIds(map.KeyType, previousMaxId);
                ValidateReplacementColumnMappingIds(map.ValueType, previousMaxId);
                break;
        }
    }

    /// <summary>
    /// Opens an existing Delta table, or creates a new one if it doesn't exist.
    /// </summary>
    /// <remarks>
    /// <paramref name="columnMappingMode"/>, <paramref name="configuration"/> and
    /// <paramref name="preAssignedSchema"/> apply only on the CREATE path — an existing table keeps the mode
    /// and properties it was created with, because changing either is a metadata commit (see
    /// <see cref="SetSchemaAsync"/>), not something an open should do silently.
    /// </remarks>
    /// <param name="preAssignedSchema">See <see cref="CreateAsync"/>. Ignored when the table already exists —
    /// which is the case this overload exists for, so a host retrying a CTAS after a crash reopens the table
    /// its earlier attempt created rather than failing.</param>
    public static async ValueTask<DeltaTable> OpenOrCreateAsync(
        ITableFileSystem fileSystem,
        Apache.Arrow.Schema schema,
        DeltaTableOptions? options = null,
        IReadOnlyList<string>? partitionColumns = null,
        IReadOnlyList<string>? clusteringColumns = null,
        ColumnMappingMode columnMappingMode = ColumnMappingMode.None,
        IReadOnlyDictionary<string, string>? configuration = null,
        CancellationToken cancellationToken = default,
        Schema.StructType? preAssignedSchema = null)
    {
        options ??= DeltaTableOptions.Default;
        var log = new TransactionLog(fileSystem);

        long latestVersion = await log.GetLatestVersionAsync(cancellationToken)
            .ConfigureAwait(false);

        if (latestVersion >= 0)
            return await OpenAsync(fileSystem, options, cancellationToken)
                .ConfigureAwait(false);

        return await CreateAsync(fileSystem, schema, options, partitionColumns,
            columnMappingMode: columnMappingMode,
            clusteringColumns: clusteringColumns,
            configuration: configuration,
            cancellationToken: cancellationToken,
            preAssignedSchema: preAssignedSchema).ConfigureAwait(false);
    }

    /// <summary>
    /// Refreshes the snapshot to the latest version: by replaying the commits since this handle's version, or, when
    /// log cleanup has removed some of them, from the latest checkpoint (#697).
    /// </summary>
    public async ValueTask RefreshAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        _currentSnapshot = await SnapshotBuilder.UpdateOrRebuildAsync(
            CurrentSnapshot, _log, _checkpointReader, cancellationToken).ConfigureAwait(false);
    }

    #region Schema Evolution

    /// <summary>Converts one incoming Arrow field to its Delta field, through a one-field schema so the
    /// conversion is the same type mapping a whole schema gets.</summary>
    private static StructField ToDeltaField(Field arrowField) =>
        SchemaConverter.FromArrowSchema(new Apache.Arrow.Schema([arrowField], null)).Fields[0];

    /// <summary>
    /// Schema evolution — appends a nullable column. Writes a metadata-only commit (a new
    /// <see cref="MetadataAction"/> whose schema = the current schema ++ <paramref name="newColumn"/>); NO data
    /// files are rewritten. Old files lack the column, so the read path backfills it as all-NULL. The column
    /// must be nullable (existing rows have no value for it). On a column-mapping table the new field is
    /// assigned a fresh column id (maxColumnId + 1) and physical name — recursively, so a struct/array/map
    /// column arrives with ids on every descendant — and <c>delta.columnMapping.maxColumnId</c> is bumped.
    /// Returns the new version.
    /// </summary>
    public ValueTask<long> AddColumnAsync(
        Field newColumn, CancellationToken cancellationToken = default) =>
        AddColumnAsync(ToDeltaField(newColumn), cancellationToken);

    /// <summary>
    /// <see cref="AddColumnAsync(Field, CancellationToken)"/> taking the DELTA field directly, for a column
    /// whose Delta type the Arrow conversion cannot express or would reshape. The motivating case is
    /// <c>variant</c>: a host whose Arrow boundary carries variants in some transport form declares a binary
    /// column, which would be added to the table as Delta <c>binary</c> — this overload lets it say
    /// <c>variant</c> and mean it. The Delta-typed counterpart of <see cref="CreateAsync"/>'
    /// <c>preAssignedSchema</c>.
    /// <para>The caller owns the field's correctness. Do NOT pre-assign column-mapping metadata on it: ids and
    /// physical names are assigned here, recursively, continuing past the table's <c>maxColumnId</c>.</para>
    /// </summary>
    public async ValueTask<long> AddColumnAsync(
        StructField newColumn, CancellationToken cancellationToken = default)
    {
        var snapshot = CurrentSnapshot;
        var change = ComputeAddColumn(newColumn);
        return await CommitMetadataOnlyAsync(
            snapshot, change.Metadata, "ADD COLUMNS", cancellationToken,
            change.ProtocolUpgrade).ConfigureAwait(false);
    }

    // ── Buffered-transaction schema seam ───────────────────────────────────────────────────────────────
    //
    // The Compute* family is the COMPUTE-ONLY counterpart of the schema ALTERs: each builds the metaData
    // (+ optional protocol upgrade) actions WITHOUT committing, so a buffered multi-statement transaction can
    // fuse a schema change with its data changes into ONE atomic commit (via CommitDataFilesAsync' extraActions).
    // Chained ALTERs pass the previous change's baseMetadata/baseProtocol so the second composes on the first's
    // PENDING schema — the fused commit then carries only the final metaData (a commit must not carry two).
    // DeltaTransaction.StageSchemaChange does that itself for a change computed on the committed schema, through the
    // change's Recompute (#1237).

    /// <summary>The deferred (compute-only) form of a schema change, for a buffered multi-statement transaction:
    /// <see cref="Actions"/> = the optional protocol upgrade + the new <c>metaData</c> action, to be fused into
    /// ONE commit via <see cref="CommitDataFilesAsync"/>' <c>extraActions</c>; <see cref="Metadata"/> /
    /// <see cref="ProtocolUpgrade"/> are the pending base for a CHAINED next change; <see cref="NewSchema"/> is
    /// the parsed new Delta schema (drives the caller's read overlays and schema-overridden writes);
    /// <see cref="ReadDomains"/> are the <c>domainMetadata</c> domains the change was validated against (a DROP
    /// reads <c>delta.clustering</c>), which <see cref="DeltaTransaction.StageSchemaChange"/> declares read so a
    /// concurrent change to one aborts the commit. A caller fusing <see cref="Actions"/> through
    /// <see cref="CommitDataFilesAsync"/> instead passes them as its <c>readDomains</c>.</summary>
    public readonly record struct DeferredSchemaChange(
        IReadOnlyList<DeltaAction> Actions,
        MetadataAction Metadata,
        ProtocolAction? ProtocolUpgrade,
        StructType NewSchema,
        IReadOnlyList<string>? ReadDomains = null)
    {
        /// <summary>The <c>metaData</c> the change was computed on: the committed one, or the
        /// <c>baseMetadata</c> it was given. Null on a change built by hand.</summary>
        internal MetadataAction? BaseMetadata { get; init; }

        /// <summary>The protocol the change's upgrade was computed from, or null when the change does not depend
        /// on the protocol (a RENAME or DROP).</summary>
        internal ProtocolAction? BaseProtocol { get; init; }

        /// <summary>Computes the same change again on another <c>metaData</c> and protocol, so a transaction can
        /// stage it on top of a schema change staged before it (#1237). Null on a change built by hand.</summary>
        internal Func<MetadataAction, ProtocolAction, DeferredSchemaChange>? Recompute { get; init; }
    }

    /// <summary>
    /// The compute-only counterpart of <see cref="AddColumnAsync(StructField, CancellationToken)"/>: builds the metaData (+ protocol upgrade)
    /// actions for appending a nullable column WITHOUT committing. For CHAINED adds in one transaction pass the
    /// previous change's <paramref name="baseMetadata"/> / <paramref name="baseProtocol"/> so the second column
    /// composes on the first's pending schema/protocol. Pure computation, no IO.
    /// </summary>
    public DeferredSchemaChange ComputeAddColumn(
        Field newColumn, MetadataAction? baseMetadata = null, ProtocolAction? baseProtocol = null) =>
        ComputeAddColumn(ToDeltaField(newColumn), baseMetadata, baseProtocol);

    /// <summary>
    /// <see cref="ComputeAddColumn(Field, MetadataAction, ProtocolAction)"/> taking the DELTA field directly —
    /// see <see cref="AddColumnAsync(StructField, CancellationToken)"/> for when that matters. Stage the
    /// result on a <see cref="DeltaTransaction"/> with <see cref="DeltaTransaction.StageSchemaChange"/>.
    /// </summary>
    public DeferredSchemaChange ComputeAddColumn(
        StructField newColumn, MetadataAction? baseMetadata = null, ProtocolAction? baseProtocol = null)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);

        if (!newColumn.Nullable)
            throw new InvalidOperationException(
                $"ADD COLUMN '{newColumn.Name}' must be nullable — existing rows have no value for a new column.");

        var snapshot = CurrentSnapshot;
        var baseMeta = baseMetadata ?? snapshot.Metadata;
        var baseSchema = baseMetadata is null
            ? snapshot.Schema
            : DeltaSchemaSerializer.Parse(baseMetadata.SchemaString);
        var config = baseMeta.Configuration;
        var mappingMode = ColumnMapping.GetMode(config);

        foreach (var f in baseSchema.Fields)
        {
            if (string.Equals(f.Name, newColumn.Name, StringComparison.Ordinal))
                throw new InvalidOperationException($"Column '{newColumn.Name}' already exists.");
        }

        var newDeltaField = newColumn;

        StructType newSchema;
        var newConfig = config;
        if (mappingMode == ColumnMappingMode.None)
        {
            newSchema = new StructType { Fields = new List<StructField>(baseSchema.Fields) { newDeltaField } };
        }
        else
        {
            // Fresh column id + physical name, recursively, continuing past the base's maxColumnId (the base
            // may itself be a pending change that already bumped it).
            var (mappedField, lastId) = AssignMappedField(baseSchema, config, newDeltaField);
            newSchema = new StructType { Fields = new List<StructField>(baseSchema.Fields) { mappedField } };
            newSchema = WithIcebergNestedIds(newSchema, config, ref lastId);
            var cfg = config is null
                ? new Dictionary<string, string>()
                : config.ToDictionary(kv => kv.Key, kv => kv.Value);
            cfg[ColumnMapping.MaxColumnIdKey] = lastId.ToString();
            newConfig = cfg;
        }

        CommitSchemaValidation.EnsureValid(newSchema);
        var protocolUpgrade = DeclareGeneratedColumns(
            baseProtocol ?? snapshot.Protocol,
            UpgradeProtocolForFeatures(baseProtocol ?? snapshot.Protocol, RequiredSchemaFeatures(newDeltaField.Type)),
            newSchema);

        var metadata = baseMeta with
        {
            SchemaString = DeltaSchemaSerializer.Serialize(newSchema),
            Configuration = newConfig,
        };
        var actions = new List<DeltaAction>();
        if (protocolUpgrade is not null)
            actions.Add(protocolUpgrade);
        actions.Add(metadata);
        return new DeferredSchemaChange(actions, metadata, protocolUpgrade, newSchema)
        {
            BaseMetadata = baseMeta,
            BaseProtocol = baseProtocol ?? snapshot.Protocol,
            Recompute = (m, p) => ComputeAddColumn(newColumn, m, p),
        };
    }

    /// <summary>The compute-only counterpart of <see cref="RenameColumnAsync"/> — for a buffered transaction.
    /// Requires column mapping (checked against the base config). The renamed field keeps its column id +
    /// physical name; a renamed PARTITION column also updates <c>metaData.partitionColumns</c>. No protocol
    /// change.</summary>
    public DeferredSchemaChange ComputeRenameColumn(
        string oldName, string newName, MetadataAction? baseMetadata = null)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);

        var snapshot = CurrentSnapshot;
        var baseMeta = baseMetadata ?? snapshot.Metadata;
        var baseSchema = baseMetadata is null
            ? snapshot.Schema
            : DeltaSchemaSerializer.Parse(baseMetadata.SchemaString);
        if (ColumnMapping.GetMode(baseMeta.Configuration) == ColumnMappingMode.None)
        {
            throw new InvalidOperationException(
                "RENAME COLUMN requires column mapping (enable it at table creation) — a plain table would need "
                + "to rewrite every data file since the logical name is the physical parquet column name.");
        }

        StructField? target = null;
        foreach (var f in baseSchema.Fields)
        {
            if (string.Equals(f.Name, newName, StringComparison.Ordinal))
                throw new InvalidOperationException($"Column '{newName}' already exists.");
            if (string.Equals(f.Name, oldName, StringComparison.Ordinal))
                target = f;
        }
        if (target is null)
            throw new InvalidOperationException($"Column '{oldName}' does not exist.");
        SchemaChangeDependents.EnsureChangeable(
            baseSchema, baseMeta, snapshot.DomainMetadata, [oldName], isDrop: false);

        var newFields = new List<StructField>(baseSchema.Fields.Count);
        foreach (var f in baseSchema.Fields)
        {
            newFields.Add(ReferenceEquals(f, target)
                ? new StructField { Name = newName, Type = f.Type, Nullable = f.Nullable, Metadata = f.Metadata }
                : f);
        }
        var newSchema = new StructType { Fields = newFields };
        CommitSchemaValidation.EnsureValid(newSchema);

        var newPartitionColumns = baseMeta.PartitionColumns;
        if (newPartitionColumns.Contains(oldName))
        {
            newPartitionColumns = newPartitionColumns
                .Select(pc => string.Equals(pc, oldName, StringComparison.Ordinal) ? newName : pc)
                .ToList();
        }

        IReadOnlyDictionary<string, string>? newConfig =
            DataSkippingStatsColumns.AfterRename(baseMeta.Configuration, [oldName], [newName]);
        (newSchema, newConfig) = FillIcebergNestedIds(newSchema, newConfig);
        var metadata = baseMeta with
        {
            SchemaString = DeltaSchemaSerializer.Serialize(newSchema),
            PartitionColumns = newPartitionColumns,
            Configuration = newConfig,
        };
        return new DeferredSchemaChange(new List<DeltaAction> { metadata }, metadata, null, newSchema)
        {
            BaseMetadata = baseMeta,
            Recompute = (m, _) => ComputeRenameColumn(oldName, newName, m),
        };
    }

    /// <summary>The compute-only counterpart of <see cref="DropColumnAsync"/> — for a buffered transaction.
    /// Requires column mapping; partition columns and the last column are rejected. No protocol change.</summary>
    public DeferredSchemaChange ComputeDropColumn(string name, MetadataAction? baseMetadata = null)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);

        var snapshot = CurrentSnapshot;
        var baseMeta = baseMetadata ?? snapshot.Metadata;
        var baseSchema = baseMetadata is null
            ? snapshot.Schema
            : DeltaSchemaSerializer.Parse(baseMetadata.SchemaString);
        if (ColumnMapping.GetMode(baseMeta.Configuration) == ColumnMappingMode.None)
        {
            throw new InvalidOperationException(
                "DROP COLUMN requires column mapping (enable it at table creation) — a plain table would need "
                + "to rewrite every data file since the logical name is the physical parquet column name.");
        }
        foreach (var pc in baseMeta.PartitionColumns)
        {
            if (string.Equals(pc, name, StringComparison.Ordinal))
                throw new InvalidOperationException($"Cannot drop partition column '{name}'.");
        }

        var newFields = new List<StructField>(baseSchema.Fields.Count);
        bool found = false;
        foreach (var f in baseSchema.Fields)
        {
            if (string.Equals(f.Name, name, StringComparison.Ordinal)) { found = true; continue; }
            newFields.Add(f);
        }
        if (!found)
            throw new InvalidOperationException($"Column '{name}' does not exist.");
        if (newFields.Count == 0)
            throw new InvalidOperationException("Cannot drop the table's only column.");
        SchemaChangeDependents.EnsureChangeable(
            baseSchema, baseMeta, snapshot.DomainMetadata, [name], isDrop: true);
        var newSchema = new StructType { Fields = newFields };
        // On the RESULT: dropping one member of an existing case-insensitive duplicate pair repairs the table
        // and passes, while any other drop on such a table would commit the invalid schema again.
        CommitSchemaValidation.EnsureValid(newSchema);

        IReadOnlyDictionary<string, string>? newConfig =
            DataSkippingStatsColumns.AfterDrop(baseMeta.Configuration, [name]);
        (newSchema, newConfig) = FillIcebergNestedIds(newSchema, newConfig);
        var metadata = baseMeta with
        {
            SchemaString = DeltaSchemaSerializer.Serialize(newSchema),
            Configuration = newConfig,
        };
        return new DeferredSchemaChange(
            new List<DeltaAction> { metadata }, metadata, null, newSchema, [ClusteringDomain])
        {
            BaseMetadata = baseMeta,
            Recompute = (m, _) => ComputeDropColumn(name, m),
        };
    }

    /// <summary>The compute-only counterpart of <see cref="AddFieldAsync"/> (nested ADD) — for a buffered
    /// transaction. <paramref name="containerPath"/> names the CONTAINING struct (every segment must resolve to
    /// a struct). For CHAINED changes pass the previous change's <paramref name="baseMetadata"/> /
    /// <paramref name="baseProtocol"/> so this composes on the pending schema/protocol. Under column mapping the
    /// new field gets fresh recursive ids continuing past the base's <c>maxColumnId</c>; it may carry a protocol
    /// upgrade for a schema-driven feature (timestampNtz / variantType). Pure computation, no IO.</summary>
    public DeferredSchemaChange ComputeAddField(
        IReadOnlyList<string> containerPath, Field newField,
        MetadataAction? baseMetadata = null, ProtocolAction? baseProtocol = null) =>
        ComputeAddField(containerPath, ToDeltaField(newField), baseMetadata, baseProtocol);

    /// <summary>
    /// <see cref="ComputeAddField(IReadOnlyList{string}, Field, MetadataAction, ProtocolAction)"/> taking the DELTA
    /// field directly, as <see cref="ComputeAddColumn(StructField, MetadataAction, ProtocolAction)"/> does for a
    /// top-level column. Do not pre-assign column-mapping metadata on it.
    /// </summary>
    public DeferredSchemaChange ComputeAddField(
        IReadOnlyList<string> containerPath, StructField newField,
        MetadataAction? baseMetadata = null, ProtocolAction? baseProtocol = null)
    {
        if (containerPath.Count == 0)
            throw new ArgumentException(
                "containerPath must name the containing struct column.", nameof(containerPath));
        return ComputeAddFieldAt(
            containerPath.Select(SchemaPathStep.Field).ToList(), newField, baseMetadata, baseProtocol);
    }

    /// <summary>
    /// <see cref="ComputeAddField(IReadOnlyList{string}, StructField, MetadataAction, ProtocolAction)"/> for a
    /// containing struct that may sit inside an array element or a map key or value: <paramref name="containerPath"/>
    /// steps through collections as well as struct fields (a <c>mergeSchema</c> write adding
    /// <c>xs.element.b</c>). It must not be empty.
    /// </summary>
    internal DeferredSchemaChange ComputeAddFieldAt(
        IReadOnlyList<SchemaPathStep> containerPath, StructField newField,
        MetadataAction? baseMetadata = null, ProtocolAction? baseProtocol = null)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);
        if (containerPath.Count == 0)
            throw new ArgumentException(
                "containerPath must name the containing struct column.", nameof(containerPath));
        string containerText = PathText(containerPath.Select(step => step.Name).ToList());
        if (!newField.Nullable)
            throw new InvalidOperationException(
                $"ADD COLUMN '{containerText}.{newField.Name}' must be nullable — existing rows have "
                + "no value for a new field.");

        var snapshot = CurrentSnapshot;
        var baseMeta = baseMetadata ?? snapshot.Metadata;
        var baseSchema = baseMetadata is null
            ? snapshot.Schema
            : DeltaSchemaSerializer.Parse(baseMetadata.SchemaString);
        var config = baseMeta.Configuration;
        var mappingMode = ColumnMapping.GetMode(config);

        var newDeltaField = newField;

        var newConfig = config;
        int lastId = 0;
        if (mappingMode != ColumnMappingMode.None)
        {
            // Fresh recursive ids + physical names, continuing past the base's maxColumnId (the base may itself
            // be a pending change that already bumped it) — struct/array/map descendants each get their own id.
            (newDeltaField, lastId) = AssignMappedField(baseSchema, config, newDeltaField);
        }

        var addedField = newDeltaField;
        var newSchema = (StructType)TransformTypeAt(baseSchema, containerPath, 0, container =>
        {
            if (container is not StructType st)
                throw new InvalidOperationException($"'{containerText}' is not a STRUCT column.");
            foreach (var f in st.Fields)
            {
                if (string.Equals(f.Name, addedField.Name, StringComparison.Ordinal))
                    throw new InvalidOperationException(
                        $"Field '{containerText}.{addedField.Name}' already exists.");
            }
            return new StructType { Fields = new List<StructField>(st.Fields) { addedField } };
        });

        if (mappingMode != ColumnMappingMode.None)
        {
            newSchema = WithIcebergNestedIds(newSchema, config, ref lastId);
            var cfg = config is null
                ? new Dictionary<string, string>()
                : config.ToDictionary(kv => kv.Key, kv => kv.Value);
            cfg[ColumnMapping.MaxColumnIdKey] = lastId.ToString();
            newConfig = cfg;
        }

        CommitSchemaValidation.EnsureValid(newSchema);
        var protocolUpgrade = DeclareGeneratedColumns(
            baseProtocol ?? snapshot.Protocol,
            UpgradeProtocolForFeatures(baseProtocol ?? snapshot.Protocol, RequiredSchemaFeatures(newDeltaField.Type)),
            newSchema);

        var metadata = baseMeta with
        {
            SchemaString = DeltaSchemaSerializer.Serialize(newSchema),
            Configuration = newConfig,
        };
        var actions = new List<DeltaAction>();
        if (protocolUpgrade is not null)
            actions.Add(protocolUpgrade);
        actions.Add(metadata);
        return new DeferredSchemaChange(actions, metadata, protocolUpgrade, newSchema)
        {
            BaseMetadata = baseMeta,
            BaseProtocol = baseProtocol ?? snapshot.Protocol,
            Recompute = RecomputeAddFieldAt(containerPath.ToArray(), newField),
        };
    }

    /// <summary>The compute-only counterpart of <see cref="RenameFieldAsync"/> (nested RENAME) — for a buffered
    /// transaction. <paramref name="fieldPath"/> is the FULL path of the field (length ≥ 2). Requires column
    /// mapping (the field keeps its id + physical name). No protocol change.</summary>
    public DeferredSchemaChange ComputeRenameField(
        IReadOnlyList<string> fieldPath, string newName, MetadataAction? baseMetadata = null)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);
        if (fieldPath.Count < 2)
            throw new ArgumentException(
                "fieldPath must name a NESTED field (use ComputeRenameColumn for top-level columns).");

        var snapshot = CurrentSnapshot;
        var baseMeta = baseMetadata ?? snapshot.Metadata;
        var baseSchema = baseMetadata is null
            ? snapshot.Schema
            : DeltaSchemaSerializer.Parse(baseMetadata.SchemaString);
        if (ColumnMapping.GetMode(baseMeta.Configuration) == ColumnMappingMode.None)
        {
            throw new InvalidOperationException(
                "RENAME of a nested field requires column mapping (enable it at table creation) — a plain table "
                + "would need to rewrite every data file since the logical name is the physical parquet name.");
        }

        string oldName = fieldPath[fieldPath.Count - 1];
        var containerPath = fieldPath.Take(fieldPath.Count - 1).ToList();
        var newSchema = TransformStructAt(baseSchema, containerPath, 0, fields =>
        {
            StructField? target = null;
            foreach (var f in fields)
            {
                if (string.Equals(f.Name, newName, StringComparison.Ordinal))
                    throw new InvalidOperationException(
                        $"Field '{PathText(containerPath)}.{newName}' already exists.");
                if (string.Equals(f.Name, oldName, StringComparison.Ordinal))
                    target = f;
            }
            if (target is null)
                throw new InvalidOperationException($"Field '{PathText(fieldPath)}' does not exist.");
            var result = new List<StructField>(fields.Count);
            foreach (var f in fields)
            {
                result.Add(ReferenceEquals(f, target)
                    ? new StructField { Name = newName, Type = f.Type, Nullable = f.Nullable, Metadata = f.Metadata }
                    : f);
            }
            return result;
        });
        SchemaChangeDependents.EnsureChangeable(
            baseSchema, baseMeta, snapshot.DomainMetadata, fieldPath, isDrop: false);
        CommitSchemaValidation.EnsureValid(newSchema);

        IReadOnlyDictionary<string, string>? newConfig = DataSkippingStatsColumns.AfterRename(
            baseMeta.Configuration, fieldPath, [.. containerPath, newName]);
        (newSchema, newConfig) = FillIcebergNestedIds(newSchema, newConfig);
        var metadata = baseMeta with
        {
            SchemaString = DeltaSchemaSerializer.Serialize(newSchema),
            Configuration = newConfig,
        };
        return new DeferredSchemaChange(new List<DeltaAction> { metadata }, metadata, null, newSchema)
        {
            BaseMetadata = baseMeta,
            Recompute = RecomputeRenameField(fieldPath.ToArray(), newName),
        };
    }

    /// <summary>The compute-only counterpart of <see cref="DropFieldAsync"/> (nested DROP) — for a buffered
    /// transaction. <paramref name="fieldPath"/> is the FULL path (length ≥ 2). Requires column mapping; the
    /// containing struct must not become empty; the retired id is never reused. No protocol change.</summary>
    public DeferredSchemaChange ComputeDropField(
        IReadOnlyList<string> fieldPath, MetadataAction? baseMetadata = null)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);
        if (fieldPath.Count < 2)
            throw new ArgumentException(
                "fieldPath must name a NESTED field (use ComputeDropColumn for top-level columns).");

        var snapshot = CurrentSnapshot;
        var baseMeta = baseMetadata ?? snapshot.Metadata;
        var baseSchema = baseMetadata is null
            ? snapshot.Schema
            : DeltaSchemaSerializer.Parse(baseMetadata.SchemaString);
        if (ColumnMapping.GetMode(baseMeta.Configuration) == ColumnMappingMode.None)
        {
            throw new InvalidOperationException(
                "DROP of a nested field requires column mapping (enable it at table creation) — a plain table "
                + "would need to rewrite every data file since the logical name is the physical parquet name.");
        }

        string name = fieldPath[fieldPath.Count - 1];
        var containerPath = fieldPath.Take(fieldPath.Count - 1).ToList();
        var newSchema = TransformStructAt(baseSchema, containerPath, 0, fields =>
        {
            var result = new List<StructField>(fields.Count);
            bool found = false;
            foreach (var f in fields)
            {
                if (string.Equals(f.Name, name, StringComparison.Ordinal)) { found = true; continue; }
                result.Add(f);
            }
            if (!found)
                throw new InvalidOperationException($"Field '{PathText(fieldPath)}' does not exist.");
            if (result.Count == 0)
                throw new InvalidOperationException(
                    $"Cannot drop the only field of struct '{PathText(containerPath)}'.");
            return result;
        });
        SchemaChangeDependents.EnsureChangeable(
            baseSchema, baseMeta, snapshot.DomainMetadata, fieldPath, isDrop: true);
        CommitSchemaValidation.EnsureValid(newSchema); // see ComputeDropColumn

        IReadOnlyDictionary<string, string>? newConfig =
            DataSkippingStatsColumns.AfterDrop(baseMeta.Configuration, fieldPath);
        (newSchema, newConfig) = FillIcebergNestedIds(newSchema, newConfig);
        var metadata = baseMeta with
        {
            SchemaString = DeltaSchemaSerializer.Serialize(newSchema),
            Configuration = newConfig,
        };
        return new DeferredSchemaChange(
            new List<DeltaAction> { metadata }, metadata, null, newSchema, [ClusteringDomain])
        {
            BaseMetadata = baseMeta,
            Recompute = RecomputeDropField(fieldPath.ToArray()),
        };
    }

    // The Recompute callbacks of the nested changes hold a COPY of the caller's path, so a caller reusing its list for
    // the next change does not retarget this one (#1246 review).
    private Func<MetadataAction, ProtocolAction, DeferredSchemaChange> RecomputeAddFieldAt(
        SchemaPathStep[] containerPath, StructField newField) =>
        (m, p) => ComputeAddFieldAt(containerPath, newField, m, p);

    private Func<MetadataAction, ProtocolAction, DeferredSchemaChange> RecomputeRenameField(
        string[] fieldPath, string newName) =>
        (m, _) => ComputeRenameField(fieldPath, newName, m);

    private Func<MetadataAction, ProtocolAction, DeferredSchemaChange> RecomputeDropField(string[] fieldPath) =>
        (m, _) => ComputeDropField(fieldPath, m);

    /// <summary>Reconciles a logically-named batch to <paramref name="expectedFields"/> — the public form of the
    /// read path's recursive schema-evolution reconcile: expected columns/struct members the batch lacks
    /// backfill as typed NULLs, extra ones drop, struct children recurse. A buffered transaction uses it to
    /// overlay its PENDING (uncommitted-ALTER) schema onto committed reads ("read your own schema").</summary>
    public static RecordBatch ReconcileBatchToFields(RecordBatch batch, IReadOnlyList<Field> expectedFields)
        => SchemaEvolution.BackfillMissingColumns(batch, expectedFields);

    /// <summary>
    /// Replaces the table's schema wholesale with <paramref name="newSchema"/> as a metadata-only commit (a new
    /// <c>metaData</c> action; no data files are rewritten). Unlike <see cref="AddColumnAsync(StructField, CancellationToken)"/> this can add,
    /// drop, or retype columns — the "schema overwrite" primitive a CREATE OR REPLACE uses (adopt exactly the
    /// incoming schema). Callers align the data (typically a paired <c>Overwrite</c> write that removes the
    /// old-schema files). On a column-mapping table fresh field ids are assigned (continuing past the current
    /// maxColumnId so ids are never reused across history), and a clustering spec is re-keyed to the new physical
    /// names. Throws if the new schema lacks a partition column, a clustering column, or a column a CHECK
    /// constraint or a generation expression reads. Returns the new version; a no-op (returns the current
    /// version) if the schema is already logically identical.
    /// </summary>
    public async ValueTask<long> SetSchemaAsync(
        Apache.Arrow.Schema newSchema, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);

        var snapshot = CurrentSnapshot;
        var config = snapshot.Metadata.Configuration;
        var mappingMode = ColumnMapping.GetMode(config);

        var newDeltaSchema = SchemaConverter.FromArrowSchema(newSchema);
        CommitSchemaValidation.EnsureValid(newDeltaSchema);
        var newConfig = config;
        if (mappingMode != ColumnMappingMode.None)
        {
            // A column-mapping table's SchemaString always differs (ids/physical names the incoming Arrow schema
            // lacks), so compare the LOGICAL shape (names + types, ids stripped recursively) to no-op when nothing
            // actually changed — e.g. a fresh CTAS that just created the table with the right schema+mapping.
            if (string.Equals(LogicalSchemaString(snapshot.Schema),
                              LogicalSchemaString(newDeltaSchema), StringComparison.Ordinal))
            {
                return snapshot.Version;
            }
            // Full-replace adopts an arbitrary new schema, so assign FRESH field ids + physical names (continuing
            // from the current maxColumnId so ids are never reused) and bump maxColumnId. Sound for a REPLACE
            // because the old data files are removed by the paired Overwrite.
            int startId = ColumnMapping.GetMaxColumnId(snapshot.Schema);
            if (config is not null && config.TryGetValue(ColumnMapping.MaxColumnIdKey, out var maxStr)
                && int.TryParse(maxStr, out var cfgMax))
            {
                startId = Math.Max(startId, cfgMax);
            }
            var (mapped, newMax) = ColumnMapping.AssignColumnMapping(newDeltaSchema, startId);
            newDeltaSchema = WithIcebergNestedIds(mapped, config, ref newMax);
            var cfg = config is null
                ? new Dictionary<string, string>()
                : config.ToDictionary(kv => kv.Key, kv => kv.Value);
            cfg[ColumnMapping.MaxColumnIdKey] = newMax.ToString();
            newConfig = cfg;
        }

        string newSchemaString = DeltaSchemaSerializer.Serialize(newDeltaSchema);
        if (string.Equals(newSchemaString, snapshot.Metadata.SchemaString, StringComparison.Ordinal))
        {
            return snapshot.Version; // identical schema — nothing to commit
        }

        // What the old schema's columns carried that the metadata keeps: partitionColumns must name schema
        // columns (PROTOCOL.md), CHECK constraints and generation expressions read theirs by name, and the
        // clustering spec names physical columns this replacement may have just renamed.
        foreach (var partitionColumn in snapshot.Metadata.PartitionColumns)
        {
            if (!newDeltaSchema.Fields.Any(f => string.Equals(f.Name, partitionColumn, StringComparison.Ordinal)))
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.ColumnNotFound,
                    $"The new schema has no partition column '{partitionColumn}'.");
            }
        }
        SchemaChangeDependents.EnsureReplacementResolves(snapshot.Metadata, newDeltaSchema);
        var clustering = RekeyClusteringDomain(snapshot, newDeltaSchema, mappingMode);

        var protocolUpgrade = DeclareGeneratedColumns(
            snapshot.Protocol,
            UpgradeProtocolForFeatures(snapshot.Protocol, RequiredSchemaFeatures(newDeltaSchema)),
            newDeltaSchema);

        return await CommitMetadataOnlyAsync(
            snapshot,
            snapshot.Metadata with
            {
                SchemaString = newSchemaString,
                // Entries naming a column the replacement removed, or retyped to one with no statistics, would
                // fail Spark's validation of the property on its next ALTER, as a DROP's would.
                Configuration = DataSkippingStatsColumns.AfterReplace(
                    newConfig, newDeltaSchema, snapshot.Metadata.PartitionColumns),
            },
            "CHANGE COLUMNS",
            cancellationToken,
            protocolUpgrade,
            clustering,
            readDomains: [ClusteringDomain]).ConfigureAwait(false);
    }

    // The schema's LOGICAL signature — field names + types + nullability, with column-mapping metadata (ids /
    // physical names) stripped RECURSIVELY — so two schemas that differ only in assigned ids compare equal. Used
    // to no-op SetSchema on a column-mapping table when the logical shape is unchanged.
    private static string LogicalSchemaString(StructType schema)
        => DeltaSchemaSerializer.Serialize(StripMetadata(schema));

    private static StructType StripMetadata(StructType schema)
    {
        var stripped = new List<StructField>(schema.Fields.Count);
        foreach (var f in schema.Fields)
            stripped.Add(new StructField
            {
                Name = f.Name, Type = StripMetadata(f.Type), Nullable = f.Nullable, Metadata = null,
            });
        return new StructType { Fields = stripped };
    }

    private static DeltaDataType StripMetadata(DeltaDataType type) => type switch
    {
        StructType st => StripMetadata(st),
        ArrayType at => new ArrayType { ElementType = StripMetadata(at.ElementType), ContainsNull = at.ContainsNull },
        MapType mt => new MapType
        {
            KeyType = StripMetadata(mt.KeyType), ValueType = StripMetadata(mt.ValueType),
            ValueContainsNull = mt.ValueContainsNull,
        },
        _ => type,
    };

    /// <summary>
    /// Renames a column as a metadata-only commit (a new <c>metaData</c> action changing only the field's
    /// logical name; NO data files are rewritten). ONLY supported on a <b>column-mapping</b> table: the field
    /// keeps its <c>delta.columnMapping.id</c> + <c>physicalName</c>, so existing data files (stored under the
    /// physical name, or matched by field id in id mode) are read unchanged under the new logical name. A
    /// non-mapping table would have to rewrite every file (the logical name IS the physical parquet name), so
    /// it is rejected. Throws if <paramref name="oldName"/> is absent or <paramref name="newName"/> exists, and
    /// (as Spark does) when a CHECK constraint or a generation expression reads the column — both bind by name.
    /// Returns the new version.
    /// </summary>
    public async ValueTask<long> RenameColumnAsync(
        string oldName, string newName, CancellationToken cancellationToken = default)
    {
        var snapshot = CurrentSnapshot;
        var change = ComputeRenameColumn(oldName, newName);
        return await CommitMetadataOnlyAsync(
            snapshot, change.Metadata, "RENAME COLUMN", cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Drops a column as a metadata-only commit (a new <c>metaData</c> action removing the field; NO data files
    /// are rewritten — old files still carry the physical column, which the read path reconciles away against
    /// the current schema). ONLY supported on a <b>column-mapping</b> table: without mapping, dropping a column
    /// would require rewriting every data file, and the name could not be safely reused. The dropped field's
    /// column id is retired (maxColumnId is NOT decremented), so a later ADD COLUMN never reuses it. Throws if
    /// the column is absent, is a partition column, is the table's only column, is a clustering column, or is
    /// read by a CHECK constraint or a generation expression. Returns the new version.
    /// </summary>
    public async ValueTask<long> DropColumnAsync(
        string name, CancellationToken cancellationToken = default)
    {
        var snapshot = CurrentSnapshot;
        var change = ComputeDropColumn(name);
        return await CommitMetadataOnlyAsync(
            snapshot, change.Metadata, "DROP COLUMNS", cancellationToken,
            readDomains: change.ReadDomains).ConfigureAwait(false);
    }

    /// <summary>
    /// Adds a nullable field INSIDE a nested struct column as a metadata-only commit — the nested analog of
    /// <see cref="AddColumnAsync(StructField, CancellationToken)"/>. <paramref name="containerPath"/> names the CONTAINING struct (top-level
    /// column first, e.g. <c>["s", "inner"]</c> adds a member to <c>s.inner</c>); every segment must resolve to
    /// a STRUCT. Old files lack the member — the read path reconciles it to a typed NULL child. On a
    /// column-mapping table the new field is assigned a fresh column id + physical name RECURSIVELY (a
    /// struct/array/map-typed member arrives with ids on every descendant) and <c>maxColumnId</c> is bumped. A
    /// type needing a schema-driven feature (timestampNtz / variantType) upgrades the protocol in the same
    /// commit. Returns the new version.
    /// </summary>
    public async ValueTask<long> AddFieldAsync(
        IReadOnlyList<string> containerPath, Field newField, CancellationToken cancellationToken = default)
    {
        var snapshot = CurrentSnapshot;
        var change = ComputeAddField(containerPath, newField);
        return await CommitMetadataOnlyAsync(
            snapshot, change.Metadata, "ADD COLUMNS", cancellationToken,
            change.ProtocolUpgrade).ConfigureAwait(false);
    }

    /// <summary>
    /// Renames a field INSIDE a nested struct column as a metadata-only commit — the nested analog of
    /// <see cref="RenameColumnAsync"/>. <paramref name="fieldPath"/> is the FULL path of the field (length ≥ 2;
    /// use <see cref="RenameColumnAsync"/> for a top-level column). Requires column mapping — the field keeps
    /// its column id + physical name, so old files keep resolving under the new logical name. Returns the new
    /// version.
    /// </summary>
    public async ValueTask<long> RenameFieldAsync(
        IReadOnlyList<string> fieldPath, string newName, CancellationToken cancellationToken = default)
    {
        var snapshot = CurrentSnapshot;
        var change = ComputeRenameField(fieldPath, newName);
        return await CommitMetadataOnlyAsync(
            snapshot, change.Metadata, "RENAME COLUMN", cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Drops a field INSIDE a nested struct column as a metadata-only commit — the nested analog of
    /// <see cref="DropColumnAsync"/>. <paramref name="fieldPath"/> is the FULL path (length ≥ 2; use
    /// <see cref="DropColumnAsync"/> for a top-level column). Requires column mapping; the containing struct
    /// must not become empty; the retired column id is never reused (maxColumnId is not decremented). Old files
    /// still carry the physical column — readers reconcile it away. Returns the new version.
    /// </summary>
    public async ValueTask<long> DropFieldAsync(
        IReadOnlyList<string> fieldPath, CancellationToken cancellationToken = default)
    {
        var snapshot = CurrentSnapshot;
        var change = ComputeDropField(fieldPath);
        return await CommitMetadataOnlyAsync(
            snapshot, change.Metadata, "DROP COLUMNS", cancellationToken,
            readDomains: change.ReadDomains).ConfigureAwait(false);
    }

    /// <summary>
    /// Commits a metaData action (the shape every metadata-only schema change takes), optionally preceded
    /// by a protocol upgrade in the SAME commit, through the optimistic-concurrency loop.
    ///
    /// <para><b>Rebase-safe, and the metadata rule is what makes it so.</b> The new metadata is derived
    /// from the BASE snapshot's — <c>snapshot.Metadata with { SchemaString = … }</c>, seven callers over —
    /// so re-committing it at a later version is only sound while the metadata it was derived from is
    /// still the table's. That is exactly the condition <see cref="ConflictChecker"/>'s first rule
    /// enforces: a concurrent <c>metaData</c> (or <c>protocol</c>) aborts unconditionally, whatever the
    /// read set. So a rebase happens only past commits that left the metadata alone, and past those the
    /// derived metadata is unchanged by construction.</para>
    ///
    /// <para><b>Why <see cref="ReadSet.Blind"/> is the right read set and not a shrug.</b> A schema change
    /// reads the SCHEMA, which is not a thing <see cref="ReadSet"/> can name — its data facets are files
    /// and predicates — and the rule that protects that read needs no declaration to fire. The exception
    /// is a change validated against a <c>domainMetadata</c> domain (a DROP checks <c>delta.clustering</c>):
    /// a domain-only commit changes no metadata, so <paramref name="readDomains"/> declares it. Naming files or
    /// claiming <see cref="ReadSet.WholeTable"/> would not add protection; it would invent a dependency on
    /// DATA that an ALTER TABLE does not have, and make it conflict with every concurrent append and
    /// delete. Delta's own ALTER TABLE registers no read files and no read predicates either.
    /// <see cref="LogCommitRequest.IsBlindAppend"/> is nonetheless declared <c>false</c>: this transaction
    /// did read, and the two are separate claims (see that property's own remarks).</para>
    /// </summary>
    private ValueTask<long> CommitMetadataOnlyAsync(
        Snapshot.Snapshot snapshot,
        MetadataAction newMetadata,
        string operation,
        CancellationToken cancellationToken,
        ProtocolAction? protocolUpgrade = null,
        DomainMetadata? domain = null,
        IReadOnlyList<string>? readDomains = null)
    {
        var actionList = new List<DeltaAction>();
        if (protocolUpgrade is not null)
            actionList.Add(protocolUpgrade);
        actionList.Add(newMetadata);
        if (domain is not null)
            actionList.Add(domain);

        var reads = readDomains is null
            ? ReadSet.Blind
            : new ReadSet { Domains = new HashSet<string>(readDomains, StringComparer.Ordinal) };
        return CommitOccAsync(
            snapshot, actionList, reads, IsolationLevel.WriteSerializable, operation,
            rebaseSafe: true, cancellationToken, isBlindAppend: false);
    }

    /// <summary>
    /// The ALTER CLUSTER BY analog: declares, re-keys, or (null/empty) removes the table's clustering
    /// declaration — the <c>delta.clustering</c> domain — as ONE metadata commit. Callers supply LOGICAL
    /// column names (resolved to physical through the mapped schema). Declaring clustering on a PARTITIONED
    /// table throws (mutually exclusive). Upgrades the protocol with the WRITER-ONLY
    /// <c>clustering</c>/<c>domainMetadata</c> features when missing — the reader side is left untouched,
    /// since neither is a reader feature. <paramref name="extraActions"/> (e.g. a caller's table-property
    /// update) join the same commit. Returns the committed version, or the current one when there was
    /// nothing to change and no extra actions.
    ///
    /// <para><b>Concurrency.</b> Committed through the optimistic-concurrency loop, so a concurrent commit
    /// that contests nothing is rebased past rather than thrown at the caller, and one that re-keys this
    /// table's clustering aborts with <see cref="DeltaErrorCodes.DomainMetadataConflict"/>. That makes
    /// <paramref name="extraActions"/> a rebase-safety contract as well as a payload: they must mean the
    /// same thing at whatever version the commit lands on. A metadata or protocol action does (a
    /// concurrent change to either aborts unconditionally); an <c>add</c> or <c>remove</c> coupled to an
    /// exact version does not, and does not belong in this call.</para>
    /// </summary>
    public async ValueTask<long> SetClusteringColumnsAsync(
        IReadOnlyList<string>? logicalColumns,
        IReadOnlyList<DeltaAction>? extraActions = null,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);

        var snapshot = CurrentSnapshot;
        var actions = new List<DeltaAction>();

        if (logicalColumns is { Count: > 0 })
        {
            if (snapshot.Metadata.PartitionColumns.Count > 0)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.ClusteringWithPartitioning,
                    "Liquid clustering and partitioning are mutually exclusive — a partitioned table "
                    + "cannot declare clustering columns.");
            }

            var upgrade = UpgradeProtocolForWriterFeatures(
                snapshot.Protocol, ["clustering", DomainMetadataFeature]);
            if (upgrade is not null)
                actions.Add(upgrade);

            actions.Add(BuildClusteringDomain(
                snapshot.Schema, logicalColumns, ColumnMapping.GetMode(snapshot.Metadata.Configuration)));
        }
        else if (snapshot.DomainMetadata.ContainsKey(ClusteringDomain))
        {
            actions.Add(new DomainMetadata
            {
                Domain = ClusteringDomain,
                Configuration = "{}",
                Removed = true,
            });
        }

        if (extraActions is { Count: > 0 })
        {
            EnsureUniversalFormatMaintained(extraActions, _options);
            EnsureNoInvalidIsolationLevelIntroduced(snapshot, extraActions);
            EnsureNoFeaturePropertiesIntroduced(snapshot, extraActions);
            // One commit carries at most one protocol action. A caller's protocol replaces the table's, so the
            // clustering upgrade is applied to it rather than committed beside it (#598).
            if (extraActions.OfType<ProtocolAction>().LastOrDefault() is { } callerProtocol)
            {
                actions.RemoveAll(static action => action is ProtocolAction);
                if (logicalColumns is { Count: > 0 })
                {
                    callerProtocol = UpgradeProtocolForWriterFeatures(
                        callerProtocol, ["clustering", DomainMetadataFeature]) ?? callerProtocol;
                }
                foreach (var action in extraActions)
                {
                    if (action is ProtocolAction)
                        continue;
                    actions.Add(action);
                }
                actions.Add(callerProtocol);
            }
            else
            {
                actions.AddRange(extraActions);
            }
        }
        if (actions.Count == 0)
            return snapshot.Version; // nothing to change

        // Through the OCC loop, and the domainMetadata rule is what makes the rebase sound: the decision
        // this reads — whether `delta.clustering` is currently declared, which chooses between writing the
        // spec and writing a tombstone — is invalidated by exactly one kind of concurrent commit, and that
        // is the kind the rule refuses to rebase past. Past any other, the decision still holds.
        return await CommitOccAsync(
            snapshot, actions, ReadSet.Blind, IsolationLevel.WriteSerializable,
            logicalColumns is { Count: > 0 } ? "SET SORTED BY" : "RESET SORTED BY",
            rebaseSafe: true, cancellationToken, isBlindAppend: false).ConfigureAwait(false);
    }

    /// <summary>The Delta system domain carrying a table's liquid-clustering column spec.</summary>
    private const string ClusteringDomain = SchemaChangeDependents.ClusteringDomain;

    // The clustering-columns spec, byte-shaped like Spark's own (each column a PATH array — these are
    // top-level names — plus the redundant domainName field Spark includes):
    //   {"clusteringColumns":[["a"],["b"]],"domainName":"delta.clustering"}
    // CRITICAL: the domain stores PHYSICAL names. OSS Delta's ClusteringColumnInfo resolves them against
    // the schema's physical names and None.get-crashes on a logical name under column mapping (observed
    // live on Fabric Spark 4.1, breaking DESCRIBE DETAIL and OPTIMIZE). Callers supply LOGICAL names,
    // resolved here through the already-mapping-assigned schema; without mapping physical == logical.
    private static DomainMetadata BuildClusteringDomain(
        Schema.StructType deltaSchema, IReadOnlyList<string> clusteringColumns, ColumnMappingMode mode)
    {
        var paths = new List<IReadOnlyList<string>>(clusteringColumns.Count);
        foreach (var column in clusteringColumns)
        {
            var field = deltaSchema.Fields.FirstOrDefault(
                f => string.Equals(f.Name, column, StringComparison.OrdinalIgnoreCase));
            if (field is null)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.ColumnNotFound,
                    $"Clustering column '{column}' is not a column of the table.");
            }
            paths.Add([ColumnMapping.GetPhysicalName(field, mode)]);
        }
        return SchemaChangeDependents.ClusteringDomainFor(paths);
    }

    /// <summary>
    /// The clustering domain <see cref="SetSchemaAsync"/> must carry for <paramref name="newSchema"/>,
    /// or null when it needs none. The spec stores PHYSICAL names, and a replacement on a mapped
    /// table assigns fresh ones, so a surviving clustering column is re-keyed through its logical
    /// name; one the new schema lacks refuses the replacement, as Spark's REPLACE does.
    /// </summary>
    private static DomainMetadata? RekeyClusteringDomain(
        Snapshot.Snapshot snapshot, StructType newSchema, ColumnMappingMode mode)
    {
        var paths = SchemaChangeDependents.ClusteringPaths(snapshot.DomainMetadata);
        if (paths is null)
            return null;

        var rekeyed = new List<IReadOnlyList<string>>(paths.Count);
        foreach (var physical in paths)
        {
            var logical = SchemaChangeDependents.TranslatePath(
                snapshot.Schema, physical, f => ColumnMapping.GetPhysicalName(f, mode), f => f.Name);
            var replacement = logical is null
                ? null
                : SchemaChangeDependents.TranslatePath(
                    newSchema, logical, f => f.Name, f => ColumnMapping.GetPhysicalName(f, mode));
            if (replacement is null)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.ColumnNotFound,
                    $"The new schema has no clustering column '{string.Join(".", logical ?? physical)}'. "
                    + "Change the clustering columns first.");
            }
            rekeyed.Add(replacement);
        }

        var domain = SchemaChangeDependents.ClusteringDomainFor(rekeyed);
        return string.Equals(
            domain.Configuration, snapshot.DomainMetadata[ClusteringDomain].Configuration, StringComparison.Ordinal)
            ? null
            : domain;
    }

    /// <summary>
    /// The writer feature a <c>domainMetadata</c> action requires. Writing one without it produces a table
    /// the spec calls malformed, and the reference implementation agrees:
    /// <c>DomainMetadataUtilsBase.validateDomainMetadataSupportedAndNoDuplicate</c> refuses any commit
    /// whose actions carry a domain the protocol being committed does not support — which is precisely the
    /// commit this library used to make.
    ///
    /// <para><b>No engine can currently be made to reject the RESULT, though</b> — measured, because #224
    /// claimed otherwise. Nine delta-spark 4.0.0 operations were run against a table carrying an
    /// undeclared domain (CLUSTER BY, enabling row tracking, enabling deletion vectors, INSERT, RESTORE,
    /// three REPLACE spellings, SHALLOW CLONE) and every one succeeded, most by upgrading the protocol
    /// themselves; delta-rs 1.6.2 reads and appends to one too. The validation above does not fire on any
    /// of them because they all write a protocol of their own in the same commit, and Spark exposes no API
    /// for an arbitrary user domain — so the commit it would reject is one only a lax writer makes.
    /// Declaring the feature is therefore spec compliance and consistency with the three sibling paths
    /// that already declare it, not a fix for a reproducible engine failure.</para>
    /// </summary>
    private const string DomainMetadataFeature = "domainMetadata";

    /// <summary>
    /// Prepends the protocol upgrade that lets <paramref name="actions"/> carry a <c>domainMetadata</c>
    /// action, when <paramref name="current"/> does not already allow it. A no-op on a table that declares
    /// the feature, which is every table this library writes a domain to after the first time.
    /// </summary>
    /// <remarks>
    /// <para><b>The declaration rides the same commit as the action it authorises.</b> Upgrading in a
    /// separate commit would leave a window in which the log holds an undeclared domain — the malformed
    /// state this exists to prevent, briefly rather than permanently, and a concurrent reader cannot tell
    /// those apart.</para>
    /// <para><b>It forces <c>minWriterVersion</c> to 7</b>, which on a legacy <c>(1, 2)</c> table is a
    /// real, one-way protocol upgrade that narrows which engines may write it. There is no alternative:
    /// table features require writer 7, so a legacy table CANNOT declare this and carry a domain both. The
    /// clustering path has always made the same upgrade for the same reason.</para>
    /// </remarks>
    private static void AddDomainMetadataDeclaration(
        List<DeltaAction> actions, ProtocolAction current)
    {
        if (UpgradeProtocolForWriterFeatures(current, [DomainMetadataFeature]) is { } upgrade)
            actions.Add(upgrade);
    }

    /// <summary>
    /// Refuses a commit whose own protocol action does not permit the <c>domainMetadata</c> actions it
    /// carries — the one shape <see cref="AddDomainMetadataDeclaration"/> deliberately will not fix,
    /// because the protocol is the host's own statement and rewriting it would be worse than refusing.
    /// </summary>
    /// <exception cref="DeltaFormatException">The staged protocol does not declare the feature.</exception>
    private static void RequireDomainMetadataDeclared(
        ProtocolAction staged, IReadOnlyList<DeltaAction> actions)
    {
        if (staged.MinWriterVersion >= 7
            && staged.WriterFeatures?.Contains(DomainMetadataFeature) == true)
        {
            return;
        }

        // Named exactly as delta-spark names them, so the two implementations report one condition one
        // way — see DeltaErrorCodes.DomainMetadataNotSupported.
        string domains = string.Join(", ", actions
            .OfType<DomainMetadata>()
            .Select(static action => action.Domain)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(static domain => domain, StringComparer.Ordinal));

        throw new DeltaFormatException(
            DeltaErrorCodes.DomainMetadataNotSupported,
            $"Detected DomainMetadata action(s) for domains [{domains}], but the protocol action staged "
            + "in the same transaction does not declare the 'domainMetadata' writer feature. Add it to "
            + "that protocol's writerFeatures (which requires minWriterVersion 7), or stage no protocol "
            + "action and the transaction will declare it.");
    }

    /// <summary>
    /// Protocol upgrade for WRITER-ONLY features (clustering / domainMetadata): bumps minWriterVersion to 7
    /// with the legacy writer features enumerated, and appends the missing ones. The READER side is left
    /// exactly as it was — adding a writer-only feature to readerFeatures would wrongly lock readers out
    /// (a legacy reader-1 table stays reader-1 while becoming writer-7).
    /// </summary>
    private static ProtocolAction? UpgradeProtocolForWriterFeatures(
        ProtocolAction current, IReadOnlyList<string> features)
    {
        var missing = features.Where(f => current.WriterFeatures?.Contains(f) != true).ToList();
        if (missing.Count == 0)
            return null;

        var writerFeatures = new List<string>(
            current.WriterFeatures ?? LegacyWriterFeatures(current));
        foreach (var feature in missing)
        {
            if (!writerFeatures.Contains(feature))
                writerFeatures.Add(feature);
        }

        return new ProtocolAction
        {
            MinReaderVersion = current.MinReaderVersion,
            MinWriterVersion = 7,
            ReaderFeatures = current.ReaderFeatures,
            WriterFeatures = writerFeatures,
        };
    }

    /// <summary>True when the type contains a <c>timestamp_ntz</c> column at any nesting depth.</summary>
    private static bool SchemaUsesTimestampNtz(DeltaDataType type) => type switch
    {
        PrimitiveType p => string.Equals(p.TypeName, "timestamp_ntz", StringComparison.Ordinal),
        StructType st => st.Fields.Any(f => SchemaUsesTimestampNtz(f.Type)),
        ArrayType at => SchemaUsesTimestampNtz(at.ElementType),
        MapType mt => SchemaUsesTimestampNtz(mt.KeyType) || SchemaUsesTimestampNtz(mt.ValueType),
        _ => false,
    };

    /// <summary>
    /// True when <paramref name="type"/> contains a <c>variant</c> column at any nesting depth.
    /// </summary>
    private static bool SchemaUsesVariant(DeltaDataType type) => type switch
    {
        PrimitiveType p => string.Equals(p.TypeName, "variant", StringComparison.Ordinal),
        StructType st => st.Fields.Any(f => SchemaUsesVariant(f.Type)),
        ArrayType at => SchemaUsesVariant(at.ElementType),
        MapType mt => SchemaUsesVariant(mt.KeyType) || SchemaUsesVariant(mt.ValueType),
        _ => false,
    };

    /// <summary>
    /// The schema-driven reader+writer table features <paramref name="type"/> requires per the Delta spec:
    /// <c>timestampNtz</c> for a naive timestamp, <c>variantType</c> for a variant column. Both are
    /// reader-3 / writer-7 named features, so declaring either upgrades the table to table-features mode.
    /// </summary>
    private static List<string> RequiredSchemaFeatures(DeltaDataType type)
    {
        var features = new List<string>();
        if (SchemaUsesTimestampNtz(type))
            features.Add("timestampNtz");
        if (SchemaUsesVariant(type))
            features.Add("variantType");
        return features;
    }

    private const string GenerationExpressionKey = "delta.generationExpression";

    /// <summary>
    /// True when <paramref name="schema"/> carries an invariant as Spark's <c>Invariants.getFromSchema</c> counts one: a
    /// <c>delta.invariants</c> expression, or a NOT NULL field, at any depth through structs (not into array elements
    /// or map values). Measured on 4.0.0: a writer-7 floor with a NOT NULL column, top-level or inside a struct, is
    /// writer 7, <c>[invariants]</c>.
    /// </summary>
    private static bool HasInvariants(StructType schema) =>
        schema.Fields.Any(f =>
            !f.Nullable
            || (f.Metadata is not null && f.Metadata.ContainsKey("delta.invariants"))
            || (f.Type is StructType nested && HasInvariants(nested)));

    private static void AddDeclared(List<string> declaredFeatures, string feature)
    {
        if (!declaredFeatures.Contains(feature))
            declaredFeatures.Add(feature);
    }

    /// <summary>
    /// True when <paramref name="schema"/> has a generated column: a top-level field carrying
    /// <c>delta.generationExpression</c>, the only place Delta reads one.
    /// </summary>
    private static bool DeclaresGeneratedColumn(StructType schema) =>
        schema.Fields.Any(f => f.Metadata is not null && f.Metadata.ContainsKey(GenerationExpressionKey));

    /// <summary>
    /// <paramref name="pending"/> (the upgrade already computed for a schema change, or null for none) further
    /// raised so the protocol declares <c>generatedColumns</c> when <paramref name="schema"/> has a generated
    /// column: a legacy protocol at writer 4 to 6 already implies it, and any other gets the feature named at writer 7,
    /// with what its legacy version implied listed alongside, as Spark names it. Returns <paramref name="pending"/>
    /// unchanged when nothing more is needed (#582).
    /// </summary>
    private static ProtocolAction? DeclareGeneratedColumns(
        ProtocolAction current, ProtocolAction? pending, StructType schema)
    {
        if (!DeclaresGeneratedColumn(schema))
            return pending;
        var basis = pending ?? current;
        ProtocolAction? raised = basis.MinWriterVersion is >= 4 and < 7
            ? null
            : UpgradeProtocolForWriterFeatures(basis, ["generatedColumns"]);
        return raised ?? pending;
    }

    /// <summary>
    /// Builds the protocol action that adds the given reader+writer features, or null when the current
    /// protocol already declares them all (or none are required). Upgrading a LEGACY-versioned protocol to
    /// table-features mode (reader 3 / writer 7) must enumerate every feature the legacy version implied,
    /// else those capabilities are silently lost on the upgraded table.
    /// </summary>
    private static ProtocolAction? UpgradeProtocolForFeatures(
        ProtocolAction current, IReadOnlyList<string> features)
    {
        var missing = features.Where(f =>
            current.ReaderFeatures?.Contains(f) != true
            || current.WriterFeatures?.Contains(f) != true).ToList();
        if (missing.Count == 0)
            return null;

        var writerFeatures = new List<string>(
            current.WriterFeatures ?? LegacyWriterFeatures(current));
        var readerFeatures = new List<string>(
            current.ReaderFeatures ?? LegacyReaderFeatures(current.MinReaderVersion));
        foreach (var feature in missing)
        {
            if (!writerFeatures.Contains(feature))
                writerFeatures.Add(feature);
            if (!readerFeatures.Contains(feature))
                readerFeatures.Add(feature);
        }

        return new ProtocolAction
        {
            MinReaderVersion = 3,
            MinWriterVersion = 7,
            ReaderFeatures = readerFeatures,
            WriterFeatures = writerFeatures,
        };
    }

    /// <summary>
    /// Writer features a legacy <paramref name="protocol"/> implies, read with its reader version: <c>columnMapping</c>
    /// needs reader 2, so a <c>(1, 5)</c> or <c>(1, 6)</c> table does not support it. Listing it when such a table moves
    /// to writer 7 would claim a reader-writer feature with no reader side. Spark 4.0.0 leaves it out (measured on a
    /// <c>(1, 6)</c> table through ALTER and REPLACE).
    /// </summary>
    private static List<string> LegacyWriterFeatures(ProtocolAction protocol) =>
        TableFeatureProperties.LegacyWriterFeaturesAtReader(protocol, LegacyWriterFeatures);

    /// <summary>Writer features implied by a legacy writer version (Delta spec upgrade table).</summary>
    private static List<string> LegacyWriterFeatures(int minWriterVersion)
    {
        var features = new List<string>();
        if (minWriterVersion >= 2) { features.Add("appendOnly"); features.Add("invariants"); }
        if (minWriterVersion >= 3) { features.Add("checkConstraints"); }
        if (minWriterVersion >= 4) { features.Add("changeDataFeed"); features.Add("generatedColumns"); }
        if (minWriterVersion >= 5) { features.Add("columnMapping"); }
        if (minWriterVersion >= 6) { features.Add("identityColumns"); }
        return features;
    }

    /// <summary>Reader features implied by a legacy reader version (Delta spec upgrade table).</summary>
    private static List<string> LegacyReaderFeatures(int minReaderVersion)
    {
        var features = new List<string>();
        if (minReaderVersion >= 2) { features.Add("columnMapping"); }
        return features;
    }

    // IcebergCompatV2 and V3 give array elements and map keys/values column ids too, recorded on the nearest ancestor
    // field (ColumnMapping.AssignNestedIds). Spark and Kernel assign the missing ones on every metadata update of
    // such a table, after the column ids and from the same sequence, so maxId moves past them. EW does so on
    // every schema DDL; the identity high-water-mark updates a write makes are the exception. Any other table
    // gets none, and its schema comes back unchanged.
    private static StructType WithIcebergNestedIds(
        StructType schema, IReadOnlyDictionary<string, string>? config, ref int maxId)
    {
        if (!Schema.IcebergCompat.RequiresNestedIds(Schema.IcebergCompat.GetVersion(config)))
            return schema;
        var (assigned, lastId) = ColumnMapping.AssignNestedIds(schema, maxId);
        maxId = lastId;
        return assigned;
    }

    // WithIcebergNestedIds for a schema change that assigns no column ids (a RENAME or DROP): fills in whatever the
    // schema lacks — a V2 table an older EW wrote has no nested ids at all — and records the new maxColumnId.
    // The schema and config come back unchanged when there is nothing to fill.
    private static (StructType Schema, IReadOnlyDictionary<string, string>? Config) FillIcebergNestedIds(
        StructType schema, IReadOnlyDictionary<string, string>? config)
    {
        int maxId = config is not null && config.TryGetValue(ColumnMapping.MaxColumnIdKey, out var maxStr)
            && int.TryParse(maxStr, out var configured)
                ? configured
                : 0;
        var filled = WithIcebergNestedIds(schema, config, ref maxId);
        if (ReferenceEquals(filled, schema))
            return (schema, config);

        var cfg = config!.ToDictionary(kv => kv.Key, kv => kv.Value);
        cfg[ColumnMapping.MaxColumnIdKey] = maxId.ToString();
        return (filled, cfg);
    }

    // Assigns column-mapping metadata (id + physical name) to a NEW field being added to a mapped table —
    // recursively, via the create-time assigner, so struct/array/map descendants all get their own ids. Ids
    // continue past the table's current maxColumnId (schema-derived OR the config key, whichever is higher).
    // Returns the mapped field + the last assigned id (the new maxColumnId).
    private static (StructField Field, int LastId) AssignMappedField(
        StructType baseSchema, IReadOnlyDictionary<string, string>? config, StructField field)
    {
        int maxId = ColumnMapping.GetMaxColumnId(baseSchema);
        if (config is not null && config.TryGetValue(ColumnMapping.MaxColumnIdKey, out var maxStr)
            && int.TryParse(maxStr, out var cfgMax))
        {
            maxId = Math.Max(maxId, cfgMax);
        }
        var (assigned, lastId) = ColumnMapping.AssignColumnMapping(
            new StructType { Fields = [field] }, maxId);
        return (assigned.Fields[0], lastId);
    }

    // Rebuilds the schema with the struct at `containerPath` transformed via `transform` on its field list
    // (every non-terminal segment must resolve to a struct field). Fields outside the path are untouched.
    private static StructType TransformStructAt(
        StructType current, IReadOnlyList<string> containerPath, int depth,
        Func<IReadOnlyList<StructField>, List<StructField>> transform)
    {
        if (depth == containerPath.Count)
            return new StructType { Fields = transform(current.Fields) };

        string segment = containerPath[depth];
        var newFields = new List<StructField>(current.Fields.Count);
        bool found = false;
        foreach (var f in current.Fields)
        {
            if (!found && string.Equals(f.Name, segment, StringComparison.Ordinal))
            {
                found = true;
                if (f.Type is not StructType st)
                    throw new InvalidOperationException(
                        $"'{PathText(containerPath.Take(depth + 1).ToList())}' is not a STRUCT column.");
                var newSt = TransformStructAt(st, containerPath, depth + 1, transform);
                newFields.Add(new StructField
                {
                    Name = f.Name, Type = newSt, Nullable = f.Nullable, Metadata = f.Metadata,
                });
            }
            else
            {
                newFields.Add(f);
            }
        }
        if (!found)
            throw new InvalidOperationException(
                $"Column '{PathText(containerPath.Take(depth + 1).ToList())}' does not exist.");
        return new StructType { Fields = newFields };
    }

    // Rebuilds `current` with the type at `path` (from `depth` on) replaced by `transform` of it. A field step
    // needs a struct and descends into the named field's type; an element, key or value step needs an array or
    // a map and descends into that part. Everything off the path is untouched, and each container keeps its own
    // nullability, metadata and containsNull flags.
    private static DeltaDataType TransformTypeAt(
        DeltaDataType current, IReadOnlyList<SchemaPathStep> path, int depth,
        Func<DeltaDataType, DeltaDataType> transform)
    {
        if (depth == path.Count)
            return transform(current);

        var step = path[depth];
        string Prefix() => PathText(path.Take(depth + 1).Select(s => s.Name).ToList());
        switch (step.Kind, current)
        {
            case (SchemaPathStepKind.Field, StructType st):
            {
                var newFields = new List<StructField>(st.Fields.Count);
                bool found = false;
                foreach (var f in st.Fields)
                {
                    if (!found && string.Equals(f.Name, step.Name, StringComparison.Ordinal))
                    {
                        found = true;
                        newFields.Add(new StructField
                        {
                            Name = f.Name,
                            Type = TransformTypeAt(f.Type, path, depth + 1, transform),
                            Nullable = f.Nullable,
                            Metadata = f.Metadata,
                        });
                    }
                    else
                    {
                        newFields.Add(f);
                    }
                }
                if (!found)
                    throw new InvalidOperationException($"Column '{Prefix()}' does not exist.");
                return new StructType { Fields = newFields };
            }
            case (SchemaPathStepKind.Element, ArrayType at):
                return new ArrayType
                {
                    ElementType = TransformTypeAt(at.ElementType, path, depth + 1, transform),
                    ContainsNull = at.ContainsNull,
                };
            case (SchemaPathStepKind.Key, MapType mt):
                return new MapType
                {
                    KeyType = TransformTypeAt(mt.KeyType, path, depth + 1, transform),
                    ValueType = mt.ValueType,
                    ValueContainsNull = mt.ValueContainsNull,
                };
            case (SchemaPathStepKind.Value, MapType mt):
                return new MapType
                {
                    KeyType = mt.KeyType,
                    ValueType = TransformTypeAt(mt.ValueType, path, depth + 1, transform),
                    ValueContainsNull = mt.ValueContainsNull,
                };
            default:
                throw new InvalidOperationException(step.Kind == SchemaPathStepKind.Field
                    ? $"'{PathText(path.Take(depth).Select(s => s.Name).ToList())}' is not a STRUCT column."
                    : $"'{PathText(path.Take(depth).Select(s => s.Name).ToList())}' has no {step.Name}.");
        }
    }

    private static string PathText(IReadOnlyList<string> path) => string.Join(".", path);

    #endregion

    #region Domain Metadata

    /// <summary>
    /// Gets all active domain metadata entries.
    /// </summary>
    public IReadOnlyDictionary<string, DomainMetadata> GetDomainMetadata() =>
        CurrentSnapshot.DomainMetadata;

    /// <summary>
    /// Gets the configuration for a specific domain, or null if not set.
    /// </summary>
    public string? GetDomainMetadata(string domain) =>
        CurrentSnapshot.DomainMetadata.TryGetValue(domain, out var dm) ? dm.Configuration : null;

    /// <summary>
    /// Sets domain metadata. User domains are unrestricted; system domains
    /// (starting with <c>delta.</c>) can only be modified by implementations
    /// that understand them.
    /// </summary>
    public async ValueTask<long> SetDomainMetadataAsync(
        string domain, string configuration,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();

        // Read ONCE, as the other committers in this type do. The protocol the declaration is derived
        // from and the snapshot the commit is based on must be the same one, or the upgrade could be
        // computed against a protocol the commit is not actually starting from.
        var snapshot = CurrentSnapshot;
        ValidateWriteSupport(snapshot);
        DomainMetadataValidation.ValidateUserModification(domain);

        var actions = new List<DeltaAction>();
        AddDomainMetadataDeclaration(actions, snapshot.Protocol);
        actions.Add(new DomainMetadata
        {
            Domain = domain,
            Configuration = configuration,
            Removed = false,
        });

        // Rebase-safe past anything that did not touch THIS domain — and a commit that did is refused by
        // the checker's domainMetadata rule, so the two writers do not silently overwrite one another.
        return await CommitOccAsync(
            snapshot, actions, ReadSet.Blind, IsolationLevel.WriteSerializable,
            "SET DOMAIN METADATA", rebaseSafe: true, cancellationToken, isBlindAppend: false)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Removes domain metadata by setting a tombstone. User domains are unrestricted;
    /// system domains can only be removed by implementations that understand them.
    /// </summary>
    public async ValueTask<long> RemoveDomainMetadataAsync(
        string domain,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        // One read, for the same reason as SetDomainMetadataAsync: the existence check, the protocol the
        // declaration is derived from, and the commit's base must all be the same snapshot.
        var snapshot = CurrentSnapshot;
        ValidateWriteSupport(snapshot);
        DomainMetadataValidation.ValidateUserModification(domain);

        if (!snapshot.DomainMetadata.ContainsKey(domain))
            throw new InvalidOperationException(
                $"Domain '{domain}' does not exist in the table metadata.");

        var actions = new List<DeltaAction>();
        AddDomainMetadataDeclaration(actions, snapshot.Protocol);
        actions.Add(new DomainMetadata
        {
            Domain = domain,
            Configuration = "",
            Removed = true,
        });

        // The existence check above is a READ, and the only commit that can invalidate it is one that
        // writes this same domain — which the checker's domainMetadata rule refuses to rebase past. So the
        // read is protected by the rule rather than by a precondition of its own: a concurrent removal
        // surfaces as DELTA_DOMAIN_METADATA_CONFLICT rather than as a tombstone quietly stacked on a
        // tombstone. (Delta reports the same case the same way, as a conflict rather than as "no such
        // domain" — the caller's information is stale either way, and only a re-read can settle it.)
        return await CommitOccAsync(
            snapshot, actions, ReadSet.Blind, IsolationLevel.WriteSerializable,
            "REMOVE DOMAIN METADATA", rebaseSafe: true, cancellationToken, isBlindAppend: false)
            .ConfigureAwait(false);
    }

    #endregion

    /// <summary>
    /// Gets a snapshot at a specific version (time travel).
    /// </summary>
    public async ValueTask<Snapshot.Snapshot> GetSnapshotAtVersionAsync(
        long version, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        return await SnapshotBuilder.BuildAsync(
            _log, _checkpointReader, atVersion: version, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Gets a snapshot at the latest version committed at or before the specified timestamp. A commit's time is its
    /// in-commit timestamp, else its <c>commitInfo.timestamp</c>, else (a commit that records neither) its commit
    /// file's modification time, as Spark falls back to it; and never earlier than the commit before it. A
    /// timestamp after the latest commit gives the latest version.
    /// </summary>
    /// <remarks>On a table with in-commit timestamps, the commits from where they were turned on are binary-searched,
    /// reading O(log N) of them; there, as in delta-spark, each commit's in-commit timestamp is taken as it is.</remarks>
    public async ValueTask<Snapshot.Snapshot> GetSnapshotAtTimestampAsync(
        DateTimeOffset timestamp, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();

        var commits = await ListCommitsAsync(cancellationToken).ConfigureAwait(false);
        var found = await FindCommitAtTimestampAsync(
                commits, await LatestConfigurationAsync(commits, cancellationToken).ConfigureAwait(false),
                timestamp.ToUnixTimeMilliseconds(),
                cancellationToken)
            .ConfigureAwait(false);

        if (found is not { } commit)
            throw new DeltaFormatException(
                DeltaTableErrorCodes.NoCommitAtTimestamp,
                "No commit found at or before the specified timestamp.");

        return await GetSnapshotAtVersionAsync(commit.Version, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Reads data at the latest version whose in-commit timestamp
    /// is at or before the specified timestamp.
    /// </summary>
    public async IAsyncEnumerable<RecordBatch> ReadAtTimestampAsync(
        DateTimeOffset timestamp,
        IReadOnlyList<string>? columns = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        var snapshot = await GetSnapshotAtTimestampAsync(timestamp, cancellationToken)
            .ConfigureAwait(false);

        // The one read path, so this reads the files in path-sorted order like every other read (it used to
        // walk the active-file dictionary) and in parallel like them.
        await foreach (var batch in ReadCoreAsync(
                           snapshot, new DeltaReadOptions { Columns = columns }, cancellationToken)
                           .ConfigureAwait(false))
        {
            yield return batch;
        }
    }

    /// <summary>
    /// One row of the table's commit history. <see cref="TimestampMs"/> is the commit's time in epoch milliseconds,
    /// as time travel resolves it (<see cref="GetSnapshotAtTimestampAsync"/>), so resolving it gives this version
    /// back. From the commit that turned in-commit timestamps on (the whole log, when the table was created with
    /// them), it is the commit's <c>inCommitTimestamp</c> as stored. Before it, or on a table without them, it is
    /// the commitInfo <c>timestamp</c> field, else the commit file's modification time, raised where needed to one
    /// past the previous commit's so that times strictly increase; that differs from the stored value only where two
    /// commits tie or a clock stepped back. Spark's <c>DESCRIBE HISTORY</c> makes the same split.
    /// <para>One case does not resolve back: a commit before the enablement point whose raised time reaches the
    /// enabling commit's timestamp. Time travel to it answers from the in-commit-timestamp range, so the enabling
    /// commit is found instead. Spark has the same boundary.</para>
    /// <see cref="OperationParameters"/> is the raw JSON of <c>commitInfo.operationParameters</c>.
    /// <see cref="UserMetadata"/> is <c>commitInfo.userMetadata</c>, the column of that name in Spark's
    /// <c>DESCRIBE HISTORY</c>: what the writer set through <see cref="CommitProperties.UserMetadata"/>.
    /// <see cref="OperationMetrics"/> is <c>commitInfo.operationMetrics</c>, Spark's string-to-string map (a
    /// non-string value comes back as its raw JSON), or null when the commit recorded none.
    /// </summary>
    public readonly record struct DeltaHistoryEntry(
        long Version, long TimestampMs, string? Operation, string? OperationParameters,
        string? UserMetadata = null, IReadOnlyDictionary<string, string>? OperationMetrics = null);

    /// <summary>
    /// Enumerates the table's commit history — every version and its commitInfo — oldest first.
    /// Reads the Delta log only; no data files are opened.
    /// </summary>
    public async IAsyncEnumerable<DeltaHistoryEntry> GetHistoryAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        // One listing, which also gives each commit file's modification time for the timestamp fallback.
        var commits = await ListCommitsAsync(cancellationToken).ConfigureAwait(false);
        // Where time travel takes in-commit timestamps as they are, so history reports the same times it resolves.
        int? rangeStart = await InCommitTimestampRangeStartAsync(
                commits, await LatestConfigurationAsync(commits, cancellationToken).ConfigureAwait(false),
                cancellationToken)
            .ConfigureAwait(false);

        // Each commit is one small read, and against an object store one round trip; reading them one after
        // another made a 100-commit history cost 100 round trips. The reads now run EffectiveConcurrentRequests
        // ahead of the consumer, and the entries still come out in version order, which the timestamp adjustment
        // needs: each commit's time depends on the one before it.
        var walk = new CommitTimestampWalk(rangeStart);
        await foreach (var (index, version, modified, actions) in BoundedParallel.SelectInOrderAsync(
                           ListedCommitsAsync(commits),
                           EffectiveConcurrentRequests,
                           async (c, ct) => (c.Index, c.Version, c.Modified,
                               await _log.ReadCommitAsync(c.Version, ct).ConfigureAwait(false)),
                           cancellationToken).ConfigureAwait(false))
        {
            // In the range, the search answers with the stored in-commit timestamp. A commit there without one is a
            // range the configuration misdescribes: a search that probes it gives up and walks the whole log, so
            // from that commit on history reports the walk's times (#1031 review). A search that misses the gap can
            // still answer from the stored timestamps; no single set of times matches every probe path on such a
            // log, and this one matches the walk the search falls back to.
            long ts = walk.Next(index, actions, modified);
            string? op = null;
            string? opParams = null;
            string? userMetadata = null;
            Dictionary<string, string>? metrics = null;
            foreach (var action in actions)
            {
                if (action is CommitInfo ci)
                {
                    if (ci.GetValue("operation") is { ValueKind: System.Text.Json.JsonValueKind.String } o)
                        op = o.GetString();
                    var p = ci.GetValue("operationParameters");
                    opParams = p.HasValue ? p.Value.GetRawText() : null;
                    if (ci.GetValue("userMetadata") is { ValueKind: System.Text.Json.JsonValueKind.String } u)
                        userMetadata = u.GetString();
                    if (ci.GetValue("operationMetrics") is { ValueKind: System.Text.Json.JsonValueKind.Object } m)
                    {
                        metrics = new Dictionary<string, string>(StringComparer.Ordinal);
                        foreach (var property in m.EnumerateObject())
                        {
                            metrics[property.Name] = property.Value.ValueKind == System.Text.Json.JsonValueKind.String
                                ? property.Value.GetString()!
                                : property.Value.GetRawText();
                        }
                    }
                    break;
                }
            }
            yield return new DeltaHistoryEntry(version, ts, op, opParams, userMetadata, metrics);
        }

        static async IAsyncEnumerable<(int Index, long Version, long Modified)> ListedCommitsAsync(
            List<(long Version, long Modified)> listed)
        {
            for (int i = 0; i < listed.Count; i++)
                yield return (i, listed[i].Version, listed[i].Modified);
            await Task.CompletedTask.ConfigureAwait(false);
        }
    }

    #region Transactions

    /// <summary>
    /// Begins an optimistic-concurrency transaction pinned to the current table version.
    ///
    /// <para>The returned <see cref="DeltaTransaction"/> records what it reads; on
    /// <see cref="DeltaTransaction.CommitAsync"/> it is validated against every commit that landed since
    /// this call. If none of them invalidated its reads it commits (rebasing onto the newer version if
    /// necessary); otherwise it aborts with a <see cref="DeltaConflictException"/> — first committer
    /// wins. Use this when a write depends on a read that a concurrent writer could invalidate; the
    /// auto-committing <see cref="DeleteAsync(Expressions.Predicate, CancellationToken)"/> / write methods are the single-shot equivalent.</para>
    /// </summary>
    /// <param name="isolationLevel">Null — the default — runs at the level the table demands
    /// (<c>delta.isolationLevel</c>; <see cref="IsolationLevel.WriteSerializable"/> when unset). A stronger level
    /// may be asked for; a weaker one is refused, since the table's level is a demand on every writer.</param>
    /// <exception cref="ArgumentException"><paramref name="isolationLevel"/> is weaker than the table's.</exception>
    /// <exception cref="DeltaFormatException">The table's <c>delta.isolationLevel</c> names no level
    /// (<see cref="DeltaErrorCodes.InvalidIsolationLevel"/>).</exception>
    public DeltaTransaction StartTransaction(IsolationLevel? isolationLevel = null)
    {
        ThrowIfDisposed();
        var snapshot = CurrentSnapshot;
        return new DeltaTransaction(this, snapshot, ResolveIsolation(snapshot, isolationLevel));
    }

    /// <summary>
    /// Begins a transaction based on a version the host pinned EARLIER — what its row addresses, deletion-vector
    /// positions and scan decisions were captured against — rather than on whatever is current now.
    ///
    /// <para><b>Why this exists.</b> For a transaction spanning several of the host's own statements,
    /// <see cref="StartTransaction(IsolationLevel?)"/> makes the commit loop's validation VACUOUS: it asks "what
    /// landed since the latest version?", and the answer is nothing. Basing on the version the work was actually
    /// planned against is what makes the check mean something — a concurrent commit between the host's first
    /// statement and its commit is then seen and adjudicated instead of silently ignored.</para>
    ///
    /// <para>A version number is what a host that cannot keep the table open between statements can carry
    /// across its own statement boundary; <see cref="StartTransaction(Snapshot.Snapshot, IsolationLevel?)"/> is
    /// for a caller already holding the snapshot itself.</para>
    /// </summary>
    /// <param name="baseVersion">The pinned version. Must exist, and must not be ahead of the current one.</param>
    public async ValueTask<DeltaTransaction> StartTransactionAsync(
        long baseVersion,
        IsolationLevel? isolationLevel = null,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (baseVersion > CurrentSnapshot.Version)
        {
            throw new ArgumentOutOfRangeException(
                nameof(baseVersion),
                $"Cannot base a transaction on version {baseVersion}: the table is at "
                + $"{CurrentSnapshot.Version}, so that version does not exist yet.");
        }

        var baseSnapshot = baseVersion == CurrentSnapshot.Version
            ? CurrentSnapshot
            : await GetSnapshotAtVersionAsync(baseVersion, cancellationToken).ConfigureAwait(false);
        return new DeltaTransaction(this, baseSnapshot, ResolveIsolation(baseSnapshot, isolationLevel));
    }

    /// <summary>
    /// Begins a transaction on a snapshot the caller already holds — another transaction's
    /// <see cref="DeltaTransaction.Snapshot"/>, or one from <see cref="GetSnapshotAtVersionAsync"/>. The
    /// snapshot form of <see cref="StartTransactionAsync"/>, with the same purpose and no I/O.
    /// </summary>
    /// <param name="baseSnapshot">The version to base on. Must be a snapshot OF THIS TABLE — one from another
    /// table would silently key every ordinal, path and row-id range to the wrong file set — and must not be
    /// ahead of the current version.</param>
    public DeltaTransaction StartTransaction(
        Snapshot.Snapshot baseSnapshot,
        IsolationLevel? isolationLevel = null)
    {
        ThrowIfDisposed();
        if (baseSnapshot is null)
            throw new ArgumentNullException(nameof(baseSnapshot));
        RequireSnapshotOfThisTable(baseSnapshot, nameof(baseSnapshot));
        if (baseSnapshot.Version > CurrentSnapshot.Version)
        {
            throw new ArgumentOutOfRangeException(
                nameof(baseSnapshot),
                $"Cannot base a transaction on version {baseSnapshot.Version}: the table is at "
                + $"{CurrentSnapshot.Version}, so that version does not exist yet.");
        }
        return new DeltaTransaction(this, baseSnapshot, ResolveIsolation(baseSnapshot, isolationLevel));
    }

    /// <summary>
    /// The level a data-changing commit based on <paramref name="snapshot"/> runs at: the table's
    /// <c>delta.isolationLevel</c> unless the caller asked for a stronger one. Read off the BASE snapshot — a
    /// concurrent change to the property is a metadata change, which conflicts at every level, so the base and
    /// the version the commit lands on cannot disagree about it.
    /// </summary>
    /// <remarks>
    /// <para>Every DML and append entry point resolves through here, and the metadata-only commits
    /// (properties, domains, clustering) and OPTIMIZE do not. That is Delta's split: a commit that changes no
    /// data drops to snapshot isolation, and the metadata commits record no reads, so no level would change
    /// their verdict. So a table with an unparseable value still takes those commits, where every data-changing
    /// one is refused as Spark refuses it.</para>
    /// </remarks>
    /// <summary>
    /// The level a commit of <paramref name="actions"/> runs at: the table's when they change data, and otherwise
    /// <see cref="IsolationLevel.WriteSerializable"/> without consulting the property. A commit that changes no
    /// data (an append of no rows, a compaction, a metadata-only flush) never reads it, so a table with an
    /// unparseable value still takes one, as it does in Spark.
    /// </summary>
    private static IsolationLevel IsolationFor(Snapshot.Snapshot snapshot, IEnumerable<DeltaAction> actions) =>
        actions.Any(static a => a is AddFile { DataChange: true } or RemoveFile { DataChange: true })
            ? ResolveIsolation(snapshot)
            : IsolationLevel.WriteSerializable;

    private static IsolationLevel ResolveIsolation(
        Snapshot.Snapshot snapshot, IsolationLevel? requested = null, string paramName = "isolationLevel") =>
        IsolationLevelProperty.Resolve(snapshot.Metadata.Configuration, requested, paramName);

    /// <summary>
    /// The check every write entry point makes before it writes anything: the protocol must be one this library
    /// can write, and the table must not promise UniForm metadata this library does not maintain (#473).
    /// </summary>
    private void ValidateWriteSupport(Snapshot.Snapshot snapshot)
    {
        ProtocolVersions.ValidateWriteSupport(snapshot.Protocol);
        EnsureUniversalFormatMaintained(snapshot.Metadata.Configuration, _options);
    }

    // A metaData a caller supplies (extraActions, a staged action, a schema change computed from its own base) can
    // ENABLE UniForm, and the commit that does so would already be one no converter saw. So the table as it will be
    // is checked, not only the table as it was.
    private static void EnsureUniversalFormatMaintained(
        IEnumerable<DeltaAction> actions, DeltaTableOptions options)
    {
        foreach (var action in actions)
        {
            if (action is MetadataAction metadata)
                EnsureUniversalFormatMaintained(metadata.Configuration, options);
        }
    }

    /// <summary>
    /// Refuses a <c>protocol</c> in <paramref name="actions"/> that supports fewer features than
    /// <paramref name="baseSnapshot"/>'s, as delta-spark refuses one that fails <c>Protocol.canTransitionTo</c> (#753).
    /// Without this, a caller's protocol could drop <c>deletionVectors</c> and resurrect every row the table's DVs
    /// delete, or drop <c>columnMapping</c>, <c>rowTracking</c> or a constraint feature the table relies on.
    /// </summary>
    /// <remarks>
    /// <para>Like Spark, this compares feature SETS, not version numbers. A lower version that describes the same
    /// features passes, and so does moving a legacy protocol to the table-features protocol that lists what it
    /// implied.</para>
    /// <para>Writer and reader sides are compared separately, so dropping a reader-writer feature from the reader
    /// list alone is refused too: readers would stop honouring it. A side's set is its explicit list in
    /// table-features mode (writer 7, reader 3) and what its legacy version implies otherwise, as
    /// <see cref="TableFeatureProperties.Declare"/> reads a protocol. For a protocol at reader 2 / writer 7 that
    /// is narrower than Spark, which treats such a protocol as implying every legacy feature. This library never
    /// reads it that way, and upgrades it without listing them.</para>
    /// </remarks>
    private static void EnsureNoProtocolDowngrade(Snapshot.Snapshot baseSnapshot, IEnumerable<DeltaAction> actions)
    {
        var current = baseSnapshot.Protocol;
        HashSet<string>? currentWriter = null;
        HashSet<string>? currentReader = null;
        foreach (var action in actions)
        {
            if (action is not ProtocolAction proposed)
                continue;
            currentWriter ??= SupportedWriterFeatures(current);
            currentReader ??= SupportedReaderFeatures(current);
            var writer = SupportedWriterFeatures(proposed);
            var reader = SupportedReaderFeatures(proposed);
            var dropped = currentWriter.Where(feature => !writer.Contains(feature))
                .Concat(currentReader.Where(feature => !reader.Contains(feature)))
                .Distinct(StringComparer.Ordinal)
                .OrderBy(feature => feature, StringComparer.Ordinal)
                .ToList();
            if (dropped.Count == 0)
                continue;
            throw new DeltaFormatException(
                DeltaTableErrorCodes.InvalidProtocolDowngrade,
                $"Protocol version cannot be downgraded from {Describe(current)} to {Describe(proposed)}: it drops "
                + $"{string.Join(", ", dropped)}. A table feature cannot be removed by a commit.");
        }

        static string Describe(ProtocolAction protocol) =>
            $"({protocol.MinReaderVersion}, {protocol.MinWriterVersion}"
            + (protocol.ReaderFeatures is { } r ? $", reader [{string.Join(", ", r)}]" : "")
            + (protocol.WriterFeatures is { } w ? $", writer [{string.Join(", ", w)}]" : "")
            + ")";
    }

    private static HashSet<string> SupportedWriterFeatures(ProtocolAction protocol) =>
        new(protocol.MinWriterVersion >= 7 ? protocol.WriterFeatures ?? [] : LegacyWriterFeatures(protocol),
            StringComparer.Ordinal);

    // Below reader 3 the reader side is columnMapping's, where the writer side supports it (a legacy (2, 2) does
    // not: columnMapping needs writer 5).
    private static HashSet<string> SupportedReaderFeatures(ProtocolAction protocol)
    {
        if (protocol.MinReaderVersion >= 3)
            return new(protocol.ReaderFeatures ?? [], StringComparer.Ordinal);
        var features = new HashSet<string>(StringComparer.Ordinal);
        foreach (string feature in LegacyReaderFeatures(protocol.MinReaderVersion))
        {
            if (SupportedWriterFeatures(protocol).Contains(feature))
                features.Add(feature);
        }
        return features;
    }

    /// <summary>
    /// Validates IcebergCompat on the table as <paramref name="actions"/> leave it (their last <c>metaData</c> and
    /// <c>protocol</c>, else the base's), against <paramref name="baseSnapshot"/> as the state before the commit.
    /// delta-spark runs these checks on every commit to an IcebergCompat table (#744). That covers a commit that
    /// changes nothing about the table: a DELETE on a V2 table whose deletion vectors are enabled is refused.
    /// <para><paramref name="altersTable"/> is false for a RESTORE: delta-spark's check that V3 is not turned on over
    /// enabled row tracking applies to ALTER TABLE ... SET TBLPROPERTIES only, whose counterpart here is a commit of
    /// caller-supplied metadata.</para>
    /// </summary>
    private static void EnsureIcebergCompatHolds(
        Snapshot.Snapshot baseSnapshot, IEnumerable<DeltaAction> actions, bool altersTable = true)
    {
        MetadataAction metadata = baseSnapshot.Metadata;
        ProtocolAction protocol = baseSnapshot.Protocol;
        foreach (var action in actions)
        {
            if (action is MetadataAction m)
                metadata = m;
            else if (action is ProtocolAction p)
                protocol = p;
        }

        Schema.IcebergCompat.Validate(
            Schema.IcebergCompat.GetVersion(metadata.Configuration), metadata, protocol,
            baseSnapshot.Metadata, baseSnapshot.Protocol, altersTable);
    }

    /// <summary>
    /// Refuses caller-supplied <c>metaData</c> that introduces a <c>delta.feature.*</c>, <c>delta.minReaderVersion</c>
    /// or <c>delta.minWriterVersion</c> property. Stored there, the property does nothing: <see cref="CreateCoreAsync"/>
    /// consumes one into the protocol and Spark never stores one, so a host means a <c>protocol</c> action. A key
    /// carried through unchanged from the base snapshot is left alone, since a table created before #601 / #639 may
    /// already hold one.
    /// </summary>
    private static void EnsureNoFeaturePropertiesIntroduced(
        Snapshot.Snapshot baseSnapshot, IEnumerable<DeltaAction> actions)
    {
        var current = baseSnapshot.Metadata.Configuration;
        foreach (var action in actions)
        {
            if (action is not MetadataAction { Configuration: { } configuration })
                continue;
            foreach (var pair in configuration)
            {
                if (!TableFeatureProperties.IsProtocolProperty(pair.Key))
                    continue;
                if (current is not null && current.TryGetValue(pair.Key, out var existing)
                    && string.Equals(existing, pair.Value, StringComparison.Ordinal))
                {
                    continue;
                }
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.UnsupportedFeaturesInConfig,
                    $"A metaData action sets '{pair.Key}', which would be stored as a plain table property and "
                    + "change nothing. Raise the protocol, or declare the feature, with a protocol action instead.");
            }
        }
    }

    /// <summary>
    /// Refuses caller-supplied <c>metaData</c> that SETS <c>delta.isolationLevel</c> to a value naming no level,
    /// as <see cref="CreateCoreAsync"/> refuses it at create and Spark refuses it on any property update. Only a
    /// value that differs from the base snapshot's is judged: one carried through unchanged was already the
    /// table's, and a commit that changes no data may still land on such a table. A data-changing commit on it
    /// is refused anyway, when its level is resolved.
    /// </summary>
    private static void EnsureNoInvalidIsolationLevelIntroduced(
        Snapshot.Snapshot baseSnapshot, IEnumerable<DeltaAction> actions)
    {
        string? current = null;
        baseSnapshot.Metadata.Configuration?.TryGetValue(IsolationLevelProperty.PropertyKey, out current);
        foreach (var action in actions)
        {
            if (action is MetadataAction metadata
                && metadata.Configuration?.TryGetValue(IsolationLevelProperty.PropertyKey, out string? proposed) == true
                && !string.Equals(proposed, current, StringComparison.Ordinal))
            {
                IsolationLevelProperty.Get(metadata.Configuration);
            }
        }
    }

    // A UniForm table's Iceberg/Hudi metadata is regenerated by its writer after each commit, which here is a
    // registered converter (AfterCommitAsync and LogCommitter run them). A format with none would be left on an
    // older version with nothing to say so. Refused unless the caller has said it converts, or accepts the lag.
    private static void EnsureUniversalFormatMaintained(
        IReadOnlyDictionary<string, string>? configuration, DeltaTableOptions options)
    {
        if (options.AllowWritesWithoutUniversalFormatConversion)
            return;
        var missing = Log.UniversalFormatConversion.FindUnconverted(configuration, options.UniversalFormatConverters);
        if (missing.Count == 0)
            return;

        throw new DeltaFormatException(
            DeltaTableErrorCodes.UniversalFormatNotMaintained,
            $"The table enables UniForm ({Schema.UniversalFormat.EnabledFormatsKey} = "
            + $"'{configuration![Schema.UniversalFormat.EnabledFormatsKey]}'), and no converter is registered for "
            + $"{string.Join(", ", missing.Select(f => $"'{f}'"))}: a write would leave readers of that metadata on an "
            + "older version of the table. Register one in "
            + $"{nameof(DeltaTableOptions)}.{nameof(DeltaTableOptions.UniversalFormatConverters)}, or set "
            + $"{nameof(DeltaTableOptions)}.{nameof(DeltaTableOptions.AllowWritesWithoutUniversalFormatConversion)} "
            + "if the conversion is run separately, or the lag is acceptable.");
    }

    /// <summary>
    /// Rejects a snapshot that belongs to a different table. The Delta table id is in every version's
    /// <c>metaData</c> and never changes, so this is exact — and the failure it prevents is silent: another
    /// table's snapshot has its own active set, so every file ordinal, path and row-id range computed from it
    /// would address the wrong thing without anything looking wrong.
    /// </summary>
    private void RequireSnapshotOfThisTable(Snapshot.Snapshot snapshot, string paramName)
    {
        string mine = CurrentSnapshot.Metadata.Id;
        string theirs = snapshot.Metadata.Id;
        if (!string.Equals(mine, theirs, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"The snapshot belongs to Delta table '{theirs}', but this is table '{mine}'. Its active "
                + "file set is a different one, so every path, ordinal and row-id range derived from it "
                + "would address the wrong file.",
                paramName);
        }
    }

    /// <summary>
    /// Runs the optimistic-concurrency commit loop for <paramref name="transaction"/>. A DELETE reads
    /// exactly the files it removes, so the removed paths are both the read-set (concurrentDeleteRead)
    /// and the planned removes (delete/delete).
    /// </summary>
    internal async ValueTask<long> CommitTransactionAsync(
        DeltaTransaction transaction, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();

        var baseSnapshot = transaction.BaseSnapshot;
        // StageActions takes raw actions with no entry check of its own, so the transaction is gated here too:
        // on the table it is based on, and on any metaData it stages.
        EnsureUniversalFormatMaintained(baseSnapshot.Metadata.Configuration, _options);
        EnsureUniversalFormatMaintained(transaction.DataActions, _options);
        EnsureNoInvalidIsolationLevelIntroduced(baseSnapshot, transaction.DataActions);
        EnsureNoFeaturePropertiesIntroduced(baseSnapshot, transaction.DataActions);
        transaction.EnsureVoidColumnRules();

        // Every transactional operation is now rebase-safe under row tracking: a DELETE only edits deletion
        // vectors on EXISTING files (its re-add keeps that file's own baseRowId), or — when a file was
        // concurrently rewritten — remaps its rows by STABLE ROW ID onto the new files (Layer 3 B); an append
        // or an UPDATE's copy-on-write rewrite is a fresh (post-image) add whose baseRowId CommitOccAsync
        // re-derives against the advanced high-water mark on rebase. The full, partition-scoped and dynamic
        // overwrites are not stageable on a transaction, so nothing here reads the whole active-file set (the one
        // remaining non-rebase-safe case). A predicate overwrite is stageable because it is a predicate DELETE
        // plus an append, and both of those rebase.
        var reads = new ReadSet
        {
            // The files this transaction's own DML rewrites, plus the ones the HOST declared its scan read
            // (DeclareFilesRead). A NEW set when there are declared paths, so the union never mutates
            // transaction.RemovedPaths — the transaction goes on using it, and a merely-read path added to
            // it would be a file the transaction believes it removes.
            Files = UnionReadFiles(transaction),
            Predicates = transaction.ReadPredicates,
            // What the HOST declared it read (DeclareWholeTableRead), which the loop cannot infer — it never
            // saw the scan. Honoured at both isolation levels; see the method's own remarks for the proposal
            // that would narrow it and why it is not implemented.
            WholeTable = transaction.DeclaredWholeTableRead,
            // A staged functional-predicate DELETE/UPDATE: every concurrent add may match its condition.
            OpaquePredicate = transaction.HasOpaqueReadPredicate,
            // Domains a staged schema change was validated against (StageSchemaChange).
            Domains = new HashSet<string>(transaction.ReadDomains, StringComparer.Ordinal),
        };

        // The row-tracking high-water mark is emitted ONCE for the whole transaction, from the counter each
        // staged operation advanced. Per-operation marks are held back at staging time: several of them in one
        // version is malformed, and the last one written would win regardless of which reserved the most.
        var actions = transaction.DataActions;
        var required = transaction.AppTransactions;
        if ((transaction.NextRowId is { } nextRowId && nextRowId > baseSnapshot.RowIdHighWaterMark)
            || required.Count > 0)
        {
            var extended = new List<DeltaAction>(actions.Count + 1 + required.Count);
            extended.AddRange(actions);
            if (transaction.NextRowId is { } mark && mark > baseSnapshot.RowIdHighWaterMark)
                extended.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(mark));
            // The txn actions are emitted HERE rather than when required, so the precondition and the action
            // it guards come from one source and cannot drift apart.
            long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            foreach (var r in required)
                extended.Add(new TransactionId { AppId = r.AppId, Version = r.Version, LastUpdated = now });
            actions = extended;
        }

        // A host may stage a `domainMetadata` of its own through StageActions, and declaring the feature is
        // not something it can reasonably do from out there: it would have to stage a protocol action too
        // and get the legacy-feature enumeration right. So the transaction declares it, exactly as it
        // already supplies the row-tracking high-water mark and the txn actions above — a transaction's
        // staged actions have never been committed strictly verbatim.
        //
        // A host that staged its OWN protocol action is making a deliberate statement this must not
        // silently rewrite — but not rewriting it is a different thing from not checking it. If that
        // protocol does not declare the feature, the commit would produce exactly the malformed table
        // this declaration exists to prevent, so it is refused rather than written: the reference
        // implementation refuses the same commit for the same reason, and a host cannot fix what it is
        // never told about.
        if (actions.Any(static a => a is DomainMetadata))
        {
            if (actions.FirstOrDefault(static a => a is ProtocolAction) is ProtocolAction staged)
            {
                RequireDomainMetadataDeclared(staged, actions);
            }
            else
            {
                var declared = new List<DeltaAction>(actions.Count + 1);
                AddDomainMetadataDeclaration(declared, baseSnapshot.Protocol);
                declared.AddRange(actions);
                actions = declared;
            }
        }

        var (filled, insertFillIn) = await FillInChangeDataAsync(transaction, actions, cancellationToken)
            .ConfigureAwait(false);
        actions = filled;
        if (transaction.CoveredInsertChanges.Count > 0)
        {
            // An operation's own change files with insert rows in them (a MERGE's, #732) carry the ids the adds give
            // those rows, so a rebase that moves an add's baseRowId rewrites them, as it rewrites the fill-in's.
            var committed = WithStagedMetadata(transaction.BaseSnapshot, actions);
            if (DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(committed.Metadata.Configuration))
            {
                insertFillIn ??= new InsertChangeDataFillIn(this, committed, transaction.Written);
                foreach (var covered in transaction.CoveredInsertChanges)
                    insertFillIn.RecordCovered(covered.Adds, covered.RowCounts, covered.Files);
            }
        }

        return await CommitOccAsync(
            baseSnapshot, actions, reads,
            transaction.IsolationLevel, transaction.EffectiveOperation, rebaseSafe: true,
            cancellationToken,
            rowLevelDeletes: transaction.DvEdits,
            appTransactions: required,
            // Keep recording through the commit: a rebase attempt writes deletion vectors of its own, and an
            // attempt that then loses the conflict check leaves them behind exactly as a staging call would.
            written: transaction.Written,
            // The host's claim, passed through verbatim. NOT derived from `reads` above: a transaction
            // records the reads made THROUGH it, and a host that scanned the table itself and staged the
            // result made one this library never saw.
            isBlindAppend: transaction.EffectiveIsBlindAppend,
            insertFillIn: insertFillIn,
            commitProperties: transaction.CommitProperties,
            operationMetrics: transaction.OperationMetricsFor,
            operationParameters: transaction.OperationParametersFor(actions)).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes change rows for the staged operations that wrote none of their own, when the commit would
    /// otherwise lose them from the feed (#530).
    ///
    /// <para>A reader takes a version's <c>cdc</c> actions as the whole of its change feed whenever it has any,
    /// and infers from <c>add</c>/<c>remove</c> only when it has none. One operation per commit, as Spark and
    /// delta-rs write, never mixes the two; a transaction can. So once anything in it writes a change file (a
    /// computed DELETE or UPDATE, a copy-on-write staged delete,
    /// <see cref="DeltaTransaction.StageChangeDataAsync"/>, a raw <c>cdc</c> action), each staged append
    /// becomes <c>insert</c> rows and each staged deletion-vector delete <c>delete</c> rows, unless its staging
    /// call said the host covers it. A commit with no change file writes none and stays inferred, which is what
    /// one operation's commit does.</para>
    ///
    /// <para>Coverage is per staged operation, not per row: rows a host stages for some statement cannot be
    /// matched against what changed.</para>
    /// </summary>
    private async ValueTask<(IReadOnlyList<DeltaAction> Actions, InsertChangeDataFillIn? InsertFillIn)>
        FillInChangeDataAsync(
            DeltaTransaction transaction, IReadOnlyList<DeltaAction> actions, CancellationToken cancellationToken)
    {
        if (transaction.UncoveredAppends.Count == 0 && transaction.UncoveredVectorDeletes.Count == 0)
            return (actions, null);
        // The rows are read and written under the table as this commit publishes it (#534): an append staged
        // beside a schema change was written under the NEW schema, and the base would drop a column it added.
        var snapshot = WithStagedMetadata(transaction.BaseSnapshot, actions);
        if (!DeltaLake.ChangeDataFeed.CdfConfig.IsEnabled(snapshot.Metadata.Configuration)
            || !actions.Any(static a => a is CdcFile))
        {
            return (actions, null);
        }

        var filled = new List<DeltaAction>(actions);
        var written = transaction.Written;

        if (transaction.UncoveredVectorDeletes.Count > 0)
        {
            // Read from the BASE file: the rows a vector newly hides are the same rows wherever a rebase moves
            // them (a concurrent compaction remaps them by stable id), so these files never need rewriting.
            var byPath = ActiveFilesByPath(snapshot);
            foreach (var edit in transaction.UncoveredVectorDeletes)
            {
                filled.AddRange(await WriteVectorDeleteChangeDataAsync(
                    snapshot, byPath[edit.Path], edit.NewlyDeletedRows, cancellationToken, written)
                    .ConfigureAwait(false));
            }
        }

        InsertChangeDataFillIn? insertFillIn = null;
        if (transaction.UncoveredAppends.Count > 0)
        {
            bool rowTracking = DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(snapshot.Metadata.Configuration);
            insertFillIn = rowTracking ? new InsertChangeDataFillIn(this, snapshot, written) : null;
            foreach (var add in transaction.UncoveredAppends)
            {
                var files = await WriteInsertChangeDataAsync(snapshot, add, cancellationToken, written)
                    .ConfigureAwait(false);
                filled.AddRange(files);
                insertFillIn?.Record(add, files);
            }
        }

        return (filled, insertFillIn);
    }

    /// <summary>
    /// <paramref name="snapshot"/> with the <c>metaData</c> and <c>protocol</c> that <paramref name="actions"/>
    /// stage, if any: the schema, column mapping and features of the version the commit writes. Only those
    /// change; the active files are still the base's.
    /// </summary>
    internal static Snapshot.Snapshot WithStagedMetadata(
        Snapshot.Snapshot snapshot, IReadOnlyList<DeltaAction> actions)
    {
        var metadata = actions.OfType<MetadataAction>().LastOrDefault();
        var protocol = actions.OfType<ProtocolAction>().LastOrDefault();
        if (metadata is null && protocol is null)
            return snapshot;

        var schema = metadata is null ? snapshot.Schema : DeltaSchemaSerializer.Parse(metadata.SchemaString);
        return new Snapshot.Snapshot
        {
            Version = snapshot.Version,
            Metadata = metadata ?? snapshot.Metadata,
            Protocol = protocol ?? snapshot.Protocol,
            Schema = schema,
            ArrowSchema = metadata is null ? snapshot.ArrowSchema : SchemaConverter.ToArrowSchema(schema),
            ActiveFiles = snapshot.ActiveFiles,
            AppTransactions = snapshot.AppTransactions,
            DomainMetadata = snapshot.DomainMetadata,
            Tombstones = snapshot.Tombstones,
            InCommitTimestamp = snapshot.InCommitTimestamp,
            RowIdHighWaterMark = snapshot.RowIdHighWaterMark,
            // Same version, same log file: a refresh from this snapshot can still check the log it came from.
            LogAnchor = snapshot.LogAnchor,
        };
    }

    /// <summary>
    /// The <c>insert</c> change files a transaction's fill-in wrote for its appends on a row-tracking table, kept
    /// so a rebase can write them again. Each row's id is its add's <c>baseRowId</c> plus its position, and a
    /// rebase re-derives that <c>baseRowId</c> against the advanced high-water mark
    /// (<see cref="RebaseRowTrackingAddIds"/>), so files written for the old one would name ids the commit no
    /// longer assigns. A change file is the only place a change row's identity lives (a <c>cdc</c> action has
    /// no <c>baseRowId</c> to shift), so it is rewritten rather than adjusted.
    ///
    /// <para>It also carries the change files a MERGE wrote its inserted rows into beside its other change rows
    /// (#732, <see cref="RecordCovered"/>). Those are rewritten whole, the insert rows' ids moved from each add's old
    /// range to its new one (<see cref="RewriteInsertRowIdsAsync"/>).</para>
    /// </summary>
    internal sealed class InsertChangeDataFillIn
    {
        private readonly DeltaTable _table;
        private readonly Snapshot.Snapshot _snapshot;
        private readonly WrittenFileLedger _written;
        // By add.path: the baseRowId the current files were written for, and the files.
        private readonly Dictionary<string, (long? BaseRowId, List<CdcFile> Files)> _byAdd =
            new(StringComparer.Ordinal);
        // Every fill-in file the STAGED actions carry. Each rebase starts again from those actions.
        private readonly HashSet<string> _stagedPaths = new(StringComparer.Ordinal);
        // An operation's own change files holding its appends' insert rows among other change rows (a MERGE's,
        // #732): by add.path, the baseRowId the files' ids were written for and the add's row count.
        private readonly List<(Dictionary<string, (long BaseRowId, long Rows)> Adds, List<CdcFile> Files)>
            _covered = new();

        public InsertChangeDataFillIn(DeltaTable table, Snapshot.Snapshot snapshot, WrittenFileLedger written)
        {
            _table = table;
            _snapshot = snapshot;
            _written = written;
        }

        public void Record(AddFile add, List<CdcFile> files)
        {
            _byAdd[add.Path] = (add.BaseRowId, files);
            foreach (var f in files)
                _stagedPaths.Add(f.Path);
        }

        /// <summary>
        /// Records change files an operation wrote itself, whose <c>insert</c> rows carry the ids
        /// <paramref name="adds"/> give them, each add holding the number of rows <paramref name="rowCounts"/> gives
        /// for its path (its statistics may record none). Other change rows share the files; their ids are
        /// materialized and do not move.
        /// </summary>
        public void RecordCovered(
            IReadOnlyList<AddFile> adds, IReadOnlyDictionary<string, long> rowCounts, IReadOnlyList<CdcFile> files)
        {
            var byPath = new Dictionary<string, (long BaseRowId, long Rows)>(StringComparer.Ordinal);
            foreach (var add in adds)
                byPath[add.Path] = (add.BaseRowId!.Value, rowCounts[add.Path]);
            _covered.Add((byPath, files.ToList()));
            foreach (var f in files)
                _stagedPaths.Add(f.Path);
        }

        /// <summary>
        /// Swaps the staged fill-in files in <paramref name="actions"/> for ones matching the ids the rebased
        /// adds now carry, writing new ones only for an add whose <c>baseRowId</c> moved since its files were
        /// last written. A superseded attempt's files are deleted at once: a commit that lands clears the
        /// ledger, which would otherwise forget them. They leave the ledger only after every replacement is
        /// written, so a write that fails part way leaves both old and new files for the abort to collect.
        /// </summary>
        public async ValueTask<IReadOnlyList<DeltaAction>> RebaseAsync(
            IReadOnlyList<DeltaAction> actions, CancellationToken cancellationToken)
        {
            var supersededPaths = new List<string>();
            foreach (var action in actions)
            {
                if (action is not AddFile add || !_byAdd.TryGetValue(add.Path, out var current)
                    || current.BaseRowId == add.BaseRowId)
                {
                    continue;
                }
                var replacement = await _table.WriteInsertChangeDataAsync(
                    _snapshot, add, cancellationToken, _written).ConfigureAwait(false);
                foreach (var f in current.Files)
                    supersededPaths.Add(DeltaPath.Decode(f.Path));
                _byAdd[add.Path] = (add.BaseRowId, replacement);
            }
            if (_covered.Count > 0)
            {
                var rebasedIds = new Dictionary<string, long>(StringComparer.Ordinal);
                foreach (var action in actions)
                {
                    if (action is AddFile { BaseRowId: { } baseRowId } add)
                        rebasedIds[add.Path] = baseRowId;
                }
                for (int i = 0; i < _covered.Count; i++)
                {
                    var (adds, files) = _covered[i];
                    var moves = new List<(long OldBase, long Rows, long NewBase)>(adds.Count);
                    var rebasedAdds = new Dictionary<string, (long BaseRowId, long Rows)>(StringComparer.Ordinal);
                    bool moved = false;
                    foreach (var entry in adds)
                    {
                        long newBase = rebasedIds.TryGetValue(entry.Key, out long id) ? id : entry.Value.BaseRowId;
                        moves.Add((entry.Value.BaseRowId, entry.Value.Rows, newBase));
                        rebasedAdds[entry.Key] = (newBase, entry.Value.Rows);
                        moved |= newBase != entry.Value.BaseRowId;
                    }
                    if (!moved)
                        continue;
                    var replacement = await _table.RewriteInsertRowIdsAsync(
                        _snapshot, files, moves, cancellationToken, _written).ConfigureAwait(false);
                    foreach (var f in files)
                        supersededPaths.Add(DeltaPath.Decode(f.Path));
                    _covered[i] = (rebasedAdds, replacement);
                }
            }
            if (supersededPaths.Count > 0)
            {
                var superseded = new WrittenFileLedger();
                foreach (string path in _written.TakeRecorded(supersededPaths))
                    superseded.Record(path);
                await _table.DeleteWrittenFilesAsync(superseded, cancellationToken).ConfigureAwait(false);
            }

            var result = new List<DeltaAction>(actions.Count);
            foreach (var action in actions)
            {
                if (action is CdcFile cdc && _stagedPaths.Contains(cdc.Path))
                    continue;
                result.Add(action);
            }
            foreach (var entry in _byAdd.Values)
                result.AddRange(entry.Files);
            foreach (var (_, files) in _covered)
                result.AddRange(files);
            return result;
        }
    }

    /// <summary>
    /// Deletes the files a transaction wrote and did not commit, then empties the ledger. The physical half of
    /// <see cref="DeltaTransaction.AbortAsync"/>.
    ///
    /// <para><b>Best-effort by construction.</b> A failed delete is swallowed: this runs on the failure and
    /// disposal paths, where an exception would replace the caller's REAL error with a cleanup error, and where
    /// leaving an orphan behind is merely the status quo — vacuum still collects it. The ledger is emptied
    /// either way, so a second abort (or a dispose after one) does not re-attempt.</para>
    ///
    /// <para>Deliberately does NOT <see cref="ThrowIfDisposed"/>: a host may dispose the table before the
    /// transaction, and refusing to clean up then would strand exactly the files this exists to collect. The
    /// filesystem handle outlives the disposed flag.</para>
    ///
    /// <para>An ALREADY-cancelled <paramref name="cancellationToken"/> does not skip the cleanup. Every caller
    /// arrives here from a failure path and can naturally be holding the token that just failed — and since a
    /// cancelled token makes each delete throw, which is then swallowed, honouring it would collect nothing
    /// while reporting success. A token cancelled while the loop RUNS does still stop the rest: that is a live
    /// instruction rather than a stale one.</para>
    /// </summary>
    /// <summary>
    /// Runs an AUTO-COMMITTING operation — one with no <see cref="DeltaTransaction"/> for a host to abort —
    /// and deletes the files it wrote if it does not reach a committed version. The auto-committing
    /// counterpart of <see cref="DeltaTransaction.AbortAsync"/>, and the reason a conflicting
    /// <c>UpdateAsync</c> or <c>CompactAsync</c> no longer leaves its output behind for VACUUM.
    ///
    /// <para>The ledger is emptied the instant a commit becomes durable (see
    /// <see cref="CommitOccAsync"/>), so whatever is still in it when the operation throws is uncommitted BY
    /// CONSTRUCTION — including when the throw came from post-commit work rather than from the commit. That
    /// is what makes catching everything safe here: this can never delete a file a committed <c>add</c>
    /// references.</para>
    ///
    /// <para>Covers the whole operation, not just its commit: a rewrite that fails half way through its files
    /// has written some of them, and those are as orphaned as a full set the commit refused.</para>
    /// </summary>
    private async ValueTask<T> CollectOnFailureAsync<T>(
        Func<WrittenFileLedger, ValueTask<T>> operation, CancellationToken cancellationToken)
    {
        var written = new WrittenFileLedger();
        try
        {
            return await operation(written).ConfigureAwait(false);
        }
        catch
        {
            await DeleteWrittenFilesAsync(written, cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// <see cref="TransactionLog.WriteCommitAsync"/> for the commit paths outside <see cref="LogCommitter"/>, which
    /// forgets <paramref name="written"/> when the outcome is unknown, as <see cref="LogCommitRequest.OnCommitOutcomeUnknown"/>
    /// does for the committer's: such a commit may have landed, and the version would then name those files (#1178).
    /// </summary>
    internal static async ValueTask WriteCommitForgettingOnUnknownAsync(
        TransactionLog log, long version, IReadOnlyList<DeltaAction> actions, WrittenFileLedger? written,
        CancellationToken cancellationToken)
    {
        try
        {
            await log.WriteCommitAsync(version, actions, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (TransactionLog.LeavesOutcomeUnknown(ex))
        {
            written?.Clear();
            throw;
        }
    }

    internal async ValueTask DeleteWrittenFilesAsync(
        WrittenFileLedger written, CancellationToken cancellationToken)
    {
        var token = cancellationToken.IsCancellationRequested ? CancellationToken.None : cancellationToken;

        foreach (string path in written.Paths)
        {
            try
            {
                await _fs.DeleteAsync(path, token).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Orphans are the status quo; losing the exception that got us here would not be.
            }
        }

        written.Clear();
    }

    /// <summary>
    /// Re-validates the transaction's app-transaction preconditions against the base version plus everything
    /// that landed since. Run once before the first attempt and again before every retry — a precondition is
    /// a fact about the table, not staged output, so it has to be re-asked each time the table moves.
    ///
    /// <para>Throws <see cref="AppTransactionPreconditionException"/> — an
    /// <see cref="InvalidOperationException"/>, deliberately NOT a
    /// <see cref="DeltaConflictException"/>: the commit loop retries the latter, and no amount of retrying
    /// makes an already-committed batch un-commit. A producer told "conflict" would keep trying to write a
    /// batch the table already holds.</para>
    ///
    /// <para>Each requirement is judged on its own and the first failure aborts the whole commit. That is the
    /// only available answer when a transaction names several appIds whose preconditions disagree: a commit is
    /// atomic, so it cannot apply the ones that hold — and committing anyway would REGRESS the recorded
    /// version of an appId that had already advanced, since a snapshot reconciles <c>txn</c> actions
    /// last-wins rather than by maximum.</para>
    /// </summary>
    private static void ValidateAppTransactions(
        IReadOnlyList<DeltaTransaction.AppTransactionRequirement> required,
        Snapshot.Snapshot baseSnapshot,
        IReadOnlyList<(long Version, IReadOnlyList<DeltaAction> Actions)>? concurrent)
    {
        foreach (var r in required)
        {
            if (r.Precondition.Kind == AppTransactionPreconditionKind.None)
                continue; // no precondition — write unconditionally

            // The base version's record, overridden by any concurrent commit that moved it. Reading the
            // concurrent commits directly avoids materializing a whole snapshot just to answer this.
            long? current = baseSnapshot.AppTransactions.TryGetValue(r.AppId, out var recorded)
                ? recorded.Version
                : null;
            if (concurrent is not null)
            {
                foreach (var (_, actions) in concurrent)
                {
                    foreach (var action in actions)
                    {
                        if (action is TransactionId txn
                            && string.Equals(txn.AppId, r.AppId, StringComparison.Ordinal))
                        {
                            current = txn.Version;
                        }
                    }
                }
            }

            // One rule per kind, defined on the precondition itself so this check and the pre-commit
            // DeltaTransaction.IsAppTransactionApplied cannot answer differently.
            if (!r.Precondition.Holds(current, r.Version))
            {
                throw new AppTransactionPreconditionException(
                    $"App transaction precondition failed for '{r.AppId}': expected the table to record "
                    + r.Precondition.Describe()
                    + ", but it records "
                    + (current is { } c ? c.ToString() : "no transaction at all")
                    + $". Version {r.Version} was NOT committed. This is not a conflict to retry — retrying "
                    + "cannot make an already-committed batch un-commit; re-read the recorded version and "
                    + "decide whether this batch still needs writing.",
                    r.AppId, r.Version, r.Precondition, current);
            }
        }
    }

    /// <summary>
    /// The read-set's file half: what the transaction rewrites, unioned with what its host declared it read.
    /// Returns the transaction's own removed-path set unchanged when nothing was declared — the common case,
    /// and one copy fewer — and a fresh set otherwise, so the union is never written back into the
    /// transaction's own state.
    ///
    /// <para>Sharing the object is safe now that the delete/delete check reads removed paths off the ACTIONS
    /// rather than taking a parallel set: there is no longer a second parameter this one could contradict.</para>
    /// </summary>
    private static ISet<string> UnionReadFiles(DeltaTransaction transaction)
    {
        if (transaction.DeclaredReadPaths.Count == 0)
            return transaction.RemovedPaths;

        var union = new HashSet<string>(transaction.RemovedPaths, StringComparer.Ordinal);
        union.UnionWith(transaction.DeclaredReadPaths);
        return union;
    }

    /// <summary>
    /// The optimistic-concurrency commit loop shared by the transactional path, the auto-committing
    /// <see cref="DeleteAsync(Expressions.Predicate, CancellationToken)"/>, and single-shot appends. Attempts the commit at the version after
    /// <paramref name="baseSnapshot"/>; on a collision it reads the intervening commits, runs the
    /// <see cref="ConflictChecker"/> against <paramref name="reads"/> and the removes it reads off
    /// <paramref name="dataActions"/>, and either aborts (a real conflict) or — when
    /// <paramref name="rebaseSafe"/> — rebases onto the latest version and retries. A no-conflict rebase
    /// re-commits the staged actions verbatim, valid precisely because nothing the commit read or removed
    /// was touched.
    ///
    /// <para><paramref name="rebaseSafe"/> is <c>false</c> when the staged actions embed the attempted
    /// version — row tracking's <c>baseRowId</c> / <c>defaultRowCommitVersion</c> would be wrong after a
    /// rebase — so such a commit succeeds only uncontended and otherwise aborts rather than corrupt.</para>
    ///
    /// <para>The loop itself is <see cref="LogCommitter"/>, in the log layer. What stays here is what only
    /// the table can supply: the two rebases that re-derive version-coupled actions
    /// (<see cref="OccRebaseHandler"/>), the app-transaction preconditions, and the ledger of files a losing
    /// attempt leaves behind.</para>
    ///
    /// <para><paramref name="restoring"/> is set by <see cref="RestoreAsync(long, RestoreOptions?, CancellationToken, CommitProperties?)"/>
    /// alone. It is not read off <paramref name="operation"/>, which a transaction's caller chooses.</para>
    /// </summary>
    internal async ValueTask<long> CommitOccAsync(
        Snapshot.Snapshot baseSnapshot,
        IReadOnlyList<DeltaAction> dataActions,
        ReadSet reads,
        IsolationLevel isolationLevel,
        string operation,
        bool rebaseSafe,
        CancellationToken cancellationToken,
        IReadOnlyList<DeleteDvEdit>? rowLevelDeletes = null,
        IReadOnlyList<DeltaTransaction.AppTransactionRequirement>? appTransactions = null,
        WrittenFileLedger? written = null,
        bool? isBlindAppend = null,
        ICommitRebaseHandler? rebase = null,
        InsertChangeDataFillIn? insertFillIn = null,
        CommitProperties? commitProperties = null,
        Func<IReadOnlyList<DeltaAction>, IReadOnlyDictionary<string, string>?>? operationMetrics = null,
        IReadOnlyDictionary<string, string>? operationParameters = null,
        bool restoring = false)
    {
        ThrowIfDisposed();
        // Every operation that commits through this loop is checked here, as delta-spark checks every commit:
        // the transaction, DELETE, UPDATE, MERGE, OPTIMIZE, the metadata-only changes and RESTORE. An auto-committing
        // operation's files are collected when this throws (CollectOnFailureAsync), and a transaction's on abort.
        EnsureNoProtocolDowngrade(baseSnapshot, dataActions);
        CommitSchemaValidation.EnsureNoVoidPartitionIntroduced(
            baseSnapshot.Schema, baseSnapshot.Metadata.PartitionColumns, dataActions);
        // From RestoreAsync's flag, not the operation name: a transaction's caller can name its commit "RESTORE".
        EnsureIcebergCompatHolds(baseSnapshot, dataActions, altersTable: !restoring);

        bool rowLevel = rowLevelDeletes is { Count: > 0 };
        // Against the protocol this commit PUBLISHES, which a staged upgrade can make differ from the base's.
        var stagedProtocol = dataActions.OfType<ProtocolAction>().LastOrDefault();
        bool assignRowIds = DeltaLake.RowTracking.RowTrackingConfig.IsSupported(
            stagedProtocol ?? baseSnapshot.Protocol);
        if (assignRowIds)
        {
            var assigned = AssignMissingRowIds(dataActions, baseSnapshot);
            // The mark rides a domainMetadata action, which the staged protocol must then declare.
            if (!ReferenceEquals(assigned, dataActions) && stagedProtocol is not null)
                RequireDomainMetadataDeclared(stagedProtocol, assigned);
            dataActions = assigned;
        }

        var result = await _committer.CommitAsync(
            new LogCommitRequest
            {
                BaseSnapshot = baseSnapshot,
                Actions = dataActions,
                Reads = reads,
                Isolation = isolationLevel,
                Operation = operation,
                RebaseSafe = rebaseSafe,
                // Only the version-coupled commits need one. A plain append or a metadata change means the
                // same thing at whatever version it lands on, so it is re-committed verbatim.
                //
                // A caller may supply its own instead: OPTIMIZE's adds are version-coupled in a DIFFERENT
                // way from a write's (they carry dataChange=false and a defaultRowCommitVersion inherited
                // from their sources, neither of which OccRebaseHandler's rule fits), so it brings a
                // handler of its own rather than bend this one to two shapes.
                Rebase = rebase ?? (rowLevel || assignRowIds
                    ? new OccRebaseHandler(this, rowLevelDeletes, assignRowIds, written, insertFillIn)
                    : null),
                Precondition = appTransactions is { Count: > 0 }
                    ? (snapshot, concurrent) =>
                        ValidateAppTransactions(appTransactions, snapshot, concurrent)
                    : null,
                OnCommitDurable = written is null ? null : written.Clear,
                // Kept for VACUUM rather than deleted: the version may name them (#1178).
                OnCommitOutcomeUnknown = written is null ? null : written.Clear,
                IsBlindAppend = isBlindAppend,
                CommitProperties = commitProperties,
                OperationMetrics = operationMetrics,
                OperationParameters = operationParameters,
                // Checkpoint here too. This line used to be `false`, with a comment calling it "an
                // accident of where the call happened to sit rather than a decision" — see #86.
                //
                // This loop carries the transaction commit, both DELETE paths (deletion-vector and
                // copy-on-write), UpdateAsync, UpdateRowsAsync, and the blind append. Opting out here meant
                // a table written through anything but a plain batch append never got a checkpoint, and so
                // never published a `_last_checkpoint` either. Three consequences, compounding: every open
                // replays the log from v0; foreign readers get no resume hint; and commits accumulate
                // without bound, because log cleanup is defined in terms of what a checkpoint subsumes, so
                // with no checkpoint nothing can ever be reclaimed.
                //
                // OPTIMIZE and the metadata-only changes come through here TOO now (#109), so they get
                // this check rather than the standalone one they used to call. What still commits outside
                // the committer, and so does its own post-commit work in AfterCommitAsync, is the
                // overwrite family, table creation, and VACUUM's two bookend commits.
                //
                // No new mechanism — the condition (interval reached, writer present) and the ordering
                // (after the post-commit snapshot refresh, from the refreshed snapshot) are LogCommitter's
                // own, identical to the batch write path that already sets this. LogCommitRequest's default
                // is already true; this stops opting out.
                WriteCheckpointOnInterval = true,
                // Incremental: this handle's snapshot is usually newer than the transaction's base, so
                // refreshing from it replays fewer versions for the same result. But not always: RESTORE commits
                // on a base it brought up to date itself, from the checkpoint when log cleanup removed commits
                // after this handle's version, and refreshing from the handle would then replay across that gap
                // and throw after a durable commit (#698 review). So from whichever is newer.
                RefreshFrom = CurrentSnapshot.Version >= baseSnapshot.Version ? CurrentSnapshot : baseSnapshot,
            },
            cancellationToken).ConfigureAwait(false);

        // Only on a real commit. An empty action list is a no-op that returns the BASE version, and
        // assigning its snapshot would walk this handle backwards to a version it has already moved past.
        if (result.Committed)
            _currentSnapshot = result.Snapshot;
        return result.Version;
    }

    /// <summary>
    /// The table's half of the commit loop: re-derives the actions whose CONTENT is coupled to the version
    /// they land at, on each collision, before the conflict checker delivers its verdict.
    ///
    /// <para>Two mechanisms, and a commit may need either or both:</para>
    /// <list type="number">
    /// <item><b>Row-level delete resolution</b> — rebase each staged delete's deletion vector onto the
    /// file's current one (union the rows), or remap its rows by stable id onto the file a concurrent
    /// rewrite produced. The paths it reconciles come back as
    /// <see cref="CommitRebase.RowLevelResolvedPaths"/>, which is what stops the checker from judging them
    /// again at file granularity.</item>
    /// <item><b>Row-tracking id rebase</b> — re-derive post-image <c>baseRowId</c>s against the advanced
    /// high-water mark, because a concurrent commit may have consumed the id range this one reserved.</item>
    /// </list>
    ///
    /// <para>Stateful across retries by necessity: <see cref="_priorResolvedPaths"/> carries the files the
    /// PREVIOUS resolution re-touched, which is the only way the next pass recognises a remap's vectors —
    /// written onto a concurrent rewrite's output — as this operation's own.</para>
    /// </summary>
    private sealed class OccRebaseHandler : ICommitRebaseHandler
    {
        private readonly DeltaTable _table;
        private readonly IReadOnlyList<DeleteDvEdit>? _rowLevelDeletes;
        private readonly bool _assignRowIds;
        private readonly WrittenFileLedger? _written;
        private readonly InsertChangeDataFillIn? _insertFillIn;
        private ISet<string>? _priorResolvedPaths;

        public OccRebaseHandler(
            DeltaTable table,
            IReadOnlyList<DeleteDvEdit>? rowLevelDeletes,
            bool assignRowIds,
            WrittenFileLedger? written,
            InsertChangeDataFillIn? insertFillIn = null)
        {
            _table = table;
            _rowLevelDeletes = rowLevelDeletes;
            _assignRowIds = assignRowIds;
            _written = written;
            _insertFillIn = insertFillIn;
        }

        private bool RowLevel => _rowLevelDeletes is { Count: > 0 };

        /// <summary>
        /// Both mechanisms need the newest table STATE, not just its version: the union reads the
        /// concurrent files' current deletion vectors, and the id rebase reads the advanced high-water mark.
        /// </summary>
        public bool NeedsLatestSnapshot => true;

        public async ValueTask<CommitRebase> RebaseAsync(
            CommitRebaseContext context, CancellationToken cancellationToken)
        {
            // Always from the ORIGINAL staged actions, never from a prior rebase, so each retry rebases the
            // stable staged work onto whatever the newest snapshot holds.
            var actions = context.StagedActions;
            ISet<string>? resolvedPaths = null;

            if (RowLevel)
            {
                // The vectors the LAST attempt named for the files this delete touches are about to be
                // replaced by the resolution below, so this is the moment they become garbage — and the only
                // moment anything knows it. Collect them now; a commit that eventually SUCCEEDS clears the
                // ledger wholesale and would otherwise forget every losing attempt's.
                await _table.CollectSupersededVectorsAsync(
                    context.AttemptedActions, _rowLevelDeletes!, _priorResolvedPaths, _written,
                    cancellationToken).ConfigureAwait(false);

                // A null result is a genuine conflict — the same row was deleted concurrently, or the file
                // was rewritten away such that a row cannot be remapped.
                var resolution = await _table.ResolveRowLevelDeletesAsync(
                    context.BaseSnapshot, context.LatestSnapshot!, context.StagedActions,
                    _rowLevelDeletes!, cancellationToken, _written).ConfigureAwait(false);
                if (resolution is null)
                    throw new DeltaConflictException(
                        DeltaTableErrorCodes.RowLevelConflict,
                        "A concurrent commit deleted a row this delete also removed, or rewrote a file "
                        + "it targeted such that a row cannot be remapped; the delete conflicts at row "
                        + "level and must be retried.");

                actions = resolution.Value.Actions;
                resolvedPaths = resolution.Value.ResolvedPaths;
                // Carried to the NEXT retry: a remap writes vectors on files that are not in this delete's
                // own edit list (the concurrent rewrite's output), so without this the next supersede pass
                // would not recognise them as ours. Recorded BEFORE the isolation-level check below —
                // this is about provenance, not about what the checker is allowed to forgive.
                _priorResolvedPaths = resolvedPaths;

                // Under Serializable, commit order IS the logical order: a concurrent commit that CHANGED
                // DATA in a file this delete read may not be reconciled away, however disjoint the rows —
                // that is the interleaving the stricter level exists to forbid, and the level's own rule
                // (IsolationLevel) is that a dataChange=true remove of a file we read conflicts at BOTH
                // levels. So the reconciliation survives here only where the concurrent commit did not
                // change data: a compaction's dataChange=false rewrite rearranges bytes without changing
                // which rows the table contains, so remapping our rows onto the new file admits no
                // interleaving the level forbids. The data change is traced through every rewrite the
                // file went through, and a resolution none of whose files changed data is kept whole, so
                // a delete whose files nobody touched still rebases and lands.
                if (context.Isolation == IsolationLevel.Serializable)
                    EnsureNoDataChangeInResolvedLineage(resolvedPaths, context.Concurrent);
            }

            // Re-derive row-tracking post-image ids against the snapshot we now land on (a concurrent commit
            // may have consumed row-id space). No-op for the row-level delete's own re-adds — they keep
            // their existing baseRowId (excluded by resolvedPaths / base-active membership).
            if (_assignRowIds)
            {
                actions = RebaseRowTrackingAddIds(
                    actions, context.BaseSnapshot, context.LatestSnapshot!,
                    context.NextAttemptVersion, resolvedPaths);

                // The fill-in's insert rows carry those ids, so they follow them.
                if (_insertFillIn is not null)
                    actions = await _insertFillIn.RebaseAsync(actions, cancellationToken).ConfigureAwait(false);
            }

            return new CommitRebase(actions, resolvedPaths);
        }
    }

    /// <summary>
    /// Deletes the deletion vectors a rebase is about to make garbage: the ones
    /// <paramref name="supersededActions"/> names for the files this delete touched, which the resolution
    /// that follows replaces with vectors computed against the newer snapshot.
    ///
    /// <para>Without this they leak on SUCCESS specifically. A losing attempt's vectors stay in the ledger,
    /// and the commit that eventually lands empties it wholesale — correctly, to protect the winning
    /// attempt's files, and in doing so it forgets every earlier attempt's. (A run that ultimately FAILS
    /// needs none of this: the ledger still holds them and the abort collects them.)</para>
    ///
    /// <para><b>Why this is the delicate one.</b> Every other cleanup in the library deletes by provenance —
    /// what its own writers just created. This one reads paths out of ACTIONS, and it does so standing next to
    /// vectors that are emphatically live: the union arm builds its replacement from
    /// <c>latestAdd.DeletionVector</c>, the CONCURRENT writer's committed vector, and a remap's targets are
    /// files someone else just wrote. Two filters keep it honest, and both are necessary:</para>
    /// <list type="number">
    /// <item>only adds whose PATH this operation reconciled — its own <see cref="DeleteDvEdit"/> paths, plus
    /// the previous resolution's <paramref name="priorResolvedPaths"/> for the remap arm. This is what keeps a
    /// staged append's born-deleted vector out: that file is not in the base snapshot and not a remap target,
    /// its add survives the resolution untouched, and the commit still needs it.</item>
    /// <item>only paths the LEDGER still holds. The ledger names what this operation's own writers created and
    /// is emptied the instant a commit becomes durable, so surviving that filter proves a vector is both ours
    /// and uncommitted — including in the case where the commit landed and threw afterwards, which reaches
    /// this code with an empty ledger and therefore deletes nothing.</item>
    /// </list>
    /// </summary>
    private async ValueTask CollectSupersededVectorsAsync(
        IReadOnlyList<DeltaAction> supersededActions,
        IReadOnlyList<DeleteDvEdit> dvEdits,
        ISet<string>? priorResolvedPaths,
        WrittenFileLedger? written,
        CancellationToken cancellationToken)
    {
        if (written is null)
            return;

        var reconciled = new HashSet<string>(StringComparer.Ordinal);
        foreach (var edit in dvEdits)
            reconciled.Add(edit.Path);
        if (priorResolvedPaths is not null)
            reconciled.UnionWith(priorResolvedPaths);

        var candidates = new List<string>();
        foreach (var action in supersededActions)
        {
            if (action is AddFile add
                && reconciled.Contains(add.Path)
                && add.DeletionVector is { } dv
                && DeletionVectors.DeletionVectorPath.GetRelativePath(dv) is { } path)
            {
                candidates.Add(path);
            }
        }

        if (candidates.Count == 0)
            return;

        // TakeRecorded applies filter (2) and hands back only what was ours-and-uncommitted; routing the
        // result through the shared deleter keeps the best-effort and cancelled-token semantics identical to
        // every other cleanup path.
        var superseded = new WrittenFileLedger();
        foreach (string path in written.TakeRecorded(candidates))
            superseded.Record(path);
        await DeleteWrittenFilesAsync(superseded, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Refuses a row-level resolution that <see cref="IsolationLevel.Serializable"/> does not admit: one whose
    /// files saw a <c>dataChange=true</c> add or remove anywhere in their lineage through the concurrent commits.
    ///
    /// <para>Row-level reconciliation has two mechanisms, and the isolation level bounds them differently.
    /// The DV union reconciles a concurrent DELETE — a <c>dataChange=true</c> remove/re-add of a file this
    /// transaction read — which is a conflict at both levels, so under Serializable it must not be silenced.
    /// The remap across a rewrite reconciles a COMPACTION, whose removes and adds carry
    /// <c>dataChange=false</c>: contents unchanged, only rearranged, which the conflict checker already
    /// exempts from read conflicts at both levels. Relocating rows across it admits no non-serializable
    /// interleaving, so it survives here. A copy-on-write UPDATE's rewrite changes data and is refused.</para>
    ///
    /// <para>Gating the resolution as a whole (one bool for both mechanisms) would abort the compaction case
    /// too, which no reading of the level requires.</para>
    ///
    /// <para>The file a remap lands on can sit behind more than one rewrite, so a data change is carried
    /// FORWARD through the commits, oldest first: a path a commit adds or removes with <c>dataChange=true</c>
    /// is tainted, and a <c>dataChange=false</c> rewrite of a tainted path taints every file it adds. A
    /// compaction followed by an UPDATE then taints the UPDATE's output (its own add), and an UPDATE followed
    /// by a compaction taints the compaction's. Every output of such a rewrite is tainted, not only the ones
    /// the tainted input fed, because a commit does not record which input became which output; that can only
    /// add conflicts. The buffered path's <see cref="CheckLogicalRebaseAsync"/> traces the same lineage
    /// backwards from the files it modifies.</para>
    ///
    /// <para>This throws rather than dropping the tainted paths from the resolved set and leaving the verdict to
    /// the conflict checker: the checker judges each concurrent commit against this transaction's read set and
    /// removes, and neither names the file a remap landed on, so a data change that reached it only through an
    /// earlier rewrite would pass. An untainted resolution is returned whole, so a delete whose files nobody
    /// changed still rebases and lands.</para>
    /// </summary>
    private static void EnsureNoDataChangeInResolvedLineage(
        ISet<string> resolvedPaths,
        IReadOnlyList<(long Version, IReadOnlyList<DeltaAction> Actions)> concurrent)
    {
        var tainted = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (version, actions) in concurrent)
        {
            bool rewritesTainted = false;
            foreach (var action in actions)
            {
                string? changed = action switch
                {
                    AddFile { DataChange: true } add => add.Path,
                    RemoveFile { DataChange: true } remove => remove.Path,
                    _ => null,
                };
                if (changed is not null)
                {
                    if (resolvedPaths.Contains(changed))
                        throw SerializableRowLevelConflict(version, changed);
                    tainted.Add(changed);
                }
                else if (action is RemoveFile { DataChange: false } input && tainted.Contains(input.Path))
                {
                    rewritesTainted = true;
                }
            }
            if (rewritesTainted)
            {
                foreach (var action in actions)
                {
                    if (action is AddFile { DataChange: false } output)
                    {
                        if (resolvedPaths.Contains(output.Path))
                            throw SerializableRowLevelConflict(version, output.Path);
                        tainted.Add(output.Path);
                    }
                }
            }
        }
    }

    /// <summary>
    /// Row-level DELETE/DELETE reconciliation (Databricks row-level concurrency, and beyond): rebase a losing
    /// delete onto the winner so two writers touching DISJOINT rows of the same data both land, instead of the
    /// second aborting at file granularity. Each file this delete touched is reconciled by one of two
    /// mechanisms, chosen by whether the file survived the concurrent commits:
    /// <list type="bullet">
    /// <item><b>DV union</b> — the file is still active in <paramref name="latestSnapshot"/>: rebuild its
    /// <see cref="RemoveFile"/>/<see cref="AddFile"/> pair against the file's CURRENT state, unioning the rows
    /// this delete removed into the file's current deletion vector (DV positions are stable across a
    /// concurrent DV-delete, so no row tracking is needed).</item>
    /// <item><b>Remap across a rewrite</b> (<see cref="RemapRowLevelDeletesAsync"/>) — the file was rewritten
    /// away by a concurrent compaction/UPDATE: relocate the deleted rows by STABLE ROW ID onto the new files
    /// (requires row tracking). Beyond Databricks, whose row-level concurrency still conflicts with a rewrite.</item>
    /// </list>
    /// Every other staged action (CDC files, a co-staged append) is preserved verbatim.
    ///
    /// <para>Returns <c>null</c> — a genuine conflict that must abort — when a row this delete removed was ALSO
    /// removed/updated by a concurrent commit (same-row conflict), or when a rewritten-away file's rows cannot
    /// be remapped (no row tracking, or a target row was concurrently deleted so its stable id is gone).</para>
    /// </summary>
    /// <param name="written">Records the rebased vectors this resolution writes. A rebase happens INSIDE the
    /// commit loop, so an attempt that then loses the conflict check has left its own <c>.bin</c> files behind —
    /// as much this transaction's orphans as anything it wrote at staging time.</param>
    private async ValueTask<(List<DeltaAction> Actions, ISet<string> ResolvedPaths)?>
        ResolveRowLevelDeletesAsync(
            Snapshot.Snapshot baseSnapshot,
            Snapshot.Snapshot latestSnapshot,
            IReadOnlyList<DeltaAction> originalActions,
            IReadOnlyList<DeleteDvEdit> dvEdits,
            CancellationToken cancellationToken,
            WrittenFileLedger? written)
    {
        // A valid table has at most one active file per path (a DV update removes the old reconciliation
        // key and adds a new one with the same path), so path is a sufficient lookup key here.
        var activeByPath = new Dictionary<string, AddFile>(StringComparer.Ordinal);
        foreach (var file in latestSnapshot.ActiveFiles.Values)
            activeByPath[file.Path] = file;

        var editedPaths = new HashSet<string>(StringComparer.Ordinal);
        foreach (var edit in dvEdits)
            editedPaths.Add(edit.Path);

        // Split this delete's edits: files still active reconcile by DV union; files rewritten away need the
        // stable-row-id remap (Layer 3 B), which requires row tracking. Without it a rewritten-away file is a
        // genuine, unresolvable conflict (the strict pre-existing behavior).
        var unionEdits = new List<DeleteDvEdit>();
        var remapEdits = new List<DeleteDvEdit>();
        foreach (var edit in dvEdits)
            (activeByPath.ContainsKey(edit.Path) ? unionEdits : remapEdits).Add(edit);

        if (remapEdits.Count > 0
            && !DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(latestSnapshot.Metadata.Configuration))
        {
            return null; // rewritten away, no stable ids to remap by
        }

        // Paths whose concurrent remove/re-add the checker must ignore: the source files we reconcile (both
        // union and remap), plus — added inside the remap — the NEW files it re-touches.
        var resolvedPaths = new HashSet<string>(editedPaths, StringComparer.Ordinal);

        // Keep everything except this delete's own remove/add of an edited file — those get rebuilt below.
        var result = new List<DeltaAction>();
        foreach (var action in originalActions)
        {
            if (action is RemoveFile remove && editedPaths.Contains(remove.Path))
                continue;
            if (action is AddFile add && editedPaths.Contains(add.Path))
                continue;
            result.Add(action);
        }

        var dvWriter = NewDeletionVectorWriter();

        foreach (var edit in unionEdits)
        {
            var latestAdd = activeByPath[edit.Path];

            var concurrentDeleted = latestAdd.DeletionVector is not null
                ? await _dvReader.ReadAsync(latestAdd.DeletionVector, cancellationToken).ConfigureAwait(false)
                : RoaringPositionBitmap.Empty;

            // If any row this delete removed is already deleted in the file's current DV, the same row was
            // deleted concurrently — a real row-level conflict.
            long[] ours = RoaringPositionBitmapBuilder.SortedDistinct(edit.NewlyDeletedRows);
            var added = new List<long>(ours.Length);
            var union = concurrentDeleted.Union(ours, added);
            if (added.Count != ours.Length)
                return null;

            // Before the vector is written: a failed or cancelled read of the row count must leave no
            // vector behind.
            // The union can hide every row even when neither delete alone did (each took part of the file), and a
            // delete that removed the file whole is rebuilt here too; either way the file goes whole (#737).
            var (hidesEveryRow, reAddStats) = await VectorReAddAsync(latestAdd, union, cancellationToken)
                .ConfigureAwait(false);

            result.Add(new RemoveFile
            {
                Path = latestAdd.Path,
                DeletionTimestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                DataChange = true,
                ExtendedFileMetadata = true,
                PartitionValues = latestAdd.PartitionValues,
                Size = latestAdd.Size,
                DeletionVector = latestAdd.DeletionVector,
                // A remove carries the row-tracking fields of the add it removes (spec; measured on Spark
                // 4.0.1, which populates both on every remove of a row-tracking table). They are what lets a
                // reader resolve the identity of rows that are only visible through the removed file — the
                // Change Data Feed's inferred "delete" rows, whose source carries no materialized column.
                BaseRowId = latestAdd.BaseRowId,
                DefaultRowCommitVersion = latestAdd.DefaultRowCommitVersion,
            });
            if (hidesEveryRow)
                continue;

            var unionDv = await dvWriter.CreateAsync(union, cancellationToken).ConfigureAwait(false);
            written?.RecordDeletionVector(unionDv);
            result.Add(latestAdd with
            {
                DeletionVector = unionDv,
                DataChange = true,
                Stats = reAddStats,
            });
        }

        if (remapEdits.Count > 0)
        {
            var remapped = await RemapRowLevelDeletesAsync(
                baseSnapshot, latestSnapshot, remapEdits, resolvedPaths, cancellationToken, written)
                .ConfigureAwait(false);
            if (remapped is null)
                return null;
            result.AddRange(remapped);
        }

        return (result, resolvedPaths);
    }

    /// <summary>
    /// Layer 3 (B): relocate a losing DELETE's row intents ACROSS a concurrent rewrite (compaction /
    /// copy-on-write UPDATE) by STABLE ROW ID, so a delete whose target file was rewritten away still lands
    /// instead of aborting. Requires row tracking — the rows are followed by their stable id, not position.
    ///
    /// <list type="number">
    /// <item>Resolve each target row's stable id + ORIGINAL commit version from the tombstoned source file
    /// (read at <paramref name="baseSnapshot"/>, where those rows still live un-deleted — the parquet
    /// survives until VACUUM). The target rows are identified by their absolute in-file positions
    /// (<see cref="DeleteDvEdit.NewlyDeletedRows"/>).</item>
    /// <item>Locate those stable ids in the NEW files (active in <paramref name="latestSnapshot"/> but not in
    /// the base) — compaction-shaped files (<c>dataChange=false</c>) first, early-exit once all are found. The
    /// row's commit version is the concurrent-modification discriminator: a relocated-untouched row keeps its
    /// ORIGINAL version (compaction and a CoW pass-through both materialize it) ⇒ remap; a concurrently
    /// UPDATED row carries the rewrite's version ⇒ conflict; an id found nowhere was concurrently DELETED (a
    /// DV-deleted relocated row is filtered from the scan) ⇒ conflict.</item>
    /// <item>The found positions become <c>remove</c>/<c>add</c> deletion-vector pairs on the new files.</item>
    /// </list>
    /// Returns <c>null</c> on any row-level conflict (concurrent update/delete of a target row, or an
    /// unresolvable id). Adds each new file it re-touches to <paramref name="resolvedPaths"/> so the checker
    /// ignores that file's concurrent add.
    /// </summary>
    private async ValueTask<List<DeltaAction>?> RemapRowLevelDeletesAsync(
        Snapshot.Snapshot baseSnapshot,
        Snapshot.Snapshot latestSnapshot,
        IReadOnlyList<DeleteDvEdit> remapEdits,
        HashSet<string> resolvedPaths,
        CancellationToken cancellationToken,
        WrittenFileLedger? written)
    {
        var baseByPath = new Dictionary<string, AddFile>(StringComparer.Ordinal);
        foreach (var file in baseSnapshot.ActiveFiles.Values)
            baseByPath[file.Path] = file;

        // 1. Resolve the target rows' stable ids + original commit versions from the tombstoned sources.
        var targetVersions = new Dictionary<long, long>(); // stable row id -> original commit version
        foreach (var edit in remapEdits)
        {
            if (!baseByPath.TryGetValue(edit.Path, out var sourceAdd))
                return null; // the delete's source file is not in the base snapshot — cannot resolve

            var wantPositions = new HashSet<long>(edit.NewlyDeletedRows);
            var ids = new List<Int64Array?>();
            var vers = new List<Int64Array?>();
            var positions = new List<Int64Array?>();
            await foreach (var _ in ReadFileAsync(
                sourceAdd, null, baseSnapshot, cancellationToken, ids, vers, positions).ConfigureAwait(false))
            {
                // Only the row-aligned out-params matter here; the emitted user batches are discarded.
            }

            int resolved = 0;
            for (int bi = 0; bi < positions.Count; bi++)
            {
                var pA = positions[bi];
                var idA = bi < ids.Count ? ids[bi] : null;
                var vA = bi < vers.Count ? vers[bi] : null;
                if (pA is null)
                    continue;
                for (int i = 0; i < pA.Length; i++)
                {
                    long pos = pA.GetValue(i)!.Value;
                    if (!wantPositions.Contains(pos))
                        continue;
                    if (idA is null || idA.IsNull(i) || vA is null || vA.IsNull(i))
                        return null; // a target row has no stable id/version to remap by
                    targetVersions[idA.GetValue(i)!.Value] = vA.GetValue(i)!.Value;
                    resolved++;
                }
            }
            if (resolved != wantPositions.Count)
                return null; // some target rows could not be resolved
        }

        // 2. Locate the stable ids in the NEW files (active in latest, absent from base). A row concurrently
        //    DV-deleted in latest is filtered out on read, so it never appears here → falls to the not-found
        //    conflict below.
        var remaining = new HashSet<long>(targetVersions.Keys);
        var assignments = new Dictionary<string, (AddFile File, List<long> Positions)>(StringComparer.Ordinal);
        var candidates = latestSnapshot.ActiveFiles.Values
            .Where(f => !baseByPath.ContainsKey(f.Path))
            .OrderBy(f => f.DataChange) // false (compaction) first
            .ToList();

        foreach (var cand in candidates)
        {
            if (remaining.Count == 0)
                break;

            var ids = new List<Int64Array?>();
            var vers = new List<Int64Array?>();
            var positions = new List<Int64Array?>();
            await foreach (var _ in ReadFileAsync(
                cand, null, latestSnapshot, cancellationToken, ids, vers, positions).ConfigureAwait(false))
            {
            }

            for (int bi = 0; bi < positions.Count; bi++)
            {
                var pA = positions[bi];
                var idA = bi < ids.Count ? ids[bi] : null;
                var vA = bi < vers.Count ? vers[bi] : null;
                if (pA is null || idA is null)
                    continue; // no resolvable ids in this batch — a fresh append can't hold our rows
                for (int i = 0; i < pA.Length; i++)
                {
                    if (idA.IsNull(i))
                        continue;
                    long stable = idA.GetValue(i)!.Value;
                    if (!remaining.Contains(stable))
                        continue;
                    long newVer = vA is not null && !vA.IsNull(i) ? vA.GetValue(i)!.Value : long.MaxValue;
                    if (newVer != targetVersions[stable])
                        return null; // the row was concurrently updated (its commit version advanced)
                    if (!assignments.TryGetValue(cand.Path, out var slot))
                        assignments[cand.Path] = slot = (cand, new List<long>());
                    slot.Positions.Add(pA.GetValue(i)!.Value);
                    remaining.Remove(stable);
                }
            }
        }
        if (remaining.Count > 0)
            return null; // some rows were not found after the rewrite — concurrently deleted

        // 3. Build remove/add deletion-vector pairs on the new files.
        var dvWriter = NewDeletionVectorWriter();
        var result = new List<DeltaAction>(assignments.Count * 2);
        foreach (var kv in assignments)
        {
            var (cand, positions) = kv.Value;
            resolvedPaths.Add(cand.Path); // checker: this new file's concurrent add is reconciled, not foreign

            var deleted = cand.DeletionVector is not null
                ? await _dvReader.ReadAsync(cand.DeletionVector, cancellationToken).ConfigureAwait(false)
                : RoaringPositionBitmap.Empty;
            // Before the vector is written: a failed or cancelled read of the row count must leave no
            // vector behind.
            var union = deleted.Union(positions);
            var (hidesEveryRow, reAddStats) = await VectorReAddAsync(cand, union, cancellationToken)
                .ConfigureAwait(false);

            result.Add(new RemoveFile
            {
                Path = cand.Path,
                DeletionTimestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                DataChange = true,
                ExtendedFileMetadata = true,
                PartitionValues = cand.PartitionValues,
                Size = cand.Size,
                DeletionVector = cand.DeletionVector,
                BaseRowId = cand.BaseRowId,
                DefaultRowCommitVersion = cand.DefaultRowCommitVersion,
            });
            // Every row of the new file was one this delete targets: the remove alone (#737).
            if (hidesEveryRow)
                continue;

            var newDv = await dvWriter.CreateAsync(union, cancellationToken).ConfigureAwait(false);
            written?.RecordDeletionVector(newDv);
            result.Add(cand with
            {
                DeletionVector = newDv,
                DataChange = true,
                Stats = reAddStats,
            });
        }
        return result;
    }

    /// <summary>
    /// Re-derives the row-tracking ids of a rebasing transaction's POST-IMAGE adds against the snapshot it is
    /// now landing on. A fresh add (an append, or an UPDATE's copy-on-write rewrite output) reserved its
    /// <c>baseRowId</c> from the STALE base high-water mark; a concurrent commit that landed in between may
    /// have consumed row-id space, so committing verbatim would assign an already-used id. This reassigns each
    /// post-image add's <c>baseRowId</c> from <paramref name="latestSnapshot"/>'s high-water mark and its
    /// <c>defaultRowCommitVersion</c> to <paramref name="attemptVersion"/>, and rebuilds the
    /// <c>delta.rowTracking</c> high-water-mark domain to match — mirroring Spark's row-id reassignment on
    /// conflict resolution.
    ///
    /// <para>A post-image add is an <see cref="AddFile"/> (data change or not) carrying a <c>baseRowId</c> whose path is
    /// NOT active in <paramref name="baseSnapshot"/> and was NOT produced by the row-level DELETE resolution
    /// (<paramref name="resolvedPaths"/>). Those excluded adds — a DV re-union re-add of an existing file, or a
    /// remap re-add on a concurrently-rewritten file — already carry the correct (their own) <c>baseRowId</c>
    /// and must be left untouched.</para>
    /// </summary>
    private static List<DeltaAction> RebaseRowTrackingAddIds(
        IReadOnlyList<DeltaAction> actions,
        Snapshot.Snapshot baseSnapshot,
        Snapshot.Snapshot latestSnapshot,
        long attemptVersion,
        ISet<string>? resolvedPaths)
    {
        var baseActivePaths = new HashSet<string>(StringComparer.Ordinal);
        foreach (var f in baseSnapshot.ActiveFiles.Values)
            baseActivePaths.Add(f.Path);

        long nextRowId = latestSnapshot.RowIdHighWaterMark;
        bool changed = false;
        var result = new List<DeltaAction>(actions.Count);
        foreach (var action in actions)
        {
            switch (action)
            {
                // Data change or not: a non-data-changing new add (one staged raw, given ids by
                // AssignMissingRowIds) reserved its range from the same stale mark.
                case AddFile add when add.BaseRowId is not null
                    && !baseActivePaths.Contains(add.Path)
                    && (resolvedPaths is null || !resolvedPaths.Contains(add.Path)):
                    result.Add(add with
                    {
                        BaseRowId = nextRowId,
                        // The staged commit's own version follows the commit; one a raw caller set otherwise is
                        // kept, as delta-spark's DefaultRowCommitVersion.assignIfMissing keeps it.
                        DefaultRowCommitVersion = add.DefaultRowCommitVersion is null
                            || add.DefaultRowCommitVersion == baseSnapshot.Version + 1
                            ? attemptVersion : add.DefaultRowCommitVersion,
                    });
                    nextRowId += RowCountForRowIds(add);
                    changed = true;
                    break;

                case DomainMetadata dm when string.Equals(
                    dm.Domain, DeltaLake.RowTracking.RowTrackingConfig.DomainName, StringComparison.Ordinal):
                    changed = true; // drop; re-emitted below with the re-derived mark
                    break;

                default:
                    result.Add(action);
                    break;
            }
        }

        // Re-emit exactly one high-water-mark domain reflecting the reassigned ids. When nothing was
        // reassigned (no post-image add) this restores it at the unchanged mark — a harmless idempotent commit.
        if (changed)
            result.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(nextRowId));

        return result;
    }

    #endregion

    #region Delete and Update

    // The row-level predicate evaluator turning an analyzable Expressions.Predicate into the
    // Func<RecordBatch, BooleanArray> mask the DELETE/UPDATE/MERGE machinery consumes. Evaluates by LOGICAL
    // column name, which is exactly what the compute paths hand the predicate (they rename batches to logical
    // names first).
    //
    // Spark-configured, as the constraint enforcer and generated columns are, so every predicate EW evaluates
    // follows one set of rules (#589): a cross-type comparison casts or refuses as Spark does. The registry-free
    // evaluator answered NULL instead -- `dt = '2026-10-03'` deleted nothing, silently -- and disagreed with the
    // enforcer on the same text, which replaceWhere (#566) would have evaluated through both. Neither the
    // evaluator nor the registry holds state, so one shared instance is safe.
    private static readonly Expressions.Arrow.Spark.SparkFunctionRegistry Functions = new();

    private static readonly Expressions.Arrow.ArrowRowEvaluator RowEvaluator = new(Functions);

    /// <summary>Adapts an analyzable predicate to the per-row mask delegate: a row is selected when the
    /// predicate evaluates to TRUE (SQL three-valued logic — NULL/unknown is not selected).</summary>
    internal static Func<RecordBatch, BooleanArray> MaskFor(Expressions.Predicate predicate) =>
        batch => RowEvaluator.EvaluatePredicate(predicate, batch);

    /// <summary>
    /// <paramref name="predicate"/> with its clock words (<c>CAST('now' AS TIMESTAMP)</c>, <c>CAST('today' AS
    /// DATE)</c>) read now, once, for the operation it is handed to (#801): Spark resolves them once per query, and
    /// the registry folds them per evaluation, which is per batch. An operation calls this where it takes its
    /// predicate, before anything evaluates it.
    /// </summary>
    internal static Expressions.Predicate ResolveClockWords(Expressions.Predicate predicate) =>
        Expressions.SparkClockWords.Resolve(predicate, OperationClock.Now);

    /// <summary>
    /// Refuses a DML predicate Spark's analyzer would refuse -- one naming a column the table does not have
    /// (<see cref="DeltaTableErrorCodes.UnresolvedColumn"/>), or whose types it refuses (<c>dt = 5</c>) -- before
    /// any file is pruned or read.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The mask raises the same refusal, but only over a batch it is handed. A table with no files, or one whose
    /// every file the statistics prune, never hands it one, so whether the operation refused would depend on the
    /// data -- and on how the statistics happen to decode the column. Spark refuses at analysis, before reading
    /// anything. Asking over an empty batch of the table's schema reads no value, so it raises only what the
    /// types decide.
    /// </para>
    /// <para>
    /// Only an analysis refusal is raised here. Anything else the empty evaluation trips over is left to the
    /// operation, which reports it as it always has.
    /// </para>
    /// </remarks>
    internal static void RefuseUnanalyzable(Expressions.Predicate predicate, Snapshot.Snapshot snapshot) =>
        RefuseUnanalyzable(predicate, snapshot.ArrowSchema, () => EmptyBatch(snapshot.ArrowSchema));

    private static readonly RecordBatch NoColumns = new(new Apache.Arrow.Schema.Builder().Build(), [], 0);

    private static void RefuseUntypableLiterals(Expressions.Expression expression)
    {
        switch (expression)
        {
            case Expressions.LiteralExpression literal:
                RowEvaluator.EvaluateExpression(literal, NoColumns);   // throws NotSupportedException
                break;
            case Expressions.AndPredicate and:
                foreach (var child in and.Children) RefuseUntypableLiterals(child);
                break;
            case Expressions.OrPredicate or:
                foreach (var child in or.Children) RefuseUntypableLiterals(child);
                break;
            case Expressions.NotPredicate not:
                RefuseUntypableLiterals(not.Child);
                break;
            case Expressions.ComparisonPredicate cmp:
                RefuseUntypableLiterals(cmp.Left);
                RefuseUntypableLiterals(cmp.Right);
                break;
            case Expressions.UnaryPredicate unary:
                RefuseUntypableLiterals(unary.Operand);
                break;
            case Expressions.SetPredicate set:
                RefuseUntypableLiterals(set.Operand);
                foreach (var value in set.Values) RefuseUntypableLiterals(value);
                break;
            case Expressions.FunctionCall call:
                foreach (var argument in call.Arguments) RefuseUntypableLiterals(argument);
                break;
        }
    }

    /// <summary>A batch of <paramref name="schema"/> with no rows.</summary>
    internal static RecordBatch EmptyBatch(Apache.Arrow.Schema schema) =>
        new(schema, schema.FieldsList.Select(f => ArrowCompute.MakeNullArray(f.DataType, 0)), 0);

    /// <summary>
    /// <see cref="RefuseUnanalyzable(Expressions.Predicate, Snapshot.Snapshot)"/> for a predicate evaluated over
    /// some other shape -- a MERGE condition sees the target and source rows side by side. Its names are resolved
    /// against <paramref name="names"/>; its types are asked over the empty batch <paramref name="noRows"/> builds.
    /// </summary>
    /// <remarks>
    /// The names are resolved apart from the batch on purpose. Building it can throw -- a column of a type
    /// <see cref="ArrowCompute.MakeNullArray"/> cannot construct, which a source the host writes the bytes of may
    /// carry -- and that is swallowed with the rest of the type check, which must not take the name check with it.
    /// <paramref name="names"/> may also accept more than the batch has, where the shape is not known.
    /// </remarks>
    internal static void RefuseUnanalyzable(
        Expressions.Predicate predicate, Apache.Arrow.Schema names, Func<RecordBatch> noRows)
    {
        // A column the shape does not have throws ArgumentException from the evaluator, which is not an analysis
        // refusal and so is swallowed below: only a file actually read raised it, and a table with nothing to read
        // committed a no-op (#593). Spark refuses at analysis (UNRESOLVED_COLUMN).
        // A name that matches two fields differing only in case is refused the same way, for the same reason: the
        // evaluator refuses it with an ArgumentException too (#656). EW never commits such a schema, but it opens a
        // table another engine wrote with one.
        foreach (var (name, resolution) in ReferenceResolutions(predicate, names))
        {
            if (resolution == ReferenceResolution.Missing)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.UnresolvedColumn,
                    $"The condition {predicate} reads column '{name}', which does not exist. The columns it can "
                    + "read: " + string.Join(", ", names.FieldsList.Select(f => f.Name)) + ".");
            }
            if (resolution == ReferenceResolution.Ambiguous)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.AmbiguousReference,
                    $"The condition {predicate} reads column '{name}', which is ambiguous: column names are compared "
                    + "ignoring case, and more than one field matches it.");
            }
        }

        // A literal the evaluator cannot type -- a Guid, a TimeOnly: Delta has no such type -- throws the moment
        // any row reaches it, as NotSupportedException rather than an analysis refusal. Over no rows a refusal
        // swallowed below could hide it, and the statistics never read it, so without this an empty table or a
        // fully pruned one committed a no-op where every other table throws (#589). Typed by the evaluator
        // itself, so the set of such kinds is its own.
        RefuseUntypableLiterals(predicate);

        try
        {
            RowEvaluator.EvaluatePredicate(predicate, noRows()).Dispose();
        }
        catch (Expressions.Arrow.ExpressionAnalysisException)
        {
            throw;
        }
        catch (Exception)
        {
            // Not an analysis refusal; see the remarks.
        }
    }

    private enum ReferenceResolution { Found, Missing, Ambiguous }

    /// <summary>
    /// The top-level columns of <paramref name="schema"/> that <paramref name="predicate"/> references, in schema
    /// order and spelling, resolved by the evaluator's rule (<see cref="ReferenceResolutions"/>: the first part of
    /// a name, ignoring case; a reference to a struct field needs its whole top-level column). Null, to read every
    /// column, when the predicate holds a node this does not know, a reference that does not resolve to exactly
    /// one column, or (unless <paramref name="emptyWhenUnreferenced"/>, which then answers an empty list) no reference at all.
    /// </summary>
    internal static IReadOnlyList<string>? PredicateColumns(
        Expressions.Predicate predicate, Apache.Arrow.Schema schema, bool emptyWhenUnreferenced = false)
    {
        var referenced = new HashSet<string>(StringComparer.Ordinal);
        if (!Visit(predicate))
            return null;
        if (referenced.Count == 0)
            return emptyWhenUnreferenced ? [] : null;
        return schema.FieldsList.Where(f => referenced.Contains(f.Name)).Select(f => f.Name).ToList();

        bool Visit(Expressions.Expression expression)
        {
            switch (expression)
            {
                case Expressions.UnboundReference reference:
                    return Add(reference.NameParts[0]);
                case Expressions.BoundReference bound:
                    return Add(bound.Name);
                case Expressions.LiteralExpression or Expressions.TruePredicate or Expressions.FalsePredicate:
                    return true;
                case Expressions.AndPredicate or Expressions.OrPredicate or Expressions.NotPredicate
                    or Expressions.ComparisonPredicate or Expressions.UnaryPredicate or Expressions.SetPredicate
                    or Expressions.FunctionCall:
                    return ExpressionChildren(expression).All(Visit);
                default:
                    return false;
            }
        }

        bool Add(string name)
        {
            var matches = schema.FieldsList
                .Where(f => string.Equals(f.Name, name, StringComparison.OrdinalIgnoreCase))
                .Take(2)
                .ToList();
            if (matches.Count != 1)
                return false;
            referenced.Add(matches[0].Name);
            return true;
        }
    }

    /// <summary>
    /// Each column <paramref name="expression"/> references, in order, with how it resolves against
    /// <paramref name="schema"/> by the evaluator's rule: each part of a name matched ignoring case, a nested part as
    /// a field of the struct before it, and a bound reference by its name, as an unbound one. A part that matches
    /// more than one field (<c>a</c> and <c>A</c>) is ambiguous, at any level.
    /// </summary>
    private static IEnumerable<(string Name, ReferenceResolution Resolution)> ReferenceResolutions(
        Expressions.Expression expression, Apache.Arrow.Schema schema)
    {
        switch (expression)
        {
            case Expressions.UnboundReference reference:
                yield return (reference.Name, Resolve(reference.NameParts, schema.FieldsList));
                break;
            case Expressions.BoundReference bound:
                yield return (bound.Name, Resolve([bound.Name], schema.FieldsList));
                break;
            default:
                foreach (var child in ExpressionChildren(expression))
                {
                    foreach (var resolved in ReferenceResolutions(child, schema))
                        yield return resolved;
                }
                break;
        }

        static ReferenceResolution Resolve(IReadOnlyList<string> parts, IReadOnlyList<Field>? fields)
        {
            foreach (string part in parts)
            {
                Field? match = null;
                foreach (var f in fields ?? [])
                {
                    if (!string.Equals(f.Name, part, StringComparison.OrdinalIgnoreCase))
                        continue;
                    if (match is not null)
                        return ReferenceResolution.Ambiguous;
                    match = f;
                }
                if (match is null)
                    return ReferenceResolution.Missing;
                fields = (match.DataType as Apache.Arrow.Types.StructType)?.Fields;
            }
            return ReferenceResolution.Found;
        }
    }

    /// <summary>The operands of <paramref name="expression"/>: none for a reference or a literal.</summary>
    private static IEnumerable<Expressions.Expression> ExpressionChildren(Expressions.Expression expression) =>
        expression switch
        {
            Expressions.AndPredicate and => and.Children,
            Expressions.OrPredicate or => or.Children,
            Expressions.NotPredicate not => [not.Child],
            Expressions.ComparisonPredicate cmp => [cmp.Left, cmp.Right],
            Expressions.UnaryPredicate unary => [unary.Operand],
            Expressions.SetPredicate set => [set.Operand, .. set.Values],
            Expressions.FunctionCall call => call.Arguments,
            _ => [],
        };

    /// <summary>
    /// Deletes rows matching the predicate.
    /// The predicate receives each batch (with logical column names) and returns
    /// a <see cref="BooleanArray"/> where <c>true</c> means the row should be deleted.
    /// The delegate cannot be inspected, so a concurrent commit that adds any file is taken to match it
    /// (concurrentAppend, precise to the isolation level — a concurrent blind append is exempt under the
    /// default <see cref="IsolationLevel.WriteSerializable"/>). Prefer the
    /// <see cref="DeleteAsync(Expressions.Predicate, CancellationToken)"/> overload where the condition can
    /// be expressed: it tests the added file's statistics instead, and skips files that cannot match.
    /// Returns the number of rows deleted and the committed version.
    ///
    /// <para>A file the predicate matches entirely is removed. One it matches only in part gets a deletion
    /// vector when the table enables them (<c>delta.enableDeletionVectors</c>), and is otherwise rewritten
    /// without the matched rows (copy-on-write), as Spark and delta-rs delete;
    /// <see cref="DeleteAsync(Func{RecordBatch, BooleanArray}, RowDeleteMode, CancellationToken)"/> chooses
    /// explicitly.</para>
    /// </summary>
    public ValueTask<(long RowsDeleted, long Version)> DeleteAsync(
        Func<RecordBatch, BooleanArray> predicate,
        CancellationToken cancellationToken = default)
        => DeleteCoreAsync(predicate, mode: null, cancellationToken, commitProperties: null);

    /// <summary>
    /// Deletes rows matching the predicate, as
    /// <see cref="DeleteAsync(Func{RecordBatch, BooleanArray}, CancellationToken)"/> does, recording
    /// <paramref name="commitProperties"/> in the commit. A null <paramref name="mode"/> chooses the mode as that
    /// overload does; otherwise it is the one
    /// <see cref="DeleteAsync(Func{RecordBatch, BooleanArray}, RowDeleteMode, CancellationToken)"/> takes.
    /// </summary>
    /// <remarks>
    /// The only overloads that take commit properties, with the properties second, so that no call the other
    /// overloads accept binds differently or becomes ambiguous. A trailing optional parameter on both of them
    /// would leave <c>DeleteAsync(predicate, default)</c> ambiguous, and a separate overload taking the
    /// properties without a mode would make <c>DeleteAsync(predicate, default, default)</c> so.
    /// </remarks>
    public ValueTask<(long RowsDeleted, long Version)> DeleteAsync(
        Func<RecordBatch, BooleanArray> predicate,
        CommitProperties? commitProperties,
        RowDeleteMode? mode = null,
        CancellationToken cancellationToken = default)
        => DeleteCoreAsync(predicate, mode, cancellationToken, commitProperties);

    /// <summary>
    /// Deletes rows matching the predicate, as
    /// <see cref="DeleteAsync(Func{RecordBatch, BooleanArray}, CancellationToken)"/> does, choosing how a file the
    /// predicate matches only in part is changed: <see cref="RowDeleteMode.CopyOnWrite"/> rewrites it without the
    /// matched rows (no deletion vector, so engines without vector support can still read the table), and
    /// <see cref="RowDeleteMode.DeletionVector"/> soft-deletes them in place — and on a table without deletion
    /// vectors refuses such a delete rather than rewrite. A file the predicate matches entirely is removed whole
    /// in both modes. See <see cref="DeltaTransaction.DeleteAsync(Func{RecordBatch, BooleanArray}, RowDeleteMode, CancellationToken)"/>.
    /// </summary>
    public ValueTask<(long RowsDeleted, long Version)> DeleteAsync(
        Func<RecordBatch, BooleanArray> predicate,
        RowDeleteMode mode,
        CancellationToken cancellationToken = default)
        => DeleteCoreAsync(predicate, mode, cancellationToken, commitProperties: null);

    private async ValueTask<(long RowsDeleted, long Version)> DeleteCoreAsync(
        Func<RecordBatch, BooleanArray> predicate,
        RowDeleteMode? mode,
        CancellationToken cancellationToken,
        CommitProperties? commitProperties)
    {
        ThrowIfDisposed();

        // Route the single-shot DELETE through the optimistic-concurrency loop: a DELETE that races a
        // concurrent commit rebases and retries (when nothing it read was removed) instead of failing on
        // the version collision, and aborts with a DeltaConflictException only on a real conflict
        // (delete/delete on the same file, or a concurrent metadata/protocol change). When no rows match,
        // nothing is staged and CommitAsync returns the unchanged read version. Write preconditions are
        // validated by the transaction's DeleteAsync (against the same pinned base snapshot).
        //
        // `await using`: a delete that aborts — a real conflict, an exhausted retry loop — has already written
        // its deletion vectors, rewritten files and change files, and disposal takes them back. A successful
        // commit disposes to a no-op.
        await using var transaction = StartTransaction();
        transaction.CommitProperties = commitProperties;
        long rowsDeleted = await (mode is RowDeleteMode m
                ? transaction.DeleteAsync(predicate, m, cancellationToken)
                : transaction.DeleteAsync(predicate, cancellationToken))
            .ConfigureAwait(false);
        long version = await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return (rowsDeleted, version);
    }

    /// <summary>
    /// Deletes rows matching an analyzable <see cref="Expressions.Predicate"/>. Beyond the functional
    /// overload this gives the writer a predicate it can reason about: files whose statistics prove no row
    /// matches are skipped without being read, a predicate over partition columns alone removes whole files
    /// without reading them (unless the change data feed is on), and — because the predicate is recorded as
    /// the operation's read-set — a concurrent commit that adds a file matching it is detected as a conflict
    /// (concurrentAppend). Under the default <see cref="IsolationLevel.WriteSerializable"/> a concurrent
    /// blind append is still exempt; under <see cref="IsolationLevel.Serializable"/> it conflicts.
    /// Returns the number of rows deleted and the committed version.
    ///
    /// <para>A file the predicate matches only in part gets a deletion vector when the table enables them, and
    /// is otherwise rewritten without the matched rows (copy-on-write);
    /// <see cref="DeleteAsync(Expressions.Predicate, RowDeleteMode, CancellationToken)"/> chooses explicitly.</para>
    /// </summary>
    public ValueTask<(long RowsDeleted, long Version)> DeleteAsync(
        Expressions.Predicate predicate,
        CancellationToken cancellationToken = default)
        => DeleteCoreAsync(predicate, mode: null, cancellationToken, commitProperties: null);

    /// <summary>
    /// Deletes rows matching the predicate, as <see cref="DeleteAsync(Expressions.Predicate, CancellationToken)"/>
    /// does, recording <paramref name="commitProperties"/> in the commit. A null <paramref name="mode"/> chooses
    /// the mode as that overload does; otherwise it is the one
    /// <see cref="DeleteAsync(Expressions.Predicate, RowDeleteMode, CancellationToken)"/> takes. The parameter
    /// order is explained on
    /// <see cref="DeleteAsync(Func{RecordBatch, BooleanArray}, CommitProperties?, RowDeleteMode?, CancellationToken)"/>.
    /// </summary>
    public ValueTask<(long RowsDeleted, long Version)> DeleteAsync(
        Expressions.Predicate predicate,
        CommitProperties? commitProperties,
        RowDeleteMode? mode = null,
        CancellationToken cancellationToken = default)
        => DeleteCoreAsync(predicate, mode, cancellationToken, commitProperties);

    /// <summary>
    /// Deletes rows matching an analyzable <see cref="Expressions.Predicate"/>, as
    /// <see cref="DeleteAsync(Expressions.Predicate, CancellationToken)"/> does, choosing how a file the predicate
    /// matches only in part is changed — see
    /// <see cref="DeleteAsync(Func{RecordBatch, BooleanArray}, RowDeleteMode, CancellationToken)"/>.
    /// </summary>
    public ValueTask<(long RowsDeleted, long Version)> DeleteAsync(
        Expressions.Predicate predicate,
        RowDeleteMode mode,
        CancellationToken cancellationToken = default)
        => DeleteCoreAsync(predicate, mode, cancellationToken, commitProperties: null);

    private async ValueTask<(long RowsDeleted, long Version)> DeleteCoreAsync(
        Expressions.Predicate predicate,
        RowDeleteMode? mode,
        CancellationToken cancellationToken,
        CommitProperties? commitProperties)
    {
        ThrowIfDisposed();
        await using var transaction = StartTransaction(); // aborts (and cleans up) on any failure — see above
        transaction.CommitProperties = commitProperties;
        long rowsDeleted = await (mode is RowDeleteMode m
                ? transaction.DeleteAsync(predicate, m, cancellationToken)
                : transaction.DeleteAsync(predicate, cancellationToken))
            .ConfigureAwait(false);
        long version = await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return (rowsDeleted, version);
    }

    /// <summary>The remove/add (and CDC) actions a DELETE produces, its removed-file paths, the row
    /// count, and the per-file row-level edits — everything a commit needs, but without committing. Shared
    /// by the auto-committing <see cref="DeleteAsync(Expressions.Predicate, CancellationToken)"/> and the transactional <see cref="DeltaTransaction"/>
    /// path.</summary>
    /// <param name="NextRowId">Where the next staged rewrite in the same transaction begins reserving stable row
    /// ids, when a copy-on-write rewrite reserved some; null when this delete wrote no rewritten file, so the
    /// caller's mark stands.</param>
    internal sealed record DeleteActions(
        IReadOnlyList<DeltaAction> DataActions, ISet<string> RemovedPaths, long TotalDeleted,
        IReadOnlyList<DeleteDvEdit> DvEdits, long? NextRowId = null);

    /// <summary>
    /// Whether a predicate DELETE on <paramref name="snapshot"/> rewrites the files it partly matches (copy-on-write)
    /// rather than writing deletion vectors. An explicit <paramref name="mode"/> decides. Without one, the table
    /// does: deletion vectors where it enables them, and copy-on-write where it does not, as Spark and delta-rs
    /// delete. An explicit <see cref="RowDeleteMode.DeletionVector"/> on a table without them keeps the refusal of
    /// a partial-file delete, for a caller that would rather fail than rewrite.
    /// </summary>
    internal static bool DeletesByCopyOnWrite(Snapshot.Snapshot snapshot, RowDeleteMode? mode) => mode switch
    {
        null => !DeletionVectors.DeletionVectorConfig.IsEnabled(snapshot.Metadata.Configuration),
        RowDeleteMode.CopyOnWrite => true,
        RowDeleteMode.DeletionVector => false,
        _ => throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unknown RowDeleteMode."),
    };

    /// <summary>
    /// The rows one DELETE newly marked deleted in one file, by absolute row position. Deletion vectors
    /// mark rows in place — they never move a surviving row — so these positions stay valid even after a
    /// concurrent DV-delete of the same file. That stability is what lets row-level concurrency rebase a
    /// losing delete's deletion vector onto the winner's (union the two) instead of aborting: see
    /// <see cref="ResolveRowLevelDeletesAsync"/>.
    /// </summary>
    internal sealed record DeleteDvEdit(string Path, IReadOnlyList<long> NewlyDeletedRows);

    /// <summary>
    /// Computes the actions for a DELETE against <paramref name="snapshot"/> WITHOUT committing. The
    /// removed-file paths double as a transaction's read-set: a DELETE reads exactly the files it
    /// rewrites, so a concurrent commit that removed one of them is the conflict that must abort it.
    /// <para>When <paramref name="prunePredicate"/> is supplied (the analyzable-predicate overloads pass
    /// it), files whose statistics prove no row can match are skipped without being opened. This never
    /// changes the removed-file set — a pruned file could not have contained a matching row, so it would
    /// not have been rewritten anyway — it only avoids reading files that cannot contribute. Within a file
    /// it read, the predicate prunes row groups and pages too, on the same argument: a skipped row cannot
    /// match. Rows are still keyed by their file position, and the whole-file test counts the footer's
    /// rows, not the rows read.</para>
    /// <para>With the change data feed off, a predicate over partition columns alone gives every row of a file the
    /// same answer, from the file's partition values (see <see cref="MatchesEveryRow"/>). A file it does not match
    /// is left alone unread. One it matches is removed whole unread when its statistics give a row count above
    /// its deletion vector's, and read otherwise, since the count is what the delete reports. Under
    /// <see cref="DeltaTableOptions.TrustStatisticsProofs"/> a file whose statistics prove the whole predicate
    /// is removed the same way (see <see cref="ProvesEveryRow"/>).</para>
    /// </summary>
    /// <param name="prunePredicate">When supplied, the predicate <paramref name="predicate"/> evaluates, not
    /// merely a superset of it: the statistics proof removes a file on this predicate's answer alone.</param>
    /// <param name="written">Records the deletion-vector, rewritten and change-data files this delete creates —
    /// never the data file a vector's re-add names, which is LIVE table data this delete only masks rows in. See
    /// <see cref="WrittenFileLedger"/>.</param>
    /// <param name="copyOnWrite">Rewrite each file the predicate PARTLY matches without the matched rows, as
    /// <see cref="ComputeCopyOnWriteDeleteActionsAsync"/> does, instead of writing it a deletion vector (see
    /// <see cref="DeletesByCopyOnWrite"/>). Everything before the rewrite is unchanged: files are found, pruned
    /// and matched exactly as for a vector, and a file every row of which matches is still removed whole, with no
    /// rewrite.</param>
    /// <param name="rowIdStart">Where a copy-on-write rewrite begins reserving stable row ids, as for
    /// <see cref="ComputeCopyOnWriteDeleteActionsAsync"/>. Null starts at the snapshot's mark.</param>
    internal async ValueTask<DeleteActions> ComputeDeleteActionsAsync(
        Snapshot.Snapshot snapshot,
        Func<RecordBatch, BooleanArray> predicate,
        CancellationToken cancellationToken,
        Expressions.Predicate? prunePredicate = null,
        WrittenFileLedger? written = null,
        bool copyOnWrite = false,
        long? rowIdStart = null)
    {
        if (prunePredicate is not null)
            RefuseUnanalyzable(prunePredicate, snapshot);

        var dvWriter = NewDeletionVectorWriter();
        var actions = new List<DeltaAction>();
        var removedPaths = new HashSet<string>(StringComparer.Ordinal);
        var dvEdits = new List<DeleteDvEdit>();
        long totalDeleted = 0;
        bool cdfEnabled = CommitSchemaValidation.WritesChangeFiles(snapshot.Schema, snapshot.Metadata.Configuration);
        // Every file's deleted rows go to the same change files, one per partition (#723).
        await using var changeData = cdfEnabled ? NewChangeDataSink(snapshot, written) : null;
        // Captured change rows not yet handed to the change files: released however the delete ends (#867 review).
        using var unhanded = new UnhandedCaptures();
        bool rowTrackingEnabled = DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(
            snapshot.Metadata.Configuration);
        var (matRowIdName, matRowVerName) = DeltaLake.RowTracking.RowTrackingConfig
            .TryGetMaterializedColumnNames(snapshot.Metadata.Configuration);
        // Deletion vectors are opt-in. Without them a partly-matched file is rewritten (copy-on-write), or, when
        // the caller asked for vectors explicitly, the delete is refused below.
        bool deletionVectorsEnabled = DeletionVectors.DeletionVectorConfig.IsEnabled(
            snapshot.Metadata.Configuration);
        // The partly-matched files a copy-on-write delete rewrites, with the absolute positions it found matching
        // in each: the same coordinates the rewrite reads back, since both skip the rows a vector already hid.
        Dictionary<string, IReadOnlyCollection<long>>? copyOnWriteTargets = null;
        var pruner = prunePredicate is null ? null : new DeltaFilePruner(
            snapshot.Schema, snapshot.Metadata.PartitionColumns,
            _options.PreferTypedCheckpointStats);

        // A predicate over partition columns alone has one answer for every row of a file, so the file's
        // partition values decide it without the file being opened (#506). Opted into, the statistics may prove
        // the rest. The change feed needs the deleted rows themselves, so it still reads.
        var partitionColumns = snapshot.Metadata.PartitionColumns;
        bool partitionOnly = prunePredicate is not null && !cdfEnabled
            && ReferencesOnlyPartitionColumns(prunePredicate, partitionColumns);
        bool statisticsProve = prunePredicate is not null && !cdfEnabled && !partitionOnly
            && _options.TrustStatisticsProofs && EvaluatesEverywhere(prunePredicate, snapshot.Schema);
        var partitionSchema = (partitionOnly || statisticsProve) && partitionColumns.Count > 0
            ? BuildProjectedSchema(snapshot.ArrowSchema, partitionColumns)
            : null;

        var partitionKeyMap = ColumnMapping.BuildLogicalToPhysicalMap(
            snapshot.Schema, ColumnMapping.GetMode(snapshot.Metadata.Configuration));

        // The columns the match reads: only those the predicate references, when it is analyzable (the mask is
        // then MaskFor(prunePredicate), which looks columns up by name) and no change file needs the deleted rows
        // whole. A file the delete partly matches is read again, whole, by the copy-on-write rewrite; reading
        // every column here as well downloaded it twice (#713). Null reads every column.
        var matchColumns = prunePredicate is not null && !cdfEnabled
            ? PredicateColumns(prunePredicate, snapshot.ArrowSchema)
            : null;

        foreach (var addFile in snapshot.ActiveFiles.Values)
        {
            // One stats object serves the skip and the proof, so the JSON statistics are parsed once.
            var stats = pruner is not null ? new DeltaFileStats(addFile) : null;
            if (pruner is not null && !pruner.ShouldInclude(stats!, prunePredicate!))
                continue; // stats prove no row here matches — nothing to delete, skip the read

            // As a scan does, and before anything below can decide the file without reading a row of it (the
            // whole-file shortcuts, or row-group pruning that skips every row group).
            if (partitionColumns.Count > 0)
            {
                Partitioning.PartitionUtils.ThrowIfNullInNonNullablePartition(
                    addFile.PartitionValues, snapshot.ArrowSchema, partitionColumns, partitionKeyMap, addFile.Path);
            }

            bool everyRowMatches = false;
            if (partitionOnly)
            {
                // No row of the file matches: nothing to delete, whatever the file holds.
                if (!MatchesEveryRow(addFile, partitionSchema!, snapshot, predicate))
                    continue;
                everyRowMatches = true;
            }
            else if (statisticsProve)
            {
                everyRowMatches = ProvesEveryRow(
                    prunePredicate!, addFile, stats!, pruner!, partitionSchema, snapshot);
            }

            if (everyRowMatches)
            {
                // Every row matches, so every live one goes: the rows the existing vector already deleted are not
                // deleted again. The count is the only thing taken on trust, so a count that cannot be right reads
                // the file instead: one with no count at all, or with no live row left (which would not still be
                // in the table).
                long? liveRows = addFile.GetNumRecords() - (addFile.DeletionVector?.Cardinality ?? 0);
                if (liveRows is long live && live > 0)
                {
                    actions.Add(RemoveOf(addFile));
                    removedPaths.Add(addFile.Path);
                    totalDeleted += live;
                    continue;
                }
            }

            var rawDeletedRows = addFile.DeletionVector is not null
                ? await _dvReader.ReadAsync(addFile.DeletionVector, cancellationToken).ConfigureAwait(false)
                : RoaringPositionBitmap.Empty;

            var newDeletedIndices = new List<long>(); // ascending: batches come in file order
            var deletedRowBatches = new List<RecordBatch>(); // For CDC
            // Paired 1:1 with deletedRowBatches: the buffers of the selected batch each was built from, released once
            // its change file is written. A gather of a view column shares the read's data buffers (#865).
            var deletedRowBuffers = new List<RawBatchBuffers>();
            // Paired 1:1 with deletedRowBatches: each deleted row's STABLE id + commit version, for the change
            // file. A deletion vector moves no row, so a row's identity here is exactly what it already was.
            var deletedRowTracking = new List<(Int64Array Ids, Int64Array Vers)>();

            // The size from the action, so that opening the file asks the store nothing (#722).
            var located = _locator.Resolve(addFile.Path);
            await using var file = await KnownLengthRandomAccessFile.OpenAsync(
                    located.FileSystem, located.Path, addFile.Size, cancellationToken)
                .ConfigureAwait(false);
            using var reader = new Parquet.ParquetFileReader(
                file, ownsFile: false, _dataFileReadOptions)
            {
                WholeBatchLiveShare = WholeBatchLiveShare,
                FusesAnswers = FusesAnswers,
                TwoPassReads = TwoPassReads,
                OnProvenRowGroup = CountProvenRowGroup,
            };

            var mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
            var physicalToLogical = ColumnMapping.BuildPhysicalToLogicalMap(
                snapshot.Schema, mappingMode);
            var logicalToPhysical = ColumnMapping.BuildLogicalToPhysicalMap(snapshot.Schema, mappingMode);

            // The file's row count, from the footer: the read below may skip rows, so it cannot be counted
            // from the batches. It decides the whole-file remove, and a short count would turn a partial
            // delete into one.
            var footer = await DataFileFooter.ReadAsync(
                reader, file, located.Path, cancellationToken).ConfigureAwait(false);
            long fileRows = 0;
            foreach (var rowGroup in footer.RowGroups)
                fileRows += rowGroup.NumRows;

            // A row is deleted only when the predicate is TRUE for it, and pruning keeps a superset of those
            // rows, so the row groups and pages it skips hold none: the same rows are deleted either way.
            Expressions.Predicate? filePredicate = null;
            if (prunePredicate is not null)
            {
                var parquetSchema = await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false);
                filePredicate = RowGroupPushdown.ToFileColumns(
                    prunePredicate, snapshot.Schema, mappingMode, parquetSchema, snapshot.Metadata.PartitionColumns);
            }

            var matchFileColumns = await FileColumnsAsync(
                    reader, snapshot, matchColumns, mappingMode, logicalToPhysical, withRowTracking: false,
                    cancellationToken)
                .ConfigureAwait(false)
                ?? (await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false))
                    .Root.Children.Select(c => c.Name).ToList();
            var excluded = rawDeletedRows.IsEmpty ? null : rawDeletedRows;

            // A change feed needs each deleted row itself, so the rows must be read even when the predicate reads
            // no column of the file: one that holds none of the table's current columns (all it was written with
            // since dropped, under column mapping) reads them through its own, which the predicate never sees.
            if (matchFileColumns.Count == 0 && cdfEnabled)
            {
                matchFileColumns = (await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false))
                    .Root.Children.Select(c => c.Name).ToList();
            }

            if (matchFileColumns.Count == 0)
            {
                // The predicate reads no column of this file (only partition columns, or columns added after it), and
                // the file has none for it to read through (with a change feed, see above, that takes a file with no
                // column at all: a table whose every column is a partition column writes such files). Every row then
                // has the same values, of the table's shape. An expression answers the same for all of them, so it is
                // asked once, over one row — and only when a row is live, so that a value-dependent error can't fail
                // a delete of nothing. A function predicate is opaque: its answer may still differ by row, so it is
                // asked about every live row, as a read of the file would have it.
                int firstNew = newDeletedIndices.Count;
                if (fileRows > rawDeletedRows.Count)
                {
                    if (prunePredicate is null)
                    {
                        AskAboutEveryLiveRow();
                    }
                    else if (OneRowMatches())
                    {
                        for (long row = 0; row < fileRows; row++)
                        {
                            if (!rawDeletedRows.Contains(row))
                                newDeletedIndices.Add(row);
                        }
                    }
                }

                void AskAboutEveryLiveRow()
                {
                    const int chunk = 64 * 1024;
                    var live = new List<long>(chunk);
                    for (long row = 0; row < fileRows; row++)
                    {
                        if (!rawDeletedRows.Contains(row))
                            live.Add(row);
                        if (live.Count == chunk || (row == fileRows - 1 && live.Count > 0))
                        {
                            var shaped = ReconcileToTableShape(
                                new RecordBatch(new Apache.Arrow.Schema.Builder().Build(), [], live.Count), snapshot,
                                addFile.PartitionValues, matchColumns, partitionColumns, partitionColumns.Count > 0,
                                logicalToPhysical, addFile.Path);
                            // Nothing else owns the batch built for the predicate, nor its answer: both are released
                            // here, the answer only when it isn't one of the batch's own columns.
                            var mask = predicate(shaped);
                            try
                            {
                                if (mask.Length != live.Count)
                                {
                                    throw new ArgumentException(
                                        $"The mask has {mask.Length} rows and the selection {live.Count}.", nameof(predicate));
                                }

                                for (int i = 0; i < live.Count; i++)
                                {
                                    if (mask.GetValue(i) == true)
                                        newDeletedIndices.Add(live[i]);
                                }
                            }
                            finally
                            {
                                Parquet.BatchSelector.Release(mask, shaped);
                                shaped.Dispose();
                            }

                            live.Clear();
                        }
                    }
                }

                // A change feed still needs each deleted row: with no column in the file, a row is only its
                // partition values and NULLs, which the table's shape supplies for a batch of no columns.
                if (cdfEnabled)
                {
                    const int chunk = 64 * 1024;
                    for (int start = firstNew; start < newDeletedIndices.Count; start += chunk)
                    {
                        int rows = Math.Min(chunk, newDeletedIndices.Count - start);
                        var positions = new Int64ArrayWriter(rows);
                        for (int i = 0; i < rows; i++)
                            positions.Append(newDeletedIndices[start + i]);
                        var where = new RowPositions(newDeletedIndices[start], positions.Build());
                        CaptureSelected(new RecordBatch(new Apache.Arrow.Schema.Builder().Build(), [], rows), where);
                        where.Explicit?.Dispose();
                    }
                }

                bool OneRowMatches()
                {
                    var one = new RecordBatch(new Apache.Arrow.Schema.Builder().Build(), [], 1);
                    var shaped = ReconcileToTableShape(
                        one, snapshot, addFile.PartitionValues, matchColumns, partitionColumns,
                        partitionColumns.Count > 0, logicalToPhysical, addFile.Path);
                    var answer = predicate(shaped);
                    try
                    {
                        return answer.GetValue(0) == true;
                    }
                    finally
                    {
                        Parquet.BatchSelector.Release(answer, shaped);
                        shaped.Dispose();
                    }
                }
            }
            else
            {
                // The delete is a selected read (#502): the predicate is its row filter, over only the columns it
                // reads, and the existing vector is its excluded rows, so a row the vector already deleted is never
                // handed to the predicate (Spark filters those rows first, too). Without a change feed nothing else
                // is decoded: the read returns positions only. With one, the matched rows come back whole.
                var condition = new RowCondition(matchColumns, predicate);
                var scan = new Parquet.ParquetScan
                {
                    Columns = cdfEnabled
                        ? await FileColumnsAsync(
                                reader, snapshot, null, mappingMode, logicalToPhysical, withRowTracking: true,
                                cancellationToken)
                            .ConfigureAwait(false)
                        : [],
                    Prune = filePredicate,
                    RowFilter = Observed(new Parquet.RowFilter(new Parquet.RowPredicate(matchFileColumns, ConditionMask(
                        condition, snapshot, addFile, mappingMode, physicalToLogical, logicalToPhysical,
                        partitionColumns, partitionColumns.Count > 0))
                    {
                        ValueWise = AnswersFromDictionaries && prunePredicate is not null && IsValueWise(prunePredicate),
                        // Rows the deletion vector excludes need no gather either (#502 phase 5a).
                        EvaluateWholeBatch = prunePredicate is null ? null : WholeBatchMask(
                            prunePredicate, matchColumns, snapshot, addFile, mappingMode, physicalToLogical,
                            logicalToPhysical, partitionColumns, partitionColumns.Count > 0),
                        // A row group whose statistics prove the predicate deletes every live row unread (#502 5c).
                        Proof = prunePredicate is null ? null : ProofFor(
                            prunePredicate, snapshot, mappingMode,
                            _options.TrustStatisticsProofs ? await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false) : null),
                    })),
                    ExcludedRows = excluded,
                };

                await foreach (var selected in reader.ReadSelectedAsync(scan, cancellationToken).ConfigureAwait(false))
                {
                    var where = selected.Positions;
                    for (int i = 0; i < selected.Batch.Length; i++)
                        newDeletedIndices.Add(where[i]);

                    if (cdfEnabled && selected.Batch.Length > 0)
                    {
                        CaptureSelected(selected.Batch, where);
                        where.Explicit?.Dispose();
                    }
                    else
                    {
                        selected.Dispose();
                    }
                }
            }

            // A selected batch holds only the deleted rows, each at the file position `where` gives.
            void CaptureSelected(RecordBatch batch, RowPositions where)
            {
                var raw = RawBatchBuffers.Of(batch);
                var (logicalBatch, rawMatIds, rawMatVers) = ToDeletedRowsShape(batch);
                deletedRowBatches.Add(logicalBatch);
                deletedRowBuffers.Add(raw);
                unhanded.Add(raw);
                if (!rowTrackingEnabled)
                    return;
                var ids = new Int64ArrayWriter(batch.Length);
                var versions = new Int64ArrayWriter(batch.Length);
                for (int i = 0; i < batch.Length; i++)
                {
                    long? mid = rawMatIds is not null && !rawMatIds.IsNull(i) ? rawMatIds.GetValue(i) : null;
                    long? id = mid ?? (addFile.BaseRowId is { } ab ? ab + where[i] : (long?)null);
                    if (id is { } iv) ids.Append(iv); else ids.AppendNull();
                    long? mv = rawMatVers is not null && !rawMatVers.IsNull(i) ? rawMatVers.GetValue(i) : null;
                    if ((mv ?? addFile.DefaultRowCommitVersion) is { } vv) versions.Append(vv); else versions.AppendNull();
                }

                deletedRowTracking.Add((ids.Build(), versions.Build()));
            }

            // A raw batch as a scan returns it: logical names, no field ids, current schema, the hidden
            // materialized row-tracking columns taken off (their values kept to identify the deleted rows).
            (RecordBatch Batch, Int64Array? Ids, Int64Array? Versions) ToDeletedRowsShape(RecordBatch batch)
            {
                var logicalBatch = ToLogicalBatch(batch, snapshot.Schema, mappingMode, physicalToLogical);
                logicalBatch = ColumnMappingRecursive.StripParquetFieldIds(logicalBatch);
                Int64Array? rawMatIds = null, rawMatVers = null;
                if (matRowIdName is not null || matRowVerName is not null)
                {
                    (logicalBatch, rawMatIds, rawMatVers) = RowTracking.RowTrackingWriter
                        .StripMaterializedColumns(logicalBatch, matRowIdName, matRowVerName);
                }

                logicalBatch = ReconcileToTableShape(
                    logicalBatch, snapshot, addFile.PartitionValues, null, partitionColumns,
                    partitionColumns.Count > 0, logicalToPhysical, addFile.Path);
                return (logicalBatch, rawMatIds, rawMatVers);
            }

            if (newDeletedIndices.Count == 0)
                continue;

            totalDeleted += newDeletedIndices.Count;

            // Whole-file delete: every physical row is now gone, so the file can be dropped outright — a
            // metadata-only remove needing no deletion vector and no rewrite, in either mode. A file only PARTLY
            // matched is either rewritten without the matched rows (copy-on-write) or soft-deleted with a vector,
            // which needs DVs enabled; asked for vectors on a table without them, the delete is refused rather
            // than writing a vector a foreign reader would ignore.
            // The new rows exclude every row the vector already hid, so the two counts add.
            bool wholeFile = rawDeletedRows.Count + newDeletedIndices.Count == fileRows;

            if (!wholeFile && copyOnWrite)
            {
                // Rewritten after the scan, which writes its remove and add. Its change file is written below, from
                // the deleted rows this scan already captured, so the rewrite is told not to capture them again.
                (copyOnWriteTargets ??= new Dictionary<string, IReadOnlyCollection<long>>(StringComparer.Ordinal))
                    [addFile.Path] = newDeletedIndices;
            }
            else
            {
                if (!wholeFile && !deletionVectorsEnabled)
                {
                    throw new InvalidOperationException(
                        "DELETE was asked to soft-delete part of a data file with a deletion vector, and this table "
                        + "does not have deletion vectors enabled. Pass RowDeleteMode.CopyOnWrite (or no mode) to "
                        + "rewrite the affected files instead, or create the table with "
                        + "DeltaTable.CreateAsync(..., enableDeletionVectors: true).");
                }

                actions.Add(RemoveOf(addFile));
                removedPaths.Add(addFile.Path);

                if (!wholeFile)
                {
                    var newDv = await dvWriter.CreateAsync(
                        rawDeletedRows.Union(newDeletedIndices.ToArray(), null), cancellationToken).ConfigureAwait(false);
                    // The vector is ours; the file it masks is not — the re-add below names the SOURCE data file,
                    // which is live table data whatever becomes of this transaction.
                    written?.RecordDeletionVector(newDv);

                    actions.Add(addFile with
                    {
                        DeletionVector = newDv,
                        DataChange = true,
                        Stats = StatsWithLooseBounds(addFile.GetStatsJson(), fileRows),
                    });

                    // Record the exact rows this delete added (absolute positions), so a concurrent DV-delete
                    // of the same file can be reconciled row-by-row rather than aborting the whole file. A
                    // whole-file remove has no surviving rows to reconcile, so it records no edit (a concurrent
                    // delete of that file is a genuine file-level conflict).
                    dvEdits.Add(new DeleteDvEdit(addFile.Path, newDeletedIndices));
                }
            }

            // The change file for the deleted rows, whichever way the file went — removed, masked or rewritten — from
            // the rows the scan captured. They are the rows a scan returns, with their stable identity.
            if (changeData is not null)
            {
                for (int b = 0; b < deletedRowBatches.Count; b++)
                {
                    var trk = b < deletedRowTracking.Count ? deletedRowTracking[b] : ((Int64Array, Int64Array)?)null;
                    // Handed over: the change file releases what the read decoded for them once they are written.
                    unhanded.Hand(deletedRowBuffers[b]);
                    using var lease = new BatchLease(deletedRowBuffers[b]);
                    await changeData.AddAsync(
                        deletedRowBatches[b], DeltaLake.ChangeDataFeed.CdfConfig.Delete,
                        addFile.PartitionValues, cancellationToken, trk?.Item1, trk?.Item2, lease).ConfigureAwait(false);
                }
            }
        }

        if (changeData is not null)
            actions.AddRange(await changeData.CompleteAsync(cancellationToken).ConfigureAwait(false));

        long? nextRowId = null;
        if (copyOnWriteTargets is not null)
        {
            // The rewrite reads each file again, whole: the scan above may have skipped row groups and pages that
            // hold no matching row, and every one of those rows survives into the new file. It writes the remove,
            // the add and the row-id reservation exactly as a row-level copy-on-write delete does. Not the change file:
            // the scan wrote that from the rows it had already captured.
            var rewrite = await ComputeCopyOnWriteDeleteActionsAsync(
                RowSelection.ByPath(copyOnWriteTargets), snapshot, cancellationToken,
                rowIdStart: rowIdStart, written: written, writeChangeData: false).ConfigureAwait(false);
            System.Diagnostics.Debug.Assert(
                rewrite.RowsDeleted == copyOnWriteTargets.Values.Sum(p => (long)p.Count),
                "The rewrite must find live exactly the rows the scan matched.");
            actions.AddRange(rewrite.Actions);
            removedPaths.UnionWith(rewrite.RemovedPaths);
            nextRowId = rewrite.NextRowId;
        }

        return new DeleteActions(actions, removedPaths, totalDeleted, dvEdits, nextRowId);
    }

    /// <summary>The <c>remove</c> a DELETE writes for a file it changes. It carries the file's existing deletion
    /// vector and row-tracking fields; a partial delete follows it with a re-add under the new vector.</summary>
    // With the extended file metadata every other remove this library writes carries (Spark writes it on every
    // remove): without its size a whole-file DELETE recorded numRemovedBytes 0.
    private static RemoveFile RemoveOf(AddFile addFile) => new()
    {
        Path = addFile.Path,
        DeletionTimestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        DataChange = true,
        ExtendedFileMetadata = true,
        PartitionValues = addFile.PartitionValues,
        Size = addFile.Size,
        DeletionVector = addFile.DeletionVector,
        BaseRowId = addFile.BaseRowId,
        DefaultRowCommitVersion = addFile.DefaultRowCommitVersion,
    };

    /// <summary>
    /// Whether the DELETE mask can evaluate <paramref name="predicate"/> on any file, so a proof may stand in for
    /// it: no function call (the mask has no function registry) and every reference a top-level column of a type
    /// the mask can read a value from. One OR branch proven would otherwise remove files on a predicate whose
    /// other branch fails the read with an error, turning a DELETE that throws into one that commits. The mask
    /// resolves a name ignoring case and throws on an ambiguous one, and it cannot read a struct, array, map or
    /// variant, so a reference must match exactly one primitive column that way. A mixed-type comparison answers
    /// NULL rather than throwing, so it needs no exclusion.
    /// <para>Nor a column whose type has changed (#502 phase 5c review round 1): an older file's values are widened as
    /// they are read, and widening can raise on a value (a DATE widened to TIMESTAMP_NTZ overflows, checked, on a
    /// far-future day count). A proof that never reads the column would hide that error, as `d IS NULL OR id &gt;= 0`
    /// proven by its second branch would. Such a column proves nothing anyway: the file's statistics are of its old
    /// type, so <see cref="RowGroupPushdown.ToFileColumns"/> leaves it Unknown.</para>
    /// </summary>
    internal static bool EvaluatesEverywhere(Expressions.Predicate predicate, Schema.StructType schema)
    {
        var columns = new HashSet<string>(
            schema.Fields
                .GroupBy(f => f.Name, StringComparer.OrdinalIgnoreCase)
                .Where(g => g.Count() == 1 && g.Single().Type is Schema.PrimitiveType { TypeName: not "variant" }
                    && Schema.TypeWidening.GetTypeChanges(g.Single()).Count == 0)
                .Select(g => g.Key),
            StringComparer.OrdinalIgnoreCase);
        var types = schema.Fields
            .GroupBy(f => f.Name, StringComparer.OrdinalIgnoreCase)
            .Where(g => g.Count() == 1)
            .ToDictionary(g => g.Key, g => g.Single().Type, StringComparer.OrdinalIgnoreCase);
        return Visit(predicate);

        bool Visit(Expressions.Expression expression) => expression switch
        {
            Expressions.TruePredicate or Expressions.FalsePredicate or Expressions.LiteralExpression => true,
            Expressions.AndPredicate and => and.Children.All(Visit),
            Expressions.OrPredicate or => or.Children.All(Visit),
            Expressions.NotPredicate not => Visit(not.Child),
            Expressions.ComparisonPredicate cmp =>
                Visit(cmp.Left) && Visit(cmp.Right) && !CastsAString([cmp.Left, cmp.Right]),
            Expressions.UnaryPredicate unary => Visit(unary.Operand),
            Expressions.SetPredicate set =>
                Visit(set.Operand) && set.Values.All(Visit) && !CastsAString([set.Operand, .. set.Values]),
            Expressions.UnboundReference reference =>
                reference.NameParts.Count == 1 && columns.Contains(reference.Name),
            _ => false,
        };

        // A string compared with a non-string is cast, and under ANSI the cast raises on a value it cannot
        // read: `s = 5` over 'abc' is CAST_INVALID_INPUT. Whether it raises depends on the rows, which a proof
        // never reads -- `s = 5 OR id >= 0` would be proven by its second branch and the file deleted unread.
        // So such a comparison is not proven, wherever it sits (#589).
        bool CastsAString(IEnumerable<Expressions.Expression> operands)
        {
            bool anyString = false, anyOther = false;
            foreach (var operand in operands)
            {
                bool? isString = operand switch
                {
                    Expressions.LiteralExpression { Value.IsNull: true } => null,
                    Expressions.LiteralExpression literal => literal.Value.Type == Expressions.LiteralValue.Kind.String,
                    Expressions.UnboundReference reference when types.TryGetValue(reference.Name, out var type) =>
                        type is Schema.PrimitiveType p && (p.TypeName == "string"
                            || p.TypeName.StartsWith("varchar(", StringComparison.OrdinalIgnoreCase)
                            || p.TypeName.StartsWith("char(", StringComparison.OrdinalIgnoreCase)),
                    _ => null,
                };
                if (isString == true) anyString = true;
                else if (isString == false) anyOther = true;
            }

            return anyString && anyOther;
        }
    }

    /// <summary>
    /// Whether <paramref name="predicate"/> is TRUE for every row of <paramref name="addFile"/>, as far as its
    /// statistics and partition values can prove: AND needs every child proven, OR one. A part over partition
    /// columns alone is decided by <see cref="MatchesEveryRow"/>; any other part must be a leaf
    /// <see cref="DeltaFilePruner.ProvesEveryRowTrue"/> proves. NOT and everything else is not proven, which
    /// reads the file.
    /// </summary>
    /// <remarks>A partition-only part is evaluated through <see cref="MaskFor"/>, which is configured as the
    /// constraint enforcer is (#589), so DELETE and ADD CONSTRAINT prove with the rules they check rows by.</remarks>
    private static bool ProvesEveryRow(
        Expressions.Predicate predicate, AddFile addFile, DeltaFileStats stats, DeltaFilePruner pruner,
        Apache.Arrow.Schema? partitionSchema, Snapshot.Snapshot snapshot) => predicate switch
    {
        Expressions.TruePredicate => true,
        _ when partitionSchema is not null
            && ReferencesOnlyPartitionColumns(predicate, snapshot.Metadata.PartitionColumns)
            => MatchesEveryRow(addFile, partitionSchema, snapshot, MaskFor(predicate)),
        Expressions.AndPredicate and => and.Children.All(
            c => ProvesEveryRow(c, addFile, stats, pruner, partitionSchema, snapshot)),
        Expressions.OrPredicate or => or.Children.Any(
            c => ProvesEveryRow(c, addFile, stats, pruner, partitionSchema, snapshot)),
        _ => pruner.ProvesEveryRowTrue(stats, predicate),
    };

    /// <summary>
    /// Whether the DELETE mask is TRUE for <paramref name="addFile"/>'s rows, for a predicate over partition
    /// columns alone, which has one answer for all of them. The mask is the real one, run on a single row
    /// built from the file's partition values exactly as a read builds them, so the answer is the one a full
    /// read would give each row. Bounds from the statistics evaluator are not trusted for it: they only ever
    /// decided which files to skip, where a wrong answer misses rows, and here it would delete them.
    /// </summary>
    private static bool MatchesEveryRow(
        AddFile addFile, Apache.Arrow.Schema partitionSchema, Snapshot.Snapshot snapshot,
        Func<RecordBatch, BooleanArray> predicate)
    {
        var noColumns = new RecordBatch(new Apache.Arrow.Schema.Builder().Build(), [], 1);
        var mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
        var row = Partitioning.PartitionUtils.AddPartitionColumns(
            noColumns, partitionSchema, addFile.PartitionValues, snapshot.Metadata.PartitionColumns,
            ColumnMapping.BuildLogicalToPhysicalMap(snapshot.Schema, mappingMode), addFile.Path);
        try
        {
            var mask = predicate(row);
            try
            {
                return !mask.IsNull(0) && mask.GetValue(0) == true;
            }
            finally
            {
                // A bare boolean partition column answers with the row's own column: release, don't dispose.
                Parquet.BatchSelector.Release(mask, row);
            }
        }
        finally
        {
            row.Dispose();
        }
    }

    /// <summary>
    /// True when every column <paramref name="predicate"/> references is a partition column. A node kind this
    /// does not know, or a function call (the DELETE mask has no function registry), answers false, so the
    /// file is read: a reference it cannot see could be a data column. So does a reference to a struct field,
    /// even one whose dotted name is a partition column's.
    /// </summary>
    internal static bool ReferencesOnlyPartitionColumns(
        Expressions.Predicate predicate, IReadOnlyList<string> partitionColumns)
    {
        if (partitionColumns.Count == 0)
            return false;
        var partitions = new HashSet<string>(partitionColumns, StringComparer.Ordinal);
        return Visit(predicate);

        bool Visit(Expressions.Expression expression) => expression switch
        {
            Expressions.TruePredicate or Expressions.FalsePredicate or Expressions.LiteralExpression => true,
            Expressions.AndPredicate and => and.Children.All(Visit),
            Expressions.OrPredicate or => or.Children.All(Visit),
            Expressions.NotPredicate not => Visit(not.Child),
            Expressions.ComparisonPredicate cmp => Visit(cmp.Left) && Visit(cmp.Right),
            Expressions.UnaryPredicate unary => Visit(unary.Operand),
            Expressions.SetPredicate set => Visit(set.Operand) && set.Values.All(Visit),
            // A nested reference a.b shares its Name with a top-level column literally called "a.b".
            Expressions.UnboundReference reference =>
                reference.NameParts.Count == 1 && partitions.Contains(reference.Name),
            _ => false,
        };
    }

    /// <summary>
    /// Updates rows matching the predicate. The <paramref name="updater"/> function
    /// receives matching rows and returns modified rows. Non-matching rows are
    /// preserved unchanged. Affected files are rewritten. As with the functional
    /// <see cref="DeleteAsync(Func{RecordBatch, BooleanArray}, CancellationToken)"/>, a concurrent add of any
    /// file is taken to match the opaque predicate (concurrentAppend, precise to the isolation level).
    /// Returns the number of rows updated and the committed version.
    /// <para>A file holding an updated row is changed as <paramref name="mode"/> says. Null (the default) lets the
    /// table decide, as a DELETE does: on a table with <c>delta.enableDeletionVectors</c> the updated rows are masked
    /// by the file's deletion vector (the file is removed and re-added under the new vector, with loose statistics)
    /// and their post-images written to a new file, keeping their stable row ids, as Spark's UPDATE writes them; on
    /// one without, the file is rewritten with the updated rows changed and the rest copied (copy-on-write).
    /// <see cref="RowDeleteMode.DeletionVector"/> on a table without deletion vectors refuses an UPDATE that would
    /// mask part of a file. In both modes a file whose every live row is updated is removed whole, and the change
    /// data feed is the same. An UPDATE that writes deletion vectors still conflicts with a concurrent commit that
    /// changed a file it changed: an update cannot be rebased row by row.</para>
    /// </summary>
    public ValueTask<(long RowsUpdated, long Version)> UpdateAsync(
        Func<RecordBatch, BooleanArray> predicate,
        Func<RecordBatch, RecordBatch> updater,
        CancellationToken cancellationToken = default,
        CommitProperties? commitProperties = null,
        RowDeleteMode? mode = null)
        => UpdateCoreAsync(predicate, updater, prunePredicate: null, readPredicates: [],
            opaquePredicate: true, cancellationToken, commitProperties, mode);

    /// <summary>
    /// Updates rows matching an analyzable <see cref="Expressions.Predicate"/>. As with the analyzable
    /// <see cref="DeleteAsync(Expressions.Predicate, CancellationToken)"/>, files whose statistics prove no
    /// row matches are skipped without being read, and the predicate becomes the operation's read-set so a
    /// concurrent commit adding a file that matches it is a conflict (concurrentAppend), precise to the
    /// isolation level. Returns the number of rows updated and the committed version.
    /// <para>A file holding an updated row is changed as <paramref name="mode"/> says; see
    /// <see cref="UpdateAsync(Func{RecordBatch, BooleanArray}, Func{RecordBatch, RecordBatch}, CancellationToken, CommitProperties?, RowDeleteMode?)"/>.</para>
    /// </summary>
    public ValueTask<(long RowsUpdated, long Version)> UpdateAsync(
        Expressions.Predicate predicate,
        Func<RecordBatch, RecordBatch> updater,
        CancellationToken cancellationToken = default,
        CommitProperties? commitProperties = null,
        RowDeleteMode? mode = null)
    {
        // Its clock words read once for the whole UPDATE (#801), at the instant its constraints and generated
        // columns read theirs too.
        predicate = predicate ?? throw new ArgumentNullException(nameof(predicate));
        return UpdatePinnedAsync();

        async ValueTask<(long RowsUpdated, long Version)> UpdatePinnedAsync()
        {
            using var operationClock = OperationClock.Begin();
            var resolved = ResolveClockWords(predicate);
            return await UpdateCoreAsync(MaskFor(resolved), updater, prunePredicate: resolved,
                readPredicates: [resolved], opaquePredicate: false, cancellationToken, commitProperties, mode)
                .ConfigureAwait(false);
        }
    }

    private async ValueTask<(long RowsUpdated, long Version)> UpdateCoreAsync(
        Func<RecordBatch, BooleanArray> predicate,
        Func<RecordBatch, RecordBatch> updater,
        Expressions.Predicate? prunePredicate,
        IReadOnlyList<Expressions.Predicate> readPredicates,
        bool opaquePredicate,
        CancellationToken cancellationToken,
        CommitProperties? commitProperties,
        RowDeleteMode? mode)
    {
        ThrowIfDisposed();
        var snapshot = CurrentSnapshot;
        // UPDATE is a data change, and its post-image is re-validated below, so a constrained
        // table is writable here rather than refused.
        ValidateWritable(
            snapshot, isAppend: false,
            handling: WriteTimeExpressionHandling.ValidatedHere);

        // The rewrite's post-image files are written before the commit is attempted, and there is no
        // transaction here for a host to abort — so a conflict takes them back rather than orphaning them.
        return await CollectOnFailureAsync(async written =>
        {
            var plan = await ComputeUpdateActionsAsync(
                snapshot, predicate, updater, cancellationToken, prunePredicate, written: written, mode: mode)
                .ConfigureAwait(false);

            // An UPDATE reads exactly the files it rewrites, so — like DELETE — the removed paths are both its
            // read-set (concurrentDeleteRead) and its planned removes (delete/delete). The analyzable overload
            // additionally records its read predicate so a concurrent add that matches it conflicts; the
            // functional one cannot describe its condition, so ANY concurrent add matches it. Route it
            // through the OCC loop so a single-shot UPDATE rebases past a non-conflicting concurrent commit
            // instead of throwing — its copy-on-write post-image add's row-tracking baseRowId is re-derived on
            // rebase (a conflict on any file it rewrote aborts first, so the survivors' ids stay valid).
            long committed = await CommitOccAsync(
                snapshot, plan.Actions,
                new ReadSet
                {
                    Files = plan.RemovedPaths, Predicates = readPredicates, OpaquePredicate = opaquePredicate,
                },
                IsolationFor(snapshot, plan.Actions), "UPDATE",
                rebaseSafe: true, cancellationToken, written: written,
                isBlindAppend: false, commitProperties: commitProperties,
                operationMetrics: committing => DmlOperationMetrics.ForUpdate(committing, plan.TotalUpdated),
                operationParameters: DmlOperationParameters.ForConditions(
                    [DmlOperationParameters.Render(opaquePredicate ? null : prunePredicate)]))
                .ConfigureAwait(false);

            return (plan.TotalUpdated, committed);
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The remove/add (and CDC) actions an UPDATE produces, the paths it rewrote, and the row
    /// count — everything a commit needs, without committing. Shared by the auto-committing
    /// <see cref="UpdateAsync(Expressions.Predicate, Func{RecordBatch, RecordBatch}, CancellationToken, CommitProperties?, RowDeleteMode?)"/> and the transactional <see cref="DeltaTransaction"/> path.</summary>
    internal sealed record UpdateActions(
        IReadOnlyList<DeltaAction> Actions, ISet<string> RemovedPaths, long TotalUpdated, long NextRowId);

    /// <summary>
    /// Computes the actions for an UPDATE against <paramref name="snapshot"/> WITHOUT committing. Like a
    /// DELETE, the removed-file paths double as the read-set: an UPDATE reads exactly the files it rewrites,
    /// so a concurrent commit that removed one of them is the conflict that must abort it.
    /// <para><paramref name="prunePredicate"/> skips files whose statistics prove no row can match, exactly
    /// as in <see cref="ComputeDeleteActionsAsync"/> — a pruned file has no matching row to update, so the
    /// removed-file set is unchanged; only the read is avoided.</para>
    /// </summary>
    /// <param name="rowIdStart">Where the rewrite's post-image adds begin reserving stable row ids — see
    /// <see cref="ComputeWriteActionsAsync"/>' parameter of the same name. Null starts at the snapshot's mark.</param>
    /// <param name="written">Records the post-image and change-data files this rewrite creates. The files it
    /// REMOVES are not recorded: they are the table's current data until this commit lands, so an abort must
    /// leave them exactly where they are.</param>
    internal async ValueTask<UpdateActions> ComputeUpdateActionsAsync(
        Snapshot.Snapshot snapshot,
        Func<RecordBatch, BooleanArray> predicate,
        Func<RecordBatch, RecordBatch> updater,
        CancellationToken cancellationToken,
        Expressions.Predicate? prunePredicate = null,
        long? rowIdStart = null,
        WrittenFileLedger? written = null,
        RowDeleteMode? mode = null)
    {
        using var operationClock = OperationClock.Begin();   // one instant for the operation (#801, #828 review)
        if (prunePredicate is not null)
            RefuseUnanalyzable(prunePredicate, snapshot);

        var actions = new List<DeltaAction>();
        var removedPaths = new HashSet<string>(StringComparer.Ordinal);
        long totalUpdated = 0;

        // As a DELETE decides it (see DeletesByCopyOnWrite): deletion vectors where the table enables them, unless
        // the caller says otherwise. With them, a file holding an updated row keeps its other rows where they are:
        // the updated rows are masked by the file's deletion vector and their post-images written to a new file, as
        // Spark's UPDATE writes them. A file whose every live row is updated is removed whole either way.
        bool copyOnWrite = DeletesByCopyOnWrite(snapshot, mode);
        bool deletionVectorsEnabled = DeletionVectors.DeletionVectorConfig.IsEnabled(
            snapshot.Metadata.Configuration);
        var dvWriter = copyOnWrite ? null : NewDeletionVectorWriter();

        // Parsed once for the whole rewrite rather than per batch. Create refuses an expression
        // this writer cannot read, which is what keeps the UPDATE fail-closed on a table whose
        // constraint is outside the grammar.
        var constraints = DeltaConstraintEnforcer.Create(snapshot);
        var generatedColumns = DeltaGeneratedColumns.Create(snapshot);

        bool cdfEnabled = DeltaLake.ChangeDataFeed.CdfConfig.IsEnabled(
            snapshot.Metadata.Configuration);
        // Every rewritten file's pre- and post-images go to the same change files, one per partition (#723).
        await using var changeData = cdfEnabled ? NewChangeDataSink(snapshot, written) : null;
        var pruner = prunePredicate is null ? null : new DeltaFilePruner(
            snapshot.Schema, snapshot.Metadata.PartitionColumns,
            _options.PreferTypedCheckpointStats);

        // ColumnMappingRecursive reads the physical names / field ids off the schema itself — no flat maps needed.
        var mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);

        // Row tracking through the copy-on-write rewrite: an UPDATE moves every row of a modified file to a new
        // file, so a row's id can no longer be derived from position. Materialize each row's ORIGINAL id +
        // commit version into the declared hidden columns (a matched row's version is left NULL, so it takes the
        // new add's defaultRowCommitVersion: this commit's, re-derived if it rebases; an untouched-but-rewritten
        // row keeps its original). A fresh baseRowId/defaultRowCommitVersion still goes on the new add (spec: the
        // null-materialized fallback).
        bool assignRowIds = DeltaLake.RowTracking.RowTrackingConfig.IsSupported(snapshot.Protocol);
        bool rowTrackingEnabled = DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(snapshot.Metadata.Configuration);
        var (matRowIdName, matRowVerName) = DeltaLake.RowTracking.RowTrackingConfig
            .TryGetMaterializedColumnNames(snapshot.Metadata.Configuration);
        bool materializeIds = rowTrackingEnabled && matRowIdName is not null && matRowVerName is not null;
        long newVersion = snapshot.Version + 1;
        long nextRowId = assignRowIds ? rowIdStart ?? snapshot.RowIdHighWaterMark : 0;

        foreach (var addFile in snapshot.ActiveFiles.Values)
        {
            if (pruner is not null && !pruner.ShouldInclude(addFile, prunePredicate!))
                continue; // stats prove no row here matches — nothing to update, skip the read

            // Each batch is processed as it is read, so a file is never held whole for the UPDATE's sake (#728): with
            // deletion vectors only the post-images are kept; copy-on-write keeps what the rewrite will write. When
            // materializing row ids, ReadFileAsync surfaces each surviving row's resolved id + commit version,
            // row-aligned per emitted batch.
            var srcIds = materializeIds ? new List<Int64Array?>() : null;
            var srcVers = materializeIds ? new List<Int64Array?>() : null;
            // A deletion vector addresses rows by their position in the file.
            var srcPositions = copyOnWrite ? null : new List<Int64Array?>();
            long liveRows = 0;

            // Evaluate predicate and apply updates
            bool fileModified = false;
            // With deletion vectors: how many live rows the UPDATE left alone, and the positions of those it changed.
            long keptHere = 0;
            var changedPositions = copyOnWrite ? null : new List<long>();
            // The output rows by destination: an updated row whose partition values changed moves to its new
            // partition (#519). Each output batch carries the ORIGINAL id + commit version to materialize (null =
            // no tracking). An UPDATE keeps EVERY row (matched rows updated in place, the rest copied), so each
            // output row carries its source id; a matched row's version is NULL (the new add's default, so this
            // commit's), an untouched row keeps its original.
            var router = new PartitionRouter(snapshot, mappingMode, materializeIds);
            var preimages = new List<RecordBatch>();
            var postimages = new List<RecordBatch>();
            // Paired 1:1 with preimages/postimages: the identity to materialize in each change file.
            var changeTracking = new List<(Int64Array PreIds, Int64Array PreVers,
                                           Int64Array PostIds, Int64Array PostVers)>();
            var read = new DmlReadBuffers();
            BatchLease? changeLease = null;
            try
            {
                int bi = -1;
                await foreach (var batch in ReadFileAsync(
                    addFile, null, snapshot, cancellationToken, srcIds, srcVers, srcPositions).ConfigureAwait(false))
                {
                    bi++;
                    var batchIds = srcIds is not null && bi < srcIds.Count ? srcIds[bi] : null;
                    var batchVers = srcVers is not null && bi < srcVers.Count ? srcVers[bi] : null;
                    var positions = srcPositions is not null && bi < srcPositions.Count ? srcPositions[bi] : null;
                    var raw = read.Add(batch, positions, batchIds, batchVers);
                    // What this batch's rows are handed on in, for the rewrite or the change files.
                    var handedOn = new List<IArrowArray?>();
                    bool keptWhole = false;
                    try
                    {
                        liveRows += batch.Length;
                        router.See(batch);
                        var mask = predicate(batch);
                        int matchCount = CountTrue(mask);

                        if (matchCount == 0)
                        {
                            if (copyOnWrite)
                            {
                                // Untouched but (once the file is modified) rewritten: keep every row's original id +
                                // version. Released with the file, once the rewrite has written it.
                                router.Add(batch, batchIds is not null && batchVers is not null
                                    ? (batchIds, batchVers) : ((Int64Array, Int64Array)?)null, mayMove: false);
                                keptWhole = true;
                            }
                            else
                            {
                                keptHere += batch.Length; // they stay in the file
                            }
                            continue;
                        }

                        fileModified = true;
                        totalUpdated += matchCount;

                        var matchRows = new List<int>();
                        var keepRows = new List<int>();

                        for (int i = 0; i < batch.Length; i++)
                        {
                            if (!mask.IsNull(i) && mask.GetValue(i) == true)
                                matchRows.Add(i);
                            else
                                keepRows.Add(i);
                        }

                        if (changedPositions is not null)
                        {
                            foreach (int i in matchRows)
                            {
                                if (positions is null || positions.IsNull(i))
                                {
                                    throw new InvalidOperationException(
                                        $"UPDATE could not resolve the position of a row it changed in '{addFile.Path}', "
                                        + "which a deletion vector needs. Pass RowDeleteMode.CopyOnWrite as the UPDATE's "
                                        + "mode to rewrite the file instead.");
                                }
                                changedPositions.Add(positions.GetValue(i)!.Value);
                            }
                        }

                        if (matchRows.Count > 0)
                        {
                            var matchBatch = TakeRowsFromBatch(batch, matchRows);
                            // Kept for the change files alone: the post-image's own entries keep what the rewrite reads.
                            if (cdfEnabled)
                                handedOn.Add(matchBatch);
                            var updatedBatch = updater(matchBatch);
                            handedOn.Add(updatedBatch);
                            ThrowIfUpdaterChangedTypes(matchBatch, updatedBatch, snapshot.Schema);
                            ThrowIfUpdaterChangedIdentity(matchBatch, updatedBatch, snapshot.Schema);
                            ThrowIfPartitionColumnsRetyped(updatedBatch, snapshot, "UPDATE");

                            // Only the post-image. Rows the predicate did not match are copied through
                            // untouched: they were already in the table, so re-checking them would refuse
                            // an unrelated UPDATE over data another engine wrote under semantics we do not
                            // share, and would be work with nothing to find.
                            // As the write path does: partition values as stored before any expression reads them, then
                            // a NULL the table declares impossible refused. The partition columns in their canonical
                            // Arrow forms first, as on the write path: the rule reads only those (a StringView's empty
                            // string went through unrefused).
                            updatedBatch = PreparePostImage(updatedBatch, snapshot, generatedColumns, constraints);
                            handedOn.Add(updatedBatch);

                            // Matched rows keep their id; their commit version advances to this commit (they changed). It is
                            // materialized as NULL, so a reader takes the new file's defaultRowCommitVersion, as Spark's
                            // UPDATE leaves it: a commit that rebases past a concurrent one re-derives that default for the
                            // version it lands at, and a materialized value would keep the version first attempted.
                            var matchIds = batchIds is not null ? TakeIds(batchIds, matchRows) : null;
                            handedOn.Add(matchIds);
                            router.Add(updatedBatch, matchIds is not null
                                ? (matchIds, AllNullInt64(matchRows.Count))
                                : ((Int64Array, Int64Array)?)null, mayMove: true);

                            // Collect preimage and postimage for CDC, each with the touched rows' identity. Both images
                            // are the SAME rows, so both carry the same ids; only the commit version differs — the
                            // pre-image belongs to the version that last wrote it, the post-image to this one (NULL, which
                            // a change file's reader resolves to the commit that wrote it, wherever a rebase lands it).
                            if (cdfEnabled)
                            {
                                preimages.Add(matchBatch);
                                postimages.Add(updatedBatch);
                                if (rowTrackingEnabled)
                                {
                                    var ids = matchIds ?? AllNullInt64(matchRows.Count);
                                    var trk = (
                                        ids,
                                        batchVers is not null ? TakeIds(batchVers, matchRows) : AllNullInt64(matchRows.Count),
                                        ids,
                                        AllNullInt64(matchRows.Count));
                                    changeTracking.Add(trk);
                                    handedOn.AddRange([trk.Item1, trk.Item2, trk.Item4]);
                                }
                            }
                        }

                        if (keepRows.Count > 0 && !copyOnWrite)
                        {
                            // They stay in the file, whose deletion vector masks only the updated rows.
                            keptHere += keepRows.Count;
                        }
                        else if (keepRows.Count > 0)
                        {
                            // Untouched rows in a modified file: original id + original commit version.
                            var kept = TakeRowsFromBatch(batch, keepRows);
                            var keptTracking = batchIds is not null && batchVers is not null
                                ? (TakeIds(batchIds, keepRows), TakeIds(batchVers, keepRows))
                                : ((Int64Array, Int64Array)?)null;
                            handedOn.AddRange([kept, keptTracking?.Item1, keptTracking?.Item2]);
                            router.Add(kept, keptTracking, mayMove: false);
                        }
                    }
                    finally
                    {
                        // A batch gathered from is released now, but what its gathers share.
                        if (!keptWhole)
                            DmlReadBuffers.ReleaseBatch(raw, handedOn);
                    }
                }

                if (!fileModified)
                    continue;

                if (copyOnWrite || keptHere == 0)
                {
                    // Each destination as its own file: the stayers under the source's partition directory, each moved
                    // group under its new one. The remove, adds and statistics are built as the row-level rewrites build
                    // them. With deletion vectors and no live row left alone, the file is removed and the post-images
                    // written to a new file, as Spark removes such a file.
                    nextRowId = await WriteRewriteGroupsAsync(
                        snapshot, addFile, mappingMode, router, materializeIds, matRowIdName, matRowVerName,
                        assignRowIds, nextRowId, newVersion, actions, written, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    // Before anything of this file is written: a vector a foreign reader would ignore is never written
                    // into a table that does not enable them (#524).
                    if (!deletionVectorsEnabled)
                    {
                        throw new InvalidOperationException(
                            "UPDATE was asked to mask rows of a data file with a deletion vector, and this table does not "
                            + "have deletion vectors enabled. Pass RowDeleteMode.CopyOnWrite (or no mode) as the UPDATE's "
                            + "mode to rewrite the affected files instead, or create the table with "
                            + "DeltaTable.CreateAsync(..., enableDeletionVectors: true).");
                    }

                    // The post-images alone, each under the partition its row now belongs to: the other rows stay put.
                    nextRowId = await WriteRewriteGroupsAsync(
                        snapshot, addFile, mappingMode, router, materializeIds, matRowIdName, matRowVerName,
                        assignRowIds, nextRowId, newVersion, actions, written, cancellationToken,
                        removeSource: false).ConfigureAwait(false);

                    var existing = addFile.DeletionVector is not null
                        ? await _dvReader.ReadAsync(addFile.DeletionVector, cancellationToken).ConfigureAwait(false)
                        : RoaringPositionBitmap.Empty;
                    var newDv = await dvWriter!.CreateAsync(
                        existing.Union(RoaringPositionBitmapBuilder.SortedDistinct(changedPositions!), null),
                        cancellationToken).ConfigureAwait(false);
                    // The vector is ours; the file it masks is not: the re-add names live table data.
                    written?.RecordDeletionVector(newDv);
                    actions.Add(RemoveOf(addFile));
                    actions.Add(addFile with
                    {
                        DeletionVector = newDv,
                        DataChange = true,
                        // The read skipped only the rows the existing vector hid, so the two give the physical count.
                        Stats = StatsWithLooseBounds(addFile.GetStatsJson(), liveRows + existing.Count),
                    });
                }
                removedPaths.Add(addFile.Path);

                // The update pre- and post-images, into the operation's change files.
                if (changeData is not null)
                {
                    changeLease = read.HandToChangeFiles(ChangeRowsOf());
                    for (int b = 0; b < preimages.Count; b++)
                    {
                        var trk = b < changeTracking.Count ? changeTracking[b] : default;
                        await changeData.AddAsync(
                            preimages[b], DeltaLake.ChangeDataFeed.CdfConfig.UpdatePreimage,
                            addFile.PartitionValues, cancellationToken, trk.PreIds, trk.PreVers, changeLease)
                            .ConfigureAwait(false);
                    }
                    for (int b = 0; b < postimages.Count; b++)
                    {
                        var trk = b < changeTracking.Count ? changeTracking[b] : default;
                        // A post-image row belongs to the partition the row now lives in, so the change files split
                        // as the data did.
                        foreach (var (target, _, post, aligned) in router.Split(postimages[b], trk.PostIds, trk.PostVers))
                        {
                            await changeData.AddAsync(
                                post, DeltaLake.ChangeDataFeed.CdfConfig.UpdatePostimage,
                                target ?? addFile.PartitionValues, cancellationToken, aligned[0], aligned[1], changeLease)
                                .ConfigureAwait(false);
                        }
                    }
                }
            }
            finally
            {
                // The change files release their rows once written; without any, everything read goes now.
                (changeLease ?? read.HandToChangeFiles(ChangeRowsOf())).Dispose();
            }

            IEnumerable<IArrowArray?> ChangeRowsOf() => ChangeRows(
                preimages.Concat(postimages),
                changeTracking.SelectMany(t => new[] { ((Int64Array?)t.PreIds, (Int64Array?)t.PreVers), (t.PostIds, t.PostVers) }));
        }

        if (changeData is not null)
            actions.AddRange(await changeData.CompleteAsync(cancellationToken).ConfigureAwait(false));

        // Persist the advanced row-id high-water mark (same source of truth the append path maintains).
        if (assignRowIds && nextRowId > snapshot.RowIdHighWaterMark)
            actions.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(nextRowId));

        return new UpdateActions(actions, removedPaths, totalUpdated, nextRowId);
    }

    /// <summary>
    /// Readies the rows an UPDATE (or a MERGE's matched update) changed for the table, as the write path readies
    /// an append's: the partition columns in their canonical Arrow forms and their values as stored, generated
    /// columns recomputed, then a NULL the table declares impossible, a CHECK constraint and NOT NULL refused.
    /// </summary>
    private static RecordBatch PreparePostImage(
        RecordBatch updatedBatch, Snapshot.Snapshot snapshot,
        DeltaGeneratedColumns? generatedColumns, DeltaConstraintEnforcer? constraints,
        IReadOnlyCollection<string>? assignedColumns = null)
    {
        updatedBatch = WriteTypeNormalization.NormalizeColumns(
            updatedBatch, snapshot.Metadata.PartitionColumns);
        updatedBatch = Partitioning.PartitionUtils.NormalizePartitionValues(
            updatedBatch, snapshot.Metadata.PartitionColumns, snapshot.Schema, refuseNulls: false);
        updatedBatch = generatedColumns?.Recompute(updatedBatch, assignedColumns) ?? updatedBatch;
        updatedBatch = Partitioning.PartitionUtils.NormalizePartitionValues(
            updatedBatch, snapshot.Metadata.PartitionColumns, snapshot.Schema, refuseNulls: true,
            generatedColumns?.ColumnNames);
        constraints?.Validate(updatedBatch);
        DeltaNotNullEnforcer.Validate(updatedBatch, snapshot.Schema);
        return updatedBatch;
    }

    // Reorders/subsets a resolved row-id (or commit-version) array to match a rewritten batch's row order.
    // This is the take kernel with the type fixed, so it gathers value slots rather than round-tripping each
    // row through Int64Array.Builder.
    private static Int64Array TakeIds(Int64Array src, List<int> idx) =>
        (Int64Array)ArrowCompute.Take(src, idx);

    // A constant Int64 column (the commit version assigned to every matched/updated row). Tiled by Repeat
    // rather than appended per row, which also drops the validity buffer a builder allocates for a column
    // that has no nulls to record.
    // first, first + 1, ..., first + n - 1: the stable ids of n rows written in order from first.
    internal static Int64Array SequentialInt64(long first, int n)
    {
        var values = new Int64ArrayWriter(n);
        for (int i = 0; i < n; i++)
            values.Append(first + i);
        return values.Build();
    }

    private static Int64Array ConstInt64(long value, int n) =>
        (Int64Array)ArrowCompute.Repeat(
            Apache.Arrow.Types.Int64Type.Default, BitConverter.GetBytes(value), n);

    private static int CountTrue(BooleanArray mask)
    {
        int count = 0;
        for (int i = 0; i < mask.Length; i++)
            if (!mask.IsNull(i) && mask.GetValue(i) == true)
                count++;
        return count;
    }

    // The Hive-style directory a file with these partition values belongs under. Spelled per this table's
    // configured PartitionPathSpelling, with the escape decision that Spark makes from Shell.WINDOWS taken
    // from what THIS table's storage declares it cannot hold — see PartitionPathSpelling for why the
    // storage rather than the writing process. Funnelled through one helper so the write paths cannot
    // drift apart: two sites spelling one partition differently would scatter a partition across two
    // directories, which readers tolerate but nobody wants to debug.
    private string BuildPartitionPath(IReadOnlyDictionary<string, string> partitionValues) =>
        DeltaPath.BuildPartitionPath(
            partitionValues, _options.PartitionPathSpelling, _fs.PathConstraints);

    // The canonical identity of ONE partition (for dynamic partition overwrite set membership and compaction
    // grouping): one length-prefixed key/value pair per partition column, sorted and concatenated, so no value,
    // whatever characters it holds, can pass for NULL or reach into the next pair. Every key is spelled
    // PHYSICALLY when the table has column mapping — so a physical-keyed entry (the spec convention) and a
    // logical-keyed one (older engineered-wood commits) canonicalize identically. The map's spelling is decided
    // once, from its keys (see PartitionValueKeys): translating keys that were already physical as if they were
    // logical merged two partitions of a table whose renamed partition column's logical name is another's
    // physical name. Each partition column contributes one pair, so a missing key, JSON null and every other
    // spelling PartitionNulls reads as NULL are one partition (older checkpoints left a NULL's key out; Spark
    // writes it as null).
    internal static string CanonicalPartitionKey(
        IReadOnlyDictionary<string, string> values,
        IReadOnlyList<string> partitionColumns,
        IReadOnlyDictionary<string, string>? logicalToPhysical,
        Schema.StructType schema)
    {
        var parts = new List<string>(partitionColumns.Count);
        foreach (var column in partitionColumns)
        {
            string key = PartitionValueKeys.ToPhysical(column, physicallyKeyed: false, logicalToPhysical);
            string? value = PartitionValueOrNull(values, column, partitionColumns, logicalToPhysical, schema);
            var inv = System.Globalization.CultureInfo.InvariantCulture;
            parts.Add(key.Length.ToString(inv) + ":" + key
                + (value is null ? "-" : "=" + value.Length.ToString(inv) + ":" + value));
        }
        parts.Sort(StringComparer.Ordinal);
        return string.Concat(parts);
    }

    // A file's value for one partition column in the map's own spelling (PartitionValueKeys), or null for a
    // missing key or any spelling PartitionNulls reads as NULL.
    private static string? PartitionValueOrNull(
        IReadOnlyDictionary<string, string> values, string column, IReadOnlyList<string> partitionColumns,
        IReadOnlyDictionary<string, string>? logicalToPhysical, Schema.StructType schema)
    {
        if (!PartitionValueKeys.TryGet(values, column, partitionColumns, logicalToPhysical, out var value))
            return null;
        return PartitionNulls.IsNull(value, IsStringColumn(schema, column)) ? null : value;
    }

    private static bool IsStringColumn(Schema.StructType schema, string column) =>
        schema.Fields.FirstOrDefault(f => string.Equals(f.Name, column, StringComparison.Ordinal))?.Type
            is Schema.PrimitiveType { TypeName: "string" };

    // True when `fileValues` matches every entry in `filter` (partition-overwrite file selection). A file matches
    // only if it carries each filter key with the exact same value (ordinal string compare — partition values are
    // stored as strings). Keys are validated to be partition columns before this is called. `filter` keys are the
    // user-facing LOGICAL names; under column mapping a file's partitionValues are keyed by the PHYSICAL name
    // (the Delta-spec convention — physical keys survive a partition-column rename), while files written before
    // that convention are logical-keyed — so each filter key is looked up in the map's own spelling, decided from
    // every partition column (see PartitionValueKeys). Both sides are read by the PartitionNulls rule, so a
    // filter of null or "" matches a file whose value is NULL in any spelling, a missing key included.
    private static bool PartitionValuesMatch(
        IReadOnlyDictionary<string, string> fileValues, IReadOnlyDictionary<string, string> filter,
        IReadOnlyList<string> partitionColumns, Schema.StructType schema,
        IReadOnlyDictionary<string, string>? logicalToPhysical = null)
    {
        foreach (var kv in filter)
        {
            string? v = PartitionValueOrNull(fileValues, kv.Key, partitionColumns, logicalToPhysical, schema);
            string? wanted = PartitionNulls.IsNull(kv.Value, IsStringColumn(schema, kv.Key)) ? null : kv.Value;
            if (!string.Equals(v, wanted, StringComparison.Ordinal))
                return false;
        }
        return true;
    }

    private static RecordBatch TakeRowsFromBatch(RecordBatch batch, List<int> rows) =>
        ArrowCompute.Take(batch, batch.Schema, rows);

    /// <summary>
    /// The decoded buffers of the batches a DML reads from one file, with the per-row arrays the read hands with each
    /// (positions, row ids, versions), released once nothing reads them (#865). Nothing disposed them before, so each
    /// file a DML read left its whole decode for the collector, out of sight of the memory budget.
    /// <para>A batch whose rows are only gathered is released as soon as its gathers are built, keeping what they share
    /// (a gather of a view or dictionary column shares the read's buffers): <see cref="ReleaseBatch"/>. A batch kept
    /// whole, for the rewrite to write, is released with the file, once the rewrite is written:
    /// <see cref="HandToChangeFiles"/>. The operation's change files write their rows later, so those rows, and the
    /// read's buffers they share, go to them under a lease, and are released once written. Releasing a buffer twice
    /// releases it once, so a batch released early is safely recorded for the file too.</para>
    /// </summary>
    private sealed class DmlReadBuffers
    {
        private RawBatchBuffers? _file;

        /// <summary>Records <paramref name="batch"/> as read, with <paramref name="alongside"/>; returns its buffers,
        /// for <see cref="ReleaseBatch"/>.</summary>
        public RawBatchBuffers Add(RecordBatch batch, params Int64Array?[] alongside)
        {
            var raw = RawBatchBuffers.Of(batch);
            _file = _file is null ? RawBatchBuffers.Of(batch) : _file.And(batch);
            foreach (var array in alongside)
            {
                raw.And(array);
                _file.And(array);
            }
            return raw;
        }

        /// <summary>Releases one batch's buffers but those <paramref name="handedOn"/> holds: what was built from the
        /// batch and kept for the rewrite or the change files.</summary>
        public static void ReleaseBatch(RawBatchBuffers raw, List<IArrowArray?> handedOn) =>
            raw.ReleaseAllBut(null, handedOn.ToArray());

        /// <summary>
        /// Once the rewrite is written (or abandoned): releases every batch read from the file but the buffers
        /// <paramref name="changeRows"/> share, and returns a lease, held by the caller, over those. The caller hands
        /// the change rows to the change files under it and disposes it; the last change file to write them releases
        /// them. Disposing it at once releases them too.
        /// <para>Only what the read decoded: a change row's other buffers are gathers (managed), or may be the caller's
        /// own (a MERGE source's column, an array an UPDATE's updater hands back for every batch), which are not this
        /// operation's to release.</para>
        /// </summary>
        public BatchLease HandToChangeFiles(IEnumerable<IArrowArray?> changeRows)
        {
            var held = _file?.ReleaseAllBut(null, changeRows.ToArray()) ?? RawBatchBuffers.None();
            _file = null;
            return new BatchLease(held);
        }
    }

    /// <summary>
    /// What a deletion-vector DELETE's scan captured for the change files and has not handed them yet (#865). A capture
    /// is handed to the change files under a lease once its file's deletion vector is decided; one still here when the
    /// delete ends, because a scan, a vector write or a change file failed or was cancelled, is released then.
    /// </summary>
    private sealed class UnhandedCaptures : IDisposable
    {
        private readonly List<RawBatchBuffers> _captures = [];

        public void Add(RawBatchBuffers capture) => _captures.Add(capture);

        /// <summary>The capture is the change files' now, under a lease.</summary>
        public void Hand(RawBatchBuffers capture) => _captures.Remove(capture);

        public void Dispose()
        {
            foreach (var capture in _captures)
                capture.ReleaseAll();
            _captures.Clear();
        }
    }

    /// <summary>The change rows a DML hands its change files, with their ids and versions
    /// (<see cref="DmlReadBuffers.HandToChangeFiles"/>).</summary>
    private static IEnumerable<IArrowArray?> ChangeRows(
        IEnumerable<RecordBatch>? rows, IEnumerable<(Int64Array? Ids, Int64Array? Vers)>? tracking)
    {
        foreach (var batch in rows ?? [])
            yield return batch;
        foreach (var (ids, vers) in tracking ?? [])
        {
            yield return ids;
            yield return vers;
        }
    }

    #endregion

    /// <summary>
    /// Reads row-level changes over a version range using the Change Data Feed. Each batch carries
    /// <c>_change_type</c> ("insert", "delete", "update_preimage", "update_postimage"),
    /// <c>_commit_version</c> and <c>_commit_timestamp</c>. For versions with CDC files those are used
    /// directly; for versions without, changes are inferred from add/remove actions.
    ///
    /// <para><c>_commit_timestamp</c> is the commit's time in epoch milliseconds as <see cref="GetHistoryAsync"/>
    /// reports it, so it is never null: ties and backwards steps are raised past the previous commit, a commit
    /// without a timestamp takes its file's modification time, and in-commit timestamps are taken as stored from the
    /// commit that turned them on. As in Spark, the raising starts at most 100 versions before
    /// <see cref="DeltaChangeReadOptions.StartVersion"/>, so on a log whose run of raised times reaches further back
    /// the feed's times can be earlier than history's.</para>
    ///
    /// <para>Every batch of one feed has the same schema, as Spark's does: the table's LATEST schema, or, on
    /// a column-mapping table, its schema at <see cref="DeltaChangeReadOptions.EndVersion"/>. A column the
    /// changed file predates reads as NULL, as it does in a scan.</para>
    ///
    /// <para>With <see cref="DeltaRowMetadata.RowTracking"/> each change row also carries its STABLE
    /// identity, which is what lets a consumer JOIN a change to the row it happened to: an
    /// <c>update_preimage</c> and its <c>update_postimage</c> report the SAME id, and that id is the one
    /// <see cref="ReadAsync"/> reports for the row in the table. Resolution matches the main read path where
    /// the feed comes from a data file (materialized value, else <c>baseRowId + position</c>). Where it comes
    /// from a <c>_change_data</c> file the id can only be the materialized one — a <c>cdc</c> action has no
    /// <c>baseRowId</c> — so a change file written without row-tracking columns (by an older
    /// engineered-wood, or any writer that omits them) reports NULL ids rather than wrong ones. The commit
    /// version there defaults to the version being read.</para>
    /// </summary>
    public IAsyncEnumerable<RecordBatch> ReadChangesAsync(
        DeltaChangeReadOptions options,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (options is null)
            throw new ArgumentNullException(nameof(options));

        var snapshot = CurrentSnapshot;
        bool emitRowTracking = (options.Metadata & DeltaRowMetadata.RowTracking) != 0;

        // Locator and RowAddress both name a row's place in the ACTIVE set, and a _change_data file is not in
        // it — so neither address would mean anything a caller could key by. Refused by declaration rather
        // than left to be discovered.
        var unsupported = options.Metadata & ~DeltaRowMetadata.RowTracking;
        if (unsupported != DeltaRowMetadata.None)
        {
            throw new ArgumentException(
                $"DeltaRowMetadata.{unsupported} is not available on the change feed: a _change_data file is "
                + "not in the snapshot's active set, so a file ordinal or add.path there does not address a "
                + "row anything else can resolve. Only DeltaRowMetadata.RowTracking is valid here.",
                nameof(options));
        }
        if (emitRowTracking)
            ValidateReadMetadata(snapshot, DeltaRowMetadata.RowTracking, options.MetadataPrefix);

        return ReadChangesCoreAsync(snapshot, options, emitRowTracking, cancellationToken);
    }

    // The materialized column names are fixed at enablement and never change, so the CURRENT snapshot's
    // metadata names them correctly for every version in the range. The schema is a different matter; see
    // GetChangeFeedSchemaSnapshotAsync.
    private async IAsyncEnumerable<RecordBatch> ReadChangesCoreAsync(
        Snapshot.Snapshot snapshot, DeltaChangeReadOptions options, bool emitRowTracking,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var (matRowIdName, matRowVerName) = DeltaLake.RowTracking.RowTrackingConfig
            .TryGetMaterializedColumnNames(snapshot.Metadata.Configuration);

        var schemaSnapshot = await GetChangeFeedSchemaSnapshotAsync(snapshot, options.EndVersion, cancellationToken)
            .ConfigureAwait(false);

        // One listing serves both the range and the commit times, which are history's (#1032): the same listing,
        // and the in-commit-timestamp range start GetHistoryAsync uses. The range start comes from the handle's
        // snapshot, not from LatestConfigurationAsync as history's does: the feed reads nothing past the snapshot,
        // and bringing the configuration up to date would read the newer commits (#1044 review). The feed's times
        // are the same either way unless a newer commit turned in-commit timestamps off: one that turned them on
        // starts the range after the feed's end, so the commits in the feed are walked under both.
        var commits = await ListCommitsAsync(cancellationToken).ConfigureAwait(false);
        int? ictRangeStart = await InCommitTimestampRangeStartAsync(
                commits, snapshot.Metadata.Configuration, cancellationToken)
            .ConfigureAwait(false);

        var emitted = ChangeDataFeed.CdfReader.ReadChangesAsync(
            _fs, _log, commits, ictRangeStart, options.StartVersion, options.EndVersion, _dataFileReadOptions,
            schemaSnapshot,
            matRowIdName, matRowVerName, emitRowTracking,
            options.MetadataPrefix + DeltaMetadataColumns.RowIdSuffix,
            options.MetadataPrefix + DeltaMetadataColumns.RowCommitVersionSuffix,
            EffectiveConcurrentRequests, _options.MaxBufferedReadBytes,
            latestVersion: snapshot.Version,
            memoryBudget: _options.MemoryBudget,
            resolver: _options.StorageResolver,
            onBudget: budget => LastScanBudget = budget,
            cancellationToken: cancellationToken);

        // Keep set for the projection, if one was asked for. The feed's own three columns are never dropped
        // — they are what makes a change row a change — and neither are the metadata columns just added.
        HashSet<string>? keep = null;
        if (options.Columns is not null)
        {
            keep = new HashSet<string>(options.Columns, StringComparer.Ordinal)
            {
                DeltaLake.ChangeDataFeed.CdfConfig.ChangeTypeColumn,
                DeltaLake.ChangeDataFeed.CdfConfig.CommitVersionColumn,
                DeltaLake.ChangeDataFeed.CdfConfig.CommitTimestampColumn,
            };
            if (emitRowTracking)
            {
                keep.Add(options.MetadataPrefix + DeltaMetadataColumns.RowIdSuffix);
                keep.Add(options.MetadataPrefix + DeltaMetadataColumns.RowCommitVersionSuffix);
            }
        }

        await foreach (var batch in emitted.ConfigureAwait(false))
            yield return keep is null ? batch : ProjectBatch(batch, keep);
    }

    /// <summary>
    /// The snapshot whose schema every batch of a change feed is reconciled to, chosen as Spark chooses it
    /// (delta-spark 4.0, <c>CDCReaderImpl.getCDCRelation</c>): the END version's schema when the table uses
    /// column mapping, the LATEST schema when it does not. Without mapping a column can only be added, so the
    /// latest schema is a superset of every file in the range. Under mapping it may have been renamed or
    /// dropped since, and the end version names the columns as they were when the range closed.
    ///
    /// <para>Spark also takes the end version's schema when mapping was on at the start or end version but
    /// is off now. Mapping is only turned off by rewriting every file, and telling that case apart would take
    /// two more snapshot builds on every read of an unmapped table, so it is decided by the latest snapshot
    /// alone.</para>
    ///
    /// <para>Only the result's metadata and schemas are read — <see cref="ChangeDataFeed.CdfReader"/> uses it
    /// for nothing else — which is what lets <see cref="DeltaTableOptions.ChangeFeedSchemaFromVersionChecksum"/>
    /// answer from a version checksum instead of a replay.</para>
    /// </summary>
    private async ValueTask<Snapshot.Snapshot> GetChangeFeedSchemaSnapshotAsync(
        Snapshot.Snapshot latest, long endVersion, CancellationToken cancellationToken)
    {
        if (endVersion >= latest.Version
            || ColumnMapping.GetMode(latest.Metadata.Configuration) == ColumnMappingMode.None)
        {
            return latest;
        }

        if (_options.ChangeFeedSchemaFromVersionChecksum
            && await TryReadSchemaSnapshotFromChecksumAsync(endVersion, cancellationToken).ConfigureAwait(false)
                is { } fromChecksum)
        {
            return fromChecksum;
        }

        return await SnapshotBuilder.BuildAsync(_log, _checkpointReader, atVersion: endVersion, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// The metadata and protocol recorded in the checksum at exactly <paramref name="version"/>, as a snapshot
    /// with NO files — so it must never reach anything that reads <see cref="Snapshot.Snapshot.ActiveFiles"/>,
    /// the app transactions or the domain metadata, all of which it reports as empty. Its one caller reads the
    /// schema and nothing else.
    ///
    /// <para>Null whenever the checksum cannot answer — absent, unreadable, or carrying a schema that does not
    /// parse — so the caller falls back to the replay rather than failing a read the log can serve. Only a
    /// checksum AT the version is used: a stale one names an older schema, and moving it forward would need
    /// the very commits this is avoiding.</para>
    /// </summary>
    private async ValueTask<Snapshot.Snapshot?> TryReadSchemaSnapshotFromChecksumAsync(
        long version, CancellationToken cancellationToken)
    {
        var checksum = await new VersionChecksumWriter(_fs).TryReadAsync(version, cancellationToken)
            .ConfigureAwait(false);
        if (checksum is null)
            return null;

        var builder = new SnapshotBuilder();
        builder.ApplyCommit(version, [checksum.Protocol, checksum.Metadata]);
        try
        {
            var snapshot = builder.Build();

            // Build never looks at the mapping mode, but CdfReader's first act is to parse it, and an unknown
            // one throws there — past the point where falling back is still possible. Ask it here instead.
            ColumnMapping.GetMode(snapshot.Metadata.Configuration);
            return snapshot;
        }
        catch (Exception)
        {
            // Build parses the schema string and converts it to Arrow; a checksum whose schema or mapping mode
            // does not parse is one more way for it to be unusable, not a reason to fail the read.
            return null;
        }
    }

    /// <summary>Drops the columns not in <paramref name="keep"/>, preserving order. A post-read projection:
    /// the feed's files were read in full, so this shrinks what crosses the API boundary, not what is read
    /// from storage.</summary>
    private static RecordBatch ProjectBatch(RecordBatch batch, HashSet<string> keep)
    {
        var builder = new Apache.Arrow.Schema.Builder();
        var columns = new List<IArrowArray>(batch.ColumnCount);
        for (int c = 0; c < batch.ColumnCount; c++)
        {
            var field = batch.Schema.FieldsList[c];
            if (!keep.Contains(field.Name))
                continue;
            builder.Field(field);
            columns.Add(batch.Column(c));
        }
        return new RecordBatch(builder.Build(), columns, batch.Length);
    }

    /// <summary>
    /// Writes a Change Data Feed <c>_change_data</c> parquet file for <paramref name="rows"/> WITHOUT committing —
    /// the write counterpart of <see cref="ReadChangesAsync"/>, and the CDC half of the buffered-transaction seam.
    /// The returned <see cref="CdcFile"/> action is the caller's to fuse into a later commit via
    /// <see cref="CommitDataFilesAsync"/>' <c>extraActions</c>, so a multi-statement transaction that captures its
    /// change rows eagerly (they are in hand at statement time) lands them in the SAME atomic version as its data
    /// files. <paramref name="changeType"/> must be one of <c>insert</c> / <c>delete</c> / <c>update_preimage</c> /
    /// <c>update_postimage</c> (see <see cref="DeltaLake.ChangeDataFeed.CdfConfig"/>); the <c>_change_type</c> column is
    /// added for you. <paramref name="rows"/> carry the feed's user columns (a partitioned table's partition
    /// values ride on <paramref name="partitionValues"/>, physical-keyed like a data file). Requires the table to
    /// have Change Data Feed enabled — a CDC file on a non-CDF table would be dead weight no reader consults.
    /// </summary>
    /// <remarks>
    /// Follows engineered-wood's spec-conformant CDF on-disk layout (the same one the auto DELETE/UPDATE paths
    /// write and <see cref="ReadChangesAsync"/> reads back): on a column-mapping table the row bytes are stored
    /// under PHYSICAL names + parquet field ids, exactly like data files, so Spark's <c>table_changes</c> and
    /// delta-kernel resolve the feed correctly; <see cref="ReadChangesAsync"/> maps them back to logical and
    /// re-materializes the partition columns.
    /// </remarks>
    /// <param name="rowIds">On a ROW TRACKING table, each row's stable row id — one value per row of
    /// <paramref name="rows"/>, ordinarily the <c>_metadata.row_id</c> that
    /// a read with <see cref="DeltaRowMetadata.RowTracking"/> reported for it. A <c>cdc</c> action has no
    /// <c>baseRowId</c> for a reader to derive an id from, so a change file left without these carries no
    /// identity at all: the feed reports NULL for its rows. Ignored on
    /// a table that does not track row identity.</param>
    /// <param name="rowCommitVersions">The commit-version companion of <paramref name="rowIds"/>. Pass the
    /// version each row was last changed in; leaving it null defaults every row to the version the change
    /// file is committed in, which is right for a post-image and wrong for a pre-image.</param>
    public async ValueTask<CdcFile> WriteChangeDataFileAsync(
        RecordBatch rows, string changeType,
        IReadOnlyDictionary<string, string>? partitionValues = null,
        CancellationToken cancellationToken = default,
        Int64Array? rowIds = null,
        Int64Array? rowCommitVersions = null)
    {
        ThrowIfDisposed();
        if (rows is null)
            throw new ArgumentNullException(nameof(rows));
        ValidateChangeDataStageable(CurrentSnapshot, changeType);
        ValidateChangeDataRows(CurrentSnapshot, rows, nameof(WriteChangeDataFileAsync));

        return await ChangeDataFeed.CdfWriter.WriteAsync(
            _fs, CurrentSnapshot, rows, changeType,
            partitionValues ?? EmptyPartitionValues,
            DataFileWriteOptions(CurrentSnapshot), cancellationToken,
            rowIds, rowCommitVersions).ConfigureAwait(false);
    }

    private static readonly IReadOnlyDictionary<string, string> EmptyPartitionValues =
        new Dictionary<string, string>();

    /// <summary>The change files of one operation: every change row it adds, of any type, shares files by
    /// partition, rolled at <see cref="DeltaTableOptions.TargetFileSize"/> (#723).</summary>
    private ChangeDataFeed.ChangeDataFileSink NewChangeDataSink(Snapshot.Snapshot snapshot, WrittenFileLedger? written) =>
        new(_fs, snapshot, DataFileWriteOptions(snapshot), _options.TargetFileSize, written);

    /// <summary>
    /// Creates a log compaction file for a range of commits.
    /// Compacted files aggregate reconciled actions, allowing readers to
    /// skip individual commit files for faster snapshot construction.
    /// </summary>
    /// <param name="startVersion">Start of the commit range (inclusive).</param>
    /// <param name="endVersion">End of the commit range (inclusive). Must be greater than startVersion.</param>
    public async ValueTask CompactLogAsync(
        long startVersion, long endVersion,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        var logCompaction = new Log.LogCompaction(_fs, _log);
        await logCompaction.CompactRangeAsync(startVersion, endVersion, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Writes a checkpoint for the table's current version, now, whatever the interval would have said —
    /// and publishes the <c>_last_checkpoint</c> hint that points readers at it.
    ///
    /// <para>Every commit path already checkpoints on
    /// <see cref="DeltaTableOptions.CheckpointInterval"/>, so this is not needed to keep a table
    /// checkpointed. It is for a host with a cadence of its own: one that sets
    /// <c>CheckpointInterval = 0</c> to take the decision entirely, or that wants a checkpoint at a moment
    /// it knows to be a good one — after a bulk load, before handing the table to another engine — rather
    /// than at whichever commit happens to land on a multiple.</para>
    ///
    /// <para>The checkpoint is written under the table's own
    /// <see cref="DeltaTableOptions.ParquetWriteOptions"/> and
    /// <see cref="DeltaTableOptions.CheckpointFormat"/>, which is the reason for having this rather than
    /// constructing a <see cref="Checkpoint.CheckpointWriter"/> at the call site: that duplicates the
    /// table's configuration, and a copy of a policy is a copy that drifts.</para>
    ///
    /// <para>Writing a checkpoint is not free — it materialises the whole active-file set — and it is
    /// idempotent in effect but not in cost, so calling it per commit is a way to pay for checkpointing
    /// twice. Concurrent writers are safe: a classic checkpoint overwrites one fixed path with identical
    /// content, and a V2 one is UUID-named, so neither can corrupt the other.</para>
    ///
    /// <para><b>⚠ This also runs log cleanup</b>, deleting commits the new checkpoint covers that are older
    /// than the table's <c>delta.logRetentionDuration</c> — the same thing an automatic checkpoint does,
    /// because it is the checkpoint that makes those files redundant and not the reason it was written.
    /// A table that wants the checkpoint without the reclaim sets
    /// <c>delta.enableExpiredLogCleanup = false</c>.</para>
    /// </summary>
    /// <returns>The version checkpointed.</returns>
    public async ValueTask<long> CheckpointAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();

        var snapshot = CurrentSnapshot;
        await WriteCheckpointAndCleanUpLogAsync(snapshot, cancellationToken).ConfigureAwait(false);
        return snapshot.Version;
    }

    /// <summary>
    /// Reads the table — one entry point for every combination of projection, pruning, version and per-row
    /// metadata. See <see cref="DeltaReadOptions"/>; passing null reads every column of the current snapshot
    /// with no metadata, i.e. the same as <see cref="ReadAllAsync(IReadOnlyList{string}, EngineeredWood.Expressions.Predicate, CancellationToken)"/>.
    ///
    /// <para>Batches are emitted in the snapshot's PATH-SORTED active-file order, which is the order
    /// <see cref="DeltaRowMetadata.RowAddress"/>' file ordinals are assigned in.</para>
    ///
    /// <para>Which version is read: <see cref="DeltaReadOptions.Snapshot"/> if set (no I/O), else
    /// <see cref="DeltaReadOptions.AtVersion"/>, else the current snapshot. Inside a transaction, pass its
    /// <see cref="DeltaTransaction.Snapshot"/> — otherwise the read follows
    /// <see cref="CurrentSnapshot"/> and can return rows from a version the transaction is not validating
    /// against.</para>
    /// </summary>
    public async IAsyncEnumerable<RecordBatch> ReadAsync(
        DeltaReadOptions? options = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        options ??= new DeltaReadOptions();
        var snapshot = ResolveReadSnapshot(options);
        if (snapshot is null)
        {
            snapshot = await GetSnapshotAtVersionAsync(options.AtVersion!.Value, cancellationToken)
                .ConfigureAwait(false);
        }

        await foreach (var batch in ReadCoreAsync(snapshot, options, cancellationToken)
                           .ConfigureAwait(false))
        {
            yield return batch;
        }
    }

    /// <summary>
    /// The schema <see cref="ReadAsync"/> will emit for these options, WITHOUT reading anything — the
    /// table's own fields (projected by <see cref="DeltaReadOptions.Columns"/>) followed by the requested
    /// metadata columns in <see cref="DeltaRowMetadata"/> declaration order. A host that advertises a scan's
    /// schema at bind time, before any data is read, gets it here instead of paying for a metadata open.
    ///
    /// <para>Validated on the same terms as the read: asking for
    /// <see cref="DeltaRowMetadata.RowTracking"/> on a table without row tracking, or for a metadata column
    /// whose name a table column already occupies, throws here too rather than at first batch.</para>
    ///
    /// <para>Resolved against <see cref="DeltaReadOptions.Snapshot"/> when one is set — a pinned snapshot
    /// costs no I/O, so the schema is the PINNED version's. <see cref="DeltaReadOptions.AtVersion"/> is
    /// deliberately NOT honoured here: resolving it would need a log read, and this method promises none.
    /// Pass the snapshot instead when the version's own schema matters.</para>
    /// </summary>
    public Apache.Arrow.Schema GetReadSchema(DeltaReadOptions options)
    {
        ThrowIfDisposed();
        if (options is null)
            throw new ArgumentNullException(nameof(options));
        var snapshot = ResolveReadSnapshot(options) ?? CurrentSnapshot;
        ValidateReadMetadata(snapshot, options.Metadata, options.MetadataPrefix);
        return BuildReadSchema(snapshot, options, _options.ParquetReadOptions.ByteArrayOutput);
    }

    /// <summary>
    /// The snapshot a read resolves to WITHOUT I/O: the caller's pinned one, or the current one when neither
    /// pin nor time-travel version was asked for. Null means only <see cref="DeltaReadOptions.AtVersion"/>
    /// can answer, which needs a log read.
    /// </summary>
    private Snapshot.Snapshot? ResolveReadSnapshot(DeltaReadOptions options)
    {
        if (options.Snapshot is { } pinned)
        {
            // Two ways to name a version, silently disagreeing, is exactly the hazard this option exists to
            // remove — so it is refused rather than resolved by precedence.
            if (options.AtVersion is not null)
            {
                throw new ArgumentException(
                    "DeltaReadOptions.Snapshot and .AtVersion both name the version to read, and they are "
                    + "mutually exclusive. Set one.",
                    nameof(options));
            }
            RequireSnapshotOfThisTable(pinned, nameof(options));
            return pinned;
        }
        return options.AtVersion is { } v && v != CurrentSnapshot.Version ? null : CurrentSnapshot;
    }

    /// <summary>
    /// Reads all data from the current snapshot as a stream of RecordBatches — the ordinary-caller form, so
    /// that reading a table does not require constructing a record. Exposes no per-row metadata; that is
    /// <see cref="ReadAsync"/>'s job.
    /// </summary>
    public IAsyncEnumerable<RecordBatch> ReadAllAsync(
        IReadOnlyList<string>? columns = null,
        CancellationToken cancellationToken = default) =>
        ReadAllAsync(columns, filter: null, cancellationToken);

    /// <summary>
    /// Reads all data with an optional <see cref="EngineeredWood.Expressions.Predicate"/>
    /// filter. When set, files whose partition values or column statistics
    /// prove no rows can match are skipped before any data pages are read.
    /// The reader does NOT re-apply the predicate per row; callers wanting
    /// exact row-level filtering must do that on the returned batches.
    /// </summary>
    public IAsyncEnumerable<RecordBatch> ReadAllAsync(
        IReadOnlyList<string>? columns,
        EngineeredWood.Expressions.Predicate? filter,
        CancellationToken cancellationToken = default) =>
        ReadAsync(new DeltaReadOptions { Columns = columns, Filter = filter }, cancellationToken);

    /// <summary>
    /// Reads data from a specific version (time travel).
    /// </summary>
    public IAsyncEnumerable<RecordBatch> ReadAtVersionAsync(
        long version,
        IReadOnlyList<string>? columns = null,
        CancellationToken cancellationToken = default) =>
        ReadAtVersionAsync(version, columns, filter: null, cancellationToken);

    /// <summary>
    /// Reads data from a specific version with an optional filter predicate.
    /// See <see cref="ReadAllAsync(IReadOnlyList{string}, EngineeredWood.Expressions.Predicate, CancellationToken)"/>
    /// for filter semantics.
    /// </summary>
    public IAsyncEnumerable<RecordBatch> ReadAtVersionAsync(
        long version,
        IReadOnlyList<string>? columns,
        EngineeredWood.Expressions.Predicate? filter,
        CancellationToken cancellationToken = default) =>
        ReadAsync(
            new DeltaReadOptions { AtVersion = version, Columns = columns, Filter = filter },
            cancellationToken);

    // ── Read-side transient row ids ────────────────────────────────────────────────────────────────────
    //
    // A read that appends a trailing non-null Int64 TransientRowAddress.ColumnName = (fileOrdinal <<
    // PositionBits) | ABSOLUTE in-file position (path-sorted active set; the DV-inclusive parquet row index).
    // NOT a stable Delta row id — valid only within one snapshot. It round-trips to the row-id DML surface
    // (RowSelection.FromRowAddresses unpacks it into the path-keyed key the DML consumes), so a host
    // (e.g. DuckDB) can read rows, keep the ids, then delete/update exactly those rows — even on a plain table
    // with no deletion vectors or row-tracking feature, the maximally reader-compatible path.

    /// <summary>
    /// The active files' <c>baseRowId</c>s in TRANSIENT-ROWID ORDINAL order (the path-sorted active set — the
    /// same ordering the rowid encoding uses), for the snapshot pinned by <paramref name="atVersion"/>. A host's
    /// eager UPDATE resolves each matched row's ORIGINAL stable id as <c>baseRowId[ordinal] + position</c>.
    /// </summary>
    public async ValueTask<IReadOnlyList<long?>> OrderedActiveBaseRowIdsAsync(
        long? atVersion = null, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        var snapshot = atVersion is { } v && v != CurrentSnapshot.Version
            ? await GetSnapshotAtVersionAsync(v, cancellationToken).ConfigureAwait(false)
            : CurrentSnapshot;
        var ordered = OrderedActiveFiles(snapshot);
        var ids = new List<long?>(ordered.Count);
        foreach (var f in ordered)
            ids.Add(f.BaseRowId);
        return ids;
    }

    // ── The one read path ──────────────────────────────────────────────────────────────────────────────
    //
    // All three metadata kinds resolve from the SAME per-file read: ReadFileAsync already surfaces each
    // surviving row's absolute in-file position and its resolved stable id/commit version as out-params, so
    // asking for two kinds costs one pass rather than two reads of the table. (They used to be two private
    // iterators calling ReadFileAsync with different out-params, which is why a host wanting a mutation key
    // AND a stable identity had to read twice.) Files are walked in PATH-SORTED order in every case, which
    // is what makes RowAddress' file ordinals mean anything, and makes the plain read's batch order
    // deterministic rather than dictionary order.

    private async IAsyncEnumerable<RecordBatch> ReadCoreAsync(
        Snapshot.Snapshot snapshot,
        DeltaReadOptions options,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // The filter's clock words read once for the whole scan (#801). Pruning alone never evaluates a cast, but
        // a filter evaluated per batch would read the clock per batch.
        if (options.Filter is { } filter)
        {
            var resolved = ResolveClockWords(filter);
            if (!ReferenceEquals(resolved, filter))
                options = options with { Filter = resolved };
        }

        var metadata = options.Metadata;
        ValidateReadMetadata(snapshot, metadata, options.MetadataPrefix);

        bool wantAddress = (metadata & DeltaRowMetadata.RowAddress) != 0;
        bool wantLocator = (metadata & DeltaRowMetadata.Locator) != 0;
        bool wantTracking = (metadata & DeltaRowMetadata.RowTracking) != 0;

        var metadataFields = MetadataFields(metadata, options.MetadataPrefix);

        // An exact filter is refused before any file is read when Spark's analyzer would refuse it, as a DML
        // predicate is: otherwise whether the scan raised would depend on which files happened to be read.
        if (options.FilterRows && options.Filter is not null)
            RefuseUnanalyzable(options.Filter, snapshot);
        RefuseUnknownMaskColumns(options.RowMasks, snapshot);

        var pruner = options.Filter is null ? null : new DeltaFilePruner(
            snapshot.Schema, snapshot.Metadata.PartitionColumns,
            _options.PreferTypedCheckpointStats);

        // The files to read, with the ordinal each has in the UNPRUNED path-sorted active set: RowAddress packs
        // that ordinal, so it is fixed here, before any file is skipped and whatever order the reads finish in.
        var ordered = OrderedActiveFiles(snapshot);
        var included = new List<(int Ordinal, AddFile File)>(ordered.Count);
        for (int ordinal = 0; ordinal < ordered.Count; ordinal++)
        {
            if (pruner is null || pruner.ShouldInclude(ordered[ordinal], options.Filter!))
                included.Add((ordinal, ordered[ordinal]));
        }

        var scan = new ScanFileShape(options, metadataFields, wantAddress, wantLocator, wantTracking);
        var includedFiles = included.ConvertAll(i => i.File);

        // The scan's unit of work is one row group of one file (#612), so that a few large files, or one large
        // file among small ones, still keep every reader busy. A file read through the codec seam is one unit:
        // the seam hides its row groups.
        int window = EffectiveConcurrentReads;

        // An offset and a limit (#502 phase 5f): applied to the rows returned, which makes them exact; the planner
        // only saves reading. A limit of 0 reads nothing.
        var limit = ScanLimitFor(options, includedFiles, window);
        if (limit?.Limit == 0)
            yield break;

        var rows = window <= 1
            ? SerialScanAsync(snapshot, options, scan, included, includedFiles, limit, cancellationToken)
            : ParallelScanAsync(snapshot, options, scan, included, includedFiles, window, limit, cancellationToken);
        if (limit is not null)
            rows = LimitRowsAsync(rows, limit, cancellationToken);
        await foreach (var batch in rows.ConfigureAwait(false))
            yield return batch;
    }

    private async IAsyncEnumerable<RecordBatch> SerialScanAsync(
        Snapshot.Snapshot snapshot, DeltaReadOptions options, ScanFileShape scan,
        List<(int Ordinal, AddFile File)> included, List<AddFile> includedFiles, ScanLimit? limit,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var unit in PlanScanUnitsAsync(
                           snapshot, options, includedFiles, lookahead: 1, cancellationToken, limit: limit,
                           explicitPositions: scan.NeedsPositions)
                           .ConfigureAwait(false))
        {
            try
            {
                await foreach (var item in ReadScanUnitAsync(
                                   unit, scan, included[unit.File].Ordinal, ScanReservation.None, growth: null,
                                   cancellationToken).ConfigureAwait(false))
                {
                    yield return item.Batch;
                }
            }
            finally
            {
                unit.Read.Release();
            }
        }
    }

    private async IAsyncEnumerable<RecordBatch> ParallelScanAsync(
        Snapshot.Snapshot snapshot, DeltaReadOptions options, ScanFileShape scan,
        List<(int Ordinal, AddFile File)> included, List<AddFile> includedFiles, int window, ScanLimit? limit,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var budget = new ScanMemoryBudget(_options.MaxBufferedReadBytes, _options.MemoryBudget);
        LastScanBudget = budget;
        var growth = new ParquetFileReader.DecodedGrowth();
        await foreach (var batch in OrderedScan.RunAsync(
                           PlanScanUnitsAsync(
                               snapshot, options, includedFiles, lookahead: window, cancellationToken, limit: limit,
                               explicitPositions: scan.NeedsPositions),
                           (unit, reservation, ct) => limit is null
                               ? ReadScanUnitAsync(unit, scan, included[unit.File].Ordinal, reservation, growth, ct)
                               : LimitedUnit(
                                   ReadScanUnitAsync(unit, scan, included[unit.File].Ordinal, reservation, growth, ct), limit),
                           ScanBatch.SizeOf,
                           ScanBatch.Dispose,
                           window,
                           budget,
                           releaseUnit: static unit => unit.Read.Release(),
                           // A batch a deletion vector or filter left a few runs of comes as slices of it, charged once
                           // with what each slice adds (#1208).
                           sharesWithNext: ScanBatch.Shares,
                           sharedSizeOf: ScanBatch.OwnBytesOf,
                           sameViewAsNext: ScanBatch.SameView,
                           viewsDroppedBefore: ScanBatch.DroppedBefore,
                           cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            yield return batch.Batch;
        }
    }

    /// <summary>
    /// A unit's batches, telling <paramref name="limit"/> how many rows it yielded when its read has ended (a bounded
    /// scan's ramp).
    /// </summary>
    private static async IAsyncEnumerable<ScanBatch> LimitedUnit(IAsyncEnumerable<ScanBatch> batches, ScanLimit limit)
    {
        long rows = 0;
        try
        {
            await foreach (var batch in batches.ConfigureAwait(false))
            {
                rows += batch.Batch.Length;
                yield return batch;
            }
        }
        finally
        {
            limit.UnitDone(rows);
        }
    }

    /// <summary>
    /// One unit of a scan: the row group <see cref="Plan"/> plans of file <see cref="File"/> (its index among the
    /// files the scan reads), or, through the codec seam (<see cref="Plan"/> null), the whole file. Holds one
    /// share of the file's <see cref="DataFileRead"/>, which whoever ends the unit releases.
    /// </summary>
    private readonly record struct ScanUnit(int File, DataFileRead Read, ParquetFileReader.RowGroupPlan? Plan);

    /// <summary>
    /// The units of a scan of <paramref name="files"/>, file after file and, within a file, row group after row
    /// group: the order a serial read gives. Enumerated once, in order (by the scan's dispatcher when it runs in
    /// parallel).
    /// <para>Each file is opened once (<see cref="OpenDataFileAsync"/>: its footer, deletion vector, column
    /// resolution), and up to <paramref name="lookahead"/> files are opened ahead of the one being planned, so
    /// that a footer's round trip overlaps the reads in flight rather than stalling the planning. A file opened
    /// AHEAD of the one being planned also plans, on its opening task, its first <see cref="PlansAhead"/> row
    /// groups (by index), which issue the file's first dictionary and page-index reads (a round trip or two
    /// each). Planned here instead, one file after another, those reads held a filtered scan against an object
    /// store to one file's planning per round trip (#713). That planning runs to its end, so the dictionary and
    /// page-index windows it read are dropped with it: a file waiting its turn holds only its plans, for at
    /// most <see cref="PlansAhead"/> row groups. The rest of the file, if any, is planned here, lazily, by an
    /// enumeration of its own. Each file has a reader of its own, so planning several files at once is safe. A
    /// serial scan (<paramref name="lookahead"/> 1) opens nothing ahead, so it plans every file lazily, as
    /// before.</para>
    /// <para>A planning error on an opening task is held until the row groups planned before it have been
    /// handed out, where a serial read would have thrown. A file whose row groups are all pruned yields no unit
    /// and is closed here; otherwise its last unit to end closes it. Files opened ahead but never planned,
    /// because the scan stopped, are closed when the enumeration ends.</para>
    /// <para><paramref name="skipRows"/>, when given, names for each file (by its index in
    /// <paramref name="files"/>) further rows the caller needs none of, on top of those its deletion vector
    /// deletes: <see cref="ReadRowsAsync"/> skips every row group, and every long run within one, that holds no
    /// selected row (#633). It is called once per file, from whichever task starts that file's planning, so it
    /// must be safe to call concurrently for different files.</para>
    /// </summary>
    private async IAsyncEnumerable<ScanUnit> PlanScanUnitsAsync(
        Snapshot.Snapshot snapshot,
        DeltaReadOptions options,
        IReadOnlyList<AddFile> files,
        int lookahead,
        [EnumeratorCancellation] CancellationToken cancellationToken,
        Func<int, RowSkipPredicate?>? skipRows = null,
        ScanLimit? limit = null,
        bool explicitPositions = true)
    {
        var opening = new Queue<Task<OpenedFile>>();
        int next = 0;
        // The files opened ahead are the planner's: when it stops (an error, an early exit, the scan's own
        // cancellation) it cancels them BEFORE waiting for them, so that a stalled footer read or plan on a later
        // file cannot hold back the error or the exit that stopped it.
        using var openingCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        try
        {
            for (int f = 0; f < files.Count; f++)
            {
                // A counted limit the units handed out already cover opens no further file (#502 phase 5f).
                if (limit is { Covered: true })
                    yield break;

                // With a limit, a file is opened ahead only while it may be needed (#502 phase 5f); the one being
                // planned always is.
                while (next < files.Count && opening.Count < Math.Max(1, lookahead)
                       && (next == f || limit is null || limit.MayOpenAhead(next, f)))
                {
                    // The scan forwards its predicate to the row-group level: it promises only a superset of the
                    // matching rows (so does a predicate DELETE, which prunes in ComputeDeleteActionsAsync).
                    // Compaction, CDF and the copy-on-write rewrites must see every row of a file they read, and
                    // never pass one.
                    int file = next++;
                    opening.Enqueue(OpenScanFileAsync(
                        snapshot, options, files[file], skipRows, file, planAhead: file > f, explicitPositions,
                        openingCts.Token));
                }

                var opened = await opening.Dequeue().ConfigureAwait(false);
                var read = opened.Read;
                IAsyncEnumerator<ParquetFileReader.RowGroupPlan>? rest = null;
                bool yieldedUnit = false;
                try
                {
                    if (read.NoRowsMatch)
                    {
                        // The exact filter, which reads no column of the file, answered for the whole file: nothing.
                    }
                    else if (read.Reader is null)
                    {
                        if (limit is not null && await limit.AdmitAsync(null, cancellationToken).ConfigureAwait(false) == UnitAdmission.Stop)
                            yield break;
                        read.AddRef();
                        yieldedUnit = true;
                        yield return new ScanUnit(f, read, null);
                    }
                    else
                    {
                        foreach (var plan in opened.Planned)
                        {
                            var admission = limit is null ? UnitAdmission.Yield : await limit.AdmitAsync(
                                () => LiveRowsAsync(read, plan, cancellationToken), cancellationToken).ConfigureAwait(false);
                            if (admission == UnitAdmission.Stop)
                                yield break;
                            if (admission == UnitAdmission.Skip)
                                continue;
                            read.AddRef();
                            yieldedUnit = true;
                            yield return new ScanUnit(f, read, plan);
                        }
                        opened.Error?.Throw();

                        rest = read.Reader.PlanRowGroupsAsync(
                                read.FilePredicate, read.PlanColumns,
                                opened.PlannedAhead ? opened.Skip : SkipOf(read, skipRows?.Invoke(f)),
                                cancellationToken,
                                firstRowGroup: opened.PlannedAhead ? PlansAhead : 0,
                                stringIndexColumns: read.Selected?.StringIndexColumns)
                            .GetAsyncEnumerator(cancellationToken);
                        while (await rest.MoveNextAsync().ConfigureAwait(false))
                        {
                            var plan = rest.Current;
                            var admission = limit is null ? UnitAdmission.Yield : await limit.AdmitAsync(
                                () => LiveRowsAsync(read, plan, cancellationToken), cancellationToken).ConfigureAwait(false);
                            if (admission == UnitAdmission.Stop)
                                yield break;
                            if (admission == UnitAdmission.Skip)
                                continue;
                            read.AddRef();
                            yieldedUnit = true;
                            yield return new ScanUnit(f, read, plan);
                        }
                    }
                }
                finally
                {
                    if (rest is not null)
                        await rest.DisposeAsync().ConfigureAwait(false);
                    read.Release();
                }

                // A file that yielded no unit lets a bounded limit open further ahead (#502 phase 5f review round 1).
                if (!yieldedUnit)
                    limit?.FileWithoutUnits();
            }
        }
        finally
        {
            // Opened ahead and never planned: close them, whatever became of their opening.
            if (opening.Count > 0)
                openingCts.Cancel();
            while (opening.Count > 0)
            {
                try
                {
                    (await opening.Dequeue().ConfigureAwait(false)).Read.Release();
                }
                catch
                {
                    // An opening that failed has nothing to close, and its error is not this scan's to report:
                    // the scan stopped before it reached that file.
                }
            }
        }
    }

    /// <summary>
    /// The row groups, by index, a file opened ahead plans on its opening task: enough to issue its first
    /// dictionary and page-index reads, and the whole of most Delta data files, while bounding what a file
    /// waiting its turn holds (each plan may carry its row group's OffsetIndex bytes), and what it reads
    /// before its turn when its row groups are pruned.
    /// </summary>
    private const int PlansAhead = 4;

    /// <summary>
    /// A file a scan has opened. When it was planned ahead (<see cref="PlannedAhead"/>): the plans of its first
    /// <see cref="PlansAhead"/> row groups (<see cref="Planned"/>), the rows it skips (<see cref="Skip"/>, for
    /// planning the rest), and the error that stopped the planning, if one did (<see cref="Error"/>).
    /// </summary>
    private sealed class OpenedFile(DataFileRead read, bool plannedAhead)
    {
        public DataFileRead Read { get; } = read;
        public bool PlannedAhead { get; } = plannedAhead;
        public List<ParquetFileReader.RowGroupPlan> Planned { get; } = [];
        public RowSkipPredicate? Skip { get; set; }
        public System.Runtime.ExceptionServices.ExceptionDispatchInfo? Error { get; set; }
    }

    /// <summary>
    /// Opens file <paramref name="file"/> of a scan and, with <paramref name="planAhead"/> and the built-in
    /// reader, plans its first <see cref="PlansAhead"/> row groups (<see cref="PlanScanUnitsAsync"/>). A
    /// failure to open leaves nothing open and throws; a failure to plan is kept in the result, after the plans
    /// made before it.
    /// </summary>
    private async Task<OpenedFile> OpenScanFileAsync(
        Snapshot.Snapshot snapshot,
        DeltaReadOptions options,
        AddFile addFile,
        Func<int, RowSkipPredicate?>? skipRows,
        int file,
        bool planAhead,
        bool explicitPositions,
        CancellationToken cancellationToken)
    {
        var read = await OpenDataFileAsync(
                addFile, options.Columns, snapshot, options.Filter, cancellationToken,
                conditions: RowConditions(options, snapshot), explicitPositions: explicitPositions)
            .ConfigureAwait(false);
        if (!planAhead || read.Reader is null || read.NoRowsMatch)
            return new OpenedFile(read, plannedAhead: false);

        var opened = new OpenedFile(read, plannedAhead: true) { Skip = SkipOf(read, skipRows?.Invoke(file)) };
        try
        {
            await foreach (var plan in read.Reader.PlanRowGroupsAsync(
                                   read.FilePredicate, read.PlanColumns, opened.Skip, cancellationToken,
                                   endRowGroup: PlansAhead, stringIndexColumns: read.Selected?.StringIndexColumns)
                               .ConfigureAwait(false))
            {
                opened.Planned.Add(plan);
            }
        }
        catch (Exception ex)
        {
            opened.Error = System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex);
        }
        return opened;
    }

    /// <summary>The rows a scan skips in a file: those its deletion vector deletes, and <paramref name="extra"/>.</summary>
    private static RowSkipPredicate? SkipOf(DataFileRead read, RowSkipPredicate? extra)
    {
        var deleted = read.SkipRows;
        if (extra is null)
            return deleted;
        return deleted is null ? extra : (first, count) => extra(first, count) || deleted(first, count);
    }

    /// <summary>
    /// One unit of a scan, as the caller receives it: its batches with the requested metadata columns appended.
    /// Everything per batch happens here, so that in a parallel scan it runs on the unit's own producer.
    /// <paramref name="growth"/> is the parallel scan's shared estimate of how far decoded row groups outgrow
    /// their footer sizes; null for a serial scan, which reserves nothing.
    /// </summary>
    private async IAsyncEnumerable<ScanBatch> ReadScanUnitAsync(
        ScanUnit unit,
        ScanFileShape scan,
        int ordinal,
        ScanReservation reservation,
        ParquetFileReader.DecodedGrowth? growth,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _scanUnitsRead);
        var read = unit.Read;
        bool wantPositions = scan.WantAddress || scan.WantLocator;
        byte[]? pathBytes = scan.WantLocator ? System.Text.Encoding.UTF8.GetBytes(read.AddFile.Path) : null;
        var marker = new ScanBatchMarker(measure: reservation != ScanReservation.None);

        // The batch the scan settles carries what reshaping and the metadata columns add to the decoded one (#851).
        if (reservation != ScanReservation.None)
        {
            var reshaped = Volatile.Read(ref read.ScanAddedBytes);
            if (reshaped is null)
            {
                reshaped = new ReshapeBytesBox(await ReconcileAddedBytesPerRowAsync(
                    read, _options.ParquetReadOptions.ByteArrayOutput, cancellationToken).ConfigureAwait(false));
                Volatile.Write(ref read.ScanAddedBytes, reshaped);
            }
            reservation.AddedBytesPerRow = reshaped.Value.PerRow + MetadataAddedBytesPerRow(scan, pathBytes);
            reservation.AddedBytesPerDecodedRow = reshaped.Value.PerDecodedRow;
        }

        // An exact filter through the built-in reader: the Parquet read selects the rows (deletion vector and filter
        // both) and says where each one is (#502).
        if (read.Selected is { } selected && unit.Plan is { } plan)
        {
            var rows = growth is null
                ? selected.ReadAsync(plan, cancellationToken)
                : selected.ReadAsync(plan, reservation, growth, cancellationToken);
            await foreach (var fb in ProcessSelectedFileBatchesAsync(
                               rows, read, wantPositions, scan.WantTracking, _options.ParquetReadOptions.ByteArrayOutput,
                               cancellationToken)
                               .ConfigureAwait(false))
            {
                yield return marker.Next(
                WithMetadataColumns(fb, scan, ordinal, pathBytes), fb.SharesWithNext, fb.SameViewAsNext, fb.DecodeBuffers,
                fb.ViewsDroppedBefore);
            }

            yield break;
        }

        var source = UnitSource(unit, reservation, growth, cancellationToken);
        await foreach (var fb in ProcessDataFileBatchesAsync(
                               source, read, wantPositions, scan.WantTracking, _options.ParquetReadOptions.ByteArrayOutput,
                               cancellationToken)
                           .ConfigureAwait(false))
        {
            yield return marker.Next(
                WithMetadataColumns(fb, scan, ordinal, pathBytes), fb.SharesWithNext, fb.SameViewAsNext, fb.DecodeBuffers,
                fb.ViewsDroppedBefore);
        }
    }

    /// <summary>One unit's raw batches, each with the file position of its first row: its planned row group, or
    /// through the codec seam the whole file. <paramref name="growth"/> null reads without reserving.</summary>
    private static IAsyncEnumerable<PositionedRecordBatch> UnitSource(
        ScanUnit unit,
        ScanReservation reservation,
        ParquetFileReader.DecodedGrowth? growth,
        CancellationToken cancellationToken)
    {
        var read = unit.Read;
        if (unit.Plan is not { } plan)
            return SeamSource(read, reservation, cancellationToken);
        if (growth is null)
            return Positioned(read.Reader!.ReadPlannedAsync(plan, read.FileColumns, cancellationToken), cancellationToken);
        return Positioned(read.Reader!.ReadPlannedAsync(plan, read.FileColumns, reservation, growth, cancellationToken), cancellationToken);
    }

    private static async IAsyncEnumerable<PositionedRecordBatch> Positioned(
        IAsyncEnumerable<PositionedRecordBatch> source,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var positioned in source.WithCancellation(cancellationToken).ConfigureAwait(false))
            yield return positioned;
    }

    /// <summary>The memory budget of the most recent parallel scan (a change feed's too), for tests to read its
    /// <see cref="ScanMemoryBudget.Peak"/>.</summary>
    internal ScanMemoryBudget? LastScanBudget { get; private set; }

    /// <summary>The reads a scan runs at once (row groups, or whole files through the codec seam):
    /// <see cref="DeltaTableOptions.MaxConcurrentReads"/>; by default, with the built-in reader, what the table's
    /// file system suggests (<see cref="IReadConcurrencyHint"/>: an object store's requests in flight, #632) or
    /// else up to 4, where a local read stops gaining; and 1 through the codec seam, whose contract never
    /// promised that two files may be read at once.</summary>
    /// <summary>The file-system requests run at once outside a scan: the commit reads of
    /// <see cref="GetHistoryAsync"/>, the deletes of <see cref="VacuumAsync"/>, and the files
    /// <see cref="ReadChangesAsync(DeltaChangeReadOptions, CancellationToken)"/> reads, which always go through the
    /// built-in reader.
    /// <see cref="DeltaTableOptions.MaxConcurrentReads"/> when set (1 keeps them serial); by default what the
    /// table's file system suggests (<see cref="IReadConcurrencyHint"/>), or else up to 4. Unlike
    /// <see cref="EffectiveConcurrentReads"/> the codec seam plays no part: these requests go to the file system,
    /// never through a <see cref="DeltaTableOptions.DataFileReader"/>.</summary>
    internal int EffectiveConcurrentRequests =>
        _options.MaxConcurrentReads
        ?? ((_fs as IReadConcurrencyHint)?.PreferredConcurrentReads is int hint and >= 1 ? hint
            : Math.Min(4, Environment.ProcessorCount));

    internal int EffectiveConcurrentReads =>
        _options.MaxConcurrentReads
        ?? (_options.DataFileReader is not null ? 1
            : (_fs as IReadConcurrencyHint)?.PreferredConcurrentReads is int hint and >= 1 ? hint
            : Math.Min(4, Environment.ProcessorCount));

    /// <summary>What a scan asks of every file it reads.</summary>
    private sealed record ScanFileShape(
        DeltaReadOptions Options,
        IReadOnlyList<Field> MetadataFields,
        bool WantAddress,
        bool WantLocator,
        bool WantTracking)
    {
        /// <summary>Whether a column the scan returns is derived from its rows' file positions: the row address
        /// and locator, and a row id with no materialized value (base row id + position).</summary>
        public bool NeedsPositions => WantAddress || WantLocator || WantTracking;
    }

    /// <summary>
    /// A scanned batch with the metadata columns the scan asked for appended, built from the
    /// <see cref="FileBatch"/> it was decoded with: <paramref name="ordinal"/> is the file's place in the
    /// unpruned path-sorted active set (for RowAddress), <paramref name="pathBytes"/> its path (for Locator).
    /// </summary>
    private static RecordBatch WithMetadataColumns(FileBatch fb, ScanFileShape scan, int ordinal, byte[]? pathBytes)
    {
        var batch = fb.Batch;
        if (scan.MetadataFields.Count == 0)
            return batch;

        var absPos = fb.Positions;
        var columns = new List<IArrowArray>(scan.MetadataFields.Count);

        if (scan.WantAddress)
        {
            var b = new Int64ArrayWriter(batch.Length);
            for (int i = 0; i < batch.Length; i++)
                b.Append(TransientRowAddress.Pack(ordinal, AbsoluteAt(absPos, i)));
            columns.Add(b.Build());
        }
        if (scan.WantLocator)
        {
            columns.Add(ArrowCompute.Repeat(Apache.Arrow.Types.StringType.Default, pathBytes!, batch.Length));
            var b = new Int64ArrayWriter(batch.Length);
            for (int i = 0; i < batch.Length; i++)
                b.Append(AbsoluteAt(absPos, i));
            columns.Add(b.Build());
        }
        if (scan.WantTracking)
        {
            columns.Add(fb.RowIds ?? AllNullInt64(batch.Length));
            columns.Add(fb.Versions ?? AllNullInt64(batch.Length));
        }
        absPos?.Dispose();

        return AppendColumns(batch, scan.MetadataFields, columns);
    }

    /// <summary>
    /// A batch of one data file as a scan returns it, with the per-row metadata the read asked for, aligned
    /// row for row: <see cref="Positions"/> each surviving row's ABSOLUTE in-file position (DV-inclusive),
    /// <see cref="RowIds"/> and <see cref="Versions"/> its resolved stable row id and commit version. A null
    /// array was not asked for. <see cref="SharesWithNext"/> says the batch and its arrays are slices of the same
    /// memory as the next batch of the file (#1208), for a scan's budget to charge once.
    /// </summary>
    private readonly record struct FileBatch(
        RecordBatch Batch, Int64Array? Positions, Int64Array? RowIds, Int64Array? Versions, bool SharesWithNext = false)
    {
        /// <summary>Whether the next batch is cut from the same view of a decode as this one (#1211 review).</summary>
        public bool SameViewAsNext { get; init; }

        /// <summary>The buffers of the view of a decode this batch came from, as read, when the next view goes on
        /// reading the decode; on the first batch of a view only (#1211 review).</summary>
        public ReadOnlyMemory<byte>[]? DecodeBuffers { get; init; }

        /// <summary>How many views of the batch's decode were dropped whole since the batch before it (#1211 review).</summary>
        public int ViewsDroppedBefore { get; init; }

        /// <summary>Disposes the batch and its metadata arrays.</summary>
        public void Dispose()
        {
            Batch.Dispose();
            Positions?.Dispose();
            RowIds?.Dispose();
            Versions?.Dispose();
        }
    }

    /// <summary>A row's ABSOLUTE in-file position: the out-param value where the read surfaced one, else the
    /// batch offset — which is the same number for a file with no deletion vector, the only case where the
    /// out-param is absent.</summary>
    private static long AbsoluteAt(Int64Array? absPositions, int i) =>
        absPositions is not null && i < absPositions.Length && !absPositions.IsNull(i)
            ? absPositions.GetValue(i)!.Value : i;

    /// <summary>Appends the metadata columns to a user batch. They are added AFTER the pipeline rather than
    /// inside it, so the schema reconciliation in <see cref="ProcessFileBatchesAsync"/> — which is defined
    /// against the table's Delta schema — never sees a column that is not in it.</summary>
    private static RecordBatch AppendColumns(
        RecordBatch batch, IReadOnlyList<Field> fields, IReadOnlyList<IArrowArray> values)
    {
        var builder = new Apache.Arrow.Schema.Builder();
        foreach (var field in batch.Schema.FieldsList)
            builder.Field(field);
        foreach (var field in fields)
            builder.Field(field);

        var columns = new List<IArrowArray>(batch.ColumnCount + values.Count);
        for (int c = 0; c < batch.ColumnCount; c++)
            columns.Add(batch.Column(c));
        columns.AddRange(values);

        return new RecordBatch(builder.Build(), columns, batch.Length);
    }

    /// <summary>
    /// The metadata columns a read appends, in <see cref="DeltaRowMetadata"/> declaration order. The single
    /// definition of that list: both <see cref="GetReadSchema"/> and <see cref="ReadCoreAsync"/> build from
    /// it, so the promised schema and the emitted one cannot drift.
    /// </summary>
    private static List<Field> MetadataFields(DeltaRowMetadata metadata, string prefix)
    {
        var fields = new List<Field>(5);
        if ((metadata & DeltaRowMetadata.RowAddress) != 0)
        {
            fields.Add(new Field(TransientRowAddress.ColumnName, Apache.Arrow.Types.Int64Type.Default, nullable: false));
        }
        if ((metadata & DeltaRowMetadata.Locator) != 0)
        {
            fields.Add(new Field(
                prefix + DeltaMetadataColumns.FilePathSuffix, Apache.Arrow.Types.StringType.Default, nullable: false));
            fields.Add(new Field(
                prefix + DeltaMetadataColumns.RowIndexSuffix, Apache.Arrow.Types.Int64Type.Default, nullable: false));
        }
        if ((metadata & DeltaRowMetadata.RowTracking) != 0)
        {
            // Nullable: a file predating row tracking on the table carries no baseRowId, so its rows have no
            // derivable id — reported as null rather than fabricated.
            fields.Add(new Field(
                prefix + DeltaMetadataColumns.RowIdSuffix, Apache.Arrow.Types.Int64Type.Default, nullable: true));
            fields.Add(new Field(
                prefix + DeltaMetadataColumns.RowCommitVersionSuffix, Apache.Arrow.Types.Int64Type.Default, nullable: true));
        }
        return fields;
    }

    private static Apache.Arrow.Schema BuildReadSchema(
        Snapshot.Snapshot snapshot, DeltaReadOptions options, ByteArrayOutputKind byteArrays)
    {
        var baseSchema = options.Columns is not null
            ? BuildProjectedSchema(snapshot.ArrowSchema, options.Columns)
            : snapshot.ArrowSchema;

        // The table's string and binary columns in the representation the scan emits them in (#793).
        if (ByteArrayRepresentation.Fields(baseSchema.FieldsList, byteArrays) is { } represented)
            baseSchema = new Apache.Arrow.Schema(represented, baseSchema.Metadata);

        var metadataFields = MetadataFields(options.Metadata, options.MetadataPrefix);
        if (metadataFields.Count == 0)
            return baseSchema;

        var builder = new Apache.Arrow.Schema.Builder();
        foreach (var field in baseSchema.FieldsList)
            builder.Field(field);
        foreach (var field in metadataFields)
            builder.Field(field);
        return builder.Build();
    }

    /// <summary>
    /// The preconditions for the requested metadata: row tracking must be enabled on the table if its
    /// columns were asked for, and no emitted name may collide with a column the table already has. Both
    /// failures are refused rather than papered over — an all-null id column on a table with no row
    /// tracking, or a user column shadowed by a generated one, would each be read as data rather than as
    /// the mistake it is. The prefix exists so a collision has somewhere to move to.
    /// </summary>
    private static void ValidateReadMetadata(
        Snapshot.Snapshot snapshot, DeltaRowMetadata metadata, string prefix)
    {
        if (prefix is null)
            throw new ArgumentNullException(nameof(prefix));
        if (metadata == DeltaRowMetadata.None)
            return;

        if ((metadata & DeltaRowMetadata.RowTracking) != 0
            && !DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(snapshot.Metadata.Configuration))
        {
            throw new InvalidOperationException(
                "DeltaRowMetadata.RowTracking requires 'delta.enableRowTracking=true' on the table. This "
                + "table does not track row identity, so its rows have no stable id to report — use "
                + "DeltaRowMetadata.Locator or .RowAddress for a snapshot-scoped row ADDRESS instead.");
        }

        var emitted = MetadataFields(metadata, prefix);
        foreach (var field in snapshot.ArrowSchema.FieldsList)
        {
            foreach (var m in emitted)
            {
                if (string.Equals(field.Name, m.Name, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException(
                        $"The table has a column named '{field.Name}', which collides with the metadata "
                        + "column of that name. The read cannot report both — set "
                        + "DeltaReadOptions.MetadataPrefix to move the metadata columns out of the way.");
                }
            }
        }
    }

    /// <summary>An all-null Int64 array of <paramref name="length"/> rows — the row-tracking value for a batch
    /// whose file carries no derivable identity at all (no materialized column and no
    /// <c>add.baseRowId</c>).</summary>
    private static Int64Array AllNullInt64(int length) => Int64ArrayWriter.AllNull(length);

    /// <summary>
    /// Writes RecordBatch data as a new commit.
    /// Returns the committed version number.
    /// </summary>
    /// <summary>
    /// The write preconditions every data-changing operation shares, validated against the snapshot the
    /// operation reads from (the transaction's pinned base, or the table's current snapshot for the
    /// auto-committers): the protocol must be writable by this library, and the table's actively-declared
    /// writer features must be honored. Kept together so a transactional append/update/delete runs the same
    /// gate as its single-shot equivalent instead of skipping it.
    /// </summary>
    /// <param name="handling">
    /// How this path accounts for the table's write-time expressions. Defaults to
    /// <see cref="WriteTimeExpressionHandling.Refuse"/>, so a path that cannot see the rows keeps
    /// refusing a table that declares any rather than committing it unchecked.
    /// </param>
    /// <param name="appendOnlyCheckedLater">The path refuses an append-only table itself, once it knows whether it
    /// removes anything (MERGE: Spark refuses only a commit that removes a file).</param>
    internal void ValidateWritable(
        Snapshot.Snapshot snapshot,
        bool isAppend,
        WriteTimeExpressionHandling handling = WriteTimeExpressionHandling.Refuse,
        bool appendOnlyCheckedLater = false)
    {
        ValidateWriteSupport(snapshot);
        // Appends to a row-tracking table are spec-conformant (baseRowId + position). A copy-on-write rewrite
        // (UPDATE / OVERWRITE / DELETE) now materializes each surviving row's ORIGINAL id + commit version into
        // the declared hidden columns — but only when those column names are present in the metadata. A
        // row-tracking table missing them (spec-invalid) cannot materialize, so a rewrite is still refused.
        if (!isAppend)
            RejectRowTrackingWrite(snapshot);
        HonorWriterFeatures(snapshot, isAppend || appendOnlyCheckedLater, handling);
    }

    /// <summary>Refuses to remove data from a <c>delta.appendOnly=true</c> table.</summary>
    internal static void ThrowIfAppendOnly(Snapshot.Snapshot snapshot, string entryPoint)
    {
        if (snapshot.Metadata.Configuration is { } cfg
            && cfg.TryGetValue("delta.appendOnly", out var ao)
            && string.Equals(ao, "true", StringComparison.OrdinalIgnoreCase))
        {
            throw new DeltaFormatException(
                DeltaTableErrorCodes.CannotModifyAppendOnly,
                $"Table is append-only (delta.appendOnly=true): this {entryPoint} would update or delete rows, "
                + "which is not permitted. A MERGE that only inserts, or whose matched and not-matched-by-source "
                + "clauses change no row, is.");
        }
    }

    /// <summary>
    /// Refuses a copy-on-write REWRITE of a row-tracking table ONLY when the two spec-required materialized
    /// column names (<c>delta.rowTracking.materializedRowIdColumnName</c> /
    /// <c>…materializedRowCommitVersionColumnName</c>) are absent from the metadata. With the names present —
    /// as every table <see cref="CreateAsync"/> enables row tracking on has them — an UPDATE / OVERWRITE /
    /// compaction preserves stable row ids by materializing each moved row's original id + commit version, so
    /// the rewrite is allowed. Without them EngineeredWood cannot know which physical column to write, so a
    /// rewrite would corrupt the row-id invariants a conformant engine (Spark, Databricks) relies on.
    /// </summary>
    private static void RejectRowTrackingWrite(Snapshot.Snapshot snapshot)
    {
        if (!DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(snapshot.Metadata.Configuration))
            return;
        var (rowIdName, rowVerName) = DeltaLake.RowTracking.RowTrackingConfig
            .TryGetMaterializedColumnNames(snapshot.Metadata.Configuration);
        if (rowIdName is null || rowVerName is null)
        {
            throw new NotSupportedException(
                "Rewriting a row-tracking table (delta.enableRowTracking=true) that does not declare its "
                + "materialized row-id / row-commit-version column names is not supported: EngineeredWood "
                + "cannot preserve stable row IDs through a copy-on-write rewrite without them. Appending to "
                + "and reading such a table is supported.");
        }
    }

    /// <summary>
    /// Enforces the writer features a table ACTIVELY declares (Delta constraints are write-time only, so a
    /// violating commit would poison the table for every reader). <c>delta.appendOnly=true</c> blocks non-append
    /// data changes; <c>delta.constraints.*</c> / <c>delta.invariants</c> / <c>delta.generationExpression</c>
    /// carry arbitrary SQL this writer cannot evaluate, so an ACTIVE one rejects the write. A table that merely
    /// LISTS these features in its writer-v7 protocol (the common case) is unaffected.
    /// </summary>
    private static void HonorWriterFeatures(
        Snapshot.Snapshot snapshot,
        bool isAppend,
        WriteTimeExpressionHandling handling = WriteTimeExpressionHandling.Refuse)
    {
        var cfg = snapshot.Metadata.Configuration;
        if (cfg is not null)
        {
            if (!isAppend && cfg.TryGetValue("delta.appendOnly", out var ao)
                && string.Equals(ao, "true", StringComparison.OrdinalIgnoreCase))
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.CannotModifyAppendOnly,
                    "Table is append-only (delta.appendOnly=true): overwrite/delete/update are not permitted.");
            }
            foreach (var key in cfg.Keys)
            {
                // Only refused when the caller is not going to check the rows. A path that hands
                // us batches evaluates the constraint instead (DeltaConstraintEnforcer); a path
                // that does not — the host-engine commit seam most of all — has nothing to check
                // against, and refusing is the only honest answer. Enforcement is write-time
                // only in Delta, so one unvalidated commit poisons the table for every reader
                // after it.
                if (handling != WriteTimeExpressionHandling.Refuse)
                    break;

                if (key.StartsWith("delta.constraints.", StringComparison.Ordinal))
                {
                    throw new DeltaFormatException(
                        DeltaTableErrorCodes.UnevaluableTableExpression,
                        $"Table declares CHECK constraint '{key}' and this write path cannot evaluate it "
                        + "against the rows; write rejected.");
                }
            }
        }
        foreach (var field in snapshot.ArrowSchema.FieldsList)
        {
            if (handling == WriteTimeExpressionHandling.Refuse
                && field.Metadata is not null && field.Metadata.ContainsKey("delta.invariants"))
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.UnevaluableTableExpression,
                    $"Column '{field.Name}' declares an invariant expression and this write path cannot "
                    + "evaluate it against the rows; write rejected.");
            }
            if (handling == WriteTimeExpressionHandling.Refuse
                && field.Metadata is not null
                && field.Metadata.ContainsKey("delta.generationExpression"))
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.UnevaluableTableExpression,
                    $"Column '{field.Name}' declares a generation expression and this write path cannot "
                    + "compute it for the rows; write rejected.");
            }
        }
    }


    /// <summary>
    /// Writes RecordBatch data as a new commit.
    /// Returns the committed version number.
    /// <para><paramref name="repartitionTo"/> (Overwrite only): change the table's partition columns as part
    /// of the SAME atomic commit — the Delta-protocol-legal way to repartition (a new <c>metaData</c> with
    /// the new <c>partitionColumns</c> is only valid when every active file is removed in the same commit,
    /// which a full Overwrite does; Spark exposes this as <c>overwriteSchema=true</c> + a new
    /// <c>partitionBy</c>). The new data is Hive-split by the NEW columns. Ignored when equal to the current
    /// partitioning; empty list = departition.</para>
    /// </summary>
    /// <param name="isBlindAppend">
    /// The caller's claim about its own transaction, recorded verbatim in
    /// <c>commitInfo.isBlindAppend</c> on a plain append; null (the default) writes no field. A host that
    /// scanned this table and staged the result must pass <c>false</c>; only a host that genuinely read
    /// nothing may pass <c>true</c>. See <see cref="DeltaTransaction.IsBlindAppend"/>, whose contract this
    /// mirrors on the auto-committing surface, and the note in <c>CommitWriteAsync</c> for why the library
    /// must not answer this itself.
    /// </param>
    /// <param name="mergeSchema">
    /// Spark's <c>mergeSchema=true</c>: evolve the table's schema to fit <paramref name="batches"/>, in the SAME
    /// commit as the data. A column or struct field the table does not have is added, nullable, at the end, also
    /// in a struct inside an array element or a map key or value; a
    /// column whose type in the batch is a wider one Spark would widen to during schema evolution is widened, when
    /// the table enables <c>delta.enableTypeWidening</c>; a name that differs from a column's only in case is
    /// refused. Off by default, where a column the table does not declare is refused instead: a typo in a column
    /// name should not silently add a column.
    /// <para>The widenings are the ones Spark applies by itself: a wider integer, float to double, a decimal no
    /// narrower in integer or fractional digits, and date to timestamp_ntz; integer to double or decimal is refused,
    /// as are a narrower type, and a widening of a partition column or of a column a CHECK constraint or generation
    /// expression reads. A value inside an array element or a map key or value is widened too. A widened column
    /// records <c>delta.typeChanges</c> (for a value inside a collection, on the nearest enclosing struct field,
    /// with a <c>fieldPath</c>) and the protocol gains <c>typeWidening</c>; files written before it read
    /// widened.</para>
    /// </param>
    public ValueTask<long> WriteAsync(
        IReadOnlyList<RecordBatch> batches,
        DeltaWriteMode mode = DeltaWriteMode.Append,
        CancellationToken cancellationToken = default,
        IReadOnlyList<string>? repartitionTo = null,
        bool? isBlindAppend = null,
        CommitProperties? commitProperties = null,
        bool mergeSchema = false)
        => WriteCoreAsync(batches, mode, null, cancellationToken, repartitionTo: repartitionTo,
            isBlindAppend: isBlindAppend, commitProperties: commitProperties, mergeSchema: mergeSchema);

    /// <summary>
    /// Atomically overwrites one or more whole partitions in a SINGLE commit: removes exactly the active files
    /// whose partition values match every entry in <paramref name="overwritePartitions"/>, and adds
    /// <paramref name="batches"/> (which must fall within those partitions). This is delta-rs's static
    /// partition-overwrite / <c>replaceWhere</c>-on-partition-columns: the removal is file-exact (no rewrite)
    /// because the keys are partition columns, and the swap is one atomic Delta version. Files outside the target
    /// partitions are untouched. The keys must be partition columns of the table.
    /// </summary>
    public ValueTask<long> OverwritePartitionsAsync(
        IReadOnlyList<RecordBatch> batches,
        IReadOnlyDictionary<string, string> overwritePartitions,
        CancellationToken cancellationToken = default,
        CommitProperties? commitProperties = null)
        => WriteCoreAsync(batches, DeltaWriteMode.Overwrite, overwritePartitions, cancellationToken,
            commitProperties: commitProperties);

    /// <summary>
    /// DYNAMIC partition overwrite (Spark <c>partitionOverwriteMode=dynamic</c>): atomically replaces exactly the
    /// partitions PRESENT IN <paramref name="batches"/> in a SINGLE commit — their currently-active files are
    /// removed and the new files added; partitions the input does not touch are unaffected. Unlike
    /// <see cref="OverwritePartitionsAsync"/> the target set is derived from the data, not supplied. Requires a
    /// partitioned table (throws otherwise — an unpartitioned "dynamic overwrite" would be a full replace in
    /// disguise; use Overwrite explicitly for that).
    /// </summary>
    public ValueTask<long> DynamicOverwriteAsync(
        IReadOnlyList<RecordBatch> batches,
        CancellationToken cancellationToken = default,
        CommitProperties? commitProperties = null)
        => WriteCoreAsync(batches, DeltaWriteMode.Append, null, cancellationToken,
                          dynamicPartitionOverwrite: true, commitProperties: commitProperties);

    private async ValueTask<long> WriteCoreAsync(
        IReadOnlyList<RecordBatch> batches,
        DeltaWriteMode mode,
        IReadOnlyDictionary<string, string>? overwritePartitions,
        CancellationToken cancellationToken,
        bool dynamicPartitionOverwrite = false,
        IReadOnlyList<string>? repartitionTo = null,
        bool? isBlindAppend = null,
        CommitProperties? commitProperties = null,
        bool mergeSchema = false)
    {
        ThrowIfDisposed();
        var snapshot = CurrentSnapshot;
        // A dynamic partition overwrite removes files, so it is NOT an append for appendOnly enforcement.
        // Declares rather than Create: the gate only needs to know a rule exists, and parsing it
        // belongs where the rows are, in ComputeWriteActionsAsync below.
        ValidateWritable(
            snapshot,
            isAppend: mode == DeltaWriteMode.Append && !dynamicPartitionOverwrite,
            handling: WriteTimeExpressionHandling.ValidatedHere);

        // The merge is computed before anything is written, and the write then runs against the merged schema,
        // so the new columns are declared (and renamed to their physical names) like any other. The commit's base
        // stays the table's own snapshot: the merge's metaData is one of the actions it lands.
        var schemaMerge = mergeSchema ? ComputeSchemaMerge(snapshot, batches) : null;
        var writeSnapshot = schemaMerge is { } merge ? WithStagedMetadata(snapshot, merge.Actions) : snapshot;

        // No transaction here for a host to abort, so the cleanup is the operation's own: a commit that
        // conflicts — which for the overwrite family is any collision at all, it makes ONE attempt — takes
        // back the parquet it just wrote instead of leaving it for VACUUM.
        return await CollectOnFailureAsync(async written =>
        {
            var (actions, _) = await ComputeWriteActionsAsync(
                writeSnapshot, batches, mode, overwritePartitions, dynamicPartitionOverwrite, repartitionTo,
                cancellationToken, written: written).ConfigureAwait(false);
            if (schemaMerge is { } change)
                actions = WithSchemaMerge(actions, change);

            long newVersion = snapshot.Version + 1;
            // From the actions, not the mode: an append of no rows commits nothing and must not be refused, and an
            // overwrite that removes files changes data even when it writes none. The overwrite branch makes one
            // direct attempt and never passes the level on, so for it this is only the invalid-value refusal.
            return await CommitWriteAsync(
                snapshot, actions, mode, dynamicPartitionOverwrite, newVersion,
                IsolationFor(snapshot, actions), cancellationToken, written, isBlindAppend, commitProperties)
                .ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Rows <see cref="ComputeWriteActionsAsync"/> wrote to a data file: <paramref name="partitionValues"/> as the
    /// file's add records them, and <paramref name="rowIds"/> the rows' stable ids on a row-tracking table, else null.
    /// </summary>
    internal delegate ValueTask WrittenRowsObserver(
        IReadOnlyDictionary<string, string> partitionValues,
        RecordBatch rows,
        Int64Array? rowIds,
        CancellationToken cancellationToken);

    /// <summary>
    /// Computes the full action list for a write against <paramref name="snapshot"/> WITHOUT committing:
    /// pre-commit removes (overwrite family), the per-batch adds (identity, row tracking, column mapping,
    /// partition split, stats), dynamic-overwrite removes, and any identity/repartition metaData +
    /// row-tracking high-water-mark action. Shared by the auto-committing <see cref="WriteCoreAsync"/> and
    /// the append path of <see cref="DeltaTransaction"/> — the transaction only calls it with
    /// <see cref="DeltaWriteMode.Append"/>, so the overwrite branches stay inert there.
    /// </summary>
    /// <param name="rowIdStart">Where this batch of adds begins reserving stable row ids, for a caller staging
    /// SEVERAL appends against one snapshot (a transaction): each call must continue from the previous call's
    /// <c>NextRowId</c>, not restart at the snapshot's high-water mark, or the two batches reserve the SAME ids.
    /// Null starts at the snapshot's mark, which is right for a single-shot commit.</param>
    /// <param name="written">Records the data files this write creates, so a transaction that never commits
    /// can take them back (<see cref="DeltaTransaction.AbortAsync"/>). Null on the auto-committing path.</param>
    /// <param name="identityHighWaterMarks">The identity high-water marks earlier appends staged against the same
    /// snapshot left pending, for a transaction: generation continues from them, and the metaData action this
    /// write emits carries them, so it supersedes the earlier one. Null starts at the snapshot's marks.</param>
    /// <param name="rowsWritten">Told of every batch of rows as written: logical, with generated and identity
    /// columns filled in, under the partition values its add records, and on a row-tracking table with the stable
    /// id each row's add gives it. A MERGE writes its inserts' change rows from it (#732).</param>
    /// <param name="rowCounts">Given each add's row count, by add path: the count a row-id range is sized by,
    /// which the add's own statistics leave out when <see cref="DeltaTableOptions.CollectStats"/> is off.</param>
    internal async ValueTask<(IReadOnlyList<DeltaAction> Actions, long NextRowId)> ComputeWriteActionsAsync(
        Snapshot.Snapshot snapshot,
        IReadOnlyList<RecordBatch> batches,
        DeltaWriteMode mode,
        IReadOnlyDictionary<string, string>? overwritePartitions,
        bool dynamicPartitionOverwrite,
        IReadOnlyList<string>? repartitionTo,
        CancellationToken cancellationToken,
        long? rowIdStart = null,
        WrittenFileLedger? written = null,
        IReadOnlyDictionary<string, long>? identityHighWaterMarks = null,
        Expressions.Predicate? replaceWhere = null,
        WrittenRowsObserver? rowsWritten = null,
        IDictionary<string, long>? rowCounts = null)
    {
        // An overwrite with no rows writes no file: it only removes, which a table with a void column allows.
        if (batches.Any(static b => b.Length > 0))
            CommitSchemaValidation.EnsureNoVoidForDataWrite(snapshot.Schema);

        using var operationClock = OperationClock.Begin();   // one instant for the operation (#801, #828 review)
        // The shared chokepoint for both the auto-committing path and a transaction's append. This path
        // converts no schema, so a column the table does not declare would ride into the data file unnoticed.
        // (Nothing here evolves the schema — the write schema is always the snapshot's — so an unknown column
        // is a mistake, never an addition. A mergeSchema write evolves it BEFORE calling this, and passes the
        // merged snapshot.) Names and types are checked FIRST, against the batch as the caller
        // built it: a conversion below can itself refuse a value, and must not pre-empt the real problem, and a
        // type error should describe what the caller supplied rather than what it was converted to.
        foreach (var batch in batches)
            ThrowIfDuplicateColumns(batch.Schema, snapshot.Schema, "Write");
        ThrowIfUndeclaredColumns(batches, snapshot.Schema, "Write");
        // A GENERATED ALWAYS identity column the caller supplied, before its type is judged (Spark refuses an int
        // one this way too), and for EVERY batch: an empty one is skipped below, but Spark refuses it (#595).
        foreach (var batch in batches)
            IdentityColumns.IdentityColumnWriter.ThrowIfGeneratedAlwaysSupplied(batch.Schema, snapshot.Schema);
        if (!HostOwnsBytes)
            ThrowIfMistypedColumns(batches, snapshot.Schema, "Write");

        // Then convert the Arrow types a Delta type accepts but does not read back as (FixedSizeBinary,
        // Date64, the other decimal widths) to the ones it does, so every file of a column has one physical
        // form, and refuse what has no faithful encoding at all — nanosecond and second timestamps.
        // Under a host writer only the partition columns are converted — and a repartitioning overwrite
        // splits by the NEW ones, so those are the ones whose values get formatted.
        var splitColumns = repartitionTo ?? snapshot.Metadata.PartitionColumns;
        batches = NormalizeUnlessHostOwnsBytes(batches, splitColumns);
        foreach (var b in batches)
            SchemaConverter.ThrowIfUnwritableType(b.Schema, convertibleTypesAllowed: HostOwnsBytes);

        // The partition values as they will be stored (an empty string is stored as null) BEFORE any expression
        // reads them, so a generated column or CHECK constraint describes the row the table will hold.
        batches = batches
            .Select(b => Partitioning.PartitionUtils.NormalizePartitionValues(
                b, splitColumns, snapshot.Schema, refuseNulls: false))
            .ToList();

        // Generated columns first, because a CHECK constraint may reference one: validating before
        // the column exists would read a null the table never stores.
        var generated = DeltaGeneratedColumns.Create(snapshot);
        if (generated is not null)
        {
            var materialized = new List<RecordBatch>(batches.Count);
            foreach (var batch in batches)
                materialized.Add(generated.Apply(batch));

            batches = materialized;
        }

        // Again, for a generated partition column, and now refusing a NULL the table declares impossible: the
        // read refuses a file holding one. An empty string a generation expression produced is refused, since
        // storing it as NULL would break the expression.
        batches = batches
            .Select(b => Partitioning.PartitionUtils.NormalizePartitionValues(
                b, splitColumns, snapshot.Schema, refuseNulls: true, generated?.ColumnNames))
            .ToList();

        // Create parses, so an expression this writer cannot read refuses here exactly as it did before evaluation
        // existed. The rows are validated in the loop below, once identity values are generated, and still before
        // anything is written: a constraint violation must leave the table untouched rather than half-written. An
        // empty batch never reaches that loop, so it is asked here, which still refuses a rule that cannot be
        // evaluated at all.
        var enforcer = DeltaConstraintEnforcer.Create(snapshot);
        if (enforcer is not null)
        {
            foreach (var batch in batches)
            {
                if (batch.Length == 0)
                    enforcer.Validate(batch);
            }
        }

        // And the table's NOT NULL columns, against the table's schema rather than the batch's own fields
        // (#514). The identity columns are filled in below, so they are judged by what the writer will do.
        var identitySupplied = IdentitySuppliedByWriter(snapshot.Schema);
        foreach (var batch in batches)
            DeltaNotNullEnforcer.Validate(batch, snapshot.Schema, identitySupplied);

        // Repartition-on-overwrite: changing partitionColumns is protocol-legal ONLY when every active file
        // is removed in the same commit — i.e. a FULL overwrite (a partition-scoped or dynamic overwrite
        // keeps files that would no longer conform to the new partition schema).
        bool repartitioned = false;
        if (repartitionTo is not null)
        {
            if (mode != DeltaWriteMode.Overwrite || overwritePartitions is { Count: > 0 } || dynamicPartitionOverwrite)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.InvalidWriteMode,
                    "Repartitioning requires a FULL overwrite (the new partition schema is only valid when "
                    + "every active file is replaced in the same commit).");
            }
            foreach (var col in repartitionTo)
            {
                if (!snapshot.Schema.Fields.Any(f => f.Name == col))
                {
                    throw new DeltaFormatException(
                        DeltaTableErrorCodes.ColumnNotFound,
                        $"Repartition: '{col}' is not a column of the table.");
                }
            }
            repartitioned = !repartitionTo.SequenceEqual(snapshot.Metadata.PartitionColumns);
            if (repartitioned)
            {
                // Here and not with the other commits' metaData: an overwrite makes its own commit attempt.
                CommitSchemaValidation.EnsureNoVoidPartition(snapshot.Schema, repartitionTo);
                // The metaData this commits carries the new partition columns, and Spark validates
                // delta.dataSkippingStatsColumns against them on that same update: an entry naming a column
                // that becomes a partition column is refused there, and so here, before anything is written.
                DataSkippingStatsColumns.Validate(
                    snapshot.Schema, repartitionTo, snapshot.Metadata.Configuration);
            }
        }

        if (dynamicPartitionOverwrite && snapshot.Metadata.PartitionColumns.Count == 0)
        {
            throw new DeltaFormatException(
                DeltaTableErrorCodes.InvalidWriteMode,
                "Dynamic partition overwrite requires a partitioned table (the table has no partition columns).");
        }

        // A partition-overwrite: the filter keys MUST be partition columns so file-level removal is exact (a
        // data-column predicate could partially match a file → deleting the whole file would drop other rows).
        if (overwritePartitions is { Count: > 0 })
        {
            foreach (var key in overwritePartitions.Keys)
            {
                if (!snapshot.Metadata.PartitionColumns.Contains(key))
                {
                    throw new DeltaFormatException(
                        DeltaTableErrorCodes.InvalidPartitionColumn,
                        $"OverwritePartitions: '{key}' is not a partition column of the table " +
                        $"(partition columns: {string.Join(", ", snapshot.Metadata.PartitionColumns)}).");
                }
            }
        }

        // Iceberg compatibility: validate constraints before writing
        var icebergVersion = Schema.IcebergCompat.GetVersion(snapshot.Metadata.Configuration);
        if (icebergVersion != Schema.IcebergCompatVersion.None)
        {
            // With the new partition columns of a repartitioning overwrite, which IcebergCompat refuses on a
            // partitioned table.
            Schema.IcebergCompat.Validate(
                icebergVersion,
                repartitioned ? snapshot.Metadata with { PartitionColumns = repartitionTo! } : snapshot.Metadata,
                snapshot.Protocol, snapshot.Metadata, snapshot.Protocol);
        }

        var actions = new List<DeltaAction>();

        // Column mapping: prepare logical-to-physical name mapping (also used to match/emit partitionValues,
        // which are keyed by the PHYSICAL column name under mapping — the Delta-spec convention).
        // A repartitioning overwrite splits by the NEW columns (the metaData swap is emitted below).
        var partitionColumns = repartitioned ? repartitionTo! : snapshot.Metadata.PartitionColumns;
        // Under the partition columns the files are split by: a repartition's new ones are not in the files, and
        // its old ones are.
        var statsSelection = repartitioned
            ? Stats.StatsColumnSelection.For(
                snapshot.Schema, snapshot.Metadata with { PartitionColumns = partitionColumns })
            : StatsSelection(snapshot.Schema, snapshot.Metadata);
        var mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
        var logicalToPhysical = ColumnMapping.BuildLogicalToPhysicalMap(
            snapshot.Schema, mappingMode);
        // The table's columns as the physical batch names them, for the nullability relabel below.
        var physicalTableFields = PhysicalArrowFields(snapshot.Schema, mappingMode);

        // Dynamic partition overwrite: collect the canonical partition keys the INPUT touches while writing;
        // the matching active files are removed after the write loop (one atomic commit).
        var touchedPartitions = dynamicPartitionOverwrite ? new HashSet<string>(StringComparer.Ordinal) : null;

        // For overwrite mode, remove existing files: ALL of them for a full overwrite, or only the files whose
        // partition values match `overwritePartitions` for an atomic partition-scoped overwrite (files outside
        // the target partitions are kept).
        if (mode == DeltaWriteMode.Overwrite)
        {
            long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            foreach (var existingFile in snapshot.ActiveFiles.Values)
            {
                if (overwritePartitions is { Count: > 0 } &&
                    !PartitionValuesMatch(
                        existingFile.PartitionValues, overwritePartitions, snapshot.Metadata.PartitionColumns,
                        snapshot.Schema, logicalToPhysical))
                {
                    continue; // keep files outside the target partition(s)
                }
                actions.Add(new RemoveFile
                {
                    Path = existingFile.Path,
                    DeletionTimestamp = now,
                    DataChange = true,
                    ExtendedFileMetadata = true,
                    PartitionValues = existingFile.PartitionValues,
                    Size = existingFile.Size,
                    // Must match the ACTIVE (path, DV) entry: without the DV a remove of a
                    // deletion-vector-carrying file never reconciles and the file stays active forever
                    // (duplicated rows after an Overwrite of a DV-deleted table).
                    DeletionVector = existingFile.DeletionVector,
                    BaseRowId = existingFile.BaseRowId,
                    DefaultRowCommitVersion = existingFile.DefaultRowCommitVersion,
                });
            }
        }

        // Row tracking: prepare high water mark
        bool assignRowIds = DeltaLake.RowTracking.RowTrackingConfig.IsSupported(snapshot.Protocol);
        long nextRowId = assignRowIds ? rowIdStart ?? snapshot.RowIdHighWaterMark : 0;
        long newVersion = snapshot.Version + 1;

        // Identity columns: prepare configs
        var identityConfigs = new Dictionary<string, IdentityColumnConfig>();
        foreach (var field in snapshot.Schema.Fields)
        {
            var config = IdentityColumn.GetConfig(field);
            if (config is not null)
            {
                identityConfigs[field.Name] = identityHighWaterMarks is not null
                    && identityHighWaterMarks.TryGetValue(field.Name, out long chained)
                        ? config with { HighWaterMark = chained }
                        : config;
            }
        }
        var allIdentityUpdates = new List<(string Name, long HighWaterMark)>();

        // Each partition's rows, in input order, gathered from every batch before anything is written: a partition
        // goes to as few files as the target size allows, however the caller batched it (#559).
        var groups = new PartitionGroups(partitionColumns);
        foreach (var batch in batches)
        {
            if (batch.Length == 0)
                continue;

            // Process identity columns: generate or validate values
            var processedBatch = batch;
            if (identityConfigs.Count > 0)
            {
                var (processed, updates) = IdentityColumns.IdentityColumnWriter.ProcessBatch(
                    batch, snapshot.Schema, ref identityConfigs);
                processedBatch = processed;
                allIdentityUpdates.AddRange(updates);
            }

            // CHECK constraints and invariants on the rows as they will be stored: a constraint on an identity column
            // judges the value the table generates, as Spark's does, not the caller's input (#594).
            enforcer?.Validate(processedBatch);

            // A replaceWhere's rows must all lie inside the window they replace, judged on the rows exactly as they
            // will be stored: generated columns computed, identity values generated (a GENERATED ALWAYS column
            // is refused when the caller supplies it), and a column the caller left out as the NULL it reads back
            // as. Still before any file is written: the files are written after this loop.
            if (replaceWhere is not null)
                ThrowIfOutsideReplaceWhere(processedBatch, snapshot, replaceWhere);

            var partitions = Partitioning.PartitionUtils.SplitByPartition(
                processedBatch, partitionColumns);

            foreach (var (partValues, dataBatch) in partitions)
            {
                if (dataBatch.Length == 0)
                    continue;

                // Partition overwrite: the input must fall within the target partition(s) — otherwise we'd ADD
                // files in partitions we didn't clear, silently mixing overwrite + append semantics.
                if (overwritePartitions is { Count: > 0 }
                    && !PartitionValuesMatch(partValues, overwritePartitions, partitionColumns, snapshot.Schema))
                {
                    throw new DeltaFormatException(
                        DeltaTableErrorCodes.DataOutsideTargetPartitions,
                        "OverwritePartitions: input data falls outside the target partition(s) " +
                        $"({string.Join(", ", overwritePartitions.Select(kv => kv.Key + "=" + kv.Value))}).");
                }

                groups.Add(partValues, dataBatch);
            }
        }

        // IcebergCompat requires numRecords in stats regardless of options
        bool collectStats = _options.CollectStats || Schema.IcebergCompat.RequiresNumRecords(icebergVersion);

        foreach (var group in groups)
        {
            var partValues = group.PartitionValues;

            // Under column mapping the tracked partitionValues are keyed by the PHYSICAL column name (Delta
            // spec: "track partition values with the physical name" — Spark does the same; physical keys
            // survive a partition-column RENAME, which never rewrites add actions). The Hive-style directory
            // follows the same (physical) keys; readers treat paths as opaque and take values from the log.
            var trackedPartValues = partValues;
            if (mappingMode != ColumnMappingMode.None && partValues.Count > 0)
            {
                trackedPartValues = new Dictionary<string, string>(partValues.Count);
                foreach (var kv in partValues)
                {
                    trackedPartValues[logicalToPhysical.TryGetValue(kv.Key, out var p) ? p : kv.Key] = kv.Value;
                }
            }

            touchedPartitions?.Add(CanonicalPartitionKey(
                trackedPartValues, partitionColumns, logicalToPhysical, snapshot.Schema));

            // A partition's files take consecutive baseRowIds in the order written (below), so a row's stable id is
            // the partition's first id plus the row's place among the partition's rows, known before any file closes.
            long groupFirstRowId = nextRowId;
            long groupRows = 0;
            bool observedIds = rowsWritten is not null && assignRowIds
                && DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(snapshot.Metadata.Configuration);

            IReadOnlyList<RolledDataFile> files;
            await using (var writer = new RollingDataFileWriter(
                _fs, _options.DataFileWriter, DataFileWriteOptions(snapshot), _options.TargetFileSize,
                BuildPartitionPath(trackedPartValues), written, collectStats, statsSelection,
                VariantShreddingConfig.AllowsShreddedWrites(snapshot.Protocol, snapshot.Metadata.Configuration),
                Schema.IcebergCompat.RowTrackingFieldIds(snapshot.Metadata.Configuration)))
            {
                foreach (var dataBatch in group.Batches)
                {
                    // Rename logical columns to physical names + stamp field ids, at EVERY level (nested struct
                    // children included — the top-level-only pair left them logical-named/id-less). The file's
                    // stats are collected over this batch: keyed PHYSICAL at every level under mapping, matching
                    // what spec readers use for data skipping.
                    // Nullability from the table schema, so batches that differ only in their flags (a caller's
                    // non-nullable key beside rows read back from a Spark-written table) share a file (#651).
                    var physicalBatch = TableNullability.Apply(
                        ColumnMappingRecursive.ToPhysical(dataBatch, snapshot.Schema, mappingMode),
                        physicalTableFields);

                    // IcebergCompat: materialize partition columns into the Parquet file (physical-named by
                    // AppendPartitionColumns, and carrying no mapping ids of their own).
                    var fileBatch = physicalBatch;
                    if (Schema.IcebergCompat.RequiresPartitionMaterialization(icebergVersion) &&
                        partValues.Count > 0)
                    {
                        fileBatch = Partitioning.PartitionUtils.AppendPartitionColumns(
                            fileBatch, partValues, snapshot.Schema, partitionColumns,
                            logicalToPhysical);
                    }

                    // For a Spark 4.0.x-compatible table, drop the VARIANT logical-type annotation by writing
                    // the bare storage struct. Bytes are identical; only the parquet schema differs, and the
                    // read path recovers the variant type from the Delta schema.
                    var writeBatch = _options.EmitVariantLogicalType
                        ? fileBatch
                        : VariantColumnCoercion.StripAnnotation(fileBatch);

                    await writer.AddAsync(writeBatch, physicalBatch, cancellationToken).ConfigureAwait(false);

                    if (rowsWritten is not null)
                    {
                        await rowsWritten(
                            trackedPartValues, dataBatch,
                            observedIds ? SequentialInt64(groupFirstRowId + groupRows, dataBatch.Length) : null,
                            cancellationToken).ConfigureAwait(false);
                    }
                    groupRows += dataBatch.Length;
                }

                files = await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
            }

            if (rowsWritten is not null && files.Sum(static f => f.Rows) != groupRows)
            {
                throw new InvalidOperationException(
                    $"The files written for a partition hold {files.Sum(static f => f.Rows)} rows where "
                    + $"{groupRows} were written; the row ids reported for them would be wrong.");
            }

            foreach (var file in files)
            {
                // Assign row IDs if row tracking is enabled. A freshly-appended file needs ONLY
                // add.baseRowId + add.defaultRowCommitVersion: a row's stable id is baseRowId + its physical
                // position, and its commit version is the file's default. NO materialized column is written —
                // that is reserved for rows RELOCATED by a copy-on-write rewrite. Materializing one here produced
                // a non-spec physical column a foreign reader would surface as a stray column.
                long fileBaseRowId = nextRowId;
                if (assignRowIds)
                    nextRowId += file.Rows;
                if (rowCounts is not null)
                    rowCounts[DeltaPath.Encode(file.FileName)] = file.Rows;

                actions.Add(new AddFile
                {
                    // add.path is the URL-encoded form of the on-disk relative path (spec / Spark).
                    Path = DeltaPath.Encode(file.FileName),
                    PartitionValues = trackedPartValues,
                    Size = file.Size,
                    ModificationTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                    DataChange = true,
                    // With statistics off, a row-tracking add still carries its count (#742): a rebase re-sizes
                    // its row-id range from the committed stats, and delta-spark refuses to write such a table
                    // without one (DELTA_ROW_ID_ASSIGNMENT_WITHOUT_STATS), so every add in its logs has one.
                    // The count alone is what Spark writes under delta.dataSkippingNumIndexedCols = 0.
                    Stats = file.Stats ?? (assignRowIds ? NumRecordsOnlyStats(file.Rows) : null),
                    BaseRowId = assignRowIds ? fileBaseRowId : null,
                    DefaultRowCommitVersion = assignRowIds ? newVersion : null,
                });
            }
        }

        // Dynamic partition overwrite: remove every currently-active file whose partition matches one the input
        // touched (canonical physical-keyed comparison, tolerating older logical-keyed commits). Files in
        // untouched partitions are kept. Same commit as the adds -> the swap is atomic per touched partition.
        if (touchedPartitions is { Count: > 0 })
        {
            long removeNow = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            foreach (var existingFile in snapshot.ActiveFiles.Values)
            {
                if (!touchedPartitions.Contains(CanonicalPartitionKey(
                        existingFile.PartitionValues, snapshot.Metadata.PartitionColumns, logicalToPhysical,
                        snapshot.Schema)))
                    continue;
                actions.Add(new RemoveFile
                {
                    Path = existingFile.Path,
                    DeletionTimestamp = removeNow,
                    DataChange = true,
                    ExtendedFileMetadata = true,
                    PartitionValues = existingFile.PartitionValues,
                    Size = existingFile.Size,
                    DeletionVector = existingFile.DeletionVector, // match the active (path, DV) entry
                    BaseRowId = existingFile.BaseRowId,
                    DefaultRowCommitVersion = existingFile.DefaultRowCommitVersion,
                });
            }
        }

        // If identity columns were updated, emit metadata action with new HWMs. A commit must not carry two
        // conflicting metaData actions, so the identity metadata also carries a repartition's new
        // partitionColumns; a repartition WITHOUT identity updates emits its own metaData below.
        if (allIdentityUpdates.Count > 0)
        {
            var updatedSchema = snapshot.Schema;
            // The pending marks first, so a column this write left alone keeps the earlier write's mark.
            var marks = (identityHighWaterMarks ?? new Dictionary<string, long>())
                .Select(kv => (kv.Key, kv.Value)).Concat(allIdentityUpdates);
            foreach (var (name, hwm) in marks)
            {
                var updatedFields = updatedSchema.Fields.Select(f =>
                    f.Name == name ? IdentityColumn.UpdateHighWaterMark(f, hwm) : f).ToList();
                updatedSchema = new Schema.StructType { Fields = updatedFields };
            }

            string updatedSchemaString = DeltaSchemaSerializer.Serialize(updatedSchema);
            actions.Add(snapshot.Metadata with
            {
                SchemaString = updatedSchemaString,
                PartitionColumns = partitionColumns,
            });
        }
        else if (repartitioned)
        {
            // Repartition-on-overwrite: the new partitionColumns commit atomically with the full file swap —
            // every add in this commit already conforms to the new partition schema, every old file is
            // removed above, so no reader ever sees a nonconforming active file.
            actions.Add(snapshot.Metadata with { PartitionColumns = partitionColumns });
        }

        // Row tracking: persist the advanced high-water mark as the delta.rowTracking domainMetadata (the
        // spec-required source of truth; deriving it from active files alone under-counts after removes, so
        // a mixed writer could reassign already-used row ids).
        if (assignRowIds && nextRowId > snapshot.RowIdHighWaterMark)
        {
            actions.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(nextRowId));
        }

        return (actions, nextRowId);
    }

    /// <summary>
    /// Commits the actions a write produced. A pure (blind) append has no read dependency, so it goes
    /// through the optimistic-concurrency loop — rebasing past a non-conflicting concurrent commit,
    /// aborting only on a concurrent metadata/protocol change — instead of failing on a version collision.
    /// The overwrite family (full / partition-scoped / dynamic) reads the active-file set to decide what to
    /// remove, so its removes are NOT rebase-safe without partition-predicate plumbing; it keeps the
    /// single-attempt commit (a collision still throws, as before). A row-tracking append IS rebase-safe now:
    /// its fresh file's <c>baseRowId</c> is re-derived against the advanced high-water mark inside the OCC loop.
    /// </summary>
    private async ValueTask<long> CommitWriteAsync(
        Snapshot.Snapshot snapshot,
        IReadOnlyList<DeltaAction> actions,
        DeltaWriteMode mode,
        bool dynamicPartitionOverwrite,
        long newVersion,
        IsolationLevel isolation,
        CancellationToken cancellationToken,
        WrittenFileLedger? written = null,
        bool? isBlindAppend = null,
        CommitProperties? commitProperties = null)
    {
        long committedVersion;
        bool blindAppend = mode == DeltaWriteMode.Append && !dynamicPartitionOverwrite;
        if (blindAppend)
        {
            // The claim is the CALLER's, not ours. This branch used to
            // hardcode `isBlindAppend: true`, reasoning that "a plain append takes its rows from the caller
            // and reads no file of this table to decide what to write". That is true of what THIS library
            // does and false of what the field means: Delta's `isBlindAppend` describes the TRANSACTION
            // (`readPredicates.isEmpty && readFiles.isEmpty`), and a host with its own data plane that
            // scanned the table and handed us the resulting rows has made a read we never saw.
            // DeltaTransaction.IsBlindAppend says exactly this one file away — "This library cannot derive
            // it for a host with its own data plane" — and WriteAsync IS that host-facing surface.
            //
            // MEASURED against fabricator: an autocommit `INSERT INTO t SELECT max(id)+1 FROM t` — the
            // anti-join incremental shape, which reads the target and emits nothing but adds — arrives here
            // as a plain Append and recorded `isBlindAppend: true`. That is the UNSAFE direction and the
            // exact commit shape the interop tier singled out as the one the flag alone can tell apart:
            // another engine then SKIPS the concurrentAppend check it owed. Null (absent) costs only
            // spurious conflicts, which is what this recorded before the flag existed.
            //
            // And the claim governs the RETRY, not only the record. CommitOccAsync rebases a collision
            // onto the newer version and re-commits the staged actions verbatim, "valid precisely
            // because nothing the commit read or removed was touched" — a precondition a caller
            // declaring `false` has just told us does not hold. Rebasing anyway would re-commit rows
            // computed from a snapshot that moved: for `INSERT INTO t SELECT max(id) + 1 FROM t`, the
            // old max, with no error raised. So a declared-false append is not rebase-safe, and a
            // collision surfaces as RebaseUnsafe/Replan — recompute and try again — which is the same
            // treatment the overwrite family below gets for the same reason.
            //
            // Null keeps the rebase. It means "the caller said nothing", not "the caller read
            // something", and #125 chose to read absence permissively rather than make every silent
            // caller pay conflicts.
            //
            // ReadSet.Blind stays as it is: with the rebase disabled, any collision aborts either way,
            // so the read set no longer gates safety — and we know the caller read SOMETHING, not what,
            // so claiming WholeTable would be inventing detail we do not have.
            committedVersion = await CommitOccAsync(
                snapshot, actions, ReadSet.Blind,
                isolation, "WRITE", rebaseSafe: isBlindAppend != false,
                cancellationToken, written: written, isBlindAppend: isBlindAppend,
                commitProperties: commitProperties).ConfigureAwait(false);
        }
        else
        {
            // Overwrite family: a single atomic attempt at the read version + 1 (unchanged behavior).
            // Declared FALSE: it reads the active-file set to decide what to remove, so it plainly depends
            // on files. Recording that is what lets another engine's checker examine it rather than fall
            // back to a default that happens to agree.
            await Log.CleanedBaseGuard.EnsureCommittableBaseAsync(_log, snapshot, cancellationToken)
                .ConfigureAwait(false); // #697: never commit below versions log cleanup removed
            var finalActions = Log.InCommitTimestamp.EnsureCommitInfo(
                actions, snapshot.Metadata.Configuration, newVersion, "WRITE", isBlindAppend: false,
                commitProperties: commitProperties,
                previousCommitTimestamp: await Log.InCommitTimestamp.ResolvePreviousTimestampAsync(
                    _log, snapshot, actions, cancellationToken).ConfigureAwait(false));
            await WriteCommitForgettingOnUnknownAsync(_log, newVersion, finalActions, written, cancellationToken)
                .ConfigureAwait(false);
            // Durable: these files are the table's now, whatever the refresh below does. Same reasoning as
            // the OCC loop's own clear — see CommitOccAsync.
            written?.Clear();
            committedVersion = newVersion;
        }

        // Refresh, checksum and auto-checkpoint on the version that actually committed (a rebased append
        // may differ from the read version + 1). Skipped when nothing was staged (an all-empty append
        // returns the read version without committing).
        //
        // The OVERWRITE family only: a blind append goes through the OCC loop above, which does all three
        // itself. Running both would write the interval's checkpoint TWICE — harmless duplicated work
        // under the classic form, which overwrites one fixed path, but a V2 checkpoint is UUID-named, so
        // the second write leaves the first behind as a file nothing references and nothing collects
        // (VacuumExecutor excludes _delta_log).
        if (!blindAppend && committedVersion > snapshot.Version)
            await AfterCommitAsync(committedVersion, cancellationToken).ConfigureAwait(false);

        return committedVersion;
    }

    /// <summary>
    /// Everything this layer owes a commit once it is durable: bring <see cref="CurrentSnapshot"/> up to
    /// the committed version, write that version's checksum, and write the interval checkpoint when the
    /// interval falls on it.
    /// </summary>
    /// <remarks>
    /// <para><b>THE post-commit seam for this class.</b> The commit paths that do NOT go through
    /// <see cref="LogCommitter"/> — table creation, the overwrite family, and VACUUM's two bookend
    /// commits — each call this and only this. Every path that DOES go through the committer gets the
    /// identical work from the committer's own post-commit block and must NOT call this as well: doing
    /// both writes the interval's checkpoint twice, which under the UUID-named V2 format leaves the first
    /// behind as a file nothing references and nothing collects.</para>
    ///
    /// <para>That list shrank with #109, which moved OPTIMIZE and the metadata-only changes onto the
    /// commit loop — so they now get their checksum from the committer rather than from here. Which side
    /// a path is on is not something this method can enforce, only state.</para>
    ///
    /// <para><b>Why one method rather than a call per concern.</b> This started as a checkpoint-only hook
    /// that each path invoked after refreshing its own snapshot, and the interval and the log cleanup had
    /// both already drifted out of one path or another — a checkpoint written where cleanup was forgotten,
    /// a path that checkpointed and one beside it that did not. A checksum is worse to get partially
    /// right than either: written on some commit paths and not others, the checksums of a table stop
    /// being usable as a set for the divergence detection they exist for. So the refresh moved IN here.
    /// A path that already refreshed pays nothing (the guard sees the snapshot is current); a path that
    /// did not gets the snapshot this needs; and adding post-commit work later means editing one method
    /// rather than auditing every path that still commits outside the committer.</para>
    ///
    /// <para>Both files are named for the version <see cref="CurrentSnapshot"/> is at, which under a
    /// concurrent writer can be LATER than <paramref name="committedVersion"/>. That is correct rather
    /// than merely tolerable: the snapshot is a real reconciliation at its own version, so a checkpoint or
    /// a checksum written from it describes the version it is named for. It is also the behaviour the
    /// batch write path has always had.</para>
    ///
    /// <para><b>Version 0 is never checkpointed</b>, matching delta-spark's own condition
    /// (<c>committedVersion != 0 &amp;&amp; committedVersion % interval == 0</c>): every interval divides
    /// zero, so without the exclusion creating a table would checkpoint a log holding one commit. It still
    /// gets a checksum — that one is per-version and costs a single small write.</para>
    ///
    /// <para><c>CheckpointInterval = 0</c> is "never checkpoint", an absolute caller override — a host may
    /// be driving checkpoints on a cadence of its own and must not have one appear underneath it.</para>
    ///
    /// <para><b>Only the refresh can fail the caller's write.</b> Its result is what the table hands back,
    /// so it is not maintenance. The checksum, the UniForm conversion, the interval checkpoint and the cleanup
    /// are, and each one's
    /// failure goes to <see cref="DeltaTableOptions.OnPostCommitMaintenanceFailure"/> instead of being
    /// thrown — the same rule <see cref="LogCommitter"/> applies on the other commit route.</para>
    /// </remarks>
    private async ValueTask AfterCommitAsync(long committedVersion, CancellationToken cancellationToken)
    {
        // Refreshed only when BEHIND, so the paths that already built their post-commit snapshot — the
        // creation commit builds one from actions in memory rather than reading back what it just wrote —
        // do not pay for a second replay, and never walk backwards.
        if (_currentSnapshot is null)
        {
            _currentSnapshot = await SnapshotBuilder.BuildAsync(
                _log, _checkpointReader, atVersion: null, cancellationToken).ConfigureAwait(false);
        }
        else if (_currentSnapshot.Version < committedVersion)
        {
            _currentSnapshot = await SnapshotBuilder.UpdateAsync(
                _currentSnapshot, _log, cancellationToken).ConfigureAwait(false);
        }

        var snapshot = CurrentSnapshot;
        if (_checksumWriter is not null)
        {
            await _checksumWriter.TryWriteAsync(
                snapshot,
                ReportTo(PostCommitMaintenanceStep.VersionChecksum, snapshot.Version),
                cancellationToken).ConfigureAwait(false);
        }

        // UniForm before the checkpoint, in the order LogCommitter runs them. Reports rather than throws.
        await Log.UniversalFormatConversion.RunAsync(
            _options.UniversalFormatConverters, _log, committedVersion, snapshot,
            _options.OnPostCommitMaintenanceFailure, cancellationToken).ConfigureAwait(false);

        if (_checkpointInterval > 0
            && committedVersion != 0
            && committedVersion % _checkpointInterval == 0)
        {
            // The checkpoint is the one half of the shared seam that can throw (cleanup reports and never
            // does). Caught HERE rather than inside the seam, because CheckpointAsync shares it and a caller
            // who asked for a checkpoint is owed the exception.
            try
            {
                await WriteCheckpointAndCleanUpLogAsync(snapshot, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                PostCommitMaintenanceFailure.Report(
                    _options.OnPostCommitMaintenanceFailure, PostCommitMaintenanceStep.Checkpoint,
                    snapshot.Version, ex);
            }
        }
    }

    /// <summary>
    /// The exception sink handing a swallowed maintenance failure to
    /// <see cref="DeltaTableOptions.OnPostCommitMaintenanceFailure"/>, or null when nobody is listening.
    /// </summary>
    private Action<Exception>? ReportTo(PostCommitMaintenanceStep step, long version)
    {
        var listener = _options.OnPostCommitMaintenanceFailure;
        return listener is null
            ? null
            : ex => PostCommitMaintenanceFailure.Report(listener, step, version, ex);
    }

    /// <summary>
    /// Writes a checkpoint and then reclaims what it made redundant. The single place a checkpoint is
    /// written from this layer, so the two cannot come apart.
    /// </summary>
    /// <remarks>
    /// <para>The pairing is the point. Log cleanup deletes only what a checkpoint covers, so a checkpoint
    /// becoming durable is the one moment the work is both legitimate and worth doing — which means every
    /// checkpoint trigger owes a cleanup, and a trigger that writes one without the other quietly stops
    /// reclaiming on whichever commit paths reach it. There are two triggers left in this class
    /// (<see cref="AfterCommitAsync"/> and <see cref="CheckpointAsync"/>) and one in
    /// <see cref="LogCommitter"/>; that is three chances to wire a checkpoint and forget the cleanup, and
    /// it has already happened once — the interval itself drifted the same way twice, which is why the
    /// tests assert cleanup per trigger rather than once.</para>
    ///
    /// <para>Ordering: the checkpoint must be DURABLE before anything is deleted, or a failure between the
    /// two leaves commits removed with nothing covering them.</para>
    ///
    /// <para>A failed checkpoint THROWS from here, for both callers; <see cref="AfterCommitAsync"/> is the
    /// one that swallows it. Cleanup never throws, and reports what it skipped to
    /// <see cref="DeltaTableOptions.OnPostCommitMaintenanceFailure"/> after an explicit checkpoint too.</para>
    /// </remarks>
    private async ValueTask WriteCheckpointAndCleanUpLogAsync(
        Snapshot.Snapshot snapshot, CancellationToken cancellationToken)
    {
        await _checkpointWriter.WriteCheckpointAsync(snapshot, cancellationToken).ConfigureAwait(false);

        await Log.LogCleanup.RunAsync(
            _log, snapshot.Metadata.Configuration, snapshot.Version, DateTimeOffset.UtcNow,
            ReportTo(PostCommitMaintenanceStep.LogCleanup, snapshot.Version),
            cancellationToken).ConfigureAwait(false);
    }

    // ── Buffered-transaction seam ──────────────────────────────────────────────────────────────────────
    //
    // WriteDataFilesAsync writes append-shaped data files WITHOUT committing (invisible until
    // referenced); CommitDataFilesAsync commits those files — optionally FUSED with a caller's extraActions
    // (DML deletion-vector remove/add pairs, a schema metaData change) — into ONE atomic Delta version. The
    // pair lets a host (or a multi-statement transaction) build a commit incrementally, then flush it atomically.
    // DiscardDataFilesAsync is the third verb: reclaim the bytes of a write the host has decided not to commit.

    /// <summary>True when the table declares IcebergCompat (requires engineered-wood's committing write path).</summary>
    public bool IsIcebergCompat => IsIcebergCompatOn(CurrentSnapshot);

    /// <summary>True when any column carries identity metadata (its values need write-time generation).</summary>
    public bool HasIdentityColumns
    {
        get
        {
            foreach (var f in CurrentSnapshot.Schema.Fields)
            {
                if (IdentityColumn.GetConfig(f) is not null)
                    return true;
            }
            return false;
        }
    }

    /// <summary>
    /// True when <see cref="CommitDataFilesAsync"/> is usable for this table — i.e. an external writer can
    /// produce the data files without engineered-wood's per-row processing. Column-mapping tables (both modes)
    /// are supported, with a caller contract: the external writer must write the files under the PHYSICAL column
    /// names and stamp each column's parquet <c>field_id</c>, and any per-file stats it supplies must be keyed by
    /// the physical names. Identity columns and IcebergCompat are NOT supported (they need write-time per-row
    /// processing). A caller checks this BEFORE writing files externally so it can fall back to the batch path
    /// without leaving an orphan. (Partitioning is a separate check — inspect
    /// <c>CurrentSnapshot.Metadata.PartitionColumns</c>.)
    ///
    /// <para>A table declaring CHECK constraints, invariants or generated columns also reports false, because
    /// this seam is handed finished files and has no rows to check them against. Such a table is still
    /// committable, but only by a caller willing to say it enforced them itself —
    /// <c>constraintsEnforcedByCaller</c> on <see cref="CommitDataFilesAsync"/>. The property answers the
    /// unqualified question, since a caller that acts on it before writing files is exactly the caller a
    /// half-true answer would leave holding orphans.</para>
    ///
    /// <para>Nor does a table with a <c>void</c> column, which takes no data file from any writer
    /// (<see cref="DeltaTableErrorCodes.VoidTypeDataWriteNotSupported"/>).</para>
    /// </summary>
    public bool SupportsExternalDataFileCommit =>
        !RequiresOwnWriterForPerRowProcessing && !WriteTimeExpressions.Declares(CurrentSnapshot)
        && !VoidType.IsIn(CurrentSnapshot.Schema);

    /// <summary>
    /// Whether the table needs engineered-wood's own writer for per-row work an outside writer cannot do.
    /// </summary>
    /// <remarks>
    /// Narrower than <see cref="SupportsExternalDataFileCommit"/> on purpose: identity values and IcebergCompat
    /// cannot be supplied by a caller's assertion, while constraint enforcement can.
    /// </remarks>
    private bool RequiresOwnWriterForPerRowProcessing => RequiresOwnWriterForPerRowProcessingOn(CurrentSnapshot);

    /// <summary>As <see cref="RequiresOwnWriterForPerRowProcessing"/>, for <paramref name="snapshot"/>: a
    /// transaction's staging runs against its own, which may carry a staged schema change (#1236 review).</summary>
    private static bool RequiresOwnWriterForPerRowProcessingOn(Snapshot.Snapshot snapshot)
    {
        if (IsIcebergCompatOn(snapshot))
            return true;
        foreach (var f in snapshot.Schema.Fields)
        {
            if (IdentityColumn.GetConfig(f) is not null)
                return true;
        }
        return false;
    }

    private static bool IsIcebergCompatOn(Snapshot.Snapshot snapshot) =>
        Schema.IcebergCompat.GetVersion(snapshot.Metadata.Configuration) != Schema.IcebergCompatVersion.None;

    /// <summary>
    /// Generates identity-column values for a buffered transaction's eagerly-written appends: the configs seed
    /// from the CURRENT snapshot's schema, overridden by <paramref name="chainedHighWaterMarks"/> (the
    /// transaction's pending marks from earlier statements, so values CHAIN across statements without a commit
    /// in between). Returns the processed batches + the new per-column high-water marks; the caller fuses them
    /// into its commit via <see cref="BuildIdentityMetadataAction"/>. Concurrency: a concurrent identity-consuming
    /// commit necessarily carries a metaData action (the HWM lives in schema metadata), so the caller's
    /// expectedVersion abort fires — values baked here never land on a moved HWM.
    /// <para>Unlike the committing write path, which refuses a batch carrying a <c>GENERATED ALWAYS AS IDENTITY</c>
    /// column (<see cref="DeltaTableErrorCodes.IdentityColumnExplicitInsertNotSupported"/>), this accepts one and
    /// overwrites it: a host engine's INSERT batch is table-shaped, with the column as a placeholder to fill.
    /// Refusing a value its USER supplied for such a column, as Spark does, is the host's job.</para>
    /// </summary>
    public (IReadOnlyList<RecordBatch> Batches, IReadOnlyDictionary<string, long> HighWaterMarks)
        GenerateIdentityValues(IReadOnlyList<RecordBatch> batches,
                               IReadOnlyDictionary<string, long>? chainedHighWaterMarks = null)
    {
        ThrowIfDisposed();
        return GenerateIdentityValuesForSchema(CurrentSnapshot.Schema, batches, chainedHighWaterMarks);
    }

    /// <summary>
    /// The schema-seeded form of <see cref="GenerateIdentityValues"/> — for a table that does NOT exist yet (a
    /// buffered CREATE: the identity configs come from the parked schema's <c>delta.identity.*</c> field
    /// metadata, values chain across the transaction's statements, and the flush bakes the final marks into
    /// commit-0's schema). No concurrency concern: nobody can consume ids from a table never committed.
    /// </summary>
    public static (IReadOnlyList<RecordBatch> Batches, IReadOnlyDictionary<string, long> HighWaterMarks)
        GenerateIdentityValuesForSchema(StructType schema, IReadOnlyList<RecordBatch> batches,
                                        IReadOnlyDictionary<string, long>? chainedHighWaterMarks = null)
    {
        var configs = new Dictionary<string, IdentityColumnConfig>();
        foreach (var f in schema.Fields)
        {
            if (IdentityColumn.GetConfig(f) is { } cfg)
            {
                configs[f.Name] = chainedHighWaterMarks is not null
                                  && chainedHighWaterMarks.TryGetValue(f.Name, out var h)
                    ? cfg with { HighWaterMark = h }
                    : cfg;
            }
        }
        if (configs.Count == 0)
        {
            return (batches, new Dictionary<string, long>());
        }
        var outBatches = new List<RecordBatch>(batches.Count);
        foreach (var b in batches)
        {
            var (processed, _) = IdentityColumns.IdentityColumnWriter.ProcessBatch(b, schema, ref configs);
            outBatches.Add(processed);
        }
        var marks = new Dictionary<string, long>();
        foreach (var kv in configs)
        {
            if (kv.Value.HighWaterMark is { } hwm)
                marks[kv.Key] = hwm;
        }
        return (outBatches, marks);
    }

    /// <summary>
    /// Builds the metaData action carrying updated identity high-water marks, based on
    /// <paramref name="baseMetadata"/> (default: the current snapshot's — a buffered ALTER's pending metadata
    /// composes so one commit never carries two metaData actions).
    /// </summary>
    public MetadataAction BuildIdentityMetadataAction(
        IReadOnlyDictionary<string, long> highWaterMarks, MetadataAction? baseMetadata = null)
    {
        ThrowIfDisposed();
        var meta = baseMetadata ?? CurrentSnapshot.Metadata;
        var schema = baseMetadata is null
            ? CurrentSnapshot.Schema
            : DeltaSchemaSerializer.Parse(baseMetadata.SchemaString);
        var fields = new List<StructField>(schema.Fields.Count);
        foreach (var f in schema.Fields)
        {
            fields.Add(highWaterMarks.TryGetValue(f.Name, out var hwm)
                ? IdentityColumn.UpdateHighWaterMark(f, hwm)
                : f);
        }
        var updated = new StructType { Fields = fields };
        return meta with { SchemaString = DeltaSchemaSerializer.Serialize(updated) };
    }

    /// <summary>
    /// The name the caller-supplied materialized row ids travel under while they ride the partition split.
    /// Never written: the column is stripped before the batch is renamed, and the ids go back on under the
    /// table's DECLARED materialized column name. A name no Delta schema can collide with (a table column
    /// would have to be called this literally).
    /// </summary>
    private const string RowIdRideAlongColumn = "__engineered_wood_materialized_row_id_ridealong";

    /// <summary>
    /// Refuses a batch that names one column twice, at the top level or among the fields of any struct, nested
    /// in arrays and maps too. Two batch names are one column when they resolve to the same field of
    /// <paramref name="declared"/>: the same name ignoring case, as Delta names are case-insensitive, or a
    /// column's logical name beside its physical one, which every other check accepts as an alias. Those checks
    /// match each batch column to a table column by name, so a duplicate matches the same one twice and passes,
    /// and the write then puts both into one column, keeping only one of the values.
    /// </summary>
    /// <param name="declared">The table's schema; a batch field it does not declare stands for itself.</param>
    internal static void ThrowIfDuplicateColumns(
        Apache.Arrow.Schema schema, Schema.StructType declared, string entryPoint) =>
        ThrowIfDuplicateFields(schema.FieldsList, declared.Fields, path: null, entryPoint);

    private static void ThrowIfDuplicateFields(
        IReadOnlyList<Field> fields, IReadOnlyList<StructField>? declared, string? path, string entryPoint)
    {
        var seen = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var field in fields)
        {
            string display = path is null ? field.Name : path + "." + field.Name;
            var match = declared is null ? null : FindDeclared(declared, field.Name);
            string target = match?.Name ?? field.Name;
            if (seen.TryGetValue(target, out var first))
            {
                string why =
                    string.Equals(first, field.Name, StringComparison.Ordinal) ? ""
                    : string.Equals(first, field.Name, StringComparison.OrdinalIgnoreCase)
                        ? $" ('{first}' and '{field.Name}': Delta column names are case-insensitive)"
                        : $" ('{first}' and '{field.Name}' are the logical and physical names of column '{target}')";
                throw new ArgumentException(
                    $"{entryPoint}: the batch has the column '{display}' more than once{why}. "
                    + "Each column must appear once.",
                    "batches");
            }
            seen.Add(target, field.Name);
            ThrowIfDuplicateNested(field.DataType, match?.Type, display, entryPoint);
        }
    }

    private static void ThrowIfDuplicateNested(
        Apache.Arrow.Types.IArrowType type, Schema.DeltaDataType? declared, string display, string entryPoint)
    {
        switch (type)
        {
            case Apache.Arrow.Types.StructType st:
                ThrowIfDuplicateFields(st.Fields, (declared as Schema.StructType)?.Fields, display, entryPoint);
                break;
            case Apache.Arrow.Types.MapType mt:
                var map = declared as Schema.MapType;
                ThrowIfDuplicateNested(mt.KeyField.DataType, map?.KeyType, display + ".key", entryPoint);
                ThrowIfDuplicateNested(mt.ValueField.DataType, map?.ValueType, display + ".value", entryPoint);
                break;
            case Apache.Arrow.Types.NestedType { Fields.Count: 1 } list:
                ThrowIfDuplicateNested(
                    list.Fields[0].DataType, (declared as Schema.ArrayType)?.ElementType, display + ".element",
                    entryPoint);
                break;
        }
    }

    /// <summary>
    /// Refuses a batch carrying a top-level column the write schema does not declare. Every write path drops
    /// through <see cref="ColumnMappingRecursive.ToPhysical(Apache.Arrow.RecordBatch, Schema.StructType, ColumnMappingMode)"/>, which passes an unmatched column through
    /// untouched, and the parquet writer then writes whatever columns the batch has — so an undeclared column
    /// becomes a real column of the data file. A Delta reader projects by the table schema and never surfaces
    /// it, which is what makes this worth refusing: it costs bytes in every file written, forever, with
    /// nothing anywhere reporting that it is there.
    ///
    /// <para>The motivating case is a host's own copy-on-write rewrite. The identity to preserve arrives as a
    /// metadata COLUMN of the read (<see cref="DeltaRowMetadata.RowTracking"/>), so forwarding the read's
    /// batch as a post-image — the obvious thing to write — buries <c>_metadata.row_id</c> in the data file.
    /// That name gets its own sentence in the message, because "you have an extra column" is a much worse
    /// hint than "that is the read's, not yours".</para>
    ///
    /// <para>Accepts a PHYSICAL name wherever the logical one would do, matching
    /// <c>ColumnMappingRecursive</c>'s own tolerance — a batch read out of a data file and handed straight
    /// back is legal input, and the guard must never refuse what the rename would have accepted.</para>
    ///
    /// <para>Nested fields are checked too, wherever the DECLARED type is a struct, array or map:
    /// <c>ColumnMappingRecursive</c> passes an unmatched nested field through just as it does a top-level one,
    /// so it would be written all the same. A column declared as a primitive is not walked, so a host's own
    /// struct representation of one (a variant as metadata/value binaries) is not mistaken for extra
    /// fields.</para>
    /// </summary>
    private static void ThrowIfUndeclaredColumns(
        IReadOnlyList<RecordBatch> batches, Schema.StructType writeSchema, string entryPoint)
    {
        foreach (var batch in batches)
        {
            foreach (var field in batch.Schema.FieldsList)
            {
                if (DeclaresColumn(writeSchema, field.Name))
                {
                    ThrowIfUndeclaredNested(field.DataType, FindDeclared(writeSchema.Fields, field.Name)!.Type,
                        field.Name, entryPoint);
                    continue;
                }

                bool looksLikeReadMetadata =
                    field.Name.StartsWith(DeltaMetadataColumns.DefaultPrefix, StringComparison.Ordinal)
                    || string.Equals(field.Name, TransientRowAddress.ColumnName, StringComparison.Ordinal);

                throw new ArgumentException(
                    $"{entryPoint}: the batch has a column '{field.Name}' that the table does not declare. "
                    + "It would be written into the data file as a column of its own, where a Delta reader — "
                    + "projecting by the table schema — would never show it: silent bytes in every file. "
                    + (looksLikeReadMetadata
                        ? "This is a READ's metadata column, not one of yours; build the batch to the table's "
                          + "schema rather than forwarding a read's batch. "
                        : "Drop it from the batch, or ALTER the table to declare it. ")
                    + "The table declares: "
                    + string.Join(", ", writeSchema.Fields.Select(f => "'" + f.Name + "'")) + ".",
                    nameof(batches));
            }
        }
    }

    /// <summary>
    /// Refuses a batch column whose Arrow type does not map onto the Delta type the table declares for it.
    /// <see cref="ThrowIfUndeclaredColumns"/> checks names only, and nothing downstream compares types: the
    /// parquet writer writes whatever the batch holds, so an Int32 column under a declared <c>string</c>, or
    /// a FixedSizeBinary under a declared <c>decimal</c>, became a data file contradicting its own table.
    /// </summary>
    /// <remarks>
    /// The comparison is on DELTA types, through the same <see cref="SchemaConverter"/> mapping CREATE uses,
    /// so every Arrow type Delta accepts for a column passes (String / LargeString / StringView all map to
    /// <c>string</c>, Decimal32 to Decimal256 of one precision and scale to that decimal, and so on).
    /// Nullability is not compared, and a struct may omit declared children (they read as null), matching
    /// what the write paths already tolerate. Runs after <see cref="SchemaConverter.ThrowIfUnwritableType"/>,
    /// which refuses the types with no mapping at all.
    /// </remarks>
    /// <summary>
    /// True when a host's <see cref="IDataFileWriter"/> writes the data files. The codec seam is VALUE-BLIND
    /// (pinned by <c>CodecSeamValueBlindnessTests</c>): a host that owns the bytes may present its own physical
    /// representation for a declared column, so the library neither converts batches to its canonical Arrow
    /// forms nor checks them against the declared types on that path.
    /// </summary>
    private bool HostOwnsBytes => _options.DataFileWriter is not null;

    /// <summary>The write entry points' conversion. Under a host writer the data columns stay as given, but
    /// the partition columns are still converted: their values become log metadata the library formats,
    /// not bytes the host writes.</summary>
    /// <summary>The identity columns the committing write path fills in, for <see cref="DeltaNotNullEnforcer"/>:
    /// <c>true</c> for GENERATED ALWAYS, whose values replace any the batch carries, <c>false</c> for GENERATED
    /// BY DEFAULT, filled only when the batch omits the column. Null when the table has none.</summary>
    private static Dictionary<string, bool>? IdentitySuppliedByWriter(Schema.StructType schema)
    {
        Dictionary<string, bool>? result = null;
        foreach (var field in schema.Fields)
        {
            if (IdentityColumn.GetConfig(field) is { } config)
                (result ??= new Dictionary<string, bool>(StringComparer.Ordinal))[field.Name] = !config.AllowExplicitInsert;
        }
        return result;
    }

    private IReadOnlyList<RecordBatch> NormalizeUnlessHostOwnsBytes(
        IReadOnlyList<RecordBatch> batches, IReadOnlyList<string> partitionColumns)
    {
        if (!HostOwnsBytes)
            return WriteTypeNormalization.NormalizeAll(batches);
        if (partitionColumns.Count == 0)
            return batches;
        return batches.Select(b => WriteTypeNormalization.NormalizeColumns(b, partitionColumns)).ToList();
    }

    private RecordBatch NormalizeUnlessHostOwnsBytes(RecordBatch batch) =>
        HostOwnsBytes ? batch : WriteTypeNormalization.Normalize(batch);

    internal static void ThrowIfMistypedColumns(
        IReadOnlyList<RecordBatch> batches, Schema.StructType writeSchema, string entryPoint)
    {
        foreach (var batch in batches)
        {
            foreach (var field in batch.Schema.FieldsList)
            {
                var declared = FindDeclared(writeSchema.Fields, field.Name);
                if (declared is null)
                    continue; // ThrowIfUndeclaredColumns' business

                var supplied = SchemaConverter.FromArrowSchema(new Apache.Arrow.Schema([field], null)).Fields[0].Type;
                if (Mismatch(supplied, declared.Type, field.Name) is { } path)
                {
                    throw new ArgumentException(
                        $"{entryPoint}: column '{path}' is declared {Describe(DeclaredAt(declared.Type, path, field.Name))} "
                        + $"but the batch supplies Arrow {TypeAt(field.DataType, path, field.Name)}, which is Delta "
                        + $"{Describe(DeclaredAt(supplied, path, field.Name))}. The data file would contradict the "
                        + "table schema; cast the column to the declared type first.",
                        nameof(batches));
                }
            }
        }
    }

    /// <summary>The declared field a batch name stands for: the one with that logical name, else the one with that
    /// physical name. Logical first, as <c>ColumnMappingRecursive.ToPhysical</c> resolves a write: after a rename,
    /// a column's old physical name can be another column's logical one.</summary>
    internal static StructField? FindDeclared(IReadOnlyList<StructField> fields, string arrowName)
    {
        foreach (var f in fields)
        {
            if (string.Equals(f.Name, arrowName, StringComparison.Ordinal))
                return f;
        }
        foreach (var f in fields)
        {
            if (f.Metadata is { } md
                && md.TryGetValue(ColumnMapping.PhysicalNameKey, out var physical)
                && string.Equals(physical, arrowName, StringComparison.Ordinal))
            {
                return f;
            }
        }
        return null;
    }

    /// <summary>The dotted path of the first place <paramref name="supplied"/> disagrees with
    /// <paramref name="declared"/>, or null when it maps onto it.</summary>
    private static string? Mismatch(DeltaDataType supplied, DeltaDataType declared, string path)
    {
        switch (supplied, declared)
        {
            case (PrimitiveType s, PrimitiveType d):
                return string.Equals(s.TypeName, d.TypeName, StringComparison.Ordinal) ? null : path;
            case (StructType s, StructType d):
                foreach (var child in s.Fields)
                {
                    var match = FindDeclared(d.Fields, child.Name);
                    if (match is null)
                        continue; // an undeclared nested field is not a TYPE question
                    if (Mismatch(child.Type, match.Type, path + "." + child.Name) is { } inner)
                        return inner;
                }
                return null;
            case (ArrayType s, ArrayType d):
                return Mismatch(s.ElementType, d.ElementType, path + ".element");
            case (MapType s, MapType d):
                return Mismatch(s.KeyType, d.KeyType, path + ".key")
                    ?? Mismatch(s.ValueType, d.ValueType, path + ".value");
            default:
                return path;
        }
    }

    private static string[] SegmentsBelow(string path, string root) =>
        path.Length > root.Length ? path.Substring(root.Length + 1).Split('.') : [];

    // For the message: the Delta / Arrow type found at a dotted path (the root segment is the column).
    private static DeltaDataType DeclaredAt(DeltaDataType type, string path, string root)
    {
        foreach (var segment in SegmentsBelow(path, root))
        {
            type = (type, segment) switch
            {
                (StructType st, _) => FindDeclared(st.Fields, segment)?.Type ?? type,
                (ArrayType at, "element") => at.ElementType,
                (MapType mt, "key") => mt.KeyType,
                (MapType mt, "value") => mt.ValueType,
                _ => type,
            };
        }
        return type;
    }

    private static string TypeAt(Apache.Arrow.Types.IArrowType type, string path, string root)
    {
        foreach (var segment in SegmentsBelow(path, root))
        {
            type = (type, segment) switch
            {
                (Apache.Arrow.Types.StructType st, _) =>
                    st.Fields.FirstOrDefault(f => f.Name == segment)?.DataType ?? type,
                (Apache.Arrow.Types.ListType lt, "element") => lt.ValueDataType,
                (Apache.Arrow.Types.MapType mt, "key") => mt.KeyField.DataType,
                (Apache.Arrow.Types.MapType mt, "value") => mt.ValueField.DataType,
                _ => type,
            };
        }
        return type.ToString() ?? type.Name;
    }

    private static string Describe(DeltaDataType type) => type switch
    {
        PrimitiveType p => p.TypeName,
        StructType => "struct",
        ArrayType => "array",
        MapType => "map",
        _ => type.GetType().Name,
    };

    private static void ThrowIfUndeclaredNested(
        Apache.Arrow.Types.IArrowType supplied, DeltaDataType declared, string path, string entryPoint)
    {
        switch (supplied, declared)
        {
            case (Apache.Arrow.Types.StructType st, StructType d):
                foreach (var child in st.Fields)
                {
                    var match = FindDeclared(d.Fields, child.Name)
                        ?? throw new ArgumentException(
                            $"{entryPoint}: the batch has a nested field '{path}.{child.Name}' that the table does "
                            + "not declare. It would be written into the data file, where a Delta reader would never "
                            + "show it. Drop it from the batch, or ALTER the table to declare it. "
                            + $"'{path}' declares: " + string.Join(", ", d.Fields.Select(f => "'" + f.Name + "'")) + ".",
                            "batches");
                    ThrowIfUndeclaredNested(child.DataType, match.Type, path + "." + child.Name, entryPoint);
                }
                break;
            case (Apache.Arrow.Types.ListType lt, ArrayType a):
                ThrowIfUndeclaredNested(lt.ValueDataType, a.ElementType, path + ".element", entryPoint);
                break;
            case (Apache.Arrow.Types.MapType mt, MapType m):
                ThrowIfUndeclaredNested(mt.KeyField.DataType, m.KeyType, path + ".key", entryPoint);
                ThrowIfUndeclaredNested(mt.ValueField.DataType, m.ValueType, path + ".value", entryPoint);
                break;
        }
    }

    /// <summary>True when <paramref name="arrowName"/> names a top-level field of <paramref name="schema"/>,
    /// by its logical name or by its column-mapping physical name — the same either-name rule
    /// <c>ColumnMappingRecursive.FindField</c> applies when renaming.</summary>
    private static bool DeclaresColumn(Schema.StructType schema, string arrowName)
    {
        foreach (var f in schema.Fields)
        {
            if (string.Equals(f.Name, arrowName, StringComparison.Ordinal))
                return true;
            if (f.Metadata is { } md
                && md.TryGetValue(ColumnMapping.PhysicalNameKey, out var physical)
                && string.Equals(physical, arrowName, StringComparison.Ordinal))
            {
                return true;
            }
        }
        return false;
    }

    /// <summary>Returns the batch without <paramref name="name"/>, or unchanged if it has no such column.</summary>
    private static RecordBatch DropColumn(RecordBatch batch, string name)
    {
        var columns = new List<IArrowArray>(batch.ColumnCount);
        var schema = new Apache.Arrow.Schema.Builder();
        for (int i = 0; i < batch.ColumnCount; i++)
        {
            if (string.Equals(batch.Schema.FieldsList[i].Name, name, StringComparison.Ordinal))
                continue;
            columns.Add(batch.Column(i));
            schema.Field(batch.Schema.FieldsList[i]);
        }
        return columns.Count == batch.ColumnCount
            ? batch
            : new RecordBatch(schema.Build(), columns, batch.Length);
    }

    /// <summary>
    /// <paramref name="snapshot"/>'s partition columns, named as <paramref name="schemaOverride"/> names them. A
    /// partition column can be renamed only under column mapping, which keeps its physical name, so each is found in
    /// the override by that. Without an override, or without column mapping, the committed names.
    /// </summary>
    private static IReadOnlyList<string> PartitionColumnsUnder(
        Snapshot.Snapshot snapshot, Schema.StructType? schemaOverride)
    {
        var committed = snapshot.Metadata.PartitionColumns;
        var mode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
        if (schemaOverride is null || committed.Count == 0 || mode == ColumnMappingMode.None)
            return committed;

        var names = new List<string>(committed.Count);
        foreach (string name in committed)
        {
            var field = snapshot.Schema.Fields.FirstOrDefault(f => string.Equals(f.Name, name, StringComparison.Ordinal));
            string? physical = field is null ? null : ColumnMapping.GetPhysicalName(field, mode);
            var renamed = physical is null ? null : schemaOverride.Fields.FirstOrDefault(
                f => string.Equals(ColumnMapping.GetPhysicalName(f, mode), physical, StringComparison.Ordinal));
            names.Add(renamed?.Name ?? name);
        }
        return names;
    }

    /// <summary>
    /// Writes <paramref name="batches"/> to append-shaped parquet data files WITHOUT committing, returning the
    /// descriptors to hand to <see cref="CommitDataFilesAsync"/>. Partition split, recursive column-mapping
    /// physical rename + field-id stamping, the variant logical-type policy, the <see cref="IDataFileWriter"/>
    /// seam and per-file stats all apply; row-tracking <c>baseRowId</c> is NOT materialized into the files (the
    /// commit assigns it, exactly like the streaming writer). Identity columns and IcebergCompat need write-time
    /// per-row processing tied to the commit — callers must check <see cref="SupportsExternalDataFileCommit"/>
    /// first (or pass <paramref name="identityValuesPreGenerated"/> for a table whose identity values were
    /// generated up front via <c>GenerateIdentityValues</c>). The written files are invisible until committed:
    /// not referencing them IS the rollback, and it is atomic and free. To reclaim the BYTES of a write that
    /// will never be committed, call <see cref="DiscardDataFilesAsync"/> — otherwise they wait for VACUUM.
    ///
    /// <para>A batch carrying a column the write schema does not declare is REFUSED, naming it: the file would
    /// carry the column while every Delta read projected it away. Fewer columns than the table is still legal
    /// (an absent column reads as null). See <see cref="ThrowIfUndeclaredColumns"/>.</para>
    /// </summary>
    /// <param name="schemaOverride">A buffered transaction's PENDING (ALTERed) schema — for a
    /// <see cref="DeltaTransaction"/>, the <see cref="DeferredSchemaChange.NewSchema"/> of the change <see cref="DeltaTransaction.StageSchemaChange"/>
    /// returned — the batches carry columns
    /// the committed snapshot doesn't know yet; the pending schema (whose added columns already carry their
    /// column-mapping ids / physical names) drives the physical rename + stats keying, and the paired commit
    /// includes the matching metaData action. A partition column the pending schema renames is split on by its new
    /// name, found by its physical name.</param>
    /// <param name="materializedRowIds">The rows' ORIGINAL stable row ids, flat and aligned with
    /// <paramref name="batches"/> (one entry per row, batches concatenated in order) — for a host's own
    /// copy-on-write rewrite, an UPDATE's post-images most of all, where the rows are MOVED to a new file and
    /// so can no longer be identified by <c>baseRowId + position</c>. Each id is written into the table's
    /// declared materialized row-id column, which a spec reader honors over the add's <c>baseRowId</c>, so a
    /// row keeps its identity across the rewrite. A null entry leaves that row to the default (a genuinely new
    /// row in a mixed batch). The commit VERSION is deliberately not materialized: it should advance to the
    /// rewriting commit, which is exactly what the add's <c>defaultRowCommitVersion</c> already says.
    /// <para>Requires the table to declare <c>delta.rowTracking.materializedRowIdColumnName</c>. The ids ride
    /// the partition split with their rows, and are kept out of the physical rename and the statistics.</para>
    /// </param>
    public async ValueTask<IReadOnlyList<WrittenDataFile>> WriteDataFilesAsync(
        IReadOnlyList<RecordBatch> batches,
        CancellationToken cancellationToken = default,
        Schema.StructType? schemaOverride = null,
        bool identityValuesPreGenerated = false,
        IReadOnlyList<long?>? materializedRowIds = null)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);
        if (IsIcebergCompat)
            throw new NotSupportedException(
                "WriteDataFilesAsync: IcebergCompat tables require the committing write path.");
        if (HasIdentityColumns && !identityValuesPreGenerated)
            throw new NotSupportedException(
                "WriteDataFilesAsync: table has identity columns — generate their values first "
                + "(GenerateIdentityValues) and pass identityValuesPreGenerated, or use the committing write path.");

        var snapshot = CurrentSnapshot;
        var writeSchema = schemaOverride ?? snapshot.Schema;
        if (batches.Any(static b => b.Length > 0))
            CommitSchemaValidation.EnsureNoVoidForDataWrite(writeSchema);
        foreach (var batch in batches)
            ThrowIfDuplicateColumns(batch.Schema, writeSchema, nameof(WriteDataFilesAsync));
        ThrowIfUndeclaredColumns(batches, writeSchema, nameof(WriteDataFilesAsync));
        if (!HostOwnsBytes)
            ThrowIfMistypedColumns(batches, writeSchema, nameof(WriteDataFilesAsync));
        // Same order and rules as the committing write path, which this entry point bypasses: names and types
        // against the caller's batch first, then conversion and the unwritable-type refusal.
        // The partition columns by their names in the schema written under: a staged rename of one (column mapping
        // only) is in the override, not yet in the committed metadata (#1245 review).
        var partitionColumns = PartitionColumnsUnder(snapshot, schemaOverride);
        batches = NormalizeUnlessHostOwnsBytes(batches, partitionColumns);
        foreach (var b in batches)
            SchemaConverter.ThrowIfUnwritableType(b.Schema, convertibleTypesAllowed: HostOwnsBytes);
        // Nullability from the pending schema, but never looser than the committed one: no schema change here
        // relaxes a NOT NULL, so an override that does would only be a way around the checks below.
        var notNullSchema = schemaOverride is null
            ? writeSchema
            : DeltaNotNullEnforcer.NoLooserThan(schemaOverride, snapshot.Schema);
        batches = batches
            .Select(b => Partitioning.PartitionUtils.NormalizePartitionValues(
                b, partitionColumns, notNullSchema, refuseNulls: true))
            .ToList();
        // Not CHECK constraints (the commit seam's caller asserts those), but NOT NULL needs no evaluator and
        // the rows are here (#514). Identity values were generated by the caller, so they are checked as given.
        foreach (var b in batches)
            DeltaNotNullEnforcer.Validate(b, notNullSchema);
        var mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
        var logicalToPhysical = ColumnMapping.BuildLogicalToPhysicalMap(writeSchema, mappingMode);
        var physicalTableFields = PhysicalArrowFields(notNullSchema, mappingMode);
        // The committed properties: a pending schema change's rewrite of delta.dataSkippingStatsColumns is not
        // visible here, so a column renamed in the same transaction may go without statistics until the next
        // write, which is never wrong.
        var statsSelection = StatsSelection(writeSchema, snapshot.Metadata);
        var files = new List<WrittenDataFile>();

        string? matRowIdName = null;
        if (materializedRowIds is not null)
        {
            matRowIdName = DeltaLake.RowTracking.RowTrackingConfig
                .TryGetMaterializedColumnNames(snapshot.Metadata.Configuration).RowIdColumnName;
            if (matRowIdName is null)
            {
                throw new InvalidOperationException(
                    "materializedRowIds: the table does not declare "
                    + "'delta.rowTracking.materializedRowIdColumnName', so there is no column to write the ids "
                    + "into and a spec reader would derive them from baseRowId + position instead. Enable row "
                    + "tracking at create time.");
            }
            long totalRows = 0;
            foreach (var b in batches)
                totalRows += b.Length;
            if (materializedRowIds.Count != totalRows)
            {
                throw new ArgumentException(
                    "materializedRowIds must carry one entry per row across all batches: got "
                    + $"{materializedRowIds.Count} for {totalRows} rows.", nameof(materializedRowIds));
            }
        }

        // Each partition's rows, in input order, gathered before anything is written, so a partition goes to as
        // few files as the target size allows (#559).
        var groups = new PartitionGroups(partitionColumns);
        int rowIdOffset = 0;
        foreach (var batch in batches)
        {
            if (batch.Length == 0)
                continue;

            // Carry the ids as an ordinary column THROUGH the partition split, so each row keeps its own id
            // across the regrouping — the split gathers rows by partition, and a flat side-list would no
            // longer line up. Stripped again below, before anything that reads the batch as table data.
            var splitInput = batch;
            if (materializedRowIds is not null)
            {
                var rideAlong = new Int64ArrayWriter(batch.Length);
                for (int i = 0; i < batch.Length; i++)
                {
                    long? id = materializedRowIds[rowIdOffset + i];
                    if (id is null)
                        rideAlong.AppendNull();
                    else
                        rideAlong.Append(id.Value);
                }
                splitInput = RowTracking.RowTrackingWriter.AddRowIdColumn(
                    batch, rideAlong.Build(), RowIdRideAlongColumn, nullable: true);
            }
            rowIdOffset += batch.Length;

            foreach (var (partValues, splitBatch) in Partitioning.PartitionUtils.SplitByPartition(splitInput, partitionColumns))
            {
                if (splitBatch.Length > 0)
                    groups.Add(partValues, splitBatch);
            }
        }

        foreach (var group in groups)
        {
            var partValues = group.PartitionValues;

            // partitionValues keyed by the PHYSICAL column name under mapping (the spec convention).
            var trackedPartValues = partValues;
            if (mappingMode != ColumnMappingMode.None && partValues.Count > 0)
            {
                trackedPartValues = new Dictionary<string, string>(partValues.Count);
                foreach (var kv in partValues)
                {
                    trackedPartValues[logicalToPhysical.TryGetValue(kv.Key, out var p) ? p : kv.Key] = kv.Value;
                }
            }

            IReadOnlyList<RolledDataFile> rolled;
            await using (var writer = new RollingDataFileWriter(
                _fs, _options.DataFileWriter, DataFileWriteOptions(writeSchema, mappingMode, snapshot), _options.TargetFileSize,
                BuildPartitionPath(trackedPartValues), written: null, _options.CollectStats, statsSelection,
                VariantShreddingConfig.AllowsShreddedWrites(snapshot.Protocol, snapshot.Metadata.Configuration),
                Schema.IcebergCompat.RowTrackingFieldIds(snapshot.Metadata.Configuration)))
            {
                foreach (var splitBatch in group.Batches)
                {
                    var dataBatch = splitBatch;
                    Int64Array? rideAlongIds = null;
                    if (materializedRowIds is not null)
                    {
                        rideAlongIds = (Int64Array)splitBatch.Column(RowIdRideAlongColumn);
                        dataBatch = DropColumn(splitBatch, RowIdRideAlongColumn);
                    }

                    // Rename logical columns to physical names + stamp field ids at every nesting level. Stats are
                    // collected over this batch, keyed PHYSICAL at every level, matching spec readers.
                    // Nullability from the pending schema's NOT NULL rules, as on the committing path (#651).
                    var physicalBatch = TableNullability.Apply(
                        ColumnMappingRecursive.ToPhysical(dataBatch, writeSchema, mappingMode),
                        physicalTableFields);

                    // Same variant logical-type policy as the committing write path (Spark 4.0.x tables drop the
                    // annotation; the read path recovers the type from the Delta schema).
                    var writeBatch = _options.EmitVariantLogicalType
                        ? physicalBatch
                        : VariantColumnCoercion.StripAnnotation(physicalBatch);

                    // The materialized ids go back on AFTER the physical rename — the column's name comes from
                    // table metadata and is already physical, so passing it through the mapping would rename it.
                    if (rideAlongIds is not null)
                    {
                        writeBatch = RowTracking.RowTrackingWriter.AddRowIdColumn(
                            writeBatch, rideAlongIds, matRowIdName!, nullable: true);
                    }

                    await writer.AddAsync(writeBatch, physicalBatch, cancellationToken).ConfigureAwait(false);
                }

                rolled = await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
            }

            foreach (var file in rolled)
            {
                files.Add(new WrittenDataFile(
                    file.FileName, file.Size, file.Rows,
                    trackedPartValues.Count > 0 ? trackedPartValues : null, file.Stats));
            }
        }

        return files;
    }

    /// <summary>
    /// Deletes files written for a commit that will NEVER be made — the explicit counterpart of
    /// <see cref="CommitDataFilesAsync"/>, for a host abandoning a buffered transaction.
    ///
    /// <para>Not committing IS the rollback, and always was: a file no version references changes nothing a
    /// reader can see. This is only about reclaiming the bytes. Without it the sole reclamation path is
    /// VACUUM, which waits out <c>delta.deletedFileRetentionDuration</c> — so a host that KNOWS immediately
    /// (a validation failure downstream, a user cancelling a multi-statement transaction, a crash-loop that
    /// re-writes the batch on every restart) had no way to say so, though it holds the paths.</para>
    ///
    /// <para>Best-effort and quiet, like <see cref="DeltaTransaction.AbortAsync"/>: a delete that fails is
    /// swallowed rather than allowed to mask whatever prompted the discard, and a file already gone is not an
    /// error. Ignoring this method entirely stays valid — VACUUM still collects what it always did.</para>
    ///
    /// <para><b>The library cannot infer abandonment here</b>, which is why this is a verb rather than
    /// automatic. <see cref="WriteDataFilesAsync"/> hands back a plain list and keeps no handle, deliberately:
    /// the files are meant to outlive the call and may be committed by a later, unrelated one. Only the host
    /// knows the commit is not coming.</para>
    /// </summary>
    /// <param name="files">The files to delete, as <see cref="WriteDataFilesAsync"/> returned them (or as the
    /// host's own writer describes what it wrote). Only <see cref="WrittenDataFile.RelativePath"/> is read.</param>
    /// <exception cref="ArgumentException">One of the files is REFERENCED by the table's current version — it
    /// is live data, and deleting it would leave an <c>add</c> pointing at nothing. Checked against a freshly
    /// read version, not this handle's cached one, because the commit that referenced them may have come from
    /// another handle. Nothing is deleted when this throws: validate-then-apply, so a list containing one
    /// committed file does not half-delete the rest.</exception>
    public async ValueTask DiscardDataFilesAsync(
        IReadOnlyList<WrittenDataFile> files, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (files is null)
            throw new ArgumentNullException(nameof(files));
        if (files.Count == 0)
            return;

        // The guard this method exists to be safe without. Every other cleanup path in the library deletes by
        // PROVENANCE — it deletes what its own writers just created — but here the caller supplies the list,
        // and a host that passes a committed file would destroy live data with one call. So the paths are
        // checked against the log instead. Read fresh rather than trusting CurrentSnapshot: these files are
        // uncommitted precisely until someone commits them, and that someone may be another handle.
        // From the latest checkpoint where log cleanup removed commits after this handle's version (#697): the
        // active files are what matter here, and the checkpoint has them.
        var latest = await SnapshotBuilder.UpdateOrRebuildAsync(CurrentSnapshot, _log, _checkpointReader, cancellationToken)
            .ConfigureAwait(false);
        // Deliberately NOT assigned to _currentSnapshot: discarding files is not a reason to move a snapshot
        // the caller may be planning against.
        var active = new HashSet<string>(_locator.PathComparer);
        foreach (var add in latest.ActiveFiles.Values)
        {
            // add.path is URL-encoded, and may be an absolute location: one inside the table is compared by its path
            // under the root, and one outside cannot be a file of this table's. Where the table is unknown, an
            // absolute path cannot be placed, and this throws rather than let a live file be discarded.
            if (_locator.TableRelativePath(add.Path) is { } inTable)
                active.Add(inTable);
        }

        var ledger = new WrittenFileLedger();
        foreach (var f in files)
        {
            if (active.Contains(f.RelativePath))
            {
                throw new ArgumentException(
                    $"'{f.RelativePath}' is an active file at version {latest.Version} — it has been "
                    + "committed, so it is the table's data and not a discardable buffered write. Deleting it "
                    + "would leave an add action naming a file that does not exist. Nothing was deleted.",
                    nameof(files));
            }
            // WrittenDataFile.RelativePath is the DECODED on-disk path (add.path is the encoded form of it),
            // which is exactly what the filesystem takes — so it is recorded as-is, not via RecordEncoded.
            ledger.Record(f.RelativePath);
        }

        await DeleteWrittenFilesAsync(ledger, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Commits externally-written <paramref name="files"/> to the Delta log — optionally FUSED with
    /// <paramref name="extraActions"/> (a buffered transaction's deletion-vector remove/add pairs, or a schema
    /// metaData change) — as ONE atomic version. Append-shaped by default (<paramref name="mode"/>
    /// <see cref="DeltaWriteMode.Append"/>); a full <see cref="DeltaWriteMode.Overwrite"/> removes every active
    /// file, and <paramref name="dynamicPartitionOverwrite"/> removes only the active files in partitions the
    /// written files touch. Row-tracking <c>baseRowId</c> / <c>defaultRowCommitVersion</c> + the high-water-mark
    /// domain are assigned here.
    ///
    /// <para>A call that would commit NOTHING — no files, no <paramref name="extraActions"/>, and no removes
    /// to derive — commits nothing and returns the current version rather than minting an empty one. Same
    /// rule as every other commit path here.</para>
    /// </summary>
    /// <returns>The version the commit landed at, which after rebasing past a concurrent commit is not
    /// necessarily the read version + 1.</returns>
    /// <param name="expectedVersion">When set, the commit ABORTS (first-committer-wins) if the table has moved off
    /// this version — the caller's snapshot-coupled <paramref name="extraActions"/> (deletion-vector ordinals /
    /// positions computed against it) would be invalidated by a concurrent commit. When null, an append rebases
    /// past a non-conflicting concurrent commit (bounded retry), reusing the already-written files as-is.</param>
    /// <param name="constraintsEnforcedByCaller">
    /// Declares that the caller has already enforced the table's CHECK constraints, invariants and generated
    /// columns over the rows in <paramref name="files"/>. This seam is handed finished files, so nothing here
    /// can check them — the flag is an assertion, and a false one commits rows every later reader will trust,
    /// which is why it is spelled as a claim rather than as a way to skip validation. Left false, a table
    /// declaring any of those is refused, and <see cref="SupportsExternalDataFileCommit"/> reports false for it.
    /// </param>
    /// <param name="dataChange">False for a REWRITE commit (compaction / clustering OPTIMIZE): removes and adds
    /// carry <c>dataChange=false</c> — CDF readers exclude the commit, concurrent readers' dataChange checks
    /// ignore it, and (per the spec) it is legal on an <c>appendOnly</c> table. Every add and remove in one
    /// commit must carry the same value (#1201), the removes this call derives included, so
    /// <paramref name="extraActions"/> holding an add or remove with the other value are refused with
    /// <see cref="DeltaErrorCodes.MixedDataChange"/>.</param>
    /// <param name="clusteringProvider">Stamped as <c>add.clusteringProvider</c> on every add — a clustering
    /// OPTIMIZE tags its clustered output files.</param>
    /// <param name="deletedPositionsByFileIndex">Rows of a not-yet-committed file (by index into
    /// <paramref name="files"/>) that a buffered transaction deleted AFTER inserting them (same-transaction DML):
    /// the add is born with an inline deletion vector, so the rows never appear in any committed version.</param>
    /// <param name="readDomains"><c>domainMetadata</c> domains the fused <paramref name="extraActions"/> were
    /// validated against — pass a fused <see cref="DeferredSchemaChange"/>'s <see cref="DeferredSchemaChange.ReadDomains"/>
    /// here. A concurrent commit writing one then aborts this one rather than being rebased past: a DROP
    /// COLUMN checked against <c>delta.clustering</c> must not land after a domain-only re-key onto that
    /// column.</param>
    public async ValueTask<long> CommitDataFilesAsync(
        IReadOnlyList<WrittenDataFile> files,
        DeltaWriteMode mode = DeltaWriteMode.Append,
        bool dynamicPartitionOverwrite = false,
        CancellationToken cancellationToken = default,
        IReadOnlyList<DeltaAction>? extraActions = null,
        long? expectedVersion = null,
        string operation = "WRITE",
        bool identityValuesPreGenerated = false,
        IReadOnlyDictionary<int, IReadOnlyCollection<long>>? deletedPositionsByFileIndex = null,
        bool dataChange = true,
        string? clusteringProvider = null,
        bool? isBlindAppend = null,
        bool constraintsEnforcedByCaller = false,
        IReadOnlyCollection<string>? readDomains = null,
        CommitProperties? commitProperties = null)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);
        if (extraActions is not null)
        {
            EnsureUniversalFormatMaintained(extraActions, _options);
            EnsureNoInvalidIsolationLevelIntroduced(CurrentSnapshot, extraActions);
            EnsureNoFeaturePropertiesIntroduced(CurrentSnapshot, extraActions);
        }
        // This seam commits through the committer directly, not CommitOccAsync, so it is checked here, before it
        // writes any deletion vector of its own.
        EnsureNoProtocolDowngrade(CurrentSnapshot, extraActions ?? []);
        CommitSchemaValidation.EnsureNoVoidPartitionIntroduced(
            CurrentSnapshot.Schema, CurrentSnapshot.Metadata.PartitionColumns, extraActions ?? []);
        EnsureIcebergCompatHolds(CurrentSnapshot, extraActions ?? []);
        if (files.Count > 0 || extraActions?.Any(static a => a is CdcFile) == true)
        {
            // Against the schema this commit publishes, as Kernel checks its adds. A fused change file is held to it
            // too: a reader would take it as all the commit's changes.
            CommitSchemaValidation.EnsureNoVoidForDataWrite(
                extraActions?.OfType<MetadataAction>().LastOrDefault() is { } staged
                    ? DeltaSchemaSerializer.Parse(staged.SchemaString)
                    : CurrentSnapshot.Schema);
        }
        // A dynamic partition overwrite removes files, so it is NOT an append for appendOnly enforcement.
        // extraActions (a buffered transaction's deletion-vector remove/add pairs) likewise make this a
        // non-append. A dataChange=false rewrite (compaction) is append-LEGAL: appendOnly forbids removing
        // ROWS, not reorganizing files.
        bool appendShaped = (mode == DeltaWriteMode.Append && !dynamicPartitionOverwrite &&
                             extraActions is not { Count: > 0 }) || !dataChange;
        // This seam receives finished files, so there are no rows to check. The caller can still
        // commit a constrained table by declaring it enforced the rules itself — an assertion,
        // deliberately spelled as one, because nothing here can verify it and a wrong claim
        // poisons the table for every later reader.
        HonorWriterFeatures(
            CurrentSnapshot,
            appendShaped,
            constraintsEnforcedByCaller
                ? WriteTimeExpressionHandling.AssertedByCaller
                : WriteTimeExpressionHandling.Refuse);
        if (deletedPositionsByFileIndex is not null && deletedPositionsByFileIndex.Values.Any(p => p.Count > 0))
            EnsureDeletionVectorsEnabled(
                CurrentSnapshot, "Committing born-deleted rows", WithoutBornDeletedAlternative);

        if (dynamicPartitionOverwrite)
        {
            if (mode != DeltaWriteMode.Append)
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.InvalidWriteMode,
                    "Dynamic partition overwrite is append-shaped (a full Overwrite already removes everything).");
            if (CurrentSnapshot.Metadata.PartitionColumns.Count == 0)
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.InvalidWriteMode,
                    "Dynamic partition overwrite requires a partitioned table (the table has no partition columns).");
        }

        // Reject configurations that require write-time per-row processing the external writer did not do (the
        // caller should have checked SupportsExternalDataFileCommit first). Only relevant when data FILES are
        // being committed — a deletion-vector-only or metadata-only fused flush (extraActions, no files) involves
        // no write-time processing.
        var cfg = CurrentSnapshot.Metadata.Configuration;
        if (files.Count > 0 && RequiresOwnWriterForPerRowProcessing
            && !(identityValuesPreGenerated && !IsIcebergCompat))
            throw new NotSupportedException(
                "CommitDataFilesAsync: table has identity columns or IcebergCompat — "
                + "these require engineered-wood's own writer.");

        // Against the protocol this commit PUBLISHES: a protocol upgrade fused in through extraActions that adds
        // rowTracking obliges these adds to carry row ids, as Spark assigns them with the transaction's new protocol.
        bool assignRowIds = DeltaLake.RowTracking.RowTrackingConfig.IsSupported(
            extraActions?.OfType<ProtocolAction>().LastOrDefault() ?? CurrentSnapshot.Protocol);

        // Buffered-transaction commit: the caller's extraActions are snapshot-coupled (deletion-vector
        // ordinals/positions computed against expectedVersion), so a concurrent commit invalidates them —
        // conflict-ABORT instead of the append retry (first-committer-wins snapshot isolation).
        if (expectedVersion is { } expected && CurrentSnapshot.Version != expected)
        {
            throw new DeltaConflictException(
                DeltaTableErrorCodes.StaleTransactionSnapshot,
                $"Transaction conflict: the table moved from version {expected} to {CurrentSnapshot.Version} "
                + "while the transaction was open — the buffered changes were rolled back; retry the "
                + "transaction.");
        }

        var baseSnapshot = CurrentSnapshot;
        // A data file added with dataChange=true changes data whatever else the commit holds, so its level is
        // resolved BEFORE any inline-deleted file's deletion vector is written: an unparseable
        // delta.isolationLevel is then refused with nothing written. The decision below, from the built
        // actions, still covers the file-less overwrite.
        if (dataChange && files.Count > 0)
            ResolveIsolation(baseSnapshot);

        // Every file's stats before any deletion vector is written: a refusal part-way would orphan one.
        // The variant bounds are added from each footer here, once, rather than in BuildActionsAsync: a rebase
        // re-derives the actions, and the file it would read again has not changed (#693).
        var statsByIndex = new string[files.Count];
        for (int fi = 0; fi < files.Count; fi++)
        {
            statsByIndex[fi] = await StatsWithFooterVariantBoundsAsync(
                baseSnapshot, files[fi], StatsCarryingCount(files[fi]), cancellationToken).ConfigureAwait(false);
        }

        // deletedPositionsByFileIndex: rows of a not-yet-committed file that a buffered transaction deleted
        // after inserting them (same-transaction DML) — the add is born with a deletion vector, so the rows
        // never appear in any committed version. The vector depends only on positions within that file, never
        // on the snapshot, so it is written ONCE, here, and every attempt reuses it: written per attempt, each
        // rebase minted a fresh .bin and orphaned the last (#493).
        var bornDeleted = new DeletionVector?[files.Count];

        return await CollectOnFailureAsync(async written =>
        {
            if (deletedPositionsByFileIndex is not null)
            {
                var dvWriter = NewDeletionVectorWriter();
                for (int fi = 0; fi < files.Count; fi++)
                {
                    if (!deletedPositionsByFileIndex.TryGetValue(fi, out var deletedPositions)
                        || deletedPositions.Count == 0)
                        continue;
                    var dv = await dvWriter.CreateAsync(deletedPositions, cancellationToken)
                        .ConfigureAwait(false);
                    // Uncommitted until the log says otherwise: collected if the commit does not land.
                    written.RecordDeletionVector(dv);
                    bornDeleted[fi] = dv;
                }
            }

            var initialActions = await BuildActionsAsync(baseSnapshot, cancellationToken).ConfigureAwait(false);
            var result = await _committer.CommitAsync(
                new LogCommitRequest
                {
                    BaseSnapshot = baseSnapshot,
                    Actions = initialActions,
                    Operation = operation,
                    // From the built actions: an Overwrite's removes are derived there, so a file-less overwrite
                    // changes data, and a compaction or metadata-only flush does not. The read set below is blind or
                    // domains-only, so the level cannot change this verdict; resolving it is what refuses an
                    // unparseable delta.isolationLevel here as everywhere else.
                    Isolation = IsolationFor(baseSnapshot, initialActions),
                    // The actions are a FUNCTION of the snapshot — an Overwrite's removes name its active set,
                    // and a row-tracking baseRowId is drawn from its high-water mark — so a collision re-derives
                    // them against the version that landed instead of re-committing a stale set. The data files
                    // themselves are reused as-is: they were written before any of this and are still fine.
                    Rebase = new RecomputeRebaseHandler(BuildActionsAsync),
                    // A snapshot-coupled commit gets ONE attempt: its extraActions were computed against
                    // expectedVersion, so there is no version but that one they are correct at. The collision
                    // then propagates unexamined, which is the answer the caller is waiting for.
                    MaxAttempts = expectedVersion is null ? 16 : 1,
                    // Reads nothing and (as far as the checker is concerned) removes nothing: the recompute above
                    // re-derives the Overwrite removes from the newest active set, so there is no stale remove
                    // for the delete/delete rule to catch. What the checker DOES contribute here is the
                    // metadata/protocol rule — this path used to retry straight through a concurrent schema
                    // change and commit files against a schema that had moved, while the Arrow append path
                    // (CommitWriteAsync, same blind read-set) aborted. They now agree.
                    //
                    // NOTE: if a host turns out to depend on the old permissiveness — a producer appending
                    // through this while another process edits table properties will now see conflicts it did
                    // not before — the fix is a public opt-out on the request rather than a quiet revert here.
                    // That reopens a real hole, so it should be asked for rather than offered.
                    //
                    // The one thing it can be told: domains a fused schema change was validated against.
                    Reads = readDomains is { Count: > 0 }
                        ? new ReadSet { Domains = new HashSet<string>(readDomains, StringComparer.Ordinal) }
                        : ReadSet.Blind,
                    // The caller's own claim about what it read, passed through verbatim. ⚠ NOT derived from
                    // Reads above: that is Blind here (bar declared domains) because this method cannot see a scan, which
                    // is precisely why the claim has to come from the caller. See LogCommitRequest.IsBlindAppend.
                    IsBlindAppend = isBlindAppend,
                    CommitProperties = commitProperties,
                    // The vectors above are table data from this instant: a throw from post-commit work must
                    // not collect them.
                    OnCommitDurable = written.Clear,
                    // Nor may a commit that may have landed (#1178).
                    OnCommitOutcomeUnknown = written.Clear,
                },
                cancellationToken).ConfigureAwait(false);

            _currentSnapshot = result.Snapshot;
            return result.Version;
        }, cancellationToken).ConfigureAwait(false);

        // The commit's actions, derived from whichever version they are about to land on. Called once up
        // front and again per collision — see RecomputeRebaseHandler for what that demands of it.
        ValueTask<IReadOnlyList<DeltaAction>> BuildActionsAsync(
            Snapshot.Snapshot snapshot, CancellationToken ct)
        {
            var actions = new List<DeltaAction>();
            long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // Overwrite: remove every currently-active file (full replace; STATIC partition-scoped overwrite is
            // not handled here — the caller keeps replace_where on the batch path). DYNAMIC partition overwrite:
            // remove only the active files whose partition matches one of the written files' partitions.
            if (mode == DeltaWriteMode.Overwrite)
            {
                foreach (var existingFile in snapshot.ActiveFiles.Values)
                {
                    actions.Add(new RemoveFile
                    {
                        Path = existingFile.Path,
                        DeletionTimestamp = now,
                        DataChange = dataChange,
                        ExtendedFileMetadata = true,
                        PartitionValues = existingFile.PartitionValues,
                        Size = existingFile.Size,
                        DeletionVector = existingFile.DeletionVector,
                        BaseRowId = existingFile.BaseRowId,
                        DefaultRowCommitVersion = existingFile.DefaultRowCommitVersion,
                    });
                }
            }
            else if (dynamicPartitionOverwrite)
            {
                var logicalToPhysical = ColumnMapping.BuildLogicalToPhysicalMap(
                    snapshot.Schema, ColumnMapping.GetMode(snapshot.Metadata.Configuration));
                var touched = new HashSet<string>(StringComparer.Ordinal);
                foreach (var f in files)
                {
                    // An empty map is this engine's NULL partition, not "no partition".
                    if (f.PartitionValues is { } pv)
                        touched.Add(CanonicalPartitionKey(
                            pv, snapshot.Metadata.PartitionColumns, logicalToPhysical, snapshot.Schema));
                }
                foreach (var existingFile in snapshot.ActiveFiles.Values)
                {
                    if (!touched.Contains(CanonicalPartitionKey(
                        existingFile.PartitionValues, snapshot.Metadata.PartitionColumns, logicalToPhysical,
                        snapshot.Schema)))
                        continue;
                    actions.Add(new RemoveFile
                    {
                        Path = existingFile.Path,
                        DeletionTimestamp = now,
                        // The adds' value, as the full overwrite's removes: one commit carries one (#1201).
                        DataChange = dataChange,
                        ExtendedFileMetadata = true,
                        PartitionValues = existingFile.PartitionValues,
                        Size = existingFile.Size,
                        DeletionVector = existingFile.DeletionVector,
                        BaseRowId = existingFile.BaseRowId,
                        DefaultRowCommitVersion = existingFile.DefaultRowCommitVersion,
                    });
                }
            }

            long nextRowId = assignRowIds ? snapshot.RowIdHighWaterMark : 0;
            long newVersion = snapshot.Version + 1;
            for (int fi = 0; fi < files.Count; fi++)
            {
                var f = files[fi];
                // A born-deleted file's stats stay physical-row stats, marked tightBounds=false per the spec
                // (loose supersets).
                DeletionVector? dv = bornDeleted[fi];
                string? stats = dv is null ? statsByIndex[fi] : StatsWithLooseBounds(statsByIndex[fi]);
                long fileBaseRowId = nextRowId;
                actions.Add(new AddFile
                {
                    Path = DeltaPath.Encode(f.RelativePath),
                    PartitionValues = f.PartitionValues ?? new Dictionary<string, string>(),
                    Size = f.SizeBytes,
                    ModificationTime = now,
                    DataChange = dataChange,
                    // numRecords is REQUIRED (row-tracking high-water mark = baseRowId + numRecords); a caller
                    // with full stats passes StatsJson, else we emit the minimal numRecords-only stats.
                    Stats = stats,
                    BaseRowId = assignRowIds ? fileBaseRowId : null,
                    DefaultRowCommitVersion = assignRowIds ? newVersion : null,
                    DeletionVector = dv,
                    ClusteringProvider = clusteringProvider,
                    Tags = f.Tags,
                });
                if (assignRowIds)
                    nextRowId += f.NumRecords;
            }

            if (assignRowIds && nextRowId > snapshot.RowIdHighWaterMark)
            {
                actions.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(nextRowId));
            }

            // A buffered transaction's deletion-vector remove/add pairs (or a schema metaData change) join the
            // SAME commit (atomic DML + append flush).
            if (extraActions is { Count: > 0 })
                actions.AddRange(extraActions);

            // Nothing here awaits now: the only write it did, the born-deleted vector, moved ahead of the loop.
            return new ValueTask<IReadOnlyList<DeltaAction>>(actions);
        }
    }

    /// <summary>
    /// Rewrites a stats JSON object with <c>tightBounds=false</c>. Applied wherever a deletion vector is
    /// ATTACHED: the file's min/max then describe rows the vector removed, so they are loose supersets
    /// rather than values still present. Absent means <c>true</c> per the spec, so leaving it off asserts
    /// bounds that the vector has just invalidated — harmless for skipping, which only needs a superset,
    /// but wrong for a reader answering MIN/MAX/COUNT from statistics alone.
    /// </summary>
    /// <remarks>
    /// Only the flag needs writing. Delta additionally rewrites <c>nullCount</c> into its tri-state wide
    /// form, because its tight-state counts are LOGICAL; EW collects statistics over the physical rows
    /// when the file is written and never recomputes them, so an all-null column's count already equals
    /// the physical <c>numRecords</c> that the wide reading tests against.
    /// </remarks>
    /// <summary>
    /// <see cref="StatsWithLooseBounds(string?)"/> for a file re-added under a deletion vector whose physical row count
    /// the caller knows: the protocol requires such a file to carry a correct <c>numRecords</c>, so statistics that
    /// lack one, or a file with none at all, are given <paramref name="physicalRows"/>. A count already there is kept,
    /// unless it is not a count the log could read: a non-negative integer (#820, #825 review).
    /// </summary>
    private static string StatsWithLooseBounds(string? stats, long physicalRows)
    {
        System.Text.Json.JsonDocument? doc = null;
        if (!string.IsNullOrEmpty(stats))
        {
            try
            {
                doc = System.Text.Json.JsonDocument.Parse(stats!);
                if (doc.RootElement.ValueKind != System.Text.Json.JsonValueKind.Object)
                {
                    doc.Dispose();
                    doc = null;
                }
            }
            catch (System.Text.Json.JsonException)
            {
                doc = null; // unreadable statistics are replaced by the count alone
            }
        }

        using (doc)
        {
            using var stream = new MemoryStream();
            using (var writer = new System.Text.Json.Utf8JsonWriter(stream))
            {
                writer.WriteStartObject();
                // Kept only when it reads as the count the log reads (ColumnStats.Parse takes a non-negative Int64):
                // 2.5 or -1 is no count, and is replaced rather than written back beside the new one.
                bool keepCount = doc is not null && doc.RootElement.TryGetProperty("numRecords", out var count)
                    && count.ValueKind == System.Text.Json.JsonValueKind.Number && count.TryGetInt64(out long kept)
                    && kept >= 0;
                if (!keepCount)
                    writer.WriteNumber("numRecords", physicalRows);
                writer.WriteBoolean("tightBounds", false);
                if (doc is not null)
                {
                    foreach (var prop in doc.RootElement.EnumerateObject())
                    {
                        if (prop.NameEquals("tightBounds"))
                            continue;
                        if (prop.NameEquals("numRecords") && !keepCount)
                            continue; // replaced above
                        prop.WriteTo(writer);
                    }
                }
                writer.WriteEndObject();
            }
            return System.Text.Encoding.UTF8.GetString(stream.ToArray());
        }
    }

    /// <summary>
    /// The statistics of <paramref name="file"/>, an existing data file re-added under a new deletion vector: its own,
    /// marked loose (<see cref="StatsWithLooseBounds(string?)"/>), and given its physical row count when they lack
    /// one, since the protocol requires a file with a deletion vector to carry a correct <c>numRecords</c> (#705). The
    /// count comes from the file's footer (or, through the codec seam, which hides it, from reading the file), so a
    /// file whose statistics have it costs nothing more.
    /// </summary>
    /// <remarks>
    /// <para>Null when <paramref name="deleted"/>, the vector the file would be re-added under, hides every row of it:
    /// such a file is removed, not re-added (#737), as Spark removes a file a delete leaves no row of and as this
    /// library's predicate DELETE, UPDATE and MERGE already did. The caller then writes no vector and commits the
    /// <c>remove</c> alone.</para>
    /// <para>Removing a file is the one irreversible answer, so it is never taken on the statistics' word: a count
    /// they understate would drop live rows. Their count only rules a file OUT (a vector that does not cover it
    /// cannot cover more), and a file it does not rule out is counted from its footer before it goes.</para>
    /// </remarks>
    internal async ValueTask<(bool HidesEveryRow, string? Stats)> VectorReAddAsync(
        AddFile file, RoaringPositionBitmap deleted, CancellationToken cancellationToken)
    {
        // A count either copy of the statistics carries is passed on, so the JSON committed gets it even when only
        // the checkpoint's typed copy had it (another writer's stats_parsed with a count, its stats string without).
        long? counted = file.GetNumRecords();
        long rows = counted ?? await PhysicalRowCountAsync(file, cancellationToken).ConfigureAwait(false);
        if (counted is not null && deleted.ContainsRange(0, rows))
            rows = await PhysicalRowCountAsync(file, cancellationToken).ConfigureAwait(false);
        return deleted.ContainsRange(0, rows)
            ? (true, null)
            : (false, StatsWithLooseBounds(file.GetStatsJson(), rows));
    }

    /// <summary>The rows <paramref name="file"/> holds physically, deletion vector or not.</summary>
    private async ValueTask<long> PhysicalRowCountAsync(AddFile file, CancellationToken cancellationToken)
    {
        long rows = 0;
        if (_options.DataFileReader is { } seam)
        {
            string seamPath = _locator.ResolveInTable(file.Path, nameof(DeltaTableOptions.DataFileReader));
            await foreach (var batch in seam.ReadAsync(seamPath, null, cancellationToken).ConfigureAwait(false))
            {
                rows += batch.Length;
                batch.Dispose();
            }
            return rows;
        }

        // The size from the action: no HEAD before the footer, and a wrong one says so (#722).
        var located = _locator.Resolve(file.Path);
        await using var stream = await KnownLengthRandomAccessFile.OpenAsync(
                located.FileSystem, located.Path, file.Size, cancellationToken)
            .ConfigureAwait(false);
        using var reader = new Parquet.ParquetFileReader(stream, ownsFile: false, _dataFileReadOptions);
        var footer = await DataFileFooter.ReadAsync(reader, stream, located.Path, cancellationToken).ConfigureAwait(false);
        foreach (var rowGroup in footer.RowGroups)
            rows += rowGroup.NumRows;
        return rows;
    }

    private static string? StatsWithLooseBounds(string? stats)
    {
        if (string.IsNullOrEmpty(stats))
            return stats;
        try
        {
            using var doc = System.Text.Json.JsonDocument.Parse(stats!);
            using var stream = new MemoryStream();
            using (var writer = new System.Text.Json.Utf8JsonWriter(stream))
            {
                writer.WriteStartObject();
                writer.WriteBoolean("tightBounds", false);
                foreach (var prop in doc.RootElement.EnumerateObject())
                {
                    if (!prop.NameEquals("tightBounds"))
                        prop.WriteTo(writer);
                }
                writer.WriteEndObject();
            }
            return System.Text.Encoding.UTF8.GetString(stream.ToArray());
        }
        catch (System.Text.Json.JsonException)
        {
            return stats;
        }
    }

    /// <summary>
    /// A host file's stats JSON, made to carry its <see cref="WrittenDataFile.NumRecords"/>. Row ids are assigned
    /// from that count, but a later rebase re-sizes them from the committed stats, so stats missing it would leave
    /// the file countless in the log. A count is written in when absent; one that disagrees is refused, since the
    /// two cannot both describe the file.
    /// </summary>
    private static string StatsCarryingCount(WrittenDataFile f)
    {
        string count = f.NumRecords.ToString(System.Globalization.CultureInfo.InvariantCulture);
        if (f.StatsJson is null)
            return NumRecordsOnlyStats(f.NumRecords);

        System.Text.Json.JsonDocument doc;
        try
        {
            doc = System.Text.Json.JsonDocument.Parse(f.StatsJson);
        }
        catch (System.Text.Json.JsonException ex)
        {
            throw new ArgumentException(
                $"The stats JSON for '{f.RelativePath}' does not parse: {ex.Message}", nameof(f), ex);
        }

        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != System.Text.Json.JsonValueKind.Object)
                throw new ArgumentException(
                    $"The stats JSON for '{f.RelativePath}' is not a JSON object.", nameof(f));

            if (root.TryGetProperty("numRecords", out var nr)
                && nr.ValueKind == System.Text.Json.JsonValueKind.Number)
            {
                if (!nr.TryGetInt64(out long stated) || stated != f.NumRecords)
                    throw new ArgumentException(
                        $"The stats JSON for '{f.RelativePath}' says numRecords {nr.GetRawText()}, but the file "
                        + $"is described as holding {count} rows.", nameof(f));
                return f.StatsJson;
            }

            using var stream = new MemoryStream();
            using (var writer = new System.Text.Json.Utf8JsonWriter(stream))
            {
                writer.WriteStartObject();
                writer.WriteNumber("numRecords", f.NumRecords);
                foreach (var prop in root.EnumerateObject())
                {
                    if (!prop.NameEquals("numRecords"))
                        prop.WriteTo(writer);
                }
                writer.WriteEndObject();
            }
            return System.Text.Encoding.UTF8.GetString(stream.ToArray());
        }
    }

    /// <summary>
    /// The stats of a host's file (<see cref="StatsCarryingCount"/>), given the variant <c>minValues</c> /
    /// <c>maxValues</c> the file's footer supports (#693). The bounds come from
    /// <see cref="Stats.VariantFooterStats"/>, the same code the append path uses (#675, #692), so a host does not
    /// have to rebuild delta-spark's rules.
    /// </summary>
    /// <remarks>
    /// <para>The footer is read only when it can add something: the table allows shredding (Delta allows variant
    /// bounds only then), it has a top-level variant column the table's data-skipping properties take stats for,
    /// and the host's stats have no bound for that column. A host's own bound is kept as given. A file with
    /// nothing to add costs no read.</para>
    /// <para>If the footer cannot be read, the stage or commit fails. As in #692, committing with
    /// <c>nullCount</c> only would make the file's bounds, and whether a scan prunes it, depend on a transient
    /// error. Nothing has been written at that point, so the call can be retried.</para>
    /// <para>The table's schema and properties come from <paramref name="snapshot"/>. A variant column that a
    /// schema change in the same commit adds gets no bound.</para>
    /// </remarks>
    private async ValueTask<string> StatsWithFooterVariantBoundsAsync(
        Snapshot.Snapshot snapshot, WrittenDataFile file, string stats, CancellationToken cancellationToken)
    {
        if (!VariantShreddingConfig.AllowsShreddedWrites(snapshot.Protocol, snapshot.Metadata.Configuration))
            return stats;

        var selection = StatsSelection(snapshot.Schema, snapshot.Metadata);
        var mode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
        List<string>? missing = null;
        using (var doc = System.Text.Json.JsonDocument.Parse(stats))
        {
            var root = doc.RootElement;
            foreach (var field in snapshot.Schema.Fields)
            {
                if (field.Type is not Schema.PrimitiveType { TypeName: "variant" })
                    continue;
                string physical = ColumnMapping.GetPhysicalName(field, mode);
                if (!selection.Includes(physical, out _))
                    continue;
                // Either side present means the host supplied the column's bounds: they are left alone.
                if (HasEntry(root, "minValues", physical) || HasEntry(root, "maxValues", physical))
                    continue;
                // A min/max map that is not an object cannot take an entry; leave the stats as the host wrote them.
                if (!ObjectOrAbsent(root, "minValues") || !ObjectOrAbsent(root, "maxValues"))
                    return stats;
                (missing ??= []).Add(physical);
            }
        }
        if (missing is null)
            return stats;

        EngineeredWood.Parquet.Metadata.FileMetaData footer;
        // The size the host reports, which becomes the action's: no HEAD before the footer, and a wrong one is
        // refused here, before it reaches the log (#722).
        await using (var stream = await KnownLengthRandomAccessFile.OpenAsync(
                         _fs, file.RelativePath, file.SizeBytes, cancellationToken).ConfigureAwait(false))
        {
            using var reader = new Parquet.ParquetFileReader(stream, ownsFile: false);
            footer = await DataFileFooter.ReadAsync(reader, stream, file.RelativePath, cancellationToken)
                .ConfigureAwait(false);
        }
        var bounds = Stats.VariantFooterStats.Compute(footer, missing, selection.StringPrefixLength);
        return bounds.Count == 0 ? stats : StatsWithVariantBounds(stats, bounds);

        static bool HasEntry(System.Text.Json.JsonElement root, string map, string column) =>
            root.TryGetProperty(map, out var values)
            && values.ValueKind == System.Text.Json.JsonValueKind.Object
            && values.TryGetProperty(column, out _);

        static bool ObjectOrAbsent(System.Text.Json.JsonElement root, string map) =>
            !root.TryGetProperty(map, out var values) || values.ValueKind == System.Text.Json.JsonValueKind.Object;
    }

    /// <summary><paramref name="stats"/> with <paramref name="bounds"/> added to its <c>minValues</c> /
    /// <c>maxValues</c> (each created when absent). The caller has checked that neither map names these columns
    /// already and that each one present is an object. Every other property is copied unchanged.</summary>
    private static string StatsWithVariantBounds(
        string stats, IReadOnlyDictionary<string, (string Min, string Max)> bounds)
    {
        using var doc = System.Text.Json.JsonDocument.Parse(stats);
        using var stream = new MemoryStream();
        using (var writer = new System.Text.Json.Utf8JsonWriter(stream))
        {
            writer.WriteStartObject();
            bool wroteMin = false, wroteMax = false;
            foreach (var prop in doc.RootElement.EnumerateObject())
            {
                if (prop.NameEquals("minValues"))
                {
                    WriteMap(writer, "minValues", prop.Value, min: true);
                    wroteMin = true;
                }
                else if (prop.NameEquals("maxValues"))
                {
                    WriteMap(writer, "maxValues", prop.Value, min: false);
                    wroteMax = true;
                }
                else
                {
                    prop.WriteTo(writer);
                }
            }
            if (!wroteMin)
                WriteMap(writer, "minValues", existing: null, min: true);
            if (!wroteMax)
                WriteMap(writer, "maxValues", existing: null, min: false);
            writer.WriteEndObject();
        }
        return System.Text.Encoding.UTF8.GetString(stream.ToArray());

        void WriteMap(System.Text.Json.Utf8JsonWriter writer, string name, System.Text.Json.JsonElement? existing, bool min)
        {
            writer.WritePropertyName(name);
            writer.WriteStartObject();
            if (existing is { } values)
            {
                foreach (var entry in values.EnumerateObject())
                    entry.WriteTo(writer);
            }
            foreach (var (column, (lo, hi)) in bounds)
                writer.WriteString(column, min ? lo : hi);
            writer.WriteEndObject();
        }
    }

    /// <summary>
    /// The row count an add's row-id range is sized by. A file without one is refused rather than given an empty
    /// range: the next file's ids would overlap its rows. delta-spark refuses the same file
    /// (<c>DELTA_ROW_ID_ASSIGNMENT_WITHOUT_STATS</c>).
    /// </summary>
    /// <summary>
    /// Gives fresh row ids to every NEW file in <paramref name="actions"/> that has none, and advances the
    /// <c>delta.rowTracking</c> high-water mark past them. Called only when the commit's protocol supports row
    /// tracking, as delta-spark's commit runs <c>RowId.assignFreshRowIds</c> over every action with the
    /// transaction's protocol.
    /// </summary>
    /// <remarks>
    /// <para>EngineeredWood's own writers assign ids while staging, so this normally finds nothing to do. It
    /// catches what they cannot see: a protocol upgrade adding <c>rowTracking</c> staged in the same
    /// transaction (before or after the files), and adds staged raw through
    /// <see cref="DeltaTransaction.StageActions"/>. Assignment starts past both the base snapshot's mark and
    /// every id already staged, so it cannot collide with them; the commit's rebase re-derives all of a new
    /// file's ids against the version it lands on.</para>
    /// <para>A re-add of a file already active at the base keeps what it has: the rebase re-derives only new
    /// files' ids, so ids given to an existing one here could collide after a concurrent commit.</para>
    /// <para>A file without a row count is refused (<see cref="RowCountForRowIds"/>), as delta-spark refuses
    /// one (<c>DELTA_ROW_ID_ASSIGNMENT_WITHOUT_STATS</c>).</para>
    /// </remarks>
    private static IReadOnlyList<DeltaAction> AssignMissingRowIds(
        IReadOnlyList<DeltaAction> actions, Snapshot.Snapshot baseSnapshot)
    {
        bool IsNew(AddFile add) => !baseSnapshot.ActiveFiles.ContainsKey(add.Path);

        if (!actions.Any(a => a is AddFile { BaseRowId: null } add && IsNew(add)))
            return actions;

        long nextRowId = baseSnapshot.RowIdHighWaterMark;
        foreach (var action in actions)
        {
            switch (action)
            {
                // A new file's staged range; an existing file's is already under the base mark. A new one without
                // a row count has no known end to assign past, so it is refused like one being assigned.
                case AddFile { BaseRowId: { } start } add when IsNew(add):
                    nextRowId = Math.Max(nextRowId, start + RowCountForRowIds(add));
                    break;
                case DomainMetadata dm when string.Equals(
                    dm.Domain, DeltaLake.RowTracking.RowTrackingConfig.DomainName, StringComparison.Ordinal):
                    long? staged = DeltaLake.RowTracking.RowTrackingConfig.TryReadHighWaterMark(
                        new Dictionary<string, DomainMetadata> { [dm.Domain] = dm });
                    if (staged is { } mark)
                        nextRowId = Math.Max(nextRowId, mark + 1);
                    break;
            }
        }

        long version = baseSnapshot.Version + 1;
        var result = new List<DeltaAction>(actions.Count + 1);
        foreach (var action in actions)
        {
            switch (action)
            {
                case AddFile { BaseRowId: null } add when IsNew(add):
                    result.Add(add with
                    {
                        BaseRowId = nextRowId,
                        // Filled only when missing: delta-spark's DefaultRowCommitVersion.assignIfMissing keeps
                        // a version the add already carries, independently of assigning it a fresh baseRowId.
                        DefaultRowCommitVersion = add.DefaultRowCommitVersion ?? version,
                    });
                    nextRowId += RowCountForRowIds(add);
                    break;
                case DomainMetadata dm when string.Equals(
                    dm.Domain, DeltaLake.RowTracking.RowTrackingConfig.DomainName, StringComparison.Ordinal):
                    break; // superseded by the mark below, which covers it
                default:
                    result.Add(action);
                    break;
            }
        }
        result.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(nextRowId));
        return result;
    }

    /// <summary>Stats that hold a file's row count and nothing else: <c>{"numRecords":N}</c>.</summary>
    private static string NumRecordsOnlyStats(long rows) =>
        "{\"numRecords\":" + rows.ToString(System.Globalization.CultureInfo.InvariantCulture) + "}";

    private static long RowCountForRowIds(AddFile add) =>
        add.GetNumRecords() ?? throw new InvalidOperationException(
            $"Cannot assign row ids to '{add.Path}': its statistics carry no numRecords. Row tracking needs "
            + "each new file's row count to size its row-id range.");

    // ── Buffered-transaction DML seam ──────────────────────────────────────────────────────────────────
    //
    // The deferred half of a deletion-vector DELETE + the exact-row read-back an UPDATE post-image is built
    // from. Positions and transient rowids are addressed by a file's PATH-SORTED ordinal in the snapshot's
    // active set (OrderedActiveFiles) — stable within one snapshot, which is why a buffered transaction pins the
    // version its ordinals were captured against (atVersion / resolveAgainst) and re-validates before committing.

    // The transient rowid packs (path-sorted file ordinal, absolute in-file position) — see
    // <see cref="TransientRowAddress"/>, which owns the encoding and the public pack/unpack helpers.

    internal static List<Actions.AddFile> OrderedActiveFiles(Snapshot.Snapshot snapshot)
    {
        var files = new List<Actions.AddFile>(snapshot.ActiveFiles.Values);
        files.Sort((a, b) => string.CompareOrdinal(a.Path, b.Path));
        return files;
    }

    /// <summary>
    /// The active set keyed by <c>add.path</c> — what a <see cref="RowSelection"/> speaks.
    /// <see cref="Snapshot.Snapshot.ActiveFiles"/> is NOT this map: it is keyed by the spec's reconciliation
    /// key, <c>(path, deletionVector.uniqueId)</c>, so a file carrying a deletion vector is not found under
    /// its bare path. One path has at most one active entry (a DV swap removes the old key), so this is
    /// well-defined.
    /// </summary>
    internal static Dictionary<string, Actions.AddFile> ActiveFilesByPath(Snapshot.Snapshot snapshot)
    {
        var byPath = new Dictionary<string, Actions.AddFile>(
            snapshot.ActiveFiles.Count, StringComparer.Ordinal);
        foreach (var add in snapshot.ActiveFiles.Values)
            byPath[add.Path] = add;
        return byPath;
    }

    /// <summary>
    /// The preconditions for writing a <c>_change_data</c> file: the table must be writable at its protocol,
    /// have Change Data Feed on (a CDC file on a non-CDF table is dead weight no reader consults), and the
    /// change type must be one the spec defines. Shared by <see cref="WriteChangeDataFileAsync"/> and
    /// <see cref="DeltaTransaction.StageChangeDataAsync"/>.
    /// </summary>
    internal void ValidateChangeDataStageable(Snapshot.Snapshot snapshot, string changeType)
    {
        ValidateWriteSupport(snapshot);
        if (changeType is not (DeltaLake.ChangeDataFeed.CdfConfig.Insert
            or DeltaLake.ChangeDataFeed.CdfConfig.Delete
            or DeltaLake.ChangeDataFeed.CdfConfig.UpdatePreimage
            or DeltaLake.ChangeDataFeed.CdfConfig.UpdatePostimage))
        {
            throw new ArgumentException(
                $"changeType must be one of 'insert', 'delete', 'update_preimage', 'update_postimage' "
                + $"(got '{changeType}').", nameof(changeType));
        }
        if (!DeltaLake.ChangeDataFeed.CdfConfig.IsEnabled(snapshot.Metadata.Configuration))
        {
            throw new InvalidOperationException(
                "Change Data Feed is not enabled on this table — a _change_data file would never be read. "
                + "Create the table with the 'delta.enableChangeDataFeed' property set to 'true'.");
        }
    }

    /// <summary>
    /// The row checks a caller-supplied change batch needs, as a data batch gets them at the write
    /// boundary: no Arrow type without a faithful Delta encoding (a second- or nanosecond-unit timestamp
    /// would read back at the wrong scale), and every column of the type the table declares.
    /// </summary>
    internal static void ValidateChangeDataRows(Snapshot.Snapshot snapshot, RecordBatch rows, string entryPoint)
    {
        // Names and types against the rows as supplied, then conversion — the order of the write paths. CdfWriter
        // writes every column the batch has, so an undeclared one would ride into the change file exactly as it
        // would into a data file.
        ThrowIfUndeclaredColumns([rows], snapshot.Schema, entryPoint);
        ThrowIfMistypedColumns([rows], snapshot.Schema, entryPoint);
        SchemaConverter.ThrowIfUnwritableType(WriteTypeNormalization.Normalize(rows).Schema);
    }

    /// <summary>
    /// The write-boundary checks, applied to what an UPDATE's updater returned. Only the columns it CHANGED
    /// are type-checked: those whose type differs from the batch it was handed, or that it added. A column
    /// passed through keeps whatever form the reader produced — which need not be the declared one (an
    /// INT96 timestamp reads as a naive <c>timestamp[us]</c>, and a host IDataFileReader may hand back any
    /// form) — and was written back in that form before these checks existed, so refusing it would break an
    /// identity UPDATE over data another engine wrote.
    /// </summary>
    private void ThrowIfUpdaterChangedTypes(
        RecordBatch input, RecordBatch output, Schema.StructType schema, string entryPoint = "UPDATE")
    {
        ThrowIfUndeclaredColumns([output], schema, entryPoint);

        var changedFields = new List<Field>();
        var changedColumns = new List<IArrowArray>();
        for (int i = 0; i < output.ColumnCount; i++)
        {
            var field = output.Schema.FieldsList[i];
            int source = input.Schema.GetFieldIndex(field.Name);
            if (source >= 0 && SameDeltaType(input.Schema.FieldsList[source].DataType, field.DataType))
                continue;
            changedFields.Add(field);
            changedColumns.Add(output.Column(i));
        }
        if (changedFields.Count == 0)
            return;

        var changed = new RecordBatch(new Apache.Arrow.Schema(changedFields, null), changedColumns, output.Length);
        if (!HostOwnsBytes)
            ThrowIfMistypedColumns([changed], schema, entryPoint);
        var normalized = HostOwnsBytes ? changed : WriteTypeNormalization.Normalize(changed);
        SchemaConverter.ThrowIfUnwritableType(normalized.Schema, convertibleTypesAllowed: HostOwnsBytes);
    }

    /// <summary>
    /// Refuses a rewritten batch whose partition column no longer maps onto the type the table declares. Its values
    /// become log metadata this library formats, and an UPDATE that changes them moves the row (#519), so the check
    /// holds under a host writer too, unlike the data columns': an integer partition handed back as the string
    /// <c>"abc"</c> committed <c>n: "abc"</c>, which no read can parse.
    /// </summary>
    private static void ThrowIfPartitionColumnsRetyped(
        RecordBatch rewritten, Snapshot.Snapshot snapshot, string entryPoint)
    {
        var fields = new List<Field>();
        var columns = new List<IArrowArray>();
        foreach (string column in snapshot.Metadata.PartitionColumns)
        {
            int index = rewritten.Schema.GetFieldIndex(column);
            if (index < 0)
                continue;
            fields.Add(rewritten.Schema.FieldsList[index]);
            columns.Add(rewritten.Column(index));
        }
        if (fields.Count > 0)
        {
            ThrowIfMistypedColumns(
                [new RecordBatch(new Apache.Arrow.Schema(fields, null), columns, rewritten.Length)],
                snapshot.Schema, entryPoint);
        }
    }

    /// <summary>
    /// The columns of <paramref name="schema"/> named as a physical batch names them, at every depth, for
    /// <see cref="TableNullability"/>.
    /// </summary>
    private static IReadOnlyList<Field> PhysicalArrowFields(Schema.StructType schema, ColumnMappingMode mappingMode) =>
        SchemaConverter.ToArrowSchema(ColumnMapping.ToPhysicalSchema(schema, mappingMode)).FieldsList;

    /// <summary>
    /// Refuses an UPDATE whose updater changed an identity column's value in any matched row, as Spark refuses
    /// <c>UPDATE t SET id = …</c> (<see cref="DeltaTableErrorCodes.IdentityColumnUpdateNotSupported"/>). The table's
    /// high-water mark does not move with the new value, so a later insert would issue it again (#654).
    /// </summary>
    /// <remarks>
    /// The updater returns whole rows, so there is no SET list to inspect: each row's identity value is compared with
    /// its pre-image instead. A row whose value is unchanged passes, so this allows <c>SET id = id</c>, which Spark's
    /// analyzer refuses. Leaving the column out of the returned batch makes it NULL, which changes it unless it
    /// already was (a GENERATED BY DEFAULT column can hold an explicit NULL). A value is read through run-end and
    /// dictionary encoding, which a host reader may hand back, so an unchanged column passes in any of them.
    /// </remarks>
    private static void ThrowIfUpdaterChangedIdentity(RecordBatch input, RecordBatch output, Schema.StructType schema)
    {
        foreach (var field in schema.Fields)
        {
            if (IdentityColumn.GetConfig(field) is null)
                continue;

            int before = input.Schema.GetFieldIndex(field.Name);
            int after = output.Schema.GetFieldIndex(field.Name);
            if (before < 0)
                continue;   // not read, so nothing to compare against; the write path judges the column as supplied
            if (!SameIntegerValues(input.Column(before), after < 0 ? null : output.Column(after)))
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.IdentityColumnUpdateNotSupported,
                    $"UPDATE on IDENTITY column {field.Name} is not supported: the updater changed its value. The "
                    + "table assigns identity values, and the next insert would issue the new one again. Return the "
                    + "matched rows with the column unchanged.");
            }
        }
    }

    /// <summary>Whether two integer arrays of one length hold the same values, NULLs included; a null
    /// <paramref name="b"/> stands for all NULL. Plain, run-end encoded and dictionary-encoded integers are read by
    /// value; any other array type is reported as different, unless the two are one instance.</summary>
    private static bool SameIntegerValues(IArrowArray a, IArrowArray? b)
    {
        if (ReferenceEquals(a, b))
            return true;
        if (b is not null && a.Length != b.Length)
            return false;
        for (int i = 0; i < a.Length; i++)
        {
            if (IntegerAt(a, i, out long x) is not { } hasA)
                return false;
            long y = 0;
            bool? hasB = b is null ? false : IntegerAt(b, i, out y);
            if (hasB is null || hasA != hasB || (hasA && x != y))
                return false;
        }
        return true;

        // True for a value, false for NULL, null for an array type this does not read. A run-end encoded array has no
        // validity of its own: a NULL is a NULL run in its values.
        static bool? IntegerAt(IArrowArray array, int index, out long value)
        {
            value = 0;
            switch (array)
            {
                case RunEndEncodedArray ree:
                    return IntegerAt(ree.Values, ree.FindPhysicalIndex(index), out value);
                case DictionaryArray dictionary:
                    if (dictionary.IsNull(index))
                        return false;
                    return IntegerAt(dictionary.Indices, index, out long key) is true
                        ? IntegerAt(dictionary.Dictionary, checked((int)key), out value)
                        : null;
                case Int64Array or Int32Array or Int16Array or Int8Array when array.IsNull(index):
                    return false;
                case Int64Array l: value = l.GetValue(index)!.Value; return true;
                case Int32Array n: value = n.GetValue(index)!.Value; return true;
                case Int16Array s: value = s.GetValue(index)!.Value; return true;
                case Int8Array t: value = t.GetValue(index)!.Value; return true;
                default: return null;
            }
        }
    }

    /// <summary>Whether two Arrow types are the same object, or map onto the same Delta type.</summary>
    private static bool SameDeltaType(Apache.Arrow.Types.IArrowType a, Apache.Arrow.Types.IArrowType b)
    {
        if (ReferenceEquals(a, b))
            return true;
        try
        {
            var da = SchemaConverter.FromArrowSchema(new Apache.Arrow.Schema([new Field("x", a, true)], null)).Fields[0].Type;
            var db = SchemaConverter.FromArrowSchema(new Apache.Arrow.Schema([new Field("x", b, true)], null)).Fields[0].Type;
            return Mismatch(db, da, "x") is null && Mismatch(da, db, "x") is null;
        }
        catch (DeltaFormatException)
        {
            return false; // a type with no Delta mapping is checked, and refused, as changed
        }
    }

    /// <summary>
    /// Builds the <c>add</c> actions for files a host already wrote, against <paramref name="snapshot"/> and
    /// WITHOUT committing — the staging counterpart of <see cref="CommitDataFilesAsync"/>' per-file loop, for
    /// <see cref="DeltaTransaction.StageDataFiles"/>. Append-shaped only: the overwrite family removes the
    /// active set, which is exactly what a rebase cannot re-derive, so a transaction does not stage it.
    /// </summary>
    internal (IReadOnlyList<DeltaAction> Actions, long NextRowId) BuildStagedAppendActions(
        Snapshot.Snapshot snapshot, IReadOnlyList<WrittenDataFile> files, long? rowIdStart)
    {
        // No born-deleted rows means no deletion vector to write, and no footer is read for variant bounds, so
        // this path performs no I/O and the ValueTask below is already completed — which is what lets the
        // synchronous StageDataFiles keep its signature while sharing one definition of what a staged add looks
        // like.
        var pending = BuildStagedAppendActionsAsync(
            snapshot, files, bornDeleted: null, identityValuesPreGenerated: false, rowIdStart,
            CancellationToken.None, footerVariantBounds: false);
        System.Diagnostics.Debug.Assert(pending.IsCompleted, "the no-DV staging path must not perform I/O");
        var (actions, nextRowId, _) = pending.GetAwaiter().GetResult();
        return (actions, nextRowId);
    }

    /// <summary>
    /// The staged-append action builder, with the two things <see cref="CommitDataFilesAsync"/> could express
    /// and the staged surface could not: rows deleted inside the same transaction that inserted them, and an
    /// identity table whose values the caller generated itself.
    /// </summary>
    /// <param name="bornDeleted">Rows of the not-yet-committed <paramref name="files"/> that this transaction
    /// deleted AFTER inserting them, keyed by <see cref="WrittenDataFile.RelativePath"/>. Each such add is born
    /// with an INLINE deletion vector, so the rows never appear in any committed version — and its stats are
    /// marked <c>tightBounds=false</c>, which the spec requires once a vector hides rows the bounds were
    /// computed over.</param>
    /// <param name="written">Records only the born-deleted vector's <c>.bin</c>, when one is written to a file
    /// at all. The DATA files are the HOST's — it wrote them and it decides their lifetime — so an abort of the
    /// transaction they were staged on must not delete them.</param>
    /// <param name="footerVariantBounds">Adds the variant bounds each file's footer supports to stats that lack
    /// them (<see cref="StatsWithFooterVariantBoundsAsync"/>), which can read the footer. False only for the
    /// synchronous <see cref="DeltaTransaction.StageDataFiles"/>, which must not perform I/O.</param>
    /// <returns>The actions, the next free stable row id, and the rows the commit will make VISIBLE
    /// (every file's <c>numRecords</c> less anything <paramref name="bornDeleted"/> hides).</returns>
    internal async ValueTask<(IReadOnlyList<DeltaAction> Actions, long NextRowId, long LiveRows)>
        BuildStagedAppendActionsAsync(
            Snapshot.Snapshot snapshot,
            IReadOnlyList<WrittenDataFile> files,
            RowSelection? bornDeleted,
            bool identityValuesPreGenerated,
            long? rowIdStart,
            CancellationToken cancellationToken,
            WrittenFileLedger? written = null,
            bool footerVariantBounds = true)
    {
        if (files.Count > 0)
            CommitSchemaValidation.EnsureNoVoidForDataWrite(snapshot.Schema);

        // Mirrors CommitDataFilesAsync' gate exactly: identity columns need write-time per-row processing an
        // outside writer did not do, UNLESS the caller generated the values itself (GenerateIdentityValues) —
        // which is what makes an identity table's appends stageable at all. IcebergCompat has no such escape.
        // Against the snapshot the files are staged on, not the table's current one: a transaction's carries the schema
        // change it staged, which may have dropped the identity columns (#1236 review).
        if (files.Count > 0 && RequiresOwnWriterForPerRowProcessingOn(snapshot)
            && !(identityValuesPreGenerated && !IsIcebergCompatOn(snapshot)))
        {
            throw new NotSupportedException(
                "StageDataFiles: table has identity columns or IcebergCompat — these require engineered-wood's "
                + "own writer (check SupportsExternalDataFileCommit, generate the identity values yourself and "
                + "pass identityValuesPreGenerated, or stage via WriteAsync).");
        }

        var deletedByPath = ValidateBornDeleted(files, bornDeleted);
        if (deletedByPath is not null && deletedByPath.Values.Any(p => p.Count > 0))
            EnsureDeletionVectorsEnabled(snapshot, "Staging born-deleted rows", WithoutBornDeletedAlternative);

        bool assignRowIds = DeltaLake.RowTracking.RowTrackingConfig.IsSupported(snapshot.Protocol);
        long nextRowId = assignRowIds ? rowIdStart ?? snapshot.RowIdHighWaterMark : 0;
        long newVersion = snapshot.Version + 1;
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var actions = new List<DeltaAction>(files.Count + 1);
        long liveRows = 0;
        // Every file's stats before any deletion vector is written: a refusal part-way would orphan one.
        var statsByIndex = new string[files.Count];
        for (int fi = 0; fi < files.Count; fi++)
        {
            statsByIndex[fi] = StatsCarryingCount(files[fi]);
            if (footerVariantBounds)
            {
                statsByIndex[fi] = await StatsWithFooterVariantBoundsAsync(
                    snapshot, files[fi], statsByIndex[fi], cancellationToken).ConfigureAwait(false);
            }
        }

        for (int fi = 0; fi < files.Count; fi++)
        {
            var f = files[fi];
            DeletionVector? dv = null;
            string? stats = statsByIndex[fi];
            long hidden = 0;
            if (deletedByPath is not null
                && deletedByPath.TryGetValue(f.RelativePath, out var positions) && positions.Count > 0)
            {
                var dvWriter = NewDeletionVectorWriter();
                dv = await dvWriter.CreateAsync(positions, cancellationToken)
                    .ConfigureAwait(false);
                written?.RecordDeletionVector(dv);
                stats = StatsWithLooseBounds(stats);
                hidden = positions.Count;
            }
            liveRows += f.NumRecords - hidden;

            actions.Add(new AddFile
            {
                Path = DeltaPath.Encode(f.RelativePath),
                PartitionValues = f.PartitionValues ?? new Dictionary<string, string>(),
                Size = f.SizeBytes,
                ModificationTime = now,
                DataChange = true,
                Stats = stats,
                BaseRowId = assignRowIds ? nextRowId : null,
                DefaultRowCommitVersion = assignRowIds ? newVersion : null,
                DeletionVector = dv,
                Tags = f.Tags,
            });
            // The row-id range covers every PHYSICAL row, hidden ones included: a born-deleted row still
            // occupies its position in the file, so skipping it would misalign every id after it.
            if (assignRowIds)
                nextRowId += f.NumRecords;
        }

        if (assignRowIds && nextRowId > snapshot.RowIdHighWaterMark)
            actions.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(nextRowId));

        return (actions, nextRowId, liveRows);
    }

    /// <summary>
    /// Checks a <c>bornDeleted</c> selection against the files it is supposed to describe. The key only ever
    /// has to identify a file within the SAME call's <paramref name="files"/> list — these files are in no
    /// snapshot yet — so a path naming none of them, or a position past the file's own row count, is a caller
    /// error rather than something to resolve later and silently drop.
    /// </summary>
    private static Dictionary<string, IReadOnlyCollection<long>>? ValidateBornDeleted(
        IReadOnlyList<WrittenDataFile> files, RowSelection? bornDeleted)
    {
        if (bornDeleted is null || bornDeleted.IsEmpty)
            return null;

        var rowsByPath = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var f in files)
            rowsByPath[f.RelativePath] = f.NumRecords;

        var result = new Dictionary<string, IReadOnlyCollection<long>>(StringComparer.Ordinal);
        foreach (var kvp in bornDeleted.Entries)
        {
            if (!rowsByPath.TryGetValue(kvp.Key, out long numRecords))
            {
                throw new ArgumentException(
                    $"bornDeleted names '{kvp.Key}', which is not among the files being staged. It keys by "
                    + "WrittenDataFile.RelativePath, and can only name a file in this same call — the rows are "
                    + "ones this transaction inserted and then deleted.",
                    nameof(bornDeleted));
            }
            foreach (long position in kvp.Value)
            {
                if (position >= numRecords)
                {
                    throw new ArgumentException(
                        $"bornDeleted names position {position} in '{kvp.Key}', which has only {numRecords} "
                        + "row(s).",
                        nameof(bornDeleted));
                }
            }
            result[kvp.Key] = kvp.Value;
        }
        return result;
    }

    /// <summary>
    /// Writes <paramref name="rows"/> as <c>_change_data</c> file(s) against <paramref name="snapshot"/>,
    /// splitting by partition per the data-file convention — each partition's rows in their own file, the
    /// partition columns OUT of the bytes, and the file's <c>partitionValues</c> physical-keyed. The
    /// partition-aware counterpart of <see cref="WriteChangeDataFileAsync"/>, which takes the values ready-made:
    /// producing them means encoding the Delta partition-value convention (null as JSON null rather than the
    /// <c>__HIVE_DEFAULT_PARTITION__</c> directory sentinel, dates and timestamps in the spec's formats), which
    /// no caller outside this assembly can do — <see cref="Partitioning.PartitionUtils"/> is internal.
    /// On an unpartitioned table this is one file, so a caller need not special-case it.
    /// </summary>
    internal async ValueTask<IReadOnlyList<CdcFile>> WriteChangeDataFilesForAsync(
        Snapshot.Snapshot snapshot, RecordBatch rows, string changeType, CancellationToken cancellationToken,
        Int64Array? rowIds = null, Int64Array? rowCommitVersions = null,
        WrittenFileLedger? written = null)
    {
        // Canonical forms BEFORE the partition split, as the data write path does: the split formats each
        // row's partition values, and has no form for Date64 or the narrow decimals.
        rows = WriteTypeNormalization.Normalize(rows);
        var partitionColumns = snapshot.Metadata.PartitionColumns;
        if (partitionColumns is not { Count: > 0 })
        {
            return
            [
                await ChangeDataFeed.CdfWriter.WriteAsync(
                    _fs, snapshot, rows, changeType, EmptyPartitionValues, DataFileWriteOptions(snapshot),
                    cancellationToken, rowIds, rowCommitVersions, written).ConfigureAwait(false),
            ];
        }

        var mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
        var logicalToPhysical = ColumnMapping.BuildLogicalToPhysicalMap(snapshot.Schema, mappingMode);
        var files = new List<CdcFile>();
        // The split REORDERS rows into per-partition groups, so any per-row array travelling with them has to
        // be gathered by the same source indices or it would describe the wrong rows.
        foreach (var (partValues, dataBatch, sourceRows) in
                 Partitioning.PartitionUtils.SplitByPartitionWithSourceRows(rows, partitionColumns))
        {
            if (dataBatch.Length == 0)
                continue;
            IReadOnlyDictionary<string, string> keyed = partValues;
            if (mappingMode != ColumnMappingMode.None && partValues.Count > 0)
            {
                var byPhysical = new Dictionary<string, string>(partValues.Count, StringComparer.Ordinal);
                foreach (var kv in partValues)
                    byPhysical[logicalToPhysical.TryGetValue(kv.Key, out var p) ? p : kv.Key] = kv.Value;
                keyed = byPhysical;
            }
            // CdfWriter strips the partition columns itself, but SplitByPartition already removed them; the
            // second removal is a no-op, so the batch arrives shaped exactly like a data file's.
            files.Add(await ChangeDataFeed.CdfWriter.WriteAsync(
                _fs, snapshot, dataBatch, changeType, keyed, DataFileWriteOptions(snapshot),
                cancellationToken,
                rowIds is not null ? TakeIds(rowIds, sourceRows) : null,
                rowCommitVersions is not null ? TakeIds(rowCommitVersions, sourceRows) : null,
                written)
                .ConfigureAwait(false));
        }
        return files;
    }

    /// <summary>
    /// Plans the scan for a predicate WITHOUT reading any data: returns the snapshot's active files that
    /// might contain matching rows, each with its ordinal in the path-sorted active set. This is the same
    /// superset-safe verdict the library's own read paths apply — a file is dropped only when its partition
    /// values or column statistics PROVE no row can match, and the surviving files are not row-filtered — so
    /// a host assembling its own scan (its own parquet reader behind
    /// <see cref="IDataFileReader"/>, an engine that pushes the predicate down itself) prunes identically to
    /// <see cref="ReadAllAsync(IReadOnlyList{string}, EngineeredWood.Expressions.Predicate, CancellationToken)"/>
    /// and must still apply the predicate per row.
    /// <para>
    /// The ordinal is what makes the result composable with the row-level seam: it addresses
    /// <see cref="ComputeDeletionVectorActionsAsync"/>, <see cref="RebaseDvDmlActionsAsync"/>,
    /// <see cref="CommitDataFilesAsync"/>, and the transient rowid encoding. See
    /// <see cref="PlannedFile.FileOrdinal"/> for its exact domain — notably that ordinals are assigned before
    /// pruning (the result is ascending but GAPPED) and are valid only against the snapshot planned from.
    /// </para>
    /// Deletion vectors are NOT resolved: a returned file's <see cref="Actions.AddFile.DeletionVector"/> is
    /// reported as-is and the caller decides how to exclude those positions (read them with
    /// <see cref="DeletionVectorReader"/>, or let its own engine do it).
    /// No I/O is performed — the snapshot is already materialized and statistics are read from it.
    /// </summary>
    /// <param name="filter">The predicate to prune by. Null (or a true predicate) keeps every active file,
    /// which is how a caller enumerates the addressing domain itself.</param>
    /// <param name="snapshot">The snapshot to plan against; defaults to <see cref="CurrentSnapshot"/>. Pass
    /// one explicitly when the ordinals must agree with a pinned version — a rewrite that lists against the
    /// same snapshot its commit pins as <c>expectedVersion</c> cannot be made to conflict by a writer landing
    /// between the two calls.</param>
    /// <param name="schemaOverride">The schema supplying the prune key map (column types and, under column
    /// mapping, logical→physical names); defaults to the snapshot's. Pass one to plan against a schema the
    /// snapshot does not have yet — an uncommitted transaction's pending ADD/RENAME COLUMN, where a predicate
    /// on the new name would otherwise resolve to nothing and prune nothing.
    /// <para>
    /// The CALLER owns this schema's correctness. An unknown column is safe (it evaluates Unknown, keeping
    /// the file), but a name mapped to the WRONG physical name reads another column's statistics and can
    /// prove <c>AlwaysFalse</c> for a file that does contain matching rows — silently dropping data. Supply
    /// only a schema derived from this table's own.
    /// </para></param>
    public IReadOnlyList<PlannedFile> PlanFiles(
        EngineeredWood.Expressions.Predicate? filter = null,
        Snapshot.Snapshot? snapshot = null,
        StructType? schemaOverride = null)
    {
        ThrowIfDisposed();
        var planSnapshot = snapshot ?? CurrentSnapshot;
        var ordered = OrderedActiveFiles(planSnapshot);
        var pruner = filter is null ? null : new DeltaFilePruner(
            schemaOverride ?? planSnapshot.Schema, planSnapshot.Metadata.PartitionColumns,
            _options.PreferTypedCheckpointStats);

        var planned = new List<PlannedFile>(ordered.Count);
        for (int i = 0; i < ordered.Count; i++)
        {
            // The ordinal is the loop index, NOT the survivor count: a pruned file consumes its position
            // because the addressing domain is the full active set, not the surviving subset. Renumbering
            // here would point every fed-back position at the wrong file — silently, since the DV/rowid
            // APIs cannot tell a stale ordinal from a fresh one.
            if (pruner is not null && !pruner.ShouldInclude(ordered[i], filter!))
                continue;
            planned.Add(new PlannedFile(i, ordered[i]));
        }
        return planned;
    }

    /// <summary>
    /// Computes the deletion-vector actions for the given deleted positions WITHOUT committing — the deferred
    /// half of a DV DELETE, for a buffered (multi-statement) transaction that fuses its DML + appends into one
    /// commit via <see cref="CommitDataFilesAsync"/>' <c>extraActions</c>. Positions are keyed by the
    /// path-sorted file ordinal and are ABSOLUTE in-file row positions; each touched file's existing DV is
    /// unioned with the new positions and the result is a <c>remove</c>(old path+DV) + <c>add</c>(same path, new
    /// DV) pair — or the <c>remove</c> alone when the union hides every row of the file, which goes whole as Spark
    /// removes it (#737). Change Data Feed is NOT captured here (the caller must gate CDF tables to the committing path).
    /// Returns the actions + the count of NEWLY deleted rows.
    /// </summary>
    /// <param name="resolveAgainst">Rebase support: the ordinals + old DVs were captured against the
    /// transaction's PINNED snapshot — resolve there, not against a possibly-advanced current snapshot (whose
    /// path-sorted ordering may differ after concurrent appends). The caller runs
    /// <see cref="CheckLogicalRebaseAsync"/> before committing the result on a newer snapshot.</param>
    public async ValueTask<(IReadOnlyList<DeltaAction> Actions, long RowsDeleted)> ComputeDeletionVectorActionsAsync(
        IReadOnlyDictionary<int, IReadOnlyCollection<long>> positionsByOrdinal,
        CancellationToken cancellationToken = default,
        Snapshot.Snapshot? resolveAgainst = null)
    {
        ThrowIfDisposed();
        var snapshot = resolveAgainst ?? CurrentSnapshot;
        // This is the LOWER-LAYER primitive — the surface for a host driving its own retry loop — and it keeps
        // its historical leniency: an ordinal outside the active set is dropped rather than reported. The DML
        // boundary (RowSelection) defaults to Throw instead.
        var selection = RowSelection.FromOrdinals(
            positionsByOrdinal, snapshot, StaleAddressPolicy.Skip, nameof(positionsByOrdinal));
        // The caller owns the vectors only once it has the actions naming them: a failure part-way (a later file's
        // vector or row count unreadable, or a cancellation) takes back those already written.
        var result = await CollectOnFailureAsync(
            written => ComputeDvActionsWithEditsAsync(selection, snapshot, cancellationToken, written),
            cancellationToken).ConfigureAwait(false);
        return (result.Actions, result.RowsDeleted);
    }

    /// <summary>
    /// The body of <see cref="ComputeDeletionVectorActionsAsync"/>, keyed by <see cref="RowSelection"/> and
    /// additionally reporting the per-file <see cref="DeleteDvEdit"/>s and the touched paths. A
    /// <see cref="DeltaTransaction"/> needs those: the edits are what let the commit loop reconcile this delete
    /// row-by-row against a concurrent one rather than abort, and the paths are its read-set. The public wrapper
    /// drops them because a caller driving the rebase by hand passes its positions back to
    /// <see cref="RebaseDvDmlActionsAsync"/> instead.
    /// </summary>
    /// <param name="written">Records the vectors written here — and nothing else. Every <c>add</c> this
    /// produces re-adds an EXISTING data file under a new vector, so the parquet it names is live data.</param>
    internal async ValueTask<(IReadOnlyList<DeltaAction> Actions, IReadOnlyList<DeleteDvEdit> Edits,
        IReadOnlyList<string> TouchedPaths, long RowsDeleted)> ComputeDvActionsWithEditsAsync(
        RowSelection selection,
        Snapshot.Snapshot snapshot,
        CancellationToken cancellationToken,
        WrittenFileLedger? written = null)
    {
        if (!selection.IsEmpty)
            EnsureDeletionVectorsEnabled(snapshot, "Deleting rows by position", CopyOnWriteAlternative);

        var dvWriter = NewDeletionVectorWriter();
        var byPath = ActiveFilesByPath(snapshot);
        var actions = new List<DeltaAction>();
        var edits = new List<DeleteDvEdit>();
        var touched = new List<string>();
        long totalDeleted = 0;

        foreach (var kvp in selection.Entries)
        {
            // A path is resolved against the snapshot's active set directly — there is no ordinal to be stale,
            // and a path the snapshot does not hold is reported rather than skipped.
            if (!byPath.TryGetValue(kvp.Key, out var addFile))
                throw StaleSelectionPath(kvp.Key, snapshot);

            var existing = addFile.DeletionVector is not null
                ? await _dvReader.ReadAsync(addFile.DeletionVector, cancellationToken).ConfigureAwait(false)
                : RoaringPositionBitmap.Empty;

            // Only the rows NEWLY hidden are this delete's intent — a position the file's existing vector already
            // covered was deleted by an earlier commit, and replaying it as ours would make a concurrent writer's
            // overlapping delete look like a row-level conflict.
            var newRows = new List<long>();
            var allDeleted = existing.Union(RoaringPositionBitmapBuilder.SortedDistinct(kvp.Value), newRows);
            long newlyDeleted = newRows.Count;
            if (newlyDeleted == 0)
                continue;
            totalDeleted += newlyDeleted;
            // The edit stays even when the file goes whole: a rebase rebuilds this file's actions from it, and
            // whether the file still goes whole is decided again against the newer snapshot.
            edits.Add(new DeleteDvEdit(addFile.Path, newRows));
            touched.Add(addFile.Path);

            // Before the vector is written: a failed or cancelled read of the row count must leave no
            // vector behind.
            var (hidesEveryRow, reAddStats) = await VectorReAddAsync(addFile, allDeleted, cancellationToken)
                .ConfigureAwait(false);

            actions.Add(new RemoveFile
            {
                Path = addFile.Path,
                DeletionTimestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                DataChange = true,
                ExtendedFileMetadata = true,
                PartitionValues = addFile.PartitionValues,
                Size = addFile.Size,
                DeletionVector = addFile.DeletionVector,
                BaseRowId = addFile.BaseRowId,
                DefaultRowCommitVersion = addFile.DefaultRowCommitVersion,
            });
            if (hidesEveryRow)
                continue; // no row left: the remove alone (#737)

            var newDv = await dvWriter.CreateAsync(allDeleted, cancellationToken)
                .ConfigureAwait(false);
            written?.RecordDeletionVector(newDv);
            actions.Add(addFile with
            {
                DeletionVector = newDv,
                DataChange = true,
                Stats = reAddStats,
            });
        }

        return (actions, edits, touched, totalDeleted);
    }

    /// <summary>
    /// Deletes exactly the rows named by <paramref name="selection"/> — the row-level DELETE, in either of the
    /// two shapes Delta allows (see <see cref="RowDeleteMode"/>). Returns the rows actually removed and the
    /// committed version; a position a deletion vector already hid is not counted or replayed.
    ///
    /// <para>Build the selection against the snapshot its addresses came from —
    /// <see cref="RowSelection.FromRowAddresses"/> for a host whose rowid is one packed <c>BIGINT</c>,
    /// <see cref="RowSelection.FromLocatorColumns"/> straight from batches read with
    /// <see cref="DeltaRowMetadata.Locator"/>. A path the current snapshot no longer holds is reported
    /// rather than silently skipped.</para>
    ///
    /// <para>With <c>delta.enableChangeDataFeed</c> the removed rows are written as <c>delete</c> change files
    /// in both modes, so the feed reports exactly them. Row tracking is preserved.</para>
    /// </summary>
    /// <param name="rowLevelRetry"><see cref="RowDeleteMode.DeletionVector"/> only: on a conflict with a
    /// concurrent DV delete of the SAME file, re-union instead of aborting when the two touched DISJOINT rows
    /// (row-level concurrency, via <see cref="CommitOccAsync"/>'s row-level path). Meaningless — and rejected —
    /// for <see cref="RowDeleteMode.CopyOnWrite"/>, whose rewrite is not verbatim-rebase-safe.</param>
    public ValueTask<(long RowsDeleted, long Version)> DeleteRowsAsync(
        RowSelection selection,
        RowDeleteMode mode = RowDeleteMode.DeletionVector,
        bool rowLevelRetry = false,
        CancellationToken cancellationToken = default,
        CommitProperties? commitProperties = null)
    {
        ThrowIfDisposed();
        if (selection is null)
            throw new ArgumentNullException(nameof(selection));
        if (rowLevelRetry && mode != RowDeleteMode.DeletionVector)
            throw new ArgumentException(
                "rowLevelRetry applies only to RowDeleteMode.DeletionVector: a copy-on-write delete rewrites "
                + "its files, and a rewrite's fresh add cannot be replayed verbatim onto a newer version.",
                nameof(rowLevelRetry));

        // Both modes write files (vectors, change files, or a whole rewritten parquet) before attempting the
        // commit, and neither has a transaction the caller could abort — so the operation collects its own
        // output when the commit does not land. CopyOnWrite is rebaseSafe:false, which makes that ANY
        // concurrent commit rather than only a conflicting one.
        return mode switch
        {
            RowDeleteMode.DeletionVector => CollectOnFailureAsync(
                written => DeleteRowsViaVectorsAsync(
                    selection, rowLevelRetry, written, cancellationToken, commitProperties),
                cancellationToken),
            RowDeleteMode.CopyOnWrite => CollectOnFailureAsync(
                written => DeleteRowsCopyOnWriteAsync(selection, written, cancellationToken, commitProperties),
                cancellationToken),
            _ => throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unknown row delete mode."),
        };
    }

    /// <summary>
    /// Refuses to write a deletion vector into a table that has not enabled them. The commit would otherwise
    /// succeed and leave a vector under a protocol that never declared the feature: a reader is entitled to
    /// treat the table as one where vectors do not exist and return the hidden rows, and a reader without
    /// vector support — the reason a table is created without them — refuses the table outright.
    /// </summary>
    internal static void EnsureDeletionVectorsEnabled(Snapshot.Snapshot snapshot, string what, string alternative)
    {
        if (!DeletionVectors.DeletionVectorConfig.IsEnabled(snapshot.Metadata.Configuration))
            throw new InvalidOperationException(
                what + " writes a deletion vector, and this table does not have deletion vectors enabled — "
                + "create the table with DeltaTable.CreateAsync(..., enableDeletionVectors: true), or "
                + alternative + ".");
    }

    private const string CopyOnWriteAlternative = "pass RowDeleteMode.CopyOnWrite";
    private const string WithoutBornDeletedAlternative = "write the files without the rows instead";

    /// <summary>
    /// <see cref="RowDeleteMode.DeletionVector"/>: each affected file's existing DV is unioned with the
    /// selected absolute positions and a fresh DV written; the commit is <c>remove</c>(old file+DV) +
    /// <c>add</c>(same file, new DV). The committing sibling of
    /// <see cref="ComputeDeletionVectorActionsAsync"/>.
    /// </summary>
    private async ValueTask<(long RowsDeleted, long Version)> DeleteRowsViaVectorsAsync(
        RowSelection selection,
        bool rowLevelRetry,
        WrittenFileLedger written,
        CancellationToken cancellationToken,
        CommitProperties? commitProperties)
    {
        ValidateWriteSupport(CurrentSnapshot);

        var snapshot = CurrentSnapshot;
        if (selection.IsEmpty)
            return (0, snapshot.Version);

        HonorWriterFeatures(snapshot, isAppend: false, WriteTimeExpressionHandling.RowsUnchanged);
        if (!DeletionVectors.DeletionVectorConfig.IsEnabled(snapshot.Metadata.Configuration))
            throw new InvalidOperationException(
                "RowDeleteMode.DeletionVector requires deletion vectors — create the table with "
                + "DeltaTable.CreateAsync(..., enableDeletionVectors: true), or pass "
                + "RowDeleteMode.CopyOnWrite.");

        var dvWriter = NewDeletionVectorWriter();
        var byPath = ActiveFilesByPath(snapshot);
        bool cdfEnabled = CommitSchemaValidation.WritesChangeFiles(snapshot.Schema, snapshot.Metadata.Configuration);
        var actions = new List<DeltaAction>();
        var removedPaths = new HashSet<string>(StringComparer.Ordinal);
        var dvEdits = new List<DeleteDvEdit>();
        long totalDeleted = 0;

        foreach (var kvp in selection.Entries)
        {
            if (!byPath.TryGetValue(kvp.Key, out var addFile))
                throw StaleSelectionPath(kvp.Key, snapshot);

            var existing = addFile.DeletionVector is not null
                ? await _dvReader.ReadAsync(addFile.DeletionVector, cancellationToken).ConfigureAwait(false)
                : RoaringPositionBitmap.Empty;
            var newPositions = new List<long>();
            var allDeleted = existing.Union(
                RoaringPositionBitmapBuilder.SortedDistinct(kvp.Value), newPositions);
            if (newPositions.Count == 0)
                continue;
            totalDeleted += newPositions.Count;

            // Before the vector is written: a failed or cancelled read of the row count must leave no
            // vector behind.
            var (hidesEveryRow, reAddStats) = await VectorReAddAsync(addFile, allDeleted, cancellationToken)
                .ConfigureAwait(false);

            actions.Add(new RemoveFile
            {
                Path = addFile.Path,
                DeletionTimestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                DataChange = true,
                ExtendedFileMetadata = true,
                PartitionValues = addFile.PartitionValues,
                Size = addFile.Size,
                DeletionVector = addFile.DeletionVector,
                BaseRowId = addFile.BaseRowId,
                DefaultRowCommitVersion = addFile.DefaultRowCommitVersion,
            });
            // No row left: the remove alone (#737).
            if (!hidesEveryRow)
            {
                var newDv = await dvWriter.CreateAsync(allDeleted, cancellationToken)
                    .ConfigureAwait(false);
                // The vector is ours; the file it masks is not — the re-add below names live table data.
                written.RecordDeletionVector(newDv);
                actions.Add(addFile with
                {
                    DeletionVector = newDv,
                    DataChange = true,
                    Stats = reAddStats,
                });
            }
            removedPaths.Add(addFile.Path);
            // Kept for a whole-file remove too: a rebase rebuilds this file's actions from it.
            dvEdits.Add(new DeleteDvEdit(addFile.Path, newPositions));

            // Change Data Feed: a DV delete rewrites no data, so the change file is read back from the file.
            if (cdfEnabled)
            {
                actions.AddRange(await WriteVectorDeleteChangeDataAsync(
                    snapshot, addFile, newPositions, cancellationToken, written).ConfigureAwait(false));
            }
        }

        if (actions.Count == 0)
            return (0, snapshot.Version);

        long version = await CommitOccAsync(
            snapshot, actions,
            new ReadSet { Files = removedPaths },
            IsolationFor(snapshot, actions), "DELETE", rebaseSafe: true, cancellationToken,
            rowLevelDeletes: rowLevelRetry ? dvEdits : null, written: written,
            isBlindAppend: false, commitProperties: commitProperties,
            operationMetrics: committing => DmlOperationMetrics.ForDelete(committing, totalDeleted))
            .ConfigureAwait(false);
        return (totalDeleted, version);
    }

    /// <summary>
    /// The <c>delete</c> change files for a deletion-vector delete of <paramref name="newPositions"/> from
    /// <paramref name="addFile"/>. A vector rewrites no data, so the rows are read back from the file, matched by
    /// ABSOLUTE position (the survivors of the file's existing vector keep their absolute positions), with their
    /// stable identity on a row-tracking table. Shared by the auto-committing vector delete and a transaction's
    /// change-data fill-in.
    /// </summary>
    internal async ValueTask<List<CdcFile>> WriteVectorDeleteChangeDataAsync(
        Snapshot.Snapshot snapshot,
        AddFile addFile,
        IEnumerable<long> newPositions,
        CancellationToken cancellationToken,
        WrittenFileLedger? written)
    {
        bool rowTracking = DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(snapshot.Metadata.Configuration);
        // Positions come back in ascending file order, so a cursor over the sorted targets finds them all in one
        // pass, and the read stops once the last one is found.
        long[] targets = RoaringPositionBitmapBuilder.SortedDistinct(newPositions);
        int next = 0, found = 0;
        var absOut = new List<Int64Array?>();
        // The deleted rows' stable identity, for the change file. ReadFileAsync resolves it (materialized
        // else baseRowId + position) on the same batches the positions come from, so they stay aligned.
        var idsOut = rowTracking ? new List<Int64Array?>() : null;
        var versOut = rowTracking ? new List<Int64Array?>() : null;
        var files = new List<CdcFile>();
        int bi = -1;
        await foreach (var batch in ReadFileAsync(addFile, null, snapshot, cancellationToken,
                                                  strippedRowIdsOut: idsOut,
                                                  strippedVersionsOut: versOut,
                                                  strippedAbsPositionsOut: absOut).ConfigureAwait(false))
        {
            bi++;
            var absPos = bi < absOut.Count ? absOut[bi] : null;
            var batchIds = idsOut is not null && bi < idsOut.Count ? idsOut[bi] : null;
            var batchVers = versOut is not null && bi < versOut.Count ? versOut[bi] : null;
            // The change file is written whole before the next batch is read, so nothing reads this one after (#865).
            var raw = RawBatchBuffers.Of(batch).And(absPos).And(batchIds).And(batchVers);
            try
            {
                if (absPos is null)
                    continue;
                var delRows = new List<int>();
                for (int i = 0; i < batch.Length; i++)
                {
                    if (absPos.IsNull(i))
                        continue;
                    long position = absPos.GetValue(i)!.Value;
                    while (next < targets.Length && targets[next] < position)
                        next++;
                    if (next < targets.Length && targets[next] == position)
                        delRows.Add(i);
                }
                if (delRows.Count > 0)
                {
                    files.Add(await ChangeDataFeed.CdfWriter.WriteAsync(
                        _fs, snapshot, TakeRowsFromBatch(batch, delRows), DeltaLake.ChangeDataFeed.CdfConfig.Delete,
                        addFile.PartitionValues, DataFileWriteOptions(snapshot),
                        cancellationToken,
                        batchIds is not null ? TakeIds(batchIds, delRows) : null,
                        batchVers is not null ? TakeIds(batchVers, delRows) : null,
                        written).ConfigureAwait(false));
                    found += delRows.Count;
                    if (found == targets.Length)
                        break; // every deleted row is written; the rest of the file holds none
                }
            }
            finally
            {
                raw.ReleaseAll();
            }
        }
        return files;
    }

    /// <summary>
    /// The <c>insert</c> change files for an appended file: its rows as a reader would see them, so a vector it
    /// was born with hides what it hides. On a row-tracking table each row carries <c>baseRowId</c> + its
    /// position as its id, which is why a rebase that moves the add's <c>baseRowId</c> must write these again
    /// (<see cref="InsertChangeDataFillIn"/>). The commit version is left null: a change file's null version
    /// reads as the version it was committed in, which is exactly an inserted row's, wherever the commit lands.
    /// </summary>
    internal async ValueTask<List<CdcFile>> WriteInsertChangeDataAsync(
        Snapshot.Snapshot snapshot,
        AddFile addFile,
        CancellationToken cancellationToken,
        WrittenFileLedger? written)
    {
        bool rowTracking = DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(snapshot.Metadata.Configuration);
        var idsOut = rowTracking ? new List<Int64Array?>() : null;
        var files = new List<CdcFile>();
        int bi = -1;
        await foreach (var batch in ReadFileAsync(addFile, null, snapshot, cancellationToken,
                                                  strippedRowIdsOut: idsOut).ConfigureAwait(false))
        {
            bi++;
            var batchIds = idsOut is not null && bi < idsOut.Count ? idsOut[bi] : null;
            // The change file is written whole before the next batch is read, so nothing reads this one after (#865).
            var raw = RawBatchBuffers.Of(batch).And(batchIds);
            try
            {
                if (batch.Length == 0)
                    continue;
                files.Add(await ChangeDataFeed.CdfWriter.WriteAsync(
                    _fs, snapshot, batch, DeltaLake.ChangeDataFeed.CdfConfig.Insert,
                    addFile.PartitionValues, DataFileWriteOptions(snapshot),
                    cancellationToken,
                    batchIds,
                    rowCommitVersions: null,
                    written).ConfigureAwait(false));
            }
            finally
            {
                raw.ReleaseAll();
            }
        }
        return files;
    }

    /// <summary>
    /// Writes <paramref name="files"/> again with each <c>insert</c> row's id moved from the add range it was written
    /// for to the one the add now has, every other row as it was, and returns the new files. An insert row's id
    /// falls in exactly one add's old range [OldBase, OldBase + Rows), since the ranges of one commit's adds do not
    /// overlap; it becomes NewBase plus its offset in that range. The other change rows keep their ids, which a
    /// rewrite materialized from the rows they describe, and a NULL commit version stays NULL.
    /// </summary>
    internal async ValueTask<List<CdcFile>> RewriteInsertRowIdsAsync(
        Snapshot.Snapshot snapshot,
        IReadOnlyList<CdcFile> files,
        IReadOnlyList<(long OldBase, long Rows, long NewBase)> moves,
        CancellationToken cancellationToken,
        WrittenFileLedger? written)
    {
        var sorted = moves.OrderBy(static m => m.OldBase).ToArray();
        await using var sink = NewChangeDataSink(snapshot, written);
        foreach (var file in files)
        {
            await foreach (var (rows, changeTypes, ids, versions) in ChangeDataFeed.CdfReader
                .ReadWrittenChangeFileAsync(_fs, snapshot, file, cancellationToken, ChangeFileRewriteReadOptions)
                .ConfigureAwait(false))
            {
                var movedIds = ids is null ? null : MoveInsertRowIds(ids, changeTypes, sorted);
                // The rows as read are handed over: the sink's writers release them once every run is written (#860),
                // and the change types are read here only.
                using var lease = BatchLease.Of(rows, changeTypes, ids, versions, movedIds);
                // One AddAsync per run of a change type, so the rows keep their order.
                int start = 0;
                for (int i = 1; i <= rows.Length; i++)
                {
                    if (i < rows.Length && changeTypes.GetString(i) == changeTypes.GetString(start))
                        continue;
                    int length = i - start;
                    await sink.AddAsync(
                        rows.Slice(start, length), changeTypes.GetString(start), file.PartitionValues,
                        cancellationToken,
                        (Int64Array?)movedIds?.Slice(start, length),
                        (Int64Array?)versions?.Slice(start, length),
                        lease).ConfigureAwait(false);
                    start = i;
                }
            }
        }
        return (await sink.CompleteAsync(cancellationToken).ConfigureAwait(false)).ToList();
    }

    /// <summary>
    /// How <see cref="RewriteInsertRowIdsAsync"/> reads a change file back: in the table's batches
    /// (<see cref="ParquetReadOptions.BatchSize"/>, <see cref="ParquetReadOptions.MaxBatchByteSize"/>), and otherwise
    /// as written. The table's other read options would change the rows it writes again (an output kind's types, which
    /// the change type's <c>StringArray</c> check also refuses).
    /// </summary>
    internal ParquetReadOptions ChangeFileRewriteReadOptions => new()
    {
        // The data-file reads' batching, the default row limit included (#874 review round 2).
        BatchSize = _dataFileReadOptions.BatchSize,
        MaxBatchByteSize = _dataFileReadOptions.MaxBatchByteSize,
    };

    private static Int64Array MoveInsertRowIds(
        Int64Array ids, StringArray changeTypes, (long OldBase, long Rows, long NewBase)[] sortedMoves)
    {
        var builder = new Int64ArrayWriter(ids.Length);
        for (int i = 0; i < ids.Length; i++)
        {
            if (ids.GetValue(i) is not { } id)
            {
                builder.AppendNull();
                continue;
            }
            if (changeTypes.GetString(i) == DeltaLake.ChangeDataFeed.CdfConfig.Insert)
            {
                // The last range starting at or before the id.
                int lo = 0, hi = sortedMoves.Length - 1, found = -1;
                while (lo <= hi)
                {
                    int mid = lo + ((hi - lo) / 2);
                    if (sortedMoves[mid].OldBase <= id)
                    {
                        found = mid;
                        lo = mid + 1;
                    }
                    else
                    {
                        hi = mid - 1;
                    }
                }
                if (found >= 0 && id < sortedMoves[found].OldBase + sortedMoves[found].Rows)
                    id = sortedMoves[found].NewBase + (id - sortedMoves[found].OldBase);
            }
            builder.Append(id);
        }
        return builder.Build();
    }

    /// <summary>
    /// <see cref="RowDeleteMode.CopyOnWrite"/>: each affected file is rewritten without the selected rows and
    /// committed as plain <c>remove</c>/<c>add</c> — NO deletion vectors, NO row-tracking feature needed, so
    /// the result is maximally reader-compatible (Fabric OneLake, Spark, delta-kernel). Row tracking, when
    /// enabled, is preserved (survivors keep their materialized id + commit version). On an IcebergCompat table the
    /// rewritten files carry the materialized partition columns (and on V3 the row-lineage field ids), as appends do.
    /// </summary>
    private async ValueTask<(long RowsDeleted, long Version)> DeleteRowsCopyOnWriteAsync(
        RowSelection selection,
        WrittenFileLedger written,
        CancellationToken cancellationToken,
        CommitProperties? commitProperties)
    {
        ValidateWriteSupport(CurrentSnapshot);

        var snapshot = CurrentSnapshot;
        if (selection.IsEmpty)
            return (0, snapshot.Version);

        HonorWriterFeatures(snapshot, isAppend: false, WriteTimeExpressionHandling.RowsUnchanged);
        // A rewrite, so the surviving rows' stable ids need the materialized columns, as ValidateWritable requires
        // of every other rewriting path.
        RejectRowTrackingWrite(snapshot);
        var plan = await ComputeCopyOnWriteDeleteActionsAsync(
            selection, snapshot, cancellationToken, written: written).ConfigureAwait(false);
        if (plan.Actions.Count == 0)
            return (0, snapshot.Version);

        // A copy-on-write DELETE reads exactly the files it rewrites (removedPaths = its read-set), so it
        // rebases past a non-conflicting concurrent commit and aborts only on a real conflict — but a rewrite's
        // fresh add is NOT verbatim-rebase-safe (its baseRowId embeds the attempted version's HWM), so
        // single-attempt (rebaseSafe:false) as the overwrite family does.
        long version = await CommitOccAsync(
            snapshot, plan.Actions,
            new ReadSet { Files = plan.RemovedPaths },
            IsolationFor(snapshot, plan.Actions), "DELETE", rebaseSafe: false, cancellationToken,
            written: written, isBlindAppend: false, commitProperties: commitProperties,
            operationMetrics: committing => DmlOperationMetrics.ForDelete(committing, plan.RowsDeleted))
            .ConfigureAwait(false);
        return (plan.RowsDeleted, version);
    }

    /// <summary>The remove/add (and change-data) actions a copy-on-write DELETE produces, the paths it
    /// rewrote, and the rows it deleted — everything a commit needs, without committing. Shared by the
    /// auto-committing <see cref="DeleteRowsAsync"/> and the transactional
    /// <see cref="DeltaTransaction.StageRowDeletesAsync(RowSelection, RowDeleteMode, CancellationToken, bool)"/>.</summary>
    internal sealed record CopyOnWriteDeleteActions(
        IReadOnlyList<DeltaAction> Actions, ISet<string> RemovedPaths, long RowsDeleted, long NextRowId);

    /// <summary>
    /// Computes a copy-on-write DELETE of <paramref name="selection"/> against <paramref name="snapshot"/>
    /// WITHOUT committing: each touched file is rewritten now, without the selected rows, and the result is a
    /// <c>remove</c>(old) + <c>add</c>(rewritten) pair per file — just the <c>remove</c> when every row goes.
    /// On a Change Data Feed table the rows the rewritten files lost are written as <c>delete</c> change rows, since
    /// nothing on disk holds them afterwards: one change file per partition for the whole call (#723).
    /// </summary>
    /// <param name="rowIdStart">Where the rewrites' adds begin reserving stable row ids, as for
    /// <see cref="ComputeUpdateActionsAsync"/>. Null starts at the snapshot's mark.</param>
    /// <param name="written">Records the rewritten and change-data files. The files it REMOVES are not
    /// recorded: they are the table's data until the commit lands, so an abort must leave them in place.</param>
    /// <param name="writeChangeData">False when the caller writes this delete's change rows itself, so none are
    /// written here even on a Change Data Feed table.</param>
    internal async ValueTask<CopyOnWriteDeleteActions> ComputeCopyOnWriteDeleteActionsAsync(
        RowSelection selection,
        Snapshot.Snapshot snapshot,
        CancellationToken cancellationToken,
        long? rowIdStart = null,
        WrittenFileLedger? written = null,
        bool writeChangeData = true)
    {
        var mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
        bool assignRowIds = DeltaLake.RowTracking.RowTrackingConfig.IsSupported(snapshot.Protocol);
        bool rowTrackingEnabled = DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(snapshot.Metadata.Configuration);
        var (matRowIdName, matRowVerName) = DeltaLake.RowTracking.RowTrackingConfig
            .TryGetMaterializedColumnNames(snapshot.Metadata.Configuration);
        bool materializeIds = rowTrackingEnabled && matRowIdName is not null && matRowVerName is not null;
        bool cdfEnabled = writeChangeData
            && CommitSchemaValidation.WritesChangeFiles(snapshot.Schema, snapshot.Metadata.Configuration);
        long newVersion = snapshot.Version + 1;
        long nextRowId = assignRowIds ? rowIdStart ?? snapshot.RowIdHighWaterMark : 0;
        // Every rewritten file's deleted rows go to the same change files, one per partition (#723).
        await using var changeData = cdfEnabled ? NewChangeDataSink(snapshot, written) : null;

        var actions = new List<DeltaAction>();
        var removedPaths = new HashSet<string>(StringComparer.Ordinal);
        long totalDeleted = 0;

        var byPath = ActiveFilesByPath(snapshot);
        foreach (var kvp in selection.Entries)
        {
            if (!byPath.TryGetValue(kvp.Key, out var addFile))
                throw StaleSelectionPath(kvp.Key, snapshot);
            var targets = RowSelection.AsSet(kvp.Value);

            // Read the file (logical), keeping only rows whose ABSOLUTE position is NOT targeted; materialize
            // each survivor's original id + version so the rewrite preserves row identity.
            var srcIds = materializeIds ? new List<Int64Array?>() : null;
            var srcVers = materializeIds ? new List<Int64Array?>() : null;
            var absOut = new List<Int64Array?>();
            var outputBatches = new List<RecordBatch>();
            var outTracking = materializeIds ? new List<(Int64Array Ids, Int64Array Vers)?>() : null;
            // Change Data Feed: the rows this delete removes, captured as they stream past (a copy-on-write
            // delete rewrites the file, so nothing on disk afterwards holds them).
            var deletedBatches = cdfEnabled ? new List<RecordBatch>() : null;
            // Paired 1:1 with deletedBatches: each deleted row's identity as it was before the rewrite.
            var deletedTracking = cdfEnabled ? new List<(Int64Array? Ids, Int64Array? Vers)>() : null;
            long deletedHere = 0;
            int bi = -1;
            var read = new DmlReadBuffers();
            BatchLease? changeLease = null;
            try
            {
                await foreach (var batch in ReadFileAsync(addFile, null, snapshot, cancellationToken,
                                                          srcIds, srcVers, absOut).ConfigureAwait(false))
                {
                    bi++;
                    var absPos = bi < absOut.Count ? absOut[bi] : null;
                    var batchIds = srcIds is not null && bi < srcIds.Count ? srcIds[bi] : null;
                    var batchVers = srcVers is not null && bi < srcVers.Count ? srcVers[bi] : null;
                    var raw = read.Add(batch, absPos, batchIds, batchVers);
                    var keepRows = new List<int>();
                    var delRows = cdfEnabled ? new List<int>() : null;
                    for (int i = 0; i < batch.Length; i++)
                    {
                        long abs = absPos is not null && i < absPos.Length && !absPos.IsNull(i)
                            ? absPos.GetValue(i)!.Value : i;
                        if (targets.Contains(abs))
                        {
                            deletedHere++;
                            delRows?.Add(i);
                        }
                        else
                        {
                            keepRows.Add(i);
                        }
                    }

                    if (keepRows.Count == batch.Length && batch.Length > 0)
                    {
                        // Kept whole: released with the file, once the rewrite has written it.
                        outputBatches.Add(batch);
                        outTracking?.Add(batchIds is not null && batchVers is not null
                            ? (batchIds, batchVers) : ((Int64Array, Int64Array)?)null);
                        continue;
                    }

                    // Gathered from: released now, but what the gathers share.
                    var handedOn = new List<IArrowArray?>(6);
                    if (delRows is { Count: > 0 })
                    {
                        var deleted = TakeRowsFromBatch(batch, delRows);
                        var tracking = (
                            batchIds is not null ? TakeIds(batchIds, delRows) : null,
                            batchVers is not null ? TakeIds(batchVers, delRows) : null);
                        deletedBatches!.Add(deleted);
                        deletedTracking!.Add(tracking);
                        handedOn.AddRange([deleted, tracking.Item1, tracking.Item2]);
                    }
                    if (keepRows.Count > 0)
                    {
                        var kept = TakeRowsFromBatch(batch, keepRows);
                        var tracking = batchIds is not null && batchVers is not null
                            ? (TakeIds(batchIds, keepRows), TakeIds(batchVers, keepRows))
                            : ((Int64Array, Int64Array)?)null;
                        outputBatches.Add(kept);
                        outTracking?.Add(tracking);
                        handedOn.AddRange([kept, tracking?.Item1, tracking?.Item2]);
                    }
                    DmlReadBuffers.ReleaseBatch(raw, handedOn);
                }

                if (deletedHere == 0)
                    continue;
                totalDeleted += deletedHere;

                var (remove, add, addedRows) = await RewriteRowsToNewFileAsync(
                    snapshot, addFile, mappingMode, outputBatches, outTracking, materializeIds,
                    matRowIdName, matRowVerName, assignRowIds, nextRowId, newVersion,
                    cancellationToken, written).ConfigureAwait(false);
                actions.Add(remove);
                removedPaths.Add(addFile.Path);
                if (add is not null)
                {
                    actions.Add(add);
                    if (assignRowIds)
                        nextRowId += addedRows;
                }

                // The deleted rows, into the operation's change files. Without them the reader would INFER the feed from
                // remove(old)+add(new) — reporting every surviving row as deleted and re-inserted; a version that
                // carries cdc actions is read cdc-only, so these rows are the whole truth of the change.
                if (deletedBatches is not null)
                {
                    changeLease = read.HandToChangeFiles(ChangeRows(deletedBatches, deletedTracking));
                    for (int b = 0; b < deletedBatches.Count; b++)
                    {
                        var trk = deletedTracking![b];
                        await changeData!.AddAsync(
                            deletedBatches[b], DeltaLake.ChangeDataFeed.CdfConfig.Delete,
                            addFile.PartitionValues, cancellationToken, trk.Ids, trk.Vers, changeLease)
                            .ConfigureAwait(false);
                    }
                }
            }
            finally
            {
                // The change files release their rows once written; without any, everything read goes now.
                (changeLease ?? read.HandToChangeFiles(ChangeRows(deletedBatches, deletedTracking))).Dispose();
            }
        }

        if (changeData is not null)
            actions.AddRange(await changeData.CompleteAsync(cancellationToken).ConfigureAwait(false));

        if (actions.Count > 0 && assignRowIds && nextRowId > snapshot.RowIdHighWaterMark)
            actions.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(nextRowId));

        return new CopyOnWriteDeleteActions(actions, removedPaths, totalDeleted, nextRowId);
    }

    /// <summary>
    /// A <see cref="RowSelection"/> naming a file the snapshot's active set does not hold. Unlike a stale
    /// ORDINAL, which cannot be told from a fresh one, a stale PATH is detectable — so it is reported instead
    /// of skipped, which is the whole point of keying the DML boundary by path.
    /// </summary>
    private static InvalidOperationException StaleSelectionPath(string path, Snapshot.Snapshot snapshot) =>
        new($"The row selection names '{path}', which is not an active file at version {snapshot.Version} — "
            + "a concurrent commit removed or rewrote it since the selection was built. Re-read the rows and "
            + "rebuild the selection, or stage the delete on a DeltaTransaction, whose commit loop reconciles "
            + "a concurrently-rewritten file for you.");

    // Physical-writes the rewritten output batches for one file and returns the remove(old)+add(new) pair (Add is
    // null when every row was deleted → whole-file remove). Shared by the copy-on-write UPDATE, DeleteRowsAsync and
    // UpdateRowsAsync. With targetPartition (tracked, so physical-keyed under column mapping) the add goes to that
    // partition instead of the source's: an UPDATE that changed a row's partition values writes the moved rows
    // there, and only one of the calls for a source file contributes its remove.
    private async ValueTask<(RemoveFile Remove, AddFile? Add, long AddedRows)> RewriteRowsToNewFileAsync(
        Snapshot.Snapshot snapshot, Actions.AddFile source, ColumnMappingMode mappingMode,
        IReadOnlyList<RecordBatch> outputBatches,
        IReadOnlyList<(Int64Array Ids, Int64Array Vers)?>? outTracking,
        bool materializeIds, string? matRowIdName, string? matRowVerName,
        bool assignRowIds, long baseRowId, long newVersion,
        CancellationToken cancellationToken,
        WrittenFileLedger? written = null,
        IReadOnlyDictionary<string, string>? targetPartition = null)
    {
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var remove = new RemoveFile
        {
            Path = source.Path,
            DeletionTimestamp = now,
            DataChange = true,
            ExtendedFileMetadata = true,
            PartitionValues = source.PartitionValues,
            Size = source.Size,
            DeletionVector = source.DeletionVector, // rewritten file has the DV's deletions applied
            BaseRowId = source.BaseRowId,
            DefaultRowCommitVersion = source.DefaultRowCommitVersion,
        };

        long addedRows = 0;
        foreach (var b in outputBatches)
            addedRows += b.Length;
        if (addedRows == 0)
            return (remove, null, 0); // every row deleted — drop the file outright

        CommitSchemaValidation.EnsureNoVoidForDataWrite(snapshot.Schema);

        // Reuse the source path's ENCODED prefix verbatim (partition dir) for the add — never re-encode, which would
        // double-encode a non-ASCII partition value — and its DECODED form for the write. A moved group's directory
        // is built as the append path builds it, then encoded once.
        // A source outside the table (a shallow clone's) gives no directory: the rewrite is written under this table,
        // in the partition directory the append path would pick, never beside another table's files.
        string encodedDir = "";
        IReadOnlyDictionary<string, string>? partitionForDir = targetPartition;
        if (partitionForDir is null)
        {
            if (_locator.EncodedDirectoryForRewrite(source.Path) is { } sourceDir)
                encodedDir = sourceDir;
            else
                partitionForDir = source.PartitionValues;
        }
        if (partitionForDir is not null)
        {
            string partDir = BuildPartitionPath(partitionForDir);
            if (partDir.Length > 0)
                encodedDir = DeltaPath.Encode(partDir) + "/";
        }
        string baseName = $"{Guid.NewGuid():N}.parquet";
        string newFileName = EngineeredWood.DeltaLake.DeltaPath.Decode(encodedDir) + baseName;
        // Recorded before the write. The SOURCE file is deliberately not recorded: it stays the table's data
        // until the commit that replaces it lands.
        written?.Record(newFileName);

        // Read rows carry the partition columns the read path materializes; a data file never stores them (the
        // values live in add.partitionValues). Dropping them here keeps the rewrite's layout and statistics
        // identical to what the append path produces for the same rows.
        var dataBatches = new List<RecordBatch>(outputBatches.Count);
        foreach (var ob in outputBatches)
        {
            dataBatches.Add(Partitioning.PartitionUtils.RemovePartitionColumns(
                ob, snapshot.Metadata.PartitionColumns));
        }

        // Canonical Arrow forms, as in the UPDATE rewrite: these rows were read back from a file. Nullability from the
        // table schema, as the append path takes it (#651), but across the whole file: every batch here is a row group
        // of one file, whose schema the first fixes. An updater's rows come first and may declare a column NOT NULL
        // that the copied rows after them hold NULLs in (a NOT NULL column with an old null is written optional).
        var physicalBatches = new List<RecordBatch>(dataBatches.Count);
        foreach (var dataBatch in dataBatches)
        {
            physicalBatches.Add(NormalizeUnlessHostOwnsBytes(
                ColumnMappingRecursive.ToPhysical(dataBatch, snapshot.Schema, mappingMode)));
        }
        var relabeled = TableNullability.ApplyToOneFile(
            physicalBatches, PhysicalArrowFields(snapshot.Schema, mappingMode));

        // IcebergCompat stores the partition values in the data file too, as the append path writes them: the values
        // of the partition the new file joins, which for rows an UPDATE moved is their new one. They go into the
        // written file alone; the statistics describe the data columns. On V3 the materialized row-tracking columns
        // carry Iceberg's row-lineage field ids, as the rolling writer stamps them on compaction output (#756).
        var partitionColumns = snapshot.Metadata.PartitionColumns;
        Dictionary<string, string>? materialized = null;
        IReadOnlyDictionary<string, string>? logicalToPhysical = null;
        if (partitionColumns.Count > 0 && Schema.IcebergCompat.RequiresPartitionMaterialization(
                Schema.IcebergCompat.GetVersion(snapshot.Metadata.Configuration)))
        {
            // The values the new add carries, read as a reader reads them: the file then holds the values a read of
            // the table gives (a source written by an older engineered-wood may be keyed by logical name).
            logicalToPhysical = ColumnMapping.BuildLogicalToPhysicalMap(snapshot.Schema, mappingMode);
            materialized = Partitioning.PartitionUtils.LogicalPartitionValues(
                targetPartition ?? source.PartitionValues, partitionColumns, logicalToPhysical);
        }
        var lineageIds = Schema.IcebergCompat.RowTrackingFieldIds(snapshot.Metadata.Configuration);

        var writeBatches = new List<RecordBatch>(dataBatches.Count);
        var statsBatches = new List<RecordBatch>(dataBatches.Count);
        for (int k = 0; k < relabeled.Count; k++)
        {
            var physicalBatch = relabeled[k];
            SchemaConverter.ThrowIfUnwritableType(physicalBatch.Schema, convertibleTypesAllowed: HostOwnsBytes);
            // Statistics are keyed by PHYSICAL name, as the append path keys them (see the UPDATE rewrite).
            statsBatches.Add(physicalBatch);
            if (materialized is not null)
            {
                physicalBatch = Partitioning.PartitionUtils.AppendPartitionColumns(
                    physicalBatch, materialized, snapshot.Schema, partitionColumns, logicalToPhysical!);
            }
            if (!_options.EmitVariantLogicalType)
                physicalBatch = VariantColumnCoercion.StripAnnotation(physicalBatch);
            if (materializeIds && outTracking is not null && outTracking[k] is { } trk)
            {
                physicalBatch = RowTracking.RowTrackingWriter.AddRowIdAndCommitVersionColumns(
                    physicalBatch, trk.Ids, trk.Vers, matRowIdName!, matRowVerName!, nullable: true);
                if (lineageIds is not null)
                    physicalBatch = RollingDataFileWriter.WithColumnFieldIds(physicalBatch, lineageIds);
            }
            writeBatches.Add(physicalBatch);
        }

        var statsSelection = StatsSelection(snapshot.Schema, snapshot.Metadata);
        var fileStats = new Stats.StatsCollector.Accumulator(statsSelection);
        foreach (var batch in statsBatches)
            fileStats.Add(batch);
        // Variant bounds come from the written file's footer, as the append path takes them (#675): from the
        // footer EW just wrote, or read back from a host writer's file.
        var fileSchema = writeBatches[0].Schema;

        long fileSize;
        EngineeredWood.Parquet.Metadata.FileMetaData? writtenFooter = null;
        if (_options.DataFileWriter is { } rewriteWriter)
        {
            fileSize = await rewriteWriter.WriteAsync(
                writeBatches.ToAsyncEnumerable(), newFileName, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await using var file = await _fs.CreateAsync(
                newFileName, cancellationToken: cancellationToken).ConfigureAwait(false);
            await using var writer = new Parquet.ParquetFileWriter(
                file, ownsFile: false, DataFileWriteOptions(snapshot));
            foreach (var batch in writeBatches)
                await writer.WriteRowGroupAsync(batch, cancellationToken).ConfigureAwait(false);
            await writer.CloseAsync(cancellationToken).ConfigureAwait(false);
            fileSize = file.Position;
            writtenFooter = writer.WrittenMetadata;
        }
        if (await Stats.VariantFooterStats.OfWrittenFileAsync(
                writtenFooter, _fs, newFileName, fileSize, fileSchema,
                VariantShreddingConfig.AllowsShreddedWrites(snapshot.Protocol, snapshot.Metadata.Configuration),
                statsSelection.StringPrefixLength, cancellationToken).ConfigureAwait(false) is { } bounds)
        {
            fileStats.AddVariantBounds(bounds);
        }

        var add = new AddFile
        {
            Path = encodedDir + baseName,
            PartitionValues = targetPartition ?? source.PartitionValues,
            Size = fileSize,
            ModificationTime = now,
            DataChange = true,
            Stats = fileStats.Serialize(),
            BaseRowId = assignRowIds ? baseRowId : null,
            DefaultRowCommitVersion = assignRowIds ? newVersion : null,
        };
        return (remove, add, addedRows);
    }

    /// <summary>
    /// The rows of one file an UPDATE rewrites, sorted by where they now belong (#519). A row whose partition values
    /// the update left alone stays in the source file's partition, under its stored spelling; a row whose values it
    /// changed moves to the partition they name, as delta-spark's UPDATE writes it. Without this, the rewrite took
    /// the source's partition values for every row and the change was silently lost.
    /// </summary>
    /// <remarks>
    /// A row stays when its values format to the same key as the source's: each read row carries the source's values
    /// as typed columns, so formatting one gives that key without re-parsing the stored strings, whose spelling (a
    /// timestamp's precision, a decimal's trailing zeros) may not be the one the formatter writes.
    /// </remarks>
    private sealed class PartitionRouter
    {
        private readonly IReadOnlyList<string> _partitionColumns;
        private readonly IReadOnlyDictionary<string, string> _logicalToPhysical;
        private string? _sourceKey;
        private readonly Dictionary<string, RewriteGroup> _moved = new(StringComparer.Ordinal);

        /// <summary>A router for a file routed as it is read: each batch is shown to <see cref="See"/> before it is
        /// routed.</summary>
        public PartitionRouter(Snapshot.Snapshot snapshot, ColumnMappingMode mappingMode, bool tracked)
        {
            _partitionColumns = snapshot.Metadata.PartitionColumns;
            _logicalToPhysical = ColumnMapping.BuildLogicalToPhysicalMap(snapshot.Schema, mappingMode);
            Stay = new RewriteGroup(null, tracked);
            _tracked = tracked;
        }

        /// <param name="sourceRow">A batch read from the source file, so carrying its partition values; null
        /// when nothing was read, in which case every row stays.</param>
        public PartitionRouter(
            Snapshot.Snapshot snapshot, ColumnMappingMode mappingMode, RecordBatch? sourceRow, bool tracked)
            : this(snapshot, mappingMode, tracked)
        {
            if (sourceRow is not null)
                See(sourceRow);
        }

        /// <summary>Takes the source file's partition values from <paramref name="sourceRow"/>, a batch read from it,
        /// unless an earlier batch gave them. Until a batch with rows is seen, every row stays.</summary>
        public void See(RecordBatch sourceRow)
        {
            if (_sourceKey is null && _partitionColumns.Count > 0 && sourceRow.Length > 0)
                _sourceKey = Partitioning.PartitionUtils.GroupRows(sourceRow.Slice(0, 1), _partitionColumns)[0].Key;
        }

        private readonly bool _tracked;

        /// <summary>The rows still in the source file's partition.</summary>
        public RewriteGroup Stay { get; }

        /// <summary>The stayers first, then each partition rows moved to, in the order first seen.</summary>
        public IEnumerable<RewriteGroup> Groups => new[] { Stay }.Concat(_moved.Values);

        /// <summary>Adds <paramref name="batch"/>'s rows to their groups. Only a batch the update changed
        /// (<paramref name="mayMove"/>) is examined; the others stay whole.</summary>
        public void Add(RecordBatch batch, (Int64Array Ids, Int64Array Vers)? tracking, bool mayMove)
        {
            if (!mayMove)
            {
                Stay.Add(batch, tracking);
                return;
            }

            foreach (var (target, key, part, aligned) in Split(batch, tracking?.Ids, tracking?.Vers))
            {
                var trk = tracking is null ? ((Int64Array, Int64Array)?)null : (aligned[0]!, aligned[1]!);
                if (target is null)
                {
                    Stay.Add(part, trk);
                    continue;
                }
                if (!_moved.TryGetValue(key, out var group))
                    _moved[key] = group = new RewriteGroup(target, _tracked);
                group.Add(part, trk);
            }
        }

        /// <summary>
        /// <paramref name="batch"/>'s rows by destination, each part with the per-row arrays in
        /// <paramref name="aligned"/> taken to match. <c>Target</c> is null for the rows that stay, and otherwise the
        /// partition values the rows moved to, keyed as the log tracks them (physical names under column mapping).
        /// </summary>
        public List<(IReadOnlyDictionary<string, string>? Target, string Key, RecordBatch Batch, Int64Array?[] Aligned)>
            Split(RecordBatch batch, params Int64Array?[] aligned)
        {
            if (_sourceKey is null || batch.Length == 0)
                return [(null, "", batch, aligned)];

            var groups = Partitioning.PartitionUtils.GroupRows(batch, _partitionColumns);
            if (groups.Count == 1 && groups[0].Key == _sourceKey)
                return [(null, _sourceKey, batch, aligned)];

            var result = new List<(IReadOnlyDictionary<string, string>?, string, RecordBatch, Int64Array?[])>(
                groups.Count);
            foreach (var (values, key, rows) in groups)
            {
                var part = rows.Count == batch.Length ? batch : TakeRowsFromBatch(batch, rows);
                var partAligned = aligned
                    .Select(a => a is null || rows.Count == batch.Length ? a : TakeIds(a, rows))
                    .ToArray();
                result.Add((key == _sourceKey ? null : Tracked(values), key, part, partAligned));
            }
            return result;
        }

        private IReadOnlyDictionary<string, string> Tracked(Dictionary<string, string> values)
        {
            if (_logicalToPhysical.Count == 0)
                return values;
            var tracked = new Dictionary<string, string>(values.Count);
            foreach (var kv in values)
                tracked[_logicalToPhysical.TryGetValue(kv.Key, out var p) ? p : kv.Key] = kv.Value;
            return tracked;
        }
    }

    /// <summary>One destination of a rewritten file's rows: its batches, and their row-tracking identity.</summary>
    private sealed class RewriteGroup(IReadOnlyDictionary<string, string>? target, bool tracked)
    {
        /// <summary>The partition the rows moved to (tracked keys), or null for the source's own.</summary>
        public IReadOnlyDictionary<string, string>? Target { get; } = target;

        public List<RecordBatch> Batches { get; } = [];

        public List<(Int64Array Ids, Int64Array Vers)?>? Tracking { get; } = tracked ? [] : null;

        public void Add(RecordBatch batch, (Int64Array Ids, Int64Array Vers)? tracking)
        {
            Batches.Add(batch);
            Tracking?.Add(tracking);
        }
    }

    /// <summary>
    /// Writes each of <paramref name="router"/>'s groups as its own file and adds the source's remove followed by
    /// their adds to <paramref name="actions"/>. Returns the next free row id.
    /// </summary>
    /// <param name="removeSource">False adds only the new files: the caller keeps the source, masking the rows it
    /// replaced with a deletion vector (a MERGE that writes them).</param>
    private async ValueTask<long> WriteRewriteGroupsAsync(
        Snapshot.Snapshot snapshot, Actions.AddFile source, ColumnMappingMode mappingMode, PartitionRouter router,
        bool materializeIds, string? matRowIdName, string? matRowVerName,
        bool assignRowIds, long nextRowId, long newVersion, List<DeltaAction> actions,
        WrittenFileLedger? written, CancellationToken cancellationToken, bool removeSource = true)
    {
        RemoveFile? remove = null;
        var adds = new List<DeltaAction>();
        foreach (var group in router.Groups)
        {
            var (groupRemove, add, addedRows) = await RewriteRowsToNewFileAsync(
                snapshot, source, mappingMode, group.Batches, group.Tracking, materializeIds,
                matRowIdName, matRowVerName, assignRowIds, nextRowId, newVersion,
                cancellationToken, written, group.Target).ConfigureAwait(false);
            remove ??= groupRemove;
            if (add is null)
                continue;
            adds.Add(add);
            if (assignRowIds)
                nextRowId += addedRows;
        }
        if (removeSource)
            actions.Add(remove!);
        actions.AddRange(adds);
        return nextRowId;
    }

    /// <summary>
    /// Per-file copy-on-write UPDATE of exactly the rows named by <paramref name="selection"/> — the companion
    /// to <see cref="DeleteRowsAsync"/> at <see cref="RowDeleteMode.CopyOnWrite"/>. Only files the selection
    /// names are rewritten: each such file's user batches are read (DV-filtered, in position order) and handed
    /// to <paramref name="rewriteFile"/> — which returns the SAME rows with the SET columns modified on the
    /// selected positions (the caller owns that typed logic; it MUST return one batch per source batch with
    /// identical row counts) — then re-written as plain <c>remove</c>+<c>add</c>. Row tracking is preserved (an
    /// UPDATED row's commit version advances to this commit; untouched rows keep theirs). With
    /// <c>delta.enableChangeDataFeed</c> each touched row's before/after values are written as
    /// <c>update_preimage</c>/<c>update_postimage</c> change files. On an IcebergCompat table the rewritten files are written as appends
    /// are (#756). Returns the committed version (or the current version if nothing matched).
    /// <para>The selected rows are the post-image, checked as <see cref="UpdateAsync(Func{RecordBatch, BooleanArray}, Func{RecordBatch, RecordBatch}, CancellationToken, CommitProperties?, RowDeleteMode?)"/>
    /// checks its own: generated columns are recomputed from the new values (whatever <paramref name="rewriteFile"/>
    /// put in them), then CHECK constraints, invariants and NOT NULL are evaluated. The other rows are copied
    /// through unchecked. A selected row may land later in the rewritten file than it was.</para>
    /// <para>Unlike <c>UpdateAsync</c>, a changed identity value is not refused: the host owns the statement's
    /// semantics, including whether its UPDATE may set an identity column (#654). The table's high-water mark does
    /// not follow a value the host sets, so a later insert can issue it again.</para>
    /// </summary>
    /// <param name="rewriteFile">Receives <c>(path, sourceBatches, absolutePositionsPerBatch)</c>. The PATH is
    /// the file's <c>add.path</c> — the same key the selection is built on, so a host that computed its new
    /// values per file looks them up directly rather than resolving an ordinal that may have moved.
    /// <c>absolutePositionsPerBatch[b][i]</c> is the ABSOLUTE in-file position of row <c>i</c> of source batch
    /// <c>b</c>, so <c>(path, position)</c> is the same locator pair the selection and the read side speak, and
    /// a host keying its new values by it substitutes them by an O(1) lookup instead of re-matching on row
    /// content.</param>
    public ValueTask<long> UpdateRowsAsync(
        RowSelection selection,
        Func<string, IReadOnlyList<RecordBatch>, IReadOnlyList<Int64Array>, IReadOnlyList<RecordBatch>> rewriteFile,
        CancellationToken cancellationToken = default,
        CommitProperties? commitProperties = null)
    {
        ThrowIfDisposed();
        if (selection is null)
            throw new ArgumentNullException(nameof(selection));
        if (rewriteFile is null)
            throw new ArgumentNullException(nameof(rewriteFile));
        // The rewrite's output is written before the commit is attempted, and rebaseSafe:false means ANY
        // concurrent commit aborts it — so it collects its own files rather than orphaning a full rewrite.
        return CollectOnFailureAsync(
            written => UpdateRowsCoreAsync(selection, rewriteFile, written, cancellationToken, commitProperties),
            cancellationToken);
    }

    /// <summary>
    /// Copy-on-write UPDATE from a batch of new values — the convenience form for the "update from a host-side
    /// join" scenario, so the caller supplies no substitution code at all and no selection either.
    /// <paramref name="updates"/> carries one row per row to change: the LOCATOR PAIR
    /// (<c>{prefix}file_path</c>, <c>{prefix}row_index</c>) that a read with <c>DeltaRowMetadata.Locator</c>
    /// emits, plus one column per SET column, named by its LOGICAL table-column name and typed to match. For
    /// every source row the pair names, each SET column's value is replaced with the corresponding value from
    /// <paramref name="updates"/> (type-agnostic, via concat + take — no per-type code); all other columns and
    /// rows pass through. A duplicated locator is a caller error (last one wins). Returns the committed version
    /// (or the current version if nothing matched).
    /// <para>An identity column among the SET columns is not refused, as for the other overload: the host owns the
    /// statement's semantics (#654).</para>
    /// </summary>
    public ValueTask<long> UpdateRowsAsync(
        RecordBatch updates,
        string metadataPrefix = RowSelection.DefaultMetadataPrefix,
        CancellationToken cancellationToken = default,
        CommitProperties? commitProperties = null)
    {
        ThrowIfDisposed();
        if (updates is null)
            throw new ArgumentNullException(nameof(updates));
        if (metadataPrefix is null)
            throw new ArgumentNullException(nameof(metadataPrefix));

        string pathName = metadataPrefix + RowSelection.FilePathColumnSuffix;
        string indexName = metadataPrefix + RowSelection.RowIndexColumnSuffix;
        int pathIdx = updates.Schema.GetFieldIndex(pathName);
        int indexIdx = updates.Schema.GetFieldIndex(indexName);
        if (pathIdx < 0 || indexIdx < 0)
            throw new ArgumentException(
                $"updates must carry the locator pair '{pathName}' (Utf8) and '{indexName}' (Int64) — read the "
                + "rows with DeltaReadOptions { Metadata = DeltaRowMetadata.Locator } and the same prefix.",
                nameof(updates));
        if (updates.Column(pathIdx) is not StringArray pathArray)
            throw new ArgumentException($"updates column '{pathName}' must be Utf8.", nameof(updates));
        if (updates.Column(indexIdx) is not Int64Array indexArray)
            throw new ArgumentException($"updates column '{indexName}' must be Int64.", nameof(updates));

        // (path, absolute position) → its row index in `updates`, and the SET columns (everything but the pair).
        var updIndexByLocator = new Dictionary<(string Path, long Position), int>(updates.Length);
        var positionsByPath = new Dictionary<string, IReadOnlyCollection<long>>(StringComparer.Ordinal);
        for (int i = 0; i < updates.Length; i++)
        {
            if (pathArray.IsNull(i) || indexArray.IsNull(i))
                continue;
            string path = pathArray.GetString(i);
            long position = indexArray.GetValue(i)!.Value;
            updIndexByLocator[(path, position)] = i;
            if (!positionsByPath.TryGetValue(path, out var set))
                positionsByPath[path] = set = new HashSet<long>();
            ((HashSet<long>)set).Add(position);
        }

        var setColumns = new List<(string Name, IArrowArray Values)>();
        for (int c = 0; c < updates.ColumnCount; c++)
            if (c != pathIdx && c != indexIdx)
                setColumns.Add((updates.Schema.FieldsList[c].Name, updates.Column(c)));

        return CollectOnFailureAsync(
            written => UpdateRowsCoreAsync(
                RowSelection.ByPath(positionsByPath),
                (path, sourceBatches, positionsPerBatch) =>
                    ApplyLocatorKeyedUpdates(path, sourceBatches, positionsPerBatch, updIndexByLocator, setColumns),
                written,
                cancellationToken,
                commitProperties),
            cancellationToken);
    }

    // Substitutes the SET columns' values at every source row whose (path, absolute position) is in
    // `updIndexByLocator`, pulling the new value from `setColumns` at the mapped index. Type-agnostic: per SET
    // column, concatenate [source column, updates column] and TAKE — source row i takes index i, an updated row
    // takes (sourceLen + updIndex). Untouched columns/rows pass through by reference.
    private static IReadOnlyList<RecordBatch> ApplyLocatorKeyedUpdates(
        string path,
        IReadOnlyList<RecordBatch> sourceBatches,
        IReadOnlyList<Int64Array> positionsPerBatch,
        IReadOnlyDictionary<(string Path, long Position), int> updIndexByLocator,
        IReadOnlyList<(string Name, IArrowArray Values)> setColumns)
    {
        var result = new List<RecordBatch>(sourceBatches.Count);
        for (int b = 0; b < sourceBatches.Count; b++)
        {
            var src = sourceBatches[b];
            var positions = positionsPerBatch[b];

            // take indices: normally i (from the source half); an updated row → src.Length + updIndex.
            List<int>? take = null;
            for (int i = 0; i < src.Length; i++)
            {
                if (!positions.IsNull(i)
                    && updIndexByLocator.TryGetValue((path, positions.GetValue(i)!.Value), out int updIdx))
                {
                    take ??= BuildIdentity(src.Length);
                    take[i] = src.Length + updIdx;
                }
            }
            if (take is null) { result.Add(src); continue; } // no target row in this batch — untouched

            var columns = new IArrowArray[src.ColumnCount];
            for (int c = 0; c < src.ColumnCount; c++)
            {
                string name = src.Schema.FieldsList[c].Name;
                var setCol = setColumns.FirstOrDefault(s => string.Equals(s.Name, name, StringComparison.Ordinal));
                if (setCol.Values is null)
                {
                    columns[c] = src.Column(c); // not a SET column — unchanged
                    continue;
                }
                var combined = ArrowCompute.Concatenate([src.Column(c), setCol.Values]);
                columns[c] = ArrowCompute.Take(combined, take);
            }
            result.Add(new RecordBatch(src.Schema, columns, src.Length));
        }
        return result;
    }

    // The row indices in [0, length) that `rows` (ascending) does not hold.
    private static List<int> Complement(List<int> rows, int length)
    {
        var result = new List<int>(length - rows.Count);
        int next = 0;
        for (int i = 0; i < length; i++)
        {
            if (next < rows.Count && rows[next] == i)
                next++;
            else
                result.Add(i);
        }
        return result;
    }

    private static List<int> BuildIdentity(int n)
    {
        var list = new List<int>(n);
        for (int i = 0; i < n; i++) list.Add(i);
        return list;
    }

    private async ValueTask<long> UpdateRowsCoreAsync(
        RowSelection selection,
        Func<string, IReadOnlyList<RecordBatch>, IReadOnlyList<Int64Array>, IReadOnlyList<RecordBatch>> rewriteFile,
        WrittenFileLedger written,
        CancellationToken cancellationToken,
        CommitProperties? commitProperties)
    {
        using var operationClock = OperationClock.Begin();   // one instant for the operation (#801, #828 review)
        ValidateWriteSupport(CurrentSnapshot);

        var snapshot = CurrentSnapshot;
        if (selection.IsEmpty)
            return snapshot.Version;

        // The updated rows are checked here, as UpdateAsync checks its post-image (#647): generated columns are
        // recomputed, then CHECK constraints, invariants and NOT NULL are evaluated. Created before anything is
        // written, so an expression this writer cannot read still refuses the update up front.
        HonorWriterFeatures(snapshot, isAppend: false, WriteTimeExpressionHandling.ValidatedHere);
        // A rewrite: without the materialized columns every row of the file would get a fresh stable id. Refused
        // as ValidateWritable refuses it for UpdateAsync.
        RejectRowTrackingWrite(snapshot);
        var constraints = DeltaConstraintEnforcer.Create(snapshot);
        var generatedColumns = DeltaGeneratedColumns.Create(snapshot);
        bool checksPostImage = constraints is not null || generatedColumns is not null;

        var mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
        bool assignRowIds = DeltaLake.RowTracking.RowTrackingConfig.IsSupported(snapshot.Protocol);
        bool rowTrackingEnabled = DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(snapshot.Metadata.Configuration);
        var (matRowIdName, matRowVerName) = DeltaLake.RowTracking.RowTrackingConfig
            .TryGetMaterializedColumnNames(snapshot.Metadata.Configuration);
        bool materializeIds = rowTrackingEnabled && matRowIdName is not null && matRowVerName is not null;
        bool cdfEnabled = DeltaLake.ChangeDataFeed.CdfConfig.IsEnabled(snapshot.Metadata.Configuration);
        // Every rewritten file's pre- and post-images go to the same change files, one per partition (#723).
        await using var changeData = cdfEnabled ? NewChangeDataSink(snapshot, written) : null;
        long newVersion = snapshot.Version + 1;
        long nextRowId = assignRowIds ? snapshot.RowIdHighWaterMark : 0;
        long totalUpdated = 0;

        var actions = new List<DeltaAction>();
        var removedPaths = new HashSet<string>(StringComparer.Ordinal);

        var byPath = ActiveFilesByPath(snapshot);
        foreach (var kvp in selection.Entries)
        {
            if (!byPath.TryGetValue(kvp.Key, out var addFile))
                throw StaleSelectionPath(kvp.Key, snapshot);
            var targets = RowSelection.AsSet(kvp.Value);

            var srcIds = materializeIds ? new List<Int64Array?>() : null;
            var srcVers = materializeIds ? new List<Int64Array?>() : null;
            var absOut = new List<Int64Array?>();
            var userBatches = new List<RecordBatch>();
            await foreach (var batch in ReadFileAsync(addFile, null, snapshot, cancellationToken,
                                                      srcIds, srcVers, absOut).ConfigureAwait(false))
            {
                userBatches.Add(batch);
            }
            if (userBatches.Count == 0)
                continue;

            // Per-batch ABSOLUTE positions (row-aligned), so the rewriter can key its new values by the same
            // (path, position) locator the selection speaks.
            var positionsPerBatch = new List<Int64Array>(userBatches.Count);
            for (int bi = 0; bi < userBatches.Count; bi++)
            {
                var absPos = bi < absOut.Count ? absOut[bi] : null;
                var pb = new Int64ArrayWriter(userBatches[bi].Length);
                for (int i = 0; i < userBatches[bi].Length; i++)
                {
                    long abs = absPos is not null && i < absPos.Length && !absPos.IsNull(i)
                        ? absPos.GetValue(i)!.Value : i;
                    pb.Append(abs);
                }
                positionsPerBatch.Add(pb.Build());
            }

            // The caller rebuilds each batch's rows with the SET columns modified on the matched positions.
            var rewritten = rewriteFile(addFile.Path, userBatches, positionsPerBatch);
            if (rewritten.Count != userBatches.Count)
                throw new InvalidOperationException(
                    "UpdateRowsAsync: rewriteFile must return one batch per source batch.");
            // The write path's partition rule, since a changed partition value moves its row (#519): canonical
            // Arrow forms, an empty string stored as null, and a NULL the table declares impossible refused.
            // When the post-image is prepared below, the NULL is refused there instead, after the generated
            // columns are recomputed: a generated partition value the rewriter left null is the expression's to
            // fill, not a refusal. The rows the selection does not name are checked for it as they are routed.
            var partitionColumns = snapshot.Metadata.PartitionColumns;
            if (partitionColumns.Count > 0)
            {
                foreach (var b in rewritten)
                    ThrowIfPartitionColumnsRetyped(b, snapshot, "UpdateRowsAsync");
                rewritten = rewritten
                    .Select(b => Partitioning.PartitionUtils.NormalizePartitionValues(
                        WriteTypeNormalization.NormalizeColumns(b, partitionColumns),
                        partitionColumns, snapshot.Schema, refuseNulls: !checksPostImage))
                    .ToList();
            }
            RecordBatch RefuseNullPartitionValues(RecordBatch rows) =>
                checksPostImage && partitionColumns.Count > 0
                    ? Partitioning.PartitionUtils.NormalizePartitionValues(
                        rows, partitionColumns, snapshot.Schema, refuseNulls: true)
                    : rows;

            // Build the materialized id/version arrays (an UPDATED row's version advances to this commit) and
            // count the rows actually matched in this file. Each output segment is routed with its tracking and
            // whether it may move partition.
            var segments = new List<(RecordBatch Rows, (Int64Array Ids, Int64Array Vers)? Tracking, bool MayMove)>();
            // Change Data Feed: the pre/post image of exactly the rows this update touched, paired per source
            // batch (the rewriter preserves batch structure and row order, so index i means the same row in both).
            var changePairs = cdfEnabled
                ? new List<(RecordBatch Pre, RecordBatch Post, Int64Array? Ids, Int64Array? PreVers)>()
                : null;
            long updatedHere = 0;
            var touched = new bool[userBatches.Count];
            for (int bi = 0; bi < userBatches.Count; bi++)
            {
                var src = userBatches[bi];
                if (rewritten[bi].Length != src.Length)
                    throw new InvalidOperationException(
                        "UpdateRowsAsync: rewriteFile must preserve each batch's row count.");
                var absPos = bi < absOut.Count ? absOut[bi] : null;
                var batchIds = srcIds is not null && bi < srcIds.Count ? srcIds[bi] : null;
                var batchVers = srcVers is not null && bi < srcVers.Count ? srcVers[bi] : null;
                Int64ArrayWriter? idb = materializeIds ? new Int64ArrayWriter(src.Length) : null;
                Int64ArrayWriter? vdb = materializeIds ? new Int64ArrayWriter(src.Length) : null;
                var matchedRows = new List<int>();
                for (int i = 0; i < src.Length; i++)
                {
                    long abs = absPos is not null && i < absPos.Length && !absPos.IsNull(i)
                        ? absPos.GetValue(i)!.Value : i;
                    bool updated = targets.Contains(abs);
                    if (updated)
                    {
                        updatedHere++;
                        touched[bi] = true;
                        matchedRows.Add(i);
                    }
                    if (materializeIds)
                    {
                        long? id = batchIds is not null && !batchIds.IsNull(i) ? batchIds.GetValue(i) : null;
                        if (id is { } iv) idb!.Append(iv); else idb!.AppendNull();
                        long? ver = updated
                            ? newVersion
                            : (batchVers is not null && !batchVers.IsNull(i) ? batchVers.GetValue(i) : (long?)null);
                        if (ver is { } vv) vdb!.Append(vv); else vdb!.AppendNull();
                    }
                }
                (Int64Array Ids, Int64Array Vers)? tracking =
                    materializeIds ? (idb!.Build(), vdb!.Build()) : null;
                RecordBatch? postImage = null;
                if (checksPostImage && matchedRows.Count > 0)
                {
                    // The selected rows go through UpdateAsync's post-image preparation: generated columns
                    // recomputed from the new values (the host's copy still carries the old ones, and Spark does
                    // not let an UPDATE assign one), then the constraints, invariants and NOT NULL checked. Only
                    // these rows: the rest are copied through, as UpdateAsync copies the rows its predicate did
                    // not match, so they are routed separately and keep their partition.
                    postImage = PreparePostImage(
                        TakeRowsFromBatch(rewritten[bi], matchedRows), snapshot, generatedColumns, constraints);
                    segments.Add((postImage, tracking is { } t
                        ? (TakeIds(t.Ids, matchedRows), TakeIds(t.Vers, matchedRows))
                        : null, MayMove: true));
                    var keptRows = Complement(matchedRows, src.Length);
                    if (keptRows.Count > 0)
                    {
                        var kept = RefuseNullPartitionValues(TakeRowsFromBatch(rewritten[bi], keptRows));
                        segments.Add((kept, tracking is { } k
                            ? (TakeIds(k.Ids, keptRows), TakeIds(k.Vers, keptRows))
                            : null, MayMove: false));
                    }
                }
                else
                {
                    // The post-image's NOT NULL columns (#514). Only the selected rows, as UPDATE checks only its
                    // post-image: the rest are copied through, and re-checking them would refuse this update over
                    // a null an earlier writer left behind. Read in place rather than gathered: a host writer's
                    // batch may hold a representation (a dictionary) the gather does not take.
                    DeltaNotNullEnforcer.Validate(rewritten[bi], snapshot.Schema, rows: matchedRows);
                    segments.Add((RefuseNullPartitionValues(rewritten[bi]), tracking, touched[bi]));
                }
                if (cdfEnabled && matchedRows.Count > 0)
                {
                    // Both images are the same rows, so one id array serves both; the pre-image keeps the
                    // version that last wrote the row, the post-image takes this commit's.
                    changePairs!.Add((
                        TakeRowsFromBatch(src, matchedRows),
                        postImage ?? TakeRowsFromBatch(rewritten[bi], matchedRows),
                        batchIds is not null ? TakeIds(batchIds, matchedRows) : null,
                        batchVers is not null ? TakeIds(batchVers, matchedRows) : null));
                }
            }

            if (updatedHere == 0)
                continue; // no target row actually present in this file — leave it untouched
            totalUpdated += updatedHere;

            // Only a batch holding an updated row can have moved one: the rest are the rows as read.
            var router = new PartitionRouter(
                snapshot, mappingMode, userBatches.FirstOrDefault(b => b.Length > 0), materializeIds);
            foreach (var segment in segments)
                router.Add(segment.Rows, segment.Tracking, mayMove: segment.MayMove);
            nextRowId = await WriteRewriteGroupsAsync(
                snapshot, addFile, mappingMode, router, materializeIds, matRowIdName, matRowVerName,
                assignRowIds, nextRowId, newVersion, actions, written, cancellationToken).ConfigureAwait(false);
            removedPaths.Add(addFile.Path);

            // update_preimage + update_postimage rows for the touched rows, into the operation's change files. As
            // in the copy-on-write DELETE, these replace what the reader would otherwise infer from
            // remove(old)+add(new) — which for a rewrite is every row of the file deleted and re-inserted.
            if (changePairs is not null)
            {
                foreach (var (pre, post, ids, preVers) in changePairs)
                {
                    await changeData!.AddAsync(
                        pre, DeltaLake.ChangeDataFeed.CdfConfig.UpdatePreimage,
                        addFile.PartitionValues, cancellationToken, ids, preVers).ConfigureAwait(false);
                    // Split as the data was: a post-image row belongs to the partition the row now lives in.
                    foreach (var (target, _, part, aligned) in router.Split(post, ids))
                    {
                        await changeData.AddAsync(
                            part, DeltaLake.ChangeDataFeed.CdfConfig.UpdatePostimage,
                            target ?? addFile.PartitionValues, cancellationToken,
                            aligned[0], aligned[0] is { } partIds ? ConstInt64(newVersion, partIds.Length) : null)
                            .ConfigureAwait(false);
                    }
                }
            }
        }

        if (changeData is not null)
            actions.AddRange(await changeData.CompleteAsync(cancellationToken).ConfigureAwait(false));

        if (actions.Count == 0)
            return snapshot.Version;

        if (assignRowIds && nextRowId > snapshot.RowIdHighWaterMark)
            actions.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(nextRowId));

        return await CommitOccAsync(
            snapshot, actions,
            new ReadSet { Files = removedPaths },
            IsolationFor(snapshot, actions), "UPDATE", rebaseSafe: false, cancellationToken,
            written: written, isBlindAppend: false, commitProperties: commitProperties,
            operationMetrics: committing => DmlOperationMetrics.ForUpdate(committing, totalUpdated))
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Reads exactly the rows named by <paramref name="selection"/> — the read-back step a host-driven UPDATE's
    /// post-image is built from. Deletion-vector-excluded rows never match (the read filters them), and files
    /// the selection does not name are not read. Batches come back in the selection's path order; a file
    /// contributing no matching row yields nothing.
    ///
    /// <para>To pair the returned rows with what was asked for, ask for
    /// <see cref="DeltaRowReadOptions.Metadata"/>: batching and deletion-vector filtering both break any
    /// positional correspondence, so a caller must match on a KEY rather than on order.
    /// <see cref="DeltaRowMetadata.Locator"/> gives the same <c>(add.path, absolute position)</c> pair the
    /// selection is built on; <see cref="DeltaRowMetadata.RowAddress"/> gives it packed, for a host whose own
    /// rowid is one integer.</para>
    ///
    /// <para>The STABLE identity to carry through a rewrite is
    /// <see cref="DeltaRowMetadata.RowTracking"/>, resolved per row as the source file's materialized value
    /// where it has one — a rewritten file — else <c>baseRowId + absolute position</c>. That is a different
    /// number from the snapshot-scoped address the selection is built from, and it is the one to hand back to
    /// <see cref="WriteDataFilesAsync"/>' <c>materializedRowIds</c>.</para>
    /// </summary>
    /// <param name="selection">The rows to read, by <c>add.path</c> and absolute in-file position.</param>
    /// <param name="options">Metadata columns, their prefix, and the snapshot to resolve against. Null takes
    /// every default: no metadata columns, and the selection resolved against <see cref="CurrentSnapshot"/>.
    ///
    /// <para><see cref="DeltaRowReadOptions.Metadata"/> is taken exactly as
    /// <see cref="ReadAsync(DeltaReadOptions, CancellationToken)"/> and
    /// <see cref="ReadChangesAsync(DeltaChangeReadOptions, CancellationToken)"/> take it — same flags, same
    /// column names, same combinability.</para></param>
    /// <param name="cancellationToken">Cancels the read.</param>
    public async IAsyncEnumerable<RecordBatch> ReadRowsAsync(
        RowSelection selection,
        DeltaRowReadOptions? options = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (selection is null)
            throw new ArgumentNullException(nameof(selection));
        options ??= new DeltaRowReadOptions();
        if (options.MetadataPrefix is null)
        {
            throw new ArgumentException(
                "DeltaRowReadOptions.MetadataPrefix cannot be null; leave it unset for the default.",
                nameof(options));
        }
        var metadata = options.Metadata;
        var metadataPrefix = options.MetadataPrefix;
        if (options.ResolveAgainst is not null)
            RequireSnapshotOfThisTable(options.ResolveAgainst, nameof(options));
        var snapshot = options.ResolveAgainst ?? CurrentSnapshot;
        ValidateReadMetadata(snapshot, metadata, metadataPrefix);
        var byPath = ActiveFilesByPath(snapshot);

        bool wantAddress = (metadata & DeltaRowMetadata.RowAddress) != 0;
        bool wantLocator = (metadata & DeltaRowMetadata.Locator) != 0;
        bool wantTracking = (metadata & DeltaRowMetadata.RowTracking) != 0;
        var metadataFields = MetadataFields(metadata, metadataPrefix);

        // RowAddress' ordinal is a position in the FULL active set, not in the selection — computed only when
        // asked for, since it costs a sort of every active file to answer for the few the selection names.
        Dictionary<string, int>? ordinalByPath = null;
        if (wantAddress)
        {
            var ordered = OrderedActiveFiles(snapshot);
            ordinalByPath = new Dictionary<string, int>(ordered.Count, StringComparer.Ordinal);
            for (int i = 0; i < ordered.Count; i++)
                ordinalByPath[ordered[i].Path] = i;
        }

        // Resolve every path BEFORE reading any: a stale selection is refused up front rather than after some
        // files' rows have already been returned (and, read in parallel, after later files were started).
        var files = new List<AddFile>();
        var targets = new List<HashSet<long>>();
        var ordinals = new List<int>();
        foreach (var kvp in selection.Entries.OrderBy(k => k.Key, StringComparer.Ordinal))
        {
            if (!byPath.TryGetValue(kvp.Key, out var addFile))
                throw StaleSelectionPath(kvp.Key, snapshot);
            files.Add(addFile);
            targets.Add(RowSelection.AsSet(kvp.Value));
            ordinals.Add(ordinalByPath is not null ? ordinalByPath[kvp.Key] : -1);
        }

        // Read as a scan reads (#633): one unit per (file, row group), up to the scan's window at once within its
        // budget, batches in file order. A row group holding no selected row is skipped unread, and so is a long
        // run of rows inside a kept one wherever its pages can be read alone: the same skip a deletion vector
        // drives. For a point lookup that is most of the file.
        var scanOptions = new DeltaReadOptions();
        var shape = new ScanFileShape(scanOptions, metadataFields, wantAddress, wantLocator, wantTracking);
        RowSkipPredicate? SkipUnselected(int f) => NoTargetIn(targets[f]);

        int window = EffectiveConcurrentReads;
        if (window <= 1)
        {
            await foreach (var unit in PlanScanUnitsAsync(
                               snapshot, scanOptions, files, lookahead: 1, cancellationToken, SkipUnselected)
                               .ConfigureAwait(false))
            {
                try
                {
                    await foreach (var batch in ReadSelectedRowsOfUnitAsync(
                                       unit, shape, targets[unit.File], ordinals[unit.File], ScanReservation.None,
                                       growth: null, cancellationToken).ConfigureAwait(false))
                    {
                        yield return batch;
                    }
                }
                finally
                {
                    unit.Read.Release();
                }
            }
            yield break;
        }

        var budget = new ScanMemoryBudget(_options.MaxBufferedReadBytes, _options.MemoryBudget);
        LastScanBudget = budget;
        var growth = new ParquetFileReader.DecodedGrowth();
        await foreach (var batch in OrderedScan.RunAsync(
                           PlanScanUnitsAsync(snapshot, scanOptions, files, lookahead: window, cancellationToken, SkipUnselected),
                           (unit, reservation, ct) => ReadSelectedRowsOfUnitAsync(
                               unit, shape, targets[unit.File], ordinals[unit.File], reservation, growth, ct),
                           RollingDataFileWriter.EstimatedBytes,
                           static b => b.Dispose(),
                           window,
                           budget,
                           releaseUnit: static unit => unit.Read.Release(),
                           cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            yield return batch;
        }
    }

    /// <summary>
    /// Skips a span of a file holding none of <paramref name="targets"/>, the file positions
    /// <see cref="ReadRowsAsync"/> selects in it: a binary search of them, sorted, for the first at or after the
    /// span's start.
    /// </summary>
    internal static RowSkipPredicate NoTargetIn(IReadOnlyCollection<long> targets)
    {
        var sorted = new long[targets.Count];
        int n = 0;
        foreach (long t in targets)
            sorted[n++] = t;
        System.Array.Sort(sorted);
        return (first, count) =>
        {
            int i = System.Array.BinarySearch(sorted, first);
            if (i < 0)
                i = ~i;
            return i == sorted.Length || sorted[i] >= first + count;
        };
    }

    /// <summary>The rows of one unit (a row group, or through the codec seam a whole file) that
    /// <see cref="ReadRowsAsync"/>' selection names, with the requested metadata columns. Runs on the unit's own
    /// producer when the units are read in parallel.</summary>
    private async IAsyncEnumerable<RecordBatch> ReadSelectedRowsOfUnitAsync(
        ScanUnit unit,
        ScanFileShape shape,
        HashSet<long> targets,
        int fileOrdinal,
        ScanReservation reservation,
        ParquetFileReader.DecodedGrowth? growth,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var metadataFields = shape.MetadataFields;
        bool wantAddress = shape.WantAddress;
        bool wantLocator = shape.WantLocator;
        bool wantTracking = shape.WantTracking;
        var read = unit.Read;
        byte[]? pathBytes = wantLocator
            ? System.Text.Encoding.UTF8.GetBytes(read.AddFile.Path) : null;

        // The pipeline reports each surviving row's ABSOLUTE in-file position (DV-inclusive) and its RESOLVED
        // stable id/version alongside the batch, having stripped the materialized id columns from it — so the
        // position to match on, and the identity to report, both come from here rather than from a column of
        // `batch`. The reservation makes a parallel read wait for the byte budget before each decode, exactly as
        // a scan does. Only the rows the planner kept are decoded, but a kept run still holds unselected ones.
        var source = UnitSource(unit, reservation, growth, cancellationToken);
        await foreach (var fb in ProcessDataFileBatchesAsync(
                           source, read, wantPositions: true, wantTracking, _options.ParquetReadOptions.ByteArrayOutput,
                           cancellationToken).ConfigureAwait(false))
        {
            // Most batches of a file hold no selected row. Every one is released here rather than left to the
            // finalizer: its native buffers would otherwise outlive the budget reservation that covered them.
            // The metadata arrays are copied into new builders below, so they can always go.
            var batch = fb.Batch;
            var absPos = fb.Positions;
            bool releaseSource = true;
            try
            {
                if (absPos is null)
                    continue;
                var rows = new List<int>();
                for (int i = 0; i < batch.Length; i++)
                    if (!absPos.IsNull(i) && targets.Contains(absPos.GetValue(i)!.Value))
                        rows.Add(i);
                if (rows.Count == 0)
                    continue;

                var taken = TakeRowsFromBatch(batch, rows);
                // The source can go once its rows are copied out, unless a view column's taken array still
                // points into the source's data buffers (Take shares those rather than copying them).
                releaseSource = !TakeSharesBuffers(batch.Schema);
                if (metadataFields.Count == 0)
                {
                    yield return taken;
                    continue;
                }

                // Built over the TAKEN rows, in the same flag order ReadCoreAsync uses — the columns describe
                // what is yielded, not what was scanned, so `rows` indexes every builder below.
                var columns = new List<IArrowArray>(metadataFields.Count);
                if (wantAddress)
                {
                    var b = new Int64ArrayWriter(rows.Count);
                    foreach (int i in rows)
                        b.Append(TransientRowAddress.Pack(fileOrdinal, AbsoluteAt(absPos, i)));
                    columns.Add(b.Build());
                }
                if (wantLocator)
                {
                    columns.Add(ArrowCompute.Repeat(
                        Apache.Arrow.Types.StringType.Default, pathBytes!, rows.Count));
                    var b = new Int64ArrayWriter(rows.Count);
                    foreach (int i in rows)
                        b.Append(AbsoluteAt(absPos, i));
                    columns.Add(b.Build());
                }
                if (wantTracking)
                {
                    var matI = fb.RowIds;
                    var matV = fb.Versions;
                    var ib = new Int64ArrayWriter(rows.Count);
                    var vb = new Int64ArrayWriter(rows.Count);
                    foreach (int i in rows)
                    {
                        if (matI is not null && i < matI.Length && !matI.IsNull(i))
                            ib.Append(matI.GetValue(i)!.Value);
                        else
                            ib.AppendNull();
                        if (matV is not null && i < matV.Length && !matV.IsNull(i))
                            vb.Append(matV.GetValue(i)!.Value);
                        else
                            vb.AppendNull();
                    }
                    columns.Add(ib.Build());
                    columns.Add(vb.Build());
                }

                yield return AppendColumns(taken, metadataFields, columns);
            }
            finally
            {
                if (releaseSource)
                    batch.Dispose();
                absPos?.Dispose();
                fb.RowIds?.Dispose();
                fb.Versions?.Dispose();
            }
        }
    }

    /// <summary>Whether <see cref="ArrowCompute.Take(RecordBatch, Apache.Arrow.Schema, List{int})"/> over a
    /// batch of this schema can return arrays that share the source's buffers: a binary or string VIEW column
    /// (at any depth) keeps the source's variadic data buffers, and a DICTIONARY column its dictionary (#794, #823
    /// review), so the source must not be disposed under it.</summary>
    private static bool TakeSharesBuffers(Apache.Arrow.Schema schema)
    {
        foreach (var field in schema.FieldsList)
        {
            if (TakeSharesBuffers(field.DataType))
                return true;
        }
        return false;
    }

    private static bool TakeSharesBuffers(Apache.Arrow.Types.IArrowType type) => type switch
    {
        Apache.Arrow.Types.StringViewType or Apache.Arrow.Types.BinaryViewType => true,
        Apache.Arrow.Types.DictionaryType => true,
        Apache.Arrow.ExtensionType ext => TakeSharesBuffers(ext.StorageType),
        Apache.Arrow.Types.NestedType nested => nested.Fields.Any(f => TakeSharesBuffers(f.DataType)),
        _ => false,
    };

    /// <summary>
    /// ROW-LEVEL rebase for the buffered surface: re-targets a DV DML action set computed against
    /// <paramref name="from"/> onto <paramref name="to"/> when a concurrent writer swapped a touched file's
    /// deletion vector. Per <c>remove</c>+<c>add</c> DV pair (matched by path), by whether the path survived:
    /// <list type="bullet">
    /// <item><b>Still ACTIVE in <paramref name="to"/></b> — the pair re-unions. THIS transaction's
    /// newly-deleted positions (<paramref name="newPositionsByOrdinal"/>, keyed by <paramref name="from"/>'s
    /// path-sorted ordinals) must be DISJOINT from the concurrent deletions (an intersection = the same row
    /// deleted/updated by both ⇒ row-level conflict); disjoint ⇒ the pair re-issues against the CURRENT state
    /// (<c>remove</c>(path, current DV) + <c>add</c>(path, current DV ∪ ours)). When the union hides every row
    /// the <c>add</c> is dropped and the file goes whole; a staged <c>remove</c> with no <c>add</c> (a file this
    /// delete already took whole) gets the same disjointness check, and an <c>add</c> again if a row survives
    /// (#737).</item>
    /// <item><b>REWRITTEN AWAY</b> by a concurrent compaction / copy-on-write UPDATE — the rows are relocated
    /// by STABLE ROW ID onto the new files instead of aborting, through the same Layer 3 (B) remap the
    /// autocommit path uses (<see cref="RemapRowLevelDeletesAsync"/>, reached from
    /// <see cref="ResolveRowLevelDeletesAsync"/> there): the staged pair is dropped and replaced by DV pairs on
    /// the new files. The row's commit version discriminates relocated-untouched from concurrently-modified, so
    /// a row the rewriter also changed is still a row-level conflict. Requires row tracking — without stable
    /// ids to follow, a rewritten-away touched file remains a conflict.</item>
    /// </list>
    /// Post-image adds (paths not in <paramref name="from"/>) get row-tracking
    /// <c>baseRowId</c>/<c>defaultRowCommitVersion</c> re-derived from <paramref name="to"/>, and the
    /// high-water-mark domain rebuilt; the remap's re-adds are NOT post-images — they keep the new files' own
    /// <c>baseRowId</c> and leave the high-water mark alone. Metadata/protocol changes between the snapshots
    /// throw. The caller re-runs commitInfo assembly after the rebase.
    /// </summary>
    public ValueTask<IReadOnlyList<DeltaAction>> RebaseDvDmlActionsAsync(
        IReadOnlyList<DeltaAction> actions,
        IReadOnlyDictionary<int, IReadOnlyCollection<long>> newPositionsByOrdinal,
        Snapshot.Snapshot from,
        Snapshot.Snapshot to,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        // The host owns the vectors only once it has the rebased actions naming them: a rebase that fails part-way
        // (a conflict, an unreadable file or row count, a cancellation) takes back those it already wrote.
        return CollectOnFailureAsync(
            written => RebaseDvDmlActionsCoreAsync(
                actions, newPositionsByOrdinal, from, to, written, cancellationToken),
            cancellationToken);
    }

    private async ValueTask<IReadOnlyList<DeltaAction>> RebaseDvDmlActionsCoreAsync(
        IReadOnlyList<DeltaAction> actions,
        IReadOnlyDictionary<int, IReadOnlyCollection<long>> newPositionsByOrdinal,
        Snapshot.Snapshot from,
        Snapshot.Snapshot to,
        WrittenFileLedger written,
        CancellationToken cancellationToken)
    {
        if (to.Version == from.Version)
        {
            return actions;
        }
        if (!MetadataEquals(from.Metadata, to.Metadata))
        {
            throw new DeltaConflictException(
                DeltaErrorCodes.MetadataChanged,
                "concurrent metadata change (schema/partitioning/configuration) — cannot rebase the transaction");
        }
        if (!ProtocolEquals(from.Protocol, to.Protocol))
        {
            throw new DeltaConflictException(
                DeltaErrorCodes.ProtocolChanged,
                "concurrent protocol change — cannot rebase the transaction");
        }

        // Our newly-deleted positions per path (ordinals resolve against `from` — what they were captured on).
        var fromOrdered = OrderedActiveFiles(from);
        var oursByPath = new Dictionary<string, IReadOnlyCollection<long>>(StringComparer.Ordinal);
        foreach (var kvp in newPositionsByOrdinal)
        {
            if (kvp.Key >= 0 && kvp.Key < fromOrdered.Count)
                oursByPath[fromOrdered[kvp.Key].Path] = kvp.Value;
        }
        var fromByPath = new HashSet<string>(StringComparer.Ordinal);
        foreach (var f in from.ActiveFiles.Values)
            fromByPath.Add(f.Path);
        var toByPath = new Dictionary<string, AddFile>(to.ActiveFiles.Count, StringComparer.Ordinal);
        foreach (var f in to.ActiveFiles.Values)
            toByPath[f.Path] = f;

        bool assignRowIds = DeltaLake.RowTracking.RowTrackingConfig.IsSupported(to.Protocol);
        bool rowTrackingEnabled = DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(to.Metadata.Configuration);
        long nextRowId = assignRowIds ? to.RowIdHighWaterMark : 0;
        bool anyPostImage = false;
        var dvWriter = NewDeletionVectorWriter();
        var rebased = new List<DeltaAction>(actions.Count);

        // Touched files REWRITTEN AWAY concurrently (compaction / copy-on-write UPDATE): their staged DV pairs
        // have nothing left to re-union against, so the rows are relocated by STABLE ROW ID onto the new files
        // instead — the same Layer 3 (B) remap the autocommit path reaches through ResolveRowLevelDeletesAsync.
        // Collected up front so the no-row-tracking conflict aborts before any deletion vector is written.
        List<DeleteDvEdit>? remapEdits = null;
        foreach (var kvp in oursByPath)
        {
            if (toByPath.ContainsKey(kvp.Key))
                continue;
            if (!rowTrackingEnabled)
            {
                throw new DeltaConflictException(
                    DeltaTableErrorCodes.RowLevelConflict,
                    $"concurrent rewrite/compaction of file '{kvp.Key}' this transaction modifies — cannot "
                    + "rebase the buffered transaction (row tracking is disabled, so its rows cannot be "
                    + "remapped by stable id); retry it");
            }
            (remapEdits ??= []).Add(new DeleteDvEdit(
                kvp.Key, kvp.Value as IReadOnlyList<long> ?? [.. kvp.Value]));
        }

        // Likewise a post-image without a row count, which cannot have its row ids re-derived below.
        if (assignRowIds)
        {
            foreach (var action in actions)
            {
                if (action is AddFile add && !fromByPath.Contains(add.Path) && add.DataChange
                    && add.BaseRowId is not null)
                    RowCountForRowIds(add);
            }
        }

        // The touched files the staged actions re-add. One they only remove was removed whole: every row of it was
        // deleted (#737). It still re-unions below, since the rows it removed must not overlap the concurrent
        // deletions, and against the current vector it may again leave a row live and so need a re-add.
        var stagedReAdds = new HashSet<string>(StringComparer.Ordinal);
        foreach (var action in actions)
        {
            if (action is AddFile add && oursByPath.ContainsKey(add.Path))
                stagedReAdds.Add(add.Path);
        }

        // The re-add of a touched file still active in `to`: OUR positions unioned with its CURRENT deletion
        // vector, after the row-level disjointness check against the concurrent deletions. Null when the union
        // hides every row, and the remove alone stands.
        async ValueTask<AddFile?> ReUnionAsync(AddFile current, IReadOnlyCollection<long> ours)
        {
            var currentDeleted = current.DeletionVector is not null
                ? await _dvReader.ReadAsync(current.DeletionVector, cancellationToken).ConfigureAwait(false)
                : RoaringPositionBitmap.Empty;
            long[] oursSorted = RoaringPositionBitmapBuilder.SortedDistinct(ours);
            var added = new List<long>(oursSorted.Length);
            var union = currentDeleted.Union(oursSorted, added);
            int overlap = oursSorted.Length - added.Count;
            if (overlap > 0)
            {
                throw new DeltaConflictException(
                    DeltaTableErrorCodes.RowLevelConflict,
                    $"row-level conflict on file '{current.Path}': {overlap} row(s) this transaction "
                    + "deletes/updates were concurrently deleted or updated — retry the transaction");
            }
            // Before the vector is written: a failed or cancelled read of the row count must leave no
            // vector behind.
            var (hidesEveryRow, reAddStats) = await VectorReAddAsync(current, union, cancellationToken)
                .ConfigureAwait(false);
            if (hidesEveryRow)
                return null;
            var newDv = await dvWriter.CreateAsync(union, cancellationToken).ConfigureAwait(false);
            written.RecordDeletionVector(newDv);
            return current with
            {
                DeletionVector = newDv,
                DataChange = true,
                Stats = reAddStats,
            };
        }

        foreach (var action in actions)
        {
            switch (action)
            {
                case RemoveFile remove when oursByPath.TryGetValue(remove.Path, out var ours):
                {
                    if (!toByPath.TryGetValue(remove.Path, out var current))
                    {
                        // Rewritten away — this pair is replaced wholesale by the remap after the loop.
                        break;
                    }
                    rebased.Add(remove with { DeletionVector = current.DeletionVector });
                    // A whole-file remove has no re-add for the case below to check: check it here.
                    if (!stagedReAdds.Contains(remove.Path)
                        && await ReUnionAsync(current, ours).ConfigureAwait(false) is { } reAdd)
                    {
                        rebased.Add(reAdd);
                    }
                    break;
                }
                case AddFile add when oursByPath.TryGetValue(add.Path, out var ours):
                {
                    if (!toByPath.TryGetValue(add.Path, out var current))
                    {
                        // Rewritten away — handled by the remap, paired with the skipped remove above.
                        break;
                    }
                    if (await ReUnionAsync(current, ours).ConfigureAwait(false) is { } reAdd)
                        rebased.Add(reAdd);
                    break;
                }
                case AddFile add when !fromByPath.Contains(add.Path) && add.DataChange:
                {
                    // Post-image add (a brand-new file): re-derive its row-id range from the snapshot we are
                    // committing onto — concurrent commits may have consumed row-id space.
                    if (assignRowIds && add.BaseRowId is not null)
                    {
                        long rows = RowCountForRowIds(add);
                        rebased.Add(add with
                        {
                            BaseRowId = nextRowId,
                            DefaultRowCommitVersion = to.Version + 1,
                        });
                        nextRowId += rows;
                        anyPostImage = true;
                    }
                    else
                    {
                        rebased.Add(add);
                    }
                    break;
                }
                case Actions.DomainMetadata dm
                    when string.Equals(dm.Domain, DeltaLake.RowTracking.RowTrackingConfig.DomainName,
                                       StringComparison.Ordinal):
                    // Re-emitted after the loop with the re-derived mark.
                    anyPostImage = true;
                    break;
                default:
                    rebased.Add(action);
                    break;
            }
        }
        if (remapEdits is not null)
        {
            // Layer 3 (B): relocate the rewritten-away files' rows by stable id onto the new files. The re-adds
            // are DV pairs on files that already exist in `to`, NOT post-images, so they keep their own
            // baseRowId and consume no row-id space — which is why they are appended outside the loop rather
            // than routed through the post-image case above.
            var resolvedPaths = new HashSet<string>(StringComparer.Ordinal); // the checker bookkeeping the
            // autocommit caller needs; the buffered caller re-validates via CheckLogicalRebaseAsync instead,
            // where the remap's remove(newPath, current DV) matches the still-active file and passes.
            // The ledger only takes the vectors back if the rebase fails; the host owns the ones it returns.
            var remapped = await RemapRowLevelDeletesAsync(
                from, to, remapEdits, resolvedPaths, cancellationToken, written)
                .ConfigureAwait(false);
            if (remapped is null)
            {
                throw new DeltaConflictException(
                    DeltaTableErrorCodes.RowLevelConflict,
                    "row-level conflict remapping across a concurrent rewrite/compaction: a row this "
                    + "transaction deletes/updates was concurrently deleted or updated, or its stable id could "
                    + "not be resolved — retry the transaction");
            }
            rebased.AddRange(remapped);
        }
        if (assignRowIds && anyPostImage)
        {
            rebased.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(nextRowId));
        }
        return rebased;
    }

    /// <summary>
    /// Validates that <paramref name="plannedActions"/> may still commit onto the CURRENT snapshot given the
    /// transaction's <paramref name="baseSnapshot"/> — the OptimisticTransaction conflict check for the buffered
    /// surface. Metadata/protocol changes abort; every planned <c>RemoveFile</c> must still be active UNCHANGED
    /// (same path + same deletion vector — a concurrent delete/rewrite of a file this transaction also modifies
    /// conflicts). Read-set checks (concurrentDeleteRead / concurrentAppend, per <paramref name="readPredicates"/>
    /// or <paramref name="readWholeTable"/>, isolation-scoped by <paramref name="serializable"/>) run unless
    /// <paramref name="rowLevelDml"/> — row-level mode replaces them with the row-granular validation the rebase
    /// already performed (same-row overlap conflicts there; under WriteSerializable reads are not serialized).
    /// Under Serializable, row-level mode instead refuses any concurrent data change to a file the transaction
    /// modifies, however disjoint the rows, and the read checks still run.
    /// </summary>
    /// <param name="serializable">Null — the default — checks at the level the table demands
    /// (<c>delta.isolationLevel</c>). <c>true</c> asks for <see cref="IsolationLevel.Serializable"/>; <c>false</c>
    /// for <see cref="IsolationLevel.WriteSerializable"/>, which is refused on a table that demands
    /// Serializable.</param>
    /// <exception cref="ArgumentException"><paramref name="serializable"/> is <c>false</c> on a table whose
    /// <c>delta.isolationLevel</c> is Serializable.</exception>
    public async ValueTask CheckLogicalRebaseAsync(
        Snapshot.Snapshot baseSnapshot,
        IReadOnlyList<DeltaAction> plannedActions,
        IReadOnlyList<Expressions.Predicate>? readPredicates = null,
        bool readWholeTable = false,
        bool? serializable = null,
        bool rowLevelDml = false,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        // Before the early return, so a weaker level than the table demands is refused whether or not anything
        // landed concurrently — a check that only objected under contention would read as intermittent.
        var isolation = ResolveIsolation(
            baseSnapshot,
            serializable switch
            {
                null => null,
                true => IsolationLevel.Serializable,
                false => IsolationLevel.WriteSerializable,
            },
            nameof(serializable));
        var latest = CurrentSnapshot;
        if (latest.Version == baseSnapshot.Version)
        {
            return;
        }
        if (!MetadataEquals(baseSnapshot.Metadata, latest.Metadata))
        {
            throw new DeltaConflictException(
                DeltaErrorCodes.MetadataChanged,
                "concurrent metadata change (schema/partitioning/configuration) — cannot rebase the transaction");
        }
        if (!ProtocolEquals(baseSnapshot.Protocol, latest.Protocol))
        {
            throw new DeltaConflictException(
                DeltaErrorCodes.ProtocolChanged,
                "concurrent protocol change — cannot rebase the transaction");
        }
        // delete/delete: every file the transaction removes (DV remove+add pairs, rewrites) must still be active
        // UNCHANGED — same path with the same deletion vector (DeletionVector is a record: value equality).
        Dictionary<string, AddFile>? latestByPath = null;
        foreach (var action in plannedActions)
        {
            if (action is not RemoveFile remove)
            {
                continue;
            }
            if (latestByPath is null)
            {
                latestByPath = new Dictionary<string, AddFile>(latest.ActiveFiles.Count, StringComparer.Ordinal);
                foreach (var f in latest.ActiveFiles.Values)
                {
                    latestByPath[f.Path] = f;
                }
            }
            if (!latestByPath.TryGetValue(remove.Path, out var current)
                || !Equals(current.DeletionVector, remove.DeletionVector))
            {
                throw new DeltaConflictException(
                    DeltaErrorCodes.ConcurrentDeleteDelete,
                    $"concurrent delete/rewrite of file '{remove.Path}' this transaction also modifies — "
                    + "cannot rebase the transaction");
            }
        }

        // ROW-LEVEL mode is a WriteSerializable behaviour (IsolationLevel): the rebase reconciled concurrent changes
        // to the files this transaction modifies at ROW granularity — a deletion-vector union, or a remap onto a
        // copy-on-write rewrite — which is what let the delete/delete check above pass. Under Serializable that
        // reconciliation may stand only past a change that preserved data (a compaction), as
        // EnsureNoDataChangeInResolvedLineage enforces on the OCC path; and the read checks then run as for any
        // other transaction instead of being replaced.
        bool rowLevelReconciles = rowLevelDml && isolation != IsolationLevel.Serializable;
        bool hasReads = readWholeTable || readPredicates is { Count: > 0 };
        bool checkRowLevelUnderSerializable = rowLevelDml && !rowLevelReconciles;
        if (!checkRowLevelUnderSerializable && (!hasReads || rowLevelReconciles))
        {
            return;
        }

        bool checkReads = hasReads && !rowLevelReconciles;

        // Under Serializable, the files this transaction modifies must have seen no concurrent DATA change, and
        // "the files it modifies" has to be traced back through every rewrite in between, not read off the rebased
        // actions alone: those name only the LAST file the rows landed in. A copy-on-write UPDATE followed by a
        // compaction leaves a final file whose only visible history is the compaction's dataChange=false add, so a
        // check of final paths would wave the UPDATE through.
        //
        // So the walk below goes NEWEST FIRST and carries a lineage: it starts as the paths the rebased removes
        // name, and when a commit adds a lineage file with dataChange=false (a compaction), that commit's
        // dataChange=false removes, its inputs, join the lineage. Any dataChange=true add or remove of a lineage
        // file conflicts: a DV delete removes and re-adds its path, a copy-on-write UPDATE adds the file a remap
        // later landed on. Every input of a compaction joins, not only the ones our rows came from, because a
        // commit does not record which input fed which output. That can only add conflicts, which is the safe
        // direction at the strict level.
        HashSet<string>? lineage = null;
        if (checkRowLevelUnderSerializable)
        {
            lineage = new HashSet<string>(StringComparer.Ordinal);
            foreach (var action in plannedActions)
            {
                if (action is RemoveFile remove)
                {
                    lineage.Add(remove.Path);
                }
            }
        }

        var pruner = new DeltaFilePruner(baseSnapshot.Schema, baseSnapshot.Metadata.PartitionColumns,
            _options.PreferTypedCheckpointStats);
        bool ReadsMatch(AddFile file)
        {
            if (readWholeTable)
            {
                return true;
            }
            foreach (var predicate in readPredicates!)
            {
                if (pruner.ShouldInclude(file, predicate))
                {
                    return true;
                }
            }
            return false;
        }
        var baseByPath = new Dictionary<string, AddFile>(
            checkReads ? baseSnapshot.ActiveFiles.Count : 0, StringComparer.Ordinal);
        if (checkReads)
        {
            foreach (var f in baseSnapshot.ActiveFiles.Values)
            {
                baseByPath[f.Path] = f;
            }
        }
        // A property of THIS transaction, so it is computed once rather than per concurrent commit.
        bool currentChangesMetadata = Concurrency.ConflictChecker.ChangesMetadata(plannedActions);

        // ONE pass over the concurrent commits, streamed rather than held: newest first when tracing lineage
        // (above), oldest first otherwise. The read checks judge each commit on its own, so the direction never
        // changes their verdict, only which conflicting commit is named.
        long concurrentCount = latest.Version - baseSnapshot.Version;
        for (long i = 0; i < concurrentCount; i++)
        {
            long v = lineage is null ? baseSnapshot.Version + 1 + i : latest.Version - i;
            var commitActions = await _log.ReadCommitAsync(v, cancellationToken).ConfigureAwait(false);

            if (lineage is not null)
            {
                bool rewritesLineage = false;
                foreach (var a in commitActions)
                {
                    switch (a)
                    {
                        case AddFile { DataChange: true } add when lineage.Contains(add.Path):
                            throw SerializableRowLevelConflict(v, add.Path);
                        case RemoveFile { DataChange: true } remove when lineage.Contains(remove.Path):
                            throw SerializableRowLevelConflict(v, remove.Path);
                        case AddFile { DataChange: false } add when lineage.Contains(add.Path):
                            rewritesLineage = true;
                            break;
                    }
                }
                if (rewritesLineage)
                {
                    foreach (var a in commitActions)
                    {
                        if (a is RemoveFile { DataChange: false } input)
                        {
                            lineage.Add(input.Path);
                        }
                    }
                }
            }

            if (!checkReads)
            {
                continue;
            }

            // ONE rule, shared with ConflictChecker. This used to be a second copy — starting `true` and
            // clearing on remove/metaData/protocol — which differed from the checker's in requiring no
            // add, so an add-less commit was blind here and not there. That disagreement was inert while
            // both only gated an AddFile branch an add-less commit never reaches; it stopped being inert
            // the moment the checker learned to believe a declared commitInfo.isBlindAppend and this did
            // not, because then a Spark commit declaring FALSE on an adds-only commit was correctly
            // examined by one path and wrongly exempted by the other — which is the whole defect, alive
            // on the buffered-transaction rebase instead of on the OCC loop.
            //
            // The GATE is shared for the same reason, not just the rule it consumes. Sharing only
            // IsBlindAppend would have left this path deciding for itself what to do with the answer,
            // which is how the divergence above became live — one call site learning something the other
            // did not. ExamineConcurrentAdds is the whole decision, third term included.
            bool examineAdds = Concurrency.ConflictChecker.ExamineConcurrentAdds(
                isolation,
                Concurrency.ConflictChecker.IsBlindAppend(commitActions),
                currentChangesMetadata);
            foreach (var a in commitActions)
            {
                switch (a)
                {
                    case RemoveFile removed when removed.DataChange:
                        // concurrentDeleteReadCheck: the file existed in our base snapshot and our reads could
                        // have consumed rows from it. dataChange=false (compaction) is exempt.
                        if (baseByPath.TryGetValue(removed.Path, out var readFile) && ReadsMatch(readFile))
                        {
                            throw new DeltaConflictException(
                                DeltaErrorCodes.ConcurrentDeleteRead,
                                $"concurrent delete/rewrite of file '{removed.Path}' this transaction read "
                                + $"(commit v{v}) — cannot rebase the transaction");
                        }
                        break;
                    case AddFile added when added.DataChange && examineAdds:
                        // concurrentAppendCheck: rows appeared that the transaction's reads would have consumed.
                        // Blind appends are exempt under WriteSerializable; under Serializable they conflict,
                        // and so do they when THIS transaction changes the metadata.
                        if (ReadsMatch(added))
                        {
                            throw new DeltaConflictException(
                                DeltaErrorCodes.ConcurrentAppend,
                                $"concurrent append of file '{added.Path}' matching this transaction's reads "
                                + $"(commit v{v}) — cannot rebase the transaction");
                        }
                        break;
                }
            }
        }
    }

    private static DeltaConflictException SerializableRowLevelConflict(long version, string path) =>
        new(
            DeltaErrorCodes.ConcurrentDeleteDelete,
            $"concurrent commit v{version} changed the data of file '{path}', which this transaction modifies (or "
            + "whose rows it modifies after a rewrite); under Serializable isolation that conflicts at file "
            + "granularity, however disjoint the rows — cannot rebase the transaction");

    private static bool MetadataEquals(MetadataAction a, MetadataAction b)
    {
        if (!string.Equals(a.Id, b.Id, StringComparison.Ordinal)
            || !string.Equals(a.SchemaString, b.SchemaString, StringComparison.Ordinal)
            || !a.PartitionColumns.SequenceEqual(b.PartitionColumns, StringComparer.Ordinal))
        {
            return false;
        }
        var ca = a.Configuration;
        var cb = b.Configuration;
        if ((ca?.Count ?? 0) != (cb?.Count ?? 0))
        {
            return false;
        }
        if (ca is not null && cb is not null)
        {
            foreach (var kv in ca)
            {
                if (!cb.TryGetValue(kv.Key, out var v) || !string.Equals(kv.Value, v, StringComparison.Ordinal))
                {
                    return false;
                }
            }
        }
        return true;
    }

    private static bool ProtocolEquals(ProtocolAction a, ProtocolAction b)
    {
        if (a.MinReaderVersion != b.MinReaderVersion || a.MinWriterVersion != b.MinWriterVersion)
        {
            return false;
        }
        static bool FeaturesEqual(IReadOnlyList<string>? x, IReadOnlyList<string>? y)
        {
            var sx = new HashSet<string>(x ?? System.Array.Empty<string>(), StringComparer.Ordinal);
            var sy = new HashSet<string>(y ?? System.Array.Empty<string>(), StringComparer.Ordinal);
            return sx.SetEquals(sy);
        }
        return FeaturesEqual(a.ReaderFeatures, b.ReaderFeatures) && FeaturesEqual(a.WriterFeatures, b.WriterFeatures);
    }

    /// <summary>
    /// Writes a stream of RecordBatch data as a new commit. <paramref name="mergeSchema"/> is
    /// <see cref="WriteAsync(IReadOnlyList{RecordBatch}, DeltaWriteMode, CancellationToken, IReadOnlyList{string}, bool?, CommitProperties, bool)"/>'s.
    /// </summary>
    public async ValueTask<long> WriteAsync(
        IAsyncEnumerable<RecordBatch> batches,
        DeltaWriteMode mode = DeltaWriteMode.Append,
        CancellationToken cancellationToken = default,
        bool? isBlindAppend = null,
        CommitProperties? commitProperties = null,
        bool mergeSchema = false)
    {
        var batchList = new List<RecordBatch>();
        await foreach (var batch in batches.WithCancellation(cancellationToken)
            .ConfigureAwait(false))
        {
            batchList.Add(batch);
        }
        return await WriteAsync(
                batchList, mode, cancellationToken, isBlindAppend: isBlindAppend,
                commitProperties: commitProperties, mergeSchema: mergeSchema)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Compacts small files into larger ones.
    /// Returns the committed version number, or null if no compaction was needed.
    /// </summary>
    /// <remarks>
    /// <para><b>Concurrency (#109).</b> OPTIMIZE rewrites its whole candidate set before it commits, so
    /// losing the version race is the most expensive way to fail in this library — and it used to lose it
    /// to ANY concurrent commit, because it made one attempt at the read version + 1 and propagated the
    /// collision. It now commits through the same optimistic-concurrency loop as every other write.</para>
    ///
    /// <para><b>Why a rewrite is safe to rebase, which is not obvious.</b> A compacted file is built from
    /// the LIVE rows of an exact set of source files at an exact version, so re-committing it somewhere
    /// else is sound only if none of those files moved. That is precisely what the delete/delete rule
    /// tests, and it tests it for free: OPTIMIZE removes every file it read, so the checker's
    /// derived-from-actions remove set IS the candidate set. Any concurrent commit that rewrote, deleted,
    /// or attached a deletion vector to one of them appears as a remove of a path this commit also
    /// removes, and aborts it with <c>DELTA_CONCURRENT_DELETE_DELETE</c> naming the file. Past a commit
    /// that touched none of them, the compacted bytes are still exactly the live rows of the files being
    /// removed, and the rewrite means the same thing at the later version.</para>
    ///
    /// <para>A concurrent APPEND is deliberately not a conflict: this operation's decision is "these
    /// particular files are small", and a file that did not exist when it was made cannot invalidate it.
    /// The new file simply is not compacted, which the next OPTIMIZE will fix. Delta's OPTIMIZE reaches
    /// the same place by a different route — it registers no read predicate either (verified against the
    /// <c>delta-spark_4.2_2.13-4.4.0</c> <c>OptimizeExecutor</c>) and commits through its own retrying
    /// transaction.</para>
    ///
    /// <para>Row tracking is the one part that does not survive a rebase untouched: the compacted adds
    /// carry a <c>baseRowId</c> reserved out of the base snapshot's high-water mark, which a concurrent
    /// commit may have consumed. <see cref="CompactionRebaseHandler"/> re-derives those, and no data is
    /// rewritten to do it — see there for why.</para>
    /// </remarks>
    public async ValueTask<long?> CompactAsync(
        CompactionOptions? options = null,
        CancellationToken cancellationToken = default,
        CommitProperties? commitProperties = null)
    {
        ThrowIfDisposed();
        ValidateWriteSupport(CurrentSnapshot);
        RejectRowTrackingWrite(CurrentSnapshot); // refused only if a row-tracking table lacks materialized names

        options ??= CompactionOptions.Default;

        var snapshot = CurrentSnapshot;
        return await CollectOnFailureAsync<long?>(
            async written =>
            {
                var writeOptions = DataFileWriteOptions(snapshot);
                var plan = await Compaction.CompactionExecutor.ExecuteAsync(
                    _fs, snapshot, options,
                    writeOptions, CompactionReadOptions(writeOptions),
                    cancellationToken, _options.DataFileWriter, _options.DataFileReader, written,
                    maxConcurrentReads: EffectiveConcurrentReads, maxBufferedReadBytes: _options.MaxBufferedReadBytes,
                    memoryBudget: _options.MemoryBudget, resolver: _options.StorageResolver)
                    .ConfigureAwait(false);
                if (plan is not { } compaction)
                    return null;

                // Declared rather than left to the delete/delete rule alone. The two sets are the same
                // here — OPTIMIZE removes every file it read — so this changes no verdict today; it is the
                // honest answer to "what did this transaction read", which is the one thing the checker
                // cannot derive from the actions.
                var read = new HashSet<string>(StringComparer.Ordinal);
                foreach (var action in compaction.Actions)
                {
                    if (action is RemoveFile remove)
                        read.Add(remove.Path);
                }

                return await CommitOccAsync(
                    snapshot, compaction.Actions, new ReadSet { Files = read },
                    IsolationLevel.WriteSerializable, "OPTIMIZE", rebaseSafe: true, cancellationToken,
                    written: written, isBlindAppend: false,
                    rebase: compaction.AssignsRowIds ? new CompactionRebaseHandler() : null,
                    commitProperties: commitProperties)
                    .ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// OPTIMIZE's half of the commit loop: re-reserves the compacted files' row-id range against the
    /// version the commit is now landing on, and re-emits the high-water mark to match.
    ///
    /// <para>Needed because a compacted add's <c>baseRowId</c> is a RESERVATION out of the base snapshot's
    /// <c>delta.rowTracking</c> mark, and a concurrent commit that added files has already spent part of
    /// that range. Re-committing verbatim would hand two files the same ids.</para>
    ///
    /// <para><b>Why no data is rewritten to do it, unlike a write's row ids.</b> A row-tracking table can
    /// only be compacted when it declares materialized row-id columns (<see cref="RejectRowTrackingWrite"/>
    /// enforces this), and compaction writes each surviving row's ORIGINAL id into them. So the ids the
    /// rows actually carry live in the file's own columns and do not depend on the add's
    /// <c>baseRowId</c> at all — the reservation exists to keep ranges from overlapping, and moving it is
    /// a metadata re-stamp.</para>
    ///
    /// <para><b>What it must NOT touch, and where this differs from
    /// <see cref="OccRebaseHandler"/>.</b> <c>defaultRowCommitVersion</c> stays as staged: compaction
    /// inherits it from the EARLIEST source file, deliberately, so that rearranging bytes does not make
    /// rows look newly written. The write path's rebase sets it to the attempt version, which is right
    /// there and wrong here. The removes' own row-tracking fields are the removed adds' and are likewise
    /// left alone.</para>
    /// </summary>
    private sealed class CompactionRebaseHandler : ICommitRebaseHandler
    {
        /// <summary>The advanced high-water mark is table STATE, not a version — it needs the snapshot.</summary>
        public bool NeedsLatestSnapshot => true;

        public ValueTask<CommitRebase> RebaseAsync(
            CommitRebaseContext context, CancellationToken cancellationToken)
        {
            // Always from the ORIGINAL staged actions, so each retry re-reserves from the newest mark
            // rather than compounding a previous attempt's.
            long mark = context.LatestSnapshot!.RowIdHighWaterMark;
            long nextRowId = mark;
            var result = new List<DeltaAction>(context.StagedActions.Count);
            foreach (var action in context.StagedActions)
            {
                switch (action)
                {
                    case AddFile add when add.BaseRowId is not null:
                        // A version past every source's is the staged commit's own, given to a file none of
                        // whose sources had one (CompactionExecutor); it follows the commit to its new version.
                        long staged = context.BaseSnapshot.Version + 1;
                        result.Add(add with
                        {
                            BaseRowId = nextRowId,
                            DefaultRowCommitVersion = add.DefaultRowCommitVersion == staged
                                ? context.NextAttemptVersion : add.DefaultRowCommitVersion,
                        });
                        nextRowId += RowCountForRowIds(add);
                        break;

                    case DomainMetadata dm when string.Equals(
                        dm.Domain, DeltaLake.RowTracking.RowTrackingConfig.DomainName,
                        StringComparison.Ordinal):
                        break; // dropped; re-emitted below at the re-derived mark

                    default:
                        result.Add(action);
                        break;
                }
            }

            if (nextRowId > mark)
                result.Add(DeltaLake.RowTracking.RowTrackingConfig.BuildHighWaterMarkAction(nextRowId));

            return new ValueTask<CommitRebase>(new CommitRebase(result, null));
        }
    }

    /// <summary>
    /// Deletes unreferenced data files older than the retention period.
    /// </summary>
    public async ValueTask<VacuumResult> VacuumAsync(
        TimeSpan? retentionPeriod = null,
        bool dryRun = false,
        CancellationToken cancellationToken = default,
        CommitProperties? commitProperties = null)
    {
        ThrowIfDisposed();

        // From the LATEST version, as Spark vacuums (#697). VACUUM deletes every file the snapshot does not name, so
        // a stale snapshot misses the files later commits added, and deletes them once they are older than the
        // retention (measured: a live file deleted, the table unreadable). The handle moves to the VACUUM END
        // version anyway, so it moves here too.
        _currentSnapshot = await SnapshotBuilder.UpdateOrRebuildAsync(
            CurrentSnapshot, _log, _checkpointReader, cancellationToken).ConfigureAwait(false);

        // When vacuumProtocolCheck is enabled, validate we understand ALL features
        // before deleting any files — prevents deleting files needed by
        // features this implementation doesn't recognize.
        ProtocolVersions.ValidateVacuumSupport(CurrentSnapshot.Protocol);

        // Precedence: explicit argument (Spark's RETAIN N HOURS), else the table's own
        // delta.deletedFileRetentionDuration, else the library default. Measured against
        // delta-spark 4.0.0: a RETAIN-less VACUUM on a table with the property set to
        // "interval 0 seconds" collects a just-orphaned file immediately, so the property really is
        // the default retention rather than an independent protection window.
        var retention = retentionPeriod
            ?? DeletedFileRetention(CurrentSnapshot.Metadata.Configuration)
            ?? _options.VacuumRetention;

        // VACUUM's two commitInfo-only commits are commits, and each goes through the same seam as every
        // other — hence a per-commit callback rather than one call after the fact. Two consequences worth
        // naming: this handle's snapshot moves to the VACUUM END version rather than staying two behind,
        // and a table maintained only by vacuuming can now reach the checkpoint interval. Neither used to
        // happen, and both are what every other commit path already does.
        return await Vacuum.VacuumExecutor.ExecuteAsync(
            _locator, _log, CurrentSnapshot, retention, dryRun,
            _options.HideIcebergMetadataDirectory, cancellationToken,
            afterCommit: AfterVacuumCommitAsync, commitProperties: commitProperties,
            maxConcurrentDeletes: EffectiveConcurrentRequests)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// <see cref="AfterCommitAsync"/> for VACUUM's two commits, whose refresh may start from the checkpoint. VACUUM
    /// END moves past versions log cleanup removed during the deletes (#698 review), so the strict replay from START
    /// would fail on the gap after END is durable. The strict replay is there to catch a write lost below the
    /// checkpoint, and VACUUM's commits carry only a commitInfo, so none of them is a write that can be lost.
    /// </summary>
    private async ValueTask AfterVacuumCommitAsync(long committedVersion, CancellationToken cancellationToken)
    {
        if (_currentSnapshot is { } current && current.Version < committedVersion)
        {
            _currentSnapshot = await SnapshotBuilder.UpdateOrRebuildAsync(
                current, _log, _checkpointReader, cancellationToken).ConfigureAwait(false);
        }
        await AfterCommitAsync(committedVersion, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The table's <c>delta.deletedFileRetentionDuration</c> as a <see cref="TimeSpan"/>, or null when
    /// unset or unparseable. Unparseable falls through to the caller's default rather than throwing —
    /// an odd property value must not make a table impossible to vacuum.
    /// </summary>
    private static TimeSpan? DeletedFileRetention(IReadOnlyDictionary<string, string>? configuration)
    {
        if (configuration is null
            || !configuration.TryGetValue("delta.deletedFileRetentionDuration", out string? raw))
        {
            return null;
        }

        return IntervalParser.TryParse(raw, out var parsed) ? parsed : null;
    }

    /// <summary>
    /// Whether <paramref name="addFile"/>'s statistics name every one of <paramref name="physicalColumns"/>, so that
    /// the file holds them: a writer records a null count for each column it wrote, keyed by physical name at the top
    /// level of <c>nullCount</c>, a struct's as an object of its fields' counts. A column added after the file was
    /// written has none (#790). False whenever the statistics cannot show it: none at all, a column left out (one past
    /// <c>delta.dataSkippingNumIndexedCols</c>, say), or statistics that are not what the protocol describes. The
    /// caller then reads every column, which is always safe.
    /// </summary>
    /// <remarks>
    /// Reads the JSON itself rather than through <see cref="ColumnStats.Parse"/> (review round 1): that flattens a
    /// struct's counts into dotted keys, which cannot tell a struct <c>s</c>'s field <c>a</c> from a top-level column
    /// literally named <c>s.a</c>, and it throws on a root that is not an object or a count that is not an integer,
    /// where this must decline.
    /// </remarks>
    internal static bool StatisticsNameEveryColumn(AddFile addFile, IReadOnlyList<string> physicalColumns)
    {
        if (physicalColumns.Count == 0)
            return true;
        if (addFile.GetStatsJson() is not { Length: > 0 } json)
            return false;

        try
        {
            using var document = System.Text.Json.JsonDocument.Parse(json);
            if (document.RootElement.ValueKind != System.Text.Json.JsonValueKind.Object
                || !document.RootElement.TryGetProperty("nullCount", out var nullCounts)
                || nullCounts.ValueKind != System.Text.Json.JsonValueKind.Object)
            {
                return false;
            }

            foreach (string column in physicalColumns)
            {
                if (!nullCounts.TryGetProperty(column, out var count) || !HoldsACount(count))
                    return false;
            }

            return true;
        }
        catch (System.Text.Json.JsonException)
        {
            return false;
        }

        // A column's entry: a non-negative integer count, or a struct's object holding at least one.
        static bool HoldsACount(System.Text.Json.JsonElement entry)
        {
            switch (entry.ValueKind)
            {
                case System.Text.Json.JsonValueKind.Number:
                    return entry.TryGetInt64(out long value) && value >= 0;
                case System.Text.Json.JsonValueKind.Object:
                    foreach (var field in entry.EnumerateObject())
                    {
                        if (HoldsACount(field.Value))
                            return true;
                    }

                    return false;
                default:
                    return false;
            }
        }
    }

    /// <summary>
    /// Every physical column name a data file may carry the row-tracking materialization under: the two the
    /// table DECLARES (<c>delta.rowTracking.materializedRowIdColumnName</c> /
    /// <c>…materializedRowCommitVersionColumnName</c>) plus the legacy internal names a pre-1.0 EngineeredWood
    /// wrote — deliberately the same set
    /// <see cref="RowTracking.RowTrackingWriter.StripMaterializedColumns"/> is prepared to strip, because a
    /// read that does not ASK for what the strip would take resolves ids off the wrong values entirely.
    /// <para>Empty when the table declares neither name (no row tracking, or a spec-invalid table that cannot
    /// materialize anyway) — a read must then name no extra column at all.</para>
    /// </summary>
    private static IReadOnlyList<string> MaterializedRowTrackingColumnNames(Snapshot.Snapshot snapshot)
    {
        var (rowIdName, rowVerName) = DeltaLake.RowTracking.RowTrackingConfig
            .TryGetMaterializedColumnNames(snapshot.Metadata.Configuration);
        if (rowIdName is null && rowVerName is null)
            return [];

        var names = new List<string>(4);
        if (rowIdName is not null)
            names.Add(rowIdName);
        if (rowVerName is not null)
            names.Add(rowVerName);
        names.Add(RowTracking.RowTrackingWriter.RowIdColumn);
        names.Add(RowTracking.RowTrackingWriter.RowCommitVersionColumn);
        return names;
    }

    private async IAsyncEnumerable<RecordBatch> ReadFileAsync(
        AddFile addFile,
        IReadOnlyList<string>? columns,
        Snapshot.Snapshot snapshot,
        [EnumeratorCancellation] CancellationToken cancellationToken,
        List<Int64Array?>? strippedRowIdsOut = null,
        List<Int64Array?>? strippedVersionsOut = null,
        List<Int64Array?>? strippedAbsPositionsOut = null,
        Expressions.Predicate? rowGroupFilter = null)
    {
        // The out-list form, for the DML callers that read one file at a time and correlate by batch index.
        // A scan reads files concurrently and uses ReadFileBatchesAsync directly, where each batch carries its
        // own metadata arrays and no list is shared between the read and its consumer.
        bool wantTracking = strippedRowIdsOut is not null || strippedVersionsOut is not null;
        bool wantPositions = strippedAbsPositionsOut is not null;
        await foreach (var fb in ReadFileBatchesAsync(
                           addFile, columns, snapshot, wantPositions, wantTracking, rowGroupFilter,
                           ScanReservation.None, cancellationToken).ConfigureAwait(false))
        {
            // Row ids and versions are built together, so a caller asking for only one of them gets the other
            // built too: release it here, since nothing else holds it.
            if (strippedRowIdsOut is not null) strippedRowIdsOut.Add(fb.RowIds); else fb.RowIds?.Dispose();
            if (strippedVersionsOut is not null) strippedVersionsOut.Add(fb.Versions); else fb.Versions?.Dispose();
            strippedAbsPositionsOut?.Add(fb.Positions);
            yield return fb.Batch;
        }
    }

    /// <summary>
    /// What reading one data file needs, decided once per file: its deletion vector, its column mapping, the
    /// columns and row-group predicate in the FILE's terms, and, for the built-in reader, the open file and its
    /// <see cref="ParquetFileReader"/>. A scan split by row group (#612) shares one of these among the file's
    /// row groups, which may be read concurrently: everything here is read-only once built, and the reader is
    /// safe to decode different row groups from at once. Reference-counted: whoever holds a share releases it,
    /// and the last release closes the file.
    /// </summary>
    private sealed class DataFileRead : IDisposable
    {
        /// <summary>What reshaping adds to this file's batches in a scan (<see cref="ReconcileAddedBytesPerRow"/>),
        /// once its first unit has asked; null before. Every unit of the file asks, and two at once both compute the
        /// same value.</summary>
        internal ReshapeBytesBox? ScanAddedBytes;

        private int _refs = 1;

        internal required AddFile AddFile { get; init; }
        internal required Snapshot.Snapshot Snapshot { get; init; }
        internal required IReadOnlyList<string>? Columns { get; init; }
        internal required ColumnMappingMode MappingMode { get; init; }
        internal required Dictionary<string, string> PhysicalToLogical { get; init; }
        internal required Dictionary<string, string> LogicalToPhysical { get; init; }
        internal required RoaringPositionBitmap? DeletedRows { get; init; }
        internal required IReadOnlyList<string> PartitionColumns { get; init; }
        internal required bool HasPartitions { get; init; }

        /// <summary>The built-in reader's open file and reader; null through the codec seam.</summary>
        internal IRandomAccessFile? File { get; init; }
        internal ParquetFileReader? Reader { get; init; }
        internal IReadOnlyList<string>? FileColumns { get; init; }
        internal Expressions.Predicate? FilePredicate { get; init; }

        /// <summary>The codec seam's reader and the physical columns to ask it for; null for the built-in one.</summary>
        internal IDataFileReader? Seam { get; init; }
        internal IReadOnlyList<string>? SeamColumns { get; init; }
        /// <summary>The file's path under the table root, which the seam is handed; null for the built-in reader.</summary>
        internal string? SeamPath { get; init; }

        /// <summary>
        /// An exact filter's selected read of this file through the built-in reader (#502): the rows it returns are
        /// exactly those the filter answers TRUE for and the deletion vector keeps. Null without an exact filter.
        /// </summary>
        internal ParquetFileReader.SelectedPlanReader? Selected { get; init; }

        /// <summary>The scan's row conditions through the codec seam: applied in order to each batch after it is
        /// reconciled to the table's shape (<see cref="Columns"/> then holds the projection plus the conditions'
        /// columns), and the batch then cut back to <see cref="FilterColumns"/>, the caller's projection (null: every
        /// column).</summary>
        internal IReadOnlyList<RowCondition>? SeamConditions { get; init; }
        internal IReadOnlyList<string>? FilterColumns { get; init; }

        /// <summary>A row condition reads no column of this file, and answered for all its rows: none match.</summary>
        internal bool NoRowsMatch { get; init; }

        /// <summary>The columns row groups are planned with: the selected read's, filter columns included.</summary>
        internal ColumnSelection PlanColumns => Selected is { } selected ? selected.ReadColumns : ColumnSelection.FromNames(FileColumns);

        /// <summary>The rows the deletion vector deletes in full, for the reader to skip unread.</summary>
        internal RowSkipPredicate? SkipRows => DeletedRows is { IsEmpty: false } d ? d.ContainsRange : null;

        internal void AddRef() => Interlocked.Increment(ref _refs);

        internal void Release()
        {
            if (Interlocked.Decrement(ref _refs) == 0)
                Dispose();
        }

        public void Dispose()
        {
            Reader?.Dispose();
            File?.Dispose();
        }
    }

    /// <summary>
    /// The columns the built-in reader asks <paramref name="reader"/>'s file for, to read the LOGICAL
    /// <paramref name="columns"/> of <paramref name="snapshot"/> (null: every column; with partitions, every data
    /// column). Partition columns are left out (the read re-adds them), names are translated by the column mapping
    /// (by field id in id mode), and columns the file does not have are dropped (the read backfills them as NULL).
    /// <paramref name="withRowTracking"/> adds the hidden materialized row-tracking columns, for a read that needs
    /// each row's stable id.
    /// </summary>
    private static async ValueTask<IReadOnlyList<string>?> FileColumnsAsync(
        ParquetFileReader reader,
        Snapshot.Snapshot snapshot,
        IReadOnlyList<string>? columns,
        ColumnMappingMode mappingMode,
        IReadOnlyDictionary<string, string> logicalToPhysical,
        bool withRowTracking,
        CancellationToken cancellationToken)
    {
        columns = WithoutVoidColumns(columns, snapshot.Schema);
        var partitionColumns = snapshot.Metadata.PartitionColumns;
        bool hasPartitions = partitionColumns.Count > 0;
        Parquet.Schema.SchemaDescriptor? parquetSchema = null;

        // Determine which columns to request from the Parquet file
        IReadOnlyList<string>? fileColumns = null;

        if (mappingMode == ColumnMappingMode.Id)
        {
            // In ID mode: resolve field_ids from the Parquet schema to column names
            parquetSchema = await reader.GetSchemaAsync(cancellationToken)
                .ConfigureAwait(false);

            if (columns is not null)
            {
                var partSet = hasPartitions
                    ? new HashSet<string>(partitionColumns, StringComparer.Ordinal)
                    : new HashSet<string>();
                var logicalToFieldId = ColumnMapping.BuildLogicalToFieldIdMap(snapshot.Schema);

                // Map logical names → field_ids → Parquet column names
                var fieldIds = columns
                    .Where(c => !partSet.Contains(c))
                    .Where(c => logicalToFieldId.ContainsKey(c))
                    .Select(c => logicalToFieldId[c])
                    .ToList();
                var resolved = parquetSchema.ResolveFieldIds(fieldIds);
                fileColumns = resolved.Where(n => n is not null).Select(n => n!).ToList();
            }
            else
            {
                // Every column, renamed by field id after, but a dropped column's: one whose field id no field of the
                // schema has, which the rename drops (ColumnMappingRecursive.DropStaleFields' rule). Decoding it was
                // wasted (#855). A column without an id, and Iceberg's reserved row-lineage ids (IcebergCompatV3's
                // materialized row tracking), are not a dropped column's.
                // A void column's id is left out too, and so in the other modes: a file should store none, and what it
                // stores is not to be read (#1195).
                var ids = new HashSet<int>(snapshot.Schema.Fields.Where(f => !VoidType.Is(f.Type))
                    .Select(ColumnMapping.GetFieldId).OfType<int>());
                fileColumns = WithoutDroppedColumns(parquetSchema, c => c.Element.FieldId is int id
                    && !ids.Contains(id) && id != IcebergCompat.RowIdFieldId && id != IcebergCompat.RowCommitVersionFieldId);
            }
        }
        else
        {
            // Name mode or None mode: translate by physical name
            fileColumns = columns;
            if (columns is not null)
            {
                var partSet = hasPartitions
                    ? new HashSet<string>(partitionColumns, StringComparer.Ordinal)
                    : new HashSet<string>();

                fileColumns = columns
                    .Where(c => !partSet.Contains(c))
                    .Select(c => logicalToPhysical.TryGetValue(c, out var p) ? p : c)
                    .ToList();
            }
            else if (hasPartitions)
            {
                var partSet = new HashSet<string>(partitionColumns, StringComparer.Ordinal);
                fileColumns = snapshot.Schema.Fields
                    .Where(f => !partSet.Contains(f.Name) && !VoidType.Is(f.Type))
                    .Select(f => ColumnMapping.GetPhysicalName(f, mappingMode))
                    .ToList();
            }
            else if (mappingMode == ColumnMappingMode.Name)
            {
                // Every column but a dropped column's: one named by no field of the schema, which the read drops after
                // decoding it (#855). A hidden row-tracking column is no schema field either, and is kept.
                parquetSchema = await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false);
                var known = new HashSet<string>(
                    snapshot.Schema.Fields.Where(f => !VoidType.Is(f.Type))
                        .Select(f => ColumnMapping.GetPhysicalName(f, mappingMode))
                        .Concat(MaterializedRowTrackingColumnNames(snapshot)),
                    StringComparer.Ordinal);
                fileColumns = WithoutDroppedColumns(parquetSchema, c => !known.Contains(c.Name));
            }
            else if (snapshot.Schema.Fields.Any(f => VoidType.Is(f.Type)))
            {
                parquetSchema = await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false);
                fileColumns = WithoutDroppedColumns(parquetSchema,
                    c => snapshot.Schema.Fields.Any(f => f.Name == c.Name && VoidType.Is(f.Type)));
            }
        }

        // Row tracking: the same omission as in OpenDataFileAsync's codec-seam branch — the hidden materialized
        // columns are not schema fields, so a PROJECTED read (either mapping mode) and an UNPROJECTED read of a
        // PARTITIONED table both build a file-level column list without them, and every id then falls back to
        // baseRowId + position. Here the file's own schema IS available, so name them and let the file-present
        // intersect below drop them again for a file that carries none — which is every fresh append, the common
        // case.
        if (fileColumns is not null && withRowTracking)
        {
            var trackingColumns = MaterializedRowTrackingColumnNames(snapshot);
            if (trackingColumns.Count > 0)
            {
                var withTracking = new List<string>(fileColumns.Count + trackingColumns.Count);
                withTracking.AddRange(fileColumns);
                // A list taken from the file's own columns may name them already.
                withTracking.AddRange(trackingColumns.Where(c => !withTracking.Contains(c)));
                fileColumns = withTracking;
            }
        }

        // Schema evolution: ADD COLUMN is a metadata-only commit, so a file written BEFORE it does not
        // contain the new column — asking the parquet reader for it throws ("Column 'x' was not found in
        // the schema"). Intersect the projection with the file's ACTUAL top-level columns and let the
        // BackfillMissingColumns step downstream reconstitute the absent ones as typed NULL, exactly as it
        // already does for an UNPROJECTED read of the same file. Without this a projected read is strictly
        // less capable than an unprojected one over identical data, which is the wrong way round.
        //
        // An empty result — a projection naming ONLY later-added columns — is deliberately left empty
        // rather than padded with some column the file does happen to have: the reader takes its row count
        // from the row group, not from the columns it returns, so the batches still carry the lengths the
        // backfill needs, and padding would read bytes only to discard them. Pinned by
        // SchemaEvolutionTests.ProjectedRead_OfAColumnAddedAfterTheFile_BackfillsNull.
        //
        // Id mode never threw here (an unresolvable field id already drops out of ResolveFieldIds); it runs
        // through the same reconciliation so one rule covers every mapping mode.
        if (fileColumns is not null)
        {
            parquetSchema ??= await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false);
            var filePresent = new HashSet<string>(StringComparer.Ordinal);
            foreach (var child in parquetSchema.Root.Children)
                filePresent.Add(child.Name);

            if (fileColumns.Any(c => !filePresent.Contains(c)))
                fileColumns = fileColumns.Where(filePresent.Contains).ToList();
        }

        return fileColumns;
    }

    // The projection but its void columns (null, every column, as it is): they are not read from the file, whatever it
    // stores under their names, and SchemaEvolution supplies their NULLs.
    private static IReadOnlyList<string>? WithoutVoidColumns(IReadOnlyList<string>? columns, StructType schema) =>
        columns is not null
        && schema.Fields.Any(f => VoidType.Is(f.Type) && columns.Contains(f.Name))
            ? columns.Where(c => !schema.Fields.Any(f => f.Name == c && VoidType.Is(f.Type))).ToList()
            : columns;

    // The file's top-level columns but those `dropped` names: null (every column) when it names none, so a file with no
    // dropped column is read as it always was.
    private static IReadOnlyList<string>? WithoutDroppedColumns(
        Parquet.Schema.SchemaDescriptor schema, Func<Parquet.Schema.SchemaNode, bool> dropped)
    {
        var children = schema.Root.Children;
        return children.Any(dropped) ? children.Where(c => !dropped(c)).Select(c => c.Name).ToList() : null;
    }

    /// <summary>
    /// Everything about reading <paramref name="addFile"/> that is decided once per file, before any of its rows
    /// are read: see <see cref="DataFileRead"/>. The caller holds the one share it returns.
    /// <paramref name="rowGroupFilter"/>: a LOGICAL-name predicate; row groups whose statistics prove no row
    /// matches are skipped. Only a read that promises a superset of the matching rows may pass one. The codec
    /// seam ignores it (the seam hides the footer).
    /// </summary>
    /// <param name="conditions">The row conditions the read applies to rows exactly, in order (#502: the
    /// <see cref="DeltaReadOptions.FilterRows"/> filter, then <see cref="DeltaReadOptions.RowMasks"/>); null for
    /// none.</param>
    /// <param name="explicitPositions">Whether the read's batches must list their rows' positions where the row
    /// conditions or the deletion vector leave gaps (<see cref="ParquetScan.ExplicitPositions"/>): false for a scan that
    /// returns no position-derived column, which then never builds the list (#1187).</param>
    private async ValueTask<DataFileRead> OpenDataFileAsync(
        AddFile addFile,
        IReadOnlyList<string>? columns,
        Snapshot.Snapshot snapshot,
        Expressions.Predicate? rowGroupFilter,
        CancellationToken cancellationToken,
        IReadOnlyList<RowCondition>? conditions = null,
        bool explicitPositions = true)
    {
        // An empty map still goes through the partition step: a missing key is a NULL value, and in a
        // non-nullable column one the read refuses. This engine's own NULL partition is such a map.
        var partitionColumns = snapshot.Metadata.PartitionColumns;
        bool hasPartitions = partitionColumns.Count > 0;

        // Column mapping setup
        var mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);

        var logicalToPhysical = ColumnMapping.BuildLogicalToPhysicalMap(
            snapshot.Schema, mappingMode);
        // Before any projection: a read that leaves the column out is refused all the same.
        if (hasPartitions)
        {
            Partitioning.PartitionUtils.ThrowIfNullInNonNullablePartition(
                addFile.PartitionValues, snapshot.ArrowSchema, partitionColumns, logicalToPhysical, addFile.Path);
        }
        var physicalToLogical = ColumnMapping.BuildPhysicalToLogicalMap(
            snapshot.Schema, mappingMode);
        // Load the deletion vector first — it is independent of the byte source.
        RoaringPositionBitmap? deletedRows = null;
        if (addFile.DeletionVector is not null)
        {
            deletedRows = await _dvReader.ReadAsync(
                addFile.DeletionVector, cancellationToken).ConfigureAwait(false);
        }

        // The columns the read needs: the projection plus the row conditions' (null: every column, when there is
        // no projection or a condition may read any column).
        IReadOnlyList<string>? filterReadColumns = columns;
        if (conditions is not null)
        {
            filterReadColumns = columns is null || conditions.Any(c => c.Columns is null) ? null
                : snapshot.ArrowSchema.FieldsList
                    .Where(f => columns.Contains(f.Name) || conditions.Any(c => c.Columns!.Contains(f.Name)))
                    .Select(f => f.Name)
                    .ToList();
        }

        if (_options.DataFileReader is { } dataFileReader)
        {
            // The seam reads the conditions' columns too; FilterSeamBatchesAsync drops them again.
            var returned = columns;
            if (conditions is not null)
                columns = filterReadColumns;

            // Pluggable codec read: raw physical batches in file order (DV rows included). Projection resolves
            // by PHYSICAL NAME in every mode — id-mode field-id resolution needs the parquet footer, which the
            // seam deliberately hides; Delta-spec files carry physicalName in BOTH modes, so name resolution is
            // exact for spec-written files. The logical rename in the pipeline resolves by the PARQUET:field_id
            // the host's batches carry, if any, and otherwise by physical name.
            IReadOnlyList<string>? seamColumns = null;
            if (columns is not null)
            {
                var partSet = hasPartitions
                    ? new HashSet<string>(partitionColumns, StringComparer.Ordinal)
                    : new HashSet<string>();
                // Not a void column: no file holds one, though Spark's statistics name it.
                seamColumns = WithoutVoidColumns(columns, snapshot.Schema)!
                    .Where(c => !partSet.Contains(c))
                    .Select(c => logicalToPhysical.TryGetValue(c, out var p) ? p : c)
                    .ToList();
            }

            // Without a projection the seam is asked for every column (null), partitioned or not: naming the
            // schema's non-partition fields instead named a column added after this file was written, which the
            // file lacks (#790).

            // Row tracking: the hidden materialized columns are NOT schema fields, so neither projection above
            // ever names them — and reading a rewrite output without them silently re-derives every row's id
            // from baseRowId + position, which on that file is a FRESH id rather than the row's own. The seam
            // hides the file's schema by design, so there is no way to name them only for the files that carry
            // them, and naming a column a file lacks is a hard error for a host that binds columns by name.
            // Read every column instead: on the narrow intersection of codec seam AND row tracking, correct
            // ids are worth more than the projection.
            if (seamColumns is not null && MaterializedRowTrackingColumnNames(snapshot).Count > 0)
                seamColumns = null;

            // A column added after this file was written is absent from it, and naming it fails the read in a host
            // that binds columns by name, before the backfill can supply its NULLs (#790). The seam hides the file's
            // schema, but the file's statistics name the columns it was written with: keep the projection only when
            // they name every column asked for, and otherwise read every column.
            if (seamColumns is not null && !StatisticsNameEveryColumn(addFile, seamColumns))
                seamColumns = null;

            return new DataFileRead
            {
                AddFile = addFile, Snapshot = snapshot, Columns = columns, MappingMode = mappingMode,
                PhysicalToLogical = physicalToLogical, LogicalToPhysical = logicalToPhysical,
                DeletedRows = deletedRows, PartitionColumns = partitionColumns, HasPartitions = hasPartitions,
                Seam = dataFileReader, SeamColumns = seamColumns,
                SeamPath = _locator.ResolveInTable(addFile.Path, nameof(DeltaTableOptions.DataFileReader)),
                SeamConditions = conditions, FilterColumns = returned,
            };
        }

        // Open the file and read its Parquet schema for field_id resolution. Its size comes from the action, so
        // the open asks the store nothing: on an object store that was a HEAD per file before its footer (#722).
        var located = _locator.Resolve(addFile.Path);
        var file = await KnownLengthRandomAccessFile.OpenAsync(
                located.FileSystem, located.Path, addFile.Size, cancellationToken)
            .ConfigureAwait(false);
        ParquetFileReader? reader = null;
        try
        {
            reader = new ParquetFileReader(file, ownsFile: false, _dataFileReadOptions)
            {
                WholeBatchLiveShare = WholeBatchLiveShare,
                FusesAnswers = FusesAnswers,
                TwoPassReads = TwoPassReads,
                OnProvenRowGroup = CountProvenRowGroup,
            };

            // The footer, read here whether or not the columns need resolving against it: every read of the file
            // needs it, and a scan opens files AHEAD of the one it is planning, so that the footer's round trips
            // overlap the reads in flight. Left to the planner, an unprojected read would fetch each file's footer
            // one after another, on the one thread that plans.
            await DataFileFooter.ReadAsync(reader, file, located.Path, cancellationToken).ConfigureAwait(false);

            // A byte/short column the table widened reads as the INT32 it stores, not narrowed and widened back
            // (#839). Before any read: it changes the type every batch carries.
            await TypeWidening.StoredInt32Columns.ApplyAsync(reader, snapshot, mappingMode, cancellationToken)
                .ConfigureAwait(false);

            var fileColumns = await FileColumnsAsync(
                    reader, snapshot, columns, mappingMode, logicalToPhysical, withRowTracking: true, cancellationToken)
                .ConfigureAwait(false);
            Parquet.Schema.SchemaDescriptor? parquetSchema = null;

            Expressions.Predicate? filePredicate = null;
            if (rowGroupFilter is not null)
            {
                parquetSchema ??= await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false);
                filePredicate = RowGroupPushdown.ToFileColumns(
                    rowGroupFilter, snapshot.Schema, mappingMode, parquetSchema, snapshot.Metadata.PartitionColumns);
            }

            ParquetFileReader.SelectedPlanReader? selected = null;
            bool noRowsMatch = false;
            if (conditions is not null)
            {
                // Each condition's own columns, physical and present in this file. A condition over none of them
                // (only partition columns, or columns added after the file) answers the same for every row of the
                // file, so it is asked once, here, over one row of the table's shape — and only when some row is
                // live: a scan of an empty file, or of one its deletion vector empties, asks no condition anything,
                // so it must not fail on a value-dependent error here.
                //
                // The FilterRows filter goes in as its top-level conjuncts, in source order (#502 phase 4a). A
                // conjunct over none of the file's columns is answered up front, see FileConstantConjunctsAsync.
                // The others become one row predicate each, whose NULL answers stay live for the conjuncts after
                // them, so the split keeps the expression's three-valued AND. The reader hands each conjunct only
                // the rows still live, which measured 18-43% faster than one AND over 2-3 scattered conjuncts
                // keeping 9-76% (ConjunctSplitBenchmarks), and 12% slower when they keep 94%. The first host mask
                // after them drops the rows the filter answered NULL for.
                var steps = new List<ConditionStep>(conditions.Count);
                foreach (var condition in conditions)
                {
                    if (condition.Filter is { } filter)
                    {
                        foreach (var conjunct in Conjuncts(filter))
                        {
                            var conjunctColumns = PredicateColumns(conjunct, snapshot.ArrowSchema, emptyWhenUnreferenced: true);
                            steps.Add(new ConditionStep(
                                new RowCondition(conjunctColumns, batch => RowEvaluator.EvaluatePredicate(conjunct, batch)),
                                conjunct,
                                await ConditionFileColumnsAsync(conjunctColumns).ConfigureAwait(false)));
                        }
                    }
                    else
                    {
                        steps.Add(new ConditionStep(
                            condition, null, await ConditionFileColumnsAsync(condition.Columns).ConfigureAwait(false)));
                    }
                }

                var predicates = new List<RowPredicate>(steps.Count);
                IReadOnlyList<string>? everyColumn = null;

                // Row-group statistics may prove a run of conjuncts TRUE for every row, dropping it for that group (#502
                // phase 5c), only where the table trusts statistics proofs at all.
                var proofSchema = _options.TrustStatisticsProofs
                    ? parquetSchema ??= await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false)
                    : null;
                if (steps.Any(s => s.FileColumns is null))
                {
                    everyColumn = await FileColumnsAsync(
                            reader, snapshot, null, mappingMode, logicalToPhysical, withRowTracking: false,
                            cancellationToken)
                        .ConfigureAwait(false)
                        ?? (await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false))
                            .Root.Children.Select(c => c.Name).ToList();
                }

                bool? live = null;
                noRowsMatch = !await FileConstantConjunctsAsync().ConfigureAwait(false);
                var run = new List<ConditionStep>();
                bool afterFilter = false;
                foreach (var step in noRowsMatch ? [] : (IEnumerable<ConditionStep>)steps)
                {
                    if (step.Conjunct is not null)
                    {
                        if (step.Dropped)
                            continue;
                        if (step.Deferred is { } error)
                        {
                            // It raised over the file's one row, after a conjunct the reader answers row by row: it
                            // raises once a row survives the conjuncts before it, as it would in the expression.
                            FlushRun();
                            predicates.Add(new RowPredicate(predicates[^1].Columns, batch =>
                            {
                                if (batch.Length > 0)
                                    error.Throw();
                                return Repeat(true, 0);
                            }));
                            continue;
                        }

                        if (run.Count > 0 && !EvaluatesConjunctsTogether)
                            FlushRun();
                        run.Add(step);
                        continue;
                    }

                    // A host mask. FlushRun emits the filter's pending row-level conjuncts and sets afterFilter, so
                    // the first mask after them drops the rows they answered NULL for. A dropped (TRUE) file-constant
                    // conjunct in between emits nothing and leaves both alone.
                    FlushRun();
                    var condition = step.Condition;
                    var conditionFileColumns = step.FileColumns;
                    bool dropsEarlierNulls = afterFilter;
                    afterFilter = false;
                    if (conditionFileColumns is { Count: 0 } && predicates.Count > 0)
                    {
                        // After a condition the reader answers row by row, this one may be asked only once a row
                        // survives that: an earlier mask rejecting every row must keep it from being asked at all.
                        // So the reader asks it, over the columns it already read for the condition before, and
                        // the one answer for the file is computed the first time a batch has a row, then repeated
                        // for every row. (The reader also asks a predicate over no rows once none is live.)
                        var once = new Lazy<bool>(() => OneRowAnswer(condition) == true);
                        predicates.Add(new RowPredicate(
                            predicates[^1].Columns,
                            batch => Repeat(batch.Length > 0 && once.Value, batch.Length))
                        {
                            DropsEarlierNulls = dropsEarlierNulls,
                        });
                        continue;
                    }

                    if (conditionFileColumns is { Count: 0 })
                    {
                        if (!await LiveAsync().ConfigureAwait(false) || OneRowAnswer(condition) != true)
                        {
                            noRowsMatch = true;
                            break;
                        }

                        continue;
                    }

                    predicates.Add(new RowPredicate(conditionFileColumns ?? everyColumn!, ConditionMask(
                        condition, snapshot, addFile, mappingMode, physicalToLogical, logicalToPhysical,
                        partitionColumns, hasPartitions, byteArrays: _options.ParquetReadOptions.ByteArrayOutput))
                    {
                        DropsEarlierNulls = dropsEarlierNulls,
                        ValueWise = AnswersFromDictionaries && condition.ValueWise,
                    });
                }

                if (!noRowsMatch)
                    FlushRun();

                if (!noRowsMatch && predicates.Count > 0)
                {
                    selected = await reader.PrepareSelectedAsync(
                            new ParquetScan
                            {
                                Columns = fileColumns,
                                RowFilter = Observed(new RowFilter(predicates)),
                                ExcludedRows = deletedRows is { IsEmpty: false } ? deletedRows : null,
                                ExplicitPositions = explicitPositions,
                            },
                            cancellationToken)
                        .ConfigureAwait(false);
                }

                bool? OneRowAnswer(RowCondition condition) => FileConstantAnswer(condition, 1);

                // A file-constant condition over `rows` (1, or 0 to check only that it can be evaluated) rows of the
                // table's shape: the file's partition values, NULL for the columns it lacks. Returns the first row's
                // answer (null for none). The shaped batch's arrays are built here, so it is disposed here, after the
                // answer, which may be one of its own columns (a boolean partition column answering for itself).
                bool? FileConstantAnswer(RowCondition condition, int rows)
                {
                    var empty = new RecordBatch(new Apache.Arrow.Schema.Builder().Build(), [], rows);
                    using var shaped = ReconcileToTableShape(
                        empty, snapshot, addFile.PartitionValues, condition.Columns, partitionColumns, hasPartitions,
                        logicalToPhysical, addFile.Path, _options.ParquetReadOptions.ByteArrayOutput);
                    var answer = condition.Evaluate(shaped);
                    try
                    {
                        return rows == 0 ? null : answer.GetValue(0);
                    }
                    finally
                    {
                        Parquet.BatchSelector.Release(answer, shaped);
                    }
                }

                async ValueTask<IReadOnlyList<string>?> ConditionFileColumnsAsync(IReadOnlyList<string>? logical) =>
                    logical is null ? null : await FileColumnsAsync(
                            reader, snapshot, logical, mappingMode, logicalToPhysical, withRowTracking: false,
                            cancellationToken)
                        .ConfigureAwait(false);

                // Whether the file has a row the deletion vector leaves: a scan of an empty file, or of one its
                // deletion vector empties, asks no condition anything, so it must not fail on a value-dependent
                // error over the one row a file-constant condition is asked about.
                async ValueTask<bool> LiveAsync()
                {
                    if (live is null)
                    {
                        var footer = await reader.ReadMetadataAsync(cancellationToken).ConfigureAwait(false);
                        live = footer.NumRows > 0
                            && !(deletedRows is { IsEmpty: false } && deletedRows.ContainsRange(0, footer.NumRows));
                    }

                    return live.Value;
                }

                // The filter's conjuncts over none of the file's columns (only partition columns, or columns added
                // after the file was written) have one answer for the whole file, and are answered here, once, before
                // any row is read, wherever they stand in the filter, as Spark applies a partition filter before it
                // reads a file: TRUE drops the conjunct, FALSE or NULL skips the file (false is returned), since no
                // row can then pass. Skipping the file saves its rows, not the analysis: the filter's other conjuncts
                // are first asked over no rows, as EvalAnd asks every operand over an empty selection, so one that
                // cannot be evaluated at all (a wrong argument count, no common type) still raises. One that raises
                // before any conjunct the reader answers row by row raises here, as it would on the file's first row;
                // after one, it is deferred to its place (see Deferred), unless it raises over no rows too, which no
                // value caused. A file with no live row is skipped without asking any of them.
                async ValueTask<bool> FileConstantConjunctsAsync()
                {
                    bool rowLevelBefore = false;
                    foreach (var step in steps)
                    {
                        if (step.Conjunct is null)
                            continue;
                        if (step.FileColumns is not { Count: 0 })
                        {
                            rowLevelBefore = true;
                            continue;
                        }

                        if (!await LiveAsync().ConfigureAwait(false))
                            return false;

                        bool? answer;
                        try
                        {
                            answer = OneRowAnswer(step.Condition);
                        }
                        catch (Exception e) when (rowLevelBefore)
                        {
                            // Deferred only for an error the row's values cause (see above).
                            FileConstantAnswer(step.Condition, 0);
                            step.Deferred = System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(e);
                            continue;
                        }

                        if (answer != true)
                        {
                            foreach (var other in steps)
                            {
                                if (other.Conjunct is not null && other != step && !other.Dropped)
                                    FileConstantAnswer(other.Condition, 0);
                            }

                            return false;
                        }

                        step.Dropped = true;
                    }

                    return true;
                }

                // The pending run of adjacent row-level conjuncts, as one row predicate: their AND, whose NULL
                // answers stay live for the predicates after it.
                void FlushRun()
                {
                    if (run.Count == 0)
                        return;
                    var condition = run[0].Condition;
                    var runPredicate = run[0].Conjunct!;
                    IReadOnlyList<string>? runFileColumns = run[0].FileColumns;
                    if (run.Count > 1)
                    {
                        var conjuncts = run.Select(s => s.Conjunct!).ToList();
                        var and = new Expressions.AndPredicate(conjuncts);
                        runPredicate = and;
                        var logical = run.Any(s => s.Condition.Columns is null) ? null
                            : snapshot.ArrowSchema.FieldsList
                                .Where(f => run.Any(s => s.Condition.Columns!.Contains(f.Name)))
                                .Select(f => f.Name)
                                .ToList();
                        condition = new RowCondition(logical, batch => RowEvaluator.EvaluatePredicate(and, batch));
                        runFileColumns = run.Any(s => s.FileColumns is null) ? null
                            : run.SelectMany(s => s.FileColumns!).Distinct(StringComparer.Ordinal).ToList();
                    }

                    predicates.Add(new RowPredicate(runFileColumns ?? everyColumn!, ConditionMask(
                        condition, snapshot, addFile, mappingMode, physicalToLogical, logicalToPhysical,
                        partitionColumns, hasPartitions, keepNulls: true,
                        byteArrays: _options.ParquetReadOptions.ByteArrayOutput))
                    {
                        // Each conjunct's answer for a row depends on that row's values alone (#502 phase 4c), so the
                        // reader may answer it from a dictionary.
                        ValueWise = AnswersFromDictionaries && run.All(s => IsValueWise(s.Conjunct!)),
                        // A run that cannot raise may be asked about rows earlier predicates dropped (#502 phase 5a).
                        EvaluateWholeBatch = WholeBatchMask(
                            runPredicate, condition.Columns, snapshot, addFile, mappingMode, physicalToLogical,
                            logicalToPhysical, partitionColumns, hasPartitions),
                        Proof = ProofFor(runPredicate, snapshot, mappingMode, proofSchema),
                    });
                    run.Clear();
                    afterFilter = true;
                }
            }

            return new DataFileRead
            {
                AddFile = addFile, Snapshot = snapshot, Columns = columns, MappingMode = mappingMode,
                PhysicalToLogical = physicalToLogical, LogicalToPhysical = logicalToPhysical,
                DeletedRows = deletedRows, PartitionColumns = partitionColumns, HasPartitions = hasPartitions,
                File = file, Reader = reader, FileColumns = fileColumns, FilePredicate = filePredicate,
                Selected = selected, NoRowsMatch = noRowsMatch,
            };
        }
        catch
        {
            reader?.Dispose();
            file.Dispose();
            throw;
        }
    }

    /// <summary>
    /// One data file's batches as a scan returns them, each paired with the per-row metadata asked for:
    /// <paramref name="wantPositions"/> fills <see cref="FileBatch.Positions"/>, <paramref name="wantTracking"/>
    /// fills <see cref="FileBatch.RowIds"/> and <see cref="FileBatch.Versions"/>. <paramref name="reservation"/>
    /// is reserved against before each raw batch is decoded, when the read is part of a parallel read of files.
    /// </summary>
    private async IAsyncEnumerable<FileBatch> ReadFileBatchesAsync(
        AddFile addFile,
        IReadOnlyList<string>? columns,
        Snapshot.Snapshot snapshot,
        bool wantPositions,
        bool wantTracking,
        Expressions.Predicate? rowGroupFilter,
        ScanReservation reservation,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // strippedRowIdsOut/strippedVersionsOut: when non-null, each EMITTED batch appends its per-row RESOLVED
        // row id / commit version (materialized value where present, else add.baseRowId + absolute position /
        // add.defaultRowCommitVersion; null when underivable). A copy-on-write rewrite (UPDATE) uses these so a
        // moved row keeps its ORIGINAL id. strippedAbsPositionsOut adds the surviving row's ABSOLUTE in-file
        // position (parquet row index, DV-inclusive) — the row-level remap (Layer 3 B) uses it to correlate a
        // delete's target positions with stable row ids and to place the rebased deletion vector. The hidden
        // materialized columns are always stripped from the emitted user batches regardless (a foreign reader
        // must never see them).
        var read = await OpenDataFileAsync(addFile, columns, snapshot, rowGroupFilter, cancellationToken)
            .ConfigureAwait(false);
        try
        {
            IAsyncEnumerable<PositionedRecordBatch> source;
            if (read.Reader is null)
            {
                source = SeamSource(read, reservation, cancellationToken);
            }
            else
            {
                if (reservation != ScanReservation.None)
                {
                    // Reserve for the first batch before decoding it: the largest row group's estimated decoded
                    // size over the columns read. Later batches reserve what the previous one measured.
                    var reshaped = await ReconcileAddedBytesPerRowAsync(read, byteArrays: null, cancellationToken)
                        .ConfigureAwait(false);
                    reservation.SetInitialEstimate(await LargestFirstBatchBytesAsync(
                        read.Reader, read.FileColumns, read.DeletedRows, cancellationToken, reshaped.PerRow,
                        reshaped.PerDecodedRow).ConfigureAwait(false));
                }

                source = Reserving(
                    ReadPositionedAsync(read.Reader, read.FilePredicate, read.FileColumns, read.DeletedRows, cancellationToken),
                    reservation, cancellationToken);
            }

            await foreach (var processed in ProcessDataFileBatchesAsync(source, read, wantPositions, wantTracking, byteArrays: null, cancellationToken)
                .ConfigureAwait(false))
            {
                yield return processed;
            }
        }
        finally
        {
            read.Release();
        }
    }

    /// <summary>A whole file's raw batches through the codec seam, with their positions, reserving before each: a
    /// batch the one before says shares its buffers as what it adds (#1213).</summary>
    private static IAsyncEnumerable<PositionedRecordBatch> SeamSource(
        DataFileRead read, ScanReservation reservation, CancellationToken cancellationToken) =>
        ReservedSeamBatches(read.Seam!, read.SeamPath!, read.SeamColumns, reservation, cancellationToken);

    /// <summary>
    /// A file's raw batches through the codec seam, with their positions, each reserved before it is asked of the host
    /// (<see cref="Reserving"/>): a batch the one before says shares its buffers as what it adds (#1213). A step that holds
    /// a batch back until the next comes wraps this, so that it asks for the next through the reservation (#1218
    /// review): a scan's <see cref="ProcessFileBatchesAsync"/>, which also ends a run at the end of its input, or
    /// compaction's <see cref="EndingRuns"/>.
    /// </summary>
    internal static IAsyncEnumerable<PositionedRecordBatch> ReservedSeamBatches(
        IDataFileReader seam, string relativePath, IReadOnlyList<string>? physicalColumns,
        ScanReservation reservation, CancellationToken cancellationToken) =>
        Reserving(SeamBatches(seam, relativePath, physicalColumns, cancellationToken),
            reservation, cancellationToken, sharedViews: true, sizedByScan: true);

    /// <summary>
    /// <paramref name="source"/>'s batches, a batch that says the next shares its buffers held back until the next comes
    /// (<see cref="SharedRunTail{T}"/>), and the last batch with its flag cleared whatever it said: no run stays open past
    /// the file's end, where a scan's charge for it would be held until the scan ends. For a consumer of the raw batches
    /// that does not do so itself (compaction); it wraps the reserving source, so that the next batch is reserved before
    /// it is asked for (#1218 review).
    /// </summary>
    internal static async IAsyncEnumerable<PositionedRecordBatch> EndingRuns(
        IAsyncEnumerable<PositionedRecordBatch> source,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var tail = new SharedRunTail<PositionedRecordBatch>();
        // The batch just taken while the one held back goes out: ours until it is held or handed on, so disposed if the
        // enumeration stops at that yield (#1218 review).
        RecordBatch? taken = null;
        try
        {
            await foreach (var positioned in source.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                taken = positioned.Batch;
                if (tail.TryTake(out var before))
                    yield return before;
                taken = null;
                if (tail.Hold(positioned, positioned.SharesBuffersWithNext))
                    yield return positioned;
            }

            if (tail.TryTake(out var last))
                yield return last with { SharesBuffersWithNext = false };
        }
        finally
        {
            taken?.Dispose();
            tail.DisposeHeld(static p => p.Batch.Dispose());
        }
    }

    /// <summary>
    /// A row condition as the Parquet read's row predicate (#502): over the condition's physical columns as the file
    /// holds them, it answers the LOGICAL condition, so the batch is first brought to the table's shape as a scan's
    /// batches are (logical names, widened types, partition values, schema-evolution NULLs) for exactly the
    /// condition's columns (<see cref="RowCondition.Columns"/>; null for every column).
    /// </summary>
    private static Func<RecordBatch, BooleanArray> ConditionMask(
        RowCondition condition, Snapshot.Snapshot snapshot, AddFile addFile, ColumnMappingMode mappingMode,
        Dictionary<string, string> physicalToLogical, Dictionary<string, string> logicalToPhysical,
        IReadOnlyList<string> partitionColumns, bool hasPartitions, bool keepNulls = false,
        ByteArrayOutputKind? byteArrays = null) =>
        batch =>
        {
            var logical = ToLogicalBatch(batch, snapshot.Schema, mappingMode, physicalToLogical);
            logical = ColumnMappingRecursive.StripParquetFieldIds(logical);

            logical = ReconcileToTableShape(
                logical, snapshot, addFile.PartitionValues, condition.Columns, partitionColumns, hasPartitions,
                logicalToPhysical, addFile.Path, byteArrays, borrowed: batch);
            var answer = condition.Evaluate(logical);
            answer = keepNulls ? answer : NullAsFalse(answer, logical);

            // What the reshaping built for this answer, which nothing else holds (#822 review round 4).
            ByteArrayRepresentation.ReleaseReshaped(logical, batch, answer);
            return answer;
        };

    /// <summary>
    /// <see cref="ConditionMask"/> for <see cref="RowPredicate.EvaluateWholeBatch"/> (#502 phase 5a): the same batch,
    /// brought to the table's shape the same way, answered by <paramref name="predicate"/> only where the evaluator can
    /// do so with no row's value able to raise (<see cref="Expressions.Arrow.ArrowRowEvaluator.TryEvaluateWithoutRaising"/>);
    /// null otherwise. Not offered at all for a form that always declines. NULL answers are kept; a whole condition's
    /// NULL drops its row as FALSE does, and no predicate follows one that this is set for but the conjuncts of the same
    /// expression. Null when <see cref="EvaluatesWholeBatches"/> is off.
    /// <para>Bringing the whole batch to the table's shape can itself raise on a value that a gather of the live rows
    /// never reaches: a DATE widened to TIMESTAMP_NTZ overflows, checked, on a far-future day count. So any error while
    /// shaping declines, and the reader asks the live rows instead, where a live row's value raises as before (review
    /// round 1).</para>
    /// </summary>
    private Func<RecordBatch, BooleanArray?>? WholeBatchMask(
        Expressions.Predicate predicate, IReadOnlyList<string>? columns, Snapshot.Snapshot snapshot, AddFile addFile,
        ColumnMappingMode mappingMode, Dictionary<string, string> physicalToLogical,
        Dictionary<string, string> logicalToPhysical, IReadOnlyList<string> partitionColumns, bool hasPartitions)
    {
        if (!EvaluatesWholeBatches || !Expressions.Arrow.ArrowRowEvaluator.MayEvaluateWithoutRaising(predicate))
            return null;
        return batch =>
        {
            RecordBatch logical;
            try
            {
                logical = ToLogicalBatch(batch, snapshot.Schema, mappingMode, physicalToLogical);
                logical = ColumnMappingRecursive.StripParquetFieldIds(logical);
                logical = ReconcileToTableShape(
                    logical, snapshot, addFile.PartitionValues, columns, partitionColumns, hasPartitions,
                    logicalToPhysical, addFile.Path, _options.ParquetReadOptions.ByteArrayOutput, borrowed: batch);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                return null;
            }

            var answer = RowEvaluator.TryEvaluateWithoutRaising(predicate, logical);

            // What the reshaping built for this answer, which nothing else holds (#822 review round 4).
            ByteArrayRepresentation.ReleaseReshaped(logical, batch, answer);
            return answer;
        };
    }

    /// <summary>
    /// <see cref="RowPredicate.Proof"/> for <paramref name="predicate"/> (#502 phase 5c): the predicate over the file's
    /// columns, for the reader to prove TRUE for every row of a row group from its statistics and drop there. Only when
    /// the table trusts statistics proofs (<paramref name="fileSchema"/> is null otherwise) and the predicate is one a
    /// proof may stand in for (<see cref="EvaluatesEverywhere"/>: plain comparisons and null tests of the table's own
    /// columns, none casting a string, so skipping it raises nothing it would have raised). The translation never
    /// strengthens a proof: a reference the file cannot answer (a column the file lacks or holds in an older type)
    /// evaluates Unknown, which proves nothing.
    /// <para>Nor for a predicate that references a partition column (review round 2). Its value comes from the log as
    /// a string and is decoded only when the predicate is asked, which raises on a malformed one (`abc` for a DATE
    /// partition); an OR proven by its other branch would skip that. DELETE's file proof refuses partition columns in
    /// its leaves too, and evaluates a partition-only part for real (#511).</para>
    /// </summary>
    private static Expressions.Predicate? ProofFor(
        Expressions.Predicate predicate, Snapshot.Snapshot snapshot, ColumnMappingMode mappingMode,
        Parquet.Schema.SchemaDescriptor? fileSchema) =>
        fileSchema is null || !EvaluatesEverywhere(predicate, snapshot.Schema)
        || ReferencesAnyPartitionColumn(predicate, snapshot.Metadata.PartitionColumns)
            ? null
            : RowGroupPushdown.ToFileColumns(
                predicate, snapshot.Schema, mappingMode, fileSchema, snapshot.Metadata.PartitionColumns);

    /// <summary>
    /// Whether <paramref name="predicate"/> refers to any of <paramref name="partitionColumns"/>, by name ignoring case
    /// as <see cref="EvaluatesEverywhere"/> resolves one.
    /// </summary>
    private static bool ReferencesAnyPartitionColumn(
        Expressions.Predicate predicate, IReadOnlyList<string> partitionColumns)
    {
        if (partitionColumns.Count == 0)
            return false;
        var partitions = new HashSet<string>(partitionColumns, StringComparer.OrdinalIgnoreCase);
        return Visit(predicate);

        bool Visit(Expressions.Expression expression) => expression switch
        {
            Expressions.AndPredicate and => and.Children.Any(Visit),
            Expressions.OrPredicate or => or.Children.Any(Visit),
            Expressions.NotPredicate not => Visit(not.Child),
            Expressions.ComparisonPredicate cmp => Visit(cmp.Left) || Visit(cmp.Right),
            Expressions.UnaryPredicate unary => Visit(unary.Operand),
            Expressions.SetPredicate set => Visit(set.Operand) || set.Values.Any(Visit),
            Expressions.FunctionCall call => call.Arguments.Any(Visit),
            Expressions.UnboundReference reference => partitions.Contains(reference.NameParts[0]),
            _ => false,
        };
    }

    /// <summary>Whether a predicate the scan built carries a statistics proof, for tests.</summary>
    internal static bool OffersProof(RowPredicate predicate) => predicate.Proof is not null;

    /// <summary>
    /// How many row groups this table's scans and DELETEs have read with a predicate dropped on its statistics proof
    /// (#502 phase 5c): for tests, so that a proof is shown to hold, not only to be offered.
    /// </summary>
    internal int ProvenRowGroups => Volatile.Read(ref _provenRowGroups);

    private int _provenRowGroups;

    private void CountProvenRowGroup() => Interlocked.Increment(ref _provenRowGroups);

    /// <summary>
    /// Whether filter conjuncts and DELETE predicates that cannot raise are offered to the reader for whole batches
    /// (<see cref="WholeBatchMask"/>). On by default; off for the A/B (#502 phase 5a) and as the tests' oracle.
    /// </summary>
    internal bool EvaluatesWholeBatches { get; set; } = true;

    /// <summary>Whether a predicate the scan built offers whole-batch answers, for tests (which cannot see Parquet's
    /// internals).</summary>
    internal static bool OffersWholeBatch(RowPredicate predicate) => predicate.EvaluateWholeBatch is not null;

    /// <summary>
    /// <see cref="ParquetFileReader.WholeBatchLiveShare"/> for this table's data-file reads, for the A/B sweep: the share
    /// of a batch's rows that must still be live for a predicate to be asked about the whole batch.
    /// </summary>
    internal double WholeBatchLiveShare { get; set; } = BatchSelector.DefaultWholeBatchLiveShare;

    /// <summary>
    /// <see cref="ParquetFileReader.FusesAnswers"/> for this table's data-file reads: whether adjacent value-wise conjuncts
    /// over one column are answered from its dictionary together (#502 phase 5b). On by default; off for the A/B and as
    /// the tests' oracle.
    /// </summary>
    internal bool FusesAnswers { get; set; } = true;

    /// <summary>
    /// <see cref="ParquetFileReader.TwoPassReads"/> for this table's data-file reads: true or false forces two-pass
    /// selected reads on or off, null (the default) lets the reader decide. For the A/B benchmarks (#830).
    /// </summary>
    internal bool? TwoPassReads { get; set; }

    /// <summary>One answer for every row of a batch.</summary>
    private static BooleanArray Repeat(bool answer, int length) => BooleanArrayWriter.Repeat(answer, length);

    /// <summary>
    /// A finished condition's answer, with NULL as FALSE. The Parquet <see cref="RowFilter"/> keeps a row its
    /// predicate answers NULL for live for the predicates after it, which is right for conjuncts split out of one
    /// expression (their AND is three-valued), but each row condition is a whole one: its NULL already drops the
    /// row, and the conditions after it — a host mask that reads a nullable column, say — must not be asked about it.
    /// </summary>
    private static BooleanArray NullAsFalse(BooleanArray answer, RecordBatch input)
    {
        if (answer.NullCount == 0)
            return answer;
        var keep = new BooleanArrayWriter(answer.Length);
        for (int i = 0; i < answer.Length; i++)
            keep.Append(answer.GetValue(i) == true);
        var result = keep.Build();
        BatchSelector.Release(answer, input);
        return result;
    }

    /// <summary>
    /// One row condition of a scan (#502): the exact <see cref="DeltaReadOptions.Filter"/>, or a host's
    /// <see cref="DeltaRowMask"/>. <see cref="Evaluate"/> answers a LOGICAL batch of the table's shape that holds at
    /// least <see cref="Columns"/> (null: the condition may read any column, so the batch holds every one); TRUE keeps
    /// a row, FALSE or NULL drops it (see <see cref="NullAsFalse"/>).
    /// </summary>
    internal sealed record RowCondition(IReadOnlyList<string>? Columns, Func<RecordBatch, BooleanArray> Evaluate)
    {
        /// <summary>
        /// The <see cref="DeltaReadOptions.FilterRows"/> filter this condition evaluates, if it is that one: the
        /// built-in reader splits it into its top-level conjuncts (#502 phase 4a). Null for a host mask.
        /// </summary>
        public Expressions.Predicate? Filter { get; init; }

        /// <summary>A host mask's <see cref="DeltaRowMask.ValueWise"/>; false for the filter, whose conjuncts are
        /// judged one by one (<see cref="IsValueWise"/>).</summary>
        public bool ValueWise { get; init; }
    }

    /// <summary>
    /// Whether <paramref name="expression"/>'s answer for a row depends only on that row's values, so the Parquet
    /// reader may evaluate it once over a column chunk's dictionary (#502 phase 4c,
    /// <see cref="RowPredicate.ValueWise"/>): column references, literals, the predicate forms, and calls to
    /// functions the registry declares foldable (<see cref="Expressions.Arrow.IFoldableFunctions"/>: deterministic, and
    /// reading nothing but their arguments). Anything else, a variant path included, answers false, which costs
    /// only the speed-up.
    /// </summary>
    internal static bool IsValueWise(Expressions.Expression expression) => expression switch
    {
        Expressions.UnboundReference or Expressions.BoundReference or Expressions.LiteralExpression
            or Expressions.TruePredicate or Expressions.FalsePredicate => true,
        Expressions.AndPredicate and => and.Children.All(IsValueWise),
        Expressions.OrPredicate or => or.Children.All(IsValueWise),
        Expressions.NotPredicate not => IsValueWise(not.Child),
        Expressions.ComparisonPredicate cmp => IsValueWise(cmp.Left) && IsValueWise(cmp.Right),
        Expressions.UnaryPredicate unary => IsValueWise(unary.Operand),
        Expressions.SetPredicate set => IsValueWise(set.Operand) && set.Values.All(IsValueWise),
        Expressions.FunctionCall call => Functions.IsRegistered(call.Name) && Functions.IsFoldable(call.Name)
            && call.Arguments.All(IsValueWise),
        _ => false,
    };

    /// <summary>
    /// One step of a file's row conditions, as the built-in reader applies them: a conjunct of the filter
    /// (<see cref="Conjunct"/> set), or a whole host mask.
    /// </summary>
    private sealed class ConditionStep(
        RowCondition condition, Expressions.Predicate? conjunct, IReadOnlyList<string>? fileColumns)
    {
        public RowCondition Condition { get; } = condition;
        public Expressions.Predicate? Conjunct { get; } = conjunct;

        /// <summary>The file's physical columns the step reads; empty for none, null for every column.</summary>
        public IReadOnlyList<string>? FileColumns { get; } = fileColumns;

        /// <summary>A file-constant conjunct answered TRUE for the file: nothing left to ask.</summary>
        public bool Dropped { get; set; }

        /// <summary>
        /// A file-constant conjunct that raised over the file's one row, after a conjunct answered row by row: it is
        /// raised only once a row survives the conjuncts before it.
        /// </summary>
        public System.Runtime.ExceptionServices.ExceptionDispatchInfo? Deferred { get; set; }
    }

    /// <summary>A filter's top-level conjuncts, in source order, nested ANDs flattened.</summary>
    private static IEnumerable<Expressions.Predicate> Conjuncts(Expressions.Predicate predicate) =>
        predicate is Expressions.AndPredicate and ? and.Children.SelectMany(Conjuncts) : [predicate];

    /// <summary>
    /// Evaluates adjacent row-level conjuncts of a <see cref="DeltaReadOptions.FilterRows"/> filter together, as one
    /// AND, rather than each as its own row predicate. For tests and the ConjunctSplitBenchmarks A/B; the
    /// file-constant conjuncts are answered up front either way.
    /// </summary>
    internal bool EvaluatesConjunctsTogether { get; set; }

    /// <summary>
    /// Whether the scan and DELETE mark a value-wise conjunct, predicate or host mask as such, letting the Parquet
    /// reader answer it from a column chunk's dictionary (#502 phase 4c). True by default; false for the
    /// ValueWiseBenchmarks A/B and as the tests' oracle.
    /// </summary>
    internal bool AnswersFromDictionaries { get; set; } = true;

    /// <summary>Shown each <see cref="RowFilter"/> a scan or DELETE hands the Parquet reader, for tests.</summary>
    internal Action<RowFilter>? RowFilterObserver { get; set; }

    private RowFilter Observed(RowFilter filter)
    {
        RowFilterObserver?.Invoke(filter);
        return filter;
    }

    /// <summary>The scan's row conditions, in the order they apply: the exact filter, then the host's masks.</summary>
    private static IReadOnlyList<RowCondition>? RowConditions(DeltaReadOptions options, Snapshot.Snapshot snapshot)
    {
        var conditions = new List<RowCondition>();
        if (options.FilterRows && options.Filter is { } filter)
        {
            conditions.Add(new RowCondition(
                PredicateColumns(filter, snapshot.ArrowSchema), batch => RowEvaluator.EvaluatePredicate(filter, batch))
            {
                Filter = filter,
            });
        }

        foreach (var mask in options.RowMasks ?? [])
        {
            conditions.Add(new RowCondition(mask.Columns, batch => AskHostMask(mask, batch))
            {
                ValueWise = mask.ValueWise,
            });
        }
        return conditions.Count == 0 ? null : conditions;
    }

    /// <summary>A host mask over exactly its own columns of <paramref name="batch"/>, in its order.</summary>
    private static BooleanArray AskHostMask(DeltaRowMask mask, RecordBatch batch)
    {
        var fields = new List<Field>(mask.Columns.Count);
        var arrays = new List<IArrowArray>(mask.Columns.Count);
        foreach (var name in mask.Columns)
        {
            int index = -1;
            for (int i = 0; i < batch.ColumnCount && index < 0; i++)
            {
                if (string.Equals(batch.Schema.GetFieldByIndex(i).Name, name, StringComparison.Ordinal))
                    index = i;
            }

            if (index < 0)
                throw new InvalidOperationException($"Row mask column '{name}' is missing from the batch read for it.");
            fields.Add(batch.Schema.GetFieldByIndex(index));
            arrays.Add(batch.Column(index));
        }

        var asked = new RecordBatch(new Apache.Arrow.Schema(fields, null), arrays, batch.Length);
        var answer = mask.Mask(asked) ?? throw new InvalidOperationException("A row mask returned null.");
        if (answer.Length != batch.Length)
        {
            // The scan owns the answer even when it refuses it.
            BatchSelector.Release(answer, asked);
            throw new InvalidOperationException(
                $"A row mask answered {answer.Length} rows for a batch of {batch.Length}.");
        }

        return answer;
    }

    /// <summary>Refuses a host mask naming a column the table doesn't have, before any file is read.</summary>
    private static void RefuseUnknownMaskColumns(IReadOnlyList<DeltaRowMask>? masks, Snapshot.Snapshot snapshot)
    {
        if (masks is null)
            return;
        var known = new HashSet<string>(snapshot.ArrowSchema.FieldsList.Select(f => f.Name), StringComparer.Ordinal);
        foreach (var mask in masks)
        {
            if (mask is null)
                throw new ArgumentException("A row mask is null.", nameof(DeltaReadOptions.RowMasks));
            foreach (var name in mask.Columns)
            {
                if (!known.Contains(name))
                {
                    throw new ArgumentException(
                        $"Row mask column '{name}' is not a column of the table.", nameof(DeltaReadOptions.RowMasks));
                }
            }
        }
    }

    /// <summary>
    /// <see cref="ProcessFileBatchesAsync"/> for an exact filter's selected read (#502): the reader has already
    /// removed the deletion vector's rows and the filter's, and says where each kept row is, so this only brings the
    /// batch to the table's shape and derives each row's position, id and commit version from its position.
    /// </summary>
    private static async IAsyncEnumerable<FileBatch> ProcessSelectedFileBatchesAsync(
        IAsyncEnumerable<SelectedRecordBatch> source,
        DataFileRead read,
        bool wantPositions,
        bool wantTracking,
        ByteArrayOutputKind byteArrays,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var snapshot = read.Snapshot;
        var addFile = read.AddFile;
        var (matRowIdName, matRowVerName) = DeltaLake.RowTracking.RowTrackingConfig
            .TryGetMaterializedColumnNames(snapshot.Metadata.Configuration);
        bool hasMaterialized = matRowIdName is not null || matRowVerName is not null;

        await foreach (var selected in source.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            var where = selected.Positions;
            var raw = RawBatchBuffers.Of(selected.Batch); // what the output drops is released once it is built (#855)
            var result = ToLogicalBatch(selected.Batch, snapshot.Schema, read.MappingMode, read.PhysicalToLogical);
            result = ColumnMappingRecursive.StripParquetFieldIds(result);
            Int64Array? rawMatIds = null, rawMatVers = null;
            if (hasMaterialized)
            {
                (result, rawMatIds, rawMatVers) = RowTracking.RowTrackingWriter
                    .StripMaterializedColumns(result, matRowIdName, matRowVerName);
            }

            int rows = result.Length;
            Int64Array? positions = null, rowIds = null, versions = null;
            if (wantTracking)
            {
                var idb = new Int64ArrayWriter(rows);
                var vrb = new Int64ArrayWriter(rows);
                for (int i = 0; i < rows; i++)
                {
                    long? mid = rawMatIds is not null && !rawMatIds.IsNull(i) ? rawMatIds.GetValue(i) : null;
                    long? id = mid ?? (addFile.BaseRowId is { } ab ? ab + where[i] : (long?)null);
                    if (id is { } iv) idb.Append(iv); else idb.AppendNull();

                    long? mv = rawMatVers is not null && !rawMatVers.IsNull(i) ? rawMatVers.GetValue(i) : null;
                    long? ver = mv ?? addFile.DefaultRowCommitVersion;
                    if (ver is { } vv) vrb.Append(vv); else vrb.AppendNull();
                }

                rowIds = idb.Build();
                versions = vrb.Build();
            }

            if (wantPositions)
            {
                if (where.Explicit is { } explicitPositions)
                {
                    positions = explicitPositions;
                }
                else
                {
                    positions = SequentialInt64(where.FirstRow, rows);
                }
            }
            else
            {
                where.Explicit?.Dispose();
            }

            var shaped = ReconcileToTableShape(
                result, snapshot, addFile.PartitionValues, read.Columns, read.PartitionColumns, read.HasPartitions,
                read.LogicalToPhysical, addFile.Path, byteArrays);
            raw.ReleaseAllBut(shaped, positions);
            yield return new FileBatch(shaped, positions, rowIds, versions, selected.SharesBuffersWithNext)
            {
                SameViewAsNext = selected.SameViewAsNext,
                DecodeBuffers = selected.DecodeBuffers,
                ViewsDroppedBefore = selected.ViewsDroppedBefore,
            };
        }
    }

    /// <summary>
    /// The per-batch pipeline below, for the raw batches of <paramref name="read"/>'s file: any run of them, in file order, each with its file
    /// position. The pipeline keeps no state from one batch to the next, so a scan split by row group runs it
    /// once per row group.
    /// </summary>
    /// <param name="byteArrays">The representation to put the string and binary columns in (#793): the table's
    /// <see cref="ParquetReadOptions.ByteArrayOutput"/> for a read that hands its batches to the caller; null for a
    /// DML read, which keeps the representations it always had (review round 2: partition routing and other DML
    /// steps don't take a view for a partition or backfilled column).</param>
    private IAsyncEnumerable<FileBatch> ProcessDataFileBatchesAsync(
        IAsyncEnumerable<PositionedRecordBatch> source,
        DataFileRead read,
        bool wantPositions,
        bool wantTracking,
        ByteArrayOutputKind? byteArrays,
        CancellationToken cancellationToken)
    {
        // A read that hands its batches on returns a batch the deletion vector leaves a few runs of as slices of it
        // (#1208), unless conditions still have to be applied to it through the seam: those ask about a compact batch.
        // A DML read (byteArrays null) copies: it writes its rows back, and checks their values.
        var batches = ProcessFileBatchesAsync(
            source, read.AddFile, read.Snapshot, read.Columns, read.MappingMode, read.PhysicalToLogical,
            read.LogicalToPhysical, read.DeletedRows, read.PartitionColumns, read.HasPartitions,
            wantPositions: wantPositions || read.SeamConditions is not null, wantTracking, byteArrays,
            slices: byteArrays is not null && read.SeamConditions is null, cancellationToken);
        return read.SeamConditions is { } conditions
            ? FilterSeamBatchesAsync(batches, conditions, read.FilterColumns, wantPositions, cancellationToken)
            : batches;
    }

    /// <summary>
    /// The scan's row conditions through the codec seam (#502): the seam returns every row, so each condition is
    /// applied in turn to each batch once it has the table's shape, over the rows the ones before it kept, and the
    /// batch is then cut back to <paramref name="returned"/>, the caller's projection (null: every column), dropping
    /// the columns read only for the conditions. The positions, ids and versions follow the rows kept.
    /// </summary>
    private static async IAsyncEnumerable<FileBatch> FilterSeamBatchesAsync(
        IAsyncEnumerable<FileBatch> batches,
        IReadOnlyList<RowCondition> conditions,
        IReadOnlyList<string>? returned,
        bool wantPositions,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // The batches one batch becomes, not yet handed on: disposed if the enumeration ends part-way through them.
        var cut = new List<FileBatch>();
        // A host's views of one decode share its buffers (#1213), as the built-in reader's do (#1210), and the steps
        // before this one have kept their run whole: the batch it emits last for a view goes on saying so. As there,
        // that item is held back until the next comes, so that a view the conditions drop whole cannot leave its
        // decode's run open; and a view handed on carries the views of its decode dropped before it, here and before.
        var tail = new SharedRunTail<FileBatch>();
        int dropped = 0;
        bool inDecode = false;
        int next = 0;
        try
        {
            await foreach (var fb in batches.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                cut.Clear();
                next = 0;
                if (!inDecode)
                    dropped = 0; // the read released the last decode's reservations when it began this one
                inDecode = fb.SharesWithNext;
                int droppedBefore = dropped + fb.ViewsDroppedBefore;
                if (FilterSeamBatch(fb, conditions, returned, wantPositions, cut) is { } whole)
                    cut.Add(whole);

                if (cut.Count == 0)
                {
                    dropped = droppedBefore + 1;
                }
                else
                {
                    dropped = 0;
                    cut[0] = cut[0] with { DecodeBuffers = fb.DecodeBuffers, ViewsDroppedBefore = droppedBefore };
                }

                while (next < cut.Count)
                {
                    if (tail.TryTake(out var before))
                        yield return before;
                    var item = cut[next++];
                    if (tail.Hold(item, item.SharesWithNext))
                        yield return item;
                }

                if (!fb.SharesWithNext && tail.TryTake(out var last))
                    yield return last with { SharesWithNext = false, SameViewAsNext = false };
            }

            if (tail.TryTake(out var end))
                yield return end with { SharesWithNext = false, SameViewAsNext = false };
        }
        finally
        {
            for (; next < cut.Count; next++)
                cut[next].Dispose();
            tail.DisposeHeld(static fb => fb.Dispose());
        }
    }

    /// <summary>
    /// <see cref="FilterSeamBatchesAsync"/> for one batch: the batch it becomes, or null when it becomes none or one
    /// slice per run of the rows the last condition keeps, added to <paramref name="cut"/> (#1208). A condition before
    /// the last is asked only about the rows the ones before it kept, so those are copied (a run at a time when the runs
    /// are long enough); the last one's rows are sliced when they are a few runs of most of the batch
    /// (<see cref="RowRuns.Slices"/>), with the positions, ids and versions cut by the same runs. Takes ownership of
    /// the batch and its arrays.
    /// </summary>
    private static FileBatch? FilterSeamBatch(
        FileBatch fb,
        IReadOnlyList<RowCondition> conditions,
        IReadOnlyList<string>? returned,
        bool wantPositions,
        List<FileBatch> cut)
    {
        var batch = fb.Batch;
        Int64Array? positions = fb.Positions, rowIds = fb.RowIds, versions = fb.Versions;
        int[]? sliced = null; // the rows the last condition keeps, when they are sliced
        for (int c = 0; c < conditions.Count; c++)
        {
            var mask = conditions[c].Evaluate(batch);
            int[] kept = ArrowCompute.SelectedIndices(mask);
            BatchSelector.Release(mask, batch);
            if (kept.Length == batch.Length)
                continue;
            if (kept.Length == 0)
            {
                // Nothing to emit, so nothing to gather: a gather of every column would be wasted work, and
                // fails outright on a column type ArrowCompute.Take doesn't gather.
                new FileBatch(batch, positions, rowIds, versions).Dispose();
                return null;
            }

            int runs = RowRuns.Count(kept);
            if (c == conditions.Count - 1 && RowRuns.Slices(batch.Length, kept.Length, runs))
            {
                sliced = kept;
                break;
            }

            var gathered = RowRuns.Gather(batch, kept, runs);
            var (p, r, v) = (positions, rowIds, versions);
            positions = p is null ? null : (Int64Array)RowRuns.Gather(p, kept, runs);
            rowIds = r is null ? null : (Int64Array)RowRuns.Gather(r, kept, runs);
            versions = v is null ? null : (Int64Array)RowRuns.Gather(v, kept, runs);

            // The superseded arrays: a fixed-width gather copies, so the metadata goes outright; the batch
            // keeps any column the gather shares a buffer with (a view's data, a dictionary).
            BatchSelector.ReleaseAfterGather(batch, gathered);
            p?.Dispose();
            r?.Dispose();
            v?.Dispose();
            batch = gathered;
        }

        if (batch.Length == 0)
        {
            new FileBatch(batch, positions, rowIds, versions).Dispose();
            return null;
        }

        if (!wantPositions)
        {
            positions?.Dispose();
            positions = null;
        }

        // By name, not by count: a projection naming a column the table lacks returns fewer columns than it
        // names, so a filter column could make up the difference and survive a count comparison.
        if (returned is not null && batch.Schema.FieldsList.Any(f => !returned.Contains(f.Name)))
        {
            var fields = new List<Field>(returned.Count);
            var arrays = new List<IArrowArray>(returned.Count);
            for (int i = 0; i < batch.ColumnCount; i++)
            {
                var field = batch.Schema.GetFieldByIndex(i);
                if (returned.Contains(field.Name))
                {
                    fields.Add(field);
                    arrays.Add(batch.Column(i));
                }
            }

            // The dropped columns are released buffer by buffer, keeping any the kept ones share (a gather of a view or
            // a dictionary column does): a whole column's Dispose would free those too (#855).
            var all = RawBatchBuffers.Of(batch);
            batch = new RecordBatch(new Apache.Arrow.Schema(fields, batch.Schema.Metadata), arrays, batch.Length);
            all.ReleaseAllBut(batch, positions, rowIds, versions);
        }

        // What the batch becomes goes on sharing the decode of the view it came from with the next view (#1213).
        var whole = new FileBatch(batch, positions, rowIds, versions, fb.SharesWithNext);
        if (sliced is null)
            return whole;

        try
        {
            CutIntoRuns(whole, sliced, cut);
        }
        finally
        {
            // The slices hold references of their own.
            whole.Dispose();
        }

        return null;
    }

    /// <summary>
    /// Adds to <paramref name="cut"/> one slice of <paramref name="fb"/> and its metadata arrays per run of the rows
    /// <paramref name="kept"/> lists (ascending, at least one), each but the last saying it shares its memory with the
    /// next, and the last saying so when <paramref name="fb"/> does: a view of a decode the next batch shares (#1210).
    /// <paramref name="fb"/> is left for the caller to release. On a failure, nothing is left in
    /// <paramref name="cut"/>.
    /// </summary>
    private static void CutIntoRuns(FileBatch fb, ReadOnlySpan<int> kept, List<FileBatch> cut)
    {
        int runs = RowRuns.Count(kept);
        int[] starts = System.Buffers.ArrayPool<int>.Shared.Rent(runs);
        int[] lengths = System.Buffers.ArrayPool<int>.Shared.Rent(runs);
        try
        {
            RowRuns.ToRuns(kept, starts, lengths);
            for (int r = 0; r < runs; r++)
                cut.Add(SliceOf(fb, starts[r], lengths[r], sharesWithNext: r < runs - 1 || fb.SharesWithNext)
                    with { SameViewAsNext = r < runs - 1 });
        }
        catch
        {
            foreach (var slice in cut)
                slice.Dispose();
            cut.Clear();
            throw;
        }
        finally
        {
            System.Buffers.ArrayPool<int>.Shared.Return(starts);
            System.Buffers.ArrayPool<int>.Shared.Return(lengths);
        }
    }

    /// <summary>Rows [<paramref name="start"/>, +<paramref name="length"/>) of a batch and its metadata arrays, each
    /// holding a reference of its own to their buffers. On a failure, what was sliced is disposed.</summary>
    private static FileBatch SliceOf(FileBatch fb, int start, int length, bool sharesWithNext)
    {
        RecordBatch? batch = null;
        Int64Array? positions = null, rowIds = null, versions = null;
        try
        {
            batch = RowRuns.Slice(fb.Batch, start, length);
            positions = fb.Positions is null ? null : (Int64Array)RowRuns.Slice(fb.Positions, start, length);
            rowIds = fb.RowIds is null ? null : (Int64Array)RowRuns.Slice(fb.RowIds, start, length);
            versions = fb.Versions is null ? null : (Int64Array)RowRuns.Slice(fb.Versions, start, length);
            return new FileBatch(batch, positions, rowIds, versions, sharesWithNext);
        }
        catch
        {
            batch?.Dispose();
            positions?.Dispose();
            rowIds?.Dispose();
            versions?.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The per-batch read pipeline shared by the built-in <c>ParquetFileReader</c> and a pluggable
    /// <see cref="IDataFileReader"/>: everything ABOVE the raw decode. The source yields RAW batches —
    /// physical column names, file order, deletion-vector rows included — and this applies the logical
    /// rename, DV filtering, type widening, partition-column re-add, row-tracking strip, and the
    /// schema-evolution backfill. Position-keyed steps (DV filtering) depend on the source preserving
    /// file order, which is part of the <see cref="IDataFileReader"/> contract.
    /// </summary>
    private async IAsyncEnumerable<FileBatch> ProcessFileBatchesAsync(
        IAsyncEnumerable<PositionedRecordBatch> source,
        AddFile addFile,
        Snapshot.Snapshot snapshot,
        IReadOnlyList<string>? columns,
        ColumnMappingMode mappingMode,
        Dictionary<string, string> physicalToLogical,
        Dictionary<string, string> logicalToPhysical,
        RoaringPositionBitmap? deletedRows,
        IReadOnlyList<string> partitionColumns,
        bool hasPartitions,
        bool wantPositions,
        bool wantTracking,
        ByteArrayOutputKind? byteArrays,
        bool slices,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // Hidden materialized row-tracking columns (a copy-on-write rewrite wrote each moved row's original id +
        // commit version under these declared physical names). Stripped from every emitted batch so a reader
        // never sees them; their values feed the rowid out-params when a caller (UPDATE) requests them.
        var (matRowIdName, matRowVerName) = DeltaLake.RowTracking.RowTrackingConfig
            .TryGetMaterializedColumnNames(snapshot.Metadata.Configuration);
        bool hasMaterialized = matRowIdName is not null || matRowVerName is not null;

        // The batches a raw batch becomes, not yet handed on: disposed if the enumeration ends part-way through them.
        var cut = new List<FileBatch>();
        // The last batch handed on while it says the next shares its memory, until that is so: a raw batch the
        // deletion vector deletes whole that was the last view of its decode ends the run of the views before it (#1210).
        var tail = new SharedRunTail<FileBatch>();
        var dropped = new DroppedViews();
        int next = 0;
        try
        {
            await foreach (var positioned in source.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                cut.Clear();
                next = 0;
                dropped.Next(positioned.SharesBuffersWithNext);
                // The decode the next view goes on reading, before a step lets this view's buffers go (#1211 review).
                var decode = positioned.SharesBuffersWithNext ? ArrowSizes.BuffersOf(positioned.Batch) : null;
                if (ProcessFileBatch(
                        positioned.Batch, positioned.FirstRow, positioned.SharesBuffersWithNext, addFile, snapshot, columns,
                        mappingMode, physicalToLogical, logicalToPhysical,
                        deletedRows, partitionColumns, hasPartitions, wantPositions, wantTracking, byteArrays, slices,
                        matRowIdName, matRowVerName, hasMaterialized, cut) is { } whole)
                {
                    cut.Add(whole);
                }

                if (cut.Count == 0)
                    dropped.Dropped();
                else
                    cut[0] = cut[0] with { DecodeBuffers = decode, ViewsDroppedBefore = dropped.HandedOn() };

                while (next < cut.Count)
                {
                    if (tail.TryTake(out var before))
                        yield return before;
                    var fb = cut[next++];
                    if (tail.Hold(fb, fb.SharesWithNext))
                        yield return fb;
                }

                if (!positioned.SharesBuffersWithNext && tail.TryTake(out var last))
                    yield return last with { SharesWithNext = false, SameViewAsNext = false };
            }

            if (tail.TryTake(out var end))
                yield return end with { SharesWithNext = false, SameViewAsNext = false };
        }
        finally
        {
            for (; next < cut.Count; next++)
                cut[next].Dispose();
            tail.DisposeHeld(static fb => fb.Dispose());
        }
    }

    /// <summary>
    /// <see cref="ProcessFileBatchesAsync"/> for one raw batch, whose first row is at file position
    /// <paramref name="firstRow"/>: the batch it becomes, or null when it becomes none or (with
    /// <paramref name="slices"/>) one slice per run of the rows the deletion vector leaves, added to
    /// <paramref name="cut"/>. Takes ownership of the batch.
    /// </summary>
    private static FileBatch? ProcessFileBatch(
        RecordBatch batch,
        long firstRow,
        bool sharesWithNext,
        AddFile addFile,
        Snapshot.Snapshot snapshot,
        IReadOnlyList<string>? columns,
        ColumnMappingMode mappingMode,
        Dictionary<string, string> physicalToLogical,
        Dictionary<string, string> logicalToPhysical,
        RoaringPositionBitmap? deletedRows,
        IReadOnlyList<string> partitionColumns,
        bool hasPartitions,
        bool wantPositions,
        bool wantTracking,
        ByteArrayOutputKind? byteArrays,
        bool slices,
        string? matRowIdName,
        string? matRowVerName,
        bool hasMaterialized,
        List<FileBatch> cut)
    {
        // firstRow is the absolute file position of this raw batch's first row, from the SOURCE rather than a
        // running count of batch lengths: a pruned read skips row groups, and every position after the first
        // skipped one would be off by its row count.
        // What the batch holds as read, before any step releases part of it: what the output drops is released
        // once it is built (#855).
        var raw = RawBatchBuffers.Of(batch);

        // Rename columns back to logical names.
        var result = ToLogicalBatch(batch, snapshot.Schema, mappingMode, physicalToLogical);

        // The file's field ids have done their job (resolving columns above); a caller never sees them.
        result = ColumnMappingRecursive.StripParquetFieldIds(result);

        // Strip the hidden materialized row-tracking columns UP FRONT (before DV filter / widening /
        // partition re-add / backfill), so the rest of the pipeline operates on exactly the user columns
        // — its behavior is unchanged for a file that carries no such column (the common case).
        Int64Array? rawMatIds = null, rawMatVers = null;
        if (hasMaterialized)
        {
            (result, rawMatIds, rawMatVers) = RowTracking.RowTrackingWriter
                .StripMaterializedColumns(result, matRowIdName, matRowVerName);
        }

        // The raw batch's rows that survive the deletion vector, in emit order: computed ONCE, from a selection
        // mask, and used both to drop the deleted rows and to keep the rowid out-params row-aligned with the
        // emitted batch. A batch the DV does not touch allocates nothing and passes through untouched.
        Int64Array? positions = null, rowIds = null, versions = null;
        using (var kept = deletedRows is null
            ? default
            : KeptRows.For(deletedRows, firstRow, batch.Length))
        {
            int survivors = deletedRows is null ? batch.Length : kept.Count;
            if (survivors == 0)
            {
                // All rows in this batch were deleted (no surviving ids to emit either): nothing reads it again.
                // The renames above reuse the source's arrays, so disposing `result` releases its buffers (#791).
                result.Dispose();
                rawMatIds?.Dispose();
                rawMatVers?.Dispose();
                raw.ReleaseAllBut(null); // and a column the renames dropped (#855)
                return null;
            }

            if (deletedRows is not null && !kept.AllKept)
            {
                // A few runs of most of the rows (#1208): the batch is brought to the table's shape whole, then cut
                // into one slice per run, sharing its buffers, with no copy.
                int runs = RowRuns.Count(kept.Indices);
                if (slices && RowRuns.Slices(batch.Length, survivors, runs) && !ShapingChecksValues(snapshot, batch.Schema))
                {
                    ShapeAndCut(
                        result, raw, kept.Indices, firstRow, addFile, snapshot, columns, partitionColumns,
                        hasPartitions, logicalToPhysical, wantPositions, wantTracking, byteArrays, rawMatIds, rawMatVers,
                        cut, sharesWithNext);
                    return null;
                }

                // Release what the gather supersedes (#791): every column of the batch gathered from, except one
                // the output still shares a buffer with (a view's data, a dictionary). The renames above reuse
                // their input's arrays, so these are the source's own. The stripped row-tracking columns are not
                // among them; they are read below, and released after. Long enough runs are copied a run at a time
                // (#1208).
                var gatheredFrom = result;
                result = RowRuns.Gather(gatheredFrom, kept.Indices, runs);
                BatchSelector.ReleaseAfterGather(gatheredFrom, result);
            }

            // Surface each surviving row's RESOLVED id + commit version (row-aligned with the emitted batch):
            // the materialized value where present, else add.baseRowId + absolute position /
            // defaultRowCommitVersion (null when the file carries neither — a pre-row-tracking source). The
            // rewrite path preserves ids.
            if (wantTracking)
            {
                var idb = new Int64ArrayWriter(survivors);
                var vrb = new Int64ArrayWriter(survivors);
                for (int n = 0; n < survivors; n++)
                {
                    int i = deletedRows is null ? n : kept[n];
                    long? mid = rawMatIds is not null && !rawMatIds.IsNull(i) ? rawMatIds.GetValue(i) : null;
                    long? id = mid ?? (addFile.BaseRowId is { } ab ? ab + firstRow + i : (long?)null);
                    if (id is { } iv) idb.Append(iv); else idb.AppendNull();

                    long? mv = rawMatVers is not null && !rawMatVers.IsNull(i) ? rawMatVers.GetValue(i) : null;
                    long? ver = mv ?? addFile.DefaultRowCommitVersion;
                    if (ver is { } vv) vrb.Append(vv); else vrb.AppendNull();
                }
                rowIds = idb.Build();
                versions = vrb.Build();
            }
            if (wantPositions)
            {
                var pb = new Int64ArrayWriter(survivors);
                for (int n = 0; n < survivors; n++)
                    pb.Append(firstRow + (deletedRows is null ? n : kept[n])); // absolute in-file position (DV-inclusive), for the remap
                positions = pb.Build();
            }
        }

        // The stripped row-tracking columns have fed the ids above, and the caller never sees them (#791).
        rawMatIds?.Dispose();
        rawMatVers?.Dispose();

        // The materialized row-tracking columns were already stripped up front (above).
        var cleanResult = ReconcileToTableShape(
            result, snapshot, addFile.PartitionValues, columns, partitionColumns, hasPartitions, logicalToPhysical,
            addFile.Path, byteArrays);
        raw.ReleaseAllBut(cleanResult);

        // A view of a decode the next batch shares (#1210) says so, copied or not: the next is charged what it adds.
        return new FileBatch(cleanResult, positions, rowIds, versions, sharesWithNext);
    }

    /// <summary>
    /// Adds to <paramref name="cut"/> one slice per run of the rows <paramref name="kept"/> lists of
    /// <paramref name="result"/> (the raw batch, renamed and stripped), each with its rows' positions, ids and versions
    /// (#1208). The batch is brought to the table's shape whole first, so that reshaping runs once per batch rather
    /// than once per slice; the deleted rows it reshapes with the rest cannot fail it, since no step of it checks a
    /// value. The metadata arrays are built over every raw row and cut by the same runs, so they stay row-aligned.
    /// Each slice but the last says it shares its memory with the next. On a failure, nothing is left in
    /// <paramref name="cut"/> and everything is released.
    /// </summary>
    private static void ShapeAndCut(
        RecordBatch result,
        RawBatchBuffers raw,
        ReadOnlySpan<int> kept,
        long firstRow,
        AddFile addFile,
        Snapshot.Snapshot snapshot,
        IReadOnlyList<string>? columns,
        IReadOnlyList<string> partitionColumns,
        bool hasPartitions,
        Dictionary<string, string> logicalToPhysical,
        bool wantPositions,
        bool wantTracking,
        ByteArrayOutputKind? byteArrays,
        Int64Array? rawMatIds,
        Int64Array? rawMatVers,
        List<FileBatch> cut,
        bool sharesWithNext)
    {
        int rows = result.Length;
        Int64Array? positions = null, rowIds = null, versions = null;
        RecordBatch? shaped = null;
        try
        {
            if (wantTracking)
                (rowIds, versions) = ResolvedRowTracking(addFile, firstRow, rows, rawMatIds, rawMatVers);
            if (wantPositions)
                positions = SequentialInt64(firstRow, rows);

            shaped = ReconcileToTableShape(
                result, snapshot, addFile.PartitionValues, columns, partitionColumns, hasPartitions, logicalToPhysical,
                addFile.Path, byteArrays);
            raw.ReleaseAllBut(shaped);
            CutIntoRuns(new FileBatch(shaped, positions, rowIds, versions, sharesWithNext), kept, cut);
        }
        catch
        {
            if (shaped is null)
                raw.ReleaseAllBut(null);
            throw;
        }
        finally
        {
            // The slices hold references of their own.
            shaped?.Dispose();
            positions?.Dispose();
            rowIds?.Dispose();
            versions?.Dispose();
            rawMatIds?.Dispose();
            rawMatVers?.Dispose();
        }
    }

    /// <summary>
    /// The resolved row id and commit version of rows [0, <paramref name="rows"/>) of a raw batch whose first row is at
    /// file position <paramref name="firstRow"/>: the materialized value where the file has one, else
    /// <c>baseRowId</c> + position and the file's <c>defaultRowCommitVersion</c>, NULL when it has neither.
    /// </summary>
    private static (Int64Array Ids, Int64Array Versions) ResolvedRowTracking(
        AddFile addFile, long firstRow, int rows, Int64Array? rawMatIds, Int64Array? rawMatVers)
    {
        var idb = new Int64ArrayWriter(rows);
        var vrb = new Int64ArrayWriter(rows);
        for (int i = 0; i < rows; i++)
        {
            long? mid = rawMatIds is not null && !rawMatIds.IsNull(i) ? rawMatIds.GetValue(i) : null;
            long? id = mid ?? (addFile.BaseRowId is { } ab ? ab + firstRow + i : (long?)null);
            if (id is { } iv) idb.Append(iv); else idb.AppendNull();

            long? mv = rawMatVers is not null && !rawMatVers.IsNull(i) ? rawMatVers.GetValue(i) : null;
            long? ver = mv ?? addFile.DefaultRowCommitVersion;
            if (ver is { } vv) vrb.Append(vv); else vrb.AppendNull();
        }

        return (idb.Build(), vrb.Build());
    }

    /// <summary>
    /// Pairs each batch of a source that yields EVERY row of a file, in file order, with the file position
    /// of its first row. The <see cref="IDataFileReader"/> contract makes that a running count.
    /// </summary>
    /// <summary>
    /// Brings a logical-named batch read from a data or change file to the shape a scan returns:
    /// <paramref name="snapshot"/>'s schema (or the <paramref name="columns"/> projection of it), whatever
    /// schema the file was written under. <paramref name="partitionValues"/> are the file's action's. Every
    /// path that hands a file's rows onward uses it, so a DELETE predicate and the change feed see what a scan
    /// sees. <paramref name="filePath"/> names the file in the error a NULL in a non-nullable partition column
    /// raises.
    /// </summary>
    internal static RecordBatch ReconcileToTableShape(
        RecordBatch result, Snapshot.Snapshot snapshot, IReadOnlyDictionary<string, string>? partitionValues,
        IReadOnlyList<string>? columns, IReadOnlyList<string> partitionColumns, bool hasPartitions,
        IReadOnlyDictionary<string, string> logicalToPhysical, string? filePath = null,
        ByteArrayOutputKind? byteArrays = null, RecordBatch? borrowed = null)
    {
        // Apply type widening — convert narrow types from old files to current schema types
        if (ReadsWiden(snapshot))
        {
            var targetSchema = columns is not null
                ? BuildProjectedSchema(snapshot.ArrowSchema, columns,
                    hasPartitions ? partitionColumns : null)
                : BuildNonPartitionSchema(snapshot.ArrowSchema, partitionColumns);

            result = TypeWidening.ValueWidener.WidenBatch(result, targetSchema);
        }

        if (hasPartitions)
        {
            // Re-add partition columns as constant arrays
            var fullSchema = columns is not null
                ? BuildProjectedSchema(snapshot.ArrowSchema, columns)
                : snapshot.ArrowSchema;

            // The insert below fills the non-partition slots BY POSITION, so the data columns must first be
            // exactly the schema's, in its order. A file written before a DROP COLUMN still carries the dropped
            // column; left in place it would take the next column's slot, and that column would come out NULL.
            var dataSchema = columns is not null
                ? BuildProjectedSchema(snapshot.ArrowSchema, columns, partitionColumns)
                : BuildNonPartitionSchema(snapshot.ArrowSchema, partitionColumns);
            result = SchemaEvolution.BackfillMissingColumns(result, dataSchema.FieldsList);

            // partitionValues are keyed by the PHYSICAL column name under mapping (the spec convention),
            // while files written before that convention are logical-keyed — the map resolves both.
            result = Partitioning.PartitionUtils.AddPartitionColumns(
                result, fullSchema, partitionValues ?? EmptyPartitionValues, partitionColumns,
                logicalToPhysical, filePath);
        }

        // Schema evolution: ADD/DROP COLUMN are metadata-only commits, so a file written before an ADD
        // lacks the column and one written before a DROP still carries it — reconcile every emitted batch
        // to the current schema's expected output columns (absent ones backfilled as typed all-NULL).
        var expectedSchema = columns is not null
            ? BuildProjectedSchema(snapshot.ArrowSchema, columns)
            : snapshot.ArrowSchema;
        result = SchemaEvolution.BackfillMissingColumns(result, expectedSchema.FieldsList);

        // Present variant columns per the Delta SCHEMA, not the parquet annotation: an unannotated
        // file (Spark 4.0.x, a spec-minimal writer, or our own output under
        // EmitVariantLogicalType=false) yields a bare struct-of-binary that the parquet reader did
        // not wrap. Without this the column would silently read as a struct rather than a variant.
        result = VariantColumnCoercion.Coerce(result, expectedSchema);

        // A read's string and binary columns all in the representation ByteArrayOutput asks for (#793): the Parquet
        // reader decodes a data column in it, but a partition column, a backfilled one and a codec-seam host's are
        // built elsewhere. After the variant coercion, whose storage this leaves alone (an extension type). The
        // metadata columns a scan appends later keep their documented types. A row mask's batch is a view of arrays the
        // reader still reads (`borrowed`), which the conversion must not release.
        return byteArrays is { } kind ? ByteArrayRepresentation.Apply(result, kind, borrowed) : result;
    }

    /// <summary>
    /// Renames a data file's batch, as read, to the table's logical names. Every path that reads a data file
    /// resolves its columns through this one rule, so a DELETE predicate sees what a scan sees.
    /// <list type="bullet">
    /// <item>Id mode resolves by the <c>PARQUET:field_id</c> the reader puts on every field, at every depth,
    /// and drops fields whose id the table no longer has. A file's physical names need not be the schema's.</item>
    /// <item>With nested fields, the recursive transform renames every level from the batch AS READ. Renaming the
    /// top level first would hand it logical names it matches physical-first, and after a rename one column's
    /// logical name can be another's physical name.</item>
    /// <item>Otherwise the flat physical-to-logical rename.</item>
    /// </list>
    /// Either way a dropped column's field is removed first (<see cref="ColumnMappingRecursive.DropStaleFields"/>),
    /// so its values cannot come back under a column re-added with its name.
    /// </summary>
    private static RecordBatch ToLogicalBatch(
        RecordBatch batch, Schema.StructType schema, ColumnMappingMode mappingMode,
        Dictionary<string, string> physicalToLogical)
    {
        // Name mode only: in id mode ToLogical drops by id itself.
        if (mappingMode == ColumnMappingMode.Name)
            batch = ColumnMappingRecursive.DropStaleFields(batch, schema, mappingMode);
        return mappingMode == ColumnMappingMode.Id || ColumnMappingRecursive.HasNestedFields(schema)
            ? ColumnMappingRecursive.ToLogical(batch, schema, mappingMode)
            : ColumnMapping.RenameColumns(batch, physicalToLogical);
    }

    /// <summary>
    /// Reserves scan memory before pulling each raw batch from <paramref name="source"/>, i.e. before it is
    /// decoded. A read outside a parallel scan passes <see cref="ScanReservation.None"/>, which reserves nothing.
    /// With <paramref name="sharedViews"/>, a batch the one before says shares its buffers
    /// (<see cref="PositionedRecordBatch.SharesBuffersWithNext"/>) is reserved as what it adds, as the built-in reader's
    /// later views of a decode are (<see cref="ScanReservation.ReserveNextAsync(bool, long, long, CancellationToken)"/>,
    /// #1213). The source says nothing of a decode's rows ahead, so the bound on a view's rows, and on the decode's, is
    /// the most rows a batch of it has held. With <paramref name="sizedByScan"/>, the source has no estimate of its first
    /// decode (the codec seam has no footer): each reservation is at least the largest decode any unit of the scan has
    /// measured, and until one has been, only the front unit reads (<see cref="ScanReservation.SizedByScan"/>, #1217).
    /// </summary>
    internal static async IAsyncEnumerable<PositionedRecordBatch> Reserving(
        IAsyncEnumerable<PositionedRecordBatch> source,
        ScanReservation reservation,
        [EnumeratorCancellation] CancellationToken cancellationToken,
        bool sharedViews = false,
        bool sizedByScan = false)
    {
        if (reservation == ScanReservation.None)
        {
            await foreach (var item in source.WithCancellation(cancellationToken).ConfigureAwait(false))
                yield return item;
            yield break;
        }

        // A source with no footer to estimate its first decode by reserves the largest the scan has measured, and
        // before one has been, waits for the front unit's (#1217).
        if (sizedByScan)
            reservation.SizedByScan = true;

        var e = source.GetAsyncEnumerator(cancellationToken);
        bool shared = false;
        long rows = 0;
        try
        {
            while (true)
            {
                if (sharedViews)
                    await reservation.ReserveNextAsync(shared, rows, rows, cancellationToken).ConfigureAwait(false);
                else
                    await reservation.ReserveNextAsync(cancellationToken).ConfigureAwait(false);
                if (!await e.MoveNextAsync().ConfigureAwait(false))
                    break;
                // The raw batch, before a deletion vector or a selection shrinks it, is what the NEXT decode
                // will produce, so it is what the next reservation should cover.
                long raw = RollingDataFileWriter.EstimatedBytes(e.Current.Batch);
                if (sizedByScan)
                    reservation.MeasureDecode(raw, laterView: sharedViews && shared);
                else
                    reservation.Observe(raw);
                shared = e.Current.SharesBuffersWithNext;
                rows = Math.Max(rows, e.Current.Batch.Length);
                yield return e.Current;
            }
        }
        finally
        {
            await e.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// A Parquet data file read whole, in file order, with each batch's file position: a change feed's or a
    /// compaction's read of one file. As one unit of a parallel read it reserves before each decode and fetches row
    /// groups ahead
    /// (<see cref="ParquetFileReader.ReadFileReservingAsync(ColumnSelection, RowSkipPredicate?, EngineeredWood.Scans.ScanReservation, int, CancellationToken)"/>,
    /// #846); a read outside one (<see cref="ScanReservation.None"/>) reads one row group at a time, as before.
    /// </summary>
    internal static IAsyncEnumerable<PositionedRecordBatch> ReadFileReserving(
        ParquetFileReader reader, RowSkipPredicate? skipRows, ScanReservation reservation,
        CancellationToken cancellationToken) =>
        Positioned(
            reservation == ScanReservation.None
                ? reader.ReadWithPositionsAsync(null, null, skipRows, cancellationToken)
                : reader.ReadFileReservingAsync(
                    null, skipRows, reservation, ParquetFileReader.WholeFileReadAhead, cancellationToken),
            cancellationToken);

    /// <summary>
    /// The reservation for a file's first batch, before one has been measured: the largest first batch of any row group
    /// the read of <paramref name="fileColumns"/> (every column when null) decodes, sized by type from the footer
    /// (<see cref="ParquetFileReader.LargestFirstBatchBytesAsync(ColumnSelection, Func{long, long, bool}?, CancellationToken, long, long)"/>).
    /// The footer's uncompressed size alone, reserved before, measures ENCODED pages and was 10-20x short for
    /// dictionary or run-length-encoded columns, so a change feed or a compaction read at a wide window ran several
    /// times over its budget (#846). A string column's bytes still come from the footer, short for a dictionary; the
    /// reservation is trued up to the measured size once a batch is decoded.
    /// </summary>
    internal static ValueTask<long> LargestFirstBatchBytesAsync(
        ParquetFileReader reader, IReadOnlyList<string>? fileColumns, RoaringPositionBitmap? deletedRows,
        CancellationToken cancellationToken, long addedBytesPerRow = 0, long addedBytesPerDecodedRow = 0)
    {
        // A group the deletion vector deletes in full is skipped unread (ReadPositionedAsync), so it is never
        // decoded and needs no reservation.
        Func<long, long, bool>? skipped = deletedRows is { IsEmpty: false }
            ? (start, rows) => deletedRows.ContainsRange(start, rows)
            : null;
        return reader.LargestFirstBatchBytesAsync(
            fileColumns, skipped, cancellationToken, addedBytesPerRow, addedBytesPerDecodedRow);
    }

    /// <summary>
    /// A file's raw batches through the codec seam, which come whole and in file order, positioned by counting them.
    /// An <see cref="IDataFileViewReader"/> says which share their buffers with the next (#1213); the batches of a plain
    /// <see cref="IDataFileReader"/> share nothing as far as a budget knows. Each batch is asked of the host when the
    /// batch before it has been taken, nothing ahead: a reservation wrapped round this one (<see cref="Reserving"/>)
    /// comes before each (#1218 review).
    /// </summary>
    private static async IAsyncEnumerable<PositionedRecordBatch> SeamBatches(
        IDataFileReader seam, string relativePath, IReadOnlyList<string>? physicalColumns,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        long next = 0;
        if (seam is IDataFileViewReader views)
        {
            await foreach (var b in views.ReadBatchesAsync(relativePath, physicalColumns, cancellationToken)
                               .WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                yield return new PositionedRecordBatch(b.Batch, next) { SharesBuffersWithNext = b.SharesBuffersWithNext };
                next += b.Batch.Length;
            }

            yield break;
        }

        await foreach (var batch in seam.ReadAsync(relativePath, physicalColumns, cancellationToken)
                           .WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            yield return new PositionedRecordBatch(batch, next);
            next += batch.Length;
        }
    }

    /// <summary>
    /// The batch-relative indices, ascending, of the rows of a batch starting at file position
    /// <paramref name="firstRow"/> that <paramref name="mask"/> holds TRUE for (NULL selects nothing) and
    /// <paramref name="deleted"/> does not already delete.
    /// </summary>
    internal static List<int> MatchingLiveRows(
        RoaringPositionBitmap deleted, long firstRow, int rows, BooleanArray mask)
    {
        int words = SelectionMask.WordCount(rows);
        var rented = System.Buffers.ArrayPool<ulong>.Shared.Rent(Math.Max(words, 1));
        try
        {
            var selection = rented.AsSpan(0, words);
            SelectionMask.SelectAll(selection, rows);
            deleted.ClearDeleted(firstRow, rows, selection);
            SelectionMask.And(selection, rows, mask);
            var indices = new int[SelectionMask.Count(selection)];
            SelectionMask.ToIndices(selection, indices);
            return new List<int>(indices);
        }
        finally
        {
            System.Buffers.ArrayPool<ulong>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Reads the rows <paramref name="filter"/> might match (every row when null), pairing each batch with the file
    /// position of its first row. Rows pruned before a batch, whole row groups or, under
    /// <see cref="ParquetReadOptions.FilterUsePageIndex"/>, pages within one, still count towards its position, which
    /// the deletion vector and row ids are keyed by; that is why this is not a filtered
    /// <see cref="ParquetFileReader.ReadAllAsync(IReadOnlyList{string}?, CancellationToken)"/>.
    /// <para>Row groups <paramref name="deletedRows"/> deletes in full are skipped unread: every row in them would
    /// be dropped after decoding anyway. With no vector, or an empty one, nothing is asked per row group.</para>
    /// </summary>
    private static async IAsyncEnumerable<PositionedRecordBatch> ReadPositionedAsync(
        ParquetFileReader reader,
        Expressions.Predicate? filter,
        IReadOnlyList<string>? columns,
        RoaringPositionBitmap? deletedRows,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        RowSkipPredicate? skip = deletedRows is { IsEmpty: false } ? deletedRows.ContainsRange : null;
        await foreach (var positioned in reader.ReadWithPositionsAsync(filter, columns, skip, cancellationToken)
            .ConfigureAwait(false))
        {
            yield return positioned;
        }
    }

    private static Apache.Arrow.Schema BuildProjectedSchema(
        Apache.Arrow.Schema fullSchema, IReadOnlyList<string> columns)
    {
        var colSet = new HashSet<string>(columns, StringComparer.Ordinal);
        var builder = new Apache.Arrow.Schema.Builder();
        foreach (var field in fullSchema.FieldsList)
        {
            if (colSet.Contains(field.Name))
                builder.Field(field);
        }
        return builder.Build();
    }

    private static Apache.Arrow.Schema BuildProjectedSchema(
        Apache.Arrow.Schema fullSchema, IReadOnlyList<string> columns,
        IReadOnlyList<string>? excludeColumns)
    {
        var colSet = new HashSet<string>(columns, StringComparer.Ordinal);
        var excludeSet = excludeColumns is not null
            ? new HashSet<string>(excludeColumns, StringComparer.Ordinal)
            : new HashSet<string>();
        var builder = new Apache.Arrow.Schema.Builder();
        foreach (var field in fullSchema.FieldsList)
        {
            if (colSet.Contains(field.Name) && !excludeSet.Contains(field.Name))
                builder.Field(field);
        }
        return builder.Build();
    }

    private static Apache.Arrow.Schema BuildNonPartitionSchema(
        Apache.Arrow.Schema fullSchema, IReadOnlyList<string> partitionColumns)
    {
        if (partitionColumns.Count == 0)
            return fullSchema;

        var partSet = new HashSet<string>(partitionColumns, StringComparer.Ordinal);
        var builder = new Apache.Arrow.Schema.Builder();
        foreach (var field in fullSchema.FieldsList)
        {
            if (!partSet.Contains(field.Name))
                builder.Field(field);
        }
        return builder.Build();
    }

    // At EVERY depth: Spark records a nested widening on the struct child itself, or on the nearest struct field
    // with a fieldPath for a list element or map key/value. A table can turn delta.enableTypeWidening off after
    // widening; its old files must still be read widened.
    /// <summary>Whether a read of <paramref name="snapshot"/> widens old files' values to the schema's types.</summary>
    /// <summary>
    /// Whether bringing a batch of <paramref name="raw"/>'s physical schema to the table's shape can reject a value: a
    /// date widened to a timestamp is multiplied checked, and would fail on a date a deletion vector removed; a map
    /// with void keys refuses entries (#1195), which only a removed row may hold. Such a batch is not shaped whole and then sliced (#1208): its deleted rows are dropped first, as before.
    /// </summary>
    internal static bool ShapingChecksValues(Snapshot.Snapshot snapshot, Apache.Arrow.Schema raw) =>
        (ReadsWiden(snapshot) && raw.FieldsList.Any(f => HoldsDate32(f.DataType)))
        || VoidType.IsMapKeyIn(snapshot.Schema);

    private static bool HoldsDate32(Apache.Arrow.Types.IArrowType type) => type switch
    {
        Apache.Arrow.Types.Date32Type => true,
        Apache.Arrow.Types.NestedType nested => nested.Fields.Any(f => HoldsDate32(f.DataType)),
        Apache.Arrow.Types.DictionaryType dictionary => HoldsDate32(dictionary.ValueType),
        _ => false,
    };

    internal static bool ReadsWiden(Snapshot.Snapshot snapshot) =>
        Schema.TypeWidening.IsEnabled(snapshot.Metadata.Configuration) || HasTypeChanges(snapshot.Schema);

    private static bool HasTypeChanges(Schema.DeltaDataType type) => type switch
    {
        Schema.StructType st => st.Fields.Any(f =>
            (f.Metadata is not null && f.Metadata.ContainsKey(Schema.TypeWidening.TypeChangesKey))
            || HasTypeChanges(f.Type)),
        Schema.ArrayType at => HasTypeChanges(at.ElementType),
        Schema.MapType mt => HasTypeChanges(mt.KeyType) || HasTypeChanges(mt.ValueType),
        _ => false,
    };

    private static string? CollectStats(RecordBatch batch, Stats.StatsColumnSelection selection) =>
        Stats.StatsCollector.Collect(batch, selection);

    private void ThrowIfDisposed()
    {
#if NET8_0_OR_GREATER
        ObjectDisposedException.ThrowIf(_disposed, this);
#else
        if (_disposed) throw new ObjectDisposedException(GetType().FullName);
#endif
    }

    public void Dispose()
    {
        _disposed = true;
    }

    public ValueTask DisposeAsync()
    {
        _disposed = true;
        return default;
    }
}
