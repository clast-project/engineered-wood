// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics.CodeAnalysis;
using EngineeredWood.DeltaLake.Checkpoint;
using EngineeredWood.Parquet;

namespace EngineeredWood.DeltaLake.Table;

/// <summary>
/// Configuration options for Delta table operations.
/// </summary>
public sealed record DeltaTableOptions
{
    /// <summary>Default options.</summary>
    public static DeltaTableOptions Default { get; } = new();

    /// <summary>
    /// Parquet write options for data files (and, untranslated, for checkpoint files). Per-column options
    /// (<see cref="ParquetWriteOptions.BloomFilterColumns"/>, <see cref="ParquetWriteOptions.ColumnCodecs"/>,
    /// <see cref="ParquetWriteOptions.ColumnWriteStatistics"/> and the rest) name columns by their LOGICAL
    /// dotted path, as the table's schema spells it; under column mapping each write translates them to
    /// the physical leaves the file carries. A list element is <c>name.list.element</c> and a map's key
    /// and value are <c>name.key_value.key</c> / <c>name.key_value.value</c>, as in the Parquet layout. A name
    /// that matches no logical column is passed through unchanged: a physical <c>col-&lt;uuid&gt;</c> path
    /// still applies, and anything else matches nothing.
    /// </summary>
    public ParquetWriteOptions ParquetWriteOptions { get; init; } = ParquetWriteOptions.Default;

    /// <summary>
    /// Parquet read options for data files. <see cref="ParquetReadOptions.Filter"/> must be unset (opening
    /// the table refuses it): these options serve every read of a data file, compaction and DML rewrites
    /// included, which must see every row. Push a predicate down with <see cref="DeltaReadOptions.Filter"/>.
    /// <see cref="ParquetReadOptions.DecimalOutput"/> is ignored: through the built-in reader, a decimal column
    /// always reads as the <c>Decimal128</c> the table's schema declares, whatever width the file stores it in.
    /// A <see cref="DataFileReader"/>, when set, does not use these options for the reads it serves, and its
    /// batches keep the decimal types it produces.
    /// <para>With neither <see cref="ParquetReadOptions.BatchSize"/> nor <see cref="ParquetReadOptions.MaxBatchByteSize"/>
    /// set, data files are read in batches of 262,144 rows, rather than one batch per row group as a
    /// <see cref="ParquetFileReader"/> reads by default: a row group decoded whole can take gigabytes. Set
    /// <see cref="ParquetReadOptions.BatchSize"/> to choose another size, or to <see cref="int.MaxValue"/> for one
    /// batch per row group. Whatever the limits, a flat string or binary column chunk too large for one Arrow array
    /// is still split, as the reader always splits it.</para>
    /// </summary>
    public ParquetReadOptions ParquetReadOptions { get; init; } = ParquetReadOptions.Default;

    /// <summary>
    /// Target size for the data files a write creates, in bytes. Default: 128 MB.
    /// </summary>
    /// <remarks>
    /// <para>A write (<see cref="DeltaTable.WriteAsync(IReadOnlyList{Apache.Arrow.RecordBatch}, DeltaWriteMode, CancellationToken, IReadOnlyList{string}, bool?, CommitProperties?, bool)"/>,
    /// a transaction's <see cref="DeltaTransaction.WriteAsync"/>, <see cref="DeltaTable.WriteDataFilesAsync"/>)
    /// gathers each partition's rows from all of its batches, so the number of files follows the data's size and
    /// not how the caller batched it. With the built-in writer, consecutive batches are streamed into row groups of up
    /// to <see cref="ParquetWriteOptions.RowGroupMaxRows"/> rows (or about
    /// <see cref="ParquetWriteOptions.RowGroupMaxBytes"/> of encoded data), each batch encoded as it arrives, and a
    /// file is closed once its size reaches this target. It is checked after each row group, so a file can overshoot by up to one.</para>
    /// <para>A <see cref="DataFileWriter"/> reports a file's size only once it has written it, so with a host
    /// writer a file is cut when its batches' Arrow size reaches this target instead. Arrow data is larger than the Parquet
    /// it becomes, so those files come out smaller than the target.</para>
    /// <para>The rewrites that DML and compaction do are not governed by this. Compaction has its own
    /// <see cref="CompactionOptions.TargetFileSize"/>.</para>
    /// </remarks>
    public long TargetFileSize { get; init; } = 128L * 1024 * 1024;

    /// <summary>
    /// How many reads a table scan runs at once. With the built-in reader a read is one row group of one data
    /// file (#612), so a few large files, or one large file among small ones, still keep every read busy;
    /// through a <see cref="DataFileReader"/>, which hides a file's row groups, it is one whole file. Default:
    /// null, which means, with the built-in reader, what the table's file system suggests through
    /// <see cref="EngineeredWood.IO.IReadConcurrencyHint"/> (the S3, Azure Blob and GCS file systems suggest
    /// their <c>maxConcurrency</c>, 16 by default, since against an object store the time goes to waiting on
    /// requests), or <c>min(4, Environment.ProcessorCount)</c> for one that suggests nothing (a local file
    /// system, where decoding is the bottleneck); and 1 with a <see cref="DataFileReader"/>. 1 reads everything
    /// one after another, as before #607.
    /// </summary>
    /// <remarks>
    /// <para>Batches still come out in the order a serial read gives — the snapshot's path-sorted file order,
    /// then file order within a file — whatever order the reads finish in. Each file is opened once (its
    /// footer, deletion vector and column resolution), up to this many files ahead of the one being planned,
    /// and its row groups share it. Which row groups are read is decided in file order, by the same pruning as
    /// a serial read. Applies to <see cref="DeltaTable.ReadAsync"/> and the methods built on it
    /// (<c>ReadAllAsync</c>, <c>ReadAtVersionAsync</c>, <c>ReadAtTimestampAsync</c>), and to <c>ReadRowsAsync</c>,
    /// which reads only the row groups holding a selected row (#633). <c>CompactAsync</c> reads this many of a
    /// group's source files at once (a whole file each, within <see cref="MaxBufferedReadBytes"/>), and writes their
    /// rows in the same order a serial read does. DML and copy-on-write rewrites still read their files one at a
    /// time.</para>
    /// <para>The same setting, ignoring <see cref="DataFileReader"/> (these requests never go through it), caps
    /// the file-system requests run at once outside a scan: the commit reads of <c>GetHistoryAsync</c>, which
    /// still yields its entries in version order; the deletes of <c>VacuumAsync</c>; and the files
    /// <c>ReadChangesAsync</c> reads (change files, and the data files changes are inferred from), which it reads
    /// this many at once within <see cref="MaxBufferedReadBytes"/> and returns in the order a serial read gives.
    /// 1 keeps them one at a time.</para>
    /// <para>A <see cref="DataFileReader"/> reads serially unless this is set explicitly, because its
    /// contract never promised that two files may be read at once. Setting it above 1 declares that it may:
    /// its <see cref="IDataFileReader.ReadAsync"/> is then called for several files concurrently, each
    /// enumerated from a thread-pool thread.</para>
    /// <para>The memory a scan holds is bounded by <see cref="MaxBufferedReadBytes"/>, not by this.</para>
    /// </remarks>
    public int? MaxConcurrentReads
    {
        get => _maxConcurrentReads;
        init
        {
            if (value is < 1)
                throw new ArgumentOutOfRangeException(nameof(value), value, "Must be at least 1, or null for the default.");
            _maxConcurrentReads = value;
        }
    }
    private readonly int? _maxConcurrentReads;

    /// <summary>
    /// The decoded data, in bytes of Arrow buffers, a scan running several reads at once
    /// (<see cref="MaxConcurrentReads"/>) may hold that the caller has not yet received. Default: 256 MiB.
    /// <c>CompactAsync</c> and <c>ReadChangesAsync</c> hold their concurrent reads to it the same way.
    /// </summary>
    /// <remarks>
    /// <para>A file reserves budget BEFORE it decodes each batch, and the reservation is released when the
    /// caller takes the batch. A file waits while the budget is full, so a slow consumer holds the reads back.
    /// Two exceptions keep the scan from stalling: a batch is always admitted when nothing else is held, even
    /// if it alone is larger than the budget; and the file the caller is waiting on may decode one batch over
    /// the budget.</para>
    /// <para>A reservation is an estimate: the largest batch the file has produced so far, and for its first
    /// batch, with the built-in reader, its largest row group's uncompressed size from the Parquet footer. A
    /// batch that comes out larger is charged in full without waiting. Since the estimate only grows, that
    /// happens on a file's first batch (the footer UNDERestimates dictionary-encoded strings) or on one larger
    /// than any before it. So the peak is this budget, plus one batch, plus how far each file in flight
    /// overran its first reservation. Through a <see cref="DataFileReader"/> there is no footer, and a file's
    /// first batch is not reserved for at all.</para>
    /// <para>A row filter that the built-in reader applies in two passes, the predicate's columns and then the rest
    /// for the rows it keeps, reserves each row group's second pass only once its first has said how many rows
    /// survive, and a file may wait for budget between the two passes. A second pass that decodes only the kept rows
    /// reserves for those; one that reads only the blocks holding a kept row, or every row, still reserves a whole
    /// batch's share (<c>ParquetReadOptions.MaxBufferedReadBytes</c> has the details).</para>
    /// <para>Not counted: each file's open reader and footer, a deletion vector's row set (#610), and the
    /// transient copies a batch goes through on its way out. A serial read (<see cref="MaxConcurrentReads"/>
    /// of 1) does not use the budget at all.</para>
    /// </remarks>
    public long MaxBufferedReadBytes
    {
        get => _maxBufferedReadBytes;
        init
        {
            if (value < 1)
                throw new ArgumentOutOfRangeException(nameof(value), value, "Must be at least 1.");
            _maxBufferedReadBytes = value;
        }
    }
    private readonly long _maxBufferedReadBytes = 256L * 1024 * 1024;

    /// <summary>
    /// A budget that every scan of this table running several reads at once (<see cref="MaxConcurrentReads"/>)
    /// draws from on top of its own <see cref="MaxBufferedReadBytes"/>. Default: null, a budget of each scan's
    /// own.
    /// </summary>
    /// <remarks>
    /// <para>Each scan charges a child of this budget capped at <see cref="MaxBufferedReadBytes"/>, so
    /// <see cref="MaxBufferedReadBytes"/> caps one scan and this budget caps all of them together. Give the same
    /// budget to several tables (or to Parquet readers, through <c>ParquetReadOptions.MemoryBudget</c>) to
    /// bound their total. A scan waits while either is full, except that the batch its caller is waiting on is
    /// always admitted, so one scan can never be stalled by the others. See
    /// <see cref="EngineeredWood.Memory.MemoryBudget"/> for what is counted; a writer's memory is not, yet.</para>
    /// </remarks>
    public EngineeredWood.Memory.MemoryBudget? MemoryBudget { get; init; }

    /// <summary>
    /// Number of commits between automatic checkpoints, used when the table declares no interval of its
    /// own. Set to 0 to disable automatic checkpointing. Default: 10.
    /// </summary>
    /// <remarks>
    /// <para>A table's <c>delta.checkpointInterval</c> property takes precedence over this: the property
    /// is the table's own statement about how often it wants checkpointing, and another engine may be
    /// tuning it deliberately. This value applies when the table declares none, or declares one that
    /// cannot be read as a positive integer.</para>
    ///
    /// <para><b>Zero is the exception, and it wins outright.</b> Disabling checkpointing is a decision the
    /// caller takes — a host may be driving checkpoints on a cadence of its own, through
    /// <see cref="DeltaTable.CheckpointAsync"/> or otherwise — so no table property switches it back on.</para>
    ///
    /// <para>Resolved once when the table is opened or created. A property changed by a later commit takes
    /// effect on the next open, the same granularity as every other configuration read here.</para>
    /// </remarks>
    public int CheckpointInterval { get; init; } = 10;

    /// <summary>
    /// Which checkpoint spec automatic checkpointing writes. Default:
    /// <see cref="CheckpointFormat.Automatic"/> — a UUID-named V2 checkpoint on a table whose
    /// <c>delta.checkpointPolicy</c> is <c>v2</c> and which has enabled the <c>v2Checkpoint</c> feature,
    /// and a classic V1 checkpoint otherwise.
    /// </summary>
    /// <remarks>
    /// The default is what delta-spark would do with the same table, which is the point: a table created
    /// by another engine keeps the checkpoint form its own configuration asks for when EW maintains it.
    /// <see cref="CheckpointFormat.Classic"/> and <see cref="CheckpointFormat.V2"/> pin one form
    /// regardless; <see cref="CheckpointFormat.V2WhenSupported"/> takes delta-kernel-rs's rule instead of
    /// delta-spark's. See <see cref="CheckpointFormat"/> for when each is worth choosing. For the V2
    /// writer's own settings (sidecar policy, body format), supply a configured writer through
    /// <see cref="Checkpoint.CheckpointWriter.V2Writer"/>.
    /// </remarks>
    public CheckpointFormat CheckpointFormat { get; init; } = CheckpointFormat.Automatic;

    /// <summary>
    /// Whether every commit is followed by a <c>_delta_log/&lt;version&gt;.crc</c> version checksum
    /// summarising the table state at the version it landed on. Default: true.
    /// </summary>
    /// <remarks>
    /// <para>True is what every other implementation does — PROTOCOL.md says writers SHOULD produce one
    /// for each commit, delta-spark writes one by default, and delta-kernel-rs's documented post-commit
    /// pattern is to call <c>write_checksum()</c> on the post-commit snapshot after every commit. The
    /// file lets a reader learn a version's file count and byte size without replaying the log, and lets
    /// an engine maintaining table state incrementally notice its view has drifted from the log's. On a
    /// table this library and another engine write in turn, checksums for only the other engine's
    /// versions is what makes a divergence introduced across ours invisible.</para>
    ///
    /// <para>The cost is one extra create-if-absent request per commit and one small JSON object per
    /// version in the log directory, which log cleanup reclaims alongside the commits it describes. Set
    /// false where that request is what is being optimised, or where something else already produces
    /// checksums for this table.</para>
    ///
    /// <para><b>A missing checksum is always safe; a wrong one is not.</b> Every version this library has
    /// ever written lacks one, and the spec requires readers to cope with that. So a checksum is written
    /// only from a snapshot that IS the reconciled state at the version being named, and skipped
    /// otherwise; a failure to write one never fails the commit it follows. See
    /// <see cref="Log.VersionChecksumWriter"/>.</para>
    /// </remarks>
    public bool WriteVersionChecksums { get; init; } = true;

    /// <summary>
    /// <para>Reaches the files a table names by absolute location outside its own root: <c>add</c>, <c>remove</c> and
    /// <c>cdc</c> paths that are absolute URIs (a shallow clone's files, PROTOCOL.md: "a relative path ... or an
    /// absolute path"), and absolute-path (<c>p</c>) deletion vectors. Register a file system for each location prefix
    /// such files may lie under. Default: none, so a table naming such a file refuses to read it (with
    /// <see cref="EngineeredWood.IO.UnregisteredStorageLocationException"/>) rather than reach storage it was not
    /// given.</para>
    /// <para>An absolute location under the table's own root needs no registration when the table's file system says
    /// where it is rooted (<see cref="EngineeredWood.IO.ILocatedFileSystem"/>, which every built-in backend
    /// implements): it is read through the table's file system. Writes always go under the table's root; VACUUM never
    /// deletes a file outside it.</para>
    /// </summary>
    public EngineeredWood.IO.StorageResolver? StorageResolver { get; init; }

    /// <summary>
    /// Whether a change-feed read may take its schema from the <c>_delta_log/&lt;version&gt;.crc</c>
    /// version checksum at its end version instead of reconstructing that version. Default: false.
    /// </summary>
    /// <remarks>
    /// <para>Under column mapping, <see cref="DeltaTable.ReadChangesAsync"/> reconciles every batch to the
    /// schema AT the range's end version, not the latest one. When that version is older than the table,
    /// finding its schema means building a whole snapshot there — a checkpoint read and a commit replay,
    /// active file set included — for one <c>metaData</c> action. A checksum records that action, so with
    /// this set the read costs one small JSON request instead. A checksum that is missing, unreadable, or
    /// whose schema cannot be parsed falls back to the reconstruction, so turning this on never makes a
    /// read fail that would otherwise succeed. Nothing else is read from the checksum.</para>
    ///
    /// <para><b>Off by default because nothing verifies a checksum.</b> It is a second copy of the state
    /// written by whichever engine made that commit, and trusting it inherits whatever that engine got
    /// wrong. Here the consequence is concrete: the end version's schema names the feed's columns and
    /// decides which physical columns are stale, so a checksum whose metadata disagrees with the log can
    /// rename or silently drop columns in the feed. Turn it on where the log is written only by engines
    /// whose checksums you trust — <see cref="Log.VersionChecksumValidator"/> will compare one against a
    /// reconstruction if you want to establish that first.</para>
    ///
    /// <para>No effect on a table without column mapping, or on a range ending at the latest version: both
    /// already take the schema from the snapshot in hand.</para>
    /// </remarks>
    public bool ChangeFeedSchemaFromVersionChecksum { get; init; }

    /// <summary>
    /// Called with each maintenance failure this table swallows: a version checksum, an interval checkpoint,
    /// or a log-cleanup step. Default: null, and the failures are dropped.
    /// </summary>
    /// <remarks>
    /// <para><b>None of these fails a write.</b> Each runs after its commit is durable, is not needed for the
    /// table to be correct, and is done again by a later commit — so, as in delta-spark, a failure costs a
    /// report and not the caller's write. A listener is how you get the report.</para>
    ///
    /// <para><b>The case worth catching</b> is a checkpoint that fails on every interval. Log cleanup only
    /// deletes what a checkpoint covers, so that table stops reclaiming its log, and every open replays a
    /// longer tail, with nothing else to say so. See <see cref="Log.PostCommitMaintenanceFailure"/>.</para>
    ///
    /// <para>What still throws: an explicit <see cref="DeltaTable.CheckpointAsync"/> (its cleanup reports
    /// here), the post-commit snapshot refresh, and cancellation. To keep checkpointing off the commit path
    /// altogether, set <see cref="CheckpointInterval"/> to 0.</para>
    ///
    /// <para>Runs inline on the committing call, so keep it quick: log, count, or queue. Anything it throws
    /// synchronously is ignored.</para>
    ///
    /// <para><b>Synchronous only.</b> An <c>async</c> lambda here compiles to <c>async void</c>: whatever it
    /// throws after its first <c>await</c> reaches the synchronization context or the thread pool, not the
    /// committing call, and on the thread pool that ends the process. To do asynchronous work, queue it (a
    /// channel, or <c>Task.Run</c> with its own error handling) and return.</para>
    /// </remarks>
    public Action<Log.PostCommitMaintenanceFailure>? OnPostCommitMaintenanceFailure { get; init; }

    /// <summary>
    /// Default retention period for vacuum operations. Default: 7 days.
    /// </summary>
    public TimeSpan VacuumRetention { get; init; } = TimeSpan.FromDays(7);

    /// <summary>
    /// Whether vacuum leaves a top-level <c>metadata/</c> directory alone. Default: true, as in Delta.
    /// </summary>
    /// <remarks>
    /// <para>UniForm writes converted Iceberg metadata to <c>metadata/</c>, and the name is reserved for
    /// it. Nothing in the Delta log references those files, so no keep-set can protect them and a sweep
    /// would collect the lot — which is why Delta hides the directory by NAME rather than by the
    /// underscore convention every other protected directory relies on. This library can enable
    /// <c>icebergCompatV1</c>/<c>V2</c>/<c>V3</c> itself, so the case is reachable on a table we maintain.</para>
    ///
    /// <para>Set false to sweep it — appropriate only when nothing is generating Iceberg metadata for
    /// this table and the directory is known to be junk. Delta exposes the same switch
    /// (<c>shouldIcebergMetadataDirBeHidden</c>) and defaults it the same way.</para>
    /// </remarks>
    public bool HideIcebergMetadataDirectory { get; init; } = true;

    /// <summary>
    /// The UniForm converters this table runs after each commit, one per format (<c>"iceberg"</c>). Default: none.
    /// </summary>
    /// <remarks>
    /// <para>A UniForm table (<c>delta.universalFormat.enabledFormats</c>) promises readers of another format
    /// metadata that tracks the Delta table, and its writer keeps the promise by converting after each commit. A
    /// commit to a table enabling a format that no converter here covers is refused, unless
    /// <see cref="AllowWritesWithoutUniversalFormatConversion"/> is set.</para>
    ///
    /// <para>Each converter whose format the committed table enables runs after the commit is durable,
    /// synchronously, on every commit route. One that fails does not fail the write: the failure goes to
    /// <see cref="OnPostCommitMaintenanceFailure"/> as <see cref="Log.PostCommitMaintenanceStep.UniversalFormatConversion"/>,
    /// and the next commit's conversion catches up. Two converters for one format are refused when the table is
    /// opened or created.</para>
    /// </remarks>
    public IReadOnlyList<Log.IUniversalFormatConverter> UniversalFormatConverters { get; init; } = [];

    /// <summary>
    /// Whether to write to a UniForm table (<c>delta.universalFormat.enabledFormats</c>) that enables a format no
    /// registered <see cref="UniversalFormatConverters">converter</see> generates. Default: false, which refuses
    /// every commit to such a table, and its creation, with
    /// <see cref="DeltaTableErrorCodes.UniversalFormatNotMaintained"/>.
    /// </summary>
    /// <remarks>
    /// <para>A UniForm table promises readers of the other format metadata that tracks the Delta table; a Delta
    /// writer keeps the promise by converting after each commit. Without a converter, a commit leaves that metadata
    /// at an older version and those readers see stale data, with no error anywhere. So the default refuses, as
    /// this library does for a writer feature it cannot honour.</para>
    ///
    /// <para>Set true when the host runs the conversion itself after each commit, or when a lag until another
    /// engine's next commit is acceptable. Registered converters still run for the formats they cover. Reads,
    /// checkpoints and VACUUM are never refused.</para>
    /// </remarks>
    public bool AllowWritesWithoutUniversalFormatConversion { get; init; }

    /// <summary>Whether to collect per-column statistics on write. Default: true.</summary>
    /// <remarks>Off, every file on a row-tracking table still records at least its row count (<c>numRecords</c>),
    /// because row ids are sized from it; delta-spark refuses such a write outright
    /// (<c>DELTA_ROW_ID_ASSIGNMENT_WITHOUT_STATS</c>). An appended file records the count alone,
    /// <c>{"numRecords":N}</c>. Some writes collect column statistics whatever this says: an IcebergCompat table
    /// requires them, and an UPDATE, DELETE or MERGE that rewrites a file collects them for the new file.</remarks>
    public bool CollectStats { get; init; } = true;

    /// <summary>
    /// <para>How Hive-style partition DIRECTORY NAMES are spelled. Default:
    /// <see cref="PartitionPathSpelling.SparkCompatible"/> — byte-identical to what Spark would write for
    /// the storage this table lives on.</para>
    ///
    /// <para>Set <see cref="PartitionPathSpelling.Portable"/> when the directory tree itself has to be
    /// movable — copied onto a Win32 volume, or written by a mixed fleet over a share that constrains
    /// names — at the cost of directory names that no longer match Spark's for ordinary values like
    /// <c>a b</c> or <c>a+b</c>.</para>
    ///
    /// <para><b>This is cosmetic and per-writer, not a table-level invariant.</b> Delta defines no
    /// property for it, so nothing is persisted and nothing stops the next writer choosing differently.
    /// That is safe: MEASURED, no reader recovers a partition value from a directory name — values come
    /// from <c>add.partitionValues</c> and files are located through <c>add.path</c> — and Spark itself,
    /// pointed at a table written under the other spelling, reads it correctly and appends into a second
    /// directory beside the first. Changing this setting on an existing table is therefore allowed and
    /// merely untidy; it never orphans or rewrites existing data.</para>
    /// </summary>
    public PartitionPathSpelling PartitionPathSpelling { get; init; } = PartitionPathSpelling.SparkCompatible;

    /// <summary>
    /// Whether file pruning reads a checkpoint's typed <c>add.stats_parsed</c> columns in preference
    /// to its JSON <c>stats</c> string when the checkpoint carries both. Default: true.
    /// </summary>
    /// <remarks>
    /// <para>Only the tie is being broken here. A checkpoint that carries just one copy is read from
    /// that one either way — including the typed-only shape a table with
    /// <c>delta.checkpoint.writeStatsAsJson=false</c> produces, which has no JSON to fall back to.
    /// A column the typed struct does not cover (booleans, which carry no bounds there) also falls
    /// back to the JSON regardless of this setting.</para>
    ///
    /// <para>The typed path avoids parsing a file's whole statistics blob to answer a predicate that
    /// names one column, and does so on every query: measured at ~14x faster with ~100x less
    /// allocation over a 100,000-file checkpoint. Set to false to force the JSON path — the two are
    /// expected to agree, and any disagreement is a bug worth reporting.</para>
    /// </remarks>
    public bool PreferTypedCheckpointStats { get; init; } = true;

    /// <summary>
    /// Whether a file's statistics may stand in for reading it where they prove a predicate TRUE for every row.
    /// Default: false. A predicate DELETE then removes such a file unread, and
    /// <see cref="DeltaTable.AddConstraintAsync"/> skips a file they prove satisfies the new constraint.
    /// </summary>
    /// <remarks>
    /// <para>Statistics are trusted here in a direction file skipping never needs. A file skipped on a wrong bound
    /// costs a read rows it should have returned; a file removed on one deletes rows the predicate does not
    /// match. Spark trusts them only for skipping: it removes files unread when the condition names partition
    /// columns alone, and reads every other candidate. That is this library's default too. The partition case
    /// needs no statistics and removes files unread whatever this says.</para>
    /// <para>ADD CONSTRAINT trusts them the same way: a file skipped on a wrong proof could hold a row that violates
    /// the constraint it lets in. Spark reads every file there too. Was <c>DeleteTrustsStatistics</c>.</para>
    /// <para>Turn it on for a table whose writers' bounds are bounds (a truncated string maximum rounded up, as
    /// this library and Spark write it). Only what statistics can prove is proven: AND and OR of comparisons and
    /// <c>IS [NOT] NULL</c> over one top-level column against a literal of its own type, each with a null count of
    /// 0 unless it is <c>IS NULL</c>, beside any partition-only part. A predicate holding a function call or a
    /// reference to a nested field is not proven anywhere, so that a failing part fails the delete. A file with an
    /// existing
    /// deletion vector qualifies, its count of deleted rows taken from the row count less the vector's. With the
    /// change data feed on, files are read regardless.</para>
    /// </remarks>
    public bool TrustStatisticsProofs { get; init; }

    /// <summary>
    /// Whether a <c>variant</c> column's parquet group carries the <c>VARIANT</c> logical-type
    /// annotation. Default: <see langword="true"/>.
    /// <para>The Delta spec defines a variant's physical layout as a plain <c>struct&lt;value,
    /// metadata&gt;</c> and does not require the parquet annotation, so both settings produce
    /// spec-conforming files that this library and delta-rs read either way.</para>
    /// <para><b>true (default)</b> emits the annotation — what Databricks/Spark 4.1+ (where variant is
    /// GA) and DuckDB write and expect. <b>false</b> omits it, writing the bare struct-of-binary for
    /// compatibility with Spark 4.0.x, whose parquet reader predates the VARIANT logical type and
    /// throws a <c>NullPointerException</c> on an annotated group. Set false only when targeting a
    /// reader stuck on that experimental-variant era; it costs nothing with modern readers but also
    /// buys nothing there.</para>
    /// <para>The unannotated layout is never shredded, so false cannot be combined with
    /// <see cref="ParquetWriteOptions"/>' <c>ShredVariants</c> or <c>VariantShredSchemas</c>: a write that would shred
    /// a variant column is refused with <see cref="DeltaTableErrorCodes.ShreddingWithoutVariantAnnotation"/>.</para>
    /// </summary>
    public bool EmitVariantLogicalType { get; init; } = true;

    /// <summary>Optional pluggable writer for data-file bytes. When set, the table delegates parquet file
    /// production to it (e.g. a host's native parquet writer) instead of the built-in <c>ParquetFileWriter</c>;
    /// all other write logic (partitioning, row tracking, stats, the <c>add</c> action, the commit) is unchanged.
    /// Default: null (use the built-in writer). <b>Experimental</b> (<c>EWDELTA0001</c>) — the codec seam's
    /// contract is not settled; see <see cref="IDataFileWriter"/>.</summary>
    [Experimental("EWDELTA0001")]
    public IDataFileWriter? DataFileWriter { get; init; }

    /// <summary>Optional pluggable reader for data-file bytes — the read-side counterpart of
    /// <see cref="DataFileWriter"/>. When set, the table decodes each data file through it (raw physical
    /// batches in file order; see <see cref="IDataFileReader"/>) instead of the built-in
    /// <c>ParquetFileReader</c>; all processing above the decode (column-mapping rename, DV filtering,
    /// backfill, partition re-add) is unchanged. Default: null (use the built-in reader). <b>Experimental</b>
    /// (<c>EWDELTA0001</c>) — see <see cref="IDataFileReader"/>.</summary>
    [Experimental("EWDELTA0001")]
    public IDataFileReader? DataFileReader { get; init; }
}
