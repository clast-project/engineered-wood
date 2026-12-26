// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;
using EngineeredWood.Arrow;
using EngineeredWood.Compression;
using EngineeredWood.IO;
using EngineeredWood.Iceberg.Data.Writing;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Parquet;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// Writes rows of an Iceberg table as Parquet data files, and describes them as <see cref="DataFile"/>s ready to
/// commit. It does not commit them.
/// </summary>
/// <remarks>
/// <para><b>Schema.</b> Rows are written as the table's current schema, each column carrying its Iceberg field id. A
/// batch's columns are matched to the schema by <c>PARQUET:field_id</c>, else by name, at any struct depth. A field the
/// batch does not have is written as its <c>write-default</c>, else null; a required one with no default is refused,
/// as is a column the schema does not have. New rows leave the row lineage columns out, for readers to inherit. A
/// column's Arrow type must be the one <see cref="IcebergArrowSchema"/> reads its Iceberg type as: nothing is cast.
/// Geometry, geography and unknown columns are not written yet.</para>
/// <para><b>Variants.</b> A variant column is written as Iceberg Java writes it: a group annotated VARIANT carrying the
/// column's field id, whose binary <c>metadata</c> and <c>value</c> have none. A shredded input is reassembled. Top-level
/// variant columns are shredded when <c>write.parquet.shred-variants</c> is true (false by default), each file's layout
/// inferred from its first <c>write.parquet.variant-inference-buffer-size</c> rows (100) as Java's
/// <c>VariantShreddingAnalyzer</c> infers it. Java buffers those rows across batches; here they come from the batch that
/// starts the file, so a file started by a smaller batch decides from the rows that batch has.</para>
/// <para><b>Row lineage.</b> A writer created with <c>rowLineage</c> rewrites a v3 table's existing rows (a
/// copy-on-write rewrite, or the rows a merge-on-read UPDATE or MERGE moves). Its batches may then also hold
/// <c>_row_id</c> and <c>_last_updated_sequence_number</c> (<see cref="MetadataColumns"/>), matched like any column. Each
/// file stores them as optional longs after the table's columns, as Iceberg Java's Spark writer does. Read the rows
/// with both columns (<see cref="IcebergTableReader"/> fills in inherited values), then write:</para>
/// <list type="bullet">
/// <item>an unchanged row with both values as read;</item>
/// <item>a modified row with its <c>_row_id</c> and a null <c>_last_updated_sequence_number</c>, which readers take to be the
/// committing snapshot's;</item>
/// <item>an inserted row with both null, so it inherits an id from the file's <c>first_row_id</c>.</item>
/// </list>
/// <para>A row with a sequence number but no <c>_row_id</c> is refused. Both columns get metrics under the table's
/// default metrics mode, as Java builds its metrics config from the table. A file this writer adds takes ids for all
/// its rows when committed, as in Java, so the snapshot's <c>added-rows</c> counts the rewritten rows too.</para>
/// <para><b>Partitions.</b> Each row goes to a file of its partition under the table's default spec, whose transforms
/// (identity, bucket, truncate, year, month, day, hour and void) are evaluated as Iceberg Java evaluates them. A
/// partition's files go in the directory Java's <c>PartitionSpec.partitionToPath</c> names, under
/// <c>write.data.path</c> (else <c>write.folder-storage.path</c>, else <c>&lt;location&gt;/data</c>). A transform this
/// library cannot evaluate is refused, as is <c>write.object-storage.enabled</c>.</para>
/// <para><b>Files.</b> A file is closed between row groups once it reaches <c>write.target-file-size-bytes</c>
/// (512 MiB). The Parquet writer takes <c>write.parquet.compression-codec</c> (zstd) and
/// <c>-level</c>, <c>write.parquet.row-group-size-bytes</c> (128 MiB), <c>write.parquet.page-size-bytes</c> (1 MiB) and
/// <c>write.parquet.dict-size-bytes</c> (2 MiB). Rows are written in the order given: they are not sorted, and no file
/// records a sort order (a sorted compaction, <c>RewriteDataFiles.Sort</c>, sorts the rows itself).</para>
/// <para><b>Metrics.</b> Each file's column sizes, value, null and NaN counts and lower and upper bounds follow
/// <c>write.metadata.metrics.default</c> (<c>truncate(16)</c>), <c>write.metadata.metrics.column.&lt;name&gt;</c> and
/// <c>write.metadata.metrics.max-inferred-column-defaults</c>, as Iceberg Java's <c>ParquetMetrics</c> computes them. A
/// column in a list or a map gets only its size.</para>
/// <para><b>Open files.</b> A partition's open file holds a stream and its open row group. At most
/// <c>maxOpenFiles</c> (<see cref="DefaultMaxOpenFiles"/>) are open at once: writing to one more closes the least
/// recently written, and that partition's next rows start a new file. So rows that interleave many partitions make
/// more, smaller files rather than holding a file per partition; rows clustered by partition make one file each. What
/// the open row groups hold together is capped at one row group's worth (<c>write.parquet.row-group-size-bytes</c>):
/// past it, the largest is written out early.</para>
/// <para><b>Committing.</b> Each file says which columns its rows' batches held, and a commit is refused with
/// <see cref="CommitValidationException"/> if one of those was dropped and another of the same name added since the
/// writer was made: its values would read as null (see <see cref="SnapshotProducer"/>).</para>
/// <para>A failed write leaves the writer unusable: dispose it. Disposing without a successful <see cref="CompleteAsync"/>
/// abandons the open files unpublished and deletes the files already closed, as a failed Spark task's writer does, so
/// a write that fails or is cancelled leaves nothing behind (a delete that fails is ignored, and leaves the file for
/// orphan-file removal). After <see cref="CompleteAsync"/> the files are the caller's: disposing deletes none of them.
/// Not thread-safe.</para>
/// </remarks>
public sealed class IcebergDataFileWriter : IAsyncDisposable
{
    /// <summary>Iceberg Java's default <c>write.target-file-size-bytes</c>: 512 MiB.</summary>
    public const long DefaultTargetFileSize = 512L * 1024 * 1024;

    /// <summary>How many files a writer holds open at once unless told otherwise.</summary>
    public const int DefaultMaxOpenFiles = 16;

    private readonly TableMetadata _metadata;
    private readonly PartitionSpec _spec;
    private readonly ITableFileSystem _fs;
    private readonly WriteSchema _schema;
    private readonly PartitionKeys _partitions;
    private readonly FileMetrics _metrics;
    private ParquetWriteOptions _options;
    private readonly HashSet<string> _topLevelVariants;
    private IReadOnlyDictionary<string, ShredSchema>? _variantShredSchemas;
    private readonly long _targetFileSize;
    private readonly string _dataLocation;
    private readonly string _operationId = Guid.NewGuid().ToString();
    private readonly Dictionary<PartitionData, PartitionFiles> _open = new();
    private readonly List<DataFile> _files = new();
    // Every file's path, recorded when the file is created, before its first byte: what disposal deletes if the writer
    // did not complete. A file can be published and then fail (in its disposal, or as it is described) before it is
    // listed in _files; one never published is not there to delete.
    private readonly List<string> _created = new();
    // The distinct sets of columns the files' rows gave new values for, so that files with the same columns share one.
    private readonly List<(HashSet<int> Ids, SuppliedColumns Columns)> _supplied = new();
    private readonly int _maxOpenFiles;
    private readonly int? _sortOrderId;
    private int _fileCount;
    private long _clock;
    private Exception? _fault;
    private bool _completed;
    private bool _disposed;

    /// <summary>Creates a writer of new data files for <paramref name="metadata"/>'s table.</summary>
    /// <param name="metadata">The table: its current schema, default partition spec, location and properties.</param>
    /// <param name="resolver">Resolves the absolute locations the files are written at.</param>
    /// <param name="maxOpenFiles">How many files may be open at once, one per partition being written.</param>
    /// <param name="rowLineage">
    /// Whether the rows carry their row lineage, <c>_row_id</c> and <c>_last_updated_sequence_number</c>: a rewrite of
    /// a v3 table's existing rows. See the remarks.
    /// </param>
    /// <exception cref="NotSupportedException">The table is encrypted, its default spec has a transform this writer
    /// cannot evaluate, its schema has a type it does not write yet, or a write property asks for what it does not
    /// do.</exception>
    /// <exception cref="ArgumentException">A partition field's source column is missing, nested in a list or a map, or
    /// does not take the field's transform, or a write property has a value that does not parse.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxOpenFiles"/> is not positive.</exception>
    /// <exception cref="ArgumentException"><paramref name="rowLineage"/> is set for a table before format version 3,
    /// which has no row lineage.</exception>
    public IcebergDataFileWriter(
        TableMetadata metadata, StorageResolver resolver, int maxOpenFiles = DefaultMaxOpenFiles, bool rowLineage = false)
        : this(metadata, resolver, maxOpenFiles, rowLineage, specId: null, targetFileSize: null)
    {
    }

    /// <summary>
    /// A writer under partition spec <paramref name="specId"/> (the default spec when null) that closes a file once it
    /// reaches <paramref name="targetFileSize"/> (<c>write.target-file-size-bytes</c> when null): a compaction's output, as
    /// Iceberg Java's rewrite runners pass <c>output-spec-id</c> and the group's maximum output file size. Each file
    /// records <paramref name="sortOrderId"/>, when given, as a sorted rewrite's <c>output-sort-order-id</c>.
    /// </summary>
    internal IcebergDataFileWriter(
        TableMetadata metadata, StorageResolver resolver, int maxOpenFiles, bool rowLineage, int? specId,
        long? targetFileSize, int? sortOrderId = null)
    {
        _sortOrderId = sortOrderId;
        _metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
        if (resolver is null)
            throw new ArgumentNullException(nameof(resolver));
        if (maxOpenFiles <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxOpenFiles), maxOpenFiles, "At least one file must be open to write.");
        _maxOpenFiles = maxOpenFiles;
        if (metadata.IsEncrypted)
            throw new NotSupportedException("The table is encrypted; this writer does not write encrypted data files.");
        if (rowLineage && metadata.FormatVersion < 3)
            throw new ArgumentException(
                $"The table is format version {metadata.FormatVersion}; row lineage needs format version 3.", nameof(rowLineage));

        var schema = metadata.Schemas.FirstOrDefault(s => s.SchemaId == metadata.CurrentSchemaId)
            ?? throw new InvalidDataException($"The table's current schema {metadata.CurrentSchemaId} is not among its schemas.");
        int outputSpecId = specId ?? metadata.DefaultSpecId;
        _spec = metadata.PartitionSpecs.FirstOrDefault(s => s.SpecId == outputSpecId)
            ?? throw new InvalidDataException(specId is null
                ? $"The table's default partition spec {outputSpecId} is not among its specs."
                : $"Partition spec {outputSpecId} is not among the table's specs.");
        var sortOrder = metadata.SortOrders.FirstOrDefault(o => o.OrderId == metadata.DefaultSortOrderId);

        _fs = new LocationFileSystem(resolver);
        _schema = new WriteSchema(schema, rowLineage);
        _partitions = new PartitionKeys(metadata, schema, _spec);
        // Modes come from the table's schema, as Java's MetricsConfig.forTable does; the lineage columns take the default.
        _metrics = new FileMetrics(_schema.FileSchema, MetricsConfig.From(metadata.Properties, schema, sortOrder));

        var properties = metadata.Properties;
        _dataLocation = DataLocations.For(metadata);
        if (targetFileSize is <= 0)
            throw new ArgumentOutOfRangeException(nameof(targetFileSize), targetFileSize, "The target file size must be positive.");
        _targetFileSize = targetFileSize ?? PositiveLong(properties, "write.target-file-size-bytes", DefaultTargetFileSize);
        _options = WithVariantShredding(ParquetOptions(properties), properties);
        _topLevelVariants = new HashSet<string>(
            schema.Fields.Where(f => f.Type is VariantType).Select(f => f.Name), StringComparer.Ordinal);
    }

    /// <summary>
    /// An explicit shred layout for top-level variant columns, keyed by column name, used for every file in place of
    /// the layout <c>write.parquet.shred-variants</c> would infer; <see cref="ShredSchema.Unshredded"/> leaves a column
    /// unshredded. Columns it does not name are shredded, or not, as the table's properties say. A decimal leaf takes
    /// its precision and scale from each file's first rows, as an inferred one does.
    /// </summary>
    /// <remarks>Iceberg Java has no such setting: it is for a writer that knows its data's shape, so that its files
    /// agree on one layout whatever each file's first rows hold.</remarks>
    /// <exception cref="ArgumentException">A name is not a top-level variant column of the table's current schema.</exception>
    public IReadOnlyDictionary<string, ShredSchema>? VariantShredSchemas
    {
        get => _variantShredSchemas;
        init
        {
            if (value is not null)
            {
                foreach (string name in value.Keys)
                {
                    if (!_topLevelVariants.Contains(name))
                        throw new ArgumentException(
                            $"'{name}' is not a top-level variant column of the table's current schema; only those are shredded.",
                            nameof(VariantShredSchemas));
                }
            }
            _variantShredSchemas = value;
            _options = _options with { VariantShredSchemas = value };
        }
    }

    /// <summary>Writes a batch's rows, each to a file of its partition.</summary>
    /// <exception cref="ArgumentException">The batch's columns do not fit the table's schema.</exception>
    public ValueTask WriteAsync(RecordBatch batch, CancellationToken cancellationToken = default) =>
        WriteAsync(batch, supplied: null, cancellationToken);

    /// <summary>
    /// Writes a batch's rows, of which only the top-level columns <paramref name="supplied"/> (by field id) hold new
    /// values: the others are copied from the table, and a commit does not check them. Null when every column is new.
    /// </summary>
    internal async ValueTask WriteAsync(
        RecordBatch batch, IReadOnlyCollection<int>? supplied, CancellationToken cancellationToken)
    {
        ThrowIfUnusable();
        if (batch is null)
            throw new ArgumentNullException(nameof(batch));
        if (batch.Length == 0)
            return;

        // A batch that does not fit is refused before anything is written, and leaves the writer usable.
        var rows = _schema.Conform(batch);
        var suppliedIds = new HashSet<int>();
        if (supplied is not { Count: 0 })
            _schema.AddSupplied(batch.Schema.FieldsList, supplied, suppliedIds);
        try
        {
            if (!_partitions.IsPartitioned)
            {
                await WriteAsync(PartitionData.Empty, rows, suppliedIds, cancellationToken).ConfigureAwait(false);
                return;
            }

            var keys = _partitions.Of(rows);
            var groups = new Dictionary<PartitionData, List<int>>();
            var order = new List<PartitionData>();
            for (int i = 0; i < keys.Length; i++)
            {
                if (!groups.TryGetValue(keys[i], out var indices))
                {
                    groups[keys[i]] = indices = new List<int>();
                    order.Add(keys[i]);
                }

                indices.Add(i);
            }

            foreach (var key in order)
            {
                var indices = groups[key];
                if (indices.Count == rows.Length)
                {
                    await WriteAsync(key, rows, suppliedIds, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                // A copy of the partition's rows, released once written: the file writer keeps nothing of a batch.
                using var part = ArrowCompute.Take(rows, rows.Schema, indices);
                await WriteAsync(key, part, suppliedIds, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception e)
        {
            _fault = e;
            throw;
        }
    }

    /// <summary>
    /// Closes every open file and returns every file written, in the order they were closed: each a
    /// <see cref="DataFile"/> with its partition, size, row count and metrics, ready to commit.
    /// </summary>
    public async ValueTask<IReadOnlyList<DataFile>> CompleteAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfUnusable();
        try
        {
            foreach (var files in _open.Values)
                await files.Writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
            foreach (var files in _open.Values)
                await files.Writer.DisposeAsync().ConfigureAwait(false);
            _open.Clear();
            _completed = true;
            return _files.ToArray();
        }
        catch (Exception e)
        {
            _fault = e;
            throw;
        }
    }

    /// <summary>
    /// Abandons every open file, unpublished, and unless <see cref="CompleteAsync"/> succeeded, deletes the files already
    /// closed: they were never handed to the caller, so nothing can commit them. Best effort, with no cancellation: a
    /// delete that fails is ignored, and so is a failure to abandon an open file.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;
        _disposed = true;
        foreach (var files in _open.Values)
        {
            try
            {
                await files.Writer.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception e) when (!_completed && e is not OutOfMemoryException)
            {
                // Abandoning an open file failed: it was never published, and the files closed before it still have
                // to go. Not thrown, since disposal here runs while the failure that abandoned the write is thrown.
            }
        }
        _open.Clear();
        if (!_completed)
            await UncommittedFiles.DeleteAsync(_fs, _created).ConfigureAwait(false);
    }

    private async ValueTask WriteAsync(
        PartitionData partition, RecordBatch rows, HashSet<int> supplied, CancellationToken cancellationToken)
    {
        if (!_open.TryGetValue(partition, out var files))
        {
            string directory = _partitions.HasDirectories
                ? _dataLocation + "/" + PartitionPaths.ToPath(_spec, partition)
                : _dataLocation;
            files = new PartitionFiles(this, partition, directory);
            _open[partition] = files;
        }

        // Called for each run of rows as it goes into the open file, before that file can close.
        await files.Writer.WriteAsync(
            rows,
            (offset, count) =>
            {
                files.Bounds.Add(rows, offset, count);
                files.Supplied.UnionWith(supplied);
            },
            cancellationToken).ConfigureAwait(false);
        files.LastWritten = ++_clock;
        await BoundOpenFilesAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes out the largest open row group while those open hold more than one row group's worth, and closes the
    /// least recently written file while more than the most allowed are open. <see cref="_open"/> holds at most one
    /// more than that, so each pass is short.
    /// </summary>
    private async ValueTask BoundOpenFilesAsync(CancellationToken cancellationToken)
    {
        long limit = Math.Max(1, _options.RowGroupMaxBytes);
        while (true)
        {
            long held = 0;
            PartitionFiles? largest = null;
            foreach (var files in _open.Values)
            {
                long bytes = files.Writer.OpenRowGroupBytes;
                held += bytes;
                if (largest is null || bytes > largest.Writer.OpenRowGroupBytes)
                    largest = files;
            }

            if (held <= limit || largest is null || largest.Writer.OpenRowGroupBytes == 0)
                break;
            await largest.Writer.FlushRowGroupAsync(cancellationToken).ConfigureAwait(false);
        }

        while (_open.Count > _maxOpenFiles)
        {
            var oldest = _open.Values.OrderBy(f => f.LastWritten).First();
            await oldest.Writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
            await oldest.Writer.DisposeAsync().ConfigureAwait(false);
            _open.Remove(oldest.Partition);
        }
    }

    /// <summary>The path of the next file in <paramref name="directory"/>, recorded for disposal to delete.</summary>
    private string NextFilePath(string directory)
    {
        string path = directory + "/" +
            $"00000-0-{_operationId}-{(++_fileCount).ToString("D5", CultureInfo.InvariantCulture)}.parquet";
        _created.Add(path);
        return path;
    }

    /// <summary>What a commit checks for a file whose rows gave values for the fields <paramref name="ids"/>; null for
    /// none.</summary>
    private SuppliedColumns? SuppliedColumnsOf(HashSet<int> ids)
    {
        if (ids.Count == 0)
            return null;
        foreach (var known in _supplied)
        {
            if (known.Ids.SetEquals(ids))
                return known.Columns;
        }
        var columns = new SuppliedColumns(_schema.TableSchema, ids);
        _supplied.Add((ids, columns));
        return columns;
    }

    private DataFile Describe(PartitionData partition, RolledParquetFile file, ValueBounds bounds, HashSet<int> supplied)
    {
        var metrics = _metrics.Compute(file.Metadata, bounds);
        return new DataFile
        {
            Content = FileContent.Data,
            FilePath = file.Path,
            FileFormat = FileFormat.Parquet,
            RecordCount = file.Rows,
            FileSizeInBytes = file.Size,
            Partition = _partitions.IsPartitioned ? partition : null,
            SpecId = _spec.SpecId,
            // v1 manifests require block_size_in_bytes; Java writes its 64 MiB default.
            BlockSizeInBytes = _metadata.FormatVersion == 1 ? 64L * 1024 * 1024 : null,
            ColumnSizes = metrics.ColumnSizes,
            ValueCounts = metrics.ValueCounts,
            NullValueCounts = metrics.NullValueCounts,
            NanValueCounts = metrics.NanValueCounts,
            LowerBounds = metrics.LowerBounds,
            UpperBounds = metrics.UpperBounds,
            SplitOffsets = metrics.SplitOffsets,
            SortOrderId = _sortOrderId,
            Supplied = SuppliedColumnsOf(supplied),
            HasUnsignedUuidBounds = true,
        };
    }

    private void ThrowIfUnusable()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(IcebergDataFileWriter));
        if (_completed)
            throw new InvalidOperationException("The writer has completed; create another to write more rows.");
        if (_fault is not null)
            throw new InvalidOperationException(
                "An earlier write failed, and may have discarded rows of open files; dispose the writer.", _fault);
    }

    /// <summary>
    /// The Parquet writer's options for delete files: each <c>write.delete.parquet.*</c> property, else its
    /// <c>write.parquet.*</c> one, as Iceberg Java's <c>Parquet.DeleteWriteBuilder</c> falls back.
    /// </summary>
    internal static ParquetWriteOptions DeleteParquetOptions(IReadOnlyDictionary<string, string> properties) =>
        ParquetOptions(properties, deletes: true);

    /// <summary>
    /// The Parquet writer's options under the table's <c>write.parquet.*</c> properties, or for delete files its
    /// <c>write.delete.parquet.*</c> ones first. An invalid value is reported under the property it came from.
    /// </summary>
    internal static ParquetWriteOptions ParquetOptions(IReadOnlyDictionary<string, string> properties, bool deletes = false)
    {
        string codecName = Lookup(properties, "compression-codec", deletes, out string codecKey) ?? "zstd";
        var codec = codecName.ToLowerInvariant() switch
        {
            "uncompressed" or "none" => CompressionCodec.Uncompressed,
            "snappy" => CompressionCodec.Snappy,
            "gzip" => CompressionCodec.Gzip,
            "brotli" => CompressionCodec.Brotli,
            "lz4" => CompressionCodec.Lz4Hadoop,
            "lz4_raw" => CompressionCodec.Lz4,
            "zstd" => CompressionCodec.Zstd,
            _ => throw new NotSupportedException(
                $"{codecKey} is '{codecName}', which this writer does not write."),
        };

        int? level = null;
        if (Lookup(properties, "compression-level", deletes, out string levelKey) is { } levelText)
        {
            level = int.TryParse(levelText, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int parsed)
                ? parsed
                : throw new ArgumentException($"{levelKey} is '{levelText}', not an integer.");
        }

        return new ParquetWriteOptions
        {
            Compression = codec,
            CustomCompressionLevel = level,
            RowGroupMaxBytes = PositiveLong(properties, "row-group-size-bytes", deletes, 128L * 1024 * 1024),
            DataPageSize = checked((int)PositiveLong(properties, "page-size-bytes", deletes, 1024 * 1024)),
            DictionaryPageSizeLimit = checked((int)PositiveLong(properties, "dict-size-bytes", deletes, 2 * 1024 * 1024)),
            // Readers of an Iceberg table read its schema from the metadata and the field ids, not from an Arrow schema.
            WriteArrowSchema = false,
            // Iceberg Java's vectorized reader (Spark's default for Iceberg tables) refuses RLE booleans: "Cannot
            // support vectorized reads for column ... boolean ... with encoding RLE". Java's writer writes them PLAIN.
            BooleanEncoding = BooleanEncoding.Plain,
        };
    }

    /// <summary>
    /// <paramref name="options"/> shredding top-level variant columns as Iceberg Java's data writer does when
    /// <c>write.parquet.shred-variants</c> is true (<c>Boolean.parseBoolean</c>: "true" in any case; false by default):
    /// each file's layout from its first <c>write.parquet.variant-inference-buffer-size</c> rows (100), by
    /// <see cref="VariantShreddingAnalyzer"/>. Java reads the buffer size only when it shreds. Delete files are never
    /// shredded.
    /// </summary>
    internal static ParquetWriteOptions WithVariantShredding(ParquetWriteOptions options, IReadOnlyDictionary<string, string> properties)
    {
        if (!properties.TryGetValue("write.parquet.shred-variants", out string? shred)
            || !string.Equals(shred, "true", StringComparison.OrdinalIgnoreCase))
            return options;

        const string bufferKey = "write.parquet.variant-inference-buffer-size";
        int bufferSize = 100;
        if (properties.TryGetValue(bufferKey, out string? text))
        {
            bufferSize = int.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int parsed) && parsed > 0
                ? parsed
                : throw new ArgumentException($"{bufferKey} is '{text}', not a positive integer.");
        }

        return options with
        {
            VariantShredSchemaInference = static (_, sample) => VariantShreddingAnalyzer.Analyze(sample),
            VariantShredSampleRows = bufferSize,
        };
    }

    /// <summary>
    /// The value of <c>write.parquet.&lt;suffix&gt;</c>, or for delete files of <c>write.delete.parquet.&lt;suffix&gt;</c>
    /// when set; <paramref name="key"/> is the property it came from (or would have).
    /// </summary>
    private static string? Lookup(IReadOnlyDictionary<string, string> properties, string suffix, bool deletes, out string key)
    {
        if (deletes && properties.TryGetValue(key = "write.delete.parquet." + suffix, out string? deleteValue))
            return deleteValue;
        return properties.TryGetValue(key = "write.parquet." + suffix, out string? value) ? value : null;
    }

    private static long PositiveLong(IReadOnlyDictionary<string, string> properties, string suffix, bool deletes, long defaultValue) =>
        Lookup(properties, suffix, deletes, out string key) is { } text ? ParsePositiveLong(key, text) : defaultValue;

    private static long PositiveLong(IReadOnlyDictionary<string, string> properties, string key, long defaultValue) =>
        properties.TryGetValue(key, out string? text) ? ParsePositiveLong(key, text) : defaultValue;

    private static long ParsePositiveLong(string key, string text) =>
        long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out long value) && value > 0
            ? value
            : throw new ArgumentException($"{key} is '{text}', not a positive integer.");

    /// <summary>The files of one partition: the rolling writer, and the bounds and columns of its open file's values.</summary>
    private sealed class PartitionFiles
    {
        public PartitionFiles(IcebergDataFileWriter owner, PartitionData partition, string directory)
        {
            Partition = partition;
            Bounds = new ValueBounds(owner._metrics.BoundedValueColumns);
            Writer = new RollingParquetWriter(
                owner._fs,
                () => owner.NextFilePath(directory),
                owner._options,
                owner._targetFileSize,
                (file, _) =>
                {
                    owner._files.Add(owner.Describe(partition, file, Bounds, Supplied));
                    Bounds = new ValueBounds(owner._metrics.BoundedValueColumns);
                    Supplied = new HashSet<int>();
                    return default;
                },
                retainFiles: false);
        }

        public RollingParquetWriter Writer { get; }

        public PartitionData Partition { get; }

        /// <summary>When rows were last written to the partition, by the writer's clock.</summary>
        public long LastWritten { get; set; }

        public ValueBounds Bounds { get; private set; }

        /// <summary>The ids of the fields the open file's rows gave new values for.</summary>
        public HashSet<int> Supplied { get; private set; } = new();
    }
}
