// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.Encodings;
using EngineeredWood.Iceberg.Data.Writing;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Deletes;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.IO;
using EngineeredWood.Parquet;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// Writes the position-delete files (v2) that delete rows from a table's data files: one file-scoped Parquet file per
/// data file, and the delete-file records to commit with <see cref="RowDelta"/>. Does not commit.
/// </summary>
/// <remarks>
/// <para>As Iceberg Java 1.12 writes them at Spark 4.1's default <c>write.delete.granularity</c> of <c>file</c> (seen in a
/// live probe, #1104, and in Java's <c>PositionDeleteWriter</c> and <c>OutputFileFactory</c>):</para>
/// <list type="bullet">
/// <item>A data file gets at most one new position-delete file per writer, holding every row deleted from it so far
/// by file-scoped deletes: the positions given here and those of its earlier <em>file-scoped</em> position-delete files
/// (ones that name the data file, by <c>referenced_data_file</c> or by equal <c>file_path</c> bounds), which
/// <see cref="DeleteWriteResult.RewrittenDeleteFiles"/> lists for the commit to remove. A partition-scoped
/// position-delete file stays, since it may delete rows of other files, and its rows are not copied.</item>
/// <item>The file has the required columns <c>file_path</c> (field id 2147483546) and <c>pos</c> (2147483545), rows
/// sorted by <c>pos</c>, and no <c>row</c> column. It goes in the data file's partition directory, under the spec the
/// data file was written with, named <c>…-deletes.parquet</c>. The Parquet writer takes each
/// <c>write.delete.parquet.*</c> property, else its <c>write.parquet.*</c> one.</item>
/// <item>Its record has the data file's spec and partition and <em>no</em> <c>referenced_data_file</c>: Java sets that
/// only on a DV. Readers scope the file by its metrics instead: <c>file_path</c> and <c>pos</c> have full lower and
/// upper bounds (the path's are equal) and column sizes, but no value, null or NaN counts, as Java's
/// <c>MetricsUtil.copyWithoutFieldCounts</c> leaves them.</item>
/// </list>
/// <para>The rows a data file already has deleted are read at <see cref="CompleteAsync"/>, from the position deletes
/// of the file in the writer's snapshot (the table's current one unless another is named), found by an unfiltered
/// index of its delete manifests, as <see cref="IcebergDeletionVectorWriter"/> reads them. A <see cref="FileScanTask"/>
/// is not trusted for them: a filtered plan may leave off a position-delete file whose stored rows' metrics rule the
/// filter out, and a rewrite without it would bring its rows back. A task listing a delete file that snapshot does not
/// have is refused. Equality deletes are left alone.</para>
/// <para>A v3 table takes deletion vectors instead (<see cref="IcebergDeletionVectorWriter"/>). Not thread-safe.</para>
/// </remarks>
public sealed class IcebergPositionDeleteWriter
{
    /// <summary>How many rows go in one Arrow batch written to a delete file.</summary>
    private const int BatchRows = 64 * 1024;

    private static readonly Schema DeleteSchema = new(0,
    [
        new NestedField(PositionDeletes.FilePathFieldId, PositionDeletes.FilePathName, IcebergType.String, IsRequired: true),
        new NestedField(PositionDeletes.PositionFieldId, PositionDeletes.PositionName, IcebergType.Long, IsRequired: true),
    ]);

    private static readonly Apache.Arrow.Schema ArrowSchema = new(
    [
        new Field(PositionDeletes.FilePathName, Apache.Arrow.Types.StringType.Default, nullable: false, FieldId(PositionDeletes.FilePathFieldId)),
        new Field(PositionDeletes.PositionName, Apache.Arrow.Types.Int64Type.Default, nullable: false, FieldId(PositionDeletes.PositionFieldId)),
    ], null);

    private readonly TableMetadata _metadata;
    private readonly StorageResolver _resolver;
    private readonly ITableFileSystem _fs;
    private readonly string _dataLocation;
    private readonly ParquetWriteOptions _options;
    private readonly FileMetrics _metrics;
    private readonly PendingDeletes _pending;
    private readonly string _operationId = Guid.NewGuid().ToString();

    /// <summary>Creates a writer of position-delete files for <paramref name="metadata"/>'s table.</summary>
    /// <param name="metadata">The table: its format version, location, specs and properties.</param>
    /// <param name="resolver">Resolves the locations the files are written at and the delete files they merge are read from.</param>
    /// <param name="snapshotId">
    /// The snapshot whose delete files the new ones merge and supersede: the one the commit is based on, such as a
    /// branch's head. Null for the table's current snapshot.
    /// </param>
    /// <exception cref="NotSupportedException">
    /// The table is not v2 (v1 has no delete files; v3 takes deletion vectors), is encrypted, or sets
    /// <c>write.object-storage.enabled</c>, or a <c>write.parquet.*</c> property asks for what the writer does not do.
    /// </exception>
    /// <exception cref="ArgumentException">The table has no snapshot <paramref name="snapshotId"/>, or a write property
    /// has a value that does not parse.</exception>
    public IcebergPositionDeleteWriter(TableMetadata metadata, StorageResolver resolver, long? snapshotId = null)
    {
        _metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
        if (metadata.FormatVersion >= 3)
            throw new NotSupportedException(
                $"The table is format version {metadata.FormatVersion}; it takes deletion vectors " +
                $"({nameof(IcebergDeletionVectorWriter)}), not position-delete files.");
        if (metadata.FormatVersion < 2)
            throw new NotSupportedException(
                $"The table is format version {metadata.FormatVersion}; delete files need version 2.");
        if (metadata.IsEncrypted)
            throw new NotSupportedException("The table is encrypted; this writer does not write encrypted delete files.");
        _dataLocation = DataLocations.For(metadata);
        _options = IcebergDataFileWriter.DeleteParquetOptions(metadata.Properties);
        // Java's MetricsConfig.forPositionDelete: file_path and pos are always full, whatever the table's modes.
        _metrics = new FileMetrics(DeleteSchema, MetricsConfig.From(
            new Dictionary<string, string> { [MetricsConfig.DefaultModeProperty] = "full" }, DeleteSchema, null));
        _fs = new LocationFileSystem(resolver);
        _pending = new PendingDeletes(metadata, resolver, snapshotId);
    }

    /// <summary>Deletes the row at <paramref name="position"/> of the task's data file.</summary>
    /// <inheritdoc cref="Delete(FileScanTask, IEnumerable{long})"/>
    public void Delete(FileScanTask task, long position) => Delete(task, [position]);

    /// <summary>Deletes the rows at <paramref name="positions"/> (any order; duplicates count once) of the task's data file.</summary>
    /// <param name="task">
    /// The data file, as a scan of the writer's snapshot planned it: its file, spec and data sequence number. Its
    /// delete files are checked against the snapshot's, not relied on.
    /// </param>
    /// <param name="positions">The rows' positions in the file, each below its record count.</param>
    /// <exception cref="ArgumentException">
    /// The task's file is not a data file, or an earlier call for the same file gave it another spec or data sequence
    /// number (the tasks were planned on different snapshots). Calls may list different delete files: plans with
    /// different filters may each leave off a different one.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">A position is negative or not below the file's record count.</exception>
    /// <exception cref="InvalidOperationException">The writer has completed.</exception>
    public void Delete(FileScanTask task, IEnumerable<long> positions) => _pending.Add(task, positions);

    /// <summary>
    /// Writes a position-delete file for each data file rows were deleted from, and returns them and the delete files
    /// they supersede. Writes nothing when no row was deleted. If it throws, the files it had written are deleted
    /// again (best effort), as a failed Spark task's delete writer deletes them; the files it supersedes are never touched.
    /// </summary>
    /// <exception cref="InvalidDataException">A data file's delete files are not valid, or it has a deletion vector
    /// (which a v2 table cannot have).</exception>
    /// <exception cref="InvalidOperationException">The writer has completed, or a task listed a position delete that
    /// the writer's snapshot does not apply to its file (the task was planned on another snapshot).</exception>
    public async ValueTask<DeleteWriteResult> CompleteAsync(CancellationToken cancellationToken = default)
    {
        var deleting = await _pending.CompleteAsync(cancellationToken).ConfigureAwait(false);
        if (deleting.Count == 0)
            return new DeleteWriteResult([], [], []);

        var written = new List<DataFile>(deleting.Count);
        var rewritten = new List<DataFile>();
        // Each file's location, taken before its first byte: a failure deletes the files written so far, which the
        // caller never sees. (One whose write failed was never published; deleting it does nothing.)
        var created = new List<string>(deleting.Count);
        int fileNumber = 0;
        try
        {
            foreach (var pending in deleting)
            {
                string path = pending.Task.File.FilePath;
                if (pending.Deletes.FirstOrDefault(DeletionVectors.IsDeletionVector) is { } dv)
                    throw new InvalidDataException(
                        $"'{path}' has deletion vector '{dv.FilePath}'; a v{_metadata.FormatVersion} table cannot have one.");

                // Only the file-scoped files are merged and superseded, as Spark's PreviousDeleteLoader merges only
                // rewritable (file-scoped) deletes; a partition-scoped file keeps deleting its rows.
                var scoped = pending.Deletes.Where(d => DeleteIndex.ReferencedDataFile(d) == path).ToList();
                var existing = scoped.Count == 0
                    ? null
                    : await PositionDeletes.ReadAsync(scoped, path, _resolver, cancellationToken).ConfigureAwait(false);
                var positions = (existing ?? RoaringPositionBitmap.Empty).Union(pending.Positions);

                string name = $"00000-0-{_operationId}-{(++fileNumber).ToString("D5", CultureInfo.InvariantCulture)}-deletes.parquet";
                string location = Directory(pending.Task) + "/" + name;
                created.Add(location);
                written.Add(await WriteAsync(pending.Task, location, positions, cancellationToken).ConfigureAwait(false));
                rewritten.AddRange(scoped);
            }
        }
        catch
        {
            await UncommittedFiles.DeleteAsync(_fs, created).ConfigureAwait(false);
            throw;
        }

        return new DeleteWriteResult(written, rewritten, deleting.Select(p => p.Task.File.FilePath).ToArray());
    }

    /// <summary>
    /// The data file's partition directory, as Java's <c>OutputFileFactory.newOutputFile(spec, partition)</c> names
    /// it for a delete file: under the spec the data file was written with.
    /// </summary>
    private string Directory(FileScanTask task)
    {
        var spec = _metadata.PartitionSpecs.FirstOrDefault(s => s.SpecId == task.SpecId)
            ?? throw new InvalidDataException(
                $"'{task.File.FilePath}' names partition spec {task.SpecId}, which the table does not have.");
        return spec.Fields.Any(f => f.Transform is not VoidTransform)
            ? _dataLocation + "/" + PartitionPaths.ToPath(spec, task.File.Partition ?? PartitionData.Empty)
            : _dataLocation;
    }

    private async ValueTask<DataFile> WriteAsync(
        FileScanTask task, string location, RoaringPositionBitmap positions, CancellationToken cancellationToken)
    {
        string dataPath = task.File.FilePath;
        var bounds = new ValueBounds(_metrics.BoundedValueColumns);
        await using var writer = new RollingParquetWriter(
            _fs, () => location, _options, long.MaxValue, fileClosed: null, retainFiles: true);

        var batchPositions = new List<long>(BatchRows);
        foreach (long position in positions)
        {
            batchPositions.Add(position);
            if (batchPositions.Count == BatchRows)
                await FlushAsync().ConfigureAwait(false);
        }
        if (batchPositions.Count > 0)
            await FlushAsync().ConfigureAwait(false);

        var file = Single(await writer.CompleteAsync(cancellationToken).ConfigureAwait(false), location);
        var metrics = _metrics.Compute(file.Metadata, bounds);
        return new DataFile
        {
            Content = FileContent.PositionDeletes,
            FilePath = file.Path,
            FileFormat = FileFormat.Parquet,
            RecordCount = file.Rows,
            FileSizeInBytes = file.Size,
            Partition = task.File.Partition,
            SpecId = task.SpecId,
            // MetricsUtil.copyWithoutFieldCounts: a file-scoped delete file keeps its bounds and sizes, not its counts.
            ColumnSizes = metrics.ColumnSizes,
            LowerBounds = metrics.LowerBounds,
            UpperBounds = metrics.UpperBounds,
            SplitOffsets = metrics.SplitOffsets,
        };

        async ValueTask FlushAsync()
        {
            // One path for every row, and the positions written straight into their buffer (#1187).
            var paths = ArrowCompute.Repeat(Apache.Arrow.Types.StringType.Default, System.Text.Encoding.UTF8.GetBytes(dataPath), batchPositions.Count);
            var pos = new Int64ArrayWriter(batchPositions.Count);
            foreach (long position in batchPositions)
                pos.Append(position);

            using var batch = new RecordBatch(ArrowSchema, [paths, pos.Build()], batchPositions.Count);
            await writer.WriteAsync(batch, (offset, count) => bounds.Add(batch, offset, count), cancellationToken)
                .ConfigureAwait(false);
            batchPositions.Clear();
        }
    }

    private static RolledParquetFile Single(IReadOnlyList<RolledParquetFile> files, string location) =>
        files.Count == 1
            ? files[0]
            : throw new InvalidOperationException($"Writing '{location}' produced {files.Count} files; expected one.");

    private static IEnumerable<KeyValuePair<string, string>> FieldId(int id) =>
        [new(IcebergArrowSchema.FieldIdKey, id.ToString(CultureInfo.InvariantCulture))];
}
