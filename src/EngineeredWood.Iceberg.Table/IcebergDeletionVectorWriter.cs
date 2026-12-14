// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Encodings;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Data.Writing;
using EngineeredWood.Iceberg.Deletes;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.Iceberg.Puffin;
using EngineeredWood.IO;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// Writes the deletion vectors (v3) that delete rows from a table's data files: one Puffin file holding a
/// <c>deletion-vector-v1</c> blob per data file, and the delete-file records to commit with
/// <see cref="RowDelta"/>. Does not commit.
/// </summary>
/// <remarks>
/// <para>As Iceberg Java 1.12's <c>BaseDVFileWriter</c> writes them (and as Spark 4.1 was seen to, #1103):</para>
/// <list type="bullet">
/// <item>A data file gets at most one DV per snapshot. Its new DV holds every row deleted so far: the positions given
/// here, its current DV's, and, where it has no DV yet, its v2 position deletes'. The current DV and any
/// <em>file-scoped</em> position-delete file (one that names the data file, by <c>referenced_data_file</c> or by equal
/// <c>file_path</c> bounds) are superseded: <see cref="DeleteWriteResult.RewrittenDeleteFiles"/> lists them for the
/// commit to remove. A partition-scoped position-delete file stays, since it may delete rows of other files; the DV
/// takes precedence over it for this data file.</item>
/// <item>Every DV of one writer shares one Puffin file, in the table's data directory, whatever its partition. A
/// blob lists the field <c>_pos</c>, snapshot id and sequence number -1, no compression, and the properties
/// <c>referenced-data-file</c> and <c>cardinality</c>.</item>
/// <item>A DV's record has the data file's spec and partition, its location, the blob's offset and size, and the
/// rows it deletes as its record count. It has no metrics.</item>
/// </list>
/// <para>The rows a data file already has deleted are read at <see cref="CompleteAsync"/>, from every position delete
/// of the file in the writer's snapshot (the table's current one unless another is named), found by an unfiltered
/// index of its delete manifests. A <see cref="FileScanTask"/> is not trusted for them: a filtered plan may leave off
/// a position-delete file whose stored rows' metrics rule the filter out, and a DV built without it would bring its
/// rows back. Plan the tasks on the same snapshot the writer reads and the commit is based on; a task listing a
/// delete file that snapshot does not have is refused. Equality deletes are left alone: a DV replaces only position
/// deletes.</para>
/// <para>A v2 table takes position-delete files instead (<see cref="IcebergPositionDeleteWriter"/>). Not thread-safe.</para>
/// </remarks>
public sealed class IcebergDeletionVectorWriter
{
    /// <summary>The blob type of a deletion vector.</summary>
    public const string BlobType = "deletion-vector-v1";

    /// <summary>The field a DV blob lists: <c>_pos</c>, as Java's DV writer lists it.</summary>
    private const int RowPositionFieldId = int.MaxValue - 2;

    private readonly StorageResolver _resolver;
    private readonly ITableFileSystem _fs;
    private readonly string _dataLocation;
    private readonly PendingDeletes _pending;

    /// <summary>Creates a writer of deletion vectors for <paramref name="metadata"/>'s table.</summary>
    /// <param name="metadata">The table: its format version, location and properties.</param>
    /// <param name="resolver">Resolves the locations the DVs are written at and the delete files they merge are read from.</param>
    /// <param name="snapshotId">
    /// The snapshot whose delete files the new DVs merge and supersede: the one the commit is based on, such as a
    /// branch's head. Null for the table's current snapshot.
    /// </param>
    /// <exception cref="NotSupportedException">
    /// The table is not v3 or later, is encrypted, or sets <c>write.object-storage.enabled</c>.
    /// </exception>
    /// <exception cref="ArgumentException">The table has no snapshot <paramref name="snapshotId"/>.</exception>
    public IcebergDeletionVectorWriter(TableMetadata metadata, StorageResolver resolver, long? snapshotId = null)
    {
        if (metadata is null)
            throw new ArgumentNullException(nameof(metadata));
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
        if (metadata.FormatVersion < 3)
            throw new NotSupportedException(
                $"The table is format version {metadata.FormatVersion}; deletion vectors need version 3. A v2 table " +
                $"takes position-delete files ({nameof(IcebergPositionDeleteWriter)}).");
        if (metadata.IsEncrypted)
            throw new NotSupportedException("The table is encrypted; this writer does not write encrypted delete files.");
        _dataLocation = DataLocations.For(metadata);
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
    /// Writes the Puffin file holding every data file's new DV, and returns the DVs and the delete files they
    /// supersede. Writes nothing when no row was deleted. If it throws, the Puffin file is not left behind; the delete
    /// files it supersedes are never touched.
    /// </summary>
    /// <exception cref="InvalidDataException">A data file's delete files are not valid, or it has more than one DV,
    /// or a DV and position-delete files.</exception>
    /// <exception cref="InvalidOperationException">The writer has completed, or a task listed a position delete that
    /// the writer's snapshot does not apply to its file (the task was planned on another snapshot).</exception>
    public async ValueTask<DeleteWriteResult> CompleteAsync(CancellationToken cancellationToken = default)
    {
        var deleting = await _pending.CompleteAsync(cancellationToken).ConfigureAwait(false);
        if (deleting.Count == 0)
            return new DeleteWriteResult([], [], []);

        string location = $"{_dataLocation}/00000-0-{Guid.NewGuid()}-00001-deletes.puffin";
        var written = new List<(PendingFile Pending, PuffinBlob Blob, long Cardinality)>(deleting.Count);
        var rewritten = new List<DataFile>();

        long size;
        try
        {
            var file = await _fs.CreateAsync(location, overwrite: false, cancellationToken).ConfigureAwait(false);
            await using var puffin = new PuffinWriter(file);
            foreach (var pending in deleting)
            {
                string path = pending.Task.File.FilePath;
                var (existing, superseded) = await ExistingAsync(path, pending.Deletes, cancellationToken).ConfigureAwait(false);
                var bitmap = RoaringPositionBitmapBuilder.Build(
                    existing, RoaringPositionBitmapBuilder.SortedDistinct(pending.Positions), null);
                rewritten.AddRange(superseded);

                var blob = await puffin.WriteBlobAsync(
                        BlobType,
                        [RowPositionFieldId],
                        DeletionVectorBlob.Encode(bitmap),
                        new Dictionary<string, string>
                        {
                            ["referenced-data-file"] = path,
                            ["cardinality"] = bitmap.Count.ToString(CultureInfo.InvariantCulture),
                        },
                        cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                written.Add((pending, blob, bitmap.Count));
            }

            await puffin.CompleteAsync(
                    new Dictionary<string, string> { ["created-by"] = ParquetWriteOptions.Default.CreatedBy ?? "EngineeredWood" },
                    cancellationToken)
                .ConfigureAwait(false);
            size = file.Position;
        }
        catch
        {
            // A Puffin file is published only once complete, so this usually deletes nothing; it is here for a failure
            // after publishing (disposal), whose file the caller would never see.
            await UncommittedFiles.DeleteAsync(_fs, [location]).ConfigureAwait(false);
            throw;
        }

        var dvs = written.Select(w => new DataFile
        {
            Content = FileContent.PositionDeletes,
            FilePath = location,
            FileFormat = FileFormat.Puffin,
            RecordCount = w.Cardinality,
            FileSizeInBytes = size,
            ReferencedDataFile = w.Pending.Task.File.FilePath,
            ContentOffset = w.Blob.Offset,
            ContentSizeInBytes = w.Blob.Length,
            SpecId = w.Pending.Task.SpecId,
            Partition = w.Pending.Task.File.Partition,
        }).ToArray();
        return new DeleteWriteResult(dvs, rewritten, deleting.Select(p => p.Task.File.FilePath).ToArray());
    }

    /// <summary>
    /// The rows the data file's delete files already delete, and those of the files the new DV supersedes: its DV,
    /// or its file-scoped position-delete files.
    /// </summary>
    private async ValueTask<(RoaringPositionBitmap? Existing, IReadOnlyList<DataFile> Superseded)> ExistingAsync(
        string path, IReadOnlyList<DataFile> deletes, CancellationToken cancellationToken)
    {
        var dvs = deletes.Where(DeletionVectors.IsDeletionVector).ToList();
        if (dvs.Count > 1)
            throw new InvalidDataException($"'{path}' has {dvs.Count} deletion vectors; a data file has at most one.");
        if (dvs.Count == 1 && deletes.Count > 1)
            throw new InvalidDataException(
                $"'{path}' has a deletion vector and {deletes.Count - 1} other position-delete file(s); a data file's " +
                "deletion vector replaces its position-delete files.");

        if (dvs.Count == 1)
            return (await DeletionVectors.ReadAsync(dvs[0], path, _resolver, cancellationToken).ConfigureAwait(false), dvs);
        if (deletes.Count == 0)
            return (null, []);

        var existing = await PositionDeletes.ReadAsync(deletes, path, _resolver, cancellationToken).ConfigureAwait(false);
        return (existing, deletes.Where(d => DeleteIndex.ReferencedDataFile(d) == path).ToList());
    }

}

/// <summary>What a delete-file writer wrote, for a <see cref="RowDelta"/> to commit.</summary>
/// <param name="DeleteFiles">The new delete files: add them (<c>AddDeletes</c>).</param>
/// <param name="RewrittenDeleteFiles">
/// The delete files the new ones supersede: remove them in the same commit (<c>RemoveDeletes</c>).
/// </param>
/// <param name="ReferencedDataFiles">
/// The data files the new delete files delete from. A commit should check that each is still in the table.
/// </param>
public sealed record DeleteWriteResult(
    IReadOnlyList<DataFile> DeleteFiles,
    IReadOnlyList<DataFile> RewrittenDeleteFiles,
    IReadOnlyList<string> ReferencedDataFiles);
