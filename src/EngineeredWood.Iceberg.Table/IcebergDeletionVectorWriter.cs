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
/// <para>The rows a data file already has deleted are read from its delete files at <see cref="CompleteAsync"/>.
/// They are the ones its <see cref="FileScanTask"/> lists, so plan the scan on the snapshot the commit is based on.
/// Equality deletes are left alone: a DV replaces only position deletes.</para>
/// <para>A v2 table takes position-delete files instead. Not thread-safe.</para>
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
    private readonly Dictionary<string, Pending> _pending = new(StringComparer.Ordinal);
    private readonly List<Pending> _order = new();
    private bool _completed;

    /// <summary>Creates a writer of deletion vectors for <paramref name="metadata"/>'s table.</summary>
    /// <param name="metadata">The table: its format version, location and properties.</param>
    /// <param name="resolver">Resolves the locations the DVs are written at and the delete files they merge are read from.</param>
    /// <exception cref="NotSupportedException">
    /// The table is not v3 or later, is encrypted, or sets <c>write.object-storage.enabled</c>.
    /// </exception>
    public IcebergDeletionVectorWriter(TableMetadata metadata, StorageResolver resolver)
    {
        if (metadata is null)
            throw new ArgumentNullException(nameof(metadata));
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
        if (metadata.FormatVersion < 3)
            throw new NotSupportedException(
                $"The table is format version {metadata.FormatVersion}; deletion vectors need version 3. A v2 table " +
                "takes position-delete files.");
        if (metadata.IsEncrypted)
            throw new NotSupportedException("The table is encrypted; this writer does not write encrypted delete files.");
        _dataLocation = DataLocations.For(metadata);
        _fs = new LocationFileSystem(resolver);
    }

    /// <summary>Deletes the row at <paramref name="position"/> of the task's data file.</summary>
    /// <inheritdoc cref="Delete(FileScanTask, IEnumerable{long})"/>
    public void Delete(FileScanTask task, long position) => Delete(task, [position]);

    /// <summary>Deletes the rows at <paramref name="positions"/> (any order; duplicates count once) of the task's data file.</summary>
    /// <param name="task">
    /// The data file, as the scan planned it: its delete files are the ones the new DV merges and supersedes. Every
    /// call for one data file must list the same position deletes.
    /// </param>
    /// <param name="positions">The rows' positions in the file, each below its record count.</param>
    /// <exception cref="ArgumentException">
    /// The task's file is not a data file, or an earlier call for it listed other position deletes.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">A position is negative or not below the file's record count.</exception>
    /// <exception cref="InvalidOperationException">The writer has completed.</exception>
    public void Delete(FileScanTask task, IEnumerable<long> positions)
    {
        if (task is null)
            throw new ArgumentNullException(nameof(task));
        if (positions is null)
            throw new ArgumentNullException(nameof(positions));
        if (_completed)
            throw new InvalidOperationException("The writer has completed.");
        var file = task.File;
        if (file.Content != FileContent.Data)
            throw new ArgumentException($"'{file.FilePath}' is a {file.Content} file, not a data file.", nameof(task));

        if (!_pending.TryGetValue(file.FilePath, out var pending))
        {
            pending = new Pending(task);
            _pending.Add(file.FilePath, pending);
            _order.Add(pending);
        }
        else if (!SameKeys(pending.PositionDeletes, PositionDeletesOf(task)))
        {
            throw new ArgumentException(
                $"'{file.FilePath}' was given before with other position deletes; plan every call's task from one snapshot.",
                nameof(task));
        }

        foreach (long position in positions)
        {
            if (position < 0 || position >= file.RecordCount)
                throw new ArgumentOutOfRangeException(nameof(positions), position,
                    $"'{file.FilePath}' has {file.RecordCount} rows; a position must be in [0, {file.RecordCount}).");
            pending.Positions.Add(position);
        }
    }

    /// <summary>
    /// Writes the Puffin file holding every data file's new DV, and returns the DVs and the delete files they
    /// supersede. Writes nothing when no row was deleted.
    /// </summary>
    /// <exception cref="InvalidDataException">A data file's delete files are not valid, or it has more than one DV,
    /// or a DV and position-delete files.</exception>
    /// <exception cref="InvalidOperationException">The writer has completed.</exception>
    public async ValueTask<DeleteWriteResult> CompleteAsync(CancellationToken cancellationToken = default)
    {
        if (_completed)
            throw new InvalidOperationException("The writer has completed.");
        _completed = true;

        var deleting = _order.Where(p => p.Positions.Count > 0).ToList();
        if (deleting.Count == 0)
            return new DeleteWriteResult([], [], []);

        string location = $"{_dataLocation}/00000-0-{Guid.NewGuid()}-00001-deletes.puffin";
        var written = new List<(Pending Pending, PuffinBlob Blob, long Cardinality)>(deleting.Count);
        var rewritten = new List<DataFile>();

        var file = await _fs.CreateAsync(location, overwrite: false, cancellationToken).ConfigureAwait(false);
        long size;
        await using (var puffin = new PuffinWriter(file))
        {
            foreach (var pending in deleting)
            {
                string path = pending.Task.File.FilePath;
                var (existing, superseded) = await ExistingAsync(pending, cancellationToken).ConfigureAwait(false);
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
        Pending pending, CancellationToken cancellationToken)
    {
        string path = pending.Task.File.FilePath;
        var deletes = pending.PositionDeletes;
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

    private static List<DataFile> PositionDeletesOf(FileScanTask task) =>
        task.Deletes.Select(d => d.File).Where(f => f.Content == FileContent.PositionDeletes).ToList();

    private static bool SameKeys(IReadOnlyList<DataFile> a, IReadOnlyList<DataFile> b) =>
        a.Count == b.Count
        && a.Select(Key).OrderBy(k => k).SequenceEqual(b.Select(Key).OrderBy(k => k));

    private static string Key(DataFile f) =>
        f.FilePath + "\0" + (f.ContentOffset?.ToString(CultureInfo.InvariantCulture) ?? "");

    private sealed class Pending(FileScanTask task)
    {
        public FileScanTask Task { get; } = task;

        public List<DataFile> PositionDeletes { get; } = PositionDeletesOf(task);

        public List<long> Positions { get; } = new();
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
