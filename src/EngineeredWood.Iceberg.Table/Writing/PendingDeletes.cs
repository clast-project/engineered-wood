// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.IO;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// The rows a delete-file writer was asked to delete, by data file, and the position deletes its snapshot already
/// applies to each: what <see cref="IcebergDeletionVectorWriter"/> and <see cref="IcebergPositionDeleteWriter"/> share.
/// </summary>
/// <remarks>
/// A <see cref="FileScanTask"/> is not trusted for a file's earlier deletes: a filtered plan may leave off a
/// position-delete file whose stored rows' metrics rule the filter out. They are read from an unfiltered index of the
/// snapshot's delete manifests instead, and the tasks' lists are only checked against it.
/// </remarks>
internal sealed class PendingDeletes
{
    private readonly TableMetadata _metadata;
    private readonly StorageResolver _resolver;
    private readonly long? _snapshotId;
    private readonly Dictionary<string, PendingFile> _byPath = new(StringComparer.Ordinal);
    private readonly List<PendingFile> _order = new();

    /// <exception cref="ArgumentException">The table has no snapshot <paramref name="snapshotId"/>.</exception>
    public PendingDeletes(TableMetadata metadata, StorageResolver resolver, long? snapshotId)
    {
        if (snapshotId is { } id && !metadata.Snapshots.Any(s => s.SnapshotId == id))
            throw new ArgumentException($"The table has no snapshot {id}.", nameof(snapshotId));
        _metadata = metadata;
        _resolver = resolver;
        _snapshotId = snapshotId;
    }

    public bool Completed { get; private set; }

    /// <summary>Records <paramref name="positions"/> of the task's data file as deleted.</summary>
    /// <exception cref="ArgumentException">
    /// The task's file is not a data file, or an earlier call for the same file gave it another spec or data sequence
    /// number.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">A position is negative or not below the file's record count.</exception>
    /// <exception cref="InvalidOperationException">The writer has completed.</exception>
    public void Add(FileScanTask task, IEnumerable<long> positions)
    {
        if (task is null)
            throw new ArgumentNullException(nameof(task));
        if (positions is null)
            throw new ArgumentNullException(nameof(positions));
        if (Completed)
            throw new InvalidOperationException("The writer has completed.");
        var file = task.File;
        if (file.Content != FileContent.Data)
            throw new ArgumentException($"'{file.FilePath}' is a {file.Content} file, not a data file.", nameof(task));

        if (!_byPath.TryGetValue(file.FilePath, out var pending))
        {
            pending = new PendingFile(task);
            _byPath.Add(file.FilePath, pending);
            _order.Add(pending);
        }
        else if (task.SpecId != pending.Task.SpecId || task.DataSequenceNumber != pending.Task.DataSequenceNumber)
        {
            // One snapshot gives a data file one spec and one data sequence number; tasks that disagree were planned
            // on different snapshots, and the new deletes would be indexed by whichever came first.
            throw new ArgumentException(
                $"'{file.FilePath}' was given before with spec {pending.Task.SpecId} and data sequence number " +
                $"{pending.Task.DataSequenceNumber}; this task has spec {task.SpecId} and {task.DataSequenceNumber}. " +
                "Plan every task on the snapshot the writer reads.",
                nameof(task));
        }

        foreach (var delete in task.Deletes)
        {
            if (delete.File.Content == FileContent.PositionDeletes)
                pending.Listed[Key(delete.File)] = delete.File;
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
    /// Completes the writer, and returns each data file with rows to delete, in the order first given, with every
    /// position delete the writer's snapshot applies to it.
    /// </summary>
    /// <exception cref="InvalidOperationException">The writer has completed, or a task listed a position delete that
    /// the writer's snapshot does not apply to its file (the task was planned on another snapshot).</exception>
    public async ValueTask<IReadOnlyList<PendingFile>> CompleteAsync(CancellationToken cancellationToken)
    {
        if (Completed)
            throw new InvalidOperationException("The writer has completed.");
        Completed = true;

        var deleting = _order.Where(p => p.Positions.Count > 0).ToList();
        if (deleting.Count == 0)
            return deleting;

        var scan = new TableScan(_metadata, _resolver);
        if (_snapshotId is { } id)
            scan = scan.UseSnapshot(id);
        var index = await scan.PlanDeletesAsync(cancellationToken).ConfigureAwait(false);
        foreach (var pending in deleting)
            pending.Deletes = PositionDeletesOf(index, pending);
        return deleting;
    }

    /// <summary>
    /// Every position delete the snapshot applies to the pending data file, after checking that each one its tasks
    /// listed is among them.
    /// </summary>
    private static List<DataFile> PositionDeletesOf(DeleteIndex? index, PendingFile pending)
    {
        var task = pending.Task;
        var deletes = index is null
            ? []
            : index.For(new TrackedFile(task.File, task.SpecId, task.DataSequenceNumber))
                .Select(d => d.File)
                .Where(f => f.Content == FileContent.PositionDeletes)
                .ToList();
        var keys = new HashSet<string>(deletes.Select(Key), StringComparer.Ordinal);
        foreach (var listed in pending.Listed)
        {
            if (!keys.Contains(listed.Key))
                throw new InvalidOperationException(
                    $"The task for '{task.File.FilePath}' lists position delete '{listed.Value.FilePath}', which the " +
                    "writer's snapshot does not apply to it: plan the tasks on the snapshot the writer reads.");
        }
        return deletes;
    }

    private static string Key(DataFile f) =>
        f.FilePath + "\0" + (f.ContentOffset?.ToString(CultureInfo.InvariantCulture) ?? "");
}

/// <summary>A data file a delete-file writer deletes rows from.</summary>
internal sealed class PendingFile(FileScanTask task)
{
    /// <summary>The first task given for the file.</summary>
    public FileScanTask Task { get; } = task;

    /// <summary>The position deletes the tasks for the file listed, by key.</summary>
    public Dictionary<string, DataFile> Listed { get; } = new(StringComparer.Ordinal);

    /// <summary>The positions to delete, unsorted, possibly repeated.</summary>
    public List<long> Positions { get; } = new();

    /// <summary>Every position delete the writer's snapshot applies to the file; set on completion.</summary>
    public IReadOnlyList<DataFile> Deletes { get; set; } = [];
}
