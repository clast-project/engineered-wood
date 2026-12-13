// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Data;

/// <summary>The order <see cref="RewriteDataFiles"/> rewrites its file groups in, as Iceberg Java's
/// <c>rewrite-job-order</c>.</summary>
public enum RewriteJobOrder
{
    /// <summary>The order they were planned in (<c>none</c>, the default).</summary>
    None,

    /// <summary>Smallest input first (<c>bytes-asc</c>).</summary>
    BytesAscending,

    /// <summary>Largest input first (<c>bytes-desc</c>).</summary>
    BytesDescending,

    /// <summary>Fewest input files first (<c>files-asc</c>).</summary>
    FilesAscending,

    /// <summary>Most input files first (<c>files-desc</c>).</summary>
    FilesDescending,
}

/// <summary>Where a file group sits in a plan, as Iceberg Java's <c>RewriteDataFiles.FileGroupInfo</c>.</summary>
/// <param name="GlobalIndex">The group's number in the plan, from 1, in the order groups were planned (before
/// <see cref="RewriteJobOrder"/> sorts them).</param>
/// <param name="PartitionIndex">The group's number within its partition, from 1.</param>
/// <param name="Partition">The partition the group's files share, under the table's current spec. Files written
/// under an older spec are grouped together, as an all-null tuple.</param>
public sealed record FileGroupInfo(int GlobalIndex, int PartitionIndex, PartitionData Partition);

/// <summary>A set of data files to rewrite together into new files, as Iceberg Java's <c>RewriteFileGroup</c>.</summary>
/// <param name="Info">Where the group sits in the plan.</param>
/// <param name="Tasks">The files, each with every delete file that applies to it.</param>
/// <param name="OutputSpecId">The partition spec the new files are written under.</param>
/// <param name="InputFilesSizeInBytes">The files' total size.</param>
/// <param name="ExpectedOutputFiles">How many files Java's planner expects the group to write.</param>
/// <param name="MaxOutputFileSize">The size at which a new file is closed: the target size plus half the way to the
/// maximum size.</param>
/// <param name="InputSplitSize">The split size Java's runner reads the group with; EngineeredWood reads whole
/// files, so it is only reported.</param>
public sealed record RewriteFileGroup(
    FileGroupInfo Info,
    IReadOnlyList<FileScanTask> Tasks,
    int OutputSpecId,
    long InputFilesSizeInBytes,
    int ExpectedOutputFiles,
    long MaxOutputFileSize,
    long InputSplitSize)
{
    /// <summary>The deletion vectors of the group's files, which the commit removes with them (Java's
    /// <c>danglingDVs</c>). Position-delete and equality-delete files stay in the table.</summary>
    public IReadOnlyList<ScanDeleteFile> DeletionVectors { get; } =
        Tasks.SelectMany(t => t.Deletes).Where(d => d.File.FileFormat == FileFormat.Puffin).ToList();
}

/// <summary>What <see cref="RewriteDataFiles.PlanAsync"/> finds to rewrite.</summary>
/// <param name="Table">The table as loaded to plan.</param>
/// <param name="StartingSnapshotId">The snapshot planned (the branch's head), or null for a table with none. The
/// rewrite's commits validate from it.</param>
/// <param name="Groups">The groups, in the order they are rewritten.</param>
public sealed record RewriteDataFilesPlan(Table Table, long? StartingSnapshotId, IReadOnlyList<RewriteFileGroup> Groups);

/// <summary>A committed group's counts, as Iceberg Java's <c>FileGroupRewriteResult</c>.</summary>
/// <param name="Info">The group.</param>
/// <param name="RewrittenDataFilesCount">The data files it replaced.</param>
/// <param name="AddedDataFilesCount">The data files it wrote.</param>
/// <param name="RewrittenBytesCount">The replaced files' total size.</param>
/// <param name="RemovedDeleteFilesCount">The deletion vectors removed with the replaced files.</param>
public sealed record FileGroupRewriteResult(
    FileGroupInfo Info, int RewrittenDataFilesCount, int AddedDataFilesCount, long RewrittenBytesCount,
    int RemovedDeleteFilesCount);

/// <summary>A group that was not committed, with partial progress: its rewrite failed, or the commit holding it did.
/// As Iceberg Java's <c>FileGroupFailureResult</c>, plus the error.</summary>
/// <param name="Info">The group.</param>
/// <param name="DataFilesCount">The data files it would have replaced.</param>
/// <param name="Error">Why.</param>
public sealed record FileGroupFailureResult(FileGroupInfo Info, int DataFilesCount, Exception Error);

/// <summary>What <see cref="RewriteDataFiles.ExecuteAsync"/> did, as Iceberg Java's <c>RewriteDataFiles.Result</c>.</summary>
/// <param name="Table">The table after the last commit; the table as planned when nothing was committed.</param>
/// <param name="SnapshotIds">The snapshots committed, in commit order: one without partial progress, one per batch
/// with it, none when nothing was rewritten; then the one removing dangling delete files, if any.</param>
/// <param name="RewriteResults">The groups committed.</param>
/// <param name="RewriteFailures">The groups not committed (only with partial progress; without it a failure
/// throws).</param>
public sealed record RewriteDataFilesResult(
    Table Table,
    IReadOnlyList<long> SnapshotIds,
    IReadOnlyList<FileGroupRewriteResult> RewriteResults,
    IReadOnlyList<FileGroupFailureResult> RewriteFailures)
{
    /// <summary>The data files replaced.</summary>
    public int RewrittenDataFilesCount => RewriteResults.Sum(r => r.RewrittenDataFilesCount);

    /// <summary>The data files written.</summary>
    public int AddedDataFilesCount => RewriteResults.Sum(r => r.AddedDataFilesCount);

    /// <summary>The replaced files' total size.</summary>
    public long RewrittenBytesCount => RewriteResults.Sum(r => r.RewrittenBytesCount);

    /// <summary>The delete files removed: the deletion vectors of the files rewritten, and, with
    /// <see cref="RewriteDataFiles.RemoveDanglingDeletes"/>, the dangling delete files, as Java counts them.</summary>
    public int RemovedDeleteFilesCount =>
        RewriteResults.Sum(r => r.RemovedDeleteFilesCount) + RemovedDanglingDeleteFiles.Count;

    /// <summary>The dangling delete files removed after the rewrite (<see cref="RewriteDataFiles.RemoveDanglingDeletes"/>),
    /// in the order the branch head's manifests list them.</summary>
    public IReadOnlyList<DataFile> RemovedDanglingDeleteFiles { get; init; } = [];

    /// <summary>The <c>replace</c> snapshot that removed <see cref="RemovedDanglingDeleteFiles"/>, also last in
    /// <see cref="SnapshotIds"/>; null when none was committed.</summary>
    public long? DanglingDeletesSnapshotId { get; init; }

    /// <summary>Why removing the dangling delete files failed, after the rewrite committed a snapshot; null when it
    /// did not fail or did not run. Java throws it instead. When the rewrite committed nothing, the failure is thrown,
    /// as in Java.</summary>
    public Exception? DanglingDeletesError { get; init; }

    /// <summary>The data files of the groups not committed.</summary>
    public int FailedDataFilesCount => RewriteFailures.Sum(r => r.DataFilesCount);
}
