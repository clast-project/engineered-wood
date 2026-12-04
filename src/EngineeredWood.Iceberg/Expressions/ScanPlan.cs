// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Expressions;

/// <summary>
/// What <see cref="TableScan.PlanFilesAsync"/> returns: one task per data file that may hold a matching row,
/// with the schema the scan read and the scan's metrics.
/// </summary>
/// <param name="Snapshot">The snapshot planned, or <see langword="null"/> for a table with none.</param>
/// <param name="Schema">
/// The schema the filter was bound to and the files' bounds were read with: the snapshot's when the scan
/// time-travels to a snapshot id, a timestamp or a tag, and the table's current schema otherwise (including a
/// branch), as Iceberg Java chooses it.
/// </param>
/// <param name="Tasks">The tasks, one per data file, in manifest order.</param>
/// <param name="Metrics">The counts Iceberg Java's scan report carries.</param>
public sealed record ScanPlan(Snapshot? Snapshot, Schema Schema, IReadOnlyList<FileScanTask> Tasks, ScanMetrics Metrics);

/// <summary>A data file to read, with the delete files that apply to it.</summary>
/// <param name="File">The data file.</param>
/// <param name="SpecId">The partition spec the data file was written with.</param>
/// <param name="DataSequenceNumber">
/// The data file's data sequence number, after inheritance; also its rows' <c>_last_updated_sequence_number</c>
/// where the file does not store one.
/// </param>
/// <param name="FirstRowId">
/// The row id of the file's first row (v3), after inheritance: a row's <c>_row_id</c> is this plus its position,
/// where the file does not store one. <see langword="null"/> before row lineage.
/// </param>
/// <param name="Deletes">
/// The delete files that apply to the data file: its equality deletes, then its deletion vector or else its
/// position deletes. Every row they delete must be left out of the file's rows.
/// </param>
/// <param name="Residual">
/// The part of the scan's filter that the file's rows must still be checked against. Its column references are
/// paths into <see cref="ScanPlan.Schema"/> (<see cref="UnboundReference"/>s, which the planner checked bind
/// exactly), so a row evaluator such as <c>ArrowRowEvaluator</c> resolves them against rows read with that schema,
/// fields of structs included. A reference the caller bound (<see cref="BoundReference"/>) is kept as written, and must
/// be resolved by its field id, deriving the field's path from the id: the planner checked that its name is the
/// field's full name, but a full name need not be unique (a top-level <c>s.x</c> beside struct <c>s</c>'s field
/// <c>x</c>), so the name alone can name the wrong column. A leaf the file's partition proves becomes <c>true</c> (every row of the
/// partition matches it) or <c>false</c> (none does), with NOTs pushed down to the leaves first, as Iceberg
/// Java's <c>ResidualEvaluator</c> simplifies it; a filter the partition proves nothing about is the scan's
/// filter itself. Column metrics never simplify it.
/// </param>
public sealed record FileScanTask(
    DataFile File,
    int SpecId,
    long DataSequenceNumber,
    long? FirstRowId,
    IReadOnlyList<ScanDeleteFile> Deletes,
    Predicate Residual);

/// <summary>A delete file attached to a <see cref="FileScanTask"/>.</summary>
/// <param name="File">
/// The delete file. A deletion vector is a blob inside it: read <see cref="DataFile.ContentSizeInBytes"/> bytes
/// at <see cref="DataFile.ContentOffset"/>.
/// </param>
/// <param name="SpecId">The partition spec the delete file was written with.</param>
/// <param name="DataSequenceNumber">The delete file's data sequence number, after inheritance.</param>
public sealed record ScanDeleteFile(DataFile File, int SpecId, long DataSequenceNumber);

/// <summary>
/// A scan's counters, named as Iceberg Java's scan report names them (<c>ScanMetricsResult</c>).
/// </summary>
public sealed record ScanMetrics
{
    /// <summary>Data manifests the snapshot lists (<c>total-data-manifests</c>).</summary>
    public int TotalDataManifests { get; init; }

    /// <summary>Data manifests read (<c>scanned-data-manifests</c>).</summary>
    public int ScannedDataManifests { get; init; }

    /// <summary>Data manifests not read: holding no live file, or pruned (<c>skipped-data-manifests</c>).</summary>
    public int SkippedDataManifests { get; init; }

    /// <summary>Delete manifests the snapshot lists (<c>total-delete-manifests</c>).</summary>
    public int TotalDeleteManifests { get; init; }

    /// <summary>Delete manifests read (<c>scanned-delete-manifests</c>).</summary>
    public int ScannedDeleteManifests { get; init; }

    /// <summary>Delete manifests not read (<c>skipped-delete-manifests</c>).</summary>
    public int SkippedDeleteManifests { get; init; }

    /// <summary>Tasks planned (<c>result-data-files</c>).</summary>
    public int ResultDataFiles { get; init; }

    /// <summary>Live data files of manifests read, but pruned (<c>skipped-data-files</c>).</summary>
    public int SkippedDataFiles { get; init; }

    /// <summary>The planned data files' total size (<c>total-file-size-in-bytes</c>).</summary>
    public long TotalFileSizeInBytes { get; init; }

    /// <summary>
    /// Delete files attached to tasks, counting a delete once per task it is attached to
    /// (<c>result-delete-files</c>).
    /// </summary>
    public int ResultDeleteFiles { get; init; }

    /// <summary>Live delete files of delete manifests read, but not indexed (<c>skipped-delete-files</c>).</summary>
    public int SkippedDeleteFiles { get; init; }

    /// <summary>
    /// The attached deletes' total size, counted as <see cref="ResultDeleteFiles"/> counts them; a deletion
    /// vector counts its blob (<c>total-delete-file-size-in-bytes</c>).
    /// </summary>
    public long TotalDeleteFileSizeInBytes { get; init; }

    /// <summary>Delete files in the delete index (<c>indexed-delete-files</c>).</summary>
    public int IndexedDeleteFiles { get; init; }

    /// <summary>Indexed equality-delete files (<c>equality-delete-files</c>).</summary>
    public int EqualityDeleteFiles { get; init; }

    /// <summary>Indexed position-delete files other than deletion vectors (<c>positional-delete-files</c>).</summary>
    public int PositionalDeleteFiles { get; init; }

    /// <summary>Indexed deletion vectors (<c>dvs</c>).</summary>
    public int DeletionVectors { get; init; }
}
