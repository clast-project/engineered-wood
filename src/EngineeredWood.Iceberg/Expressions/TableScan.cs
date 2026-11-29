// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Expressions;

/// <summary>
/// Plans a scan of a table: the data files that may hold a row matching a filter, each with the delete files
/// that apply to it (see <see cref="FileScanTask"/>).
/// </summary>
/// <remarks>
/// <para>The scan reads the current snapshot, or the one chosen with <see cref="UseSnapshot"/>,
/// <see cref="UseRef"/> or <see cref="AsOfTime"/> (at most one of them). The filter is bound to the scan's
/// schema, which Iceberg Java chooses and so does this: the snapshot's own schema for a snapshot id, a
/// timestamp or a tag; the table's current schema for the current snapshot or a branch. Binding is by path and
/// case-sensitive, and a column the schema does not have is refused with
/// <see cref="UnboundReferenceException"/>, as Java refuses it, rather than ignored.</para>
/// <para>Data files are pruned by their column metrics. Delete files are matched to data files by sequence
/// number, partition and referenced data file, with a deletion vector replacing a file's position deletes.</para>
/// </remarks>
public sealed class TableScan
{
    private readonly TableMetadata _metadata;
    private readonly ITableFileSystem _fs;
    private Predicate _filter = EngineeredWood.Expressions.Expressions.True;
    private Snapshot? _snapshot;
    private Schema? _schema;
    private bool _snapshotChosen;

    /// <summary>
    /// Initializes a new scan of <paramref name="metadata"/>, reading its manifest lists and manifests from the
    /// absolute locations it names through <paramref name="resolver"/>.
    /// </summary>
    public TableScan(TableMetadata metadata, StorageResolver resolver)
    {
        _metadata = metadata;
        _fs = new LocationFileSystem(resolver);
    }

    /// <summary>Adds a filter. Several filters are ANDed together.</summary>
    public TableScan Filter(Predicate filter)
    {
        _filter = _filter is TruePredicate
            ? filter
            : EngineeredWood.Expressions.Expressions.And(_filter, filter);
        return this;
    }

    /// <summary>Scans the snapshot with id <paramref name="snapshotId"/>, with that snapshot's schema.</summary>
    /// <exception cref="ArgumentException">The table has no such snapshot.</exception>
    /// <exception cref="InvalidOperationException">The scan's snapshot was already chosen.</exception>
    public TableScan UseSnapshot(long snapshotId)
    {
        ThrowIfChosen();
        var snapshot = _metadata.Snapshots.FirstOrDefault(s => s.SnapshotId == snapshotId)
            ?? throw new ArgumentException($"Snapshot not found: {snapshotId}", nameof(snapshotId));
        return Choose(snapshot, SchemaOf(snapshot));
    }

    /// <summary>
    /// Scans the snapshot a branch or tag points to: with the snapshot's schema for a tag, and the table's current
    /// schema for a branch, whose schema is the table's. <c>main</c> is the current snapshot.
    /// </summary>
    /// <exception cref="ArgumentException">The table has no such ref.</exception>
    /// <exception cref="InvalidOperationException">The scan's snapshot was already chosen.</exception>
    public TableScan UseRef(string name)
    {
        ThrowIfChosen();
        if (name == SnapshotRefs.MainBranch)
            return Choose(_metadata.CurrentSnapshotOrNull(), CurrentSchema());
        if (!_metadata.Refs.TryGetValue(name, out var reference))
            throw new ArgumentException($"Ref not found: {name}", nameof(name));
        var snapshot = _metadata.Snapshots.FirstOrDefault(s => s.SnapshotId == reference.SnapshotId)
            ?? throw new InvalidDataException(
                $"Ref '{name}' of table {_metadata.TableUuid} names snapshot {reference.SnapshotId}, which its metadata does not hold.");
        return Choose(snapshot, reference.Type == SnapshotRefType.Branch ? CurrentSchema() : SchemaOf(snapshot));
    }

    /// <summary>
    /// Scans the latest snapshot committed at or before <paramref name="timestampMs"/> (milliseconds from the
    /// epoch), with that snapshot's schema.
    /// </summary>
    /// <exception cref="ArgumentException">No snapshot was committed by then.</exception>
    /// <exception cref="InvalidOperationException">The scan's snapshot was already chosen.</exception>
    public TableScan AsOfTime(long timestampMs)
    {
        ThrowIfChosen();
        long id = TimeTravel.AsOfTimestamp(_metadata, timestampMs).CurrentSnapshotId!.Value;
        return UseSnapshot(id);
    }

    /// <summary>
    /// Plans the scan: reads the snapshot's manifests, prunes data files by the filter, and attaches to each
    /// remaining data file the delete files that apply to it.
    /// </summary>
    /// <exception cref="UnboundReferenceException">The filter names a column the scan's schema does not have.</exception>
    /// <exception cref="FileNotFoundException">The snapshot references a manifest list or manifest that is missing.</exception>
    /// <exception cref="InvalidDataException">The table's metadata is inconsistent, for example two deletion
    /// vectors for one data file.</exception>
    /// <exception cref="UnsupportedTableFeatureException">The table or snapshot is encrypted.</exception>
    public async ValueTask<ScanPlan> PlanFilesAsync(CancellationToken ct = default)
    {
        var snapshot = _snapshotChosen ? _snapshot : _metadata.CurrentSnapshotOrNull();
        var schema = _schema ?? CurrentSchema();
        _metadata.ThrowIfDataInaccessible(snapshot);

        var scanSchema = new ScanSchema(schema);
        var filter = scanSchema.Bind(_filter);
        if (snapshot is null)
            return new ScanPlan(null, schema, [], new ScanMetrics());

        var deletes = new DeleteIndex(id => _metadata.PartitionSpecs.FirstOrDefault(s => s.SpecId == id));
        var dataFiles = new List<TrackedFile>();
        var counts = new ManifestCounts();

        var root = new ManifestListNode(_fs, _metadata, snapshot, scanSchema);
        await VisitChildrenAsync(root, counts, dataFiles, deletes, ct).ConfigureAwait(false);

        var tasks = new List<FileScanTask>(dataFiles.Count);
        int skippedDataFiles = 0, resultDeleteFiles = 0;
        long totalFileSize = 0, totalDeleteFileSize = 0;
        foreach (var data in dataFiles)
        {
            if (filter is not TruePredicate
                && StatisticsEvaluator.Evaluate(filter, data.File, scanSchema.Accessor) == FilterResult.AlwaysFalse)
            {
                skippedDataFiles++;
                continue;
            }

            var attached = deletes.For(data);
            tasks.Add(new FileScanTask(
                data.File, data.SpecId, data.DataSequenceNumber, data.File.FirstRowId,
                attached.Select(d => new ScanDeleteFile(d.File, d.SpecId, d.DataSequenceNumber)).ToList(),
                filter));
            totalFileSize += data.File.FileSizeInBytes;
            resultDeleteFiles += attached.Count;
            foreach (var d in attached)
                totalDeleteFileSize += d.File.FileFormat == FileFormat.Puffin && d.File.ContentSizeInBytes is { } blob
                    ? blob
                    : d.File.FileSizeInBytes;
        }

        var metrics = new ScanMetrics
        {
            TotalDataManifests = counts.TotalData,
            ScannedDataManifests = counts.ScannedData,
            SkippedDataManifests = counts.TotalData - counts.ScannedData,
            TotalDeleteManifests = counts.TotalDelete,
            ScannedDeleteManifests = counts.ScannedDelete,
            SkippedDeleteManifests = counts.TotalDelete - counts.ScannedDelete,
            ResultDataFiles = tasks.Count,
            SkippedDataFiles = skippedDataFiles,
            TotalFileSizeInBytes = totalFileSize,
            ResultDeleteFiles = resultDeleteFiles,
            SkippedDeleteFiles = 0,
            TotalDeleteFileSizeInBytes = totalDeleteFileSize,
            IndexedDeleteFiles = deletes.Count,
            EqualityDeleteFiles = deletes.EqualityDeleteFiles,
            PositionalDeleteFiles = deletes.PositionDeleteFiles,
            DeletionVectors = deletes.DeletionVectors,
        };
        return new ScanPlan(snapshot, schema, tasks, metrics);
    }

    /// <summary>
    /// Reads <paramref name="node"/> and every node below it, collecting live data files and indexing live delete
    /// files. The node itself is not counted; every node below it is a manifest of the scan report.
    /// </summary>
    private static async ValueTask VisitChildrenAsync(
        IContentNode node, ManifestCounts counts, List<TrackedFile> dataFiles, DeleteIndex deletes, CancellationToken ct)
    {
        var contents = await node.LoadAsync(ct).ConfigureAwait(false);
        Collect(contents.Files, dataFiles, deletes);
        foreach (var child in contents.Children)
        {
            bool isData = child.Content == ManifestContent.Data;
            if (isData)
                counts.TotalData++;
            else
                counts.TotalDelete++;
            if (!child.MayHaveLiveFiles)
                continue;
            if (isData)
                counts.ScannedData++;
            else
                counts.ScannedDelete++;
            await VisitChildrenAsync(child, counts, dataFiles, deletes, ct).ConfigureAwait(false);
        }
    }

    private static void Collect(IReadOnlyList<TrackedFile> files, List<TrackedFile> dataFiles, DeleteIndex deletes)
    {
        foreach (var file in files)
        {
            if (file.File.Content == FileContent.Data)
                dataFiles.Add(file);
            else
                deletes.Add(file);
        }
    }

    private TableScan Choose(Snapshot? snapshot, Schema schema)
    {
        _snapshot = snapshot;
        _schema = schema;
        _snapshotChosen = true;
        return this;
    }

    private void ThrowIfChosen()
    {
        if (_snapshotChosen)
            throw new InvalidOperationException(
                $"The scan's snapshot is already chosen ({_snapshot?.SnapshotId.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "none"}).");
    }

    private Schema CurrentSchema() =>
        _metadata.Schemas.FirstOrDefault(s => s.SchemaId == _metadata.CurrentSchemaId)
        ?? throw new InvalidDataException(
            $"Table {_metadata.TableUuid}'s current-schema-id {_metadata.CurrentSchemaId} names no schema in its metadata.");

    /// <summary>The schema a snapshot was written with, or the current one for a snapshot that records none.</summary>
    private Schema SchemaOf(Snapshot snapshot)
    {
        if (snapshot.SchemaId is not { } id)
            return CurrentSchema();
        return _metadata.Schemas.FirstOrDefault(s => s.SchemaId == id)
            ?? throw new InvalidDataException(
                $"Snapshot {snapshot.SnapshotId} of table {_metadata.TableUuid} names schema {id}, which its metadata does not hold.");
    }

    private sealed class ManifestCounts
    {
        public int TotalData, ScannedData, TotalDelete, ScannedDelete;
    }
}
