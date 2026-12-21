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
/// <para>Manifests of both kinds are pruned by their partition summaries, and data and delete files by their
/// partition tuples and column metrics, the filter projected onto each partition spec as Java projects it. An
/// equality delete's metrics are used for its key columns only: it deletes every row with one of its keys,
/// whatever the row's other columns hold. Each task's residual is the filter with what its partition proves
/// taken out. Delete files are matched to data files by sequence number, partition and referenced data file,
/// with a deletion vector replacing a file's position deletes, and an equality delete left off a data file
/// whose key ranges it cannot overlap.</para>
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
    /// <param name="filter">The rows to keep. A column is named by its path, case-sensitively, or by its field id
    /// (<see cref="Expressions.Ref(int, string)"/>), whose name must then be the field's full name.</param>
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
    /// <exception cref="UnboundReferenceException">The filter names a column or field id the scan's schema does not have.</exception>
    /// <exception cref="ArgumentException">The filter names a field id with a name that is not the field's.</exception>
    /// <exception cref="FileNotFoundException">The snapshot references a manifest list or manifest that is missing.</exception>
    /// <exception cref="InvalidDataException">The table's metadata is inconsistent, for example two deletion
    /// vectors for one data file.</exception>
    /// <exception cref="UnsupportedTableFeatureException">The table or snapshot is encrypted.</exception>
    public async ValueTask<ScanPlan> PlanFilesAsync(CancellationToken ct = default)
    {
        var snapshot = _snapshotChosen ? _snapshot : _metadata.CurrentSnapshotOrNull();
        var schema = _schema ?? CurrentSchema();
        _metadata.ThrowIfDataInaccessible(snapshot);

        // The filter bound by field id is for pruning only: its references carry the names the statistics
        // accessor keys on, which are not column paths. A task's residual is the filter as the caller wrote it,
        // whose references bound exactly (by path, case-sensitively), so a row evaluator resolves them against the
        // scan schema's columns, nested ones included.
        //
        // The filter's clock words (CAST('now' AS TIMESTAMP) and the like) are read here, once for the plan (#1117), as
        // Spark resolves them once per query. Pruning never folds a cast, so it is unaffected; but every task's
        // residual is evaluated per batch, and the row evaluator folds an unresolved word on each evaluation, so the
        // rows of different batches and files would be compared with different instants. Resolved, the residuals all
        // carry this one, however many reader calls read the plan's tasks.
        var requested = SparkClockWords.Resolve(_filter, OperationClock.Now);
        var scanSchema = new ScanSchema(schema);
        var filter = scanSchema.Bind(requested);
        if (snapshot is null)
            return new ScanPlan(null, schema, [], new ScanMetrics());

        // Data files are pruned as each manifest is read, so only the survivors are held until the delete index
        // is complete; deletes are attached after that.
        PartitionSpec? Spec(int id) => _metadata.PartitionSpecs.FirstOrDefault(s => s.SpecId == id);
        var partitions = filter is TruePredicate
            ? null
            : new PartitionFilter(schema, requested, filter, scanSchema.Bind, Spec);
        var walk = new Walk(filter, scanSchema.Accessor, partitions, new DeleteIndex(Spec, FieldLookup(_metadata.Schemas)));
        await VisitChildrenAsync(new ManifestListNode(_fs, _metadata, snapshot, scanSchema), walk, ct).ConfigureAwait(false);
        var deletes = walk.Deletes;

        var tasks = new List<FileScanTask>(walk.DataFiles.Count);
        int resultDeleteFiles = 0;
        long totalFileSize = 0, totalDeleteFileSize = 0;
        foreach (var data in walk.DataFiles)
        {
            var attached = deletes.For(data);
            tasks.Add(new FileScanTask(
                data.File, data.SpecId, data.DataSequenceNumber, data.File.FirstRowId,
                attached.Select(d => new ScanDeleteFile(d.File, d.SpecId, d.DataSequenceNumber)).ToList(),
                partitions?.Residual(data) ?? requested));
            totalFileSize += data.File.FileSizeInBytes;
            resultDeleteFiles += attached.Count;
            foreach (var d in attached)
                totalDeleteFileSize += d.File.FileFormat == FileFormat.Puffin && d.File.ContentSizeInBytes is { } blob
                    ? blob
                    : d.File.FileSizeInBytes;
        }

        var metrics = new ScanMetrics
        {
            TotalDataManifests = walk.TotalData,
            ScannedDataManifests = walk.ScannedData,
            SkippedDataManifests = walk.TotalData - walk.ScannedData,
            TotalDeleteManifests = walk.TotalDelete,
            ScannedDeleteManifests = walk.ScannedDelete,
            SkippedDeleteManifests = walk.TotalDelete - walk.ScannedDelete,
            ResultDataFiles = tasks.Count,
            SkippedDataFiles = walk.SkippedDataFiles,
            TotalFileSizeInBytes = totalFileSize,
            ResultDeleteFiles = resultDeleteFiles,
            SkippedDeleteFiles = walk.SkippedDeleteFiles,
            TotalDeleteFileSizeInBytes = totalDeleteFileSize,
            IndexedDeleteFiles = deletes.Count,
            EqualityDeleteFiles = deletes.EqualityDeleteFiles,
            PositionalDeleteFiles = deletes.PositionDeleteFiles,
            DeletionVectors = deletes.DeletionVectors,
        };
        return new ScanPlan(snapshot, schema, tasks, metrics);
    }

    /// <summary>
    /// Every live delete file of the scan's snapshot, indexed, with nothing pruned: the scan's filter is ignored and
    /// no data manifest is read. A filtered plan may leave off a delete file whose metrics show it deletes no row the
    /// filter matches, which is sound for reading but not for a writer that must carry every earlier delete of a file
    /// forward. Null when the table has no snapshot.
    /// </summary>
    internal async ValueTask<DeleteIndex?> PlanDeletesAsync(CancellationToken ct = default)
    {
        var snapshot = _snapshotChosen ? _snapshot : _metadata.CurrentSnapshotOrNull();
        _metadata.ThrowIfDataInaccessible(snapshot);
        if (snapshot is null)
            return null;
        PartitionSpec? Spec(int id) => _metadata.PartitionSpecs.FirstOrDefault(s => s.SpecId == id);
        var scanSchema = new ScanSchema(_schema ?? CurrentSchema());
        var walk = new Walk(TruePredicate.Instance, scanSchema.Accessor, null, new DeleteIndex(Spec, FieldLookup(_metadata.Schemas)))
        {
            DeletesOnly = true,
        };
        await VisitChildrenAsync(new ManifestListNode(_fs, _metadata, snapshot, scanSchema), walk, ct).ConfigureAwait(false);
        return walk.Deletes;
    }

    /// <summary>
    /// The live delete files of the scan's snapshot that apply to none of its live data files, in the order its
    /// manifests list them, as Iceberg Java 1.12's <c>RemoveDanglingDeleteFilesAction.findDanglingDeletes</c> finds
    /// them: every data file is planned, with the scan's filter ignored, and a delete file the plan attaches to no data
    /// file is dangling. Delete files are told apart by location, content offset and content size, so each deletion
    /// vector in a Puffin file is judged on its own. Empty when the table has no snapshot.
    /// </summary>
    internal async ValueTask<IReadOnlyList<TrackedFile>> PlanDanglingDeletesAsync(CancellationToken ct = default)
    {
        var snapshot = _snapshotChosen ? _snapshot : _metadata.CurrentSnapshotOrNull();
        _metadata.ThrowIfDataInaccessible(snapshot);
        if (snapshot is null)
            return [];
        PartitionSpec? Spec(int id) => _metadata.PartitionSpecs.FirstOrDefault(s => s.SpecId == id);
        var scanSchema = new ScanSchema(_schema ?? CurrentSchema());
        var walk = new Walk(TruePredicate.Instance, scanSchema.Accessor, null, new DeleteIndex(Spec, FieldLookup(_metadata.Schemas)));
        await VisitChildrenAsync(new ManifestListNode(_fs, _metadata, snapshot, scanSchema), walk, ct).ConfigureAwait(false);
        var deletes = walk.Deletes;
        if (deletes.Count == 0)
            return [];

        var attached = new HashSet<(string, long?, long?)>();
        foreach (var data in walk.DataFiles)
        {
            foreach (var d in deletes.For(data))
                attached.Add(DeleteFileKey(d.File));
        }
        return deletes.Files.Where(d => !attached.Contains(DeleteFileKey(d.File))).ToList();

        static (string, long?, long?) DeleteFileKey(DataFile file) =>
            (file.FilePath, file.ContentOffset, file.ContentSizeInBytes);
    }

    /// <summary>
    /// Reads <paramref name="node"/> and every node below it: keeps the live data files the filter may match,
    /// and indexes the live delete files. The node itself is not counted; every node below it is a manifest of
    /// the scan report.
    /// </summary>
    private static async ValueTask VisitChildrenAsync(IContentNode node, Walk walk, CancellationToken ct)
    {
        var contents = await node.LoadAsync(ct).ConfigureAwait(false);
        foreach (var file in contents.Files)
            walk.Add(file);
        foreach (var child in contents.Children)
        {
            bool isData = child.Content == ManifestContent.Data;
            if (isData)
                walk.TotalData++;
            else
                walk.TotalDelete++;
            if (!child.MayHaveLiveFiles || (isData && walk.DeletesOnly))
                continue;
            if (child is ManifestNode manifest && walk.Partitions?.MayMatch(manifest.Entry) == false)
                continue;
            if (isData)
                walk.ScannedData++;
            else
                walk.ScannedDelete++;
            await VisitChildrenAsync(child, walk, ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The metrics a delete file is pruned by. A position delete is pruned by all of its own metrics: any
    /// deleted-row values it stores belong to the rows at its positions. An equality delete is pruned by the
    /// metrics of its key columns only. It may also store other columns of the deleted rows, but it deletes
    /// every row that has one of its keys, whatever those columns hold. Java prunes by the other columns too,
    /// which is unsound; this does not. The raw bound maps are filtered too: a variant column's path bounds are read
    /// from them (#1253 review).
    /// </summary>
    internal static DataFile DeleteMetrics(DataFile delete)
    {
        if (delete.Content != FileContent.EqualityDeletes)
            return delete;
        var keys = delete.EqualityIds is { } ids ? new HashSet<int>(ids) : [];
        return delete with
        {
            ValueCounts = Keys(delete.ValueCounts, keys),
            NullValueCounts = Keys(delete.NullValueCounts, keys),
            NanValueCounts = Keys(delete.NanValueCounts, keys),
            ColumnLowerBounds = Keys(delete.ColumnLowerBounds, keys),
            ColumnUpperBounds = Keys(delete.ColumnUpperBounds, keys),
            LowerBounds = Keys(delete.LowerBounds, keys),
            UpperBounds = Keys(delete.UpperBounds, keys),
        };
    }

    private static Dictionary<int, T>? Keys<T>(IReadOnlyDictionary<int, T>? metrics, HashSet<int> keys) =>
        metrics?.Where(kv => keys.Contains(kv.Key)).ToDictionary(kv => kv.Key, kv => kv.Value);

    /// <summary>
    /// The table's fields by id, each from the newest schema that has it (see <see cref="DeleteIndex"/>), reached
    /// through structs only. A field is required only if every struct enclosing it is too: a null parent makes a
    /// required child null, so its key is null for that row (Java looks at the field's own flag only).
    /// </summary>
    internal static Func<int, NestedField?> FieldLookup(IEnumerable<Schema> schemas)
    {
        var ordered = schemas.OrderByDescending(s => s.SchemaId).ToList();
        var cache = new Dictionary<int, NestedField?>();
        return id =>
        {
            if (!cache.TryGetValue(id, out var field))
            {
                field = ordered.Select(s => Find(s.Fields, id, parentsRequired: true)).FirstOrDefault(f => f is not null);
                cache[id] = field;
            }
            return field;
        };

        static NestedField? Find(IReadOnlyList<NestedField> fields, int id, bool parentsRequired)
        {
            foreach (var f in fields)
            {
                if (f.Id == id)
                    return parentsRequired || !f.IsRequired ? f : f with { IsRequired = false };
                if (f.Type is StructType s && Find(s.Fields, id, parentsRequired && f.IsRequired) is { } nested)
                    return nested;
            }
            return null;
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

    /// <summary>What a walk of the metadata tree collects, and its counts.</summary>
    private sealed class Walk(
        Predicate filter, IcebergStatisticsAccessor accessor, PartitionFilter? partitions, DeleteIndex deletes)
    {
        public int TotalData, ScannedData, TotalDelete, ScannedDelete, SkippedDataFiles, SkippedDeleteFiles;

        public List<TrackedFile> DataFiles { get; } = [];

        public DeleteIndex Deletes => deletes;

        public PartitionFilter? Partitions => partitions;

        /// <summary>Whether only delete files are collected: data manifests are not read, and data files are ignored.</summary>
        public bool DeletesOnly { get; init; }

        public void Add(TrackedFile file)
        {
            bool isData = file.File.Content == FileContent.Data;
            if (isData && DeletesOnly)
                return;
            if (partitions?.MayMatch(file) == false
                || (filter is not TruePredicate
                    && StatisticsEvaluator.Evaluate(filter, isData ? file.File : DeleteMetrics(file.File), accessor)
                        == FilterResult.AlwaysFalse))
            {
                if (isData)
                    SkippedDataFiles++;
                else
                    SkippedDeleteFiles++;
            }
            else if (isData)
                DataFiles.Add(file);
            else
                deletes.Add(file);
        }
    }
}
