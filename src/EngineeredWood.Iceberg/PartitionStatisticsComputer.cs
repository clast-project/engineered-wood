// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Computes a snapshot's partition statistics from its manifests, as Iceberg Java 1.12's
/// <c>PartitionStatsHandler</c> does: in full, or incrementally from the statistics of an ancestor.</para>
/// <para><b>Full</b> reads every manifest of the snapshot. A live entry (added or existing) adds its file to the row of
/// its spec and partition; a deleted entry adds nothing, but still creates the row and dates it.</para>
/// <para><b>Incremental</b> starts from an ancestor's rows and reads only the manifests the snapshots after it added:
/// an added entry adds its file, a deleted entry subtracts it, and an existing entry (already counted) is skipped. Its
/// rows keep a partition whose files are all gone, with zero counts, where a full compute drops it once no manifest
/// lists those files: Java's two modes differ in the same way.</para>
/// <para>Every entry dates its row with its own snapshot (the one that added or deleted the file), when that snapshot
/// is still in the table: the row keeps the latest timestamp, the first one seen on a tie.</para>
/// </summary>
internal sealed class PartitionStatisticsComputer
{
    private readonly ITableFileSystem _fs;
    private readonly TableMetadata _metadata;
    private readonly StructType _partitionType;
    private readonly Dictionary<long, Snapshot> _snapshots;

    public PartitionStatisticsComputer(ITableFileSystem fs, TableMetadata metadata, StructType partitionType)
    {
        _fs = fs;
        _metadata = metadata;
        _partitionType = partitionType;
        _snapshots = metadata.Snapshots.ToDictionary(s => s.SnapshotId);
    }

    /// <summary>The rows of <paramref name="snapshot"/>, from all its manifests.</summary>
    public async ValueTask<List<PartitionStatistics>> ComputeFullAsync(Snapshot snapshot, CancellationToken ct)
    {
        var rows = new Dictionary<(int, PartitionData), Row>();
        var manifests = await ManifestIO.ReadSnapshotManifestListAsync(_fs, _metadata, snapshot, ct).ConfigureAwait(false);
        foreach (var manifest in manifests)
            await CollectAsync(rows, snapshot, manifest, incremental: false, ct).ConfigureAwait(false);
        return Sorted(rows.Values);
    }

    /// <summary>
    /// The rows of <paramref name="snapshot"/>, from <paramref name="baseRows"/> (the rows of its ancestor
    /// <paramref name="baseSnapshotId"/>) and the manifests the snapshots after that ancestor added.
    /// </summary>
    public async ValueTask<List<PartitionStatistics>> ComputeIncrementalAsync(
        Snapshot snapshot, long baseSnapshotId, IReadOnlyList<PartitionStatistics> baseRows, CancellationToken ct)
    {
        var rows = new Dictionary<(int, PartitionData), Row>();
        foreach (var stats in baseRows)
        {
            var key = (stats.SpecId, stats.Partition);
            if (rows.TryGetValue(key, out var existing))
                existing.Append(Row.From(stats));
            else
                rows[key] = Row.From(stats);
        }

        var diff = new Dictionary<(int, PartitionData), Row>();
        foreach (var between in AncestorsBetween(snapshot.SnapshotId, baseSnapshotId))
        {
            var manifests = await ManifestIO.ReadSnapshotManifestListAsync(_fs, _metadata, between, ct).ConfigureAwait(false);
            foreach (var manifest in manifests.Where(m => m.AddedSnapshotId == between.SnapshotId))
                await CollectAsync(diff, between, manifest, incremental: true, ct).ConfigureAwait(false);
        }

        foreach (var pair in diff)
        {
            if (rows.TryGetValue(pair.Key, out var existing))
                existing.Append(pair.Value);
            else
                rows[pair.Key] = pair.Value;
        }
        return Sorted(rows.Values);
    }

    /// <summary>
    /// The partition-statistics file of the nearest ancestor of <paramref name="snapshotId"/> (itself included) that
    /// has one, as Java's <c>latestStatsFile</c> finds it, or null.
    /// </summary>
    public static PartitionStatisticsFile? LatestStatisticsFile(TableMetadata metadata, long snapshotId)
    {
        if (metadata.PartitionStatistics is not { Count: > 0 } files)
            return null;
        var bySnapshot = new Dictionary<long, PartitionStatisticsFile>();
        foreach (var file in files)
            bySnapshot[file.SnapshotId] = file;
        var snapshots = metadata.Snapshots.ToDictionary(s => s.SnapshotId);
        foreach (var ancestor in Ancestors(snapshotId, snapshots))
        {
            if (bySnapshot.TryGetValue(ancestor.SnapshotId, out var file))
                return file;
        }
        return null;
    }

    private async ValueTask CollectAsync(
        Dictionary<(int, PartitionData), Row> rows, Snapshot listedBy, ManifestListEntry manifest, bool incremental,
        CancellationToken ct)
    {
        var entries = await ManifestIO.ReadSnapshotManifestAsync(_fs, _metadata, listedBy, manifest, ct).ConfigureAwait(false);
        foreach (var entry in entries)
        {
            var file = entry.DataFile;
            int specId = file.SpecId ?? manifest.PartitionSpecId;
            var key = (specId, Coerce(file.Partition));
            if (!rows.TryGetValue(key, out var row))
                rows[key] = row = new Row(key.Item2, specId);

            Snapshot? dating = entry.SnapshotId is { } id && _snapshots.TryGetValue(id, out var s) ? s : null;
            if (entry.Status != ManifestEntryStatus.Deleted)
            {
                if (!incremental || entry.Status == ManifestEntryStatus.Added)
                    row.Add(file, +1, dating);
            }
            else if (incremental)
            {
                row.Add(file, -1, dating);
            }
            else
            {
                row.Date(dating);
            }
        }
    }

    /// <summary>A file's partition as a tuple of the unified type: Java's <c>PartitionUtil.coercePartition</c>.</summary>
    private PartitionData Coerce(PartitionData? partition)
    {
        var values = new PartitionValue[_partitionType.Fields.Count];
        for (int i = 0; i < values.Length; i++)
        {
            var field = _partitionType.Fields[i];
            object? value = null;
            partition?.TryGetValue(field.Id, out value);
            values[i] = new PartitionValue(field.Id, field.Name, field.Type, value);
        }
        return new PartitionData(values);
    }

    /// <summary>The snapshots after <paramref name="baseId"/> up to <paramref name="head"/>, newest first: Java's
    /// <c>SnapshotUtil.ancestorsBetween</c>.</summary>
    private IEnumerable<Snapshot> AncestorsBetween(long head, long baseId)
    {
        foreach (var snapshot in Ancestors(head, _snapshots))
        {
            if (snapshot.SnapshotId == baseId)
                yield break;
            yield return snapshot;
        }
    }

    private static IEnumerable<Snapshot> Ancestors(long head, Dictionary<long, Snapshot> byId)
    {
        long? id = head;
        var seen = new HashSet<long>();
        while (id is { } current && byId.TryGetValue(current, out var snapshot) && seen.Add(current))
        {
            yield return snapshot;
            id = snapshot.ParentSnapshotId;
        }
    }

    /// <summary>
    /// The rows ordered by partition, as Java's <c>Comparators.forType</c> orders the unified type (nulls first), then
    /// by spec id. Java sorts stably from its <c>PartitionMap</c>, whose <c>HashMap</c> of spec ids iterates them in
    /// ascending order while every id is below the map's capacity (16 and up), so equal tuples of two specs come out
    /// in spec-id order there too; only a table past that many spec ids could see Java's hash order differ.
    /// </summary>
    private static List<PartitionStatistics> Sorted(IEnumerable<Row> rows) =>
        rows.Select(r => r.ToStatistics()).OrderBy(r => r.Partition, PartitionComparer.Instance).ThenBy(r => r.SpecId).ToList();

    /// <summary>One row being accumulated.</summary>
    private sealed class Row(PartitionData partition, int specId)
    {
        private long _dataRecords, _dataSize, _positionDeleteRecords, _equalityDeleteRecords;
        private int _dataFiles, _positionDeleteFiles, _equalityDeleteFiles, _dvs;
        private long? _totalRecords, _lastUpdatedAt, _lastUpdatedSnapshotId;

        public static Row From(PartitionStatistics s) => new(s.Partition, s.SpecId)
        {
            _dataRecords = s.DataRecordCount,
            _dataFiles = s.DataFileCount,
            _dataSize = s.TotalDataFileSizeInBytes,
            _positionDeleteRecords = s.PositionDeleteRecordCount,
            _positionDeleteFiles = s.PositionDeleteFileCount,
            _equalityDeleteRecords = s.EqualityDeleteRecordCount,
            _equalityDeleteFiles = s.EqualityDeleteFileCount,
            _totalRecords = s.TotalRecordCount,
            _lastUpdatedAt = s.LastUpdatedAt,
            _lastUpdatedSnapshotId = s.LastUpdatedSnapshotId,
            _dvs = s.DvCount,
        };

        /// <summary>Adds (<paramref name="sign"/> 1) or subtracts (-1) a file, and dates the row.</summary>
        public void Add(DataFile file, int sign, Snapshot? dating)
        {
            switch (file.Content)
            {
                case FileContent.Data:
                    _dataRecords += sign * file.RecordCount;
                    _dataFiles += sign;
                    _dataSize += sign * file.FileSizeInBytes;
                    break;
                case FileContent.PositionDeletes:
                    _positionDeleteRecords += sign * file.RecordCount;
                    // Java counts any Puffin position delete as a deletion vector, and not as a position-delete file.
                    if (file.FileFormat == FileFormat.Puffin)
                        _dvs += sign;
                    else
                        _positionDeleteFiles += sign;
                    break;
                case FileContent.EqualityDeletes:
                    _equalityDeleteRecords += sign * file.RecordCount;
                    _equalityDeleteFiles += sign;
                    break;
                default:
                    throw new NotSupportedException($"Unsupported file content type: {file.Content}");
            }
            Date(dating);
        }

        public void Date(Snapshot? snapshot)
        {
            if (snapshot is not null)
                Date(snapshot.SnapshotId, snapshot.TimestampMs);
        }

        /// <summary>Java's <c>appendStats</c>: the counts summed, the later date kept.</summary>
        public void Append(Row other)
        {
            _dataRecords += other._dataRecords;
            _dataFiles += other._dataFiles;
            _dataSize += other._dataSize;
            _positionDeleteRecords += other._positionDeleteRecords;
            _positionDeleteFiles += other._positionDeleteFiles;
            _equalityDeleteRecords += other._equalityDeleteRecords;
            _equalityDeleteFiles += other._equalityDeleteFiles;
            _dvs += other._dvs;
            if (other._totalRecords is { } total)
                _totalRecords = (_totalRecords ?? 0) + total;
            if (other._lastUpdatedAt is { } at)
                Date(other._lastUpdatedSnapshotId ?? 0, at);
        }

        private void Date(long snapshotId, long timestampMs)
        {
            if (_lastUpdatedAt is null || _lastUpdatedAt < timestampMs)
            {
                _lastUpdatedAt = timestampMs;
                _lastUpdatedSnapshotId = snapshotId;
            }
        }

        public PartitionStatistics ToStatistics() => new(
            partition, specId, _dataRecords, _dataFiles, _dataSize, _positionDeleteRecords, _positionDeleteFiles,
            _equalityDeleteRecords, _equalityDeleteFiles, _totalRecords, _lastUpdatedAt, _lastUpdatedSnapshotId, _dvs);
    }

    /// <summary>Iceberg Java's order of partition tuples: field by field, nulls first.</summary>
    internal sealed class PartitionComparer : IComparer<PartitionData>
    {
        public static readonly PartitionComparer Instance = new();

        public int Compare(PartitionData? x, PartitionData? y)
        {
            if (ReferenceEquals(x, y)) return 0;
            if (x is null) return -1;
            if (y is null) return 1;
            int n = Math.Min(x.Values.Count, y.Values.Count);
            for (int i = 0; i < n; i++)
            {
                int c = CompareValues(x.Values[i].Value, y.Values[i].Value);
                if (c != 0)
                    return c;
            }
            return x.Values.Count.CompareTo(y.Values.Count);
        }

        private static int CompareValues(object? a, object? b)
        {
            if (a is null) return b is null ? 0 : -1;
            if (b is null) return 1;
            switch (a, b)
            {
                // Java's Float.compare and Double.compare: NaN after everything, -0 before +0.
                case (float x, float y) when float.IsNaN(x) || float.IsNaN(y):
                    return float.IsNaN(x) ? (float.IsNaN(y) ? 0 : 1) : -1;
                case (double x, double y) when double.IsNaN(x) || double.IsNaN(y):
                    return double.IsNaN(x) ? (double.IsNaN(y) ? 0 : 1) : -1;
                // Java's UUID.compareTo: the most significant half, then the least, each as a signed long.
                case (Guid x, Guid y):
                {
                    byte[] bx = IcebergAvroTypes.GuidToBigEndian(x), by = IcebergAvroTypes.GuidToBigEndian(y);
                    int c = ReadLong(bx, 0).CompareTo(ReadLong(by, 0));
                    return c != 0 ? c : ReadLong(bx, 8).CompareTo(ReadLong(by, 8));
                }
                default:
                    return PartitionSummaries.Compare(a, b);
            }
        }

        private static long ReadLong(byte[] bytes, int offset) =>
            System.Buffers.Binary.BinaryPrimitives.ReadInt64BigEndian(bytes.AsSpan(offset, 8));
    }
}
