// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Runtime.CompilerServices;

namespace EngineeredWood.Iceberg.Manifest;

/// <summary>
/// Which files' UUID bounds hold in the order planning compares UUIDs in, unsigned big-endian bytes (#1261). Parquet
/// orders a row group's UUID statistics that way too, but Iceberg Java merges the row groups of a file by the UUIDs'
/// signed 64-bit halves, and such a bound can hold in neither order (#978). A manifest does not say who made a bound,
/// so it is judged by the <c>iceberg-version</c> of the snapshot that added the file.
/// </summary>
/// <remarks>
/// <para>Known to merge as unsigned bytes: iceberg-go, in every release that writes the key (0.7.0 on), and
/// EngineeredWood from 0.6.0. EngineeredWood 0.5.0 writes the key too, but merged as Java does. Everything else is
/// unknown, and so is a file whose adding snapshot has expired.</para>
/// <para>The key names the library that committed a file, not the one that made its metrics. So a commit drops the UUID
/// bounds of a new file that <c>IcebergDataFileWriter</c> did not vouch for (<see cref="WithoutUnknownBounds"/>): those
/// of a file built elsewhere, or by an EngineeredWood.Iceberg.Table older than this package. A cherry-pick
/// commits another snapshot's files again as they are, so the snapshot it names as its source has to qualify too.</para>
/// <para>Immutable, and made once for a <see cref="TableMetadata"/>, since manifests are read in parallel.</para>
/// </remarks>
internal sealed class UuidBoundWriters
{
    private const string IcebergGoPrefix = "Apache Iceberg Go ";

    private static readonly ConditionalWeakTable<TableMetadata, UuidBoundWriters> Cache = new();

    private readonly HashSet<long> _unsigned = new();

    private UuidBoundWriters(TableMetadata metadata)
    {
        // With no UUID column there are no bounds to judge.
        if (!metadata.Schemas.Any(s => HasUuid(s.Fields)))
            return;

        var snapshots = new Dictionary<long, Snapshot>();
        foreach (var snapshot in metadata.Snapshots)
            snapshots[snapshot.SnapshotId] = snapshot;
        var known = new Dictionary<long, bool>();
        foreach (long id in snapshots.Keys)
        {
            if (IsUnsignedWriter(id, snapshots, known))
                _unsigned.Add(id);
        }

        static bool HasUuid(IReadOnlyList<NestedField> fields) =>
            fields.Any(f => f.Type is UuidType || (f.Type is StructType s && HasUuid(s.Fields)));
    }

    /// <summary>The writers of <paramref name="metadata"/>'s snapshots, the same instance for every manifest read with it.</summary>
    public static UuidBoundWriters For(TableMetadata metadata) => Cache.GetValue(metadata, static m => new UuidBoundWriters(m));

    /// <summary>Whether no file's UUID bounds are known to be in unsigned order.</summary>
    public bool IsEmpty => _unsigned.Count == 0;

    /// <summary>
    /// Whether the UUID bounds of <paramref name="entry"/>'s file are in unsigned order. An entry with no snapshot id
    /// inherits <paramref name="manifest"/>'s. A DELETED entry's id is that of the snapshot that removed the file,
    /// which says nothing of the one that added it.
    /// </summary>
    public bool AreUnsigned(ManifestEntry entry, ManifestListEntry manifest) =>
        entry.Status != ManifestEntryStatus.Deleted && _unsigned.Contains(entry.SnapshotId ?? manifest.AddedSnapshotId);

    private static bool IsUnsignedWriter(
        long snapshotId, Dictionary<long, Snapshot> snapshots, Dictionary<long, bool> verdicts)
    {
        if (verdicts.TryGetValue(snapshotId, out bool known))
            return known;

        // Until the sources are followed, so that a cycle of them ends, as unknown.
        verdicts[snapshotId] = false;
        bool unsigned = snapshots.TryGetValue(snapshotId, out var snapshot)
            // Null when the metadata has no summary, which v1 allows.
            && snapshot.Summary is { } summary
            && summary.TryGetValue(IcebergEnvironment.IcebergVersionKey, out var version) && version is not null
            && IsUnsignedVersion(version)
            && (!summary.TryGetValue(CherryPick.SourceSnapshotIdKey, out var source)
                || (long.TryParse(source, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long sourceId)
                    && IsUnsignedWriter(sourceId, snapshots, verdicts)));
        verdicts[snapshotId] = unsigned;
        return unsigned;
    }

    /// <summary>
    /// <paramref name="file"/> without its UUID bounds, unless they are known to be in unsigned order
    /// (<see cref="DataFile.HasUnsignedUuidBounds"/>). The UUID columns are those of any schema of
    /// <paramref name="metadata"/>.
    /// </summary>
    public static DataFile WithoutUnknownBounds(DataFile file, TableMetadata metadata)
    {
        if (file.HasUnsignedUuidBounds || (file.LowerBounds is null && file.UpperBounds is null))
            return file;
        var uuids = new HashSet<int>();
        foreach (var schema in metadata.Schemas)
        {
            foreach (var column in ManifestValues.BoundColumnTypes(schema))
            {
                if (column.Value is UuidType)
                    uuids.Add(column.Key);
            }
        }
        if (!Holds(file.LowerBounds) && !Holds(file.UpperBounds))
            return file;
        return file with { LowerBounds = Without(file.LowerBounds), UpperBounds = Without(file.UpperBounds) };

        bool Holds(IReadOnlyDictionary<int, byte[]>? bounds) => bounds is not null && bounds.Keys.Any(uuids.Contains);

        IReadOnlyDictionary<int, byte[]>? Without(IReadOnlyDictionary<int, byte[]>? bounds) =>
            bounds?.Where(b => !uuids.Contains(b.Key)).ToDictionary(b => b.Key, b => b.Value);
    }

    /// <summary>Whether the library an <c>iceberg-version</c> names merges UUID bounds as unsigned bytes.</summary>
    internal static bool IsUnsignedVersion(string icebergVersion)
    {
        if (icebergVersion.StartsWith(IcebergGoPrefix, StringComparison.Ordinal))
            return true;
        if (!icebergVersion.StartsWith(IcebergEnvironment.IcebergVersionPrefix, StringComparison.Ordinal))
            return false;

        // "EngineeredWood <major>.<minor>...". A build that does not know its version is unknown.
        var parts = icebergVersion.Substring(IcebergEnvironment.IcebergVersionPrefix.Length).Split('.');
        return parts.Length >= 2
            && int.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out int major)
            && int.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out int minor)
            && (major > 0 || minor >= 6);
    }
}
