// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;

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
/// <para>The key names the library that committed a file, taken to be the one that made its metrics. A cherry-pick
/// commits another snapshot's files again as they are, so the snapshot it names as its source has to qualify too.</para>
/// </remarks>
internal sealed class UuidBoundWriters
{
    private const string IcebergGoPrefix = "Apache Iceberg Go ";

    private readonly Dictionary<long, Snapshot> _snapshots = new();
    private readonly Dictionary<long, bool> _known = new();

    public UuidBoundWriters(TableMetadata metadata)
    {
        foreach (var snapshot in metadata.Snapshots)
            _snapshots[snapshot.SnapshotId] = snapshot;
    }

    /// <summary>Whether a schema of <paramref name="metadata"/> has a UUID column that can have bounds.</summary>
    public static bool Matter(TableMetadata metadata)
    {
        return metadata.Schemas.Any(s => HasUuid(s.Fields));

        static bool HasUuid(IReadOnlyList<NestedField> fields) =>
            fields.Any(f => f.Type is UuidType || (f.Type is StructType s && HasUuid(s.Fields)));
    }

    /// <summary>
    /// Whether the UUID bounds of <paramref name="entry"/>'s file are in unsigned order. An entry with no snapshot id
    /// inherits <paramref name="manifest"/>'s. A DELETED entry's id is that of the snapshot that removed the file,
    /// which says nothing of the one that added it.
    /// </summary>
    public bool AreUnsigned(ManifestEntry entry, ManifestListEntry manifest) =>
        entry.Status != ManifestEntryStatus.Deleted && IsUnsignedWriter(entry.SnapshotId ?? manifest.AddedSnapshotId);

    private bool IsUnsignedWriter(long snapshotId)
    {
        if (_known.TryGetValue(snapshotId, out bool known))
            return known;

        // Until the sources are followed, so that a cycle of them ends, as unknown.
        _known[snapshotId] = false;
        bool unsigned = _snapshots.TryGetValue(snapshotId, out var snapshot)
            && snapshot.Summary.TryGetValue(IcebergEnvironment.IcebergVersionKey, out var version)
            && IsUnsignedVersion(version)
            && (!snapshot.Summary.TryGetValue(CherryPick.SourceSnapshotIdKey, out var source)
                || (long.TryParse(source, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long sourceId)
                    && IsUnsignedWriter(sourceId)));
        _known[snapshotId] = unsigned;
        return unsigned;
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
