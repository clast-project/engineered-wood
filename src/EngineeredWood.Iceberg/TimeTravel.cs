// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// Provides time-travel operations for navigating and manipulating an Iceberg table's snapshot history.
/// </summary>
public static class TimeTravel
{
    /// <summary>
    /// Returns metadata with the current snapshot set to the specified snapshot ID.
    /// </summary>
    public static TableMetadata AtSnapshot(TableMetadata metadata, long snapshotId)
    {
        if (!metadata.Snapshots.Any(s => s.SnapshotId == snapshotId))
            throw new ArgumentException($"Snapshot not found: {snapshotId}");

        return metadata with { CurrentSnapshotId = snapshotId };
    }

    /// <summary>
    /// Returns metadata with the current snapshot set to the latest snapshot at or before the given timestamp.
    /// </summary>
    public static TableMetadata AsOfTimestamp(TableMetadata metadata, long timestampMs)
    {
        // Snapshots committed within one clock tick share a timestamp, so order by
        // sequence number as well: it is monotonic per commit and is what makes
        // "latest at or before" pick the newest of a tie rather than the oldest.
        var snapshot = metadata.Snapshots
            .Where(s => s.TimestampMs <= timestampMs)
            .OrderByDescending(s => s.TimestampMs)
            .ThenByDescending(s => s.SequenceNumber)
            .FirstOrDefault()
            ?? throw new ArgumentException(
                $"No snapshot found at or before timestamp: {timestampMs}");

        return metadata with { CurrentSnapshotId = snapshot.SnapshotId };
    }

    /// <summary>
    /// Walks the parent chain from the current snapshot and returns the full snapshot history.
    /// </summary>
    public static IReadOnlyList<Snapshot> SnapshotHistory(TableMetadata metadata)
    {
        if (metadata.CurrentSnapshotId is null)
            return [];

        var byId = metadata.Snapshots.ToDictionary(s => s.SnapshotId);
        var history = new List<Snapshot>();
        long? current = metadata.CurrentSnapshotId;

        while (current is not null && byId.TryGetValue(current.Value, out var snapshot))
        {
            history.Add(snapshot);
            current = snapshot.ParentSnapshotId;
        }

        return history;
    }

    /// <summary>
    /// Rolls back the table to a previous snapshot: <c>main</c> moves to it, which makes it current and appends it to
    /// the snapshot log.
    /// </summary>
    public static TableMetadata Rollback(TableMetadata metadata, long snapshotId)
    {
        if (!metadata.Snapshots.Any(s => s.SnapshotId == snapshotId))
            throw new ArgumentException($"Snapshot not found: {snapshotId}");

        return SetMain(metadata, snapshotId, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
    }

    /// <summary>Moves <c>main</c>, keeping its retention, as Java's builder sets a branch's snapshot.</summary>
    internal static TableMetadata SetMain(TableMetadata metadata, long snapshotId, long now)
    {
        metadata.Refs.TryGetValue(SnapshotRefs.MainBranch, out var main);
        return SnapshotRefs.SetBranch(metadata, SnapshotRefs.MainBranch, snapshotId,
            main?.MinSnapshotsToKeep, main?.MaxSnapshotAgeMs, now);
    }
}
