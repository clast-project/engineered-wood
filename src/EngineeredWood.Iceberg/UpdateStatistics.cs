// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Registers and unregisters table-statistics (Puffin) files in table metadata, as Iceberg Java's
/// <c>UpdateStatistics</c> (<c>SetStatistics</c>) does. Call <see cref="Apply()"/> to produce the updated metadata, and
/// commit it through the catalog (for example with <see cref="CatalogCommitExtensions.CommitWithRetryAsync"/> and
/// <see cref="Apply(TableMetadata)"/>).</para>
/// <para>A snapshot has at most one statistics file: setting one replaces any it had. As in Java, every set is applied
/// before every removal, so a snapshot both set and removed ends with none; and nothing checks that the snapshot
/// exists. Neither the file a set replaces nor a removed one is deleted.</para>
/// <para>To compute, write and register a file of column NDV sketches, use <c>ComputeTableStatistics</c>
/// (EngineeredWood.Iceberg.Table).</para>
/// </summary>
public sealed class UpdateStatistics
{
    private readonly TableMetadata _metadata;
    private readonly Dictionary<long, StatisticsFile> _sets = [];
    private readonly HashSet<long> _removals = [];

    /// <summary>Starts an update of <paramref name="metadata"/>'s statistics files.</summary>
    public UpdateStatistics(TableMetadata metadata)
    {
        _metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
    }

    /// <summary>Registers <paramref name="file"/> for its snapshot, replacing any file registered for it.</summary>
    public UpdateStatistics Set(StatisticsFile file)
    {
        if (file is null) throw new ArgumentNullException(nameof(file), "statistics file is null");
        _sets[file.SnapshotId] = file;
        return this;
    }

    /// <summary>Unregisters the file of snapshot <paramref name="snapshotId"/>, if it has one.</summary>
    public UpdateStatistics Remove(long snapshotId)
    {
        _removals.Add(snapshotId);
        return this;
    }

    /// <summary>Applies the changes and returns the updated metadata.</summary>
    public TableMetadata Apply() => Apply(_metadata);

    /// <summary>
    /// Applies the changes to <paramref name="metadata"/>, which may be newer than the metadata this update started
    /// from: the form <see cref="CatalogCommitExtensions.CommitWithRetryAsync"/> re-applies on a retry.
    /// </summary>
    public TableMetadata Apply(TableMetadata metadata)
    {
        if (metadata is null) throw new ArgumentNullException(nameof(metadata));
        var files = new List<StatisticsFile>(metadata.Statistics ?? []);
        foreach (var file in _sets.Values)
        {
            // As the metadata builder (and Java's) sets one: every file the snapshot had is replaced, the new one taking
            // the first one's place, so a rewrite keeps the list's order. Metadata from elsewhere may list several.
            int index = files.FindIndex(f => f.SnapshotId == file.SnapshotId);
            files.RemoveAll(f => f.SnapshotId == file.SnapshotId);
            files.Insert(index >= 0 ? index : files.Count, file);
        }
        files.RemoveAll(f => _removals.Contains(f.SnapshotId));

        var before = metadata.Statistics ?? [];
        // Compared by value, as the commit diff compares them: a record's lists (the blobs, their fields and
        // properties) would compare by reference, so an equal file rebuilt elsewhere would look changed.
        if (files.Count == before.Count && files.Zip(before, (a, b) => TableCommit.SameJson(a, b)).All(same => same))
            return metadata;
        return metadata with
        {
            Statistics = files.Count > 0 ? files : null,
            LastUpdatedMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        };
    }
}
