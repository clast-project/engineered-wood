// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg;

public abstract partial class SnapshotProducer
{
    /// <summary>Java's <c>commit.manifest.min-count-to-merge</c>.</summary>
    internal const string MinCountToMergeProperty = "commit.manifest.min-count-to-merge";

    /// <summary>Java's default for <see cref="MinCountToMergeProperty"/>.</summary>
    internal const int DefaultMinCountToMerge = 100;

    // Each merged manifest, by what it merges (see MergeKey), so that a retry that merges the same manifests reuses it.
    private readonly Dictionary<string, Planned> _merges = new(StringComparer.Ordinal);

    /// <summary>
    /// Encodes a manifest this change writes and keeps it until a manifest list names it (see <c>ApplyAsync</c>).
    /// Returns its length.
    /// </summary>
    private long Stage(string path, IReadOnlyList<ManifestEntry> entries, ManifestWriteOptions options)
    {
        byte[] data = ManifestCodec.EncodeManifest(
            entries, options.FormatVersion, options.Content, options.ResolvePartitionType(entries), options.HeaderMetadata());
        _staged[path] = data;
        _ownEntries[path] = entries;
        return data.Length;
    }

    /// <summary>
    /// <para>Merges small manifests of one content type, as Iceberg Java's <c>ManifestMergeManager.mergeManifests</c>
    /// does (1.12). <paramref name="manifests"/> are the new manifests followed by the base ones, as Java lists them.</para>
    /// <list type="number">
    ///   <item>The first manifest is the one the min count waits on: the commit's newest, or the first base manifest
    ///   when the commit added no manifest of this type.</item>
    ///   <item>Manifests are grouped by spec, highest spec id first, in list order within a group.</item>
    ///   <item>Each group is packed into bins of at most <c>commit.manifest.target-size-bytes</c> by manifest length,
    ///   from the end of the list (see <see cref="PackEnd"/>), so the newest manifests share the one bin that may be
    ///   short.</item>
    ///   <item>A bin of one manifest is kept. So is a bin that holds the first manifest and has fewer than
    ///   <c>commit.manifest.min-count-to-merge</c> manifests. Every other bin is merged into one new manifest. A bin
    ///   without the first manifest is merged as soon as it has two, whatever the min count.</item>
    /// </list>
    /// <para>Returns the manifests in their new order, and how many base manifests were merged away (Java's
    /// <c>manifests-replaced</c> share).</para>
    /// </summary>
    private async ValueTask<(List<Planned> Manifests, int Replaced)> MergeAsync(
        TableMetadata current, Snapshot? parent, List<Planned> manifests, MergeSettings settings, string metadataDir,
        CancellationToken ct)
    {
        var result = new List<Planned>(manifests.Count);
        int replaced = 0;
        if (manifests.Count == 0)
            return (result, replaced);

        // Java's TreeMap(reverseOrder()) of list multimaps: a stable grouping, by descending spec id.
        var groups = manifests.Select((p, i) => (Planned: p, Index: i))
            .GroupBy(m => m.Planned.Entry.PartitionSpecId)
            .OrderByDescending(g => g.Key);
        foreach (var group in groups)
        {
            var members = group.ToList();
            foreach (var bin in PackEnd(members.Select(m => m.Planned.Entry.ManifestLength).ToList(), settings.TargetSizeBytes))
            {
                var inBin = bin.Select(j => members[j]).ToList();
                bool holdsFirst = inBin.Any(m => m.Index == 0);
                if (inBin.Count == 1 || (holdsFirst && inBin.Count < settings.MinCountToMerge))
                {
                    result.AddRange(inBin.Select(m => m.Planned));
                    continue;
                }

                var bins = inBin.Select(m => m.Planned).ToList();
                if (await MergeBinAsync(current, parent, group.Key, bins, metadataDir, ct).ConfigureAwait(false) is { } merged)
                {
                    result.Add(merged);
                    // Java counts a merged manifest as replaced unless this snapshot wrote it.
                    replaced += bins.Count(p => !p.Written);
                }
                else
                {
                    result.AddRange(bins);
                }
            }
        }
        return (result, replaced);
    }

    /// <summary>
    /// Iceberg Java's <c>BinPacking.ListPacker(target, 1, false).packEnd</c>, over manifest lengths: walking from the last
    /// item to the first, an item joins the open bin while the bin's weight plus its own is at most
    /// <paramref name="targetWeight"/>, and otherwise opens a new bin (a heavier item gets one to itself). The bins, and
    /// the items in each, are returned in list order. Returns each bin as the indexes of its items.
    /// </summary>
    internal static List<List<int>> PackEnd(IReadOnlyList<long> weights, long targetWeight)
    {
        var bins = new List<List<int>>();
        List<int>? open = null;
        long openWeight = 0;
        for (int i = weights.Count - 1; i >= 0; i--)
        {
            long weight = weights[i];
            if (open is not null && openWeight + weight <= targetWeight)
            {
                open.Add(i);
                openWeight += weight;
                continue;
            }
            open = [i];
            openWeight = weight;
            bins.Add(open);
        }
        foreach (var bin in bins)
            bin.Reverse();
        bins.Reverse();
        return bins;
    }

    /// <summary>
    /// <para>Writes one manifest holding the entries of <paramref name="bin"/>, as Java's
    /// <c>ManifestMergeManager.createManifest</c> does: a DELETED entry is kept only if this snapshot deleted it, an
    /// entry this snapshot ADDED stays ADDED, and every other entry becomes EXISTING. An entry carried from a base
    /// manifest has every inherited value written out, its row id included, so a row keeps its <c>_row_id</c>. The
    /// merged manifest takes a new <c>first_row_id</c> range, as any manifest this change writes does, from which the
    /// entries without a row id take theirs.</para>
    /// <para>Returns null, leaving the bin unmerged, when a base manifest in it holds fields this library does not
    /// model: merging it would drop them.</para>
    /// </summary>
    private async ValueTask<Planned?> MergeBinAsync(
        TableMetadata current, Snapshot? parent, int specId, List<Planned> bin, string metadataDir, CancellationToken ct)
    {
        var content = bin[0].Entry.Content;
        // A manifest is its path and first_row_id: a concurrent commit to a table upgraded to v3 gives a manifest written
        // before the upgrade a first_row_id under the same path, and its files row ids a merge made before that lacks.
        string key = string.Join("|",
            new[] { content.ToString(), specId.ToString(CultureInfo.InvariantCulture), current.FormatVersion.ToString(CultureInfo.InvariantCulture) }
                .Concat(bin.Select(p => p.Entry.ManifestPath + "#" + p.Entry.FirstRowId?.ToString(CultureInfo.InvariantCulture))));
        if (_merges.TryGetValue(key, out var cached))
            return cached;

        var entries = new List<ManifestEntry>();
        foreach (var p in bin)
        {
            IReadOnlyList<ManifestEntry> source;
            if (_ownEntries.TryGetValue(p.Entry.ManifestPath, out var own))
            {
                source = own;
            }
            else
            {
                var read = await ReadForRewriteAsync(current, parent!, p.Entry, ct).ConfigureAwait(false);
                if (read.UnmodelledFields.Count > 0)
                    return null;
                source = read.Entries;
            }

            foreach (var entry in source)
            {
                bool ours = entry.SnapshotId == SnapshotId;
                if (entry.Status == ManifestEntryStatus.Deleted)
                {
                    if (ours)
                        entries.Add(entry);
                }
                else if (entry.Status == ManifestEntryStatus.Added && ours)
                {
                    entries.Add(entry);
                }
                else
                {
                    entries.Add(entry with { Status = ManifestEntryStatus.Existing });
                }
            }
        }

        var options = ManifestWriteOptions.For(current, specId, content) with { RewritesExistingManifest = true };
        string path = NewManifestPath(metadataDir);
        long length = Stage(path, entries, options);
        List<ManifestEntry> With(ManifestEntryStatus status) => entries.Where(e => e.Status == status).ToList();
        var (added, existing, deleted) = (With(ManifestEntryStatus.Added), With(ManifestEntryStatus.Existing), With(ManifestEntryStatus.Deleted));
        var manifest = new ManifestListEntry
        {
            ManifestPath = path,
            ManifestLength = length,
            PartitionSpecId = specId,
            Content = content,
            AddedSnapshotId = SnapshotId,
            AddedDataFilesCount = added.Count,
            ExistingDataFilesCount = existing.Count,
            DeletedDataFilesCount = deleted.Count,
            AddedRowsCount = added.Sum(e => e.DataFile.RecordCount),
            ExistingRowsCount = existing.Sum(e => e.DataFile.RecordCount),
            DeletedRowsCount = deleted.Sum(e => e.DataFile.RecordCount),
            // Java's ManifestWriter summarizes the partitions of every entry, DELETED ones included.
            Partitions = PartitionSummaries.Build(
                options.ResolvePartitionType(entries), entries.Select(e => e.DataFile).ToList(), ManifestValues.EncodeBound),
        };
        // The least data sequence number of the live entries (Java's ManifestWriter skips DELETED ones). An entry
        // without one inherits the snapshot's, which no explicit one is above.
        long? least = added.Concat(existing).Select(e => e.SequenceNumber).Where(s => s is not null).Min();
        var merged = new Planned(manifest, Written: true, least);
        _merges[key] = merged;
        return merged;
    }

    /// <summary>The merge properties of a table, read as Java's <c>MergingSnapshotProducer</c> reads them.</summary>
    private readonly record struct MergeSettings(long TargetSizeBytes, int MinCountToMerge)
    {
        public static MergeSettings For(TableMetadata table) => new(
            table.Properties.TryGetValue(RewriteManifests.TargetSizeProperty, out var size)
                && long.TryParse(size, NumberStyles.Integer, CultureInfo.InvariantCulture, out long target)
                ? target
                : RewriteManifests.DefaultTargetSizeBytes,
            table.Properties.TryGetValue(MinCountToMergeProperty, out var count)
                && int.TryParse(count, NumberStyles.Integer, CultureInfo.InvariantCulture, out int min)
                ? min
                : DefaultMinCountToMerge);
    }
}
