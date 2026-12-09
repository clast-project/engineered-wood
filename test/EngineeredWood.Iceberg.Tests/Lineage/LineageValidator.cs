// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using Xunit.Sdk;

namespace EngineeredWood.Iceberg.Tests.Lineage;

/// <summary>
/// <para>Checks the row-lineage invariants of one commit, from the metadata before it to the metadata after. Tests
/// get it on every catalog commit through <see cref="ValidatingCatalog"/>, and on every metadata-only change
/// through <see cref="TestTableOps"/>.</para>
/// <list type="bullet">
///   <item><c>next-row-id</c> never decreases, and is absent before format version 3.</item>
///   <item>Each new v3 snapshot starts at the table's <c>next-row-id</c>; its <c>first-row-id + added-rows</c> is the new one.
///     A snapshot before v3 has neither field, and its manifests have no v3-only fields.</item>
///   <item>Every data manifest of a new v3 snapshot has a <c>first_row_id</c>. Those assigned by this commit lie inside
///     the snapshot's range and do not overlap.</item>
///   <item>Every live data file of a new v3 snapshot resolves a row id, and no two files' id ranges overlap.</item>
///   <item>A file live in both the parent and the new snapshot keeps its row id, so its rows keep their <c>_row_id</c>,
///     unless the new snapshot removed it and added it again (a rewrite listing it anew), which may give it new ids.</item>
///   <item>Manifests written by the commit have the table's format version in their header.</item>
///   <item>The format version never goes down, and no commit adds a reserved property (such as <c>format-version</c>).</item>
/// </list>
/// </summary>
internal static class LineageValidator
{
    /// <summary>Validates the commit from <paramref name="before"/> (null for a new table) to <paramref name="after"/>.
    /// With no <paramref name="resolver"/>, only the metadata is checked.</summary>
    public static async Task ValidateAsync(StorageResolver? resolver, TableMetadata? before, TableMetadata after)
    {
        var problems = new List<string>();
        // Null below v3 (TableMetadata reads no next-row-id there, as Java's parser reads none).
        long? beforeNext = before?.NextRowId;
        if (after.FormatVersion >= 3 && after.NextRowId is null)
            problems.Add("format-version 3 table has no next-row-id");
        if (beforeNext is { } b && after.NextRowId is { } a && a < b)
            problems.Add($"next-row-id decreased from {b} to {a}");
        if (before is not null && after.FormatVersion < before.FormatVersion)
            problems.Add($"format-version went down from {before.FormatVersion} to {after.FormatVersion}");
        foreach (var key in TableMetadata.ReservedProperties)
        {
            if (after.Properties.ContainsKey(key) && before?.Properties.ContainsKey(key) != true)
                problems.Add($"the commit stores the reserved property '{key}'");
        }

        var known = new HashSet<long>(before?.Snapshots.Select(s => s.SnapshotId) ?? []);
        var added = after.Snapshots.Where(s => !known.Contains(s.SnapshotId)).OrderBy(s => s.SequenceNumber).ToList();

        long expectedFirst = beforeNext ?? 0;
        foreach (var snapshot in added)
        {
            if (after.FormatVersion < 3)
            {
                if (snapshot.FirstRowId is not null || snapshot.AddedRows is not null)
                    problems.Add($"snapshot {snapshot.SnapshotId} of a v{after.FormatVersion} table has first-row-id/added-rows");
            }
            else if (snapshot.FirstRowId is not { } first || snapshot.AddedRows is not { } count)
            {
                problems.Add($"v3 snapshot {snapshot.SnapshotId} lacks first-row-id or added-rows");
            }
            else
            {
                if (first != expectedFirst)
                    problems.Add($"snapshot {snapshot.SnapshotId} first-row-id {first}, expected the table's next-row-id {expectedFirst}");
                expectedFirst = first + count;
            }

            if (resolver is not null)
                await ValidateSnapshotFilesAsync(new LocationFileSystem(resolver), after, snapshot, problems).ConfigureAwait(false);
        }

        if (after.FormatVersion >= 3 && added.Count > 0 && after.NextRowId != expectedFirst)
            problems.Add($"next-row-id is {after.NextRowId}, but the new snapshots end at {expectedFirst}");

        if (problems.Count > 0)
            throw new XunitException(
                $"Row-lineage invariants broken by a commit to table {after.TableUuid}:{Environment.NewLine}  " +
                string.Join(Environment.NewLine + "  ", problems));
    }

    private static async Task ValidateSnapshotFilesAsync(
        ITableFileSystem fs, TableMetadata table, Snapshot snapshot, List<string> problems)
    {
        bool v3 = table.FormatVersion >= 3;
        var parent = snapshot.ParentSnapshotId is { } parentId ? table.Snapshots.FirstOrDefault(s => s.SnapshotId == parentId) : null;
        // What each of the parent's manifests held as its first_row_id: a manifest is assigned a range by this snapshot
        // if it is new, or if the parent listed it without one (written before an upgrade to v3).
        var parentFirstRowIds = new Dictionary<string, long?>(StringComparer.Ordinal);
        if (parent is not null && IsReadable(parent.ManifestList) && await fs.ExistsAsync(parent.ManifestList).ConfigureAwait(false))
        {
            foreach (var m in await ManifestIO.ReadManifestListAsync(fs, parent.ManifestList).ConfigureAwait(false))
                parentFirstRowIds[m.ManifestPath] = m.FirstRowId;
        }
        var addedHere = new HashSet<string>(StringComparer.Ordinal);
        var files = await LiveDataFilesAsync(fs, table, snapshot, problems, parentFirstRowIds, addedHere).ConfigureAwait(false);

        if (!v3)
        {
            foreach (var (file, _) in files.Where(f => f.Value.FirstRowId is not null))
                problems.Add($"v{table.FormatVersion} snapshot {snapshot.SnapshotId}: file '{file}' has a first_row_id");
            return;
        }

        foreach (var (file, rowId) in files.Where(f => f.Value.FirstRowId is null))
            problems.Add($"snapshot {snapshot.SnapshotId}: live data file '{file}' resolves no row id");

        // No two live files share a row id.
        var ranges = files.Where(f => f.Value.FirstRowId is not null)
            .Select(f => (f.Key, Start: f.Value.FirstRowId!.Value, End: f.Value.FirstRowId!.Value + f.Value.RecordCount))
            .OrderBy(r => r.Start).ToList();
        for (int i = 1; i < ranges.Count; i++)
        {
            if (ranges[i].Start < ranges[i - 1].End)
                problems.Add($"snapshot {snapshot.SnapshotId}: row ids of '{ranges[i - 1].Key}' [{ranges[i - 1].Start}, " +
                             $"{ranges[i - 1].End}) and '{ranges[i].Key}' [{ranges[i].Start}, {ranges[i].End}) overlap");
        }

        // Carried-over files keep their row ids.
        if (parent is not null)
        {
            var before = await LiveDataFilesAsync(fs, table, parent, problems, parentFirstRowIds: null, addedBy: null).ConfigureAwait(false);
            foreach (var (path, file) in files)
            {
                if (addedHere.Contains(path))
                    continue;
                if (before.TryGetValue(path, out var old) && old.FirstRowId is { } oldId && file.FirstRowId != oldId)
                    problems.Add($"snapshot {snapshot.SnapshotId}: carried-over file '{path}' changed row id from {oldId} " +
                                 $"to {file.FirstRowId?.ToString() ?? "null"}, so its rows' _row_id changed");
            }
        }
    }

    // A manifest list that is not an absolute file location is the catalog's to refuse (tests check that it does).
    private static bool IsReadable(string? manifestList) =>
        !string.IsNullOrEmpty(manifestList) && LocationFileSystem.IsFileLocation(manifestList!);

    /// <summary>The snapshot's live data files, with their row ids resolved. With <paramref name="parentFirstRowIds"/>
    /// (the snapshot being validated), its manifests are checked too.</summary>
    private static async Task<Dictionary<string, DataFile>> LiveDataFilesAsync(
        ITableFileSystem fs, TableMetadata table, Snapshot snapshot, List<string> problems,
        IReadOnlyDictionary<string, long?>? parentFirstRowIds, HashSet<string>? addedBy)
    {
        bool checkWrittenManifests = parentFirstRowIds is not null;
        var result = new Dictionary<string, DataFile>(StringComparer.Ordinal);
        if (!IsReadable(snapshot.ManifestList) || !await fs.ExistsAsync(snapshot.ManifestList).ConfigureAwait(false))
            return result;

        var manifests = await ManifestIO.ReadManifestListAsync(fs, snapshot.ManifestList).ConfigureAwait(false);
        var assigned = new List<(string Path, long Start, long End)>();
        foreach (var manifest in manifests)
        {
            var decoded = await ManifestIO.ReadSnapshotManifestDecodedAsync(fs, table, snapshot, manifest, default).ConfigureAwait(false);
            if (checkWrittenManifests && manifest.AddedSnapshotId == snapshot.SnapshotId)
            {
                if (decoded.Metadata.TryGetValue("format-version", out var bytes)
                    && Encoding.UTF8.GetString(bytes) != table.FormatVersion.ToString(System.Globalization.CultureInfo.InvariantCulture))
                    problems.Add($"snapshot {snapshot.SnapshotId}: manifest '{manifest.ManifestPath}' is format-version " +
                                 $"{Encoding.UTF8.GetString(bytes)} in a v{table.FormatVersion} table");
            }

            if (manifest.Content == ManifestContent.Data && checkWrittenManifests)
            {
                if (table.FormatVersion < 3 && manifest.FirstRowId is not null)
                    problems.Add($"v{table.FormatVersion} snapshot {snapshot.SnapshotId}: manifest '{manifest.ManifestPath}' has a first_row_id");
                if (table.FormatVersion >= 3)
                {
                    if (manifest.FirstRowId is not { } start)
                        problems.Add($"v3 snapshot {snapshot.SnapshotId}: data manifest '{manifest.ManifestPath}' has no first_row_id");
                    else if (!parentFirstRowIds!.TryGetValue(manifest.ManifestPath, out var before) || before is null)
                        assigned.Add((manifest.ManifestPath, start, start + (manifest.AddedRowsCount ?? 0) + (manifest.ExistingRowsCount ?? 0)));
                    else if (before != start)
                        problems.Add($"snapshot {snapshot.SnapshotId}: carried manifest '{manifest.ManifestPath}' changed its " +
                                     $"first_row_id from {before} to {start}");
                }
            }

            foreach (var entry in ManifestCodec.Inherit(decoded, manifest))
            {
                if (entry.Status != ManifestEntryStatus.Deleted && entry.DataFile.Content == FileContent.Data)
                {
                    result[entry.DataFile.FilePath] = entry.DataFile;
                    if (entry.Status == ManifestEntryStatus.Added && entry.SnapshotId == snapshot.SnapshotId)
                        addedBy?.Add(entry.DataFile.FilePath);
                }
            }
        }

        // Ranges assigned by this snapshot lie inside its range and do not overlap.
        if (snapshot.FirstRowId is { } snapFirst && snapshot.AddedRows is { } snapAdded)
        {
            foreach (var (path, start, end) in assigned.Where(a => a.Start < snapFirst || a.End > snapFirst + snapAdded))
                problems.Add($"snapshot {snapshot.SnapshotId}: manifest '{path}' range [{start}, {end}) is outside the " +
                             $"snapshot's [{snapFirst}, {snapFirst + snapAdded})");
            var sorted = assigned.Where(a => a.End > a.Start).OrderBy(a => a.Start).ToList();
            for (int i = 1; i < sorted.Count; i++)
            {
                if (sorted[i].Start < sorted[i - 1].End)
                    problems.Add($"snapshot {snapshot.SnapshotId}: manifest ranges of '{sorted[i - 1].Path}' and '{sorted[i].Path}' overlap");
            }
        }
        return result;
    }
}
