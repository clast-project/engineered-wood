// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// Which files belong to a table, and every file its metadata reaches. A table's own files are those under its
/// location or under a location it was renamed from (<see cref="PreviousLocationsProperty"/>): a rename in a
/// file-system catalog moves no files, so the files written before it stay where they were.
/// </summary>
internal static class TableFiles
{
    /// <summary>
    /// The table property listing, as a JSON array, the locations a table was renamed from. Written and kept by
    /// <see cref="FileSystemCatalog"/>.
    /// </summary>
    public const string PreviousLocationsProperty = "engineered-wood.previous-locations";

    /// <summary>How many files are read or deleted at once.</summary>
    private const int Concurrency = 16;

    /// <summary>The locations a table was renamed from, skipping any entry that is not a location.</summary>
    public static List<StorageLocation> PreviousLocations(TableMetadata metadata)
    {
        var result = new List<StorageLocation>();
        if (!metadata.Properties.TryGetValue(PreviousLocationsProperty, out var json))
            return result;
        List<string>? values;
        try
        {
            values = IcebergJsonSerializer.Deserialize<List<string>>(json);
        }
        catch (System.Text.Json.JsonException)
        {
            return result;
        }
        foreach (var value in values ?? [])
        {
            if (StorageLocation.TryParse(value, out var location) && !location!.EndsWithSeparator)
                result.Add(location);
        }
        return result;
    }

    /// <summary>The table's location followed by the locations it was renamed from.</summary>
    public static List<StorageLocation> OwnedLocations(TableMetadata metadata)
    {
        var result = new List<StorageLocation> { StorageLocation.Parse(metadata.Location) };
        result.AddRange(PreviousLocations(metadata));
        return result;
    }

    /// <summary>
    /// The properties of a table moving from <paramref name="from"/> to <paramref name="to"/>: the previous
    /// locations gain <paramref name="from"/> and lose <paramref name="to"/> (a table renamed back).
    /// </summary>
    public static Dictionary<string, string> PropertiesAfterRename(
        TableMetadata metadata, StorageLocation from, StorageLocation to)
    {
        var previous = PreviousLocations(metadata);
        previous.Add(from);
        var kept = previous.Where(l => l != to).Distinct().Select(l => l.ToString()).ToList();
        var properties = metadata.Properties.ToDictionary(kv => kv.Key, kv => kv.Value);
        if (kept.Count == 0)
            properties.Remove(PreviousLocationsProperty);
        else
            properties[PreviousLocationsProperty] = IcebergJsonSerializer.Serialize(kept);
        return properties;
    }

    /// <summary>Whether <paramref name="file"/> lies under one of <paramref name="owned"/>.</summary>
    public static bool IsUnder(IReadOnlyList<StorageLocation> owned, string file) =>
        StorageLocation.TryParse(file, out var location) && owned.Any(o => location!.IsUnder(o));

    /// <summary>
    /// Every file the metadata reaches, each once however many snapshots name it: manifest lists, manifests and
    /// statistics files, and with <paramref name="includeContent"/> the data and delete files the manifests list
    /// (in any status: a file a manifest records as deleted may still be on storage). Strict, a manifest list or
    /// manifest that is missing or cannot be read throws, so a caller deleting on this basis learns that it would
    /// leave files behind before it deletes anything. Not strict, an unreadable one is skipped.
    /// </summary>
    public static async ValueTask<List<string>> ReachableAsync(
        ITableFileSystem fs, TableMetadata metadata, bool includeContent, bool strict, CancellationToken ct)
    {
        var seen = new HashSet<string>(LocationComparer.Instance);
        var files = new List<string>();
        void Add(string path)
        {
            if (seen.Add(path))
                files.Add(path);
        }

        var lists = metadata.Snapshots.Where(s => seen.Add(s.ManifestList)).ToList();
        foreach (var snapshot in lists)
            files.Add(snapshot.ManifestList);
        foreach (var path in (metadata.Statistics ?? []).Select(s => s.StatisticsPath)
            .Concat((metadata.PartitionStatistics ?? []).Select(s => s.StatisticsPath)))
            Add(path);

        // Manifests are shared between snapshots, so the lists are read first and each manifest once after.
        var listed = await MapAsync(lists, async (snapshot, token) =>
        {
            try
            {
                var entries = await ManifestIO.ReadSnapshotManifestListAsync(fs, metadata, snapshot, token)
                    .ConfigureAwait(false);
                return entries.Select(e => (snapshot, e)).ToList();
            }
            catch (Exception ex) when (!strict && ex is not OperationCanceledException)
            {
                return [];
            }
        }, ct).ConfigureAwait(false);

        var manifests = new List<(Snapshot Snapshot, ManifestListEntry Entry)>();
        foreach (var (snapshot, entry) in listed.SelectMany(l => l))
        {
            if (seen.Add(entry.ManifestPath))
            {
                files.Add(entry.ManifestPath);
                manifests.Add((snapshot, entry));
            }
        }

        if (!includeContent)
            return files;

        var content = await MapAsync(manifests, async (m, token) =>
        {
            try
            {
                var decoded = await ManifestIO.ReadSnapshotManifestDecodedAsync(fs, metadata, m.Snapshot, m.Entry, token)
                    .ConfigureAwait(false);
                return decoded.Entries.Select(e => e.DataFile.FilePath).ToList();
            }
            catch (Exception ex) when (!strict && ex is not OperationCanceledException)
            {
                return [];
            }
        }, ct).ConfigureAwait(false);
        foreach (var path in content.SelectMany(c => c))
            Add(path);
        return files;
    }

    /// <summary>Deletes <paramref name="files"/>, several at once.</summary>
    public static async ValueTask DeleteAsync(ITableFileSystem fs, IReadOnlyList<string> files, CancellationToken ct) =>
        await MapAsync(files, async (path, token) =>
        {
            await fs.DeleteAsync(path, token).ConfigureAwait(false);
            return true;
        }, ct).ConfigureAwait(false);

    /// <summary>
    /// Runs <paramref name="body"/> over <paramref name="items"/>, at most <see cref="Concurrency"/> at once,
    /// returning the results in order. After a failure no more are started, and the first failure is thrown.
    /// </summary>
    private static async ValueTask<TResult[]> MapAsync<T, TResult>(
        IReadOnlyList<T> items, Func<T, CancellationToken, ValueTask<TResult>> body, CancellationToken ct)
    {
        var results = new TResult[items.Count];
        using var gate = new SemaphoreSlim(Concurrency, Concurrency);
        var tasks = new List<Task>(items.Count);
        var failed = false;
        for (var i = 0; i < items.Count && !Volatile.Read(ref failed); i++)
        {
            await gate.WaitAsync(ct).ConfigureAwait(false);
            tasks.Add(RunAsync(i));
        }
        await Task.WhenAll(tasks).ConfigureAwait(false);
        return results;

        async Task RunAsync(int index)
        {
            try
            {
                results[index] = await body(items[index], ct).ConfigureAwait(false);
            }
            catch
            {
                Volatile.Write(ref failed, true);
                throw;
            }
            finally
            {
                gate.Release();
            }
        }
    }
}
