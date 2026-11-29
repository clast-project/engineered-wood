// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>Every file a table's metadata reaches, for a drop or purge to delete (#983).</summary>
internal static class TableFiles
{
    /// <summary>How many files are read or deleted at once.</summary>
    private const int Concurrency = 16;

    /// <summary>
    /// The files a table's metadata reaches other than its data and delete files, each once however many snapshots
    /// name it: manifest lists, manifests and statistics files (<see cref="MetadataFiles.Files"/>), and the manifests
    /// again with the snapshot that lists them, for <see cref="ForEachContentFileAsync"/> to read. Strict, a manifest
    /// list that is missing or cannot be read throws; not strict, it is skipped.
    /// </summary>
    public static async ValueTask<MetadataFiles> MetadataFilesAsync(
        ITableFileSystem fs, TableMetadata metadata, bool strict, CancellationToken ct)
    {
        var seen = new HashSet<string>(LocationComparer.Instance);
        var files = new List<string>();

        var lists = metadata.Snapshots.Where(s => seen.Add(s.ManifestList)).ToList();
        foreach (var snapshot in lists)
            files.Add(snapshot.ManifestList);
        foreach (var path in (metadata.Statistics ?? []).Select(s => s.StatisticsPath)
            .Concat((metadata.PartitionStatistics ?? []).Select(s => s.StatisticsPath)))
        {
            if (seen.Add(path))
                files.Add(path);
        }

        // Manifests are shared between snapshots, so the lists are read first and each manifest kept once.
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
        return new MetadataFiles(files, manifests);
    }

    /// <summary>
    /// <para>Reads each of <paramref name="manifests"/> and runs <paramref name="body"/> over the data and delete
    /// files it lists, in any status (a file a manifest records as deleted may still be on storage), each once per
    /// manifest: a file several manifests list is visited once for each. At most <see cref="Concurrency"/>
    /// manifests are read at once, and a worker visits its manifest's files one at a time, so memory scales with the
    /// manifests in flight rather than with the table (#1027). <paramref name="body"/> runs on several workers at
    /// once.</para>
    /// <para>A manifest that is missing or cannot be read throws, unless <paramref name="skipMissing"/> and it is
    /// missing (before or during the read): it is then skipped.</para>
    /// </summary>
    public static ValueTask ForEachContentFileAsync(
        ITableFileSystem fs, TableMetadata metadata, IReadOnlyList<(Snapshot Snapshot, ManifestListEntry Entry)> manifests,
        bool skipMissing, Func<string, CancellationToken, ValueTask> body, CancellationToken ct) =>
        ForEachAsync(manifests.Count, async (i, token) =>
        {
            var (snapshot, entry) = manifests[i];
            DecodedManifest decoded;
            try
            {
                decoded = await ManifestIO.ReadSnapshotManifestDecodedAsync(fs, metadata, snapshot, entry, token)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (skipMissing && ex is not OperationCanceledException)
            {
                // A backend reports a file deleted after the existence check in its own way (S3 throws its own
                // exception, not FileNotFoundException), so whether it is gone is asked again.
                if (ex is FileNotFoundException || !await fs.ExistsAsync(entry.ManifestPath, token).ConfigureAwait(false))
                    return;
                throw;
            }
            // Deletion vectors share a Puffin file, several of them in one manifest, so a manifest can list a file
            // more than once.
            var visited = new HashSet<string>(LocationComparer.Instance);
            foreach (var e in decoded.Entries)
            {
                token.ThrowIfCancellationRequested();
                if (visited.Add(e.DataFile.FilePath))
                    await body(e.DataFile.FilePath, token).ConfigureAwait(false);
            }
        }, ct);

    /// <summary>Deletes <paramref name="files"/>, several at once.</summary>
    public static ValueTask DeleteAsync(ITableFileSystem fs, IReadOnlyList<string> files, CancellationToken ct) =>
        ForEachAsync(files.Count, (i, token) => fs.DeleteAsync(files[i], token), ct);

    /// <summary>Runs <paramref name="body"/> over <paramref name="items"/> as <see cref="ForEachAsync"/> does,
    /// returning the results in order.</summary>
    private static async ValueTask<TResult[]> MapAsync<T, TResult>(
        IReadOnlyList<T> items, Func<T, CancellationToken, ValueTask<TResult>> body, CancellationToken ct)
    {
        var results = new TResult[items.Count];
        await ForEachAsync(items.Count, async (i, token) =>
            results[i] = await body(items[i], token).ConfigureAwait(false), ct).ConfigureAwait(false);
        return results;
    }

    /// <summary>
    /// <para>Runs <paramref name="body"/> for each index below <paramref name="count"/>, on at most
    /// <see cref="Concurrency"/> workers that each take the next index when they finish one, so the cost is the
    /// same for a million items as for a few.</para>
    /// <para>Once a worker sees a failure or a cancellation it starts no further operation; one that another
    /// worker was starting at the same moment may still run. This returns only once every operation started has
    /// finished, so none is still running against storage afterwards. A failure of an operation is thrown in
    /// preference to the cancellation.</para>
    /// </summary>
    private static async ValueTask ForEachAsync(
        int count, Func<int, CancellationToken, ValueTask> body, CancellationToken ct)
    {
        var next = -1;
        var failed = 0;
        var workers = new Task[Math.Min(Concurrency, count)];
        for (var w = 0; w < workers.Length; w++)
            workers[w] = WorkerAsync();

        try
        {
            await Task.WhenAll(workers).ConfigureAwait(false);
        }
        catch
        {
            var failure = workers
                .Where(t => t.IsFaulted)
                .SelectMany(t => t.Exception!.InnerExceptions)
                .FirstOrDefault(e => e is not OperationCanceledException);
            if (failure is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
            throw;
        }

        async Task WorkerAsync()
        {
            while (Volatile.Read(ref failed) == 0)
            {
                ct.ThrowIfCancellationRequested();
                var i = Interlocked.Increment(ref next);
                // Checked again: another worker can fail between the loop's check and the claim.
                if (i >= count || Volatile.Read(ref failed) != 0)
                    return;
                try
                {
                    await body(i, ct).ConfigureAwait(false);
                }
                catch
                {
                    Volatile.Write(ref failed, 1);
                    throw;
                }
            }
        }
    }
}

/// <summary>What <see cref="TableFiles.MetadataFilesAsync"/> found.</summary>
/// <param name="Files">The manifest lists, manifests and statistics files, each once.</param>
/// <param name="Manifests">Each manifest once, with a snapshot that lists it.</param>
internal sealed record MetadataFiles(
    List<string> Files, IReadOnlyList<(Snapshot Snapshot, ManifestListEntry Entry)> Manifests);
