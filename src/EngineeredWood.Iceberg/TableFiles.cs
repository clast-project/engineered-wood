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
    /// Whatever ends the run (a failure or cancellation), every operation already started has finished before this
    /// returns or throws, so none is still running against storage, or against the disposed gate, afterwards.
    /// </summary>
    private static async ValueTask<TResult[]> MapAsync<T, TResult>(
        IReadOnlyList<T> items, Func<T, CancellationToken, ValueTask<TResult>> body, CancellationToken ct)
    {
        var results = new TResult[items.Count];
        using var gate = new SemaphoreSlim(Concurrency, Concurrency);
        var tasks = new List<Task>(items.Count);
        var failed = false;
        System.Runtime.ExceptionServices.ExceptionDispatchInfo? cancelled = null;
        try
        {
            for (var i = 0; i < items.Count; i++)
            {
                await gate.WaitAsync(ct).ConfigureAwait(false);
                // An operation can fail while this one waits for its slot.
                if (Volatile.Read(ref failed))
                {
                    gate.Release();
                    break;
                }
                tasks.Add(RunAsync(i));
            }
        }
        catch (OperationCanceledException ex)
        {
            cancelled = System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex);
        }

        // A failure of an operation is the more useful exception, so it wins over the cancellation.
        await Task.WhenAll(tasks).ConfigureAwait(false);
        cancelled?.Throw();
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
