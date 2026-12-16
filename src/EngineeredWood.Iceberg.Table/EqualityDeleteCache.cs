// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// The equality-delete rows an <see cref="IcebergTableReader"/> has loaded, kept so that a delete file shared by many
/// data files (a partition-scoped one, say) is read and hashed once rather than once per task (#1057 part 4), as Iceberg
/// Java's <c>BaseDeleteLoader.getOrLoad</c> keeps them per executor.
/// </summary>
/// <remarks>
/// <para>An entry is loaded once however many tasks ask for it at the same time: the first asks, the others wait for
/// its load. A load that fails is not kept: those waiting share its failure, and the next to ask loads again. A load
/// cancelled by the task that started it is not shared: a waiter whose own token is not cancelled loads again.</para>
/// <para>At most <see cref="MaxBytes"/> of loaded entries are kept, by their estimated size, the least recently used
/// dropped first; an entry larger than that on its own is handed to those waiting for it and not kept. An entry is
/// charged <see cref="EntryBytes"/> for its bookkeeping as well as its value's size, so that empty values, which a
/// table's empty delete files load as, are bounded too. A dropped entry
/// a task still holds lives on until the task lets go of it. The bytes are not charged to a
/// <see cref="EngineeredWood.Memory.MemoryBudget"/>: the Iceberg reader takes none yet (#719).</para>
/// <para>Thread-safe.</para>
/// </remarks>
internal sealed class EqualityDeleteCache
{
    /// <summary>The default <see cref="MaxBytes"/>: 256 MiB.</summary>
    public const long DefaultMaxBytes = 256L << 20;

    private readonly object _gate = new();
    private readonly Dictionary<string, Entry> _entries = new(StringComparer.Ordinal);

    // The loaded entries kept, least recently used first. An entry still loading is in _entries but not here.
    private readonly LinkedList<string> _recency = new();
    private long _bytes;

    /// <summary>A cache that keeps at most <paramref name="maxBytes"/> of loaded entries.</summary>
    public EqualityDeleteCache(long maxBytes = DefaultMaxBytes)
    {
        if (maxBytes < 0)
            throw new ArgumentOutOfRangeException(nameof(maxBytes), maxBytes, "Must not be negative.");
        MaxBytes = maxBytes;
    }

    /// <summary>
    /// The estimated bytes an entry costs besides its value: its key string and its bookkeeping (the entry, its completion
    /// source and task, its recency node and its dictionary slot).
    /// </summary>
    public static long EntryBytes(string key) => 200 + 2L * key.Length;

    /// <summary>The most bytes of loaded entries kept at once, by their estimated size.</summary>
    public long MaxBytes { get; }

    /// <summary>The estimated bytes of the entries kept now.</summary>
    public long Bytes
    {
        get { lock (_gate) return _bytes; }
    }

    /// <summary>How many entries are kept now, not counting those still loading.</summary>
    public int Count
    {
        get { lock (_gate) return _recency.Count; }
    }

    /// <summary>How many loads this cache has started: for tests, to see that a shared entry loads once.</summary>
    public int Loads
    {
        get { lock (_gate) return _loads; }
    }

    private int _loads;

    /// <summary>
    /// The value kept under <paramref name="key"/>, or the one <paramref name="load"/> returns, with its estimated size
    /// in bytes, when there is none; loaded once for all who ask at the same time.
    /// </summary>
    public async Task<T> GetOrLoadAsync<T>(
        string key, Func<CancellationToken, Task<(T Value, long Bytes)>> load, CancellationToken cancellationToken)
        where T : class
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Entry entry;
            bool owner = false;
            lock (_gate)
            {
                if (_entries.TryGetValue(key, out entry!))
                {
                    if (entry.Node is { } node)
                    {
                        _recency.Remove(node);
                        _recency.AddLast(node);
                    }
                }
                else
                {
                    entry = new Entry();
                    _entries[key] = entry;
                    owner = true;
                    _loads++;
                }
            }

            if (owner)
                return (T)await LoadAsync(key, entry, load, cancellationToken).ConfigureAwait(false);

            try
            {
                return (T)await WaitAsync(entry.Loaded.Task, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && entry.Loaded.Task.IsCanceled)
            {
                // The task that started the load was cancelled, not this one: load it again.
            }
        }
    }

    private async Task<object> LoadAsync<T>(
        string key, Entry entry, Func<CancellationToken, Task<(T Value, long Bytes)>> load, CancellationToken cancellationToken)
        where T : class
    {
        (T Value, long Bytes) loaded;
        try
        {
            loaded = await load(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            lock (_gate)
                _entries.Remove(key);
            if (e is OperationCanceledException && cancellationToken.IsCancellationRequested)
                entry.Loaded.TrySetCanceled(cancellationToken);
            else
                entry.Loaded.TrySetException(e);
            _ = entry.Loaded.Task.Exception; // observed: thrown here, and to whoever waits
            throw;
        }

        long bytes = loaded.Bytes + EntryBytes(key);
        lock (_gate)
        {
            if (bytes > MaxBytes)
            {
                // Too large to keep: those waiting get it, the next to ask loads it again.
                _entries.Remove(key);
            }
            else
            {
                entry.Bytes = bytes;
                entry.Node = _recency.AddLast(key);
                _bytes += bytes;
                while (_bytes > MaxBytes && _recency.First is { } oldest && oldest != entry.Node)
                {
                    _recency.RemoveFirst();
                    _bytes -= _entries[oldest.Value].Bytes;
                    _entries.Remove(oldest.Value);
                }
            }
        }
        entry.Loaded.TrySetResult(loaded.Value);
        return loaded.Value;
    }

    private static async Task<object> WaitAsync(Task<object> task, CancellationToken cancellationToken)
    {
#if NET
        return await task.WaitAsync(cancellationToken).ConfigureAwait(false);
#else
        if (cancellationToken.CanBeCanceled && !task.IsCompleted)
        {
            var cancelled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using (cancellationToken.Register(static s => ((TaskCompletionSource<bool>)s!).TrySetResult(true), cancelled))
                await Task.WhenAny(task, cancelled.Task).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
        }
        return await task.ConfigureAwait(false);
#endif
    }

    private sealed class Entry
    {
        public TaskCompletionSource<object> Loaded { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Its place in the recency list once loaded and kept; null while it loads.</summary>
        public LinkedListNode<string>? Node { get; set; }

        public long Bytes { get; set; }
    }
}
