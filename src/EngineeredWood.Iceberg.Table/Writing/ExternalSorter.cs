// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using EngineeredWood.Arrow;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// Sorts rows by their <see cref="SortKeys"/>, holding at most about <c>bufferBytes</c> of them in memory: an external
/// merge sort. Rows are buffered as they are added (a batch larger than the room left, a slice at a time); when the
/// buffer fills, it is sorted and spilled to a temporary
/// file as a run, and the runs are merged when the rows are read back (<see cref="SortedAsync"/>). Rows that fit in
/// the buffer are sorted in memory, with no file written.
/// </summary>
/// <remarks>
/// <para>The sort is stable: rows with equal keys come out in the order they were added. Runs are uncompressed Arrow
/// IPC streams in a directory of their own under the spill directory, deleted on disposal.</para>
/// <para>A merge reads at most <c>maxFanIn</c> runs at once; more runs are first merged, that many at a time, into
/// longer runs. A run's batches are sized so that one batch of each of <c>maxFanIn</c> runs takes about half the
/// buffer, so the merge holds about as much as the buffer did, however many runs there are.</para>
/// </remarks>
internal sealed class ExternalSorter : IAsyncDisposable
{
    /// <summary>The most rows in one sorted batch, written to a run or returned.</summary>
    internal const int ChunkRows = 64 * 1024;

    /// <summary>The most runs one merge reads at once, by default.</summary>
    internal const int DefaultMaxFanIn = 64;

    private readonly SortKeys _keys;
    private readonly long _bufferBytes;
    private readonly string _spillRoot;
    private readonly int _maxFanIn;
    private readonly List<RecordBatch> _buffer = new();
    private readonly List<string> _runs = new();
    private long _buffered;
    private int _runChunkRows = ChunkRows;
    private int _nextRun;
    private string? _spillDirectory;
    private Apache.Arrow.Schema? _schema;
    private bool _disposed;

    public ExternalSorter(SortKeys keys, long bufferBytes, string spillRoot, int maxFanIn = DefaultMaxFanIn)
    {
        if (maxFanIn < 2)
            throw new ArgumentOutOfRangeException(nameof(maxFanIn), maxFanIn, "A merge must read at least two runs.");
        _keys = keys;
        _bufferBytes = bufferBytes;
        _spillRoot = spillRoot;
        _maxFanIn = maxFanIn;
    }

    /// <summary>The rows added.</summary>
    public long RowCount { get; private set; }

    /// <summary>The runs spilled so far.</summary>
    public int RunCount => _runs.Count;

    /// <summary>The merges of runs into longer runs, before the last merge (none for <c>maxFanIn</c> runs or
    /// fewer).</summary>
    public int IntermediateMerges { get; private set; }

    /// <summary>The most rows in one batch of a run.</summary>
    internal int RunChunkRows => _runChunkRows;

    /// <summary>
    /// Adds a batch's rows, taking ownership of it. A batch larger than the room left in the buffer is added a slice at
    /// a time, each spilled as it fills the buffer, so the keys a spill computes (a z-value's, as many bytes a row
    /// whatever the rows hold) stay within about the buffer, however large the batch.
    /// </summary>
    public async ValueTask AddAsync(RecordBatch batch, CancellationToken cancellationToken)
    {
        if (batch.Length == 0)
        {
            batch.Dispose();
            return;
        }

        _schema ??= batch.Schema;
        RowCount += batch.Length;
        long arrowBytes = ArrowSizes.EstimatedBytes(batch);
        long bytes = arrowBytes + (long)batch.Length * _keys.FixedKeyBytesPerRow;
        if (_buffered + bytes <= _bufferBytes)
        {
            _buffer.Add(batch);
            _buffered += bytes;
            if (_buffered >= _bufferBytes)
                await SpillAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        using (batch)
        {
            long bytesPerRow = Math.Max(1, arrowBytes / batch.Length + _keys.FixedKeyBytesPerRow);
            for (int offset = 0; offset < batch.Length;)
            {
                // Enough rows to fill the buffer, and at least one.
                long room = Math.Max(1, _bufferBytes - _buffered);
                int count = (int)Math.Min(batch.Length - offset, Math.Max(1, (room + bytesPerRow - 1) / bytesPerRow));
                _buffer.Add(Slice(batch, offset, count));
                _buffered += count * bytesPerRow;
                offset += count;
                if (_buffered >= _bufferBytes)
                    await SpillAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>Rows of <paramref name="batch"/> sharing its buffers, reference-counted: disposing the slice releases
    /// only its own hold on them.</summary>
    private static RecordBatch Slice(RecordBatch batch, int offset, int count)
    {
        var columns = new IArrowArray[batch.ColumnCount];
        for (int c = 0; c < columns.Length; c++)
            columns[c] = ArrowArrayFactory.BuildArray(batch.Column(c).Data.SliceShared(offset, count));
        return new RecordBatch(batch.Schema, columns, count);
    }

    /// <summary>
    /// The rows in order, as runs of consecutive rows of a batch, each with the batch's keys. A batch is valid until the
    /// enumeration moves on.
    /// </summary>
    public async IAsyncEnumerable<SortedRows> SortedAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        if (RowCount == 0)
            yield break;

        if (_runs.Count == 0)
        {
            var (all, order) = SortBuffer();
            using (all)
            {
                for (int start = 0; start < order.Length; start += ChunkRows)
                {
                    using var chunk = ArrowCompute.Take(
                        all, all.Schema, new ReadOnlySpan<int>(order, start, Math.Min(ChunkRows, order.Length - start)));
                    yield return new SortedRows(chunk, _keys.Of(chunk), 0, chunk.Length);
                }
            }

            yield break;
        }

        if (_buffer.Count > 0)
            await SpillAsync(cancellationToken).ConfigureAwait(false);

        // Merges consecutive runs, so a merged run's rows keep their order among the runs that follow: still stable.
        var runs = new List<string>(_runs);
        while (runs.Count > _maxFanIn)
        {
            var merged = new List<string>();
            for (int i = 0; i < runs.Count; i += _maxFanIn)
            {
                var group = runs.GetRange(i, Math.Min(_maxFanIn, runs.Count - i));
                if (group.Count == 1)
                {
                    merged.Add(group[0]);
                    continue;
                }

                merged.Add(await MergeToRunAsync(group, cancellationToken).ConfigureAwait(false));
                IntermediateMerges++;
                foreach (string path in group)
                    File.Delete(path);
            }

            runs = merged;
        }

        await foreach (var rows in MergeAsync(runs, cancellationToken).ConfigureAwait(false))
            yield return rows;
    }

    /// <summary>The rows of <paramref name="runs"/> merged, as stretches of a run's batch; a batch is valid until the
    /// enumeration moves on.</summary>
    private async IAsyncEnumerable<SortedRows> MergeAsync(
        IReadOnlyList<string> runs, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var heap = new List<Cursor>(runs.Count);
        var cursors = new List<Cursor>(runs.Count);
        try
        {
            for (int run = 0; run < runs.Count; run++)
            {
                var cursor = new Cursor(run, runs[run], _schema!, _keys);
                cursors.Add(cursor);
                if (await cursor.AdvanceBatchAsync(cancellationToken).ConfigureAwait(false))
                    Push(heap, cursor);
            }

            while (heap.Count > 0)
            {
                var top = Pop(heap);
                // The rows of this run that come before the next run's current row: a sorted stretch, found by halving.
                int end = top.Batch!.Length;
                if (heap.Count > 0)
                {
                    var next = heap[0];
                    int lo = top.Row + 1, hi = end;
                    while (lo < hi)
                    {
                        int mid = lo + ((hi - lo) >> 1);
                        if (Before(top, mid, next))
                            lo = mid + 1;
                        else
                            hi = mid;
                    }
                    end = lo;
                }

                yield return new SortedRows(top.Batch, top.Keys!, top.Row, end - top.Row);
                top.Row = end;
                if (top.Row < top.Batch.Length || await top.AdvanceBatchAsync(cancellationToken).ConfigureAwait(false))
                    Push(heap, top);
            }
        }
        finally
        {
            foreach (var cursor in cursors)
                cursor.Dispose();
        }
    }

    /// <summary>Merges <paramref name="runs"/> into a new run, in batches of the runs' size.</summary>
    private async ValueTask<string> MergeToRunAsync(IReadOnlyList<string> runs, CancellationToken cancellationToken)
    {
        string path = NewRunPath();
        using var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 1 << 16, useAsync: true);
        using var writer = new ArrowStreamWriter(stream, _schema!, leaveOpen: true);
        var pending = new List<RecordBatch>();
        int pendingRows = 0;
        try
        {
            await foreach (var rows in MergeAsync(runs, cancellationToken).ConfigureAwait(false))
            {
                // Copied: the run's batch is disposed when its cursor moves on.
                var indices = new int[rows.Length];
                for (int i = 0; i < indices.Length; i++)
                    indices[i] = rows.Offset + i;
                pending.Add(ArrowCompute.Take(rows.Batch, _schema!, indices));
                pendingRows += rows.Length;
                if (pendingRows >= _runChunkRows)
                {
                    using (var chunk = Concatenate(pending))
                        await writer.WriteRecordBatchAsync(chunk, cancellationToken).ConfigureAwait(false);
                    pendingRows = 0;
                }
            }

            if (pending.Count > 0)
            {
                using var chunk = Concatenate(pending);
                await writer.WriteRecordBatchAsync(chunk, cancellationToken).ConfigureAwait(false);
            }

            await writer.WriteEndAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            foreach (var batch in pending)
                batch.Dispose();
        }

        return path;
    }

    /// <summary>The rows of <paramref name="batches"/> as one batch; the batches are disposed and the list
    /// emptied.</summary>
    private RecordBatch Concatenate(List<RecordBatch> batches)
    {
        if (batches.Count == 1)
        {
            var only = batches[0];
            batches.Clear();
            return only;
        }

        var columns = new IArrowArray[_schema!.FieldsList.Count];
        for (int c = 0; c < columns.Length; c++)
            columns[c] = ArrowCompute.Concatenate(batches.Select(b => b.Column(c)).ToList());
        var all = new RecordBatch(_schema, columns, batches.Sum(b => b.Length));
        foreach (var batch in batches)
            batch.Dispose();
        batches.Clear();
        return all;
    }

    private string NewRunPath()
    {
        if (_spillDirectory is null)
        {
            _spillDirectory = Path.Combine(_spillRoot, "ew-iceberg-sort-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(_spillDirectory);
        }

        return Path.Combine(_spillDirectory, $"run-{_nextRun++:D5}.arrows");
    }

    // A binary heap of cursors by their current row, ties broken by run, so the merge is stable.
    private bool Before(Cursor a, int row, Cursor b)
    {
        int c = _keys.Compare(a.Keys!, row, b.Keys!, b.Row);
        return c < 0 || (c == 0 && a.Run < b.Run);
    }

    private bool Less(Cursor a, Cursor b) => Before(a, a.Row, b);

    private void Push(List<Cursor> heap, Cursor cursor)
    {
        heap.Add(cursor);
        int i = heap.Count - 1;
        while (i > 0)
        {
            int parent = (i - 1) / 2;
            if (!Less(heap[i], heap[parent]))
                break;
            (heap[i], heap[parent]) = (heap[parent], heap[i]);
            i = parent;
        }
    }

    private Cursor Pop(List<Cursor> heap)
    {
        var top = heap[0];
        var last = heap[heap.Count - 1];
        heap.RemoveAt(heap.Count - 1);
        if (heap.Count > 0)
        {
            heap[0] = last;
            int i = 0;
            while (true)
            {
                int left = 2 * i + 1, right = left + 1, least = i;
                if (left < heap.Count && Less(heap[left], heap[least]))
                    least = left;
                if (right < heap.Count && Less(heap[right], heap[least]))
                    least = right;
                if (least == i)
                    break;
                (heap[i], heap[least]) = (heap[least], heap[i]);
                i = least;
            }
        }

        return top;
    }

    /// <summary>The buffered rows as one batch, and the order of its rows. The buffer is emptied.</summary>
    private (RecordBatch All, int[] Order) SortBuffer()
    {
        var all = Concatenate(_buffer);
        _buffered = 0;

        var keys = _keys.Of(all);
        var order = new int[all.Length];
        for (int i = 0; i < order.Length; i++)
            order[i] = i;
        // Ties broken by position: a stable order.
        System.Array.Sort(order, (x, y) =>
        {
            int c = _keys.Compare(keys, x, keys, y);
            return c != 0 ? c : x.CompareTo(y);
        });
        return (all, order);
    }

    /// <summary>Sorts the buffer and writes it to a new run.</summary>
    private async ValueTask SpillAsync(CancellationToken cancellationToken)
    {
        long bytes = _buffered;
        var (all, order) = SortBuffer();
        using (all)
        {
            // Batches small enough that one from each of maxFanIn runs fills half the buffer.
            long bytesPerRow = Math.Max(1, bytes / Math.Max(1, all.Length));
            long rows = _bufferBytes / (2L * _maxFanIn * bytesPerRow);
            _runChunkRows = (int)Math.Min(_runChunkRows, Math.Max(1, rows));
            string path = NewRunPath();
            _runs.Add(path);
            using var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 1 << 16, useAsync: true);
            using var writer = new ArrowStreamWriter(stream, all.Schema, leaveOpen: true);
            for (int start = 0; start < order.Length; start += _runChunkRows)
            {
                using var chunk = ArrowCompute.Take(
                    all, all.Schema, new ReadOnlySpan<int>(order, start, Math.Min(_runChunkRows, order.Length - start)));
                await writer.WriteRecordBatchAsync(chunk, cancellationToken).ConfigureAwait(false);
            }

            await writer.WriteEndAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public ValueTask DisposeAsync()
    {
        if (_disposed)
            return default;
        _disposed = true;
        foreach (var batch in _buffer)
            batch.Dispose();
        _buffer.Clear();
        if (_spillDirectory is not null)
        {
            try
            {
                Directory.Delete(_spillDirectory, recursive: true);
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
            }
        }

        return default;
    }

    /// <summary>A run being read back: its current batch, that batch's keys and the next row to merge.</summary>
    private sealed class Cursor(int run, string path, Apache.Arrow.Schema schema, SortKeys keys) : IDisposable
    {
        private readonly FileStream _stream = new(path, FileMode.Open, FileAccess.Read, FileShare.Read, 1 << 16, useAsync: true);
        private ArrowStreamReader? _reader;

        public int Run { get; } = run;

        public RecordBatch? Batch { get; private set; }

        public KeyBlock? Keys { get; private set; }

        public int Row { get; set; }

        /// <summary>Moves to the run's next non-empty batch, disposing the current one; false at the end.</summary>
        public async ValueTask<bool> AdvanceBatchAsync(CancellationToken cancellationToken)
        {
            _reader ??= new ArrowStreamReader(_stream, leaveOpen: true);
            Batch?.Dispose();
            Batch = null;
            Keys = null;
            while (true)
            {
                var read = await _reader.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false);
                if (read is null)
                    return false;
                if (read.Length == 0)
                {
                    read.Dispose();
                    continue;
                }

                // Under the schema the rows were added with, field metadata and all.
                var columns = Enumerable.Range(0, read.ColumnCount).Select(read.Column).ToList();
                Batch = new RecordBatch(schema, columns, read.Length);
                Keys = keys.Of(Batch);
                Row = 0;
                return true;
            }
        }

        public void Dispose()
        {
            Batch?.Dispose();
            Batch = null;
            _reader?.Dispose();
            _stream.Dispose();
        }
    }
}

/// <summary><paramref name="Length"/> sorted rows of <paramref name="Batch"/> from <paramref name="Offset"/>, with the
/// batch's sort keys.</summary>
internal readonly record struct SortedRows(RecordBatch Batch, KeyBlock Keys, int Offset, int Length);
