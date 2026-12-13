// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using EngineeredWood.Arrow;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// Sorts rows by their <see cref="SortKeys"/>, holding at most about <c>bufferBytes</c> of them in memory: an external
/// merge sort. Rows are buffered as they are added; when the buffer fills, it is sorted and spilled to a temporary
/// file as a run, and the runs are merged when the rows are read back (<see cref="SortedAsync"/>). Rows that fit in
/// the buffer are sorted in memory, with no file written.
/// </summary>
/// <remarks>
/// The sort is stable: rows with equal keys come out in the order they were added. Runs are uncompressed Arrow IPC
/// streams in a directory of their own under the spill directory, deleted on disposal.
/// </remarks>
internal sealed class ExternalSorter : IAsyncDisposable
{
    /// <summary>The most rows in one sorted batch, written to a run or returned.</summary>
    internal const int ChunkRows = 64 * 1024;

    private readonly SortKeys _keys;
    private readonly long _bufferBytes;
    private readonly string _spillRoot;
    private readonly List<RecordBatch> _buffer = new();
    private readonly List<string> _runs = new();
    private long _buffered;
    private string? _spillDirectory;
    private Apache.Arrow.Schema? _schema;
    private bool _disposed;

    public ExternalSorter(SortKeys keys, long bufferBytes, string spillRoot)
    {
        _keys = keys;
        _bufferBytes = bufferBytes;
        _spillRoot = spillRoot;
    }

    /// <summary>The rows added.</summary>
    public long RowCount { get; private set; }

    /// <summary>The runs spilled so far.</summary>
    public int RunCount => _runs.Count;

    /// <summary>Adds a batch's rows, taking ownership of it.</summary>
    public async ValueTask AddAsync(RecordBatch batch, CancellationToken cancellationToken)
    {
        if (batch.Length == 0)
        {
            batch.Dispose();
            return;
        }

        _schema ??= batch.Schema;
        _buffer.Add(batch);
        RowCount += batch.Length;
        _buffered += ArrowSizes.EstimatedBytes(batch);
        if (_buffered >= _bufferBytes)
            await SpillAsync(cancellationToken).ConfigureAwait(false);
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

        var cursors = new List<Cursor>(_runs.Count);
        try
        {
            for (int run = 0; run < _runs.Count; run++)
            {
                var cursor = new Cursor(run, _runs[run], _schema!, _keys);
                cursors.Add(cursor);
                if (await cursor.AdvanceBatchAsync(cancellationToken).ConfigureAwait(false))
                    Push(cursor);
            }

            var heap = _heap;
            while (heap.Count > 0)
            {
                var top = Pop();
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
                    Push(top);
            }
        }
        finally
        {
            _heap.Clear();
            foreach (var cursor in cursors)
                cursor.Dispose();
        }
    }

    // A binary heap of cursors by their current row, ties broken by run, so the merge is stable.
    private readonly List<Cursor> _heap = new();

    private bool Before(Cursor a, int row, Cursor b)
    {
        int c = _keys.Compare(a.Keys!, row, b.Keys!, b.Row);
        return c < 0 || (c == 0 && a.Run < b.Run);
    }

    private bool Less(Cursor a, Cursor b) => Before(a, a.Row, b);

    private void Push(Cursor cursor)
    {
        _heap.Add(cursor);
        int i = _heap.Count - 1;
        while (i > 0)
        {
            int parent = (i - 1) / 2;
            if (!Less(_heap[i], _heap[parent]))
                break;
            (_heap[i], _heap[parent]) = (_heap[parent], _heap[i]);
            i = parent;
        }
    }

    private Cursor Pop()
    {
        var top = _heap[0];
        var last = _heap[_heap.Count - 1];
        _heap.RemoveAt(_heap.Count - 1);
        if (_heap.Count > 0)
        {
            _heap[0] = last;
            int i = 0;
            while (true)
            {
                int left = 2 * i + 1, right = left + 1, least = i;
                if (left < _heap.Count && Less(_heap[left], _heap[least]))
                    least = left;
                if (right < _heap.Count && Less(_heap[right], _heap[least]))
                    least = right;
                if (least == i)
                    break;
                (_heap[i], _heap[least]) = (_heap[least], _heap[i]);
                i = least;
            }
        }

        return top;
    }

    /// <summary>The buffered rows as one batch, and the order of its rows. The buffer is emptied.</summary>
    private (RecordBatch All, int[] Order) SortBuffer()
    {
        RecordBatch all;
        if (_buffer.Count == 1)
        {
            all = _buffer[0];
        }
        else
        {
            var columns = new IArrowArray[_schema!.FieldsList.Count];
            for (int c = 0; c < columns.Length; c++)
                columns[c] = ArrowCompute.Concatenate(_buffer.Select(b => b.Column(c)).ToList());
            all = new RecordBatch(_schema, columns, _buffer.Sum(b => b.Length));
            foreach (var batch in _buffer)
                batch.Dispose();
        }

        _buffer.Clear();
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
        var (all, order) = SortBuffer();
        using (all)
        {
            if (_spillDirectory is null)
            {
                _spillDirectory = Path.Combine(_spillRoot, "ew-iceberg-sort-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(_spillDirectory);
            }

            string path = Path.Combine(_spillDirectory, $"run-{_runs.Count:D5}.arrows");
            _runs.Add(path);
            using var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 1 << 16, useAsync: true);
            using var writer = new ArrowStreamWriter(stream, all.Schema, leaveOpen: true);
            for (int start = 0; start < order.Length; start += ChunkRows)
            {
                using var chunk = ArrowCompute.Take(
                    all, all.Schema, new ReadOnlySpan<int>(order, start, Math.Min(ChunkRows, order.Length - start)));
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
