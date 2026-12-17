// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers;
using System.Runtime.InteropServices;
using Apache.Arrow;

namespace EngineeredWood.Arrow;

/// <summary>
/// How a read returns the rows of a batch that a deletion vector or a filter keeps (#1193, #1208): as reference-counted
/// slices of the batch, one per run of kept rows, when they lie in a few runs and are most of it; copied a run at a time
/// when the runs are long enough; else gathered row by row.
/// </summary>
internal static class RowRuns
{
    /// <summary>
    /// The most runs of kept rows a batch is returned as slices of, one batch per run, rather than copied (#1193).
    /// A slice shares the decoded buffers, so it costs no copy, but each is a batch every consumer handles on its own:
    /// measured, about 4.5-5 µs a slice on a Parquet read and through Iceberg's, against 1-2.5 ms to copy the runs of a
    /// 512k-row batch. Slicing wins up to a few hundred runs; this stays well below that.
    /// </summary>
    internal const int MaxSliceRuns = 32;

    /// <summary>
    /// The smallest share of a batch's rows that must be kept for it to be returned as slices. The slices keep every
    /// decoded buffer alive, the rows they leave out included, until the last of them is disposed; a copy keeps only
    /// what it selects. Below half, the rows left out would cost more memory than the rows kept, and the copy is cheap.
    /// </summary>
    internal const double MinSliceKeptShare = 0.5;

    /// <summary>
    /// The shortest mean run of kept rows for which a gather copies the runs whole (<see cref="ArrowCompute.TakeRuns"/>)
    /// rather than row by row (#1193). Measured: copying runs wins down to a mean of about 4 rows and loses at 1.
    /// </summary>
    internal const int MinRunMean = 4;

    /// <summary>Whether a batch of <paramref name="rows"/> rows, <paramref name="kept"/> of them kept in
    /// <paramref name="runs"/> runs, is returned as one slice per run.</summary>
    internal static bool Slices(int rows, int kept, int runs) =>
        runs <= MaxSliceRuns && kept >= rows * MinSliceKeptShare;

    /// <summary>Whether a gather of <paramref name="kept"/> rows in <paramref name="runs"/> runs copies the runs
    /// whole.</summary>
    internal static bool CopiesRuns(int kept, int runs) => kept >= (long)runs * MinRunMean;

    /// <summary>How many runs of consecutive rows <paramref name="indices"/> lists, one after another.</summary>
    internal static int Count(ReadOnlySpan<int> indices)
    {
        if (indices.IsEmpty)
            return 0;
        int runs = 1;
        for (int i = 1; i < indices.Length; i++)
        {
            if (indices[i] != indices[i - 1] + 1)
                runs++;
        }

        return runs;
    }

    /// <summary>The runs <see cref="Count"/> counts, as each one's first row and length, into spans that hold at least
    /// that many. <paramref name="indices"/> must not be empty.</summary>
    internal static void ToRuns(ReadOnlySpan<int> indices, Span<int> starts, Span<int> lengths)
    {
        int run = 0;
        starts[0] = indices[0];
        for (int i = 1; i < indices.Length; i++)
        {
            if (indices[i] != indices[i - 1] + 1)
            {
                lengths[run] = indices[i - 1] - starts[run] + 1;
                starts[++run] = indices[i];
            }
        }

        lengths[run] = indices[^1] - starts[run] + 1;
    }

    /// <summary>
    /// The rows at <paramref name="indices"/> of the columns <paramref name="keep"/> accepts (by field name; null keeps
    /// every column), as a new batch. The input batch is left for the caller to release. Rows in long enough runs
    /// (<see cref="CopiesRuns"/>) are copied a run at a time.
    /// </summary>
    internal static RecordBatch Gather(RecordBatch batch, ReadOnlySpan<int> indices, Func<string, bool>? keep = null) =>
        Gather(batch, indices, Count(indices), keep);

    /// <summary><see cref="Gather(RecordBatch, ReadOnlySpan{int}, Func{string, bool})"/> for a caller that has counted
    /// the <paramref name="runs"/> of <paramref name="indices"/> already: a pass over them saved.</summary>
    internal static RecordBatch Gather(RecordBatch batch, ReadOnlySpan<int> indices, int runs, Func<string, bool>? keep = null)
    {
        int[]? starts = null, lengths = null;
        var fields = new List<Field>(batch.ColumnCount);
        var arrays = new List<IArrowArray>(batch.ColumnCount);
        try
        {
            if (runs > 0 && CopiesRuns(indices.Length, runs))
            {
                starts = ArrayPool<int>.Shared.Rent(runs);
                lengths = ArrayPool<int>.Shared.Rent(runs);
                ToRuns(indices, starts, lengths);
            }

            for (int i = 0; i < batch.ColumnCount; i++)
            {
                var field = batch.Schema.GetFieldByIndex(i);
                if (keep is not null && !keep(field.Name))
                    continue;
                fields.Add(field);
                arrays.Add(starts is null
                    ? ArrowCompute.Take(batch.Column(i), indices)
                    : ArrowCompute.TakeRuns(batch.Column(i), starts.AsSpan(0, runs), lengths.AsSpan(0, runs)));
            }
        }
        catch
        {
            ReleaseBuilt(arrays, batch);
            throw;
        }
        finally
        {
            if (starts is not null)
                ArrayPool<int>.Shared.Return(starts);
            if (lengths is not null)
                ArrayPool<int>.Shared.Return(lengths);
        }

        var schema = keep is null ? batch.Schema : new Apache.Arrow.Schema(fields, batch.Schema.Metadata);
        return new RecordBatch(schema, arrays, indices.Length);
    }

    /// <summary>
    /// Releases what a failed gather built, but none of <paramref name="source"/>'s memory. A gathered column can hold
    /// the source's own (a dictionary column's dictionary, a view column's data buffers), with no reference of its own,
    /// so disposing the column would free them under the source: it is released buffer by buffer, each one kept when
    /// the source holds memory of the same allocation (as <c>RawBatchBuffers</c> compares them).
    /// </summary>
    private static void ReleaseBuilt(List<IArrowArray> built, RecordBatch source)
    {
        var sourceAllocations = new HashSet<object>();
        for (int c = 0; c < source.ColumnCount; c++)
            Allocations(source.Column(c).Data, sourceAllocations);

        foreach (var array in built)
            Release(array.Data, sourceAllocations);
    }

    private static void Allocations(ArrayData data, HashSet<object> into)
    {
        foreach (var buffer in data.Buffers ?? [])
        {
            if (!buffer.IsEmpty && AllocationOf(buffer.Memory) is { } allocation)
                into.Add(allocation);
        }

        foreach (var child in data.Children ?? [])
        {
            if (child is not null)
                Allocations(child, into);
        }

        if (data.Dictionary is { } dictionary)
            Allocations(dictionary, into);
    }

    private static void Release(ArrayData data, HashSet<object> sourceAllocations)
    {
        foreach (var buffer in data.Buffers ?? [])
        {
            // Memory with no allocation to compare by is kept: releasing it is only safe when nothing else reads it.
            if (!buffer.IsEmpty && AllocationOf(buffer.Memory) is { } allocation && !sourceAllocations.Contains(allocation))
                buffer.Dispose();
        }

        foreach (var child in data.Children ?? [])
        {
            if (child is not null)
                Release(child, sourceAllocations);
        }

        if (data.Dictionary is { } dictionary)
            Release(dictionary, sourceAllocations);
    }

    /// <summary>What <paramref name="memory"/> is a window of: its memory manager (one per native allocation) or its
    /// array. Neither overrides <see cref="object.Equals(object)"/>, so they compare by reference.</summary>
    private static object? AllocationOf(ReadOnlyMemory<byte> memory)
    {
        if (MemoryMarshal.TryGetMemoryManager(memory, out MemoryManager<byte>? manager))
            return manager;
        return MemoryMarshal.TryGetArray(memory, out var segment) ? segment.Array : null;
    }

    /// <summary>The rows at <paramref name="indices"/> of one array, copied as <see cref="Gather(RecordBatch,
    /// ReadOnlySpan{int}, Func{string, bool})"/> copies a batch's.</summary>
    internal static IArrowArray Gather(IArrowArray array, ReadOnlySpan<int> indices) =>
        Gather(array, indices, Count(indices));

    /// <summary><see cref="Gather(IArrowArray, ReadOnlySpan{int})"/> for <paramref name="runs"/> runs, counted
    /// already.</summary>
    internal static IArrowArray Gather(IArrowArray array, ReadOnlySpan<int> indices, int runs)
    {
        if (runs == 0 || !CopiesRuns(indices.Length, runs))
            return ArrowCompute.Take(array, indices);

        int[] starts = ArrayPool<int>.Shared.Rent(runs);
        int[] lengths = ArrayPool<int>.Shared.Rent(runs);
        try
        {
            ToRuns(indices, starts, lengths);
            return ArrowCompute.TakeRuns(array, starts.AsSpan(0, runs), lengths.AsSpan(0, runs));
        }
        finally
        {
            ArrayPool<int>.Shared.Return(starts);
            ArrayPool<int>.Shared.Return(lengths);
        }
    }

    /// <summary>Rows [<paramref name="start"/>, +<paramref name="length"/>) of <paramref name="array"/>, holding a
    /// reference of their own to its buffers (<see cref="ArrayData.SliceShared"/>): the array may be disposed after.</summary>
    internal static IArrowArray Slice(IArrowArray array, int start, int length) =>
        ArrowArrayFactory.BuildArray(array.Data.SliceShared(start, length));

    /// <summary>
    /// Rows [<paramref name="start"/>, +<paramref name="length"/>) of every column of <paramref name="batch"/>, as
    /// <see cref="Slice(IArrowArray, int, int)"/> slices them. On a failure, the columns already sliced are disposed.
    /// </summary>
    internal static RecordBatch Slice(RecordBatch batch, int start, int length)
    {
        var arrays = new IArrowArray[batch.ColumnCount];
        try
        {
            for (int c = 0; c < arrays.Length; c++)
                arrays[c] = Slice(batch.Column(c), start, length);
        }
        catch
        {
            foreach (var array in arrays)
                array?.Dispose();
            throw;
        }

        return new RecordBatch(batch.Schema, arrays, length);
    }
}
