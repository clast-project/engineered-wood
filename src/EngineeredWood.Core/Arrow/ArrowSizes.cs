// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;

namespace EngineeredWood.Arrow;

/// <summary>Sizes of Arrow data in memory, for budgets that bound what a read may hold.</summary>
internal static class ArrowSizes
{
    /// <summary>
    /// The bytes of every buffer a batch's columns reference, children and dictionaries included. A buffer
    /// shared by two columns, or by a slice and its source, is counted once per reference, so this can
    /// overstate what the batch alone keeps alive; it never understates it.
    /// </summary>
    internal static long EstimatedBytes(RecordBatch batch)
    {
        long bytes = 0;
        for (int c = 0; c < batch.ColumnCount; c++)
            bytes += EstimatedBytes(batch.Column(c).Data);
        return bytes;
    }

    /// <summary>
    /// The bytes of the buffers a batch's columns reference (children and dictionaries included) that are not in
    /// <paramref name="seen"/>, each counted once; they are added to it. For a batch that shares memory with the ones
    /// before it (row slices of one decode, #1208): what it holds beyond theirs, given the buffers they hold.
    /// </summary>
    internal static long BytesBeyond(RecordBatch batch, HashSet<ReadOnlyMemory<byte>> seen)
    {
        long bytes = 0;
        for (int c = 0; c < batch.ColumnCount; c++)
            bytes += BytesBeyond(batch.Column(c).Data, seen);
        return bytes;
    }

    /// <summary>The bytes of <paramref name="buffers"/> not yet in <paramref name="seen"/>, which they are added to.</summary>
    internal static long BytesBeyond(IReadOnlyList<ReadOnlyMemory<byte>> buffers, HashSet<ReadOnlyMemory<byte>> seen)
    {
        long bytes = 0;
        foreach (var buffer in buffers)
        {
            if (!buffer.IsEmpty && seen.Add(buffer))
                bytes += buffer.Length;
        }
        return bytes;
    }

    /// <summary>
    /// The memory of every buffer <paramref name="batch"/> holds, at every depth: recorded before a step works on the
    /// batch, for what it held as read once that step has released part of it (a gather, a widened column).
    /// </summary>
    internal static ReadOnlyMemory<byte>[] BuffersOf(RecordBatch batch)
    {
        var buffers = new List<ReadOnlyMemory<byte>>();
        for (int c = 0; c < batch.ColumnCount; c++)
            Collect(batch.Column(c).Data, buffers);
        return [.. buffers];

        static void Collect(ArrayData data, List<ReadOnlyMemory<byte>> into)
        {
            foreach (var buffer in data.Buffers ?? [])
            {
                if (!buffer.IsEmpty)
                    into.Add(buffer.Memory);
            }
            if (data.Children is { } children)
            {
                foreach (var child in children)
                    Collect(child, into);
            }
            if (data.Dictionary is { } dictionary)
                Collect(dictionary, into);
        }
    }

    private static long BytesBeyond(ArrayData data, HashSet<ReadOnlyMemory<byte>> seen)
    {
        long bytes = 0;
        foreach (var buffer in data.Buffers ?? [])
        {
            if (!buffer.IsEmpty && seen.Add(buffer.Memory))
                bytes += buffer.Length;
        }
        if (data.Children is { } children)
        {
            foreach (var child in children)
                bytes += BytesBeyond(child, seen);
        }
        if (data.Dictionary is { } dictionary)
            bytes += BytesBeyond(dictionary, seen);
        return bytes;
    }

    private static long EstimatedBytes(ArrayData data)
    {
        long bytes = 0;
        foreach (var buffer in data.Buffers)
            bytes += buffer.Length;
        if (data.Children is { } children)
        {
            foreach (var child in children)
                bytes += EstimatedBytes(child);
        }
        if (data.Dictionary is { } dictionary)
            bytes += EstimatedBytes(dictionary);
        return bytes;
    }
}
