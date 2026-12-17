// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace EngineeredWood.Arrow;

/// <summary>
/// <see cref="ArrowCompute.Take(IArrowArray, ReadOnlySpan{int})"/> for rows that come in runs: a gather that copies each
/// run of consecutive rows whole, one block per buffer, rather than row by row (#1193).
/// </summary>
/// <remarks>
/// <para>A row filter that deletes a few rows of a batch keeps long runs, and a gather by index copies each kept row's
/// slot on its own: a span slice and a copy per fixed-width value, two passes per string. By runs, the same result is a
/// block copy per run and buffer, with the offsets of a run rebased by one shift. Measured on 2M-row Parquet reads and
/// Iceberg equality deletes: faster than the gather by index down to a mean run of about 4 rows, slower at 1.</para>
/// <para>The result is the gather's, value for value and type for type, and shares with the source what the gather
/// shares: a dictionary, and a view column's data buffers. Every other buffer is new. Two things differ under a NULL:
/// a variable-width null keeps the bytes the source held for it, and a fixed-width or view slot under one is zeroed,
/// as the gather leaves it.</para>
/// </remarks>
public static partial class ArrowCompute
{
    /// <summary>
    /// The rows of <paramref name="source"/> in the runs <c>[starts[r], starts[r] + lengths[r])</c>, in the order given:
    /// the result of <see cref="Take(IArrowArray, ReadOnlySpan{int})"/> over the runs' rows, one after another.
    /// Positions are logical, as the gather's indices are. A run may be empty.
    /// </summary>
    /// <exception cref="ArgumentException">The two spans differ in length.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A run lies outside the array.</exception>
    internal static IArrowArray TakeRuns(IArrowArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths)
    {
        if (starts.Length != lengths.Length)
            throw new ArgumentException("Every run needs a start and a length.", nameof(lengths));

        int count = 0;
        for (int r = 0; r < starts.Length; r++)
        {
            if (starts[r] < 0 || lengths[r] < 0 || starts[r] > source.Length - lengths[r])
            {
                throw new ArgumentOutOfRangeException(
                    nameof(starts), $"The run [{starts[r]}, +{lengths[r]}) is outside an array of {source.Length} rows.");
            }

            count = checked(count + lengths[r]);
        }

        // Rooted across the copy, as Take roots its source: the helpers read raw spans of its buffers.
        var taken = TakeRunsCore(source, starts, lengths, count);
        GC.KeepAlive(source);
        return taken;
    }

    private static IArrowArray TakeRunsCore(
        IArrowArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        // In the order, and for the reasons, of TakeCore's cases.
        switch (source)
        {
            case ExtensionArray ext:
                return ((ExtensionType)ext.Data.DataType).CreateArray(TakeRunsCore(ext.Storage, starts, lengths, count));
            case NullArray:
                return new NullArray(count);
            case DictionaryArray a:
                return new DictionaryArray(
                    (DictionaryType)a.Data.DataType, TakeRunsCore(a.Indices, starts, lengths, count), a.Dictionary);
            case BooleanArray a:
                return BooleanRuns(a, starts, lengths, count);
            case StringArray or BinaryArray:
                return VarBinary32Runs(source, starts, lengths, count);
            case LargeStringArray or LargeBinaryArray:
                return VarBinary64Runs(source, starts, lengths, count);
            case StringViewArray or BinaryViewArray:
                return ViewRuns(source, starts, lengths, count);
            case StructArray a:
                return StructRuns(a, starts, lengths, count);
            case ListArray: // MapArray too: it derives from ListArray, and its own DataType is passed through
                return List32Runs(source, starts, lengths, count);
            case LargeListArray:
                return List64Runs(source, starts, lengths, count);
            case FixedSizeListArray a:
                return FixedSizeListRuns(a, starts, lengths, count);

            // Run-end encoded: its own gather, which keeps the encoding; a run of rows is no shortcut there.
            case RunEndEncodedArray a:
                return RunEndEncoding.Take(a, IndicesOfRuns(starts, lengths, count));
        }

        if (FixedWidthBytes(source.Data.DataType) is int width)
            return FixedWidthRuns(source, starts, lengths, count, width);

        throw new NotSupportedException(
            $"ArrowCompute cannot gather rows from a column of type {source.Data.DataType.TypeId}.");
    }

    private static IArrowArray FixedWidthRuns(
        IArrowArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count, int width)
    {
        var (validity, nulls, words) = ValidityOfRuns(source, starts, lengths, count);
        ReadOnlySpan<byte> src = source.Data.Buffers[1].Span.Slice(source.Data.Offset * width);

        // Every slot is written: by a run's copy, then zeroed under a null.
        var values = Uninitialized<byte>(checked(count * width));
        int at = 0;
        for (int r = 0; r < starts.Length; r++)
        {
            int bytes = lengths[r] * width;
            src.Slice(starts[r] * width, bytes).CopyTo(values.AsSpan(at, bytes));
            at += bytes;
        }

        if (nulls > 0)
            ZeroNullSlots(values, width, words, count);

        return ArrowArrayFactory.BuildArray(new ArrayData(
            source.Data.DataType, count, nulls, offset: 0, [validity, new ArrowBuffer(values)]));
    }

    private static IArrowArray BooleanRuns(
        BooleanArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        var (validity, nulls, words) = ValidityOfRuns(source, starts, lengths, count);
        var values = CopyBitRuns(source.Data.Buffers[1].Span, source.Data.Offset, starts, lengths, count, out _);

        // A null's value bit is cleared, as the gather leaves it.
        if (nulls > 0)
        {
            var valueWords = MemoryMarshal.Cast<byte, ulong>(values.AsSpan());
            for (int w = 0; w < valueWords.Length; w++)
                valueWords[w] &= words[w];
        }

        return new BooleanArray(new ArrayData(
            BooleanType.Default, count, nulls, offset: 0, [validity, new ArrowBuffer(values)]));
    }

    private static IArrowArray VarBinary32Runs(
        IArrowArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        var (validity, nulls, _) = ValidityOfRuns(source, starts, lengths, count);
        ReadOnlySpan<int> offsets = MemoryMarshal.Cast<byte, int>(source.Data.Buffers[1].Span).Slice(source.Data.Offset);
        ReadOnlySpan<byte> data = source.Data.Buffers[2].Span;

        int total = 0;
        for (int r = 0; r < starts.Length; r++)
            total = checked(total + (offsets[starts[r] + lengths[r]] - offsets[starts[r]]));

        // Both written in full: an offset per row and the terminator, and the runs' bytes end to end.
        var offsetBytes = Uninitialized<byte>((count + 1) * sizeof(int));
        var newOffsets = MemoryMarshal.Cast<byte, int>(offsetBytes.AsSpan());
        var values = Uninitialized<byte>(total);
        int row = 0, position = 0;
        for (int r = 0; r < starts.Length; r++)
        {
            int start = starts[r], length = lengths[r];
            int first = offsets[start];
            int shift = position - first;
            var from = offsets.Slice(start, length);
            var to = newOffsets.Slice(row, length);
            for (int i = 0; i < from.Length; i++)
                to[i] = from[i] + shift;

            int bytes = offsets[start + length] - first;
            data.Slice(first, bytes).CopyTo(values.AsSpan(position, bytes));
            position += bytes;
            row += length;
        }

        newOffsets[count] = position;
        return ArrowArrayFactory.BuildArray(new ArrayData(
            source.Data.DataType, count, nulls, offset: 0,
            [validity, new ArrowBuffer(offsetBytes), new ArrowBuffer(values)]));
    }

    private static IArrowArray VarBinary64Runs(
        IArrowArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        var (validity, nulls, _) = ValidityOfRuns(source, starts, lengths, count);
        ReadOnlySpan<long> offsets = MemoryMarshal.Cast<byte, long>(source.Data.Buffers[1].Span).Slice(source.Data.Offset);
        ReadOnlySpan<byte> data = source.Data.Buffers[2].Span;

        long total = 0;
        for (int r = 0; r < starts.Length; r++)
            total = checked(total + (offsets[starts[r] + lengths[r]] - offsets[starts[r]]));

        var offsetBytes = Uninitialized<byte>((count + 1) * sizeof(long));
        var newOffsets = MemoryMarshal.Cast<byte, long>(offsetBytes.AsSpan());
        var values = Uninitialized<byte>(checked((int)total));
        int row = 0, position = 0;
        for (int r = 0; r < starts.Length; r++)
        {
            int start = starts[r], length = lengths[r];
            long first = offsets[start];
            long shift = position - first;
            var from = offsets.Slice(start, length);
            var to = newOffsets.Slice(row, length);
            for (int i = 0; i < from.Length; i++)
                to[i] = from[i] + shift;

            int bytes = checked((int)(offsets[start + length] - first));
            data.Slice(checked((int)first), bytes).CopyTo(values.AsSpan(position, bytes));
            position += bytes;
            row += length;
        }

        newOffsets[count] = position;
        return ArrowArrayFactory.BuildArray(new ArrayData(
            source.Data.DataType, count, nulls, offset: 0,
            [validity, new ArrowBuffer(offsetBytes), new ArrowBuffer(values)]));
    }

    // As TakeVarBinaryView: the views are copied and the data buffers shared, in their order.
    private static IArrowArray ViewRuns(
        IArrowArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        var (validity, nulls, words) = ValidityOfRuns(source, starts, lengths, count);
        ReadOnlySpan<byte> src = source.Data.Buffers[1].Span.Slice(source.Data.Offset * BinaryViewBytes);
        var views = Uninitialized<byte>(checked(count * BinaryViewBytes));
        int at = 0;
        for (int r = 0; r < starts.Length; r++)
        {
            int bytes = lengths[r] * BinaryViewBytes;
            src.Slice(starts[r] * BinaryViewBytes, bytes).CopyTo(views.AsSpan(at, bytes));
            at += bytes;
        }

        // A null's view zeroed, as the gather leaves it: a length-0 inline value rather than whatever the source held.
        if (nulls > 0)
            ZeroNullSlots(views, BinaryViewBytes, words, count);

        var buffers = new ArrowBuffer[source.Data.Buffers.Length];
        buffers[0] = validity;
        buffers[1] = new ArrowBuffer(views);
        for (int b = 2; b < buffers.Length; b++)
            buffers[b] = source.Data.Buffers[b];

        return ArrowArrayFactory.BuildArray(new ArrayData(source.Data.DataType, count, nulls, offset: 0, buffers));
    }

    private static IArrowArray StructRuns(
        StructArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        var (validity, nulls, _) = ValidityOfRuns(source, starts, lengths, count);

        // Data.Children are the raw children, which do not apply the parent's offset (TakeStruct).
        int parentOffset = source.Data.Offset;
        ReadOnlySpan<int> childStarts = starts;
        if (parentOffset != 0)
        {
            var shifted = new int[starts.Length];
            for (int r = 0; r < shifted.Length; r++)
                shifted[r] = starts[r] + parentOffset;
            childStarts = shifted;
        }

        var children = new ArrayData[source.Data.Children.Length];
        for (int c = 0; c < children.Length; c++)
        {
            children[c] = TakeRunsCore(
                ArrowArrayFactory.BuildArray(source.Data.Children[c]), childStarts, lengths, count).Data;
        }

        return ArrowArrayFactory.BuildArray(new ArrayData(
            source.Data.DataType, count, nulls, offset: 0, [validity], children));
    }

    // A list or map: each run's offsets rebased, and its children taken as one run of the child (TakeList32).
    private static IArrowArray List32Runs(
        IArrowArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        var (validity, nulls, _) = ValidityOfRuns(source, starts, lengths, count);
        if (nulls > 0)
            return ListRunsWithNulls(source, starts, lengths, count, validity, nulls);
        ReadOnlySpan<int> offsets = MemoryMarshal.Cast<byte, int>(source.Data.Buffers[1].Span).Slice(source.Data.Offset);

        var offsetBytes = Uninitialized<byte>((count + 1) * sizeof(int));
        var newOffsets = MemoryMarshal.Cast<byte, int>(offsetBytes.AsSpan());
        var childStarts = new int[starts.Length];
        var childLengths = new int[starts.Length];
        int row = 0, position = 0;
        for (int r = 0; r < starts.Length; r++)
        {
            int start = starts[r], length = lengths[r];
            int first = offsets[start];
            int shift = position - first;
            var from = offsets.Slice(start, length);
            var to = newOffsets.Slice(row, length);
            for (int i = 0; i < from.Length; i++)
                to[i] = from[i] + shift;

            childStarts[r] = first;
            childLengths[r] = offsets[start + length] - first;
            position = checked(position + childLengths[r]);
            row += length;
        }

        newOffsets[count] = position;
        var child = TakeRunsCore(ArrowArrayFactory.BuildArray(source.Data.Children[0]), childStarts, childLengths, position);
        return ArrowArrayFactory.BuildArray(new ArrayData(
            source.Data.DataType, count, nulls, offset: 0, [validity, new ArrowBuffer(offsetBytes)], [child.Data]));
    }

    private static IArrowArray List64Runs(
        IArrowArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        var (validity, nulls, _) = ValidityOfRuns(source, starts, lengths, count);
        if (nulls > 0)
            return ListRunsWithNulls(source, starts, lengths, count, validity, nulls);
        ReadOnlySpan<long> offsets = MemoryMarshal.Cast<byte, long>(source.Data.Buffers[1].Span).Slice(source.Data.Offset);

        var offsetBytes = Uninitialized<byte>((count + 1) * sizeof(long));
        var newOffsets = MemoryMarshal.Cast<byte, long>(offsetBytes.AsSpan());
        var childStarts = new int[starts.Length];
        var childLengths = new int[starts.Length];
        int row = 0, position = 0;
        for (int r = 0; r < starts.Length; r++)
        {
            int start = starts[r], length = lengths[r];
            long first = offsets[start];
            long shift = position - first;
            var from = offsets.Slice(start, length);
            var to = newOffsets.Slice(row, length);
            for (int i = 0; i < from.Length; i++)
                to[i] = from[i] + shift;

            childStarts[r] = checked((int)first);
            childLengths[r] = checked((int)(offsets[start + length] - first));
            position = checked(position + childLengths[r]);
            row += length;
        }

        newOffsets[count] = position;
        var child = TakeRunsCore(ArrowArrayFactory.BuildArray(source.Data.Children[0]), childStarts, childLengths, position);
        return ArrowArrayFactory.BuildArray(new ArrayData(
            source.Data.DataType, count, nulls, offset: 0, [validity, new ArrowBuffer(offsetBytes)], [child.Data]));
    }

    // A list, large list or map with null rows among the runs: a null row takes no children, as in TakeList32, even
    // where its offsets span some (Arrow allows a null row any range), so a run of the child stops short of one. A
    // decoded list's null rows span none, so the child is copied in as few runs as without nulls.
    private static IArrowArray ListRunsWithNulls(
        IArrowArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count, ArrowBuffer validity, int nulls)
    {
        bool large = source.Data.DataType is LargeListType;
        var buffer = source.Data.Buffers[1].Span;
        int at = source.Data.Offset;

        int width = large ? sizeof(long) : sizeof(int);
        var offsetBytes = Uninitialized<byte>((count + 1) * width);
        var newOffsets32 = MemoryMarshal.Cast<byte, int>(offsetBytes.AsSpan());
        var newOffsets64 = MemoryMarshal.Cast<byte, long>(offsetBytes.AsSpan());
        var childStarts = new List<int>();
        var childLengths = new List<int>();
        int row = 0, position = 0;
        long childEnd = -1; // where the last child run ends, to extend it rather than start another
        for (int r = 0; r < starts.Length; r++)
        {
            for (int i = starts[r]; i < starts[r] + lengths[r]; i++, row++)
            {
                if (large)
                    newOffsets64[row] = position;
                else
                    newOffsets32[row] = position;
                if (source.IsNull(i))
                    continue;

                long first = large ? MemoryMarshal.Cast<byte, long>(buffer)[at + i] : MemoryMarshal.Cast<byte, int>(buffer)[at + i];
                long end = large ? MemoryMarshal.Cast<byte, long>(buffer)[at + i + 1] : MemoryMarshal.Cast<byte, int>(buffer)[at + i + 1];
                int length = checked((int)(end - first));
                if (first == childEnd)
                {
                    childLengths[childLengths.Count - 1] += length;
                }
                else
                {
                    childStarts.Add(checked((int)first));
                    childLengths.Add(length);
                }
                childEnd = end;
                position = checked(position + length);
            }
        }

        if (large)
            newOffsets64[count] = position;
        else
            newOffsets32[count] = position;
        var child = TakeRunsCore(
            ArrowArrayFactory.BuildArray(source.Data.Children[0]), childStarts.ToArray(), childLengths.ToArray(), position);
        return ArrowArrayFactory.BuildArray(new ArrayData(
            source.Data.DataType, count, nulls, offset: 0, [validity, new ArrowBuffer(offsetBytes)], [child.Data]));
    }

    private static IArrowArray FixedSizeListRuns(
        FixedSizeListArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        var (validity, nulls, _) = ValidityOfRuns(source, starts, lengths, count);
        int listSize = ((FixedSizeListType)source.Data.DataType).ListSize;
        int parentOffset = source.Data.Offset;

        // A row's children are ListSize slots at (offset + row) * ListSize, nulls included (TakeFixedSizeList).
        var childStarts = new int[starts.Length];
        var childLengths = new int[starts.Length];
        for (int r = 0; r < starts.Length; r++)
        {
            childStarts[r] = checked((parentOffset + starts[r]) * listSize);
            childLengths[r] = checked(lengths[r] * listSize);
        }

        var child = TakeRunsCore(
            ArrowArrayFactory.BuildArray(source.Data.Children[0]), childStarts, childLengths, checked(count * listSize));
        return ArrowArrayFactory.BuildArray(new ArrayData(
            source.Data.DataType, count, nulls, offset: 0, [validity], [child.Data]));
    }

    /// <summary>
    /// The validity bitmap of the runs' rows, its null count, and its words (empty when there is no null). No bitmap
    /// when the source has no null, or the runs hold none.
    /// </summary>
    private static (ArrowBuffer Validity, int Nulls, ulong[] Words) ValidityOfRuns(
        IArrowArray source, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        if (source.NullCount == 0 || source.Data.Buffers[0].IsEmpty)
            return (ArrowBuffer.Empty, 0, []);

        var bitmap = CopyBitRuns(source.Data.Buffers[0].Span, source.Data.Offset, starts, lengths, count, out int set);
        int nulls = count - set;
        if (nulls == 0)
            return (ArrowBuffer.Empty, 0, []);

        // The words of the same bytes, for the callers that clear what lies under a null.
        var words = MemoryMarshal.Cast<byte, ulong>(bitmap.AsSpan()).ToArray();
        return (new ArrowBuffer(bitmap), nulls, words);
    }

    /// <summary>
    /// The bits of <paramref name="source"/> (a bitmap whose row 0 is bit <paramref name="bitOffset"/>) in the runs,
    /// one after another from bit 0, in a zeroed buffer of whole 64-bit words; <paramref name="set"/> is how many are
    /// set. Copied a word at a time.
    /// </summary>
    private static byte[] CopyBitRuns(
        ReadOnlySpan<byte> source, int bitOffset, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count,
        out int set)
    {
        var bytes = new byte[SelectionMask.WordCount(count) * sizeof(ulong)];
        var words = MemoryMarshal.Cast<byte, ulong>(bytes.AsSpan());
        int to = 0;
        for (int r = 0; r < starts.Length; r++)
        {
            int from = bitOffset + starts[r];
            int left = lengths[r];
            while (left > 0)
            {
                int n = Math.Min(64, left);
                ulong bits = ReadBitWord(source, from);
                if (n < 64)
                    bits &= (1UL << n) - 1;
                int word = to >> 6, shift = to & 63;
                words[word] |= bits << shift;
                if (shift != 0 && n > 64 - shift)
                    words[word + 1] |= bits >> (64 - shift);
                from += n;
                to += n;
                left -= n;
            }
        }

        // Only the runs' bits were written, so every set bit is one of theirs.
        set = SelectionMask.Count(words);
        return bytes;
    }

    // The 64 bits of a bitmap from bit `bit` on, zero past its end.
    private static ulong ReadBitWord(ReadOnlySpan<byte> bitmap, int bit)
    {
        int at = bit >> 3, shift = bit & 7;
        ulong low;
        if (at + sizeof(ulong) <= bitmap.Length)
        {
            low = BinaryPrimitives.ReadUInt64LittleEndian(bitmap.Slice(at));
        }
        else
        {
            low = 0;
            for (int i = 0; at + i < bitmap.Length; i++) // fewer than 8 bytes are left
                low |= (ulong)bitmap[at + i] << (8 * i);
        }

        if (shift == 0)
            return low;
        ulong high = at + sizeof(ulong) < bitmap.Length ? bitmap[at + sizeof(ulong)] : 0UL;
        return (low >> shift) | (high << (64 - shift));
    }

    // Zeroes the `width`-byte slot of every row whose validity bit is clear.
    private static void ZeroNullSlots(byte[] values, int width, ulong[] validity, int count)
    {
        for (int w = 0; w < validity.Length; w++)
        {
            ulong nulls = ~validity[w];
            int baseRow = w << 6;
            if (baseRow + 64 > count)
                nulls &= (1UL << (count - baseRow)) - 1; // the last word's bits past the rows
            while (nulls != 0)
            {
                int row = baseRow + TrailingZeroCount(nulls);
                values.AsSpan(row * width, width).Clear();
                nulls &= nulls - 1;
            }
        }
    }

    // The rows of the runs, one after another: for the layouts that have no run-wise copy.
    private static int[] IndicesOfRuns(ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths, int count)
    {
        var indices = new int[count];
        int at = 0;
        for (int r = 0; r < starts.Length; r++)
        {
            for (int i = 0; i < lengths[r]; i++)
                indices[at++] = starts[r] + i;
        }

        return indices;
    }
}
