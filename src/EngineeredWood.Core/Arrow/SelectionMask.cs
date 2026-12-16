// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace EngineeredWood.Arrow;

/// <summary>
/// A row selection over one batch, as a span of <c>ulong</c> words: bit <c>i</c> (LSB-first, word
/// <c>i / 64</c>) selects row <c>i</c>. That is Arrow's own bitmap layout, so a <see cref="BooleanArray"/>
/// mask combines with it a word at a time and no form has to be converted into another.
///
/// <para>This is where independent row filters meet: a deletion vector clears its deleted rows
/// (<c>RoaringPositionBitmap.ClearDeleted</c>), each predicate mask is ANDed in (<see cref="And"/>), and the
/// result says which rows of the remaining columns to materialize — gathered once, by
/// <see cref="ToIndices"/>, rather than once per filter.</para>
///
/// <para>Bits at or past the batch length are kept clear by every operation here, so <see cref="Count"/> and
/// <see cref="ToIndices"/> never see them.</para>
/// </summary>
internal static class SelectionMask
{
    /// <summary>Words needed for <paramref name="rows"/> rows.</summary>
    public static int WordCount(int rows) => (int)(((long)rows + 63) >> 6);

    /// <summary>Selects rows [0, <paramref name="rows"/>) and clears the rest of the last word.</summary>
    public static void SelectAll(Span<ulong> words, int rows)
    {
        int n = WordCount(rows);
        words.Slice(0, n).Fill(ulong.MaxValue);
        if ((rows & 63) != 0)
            words[n - 1] = ulong.MaxValue >> (64 - (rows & 63));
    }

    /// <summary>Deselects rows [<paramref name="from"/>, <paramref name="to"/>).</summary>
    public static void ClearRange(Span<ulong> words, int from, int to)
    {
        if (from >= to)
            return;
        int fw = from >> 6, lw = (to - 1) >> 6;
        ulong first = ulong.MaxValue << (from & 63);
        ulong last = ulong.MaxValue >> (63 - ((to - 1) & 63));
        if (fw == lw)
        {
            words[fw] &= ~(first & last);
            return;
        }
        words[fw] &= ~first;
        words.Slice(fw + 1, lw - fw - 1).Clear();
        words[lw] &= ~last;
    }

    /// <summary>Selects exactly the rows of [0, <paramref name="rows"/>) that were not selected.</summary>
    public static void Invert(Span<ulong> words, int rows)
    {
        int n = WordCount(rows);
        for (int w = 0; w < n; w++)
            words[w] = ~words[w];
        if ((rows & 63) != 0)
            words[n - 1] &= ulong.MaxValue >> (64 - (rows & 63));
    }

    /// <summary>Selects rows [<paramref name="from"/>, <paramref name="to"/>).</summary>
    public static void SetRange(Span<ulong> words, int from, int to)
    {
        if (from >= to)
            return;
        int fw = from >> 6, lw = (to - 1) >> 6;
        ulong first = ulong.MaxValue << (from & 63);
        ulong last = ulong.MaxValue >> (63 - ((to - 1) & 63));
        if (fw == lw)
        {
            words[fw] |= first & last;
            return;
        }
        words[fw] |= first;
        words.Slice(fw + 1, lw - fw - 1).Fill(ulong.MaxValue);
        words[lw] |= last;
    }

    /// <summary>
    /// Keeps selected only the rows <paramref name="mask"/> selects: those whose value is true. A null
    /// deselects its row, as a SQL <c>WHERE</c> treats an unknown condition.
    /// </summary>
    /// <exception cref="ArgumentException">The mask's length is not <paramref name="rows"/>.</exception>
    public static void And(Span<ulong> words, int rows, BooleanArray mask)
    {
        if (mask is null)
            throw new ArgumentNullException(nameof(mask));
        if (mask.Length != rows)
            throw new ArgumentException($"The mask has {mask.Length} rows and the selection {rows}.", nameof(mask));

        AndBits(words, rows, mask.ValueBuffer.Span, mask.Offset);
        if (mask.NullCount != 0)
            AndBits(words, rows, mask.NullBitmapBuffer.Span, mask.Offset);
        GC.KeepAlive(mask); // spans over its buffers are read above
    }

    /// <summary>
    /// One step of SQL's three-valued AND, short-circuited per row: applies <paramref name="mask"/>, the answers
    /// of one conjunct, to the rows still <paramref name="live"/> (no conjunct has answered FALSE) and to those
    /// <paramref name="allTrue"/> so far. FALSE clears both bits of its row; NULL clears only the
    /// <paramref name="allTrue"/> bit, so the row stays live for the conjuncts after this one.
    /// </summary>
    /// <param name="live">The live rows; the mask answers these.</param>
    /// <param name="allTrue">The rows every conjunct so far answered TRUE for: a subset of
    /// <paramref name="live"/>.</param>
    /// <param name="rows">The batch's row count.</param>
    /// <param name="mask">One answer per row when every row is live (<paramref name="liveIndices"/> empty);
    /// otherwise one per live row, in row order.</param>
    /// <param name="liveIndices">The live rows' indices, ascending, when some rows are not live; empty when
    /// all are. Not called with no live row at all, which the empty span cannot express.</param>
    /// <exception cref="ArgumentException">The mask's length does not match.</exception>
    public static void AndThreeValued(
        Span<ulong> live, Span<ulong> allTrue, int rows, BooleanArray mask, ReadOnlySpan<int> liveIndices)
    {
        if (mask is null)
            throw new ArgumentNullException(nameof(mask));
        int expected = liveIndices.IsEmpty ? rows : liveIndices.Length;
        if (mask.Length != expected)
            throw new ArgumentException($"The mask has {mask.Length} rows; {expected} were evaluated.", nameof(mask));

        var values = mask.ValueBuffer.Span;
        var validity = mask.NullCount != 0 ? mask.NullBitmapBuffer.Span : default;
        if (liveIndices.IsEmpty)
        {
            int n = WordCount(rows);
            for (int w = 0; w < n; w++)
            {
                int bit = mask.Offset + (w << 6);
                ulong value = ReadWord(values, bit);
                ulong valid = validity.IsEmpty ? ulong.MaxValue : ReadWord(validity, bit);
                live[w] &= ~(valid & ~value);   // drop FALSE
                allTrue[w] &= valid & value;    // keep TRUE only
            }
        }
        else
        {
            for (int j = 0; j < liveIndices.Length; j++)
            {
                int at = mask.Offset + j;
                bool isValid = validity.IsEmpty || (validity[at >> 3] & (1 << (at & 7))) != 0;
                bool isTrue = (values[at >> 3] & (1 << (at & 7))) != 0;
                int r = liveIndices[j];
                ulong bit = 1UL << (r & 63);
                if (!isValid)
                {
                    allTrue[r >> 6] &= ~bit;
                }
                else if (!isTrue)
                {
                    live[r >> 6] &= ~bit;
                    allTrue[r >> 6] &= ~bit;
                }
            }
        }

        GC.KeepAlive(mask); // spans over its buffers are read above
    }

    // ANDs bits [bitOffset, bitOffset + rows) of an Arrow bitmap into words[0..WordCount(rows)).
    private static void AndBits(Span<ulong> words, int rows, ReadOnlySpan<byte> bitmap, int bitOffset)
    {
        int n = WordCount(rows);
        for (int w = 0; w < n; w++)
            words[w] &= ReadWord(bitmap, bitOffset + (w << 6));
        // Bits past `rows` in the last word were clear already and AND keeps them clear.
    }

    // 64 bits of an Arrow bitmap starting at bit `bit`. Bytes past the buffer's end read as zero: a buffer
    // need not be padded to a whole word, and those bits are past the array's length anyway.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong ReadWord(ReadOnlySpan<byte> bitmap, int bit)
    {
        int at = bit >> 3, shift = bit & 7;
        ulong lo;
        if (bitmap.Length - at >= 8)
        {
            lo = BinaryPrimitives.ReadUInt64LittleEndian(bitmap.Slice(at, 8));
        }
        else
        {
            lo = 0;
            for (int i = 0; at + i < bitmap.Length; i++)
                lo |= (ulong)bitmap[at + i] << (8 * i);
        }
        if (shift == 0)
            return lo;
        ulong hi = at + 8 < bitmap.Length ? bitmap[at + 8] : 0UL;
        return (lo >> shift) | (hi << (64 - shift));
    }

    /// <summary>How many rows are selected.</summary>
    public static int Count(ReadOnlySpan<ulong> words)
    {
        int count = 0;
        foreach (ulong w in words)
            count += PopCount(w);
        return count;
    }

    /// <summary>
    /// Writes the selected row indices to <paramref name="destination"/> in ascending order and returns how
    /// many there are. <paramref name="destination"/> must hold at least <see cref="Count"/> entries.
    /// </summary>
    public static int ToIndices(ReadOnlySpan<ulong> words, Span<int> destination)
    {
        int n = 0;
        for (int w = 0; w < words.Length; w++)
        {
            ulong bits = words[w];
            int baseIndex = w << 6;
            while (bits != 0)
            {
                destination[n++] = baseIndex + System.Numerics.BitOperations.TrailingZeroCount(bits);
                bits &= bits - 1;
            }
        }
        return n;
    }

    /// <summary>
    /// How many runs of consecutive selected rows there are: the selected rows whose row before is not selected.
    /// </summary>
    public static int CountRuns(ReadOnlySpan<ulong> words)
    {
        int runs = 0;
        ulong carry = 0; // the previous word's last row, selected or not
        for (int w = 0; w < words.Length; w++)
        {
            ulong bits = words[w];
            runs += PopCount(bits & ~((bits << 1) | carry));
            carry = bits >> 63;
        }
        return runs;
    }

    /// <summary>
    /// Writes each run of consecutive selected rows, ascending, as its first row in <paramref name="starts"/> and its
    /// length in <paramref name="lengths"/>, and returns how many there are. Both must hold <see cref="CountRuns"/>.
    /// </summary>
    public static int ToRuns(ReadOnlySpan<ulong> words, Span<int> starts, Span<int> lengths)
    {
        int runs = 0;
        int start = -1; // the first row of the run being read, or -1 between runs
        for (int w = 0; w < words.Length; w++)
        {
            ulong bits = words[w];
            int baseRow = w << 6;
            int at = 0; // bits of this word below `at` are accounted for
            while (at < 64)
            {
                ulong rest = at == 0 ? bits : bits >> at;
                if (start < 0)
                {
                    if (rest == 0)
                        break;
                    at += System.Numerics.BitOperations.TrailingZeroCount(rest);
                    start = baseRow + at;
                }
                else
                {
                    ulong clear = ~rest;
                    if (at != 0)
                        clear &= ulong.MaxValue >> at; // only the bits from `at` up
                    if (clear == 0)
                        break; // the run goes on into the next word
                    at += System.Numerics.BitOperations.TrailingZeroCount(clear);
                    starts[runs] = start;
                    lengths[runs] = baseRow + at - start;
                    runs++;
                    start = -1;
                }
            }
        }

        if (start >= 0)
        {
            starts[runs] = start;
            lengths[runs] = (words.Length << 6) - start;
            runs++;
        }

        return runs;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int PopCount(ulong value)
    {
#if NETCOREAPP3_0_OR_GREATER
        return System.Numerics.BitOperations.PopCount(value);
#else
        value -= (value >> 1) & 0x5555555555555555UL;
        value = (value & 0x3333333333333333UL) + ((value >> 2) & 0x3333333333333333UL);
        value = (value + (value >> 4)) & 0x0F0F0F0F0F0F0F0FUL;
        return (int)((value * 0x0101010101010101UL) >> 56);
#endif
    }
}
