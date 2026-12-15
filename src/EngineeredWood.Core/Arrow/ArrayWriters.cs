// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace EngineeredWood.Arrow;

/// <summary>
/// Builds an <see cref="Int64Array"/> of a known length, appended in order as with <see cref="Int64Array.Builder"/>,
/// by writing straight into the array's buffers. The builder also appends a validity bit for every value, which costs
/// it about 6 ns a row against 1 ns here (#1187); a validity bitmap is made here only once a null is appended.
/// </summary>
/// <remarks>Appending more than the capacity throws. <see cref="Build"/> returns the rows appended, once.</remarks>
internal sealed class Int64ArrayWriter
{
    private readonly byte[] _values;
    private byte[]? _validity;
    private int _count;
    private int _nullCount;

    /// <summary>A writer for up to <paramref name="capacity"/> values.</summary>
    public Int64ArrayWriter(int capacity) =>
        _values = capacity == 0 ? [] : new byte[checked(capacity * sizeof(long))];

    /// <summary>How many values are appended so far.</summary>
    public int Count => _count;

    /// <summary>Appends <paramref name="value"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Append(long value)
    {
        int index = _count;
        // Past the capacity, the first byte is already out of range and throws.
        Unsafe.WriteUnaligned(ref _values[index * sizeof(long)], value);
        if (_validity is not null)
            _validity[index >> 3] |= (byte)(1 << (index & 7));
        _count = index + 1;
    }

    /// <summary>Appends <paramref name="value"/>, or a null when it has none.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Append(long? value)
    {
        if (value is { } v)
            Append(v);
        else
            AppendNull();
    }

    /// <summary>Appends a null.</summary>
    public void AppendNull()
    {
        int index = _count;
        if (index * sizeof(long) >= _values.Length)
            throw new InvalidOperationException("The writer is full.");
        if (_validity is null)
        {
            // Every value so far is valid.
            _validity = new byte[(_values.Length / sizeof(long) + 7) / 8];
            BitmapSetAll(_validity, index);
        }

        _nullCount++;
        _count = index + 1;
    }

    /// <summary>The values appended, as an array.</summary>
    public Int64Array Build() => new(
        new ArrowBuffer(_values.AsMemory(0, _count * sizeof(long))),
        _validity is null ? ArrowBuffer.Empty : new ArrowBuffer(_validity.AsMemory(0, (_count + 7) / 8)),
        _count, _nullCount, 0);

    /// <summary>An array of <paramref name="length"/> nulls.</summary>
    public static Int64Array AllNull(int length) => new(
        new ArrowBuffer(new byte[checked(length * sizeof(long))]),
        new ArrowBuffer(new byte[(length + 7) / 8]),
        length, length, 0);

    internal static void BitmapSetAll(byte[] bitmap, int bits)
    {
        int whole = bits >> 3;
        bitmap.AsSpan(0, whole).Fill(0xFF);
        if ((bits & 7) != 0)
            bitmap[whole] = (byte)((1 << (bits & 7)) - 1);
    }
}

/// <summary>
/// Builds a <see cref="BooleanArray"/> of a known length, appended in order as with
/// <see cref="BooleanArray.Builder"/>, by writing its bitmaps directly: about 4 times faster than the builder's
/// append (#1187). A validity bitmap is made only once a null is appended.
/// </summary>
/// <remarks>Appending more than the capacity throws. <see cref="Build"/> returns the rows appended, once.</remarks>
internal sealed class BooleanArrayWriter
{
    private readonly byte[] _values;
    private readonly int _capacity;
    private byte[]? _validity;
    private int _count;
    private int _nullCount;

    /// <summary>A writer for up to <paramref name="capacity"/> values.</summary>
    public BooleanArrayWriter(int capacity)
    {
        _capacity = capacity;
        _values = new byte[(capacity + 7) / 8];
    }

    /// <summary>How many values are appended so far.</summary>
    public int Count => _count;

    /// <summary>Appends <paramref name="value"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Append(bool value)
    {
        int index = _count;
        if (index >= _capacity)
            throw new InvalidOperationException("The writer is full.");
        byte bit = (byte)(1 << (index & 7));
        if (value)
            _values[index >> 3] |= bit;
        if (_validity is not null)
            _validity[index >> 3] |= bit;
        _count = index + 1;
    }

    /// <summary>Appends a null.</summary>
    public void AppendNull()
    {
        int index = _count;
        if (index >= _capacity)
            throw new InvalidOperationException("The writer is full.");
        if (_validity is null)
        {
            _validity = new byte[_values.Length];
            Int64ArrayWriter.BitmapSetAll(_validity, index);
        }

        _nullCount++;
        _count = index + 1;
    }

    /// <summary>The values appended, as an array.</summary>
    public BooleanArray Build() => new(
        new ArrowBuffer(_values.AsMemory(0, (_count + 7) / 8)),
        _validity is null ? ArrowBuffer.Empty : new ArrowBuffer(_validity.AsMemory(0, (_count + 7) / 8)),
        _count, _nullCount, 0);

    /// <summary><paramref name="length"/> copies of <paramref name="value"/>, with no nulls.</summary>
    public static BooleanArray Repeat(bool value, int length)
    {
        var bits = new byte[(length + 7) / 8];
        if (value)
            Int64ArrayWriter.BitmapSetAll(bits, length);
        return new BooleanArray(new ArrowBuffer(bits), ArrowBuffer.Empty, length, 0, 0);
    }
}
