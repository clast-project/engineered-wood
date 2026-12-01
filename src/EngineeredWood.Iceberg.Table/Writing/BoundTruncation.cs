// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// Truncated metrics bounds for <c>truncate(N)</c>, as Iceberg Java's <c>UnicodeUtil</c> and <c>BinaryUtil</c> make
/// them (checked against <c>TestData/writer/writer-vectors.json</c>). A string is truncated by code points and a
/// binary by bytes. A truncated lower bound is the prefix. A truncated upper bound is the prefix with its last
/// code point or byte that can be incremented incremented, and is dropped when none can be.
/// </summary>
internal static class BoundTruncation
{
    /// <summary>The first <paramref name="length"/> code points of a UTF-8 string, as UTF-8.</summary>
    public static byte[] StringLower(ReadOnlySpan<byte> utf8, int length)
    {
        int end = CodePointPrefix(utf8, length, out _);
        return utf8.Slice(0, end).ToArray();
    }

    /// <summary>
    /// The least string of at most <paramref name="length"/> code points that is above every string beginning with
    /// the first <paramref name="length"/> code points of <paramref name="utf8"/>, or <paramref name="utf8"/> itself
    /// when it is no longer; <see langword="null"/> when there is none.
    /// </summary>
    public static byte[]? StringUpper(ReadOnlySpan<byte> utf8, int length)
    {
        int end = CodePointPrefix(utf8, length, out var starts);
        if (end == utf8.Length)
            return utf8.ToArray();

        // Increment the last code point that can be, dropping those after it: U+D7FF steps over the surrogates to
        // U+E000, and U+10FFFF cannot be incremented.
        for (int i = starts.Count - 1; i >= 0; i--)
        {
            int start = starts[i];
            int codePoint = Decode(utf8.Slice(start), out _);
            if (codePoint == 0x10FFFF)
                continue;
            int next = codePoint == 0xD7FF ? 0xE000 : codePoint + 1;
            var prefix = utf8.Slice(0, start);
            var result = new byte[prefix.Length + Utf8Length(next)];
            prefix.CopyTo(result);
            Encode(next, result.AsSpan(prefix.Length));
            return result;
        }

        return null;
    }

    /// <summary>The first <paramref name="length"/> bytes.</summary>
    public static byte[] BinaryLower(ReadOnlySpan<byte> value, int length) =>
        value.Slice(0, Math.Min(length, value.Length)).ToArray();

    /// <summary>
    /// The least value of at most <paramref name="length"/> bytes above every value beginning with the first
    /// <paramref name="length"/> bytes of <paramref name="value"/>, or <paramref name="value"/> itself when it is no
    /// longer; <see langword="null"/> when there is none (every byte of the prefix is <c>0xFF</c>).
    /// </summary>
    public static byte[]? BinaryUpper(ReadOnlySpan<byte> value, int length)
    {
        if (value.Length <= length)
            return value.ToArray();
        for (int i = length - 1; i >= 0; i--)
        {
            if (value[i] != 0xFF)
            {
                var result = value.Slice(0, i + 1).ToArray();
                result[i]++;
                return result;
            }
        }

        return null;
    }

    /// <summary>The byte length of the first <paramref name="count"/> code points, and where each begins.</summary>
    private static int CodePointPrefix(ReadOnlySpan<byte> utf8, int count, out List<int> starts)
    {
        starts = new List<int>(Math.Min(count, 64));
        int index = 0;
        while (index < utf8.Length && starts.Count < count)
        {
            starts.Add(index);
            Decode(utf8.Slice(index), out int width);
            index += width;
        }

        return index;
    }

    private static int Decode(ReadOnlySpan<byte> utf8, out int width)
    {
        byte b = utf8[0];
        if (b < 0x80)
        {
            width = 1;
            return b;
        }

        if (b >= 0xF0 && utf8.Length >= 4)
        {
            width = 4;
            return ((b & 0x07) << 18) | ((utf8[1] & 0x3F) << 12) | ((utf8[2] & 0x3F) << 6) | (utf8[3] & 0x3F);
        }

        if (b >= 0xE0 && utf8.Length >= 3)
        {
            width = 3;
            return ((b & 0x0F) << 12) | ((utf8[1] & 0x3F) << 6) | (utf8[2] & 0x3F);
        }

        if (b >= 0xC0 && utf8.Length >= 2)
        {
            width = 2;
            return ((b & 0x1F) << 6) | (utf8[1] & 0x3F);
        }

        throw new FormatException("A string value is not well-formed UTF-8.");
    }

    private static int Utf8Length(int codePoint) => codePoint switch
    {
        < 0x80 => 1,
        < 0x800 => 2,
        < 0x10000 => 3,
        _ => 4,
    };

    private static void Encode(int codePoint, Span<byte> destination)
    {
        switch (Utf8Length(codePoint))
        {
            case 1:
                destination[0] = (byte)codePoint;
                break;
            case 2:
                destination[0] = (byte)(0xC0 | (codePoint >> 6));
                destination[1] = (byte)(0x80 | (codePoint & 0x3F));
                break;
            case 3:
                destination[0] = (byte)(0xE0 | (codePoint >> 12));
                destination[1] = (byte)(0x80 | ((codePoint >> 6) & 0x3F));
                destination[2] = (byte)(0x80 | (codePoint & 0x3F));
                break;
            default:
                destination[0] = (byte)(0xF0 | (codePoint >> 18));
                destination[1] = (byte)(0x80 | ((codePoint >> 12) & 0x3F));
                destination[2] = (byte)(0x80 | ((codePoint >> 6) & 0x3F));
                destination[3] = (byte)(0x80 | (codePoint & 0x3F));
                break;
        }
    }
}
