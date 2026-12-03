// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Parquet.Data;

/// <summary>
/// Shortens BYTE_ARRAY bounds for a page index, keeping each a valid bound: a minimum no greater than
/// any value it stood for, a maximum no less, and — for UTF-8 — still valid UTF-8, since the format
/// requires a truncated bound to remain a value of its logical type.
/// </summary>
/// <remarks>
/// Follows parquet-java's <c>BinaryTruncator</c>: a minimum becomes a prefix; a maximum becomes a
/// prefix whose last unit is incremented. A maximum that cannot be shortened (every byte is
/// <c>0xFF</c>, or every code point is U+10FFFF) is kept in full.
/// </remarks>
internal static class PageIndexTruncation
{
    /// <summary>A lower bound of at most <paramref name="limit"/> bytes.</summary>
    /// <remarks>Returns <paramref name="value"/> itself when it already fits.</remarks>
    public static byte[] TruncateMin(byte[] value, int limit, bool utf8) =>
        value.Length <= limit ? value : TruncateMin(value.AsSpan(), limit, utf8);

    /// <summary>A lower bound of at most <paramref name="limit"/> bytes, copied out of <paramref name="value"/>.</summary>
    /// <remarks>Copies only the bound, never the whole of a long value.</remarks>
    public static byte[] TruncateMin(ReadOnlySpan<byte> value, int limit, bool utf8)
    {
        if (value.Length <= limit)
            return value.ToArray();

        int cut = utf8 && IsUtf8Prefix(value, limit) ? CodePointBoundaryAtOrBefore(value, limit) : limit;
        return value.Slice(0, cut).ToArray();
    }

    /// <summary>
    /// An upper bound of at most <paramref name="limit"/> bytes, or <paramref name="value"/> itself when
    /// none exists.
    /// </summary>
    public static byte[] TruncateMax(byte[] value, int limit, bool utf8) =>
        value.Length <= limit ? value : TryShortenMax(value, limit, utf8) ?? value;

    /// <summary>
    /// An upper bound of at most <paramref name="limit"/> bytes, or a copy of <paramref name="value"/> when none
    /// exists. <paramref name="exact"/> says which: the full value is exact, a shortened one is not.
    /// </summary>
    /// <remarks>Copies the whole value only when it fits or cannot be shortened.</remarks>
    public static byte[] TruncateMax(ReadOnlySpan<byte> value, int limit, bool utf8, out bool exact)
    {
        byte[]? shortened = value.Length <= limit ? null : TryShortenMax(value, limit, utf8);
        exact = shortened is null;
        return shortened ?? value.ToArray();
    }

    /// <summary>A shortened upper bound for a value longer than <paramref name="limit"/>; null if none exists.</summary>
    private static byte[]? TryShortenMax(ReadOnlySpan<byte> value, int limit, bool utf8) =>
        utf8 && IsUtf8Prefix(value, limit)
            ? IncrementUtf8Prefix(value, limit)
            : IncrementBinaryPrefix(value, limit);

    private static byte[]? IncrementBinaryPrefix(ReadOnlySpan<byte> value, int limit)
    {
        for (int i = limit - 1; i >= 0; i--)
        {
            if (value[i] == 0xFF)
                continue;

            // Everything after position i is dropped, so the result is shorter than the prefix and
            // greater than every value that starts with value[0..i].
            byte[] result = value.Slice(0, i + 1).ToArray();
            result[i]++;
            return result;
        }

        return null;
    }

    private static byte[]? IncrementUtf8Prefix(ReadOnlySpan<byte> value, int limit)
    {
        // Walk back over the code points that fit, trying to increment each in turn. Dropping the ones
        // after it keeps the result above every value with the same leading code points.
        int end = CodePointBoundaryAtOrBefore(value, limit);
        while (end > 0)
        {
            int start = end - 1;
            while (start > 0 && IsContinuation(value[start]))
                start--;

            int codePoint = Decode(value, start, end - start);
            int next = codePoint + 1;
            if (next is >= 0xD800 and <= 0xDFFF)
                next = 0xE000;

            if (next <= 0x10FFFF)
            {
                int length = EncodedLength(next);
                if (start + length <= limit)
                {
                    byte[] result = new byte[start + length];
                    value.Slice(0, start).CopyTo(result);
                    Encode(next, result.AsSpan(start));
                    return result;
                }
            }

            end = start;
        }

        return null;
    }

    /// <summary>The largest position no greater than <paramref name="limit"/> that starts a code point.</summary>
    private static int CodePointBoundaryAtOrBefore(ReadOnlySpan<byte> value, int limit)
    {
        int cut = limit;
        while (cut > 0 && IsContinuation(value[cut]))
            cut--;
        return cut;
    }

    private static bool IsContinuation(byte b) => (b & 0xC0) == 0x80;

    /// <summary>
    /// Whether the code points that fit in <paramref name="limit"/> bytes are valid UTF-8. Only that
    /// prefix is kept, so only it is checked; bytes that are not UTF-8 are truncated as binary.
    /// </summary>
    private static bool IsUtf8Prefix(ReadOnlySpan<byte> value, int limit)
    {
        int boundary = CodePointBoundaryAtOrBefore(value, limit);
        return ValidUtf8PrefixLength(value.Slice(0, boundary)) == boundary;
    }

    /// <summary>
    /// The length of the longest prefix of <paramref name="bytes"/> that is valid UTF-8 and ends on a code
    /// point boundary.
    /// </summary>
    internal static int ValidUtf8PrefixLength(ReadOnlySpan<byte> bytes)
    {
        int i = 0;
        while (i < bytes.Length)
        {
            byte b = bytes[i];
            if (b < 0x80)
            {
                i++;
                continue;
            }

            // A lead byte gives the sequence's length and the least code point that length may encode.
            int length, min;
            if (b is >= 0xC2 and <= 0xDF) { length = 2; min = 0x80; }
            else if (b is >= 0xE0 and <= 0xEF) { length = 3; min = 0x800; }
            else if (b is >= 0xF0 and <= 0xF4) { length = 4; min = 0x10000; }
            else return i;

            if (i + length > bytes.Length)
                return i;

            int codePoint = b & (0xFF >> (length + 1));
            for (int k = 1; k < length; k++)
            {
                byte c = bytes[i + k];
                if ((c & 0xC0) != 0x80)
                    return i;
                codePoint = (codePoint << 6) | (c & 0x3F);
            }

            // Overlong forms, surrogates and values past U+10FFFF are not UTF-8.
            if (codePoint < min || codePoint is >= 0xD800 and <= 0xDFFF || codePoint > 0x10FFFF)
                return i;
            i += length;
        }

        return i;
    }

    private static int Decode(ReadOnlySpan<byte> value, int start, int length) => length switch
    {
        1 => value[start],
        2 => ((value[start] & 0x1F) << 6) | (value[start + 1] & 0x3F),
        3 => ((value[start] & 0x0F) << 12) | ((value[start + 1] & 0x3F) << 6) | (value[start + 2] & 0x3F),
        _ => ((value[start] & 0x07) << 18) | ((value[start + 1] & 0x3F) << 12)
            | ((value[start + 2] & 0x3F) << 6) | (value[start + 3] & 0x3F),
    };

    private static int EncodedLength(int codePoint) => codePoint switch
    {
        < 0x80 => 1,
        < 0x800 => 2,
        < 0x10000 => 3,
        _ => 4,
    };

    private static void Encode(int codePoint, Span<byte> destination)
    {
        switch (EncodedLength(codePoint))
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
