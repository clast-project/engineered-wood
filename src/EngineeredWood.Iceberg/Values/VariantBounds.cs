// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Text;
using EngineeredWood.Expressions;

namespace EngineeredWood.Iceberg.Values;

/// <summary>
/// The bounds of a <c>variant</c> column (the spec's "Bounds for Variant"): a Variant object, its metadata and value
/// concatenated, whose keys are normalized paths (<c>$['a']['b']</c>, or <c>$</c> for the root) and whose values are
/// each path's bound as a Variant primitive.
/// </summary>
/// <remarks>
/// <para>Encoded as Iceberg Java 1.12 encodes them (<c>Variants.metadata</c>, <c>ShreddedObject</c>,
/// <c>PrimitiveWrapper</c>): the dictionary holds every bounded path, sorted (so the header's sorted bit is set) in
/// Java's <c>String</c> order, which is UTF-16 code-unit order; offsets and field ids take the fewest bytes that hold
/// the largest of them; a string of at most 63 bytes is a short string. The lower and upper objects share one
/// dictionary, and either may leave out a path the other has (a string maximum that cannot be rounded up).</para>
/// <para>Decoding accepts any valid encoding, sorted or not, and declines (returns false) on anything malformed: a
/// bound that does not decode is unknown, never an error.</para>
/// </remarks>
internal static class VariantBounds
{
    private const int MaxShortString = 63;

    // Variant primitive type ids (the Parquet Variant encoding spec).
    internal const int Null = 0, True = 1, False = 2, Int8 = 3, Int16 = 4, Int32 = 5, Int64 = 6, Double = 7,
        Decimal4 = 8, Decimal8 = 9, Decimal16 = 10, Date = 11, Timestamp = 12, TimestampNtz = 13, Float = 14,
        Binary = 15, String = 16, Time = 17, TimestampNanos = 18, TimestampNtzNanos = 19, Uuid = 20;

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    #region Paths

    /// <summary>
    /// Java's <c>PathUtil.toNormalizedPath</c>: <c>$</c> then <c>['name']</c> for each field, with RFC 9535's escapes
    /// (<c>\'</c>, <c>\\</c>, <c>\b \t \f \n \r</c>, and <c>\u00XX</c> for the other control characters). Null for a
    /// name holding a lone surrogate, which Java cannot escape either.
    /// </summary>
    public static string? NormalizedPath(IEnumerable<string> fields)
    {
        var builder = new StringBuilder("$");
        foreach (string name in fields)
        {
            builder.Append("['");
            for (int i = 0; i < name.Length; i++)
            {
                char c = name[i];
                if (char.IsHighSurrogate(c) && i + 1 < name.Length && char.IsLowSurrogate(name[i + 1]))
                {
                    builder.Append(c).Append(name[++i]);
                    continue;
                }

                if (char.IsSurrogate(c))
                    return null;
                switch (c)
                {
                    case '\b': builder.Append("\\b"); break;
                    case '\t': builder.Append("\\t"); break;
                    case '\f': builder.Append("\\f"); break;
                    case '\n': builder.Append("\\n"); break;
                    case '\r': builder.Append("\\r"); break;
                    case '\'': builder.Append("\\'"); break;
                    case '\\': builder.Append("\\\\"); break;
                    case < ' ': builder.Append("\\u").Append(((int)c).ToString("x4", CultureInfo.InvariantCulture)); break;
                    default: builder.Append(c); break;
                }
            }

            builder.Append("']");
        }

        return builder.ToString();
    }

    #endregion

    #region Encoding

    /// <summary>
    /// The lower and upper bound objects of one column, as Java writes them: one dictionary of every path in
    /// <paramref name="lower"/> or <paramref name="upper"/>, and each object holding its own paths' encoded
    /// primitives (see the <c>Encode*</c> methods). Null when no path has a bound.
    /// </summary>
    public static (byte[] Lower, byte[] Upper)? Encode(
        IReadOnlyDictionary<string, byte[]> lower, IReadOnlyDictionary<string, byte[]> upper)
    {
        var names = new SortedSet<string>(lower.Keys, StringComparer.Ordinal);
        names.UnionWith(upper.Keys);
        if (names.Count == 0)
            return null;

        var sorted = names.ToList();
        byte[] metadata = Metadata(sorted);
        return (Concat(metadata, Object(sorted, lower)), Concat(metadata, Object(sorted, upper)));
    }

    private static byte[] Concat(byte[] a, byte[] b)
    {
        var result = new byte[a.Length + b.Length];
        Buffer.BlockCopy(a, 0, result, 0, a.Length);
        Buffer.BlockCopy(b, 0, result, a.Length, b.Length);
        return result;
    }

    /// <summary>Java's <c>Variants.metadata(names)</c> for names already in Java's order.</summary>
    private static byte[] Metadata(List<string> names)
    {
        var strings = names.Select(n => Encoding.UTF8.GetBytes(n)).ToList();
        int dataSize = strings.Sum(s => s.Length);
        // Java sizes the dictionary length and every offset by the data size alone.
        int offsetSize = SizeOf(dataSize);
        var buffer = new byte[1 + offsetSize + ((strings.Count + 1) * offsetSize) + dataSize];
        buffer[0] = (byte)(((offsetSize - 1) << 6) | 0b1_0000 | 0b0001); // version 1, sorted
        WriteUnsigned(buffer, 1, strings.Count, offsetSize);
        int offsets = 1 + offsetSize;
        int data = offsets + ((strings.Count + 1) * offsetSize);
        int next = 0;
        for (int i = 0; i < strings.Count; i++)
        {
            WriteUnsigned(buffer, offsets + (i * offsetSize), next, offsetSize);
            Buffer.BlockCopy(strings[i], 0, buffer, data + next, strings[i].Length);
            next += strings[i].Length;
        }

        WriteUnsigned(buffer, offsets + (strings.Count * offsetSize), next, offsetSize);
        return buffer;
    }

    /// <summary>Java's <c>ShreddedObject</c> serialization: fields in name order, values laid out in that order.</summary>
    private static byte[] Object(List<string> dictionary, IReadOnlyDictionary<string, byte[]> fields)
    {
        var entries = new List<(int Id, byte[] Value)>();
        for (int id = 0; id < dictionary.Count; id++)
        {
            if (fields.TryGetValue(dictionary[id], out byte[]? value))
                entries.Add((id, value));
        }

        int dataSize = entries.Sum(e => e.Value.Length);
        int fieldIdSize = SizeOf(dictionary.Count);
        int offsetSize = SizeOf(dataSize);
        bool isLarge = entries.Count > 0xFF;
        int countSize = isLarge ? 4 : 1;
        var buffer = new byte[1 + countSize + (entries.Count * fieldIdSize) + ((entries.Count + 1) * offsetSize) + dataSize];
        buffer[0] = (byte)((isLarge ? 0b100_0000 : 0) | ((fieldIdSize - 1) << 4) | ((offsetSize - 1) << 2) | 0b10);
        WriteUnsigned(buffer, 1, entries.Count, countSize);
        int ids = 1 + countSize;
        int offsets = ids + (entries.Count * fieldIdSize);
        int data = offsets + ((entries.Count + 1) * offsetSize);
        int next = 0;
        for (int i = 0; i < entries.Count; i++)
        {
            WriteUnsigned(buffer, ids + (i * fieldIdSize), entries[i].Id, fieldIdSize);
            WriteUnsigned(buffer, offsets + (i * offsetSize), next, offsetSize);
            Buffer.BlockCopy(entries[i].Value, 0, buffer, data + next, entries[i].Value.Length);
            next += entries[i].Value.Length;
        }

        WriteUnsigned(buffer, offsets + (entries.Count * offsetSize), next, offsetSize);
        return buffer;
    }

    /// <summary>Java's <c>VariantUtil.sizeOf</c>: the bytes an unsigned value up to <paramref name="max"/> takes.</summary>
    private static int SizeOf(int max) => max <= 0xFF ? 1 : max <= 0xFFFF ? 2 : max <= 0xFF_FFFF ? 3 : 4;

    private static void WriteUnsigned(byte[] buffer, int offset, int value, int size)
    {
        for (int i = 0; i < size; i++)
            buffer[offset + i] = (byte)(value >> (8 * i));
    }

    /// <summary>A boolean primitive.</summary>
    public static byte[] EncodeBoolean(bool value) => [Header(value ? True : False)];

    /// <summary>An integer primitive of <paramref name="type"/>: <see cref="Int8"/> to <see cref="Int64"/>.</summary>
    public static byte[] EncodeInteger(int type, long value)
    {
        int width = type switch
        {
            Int8 => 1,
            Int16 => 2,
            Int32 => 4,
            Int64 => 8,
            _ => throw new ArgumentOutOfRangeException(nameof(type)),
        };
        return Fixed(type, value, width);
    }

    /// <summary>A primitive held in 4 or 8 little-endian bytes: a date (4), or a timestamp or time (8).</summary>
    public static byte[] EncodeFixed(int type, long value) => Fixed(type, value, type == Date ? 4 : 8);

    private static byte[] Fixed(int type, long value, int width)
    {
        var buffer = new byte[1 + width];
        buffer[0] = Header(type);
        for (int i = 0; i < width; i++)
            buffer[1 + i] = (byte)(value >> (8 * i));
        return buffer;
    }

    /// <summary>A float primitive.</summary>
    public static byte[] EncodeFloat(float value)
    {
#if NETSTANDARD2_0
        int bits = BitConverter.ToInt32(BitConverter.GetBytes(value), 0);
#else
        int bits = BitConverter.SingleToInt32Bits(value);
#endif
        return Fixed(Float, bits, 4);
    }

    /// <summary>A double primitive.</summary>
    public static byte[] EncodeDouble(double value) => Fixed(Double, BitConverter.DoubleToInt64Bits(value), 8);

    /// <summary>A decimal of <paramref name="type"/> (<see cref="Decimal4"/>, <see cref="Decimal8"/> or
    /// <see cref="Decimal16"/>): the scale byte, then the unscaled value little-endian, sign-extended.</summary>
    public static byte[] EncodeDecimal(int type, BigInteger unscaled, int scale)
    {
        int width = type switch
        {
            Decimal4 => 4,
            Decimal8 => 8,
            Decimal16 => 16,
            _ => throw new ArgumentOutOfRangeException(nameof(type)),
        };
        byte[] little = unscaled.ToByteArray(); // little-endian two's complement, minimal
        if (little.Length > width)
            throw new OverflowException($"An unscaled value of {little.Length} bytes is not a {width}-byte decimal.");
        var buffer = new byte[2 + width];
        buffer[0] = Header(type);
        buffer[1] = (byte)scale;
        byte pad = unscaled.Sign < 0 ? (byte)0xFF : (byte)0;
        for (int i = 0; i < width; i++)
            buffer[2 + i] = i < little.Length ? little[i] : pad;
        return buffer;
    }

    /// <summary>A string primitive, from its UTF-8: a short string up to 63 bytes, as Java writes it.</summary>
    public static byte[] EncodeString(ReadOnlySpan<byte> utf8)
    {
        if (utf8.Length <= MaxShortString)
        {
            var shortString = new byte[1 + utf8.Length];
            shortString[0] = (byte)((utf8.Length << 2) | 0b01);
            utf8.CopyTo(shortString.AsSpan(1));
            return shortString;
        }

        return LengthPrefixed(String, utf8);
    }

    /// <summary>A binary primitive.</summary>
    public static byte[] EncodeBinary(ReadOnlySpan<byte> bytes) => LengthPrefixed(Binary, bytes);

    /// <summary>A UUID primitive, from its 16 big-endian bytes.</summary>
    public static byte[] EncodeUuid(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length != 16)
            throw new ArgumentException("A UUID is 16 bytes.", nameof(bytes));
        var buffer = new byte[17];
        buffer[0] = Header(Uuid);
        bytes.CopyTo(buffer.AsSpan(1));
        return buffer;
    }

    private static byte[] LengthPrefixed(int type, ReadOnlySpan<byte> bytes)
    {
        var buffer = new byte[5 + bytes.Length];
        buffer[0] = Header(type);
        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(1), bytes.Length);
        bytes.CopyTo(buffer.AsSpan(5));
        return buffer;
    }

    private static byte Header(int primitiveType) => (byte)(primitiveType << 2);

    #endregion

    #region Decoding

    /// <summary>
    /// The bound <paramref name="bounds"/> (a column's serialized lower or upper bound object) holds for
    /// <paramref name="path"/>, as a <see cref="VariantBound"/>. False when the path has none, when the bytes are not
    /// a Variant object, and when its bound is of a type <see cref="VariantBound"/> does not hold (binary, UUID,
    /// time, nanosecond timestamps, null) or is a NaN.
    /// </summary>
    public static bool TryGetBound(byte[] bounds, string path, out VariantBound bound)
    {
        bound = default;
        try
        {
            return TryGetField(bounds, path, out int start, out int end)
                && TryDecodePrimitive(bounds.AsSpan(start, end - start), out bound);
        }
        catch (Exception e) when (e is IndexOutOfRangeException or ArgumentException or OverflowException
            or DecoderFallbackException)
        {
            return false;
        }
    }

    /// <summary>
    /// Every path <paramref name="bounds"/> (as in <see cref="TryGetBound"/>) bounds, with its bound both decoded and as
    /// the encoded primitive <see cref="Encode"/> takes. A path whose bound is not one <see cref="VariantBound"/> holds is
    /// left out. False when the bytes are not a Variant object, or name a path twice.
    /// </summary>
    public static bool TryGetBounds(byte[] bounds, out Dictionary<string, (VariantBound Bound, byte[] Encoded)> paths)
    {
        paths = new Dictionary<string, (VariantBound, byte[])>(StringComparer.Ordinal);
        try
        {
            if (!TryReadLayout(bounds, out var layout))
                return false;

            var starts = new int[layout.Count];
            for (int i = 0; i < starts.Length; i++)
                starts[i] = layout.ValueOffset(bounds, i);
            // Distinct, so that fields sharing one value do not each step over all the others' offsets (#1279 review).
            int[] ordered = starts.Distinct().ToArray();
            Array.Sort(ordered);

            var seen = new HashSet<string>(StringComparer.Ordinal);
            for (int i = 0; i < layout.Count; i++)
            {
                int id = layout.FieldId(bounds, i);
                if (id >= layout.DictionarySize || !layout.TryName(bounds, id, out int nameStart, out int nameEnd))
                    return false;
                // Checked before the value is decoded: a path named twice is ambiguous even when one of its bounds is
                // left out below (#1279 review).
                string name = Utf8(bounds.AsSpan(nameStart, nameEnd - nameStart));
                if (!seen.Add(name))
                    return false;

                // The value ends at the next greater offset (the last at the data's end), as in TryGetField. Two
                // fields may share one value.
                int next = Array.BinarySearch(ordered, starts[i]) + 1;
                int end = next < ordered.Length ? ordered[next] : layout.DataSize;
                var encoded = bounds.AsSpan(layout.Values + starts[i], end - starts[i]);
                if (!TryDecodeOrDecline(encoded, out var bound))
                    continue;
                paths.Add(name, (bound, encoded.ToArray()));
            }

            return true;
        }
        catch (Exception e) when (e is IndexOutOfRangeException or ArgumentException or OverflowException
            or DecoderFallbackException)
        {
            return false;
        }
    }

    /// <summary><see cref="TryDecodePrimitive"/>, a malformed primitive declined rather than thrown for: it costs its own
    /// path's bound, not the others'.</summary>
    private static bool TryDecodeOrDecline(ReadOnlySpan<byte> value, out VariantBound bound)
    {
        try
        {
            return TryDecodePrimitive(value, out bound);
        }
        catch (Exception e) when (e is IndexOutOfRangeException or ArgumentException or OverflowException
            or DecoderFallbackException)
        {
            bound = default;
            return false;
        }
    }

    /// <summary>
    /// The slice of a metadata-then-object buffer that the value of field <paramref name="key"/> may occupy: from its
    /// offset to the next greater offset in the object's list (the last being the data size). False when the object
    /// declares more data than the buffer holds, or any field's offset lies outside it.
    /// </summary>
    private static bool TryGetField(byte[] buffer, string key, out int start, out int end)
    {
        start = end = 0;
        if (!TryReadLayout(buffer, out var layout))
            return false;

        byte[] wanted = Encoding.UTF8.GetBytes(key);
        int keyId = -1;
        for (int id = 0; id < layout.DictionarySize; id++)
        {
            if (!layout.TryName(buffer, id, out int nameStart, out int nameEnd))
                return false;
            if (buffer.AsSpan(nameStart, nameEnd - nameStart).SequenceEqual(wanted))
            {
                keyId = id;
                break;
            }
        }

        if (keyId < 0)
            return false;

        for (int i = 0; i < layout.Count; i++)
        {
            if (layout.FieldId(buffer, i) != keyId)
                continue;
            int offset = layout.ValueOffset(buffer, i);

            // Values may be laid out in any order: the field's slice ends at the next value's start, or at the end.
            int next = layout.DataSize;
            for (int j = 0; j < layout.Count; j++)
            {
                int other = layout.ValueOffset(buffer, j);
                if (other > offset && other < next)
                    next = other;
            }

            start = layout.Values + offset;
            end = layout.Values + next;
            return true;
        }

        return false;
    }

    /// <summary>Where the parts of a metadata-then-object buffer lie.</summary>
    private readonly record struct Layout(
        int DictionarySize, int NameOffsets, int NameOffsetSize, int Names, int MetadataLength,
        int Count, int Ids, int IdSize, int ValueOffsets, int ValueOffsetSize, int Values, int DataSize)
    {
        /// <summary>The dictionary id of the object's field <paramref name="i"/>.</summary>
        public int FieldId(byte[] buffer, int i) => ReadUnsigned(buffer, Ids + (i * IdSize), IdSize);

        /// <summary>The offset of the value of field <paramref name="i"/> from <see cref="Values"/>.</summary>
        public int ValueOffset(byte[] buffer, int i) =>
            ReadUnsigned(buffer, ValueOffsets + (i * ValueOffsetSize), ValueOffsetSize);

        /// <summary>The bytes of the dictionary string <paramref name="id"/>; false when they lie outside it.</summary>
        public bool TryName(byte[] buffer, int id, out int start, out int end)
        {
            start = checked(Names + ReadUnsigned(buffer, NameOffsets + (id * NameOffsetSize), NameOffsetSize));
            end = checked(Names + ReadUnsigned(buffer, NameOffsets + ((id + 1) * NameOffsetSize), NameOffsetSize));
            return end >= start && end <= MetadataLength;
        }
    }

    /// <summary>Reads the headers of a metadata-then-object buffer. False when it is not one, when a table or the data
    /// it declares would overrun the buffer, or when a field's value starts outside the data.</summary>
    private static bool TryReadLayout(byte[] buffer, out Layout layout)
    {
        layout = default;
        if (buffer.Length < 1)
            return false;

        // Metadata: header, dictionary size, size + 1 offsets, then the strings. Sizes are checked, and each table
        // must fit in the buffer before it is read: a malformed size must not wrap into a small, plausible one, nor
        // go unnoticed because the key is found early (#1253 review). The caller treats overflow as malformed.
        byte header = buffer[0];
        if ((header & 0x0F) != 1)
            return false; // only version 1
        int offsetSize = ((header >> 6) & 0b11) + 1;
        int dictionarySize = ReadUnsigned(buffer, 1, offsetSize);
        int offsets = 1 + offsetSize;
        int strings = checked(offsets + ((dictionarySize + 1) * offsetSize));
        if (strings > buffer.Length)
            return false; // the dictionary's offsets alone would overrun the buffer
        int metadataLength = checked(strings + ReadUnsigned(buffer, offsets + (dictionarySize * offsetSize), offsetSize));
        if (metadataLength >= buffer.Length)
            return false; // no room for the object's header

        // The object: header, element count, field ids, count + 1 offsets, then the values.
        int o = metadataLength;
        byte valueHeader = buffer[o];
        if ((valueHeader & 0b11) != 2)
            return false;
        int fieldOffsetSize = ((valueHeader >> 2) & 0b11) + 1;
        int fieldIdSize = ((valueHeader >> 4) & 0b11) + 1;
        bool isLarge = (valueHeader & 0b100_0000) != 0;
        int countSize = isLarge ? 4 : 1;
        int count = ReadUnsigned(buffer, o + 1, countSize);
        int ids = o + 1 + countSize;
        int fieldOffsets = checked(ids + (count * fieldIdSize));
        int values = checked(fieldOffsets + ((count + 1) * fieldOffsetSize));
        if (values > buffer.Length)
            return false; // the object's ids and offsets alone would overrun the buffer
        int dataSize = ReadUnsigned(buffer, fieldOffsets + (count * fieldOffsetSize), fieldOffsetSize);
        if (checked(values + dataSize) > buffer.Length)
            return false;
        // Every value must start inside the data: an object with any offset outside it is malformed throughout.
        for (int i = 0; i < count; i++)
        {
            if (ReadUnsigned(buffer, fieldOffsets + (i * fieldOffsetSize), fieldOffsetSize) >= dataSize)
                return false;
        }

        layout = new Layout(dictionarySize, offsets, offsetSize, strings, metadataLength,
            count, ids, fieldIdSize, fieldOffsets, fieldOffsetSize, values, dataSize);
        return true;
    }

    private static int ReadUnsigned(byte[] buffer, int offset, int size)
    {
        if (offset < 0 || offset > buffer.Length - size)
            throw new IndexOutOfRangeException();
        uint value = 0;
        for (int i = 0; i < size; i++)
            value |= (uint)buffer[offset + i] << (8 * i);
        if (value > int.MaxValue)
            throw new OverflowException();
        return (int)value;
    }

    /// <summary>A primitive bound, read only from <paramref name="value"/>, the field's slice.</summary>
    private static bool TryDecodePrimitive(ReadOnlySpan<byte> value, out VariantBound bound)
    {
        bound = default;
        byte header = value[0];
        var payload = value.Slice(1);
        switch (header & 0b11)
        {
            case 1: // short string
            {
                int length = header >> 2;
                bound = VariantBound.String(Utf8(payload.Slice(0, Exact(payload, length))));
                return true;
            }

            case 0:
                break;
            default:
                return false; // an object or array bounds nothing
        }

        switch (header >> 2)
        {
            case True or False when payload.Length == 0:
                bound = VariantBound.Boolean((header >> 2) == True);
                return true;
            case Int8:
                bound = VariantBound.Integer(VariantBoundKind.Int8, (sbyte)payload[Exact(payload, 1) - 1]);
                return true;
            case Int16:
                bound = VariantBound.Integer(VariantBoundKind.Int16, BinaryPrimitives.ReadInt16LittleEndian(payload.Slice(0, Exact(payload, 2))));
                return true;
            case Int32:
                bound = VariantBound.Integer(VariantBoundKind.Int32, BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(0, Exact(payload, 4))));
                return true;
            case Int64:
                bound = VariantBound.Integer(VariantBoundKind.Int64, BinaryPrimitives.ReadInt64LittleEndian(payload.Slice(0, Exact(payload, 8))));
                return true;
            case Float:
            {
                int bits = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(0, Exact(payload, 4)));
#if NETSTANDARD2_0
                float real = BitConverter.ToSingle(BitConverter.GetBytes(bits), 0);
#else
                float real = BitConverter.Int32BitsToSingle(bits);
#endif
                if (float.IsNaN(real))
                    return false;
                bound = VariantBound.Float(real);
                return true;
            }

            case Double:
            {
                double real = BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(payload.Slice(0, Exact(payload, 8))));
                if (double.IsNaN(real))
                    return false;
                bound = VariantBound.Double(real);
                return true;
            }

            case Decimal4 or Decimal8 or Decimal16:
            {
                int width = (header >> 2) switch { Decimal4 => 4, Decimal8 => 8, _ => 16 };
                Exact(payload, 1 + width);
                int scale = payload[0];
                if (scale > 38)
                    return false;
#if NETSTANDARD2_0
                var unscaled = new BigInteger(payload.Slice(1, width).ToArray());
#else
                var unscaled = new BigInteger(payload.Slice(1, width), isUnsigned: false, isBigEndian: false);
#endif
                bound = VariantBound.Decimal(unscaled, scale);
                return true;
            }

            case Date:
                bound = VariantBound.Date(BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(0, Exact(payload, 4))));
                return true;
            case Timestamp:
                bound = VariantBound.Timestamp(BinaryPrimitives.ReadInt64LittleEndian(payload.Slice(0, Exact(payload, 8))));
                return true;
            case TimestampNtz:
                bound = VariantBound.TimestampNtz(BinaryPrimitives.ReadInt64LittleEndian(payload.Slice(0, Exact(payload, 8))));
                return true;
            case String:
            {
                int length = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(0, AtLeast(payload, 4)));
                if (length < 0)
                    return false;
                bound = VariantBound.String(Utf8(payload.Slice(4, Exact(payload, checked(4 + length)) - 4)));
                return true;
            }

            default:
                // Null bounds nothing; binary, UUID, time and nanosecond timestamps have no VariantBound, so no
                // variant_get result type reads them.
                return false;
        }
    }

    private static string Utf8(ReadOnlySpan<byte> bytes)
    {
#if NETSTANDARD2_0
        return StrictUtf8.GetString(bytes.ToArray());
#else
        return StrictUtf8.GetString(bytes);
#endif
    }

    /// <summary>
    /// <paramref name="length"/>, after checking the payload is exactly that long. A field's slice runs to the next
    /// value, and Java writes values back to back, so a well-formed primitive fills its slice; one that does not is
    /// malformed, and its bound unknown (#1253 review).
    /// </summary>
    private static int Exact(ReadOnlySpan<byte> payload, int length) =>
        payload.Length == length ? length : throw new IndexOutOfRangeException();

    /// <summary><paramref name="length"/>, after checking the payload holds at least that many bytes.</summary>
    private static int AtLeast(ReadOnlySpan<byte> payload, int length) =>
        payload.Length >= length ? length : throw new IndexOutOfRangeException();

    #endregion
}
