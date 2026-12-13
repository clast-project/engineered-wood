// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// <para>Iceberg Java 1.12's z-order value (<c>SparkZOrderUDF</c> and <c>ZOrderByteUtils</c>, from the 1.12.0 bytecode;
/// see issue #1163): each column's value as bytes that sort as the value does, then their bits interleaved.</para>
/// <para>Each column contributes 8 bytes, or <c>var-length-contribution</c> bytes for a string, uuid, binary or fixed
/// column. The z-value is their sum, capped at <c>max-output-size</c> as each column is added.</para>
/// </summary>
internal static class ZOrder
{
    /// <summary>Java's <c>ZOrderByteUtils.PRIMITIVE_BUFFER_SIZE</c>.</summary>
    public const int PrimitiveBytes = 8;

    /// <summary>Java's <c>var-length-contribution</c> default.</summary>
    public const int DefaultVarLengthContribution = 8;

    /// <summary>Java's <c>max-output-size</c> default.</summary>
    public const int DefaultMaxOutputSize = int.MaxValue;

    /// <summary>Java's name for the z-value column, which a table's own column may not take.</summary>
    public const string ColumnName = "ICEZVALUE";

    /// <summary>
    /// Java's <c>validZOrderColNames</c>: the columns <paramref name="names"/> name, in order, duplicates kept, less any
    /// that is an identity source of <paramref name="currentSpec"/> (the table's current spec, whatever the output spec),
    /// as such values are constant within a partition.
    /// </summary>
    /// <remarks>Java finds the columns when <c>zOrder</c> is called, and fails each group later on a type its UDF cannot
    /// encode or a nested column Spark cannot resolve by name; both are refused here, before anything is written.</remarks>
    /// <exception cref="ArgumentException">No columns, two fields whose names differ only in case (unless
    /// <paramref name="caseSensitive"/>), a table column named <c>ICEZVALUE</c>, a name the schema does not
    /// hold, only identity partition columns (each with Java's message); or a nested column, or one of a type that
    /// cannot be z-ordered.</exception>
    public static IReadOnlyList<NestedField> ResolveColumns(
        Schema schema, PartitionSpec currentSpec, IReadOnlyList<string> names, bool caseSensitive)
    {
        if (names.Count == 0)
            throw new ArgumentException("Cannot ZOrder when no columns are specified");
        var byName = IndexByName(schema, caseSensitive);
        if (byName.ContainsKey(ColumnName))
            throw new ArgumentException(
                $"Cannot zorder because the table has a column named '{ColumnName}', which conflicts with Iceberg's internal Z-order column name");

        var identitySources = new HashSet<int>(currentSpec.Fields.Where(f => f.Transform is IdentityTransform).Select(f => f.SourceId));
        var columns = new List<NestedField>(names.Count);
        foreach (string name in names)
        {
            if (!byName.TryGetValue(name, out var found))
                throw new ArgumentException(
                    $"Cannot find column '{name}' in table schema (case sensitive = {(caseSensitive ? "true" : "false")}): " +
                    IcebergLiterals.JavaTypeText(schema.AsStruct()));
            if (identitySources.Contains(found.Field.Id))
                continue;
            if (found.Nested)
                throw new ArgumentException(
                    $"Cannot ZOrder by nested column '{found.FullName}': Spark's z-order finds its columns by top-level name.");
            if (!Supports(found.Field.Type))
                throw new ArgumentException(
                    $"Cannot use column {found.FullName} of type {IcebergLiterals.JavaTypeText(found.Field.Type)} in ZOrdering, the type is unsupported");
            columns.Add(found.Field);
        }

        if (columns.Count == 0)
            throw new ArgumentException("Cannot ZOrder, all columns provided were identity partition columns and cannot be used");
        return columns;
    }

    /// <summary>Java's <c>TypeUtil.indexByName</c>: every field by its full name (<c>s.a</c>, <c>l.element</c>,
    /// <c>m.key</c>), lowercased for a case-insensitive lookup (<c>indexByLowerCaseName</c>), which refuses names that
    /// collide.</summary>
    private static Dictionary<string, (NestedField Field, string FullName, bool Nested)> IndexByName(
        Schema schema, bool caseSensitive)
    {
        var index = new Dictionary<string, (NestedField, string, bool)>(
            caseSensitive ? StringComparer.Ordinal : StringComparer.OrdinalIgnoreCase);
        Visit(schema.Fields, prefix: null);
        return index;

        void Visit(IReadOnlyList<NestedField> fields, string? prefix)
        {
            foreach (var field in fields)
            {
                string fullName = prefix is null ? field.Name : prefix + "." + field.Name;
                // Java's indexByLowerCaseName refuses two fields whose names differ only in case; its message names
                // them in hash order, EW's in schema order.
                if (index.TryGetValue(fullName, out var earlier))
                    throw new ArgumentException($"Cannot build lower case index: {earlier.Item2} and {fullName} collide");
                index[fullName] = (field, fullName, prefix is not null);
                VisitType(field.Type, fullName);
            }
        }

        void VisitType(IcebergType type, string fullName)
        {
            switch (type)
            {
                case StructType s:
                    Visit(s.Fields, fullName);
                    break;
                case ListType l:
                    Visit([new NestedField(l.ElementId, "element", l.ElementType, l.ElementRequired)], fullName);
                    break;
                case MapType m:
                    Visit(
                        [new NestedField(m.KeyId, "key", m.KeyType, true),
                         new NestedField(m.ValueId, "value", m.ValueType, m.ValueRequired)],
                        fullName);
                    break;
            }
        }
    }

    /// <summary>Whether a column of <paramref name="type"/> can be z-ordered: Spark reads it as a type
    /// <c>SparkZOrderUDF</c> encodes.</summary>
    public static bool Supports(IcebergType type) => type is BooleanType or IntegerType or LongType or FloatType
        or DoubleType or DateType or TimestampType or TimestamptzType or StringType or UuidType or BinaryType
        or FixedType;

    /// <summary>Whether a column of <paramref name="type"/> contributes <c>var-length-contribution</c> bytes rather
    /// than 8: Spark reads it as a string or as binary.</summary>
    public static bool IsVariableLength(IcebergType type) => type is StringType or UuidType or BinaryType or FixedType;

    /// <summary>
    /// The bytes each column contributes and their total, the z-value's width: Java's <c>increaseOutputSize</c>, which
    /// caps the running total at <paramref name="maxOutputSize"/> as each column is added.
    /// </summary>
    public static (int[] Contributions, int Width) Widths(
        IReadOnlyList<IcebergType> types, int varLengthContribution, int maxOutputSize)
    {
        var contributions = new int[types.Count];
        int total = 0;
        for (int i = 0; i < types.Count; i++)
        {
            contributions[i] = IsVariableLength(types[i]) ? varLengthContribution : PrimitiveBytes;
            total = (int)Math.Min((long)total + contributions[i], maxOutputSize);
        }

        return (contributions, total);
    }

    /// <summary>The ordered bytes of every value of <paramref name="leaf"/>, <paramref name="width"/> bytes a row, as
    /// Java's z-order UDF writes them for a column contributing <paramref name="width"/> bytes.</summary>
    public static void Encode(IArrowArray leaf, IcebergType type, int width, byte[] output) =>
        Encode(leaf, type, width, width, 0, leaf.Length, output);

    /// <summary>
    /// The ordered bytes of rows <paramref name="start"/> to <paramref name="start"/> + <paramref name="count"/> of
    /// <paramref name="leaf"/>, as Java's z-order UDF writes them for a column contributing
    /// <paramref name="contribution"/> bytes, but only the first <paramref name="stored"/> bytes of each: row
    /// <c>r</c>'s at <c>r * stored</c> in <paramref name="output"/>. A z-value of <c>w</c> bytes reads no column past
    /// its first <c>w</c> bytes, so a column need store no more; a string is still cut to a whole character at its
    /// full contribution.
    /// </summary>
    public static void Encode(
        IArrowArray leaf, IcebergType type, int contribution, int stored, int start, int count, byte[] output)
    {
        System.Array.Clear(output, 0, count * stored);
        switch (type)
        {
            case BooleanType:
            {
                var array = (BooleanArray)leaf;
                for (int r = 0; r < count; r++)
                {
                    // Java's booleanToOrderedBytesUDF: -127 (0x81) for true; the other seven bytes stay zero.
                    if (array.GetValue(start + r) == true)
                        output[r * stored] = 0x81;
                }
                return;
            }
            case IntegerType:
            {
                var array = (Int32Array)leaf;
                var values = array.Values;
                for (int r = 0; r < count; r++)
                {
                    if (!array.IsNull(start + r))
                        Put(WholeNumberBits(values[start + r]), output.AsSpan(r * stored, stored));
                }
                return;
            }
            case DateType:
            {
                // unix_date(c) cast to long: the days since the epoch.
                var array = (Date32Array)leaf;
                var values = array.Values;
                for (int r = 0; r < count; r++)
                {
                    if (!array.IsNull(start + r))
                        Put(WholeNumberBits(values[start + r]), output.AsSpan(r * stored, stored));
                }
                return;
            }
            case LongType:
            {
                var array = (Int64Array)leaf;
                var values = array.Values;
                for (int r = 0; r < count; r++)
                {
                    if (!array.IsNull(start + r))
                        Put(WholeNumberBits(values[start + r]), output.AsSpan(r * stored, stored));
                }
                return;
            }
            case TimestampType:
            {
                // Spark's TimestampNTZType; DateTimeUtil.microsFromTimestamp, the micros.
                var array = (TimestampArray)leaf;
                var values = array.Values;
                for (int r = 0; r < count; r++)
                {
                    if (!array.IsNull(start + r))
                        Put(WholeNumberBits(values[start + r]), output.AsSpan(r * stored, stored));
                }
                return;
            }
            case TimestamptzType:
            {
                // Spark's TimestampType, cast to long: Spark's cast gives the seconds, rounded down.
                var array = (TimestampArray)leaf;
                var values = array.Values;
                for (int r = 0; r < count; r++)
                {
                    if (!array.IsNull(start + r))
                        Put(WholeNumberBits(FloorDiv(values[start + r], 1_000_000)), output.AsSpan(r * stored, stored));
                }
                return;
            }
            case FloatType:
            {
                var array = (FloatArray)leaf;
                var values = array.Values;
                for (int r = 0; r < count; r++)
                {
                    if (!array.IsNull(start + r))
                        Put(FloatingPointBits(values[start + r]), output.AsSpan(r * stored, stored));
                }
                return;
            }
            case DoubleType:
            {
                var array = (DoubleArray)leaf;
                var values = array.Values;
                for (int r = 0; r < count; r++)
                {
                    if (!array.IsNull(start + r))
                        Put(FloatingPointBits(values[start + r]), output.AsSpan(r * stored, stored));
                }
                return;
            }
            case StringType:
            {
                var array = (StringArray)leaf;
                for (int r = 0; r < count; r++)
                {
                    if (!array.IsNull(start + r))
                        Utf8Prefix(array.GetBytes(start + r), contribution, output.AsSpan(r * stored, stored));
                }
                return;
            }
            case UuidType:
            {
                // Spark reads a uuid as a string: its text, lowercase, with hyphens.
                var array = (FixedSizeBinaryArray)leaf;
                Span<byte> text = stackalloc byte[36];
                for (int r = 0; r < count; r++)
                {
                    if (array.IsNull(start + r))
                        continue;
                    UuidText(array.GetBytes(start + r), text);
                    TruncateOrFill(text, output.AsSpan(r * stored, stored));
                }
                return;
            }
            case BinaryType:
            {
                var array = (BinaryArray)leaf;
                for (int r = 0; r < count; r++)
                {
                    if (!array.IsNull(start + r))
                        TruncateOrFill(array.GetBytes(start + r), output.AsSpan(r * stored, stored));
                }
                return;
            }
            case FixedType:
            {
                var array = (FixedSizeBinaryArray)leaf;
                for (int r = 0; r < count; r++)
                {
                    if (!array.IsNull(start + r))
                        TruncateOrFill(array.GetBytes(start + r), output.AsSpan(r * stored, stored));
                }
                return;
            }
            default:
                throw new NotSupportedException($"A {type} column cannot be z-ordered.");
        }
    }

    /// <summary>The first <c>output.Length</c> bytes of <paramref name="ordered"/>, big-endian.</summary>
    private static void Put(long ordered, Span<byte> output)
    {
        if (output.Length >= PrimitiveBytes)
        {
            BinaryPrimitives.WriteInt64BigEndian(output, ordered);
            return;
        }
        Span<byte> bytes = stackalloc byte[PrimitiveBytes];
        BinaryPrimitives.WriteInt64BigEndian(bytes, ordered);
        bytes.Slice(0, output.Length).CopyTo(output);
    }

    /// <summary>Java's <c>wholeNumberOrderedBytes</c>: the value with its sign bit flipped, big-endian.</summary>
    public static void WholeNumber(long value, byte[] output, int at) =>
        BinaryPrimitives.WriteInt64BigEndian(output.AsSpan(at, PrimitiveBytes), WholeNumberBits(value));

    private static long WholeNumberBits(long value) => value ^ long.MinValue;

    /// <summary>
    /// Java's <c>floatingPointOrderedBytes</c>: <c>Double.doubleToLongBits</c> (every NaN made the canonical NaN), the
    /// sign bit flipped for a positive value and every bit for a negative one, big-endian.
    /// </summary>
    public static void FloatingPoint(double value, byte[] output, int at) =>
        BinaryPrimitives.WriteInt64BigEndian(output.AsSpan(at, PrimitiveBytes), FloatingPointBits(value));

    private static long FloatingPointBits(double value)
    {
        long bits = double.IsNaN(value) ? 0x7ff8000000000000L : BitConverter.DoubleToInt64Bits(value);
        return bits ^ ((bits >> 63) | long.MinValue);
    }

    /// <summary>Java's <c>byteTruncateOrFill</c>: the first bytes of <paramref name="value"/>, the rest of
    /// <paramref name="output"/> (already zero) left zero.</summary>
    public static void TruncateOrFill(ReadOnlySpan<byte> value, Span<byte> output) =>
        value.Slice(0, Math.Min(value.Length, output.Length)).CopyTo(output);

    /// <summary>
    /// Java's <c>stringToOrderedBytes</c>: the string's UTF-8 encoding into <paramref name="output"/> (already zero), as
    /// a <c>CharsetEncoder</c> writes it into a buffer that size. On overflow it stops before the first character that
    /// does not fit whole. Bytes that are not valid UTF-8 are decoded with replacement characters first, as Spark's
    /// <c>UTF8String.toString</c> decodes them.
    /// </summary>
    public static void Utf8Prefix(ReadOnlySpan<byte> utf8, Span<byte> output) => Utf8Prefix(utf8, output.Length, output);

    /// <summary>The first <c>output.Length</c> bytes of <see cref="Utf8Prefix(ReadOnlySpan{byte}, Span{byte})"/> into
    /// a buffer of <paramref name="contribution"/> bytes: the cut to a whole character is made at
    /// <paramref name="contribution"/>, not at <c>output.Length</c>.</summary>
    public static void Utf8Prefix(ReadOnlySpan<byte> utf8, int contribution, Span<byte> output)
    {
        if (!IsValidUtf8(utf8))
        {
            byte[] decoded = Encoding.UTF8.GetBytes(Encoding.UTF8.GetString(utf8.ToArray()));
            utf8 = decoded;
        }

        int end = utf8.Length;
        if (end > contribution)
        {
            // Back off to the start of the character the cut falls in: a continuation byte is 10xxxxxx.
            end = contribution;
            while (end > 0 && (utf8[end] & 0xC0) == 0x80)
                end--;
        }
        utf8.Slice(0, Math.Min(end, output.Length)).CopyTo(output);
    }

    /// <summary>Java's <c>interleaveBits</c> over one value per column: <see cref="Interleave(byte[][], int[], int, Span{byte})"/>
    /// of row 0, each column as wide as its array.</summary>
    public static void Interleave(byte[][] columns, Span<byte> output) =>
        Interleave(columns, columns.Select(c => c.Length).ToArray(), 0, output);

    /// <summary>
    /// Java's <c>interleaveBits</c>: the columns' bits, most significant first, taken one from each column in turn
    /// (bit 7 of byte 0 of each, then bit 6, ...) into <paramref name="output"/>, until it is full. A column with no
    /// byte at the current index is skipped.
    /// </summary>
    /// <param name="columns">Each column's ordered bytes, <paramref name="widths"/> bytes a row.</param>
    /// <param name="widths">The bytes each column contributes.</param>
    /// <param name="row">The row whose bytes are interleaved.</param>
    /// <param name="output">The z-value; its length is the width.</param>
    public static void Interleave(byte[][] columns, int[] widths, int row, Span<byte> output)
    {
        output.Clear();
        int sourceColumn = 0, sourceByte = 0, sourceBit = 7, outputByte = 0, outputBit = 7;
        while (outputByte < output.Length)
        {
            int bit = (columns[sourceColumn][row * widths[sourceColumn] + sourceByte] >> sourceBit) & 1;
            output[outputByte] |= (byte)(bit << outputBit);
            if (--outputBit == -1)
            {
                outputByte++;
                outputBit = 7;
            }
            if (outputByte == output.Length)
                break;

            do
            {
                if (++sourceColumn == columns.Length)
                {
                    sourceColumn = 0;
                    if (--sourceBit == -1)
                    {
                        sourceByte++;
                        sourceBit = 7;
                    }
                }
            }
            while (widths[sourceColumn] <= sourceByte);
        }
    }

    /// <summary>A uuid's 36-character lowercase text, from its 16 big-endian bytes.</summary>
    private static void UuidText(ReadOnlySpan<byte> bytes, Span<byte> text)
    {
        const string hex = "0123456789abcdef";
        int at = 0;
        for (int i = 0; i < 16; i++)
        {
            if (i is 4 or 6 or 8 or 10)
                text[at++] = (byte)'-';
            text[at++] = (byte)hex[bytes[i] >> 4];
            text[at++] = (byte)hex[bytes[i] & 0xF];
        }
    }

    private static long FloorDiv(long value, long divisor)
    {
        long quotient = value / divisor;
        return (value % divisor != 0 && (value < 0) != (divisor < 0)) ? quotient - 1 : quotient;
    }

    private static bool IsValidUtf8(ReadOnlySpan<byte> bytes)
    {
#if NET8_0_OR_GREATER
        return System.Text.Unicode.Utf8.IsValid(bytes);
#else
        try
        {
            new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true).GetCharCount(bytes.ToArray());
            return true;
        }
        catch (DecoderFallbackException)
        {
            return false;
        }
#endif
    }
}
