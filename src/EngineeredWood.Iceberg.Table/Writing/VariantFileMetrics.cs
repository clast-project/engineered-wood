// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Numerics;
using EngineeredWood.Iceberg.Values;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;
using EngineeredWood.Parquet.Schema;
using ParquetLogicalType = EngineeredWood.Parquet.Metadata.LogicalType;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>The metrics of one <c>variant</c> column of a Parquet file: its counts, and its bounds if any path has
/// one (see <see cref="VariantBounds"/>).</summary>
internal sealed record VariantColumnMetrics(long ValueCount, long? NullCount, byte[]? Lower, byte[]? Upper);

/// <summary>
/// A <c>variant</c> column's metrics from a Parquet footer, as Iceberg Java 1.12's <c>ParquetMetrics</c> derives them
/// (its <c>MetricsVariantVisitor</c>).
/// </summary>
/// <remarks>
/// <para>The counts are the <c>metadata</c> column's: every row's value, and a null for each null variant. They are
/// unknown (no metrics at all) when a chunk of it has no statistics; the null count alone is unknown when a chunk
/// does not record it.</para>
/// <para>Bounds, under <c>truncate(N)</c> and <c>full</c> only, come from shredded <c>typed_value</c> columns, one
/// path each:</para>
/// <list type="bullet">
/// <item>A field's <c>typed_value</c> is bounded only while its residual <c>value</c> is null in every row, so a path
/// holding more than one type gets none. A residual counts as null where the footer says every value in it is a
/// variant null (its minimum and maximum both are). Without statistics for the residual, the path gets none.</item>
/// <item>A shredded object's own residual is not consulted: a shredded field may not appear in it.</item>
/// <item>Nothing below an array (a <c>LIST</c> <c>typed_value</c>) is bounded.</item>
/// <item>A path's bound is its statistics merged over the row groups, in the order Java compares the type in; a
/// chunk without statistics drops the path, and so does one holding values without a minimum and maximum. The
/// Parquet type gives the Variant type: signed integers at their width, a decimal at the width its precision implies,
/// date, time, timestamps in microseconds or nanoseconds, float, double, string, binary, UUID, boolean. Any other Parquet
/// type gives no bound.</item>
/// <item>A string or binary bound is truncated as a column's is; a maximum that cannot be rounded up is left out of
/// the upper object only.</item>
/// <item>A float or double path gets a bound only where every chunk's NaN count is zero. Java drops one whose merged
/// bound is NaN; but Parquet leaves NaN out of min/max and counts it apart (EW's writer always records the count), so
/// here the count decides, and a missing count is a possible NaN. A bound that left a NaN out would not hold for every
/// value, as the spec requires.</item>
/// <item>A string statistic that is not well-formed UTF-8 gives the path no bound.</item>
/// <item>A leaf whose effective column order is neither type-defined nor IEEE 754 total order has no usable minimum or
/// maximum: it keeps its counts, but gets no bound, and its residual nulls are not inferred from its extrema.</item>
/// <item>A UUID gets no bound. Parquet orders a UUID's statistics as unsigned bytes and Java merges them as signed
/// halves; merged across row groups, the result need not bound every value in either order.</item>
/// <item>A time is bounded only in microseconds, the Variant time's unit. Java also bounds a nanosecond time, copying
/// its raw value into a microsecond Variant time.</item>
/// </list>
/// <para>Two departures from Java, both giving fewer bounds. Java takes the first result as the <c>metadata</c>
/// counts, whatever it is, so when the <c>metadata</c> column has no statistics it would read a path's counts as the
/// column's; that footer gets no metrics here. And Java skips a chunk that has values but no minimum or maximum,
/// keeping the other row groups' bounds, which need not hold for its values; here the path gets no bound.</para>
/// </remarks>
internal static class VariantFileMetrics
{
    /// <summary>
    /// The metrics of the variant column whose group has field id <paramref name="fieldId"/>, or null when the footer
    /// has no such group outside a list or map, or its counts are unknown.
    /// </summary>
    /// <param name="footer">The file's footer.</param>
    /// <param name="fieldId">The variant column's field id.</param>
    /// <param name="boundLength">The mode's bound length; zero or less (<c>counts</c>) records no bounds.</param>
    public static VariantColumnMetrics? Compute(FileMetaData footer, int fieldId, int boundLength)
    {
        var root = Node.Build(footer.Schema);
        if (Find(root, fieldId, repeated: false) is not { } variant || variant.Child("metadata") is not { IsLeaf: true } metadata)
            return null;

        var walk = new Walk(footer, boundLength, UsableOrders(footer));
        if (walk.Counts(metadata) is not { } counts)
            return null;
        long? nullCount = counts.NullCount;
        if (boundLength <= 0)
            return new VariantColumnMetrics(counts.ValueCount, nullCount, null, null);

        var paths = walk.Value(variant, []) ?? [];
        var lower = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        var upper = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        foreach (var path in paths)
        {
            if (path.Lower is null && path.Upper is null)
                continue;
            if (VariantBounds.NormalizedPath(path.Fields) is not { } key)
                continue;
            if (path.Lower is not null)
                lower[key] = path.Lower;
            if (path.Upper is not null)
                upper[key] = path.Upper;
        }

        return VariantBounds.Encode(lower, upper) is var (lo, hi)
            ? new VariantColumnMetrics(counts.ValueCount, nullCount, lo, hi)
            : new VariantColumnMetrics(counts.ValueCount, nullCount, null, null);
    }

    /// <summary>
    /// For each leaf, whether its minimum and maximum may be read: its effective column order (as
    /// <see cref="SchemaDescriptor"/> settles it from the footer's list) is type-defined, or IEEE 754 total order,
    /// which only a float or double keeps. A schema the descriptor rejects gives no leaf usable extrema.
    /// </summary>
    private static bool[] UsableOrders(FileMetaData footer)
    {
        try
        {
            return new SchemaDescriptor(footer.Schema, footer.ColumnOrders).Columns
                .Select(c => c.ColumnOrder is ColumnOrder.TypeDefined or ColumnOrder.Ieee754TotalOrder)
                .ToArray();
        }
        catch (ParquetFormatException)
        {
            return [];
        }
    }

    private static Node? Find(Node node, int fieldId, bool repeated)
    {
        foreach (var child in node.Children)
        {
            bool isRepeated = repeated || child.Element.RepetitionType == FieldRepetitionType.Repeated;
            if (child.Element.FieldId == fieldId && !child.IsLeaf)
                return isRepeated ? null : child;
            if (!child.IsLeaf && Find(child, fieldId, isRepeated) is { } found)
                return found;
        }

        return null;
    }

    /// <summary>A node of a footer's schema tree: a group with children, or a leaf with its column index.</summary>
    private sealed class Node(SchemaElement element, int column)
    {
        public SchemaElement Element { get; } = element;

        public int Column { get; } = column;

        public List<Node> Children { get; } = [];

        public bool IsLeaf => Column >= 0;

        public Node? Child(string name) => Children.FirstOrDefault(c => c.Element.Name == name);

        public static Node Build(IReadOnlyList<SchemaElement> schema)
        {
            int index = 0, column = 0;
            return Visit();

            Node Visit()
            {
                var element = schema[index++];
                if (element.NumChildren is int children && (children > 0 || index == 1))
                {
                    var group = new Node(element, -1);
                    for (int i = 0; i < children; i++)
                        group.Children.Add(Visit());
                    return group;
                }

                return new Node(element, column++);
            }
        }
    }

    /// <summary>A path's counts, and its encoded bounds if it has them.</summary>
    private sealed record PathMetrics(List<string> Fields, long ValueCount, long? NullCount, byte[]? Lower, byte[]? Upper);

    private sealed class Walk(FileMetaData footer, int boundLength, bool[] usableOrders)
    {
        private bool ExtremaUsable(Node leaf) => leaf.Column < usableOrders.Length && usableOrders[leaf.Column];

        /// <summary>A binary column's counts, or null when a chunk has no statistics (Java's <c>counts()</c>).</summary>
        public (long ValueCount, long? NullCount)? Counts(Node leaf)
        {
            long values = 0;
            long? nulls = 0;
            foreach (var rowGroup in footer.RowGroups)
            {
                var chunk = Chunk(rowGroup, leaf);
                var stats = chunk?.Statistics;
                if (chunk is null || IsEmpty(stats))
                    return null;

                values += chunk.NumValues;
                // Every value a variant null: the count does not depend on the footer's null count.
                bool onlyNullVariants = ExtremaUsable(leaf) && stats!.MinValue is { Length: > 0 } min && stats.MaxValue is { Length: > 0 } max
                    && min[0] == 0 && max[0] == 0;
                if (onlyNullVariants)
                    nulls += chunk.NumValues;
                else
                    nulls = stats!.NullCount is long n ? nulls + n : null;
            }

            return (values, nulls);
        }

        /// <summary>
        /// Java's <c>visitValue</c>: the paths under a group holding <c>value</c> and/or <c>typed_value</c>; null when
        /// it has neither.
        /// </summary>
        public List<PathMetrics>? Value(Node group, List<string> fields)
        {
            bool hasValue = group.Child("value") is { IsLeaf: true };
            (long ValueCount, long? NullCount)? residual = hasValue ? Counts(group.Child("value")!) : null;

            if (group.Child("typed_value") is not { } typed)
                return hasValue ? Combine(hasValue, residual, null) : null;

            if (typed.IsLeaf)
            {
                var primitive = Primitive(typed, fields);
                return Combine(hasValue, residual, primitive is null ? [] : [primitive]);
            }

            if (IsList(typed.Element))
                return [];

            // An object: each field's paths, named by the field. Its own residual may not hold a shredded field.
            var result = new List<PathMetrics>();
            foreach (var field in typed.Children)
            {
                if (field.IsLeaf)
                    continue;
                if (Value(field, [.. fields, field.Element.Name]) is { } paths)
                    result.AddRange(paths);
            }

            return result;
        }

        /// <summary>Java's <c>value()</c>: the typed paths, kept only while the residual is null throughout.</summary>
        private static List<PathMetrics> Combine(bool hasValue, (long ValueCount, long? NullCount)? residual, List<PathMetrics>? typed)
        {
            if (!hasValue)
                return typed ?? [];
            if (residual is not { } counts)
                return []; // missing residual statistics invalidate the typed bounds
            return typed is not null && counts.NullCount == counts.ValueCount ? typed : [];
        }

        /// <summary>Java's <c>metrics(primitive)</c>, encoded: null where Java gives no result.</summary>
        private PathMetrics? Primitive(Node leaf, List<string> fields)
        {
            if (Kind(leaf.Element) is not { } kind)
                return null;

            long values = 0;
            long? nulls = 0;
            byte[]? min = null, max = null;
            bool nan = false;
            bool bounded = ExtremaUsable(leaf) && kind.Type != VariantBounds.Uuid;
            foreach (var rowGroup in footer.RowGroups)
            {
                var chunk = Chunk(rowGroup, leaf);
                var stats = chunk?.Statistics;
                if (chunk is null || IsEmpty(stats))
                    return null;

                nulls = stats!.NullCount is long n ? nulls + n : null;
                values += chunk.NumValues;
                if (!bounded)
                    continue;
                // Only a count of zero rules a NaN out: Parquet lets a writer leave the count out and NaN out of min/max.
                if (kind.Type is VariantBounds.Float or VariantBounds.Double && stats.NanCount is not 0)
                    nan = true;

                var (chunkMin, chunkMax) = MinMax(stats, kind);
                if (chunkMin is null || chunkMax is null)
                {
                    // Java skips such a chunk, keeping the other row groups' bounds. They hold for this one only if it
                    // has no value: otherwise a value of it could lie outside them.
                    if (stats.NullCount == chunk.NumValues)
                        continue;
                    return null;
                }
                if (!kind.WellFormed(chunkMin) || !kind.WellFormed(chunkMax))
                    return null;
                // A chunk whose minimum is above its maximum has malformed statistics; merged with other row groups
                // it could look sound, so the path gets no result (#1253 review).
                if (kind.Compare(chunkMin, chunkMax) > 0)
                    return null;
                if (min is null || kind.Compare(chunkMin, min) < 0)
                    min = chunkMin;
                if (max is null || kind.Compare(chunkMax, max) > 0)
                    max = chunkMax;
            }

            if (!bounded)
                return new PathMetrics(fields, values, nulls, null, null);
            if (nan || (min is not null && kind.IsNaN(min)) || (max is not null && kind.IsNaN(max)))
                return null;
            if (min is null || max is null)
                return new PathMetrics(fields, values, nulls, null, null);

            byte[] lower;
            byte[]? upper;
            switch (kind.Type)
            {
                case VariantBounds.String:
                    // Both extrema passed WellFormed, a strict UTF-8 check, so truncation cannot meet a bad sequence.
                    lower = VariantBounds.EncodeString(BoundTruncation.StringLower(min, boundLength));
                    upper = BoundTruncation.StringUpper(max, boundLength) is { } s ? VariantBounds.EncodeString(s) : null;
                    break;
                case VariantBounds.Binary:
                    lower = VariantBounds.EncodeBinary(BoundTruncation.BinaryLower(min, boundLength));
                    upper = BoundTruncation.BinaryUpper(max, boundLength) is { } b ? VariantBounds.EncodeBinary(b) : null;
                    break;
                default:
                    lower = kind.Encode(min);
                    upper = kind.Encode(max);
                    break;
            }

            return new PathMetrics(fields, values, nulls, lower, upper);
        }

        private static ColumnMetaData? Chunk(RowGroup rowGroup, Node leaf) =>
            leaf.Column < rowGroup.Columns.Count ? rowGroup.Columns[leaf.Column].MetaData : null;

        // parquet-mr's Statistics.isEmpty, as FileMetrics reads it: no null count and no minimum or maximum.
        private static bool IsEmpty(Statistics? stats) =>
            stats is null || (stats.NullCount is null && stats.MinValue is null && stats.Min is null);

        // parquet-mr reads the deprecated min and max only where their signed order is the type's: never for bytes.
        private static (byte[]? Min, byte[]? Max) MinMax(Statistics stats, PathKind kind) =>
            stats.MinValue is not null && stats.MaxValue is not null ? (stats.MinValue, stats.MaxValue)
            : kind.SignedOrder ? (stats.Min, stats.Max)
            : (null, null);
    }

    private static bool IsList(SchemaElement element) =>
        element.LogicalType is ParquetLogicalType.ListType
        || (element.LogicalType is null && element.ConvertedType == ConvertedType.List);

    /// <summary>The Variant type a shredded leaf's Parquet type gives (Java's <c>ParquetVariantUtil.convert</c>), or
    /// null for one it gives none, or whose physical type Java's conversion of its values would not accept.</summary>
    private static PathKind? Kind(SchemaElement element)
    {
        var physical = element.Type;
        var logical = element.LogicalType ?? FromConverted(element);
        switch (logical)
        {
            case null:
                return physical switch
                {
                    PhysicalType.Boolean => new PathKind(VariantBounds.True, 1),
                    PhysicalType.Int32 => new PathKind(VariantBounds.Int32, 4),
                    PhysicalType.Int64 => new PathKind(VariantBounds.Int64, 8),
                    PhysicalType.Float => new PathKind(VariantBounds.Float, 4),
                    PhysicalType.Double => new PathKind(VariantBounds.Double, 8),
                    PhysicalType.ByteArray => new PathKind(VariantBounds.Binary, -1),
                    _ => null,
                };
            case ParquetLogicalType.StringType when physical == PhysicalType.ByteArray:
                return new PathKind(VariantBounds.String, -1);
            case ParquetLogicalType.DecimalType d:
                return d.Precision <= 9 && physical == PhysicalType.Int32 ? new PathKind(VariantBounds.Decimal4, 4, d.Scale)
                    : d.Precision is > 9 and <= 18 && physical == PhysicalType.Int64 ? new PathKind(VariantBounds.Decimal8, 8, d.Scale)
                    : d.Precision > 18 && physical is PhysicalType.FixedLenByteArray or PhysicalType.ByteArray
                        ? new PathKind(VariantBounds.Decimal16, -1, d.Scale)
                    : null;
            case ParquetLogicalType.DateType when physical == PhysicalType.Int32:
                return new PathKind(VariantBounds.Date, 4);
            // The Variant time is microseconds. Java maps any TIME to it and copies the raw value, so its nanosecond bounds
            // are 1000 times too large; a nanosecond time gets none here.
            case ParquetLogicalType.TimeType { Unit: TimeUnit.Micros } when physical == PhysicalType.Int64:
                return new PathKind(VariantBounds.Time, 8);
            case ParquetLogicalType.TimestampType t when physical == PhysicalType.Int64:
                return t.Unit switch
                {
                    TimeUnit.Micros => new PathKind(t.IsAdjustedToUtc ? VariantBounds.Timestamp : VariantBounds.TimestampNtz, 8),
                    TimeUnit.Nanos => new PathKind(t.IsAdjustedToUtc ? VariantBounds.TimestampNanos : VariantBounds.TimestampNtzNanos, 8),
                    _ => null,
                };
            case ParquetLogicalType.IntType { IsSigned: true } i when physical is PhysicalType.Int32 or PhysicalType.Int64:
                return i.BitWidth switch
                {
                    8 when physical == PhysicalType.Int32 => new PathKind(VariantBounds.Int8, 4),
                    16 when physical == PhysicalType.Int32 => new PathKind(VariantBounds.Int16, 4),
                    32 when physical == PhysicalType.Int32 => new PathKind(VariantBounds.Int32, 4),
                    64 when physical == PhysicalType.Int64 => new PathKind(VariantBounds.Int64, 8),
                    _ => null,
                };
            case ParquetLogicalType.UuidType when physical == PhysicalType.FixedLenByteArray && element.TypeLength == 16:
                return new PathKind(VariantBounds.Uuid, 16);
            default:
                return null;
        }
    }

    /// <summary>The logical type parquet-mr reads a converted type as, for the converted types a bound can come from.</summary>
    private static ParquetLogicalType? FromConverted(SchemaElement element) => element.ConvertedType switch
    {
        ConvertedType.Utf8 => new ParquetLogicalType.StringType(),
        ConvertedType.Int8 => new ParquetLogicalType.IntType(8, true),
        ConvertedType.Int16 => new ParquetLogicalType.IntType(16, true),
        ConvertedType.Int32 => new ParquetLogicalType.IntType(32, true),
        ConvertedType.Int64 => new ParquetLogicalType.IntType(64, true),
        ConvertedType.Date => new ParquetLogicalType.DateType(),
        ConvertedType.Decimal => new ParquetLogicalType.DecimalType(element.Scale ?? 0, element.Precision ?? 0),
        ConvertedType.TimestampMicros => new ParquetLogicalType.TimestampType(true, TimeUnit.Micros),
        ConvertedType.TimeMicros => new ParquetLogicalType.TimeType(true, TimeUnit.Micros),
        null => null,
        // Any other converted type (unsigned integers, millisecond times, JSON, ...) gives no bound.
        _ => new ParquetLogicalType.UnknownLogicalType(-1),
    };

    /// <summary>How a path's Parquet statistics are read, compared and encoded, by the Variant type they give.</summary>
    private sealed class PathKind(int type, int width, int scale = 0)
    {
        /// <summary>The Variant primitive type id (<see cref="VariantBounds.True"/> for any boolean).</summary>
        public int Type { get; } = type;

        /// <summary>Whether the deprecated signed-order statistics are this type's order.</summary>
        public bool SignedOrder => Type is not (VariantBounds.String or VariantBounds.Binary or VariantBounds.Decimal16
            or VariantBounds.Uuid);

        public bool WellFormed(byte[] bytes) => Type switch
        {
            VariantBounds.String => IsUtf8(bytes),
            VariantBounds.Decimal16 when width < 0 => bytes.Length is > 0 and <= 16,
            _ => width < 0 || bytes.Length == width,
        };

        private static readonly System.Text.UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

        /// <summary>Whether <paramref name="bytes"/> is well-formed UTF-8: no cut, overlong or surrogate sequence.</summary>
        private static bool IsUtf8(byte[] bytes)
        {
            try
            {
                StrictUtf8.GetCharCount(bytes);
                return true;
            }
            catch (System.Text.DecoderFallbackException)
            {
                return false;
            }
        }

        public bool IsNaN(byte[] bytes) => Type switch
        {
            VariantBounds.Float => float.IsNaN(ReadFloat(bytes)),
            VariantBounds.Double => double.IsNaN(BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(bytes))),
            _ => false,
        };

        /// <summary>Two statistics in Java's natural order for the type.</summary>
        public int Compare(byte[] a, byte[] b) => Type switch
        {
            VariantBounds.True => a[0].CompareTo(b[0]),
            VariantBounds.Int8 or VariantBounds.Int16 or VariantBounds.Int32 or VariantBounds.Date or VariantBounds.Decimal4 =>
                BinaryPrimitives.ReadInt32LittleEndian(a).CompareTo(BinaryPrimitives.ReadInt32LittleEndian(b)),
            VariantBounds.Float => JavaCompare(ReadFloat(a), ReadFloat(b)),
            VariantBounds.Double => JavaCompare(BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(a)),
                BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(b))),
            VariantBounds.Decimal16 => BigEndian(a).CompareTo(BigEndian(b)),
            // java.util.UUID.compareTo: the most then the least significant 64 bits, each signed.
            VariantBounds.Uuid => BinaryPrimitives.ReadInt64BigEndian(a) is var am && BinaryPrimitives.ReadInt64BigEndian(b) is var bm && am != bm
                ? am.CompareTo(bm)
                : BinaryPrimitives.ReadInt64BigEndian(a.AsSpan(8)).CompareTo(BinaryPrimitives.ReadInt64BigEndian(b.AsSpan(8))),
            // Unsigned bytes: binary's order, and for UTF-8 code-point order.
            VariantBounds.String or VariantBounds.Binary => a.AsSpan().SequenceCompareTo(b),
            _ => BinaryPrimitives.ReadInt64LittleEndian(a).CompareTo(BinaryPrimitives.ReadInt64LittleEndian(b)),
        };

        /// <summary>A statistic as the Variant primitive Java writes for it.</summary>
        public byte[] Encode(byte[] bytes) => Type switch
        {
            VariantBounds.True => VariantBounds.EncodeBoolean(bytes[0] != 0),
            VariantBounds.Int8 or VariantBounds.Int16 or VariantBounds.Int32 =>
                // Java narrows with byteValue and shortValue, as here.
                VariantBounds.EncodeInteger(Type, BinaryPrimitives.ReadInt32LittleEndian(bytes)),
            VariantBounds.Int64 => VariantBounds.EncodeInteger(Type, BinaryPrimitives.ReadInt64LittleEndian(bytes)),
            VariantBounds.Float => VariantBounds.EncodeFloat(ReadFloat(bytes)),
            VariantBounds.Double => VariantBounds.EncodeDouble(BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(bytes))),
            VariantBounds.Decimal4 => VariantBounds.EncodeDecimal(Type, BinaryPrimitives.ReadInt32LittleEndian(bytes), scale),
            VariantBounds.Decimal8 => VariantBounds.EncodeDecimal(Type, BinaryPrimitives.ReadInt64LittleEndian(bytes), scale),
            VariantBounds.Decimal16 => VariantBounds.EncodeDecimal(Type, BigEndian(bytes), scale),
            VariantBounds.Date => VariantBounds.EncodeFixed(Type, BinaryPrimitives.ReadInt32LittleEndian(bytes)),
            VariantBounds.Uuid => VariantBounds.EncodeUuid(bytes),
            _ => VariantBounds.EncodeFixed(Type, BinaryPrimitives.ReadInt64LittleEndian(bytes)),
        };

        /// <summary>Java's <c>Double.compare</c> for values that are not NaN: <c>-0.0</c> below <c>+0.0</c>.</summary>
        private static int JavaCompare(double a, double b)
        {
            if (a < b) return -1;
            if (a > b) return 1;
            long ab = BitConverter.DoubleToInt64Bits(a), bb = BitConverter.DoubleToInt64Bits(b);
            return ab == bb ? 0 : ab < bb ? -1 : 1;
        }

        private static float ReadFloat(byte[] bytes)
        {
            int bits = BinaryPrimitives.ReadInt32LittleEndian(bytes);
#if NETSTANDARD2_0
            return BitConverter.ToSingle(BitConverter.GetBytes(bits), 0);
#else
            return BitConverter.Int32BitsToSingle(bits);
#endif
        }

        private static BigInteger BigEndian(byte[] bytes)
        {
#if NETSTANDARD2_0
            var little = (byte[])bytes.Clone();
            System.Array.Reverse(little);
            return new BigInteger(little);
#else
            return new BigInteger(bytes, isUnsigned: false, isBigEndian: true);
#endif
        }
    }
}
