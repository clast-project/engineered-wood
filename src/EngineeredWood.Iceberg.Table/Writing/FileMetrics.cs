// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Numerics;
using Apache.Arrow;
using EngineeredWood.Iceberg.Values;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>The metrics of one data file, keyed by field id, with bounds in single-value binary form.</summary>
internal sealed record DataFileMetrics(
    Dictionary<int, long> ColumnSizes,
    Dictionary<int, long> ValueCounts,
    Dictionary<int, long> NullValueCounts,
    Dictionary<int, long> NanValueCounts,
    Dictionary<int, byte[]> LowerBounds,
    Dictionary<int, byte[]> UpperBounds,
    IReadOnlyList<long> SplitOffsets);

/// <summary>
/// A table schema's columns as a data file's metrics see them, and the metrics of a Parquet file written with that
/// schema, as Iceberg Java's <c>ParquetMetrics</c> derives them from a footer.
/// </summary>
/// <remarks>
/// <para>For each primitive column under a mode other than <c>none</c>:</para>
/// <list type="bullet">
/// <item><c>column_sizes</c> is the sum of its chunks' compressed sizes, dictionary pages included.</item>
/// <item>Value and null counts come from the chunks, and a float or double column also gets its NaN count, zero
/// included. A column of a list or a map gets none of these, nor bounds; nor does a column any of whose chunks has
/// no statistics.</item>
/// <item>Bounds are recorded under <c>truncate(N)</c> and <c>full</c>. Those of a string, binary, float, double or
/// UUID column come from the values written (see <see cref="ValueBounds"/>): the Parquet writer truncates a string's or
/// binary's statistics to 64 bytes, and records a zero minimum as <c>-0.0</c> whichever zeros it saw, where Java's
/// writer records the zero itself. UUID bounds are recorded only when they hold in both orders implementations
/// compare UUIDs in (see <see cref="ValueKind.Uuid"/>). The others come from the chunks' statistics, merged in the order
/// Iceberg Java compares the type in. A string or binary bound is then truncated to N code
/// points or bytes; no other type is. A float's or double's bounds leave NaN out.</item>
/// </list>
/// <para>A <c>variant</c> column's counts and its path-keyed bounds come from its shredded columns, as
/// <see cref="VariantFileMetrics"/> describes.</para>
/// <para>Checked against every data file of the Spark corpus (<c>SparkWriterMetricsCorpusTests</c>).</para>
/// </remarks>
internal sealed class FileMetrics
{
    private readonly MetricsConfig _config;
    private readonly Dictionary<int, IcebergType> _types = new();
    private readonly Dictionary<int, string> _names;

    public FileMetrics(Schema schema, MetricsConfig config)
    {
        _config = config;
        _names = ColumnNames.Of(schema);
        CollectTypes(schema.Fields);
        BoundedValueColumns = CollectValueColumns(schema);
    }

    /// <summary>The string, binary, float, double and UUID columns, outside any list or map, whose bounds the written
    /// values give.</summary>
    public IReadOnlyList<ValueColumn> BoundedValueColumns { get; }

    private void CollectTypes(IReadOnlyList<NestedField> fields)
    {
        foreach (var field in fields)
            CollectType(field.Id, field.Type);
    }

    private void CollectType(int id, IcebergType type)
    {
        _types[id] = type;
        switch (type)
        {
            case StructType s:
                CollectTypes(s.Fields);
                break;
            case ListType l:
                CollectType(l.ElementId, l.ElementType);
                break;
            case MapType m:
                CollectType(m.KeyId, m.KeyType);
                CollectType(m.ValueId, m.ValueType);
                break;
        }
    }

    private List<ValueColumn> CollectValueColumns(Schema schema)
    {
        var columns = new List<ValueColumn>();
        Walk(schema.Fields, []);
        return columns;

        void Walk(IReadOnlyList<NestedField> fields, int[] parents)
        {
            for (int i = 0; i < fields.Count; i++)
            {
                var field = fields[i];
                int[] path = [.. parents, i];
                switch (field.Type)
                {
                    case StructType s:
                        Walk(s.Fields, path);
                        break;
                    case StringType or BinaryType or FloatType or DoubleType or UuidType when _config.ModeOf(_names[field.Id]).RecordsBounds:
                        columns.Add(new ValueColumn(field.Id, path, field.Type switch
                        {
                            FloatType => ValueKind.Float,
                            DoubleType => ValueKind.Double,
                            UuidType => ValueKind.Uuid,
                            _ => ValueKind.Bytes,
                        }));
                        break;
                }
            }
        }
    }

    /// <summary>The metrics of a file whose footer is <paramref name="footer"/> and whose string and binary values
    /// had <paramref name="valueBounds"/>.</summary>
    public DataFileMetrics Compute(FileMetaData footer, ValueBounds valueBounds)
    {
        var sizes = new Dictionary<int, long>();
        var values = new Dictionary<int, long>();
        var nulls = new Dictionary<int, long>();
        var nans = new Dictionary<int, long>();
        var lower = new Dictionary<int, byte[]>();
        var upper = new Dictionary<int, byte[]>();
        var unknownNulls = new HashSet<int>();
        var noStatistics = new HashSet<int>();

        var leaves = Leaves(footer.Schema);
        foreach (var rowGroup in footer.RowGroups)
        {
            for (int c = 0; c < rowGroup.Columns.Count && c < leaves.Count; c++)
            {
                var leaf = leaves[c];
                var chunk = rowGroup.Columns[c].MetaData;
                if (leaf.FieldId is not int id || chunk is null || !_types.TryGetValue(id, out var type)
                    || !_names.TryGetValue(id, out string? name))
                    continue;
                var mode = _config.ModeOf(name);
                if (!mode.RecordsCounts)
                    continue;

                Add(sizes, id, chunk.TotalCompressedSize);
                if (leaf.Repeated || noStatistics.Contains(id))
                    continue;

                var stats = chunk.Statistics;
                if (stats is null || (stats.NullCount is null && stats.MinValue is null && stats.Min is null))
                {
                    noStatistics.Add(id);
                    continue;
                }

                Add(values, id, chunk.NumValues);
                if (stats.NullCount is long nullCount)
                    Add(nulls, id, nullCount);
                else
                    unknownNulls.Add(id);
                if (type is FloatType or DoubleType)
                    Add(nans, id, stats.NanCount ?? 0);

                if (mode.RecordsBounds && type is not (StringType or BinaryType or FloatType or DoubleType or UuidType)
                    && (stats.MinValue ?? stats.Min) is { } min && (stats.MaxValue ?? stats.Max) is { } max)
                {
                    var lowerBound = Bound(type, leaf.Element, min);
                    var upperBound = Bound(type, leaf.Element, max);
                    if (!lower.TryGetValue(id, out var currentLower) || Compare(type, lowerBound, currentLower) < 0)
                        lower[id] = lowerBound;
                    if (!upper.TryGetValue(id, out var currentUpper) || Compare(type, upperBound, currentUpper) > 0)
                        upper[id] = upperBound;
                }
            }
        }

        foreach (int id in noStatistics)
        {
            values.Remove(id);
            nulls.Remove(id);
            nans.Remove(id);
            lower.Remove(id);
            upper.Remove(id);
        }

        foreach (int id in unknownNulls)
            nulls.Remove(id);

        foreach (var (id, type) in _types)
        {
            if (type is not VariantType || !_names.TryGetValue(id, out string? variantName))
                continue;
            var mode = _config.ModeOf(variantName);
            if (!mode.RecordsCounts
                || VariantFileMetrics.Compute(footer, id, mode.RecordsBounds ? mode.BoundLength : 0) is not { } variant)
                continue;
            values[id] = variant.ValueCount;
            if (variant.NullCount is long variantNulls)
                nulls[id] = variantNulls;
            if (variant.Lower is { } variantLower && variant.Upper is { } variantUpper)
            {
                lower[id] = variantLower;
                upper[id] = variantUpper;
            }
        }

        foreach (var column in BoundedValueColumns)
        {
            if (noStatistics.Contains(column.FieldId) || !valueBounds.TryGet(column.FieldId, out var min, out var max))
                continue;
            if (column.Kind != ValueKind.Bytes)
            {
                // A float's or double's bounds are the values seen, NaN aside, -0.0 below +0.0, and a UUID's the values
                // seen: not truncated.
                lower[column.FieldId] = min;
                upper[column.FieldId] = max;
                continue;
            }

            int length = _config.ModeOf(_names[column.FieldId]).BoundLength;
            bool isString = _types[column.FieldId] is StringType;
            lower[column.FieldId] = isString ? BoundTruncation.StringLower(min, length) : BoundTruncation.BinaryLower(min, length);
            if ((isString ? BoundTruncation.StringUpper(max, length) : BoundTruncation.BinaryUpper(max, length)) is { } up)
                upper[column.FieldId] = up;
        }

        var splits = new List<long>(footer.RowGroups.Count);
        foreach (var rowGroup in footer.RowGroups)
        {
            if (rowGroup.Columns.Count > 0 && rowGroup.Columns[0].MetaData is { } first)
                splits.Add(first.DictionaryPageOffset is long dictionary && dictionary > 0 ? Math.Min(dictionary, first.DataPageOffset) : first.DataPageOffset);
        }

        splits.Sort();
        return new DataFileMetrics(sizes, values, nulls, nans, lower, upper, splits);
    }

    private static void Add(Dictionary<int, long> map, int id, long value) =>
        map[id] = map.TryGetValue(id, out long current) ? current + value : value;

    /// <summary>A chunk statistic as Appendix D single-value binary.</summary>
    private static byte[] Bound(IcebergType type, SchemaElement element, byte[] statistic) => type switch
    {
        // Parquet stores these little-endian at the same widths, as Appendix D does; a fixed is bytes.
        BooleanType or IntegerType or DateType or LongType or TimeType or TimestampType or TimestamptzType
            or TimestampNsType or TimestamptzNsType or FloatType or DoubleType or FixedType => statistic,
        DecimalType => SingleValueBinary.UnscaledBigEndian(Unscaled(element, statistic)),
        _ => throw new NotSupportedException($"A {type} column has no bound from a Parquet statistic."),
    };

    /// <summary>A decimal statistic's unscaled value, by its physical type.</summary>
    private static BigInteger Unscaled(SchemaElement element, byte[] statistic) => element.Type switch
    {
        PhysicalType.Int32 => BinaryPrimitives.ReadInt32LittleEndian(statistic),
        PhysicalType.Int64 => BinaryPrimitives.ReadInt64LittleEndian(statistic),
        _ => BigEndianSigned(statistic),
    };

    private static BigInteger BigEndianSigned(byte[] bytes)
    {
#if NETSTANDARD2_0
        var little = (byte[])bytes.Clone();
        System.Array.Reverse(little);
        return new BigInteger(little);
#else
        return new BigInteger(bytes, isUnsigned: false, isBigEndian: true);
#endif
    }

    /// <summary>Two bounds of <paramref name="type"/> in Iceberg Java's order for it. UUID bounds never get here: they
    /// come from the values written, not from the statistics.</summary>
    private static int Compare(IcebergType type, byte[] a, byte[] b) => type switch
    {
        BooleanType => a[0].CompareTo(b[0]),
        IntegerType or DateType => BinaryPrimitives.ReadInt32LittleEndian(a).CompareTo(BinaryPrimitives.ReadInt32LittleEndian(b)),
        LongType or TimeType or TimestampType or TimestamptzType or TimestampNsType or TimestamptzNsType =>
            BinaryPrimitives.ReadInt64LittleEndian(a).CompareTo(BinaryPrimitives.ReadInt64LittleEndian(b)),
        // Java's Float.compare and Double.compare: -0.0 below +0.0.
        FloatType => JavaCompare(BitConverter.ToSingle(a, 0), BitConverter.ToSingle(b, 0)),
        DoubleType => JavaCompare(BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(a)),
            BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(b))),
        DecimalType => BigEndianSigned(a).CompareTo(BigEndianSigned(b)),
        _ => a.AsSpan().SequenceCompareTo(b),
    };

    private static int JavaCompare(double a, double b)
    {
        if (a < b) return -1;
        if (a > b) return 1;
        long ab = BitConverter.DoubleToInt64Bits(a), bb = BitConverter.DoubleToInt64Bits(b);
        return ab == bb ? 0 : ab < bb ? -1 : 1;
    }

    /// <summary>The leaves of a Parquet schema in column order: each one's element, field id, and whether it is
    /// under a repeated field (in a list or a map).</summary>
    private static List<Leaf> Leaves(IReadOnlyList<SchemaElement> schema)
    {
        var leaves = new List<Leaf>();
        int index = 1; // the root
        int rootChildren = schema.Count > 0 ? schema[0].NumChildren ?? 0 : 0;
        for (int i = 0; i < rootChildren; i++)
            Visit(repeated: false);
        return leaves;

        void Visit(bool repeated)
        {
            var element = schema[index++];
            bool isRepeated = repeated || element.RepetitionType == FieldRepetitionType.Repeated;
            if (element.NumChildren is int children && children > 0)
            {
                for (int i = 0; i < children; i++)
                    Visit(isRepeated);
            }
            else
            {
                leaves.Add(new Leaf(element, element.FieldId, isRepeated));
            }
        }
    }

    private readonly record struct Leaf(SchemaElement Element, int? FieldId, bool Repeated);
}

/// <summary>A column whose bounds the values written give, by field id and its path of field indexes through
/// structs.</summary>
internal sealed record ValueColumn(int FieldId, int[] Path, ValueKind Kind);

/// <summary>How a <see cref="ValueColumn"/>'s values are compared.</summary>
internal enum ValueKind
{
    /// <summary>A string or binary: unsigned bytes, which for UTF-8 is code-point order.</summary>
    Bytes,

    /// <summary>A float: Java's <c>Float.compare</c>, NaN left out.</summary>
    Float,

    /// <summary>A double: Java's <c>Double.compare</c>, NaN left out.</summary>
    Double,

    /// <summary>
    /// A UUID. Implementations compare it as unsigned bytes, except Iceberg Java, which compares its two 64-bit halves
    /// signed, and skips a file by bounds that do not hold in that order. So a column has bounds only when its least
    /// value is the same in both orders, and its greatest too (#1261). For RFC 9562 UUIDs that is when the first bit of
    /// all of them is alike, as for time-ordered (version 7) ones. EngineeredWood 0.5.0 merged the row groups'
    /// statistics as Java does (#978), so readers use the UUID bounds of later versions only
    /// (<see cref="Manifest.UuidBoundWriters"/>).
    /// </summary>
    Uuid,
}

/// <summary>
/// The least and greatest values written to one file of each <see cref="ValueColumn"/>, as Iceberg Java's writer
/// metrics and statistics order them. Values under a null struct are not values, and nor is NaN.
/// </summary>
internal sealed class ValueBounds
{
    private readonly IReadOnlyList<ValueColumn> _columns;
    private readonly byte[]?[] _min;
    private readonly byte[]?[] _max;
    private readonly double[] _minNumber;
    private readonly double[] _maxNumber;
    private readonly UuidRange[] _uuids;
    private readonly bool[] _seen;

    public ValueBounds(IReadOnlyList<ValueColumn> columns)
    {
        _columns = columns;
        _min = new byte[]?[columns.Count];
        _max = new byte[]?[columns.Count];
        _minNumber = new double[columns.Count];
        _maxNumber = new double[columns.Count];
        _uuids = new UuidRange[columns.Count];
        _seen = new bool[columns.Count];
    }

    /// <summary>A column's least and greatest values, as single-value binary; false when it had none, or for a UUID
    /// column when they depend on the order (see <see cref="ValueKind.Uuid"/>).</summary>
    public bool TryGet(int fieldId, out byte[] min, out byte[] max)
    {
        for (int i = 0; i < _columns.Count; i++)
        {
            if (_columns[i].FieldId != fieldId || !_seen[i])
                continue;
            switch (_columns[i].Kind)
            {
                case ValueKind.Float:
                    min = LittleEndian(BitConverter.GetBytes((float)_minNumber[i]));
                    max = LittleEndian(BitConverter.GetBytes((float)_maxNumber[i]));
                    return true;
                case ValueKind.Double:
                    min = LittleEndian(BitConverter.GetBytes(_minNumber[i]));
                    max = LittleEndian(BitConverter.GetBytes(_maxNumber[i]));
                    return true;
                case ValueKind.Uuid:
                    if (!_uuids[i].OrdersAgree)
                        break;
                    min = _uuids[i].Min.ToBytes();
                    max = _uuids[i].Max.ToBytes();
                    return true;
                default:
                    min = _min[i]!;
                    max = _max[i]!;
                    return true;
            }
        }

        min = max = [];
        return false;
    }

    private static byte[] LittleEndian(byte[] bytes)
    {
        if (!BitConverter.IsLittleEndian)
            System.Array.Reverse(bytes);
        return bytes;
    }

    /// <summary>Takes in rows <paramref name="offset"/> .. <paramref name="offset"/> + <paramref name="count"/> of a
    /// batch in the write schema's Arrow form.</summary>
    public void Add(RecordBatch batch, int offset, int count)
    {
        for (int c = 0; c < _columns.Count; c++)
        {
            var path = _columns[c].Path;
            var ancestors = new IArrowArray[path.Length - 1];
            IArrowArray array = batch.Column(path[0]);
            for (int k = 1; k < path.Length; k++)
            {
                ancestors[k - 1] = array;
                array = ((StructArray)array).Fields[path[k]];
            }

            if (array.NullCount == array.Length)
                continue;
            switch (_columns[c].Kind)
            {
                case ValueKind.Float:
                {
                    var values = (FloatArray)array;
                    for (int row = offset; row < offset + count; row++)
                    {
                        if (!values.IsNull(row) && !NullAncestor(ancestors, row))
                            AddNumber(c, values.GetValue(row)!.Value);
                    }

                    break;
                }

                case ValueKind.Double:
                {
                    var values = (DoubleArray)array;
                    for (int row = offset; row < offset + count; row++)
                    {
                        if (!values.IsNull(row) && !NullAncestor(ancestors, row))
                            AddNumber(c, values.GetValue(row)!.Value);
                    }

                    break;
                }

                case ValueKind.Uuid:
                    AddUuids(c, (Apache.Arrow.Arrays.FixedSizeBinaryArray)array, ancestors, offset, count);
                    break;

                default:
                    AddBytes(c, (BinaryArray)array, ancestors, offset, count); // StringArray is a BinaryArray
                    break;
            }
        }
    }

    private void AddNumber(int c, double value)
    {
        if (double.IsNaN(value))
            return;
        if (!_seen[c])
        {
            _minNumber[c] = _maxNumber[c] = value;
            _seen[c] = true;
            return;
        }

        if (JavaCompare(value, _minNumber[c]) < 0)
            _minNumber[c] = value;
        if (JavaCompare(value, _maxNumber[c]) > 0)
            _maxNumber[c] = value;
    }

    /// <summary>Java's <c>Double.compare</c> for values that are not NaN: <c>-0.0</c> below <c>+0.0</c>.</summary>
    private static int JavaCompare(double a, double b)
    {
        if (a < b) return -1;
        if (a > b) return 1;
        long ab = BitConverter.DoubleToInt64Bits(a), bb = BitConverter.DoubleToInt64Bits(b);
        return ab == bb ? 0 : ab < bb ? -1 : 1;
    }

    private void AddBytes(int c, BinaryArray values, IArrowArray[] ancestors, int offset, int count)
    {
        byte[]? min = _min[c], max = _max[c];
        ReadOnlySpan<byte> minSpan = min, maxSpan = max;
        int minRow = -1, maxRow = -1;
        for (int row = offset; row < offset + count; row++)
        {
            if (values.IsNull(row) || NullAncestor(ancestors, row))
                continue;
            var value = values.GetBytes(row);
            if ((min is null && minRow < 0) || value.SequenceCompareTo(minSpan) < 0)
            {
                minSpan = value;
                minRow = row;
            }

            if ((max is null && maxRow < 0) || value.SequenceCompareTo(maxSpan) > 0)
            {
                maxSpan = value;
                maxRow = row;
            }
        }

        if (minRow >= 0)
            _min[c] = minSpan.ToArray();
        if (maxRow >= 0)
            _max[c] = maxSpan.ToArray();
        if (minRow >= 0)
            _seen[c] = true;
        GC.KeepAlive(values);
    }

    private void AddUuids(int c, Apache.Arrow.Arrays.FixedSizeBinaryArray values, IArrowArray[] ancestors, int offset, int count)
    {
        var range = _uuids[c];
        bool seen = _seen[c];
        for (int row = offset; row < offset + count; row++)
        {
            if (values.IsNull(row) || NullAncestor(ancestors, row))
                continue;
            var bytes = values.GetBytes(row);
            var value = new Uuid(BinaryPrimitives.ReadUInt64BigEndian(bytes), BinaryPrimitives.ReadUInt64BigEndian(bytes.Slice(8)));
            if (!seen)
            {
                range = new UuidRange { Min = value, Max = value, SignedMin = value, SignedMax = value };
                seen = true;
                continue;
            }
            if (value.CompareTo(range.Min) < 0) range.Min = value;
            if (value.CompareTo(range.Max) > 0) range.Max = value;
            if (value.CompareSigned(range.SignedMin) < 0) range.SignedMin = value;
            if (value.CompareSigned(range.SignedMax) > 0) range.SignedMax = value;
        }

        _uuids[c] = range;
        _seen[c] = seen;
        GC.KeepAlive(values);
    }

    /// <summary>A UUID's two big-endian halves.</summary>
    private readonly record struct Uuid(ulong High, ulong Low)
    {
        /// <summary>The order of its bytes, unsigned.</summary>
        public int CompareTo(Uuid other) => High != other.High ? High.CompareTo(other.High) : Low.CompareTo(other.Low);

        /// <summary><c>java.util.UUID.compareTo</c>.</summary>
        public int CompareSigned(Uuid other) => High != other.High
            ? unchecked((long)High).CompareTo(unchecked((long)other.High))
            : unchecked((long)Low).CompareTo(unchecked((long)other.Low));

        public byte[] ToBytes()
        {
            var bytes = new byte[16];
            BinaryPrimitives.WriteUInt64BigEndian(bytes, High);
            BinaryPrimitives.WriteUInt64BigEndian(bytes.AsSpan(8), Low);
            return bytes;
        }
    }

    /// <summary>The least and greatest UUIDs of a column, in both orders.</summary>
    private struct UuidRange
    {
        public Uuid Min, Max, SignedMin, SignedMax;

        public readonly bool OrdersAgree => Min == SignedMin && Max == SignedMax;
    }

    private static bool NullAncestor(IArrowArray[] ancestors, int row)
    {
        foreach (var ancestor in ancestors)
        {
            if (ancestor.IsNull(row))
                return true;
        }

        return false;
    }
}
