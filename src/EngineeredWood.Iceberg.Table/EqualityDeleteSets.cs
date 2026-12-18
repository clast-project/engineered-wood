// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.IO.Hashing;
using System.Runtime.InteropServices;
using Apache.Arrow;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// One equality-delete group's delete rows: the values of its fields, in ascending field-id order, that delete a data row
/// they equal, compared as Iceberg Java's <c>StructLikeSet</c> compares them (a null equals a null, a float or double
/// NaN equals any NaN, <c>-0.0</c> does not equal <c>0.0</c>).
/// </summary>
/// <remarks>
/// <para>Filled by <see cref="Add"/> while its delete files are read, then <see cref="Seal">sealed</see>; a sealed set is
/// only read, and is safe to probe concurrently.</para>
/// <para>A group of one field holds its values typed (#1057 part 3): <see cref="LongDeleteSet"/> for booleans, integers,
/// dates, times, timestamps and floating-point values, <see cref="BytesDeleteSet"/> for strings, binary, fixed, UUIDs and
/// decimals; each is probed straight off the column's Arrow buffers. A group of several fields, or any group when typed
/// sets are turned off (the tests' oracle), holds every row as one byte key (<see cref="KeyDeleteSet"/>).</para>
/// <para>Both sides of a probe are read at the fields' types: the delete files' columns and the data file's are promoted
/// to them before they get here. A column of another Arrow type is a bug, and refused.</para>
/// </remarks>
internal abstract class EqualityDeleteSet
{
    /// <summary>How many distinct delete rows the set holds, a null counted as one.</summary>
    public abstract int Count { get; }

    /// <summary>The estimated bytes the sealed set holds on to, for <see cref="EqualityDeleteCache"/>.</summary>
    public abstract long EstimatedBytes { get; }

    /// <summary>The empty set for <paramref name="fields"/> (ascending by id): typed when there is one field and <paramref name="typed"/>.</summary>
    public static EqualityDeleteSet Create(IReadOnlyList<NestedField> fields, bool typed)
    {
        if (typed && fields.Count == 1)
        {
            var type = fields[0].Type;
            if (LongDeleteSet.KindOf(type) is { } kind)
                return new LongDeleteSet(kind);
            if (BytesDeleteSet.WidthOf(type) is { } width)
                return new BytesDeleteSet(width);
        }
        return new KeyDeleteSet();
    }

    /// <summary>Adds the <paramref name="length"/> rows of <paramref name="columns"/> (one per field, in the fields' order).</summary>
    public void Add(IReadOnlyList<IArrowArray> columns, int length)
    {
        AddRows(columns, length);
        // The sets read the columns through spans over their buffers, which root nothing: a column built by an Arrow
        // builder is native memory a finalizer frees, so a caller that holds it nowhere else could lose it mid-read
        // (#1212). See doc/arrow-span-lifetime.md.
        GC.KeepAlive(columns);
    }

    /// <summary>Adds the rows of <paramref name="other"/>, a set made for the same fields.</summary>
    public abstract void UnionWith(EqualityDeleteSet other);

    /// <summary>Done adding: lets go of the room kept for more.</summary>
    public abstract void Seal();

    /// <summary>
    /// Clears the bit of <paramref name="keep"/> (one per row, LSB first) of each of the <paramref name="length"/> rows of
    /// <paramref name="columns"/> the set holds; leaves the others as they are.
    /// </summary>
    public void ClearDeleted(IReadOnlyList<IArrowArray> columns, int length, Span<byte> keep)
    {
        ClearDeletedRows(columns, length, keep);
        GC.KeepAlive(columns); // as in Add
    }

    /// <summary><see cref="Add"/>, which keeps <paramref name="columns"/> alive until this returns.</summary>
    protected abstract void AddRows(IReadOnlyList<IArrowArray> columns, int length);

    /// <summary><see cref="ClearDeleted"/>, which keeps <paramref name="columns"/> alive until this returns.</summary>
    protected abstract void ClearDeletedRows(IReadOnlyList<IArrowArray> columns, int length, Span<byte> keep);

    protected static void Clear(Span<byte> bits, int index) => bits[index >> 3] &= (byte)~(1 << (index & 7));

    protected static bool IsValid(ReadOnlySpan<byte> validity, int offset, int index)
    {
        int bit = offset + index;
        return (validity[bit >> 3] & (1 << (bit & 7))) != 0;
    }

    protected static InvalidOperationException Mismatch(string set, IArrowArray array) =>
        new($"An equality-delete set of {set} values was given a column of Arrow type {array.Data.DataType.Name}.");
}

/// <summary>The values of one field that fit a <see cref="long"/>, kept in a <see cref="HashSet{T}"/>.</summary>
internal sealed class LongDeleteSet : EqualityDeleteSet
{
    /// <summary>How a field's values are read and turned into a <see cref="long"/>.</summary>
    internal enum Kind
    {
        /// <summary>0 or 1.</summary>
        Boolean,

        /// <summary>A 32-bit integer (int, date), sign-extended.</summary>
        Int32,

        /// <summary>A 64-bit integer (long, time, timestamps).</summary>
        Int64,

        /// <summary>A float, widened to a double (exact), then as <see cref="Double"/>.</summary>
        Float,

        /// <summary>A double's bits, every NaN as one: as Java's <c>Double.compare</c>, NaN equals NaN and -0.0 is not 0.0.</summary>
        Double,
    }

    private static readonly long NaNBits = BitConverter.DoubleToInt64Bits(double.NaN);

    private readonly Kind _kind;
    private HashSet<long> _values = new();
    private bool _containsNull;

    public LongDeleteSet(Kind kind) => _kind = kind;

    /// <summary>The kind of <paramref name="type"/>'s values, or null when they do not fit a long.</summary>
    public static Kind? KindOf(IcebergType type) => type switch
    {
        BooleanType => Kind.Boolean,
        IntegerType or DateType => Kind.Int32,
        LongType or TimeType or TimestampType or TimestamptzType or TimestampNsType or TimestamptzNsType => Kind.Int64,
        FloatType => Kind.Float,
        DoubleType => Kind.Double,
        _ => null,
    };

    public override int Count => _values.Count + (_containsNull ? 1 : 0);

    /// <summary>
    /// A sealed set's entries (hash, next and value: 16 bytes) and buckets (4), with room to spare: 23 bytes a key were
    /// measured retained at a million keys (.NET 10), against 20 counted.
    /// </summary>
    public override long EstimatedBytes => 24L * _values.Count + 128;

    /// <summary>A double's key: its bits, every NaN as one.</summary>
    internal static long DoubleKey(double value) => double.IsNaN(value) ? NaNBits : BitConverter.DoubleToInt64Bits(value);

    protected override void AddRows(IReadOnlyList<IArrowArray> columns, int length)
    {
        var array = columns[0];
        var validity = array.NullCount > 0 ? array.Data.Buffers[0].Span : default;
        int offset = array.Data.Offset;
        switch (_kind)
        {
            case Kind.Boolean:
            {
                var values = Booleans(array);
                for (int i = 0; i < length; i++)
                {
                    if (!validity.IsEmpty && !IsValid(validity, offset, i))
                        _containsNull = true;
                    else
                        _values.Add(IsValid(values, offset, i) ? 1 : 0);
                }
                break;
            }
            case Kind.Int32:
            {
                var values = Values<int>(array, 32);
                for (int i = 0; i < length; i++)
                {
                    if (!validity.IsEmpty && !IsValid(validity, offset, i))
                        _containsNull = true;
                    else
                        _values.Add(values[i]);
                }
                break;
            }
            case Kind.Int64:
            {
                var values = Values<long>(array, 64);
                for (int i = 0; i < length; i++)
                {
                    if (!validity.IsEmpty && !IsValid(validity, offset, i))
                        _containsNull = true;
                    else
                        _values.Add(values[i]);
                }
                break;
            }
            case Kind.Float:
            {
                var values = Floats(array);
                for (int i = 0; i < length; i++)
                {
                    if (!validity.IsEmpty && !IsValid(validity, offset, i))
                        _containsNull = true;
                    else
                        _values.Add(DoubleKey(values[i]));
                }
                break;
            }
            default:
            {
                var values = Doubles(array);
                for (int i = 0; i < length; i++)
                {
                    if (!validity.IsEmpty && !IsValid(validity, offset, i))
                        _containsNull = true;
                    else
                        _values.Add(DoubleKey(values[i]));
                }
                break;
            }
        }
    }

    public override void UnionWith(EqualityDeleteSet other)
    {
        var set = (LongDeleteSet)other;
        if (set._kind != _kind)
            throw new InvalidOperationException($"Cannot add a set of {set._kind} values to one of {_kind} values.");
        _values.UnionWith(set._values);
        _containsNull |= set._containsNull;
    }

    public override void Seal() => _values.TrimExcess();

    protected override void ClearDeletedRows(IReadOnlyList<IArrowArray> columns, int length, Span<byte> keep)
    {
        var array = columns[0];
        int offset = array.Data.Offset;
        var set = _values;
        bool hasNulls = array.NullCount > 0;
        var validity = hasNulls ? array.Data.Buffers[0].Span : default;
        switch (_kind)
        {
            case Kind.Boolean:
            {
                var values = Booleans(array);
                for (int i = 0; i < length; i++)
                {
                    if (hasNulls && !IsValid(validity, offset, i) ? _containsNull : set.Contains(IsValid(values, offset, i) ? 1 : 0))
                        Clear(keep, i);
                }
                break;
            }
            case Kind.Int32:
            {
                var values = Values<int>(array, 32);
                if (!hasNulls)
                {
                    for (int i = 0; i < length; i++)
                    {
                        if (set.Contains(values[i]))
                            Clear(keep, i);
                    }
                    break;
                }
                for (int i = 0; i < length; i++)
                {
                    if (!IsValid(validity, offset, i) ? _containsNull : set.Contains(values[i]))
                        Clear(keep, i);
                }
                break;
            }
            case Kind.Int64:
            {
                var values = Values<long>(array, 64);
                if (!hasNulls)
                {
                    for (int i = 0; i < length; i++)
                    {
                        if (set.Contains(values[i]))
                            Clear(keep, i);
                    }
                    break;
                }
                for (int i = 0; i < length; i++)
                {
                    if (!IsValid(validity, offset, i) ? _containsNull : set.Contains(values[i]))
                        Clear(keep, i);
                }
                break;
            }
            case Kind.Float:
            {
                var values = Floats(array);
                for (int i = 0; i < length; i++)
                {
                    if (hasNulls && !IsValid(validity, offset, i) ? _containsNull : set.Contains(DoubleKey(values[i])))
                        Clear(keep, i);
                }
                break;
            }
            default:
            {
                var values = Doubles(array);
                for (int i = 0; i < length; i++)
                {
                    if (hasNulls && !IsValid(validity, offset, i) ? _containsNull : set.Contains(DoubleKey(values[i])))
                        Clear(keep, i);
                }
                break;
            }
        }
    }

    // The values buffer of a boolean column, read at the array's offset by the caller.
    private ReadOnlySpan<byte> Booleans(IArrowArray array) =>
        array is BooleanArray ? array.Data.Buffers[1].Span : throw Mismatch(_kind.ToString(), array);

    private ReadOnlySpan<float> Floats(IArrowArray array) =>
        array is FloatArray ? Values<float>(array) : throw Mismatch(_kind.ToString(), array);

    private ReadOnlySpan<double> Doubles(IArrowArray array) =>
        array is DoubleArray ? Values<double>(array) : throw Mismatch(_kind.ToString(), array);

    // An integer column of the width the kind reads (int, date32, time32; long, time64, timestamp, ...): not a float.
    private ReadOnlySpan<T> Values<T>(IArrowArray array, int bits)
        where T : struct
    {
        if (array.Data.DataType is not A.FixedWidthType { BitWidth: var width } || width != bits
            || array.Data.DataType is A.FloatingPointType or A.FixedSizeBinaryType) // decimals are fixed-size binary
        {
            throw Mismatch(_kind.ToString(), array);
        }
        return Values<T>(array);
    }

    private static ReadOnlySpan<T> Values<T>(IArrowArray array)
        where T : struct =>
        MemoryMarshal.Cast<byte, T>(array.Data.Buffers[1].Span).Slice(array.Data.Offset, array.Length);
}

/// <summary>
/// The values of one byte-valued field (string, binary, fixed, uuid, decimal), in open-addressing tables over buffers of
/// their bytes: a probe hashes a value where it lies in the column's buffer, with no copy. The values fill one segment (a
/// table and its buffer) after another, so a set may hold more bytes or values than one array can.
/// </summary>
internal sealed class BytesDeleteSet : EqualityDeleteSet
{
    /// <summary>The width of the values of a variable-width (string, binary) field.</summary>
    internal const int Variable = -1;

    /// <summary>
    /// The most bytes a segment's buffer holds (unless one value is larger): 1 GiB, under every runtime's limit on an
    /// array, .NET Framework's 2 GB object included.
    /// </summary>
    private const int SegmentBytes = 1 << 30;

    /// <summary>The most values a segment holds: its table of at most 2^28 slots is 1 GiB.</summary>
    private const int SegmentValues = 1 << 27;

    private readonly int _width;
    private readonly bool _collideAll;
    private readonly int _segmentBytes;
    private readonly int _segmentValues;
    private Segment[] _segments = [new Segment()]; // only the last one is added to
    private bool _containsNull;

    /// <summary>An empty set of values <paramref name="width"/> bytes wide, or of any width (<see cref="Variable"/>).</summary>
    public BytesDeleteSet(int width)
        : this(width, collideAll: false)
    {
    }

    /// <summary>For tests: a set that hashes every value alike, so that every probe compares bytes.</summary>
    internal BytesDeleteSet(int width, bool collideAll)
        : this(width, collideAll, SegmentBytes, SegmentValues)
    {
    }

    /// <summary>For tests: a set whose segments hold at most <paramref name="segmentBytes"/> bytes (unless one value is larger) and <paramref name="segmentValues"/> values.</summary>
    internal BytesDeleteSet(int width, bool collideAll, int segmentBytes, int segmentValues)
    {
        _width = width;
        _collideAll = collideAll;
        _segmentBytes = segmentBytes;
        _segmentValues = segmentValues;
    }

    /// <summary>The width of <paramref name="type"/>'s values as read (decimal as Arrow's decimal128), <see cref="Variable"/>, or null when they are not bytes.</summary>
    public static int? WidthOf(IcebergType type) => type switch
    {
        StringType or BinaryType => Variable,
        FixedType f => f.Length,
        UuidType => 16,
        DecimalType => 16,
        _ => null,
    };

    /// <summary>For tests: how many segments the values fill.</summary>
    internal int SegmentCount => _segments.Length;

    public override int Count
    {
        get
        {
            int count = _containsNull ? 1 : 0;
            foreach (var segment in _segments)
                count += segment.Count;
            return count;
        }
    }

    public override long EstimatedBytes
    {
        get
        {
            long bytes = 64 + 8L * _segments.Length;
            foreach (var segment in _segments)
                bytes += segment.EstimatedBytes;
            return bytes;
        }
    }

    /// <summary>For tests: whether the set holds <paramref name="value"/>.</summary>
    internal bool Contains(ReadOnlySpan<byte> value) => Contains(value, Hash(value));

    protected override void AddRows(IReadOnlyList<IArrowArray> columns, int length)
    {
        var array = columns[0];
        bool hasNulls = array.NullCount > 0;
        var validity = hasNulls ? array.Data.Buffers[0].Span : default;
        int offset = array.Data.Offset;
        for (int i = 0; i < length; i++)
        {
            if (hasNulls && !IsValid(validity, offset, i))
                _containsNull = true;
            else
                Add(Value(array, i));
        }
    }

    public override void UnionWith(EqualityDeleteSet other)
    {
        var set = (BytesDeleteSet)other;
        if (set._width != _width)
            throw new InvalidOperationException($"Cannot add a set of {set._width}-byte values to one of {_width}-byte values.");
        foreach (var segment in set._segments)
        {
            for (int i = 0; i < segment.Count; i++)
                Add(segment.Value(i));
        }
        _containsNull |= set._containsNull;
    }

    public override void Seal()
    {
        foreach (var segment in _segments)
            segment.Seal();
    }

    protected override void ClearDeletedRows(IReadOnlyList<IArrowArray> columns, int length, Span<byte> keep)
    {
        var array = columns[0];
        bool hasNulls = array.NullCount > 0;
        var validity = hasNulls ? array.Data.Buffers[0].Span : default;
        int offset = array.Data.Offset;
        var only = _segments.Length == 1 ? _segments[0] : null; // as nearly every set: its table, probed directly
        if (array is BinaryArray binary) // string too
        {
            if (_width != Variable)
                throw Mismatch($"{_width}-byte", array);
            var bytes = binary.ValueBuffer.Span;
            var starts = binary.ValueOffsets; // from the array's offset on
            for (int i = 0; i < length; i++)
            {
                if (hasNulls && !IsValid(validity, offset, i))
                {
                    if (_containsNull)
                        Clear(keep, i);
                    continue;
                }
                var value = bytes.Slice(starts[i], starts[i + 1] - starts[i]);
                if (only is not null ? only.Find(value, Hash(value)) >= 0 : Contains(value, Hash(value)))
                    Clear(keep, i);
            }
            return;
        }

        if (array is not Apache.Arrow.Arrays.FixedSizeBinaryArray || _width == Variable
            || ((A.FixedSizeBinaryType)array.Data.DataType).ByteWidth != _width)
        {
            throw Mismatch(_width == Variable ? "variable-width" : $"{_width}-byte", array);
        }
        var data = array.Data.Buffers[1].Span.Slice(offset * _width);
        for (int i = 0; i < length; i++)
        {
            if (hasNulls && !IsValid(validity, offset, i))
            {
                if (_containsNull)
                    Clear(keep, i);
                continue;
            }
            var value = data.Slice(i * _width, _width);
            if (only is not null ? only.Find(value, Hash(value)) >= 0 : Contains(value, Hash(value)))
                Clear(keep, i);
        }
    }

    // Row i's bytes, checking the column is of this set's width.
    private ReadOnlySpan<byte> Value(IArrowArray array, int i)
    {
        if (array is BinaryArray binary)
        {
            return _width == Variable ? binary.GetBytes(i) : throw Mismatch($"{_width}-byte", array);
        }
        if (array is Apache.Arrow.Arrays.FixedSizeBinaryArray fixedBytes && _width != Variable
            && ((A.FixedSizeBinaryType)array.Data.DataType).ByteWidth == _width)
        {
            return fixedBytes.GetBytes(i);
        }
        throw Mismatch(_width == Variable ? "variable-width" : $"{_width}-byte", array);
    }

    private int Hash(ReadOnlySpan<byte> value) => _collideAll ? 0 : unchecked((int)XxHash3.HashToUInt64(value));

    private bool Contains(ReadOnlySpan<byte> value, int hash)
    {
        foreach (var segment in _segments)
        {
            if (segment.Find(value, hash) >= 0)
                return true;
        }
        return false;
    }

    private void Add(ReadOnlySpan<byte> value)
    {
        int hash = Hash(value);
        if (Contains(value, hash))
            return;
        var last = _segments[_segments.Length - 1];
        if (last.Count > 0 && (last.Count >= _segmentValues || (long)last.ByteCount + value.Length > _segmentBytes))
        {
            last.Seal();
            last = new Segment();
            System.Array.Resize(ref _segments, _segments.Length + 1);
            _segments[_segments.Length - 1] = last;
        }
        last.Add(value, hash, _segmentBytes);
    }

    /// <summary>An open-addressing table of values over one buffer of all their bytes.</summary>
    private sealed class Segment
    {
        private byte[] _bytes = new byte[256];
        private int _byteCount;
        private int[] _starts = new int[17]; // entry i's bytes are [_starts[i], _starts[i + 1])
        private int[] _hashes = new int[16];
        private int[] _slots = new int[32]; // entry + 1, or 0 for an empty slot; at most half full
        private int _count;

        public int Count => _count;

        public int ByteCount => _byteCount;

        public long EstimatedBytes =>
            _bytes.LongLength + 4L * (_starts.Length + _hashes.Length + _slots.Length) + 4 * 24 + 32;

        public ReadOnlySpan<byte> Value(int entry) => _bytes.AsSpan(_starts[entry], _starts[entry + 1] - _starts[entry]);

        // The entry holding value, or -1.
        public int Find(ReadOnlySpan<byte> value, int hash)
        {
            var slots = _slots;
            int mask = slots.Length - 1;
            for (int slot = hash & mask; ; slot = (slot + 1) & mask)
            {
                int entry = slots[slot] - 1;
                if (entry < 0)
                    return -1;
                if (_hashes[entry] == hash
                    && value.SequenceEqual(_bytes.AsSpan(_starts[entry], _starts[entry + 1] - _starts[entry])))
                {
                    return entry;
                }
            }
        }

        // Adds a value not in the segment; its buffer grows to at most limit bytes, or to the one value's bytes.
        public void Add(ReadOnlySpan<byte> value, int hash, int limit)
        {
            if (2 * (_count + 1) > _slots.Length)
                Grow();

            int end = checked(_byteCount + value.Length);
            if (end > _bytes.Length)
                System.Array.Resize(ref _bytes, (int)Math.Max(Math.Min(2L * _bytes.Length, limit), end));
            value.CopyTo(_bytes.AsSpan(_byteCount));
            _byteCount = end;
            if (_count + 2 > _starts.Length)
                System.Array.Resize(ref _starts, Math.Max(16, 2 * _starts.Length));
            if (_count + 1 > _hashes.Length)
                System.Array.Resize(ref _hashes, Math.Max(16, 2 * _hashes.Length));
            _starts[_count + 1] = end;
            _hashes[_count] = hash;
            Place(_slots, _count, hash);
            _count++;
        }

        public void Seal()
        {
            System.Array.Resize(ref _bytes, _byteCount);
            System.Array.Resize(ref _starts, _count + 1);
            System.Array.Resize(ref _hashes, _count);
        }

        private void Grow()
        {
            var slots = new int[checked(_slots.Length * 2)];
            for (int entry = 0; entry < _count; entry++)
                Place(slots, entry, _hashes[entry]);
            _slots = slots;
        }

        private static void Place(int[] slots, int entry, int hash)
        {
            int mask = slots.Length - 1;
            int slot = hash & mask;
            while (slots[slot] != 0)
                slot = (slot + 1) & mask;
            slots[slot] = entry + 1;
        }
    }
}

/// <summary>
/// The rows of a group of any fields, each encoded as one byte key so that equal rows (as Java compares them) are equal
/// bytes: a group of several fields, or the tests' oracle for the typed sets.
/// </summary>
internal sealed class KeyDeleteSet : EqualityDeleteSet
{
    /// <summary>
    /// The estimated bytes a set holds per row besides its key's bytes: an entry (hash, next, key: 24 bytes) and a
    /// bucket (4), over the three-quarters a grown table is full on average.
    /// </summary>
    private const int BytesPerRow = 28 * 4 / 3;

    private readonly HashSet<Key> _rows = new();
    private long _keyBytes;

    public override int Count => _rows.Count;

    /// <remarks>A union shares its keys with the sets it was made from, but is charged for them too: it keeps them alive
    /// once those sets are dropped.</remarks>
    public override long EstimatedBytes => (long)_rows.Count * BytesPerRow + _keyBytes;

    /// <summary>The estimated bytes of a key's own array: an array's 24-byte header and its bytes, rounded up to 8.</summary>
    private static long KeyBytes(int length) => 24 + ((length + 7) & ~7);

    protected override void AddRows(IReadOnlyList<IArrowArray> columns, int length)
    {
        var writer = new KeyWriter();
        for (int row = 0; row < length; row++)
        {
            writer.Reset();
            for (int i = 0; i < columns.Count; i++)
                writer.Append(columns[i], row);
            var key = writer.ToKey();
            if (_rows.Add(key))
                _keyBytes += KeyBytes(key.Length);
        }
    }

    public override void UnionWith(EqualityDeleteSet other)
    {
        foreach (var key in ((KeyDeleteSet)other)._rows)
        {
            if (_rows.Add(key))
                _keyBytes += KeyBytes(key.Length);
        }
    }

    public override void Seal()
    {
    }

    protected override void ClearDeletedRows(IReadOnlyList<IArrowArray> columns, int length, Span<byte> keep)
    {
        var probe = new KeyWriter();
        for (int row = 0; row < length; row++)
        {
            probe.Reset();
            // By index: a foreach over the list would allocate an enumerator for every row.
            for (int i = 0; i < columns.Count; i++)
                probe.Append(columns[i], row);
            if (_rows.Contains(probe.View))
                Clear(keep, row);
        }
    }

    /// <summary>A row's values of a group's fields, encoded so that equal values (as Java compares them) are equal bytes.</summary>
    private readonly struct Key : IEquatable<Key>
    {
        private readonly byte[] _bytes;
        private readonly int _length;
        private readonly int _hash;

        public Key(byte[] bytes, int length)
        {
            _bytes = bytes;
            _length = length;
            unchecked
            {
                int hash = (int)2166136261;
                for (int i = 0; i < length; i++)
                    hash = (hash ^ bytes[i]) * 16777619;
                _hash = hash;
            }
        }

        public int Length => _length;

        public bool Equals(Key other) =>
            _hash == other._hash && _bytes.AsSpan(0, _length).SequenceEqual(other._bytes.AsSpan(0, other._length));

        public override bool Equals(object? obj) => obj is Key other && Equals(other);

        public override int GetHashCode() => _hash;
    }

    private sealed class KeyWriter
    {
        private byte[] _buffer = new byte[64];
        private int _length;

        /// <summary>The key written so far, over the writer's buffer: valid until the next write.</summary>
        public Key View => new(_buffer, _length);

        public Key ToKey() => new(_buffer.AsSpan(0, _length).ToArray(), _length);

        public void Reset() => _length = 0;

        public void Append(IArrowArray array, int row)
        {
            if (array.IsNull(row))
            {
                Write(0);
                return;
            }
            Write(1);
            switch (array)
            {
                case BooleanArray booleans:
                    Write(booleans.GetValue(row) == true ? (byte)1 : (byte)0);
                    break;
                case FloatArray floats:
                    // Widening to double is exact, so a float's key is its double's.
                    WriteDouble(floats.GetValue(row)!.Value);
                    break;
                case DoubleArray doubles:
                    WriteDouble(doubles.GetValue(row)!.Value);
                    break;
                case BinaryArray binary: // string too
                {
                    var bytes = binary.GetBytes(row);
                    BinaryPrimitives.WriteInt32LittleEndian(Reserve(4), bytes.Length);
                    bytes.CopyTo(Reserve(bytes.Length));
                    break;
                }
                case Apache.Arrow.Arrays.FixedSizeBinaryArray fixedBytes: // decimal, uuid, fixed
                {
                    var bytes = fixedBytes.GetBytes(row);
                    bytes.CopyTo(Reserve(bytes.Length));
                    break;
                }
                case { Data.DataType: A.FixedWidthType { BitWidth: var bits } } when bits % 8 == 0:
                {
                    // int, long, date, time, timestamp: the value's bytes.
                    int width = bits / 8;
                    var data = array.Data;
                    data.Buffers[1].Span.Slice((data.Offset + row) * width, width).CopyTo(Reserve(width));
                    break;
                }
                default:
                    throw new NotSupportedException(
                        $"Equality deletes cannot compare values of Arrow type {array.Data.DataType.Name}.");
            }
        }

        private void Write(byte value) => Reserve(1)[0] = value;

        // Java's Double.compareTo: every NaN equals every NaN, and -0.0 is not 0.0, as their bits differ.
        private void WriteDouble(double value) =>
            BinaryPrimitives.WriteInt64LittleEndian(
                Reserve(8), BitConverter.DoubleToInt64Bits(double.IsNaN(value) ? double.NaN : value));

        private Span<byte> Reserve(int count)
        {
            if (_length + count > _buffer.Length)
                System.Array.Resize(ref _buffer, Math.Max(_buffer.Length * 2, _length + count));
            var span = _buffer.AsSpan(_length, count);
            _length += count;
            return span;
        }
    }
}
