// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.InteropServices;
using EngineeredWood.Expressions;
using EngineeredWood.Parquet.Data;
using EngineeredWood.Parquet.Metadata;
using EngineeredWood.Parquet.Schema;

namespace EngineeredWood.Parquet;

/// <summary>
/// Adapts Parquet <see cref="RowGroup"/> metadata for the shared
/// <see cref="StatisticsEvaluator"/>. Decodes raw min/max bytes from
/// <see cref="Statistics"/> into typed <see cref="LiteralValue"/>s based on
/// each column's physical and logical type (or the logical type its legacy
/// <c>converted_type</c> stands for: <see cref="Schema.SchemaAnnotations.EffectiveLogicalType"/>).
/// </summary>
/// <remarks>
/// Returns <c>null</c> for unknown columns, missing stats, a column whose
/// <see cref="ColumnDescriptor.ColumnOrder"/> is undefined, INT96 other than
/// under <see cref="ColumnOrder.Int96TimestampOrder"/>, or types this accessor
/// doesn't yet decode. The
/// evaluator treats null as "Unknown" and conservatively keeps the row group.
///
/// Prefers the typed <c>min_value</c>/<c>max_value</c> fields (correct logical
/// sort order) when present, falling back to the legacy <c>min</c>/<c>max</c>
/// fields for backwards compatibility on signed numeric types only.
/// </remarks>
public sealed class ParquetStatisticsAccessor
    : IStatisticsAccessor<RowGroup>, INanCountAccessor<RowGroup>, IVariantStatisticsAccessor<RowGroup>
{
    private readonly SchemaDescriptor _schema;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<IReadOnlyList<string>, int> _leafIndex =
        new(ColumnPathComparer.Ordinal);
    private readonly System.Collections.Concurrent.ConcurrentDictionary<VariantGetCall, IStatisticsAccessor<RowGroup>?>
        _variantPaths = new();

    public ParquetStatisticsAccessor(SchemaDescriptor schema)
    {
        _schema = schema ?? throw new ArgumentNullException(nameof(schema));
    }

    public LiteralValue? GetMinValue(RowGroup rg, IReadOnlyList<string> column)
    {
        if (!TryGetColumn(rg, column, out var desc, out var stats))
            return null;
        return DecodeMin(desc!, stats!);
    }

    public LiteralValue? GetMaxValue(RowGroup rg, IReadOnlyList<string> column)
    {
        if (!TryGetColumn(rg, column, out var desc, out var stats))
            return null;
        return DecodeMax(desc!, stats!);
    }

    public long? GetNullCount(RowGroup rg, IReadOnlyList<string> column) =>
        TryGetColumn(rg, column, out _, out var stats) ? stats!.NullCount : null;

    public long? GetNanCount(RowGroup rg, IReadOnlyList<string> column) =>
        TryGetColumn(rg, column, out _, out var stats) ? stats!.NanCount : null;

    public long? GetValueCount(RowGroup rg, IReadOnlyList<string> column) => rg.NumRows;

    public bool IsMinExact(RowGroup rg, IReadOnlyList<string> column) =>
        !TryGetColumn(rg, column, out _, out var stats) || stats!.IsMinValueExact != false;

    public bool IsMaxExact(RowGroup rg, IReadOnlyList<string> column) =>
        !TryGetColumn(rg, column, out _, out var stats) || stats!.IsMaxValueExact != false;

    /// <summary>
    /// Statistics for <c>variant_get(v, path, type)</c> in a row group, from the shredded <c>typed_value</c> column
    /// that holds the path (see <see cref="ShreddedVariantPath"/>), or null when the file shreds no such path.
    /// </summary>
    public IStatisticsAccessor<RowGroup>? ForVariantGet(VariantGetCall call) =>
        _variantPaths.TryGetValue(call, out var cached)
            ? cached
            : _variantPaths.GetOrAdd(call, ShreddedVariantPath.Resolve(_schema, call) is { } path
                ? new VariantPathAccessor(path)
                : null);

    /// <summary>
    /// A variant path's statistics in a row group: the leaf's, in a row group where its residual is null in every
    /// row, and none in any other.
    /// </summary>
    /// <remarks>
    /// The result's null count is the leaf's: a row whose leaf is null has nothing at the path (the residual is
    /// null too), and one whose leaf holds a value has a result, provided both bounds convert and are not inverted,
    /// which means every value lies between them and converts (<see cref="ShreddedVariantPath.ConvertedRange"/>). Otherwise only a leaf null in every row says something: the result is NULL there.
    /// Its NaN count is the leaf's when the conversion keeps a NaN a NaN, so a float path prunes both ways when the
    /// footer records one.
    /// </remarks>
    private sealed class VariantPathAccessor(ShreddedVariantPath path)
        : IStatisticsAccessor<RowGroup>, INanCountAccessor<RowGroup>
    {
        private Statistics? Stats(RowGroup rg)
        {
            if (path.Leaf >= rg.Columns.Count || !path.ResidualNullThroughout(rg))
                return null;
            return rg.Columns[path.Leaf].MetaData?.Statistics;
        }

        public LiteralValue? GetMinValue(RowGroup rg, IReadOnlyList<string> column) =>
            Stats(rg) is { } stats
                ? path.LowerBound(stats.MinValue ?? FallbackBytes(path.Column, stats.Min),
                    stats.MaxValue ?? FallbackBytes(path.Column, stats.Max))
                : null;

        public LiteralValue? GetMaxValue(RowGroup rg, IReadOnlyList<string> column) =>
            Stats(rg) is { } stats ? path.UpperBound(stats.MaxValue ?? FallbackBytes(path.Column, stats.Max)) : null;

        public long? GetNullCount(RowGroup rg, IReadOnlyList<string> column)
        {
            if (Stats(rg) is not { NullCount: long nulls } stats)
                return null;
            if (nulls == rg.NumRows)
                return nulls;
            return path.BoundsConvert(stats) ? nulls : null;
        }

        // The leaf's count only for a NaN-preserving conversion (ShreddedVariantPath.PreservesNaN); otherwise only
        // a result NULL in every row is known to hold no NaN.
        public long? GetNanCount(RowGroup rg, IReadOnlyList<string> column) =>
            Stats(rg) is not { } stats ? null
            : path.PreservesNaN ? stats.NanCount
            : stats.NullCount == rg.NumRows ? 0 : null;

        public long? GetValueCount(RowGroup rg, IReadOnlyList<string> column) => rg.NumRows;

        public bool IsMinExact(RowGroup rg, IReadOnlyList<string> column) => Stats(rg)?.IsMinValueExact != false;

        public bool IsMaxExact(RowGroup rg, IReadOnlyList<string> column) => Stats(rg)?.IsMaxValueExact != false;
    }

    // ── Lookup ──

    private bool TryGetColumn(
        RowGroup rg, IReadOnlyList<string> column,
        out ColumnDescriptor? descriptor, out Statistics? stats)
    {
        descriptor = null;
        stats = null;
        // The lookup is per row group and statistic, so a hit must not build the factory delegate.
        if (!_leafIndex.TryGetValue(column, out int idx))
            idx = _leafIndex.GetOrAdd(column, _schema.FindLeaf(column));
        if (idx < 0)
            return false;
        if (idx >= rg.Columns.Count)
            return false;

        var meta = rg.Columns[idx].MetaData;
        if (meta?.Statistics is null)
            return false;

        descriptor = _schema.Columns[idx];
        stats = meta.Statistics;
        return true;
    }

    // ── Decoding ──

    private static LiteralValue? DecodeMin(ColumnDescriptor desc, Statistics stats) =>
        DecodeLowerBound(desc, stats.MinValue ?? FallbackBytes(desc, stats.Min), stats.MaxValue ?? FallbackBytes(desc, stats.Max));

    /// <summary>
    /// Decodes a minimum, given the maximum beside it. Chunk statistics and page-index bounds share it.
    /// </summary>
    internal static LiteralValue? DecodeLowerBound(ColumnDescriptor desc, byte[]? bytes, byte[]? maxBytes)
    {
        if (bytes is null)
            return null;

        if (desc.PhysicalType == PhysicalType.Int96)
            return Int96Bound(desc, bytes, maxBytes, isMax: false);

        // A NaN MINIMUM is trustworthy only when the maximum is NaN too. Under SQL's order (#204)
        // that pair means every value is NaN, and so it does under .NET's opposite order -- the two
        // agree on exactly this shape. A NaN min beside a FINITE max is the signature of a writer
        // using .NET's order, where the pair reads min > max; treating it as a real lower bound
        // would prune `col < 5.0` away from a file whose values genuinely are below 5.0.
        if (IsNaNBound(desc, bytes) && !IsNaNBound(desc, maxBytes))
            return null;

        return Decode(desc, bytes, isMax: false);
    }

    /// <summary>
    /// Decodes a maximum, given the minimum beside it. Chunk statistics and page-index bounds share it.
    /// </summary>
    internal static LiteralValue? DecodeUpperBound(ColumnDescriptor desc, byte[]? bytes, byte[]? minBytes)
    {
        if (bytes is null)
            return null;

        if (desc.PhysicalType == PhysicalType.Int96)
            return Int96Bound(desc, bytes, minBytes, isMax: true);

        return Decode(desc, bytes, isMax: true);
    }

    private static LiteralValue? DecodeMax(ColumnDescriptor desc, Statistics stats) =>
        DecodeUpperBound(desc, stats.MaxValue ?? FallbackBytes(desc, stats.Max), stats.MinValue ?? FallbackBytes(desc, stats.Min));

    private const long JulianDayOfUnixEpoch = 2_440_588;
    private const long NanosPerDay = 86_400_000_000_000;

    /// <summary>
    /// An INT96 bound, as a timestamp. Only under <see cref="ColumnOrder.Int96TimestampOrder"/>: under
    /// TYPE_ORDER an INT96 column's statistics have no defined order (parquet-format 2.14).
    /// </summary>
    /// <remarks>
    /// <para>The bound must hold for the values as the reader returns them, not only for the exact
    /// nanoseconds: by default INT96 reads as microseconds, floored. So a minimum is floored to the
    /// microsecond, which is at or below the value in either unit, and a maximum is the exact value
    /// rounded up to the 100 ns a <see cref="DateTimeOffset"/> holds.</para>
    ///
    /// <para>Both ends must be within <see cref="DateTimeOffset"/>'s range, or neither is used. The
    /// order compares the stored day as a signed int32, but the reader lets day arithmetic wrap so that
    /// Spark's overflowed far-future values (a negative stored day) read back as the year-290000 dates
    /// they are. Such a value is the chunk's minimum in stored order and its maximum in time, so a
    /// maximum alone would exclude it. With both ends in range, every value between them in stored
    /// order is too, and reads back in that same order. A nanosecond-of-day outside one day is
    /// malformed and gives no bound.</para>
    /// </remarks>
    private static LiteralValue? Int96Bound(ColumnDescriptor desc, byte[] bytes, byte[]? other, bool isMax)
    {
        if (desc.ColumnOrder != ColumnOrder.Int96TimestampOrder)
            return null;
        if (other is null || Int96Ticks(other, !isMax) is null)
            return null;

        return Int96Ticks(bytes, isMax) is { } ticks
            ? (LiteralValue?)LiteralValue.Of(new DateTimeOffset(ticks, TimeSpan.Zero))
            : null;
    }

    /// <summary>The bound's .NET ticks, rounded outward per <see cref="Int96Bound"/>; null outside range.</summary>
    private static long? Int96Ticks(byte[] bytes, bool isMax)
    {
        if (bytes.Length != 12)
            return null;

        long nanosOfDay = BinaryPrimitives.ReadInt64LittleEndian(bytes);
        long julianDay = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(8));
        if (nanosOfDay < 0 || nanosOfDay >= NanosPerDay)
            return null;

        BigInteger nanos = (julianDay - JulianDayOfUnixEpoch) * new BigInteger(NanosPerDay) + nanosOfDay;
        BigInteger unixTicks = isMax
            ? DivideOutward(nanos, 100, isMax: true)
            : DivideOutward(nanos, 1000, isMax: false) * 10;

        BigInteger ticks = unixTicks + UnixEpochTicks;
        if (ticks < BigInteger.Zero || ticks > DateTime.MaxValue.Ticks)
            return null;
        return (long)ticks;
    }

    /// <summary>Whether a raw FLOAT/DOUBLE bound holds a NaN.</summary>
    private static bool IsNaNBound(ColumnDescriptor desc, byte[]? bytes) =>
        bytes is not null && desc.PhysicalType switch
        {
            PhysicalType.Float => bytes.Length >= 4 && float.IsNaN(MemoryMarshal.Read<float>(bytes)),
            PhysicalType.Double => bytes.Length >= 8 && double.IsNaN(MemoryMarshal.Read<double>(bytes)),
            _ => false,
        };

    /// <summary>
    /// The deprecated <c>min</c>/<c>max</c> fields, where their order is the column's own: INT32, INT64, FLOAT and
    /// DOUBLE under any annotation but an unsigned integer.
    /// </summary>
    /// <remarks>
    /// parquet-mr wrote them by comparing values as Java does: signed integers, and BYTE_ARRAY /
    /// FIXED_LEN_BYTE_ARRAY as signed bytes, which matches no logical type's order. It did the same for a UINT_8
    /// to UINT_64 column (PARQUET-686), whose type-defined order is unsigned, so there a pair can be a signed
    /// maximum below 2^31 beside a signed minimum at or above it, and decoding them unsigned would prune the
    /// values in between. Every other annotation on INT32/INT64 (DATE, TIME, TIMESTAMP, DECIMAL, signed INT) is
    /// ordered as the signed number it stores.
    /// </remarks>
    internal static byte[]? FallbackBytes(ColumnDescriptor desc, byte[]? legacy)
    {
        if (legacy is null) return null;
        return desc.PhysicalType switch
        {
            PhysicalType.Int32 or PhysicalType.Int64
                when desc.EffectiveLogicalType is LogicalType.IntType { IsSigned: false } => null,
            PhysicalType.Int32 or PhysicalType.Int64
                or PhysicalType.Float or PhysicalType.Double => legacy,
            // BYTE_ARRAY / FIXED_LEN_BYTE_ARRAY / BOOLEAN / INT96: legacy
            // ordering doesn't match logical type, so don't use it.
            _ => null,
        };
    }

    /// <param name="isMax">
    /// Which end of the range this bound is. It matters wherever the decode cannot be exact: a bound
    /// must only ever move OUTWARD. Rounding a max down, or a min up, narrows the range the file claims
    /// and lets a row group be pruned that genuinely contains matching rows.
    /// </param>
    private static LiteralValue? Decode(ColumnDescriptor desc, byte[] bytes, bool isMax)
    {
        // An order this reader does not recognize — or none it can use: an annotation it ignored, a
        // malformed column_orders list — says nothing it can compare a literal against.
        if (desc.ColumnOrder == ColumnOrder.Undefined)
            return null;

        // The logical type, or the one a legacy converted_type stands for: the bounds of a converted-only DECIMAL
        // or UINT_32 are the decimal's and the unsigned number's, as its values are (ArrowSchemaConverter).
        var logical = desc.EffectiveLogicalType;

        return desc.PhysicalType switch
        {
            PhysicalType.Boolean => bytes.Length >= 1
                ? (LiteralValue?)LiteralValue.Of(bytes[0] != 0) : null,
            PhysicalType.Int32 => DecodeInt32(bytes, logical),
            PhysicalType.Int64 => DecodeInt64(bytes, logical, isMax),
            PhysicalType.Float => DecodeFloat(bytes),
            PhysicalType.Double => DecodeDouble(bytes),
            PhysicalType.ByteArray => DecodeByteArray(bytes, logical, isMax),
            PhysicalType.FixedLenByteArray => DecodeFixedLenByteArray(desc, bytes, logical, isMax),
            // DecodeLowerBound and DecodeUpperBound route INT96 to Int96Bound, which needs both ends.
            PhysicalType.Int96 => null,
            _ => null,
        };
    }

    /// <summary>Decodes a FLOAT bound, NaN included.</summary>
    /// <remarks>
    /// A NaN bound used to be dropped, on the reading that it "is not a usable range endpoint".
    /// It is one: NaN sits at the TOP of SQL's order (#204), so a NaN MAXIMUM is simply the weakest
    /// upper bound there is -- it can never make a predicate prune, only stop it. Dropping it cost
    /// the OTHER bound too, since the evaluator gives up on a pair with a missing end, so a row
    /// group with a NaN in it lost all of its pruning including the `&lt;` and `=` cases the finite
    /// minimum fully supports.
    /// <para>
    /// This is not a hypothetical shape. Parquet's spec says NaN must not be written to min/max,
    /// but parquet-mr 1.15.2 -- Spark's writer -- does it anyway: measured, a DOUBLE column holding
    /// <c>[3.0, NaN]</c> comes out as <c>min_value = 3.0, max_value = NaN</c>, in Spark's own order,
    /// and it records no <c>nan_count</c> at all. The min side is guarded separately; see
    /// <see cref="DecodeMin"/>.
    /// </para>
    /// </remarks>
    private static LiteralValue? DecodeFloat(byte[] bytes) =>
        bytes.Length < 4 ? null : (LiteralValue?)LiteralValue.Of(MemoryMarshal.Read<float>(bytes));

    /// <summary>Decodes a DOUBLE bound, NaN included. See <see cref="DecodeFloat"/>.</summary>
    private static LiteralValue? DecodeDouble(byte[] bytes) =>
        bytes.Length < 8 ? null : (LiteralValue?)LiteralValue.Of(MemoryMarshal.Read<double>(bytes));

    private static LiteralValue? DecodeInt32(byte[] bytes, LogicalType? logical)
    {
        if (bytes.Length < 4) return null;
        int v = BinaryPrimitives.ReadInt32LittleEndian(bytes);

        switch (logical)
        {
            case LogicalType.DateType:
#if NET6_0_OR_GREATER
            {
                // DATE is any signed INT32 day count; DateOnly holds years 1 to 9999. A bound outside that is no
                // bound (as for TimestampLiteral): FromDayNumber would throw and fail the whole filtered read.
                // Widened first: EpochDays + int.MaxValue overflows an int.
                long dayNumber = (long)EpochDays + v;
                return dayNumber >= 0 && dayNumber <= DateOnly.MaxValue.DayNumber
                    ? (LiteralValue?)LiteralValue.Of(DateOnly.FromDayNumber((int)dayNumber))
                    : null;
            }
#else
                return LiteralValue.Of((long)v);
#endif
            case LogicalType.IntType { IsSigned: false, BitWidth: <= 32 }:
                return LiteralValue.Of((uint)v);
            case LogicalType.DecimalType d:
                return LiteralValue.HighPrecisionDecimalOf(new BigInteger(v), d.Scale);
#if NET6_0_OR_GREATER
            case LogicalType.TimeType t when t.Unit == TimeUnit.Millis:
                // A time of day outside [0, 24h) is malformed, and a bound holding one is no bound; TimeOnly
                // would throw on it.
                return v >= 0 && v < MillisPerDay
                    ? (LiteralValue?)LiteralValue.Of(new TimeOnly(v * TimeSpan.TicksPerMillisecond))
                    : null;
#endif
            default:
                return LiteralValue.Of(v);
        }
    }

    private static LiteralValue? DecodeInt64(byte[] bytes, LogicalType? logical, bool isMax)
    {
        if (bytes.Length < 8) return null;
        long v = BinaryPrimitives.ReadInt64LittleEndian(bytes);

        switch (logical)
        {
            case LogicalType.IntType { IsSigned: false, BitWidth: 64 }:
                return LiteralValue.Of((ulong)v);
            case LogicalType.DecimalType d:
                return LiteralValue.HighPrecisionDecimalOf(new BigInteger(v), d.Scale);
            case LogicalType.TimestampType ts:
                return TimestampLiteral(new BigInteger(v), ts, isMax);
#if NET6_0_OR_GREATER
            case LogicalType.TimeType t when t.Unit == TimeUnit.Micros:
                // Range-checked before scaling, as for TIME_MILLIS; checking v * 10 could overflow.
                return v >= 0 && v < MillisPerDay * 1000
                    ? (LiteralValue?)LiteralValue.Of(new TimeOnly(v * 10)) // micros → ticks (10 ticks per us), exact
                    : null;
            case LogicalType.TimeType t when t.Unit == TimeUnit.Nanos:
                // Outside one day it is malformed and no bound. Clamping it, as the in-day case below does,
                // would move a malformed maximum DOWN to the end of the day and prune the rows it stood for.
                if (v < 0 || v >= MillisPerDay * 1_000_000)
                    return null;
                // 100 ns per tick, so this is the one TIME unit that cannot be exact. Round outward, then
                // clamp: rounding the last nanoseconds of a day up would leave TimeOnly's range, and its
                // maximum is still a sound outward bound.
                long timeTicks = (long)DivideOutward(v, 100, isMax);
                if (timeTicks < 0 || timeTicks > TimeOnly.MaxValue.Ticks)
                    timeTicks = Math.Clamp(timeTicks, 0, TimeOnly.MaxValue.Ticks);
                return LiteralValue.Of(new TimeOnly(timeTicks));
#endif
            default:
                return LiteralValue.Of(v);
        }
    }

    private static LiteralValue? DecodeByteArray(byte[] bytes, LogicalType? logical, bool isMax)
    {
        return logical switch
        {
            LogicalType.StringType
                or LogicalType.JsonType
                or LogicalType.EnumType => DecodeUtf8Bound(bytes, isMax),
            LogicalType.DecimalType d =>
                LiteralValue.HighPrecisionDecimalOf(BigEndianToBigInteger(bytes), d.Scale),
            _ => LiteralValue.Of(bytes),
        };
    }

    /// <summary>
    /// Decodes a UTF-8 bound as text, when doing so keeps it a bound.
    /// </summary>
    /// <remarks>
    /// <para>A writer that truncates at a byte count rather than on code points (EngineeredWood's own chunk
    /// statistics until December 2026, and others) can leave a bound that is not valid UTF-8:
    /// a minimum cut inside a character, or a maximum whose incremented byte is a lead or continuation
    /// byte, followed by zero fill. Decoding such bytes leniently turns the bad sequence into U+FFFD, which
    /// sorts above most of what it replaced, so a minimum moves UP past the values it stood for and a
    /// matching row group is pruned.</para>
    ///
    /// <para>A minimum keeps its longest valid prefix: in byte order a prefix is no greater than the
    /// bytes it came from, so it is still a lower bound, only a looser one. A maximum has no such cheap
    /// rescue (dropping the bad bytes moves it down; rounding up depends on which byte was incremented),
    /// so an invalid one is no upper bound at all. Losing a bound only costs pruning; a wrong one costs
    /// rows.</para>
    /// </remarks>
    private static LiteralValue? DecodeUtf8Bound(byte[] bytes, bool isMax)
    {
        int valid = Data.PageIndexTruncation.ValidUtf8PrefixLength(bytes);
        if (valid == bytes.Length)
            return LiteralValue.Of(System.Text.Encoding.UTF8.GetString(bytes));
        return isMax ? null : (LiteralValue?)LiteralValue.Of(System.Text.Encoding.UTF8.GetString(bytes, 0, valid));
    }

    private static LiteralValue? DecodeFixedLenByteArray(
        ColumnDescriptor desc, byte[] bytes, LogicalType? logical, bool isMax)
    {
        switch (logical)
        {
            case LogicalType.UuidType when bytes.Length == 16:
                return LiteralValue.Of(GuidFromBigEndian(bytes));

            case LogicalType.DecimalType d:
                return LiteralValue.HighPrecisionDecimalOf(BigEndianToBigInteger(bytes), d.Scale);

            // The extended-precision carrier (apache/parquet-format#600). BigInteger's byte[] constructor
            // reads little-endian two's complement and takes the sign from the top bit of the last byte,
            // which is exactly this layout -- unlike DECIMAL above, which is big-endian and needs
            // reversing first.
            case LogicalType.TimestampType ts
                when desc.TypeLength == ExtendedTimestamp.ByteWidth
                    && bytes.Length == ExtendedTimestamp.ByteWidth:
                return TimestampLiteral(new BigInteger(bytes), ts, isMax);

#if NET6_0_OR_GREATER
            case LogicalType.Float16Type when bytes.Length == 2:
                ushort raw = BinaryPrimitives.ReadUInt16LittleEndian(bytes);
                return LiteralValue.Of(BitConverter.UInt16BitsToHalf(raw));
#endif
            default:
                return LiteralValue.Of(bytes);
        }
    }

    /// <summary>Ticks (100 ns) from .NET's epoch (0001-01-01) to the Unix epoch.</summary>
    private const long UnixEpochTicks = 621_355_968_000_000_000L;

    /// <summary>
    /// Builds a timestamp bound from a count of <paramref name="ts"/>'s unit since the Unix epoch.
    /// </summary>
    /// <remarks>
    /// <para>Goes through TICKS rather than milliseconds. A <see cref="DateTimeOffset"/> holds 100 ns,
    /// so MILLIS and MICROS convert exactly and only NANOS has to round -- where the previous
    /// millisecond conversion threw away everything below a millisecond for all three. That was not
    /// merely imprecise: it truncated toward zero, so a max bound of 1500 us came back as 0 ms, and a
    /// row group whose rows genuinely matched `t > 0.5ms` could be pruned on the strength of it.</para>
    ///
    /// <para>Returns <see langword="null"/> outside <see cref="DateTimeOffset"/>'s range. A bound that
    /// cannot be represented is not a bound; clamping one would be indistinguishable from a real
    /// endpoint and would prune on a value the file never contained.</para>
    /// </remarks>
    private static LiteralValue? TimestampLiteral(BigInteger value, LogicalType.TimestampType ts, bool isMax)
    {
        BigInteger unixTicks = ts.Unit switch
        {
            TimeUnit.Millis => value * 10_000,
            TimeUnit.Micros => value * 10,
            TimeUnit.Nanos => DivideOutward(value, 100, isMax),
            _ => value * 10,
        };

        BigInteger ticks = unixTicks + UnixEpochTicks;
        if (ticks < BigInteger.Zero || ticks > DateTime.MaxValue.Ticks)
            return null;

        return LiteralValue.Of(new DateTimeOffset((long)ticks, TimeSpan.Zero));
    }

    /// <summary>
    /// Divides so the result moves AWAY from zero-error: a max bound rounds up, a min bound rounds down.
    /// Both widen the range the bound describes, which is the only safe direction for pruning.
    /// </summary>
    private static BigInteger DivideOutward(BigInteger value, int divisor, bool isMax)
    {
        // DivRem truncates toward zero, so which adjustment is needed depends on the sign: for a
        // positive value the quotient is already the floor, for a negative one it is already the ceiling.
        BigInteger quotient = BigInteger.DivRem(value, divisor, out BigInteger remainder);
        if (remainder.IsZero)
            return quotient;

        if (isMax)
            return value.Sign > 0 ? quotient + BigInteger.One : quotient;

        return value.Sign < 0 ? quotient - BigInteger.One : quotient;
    }

    /// <summary>Days from .NET epoch (0001-01-01) to Unix epoch (1970-01-01).</summary>
    private const int EpochDays = 719_162;

    private const long MillisPerDay = 86_400_000;

    private static BigInteger BigEndianToBigInteger(byte[] bytes)
    {
        if (bytes.Length == 0) return BigInteger.Zero;

        // Parquet decimals are big-endian two's complement; BigInteger constructor
        // expects little-endian, so reverse.
        var reversed = new byte[bytes.Length];
        for (int i = 0; i < bytes.Length; i++)
            reversed[i] = bytes[bytes.Length - 1 - i];

        return new BigInteger(reversed);
    }

    private static Guid GuidFromBigEndian(byte[] bytes)
    {
        // RFC 4122: UUID is big-endian. .NET Guid's first three components are
        // little-endian on most platforms. Read as big-endian fields and rebuild.
        var span = (ReadOnlySpan<byte>)bytes;
        uint a = BinaryPrimitives.ReadUInt32BigEndian(span);
        ushort b = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(4));
        ushort c = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(6));
        return new Guid((int)a, (short)b, (short)c,
            bytes[8], bytes[9], bytes[10], bytes[11],
            bytes[12], bytes[13], bytes[14], bytes[15]);
    }
}
