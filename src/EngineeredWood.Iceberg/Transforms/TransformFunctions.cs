// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Numerics;
using EngineeredWood.Expressions;
using EngineeredWood.Hashing;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Transforms;

/// <summary>
/// The partition transforms, evaluated as Iceberg Java does (checked against <c>TestData/transforms</c>, which
/// Java generated): which source types each accepts, its result type, and its value.
/// </summary>
internal static class TransformFunctions
{
    private const long MicrosPerHour = 3_600_000_000L;
    private const long NanosPerHour = 3_600_000_000_000L;

    public static bool CanTransform(Transform transform, IcebergType source) => transform switch
    {
        // Geo and variant values have no equality a partition could use; only void takes them.
        IdentityTransform => source is PrimitiveType and not (VariantType or GeometryType or GeographyType),
        VoidTransform => true,
        // The records' constructors (and `with`) skip the factories' checks, so a width of 0 can reach here.
        BucketTransform { NumBuckets: > 0 } => source is IntegerType or LongType or DecimalType or DateType or TimeType
            or StringType or UuidType or FixedType or BinaryType || IsTimestamp(source),
        TruncateTransform { Width: > 0 } => source is IntegerType or LongType or DecimalType or StringType or BinaryType,
        YearTransform or MonthTransform or DayTransform => source is DateType || IsTimestamp(source),
        HourTransform => IsTimestamp(source),
        _ => false,
    };

    public static IcebergType ResultType(Transform transform, IcebergType source)
    {
        ThrowIfCannotTransform(transform, source);
        return transform switch
        {
            BucketTransform or YearTransform or MonthTransform or HourTransform => IcebergType.Int,
            DayTransform => IcebergType.Date,
            _ => source, // identity, truncate, void
        };
    }

    public static LiteralValue Apply(Transform transform, IcebergType source, LiteralValue value)
    {
        ThrowIfCannotTransform(transform, source);
        if (value.IsNull || transform is VoidTransform)
            return LiteralValue.Null;

        value = IcebergLiterals.Coerce(source, value);
        return transform switch
        {
            IdentityTransform => value,
            BucketTransform b => LiteralValue.Of((Hash(source, value) & int.MaxValue) % b.NumBuckets),
            TruncateTransform t => Truncate(source, value, t.Width),
            YearTransform => LiteralValue.Of(checked((int)(CivilFromDays(EpochDays(source, value)).Year - 1970))),
            MonthTransform => LiteralValue.Of(Months(EpochDays(source, value))),
            DayTransform => IcebergLiterals.DateLiteral(EpochDays(source, value)),
            HourTransform => LiteralValue.Of(checked((int)EpochHours(source, value))),
            _ => throw new InvalidOperationException($"Unhandled transform {TransformConverter.Format(transform)}."),
        };
    }

    /// <summary>
    /// Appendix B's hash of a value of <paramref name="source"/>: murmur3_x86_32 (seed 0) over the value's bytes.
    /// int, date and time hash as a long; a nanosecond timestamp hashes as its microseconds (floored), so it shares
    /// a bucket with the same instant at microsecond precision.
    /// </summary>
    internal static int Hash(IcebergType source, LiteralValue value) => source switch
    {
        IntegerType => Murmur3X86_32.HashLong(value.AsInt32),
        LongType => Murmur3X86_32.HashLong(value.AsInt64),
        DateType => Murmur3X86_32.HashLong(IcebergLiterals.ToEpochDays(source, value)),
        TimeType => Murmur3X86_32.HashLong(IcebergLiterals.ToTimeMicros(source, value)),
        TimestampType or TimestamptzType => Murmur3X86_32.HashLong(IcebergLiterals.ToEpochMicros(source, value)),
        TimestampNsType or TimestamptzNsType =>
            Murmur3X86_32.HashLong(IcebergLiterals.FloorDiv(IcebergLiterals.ToEpochNanos(source, value), 1000)),
        DecimalType => Murmur3X86_32.Hash(
            SingleValueBinary.UnscaledBigEndian(value.AsHighPrecisionDecimal.UnscaledValue)),
        StringType => Murmur3X86_32.Hash(System.Text.Encoding.UTF8.GetBytes(value.AsString)),
        UuidType => Murmur3X86_32.Hash(SingleValueBinary.UuidBytes(value.AsGuid)),
        FixedType or BinaryType => Murmur3X86_32.Hash(value.AsBinary),
        _ => throw new ArgumentException($"A {IcebergLiterals.TypeName(source)} value has no bucket hash.", nameof(source)),
    };

    private static LiteralValue Truncate(IcebergType source, LiteralValue value, int width)
    {
        switch (source)
        {
            case IntegerType:
                // Java's int arithmetic, overflow included: truncate[3] of int.MinValue wraps to int.MaxValue.
                int i = value.AsInt32;
                return LiteralValue.Of(unchecked(i - (((i % width) + width) % width)));
            case LongType:
                long l = value.AsInt64;
                return LiteralValue.Of(unchecked(l - (((l % width) + width) % width)));
            case DecimalType:
                // The unscaled value, floored to a multiple of the width, at the same scale. The result can need
                // one more digit than the precision (-9.99 by 10 at scale 2 is -10.00), as in Java. Java then
                // refuses to write a manifest holding it ("Cannot write value as decimal(9,2), too large"), so no
                // table holds such a partition value, and EW's manifest encoders refuse it the same way. The
                // value stays usable in memory: a projected filter bound compares with it.
                var (unscaled, scale) = value.AsHighPrecisionDecimal;
                var remainder = ((unscaled % width) + width) % width;
                return LiteralValue.HighPrecisionDecimalOf(unscaled - remainder, scale);
            case StringType:
                return LiteralValue.Of(TruncateCodePoints(value.AsString, width));
            case BinaryType:
                byte[] bytes = value.AsBinary;
                return bytes.Length <= width ? value : LiteralValue.Of(bytes.AsSpan(0, width).ToArray());
        }

        throw new InvalidOperationException($"Unhandled truncate source {source}.");
    }

    /// <summary>The first <paramref name="width"/> code points (not UTF-16 units) of a well-formed string.</summary>
    private static string TruncateCodePoints(string s, int width)
    {
        int index = 0;
        for (int points = 0; points < width && index < s.Length; points++)
            index += char.IsHighSurrogate(s[index]) && index + 1 < s.Length ? 2 : 1;
        return index == s.Length ? s : s.Substring(0, index);
    }

    private static bool IsTimestamp(IcebergType type) =>
        type is TimestampType or TimestamptzType or TimestampNsType or TimestamptzNsType;

    private static long EpochDays(IcebergType source, LiteralValue value) => source switch
    {
        DateType => IcebergLiterals.ToEpochDays(source, value),
        TimestampType or TimestamptzType =>
            IcebergLiterals.FloorDiv(IcebergLiterals.ToEpochMicros(source, value), IcebergLiterals.MicrosPerDay),
        _ => IcebergLiterals.FloorDiv(IcebergLiterals.ToEpochNanos(source, value), IcebergLiterals.NanosPerDay),
    };

    private static long EpochHours(IcebergType source, LiteralValue value) => source is TimestampType or TimestamptzType
        ? IcebergLiterals.FloorDiv(IcebergLiterals.ToEpochMicros(source, value), MicrosPerHour)
        : IcebergLiterals.FloorDiv(IcebergLiterals.ToEpochNanos(source, value), NanosPerHour);

    private static int Months(long epochDays)
    {
        var (year, month, _) = CivilFromDays(epochDays);
        return checked((int)(((year - 1970) * 12) + (month - 1)));
    }

    /// <summary>
    /// The proleptic Gregorian date <paramref name="epochDays"/> after 1970-01-01, for any day count (Howard
    /// Hinnant's <c>civil_from_days</c>), so pre-epoch days floor into their own year and month.
    /// </summary>
    internal static (long Year, int Month, int Day) CivilFromDays(long epochDays)
    {
        long z = epochDays + 719468;
        long era = (z >= 0 ? z : z - 146096) / 146097;
        long doe = z - (era * 146097);                                  // [0, 146096]
        long yoe = (doe - (doe / 1460) + (doe / 36524) - (doe / 146096)) / 365; // [0, 399]
        long doy = doe - ((365 * yoe) + (yoe / 4) - (yoe / 100));          // [0, 365]
        long mp = ((5 * doy) + 2) / 153;                                  // [0, 11], March first
        int day = (int)(doy - (((153 * mp) + 2) / 5) + 1);
        int month = (int)(mp < 10 ? mp + 3 : mp - 9);
        long year = yoe + (era * 400) + (month <= 2 ? 1 : 0);
        return (year, month, day);
    }

    private static void ThrowIfCannotTransform(Transform transform, IcebergType source)
    {
        if (transform is UnknownTransform unknown)
            throw new NotSupportedException($"Transform '{unknown.Name}' is not one this library can evaluate.");
        if (transform is BucketTransform { NumBuckets: <= 0 })
            throw new InvalidOperationException(
                $"Transform {TransformConverter.Format(transform)} is invalid: its number of buckets must be positive.");
        if (transform is TruncateTransform { Width: <= 0 })
            throw new InvalidOperationException(
                $"Transform {TransformConverter.Format(transform)} is invalid: its width must be positive.");
        if (!CanTransform(transform, source))
            throw new ArgumentException(
                $"Transform {TransformConverter.Format(transform)} does not apply to a {IcebergLiterals.TypeName(source)} source.", nameof(source));
    }
}
