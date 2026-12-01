// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Numerics;
using System.Text;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// The directory a partition's data files go in, as Iceberg Java's <c>PartitionSpec.partitionToPath</c> builds it:
/// <c>name=value</c> per partition field, joined by <c>/</c>, each side form-encoded as Java's <c>URLEncoder</c> does,
/// and each value in the human form of <c>Transform.toHumanString</c> (checked against
/// <c>TestData/writer/writer-vectors.json</c>).
/// </summary>
internal static class PartitionPaths
{
    public static string ToPath(PartitionSpec spec, PartitionData partition)
    {
        var sb = new StringBuilder();
        for (int i = 0; i < spec.Fields.Count; i++)
        {
            var field = spec.Fields[i];
            var value = partition.Values[i];
            if (i > 0)
                sb.Append('/');
            sb.Append(Escape(field.Name)).Append('=').Append(Escape(HumanString(field.Transform, value.Type, value.Value)));
        }

        return sb.ToString();
    }

    /// <summary>
    /// A partition value as Java's <c>Transform.toHumanString</c> writes it, given in its physical form (see
    /// <see cref="PartitionData"/>) for the transform's <paramref name="resultType"/>.
    /// </summary>
    public static string HumanString(Transform transform, IcebergType resultType, object? value)
    {
        if (value is null)
            return "null";

        switch (transform)
        {
            case YearTransform:
                return Year(1970L + (int)value);
            case MonthTransform:
            {
                int months = (int)value;
                long year = 1970 + IcebergLiterals.FloorDiv(months, 12);
                return Year(year) + "-" + (1 + IcebergLiterals.FloorMod(months, 12)).ToString("D2", CultureInfo.InvariantCulture);
            }
            case HourTransform:
            {
                long hours = (int)value;
                var (year, month, day) = IsoTemporalText.CivilFromDays(IcebergLiterals.FloorDiv(hours, 24));
                return Year(year) + "-" + month.ToString("D2", CultureInfo.InvariantCulture) + "-"
                    + day.ToString("D2", CultureInfo.InvariantCulture) + "-"
                    + IcebergLiterals.FloorMod(hours, 24).ToString("D2", CultureInfo.InvariantCulture);
            }
        }

        return resultType switch
        {
            BooleanType => (bool)value ? "true" : "false",
            IntegerType => ((int)value).ToString(CultureInfo.InvariantCulture),
            LongType => ((long)value).ToString(CultureInfo.InvariantCulture),
            // Java's Float.toString and Double.toString (NaN, Infinity, -0.0, 1.0E300), with the shortest digits that
            // round-trip, as JDK 19 and later print them; an older JDK can print one digit more.
            FloatType => EngineeredWood.Expressions.Arrow.Spark.SparkFloatText.Render((float)value),
            DoubleType => EngineeredWood.Expressions.Arrow.Spark.SparkFloatText.Render((double)value),
            DecimalType d => JavaBigDecimal((BigInteger)value, d.Scale),
            DateType => IsoTemporalText.FormatDate((int)value),
            TimeType => JavaLocalTime((long)value),
            TimestampType or TimestamptzType or TimestampNsType or TimestamptzNsType =>
                Unquote(SingleValueJson.ToJsonString(resultType, ManifestValues.ToLiteral(resultType, value))),
            StringType => (string)value,
            UuidType => ((Guid)value).ToString("D"),
            FixedType or BinaryType => Convert.ToBase64String((byte[])value),
            _ => throw new NotSupportedException($"A partition value of type {resultType} has no path form."),
        };
    }

    /// <summary>Java's <c>%04d</c>: at least four digits, the sign counted among them.</summary>
    private static string Year(long year) => year < 0
        ? "-" + (-year).ToString("D3", CultureInfo.InvariantCulture)
        : year.ToString("D4", CultureInfo.InvariantCulture);

    private static string Unquote(string json) =>
        json.Length >= 2 && json[0] == '"' ? json.Substring(1, json.Length - 2) : json;

    /// <summary>Java's <c>LocalTime.toString</c>: <c>HH:mm</c>, then seconds and a fraction in groups of three digits
    /// only when they are not zero.</summary>
    private static string JavaLocalTime(long micros)
    {
        long nanos = micros * 1000;
        long hour = nanos / 3_600_000_000_000L;
        long minute = nanos / 60_000_000_000L % 60;
        long second = nanos / 1_000_000_000L % 60;
        long fraction = nanos % 1_000_000_000L;
        var sb = new StringBuilder();
        sb.Append(hour.ToString("D2", CultureInfo.InvariantCulture)).Append(':')
            .Append(minute.ToString("D2", CultureInfo.InvariantCulture));
        if (second > 0 || fraction > 0)
        {
            sb.Append(':').Append(second.ToString("D2", CultureInfo.InvariantCulture));
            if (fraction > 0)
            {
                if (fraction % 1_000_000 == 0)
                    sb.Append('.').Append((fraction / 1_000_000).ToString("D3", CultureInfo.InvariantCulture));
                else if (fraction % 1000 == 0)
                    sb.Append('.').Append((fraction / 1000).ToString("D6", CultureInfo.InvariantCulture));
                else
                    sb.Append('.').Append(fraction.ToString("D9", CultureInfo.InvariantCulture));
            }
        }

        return sb.ToString();
    }

    /// <summary>
    /// Java's <c>BigDecimal.toString</c> of a non-negative scale: plain unless the adjusted exponent is below -6, then
    /// scientific (<c>1E-10</c>, <c>-1.000E-7</c>).
    /// </summary>
    internal static string JavaBigDecimal(BigInteger unscaled, int scale)
    {
        string digits = BigInteger.Abs(unscaled).ToString(CultureInfo.InvariantCulture);
        long adjusted = -(long)scale + (digits.Length - 1);
        if (scale >= 0 && adjusted >= -6)
            return SingleValueJson.DecimalText(unscaled, scale);

        var sb = new StringBuilder();
        if (unscaled.Sign < 0)
            sb.Append('-');
        sb.Append(digits[0]);
        if (digits.Length > 1)
            sb.Append('.').Append(digits, 1, digits.Length - 1);
        sb.Append('E');
        if (adjusted >= 0)
            sb.Append('+');
        sb.Append(adjusted.ToString(CultureInfo.InvariantCulture));
        return sb.ToString();
    }

    /// <summary>Java's <c>URLEncoder.encode(s, UTF_8)</c>: letters, digits and <c>.-*_</c> stay, a space becomes
    /// <c>+</c>, and every other character is its UTF-8 bytes as <c>%XX</c>.</summary>
    internal static string Escape(string text)
    {
        var sb = new StringBuilder(text.Length);
        var buffer = new byte[4];
        for (int i = 0; i < text.Length; i++)
        {
            char c = text[i];
            if (c is >= 'a' and <= 'z' or >= 'A' and <= 'Z' or >= '0' and <= '9' or '.' or '-' or '*' or '_')
            {
                sb.Append(c);
                continue;
            }

            if (c == ' ')
            {
                sb.Append('+');
                continue;
            }

            int width = char.IsHighSurrogate(c) && i + 1 < text.Length && char.IsLowSurrogate(text[i + 1]) ? 2 : 1;
            int count = Encoding.UTF8.GetBytes(text.ToCharArray(i, width), 0, width, buffer, 0);
            for (int k = 0; k < count; k++)
                sb.Append('%').Append(buffer[k].ToString("X2", CultureInfo.InvariantCulture));
            i += width - 1;
        }

        return sb.ToString();
    }
}
