// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg;

using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using EngineeredWood.DeltaLake.Schema;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Values;
using Ice = global::EngineeredWood.Iceberg;

/// <summary>
/// The Iceberg <c>write-default</c> of a Delta column default (<c>CURRENT_DEFAULT</c>, the SQL text of an
/// expression), as delta-spark's <c>DeltaToIcebergConvert.Schema.stringToLiteral</c> reads it (javap and measured,
/// delta-iceberg 4.4.1).
///
/// <para>A default that is not a literal of the column's type, or whose value Iceberg cannot hold (a NaN), gives none,
/// where delta-spark fails the conversion: the data files hold every default already, so the rows read right without
/// it. Where delta-spark's reading of the text is not the value Spark writes, this gives Spark's value
/// (<c>X'ABC'</c>, <c>'\200'</c>) or, when that takes evaluating an expression (<c>'a' || 'b'</c>, a boolean
/// <c>NULL</c>, which delta-spark reads as false), none.</para>
/// </summary>
internal static class IcebergWriteDefault
{
    /// <summary>The <c>write-default</c> for <paramref name="text"/>, or null when it has none.</summary>
    public static JsonElement? Convert(string text, PrimitiveType deltaType, Ice.IcebergType type)
    {
        if (!ColumnDefaultLiteral.IsLiteral(text, deltaType) || Parse(text, deltaType.TypeName, type) is not { } json)
            return null;
        try
        {
            // What a reader of the metadata checks: a decimal's digits, a timestamp's range.
            SingleValueJson.Validate(type, json);
            return json;
        }
        catch (FormatException)
        {
            return null;
        }
    }

    private static JsonElement? Parse(string text, string deltaType, Ice.IcebergType type)
    {
        switch (deltaType)
        {
            case "string":
                return Unquote(text) is { } s ? Text(s) : null;
            case "long":
                return Json(type, long.Parse(text.TrimEnd('l', 'L'), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture));
            case "integer" or "short" or "byte":
                int i = int.Parse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
                bool fits = deltaType switch
                {
                    "byte" => i is >= sbyte.MinValue and <= sbyte.MaxValue,
                    "short" => i is >= short.MinValue and <= short.MaxValue,
                    _ => true,
                };
                return fits ? Json(type, i) : null;
            // A NaN, an infinity and a hexadecimal number fail to parse here; JSON has no number for the first two, and
            // the last is no SQL literal.
            case "float":
                return ExactFloatText.TryParseSingle(NumberText(text), out float f) && !float.IsNaN(f) && !float.IsInfinity(f)
                    ? Json(type, f) : null;
            case "double":
                return ExactFloatText.TryParseDouble(NumberText(text), out double d) && !double.IsNaN(d) && !double.IsInfinity(d)
                    ? Json(type, d) : null;
            case "boolean":
                return string.Equals(text, "true", StringComparison.OrdinalIgnoreCase) ? Json(type, true)
                    : string.Equals(text, "false", StringComparison.OrdinalIgnoreCase) ? Json(type, false)
                    : null;
            case "binary":
                return ParseBinary(text);
            case "date":
                return Unquote(text) is { } date && IsoTemporalText.TryParseDate(date, out long days)
                    && days is >= int.MinValue and <= int.MaxValue
                    ? Text(IsoTemporalText.FormatDate(days)) : null;
            case "timestamp" or "timestamp_ntz":
                return Unquote(text) is { } timestamp ? ParseTimestamp(timestamp, type is Ice.TimestamptzType) : null;
        }

        return type is Ice.DecimalType dt ? ParseDecimal(text, dt) : null;
    }

    private static JsonElement Json(Ice.IcebergType type, LiteralValue value) => SingleValueJson.ToJsonElement(type, value);

    private static JsonElement Text(string value) => Json(Ice.IcebergType.String, value);

    // Java's Float.valueOf and Double.valueOf trim, and allow a type suffix, which SQL has too (1.5D).
    private static string NumberText(string text) => text.Trim().TrimEnd('f', 'F', 'd', 'D');

    // An odd number of hex digits has a leading zero in Spark (X'ABC' is 0ABC, measured); delta-spark's converter
    // drops the first digit instead. A quoted string is its UTF-8 bytes.
    private static JsonElement? ParseBinary(string text)
    {
        if (text.Length > 0 && text[0] is ('x' or 'X'))
        {
            string hex = text.Substring(2, text.Length - 3).ToLowerInvariant();
            return Text(hex.Length % 2 == 0 ? hex : "0" + hex);
        }
        return Unquote(text) is { } s ? Json(Ice.IcebergType.Binary, LiteralValue.Of(Encoding.UTF8.GetBytes(s))) : null;
    }

    // A literal, so rounding it to the type's scale is what Spark's cast does; too many digits fail the validation.
    private static JsonElement? ParseDecimal(string text, Ice.DecimalType type)
    {
        if (!SingleValueJson.TryParseDecimalText(text, out var unscaled, out int scale))
            return null;
        long raise = (long)type.Scale - scale;
        if (unscaled.IsZero)
        {
            // Any power of ten times zero.
        }
        else if (raise >= 0)
        {
            // More zeros than any decimal has digits; 1e2000000000 must not be built to find that out.
            if (raise > type.Precision)
                return null;
            unscaled *= BigInteger.Pow(10, (int)raise);
        }
        else
        {
            // IsLiteral refused a value with fewer digits than this drops.
            var divisor = BigInteger.Pow(10, (int)-raise);
            var quotient = BigInteger.DivRem(BigInteger.Abs(unscaled), divisor, out var remainder);
            if (remainder * 2 >= divisor)
                quotient += 1;
            unscaled = unscaled.Sign * quotient;
        }
        return Text(SingleValueJson.DecimalText(unscaled, type.Scale));
    }

    // ISO text or "yyyy-MM-dd HH:mm:ss", with an offset only for a timestamptz. One without an offset is taken as UTC,
    // as delta-spark takes it. (Spark's INSERT takes it in the session's time zone, which the table does not record.)
    private static JsonElement? ParseTimestamp(string text, bool utc)
    {
        const long nanosPerDay = 86_400_000_000_000;
        int zone = text.IndexOf('[');
        if (zone >= 0)
            text = text.Substring(0, zone);
        if (text.Length > 10 && text[10] == ' ')
            text = text.Substring(0, 10) + "T" + text.Substring(11);
        if (!IsoTemporalText.TryParseTimestamp(text, out long days, out long nanos, out var offset))
            return null;
        nanos -= nanos % 1000;
        if (offset == IsoTemporalText.Offset.NonZero)
        {
            nanos -= OffsetSeconds(text) * 1_000_000_000L;
            if (nanos < 0)
                (days, nanos) = (days - 1, nanos + nanosPerDay);
            else if (nanos >= nanosPerDay)
                (days, nanos) = (days + 1, nanos - nanosPerDay);
        }
        return Text(IsoTemporalText.FormatTimestamp(days, nanos, utcOffset: utc));
    }

    /// <summary>The seconds of the ±HH:MM or ±HH:MM:SS that <paramref name="text"/>, already parsed, ends with.</summary>
    private static int OffsetSeconds(string text)
    {
        int sign = text.LastIndexOfAny(['+', '-']);
        int Part(int at) => sign + at + 2 <= text.Length
            ? int.Parse(text.Substring(sign + at, 2), NumberStyles.None, CultureInfo.InvariantCulture) : 0;
        int seconds = Part(1) * 3600 + Part(4) * 60 + Part(7);
        return text[sign] == '-' ? -seconds : seconds;
    }

    /// <summary>
    /// The value of one quoted SQL string, or null when the text is something else that starts and ends with a quote
    /// (<c>'a' || 'b'</c>), or two quotes in a row, whose meaning depends on Spark's version and configuration.
    /// Escapes are Spark's (<c>SparkParserUtils.unescapeSQLString</c>, measured on 4.2): <c>\uXXXX</c>,
    /// <c>\UXXXXXXXX</c>, an octal <c>\000</c> to <c>\177</c>, and one character, where <c>\%</c> and <c>\_</c> keep
    /// their backslash.
    /// </summary>
    private static string? Unquote(string text)
    {
        if (text.Length < 2 || text[0] is not ('\'' or '"') || text[text.Length - 1] != text[0])
            return null;
        int end = text.Length - 1;
        var value = new StringBuilder(text.Length);
        for (int i = 1; i < end; i++)
        {
            char c = text[i];
            if (c == text[0])
                return null;
            if (c != '\\')
            {
                value.Append(c);
                continue;
            }
            if (++i == end)
                return null; // The closing quote is itself escaped.
            c = text[i];
            if (c == 'u' && TryDigits(text, i + 1, 4, end, 16, out int unit))
            {
                value.Append((char)unit);
                i += 4;
            }
            else if (c == 'U' && TryDigits(text, i + 1, 8, end, 16, out int codePoint))
            {
                if (codePoint is < 0 or > 0x10FFFF)
                    return null;
                if (codePoint > 0xFFFF)
                    value.Append(char.ConvertFromUtf32(codePoint));
                else
                    value.Append((char)codePoint);
                i += 8;
            }
            else if (c is '0' or '1' && TryDigits(text, i, 3, end, 8, out int octal))
            {
                value.Append((char)octal);
                i += 2;
            }
            else
            {
                value.Append(c switch
                {
                    '0' => "\0",
                    'b' => "\b",
                    'n' => "\n",
                    'r' => "\r",
                    't' => "\t",
                    'Z' => "\u001A",
                    '%' => "\\%",
                    '_' => "\\_",
                    _ => c.ToString(),
                });
            }
        }

        // Half a surrogate pair is no character, and UTF-8 cannot hold it.
        string result = value.ToString();
        for (int i = 0; i < result.Length; i++)
        {
            if (i + 1 < result.Length && char.IsSurrogatePair(result[i], result[i + 1]))
                i++;
            else if (char.IsSurrogate(result[i]))
                return null;
        }
        return result;
    }

    private static bool TryDigits(string text, int start, int count, int end, int radix, out int value)
    {
        value = 0;
        if (start + count > end)
            return false;
        for (int i = start; i < start + count; i++)
        {
            int digit = text[i] switch
            {
                >= '0' and <= '9' => text[i] - '0',
                >= 'a' and <= 'f' => text[i] - 'a' + 10,
                >= 'A' and <= 'F' => text[i] - 'A' + 10,
                _ => radix,
            };
            if (digit >= radix)
                return false;
            value = unchecked(value * radix + digit);
        }
        return true;
    }
}
