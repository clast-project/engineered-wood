// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Data.SqlTypes;
using System.Globalization;
using Apache.Arrow.Scalars.Variant;

namespace EngineeredWood.DeltaLake.Table.Tests.Interop;

/// <summary>
/// Spark's <c>parse_json</c> reads a JSON number with a fraction as the narrowest variant decimal that holds its
/// digits, where <c>VariantJsonReader</c> makes it a double. This turns such a double back into that decimal.
/// </summary>
internal static class SparkJsonNumbers
{
    /// <summary>
    /// The decimal Spark reads for the JSON literal <paramref name="value"/> was parsed from (#1152). It goes
    /// through the double's shortest round-trip text, never <c>(decimal)double</c>: since .NET 11 that
    /// conversion is exact (<c>1.9d</c> becomes <c>1.8999999999999999111821580300m</c>, scale 28), which no
    /// decimal4 holds, and Arrow encodes it as a malformed variant Spark refuses to read.
    /// </summary>
    public static VariantValue Decimal(double value)
    {
        decimal d = decimal.Parse(value.ToString("R", CultureInfo.InvariantCulture), NumberStyles.Float,
            CultureInfo.InvariantCulture);
        int[] bits = decimal.GetBits(d);
        int scale = (bits[3] >> 16) & 0xFF;
        // The unscaled magnitude as a scale-0 decimal, so its text is exactly its digits (multiplying `d` up
        // would keep the scale and count trailing fractional zeros).
        int digits = new decimal(bits[0], bits[1], bits[2], false, 0).ToString(CultureInfo.InvariantCulture).Length;
        int precision = Math.Max(digits, scale);
        return precision <= 9 ? VariantValue.FromDecimal4(d)
            : precision <= 18 ? VariantValue.FromDecimal8(d)
            : VariantValue.FromDecimal16(new SqlDecimal(d)); // a System.Decimal has at most 29 digits, under 38
    }
}
