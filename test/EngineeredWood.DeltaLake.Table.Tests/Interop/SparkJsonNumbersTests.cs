// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Apache.Arrow.Scalars.Variant;

namespace EngineeredWood.DeltaLake.Table.Tests.Interop;

/// <summary>The decimal the interop tests stand in for Spark's <c>parse_json</c> with, on every runtime (#1152).</summary>
public class SparkJsonNumbersTests
{
    [Theory]
    [InlineData(1.9, "1.9", VariantPrimitiveType.Decimal4)]
    [InlineData(-2.5, "-2.5", VariantPrimitiveType.Decimal4)]
    [InlineData(0.05, "0.05", VariantPrimitiveType.Decimal4)]
    [InlineData(1.23456789, "1.23456789", VariantPrimitiveType.Decimal4)]
    [InlineData(123456789.5, "123456789.5", VariantPrimitiveType.Decimal8)]
    [InlineData(1.234567891, "1.234567891", VariantPrimitiveType.Decimal8)]
    [InlineData(0.0000000001, "0.0000000001", VariantPrimitiveType.Decimal8)]
    [InlineData(0.30000000000000004, "0.30000000000000004", VariantPrimitiveType.Decimal8)]
    [InlineData(1e-19, "0.0000000000000000001", VariantPrimitiveType.Decimal16)]
    [InlineData(-1234567890.123456789, "-1234567890.1234567", VariantPrimitiveType.Decimal8)]
    public void IsTheNarrowestDecimalHoldingTheLiteral(double value, string expected, VariantPrimitiveType type)
    {
        var v = SparkJsonNumbers.Decimal(value);
        Assert.Equal(type, v.PrimitiveType);

        // Through the encoding too: a value the type cannot hold is written malformed, not refused.
        var (metadata, bytes) = new VariantBuilder().Encode(v);
        var read = new VariantReader(metadata, bytes).ToVariantValue();
        Assert.Equal(type, read.PrimitiveType);
        Assert.Equal(expected, read.AsSqlDecimal().ToString());
    }
}
