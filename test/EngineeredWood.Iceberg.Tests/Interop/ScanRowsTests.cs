// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>The one spelling the reader tiers compare column types and values in. Needs no reader.</summary>
public class ScanRowsTests
{
    [Theory]
    [InlineData("string", "string")]
    [InlineData("large_string", "string")]
    [InlineData("utf8", "string")]
    [InlineData("int64", "int64")]
    [InlineData("int32", "int32")]
    [InlineData("double", "float64")]
    [InlineData("float64", "float64")]
    [InlineData("date32[day]", "date")]
    [InlineData("timestamp[us, tz=UTC]", "timestamptz[us]")]
    [InlineData("timestamp[us, tz=America/Los_Angeles]", "timestamptz[us]")]
    [InlineData("timestamp[ns, tz=UTC]", "timestamptz[ns]")]
    [InlineData("timestamp[us]", "timestamp[us]")]
    [InlineData("decimal128(10, 2)", "decimal(10, 2)")]
    [InlineData("decimal(10, 2)", "decimal(10, 2)")]
    [InlineData("fixed_size_binary[16]", "fixed[16]")]
    public void ArrowTypesHaveOneLogicalSpelling(string arrowType, string expected) =>
        Assert.Equal(expected, ScanRows.LogicalType(arrowType));

    [Fact]
    public void ATimestampsUnitAndZoneAreKept()
    {
        Assert.NotEqual(ScanRows.LogicalType("timestamp[us]"), ScanRows.LogicalType("timestamp[us, tz=UTC]"));
        Assert.NotEqual(ScanRows.LogicalType("timestamp[us, tz=UTC]"), ScanRows.LogicalType("timestamp[ns, tz=UTC]"));
    }

    [Theory]
    [InlineData("struct<a: int32, b: string>", "struct<a: int32, b: string>")]
    [InlineData("struct<d: decimal128(10, 2) not null, t: timestamp[us, tz=UTC]>",
        "struct<d: decimal(10, 2), t: timestamptz[us]>")]
    [InlineData("struct<inner: struct<d: decimal(38, 10) nullable, n: int64>, s: string>",
        "struct<inner: struct<d: decimal(38, 10), n: int64>, s: string>")]
    public void AStructsFieldsAreSplitOnlyBetweenFields(string arrowType, string expected) =>
        Assert.Equal(expected, ScanRows.LogicalType(arrowType));

    [Theory]
    // Trailing zeros and a bare point go, as arrow-go drops them, and so do leading zeros, an exponent and a sign on
    // zero; a value printed as a JSON string reads as one printed as a number.
    [InlineData("-100.00", "-100", "decimal(10, 2)")]
    [InlineData("-100", "-100", "decimal(10, 2)")]
    [InlineData("0.50", "0.5", "decimal(10, 2)")]
    [InlineData("\"100.\"", "100", "decimal(10, 2)")]
    [InlineData("-0.00", "0", "decimal(10, 2)")]
    [InlineData("\"007.10\"", "7.1", "decimal(10, 2)")]
    [InlineData("1.5E+2", "150", "decimal(10, 2)")]
    [InlineData("12.5e-3", "0.0125", "decimal(10, 4)")]
    // Past System.Decimal: 38 digits, all kept.
    [InlineData("1234567890123456789012345678.9012345678", "1234567890123456789012345678.9012345678", "decimal(38, 10)")]
    [InlineData("\"99999999999999999999999999999999999999\"", "99999999999999999999999999999999999999", "decimal(38, 0)")]
    public void ADecimalHasOneSpellingAtAnyPrecision(string json, string expected, string type)
    {
        var rows = Scan(type, json);
        Assert.Equal(["v=" + expected], rows.Canonical());
    }

    [Fact]
    public void DecimalsThatDifferOnlyPastTheTwentyEighthDigitStayDifferent()
    {
        var a = Scan("decimal(38, 10)", "1234567890123456789012345678.9012345678").Canonical();
        var b = Scan("decimal(38, 10)", "1234567890123456789012345678.9012345679").Canonical();
        Assert.NotEqual(a, b);
    }

    [Fact]
    public void AStructsDecimalFieldHasOneSpelling()
    {
        const string type = "struct<d: decimal128(38, 2), t: timestamp[us, tz=UTC]>";
        var pyarrow = Scan(type, """{"d": "-100.00", "t": "2024-01-01"}""").Canonical();
        var arrowGo = Scan(type, JsonSerializer.Serialize("""{"t": "2024-01-01", "d": -100}""")).Canonical();
        Assert.Equal(pyarrow, arrowGo);
    }

    private static ScanRows Scan(string type, string valueJson)
    {
        using var doc = JsonDocument.Parse(
            $$"""{"columns": [{"name": "v", "type": {{JsonSerializer.Serialize(type)}}}], "rows": [[{{valueJson}}]]}""");
        return ScanRows.From(doc.RootElement);
    }

    [Fact]
    public void AnUnmappedTypeFails() =>
        Assert.Throws<Xunit.Sdk.XunitException>(() => ScanRows.LogicalType("duration[us]"));

    [Theory]
    [InlineData("list<element: int64>", "list<int64>")]
    [InlineData("list<item: int64>", "list<int64>")]
    [InlineData("large_list<item: int64, nullable>", "list<int64>")]
    [InlineData("list<element: struct<a: int32, b: string>>", "list<struct<a: int32, b: string>>")]
    [InlineData("map<string, int64>", "map<string, int64>")]
    [InlineData("map<string, int64, items_nullable>", "map<string, int64>")]
    [InlineData("map<string, list<element: timestamp[us, tz=UTC]>>", "map<string, list<timestamptz[us]>>")]
    public void ListsAndMapsHaveOneLogicalType(string arrowType, string expected) =>
        Assert.Equal(expected, ScanRows.LogicalType(arrowType));

    [Fact]
    public void AMapHasOneSpelling()
    {
        const string type = "map<string, int64>";
        var pairs = Scan(type, """[["a", 1], ["b", null]]""").Canonical();
        var entries = Scan(type, """[{"key": "a", "value": 1}, {"key": "b", "value": null}]""").Canonical();
        var obj = Scan(type, """{"a": 1, "b": null}""").Canonical();
        Assert.Equal(pairs, entries);
        Assert.Equal(pairs, obj);
    }
}
