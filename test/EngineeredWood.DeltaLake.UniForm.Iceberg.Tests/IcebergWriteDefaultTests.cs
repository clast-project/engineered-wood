// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

using System.Text.Json;
using Delta = global::EngineeredWood.DeltaLake.Schema;

/// <summary>#1270: a Delta column default (<c>CURRENT_DEFAULT</c>) as an Iceberg <c>write-default</c>. The values are
/// those Spark 4.2 writes and delta-iceberg 4.4.1 converts (measured), which differ where a test says so.</summary>
public sealed class IcebergWriteDefaultTests
{
    private static string? Convert(string type, string text, int formatVersion = 3)
    {
        var schema = new Delta.StructType
        {
            Fields =
            [
                new Delta.StructField
                {
                    Name = "c",
                    Type = new Delta.PrimitiveType { TypeName = type },
                    Nullable = true,
                    Metadata = new Dictionary<string, string>
                    {
                        [Delta.ColumnMapping.FieldIdKey] = "1",
                        [Delta.ColumnMapping.PhysicalNameKey] = "col-c",
                        ["CURRENT_DEFAULT"] = text,
                    },
                },
            ],
        };
        var field = Assert.Single(IcebergSchemaConversion.Convert(schema, Delta.ColumnMappingMode.Name, formatVersion).Fields);
        Assert.Null(field.InitialDefault);
        return field.WriteDefault is not { } json ? null
            : json.ValueKind == JsonValueKind.String ? json.GetString() : json.GetRawText();
    }

    [Theory]
    [InlineData("string", "'a'", "a")]
    [InlineData("string", "''", "")]
    [InlineData("string", "\"it's\"", "it's")]
    [InlineData("string", @"'it\'s'", "it's")]
    [InlineData("string", @"'a\nb\\'", "a\nb\\")]
    [InlineData("string", @"'50\%\_'", @"50\%\_")]
    [InlineData("string", @"'\Z\q\0x'", "\u001Aq\0x")]
    [InlineData("string", @"'\101'", "A")]
    [InlineData("string", @"'\U0001F600\uD83D\uDE00'", "\U0001F600\U0001F600")]
    [InlineData("string", @"'\u00g'", "u00g")]
    [InlineData("string", "'é😀'", "é😀")]
    [InlineData("long", "5L", "5")]
    [InlineData("long", "-7", "-7")]
    [InlineData("integer", "+3", "3")]
    [InlineData("byte", "-128", "-128")]
    [InlineData("float", "0.1", "0.1")]
    [InlineData("float", "1.5F", "1.5")]
    [InlineData("float", "5", "5.0")]
    [InlineData("double", "2.5D", "2.5")]
    [InlineData("double", ".5", "0.5")]
    [InlineData("double", "1e3", "1000.0")]
    [InlineData("decimal(10,2)", "1.5", "1.50")]
    [InlineData("decimal(10,2)", "-3.10", "-3.10")]
    [InlineData("decimal(10,2)", "1e2", "100.00")]
    [InlineData("decimal(10,2)", "0e99", "0.00")]
    [InlineData("decimal(4,2)", "12.3456", "12.35")]
    [InlineData("decimal(4,2)", "-12.3456", "-12.35")]
    [InlineData("boolean", "TRUE", "true")]
    [InlineData("boolean", "false", "false")]
    [InlineData("binary", "x'0aFF'", "0aff")]
    [InlineData("binary", "X''", "")]
    [InlineData("binary", "'abc'", "616263")]
    [InlineData("date", "'2024-02-29'", "2024-02-29")]
    [InlineData("timestamp", "'2024-01-01 00:00:00'", "2024-01-01T00:00:00+00:00")] // UTC, as delta-spark takes it
    [InlineData("timestamp", "'2024-01-01T00:00:00Z'", "2024-01-01T00:00:00+00:00")]
    [InlineData("timestamp", "'2024-01-01T00:00:00.1234567+05:30'", "2023-12-31T18:30:00.123456+00:00")]
    [InlineData("timestamp", "'2024-02-28T23:30:00-01:00:30'", "2024-02-29T00:30:30+00:00")]
    [InlineData("timestamp", "'2024-06-01T02:00:00+02:00[Europe/Paris]'", "2024-06-01T00:00:00+00:00")]
    [InlineData("timestamp_ntz", "'2024-01-01 01:02:03'", "2024-01-01T01:02:03")]
    [InlineData("timestamp_ntz", "'2024-01-01T01:02:03.5'", "2024-01-01T01:02:03.5")]
    public void ALiteral_IsItsValue(string type, string text, string expected) =>
        Assert.Equal(expected, NormalizeZeros(Convert(type, text), expected));

    // The fraction's trailing zeros are the formatter's business ("03.5" or "03.500").
    private static string? NormalizeZeros(string? actual, string expected) =>
        actual is not null && expected.EndsWith(".5", StringComparison.Ordinal) && actual.Contains("T", StringComparison.Ordinal)
            ? actual.TrimEnd('0') : actual;

    /// <summary>Spark's value, where delta-spark's converter reads another: 0xBC00, U+0080, and a refused conversion.</summary>
    [Theory]
    [InlineData("binary", "X'ABC'", "0abc")]
    [InlineData("string", @"'\200'", "200")]
    [InlineData("string", @"'\u00e9abcd'", "éabcd")]
    public void ALiteralDeltaSparkMisreads_IsSparksValue(string type, string text, string expected) =>
        Assert.Equal(expected, Convert(type, text));

    [Theory]
    [InlineData("integer", "2 + 3")]
    [InlineData("string", "NULL")]
    [InlineData("string", "current_user()")]
    [InlineData("string", "'a' || 'b'")] // delta-spark: a' || 'b
    [InlineData("string", "'a''b'")]
    [InlineData("string", @"'a\'")]
    [InlineData("string", @"'\uD83D'")]
    [InlineData("string", @"'\UFFFFFFFF'")]
    [InlineData("boolean", "NULL")] // delta-spark: false
    [InlineData("boolean", "1=1")] // delta-spark: false
    [InlineData("binary", "NULL")]
    [InlineData("binary", "")]
    [InlineData("byte", "300")]
    [InlineData("short", "40000")]
    [InlineData("float", "1e40")]
    [InlineData("double", "NaN")]
    [InlineData("double", "-Infinity")]
    [InlineData("double", "0x1p3")]
    [InlineData("decimal(4,2)", "123.456")]
    [InlineData("decimal(4,2)", "1e2000000000")]
    [InlineData("date", "'+999999999-01-01'")]
    [InlineData("timestamp", "'+999999999-01-01T00:00:00'")]
    [InlineData("variant", "NULL")]
    public void ADefaultThatIsNoLiteral_OrHasNoIcebergValue_IsLeftOut(string type, string text) =>
        Assert.Null(Convert(type, text));

    [Fact]
    public void BelowFormatVersion3_NoDefaultIsCarried_AsInDeltaSpark() => Assert.Null(Convert("integer", "5", formatVersion: 2));
}
