// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Numerics;
using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Transforms;
using EngineeredWood.Iceberg.Values;
using static EngineeredWood.Iceberg.Tests.Values.JavaSingleValueVectorTests;

namespace EngineeredWood.Iceberg.Tests.Transforms;

/// <summary>
/// The partition transforms against Iceberg Java 1.12 itself, recorded in
/// <c>TestData/transforms/transform-vectors.json</c> by <c>TransformOracle.java</c>: which source types each
/// transform takes, its result type, and its value for every case.
/// </summary>
public class JavaTransformVectorTests
{
    private static JsonDocument? s_vectors;

    private static JsonDocument Vectors() =>
        s_vectors ??= JsonDocument.Parse(File.ReadAllText(
            Path.Combine(AppContext.BaseDirectory, "TestData", "transforms", "transform-vectors.json")));

    public static TheoryData<string> TypeCases() => Ids("types");

    public static TheoryData<string> ValueCases() => Ids("cases");

    [Theory]
    [MemberData(nameof(TypeCases))]
    public void ApplicabilityAndResultTypeMatchJava(string id)
    {
        var c = Case("types", id);
        if (c.TryGetProperty("error", out _))
            return; // Java could not build the type; there is no answer to compare
        var source = ParseType(c.GetProperty("type").GetString()!);
        var transform = TransformConverter.Parse(c.GetProperty("transform").GetString());

        bool can = c.GetProperty("can_transform").GetBoolean();
        Assert.Equal(can, transform.CanTransform(source));
        if (can)
            Assert.Equal(ParseType(c.GetProperty("result_type").GetString()!), transform.ResultType(source));
        else
            Assert.Throws<ArgumentException>(() => transform.ResultType(source));
    }

    /// <summary>
    /// EW's value is Java's: compared by their binary single-value form, so JSON spelling (hex case) does not
    /// matter.
    /// </summary>
    [Theory]
    [MemberData(nameof(ValueCases))]
    public void ValueMatchesJava(string id)
    {
        var c = Case("cases", id);
        Assert.False(c.TryGetProperty("error", out var error), $"Java refused: {error}");
        var source = ParseType(c.GetProperty("type").GetString()!);
        var transform = TransformConverter.Parse(c.GetProperty("transform").GetString());
        var input = Parse(source, c.GetProperty("input").GetString()!);

        var actual = transform.Apply(source, input);

        var output = c.GetProperty("output");
        if (output.ValueKind == JsonValueKind.Null)
        {
            Assert.True(actual.IsNull, $"Java gave null; EW gave {actual}");
            return;
        }

        var resultType = transform.ResultType(source);
        if (resultType is DecimalType)
        {
            // truncate can give a decimal one digit wider than its precision (-9999999.99 by 10 is -10000000.00),
            // which is no value of the type, so compare the unscaled value and scale directly.
            Assert.Equal(DecimalText(output.GetString()!), actual.AsHighPrecisionDecimal);
            return;
        }

        var expected = Parse(resultType, output.GetString()!);
        Assert.Equal(
            BitConverter.ToString(SingleValueBinary.Encode(resultType, expected)),
            BitConverter.ToString(SingleValueBinary.Encode(resultType, actual)));
    }

    /// <summary>A JSON decimal string ("-12.30") as its unscaled value and scale.</summary>
    private static (BigInteger, int) DecimalText(string json)
    {
        string text = JsonDocument.Parse(json).RootElement.GetString()!;
        int dot = text.IndexOf('.');
        int scale = dot < 0 ? 0 : text.Length - dot - 1;
        return (BigInteger.Parse(text.Replace(".", ""), CultureInfo.InvariantCulture), scale);
    }

    /// <summary>
    /// The spec's Appendix B hash vectors, through <see cref="TransformFunctions.Hash"/>. Java's
    /// <c>bucket[2147483647]</c> values in the vectors are these hashes' low 31 bits.
    /// </summary>
    [Theory]
    [InlineData("int", "34", 2017239379)]
    [InlineData("long", "34", 2017239379)]
    [InlineData("decimal(9, 2)", "\"14.20\"", -500754589)]
    [InlineData("date", "\"2017-11-16\"", -653330422)]
    [InlineData("time", "\"22:31:08\"", -662762989)]
    [InlineData("timestamp", "\"2017-11-16T22:31:08\"", -2047944441)]
    [InlineData("timestamptz", "\"2017-11-16T22:31:08+00:00\"", -2047944441)]
    [InlineData("timestamp_ns", "\"2017-11-16T22:31:08.000001001\"", -1207196810)]
    [InlineData("timestamptz_ns", "\"2017-11-16T22:31:08.000001001+00:00\"", -1207196810)]
    [InlineData("string", "\"iceberg\"", 1210000089)]
    [InlineData("uuid", "\"f79c3e09-677c-4bbd-a479-3f349cb785e7\"", 1488055340)]
    [InlineData("fixed[4]", "\"00010203\"", -188683207)]
    [InlineData("binary", "\"00010203\"", -188683207)]
    public void AppendixBHashes(string type, string json, int expected)
    {
        var source = ParseType(type);
        Assert.Equal(expected, TransformFunctions.Hash(source, Parse(source, json)));
    }

    [Fact]
    public void NullGivesNullAndVoidGivesNull()
    {
        Assert.True(Transform.Bucket(16).Apply(IcebergType.Int, LiteralValue.Null).IsNull);
        Assert.True(Transform.Void.Apply(IcebergType.Int, LiteralValue.Of(34)).IsNull);
    }

    [Fact]
    public void AnUnknownTransformIsNotEvaluated()
    {
        var unknown = new UnknownTransform("zorder");
        Assert.False(unknown.CanTransform(IcebergType.Int));
        Assert.Throws<NotSupportedException>(() => unknown.ResultType(IcebergType.Int));
        Assert.Throws<NotSupportedException>(() => unknown.Apply(IcebergType.Int, LiteralValue.Of(1)));
    }

    /// <summary>
    /// The records' constructors and <c>with</c> skip the factories' positive-width checks (metadata parsing
    /// reads <c>bucket[0]</c> as an unknown transform). Such a transform applies to nothing.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(-3)]
    public void ANonPositiveWidthIsRefused(int width)
    {
        foreach (var (t, setting) in new (Transform, string)[]
                 { (new BucketTransform(width), "number of buckets"), (Transform.Truncate(4) with { Width = width }, "width") })
        {
            Assert.False(t.CanTransform(IcebergType.String));
            Assert.Contains(setting, Assert.Throws<InvalidOperationException>(() => t.ResultType(IcebergType.String)).Message);
            Assert.Contains(setting, Assert.Throws<InvalidOperationException>(() => t.Apply(IcebergType.String, LiteralValue.Of("abc"))).Message);
        }
    }

    [Fact]
    public void AValueOfAnotherTypeIsRefused() =>
        Assert.Throws<ArgumentException>(() => Transform.Bucket(16).Apply(IcebergType.Int, LiteralValue.Of("34")));

    private static LiteralValue Parse(IcebergType type, string json)
    {
        using var doc = JsonDocument.Parse(json);
        return SingleValueJson.Parse(type, doc.RootElement);
    }

    private static JsonElement Case(string section, string id) =>
        Vectors().RootElement.GetProperty(section)[int.Parse(id.Substring(0, id.IndexOf(':')), CultureInfo.InvariantCulture)];

    private static TheoryData<string> Ids(string section)
    {
        var data = new TheoryData<string>();
        int i = 0;
        foreach (var c in Vectors().RootElement.GetProperty(section).EnumerateArray())
        {
            string input = c.TryGetProperty("input", out var v) ? " " + v.GetString() : "";
            string transform = c.TryGetProperty("transform", out var t) ? " " + t.GetString() : "";
            data.Add($"{i++}: {c.GetProperty("type").GetString()}{transform}{input}");
        }
        return data;
    }
}
