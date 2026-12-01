// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text;
using System.Text.Json;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Data.Writing;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Tests.Writing;

/// <summary>
/// The data-file writer agrees with Iceberg Java (<c>TestData/writer/writer-vectors.json</c>, made by
/// <c>WriterOracle.java</c>) on truncated metrics bounds, partition values' human strings, and partition paths.
/// </summary>
public class JavaWriterVectorTests
{
    private static JsonDocument Vectors() => JsonDocument.Parse(File.ReadAllText(
        Path.Combine(AppContext.BaseDirectory, "TestData", "writer", "writer-vectors.json")));

    public static TheoryData<int> TruncationCases() => Indexes("truncation");

    public static TheoryData<int> PathCases() => Indexes("paths");

    public static TheoryData<int> NameCases() => Indexes("names");

    private static TheoryData<int> Indexes(string section)
    {
        var data = new TheoryData<int>();
        int count = Vectors().RootElement.GetProperty(section).GetArrayLength();
        for (int i = 0; i < count; i++)
            data.Add(i);
        return data;
    }

    private static JsonElement Case(string section, int index) => Vectors().RootElement.GetProperty(section)[index];

    [Theory]
    [MemberData(nameof(TruncationCases))]
    public void TruncatedBoundsMatchJava(int index)
    {
        var c = Case("truncation", index);
        int width = c.GetProperty("width").GetInt32();
        string where = c.GetRawText();
        if (c.GetProperty("type").GetString() == "string")
        {
            byte[] input = Encoding.UTF8.GetBytes(FromCodePoints(c.GetProperty("input")));
            Assert.True(Hex(c.GetProperty("min").GetProperty("bytes").GetString()!) is var min
                && min.AsSpan().SequenceEqual(BoundTruncation.StringLower(input, width)), where + " min");
            var max = c.GetProperty("max");
            var actual = BoundTruncation.StringUpper(input, width);
            if (max.ValueKind == JsonValueKind.Null)
                Assert.True(actual is null, where + " max");
            else
                Assert.True(actual is not null && Hex(max.GetProperty("bytes").GetString()!).AsSpan().SequenceEqual(actual), where + " max");
        }
        else
        {
            byte[] input = Hex(c.GetProperty("input").GetString()!);
            Assert.Equal(c.GetProperty("min").GetString(), ToHex(BoundTruncation.BinaryLower(input, width)));
            var max = c.GetProperty("max");
            var actual = BoundTruncation.BinaryUpper(input, width);
            Assert.Equal(max.ValueKind == JsonValueKind.Null ? null : max.GetString(), actual is null ? null : ToHex(actual));
        }
    }

    [Theory]
    [MemberData(nameof(PathCases))]
    public void PartitionPathsMatchJava(int index)
    {
        var c = Case("paths", index);
        var source = IcebergTypeConverter.ParsePrimitive(c.GetProperty("type").GetString()!);
        var transform = TransformConverter.Parse(c.GetProperty("transform").GetString());
        var resultType = transform.ResultType(source);
        var output = c.GetProperty("output");
        object? value = output.ValueKind == JsonValueKind.Null
            ? null
            : ConstantArrays.Physical(resultType, ParseJson(resultType, output.GetString()!));

        Assert.Equal(c.GetProperty("human").GetString(), PartitionPaths.HumanString(transform, resultType, value));

        var spec = new PartitionSpec(0, [new PartitionField(1, 1000, "x_p", transform)]);
        var partition = new PartitionData([new PartitionValue(1000, "x_p", resultType, value)]);
        Assert.Equal(c.GetProperty("path").GetString(), PartitionPaths.ToPath(spec, partition));
    }

    [Theory]
    [MemberData(nameof(NameCases))]
    public void EscapedNamesAndSeveralFieldsMatchJava(int index)
    {
        var c = Case("names", index);
        var names = c.GetProperty("names").EnumerateArray().Select(n => n.GetString()!).ToList();
        var values = c.GetProperty("values").EnumerateArray().Select(v => v.ValueKind == JsonValueKind.Null ? null : v.GetString()).ToList();
        var spec = new PartitionSpec(0, names.Select((n, i) => new PartitionField(i + 1, 1000 + i, n, Transform.Identity)).ToList());
        var partition = new PartitionData(names.Select((n, i) => new PartitionValue(1000 + i, n, IcebergType.String, (object?)values[i])).ToList());
        Assert.Equal(c.GetProperty("path").GetString(), PartitionPaths.ToPath(spec, partition));
    }

    [Fact]
    public void TheVectorsCoverEverySection()
    {
        var root = Vectors().RootElement;
        Assert.Equal("1.12.0", root.GetProperty("iceberg_version").GetString());
        Assert.True(root.GetProperty("truncation").GetArrayLength() > 50);
        Assert.True(root.GetProperty("paths").GetArrayLength() > 200);
        Assert.True(root.GetProperty("names").GetArrayLength() >= 7);
    }

    private static EngineeredWood.Expressions.LiteralValue ParseJson(IcebergType type, string json)
    {
        // Java writes a NaN or an infinity as a string, which is no JSON single value.
        switch (json)
        {
            case "\"NaN\"":
                return type is FloatType ? EngineeredWood.Expressions.LiteralValue.Of(float.NaN) : EngineeredWood.Expressions.LiteralValue.Of(double.NaN);
            case "\"Infinity\"":
                return type is FloatType
                    ? EngineeredWood.Expressions.LiteralValue.Of(float.PositiveInfinity)
                    : EngineeredWood.Expressions.LiteralValue.Of(double.PositiveInfinity);
        }

        using var doc = JsonDocument.Parse(json);
        return SingleValueJson.Parse(type, doc.RootElement);
    }

    private static string FromCodePoints(JsonElement codePoints)
    {
        var sb = new StringBuilder();
        foreach (var cp in codePoints.EnumerateArray())
            sb.Append(char.ConvertFromUtf32(cp.GetInt32()));
        return sb.ToString();
    }

    private static byte[] Hex(string hex)
    {
        var bytes = new byte[hex.Length / 2];
        for (int i = 0; i < bytes.Length; i++)
            bytes[i] = byte.Parse(hex.Substring(2 * i, 2), NumberStyles.HexNumber, CultureInfo.InvariantCulture);
        return bytes;
    }

    private static string ToHex(byte[] bytes) => string.Concat(bytes.Select(b => b.ToString("x2", CultureInfo.InvariantCulture)));
}
