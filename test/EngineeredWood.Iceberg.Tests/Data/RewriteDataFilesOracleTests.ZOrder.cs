// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Data.Writing;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <para>The z-order strategy (#1163) against Iceberg Java 1.12 running in Spark.
/// <c>TestData/rewrite-data-files/ZOrderOracle.java</c> ran Java's z-order classes in a local Spark session:</para>
/// <list type="bullet">
/// <item><c>encode</c>: <c>SparkZOrderUDF</c>'s ordered bytes of each supported type's edge values, through Spark's
/// own casts and conversions. EW encodes the same values as Arrow arrays (<see cref="ZOrder.Encode(Apache.Arrow.IArrowArray, IcebergType, int, byte[])"/>).</item>
/// <item><c>interleave</c>: <c>ZOrderByteUtils.interleaveBits</c>.</item>
/// <item><c>zvalue</c>: whole rows' z-values, several columns at once, with and without <c>max-output-size</c>.</item>
/// <item><c>columns</c>: the runner's column checks. Where Java keeps a nested column or one of a type its UDF cannot
/// encode (and fails each group later), EW refuses it when planning.</item>
/// <item><c>options</c> and <c>mode</c>: the action's option checks, in Java's order, and the second-strategy
/// refusal.</item>
/// </list>
/// </summary>
public sealed partial class RewriteDataFilesOracleTests
{
    private static readonly Lazy<List<JsonElement>> ZOrderVectors = new(() => Load("zorder-vectors.json"));

    private static IEnumerable<JsonElement> ZOrderKind(string kind) =>
        ZOrderVectors.Value.Where(v => v.GetProperty("kind").GetString() == kind);

    [Fact]
    public void TheZOrderVectorsCoverEveryKind()
    {
        // Regenerate with ZOrderOracle.java if these change.
        Assert.Equal(176, ZOrderKind("encode").Count());
        Assert.Equal(17, ZOrderKind("interleave").Count());
        Assert.Equal(5, ZOrderKind("zvalue").Count());
        Assert.Equal(39, ZOrderKind("columns").Count());
        Assert.Equal(16, ZOrderKind("options").Count());
        Assert.Equal(3, ZOrderKind("mode").Count());
    }

    [Fact]
    public void EncodesEachValueAsJavaDoes()
    {
        foreach (var v in ZOrderKind("encode"))
        {
            string type = v.GetProperty("type").GetString()!;
            var (icebergType, array) = SingleValue(type, v.GetProperty("value"));
            int width = ZOrder.IsVariableLength(icebergType) ? v.GetProperty("varLength").GetInt32() : ZOrder.PrimitiveBytes;
            var bytes = new byte[width];
            ZOrder.Encode(array, icebergType, width, bytes);
            Assert.True(v.GetProperty("bytes").GetString() == Hex(bytes),
                $"{type} {v.GetProperty("value")} (var-length {width}): Java {v.GetProperty("bytes").GetString()}, EW {Hex(bytes)}");
        }
    }

    [Fact]
    public void InterleavesAsJavaDoes()
    {
        foreach (var v in ZOrderKind("interleave"))
        {
            var columns = v.GetProperty("columns").EnumerateArray().Select(c => Unhex(c.GetString()!)).ToArray();
            var output = new byte[v.GetProperty("size").GetInt32()];
            ZOrder.Interleave(columns, output);
            Assert.Equal(v.GetProperty("bytes").GetString(), Hex(output));
        }
    }

    [Fact]
    public void ZValuesOfRowsAreJavas()
    {
        foreach (var v in ZOrderKind("zvalue"))
        {
            var types = v.GetProperty("types").EnumerateArray().Select(t => t.GetString()!).ToList();
            var rows = v.GetProperty("rows").EnumerateArray().ToList();
            var fields = new List<NestedField>();
            var arrays = new List<IArrowArray>();
            for (int c = 0; c < types.Count; c++)
            {
                var values = rows.Select(r => r.GetProperty("values")[c]).ToList();
                var (type, array) = Column(types[c], values);
                fields.Add(new NestedField(c + 1, "c" + c, type, false));
                arrays.Add(array);
            }

            var schema = new Schema(0, fields);
            var arrowSchema = new Apache.Arrow.Schema(
                arrays.Select((a, i) => new Field("c" + i, a.Data.DataType, true)).ToList(), null);
            using var batch = new RecordBatch(arrowSchema, arrays, rows.Count);
            var zValue = new ZValue(schema, fields, v.GetProperty("varLength").GetInt32(), v.GetProperty("maxOutputSize").GetInt32());
            var keys = (FixedBytesKeys)zValue.Keys(batch);
            for (int r = 0; r < rows.Count; r++)
                Assert.Equal(rows[r].GetProperty("bytes").GetString(), Hex(keys.Value(r).ToArray()));
        }
    }

    [Fact]
    public void ChecksZOrderColumnsAsJavaDoes()
    {
        foreach (var v in ZOrderKind("columns"))
        {
            string scenario = $"{v.GetProperty("scenario").GetString()} (case sensitive: {v.GetProperty("caseSensitive").GetBoolean()})";
            var schema = IcebergJsonSerializer.Deserialize<Schema>(v.GetProperty("schema").GetRawText());
            var spec = IcebergJsonSerializer.Deserialize<PartitionSpec>(v.GetProperty("spec").GetRawText());
            var names = v.GetProperty("names").EnumerateArray().Select(n => n.GetString()!).ToList();
            bool caseSensitive = v.GetProperty("caseSensitive").GetBoolean();
            IReadOnlyList<NestedField> Resolve() => ZOrder.ResolveColumns(schema, spec, names, caseSensitive);

            if (v.TryGetProperty("error", out var error))
            {
                var e = Assert.Throws<ArgumentException>(Resolve);
                Assert.True(SameRefusal(error.GetString()!, e.Message), $"{scenario}: Java '{error.GetString()}', EW '{e.Message}'");
                continue;
            }

            var java = v.GetProperty("columns").EnumerateArray().Select(c => c.GetString()!).ToList();
            var top = schema.Fields.ToDictionary(f => f.Name, StringComparer.Ordinal);
            bool encodable = java.All(c => top.TryGetValue(c, out var f) && ZOrder.Supports(f.Type));
            if (encodable)
            {
                Assert.Equal(java, Resolve().Select(f => f.Name));
            }
            else
            {
                // Java keeps it and fails each group as it rewrites it; EW refuses it before writing anything.
                var e = Assert.Throws<ArgumentException>(Resolve);
                Assert.True(java.Any(c => e.Message.Contains($" {c} ") || e.Message.Contains($"'{c}'")), $"{scenario}: {e.Message}");
            }
        }
    }

    public static TheoryData<string> ZOrderOptionScenarios()
    {
        var data = new TheoryData<string>();
        foreach (var v in ZOrderKind("options"))
            data.Add(v.GetProperty("scenario").GetString()!);
        return data;
    }


    /// <summary>The same message, except that Java names two colliding fields in its hash map's order and EW in the
    /// schema's.</summary>
    private static bool SameRefusal(string java, string ew)
    {
        if (java == ew)
            return true;
        var collide = new System.Text.RegularExpressions.Regex("^Cannot build lower case index: (.+) and (.+) collide$");
        var (j, e) = (collide.Match(java), collide.Match(ew));
        return j.Success && e.Success && j.Groups[1].Value == e.Groups[2].Value && j.Groups[2].Value == e.Groups[1].Value;
    }
    [Theory]
    [MemberData(nameof(ZOrderOptionScenarios))]
    public async Task ChecksZOrderOptionsAsJavaDoes(string scenario)
    {
        var v = ZOrderKind("options").Single(o => o.GetProperty("scenario").GetString() == scenario);
        await CreateAsync(2, partitioned: false);
        await ApplyAsync(2, JsonDocument.Parse("""{"op": "append", "items": ["a:0:100:10"]}""").RootElement);
        var rewrite = WithStrategy(new RewriteDataFiles(_resolver), v.GetProperty("strategy").GetString()!);
        foreach (var option in v.GetProperty("options").EnumerateObject())
            Set(rewrite, option.Name, option.Value.GetString()!);

        if (v.TryGetProperty("error", out var error))
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(() => rewrite.PlanAsync(_catalog, _id));
            Assert.Equal(error.GetString(), e.Message);
        }
        else
        {
            var plan = await rewrite.PlanAsync(_catalog, _id);
            Assert.Equal(v.GetProperty("groups").GetInt32(), plan.Groups.Count);
        }
    }

    [Fact]
    public void RefusesASecondStrategyAsJavaDoes()
    {
        foreach (var v in ZOrderKind("mode"))
        {
            var rewrite = WithStrategy(new RewriteDataFiles(_resolver), v.GetProperty("first").GetString()!);
            var e = Assert.Throws<ArgumentException>(() => WithStrategy(rewrite, v.GetProperty("second").GetString()!));
            Assert.Equal(v.GetProperty("error").GetString(), e.Message);
        }
    }

    private static RewriteDataFiles WithStrategy(RewriteDataFiles rewrite, string strategy) => strategy switch
    {
        "zorder" => rewrite.ZOrder("id"),
        "sort" => rewrite.Sort(new SortOrder(1, [new SortField(1, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)])),
        _ => rewrite,
    };

    // ── Arrow arrays of the oracle's values ──

    private static (IcebergType Type, IArrowArray Array) SingleValue(string type, JsonElement value) => Column(type, [value]);

    /// <summary>A column of <paramref name="type"/> (the oracle's name for an Iceberg type) holding
    /// <paramref name="values"/> as the oracle writes them.</summary>
    private static (IcebergType Type, IArrowArray Array) Column(string type, IReadOnlyList<JsonElement> values)
    {
        bool Null(int i) => values[i].ValueKind == JsonValueKind.Null;
        long Long(int i) => values[i].GetInt64();
        switch (type)
        {
            case "int":
            {
                var b = new Int32Array.Builder();
                for (int i = 0; i < values.Count; i++) { if (Null(i)) b.AppendNull(); else b.Append((int)Long(i)); }
                return (IcebergType.Int, b.Build());
            }
            case "long":
            {
                var b = new Int64Array.Builder();
                for (int i = 0; i < values.Count; i++) { if (Null(i)) b.AppendNull(); else b.Append(Long(i)); }
                return (IcebergType.Long, b.Build());
            }
            case "float":
            {
                var b = new FloatArray.Builder();
                for (int i = 0; i < values.Count; i++)
                {
                    if (Null(i)) b.AppendNull();
                    else b.Append(BitConverterCompat.Int32BitsToSingle(int.Parse(values[i].GetString()!, NumberStyles.HexNumber, CultureInfo.InvariantCulture)));
                }
                return (IcebergType.Float, b.Build());
            }
            case "double":
            {
                var b = new DoubleArray.Builder();
                for (int i = 0; i < values.Count; i++)
                {
                    if (Null(i)) b.AppendNull();
                    else b.Append(BitConverter.Int64BitsToDouble(long.Parse(values[i].GetString()!, NumberStyles.HexNumber, CultureInfo.InvariantCulture)));
                }
                return (IcebergType.Double, b.Build());
            }
            case "boolean":
            {
                var b = new BooleanArray.Builder();
                for (int i = 0; i < values.Count; i++) { if (Null(i)) b.AppendNull(); else b.Append(values[i].GetBoolean()); }
                return (IcebergType.Boolean, b.Build());
            }
            case "date":
                return (IcebergType.Date, new Date32Array(FixedWidth(Date32Type.Default, values.Select(v => v.ValueKind == JsonValueKind.Null ? (int?)null : (int)v.GetInt64()).ToList())));
            case "timestamp":
                return (IcebergType.Timestamp, new TimestampArray(FixedWidth(new Apache.Arrow.Types.TimestampType(TimeUnit.Microsecond, (string?)null), Longs(values))));
            case "timestamptz":
                return (IcebergType.Timestamptz, new TimestampArray(FixedWidth(new Apache.Arrow.Types.TimestampType(TimeUnit.Microsecond, "UTC"), Longs(values))));
            case "string":
            {
                var b = new StringArray.Builder();
                for (int i = 0; i < values.Count; i++) { if (Null(i)) b.AppendNull(); else b.Append(values[i].GetString()); }
                return (IcebergType.String, b.Build());
            }
            case "binary":
            {
                var b = new BinaryArray.Builder();
                for (int i = 0; i < values.Count; i++) { if (Null(i)) b.AppendNull(); else b.Append(Unhex(values[i].GetString()!).AsSpan()); }
                return (IcebergType.Binary, b.Build());
            }
            case "uuid":
                return (IcebergType.Uuid, FixedBinary(16, values.Select(v => v.ValueKind == JsonValueKind.Null ? null : Unhex(v.GetString()!.Replace("-", ""))).ToList()));
            case "fixed[4]":
                return (new FixedType(4), FixedBinary(4, values.Select(v => v.ValueKind == JsonValueKind.Null ? null : Unhex(v.GetString()!)).ToList()));
            default:
                throw new ArgumentException(type);
        }
    }

    private static List<long?> Longs(IReadOnlyList<JsonElement> values) =>
        values.Select(v => v.ValueKind == JsonValueKind.Null ? (long?)null : v.GetInt64()).ToList();

    private static ArrayData FixedWidth<T>(IArrowType type, IReadOnlyList<T?> values) where T : struct
    {
        var data = new ArrowBuffer.Builder<T>();
        var validity = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        foreach (var value in values)
        {
            data.Append(value ?? default);
            validity.Append(value.HasValue);
            nulls += value.HasValue ? 0 : 1;
        }
        return new ArrayData(type, values.Count, nulls, 0, [validity.Build(), data.Build()]);
    }

    private static FixedSizeBinaryArray FixedBinary(int width, IReadOnlyList<byte[]?> values)
    {
        var data = new byte[width * values.Count];
        var validity = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int i = 0; i < values.Count; i++)
        {
            values[i]?.CopyTo(data, i * width);
            validity.Append(values[i] is not null);
            nulls += values[i] is null ? 1 : 0;
        }
        return new FixedSizeBinaryArray(new ArrayData(
            new FixedSizeBinaryType(width), values.Count, nulls, 0, [validity.Build(), new ArrowBuffer(data)]));
    }

    private static string Hex(byte[] bytes) =>
        string.Concat(bytes.Select(b => b.ToString("x2", CultureInfo.InvariantCulture)));

    private static byte[] Unhex(string hex) => Enumerable.Range(0, hex.Length / 2)
        .Select(i => byte.Parse(hex.Substring(2 * i, 2), NumberStyles.HexNumber, CultureInfo.InvariantCulture)).ToArray();

    private static class BitConverterCompat
    {
        public static float Int32BitsToSingle(int bits) => BitConverter.ToSingle(BitConverter.GetBytes(bits), 0);
    }
}
