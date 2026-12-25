// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

using System.Buffers.Binary;
using System.Numerics;
using Apache.Arrow.Scalars.Variant;
using EngineeredWood.Expressions;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;

/// <summary>The pieces of the conversion that need no table: bounds, partition values, the schema.</summary>
public class ConversionUnitTests
{
    // ── Bounds ──

    private static long Micros(byte[]? bytes) => BinaryPrimitives.ReadInt64LittleEndian(Assert.IsType<byte[]>(bytes));

    private static long MicrosOf(DateTimeOffset ts) => (ts.UtcTicks - new DateTimeOffset(1970, 1, 1, 0, 0, 0, TimeSpan.Zero).UtcTicks) / 10;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ATimestampMaximum_OnAMillisecond_IsRaisedTo999Microseconds(bool withZone)
    {
        var type = withZone ? Ice.IcebergType.Timestamptz : Ice.IcebergType.Timestamp;
        var ts = new DateTimeOffset(2024, 1, 2, 3, 4, 5, 123, TimeSpan.Zero);

        Assert.Equal(MicrosOf(ts) + 999, Micros(IcebergDataFileConversion.Bound(type, LiteralValue.Of(ts), upper: true)));
        Assert.Equal(MicrosOf(ts), Micros(IcebergDataFileConversion.Bound(type, LiteralValue.Of(ts), upper: false)));
    }

    [Fact]
    public void ATimestampMaximum_WithMicrosecondsOfItsOwn_WasNotTruncated_AndIsKept()
    {
        var ts = new DateTimeOffset(2024, 1, 2, 3, 4, 5, 123, TimeSpan.Zero).AddTicks(4560);
        Assert.Equal(MicrosOf(ts),
            Micros(IcebergDataFileConversion.Bound(Ice.IcebergType.Timestamptz, LiteralValue.Of(ts), upper: true)));
    }

    [Fact]
    public void ATimestampMaximum_InTheLastMillisecond_IsRaisedWithinRange()
    {
        var last = new DateTimeOffset(DateTimeOffset.MaxValue.UtcTicks - DateTimeOffset.MaxValue.UtcTicks % 10_000, TimeSpan.Zero);
        Assert.Equal(MicrosOf(DateTimeOffset.MaxValue),
            Micros(IcebergDataFileConversion.Bound(Ice.IcebergType.Timestamptz, LiteralValue.Of(last), upper: true)));
    }

    [Fact]
    public void ANaNBound_IsDropped()
    {
        Assert.Null(IcebergDataFileConversion.Bound(Ice.IcebergType.Double, LiteralValue.Of(double.NaN), upper: true));
        Assert.Null(IcebergDataFileConversion.Bound(Ice.IcebergType.Float, LiteralValue.Of(float.NaN), upper: false));
    }

    [Fact]
    public void AZeroBound_IsWidenedToCoverBothZeros()
    {
        // Iceberg orders -0.0 below +0.0; Delta's statistics do not tell them apart.
        long Bits(byte[]? b) => BinaryPrimitives.ReadInt64LittleEndian(Assert.IsType<byte[]>(b));
        Assert.Equal(BitConverter.DoubleToInt64Bits(-0d),
            Bits(IcebergDataFileConversion.Bound(Ice.IcebergType.Double, LiteralValue.Of(0d), upper: false)));
        Assert.Equal(BitConverter.DoubleToInt64Bits(0d),
            Bits(IcebergDataFileConversion.Bound(Ice.IcebergType.Double, LiteralValue.Of(-0d), upper: true)));

        int FBits(byte[]? b) => BinaryPrimitives.ReadInt32LittleEndian(Assert.IsType<byte[]>(b));
        Assert.Equal(BitConverter.ToInt32(BitConverter.GetBytes(-0f), 0),
            FBits(IcebergDataFileConversion.Bound(Ice.IcebergType.Float, LiteralValue.Of(0f), upper: false)));
    }

    [Fact]
    public void ALongBound_IsWritten_WhichDeltaSparkLeavesOut()
    {
        var bytes = IcebergDataFileConversion.Bound(Ice.IcebergType.Long, LiteralValue.Of(long.MinValue), upper: false);
        Assert.Equal(long.MinValue, BinaryPrimitives.ReadInt64LittleEndian(Assert.IsType<byte[]>(bytes)));
    }

    [Fact]
    public void AStringBound_PassesThrough()
    {
        // delta-spark's truncated maximum ends in U+10FFFF (or U+007F): already above every string with its prefix.
        string max = "abc\U0010FFFF";
        Assert.Equal(System.Text.Encoding.UTF8.GetBytes(max),
            IcebergDataFileConversion.Bound(Ice.IcebergType.String, LiteralValue.Of(max), upper: true));
    }

    [Fact]
    public void ABound_ItsTypeCannotHold_IsLeftOut()
    {
        Assert.Null(IcebergDataFileConversion.Bound(
            Ice.IcebergType.Decimal(3, 2), LiteralValue.HighPrecisionDecimalOf(123456, 2), upper: true));
        Assert.Null(IcebergDataFileConversion.Bound(Ice.IcebergType.String, LiteralValue.Of("a\uD800"), upper: true));
        Assert.Null(IcebergDataFileConversion.Bound(Ice.IcebergType.Binary, LiteralValue.Of(new byte[] { 1 }), upper: true));
    }

    // ── Partition values ──

    private static IcebergSchemaConversion.Column Column(Ice.IcebergType type, string deltaType) =>
        new(1, "p", "col-p", type, deltaType);

    [Fact]
    public void PartitionValues_TakeIcebergsPhysicalForm()
    {
        Assert.Equal(19724, IcebergDataFileConversion.PartitionValue("2024-01-02", Column(Ice.IcebergType.Date, "date"), "f"));
        var ts = new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero).AddTicks(1_234_560);
        Assert.Equal(MicrosOf(ts), IcebergDataFileConversion.PartitionValue(
            "2024-01-02 03:04:05.123456", Column(Ice.IcebergType.Timestamptz, "timestamp"), "f"));
        Assert.Equal(new BigInteger(150), IcebergDataFileConversion.PartitionValue(
            "1.50", Column(Ice.IcebergType.Decimal(5, 2), "decimal(5,2)"), "f"));
        Assert.Equal(-7, IcebergDataFileConversion.PartitionValue("-7", Column(Ice.IcebergType.Int, "short"), "f"));
        Assert.Equal(7L, IcebergDataFileConversion.PartitionValue("7", Column(Ice.IcebergType.Long, "long"), "f"));
        Assert.Equal("x y", IcebergDataFileConversion.PartitionValue("x y", Column(Ice.IcebergType.String, "string"), "f"));
        Assert.Equal(true, IcebergDataFileConversion.PartitionValue("true", Column(Ice.IcebergType.Boolean, "boolean"), "f"));
        Assert.Equal(new byte[] { 0x61, 0xC3, 0xA9 },
            IcebergDataFileConversion.PartitionValue("a\u00e9", Column(Ice.IcebergType.Binary, "binary"), "f"));
    }

    [Fact]
    public void ANullPartitionValue_IsNull_SpelledEitherWay()
    {
        Assert.Null(IcebergDataFileConversion.PartitionValue(null, Column(Ice.IcebergType.Long, "long"), "f"));
        Assert.Null(IcebergDataFileConversion.PartitionValue("", Column(Ice.IcebergType.Long, "long"), "f"));
        Assert.Null(IcebergDataFileConversion.PartitionValue("", Column(Ice.IcebergType.String, "string"), "f"));
    }

    [Fact]
    public void TheHiveDefaultPartition_IsNull_ExceptForAString()
    {
        const string hive = "__HIVE_DEFAULT_PARTITION__";
        Assert.Null(IcebergDataFileConversion.PartitionValue(hive, Column(Ice.IcebergType.Long, "long"), "f"));
        Assert.Null(IcebergDataFileConversion.PartitionValue(hive, Column(Ice.IcebergType.Date, "date"), "f"));
        Assert.Equal(hive, IcebergDataFileConversion.PartitionValue(hive, Column(Ice.IcebergType.String, "string"), "f"));
    }

    [Theory]
    [InlineData("col-p", "col-q")] // the spec: physical names
    [InlineData("p", "q")]         // engineered-wood commits before 2026-07: logical names
    public async Task PartitionValues_AreFound_KeyedEitherWay(string pKey, string qKey)
    {
        var schema = IcebergSchemaConversion.Convert(
            new Delta.StructType { Fields = [Field("p", P("long"), 1), Field("q", P("string"), 2)] },
            Delta.ColumnMappingMode.Name, formatVersion: 2);
        var spec = new Ice.PartitionSpec(0,
        [
            new Ice.PartitionField(1, 1000, "p", Ice.Transform.Identity),
            new Ice.PartitionField(2, 1001, "q", Ice.Transform.Identity),
        ]);
        var add = new EngineeredWood.DeltaLake.Actions.AddFile
        {
            Path = "f.parquet",
            PartitionValues = new Dictionary<string, string> { [pKey] = "7", [qKey] = "x" },
            Size = 1,
            ModificationTime = 0,
            DataChange = true,
            Stats = """{"numRecords":1}""",
        };

        var file = await IcebergDataFileConversion.ConvertAsync(
            add, "s3://b/t/f.parquet", schema, spec, ["p", "q"], new EngineeredWood.IO.StorageResolver(), default);

        Assert.Equal(new object?[] { 7L, "x" }, file.Partition!.Values.Select(v => v.Value));
    }

    [Fact]
    public void APartitionValue_ThatIsNotOfItsType_IsRefused()
    {
        Assert.Throws<FormatException>(() =>
            IcebergDataFileConversion.PartitionValue("x", Column(Ice.IcebergType.Long, "long"), "f"));
    }

    // ── Locations ──

    [Theory]
    [InlineData("x%20y.parquet", "s3://b/t/x y.parquet")]
    [InlineData("d=a%25b/x.parquet", "s3://b/t/d=a%b/x.parquet")]
    [InlineData("s3://b/t/x%20y.parquet", "s3://b/t/x y.parquet")]
    [InlineData("s3://b/t/a%25b.parquet", "s3://b/t/a%b.parquet")]
    [InlineData("s3://other/src/x%20y.parquet", "s3://other/src/x y.parquet")]
    public void DataFileLocations_AreDecoded(string deltaPath, string expected)
    {
        Assert.Equal(expected, IcebergUniversalFormatConverter.DataFileLocation(
            EngineeredWood.IO.StorageLocation.Parse("s3://b/t"), deltaPath));
    }

    [Fact]
    public void ALocalAbsolutePath_IsDecoded_InTheTablesSpelling()
    {
        string root = Path.Combine(Path.GetTempPath(), "uniform-paths");
        var table = EngineeredWood.IO.StorageLocation.Parse(root);
        string uri = new Uri(Path.Combine(root, "x y%.parquet")).AbsoluteUri;
        Assert.Contains("%20", uri);
        Assert.Equal(table.Combine("x y%.parquet").ToString(), IcebergUniversalFormatConverter.DataFileLocation(table, uri));
    }

    // ── Properties ──

    [Fact]
    public void AVersionWithoutACommitTime_DropsThePreviousOne()
    {
        var current = new Dictionary<string, string> { ["delta-version"] = "1", ["delta-timestamp"] = "1000" };
        var updates = new List<Ice.TableUpdate>();
        IcebergUniversalFormatConverter.AddPropertyUpdates(current, new Dictionary<string, string> { ["delta-version"] = "2" }, updates);

        Assert.Equal(2, updates.Count);
        Assert.Equal("2", Assert.IsType<Ice.TableUpdate.SetProperties>(updates[0]).Updates["delta-version"]);
        Assert.Equal(["delta-timestamp"], Assert.IsType<Ice.TableUpdate.RemoveProperties>(updates[1]).Removals);

        updates.Clear();
        IcebergUniversalFormatConverter.AddPropertyUpdates(current, current, updates);
        Assert.Empty(updates);
    }

    // ── The schema ──

    private static Delta.StructField Field(
        string name, Delta.DeltaDataType type, int id, bool nullable = true, string? nestedIds = null, string? comment = null)
    {
        var metadata = new Dictionary<string, string>
        {
            [Delta.ColumnMapping.FieldIdKey] = id.ToString(System.Globalization.CultureInfo.InvariantCulture),
            [Delta.ColumnMapping.PhysicalNameKey] = "col-" + name,
        };
        if (nestedIds is not null)
            metadata[Delta.ColumnMapping.NestedIdsKey] = nestedIds;
        if (comment is not null)
            metadata["comment"] = comment;
        return new Delta.StructField { Name = name, Type = type, Nullable = nullable, Metadata = metadata };
    }

    private static Delta.PrimitiveType P(string name) => new() { TypeName = name };

    [Fact]
    public void TheSchema_TakesTheColumnMappingIds_AndDeltaSparksTypes()
    {
        var schema = new Delta.StructType
        {
            Fields =
            [
                Field("b", P("byte"), 1, nullable: false, comment: "a byte"),
                Field("s", P("short"), 2),
                Field("ts", P("timestamp"), 3),
                Field("ntz", P("timestamp_ntz"), 4),
                Field("d", P("decimal(10,3)"), 5),
                Field("st", new Delta.StructType { Fields = [Field("x", P("long"), 7)] }, 6),
                Field("l", new Delta.ArrayType { ElementType = P("string"), ContainsNull = false }, 8,
                    nestedIds: """{"col-l.element": 9}"""),
                Field("m", new Delta.MapType
                {
                    KeyType = P("string"),
                    ValueType = new Delta.ArrayType { ElementType = P("integer"), ContainsNull = true },
                    ValueContainsNull = true,
                }, 10, nestedIds: """{"col-m.key": 11, "col-m.value": 12, "col-m.value.element": 13}"""),
            ],
        };

        var converted = IcebergSchemaConversion.Convert(schema, Delta.ColumnMappingMode.Name, formatVersion: 2);

        Assert.Equal(
            new Ice.NestedField(1, "b", Ice.IcebergType.Int, true, "a byte"), converted.Fields[0]);
        Assert.Equal(Ice.IcebergType.Int, converted.Fields[1].Type);
        Assert.Equal(Ice.IcebergType.Timestamptz, converted.Fields[2].Type);
        Assert.Equal(Ice.IcebergType.Timestamp, converted.Fields[3].Type);
        Assert.Equal(Ice.IcebergType.Decimal(10, 3), converted.Fields[4].Type);
        var st = Assert.IsType<Ice.StructType>(converted.Fields[5].Type);
        Assert.Equal(7, Assert.Single(st.Fields).Id);
        var list = Assert.IsType<Ice.ListType>(converted.Fields[6].Type);
        Assert.Equal((9, true), (list.ElementId, list.ElementRequired));
        var map = Assert.IsType<Ice.MapType>(converted.Fields[7].Type);
        Assert.Equal((11, 12, false), (map.KeyId, map.ValueId, map.ValueRequired));
        Assert.Equal(13, Assert.IsType<Ice.ListType>(map.ValueType).ElementId);

        // Statistics are keyed by physical path; nothing under a list or map has any.
        Assert.True(converted.TryGetByPhysicalPath("col-st.col-x", out var x));
        Assert.Equal(7, x.Id);
        Assert.False(converted.TryGetByPhysicalPath("col-l", out _));
        Assert.True(converted.TryGetTopLevel("b", out var b));
        Assert.Equal("col-b", b.PhysicalName);
    }

    [Fact]
    public void TheNameMapping_NamesEveryField_ByItsLogicalAndPhysicalNames()
    {
        var schema = new Delta.StructType
        {
            Fields =
            [
                Field("a", P("long"), 1),
                Field("l", new Delta.ArrayType
                {
                    ElementType = new Delta.StructType { Fields = [Field("x", P("long"), 4)] },
                    ContainsNull = true,
                }, 2, nestedIds: """{"col-l.element": 3}"""),
            ],
        };

        var json = IcebergSchemaConversion.Convert(schema, Delta.ColumnMappingMode.Name, formatVersion: 2).NameMappingJson;

        Assert.Equal(
            """[{"names":["a","col-a"],"field-id":1},{"names":["l","col-l"],"field-id":2,"fields":[{"names":["element"],"field-id":3,"fields":[{"names":["x","col-x"],"field-id":4}]}]}]""",
            json);
    }

    [Fact]
    public void TheNameMapping_LeavesOutALogicalName_ThatIsAnotherFieldsPhysicalName()
    {
        // Renames that swap names: logical a is physical b, and logical b is physical a. A file without ids holds
        // columns a and b by their physical names, so each name maps only to the field whose column it is.
        static Delta.StructField Renamed(string name, string physical, int id) => new()
        {
            Name = name,
            Type = P("long"),
            Nullable = true,
            Metadata = new Dictionary<string, string>
            {
                [Delta.ColumnMapping.FieldIdKey] = id.ToString(System.Globalization.CultureInfo.InvariantCulture),
                [Delta.ColumnMapping.PhysicalNameKey] = physical,
            },
        };
        var schema = new Delta.StructType { Fields = [Renamed("a", "b", 1), Renamed("b", "a", 2), Renamed("c", "c", 3)] };

        var json = IcebergSchemaConversion.Convert(schema, Delta.ColumnMappingMode.Name, formatVersion: 2).NameMappingJson;

        Assert.Equal("""[{"names":["b"],"field-id":1},{"names":["a"],"field-id":2},{"names":["c"],"field-id":3}]""", json);
    }

    [Fact]
    public void AColumnWithoutAnId_OrANestedId_IsRefused()
    {
        var noId = new Delta.StructType { Fields = [new Delta.StructField { Name = "a", Type = P("long"), Nullable = true }] };
        Assert.Throws<NotSupportedException>(() => IcebergSchemaConversion.Convert(noId, Delta.ColumnMappingMode.Name, formatVersion: 2));

        var noNested = new Delta.StructType
        {
            Fields = [Field("l", new Delta.ArrayType { ElementType = P("long"), ContainsNull = true }, 1)],
        };
        Assert.Throws<NotSupportedException>(() => IcebergSchemaConversion.Convert(noNested, Delta.ColumnMappingMode.Name, formatVersion: 2));
    }

    [Theory]
    [InlineData("void")]
    [InlineData("variant")]
    [InlineData("interval")]
    public void ATypeIcebergV2CannotHold_IsRefused(string type)
    {
        var schema = new Delta.StructType { Fields = [Field("a", P(type), 1)] };
        Assert.Throws<NotSupportedException>(() => IcebergSchemaConversion.Convert(schema, Delta.ColumnMappingMode.Name, formatVersion: 2));
    }

    [Fact]
    public void AVariant_IsAnIcebergVariant_AtAnyDepth_FromFormatVersion3()
    {
        var schema = new Delta.StructType
        {
            Fields =
            [
                Field("v", P("variant"), 1),
                Field("st", new Delta.StructType { Fields = [Field("x", P("variant"), 3)] }, 2),
                Field("l", new Delta.ArrayType { ElementType = P("variant"), ContainsNull = true }, 4,
                    nestedIds: """{"col-l.element": 5}"""),
            ],
        };
        var fields = IcebergSchemaConversion.Convert(schema, Delta.ColumnMappingMode.Name, formatVersion: 3).Fields;
        Assert.Equal(Ice.IcebergType.Variant, fields[0].Type);
        Assert.Equal(Ice.IcebergType.Variant, Assert.IsType<Ice.StructType>(fields[1].Type).Fields[0].Type);
        Assert.Equal(Ice.IcebergType.Variant, Assert.IsType<Ice.ListType>(fields[2].Type).ElementType);
    }

    // ── Variant bounds ──

    private static async Task<(Dictionary<string, byte[]>? Lower, Dictionary<string, byte[]>? Upper)> VariantBoundsAsync(
        string min, string max)
    {
        var schema = IcebergSchemaConversion.Convert(
            new Delta.StructType { Fields = [Field("v", P("variant"), 1)] }, Delta.ColumnMappingMode.Name, formatVersion: 3);
        var add = new EngineeredWood.DeltaLake.Actions.AddFile
        {
            Path = "f.parquet",
            PartitionValues = new Dictionary<string, string>(),
            Size = 1,
            ModificationTime = 0,
            DataChange = true,
            Stats = System.Text.Json.JsonSerializer.Serialize(new Dictionary<string, object>
            {
                ["numRecords"] = 1,
                ["minValues"] = new Dictionary<string, string> { ["col-v"] = min },
                ["maxValues"] = new Dictionary<string, string> { ["col-v"] = max },
            }),
        };
        var file = await IcebergDataFileConversion.ConvertAsync(
            add, "file:/t/f.parquet", schema, Ice.PartitionSpec.Unpartitioned, [], new EngineeredWood.IO.StorageResolver(), default);

        static Dictionary<string, byte[]>? Paths(IReadOnlyDictionary<int, byte[]>? bounds)
        {
            if (bounds is null)
                return null;
            Assert.True(Ice.Values.VariantBounds.TryGetBounds(bounds[1], out var paths));
            return paths.ToDictionary(p => p.Key, p => p.Value.Encoded);
        }
        return (Paths(file.LowerBounds), Paths(file.UpperBounds));
    }

    private static string DeltaBound(params (string Path, VariantValue Value)[] paths)
    {
        var (metadata, value) = new VariantBuilder().Encode(
            VariantValue.FromObject(paths.ToDictionary(p => p.Path, p => p.Value)));
        return VariantStatsEncoding.Encode(metadata, value);
    }

    [Fact]
    public async Task AVariantsDeltaBounds_KeepTheirTypes_CoverBothZeros_AndDropNaN()
    {
        var (lower, upper) = await VariantBoundsAsync(
            DeltaBound(("$['i']", VariantValue.FromInt8(1)), ("$['d']", VariantValue.FromDouble(0d)),
                ("$['f']", VariantValue.FromFloat(-1f)), ("$['m']", VariantValue.FromDecimal4(1.50m))),
            DeltaBound(("$['i']", VariantValue.FromInt8(9)), ("$['d']", VariantValue.FromDouble(-0d)),
                ("$['f']", VariantValue.FromFloat(float.NaN)), ("$['m']", VariantValue.FromDecimal4(2.50m))));

        Assert.Equal(Ice.Values.VariantBounds.EncodeInteger(Ice.Values.VariantBounds.Int8, 1), lower!["$['i']"]);
        Assert.Equal(Ice.Values.VariantBounds.EncodeInteger(Ice.Values.VariantBounds.Int8, 9), upper!["$['i']"]);
        Assert.Equal(Ice.Values.VariantBounds.EncodeDouble(-0d), lower["$['d']"]);
        Assert.Equal(Ice.Values.VariantBounds.EncodeDouble(0d), upper["$['d']"]);
        Assert.Equal(Ice.Values.VariantBounds.EncodeDecimal(Ice.Values.VariantBounds.Decimal4, 250, 2), upper["$['m']"]);
        Assert.True(lower.ContainsKey("$['f']"));
        Assert.False(upper.ContainsKey("$['f']"));
    }

    [Theory]
    [InlineData("not z85")]
    [InlineData("0rr9300000")] // delta-spark's empty object, with limitPerVariant at its default of 0
    public async Task AVariantBoundWithNoPaths_OrThatIsNotOne_IsLeftOut(string bound)
    {
        var (lower, upper) = await VariantBoundsAsync(bound, bound);
        Assert.Null(lower);
        Assert.Null(upper);
    }
}
