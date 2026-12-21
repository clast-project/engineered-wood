// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data.Writing;
using EngineeredWood.Iceberg.Values;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;
using ParquetLogicalType = EngineeredWood.Parquet.Metadata.LogicalType;

namespace EngineeredWood.Iceberg.Tests.Writing;

/// <summary>
/// A variant column's metrics from hand-built footers, for the cases Java 1.12's <c>MetricsVariantVisitor</c> decides
/// and the Spark corpus does not reach (#1240). The corpus check is
/// <see cref="SparkWriterMetricsCorpusTests.VariantMetricsFromSparksFooterAreSparks"/>.
/// </summary>
public class VariantFileMetricsTests
{
    private const int VariantId = 2;

    // ── Schema ──

    private static List<SchemaElement> Group(string name, FieldRepetitionType repetition, IReadOnlyList<List<SchemaElement>> children,
        int? fieldId = null, ParquetLogicalType? logical = null, ConvertedType? converted = null)
    {
        var list = new List<SchemaElement>
        {
            new() { Name = name, RepetitionType = repetition, NumChildren = children.Count, FieldId = fieldId, LogicalType = logical, ConvertedType = converted },
        };
        foreach (var child in children)
            list.AddRange(child);
        return list;
    }

    private static List<SchemaElement> Leaf(string name, PhysicalType type, ParquetLogicalType? logical = null,
        FieldRepetitionType repetition = FieldRepetitionType.Optional, int? length = null) =>
        [new() { Name = name, Type = type, RepetitionType = repetition, LogicalType = logical, TypeLength = length }];

    private static List<SchemaElement> Metadata() => Leaf("metadata", PhysicalType.ByteArray, repetition: FieldRepetitionType.Required);

    private static List<SchemaElement> Residual() => Leaf("value", PhysicalType.ByteArray);

    /// <summary>A shredded object field: its residual and its typed leaf.</summary>
    private static List<SchemaElement> Field(string name, List<SchemaElement> typed, bool residual = true) =>
        Group(name, FieldRepetitionType.Required, residual ? [Residual(), typed] : [typed]);

    private static List<SchemaElement> Typed(PhysicalType type, ParquetLogicalType? logical = null, int? length = null) =>
        Leaf("typed_value", type, logical, length: length);

    private static List<SchemaElement> Variant(params List<SchemaElement>[] valueAndTyped) =>
        Group("v", FieldRepetitionType.Optional, [Metadata(), .. valueAndTyped], VariantId, new ParquetLogicalType.VariantType());

    private static List<SchemaElement> Object(params List<SchemaElement>[] fields) =>
        Group("typed_value", FieldRepetitionType.Optional, fields);

    // ── Statistics ──

    private static Statistics Stats(long? nulls, byte[]? min = null, byte[]? max = null, long? nans = null) =>
        new() { NullCount = nulls, MinValue = min, MaxValue = max, NanCount = nans };

    private static byte[] I32(int v)
    {
        var b = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(b, v);
        return b;
    }

    private static byte[] F64(double v)
    {
        var b = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(b, BitConverter.DoubleToInt64Bits(v));
        return b;
    }

    private static byte[] Utf8(string s) => System.Text.Encoding.UTF8.GetBytes(s);

    private static readonly byte[] SomeMetadata = [0x01, 0x00, 0x00];

    /// <summary>The metadata column's statistics for <paramref name="rows"/> rows, <paramref name="nulls"/> of them null.</summary>
    private static Statistics MetadataStats(long nulls) => Stats(nulls, SomeMetadata, SomeMetadata);

    /// <summary>A residual's statistics, null in every row.</summary>
    private static Statistics AllNull(long rows) => Stats(rows);

    private static FileMetaData Footer(List<SchemaElement> variant, long rows, params Statistics?[][] rowGroups)
    {
        var schema = Group("schema", FieldRepetitionType.Required,
            [Leaf("id", PhysicalType.Int64), variant]);
        schema[0] = new SchemaElement { Name = "schema", NumChildren = 2 };
        return new FileMetaData
        {
            Version = 2,
            Schema = schema,
            NumRows = rows * rowGroups.Length,
            RowGroups = rowGroups.Select(stats => new RowGroup
            {
                NumRows = rows,
                TotalByteSize = 0,
                Columns = new[] { Stats(0) }.Concat(stats).Select(s => new ColumnChunk
                {
                    FileOffset = 0,
                    MetaData = new ColumnMetaData
                    {
                        Type = PhysicalType.ByteArray,
                        Encodings = [],
                        PathInSchema = [],
                        Codec = EngineeredWood.Compression.CompressionCodec.Uncompressed,
                        NumValues = rows,
                        TotalUncompressedSize = 0,
                        TotalCompressedSize = 0,
                        DataPageOffset = 0,
                        Statistics = s,
                    },
                }).ToList(),
            }).ToList(),
        };
    }

    private static VariantColumnMetrics Compute(FileMetaData footer, int boundLength = 16) =>
        VariantFileMetrics.Compute(footer, VariantId, boundLength)!;

    private static LiteralValue? Bound(byte[]? bounds, string path, string type) =>
        bounds is not null && VariantBounds.TryGetBound(bounds, path, out var bound) ? bound.ToLiteral(type) : null;

    private static List<SchemaElement> Int8Field(string name, bool residual = true) =>
        Field(name, Typed(PhysicalType.Int32, new ParquetLogicalType.IntType(8, true)), residual);

    // ── Cases ──

    [Fact]
    public void AShreddedFieldWithANullResidualIsBounded()
    {
        var footer = Footer(Variant(Residual(), Object(Int8Field("a"))), 10,
            [MetadataStats(1), AllNull(10), AllNull(10), Stats(3, I32(-4), I32(9))]);
        var m = Compute(footer);
        Assert.Equal(10, m.ValueCount);
        Assert.Equal(1, m.NullCount);
        Assert.Equal(LiteralValue.Of(-4), Bound(m.Lower, "$['a']", "int"));
        Assert.Equal(LiteralValue.Of(9), Bound(m.Upper, "$['a']", "int"));
        Assert.True(VariantBounds.TryGetBound(m.Lower!, "$['a']", out var b));
        Assert.Equal(VariantBoundKind.Int8, b.Kind);
    }

    [Fact]
    public void AMixedTypeFieldIsNotBoundedButItsSiblingIs()
    {
        var footer = Footer(Variant(Residual(), Object(Int8Field("a"), Int8Field("b"))), 10,
            [MetadataStats(0), AllNull(10), Stats(9, [0x0C, 0x01], [0x0C, 0x01]), Stats(1, I32(1), I32(2)), AllNull(10), Stats(0, I32(5), I32(6))]);
        var m = Compute(footer);
        Assert.Null(Bound(m.Lower, "$['a']", "int"));
        Assert.Equal(LiteralValue.Of(5), Bound(m.Lower, "$['b']", "int"));
    }

    [Fact]
    public void AResidualOfOnlyVariantNullsCountsAsNull()
    {
        var footer = Footer(Variant(Residual(), Object(Int8Field("a"))), 10,
            [MetadataStats(0), AllNull(10), Stats(0, [0x00], [0x00]), Stats(0, I32(1), I32(2))]);
        Assert.Equal(LiteralValue.Of(2), Bound(Compute(footer).Upper, "$['a']", "int"));
    }

    [Fact]
    public void AResidualWithoutStatisticsDropsTheBound()
    {
        var footer = Footer(Variant(Residual(), Object(Int8Field("a"))), 10,
            [MetadataStats(0), AllNull(10), null, Stats(0, I32(1), I32(2))]);
        var m = Compute(footer);
        Assert.Null(m.Lower);
        Assert.Equal(10, m.ValueCount);
    }

    [Fact]
    public void AFieldWithoutAResidualIsBounded()
    {
        var footer = Footer(Variant(Residual(), Object(Int8Field("a", residual: false))), 10,
            [MetadataStats(0), AllNull(10), Stats(0, I32(7), I32(8))]);
        Assert.Equal(LiteralValue.Of(7), Bound(Compute(footer).Lower, "$['a']", "int"));
    }

    [Fact]
    public void TheObjectsOwnResidualIsNotConsulted()
    {
        // The variant's residual holds unshredded fields (and non-objects); a shredded field never lands there.
        var footer = Footer(Variant(Residual(), Object(Int8Field("a"))), 10,
            [MetadataStats(0), Stats(2, Utf8("x"), Utf8("y")), AllNull(10), Stats(0, I32(1), I32(2))]);
        Assert.Equal(LiteralValue.Of(1), Bound(Compute(footer).Lower, "$['a']", "int"));
    }

    [Fact]
    public void NestedObjectsJoinTheirNames()
    {
        var inner = Group("o", FieldRepetitionType.Required, [Residual(), Object(Int8Field("x.y"))]);
        var footer = Footer(Variant(Residual(), Object(inner)), 10,
            [MetadataStats(0), AllNull(10), Stats(3, Utf8("s"), Utf8("s")), AllNull(10), Stats(0, I32(1), I32(3))]);
        // o's residual is not null (o is sometimes a string), but o.x.y is bounded over the rows where o is an object.
        Assert.Equal(LiteralValue.Of(3), Bound(Compute(footer).Upper, "$['o']['x.y']", "int"));
    }

    [Fact]
    public void RowGroupsMergeAndAChunkWithoutStatisticsDropsThePath()
    {
        var variant = Variant(Residual(), Object(Int8Field("a"), Int8Field("b")));
        var footer = Footer(variant, 10,
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, I32(3), I32(4)), AllNull(10), Stats(0, I32(3), I32(4))],
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, I32(-1), I32(2)), AllNull(10), null]);
        var m = Compute(footer);
        Assert.Equal(20, m.ValueCount);
        Assert.Equal(LiteralValue.Of(-1), Bound(m.Lower, "$['a']", "int"));
        Assert.Equal(LiteralValue.Of(4), Bound(m.Upper, "$['a']", "int"));
        Assert.Null(Bound(m.Lower, "$['b']", "int"));
    }

    [Fact]
    public void AChunkWithValuesButNoMinOrMaxDropsThePath()
    {
        // Java keeps 1..2 here, though the second row group may hold 100 (#1253 review). An all-null chunk without
        // a minimum or maximum is harmless.
        var variant = Variant(Residual(), Object(Int8Field("a"), Int8Field("b")));
        var footer = Footer(variant, 10,
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, I32(1), I32(2)), AllNull(10), Stats(0, I32(1), I32(2))],
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0), AllNull(10), Stats(10)]);
        var m = Compute(footer);
        Assert.Null(Bound(m.Lower, "$['a']", "int"));
        Assert.Equal(LiteralValue.Of(2), Bound(m.Upper, "$['b']", "int"));
    }

    [Fact]
    public void AnAllNullPathHasNoBound()
    {
        var footer = Footer(Variant(Residual(), Object(Int8Field("a"))), 10,
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(10)]);
        Assert.Null(Compute(footer).Lower);
    }

    [Fact]
    public void NothingBelowAnArrayIsBounded()
    {
        var element = Group("element", FieldRepetitionType.Required, [Residual(), Typed(PhysicalType.Int32)]);
        var list = Group("typed_value", FieldRepetitionType.Optional,
            [Group("list", FieldRepetitionType.Repeated, [element])], logical: new ParquetLogicalType.ListType());
        var footer = Footer(Variant(Residual(), Object(Field("arr", list))), 10,
            [MetadataStats(0), AllNull(10), AllNull(10), AllNull(10), Stats(0, I32(1), I32(2))]);
        Assert.Null(Compute(footer).Lower);
    }

    [Fact]
    public void AShreddedRootIsThePathDollar()
    {
        var footer = Footer(Variant(Residual(), Typed(PhysicalType.Int64)), 10,
            [MetadataStats(2), AllNull(10), Stats(2, BitConverter.GetBytes(-5L), BitConverter.GetBytes(50L))]);
        var m = Compute(footer);
        Assert.Equal(LiteralValue.Of(-5L), Bound(m.Lower, "$", "bigint"));
        Assert.Equal(LiteralValue.Of(50L), Bound(m.Upper, "$", "bigint"));
    }

    [Fact]
    public void AnUnshreddedVariantHasCountsOnly()
    {
        var m = Compute(Footer(Variant(Residual()), 10, [MetadataStats(4), Stats(4, Utf8("x"), Utf8("y"))]));
        Assert.Equal(10, m.ValueCount);
        Assert.Equal(4, m.NullCount);
        Assert.Null(m.Lower);
        Assert.Null(m.Upper);
    }

    [Fact]
    public void CountsModeRecordsNoBounds()
    {
        var footer = Footer(Variant(Residual(), Object(Int8Field("a"))), 10,
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, I32(1), I32(2))]);
        var m = Compute(footer, boundLength: 0);
        Assert.Equal(10, m.ValueCount);
        Assert.Null(m.Lower);
    }

    [Fact]
    public void MetadataWithoutStatisticsGivesNoMetrics()
    {
        var footer = Footer(Variant(Residual()), 10, [null, AllNull(10)]);
        Assert.Null(VariantFileMetrics.Compute(footer, VariantId, 16));
    }

    [Fact]
    public void AnUnknownMetadataNullCountIsLeftOut()
    {
        var footer = Footer(Variant(Residual()), 10, [Stats(null, SomeMetadata, SomeMetadata), AllNull(10)]);
        var m = Compute(footer);
        Assert.Equal(10, m.ValueCount);
        Assert.Null(m.NullCount);
    }

    [Fact]
    public void AVariantInsideAListHasNoMetrics()
    {
        var variant = Variant(Residual());
        var list = Group("l", FieldRepetitionType.Optional,
            [Group("list", FieldRepetitionType.Repeated, [variant])], logical: new ParquetLogicalType.ListType());
        var footer = Footer(list, 10, [MetadataStats(0), AllNull(10)]);
        Assert.Null(VariantFileMetrics.Compute(footer, VariantId, 16));
    }

    [Fact]
    public void ADoublePathWithANaNHasNoBound()
    {
        var variant = Variant(Residual(), Object(Field("d", Typed(PhysicalType.Double)), Field("e", Typed(PhysicalType.Double))));
        var footer = Footer(variant, 10,
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, F64(1), F64(2), nans: 1), AllNull(10), Stats(0, F64(-0.0), F64(3), nans: 0)]);
        var m = Compute(footer);
        Assert.Null(Bound(m.Lower, "$['d']", "double"));
        Assert.Equal(LiteralValue.Of(-0.0), Bound(m.Lower, "$['e']", "double"));
    }

    [Fact]
    public void ADoublePathWithoutANaNCountHasNoBound()
    {
        // Parquet lets a writer leave the NaN count out while leaving NaN out of min/max (#1253 review).
        var variant = Variant(Residual(), Object(Field("d", Typed(PhysicalType.Double))));
        var footer = Footer(variant, 10, [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, F64(1), F64(2), nans: null)]);
        Assert.Null(Compute(footer).Lower);
    }

    [Fact]
    public void AStringStatisticThatIsNotUtf8DropsOnlyItsPath()
    {
        var variant = Variant(Residual(), Object(
            Field("s", Typed(PhysicalType.ByteArray, new ParquetLogicalType.StringType())),
            Int8Field("a")));
        byte[] cut = [(byte)'a', 0xE2, 0x82]; // a three-byte character cut after two bytes
        var footer = Footer(variant, 10,
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, cut, cut), AllNull(10), Stats(0, I32(1), I32(2))]);
        var m = Compute(footer, boundLength: 2);
        // Two code points cover the whole cut sequence, so a lenient check would keep it; the path must be absent from
        // the object, not merely unreadable (#1253 review).
        Assert.Equal(1, Paths(m.Lower!));
        Assert.Null(Bound(m.Lower, "$['s']", "string"));
        Assert.Equal(LiteralValue.Of(1), Bound(m.Lower, "$['a']", "int"));
    }

    [Fact]
    public void ALeafWithoutAUsableColumnOrderHasNoBound()
    {
        var variant = Variant(Residual(), Object(Int8Field("a"), Int8Field("b")));
        var footer = Footer(variant, 10,
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, I32(1), I32(2)), AllNull(10), Stats(0, I32(3), I32(4))]);
        int leaves = footer.Schema.Count(e => e.NumChildren is null or 0);
        var orders = Enumerable.Repeat(ColumnOrder.TypeDefined, leaves).ToArray();
        orders[leaves - 1] = ColumnOrder.Undefined; // b's typed_value

        // A reader must not use min/max under an order it does not know (#1253 review); counts still hold.
        FileMetaData WithOrders(ColumnOrder[] list) => new()
        {
            Version = footer.Version,
            Schema = footer.Schema,
            NumRows = footer.NumRows,
            RowGroups = footer.RowGroups,
            ColumnOrders = list,
        };

        var m = Compute(WithOrders(orders));
        Assert.Equal(1, Paths(m.Lower!));
        Assert.Equal(LiteralValue.Of(1), Bound(m.Lower, "$['a']", "int"));
        Assert.Equal(10, m.ValueCount);

        // A list that does not match the leaves leaves every order unknown.
        Assert.Null(Compute(WithOrders(orders.Take(leaves - 1).ToArray())).Lower);
    }

    [Fact]
    public void AChunkWithItsMinimumAboveItsMaximumDropsThePath()
    {
        // Merged with a 0..0 row group, a 1..-1 one would give a sound-looking 0..0 (#1253 review).
        var variant = Variant(Residual(), Object(Int8Field("a"), Int8Field("b")));
        var footer = Footer(variant, 10,
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, I32(1), I32(-1)), AllNull(10), Stats(0, I32(3), I32(4))],
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, I32(0), I32(0)), AllNull(10), Stats(0, I32(3), I32(4))]);
        var m = Compute(footer);
        Assert.Equal(1, Paths(m.Lower!));
        Assert.Null(Bound(m.Lower, "$['a']", "int"));
        Assert.Equal(LiteralValue.Of(3), Bound(m.Lower, "$['b']", "int"));
    }

    [Fact]
    public void AUuidHasNoBound()
    {
        // Parquet orders UUID statistics as unsigned bytes, Java merges them as signed halves: 00.., 80.. and ff..
        // in three row groups would merge to a maximum below 00.. (#1253 review).
        var variant = Variant(Residual(), Object(Field("u", Typed(PhysicalType.FixedLenByteArray, new ParquetLogicalType.UuidType(), 16))));
        byte[] uuid = new byte[16];
        var footer = Footer(variant, 10, [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, uuid, uuid)]);
        Assert.Null(Compute(footer).Lower);
    }

    [Fact]
    public void StringBoundsAreTruncatedAndAMaximumThatCannotBeRoundedUpIsLeftOut()
    {
        var variant = Variant(Residual(), Object(
            Field("s", Typed(PhysicalType.ByteArray, new ParquetLogicalType.StringType())),
            Field("t", Typed(PhysicalType.ByteArray, new ParquetLogicalType.StringType()))));
        string top = "\U0010FFFF\U0010FFFF\U0010FFFF";
        var footer = Footer(variant, 10,
            [MetadataStats(0), AllNull(10), AllNull(10), Stats(0, Utf8("abcdef"), Utf8("abzzzz")), AllNull(10), Stats(0, Utf8("a"), Utf8(top))]);
        var m = Compute(footer, boundLength: 2);
        Assert.Equal(LiteralValue.Of("ab"), Bound(m.Lower, "$['s']", "string"));
        Assert.Equal(LiteralValue.Of("ac"), Bound(m.Upper, "$['s']", "string"));
        Assert.Equal(LiteralValue.Of("a"), Bound(m.Lower, "$['t']", "string"));
        Assert.Null(Bound(m.Upper, "$['t']", "string"));
    }

    [Fact]
    public void TypesJavaGivesNoBoundGetNone()
    {
        var variant = Variant(Residual(), Object(
            Field("u", Typed(PhysicalType.Int32, new ParquetLogicalType.IntType(32, false))),
            Field("j", Typed(PhysicalType.ByteArray, new ParquetLogicalType.JsonType())),
            Field("f", Typed(PhysicalType.FixedLenByteArray, length: 4)),
            Field("ms", Typed(PhysicalType.Int64, new ParquetLogicalType.TimestampType(true, TimeUnit.Millis)))));
        var footer = Footer(variant, 10,
            [MetadataStats(0), AllNull(10),
             AllNull(10), Stats(0, I32(1), I32(2)),
             AllNull(10), Stats(0, Utf8("{}"), Utf8("{}")),
             AllNull(10), Stats(0, I32(1), I32(2)),
             AllNull(10), Stats(0, BitConverter.GetBytes(1L), BitConverter.GetBytes(2L))]);
        Assert.Null(Compute(footer).Lower);
    }

    [Fact]
    public void OnlyAMicrosecondTimeIsBounded()
    {
        // The Variant time is microseconds; a nanosecond time's raw value would be read 1000 times too large
        // (#1253 review).
        var variant = Variant(Residual(), Object(
            Field("us", Typed(PhysicalType.Int64, new ParquetLogicalType.TimeType(false, TimeUnit.Micros))),
            Field("ns", Typed(PhysicalType.Int64, new ParquetLogicalType.TimeType(false, TimeUnit.Nanos)))));
        var footer = Footer(variant, 10,
            [MetadataStats(0), AllNull(10),
             AllNull(10), Stats(0, BitConverter.GetBytes(1_000L), BitConverter.GetBytes(2_000L)),
             AllNull(10), Stats(0, BitConverter.GetBytes(1_000_000L), BitConverter.GetBytes(2_000_000L))]);
        var m = Compute(footer);
        byte[] lower = VariantBounds.EncodeFixed(VariantBounds.Time, 1_000);
        Assert.Contains(Slices(m.Lower!), slice => slice.AsSpan().SequenceEqual(lower));
        Assert.Equal(1, Paths(m.Lower!));
    }

    [Fact]
    public void ADecimalTakesTheWidthItsPrecisionImplies()
    {
        var variant = Variant(Residual(), Object(
            Field("d8", Typed(PhysicalType.Int64, new ParquetLogicalType.DecimalType(3, 12))),
            Field("d16", Typed(PhysicalType.FixedLenByteArray, new ParquetLogicalType.DecimalType(2, 30), length: 13))));
        byte[] big = new byte[13];
        big[12] = 0x7B; // 123 big-endian
        byte[] negative = Enumerable.Repeat((byte)0xFF, 13).ToArray(); // -1
        var footer = Footer(variant, 10,
            [MetadataStats(0), AllNull(10),
             AllNull(10), Stats(0, BitConverter.GetBytes(-1234L), BitConverter.GetBytes(5678L)),
             AllNull(10), Stats(0, negative, big)]);
        var m = Compute(footer);
        Assert.Equal(0, LiteralValue.Of(-1.234m).CompareTo(Bound(m.Lower, "$['d8']", "decimal(12,3)")!.Value));
        Assert.Equal(0, LiteralValue.Of(1.23m).CompareTo(Bound(m.Upper, "$['d16']", "decimal(30,2)")!.Value));
        Assert.Equal(0, LiteralValue.Of(-0.01m).CompareTo(Bound(m.Lower, "$['d16']", "decimal(30,2)")!.Value));
        // The widths Java writes: decimal8 and decimal16.
        byte[] d8 = VariantBounds.EncodeDecimal(VariantBounds.Decimal8, -1234, 3);
        byte[] d16 = VariantBounds.EncodeDecimal(VariantBounds.Decimal16, -1, 2);
        Assert.Contains(Slices(m.Lower!), slice => slice.AsSpan().SequenceEqual(d8));
        Assert.Contains(Slices(m.Lower!), slice => slice.AsSpan().SequenceEqual(d16));
        Assert.DoesNotContain(Slices(m.Lower!), slice => slice.AsSpan().SequenceEqual(VariantBounds.EncodeDecimal(VariantBounds.Decimal16, -1234, 3)));
    }

    [Fact]
    public void FileMetricsCarryTheVariantsMetrics()
    {
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false), new NestedField(VariantId, "v", IcebergType.Variant, false)]);
        var footer = Footer(Variant(Residual(), Object(Int8Field("a"))), 10,
            [MetadataStats(1), AllNull(10), AllNull(10), Stats(0, I32(1), I32(2))]);
        var metrics = new FileMetrics(schema, MetricsConfig.From(new Dictionary<string, string>(), schema, null));
        var m = metrics.Compute(footer, new ValueBounds(metrics.BoundedValueColumns));
        Assert.Equal(10, m.ValueCounts[VariantId]);
        Assert.Equal(1, m.NullValueCounts[VariantId]);
        Assert.Equal(LiteralValue.Of(1), Bound(m.LowerBounds[VariantId], "$['a']", "int"));
        Assert.False(m.ColumnSizes.ContainsKey(VariantId));

        var counts = new FileMetrics(schema, MetricsConfig.From(
            new Dictionary<string, string> { ["write.metadata.metrics.column.v"] = "counts" }, schema, null));
        var c = counts.Compute(footer, new ValueBounds(counts.BoundedValueColumns));
        Assert.Equal(10, c.ValueCounts[VariantId]);
        Assert.False(c.LowerBounds.ContainsKey(VariantId));

        var none = new FileMetrics(schema, MetricsConfig.From(
            new Dictionary<string, string> { ["write.metadata.metrics.column.v"] = "none" }, schema, null));
        Assert.False(none.Compute(footer, new ValueBounds(none.BoundedValueColumns)).ValueCounts.ContainsKey(VariantId));
    }

    /// <summary>The number of paths a bound object holds: its metadata's dictionary size, with 1-byte offsets.</summary>
    private static int Paths(byte[] bounds) => bounds[1];

    /// <summary>Every contiguous slice of <paramref name="bytes"/>, for finding an encoded primitive in an object.</summary>
    private static IEnumerable<byte[]> Slices(byte[] bytes)
    {
        for (int start = 0; start < bytes.Length; start++)
        {
            for (int length = 1; start + length <= bytes.Length; length++)
                yield return bytes.Skip(start).Take(length).ToArray();
        }
    }
}
