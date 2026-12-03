// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Collections;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using EngineeredWood.Compression;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Arrow;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;
using EngineeredWood.Parquet.Schema;
using Ex = EngineeredWood.Expressions.Expressions;
using ParquetLogicalType = EngineeredWood.Parquet.Metadata.LogicalType;
using PTimeUnit = EngineeredWood.Parquet.Metadata.TimeUnit;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// A column annotated only with the legacy <c>converted_type</c> (parquet-mr before 1.11, Spark 2.x, older
/// EngineeredWood extension columns) prunes by the same bounds as one annotated with the equivalent logical type.
/// The statistics accessor used to read <c>LogicalType</c> alone, so a converted-only DECIMAL's bounds decoded as
/// the bare integer and a UINT_32's as signed, and filters pruned row groups holding matching rows.
/// Sibling-divergence audit finding #6.
/// </summary>
/// <remarks>
/// Files are written by EngineeredWood, then the footer is rewritten to look like a Spark 2.x / parquet-mr 1.10 one:
/// every <c>LogicalType</c> nulled and the <c>ARROW:schema</c> key dropped. The oracle is
/// <see cref="ArrowRowEvaluator"/> over the unpruned read.
/// </remarks>
public class ConvertedTypeStatisticsTests : IDisposable
{
    private const int Rows = 12;
    private const int RowsPerGroup = 4;

    private readonly string _tempDir;

    public ConvertedTypeStatisticsTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-converted-stats-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    // ───── The audit's probe cases ─────

    [Fact]
    public async Task ConvertedOnlyInt32Decimal_EqualityKeepsTheMatchingRow()
    {
        var price = Decimal32((9, 2), 100, 200, 300, 400, 500);
        string path = await WriteAsync(Columns(("price", price)), rowsPerGroup: 5, pageIndex: true);
        StripToConvertedTypes(path);

        Assert.Equal(1, await CountMatchesAsync(path, Ex.Equal("price", 5.00m)));
        Assert.Equal(4, await CountMatchesAsync(path, Ex.LessThan("price", 5.00m)));
        Assert.Equal(1, await CountMatchesAsync(path, Ex.GreaterThan("price", 4.00m)));
        Assert.Equal(0, await CountMatchesAsync(path, Ex.GreaterThan("price", 5.00m)));
    }

    [Fact]
    public async Task ConvertedOnlyUInt32AboveTwoToThe31_PrunesAsUnsigned()
    {
        var x = new UInt32Array.Builder().AppendRange([3_000_000_000u, 3_500_000_000u, 4_000_000_000u]).Build();
        string path = await WriteAsync(Columns(("x", x)), rowsPerGroup: 3, pageIndex: true);
        StripToConvertedTypes(path);

        Assert.Equal(3, await CountMatchesAsync(path, Ex.GreaterThan("x", 10u)));
        Assert.Equal(1, await CountMatchesAsync(path, Ex.Equal("x", 3_500_000_000u)));
    }

    /// <summary>
    /// The decoded bounds themselves: a converted-only column's bounds are the logical-typed column's, for each
    /// physical type a DECIMAL can live in and for unsigned integers on both sides of the sign bit.
    /// </summary>
    [Theory]
    [MemberData(nameof(BoundCases))]
    public async Task ConvertedOnlyBounds_MatchTheLogicalTypedBounds(string column)
    {
        string control = await WriteMatrixFileAsync(pageIndex: true, strip: false);
        string stripped = await WriteMatrixFileAsync(pageIndex: true, strip: true);

        var (controlMin, controlMax) = await BoundsAsync(control, column);
        var (min, max) = await BoundsAsync(stripped, column);

        Assert.NotNull(controlMin);
        Assert.NotNull(controlMax);
        Assert.Equal(controlMin, min);
        Assert.Equal(controlMax, max);
    }

    public static TheoryData<string> BoundCases() => new()
    {
        "dec32", "dec64", "dec128", "decba", "u8", "u16", "u32", "u32hi", "u64", "u64hi", "i8", "i16",
        "ts_ms", "ts_us", "utf8", "enum", "json",
#if NET6_0_OR_GREATER
        "date", "time_ms", "time_us",
#endif
    };

    /// <summary>Decimal equality and both inequalities on each physical type, and the unsigned ranges.</summary>
    [Theory]
    [InlineData("dec32")]
    [InlineData("dec64")]
    [InlineData("dec128")]
    [InlineData("decba")]
    [InlineData("u32")]
    [InlineData("u32hi")]
    [InlineData("u64")]
    [InlineData("u64hi")]
    public async Task ConvertedOnly_EveryProbeKeepsItsRows_AndSomeProbePrunes(string column)
    {
        string path = await WriteMatrixFileAsync(pageIndex: true, strip: true);
        var all = await ReadAllAsync(path, filter: null, usePageIndex: false);

        bool pruned = false;
        foreach (var predicate in Predicates(column))
        {
            var expected = Matching(all, predicate);
            var candidates = await CandidateRowGroupsAsync(path, predicate);
            Assert.Equal(expected, Matching(await ReadAllAsync(path, predicate, usePageIndex: true), predicate));
            pruned |= candidates.Cast<bool>().Any(kept => !kept);
        }

        // Without this the test would pass for a reader that never prunes at all.
        Assert.True(pruned, $"no predicate on {column} pruned a row group");
    }

    // ───── The matrix ─────

    public static TheoryData<bool, bool> PageIndexAndStrip()
    {
        var data = new TheoryData<bool, bool>();
        foreach (bool pageIndex in new[] { true, false })
            foreach (bool strip in new[] { true, false })
                data.Add(pageIndex, strip);
        return data;
    }

    /// <summary>
    /// For every column and every filter, the pruned read holds exactly the rows the unpruned read does once both
    /// are filtered in memory: with the page index on and off, converted-only and (the control) logical-typed.
    /// </summary>
    [Theory]
    [MemberData(nameof(PageIndexAndStrip))]
    public async Task PrunedRead_EqualsTheUnprunedReadFiltered(bool pageIndex, bool strip)
    {
        string path = await WriteMatrixFileAsync(pageIndex, strip);
        var all = await ReadAllAsync(path, filter: null, usePageIndex: false);

        foreach (string column in MatrixColumns)
        {
            int checkedPredicates = 0;
            foreach (var predicate in Predicates(column))
            {
                IReadOnlyList<int> expected;
                try
                {
                    expected = Matching(all, predicate);
                }
                catch (Exception e) when (e is not Xunit.Sdk.XunitException)
                {
                    continue; // a comparison the row evaluator does not take; not this test's subject
                }

                foreach (bool usePageIndex in new[] { true, false })
                {
                    var actual = Matching(await ReadAllAsync(path, predicate, usePageIndex), predicate);
                    Assert.True(expected.SequenceEqual(actual),
                        $"{column}: {predicate} (page index {usePageIndex}) kept [{string.Join(",", actual)}], "
                        + $"expected [{string.Join(",", expected)}]");
                }

                checkedPredicates++;
            }

            if (column is not ("interval" or "bson"))
                Assert.True(checkedPredicates > 0, $"no predicate on {column} could be checked");
        }
    }

    /// <summary>
    /// The converted-only file prunes exactly as the logical-typed one does: the same row groups and the same row
    /// ranges for every filter.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConvertedOnlyFile_PrunesExactlyAsTheLogicalTypedFile(bool pageIndex)
    {
        string control = await WriteMatrixFileAsync(pageIndex, strip: false);
        string stripped = await WriteMatrixFileAsync(pageIndex, strip: true);

        foreach (string column in MatrixColumns)
        {
            foreach (var predicate in Predicates(column))
            {
                var expectedGroups = await CandidateRowGroupsAsync(control, predicate);
                var actualGroups = await CandidateRowGroupsAsync(stripped, predicate);
                Assert.True(expectedGroups.Cast<bool>().SequenceEqual(actualGroups.Cast<bool>()),
                    $"{column}: {predicate} kept different row groups");

                for (int g = 0; g < Rows / RowsPerGroup; g++)
                {
                    var expectedRanges = await CandidateRowRangesAsync(control, g, predicate);
                    var actualRanges = await CandidateRowRangesAsync(stripped, g, predicate);
                    Assert.True(expectedRanges.SequenceEqual(actualRanges),
                        $"{column}: {predicate} kept different rows in row group {g}");
                }
            }
        }
    }

    // ───── Strings, and what they did before ─────

    /// <summary>
    /// A converted-only UTF8, ENUM or JSON bound decodes as a string. It used to decode as bytes, which a string
    /// literal cannot be compared with, so no string filter pruned such a column at all, even one wholly out of
    /// range. That was lost pruning rather than wrong pruning.
    /// </summary>
    [Theory]
    [InlineData("utf8")]
    [InlineData("enum")]
    [InlineData("json")]
    public async Task ConvertedOnlyString_OutOfRangeLiteralPrunes(string column)
    {
        string path = await WriteMatrixFileAsync(pageIndex: false, strip: true);

        // "~" sorts above every value of all three columns; "z" would not ("{", which starts the JSON, is above it).
        var candidates = await CandidateRowGroupsAsync(path, Ex.GreaterThan(column, "~~~~"));

        Assert.All(candidates.Cast<bool>(), Assert.False);
    }

    /// <summary>
    /// A converted-only string's minimum cut inside a character (a byte-truncating writer) keeps its valid prefix,
    /// as a logical-typed one's does (finding #5): decoded leniently it would rise above the row it bounds.
    /// </summary>
    [Fact]
    public async Task ConvertedOnlyString_SplitMinimum_KeepsItsValidPrefix()
    {
        string value = new string('a', 3) + "é" + "z";
        var s = new StringArray.Builder().Append(value).Build();
        string path = await WriteAsync(Columns(("s", s)), rowsPerGroup: 1, pageIndex: false);
        StripToConvertedTypes(path, edit: chunk =>
        {
            var stats = chunk.Statistics!;
            byte[] utf8 = System.Text.Encoding.UTF8.GetBytes(value);
            chunk.Statistics = FooterRewrite.With(stats, nameof(Statistics.MinValue), utf8.AsSpan(0, 4).ToArray());
        });

        Assert.Equal(1, await CountMatchesAsync(path, Ex.Equal("s", value)));
    }

    // ───── The deprecated min/max fields ─────

    /// <summary>
    /// parquet-mr wrote the deprecated <c>min</c>/<c>max</c> in SIGNED order, also for UINT_32 (PARQUET-686). Under
    /// an unsigned annotation, logical or converted, the reader no longer uses them.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DeprecatedMinMaxOnly_UnsignedColumn_IsNotUsed(bool strip)
    {
        uint[] values = [5u, 2_147_483_647u, 2_147_483_648u, 4_000_000_000u];
        var x = new UInt32Array.Builder().AppendRange(values).Build();
        string path = await WriteAsync(Columns(("x", x)), rowsPerGroup: 4, pageIndex: false);

        // Signed order: the minimum is 2^31 (negative as int32), the maximum 2^31 - 1.
        byte[] signedMin = Int32Bytes(unchecked((int)2_147_483_648u));
        byte[] signedMax = Int32Bytes(int.MaxValue);
        void Legacy(ColumnMetaData chunk) => chunk.Statistics = new Statistics
        {
            Min = signedMin,
            Max = signedMax,
            NullCount = 0,
        };

        if (strip)
            StripToConvertedTypes(path, edit: Legacy);
        else
            FooterRewrite.Rewrite(path, m => { EditChunks(m, Legacy); return m; });

        var (min, max) = await BoundsAsync(path, "x");
        Assert.Null(min);
        Assert.Null(max);

        Assert.Equal(4, await CountMatchesAsync(path, Ex.GreaterThan("x", 3u)));
        Assert.Equal(1, await CountMatchesAsync(path, Ex.Equal("x", 5u)));
        Assert.Equal(1, await CountMatchesAsync(path, Ex.Equal("x", 4_000_000_000u)));
    }

    /// <summary>The deprecated fields are still used where their order is the column's: a signed INT_32.</summary>
    [Fact]
    public async Task DeprecatedMinMaxOnly_SignedColumn_IsStillUsed()
    {
        var x = new Int32Array.Builder().AppendRange([-5, 7]).Build();
        string path = await WriteAsync(Columns(("x", x)), rowsPerGroup: 2, pageIndex: false);
        StripToConvertedTypes(path, edit: chunk => chunk.Statistics = new Statistics
        {
            Min = Int32Bytes(-5),
            Max = Int32Bytes(7),
            NullCount = 0,
        }, converted: new() { ["x"] = ConvertedType.Int32 });

        var (min, max) = await BoundsAsync(path, "x");
        Assert.Equal(LiteralValue.Of(-5), min);
        Assert.Equal(LiteralValue.Of(7), max);
    }

    /// <summary>
    /// Older EngineeredWood wrote ext&lt;uint64&gt; as converted-only UINT_64 with min_value/max_value in SIGNED order
    /// (finding #4). Decoded unsigned, such a pair straddling 2^63 is inverted, and the evaluator ignores an inverted
    /// pair rather than pruning by it.
    /// </summary>
    [Fact]
    public async Task SignedOrderUInt64Bounds_AcrossTheSignBit_DoNotPrune()
    {
        ulong[] values = [1UL, 1UL << 63, ulong.MaxValue - 1];
        var x = new UInt64Array.Builder().AppendRange(values).Build();
        string path = await WriteAsync(Columns(("x", x)), rowsPerGroup: 3, pageIndex: false);
        StripToConvertedTypes(path, edit: chunk => chunk.Statistics = FooterRewrite.With(
            FooterRewrite.With(chunk.Statistics!, nameof(Statistics.MinValue), Int64Bytes(unchecked((long)(1UL << 63)))),
            nameof(Statistics.MaxValue), Int64Bytes(1)));

        foreach (ulong value in values)
            Assert.Equal(1, await CountMatchesAsync(path, Ex.Equal("x", value)));
    }

#if NET6_0_OR_GREATER
    // ───── Bounds .NET cannot represent ─────

    /// <summary>Days from 1970-01-01 to one day before 0001-01-01 and one day after 9999-12-31.</summary>
    private const int DayBeforeDateOnlyMin = -719_163;
    private const int DayAfterDateOnlyMax = 2_932_897;

    /// <summary>
    /// A DATE is any signed INT32 count of days, but <see cref="DateOnly"/> covers years 1 to 9999. A bound outside
    /// that range is no bound: decoding it used to throw from <see cref="DateOnly.FromDayNumber"/> and fail the
    /// whole filtered read, though the row group also held a matching, representable date.
    /// </summary>
    [Theory]
    [InlineData(DayBeforeDateOnlyMin, true)]
    [InlineData(DayBeforeDateOnlyMin, false)]
    [InlineData(DayAfterDateOnlyMax, true)]
    [InlineData(DayAfterDateOnlyMax, false)]
    [InlineData(int.MinValue, true)]
    [InlineData(int.MaxValue, true)]
    public async Task DateBoundOutsideDateOnly_IsNoBound_AndTheReadKeepsItsRows(int extremeDay, bool strip)
    {
        var bytes = new byte[8];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, extremeDay);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(4), 0); // 1970-01-01
        var date = new Date32Array(new ArrayData(Date32Type.Default, 2, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
        string path = await WriteAsync(Columns(("d", date)), rowsPerGroup: 2, pageIndex: true);
        if (strip)
            StripToConvertedTypes(path);

        var (min, max) = await BoundsAsync(path, "d");
        Assert.Null(extremeDay < 0 ? min : max);

        var epoch = LiteralValue.Of(new DateOnly(1970, 1, 1));
        foreach (var predicate in new Predicate[] { Ex.Equal("d", epoch), Ex.GreaterThanOrEqual("d", epoch), Ex.LessThanOrEqual("d", epoch) })
        {
            Assert.All((await CandidateRowGroupsAsync(path, predicate)).Cast<bool>(), Assert.True);
            Assert.Equal(2, (await ReadAllAsync(path, predicate, usePageIndex: true)).Sum(b => b.Length));
        }
    }

    /// <summary>
    /// A TIME value outside one day is malformed, and a bound holding one is no bound: <see cref="TimeOnly"/>'s
    /// constructor used to throw on it and fail the read.
    /// </summary>
    [Theory]
    [InlineData(-1L, true)]
    [InlineData(-1L, false)]
    [InlineData(86_400_000L, true)]
    [InlineData(86_400_000L, false)]
    public async Task TimeMillisBoundOutsideADay_IsNoBound_AndTheReadKeepsItsRows(long extremeMillis, bool strip)
    {
        var time = new Time32Array.Builder(new Time32Type(Apache.Arrow.Types.TimeUnit.Millisecond))
            .Append((int)extremeMillis).Append(1000).Build();
        await AssertTimeBoundDroppedAsync(time, extremeMillis < 0, strip, new TimeOnly(0, 0, 1));
    }

    [Theory]
    [InlineData(-1L, true)]
    [InlineData(86_400_000_000L, false)]
    [InlineData(long.MaxValue, true)]
    [InlineData(long.MinValue, false)]
    public async Task TimeMicrosBoundOutsideADay_IsNoBound_AndTheReadKeepsItsRows(long extremeMicros, bool strip)
    {
        var time = new Time64Array.Builder(new Time64Type(Apache.Arrow.Types.TimeUnit.Microsecond))
            .Append(extremeMicros).Append(1_000_000L).Build();
        await AssertTimeBoundDroppedAsync(time, extremeMicros < 0, strip, new TimeOnly(0, 0, 1));
    }

    /// <summary>
    /// TIME_NANOS (logical only; there is no converted type) used to CLAMP an out-of-day bound into the day, which
    /// moves a malformed maximum down below the value it stood for. Now it is no bound, like the other units.
    /// </summary>
    [Theory]
    [InlineData(-1L)]
    [InlineData(86_400_000_000_000L)]
    [InlineData(long.MaxValue)]
    public async Task TimeNanosBoundOutsideADay_IsNoBound_AndTheReadKeepsItsRows(long extremeNanos)
    {
        var time = new Time64Array.Builder(new Time64Type(Apache.Arrow.Types.TimeUnit.Nanosecond))
            .Append(extremeNanos).Append(1_000_000_000L).Build();
        await AssertTimeBoundDroppedAsync(time, extremeNanos < 0, strip: false, new TimeOnly(0, 0, 1));
    }

    private async Task AssertTimeBoundDroppedAsync(IArrowArray time, bool extremeIsMin, bool strip, TimeOnly present)
    {
        string path = await WriteAsync(Columns(("t", time)), rowsPerGroup: 2, pageIndex: true);
        if (strip)
            StripToConvertedTypes(path);

        var (min, max) = await BoundsAsync(path, "t");
        Assert.Null(extremeIsMin ? min : max);

        var literal = LiteralValue.Of(present);
        foreach (var predicate in new Predicate[] { Ex.Equal("t", literal), Ex.GreaterThanOrEqual("t", literal), Ex.LessThanOrEqual("t", literal) })
        {
            Assert.All((await CandidateRowGroupsAsync(path, predicate)).Cast<bool>(), Assert.True);
            Assert.Equal(2, (await ReadAllAsync(path, predicate, usePageIndex: true)).Sum(b => b.Length));
        }
    }
#endif

    // ───── INTERVAL ─────

    /// <summary>
    /// INTERVAL's sort order is undefined, and readers must ignore any min/max a writer left (LogicalTypes.md). It
    /// derives no logical type, but that alone used to send it to the FIXED_LEN_BYTE_ARRAY default, which decoded
    /// its bytes as a bound. Its column order is now undefined, which the chunk and page-index decoders both refuse.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task IntervalColumn_HasNoBounds(bool pageIndex)
    {
        string path = await WriteMatrixFileAsync(pageIndex, strip: true);

        await using (var file = new LocalRandomAccessFile(path))
        await using (var reader = new ParquetFileReader(file, ownsFile: false))
        {
            var schema = await reader.GetSchemaAsync();
            var interval = schema.Columns[schema.FindLeaf("interval")];
            Assert.Equal(ColumnOrder.Undefined, interval.ColumnOrder);
            Assert.Equal(ColumnOrder.TypeDefined, schema.Columns[schema.FindLeaf("dec128")].ColumnOrder);
        }

        var (min, max) = await BoundsAsync(path, "interval");
        Assert.Null(min);
        Assert.Null(max);

        // A literal outside every value's bytes would prune by a raw-byte bound; with none, nothing is pruned.
        var above = LiteralValue.Of(Enumerable.Repeat((byte)0xFF, 12).ToArray());
        foreach (var predicate in new Predicate[] { Ex.GreaterThan("interval", above), Ex.Equal("interval", above) })
        {
            Assert.All((await CandidateRowGroupsAsync(path, predicate)).Cast<bool>(), Assert.True);
            for (int g = 0; g < Rows / RowsPerGroup; g++)
                Assert.Equal(RowsPerGroup, (await CandidateRowRangesAsync(path, g, predicate)).Sum(r => r.Length));
        }
    }

    // ───── What a converted type derives ─────

    [Theory]
    [InlineData(ConvertedType.Utf8, PhysicalType.ByteArray, "StringType")]
    [InlineData(ConvertedType.Enum, PhysicalType.ByteArray, "EnumType")]
    [InlineData(ConvertedType.Json, PhysicalType.ByteArray, "JsonType")]
    [InlineData(ConvertedType.Bson, PhysicalType.ByteArray, "BsonType")]
    [InlineData(ConvertedType.Date, PhysicalType.Int32, "DateType")]
    [InlineData(ConvertedType.Interval, PhysicalType.FixedLenByteArray, null)]
    public void EffectiveLogicalType_OfAConvertedType(ConvertedType converted, PhysicalType physical, string? expected)
    {
        var element = new SchemaElement
        {
            Name = "c", Type = physical, ConvertedType = converted, RepetitionType = FieldRepetitionType.Optional,
            TypeLength = physical == PhysicalType.FixedLenByteArray ? 12 : null,
        };

        Assert.Equal(expected, SchemaAnnotations.EffectiveLogicalType(element)?.GetType().Name);
    }

    public static TheoryData<ConvertedType, PhysicalType, ParquetLogicalType> ParameterisedCases() => new()
    {
        { ConvertedType.Int8, PhysicalType.Int32, new ParquetLogicalType.IntType(8, true) },
        { ConvertedType.Int16, PhysicalType.Int32, new ParquetLogicalType.IntType(16, true) },
        { ConvertedType.Int32, PhysicalType.Int32, new ParquetLogicalType.IntType(32, true) },
        { ConvertedType.Int64, PhysicalType.Int64, new ParquetLogicalType.IntType(64, true) },
        { ConvertedType.Uint8, PhysicalType.Int32, new ParquetLogicalType.IntType(8, false) },
        { ConvertedType.Uint16, PhysicalType.Int32, new ParquetLogicalType.IntType(16, false) },
        { ConvertedType.Uint32, PhysicalType.Int32, new ParquetLogicalType.IntType(32, false) },
        { ConvertedType.Uint64, PhysicalType.Int64, new ParquetLogicalType.IntType(64, false) },
        { ConvertedType.TimeMillis, PhysicalType.Int32, new ParquetLogicalType.TimeType(true, PTimeUnit.Millis) },
        { ConvertedType.TimeMicros, PhysicalType.Int64, new ParquetLogicalType.TimeType(true, PTimeUnit.Micros) },
        { ConvertedType.TimestampMillis, PhysicalType.Int64, new ParquetLogicalType.TimestampType(true, PTimeUnit.Millis) },
        { ConvertedType.TimestampMicros, PhysicalType.Int64, new ParquetLogicalType.TimestampType(true, PTimeUnit.Micros) },
        { ConvertedType.Decimal, PhysicalType.Int64, new ParquetLogicalType.DecimalType(3, 18) },
    };

    [Theory]
    [MemberData(nameof(ParameterisedCases))]
    public void EffectiveLogicalType_OfAParameterisedConvertedType(
        ConvertedType converted, PhysicalType physical, ParquetLogicalType expected)
    {
        var element = new SchemaElement
        {
            Name = "c", Type = physical, ConvertedType = converted, RepetitionType = FieldRepetitionType.Optional,
            Precision = converted == ConvertedType.Decimal ? 18 : null,
            Scale = converted == ConvertedType.Decimal ? 3 : null,
        };

        Assert.Equal(expected, SchemaAnnotations.EffectiveLogicalType(element));
    }

    /// <summary>
    /// The descriptor's own <see cref="SchemaElement"/> is left as written: a caller (Iceberg's projection, for one)
    /// that tells a real TIMESTAMP logical type from a legacy TIMESTAMP_MICROS can still tell them apart.
    /// </summary>
    [Fact]
    public void Descriptor_KeepsTheElementAsWritten()
    {
        var element = new SchemaElement
        {
            Name = "t", Type = PhysicalType.Int64, ConvertedType = ConvertedType.TimestampMicros,
            RepetitionType = FieldRepetitionType.Optional,
        };
        var root = new SchemaElement { Name = "schema", NumChildren = 1 };

        var column = Assert.Single(new SchemaDescriptor([root, element]).Columns);

        Assert.Null(column.SchemaElement.LogicalType);
        Assert.Equal(new ParquetLogicalType.TimestampType(true, PTimeUnit.Micros), column.EffectiveLogicalType);
    }

    // ───── Real converted-only fixtures ─────

    /// <summary>
    /// parquet-testing's legacy decimal fixtures, written by parquet-mr / Spark with only a converted type. Every
    /// value each holds is kept by an equality filter on it, and by the inequalities around it.
    /// </summary>
    [Theory]
    [InlineData("fixed_length_decimal_legacy.parquet")]
    [InlineData("int32_decimal.parquet")]
    [InlineData("int64_decimal.parquet")]
    [InlineData("byte_array_decimal.parquet")]
    public async Task LegacyDecimalFixture_EveryValueIsKept(string fileName)
    {
        string path = TestData.GetPath(fileName);
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var schema = await reader.GetSchemaAsync();
        var column = Assert.Single(schema.Columns);
        Assert.IsType<ParquetLogicalType.DecimalType>(column.EffectiveLogicalType);

        var all = await ReadAllAsync(path, filter: null, usePageIndex: false, idColumn: false);
        string name = column.Path[0];
        var values = all.SelectMany(b => Enumerable.Range(0, b.Length).Select(i => DecimalAt(b.Column(0), i)))
            .Where(v => v is not null).Select(v => v!.Value).Distinct().ToList();
        Assert.NotEmpty(values);

        foreach (decimal value in values)
        {
            foreach (var predicate in new Predicate[]
                     {
                         Ex.Equal(name, value), Ex.LessThanOrEqual(name, value), Ex.GreaterThanOrEqual(name, value),
                     })
            {
                int expected = all.Sum(b => new ArrowRowEvaluator().EvaluatePredicate(predicate, b) is var m
                    ? Enumerable.Range(0, b.Length).Count(i => m.GetValue(i) == true) : 0);
                var kept = await ReadAllAsync(path, predicate, usePageIndex: true, idColumn: false);
                int actual = kept.Sum(b => new ArrowRowEvaluator().EvaluatePredicate(predicate, b) is var m
                    ? Enumerable.Range(0, b.Length).Count(i => m.GetValue(i) == true) : 0);
                Assert.True(expected == actual, $"{fileName}: {predicate} kept {actual} of {expected} rows");
            }
        }
    }

    private static decimal? DecimalAt(IArrowArray array, int i) => array switch
    {
        Decimal32Array a => a.GetValue(i),
        Decimal64Array a => a.GetValue(i),
        Decimal128Array a => a.GetValue(i),
        Decimal256Array a => a.GetValue(i),
        _ => throw new InvalidOperationException(array.Data.DataType.Name),
    };

    // ───── The matrix file ─────

    private static readonly string[] MatrixColumns =
    [
        "dec32", "dec64", "dec128", "decba", "u8", "u16", "u32", "u32hi", "u64", "u64hi",
        "i8", "i16", "i32", "i64", "ts_ms", "ts_us", "utf8", "enum", "json", "interval", "bson",
#if NET6_0_OR_GREATER
        "date", "time_ms", "time_us",
#endif
    ];

    private static readonly DateTimeOffset Epoch2020 = new(2020, 1, 1, 0, 0, 0, TimeSpan.Zero);

    /// <summary>The columns EW writes logical types for; the rest gain theirs (or only a converted type) in the rewrite.</summary>
    private static RecordBatch MatrixBatch()
    {
        var k = Enumerable.Range(0, Rows).ToArray();
        return Columns(
            ("dec32", Decimal32((9, 2), k.Select(i => 125 * (i - 6)).ToArray())),
            ("dec64", Decimal64((18, 3), k.Select(i => 1500L * (i - 6)).ToArray())),
            ("dec128", Decimal128((20, 2), k.Select(i => 1.25m * (i - 6)).ToArray())),
            // Two-byte big-endian two's complement, all positive: byte order and numeric order agree, which is what
            // a writer of a BYTE_ARRAY decimal must ensure its statistics follow.
            ("decba", Binaries(k.Select(i => new[] { (byte)(i + 1), (byte)0 }).ToArray())),
            ("u8", new UInt8Array.Builder().AppendRange(k.Select(i => (byte)(10 + 20 * i))).Build()),
            ("u16", new UInt16Array.Builder().AppendRange(k.Select(i => (ushort)(32_760 + i))).Build()),
            ("u32", new UInt32Array.Builder().AppendRange(k.Select(i => 2_147_483_640u + (uint)i * 2)).Build()),
            ("u32hi", new UInt32Array.Builder().AppendRange(k.Select(i => 3_000_000_000u + (uint)i * 100_000_000)).Build()),
            ("u64", new UInt64Array.Builder().AppendRange(k.Select(i => (1UL << 63) - 6 + (ulong)i)).Build()),
            ("u64hi", new UInt64Array.Builder().AppendRange(k.Select(i => ulong.MaxValue - 20 + (ulong)i)).Build()),
            ("i8", new Int8Array.Builder().AppendRange(k.Select(i => (sbyte)(-60 + 10 * i))).Build()),
            ("i16", new Int16Array.Builder().AppendRange(k.Select(i => (short)(-30_000 + 5_000 * i))).Build()),
            ("i32", new Int32Array.Builder().AppendRange(k.Select(i => -6 + i)).Build()),
            ("i64", new Int64Array.Builder().AppendRange(k.Select(i => (long)(i - 6) << 40)).Build()),
            ("ts_ms", Timestamps(Apache.Arrow.Types.TimeUnit.Millisecond, k.Select(i => Epoch2020.AddHours(i)))),
            ("ts_us", Timestamps(Apache.Arrow.Types.TimeUnit.Microsecond, k.Select(i => Epoch2020.AddTicks(i * 15L)))),
            ("utf8", Strings(k.Select(i => "k" + (char)('a' + i)))),
            ("enum", Strings(k.Select(i => "E" + (char)('A' + i)))),
            ("json", Strings(k.Select(i => "{\"a\":" + i + "}"))),
            ("interval", FixedBinaries(12, k.Select(i => (byte)i))),
            ("bson", Binaries(k.Select(i => new[] { (byte)i, (byte)0x7f }).ToArray())),
            ("date", new Date32Array.Builder().AppendRange(k.Select(i => new DateTime(1969, 12, 25).AddDays(i))).Build()),
            ("time_ms", new Time32Array.Builder(new Time32Type(Apache.Arrow.Types.TimeUnit.Millisecond))
                .AppendRange(k.Select(i => 1000 * 60 * 60 * i + 7)).Build()),
            ("time_us", new Time64Array.Builder(new Time64Type(Apache.Arrow.Types.TimeUnit.Microsecond))
                .AppendRange(k.Select(i => 1_000_000L * 60 * 60 * i + 7)).Build()));
    }

    /// <summary>Converted types the rewrite adds: EW writes these columns with no annotation, or a string one.</summary>
    private static readonly Dictionary<string, ConvertedType> AddedConvertedTypes = new()
    {
        ["i32"] = ConvertedType.Int32,
        ["i64"] = ConvertedType.Int64,
        ["enum"] = ConvertedType.Enum,
        ["json"] = ConvertedType.Json,
        ["decba"] = ConvertedType.Decimal,
        ["interval"] = ConvertedType.Interval,
        ["bson"] = ConvertedType.Bson,
    };

    /// <summary>The logical types the control file carries for the columns <see cref="AddedConvertedTypes"/> names.</summary>
    private static readonly Dictionary<string, ParquetLogicalType?> AddedLogicalTypes = new()
    {
        ["i32"] = new ParquetLogicalType.IntType(32, true),
        ["i64"] = new ParquetLogicalType.IntType(64, true),
        ["enum"] = new ParquetLogicalType.EnumType(),
        ["json"] = new ParquetLogicalType.JsonType(),
        ["decba"] = new ParquetLogicalType.DecimalType(2, 5),
        ["interval"] = null, // INTERVAL has no logical type
        ["bson"] = new ParquetLogicalType.BsonType(),
    };

    private async Task<string> WriteMatrixFileAsync(bool pageIndex, bool strip)
    {
        string path = await WriteAsync(MatrixBatch(), RowsPerGroup, pageIndex);
        if (strip)
        {
            StripToConvertedTypes(path, converted: AddedConvertedTypes);
        }
        else
        {
            FooterRewrite.Rewrite(path, m => WithSchema(DropArrowSchema(m), e =>
            {
                if (!AddedConvertedTypes.TryGetValue(e.Name, out var converted))
                    return e;
                return Annotate(e, converted, AddedLogicalTypes[e.Name]);
            }));
        }

        return path;
    }

    /// <summary>Literals below, at, between, and above each column's values, under each comparison.</summary>
    private static IEnumerable<Predicate> Predicates(string column)
    {
        foreach (var literal in Literals(column))
        {
            yield return Ex.Equal(column, literal);
            yield return Ex.LessThan(column, literal);
            yield return Ex.LessThanOrEqual(column, literal);
            yield return Ex.GreaterThan(column, literal);
            yield return Ex.GreaterThanOrEqual(column, literal);
        }
    }

    private static IEnumerable<LiteralValue> Literals(string column) => column switch
    {
        "dec32" => Decimals(-7.50m, -7.00m, -1.30m, 0m, 1.25m, 5.00m, 6.25m, 7.00m),
        "dec64" => Decimals(-9.000m, -9.001m, -0.5m, 0m, 4.5m, 7.5m, 7.501m, 100m),
        "dec128" => Decimals(-7.50m, -7.51m, -1.30m, 0m, 1.25m, 5.00m, 6.25m, 7.00m),
        "decba" => Decimals(0m, 2.56m, 2.57m, 10.24m, 15.36m, 30.72m, 30.73m),
        "u8" => Of<uint>(0, 10, 11, 130, 150, 230, 231, 255).Concat(Of<int>(-1, 130)),
        "u16" => Of<uint>(0, 32_759, 32_760, 32_767, 32_768, 32_771, 32_772),
        "u32" => Of<uint>(0, 2_147_483_639, 2_147_483_640, 2_147_483_647, 2_147_483_648, 2_147_483_662, 2_147_483_663)
            .Concat(Of<long>(-1, 2_147_483_648)),
        "u32hi" => Of<uint>(10, 3_000_000_000, 3_000_000_001, 3_400_000_000, 4_100_000_000, 4_100_000_001, uint.MaxValue),
        "u64" => Of<ulong>(0, (1UL << 63) - 7, (1UL << 63) - 6, (1UL << 63) - 1, 1UL << 63, (1UL << 63) + 5, (1UL << 63) + 6)
            .Concat(Of<long>(-1, long.MaxValue)),
        "u64hi" => Of<ulong>(10, ulong.MaxValue - 21, ulong.MaxValue - 20, ulong.MaxValue - 14, ulong.MaxValue - 9,
            ulong.MaxValue),
        "i8" => Of<int>(-61, -60, -55, 0, 50, 51),
        "i16" => Of<int>(-30_001, -30_000, -1, 0, 25_000, 25_001),
        "i32" => Of<int>(-7, -6, -1, 0, 5, 6),
        "i64" => Of<long>(-(7L << 40), -(6L << 40), -1, 0, 5L << 40, 6L << 40),
        "ts_ms" => Times(Epoch2020.AddHours(-1), Epoch2020, Epoch2020.AddMinutes(30), Epoch2020.AddHours(5),
            Epoch2020.AddHours(11), Epoch2020.AddHours(12)),
        "ts_us" => Times(Epoch2020.AddTicks(-10), Epoch2020, Epoch2020.AddTicks(5), Epoch2020.AddTicks(60),
            Epoch2020.AddTicks(165), Epoch2020.AddTicks(170)),
        "utf8" or "enum" or "json" => column switch
        {
            "utf8" => Of<string>("", "ka", "kb", "kbb", "kl", "km", "zzzz"),
            "enum" => Of<string>("", "EA", "EAA", "EF", "EL", "EM"),
            _ => Of<string>("", "{\"a\":0}", "{\"a\":11}", "{\"a\":5}", "{\"a\":55}", "{\"a\":9}", "{\"b\":1}"),
        },
        "interval" => [LiteralValue.Of(new byte[12]), LiteralValue.Of(Enumerable.Repeat((byte)5, 12).ToArray())],
        "bson" => [LiteralValue.Of(new byte[] { 0, 0x7f }), LiteralValue.Of(new byte[] { 5, 0x7f }),
            LiteralValue.Of(new byte[] { 99 })],
#if NET6_0_OR_GREATER
        "date" => Dates(new DateOnly(1969, 12, 24), new DateOnly(1969, 12, 25), new DateOnly(1970, 1, 1),
            new DateOnly(1970, 1, 5), new DateOnly(1970, 1, 6)),
        "time_ms" => TimesOfDay(0, 7, 3_600_007, 39_600_007, 39_600_008),
        "time_us" => TimesOfDay(0, 7, 3_600_007, 39_600_007, 39_600_008),
#endif
        _ => throw new ArgumentOutOfRangeException(nameof(column)),
    };

    private static IEnumerable<LiteralValue> Decimals(params decimal[] values) => values.Select(LiteralValue.Of);

    private static IEnumerable<LiteralValue> Times(params DateTimeOffset[] values) => values.Select(LiteralValue.Of);

#if NET6_0_OR_GREATER
    private static IEnumerable<LiteralValue> Dates(params DateOnly[] values) => values.Select(LiteralValue.Of);

    // Whole-and-fractional milliseconds of the day; the TIME_MILLIS column holds h:00:00.007 for h in 0..11.
    private static IEnumerable<LiteralValue> TimesOfDay(params long[] millis) =>
        millis.Select(ms => LiteralValue.Of(new TimeOnly(ms * TimeSpan.TicksPerMillisecond)));
#endif

    private static IEnumerable<LiteralValue> Of<T>(params T[] values) => values.Select(v => v switch
    {
        int i => LiteralValue.Of(i),
        long l => LiteralValue.Of(l),
        uint u => LiteralValue.Of(u),
        ulong u => LiteralValue.Of(u),
        string s => LiteralValue.Of(s),
        _ => throw new ArgumentException(typeof(T).Name),
    });

    // ───── Writing and rewriting ─────

    private async Task<string> WriteAsync(RecordBatch batch, int rowsPerGroup, bool pageIndex)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            WritePageIndex = pageIndex,
            DataPageRowCountLimit = 2,
            BloomFilterColumns = batch.Schema.FieldsList.Select(f => f.Name).ToList(),
        };

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            for (int start = 0; start < batch.Length; start += rowsPerGroup)
                await writer.WriteRowGroupAsync(batch.Slice(start, Math.Min(rowsPerGroup, batch.Length - start)));
            await writer.CloseAsync();
        }

        return path;
    }

    /// <summary>
    /// Makes the footer a Spark 2.x / parquet-mr 1.10 one: no logical types, no ARROW:schema. <paramref name="converted"/>
    /// sets (or adds) converted types EW does not write, and <paramref name="edit"/> changes each chunk's metadata.
    /// </summary>
    private static void StripToConvertedTypes(
        string path, Dictionary<string, ConvertedType>? converted = null, Action<ColumnMetaData>? edit = null)
    {
        FooterRewrite.Rewrite(path, m =>
        {
            if (edit is not null)
                EditChunks(m, edit);
            return WithSchema(DropArrowSchema(m), e =>
                converted is not null && converted.TryGetValue(e.Name, out var c)
                    ? Annotate(e, c, logical: null)
                    : e.LogicalType is null ? e : FooterRewrite.With(e, nameof(SchemaElement.LogicalType), null));
        });
    }

    private static void EditChunks(FileMetaData metadata, Action<ColumnMetaData> edit)
    {
        foreach (var rowGroup in metadata.RowGroups)
            foreach (var chunk in rowGroup.Columns)
                edit(chunk.MetaData!);
    }

    private static SchemaElement Annotate(SchemaElement e, ConvertedType converted, ParquetLogicalType? logical)
    {
        e = FooterRewrite.With(e, nameof(SchemaElement.ConvertedType), converted);
        e = FooterRewrite.With(e, nameof(SchemaElement.LogicalType), logical);
        if (converted == ConvertedType.Decimal && e.Precision is null)
        {
            e = FooterRewrite.With(e, nameof(SchemaElement.Precision), 5);
            e = FooterRewrite.With(e, nameof(SchemaElement.Scale), 2);
        }

        return e;
    }

    private static FileMetaData WithSchema(FileMetaData m, Func<SchemaElement, SchemaElement> edit) =>
        FooterRewrite.With(m, nameof(FileMetaData.Schema), m.Schema.Select(e => e.Type is null ? e : edit(e)).ToList());

    private static FileMetaData DropArrowSchema(FileMetaData m) =>
        FooterRewrite.With(m, nameof(FileMetaData.KeyValueMetadata),
            m.KeyValueMetadata?.Where(kv => kv.Key != "ARROW:schema").ToList());

    // ───── Reading ─────

    private static async Task<List<RecordBatch>> ReadAllAsync(
        string path, Predicate? filter, bool usePageIndex, bool idColumn = true)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false, new ParquetReadOptions
        {
            Filter = filter,
            FilterUsePageIndex = usePageIndex,
            FilterUseBloomFilters = true,
        });
        var batches = new List<RecordBatch>();
        await foreach (var batch in reader.ReadAllAsync())
            batches.Add(batch);
        return batches;
    }

    /// <summary>The ids of the rows <paramref name="predicate"/> holds for, in file order.</summary>
    private static IReadOnlyList<int> Matching(IEnumerable<RecordBatch> batches, Predicate predicate)
    {
        var ids = new List<int>();
        foreach (var batch in batches)
        {
            var id = (Int32Array)batch.Column("id");
            var matches = TimeMatches(predicate, batch)
                ?? ToBools(new ArrowRowEvaluator().EvaluatePredicate(predicate, batch));
            for (int i = 0; i < batch.Length; i++)
            {
                if (matches[i])
                    ids.Add(id.GetValue(i)!.Value);
            }
        }

        return ids;
    }

    private static bool[] ToBools(BooleanArray array) =>
        Enumerable.Range(0, array.Length).Select(i => array.GetValue(i) == true).ToArray();

    /// <summary>
    /// The row evaluator takes no TIME column, so those comparisons are evaluated here: null for any other predicate.
    /// </summary>
    private static bool[]? TimeMatches(Predicate predicate, RecordBatch batch)
    {
#if NET6_0_OR_GREATER
        if (predicate is not ComparisonPredicate
            {
                Left: UnboundReference column, Right: LiteralExpression { Value.Type: LiteralValue.Kind.TimeOnly } literal,
            } comparison)
        {
            return null;
        }

        var array = batch.Column(column.Name);
        long target = literal.Value.AsTimeOnly.Ticks;
        var result = new bool[batch.Length];
        for (int i = 0; i < batch.Length; i++)
        {
            long? ticks = array switch
            {
                Time32Array t => t.GetValue(i) * TimeSpan.TicksPerMillisecond,
                Time64Array t => t.GetValue(i) * 10,
                _ => throw new InvalidOperationException(array.Data.DataType.Name),
            };
            if (ticks is not { } value)
                continue;
            int c = value.CompareTo(target);
            result[i] = comparison.Op switch
            {
                ComparisonOperator.Equal => c == 0,
                ComparisonOperator.LessThan => c < 0,
                ComparisonOperator.LessThanOrEqual => c <= 0,
                ComparisonOperator.GreaterThan => c > 0,
                ComparisonOperator.GreaterThanOrEqual => c >= 0,
                _ => throw new InvalidOperationException(comparison.Op.ToString()),
            };
        }

        return result;
#else
        return null;
#endif
    }

    private static async Task<int> CountMatchesAsync(string path, Predicate predicate)
    {
        var batches = await ReadAllAsync(path, predicate, usePageIndex: true);
        return batches.Sum(b =>
        {
            var m = new ArrowRowEvaluator().EvaluatePredicate(predicate, b);
            return Enumerable.Range(0, b.Length).Count(i => m.GetValue(i) == true);
        });
    }

    private static async Task<BitArray> CandidateRowGroupsAsync(string path, Predicate predicate)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false,
            new ParquetReadOptions { FilterUseBloomFilters = true });
        return await reader.GetCandidateRowGroupsAsync(predicate);
    }

    private static async Task<IReadOnlyList<RowRange>> CandidateRowRangesAsync(string path, int rowGroup, Predicate predicate)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        return await reader.GetCandidateRowRangesAsync(rowGroup, predicate);
    }

    /// <summary>The first row group's decoded bounds for <paramref name="column"/>.</summary>
    private static async Task<(LiteralValue? Min, LiteralValue? Max)> BoundsAsync(string path, string column)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var accessor = new ParquetStatisticsAccessor(await reader.GetSchemaAsync());
        return (accessor.GetMinValue(metadata.RowGroups[0], [column]),
            accessor.GetMaxValue(metadata.RowGroups[0], [column]));
    }

    // ───── Building batches ─────

    /// <summary>A batch of the given columns, with an <c>id</c> column (0, 1, ...) first.</summary>
    private static RecordBatch Columns(params (string Name, IArrowArray Array)[] columns)
    {
        int length = columns[0].Array.Length;
        var id = new Int32Array.Builder().AppendRange(Enumerable.Range(0, length)).Build();
        var schema = new Apache.Arrow.Schema.Builder().Field(new Field("id", Int32Type.Default, nullable: false));
        foreach (var (name, array) in columns)
            schema.Field(new Field(name, array.Data.DataType, nullable: true));
        return new RecordBatch(schema.Build(), [id, .. columns.Select(c => c.Array)], length);
    }

    private static Decimal32Array Decimal32((int Precision, int Scale) type, params int[] unscaled)
    {
        var bytes = new byte[unscaled.Length * 4];
        for (int i = 0; i < unscaled.Length; i++)
            BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(i * 4), unscaled[i]);
        return new Decimal32Array(new ArrayData(new Decimal32Type(type.Precision, type.Scale), unscaled.Length, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
    }

    private static Decimal64Array Decimal64((int Precision, int Scale) type, params long[] unscaled)
    {
        var bytes = new byte[unscaled.Length * 8];
        for (int i = 0; i < unscaled.Length; i++)
            BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(i * 8), unscaled[i]);
        return new Decimal64Array(new ArrayData(new Decimal64Type(type.Precision, type.Scale), unscaled.Length, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
    }

    private static Decimal128Array Decimal128((int Precision, int Scale) type, params decimal[] values)
    {
        var builder = new Decimal128Array.Builder(new Decimal128Type(type.Precision, type.Scale));
        foreach (decimal value in values)
            builder.Append(value);
        return builder.Build();
    }

    private static BinaryArray Binaries(byte[][] values)
    {
        var builder = new BinaryArray.Builder();
        foreach (var value in values)
            builder.Append(value.AsSpan());
        return builder.Build();
    }

    private static FixedSizeBinaryArray FixedBinaries(int width, IEnumerable<byte> fills)
    {
        var fillList = fills.ToList();
        var bytes = new byte[fillList.Count * width];
        for (int i = 0; i < fillList.Count; i++)
            bytes.AsSpan(i * width, width).Fill(fillList[i]);
        return new FixedSizeBinaryArray(new ArrayData(new FixedSizeBinaryType(width), fillList.Count, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
    }

    private static StringArray Strings(IEnumerable<string> values) => new StringArray.Builder().AppendRange(values).Build();

    private static TimestampArray Timestamps(Apache.Arrow.Types.TimeUnit unit, IEnumerable<DateTimeOffset> values)
    {
        var builder = new TimestampArray.Builder(new TimestampType(unit, "UTC"));
        foreach (var value in values)
            builder.Append(value);
        return builder.Build();
    }

    private static byte[] Int32Bytes(int value)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, value);
        return bytes;
    }

    private static byte[] Int64Bytes(long value)
    {
        var bytes = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(bytes, value);
        return bytes;
    }
}
