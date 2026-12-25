// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Numerics;
using System.Text;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Tests.Values;

/// <summary>Variant bounds (#1240): the path spelling, and the encoding as Iceberg Java 1.12 writes it.</summary>
public class VariantBoundsTests
{
    // Spark's variant_shred bounds (the corpus manifest): $['n'] int8 1..20, $['price'] decimal4 1.25..25.00.
    private static readonly byte[] SparkLower = Convert.FromBase64String("EQIABhAkWyduJ10kWydwcmljZSddAgIAAQACCAwBIAJ9AAAA");
    private static readonly byte[] SparkUpper = Convert.FromBase64String("EQIABhAkWyduJ10kWydwcmljZSddAgIAAQACCAwUIALECQAA");

    [Theory]
    [InlineData(new string[0], "$")]
    [InlineData(new[] { "a", "b" }, "$['a']['b']")]
    [InlineData(new[] { "user.name" }, "$['user.name']")]
    [InlineData(new[] { "it's" }, "$['it\\'s']")]
    [InlineData(new[] { "a\\b" }, "$['a\\\\b']")]
    [InlineData(new[] { "\b\t\f\n\r" }, "$['\\b\\t\\f\\n\\r']")]
    [InlineData(new[] { "\u0001\u001f" }, "$['\\u0001\\u001f']")]
    [InlineData(new[] { "[*]\"$" }, "$['[*]\"$']")]
    [InlineData(new[] { "\U0001F600\u00e9\u007f" }, "$['\U0001F600\u00e9\u007f']")]
    public void NormalizedPathIsJavas(string[] fields, string expected) =>
        Assert.Equal(expected, VariantBounds.NormalizedPath(fields));

    [Fact]
    public void NormalizedPathRefusesALoneSurrogate() =>
        Assert.Null(VariantBounds.NormalizedPath(["a\ud800"]));

    [Fact]
    public void SparksBoundsDecode()
    {
        Assert.True(VariantBounds.TryGetBound(SparkLower, "$['n']", out var n));
        Assert.Equal(LiteralValue.Of(1), n.ToLiteral("int"));
        Assert.True(VariantBounds.TryGetBound(SparkUpper, "$['n']", out n));
        Assert.Equal(LiteralValue.Of(20), n.ToLiteral("int"));
        Assert.True(VariantBounds.TryGetBound(SparkUpper, "$['price']", out var price));
        Assert.Equal(VariantBoundKind.Decimal, price.Kind);
        Assert.Equal(0, LiteralValue.Of(25.00m).CompareTo(price.ToLiteral("decimal(4,2)")!.Value));
        Assert.False(VariantBounds.TryGetBound(SparkLower, "$['event']", out _));
        Assert.False(VariantBounds.TryGetBound(SparkLower, "$.n", out _));
    }

    [Fact]
    public void EncodingSparksPathsGivesSparksBytes()
    {
        var lower = new Dictionary<string, byte[]>
        {
            ["$['price']"] = VariantBounds.EncodeDecimal(VariantBounds.Decimal4, 125, 2),
            ["$['n']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 1),
        };
        var upper = new Dictionary<string, byte[]>
        {
            ["$['n']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 20),
            ["$['price']"] = VariantBounds.EncodeDecimal(VariantBounds.Decimal4, 2500, 2),
        };
        var (lo, hi) = VariantBounds.Encode(lower, upper)!.Value;
        Assert.Equal(SparkLower, lo);
        Assert.Equal(SparkUpper, hi);
    }

    [Fact]
    public void NoPathsEncodeNothing() => Assert.Null(VariantBounds.Encode(new Dictionary<string, byte[]>(), new Dictionary<string, byte[]>()));

    public static TheoryData<byte[], VariantBoundKind, string, object> Primitives => new()
    {
        { VariantBounds.EncodeBoolean(true), VariantBoundKind.Boolean, "boolean", true },
        { VariantBounds.EncodeBoolean(false), VariantBoundKind.Boolean, "boolean", false },
        { VariantBounds.EncodeInteger(VariantBounds.Int8, -128), VariantBoundKind.Int8, "int", -128 },
        { VariantBounds.EncodeInteger(VariantBounds.Int16, -30_000), VariantBoundKind.Int16, "int", -30_000 },
        { VariantBounds.EncodeInteger(VariantBounds.Int32, int.MinValue), VariantBoundKind.Int32, "int", int.MinValue },
        { VariantBounds.EncodeInteger(VariantBounds.Int64, long.MaxValue), VariantBoundKind.Int64, "bigint", long.MaxValue },
        { VariantBounds.EncodeFloat(-1.5f), VariantBoundKind.Float, "float", -1.5f },
        { VariantBounds.EncodeDouble(1e300), VariantBoundKind.Double, "double", 1e300 },
        { VariantBounds.EncodeString(Encoding.UTF8.GetBytes("short")), VariantBoundKind.String, "string", "short" },
        { VariantBounds.EncodeString(Encoding.UTF8.GetBytes(new string('x', 64))), VariantBoundKind.String, "string", new string('x', 64) },
    };

    [Theory]
    [MemberData(nameof(Primitives))]
    public void PrimitivesRoundTrip(byte[] encoded, VariantBoundKind kind, string target, object expected)
    {
        var bounds = Single(encoded);
        Assert.True(VariantBounds.TryGetBound(bounds, "$['p']", out var bound));
        Assert.Equal(kind, bound.Kind);
        var literal = expected switch
        {
            bool b => LiteralValue.Of(b),
            int i => LiteralValue.Of(i),
            long l => LiteralValue.Of(l),
            float f => LiteralValue.Of(f),
            double d => LiteralValue.Of(d),
            string s => LiteralValue.Of(s),
            _ => throw new ArgumentException(expected.GetType().Name),
        };
        Assert.Equal(literal, bound.ToLiteral(target));
    }

    [Fact]
    public void StringsUpTo63BytesAreShortStrings()
    {
        Assert.Equal(1 + 63, VariantBounds.EncodeString(new byte[63]).Length);
        Assert.Equal(0b01 | (63 << 2), VariantBounds.EncodeString(new byte[63])[0]);
        Assert.Equal(5 + 64, VariantBounds.EncodeString(new byte[64]).Length);
    }

    [Theory]
    [InlineData(-1L, 4)]
    [InlineData(123_456_789_012L, 8)]
    public void DecimalsSignExtend(long unscaled, int width)
    {
        int type = width == 4 ? VariantBounds.Decimal4 : VariantBounds.Decimal8;
        Assert.True(VariantBounds.TryGetBound(Single(VariantBounds.EncodeDecimal(type, unscaled, 3)), "$['p']", out var bound));
        Assert.Equal(VariantBoundKind.Decimal, bound.Kind);
        Assert.NotNull(bound.ToLiteral("decimal(38,3)"));

        var big = BigInteger.Parse("-12345678901234567890123456789");
        Assert.True(VariantBounds.TryGetBound(Single(VariantBounds.EncodeDecimal(VariantBounds.Decimal16, big, 5)), "$['p']", out var wide));
        Assert.Equal(VariantBoundKind.Decimal, wide.Kind);
    }

    [Fact]
    public void TypesWithoutAVariantBoundDecline()
    {
        Assert.False(VariantBounds.TryGetBound(Single(VariantBounds.EncodeBinary([1, 2])), "$['p']", out _));
        Assert.False(VariantBounds.TryGetBound(Single(VariantBounds.EncodeUuid(new byte[16])), "$['p']", out _));
        Assert.False(VariantBounds.TryGetBound(Single(VariantBounds.EncodeFixed(VariantBounds.Time, 5)), "$['p']", out _));
        Assert.False(VariantBounds.TryGetBound(Single(VariantBounds.EncodeFixed(VariantBounds.TimestampNanos, 5)), "$['p']", out _));
        Assert.False(VariantBounds.TryGetBound(Single(VariantBounds.EncodeDouble(double.NaN)), "$['p']", out _));
        Assert.False(VariantBounds.TryGetBound(Single(VariantBounds.EncodeFloat(float.NaN)), "$['p']", out _));
    }

    [Fact]
    public void TemporalBoundsDecode()
    {
        Assert.True(VariantBounds.TryGetBound(Single(VariantBounds.EncodeFixed(VariantBounds.Date, 1)), "$['p']", out var date));
        Assert.Equal(VariantBoundKind.Date, date.Kind);
        Assert.True(VariantBounds.TryGetBound(Single(VariantBounds.EncodeFixed(VariantBounds.Timestamp, 1)), "$['p']", out var ts));
        Assert.Equal(VariantBoundKind.Timestamp, ts.Kind);
        Assert.True(VariantBounds.TryGetBound(Single(VariantBounds.EncodeFixed(VariantBounds.TimestampNtz, 1)), "$['p']", out var ntz));
        Assert.Equal(VariantBoundKind.TimestampNtz, ntz.Kind);
    }

    [Fact]
    public void PathsSortInJavasStringOrderAndEitherSideMayLackOne()
    {
        // UTF-16 order: U+FF5E sorts above U+1F600's high surrogate (U+D83D), where UTF-8 byte order is the reverse.
        var lower = new Dictionary<string, byte[]>
        {
            ["$['\uff5e']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 1),
            ["$['\U0001F600']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 2),
            ["$['a']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 3),
        };
        var upper = new Dictionary<string, byte[]> { ["$['a']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 4) };
        var (lo, hi) = VariantBounds.Encode(lower, upper)!.Value;

        Assert.Equal(lo.Take(Metadata(lo)), hi.Take(Metadata(hi)));
        Assert.Equal(0b0001_0001, lo[0]); // version 1, sorted, 1-byte offsets
        string dictionary = Encoding.UTF8.GetString(lo, 1 + 1 + (4 * 1), Metadata(lo) - 6);
        Assert.Equal("$['a']$['\U0001F600']$['\uff5e']", dictionary);
        foreach (var (key, value) in lower)
        {
            Assert.True(VariantBounds.TryGetBound(lo, key, out var bound));
            Assert.Equal((long)(sbyte)value[1], bound.AsInteger);
        }

        Assert.True(VariantBounds.TryGetBound(hi, "$['a']", out var a));
        Assert.Equal(4, a.AsInteger);
        Assert.False(VariantBounds.TryGetBound(hi, "$['\uff5e']", out _));
    }

    [Fact]
    public void ManyPathsTakeWiderOffsetsAndALargeObject()
    {
        var lower = new Dictionary<string, byte[]>();
        for (int i = 0; i < 300; i++)
            lower[$"$['field{i:D3}']"] = VariantBounds.EncodeString(Encoding.UTF8.GetBytes(new string('v', 40)));
        var (lo, _) = VariantBounds.Encode(lower, lower)!.Value;
        Assert.Equal(0b0101_0001, lo[0]); // 2-byte offsets: the strings are 3,900 bytes
        int o = Metadata(lo);
        Assert.Equal(0b0101_0110, lo[o]); // large, 2-byte field ids, 2-byte offsets, an object
        Assert.True(VariantBounds.TryGetBound(lo, "$['field299']", out var last));
        Assert.Equal(new string('v', 40), last.ToLiteral("string")!.Value.AsString);
    }

    [Fact]
    public void MalformedBoundsDecline()
    {
        Assert.False(VariantBounds.TryGetBound([], "$['n']", out _));
        Assert.False(VariantBounds.TryGetBound([0xFF, 0xFF, 0xFF], "$['n']", out _));
        for (int length = 1; length < SparkLower.Length; length++)
            Assert.False(VariantBounds.TryGetBound(SparkLower.Take(length).ToArray(), "$['price']", out _), $"cut at {length}");
        // A primitive, not an object.
        Assert.False(VariantBounds.TryGetBound([0x01, 0x00, 0x00, 0x0C, 0x01], "$", out _));
    }

    [Fact]
    public void AFieldIsReadOnlyWithinItsOwnSlice()
    {
        // $['a'] holds an int32 header and nothing more; the 4 bytes after it are $['b']'s. They must not be read as
        // a's value (#1253 review).
        byte[] headerOnly = [VariantBounds.Int32 << 2];
        var fields = new Dictionary<string, byte[]>
        {
            ["$['a']"] = headerOnly,
            ["$['b']"] = VariantBounds.EncodeInteger(VariantBounds.Int32, 5),
        };
        var (lo, _) = VariantBounds.Encode(fields, fields)!.Value;
        Assert.False(VariantBounds.TryGetBound(lo, "$['a']", out _));
        Assert.True(VariantBounds.TryGetBound(lo, "$['b']", out var b));
        Assert.Equal(5, b.AsInteger);
    }

    [Theory]
    [InlineData(new byte[] { VariantBounds.Int32 << 2, 5, 0, 0, 0, 9 })] // an int32 and a stray byte
    [InlineData(new byte[] { VariantBounds.True << 2, 1 })] // a boolean has no payload
    [InlineData(new byte[] { (2 << 2) | 0b01, (byte)'a', (byte)'b', (byte)'c' })] // a 2-byte short string in 3
    [InlineData(new byte[] { VariantBounds.String << 2, 1, 0, 0, 0, (byte)'a', (byte)'b' })] // a 1-byte string in 2
    [InlineData(new byte[] { VariantBounds.Decimal4 << 2, 2, 1, 0, 0, 0, 0 })] // a decimal4 and a stray byte
    public void APrimitiveThatDoesNotFillItsSliceDeclines(byte[] value)
    {
        // Java writes values back to back, so a well-formed primitive fills its field's slice exactly (#1253 review).
        Assert.False(VariantBounds.TryGetBound(Single(value), "$['p']", out _));
    }

    [Fact]
    public void ADictionarySizeThatWouldWrapDeclines()
    {
        var fields = new Dictionary<string, byte[]> { ["$['a']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 1) };
        var (lo, _) = VariantBounds.Encode(fields, fields)!.Value;
        Assert.True(VariantBounds.TryGetBound(lo, "$['a']", out _));

        // Re-lay the metadata with 4-byte offsets and a dictionary size of 0x40000001. Unchecked, (size + 1) * 4
        // wraps to 8 and size * 4 to 4: exactly a one-entry dictionary's layout. The size must be refused, not
        // wrapped into that layout (#1253 review).
        int nameLength = lo[3];
        int metadataLength = 1 + 1 + 2 + nameLength;
        byte[] Relaid(int size)
        {
            var bytes = new List<byte> { (byte)(0b11_000000 | 1) };
            bytes.AddRange(BitConverter.GetBytes(size));
            bytes.AddRange(BitConverter.GetBytes(0));
            bytes.AddRange(BitConverter.GetBytes(nameLength));
            bytes.AddRange(lo.Skip(4).Take(nameLength));
            bytes.AddRange(lo.Skip(metadataLength));
            return bytes.ToArray();
        }

        Assert.True(VariantBounds.TryGetBound(Relaid(1), "$['a']", out _)); // the honest re-lay reads
        Assert.False(VariantBounds.TryGetBound(Relaid(0x40000001), "$['a']", out _));
    }

    [Fact]
    public void AnObjectWithAnyOffsetOutsideItsDataDeclines()
    {
        var fields = new Dictionary<string, byte[]>
        {
            ["$['a']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 1),
            ["$['b']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 2),
            ["$['c']"] = VariantBounds.EncodeInteger(VariantBounds.Int8, 3),
        };
        var (lo, _) = VariantBounds.Encode(fields, fields)!.Value;
        Assert.True(VariantBounds.TryGetBound(lo, "$['a']", out _));

        // The offsets are 0, 2, 4 and the data size 6, before the 6 data bytes. Point c's past the data: a's slice is
        // still sound, but the object is malformed, so nothing in it is a bound (#1253 review).
        int cOffset = lo.Length - 6 - 2;
        Assert.Equal(4, lo[cOffset]);
        lo[cOffset] = 7;
        Assert.False(VariantBounds.TryGetBound(lo, "$['a']", out _));
    }

    [Fact]
    public void AnObjectDeclaringMoreDataThanTheBufferHoldsDeclines()
    {
        // Spark's lower bound with two bytes of padding, then the object's data size raised past the buffer.
        byte[] padded = [.. SparkLower, 0, 0];
        Assert.True(VariantBounds.TryGetBound(padded, "$['n']", out _));
        int dataSizeAt = SparkLower.Length - 8 - 1; // the last of the three 1-byte offsets, before 8 bytes of values
        Assert.Equal(8, padded[dataSizeAt]);
        padded[dataSizeAt] = 11;
        Assert.False(VariantBounds.TryGetBound(padded, "$['n']", out _));
    }

    private static byte[] Single(byte[] value)
    {
        var map = new Dictionary<string, byte[]> { ["$['p']"] = value };
        return VariantBounds.Encode(map, map)!.Value.Lower;
    }

    /// <summary>The metadata's length, with 1-byte offsets.</summary>
    private static int Metadata(byte[] bounds)
    {
        int offsetSize = ((bounds[0] >> 6) & 3) + 1;
        int count = Read(bounds, 1, offsetSize);
        int strings = 1 + offsetSize + ((count + 1) * offsetSize);
        return strings + Read(bounds, 1 + offsetSize + (count * offsetSize), offsetSize);
    }

    private static int Read(byte[] b, int offset, int size)
    {
        int v = 0;
        for (int i = 0; i < size; i++)
            v |= b[offset + i] << (8 * i);
        return v;
    }

    [Fact]
    public void EveryPathReadsBack_WithItsEncodedPrimitive()
    {
        Assert.True(VariantBounds.TryGetBounds(SparkLower, out var spark));
        Assert.All(spark, p =>
        {
            Assert.True(VariantBounds.TryGetBound(SparkLower, p.Key, out var one));
            Assert.Equal(one, p.Value.Bound);
        });
        Assert.Contains("$['price']", spark.Keys);

        // A bound VariantBound does not hold is left out; the others, and an upper object lacking a path, read.
        var lower = new Dictionary<string, byte[]>
        {
            ["$['a']"] = VariantBounds.EncodeInteger(VariantBounds.Int16, 300),
            ["$['b']"] = VariantBounds.EncodeBinary([1, 2]),
            ["$['c']"] = VariantBounds.EncodeString(new byte[70]),
        };
        var upper = new Dictionary<string, byte[]> { ["$['c']"] = VariantBounds.EncodeString("z"u8) };
        var (lo, hi) = VariantBounds.Encode(lower, upper)!.Value;
        Assert.True(VariantBounds.TryGetBounds(lo, out var paths));
        Assert.Equal(["$['a']", "$['c']"], paths.Keys.OrderBy(k => k, StringComparer.Ordinal));
        Assert.Equal(lower["$['a']"], paths["$['a']"].Encoded);
        Assert.Equal(lower["$['c']"], paths["$['c']"].Encoded);
        Assert.True(VariantBounds.TryGetBounds(hi, out paths));
        Assert.Equal("z", Assert.Single(paths).Value.Bound.AsString);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void APathNamedTwiceIsRefused_EvenWhenOneOfItsValuesIsSkipped(bool skippedFirst)
    {
        // Two dictionary entries, both "$": one bounds it with an integer, the other with a NaN.
        byte[] integer = VariantBounds.EncodeInteger(VariantBounds.Int8, 5);
        byte[] nan = VariantBounds.EncodeDouble(double.NaN);
        var (first, second) = skippedFirst ? (nan, integer) : (integer, nan);
        byte[] bounds =
        [
            0x01, 2, 0, 1, 2, (byte)'$', (byte)'$',
            0x02, 2, 0, 1, 0, (byte)first.Length, (byte)(first.Length + second.Length), .. first, .. second,
        ];
        Assert.False(VariantBounds.TryGetBounds(bounds, out _));
    }

    [Fact]
    public void PathsSharingAValueEachReadIt()
    {
        // a and c share the int32, which ends where the int8 starts; b and d share that, which ends with the data.
        byte[] first = VariantBounds.EncodeInteger(VariantBounds.Int32, 70_000);
        byte[] last = VariantBounds.EncodeInteger(VariantBounds.Int8, 5);
        byte at = (byte)first.Length;
        byte[] bounds =
        [
            0x01, 4, 0, 1, 2, 3, 4, .. "abcd"u8,
            0x02, 4, 0, 1, 2, 3, 0, at, 0, at, (byte)(first.Length + last.Length), .. first, .. last,
        ];
        Assert.True(VariantBounds.TryGetBounds(bounds, out var paths));
        Assert.Equal(4, paths.Count);
        Assert.Equal(first, paths["a"].Encoded);
        Assert.Equal(last, paths["b"].Encoded);
        Assert.Equal(first, paths["c"].Encoded);
        Assert.Equal(last, paths["d"].Encoded);
    }

    [Fact]
    public void MalformedBoundsReadAsNone()
    {
        Assert.False(VariantBounds.TryGetBounds([], out _));
        for (int length = 0; length < SparkLower.Length; length++)
            Assert.False(VariantBounds.TryGetBounds(SparkLower.Take(length).ToArray(), out _));
    }
}
