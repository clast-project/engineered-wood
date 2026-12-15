// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Arrow;

namespace EngineeredWood.Core.Tests.Arrow;

/// <summary>
/// <see cref="Int64ArrayWriter"/> and <see cref="BooleanArrayWriter"/> (#1187) build what the Arrow builders build from
/// the same appends, writing the buffers directly: the oracle here is the builder itself, value by value and null by
/// null, with no validity bitmap when nothing is null.
/// </summary>
public class ArrayWritersTests
{
    // Which rows are null, by pattern: none, the first, the last, one in the middle, every third, all.
    public static TheoryData<string, int> Patterns()
    {
        var data = new TheoryData<string, int>();
        foreach (string pattern in new[] { "none", "first", "last", "middle", "every third", "all" })
        {
            foreach (int length in new[] { 0, 1, 7, 8, 9, 64, 1_000 })
                data.Add(pattern, length);
        }

        return data;
    }

    private static bool IsNull(string pattern, int row, int length) => pattern switch
    {
        "none" => false,
        "first" => row == 0,
        "last" => row == length - 1,
        "middle" => row == length / 2,
        "every third" => row % 3 == 1,
        "all" => true,
        _ => throw new ArgumentOutOfRangeException(nameof(pattern)),
    };

    [Theory]
    [MemberData(nameof(Patterns))]
    public void Int64MatchesTheBuilder(string pattern, int length)
    {
        var builder = new Int64Array.Builder();
        var writer = new Int64ArrayWriter(length);
        for (int i = 0; i < length; i++)
        {
            long value = (i * 7919L) - 1_000_000_000_000L;
            if (IsNull(pattern, i, length))
            {
                builder.AppendNull();
                writer.AppendNull();
            }
            else
            {
                builder.Append(value);
                writer.Append(value);
            }
        }

        using var expected = builder.Build();
        using var actual = writer.Build();
        Assert.Equal(length, actual.Length);
        Assert.Equal(expected.NullCount, actual.NullCount);
        for (int i = 0; i < length; i++)
            Assert.Equal(expected.GetValue(i), actual.GetValue(i));
        if (actual.NullCount == 0)
            Assert.True(actual.NullBitmapBuffer.IsEmpty);
    }

    [Theory]
    [MemberData(nameof(Patterns))]
    public void BooleanMatchesTheBuilder(string pattern, int length)
    {
        var builder = new BooleanArray.Builder();
        var writer = new BooleanArrayWriter(length);
        for (int i = 0; i < length; i++)
        {
            bool value = i % 5 is 0 or 3;
            if (IsNull(pattern, i, length))
            {
                builder.AppendNull();
                writer.AppendNull();
            }
            else
            {
                builder.Append(value);
                writer.Append(value);
            }
        }

        using var expected = builder.Build();
        using var actual = writer.Build();
        Assert.Equal(length, actual.Length);
        Assert.Equal(expected.NullCount, actual.NullCount);
        for (int i = 0; i < length; i++)
            Assert.Equal(expected.GetValue(i), actual.GetValue(i));
        if (actual.NullCount == 0)
            Assert.True(actual.NullBitmapBuffer.IsEmpty);
    }

    [Fact]
    public void NullableAppendsTakeTheirValueOrANull()
    {
        var writer = new Int64ArrayWriter(3);
        writer.Append((long?)5);
        writer.Append((long?)null);
        writer.Append(-1L);
        using var array = writer.Build();
        Assert.Equal([5L, null, -1L], Enumerable.Range(0, 3).Select(i => array.GetValue(i)));
    }

    [Fact]
    public void FewerAppendsThanTheCapacityBuildThoseRows()
    {
        var writer = new Int64ArrayWriter(10);
        writer.Append(1L);
        writer.AppendNull();
        writer.Append(3L);
        using var array = writer.Build();
        Assert.Equal(3, array.Length);
        Assert.Equal(1, array.NullCount);
        Assert.Equal([1L, null, 3L], Enumerable.Range(0, 3).Select(i => array.GetValue(i)));
    }

    [Fact]
    public void AppendingPastTheCapacityThrows()
    {
        var int64 = new Int64ArrayWriter(2);
        int64.Append(1L);
        int64.Append(2L);
        Assert.ThrowsAny<Exception>(() => int64.Append(3L));
        Assert.Throws<InvalidOperationException>(() => int64.AppendNull());

        var boolean = new BooleanArrayWriter(1);
        boolean.Append(true);
        Assert.Throws<InvalidOperationException>(() => boolean.Append(false));
        Assert.Throws<InvalidOperationException>(() => boolean.AppendNull());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(13)]
    [InlineData(64)]
    public void AllNullIsEveryRowNull(int length)
    {
        using var array = Int64ArrayWriter.AllNull(length);
        Assert.Equal(length, array.Length);
        Assert.Equal(length, array.NullCount);
        for (int i = 0; i < length; i++)
            Assert.Null(array.GetValue(i));
    }

    [Theory]
    [InlineData(true, 0)]
    [InlineData(true, 13)]
    [InlineData(false, 13)]
    [InlineData(true, 64)]
    public void RepeatIsTheValueOnEveryRow(bool value, int length)
    {
        using var array = BooleanArrayWriter.Repeat(value, length);
        Assert.Equal(length, array.Length);
        Assert.Equal(0, array.NullCount);
        for (int i = 0; i < length; i++)
            Assert.Equal(value, array.GetValue(i));

        // The bits past the length stay clear, as a builder leaves them.
        if (length % 8 != 0)
            Assert.Equal(0, array.ValueBuffer.Span[length / 8] >> (length % 8));
    }
}
