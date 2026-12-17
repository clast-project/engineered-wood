// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Memory;
using Apache.Arrow.Scalars;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;

namespace EngineeredWood.Core.Tests.Arrow;

/// <summary>
/// A gather that fails part-way releases what it built, never the source's memory (#1208 review): a gathered
/// dictionary column holds the source's dictionary, and a gathered view column the source's data buffers, with no
/// reference of their own.
/// </summary>
public class RowRunsGatherFailureTests
{
    /// <summary>Overwrites what it allocated when it is released, so a read after a release shows.</summary>
    private sealed class PoisoningAllocator : MemoryAllocator
    {
        protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
        {
            bytesAllocated = length;
            return new Owner(new byte[length]);
        }

        private sealed class Owner(byte[] bytes) : IMemoryOwner<byte>
        {
            public Memory<byte> Memory => bytes;

            public void Dispose() => bytes.AsSpan().Fill(0xEE);
        }
    }

    private const int Rows = 64;

    private static readonly PoisoningAllocator Poisoning = new();

    private static string Value(int i) => "value number " + i + " of the source";

    private static IArrowArray Dictionary()
    {
        var values = new StringArray.Builder();
        for (int i = 0; i < 4; i++)
            values.Append(Value(i));
        var indices = new Int32Array.Builder();
        for (int i = 0; i < Rows; i++)
            indices.Append(i % 4);
        return new DictionaryArray(
            new DictionaryType(Int32Type.Default, StringType.Default, false),
            indices.Build(), values.Build(Poisoning));
    }

    private static IArrowArray Views()
    {
        var b = new StringViewArray.Builder();
        for (int i = 0; i < Rows; i++)
            b.Append(Value(i % 4)); // longer than a view's 12 inline bytes: held in the data buffers
        return b.Build(Poisoning);
    }

    private static IArrowArray Intervals()
    {
        // ArrowCompute gathers no interval column: the gather fails on it, after the columns before it.
        var b = new MonthDayNanosecondIntervalArray.Builder();
        for (int i = 0; i < Rows; i++)
            b.Append(new MonthDayNanosecondInterval(i, i, i));
        return b.Build();
    }

    public static TheoryData<string, bool> Cases() => new()
    {
        { "dictionary", true }, { "dictionary", false }, { "views", true }, { "views", false },
    };

    [Theory]
    [MemberData(nameof(Cases))]
    public void AFailedGather_LeavesTheSourceReadable(string shape, bool runs)
    {
        var column = shape == "dictionary" ? Dictionary() : Views();
        var schema = new Schema.Builder()
            .Field(f => f.Name("c").DataType(column.Data.DataType))
            .Field(f => f.Name("i").DataType(IntervalType.MonthDayNanosecond))
            .Build();
        using var batch = new RecordBatch(schema, [column, Intervals()], Rows);

        // Long runs are copied a run at a time; one row in four is gathered row by row.
        int[] kept = runs
            ? Enumerable.Range(0, Rows).Where(i => i is not 10 and not 40).ToArray()
            : Enumerable.Range(0, Rows).Where(i => i % 4 == 1).ToArray();

        Assert.Throws<NotSupportedException>(() => RowRuns.Gather(batch, kept));

        Assert.Equal(
            Enumerable.Range(0, Rows).Select(i => Value(i % 4)),
            Enumerable.Range(0, Rows).Select(i => Read(batch.Column(0), i)));
    }

    private static string? Read(IArrowArray array, int row) => array switch
    {
        DictionaryArray d => ((StringArray)d.Dictionary).GetString(((Int32Array)d.Indices).GetValue(row)!.Value),
        StringViewArray v => v.GetString(row),
        _ => throw new NotSupportedException(),
    };
}
