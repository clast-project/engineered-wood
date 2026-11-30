// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Expressions.Arrow.Spark;

namespace EngineeredWood.Expressions.Arrow.Tests;

/// <summary>
/// A <c>fixed_size_binary</c> column (Parquet's FIXED_LEN_BYTE_ARRAY; an Iceberg fixed or uuid) compares as binary,
/// unsigned byte by byte. Before, the evaluator raised "Cannot evaluate over Arrow array of type fixed_size_binary".
/// The decimal arrays derive from <c>FixedSizeBinaryArray</c>, so they must still read as decimals.
/// </summary>
public class FixedSizeBinaryTests
{
    private static readonly byte[]?[] Values = [[0x00, 0x01], [0x7F, 0xFF], [0x80, 0x00], null, [0xFF, 0xFF]];

    public static TheoryData<string> Evaluators => new() { "plain", "spark" };

    [Theory]
    [MemberData(nameof(Evaluators))]
    public void ComparisonsAndSetsReadTheBytesUnsigned(string evaluator)
    {
        var eval = evaluator == "spark" ? new ArrowRowEvaluator(new SparkFunctionRegistry()) : new ArrowRowEvaluator();
        var batch = Batch();

        Assert.Equal([false, false, true, null, false], Answer(eval, batch, Compare(ComparisonOperator.Equal, [0x80, 0x00])));
        // Unsigned: 0x80 orders above 0x7F.
        Assert.Equal([true, true, false, null, false], Answer(eval, batch, Compare(ComparisonOperator.LessThan, [0x80, 0x00])));
        Assert.Equal([false, false, false, null, true], Answer(eval, batch, Compare(ComparisonOperator.GreaterThan, [0x80, 0x00])));
        Assert.Equal([true, false, false, null, true], Answer(eval, batch, new SetPredicate(
            new UnboundReference("b"), [LiteralValue.Of(new byte[] { 0x00, 0x01 }), LiteralValue.Of(new byte[] { 0xFF, 0xFF })],
            SetOperator.In)));
        Assert.Equal([false, false, false, true, false], Answer(eval, batch, new UnaryPredicate(new UnboundReference("b"), UnaryOperator.IsNull)));
    }

    [Fact]
    public void ADecimalColumnStillReadsAsADecimal()
    {
        var decimals = new Decimal128Array.Builder(new Decimal128Type(10, 2)).Append(1.25m).Append(3.50m).Build();
        var batch = new RecordBatch(
            new Apache.Arrow.Schema([new Field("d", decimals.Data.DataType, true)], null), [decimals], decimals.Length);
        var predicate = new ComparisonPredicate(
            new UnboundReference("d"), ComparisonOperator.GreaterThan, new LiteralExpression(LiteralValue.Of(2m)));

        Assert.Equal([false, true], Answer(new ArrowRowEvaluator(), batch, predicate));
    }

    private static ComparisonPredicate Compare(ComparisonOperator op, byte[] value) =>
        new(new UnboundReference("b"), op, new LiteralExpression(LiteralValue.Of(value)));

    private static bool?[] Answer(ArrowRowEvaluator eval, RecordBatch batch, Predicate predicate)
    {
        var answer = eval.EvaluatePredicate(predicate, batch);
        return Enumerable.Range(0, answer.Length).Select(i => answer.GetValue(i)).ToArray();
    }

    private static RecordBatch Batch()
    {
        var bytes = new byte[Values.Length * 2];
        var validity = new byte[1];
        for (int i = 0; i < Values.Length; i++)
        {
            if (Values[i] is not { } v)
                continue;
            v.CopyTo(bytes, i * 2);
            validity[0] |= (byte)(1 << i);
        }
        var type = new FixedSizeBinaryType(2);
        var array = new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(
            type, Values.Length, 1, 0, [new ArrowBuffer(validity), new ArrowBuffer(bytes)]));
        return new RecordBatch(new Apache.Arrow.Schema([new Field("b", type, true)], null), [array], Values.Length);
    }
}
