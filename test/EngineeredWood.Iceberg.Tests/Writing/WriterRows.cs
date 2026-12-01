// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Data.SqlTypes;
using Apache.Arrow;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Writing;

/// <summary>A table schema of most column kinds, and rows of it as a writer's caller builds them.</summary>
internal static class WriterRows
{
    /// <summary>
    /// <c>id long (required), s string, d date, ts timestamptz, amount decimal(10, 2), score double,
    /// st struct&lt;a int, b string&gt;</c>.
    /// </summary>
    public static Schema Schema() => new(0,
    [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(2, "s", IcebergType.String, false),
        new NestedField(3, "d", IcebergType.Date, false),
        new NestedField(4, "ts", IcebergType.Timestamptz, false),
        new NestedField(5, "amount", IcebergType.Decimal(10, 2), false),
        new NestedField(6, "score", IcebergType.Double, false),
        new NestedField(7, "st", new StructType(
        [
            new NestedField(8, "a", IcebergType.Int, false),
            new NestedField(9, "b", IcebergType.String, false),
        ]), false),
    ]);

    /// <summary>
    /// Rows <paramref name="start"/> .. <paramref name="start"/> + <paramref name="count"/> of the schema's columns,
    /// named but without field ids. Every seventh row's optional values are null, and with <paramref name="nans"/>
    /// every ninth score is NaN.
    /// </summary>
    public static RecordBatch Batch(int start, int count, bool nans = false)
    {
        var id = new Int64Array.Builder();
        var s = new StringArray.Builder();
        var d = new Date32Array.Builder();
        var ts = new TimestampArray.Builder(new A.TimestampType(A.TimeUnit.Microsecond, "UTC"));
        var amount = new Decimal128Array.Builder(new A.Decimal128Type(10, 2));
        var score = new DoubleArray.Builder();
        var a = new Int32Array.Builder();
        var b = new StringArray.Builder();
        var stValidity = new ArrowBuffer.BitmapBuilder();
        int stNulls = 0;
        for (int k = start; k < start + count; k++)
        {
            id.Append(k);
            bool nulls = k % 7 == 3;
            if (nulls)
            {
                s.AppendNull();
                d.AppendNull();
                ts.AppendNull();
                amount.AppendNull();
                score.AppendNull();
                a.AppendNull();
                b.AppendNull();
                stValidity.Append(false);
                stNulls++;
                continue;
            }

            s.Append("row-" + k + (k % 5 == 0 ? " café with a value longer than sixteen code points" : ""));
            d.Append(new DateTime(2024, 1, 1).AddDays(k % 40));
            ts.Append(new DateTimeOffset(2024, 3, 1, 0, 0, 0, TimeSpan.Zero).AddHours(k * 5));
            amount.Append(new SqlDecimal(k * 12.5m - 300m));
            score.Append(nans && k % 9 == 0 ? double.NaN : k * -0.75);
            a.Append(k * 3);
            b.Append("b" + (k % 4));
            stValidity.Append(true);
        }

        var stType = new A.StructType(
        [
            new Field("a", A.Int32Type.Default, true),
            new Field("b", A.StringType.Default, true),
        ]);
        var st = new StructArray(stType, count, [a.Build(), b.Build()], stValidity.Build(), stNulls);
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", A.Int64Type.Default, false))
            .Field(new Field("s", A.StringType.Default, true))
            .Field(new Field("d", A.Date32Type.Default, true))
            .Field(new Field("ts", new A.TimestampType(A.TimeUnit.Microsecond, "UTC"), true))
            .Field(new Field("amount", new A.Decimal128Type(10, 2), true))
            .Field(new Field("score", A.DoubleType.Default, true))
            .Field(new Field("st", stType, true))
            .Build();
        return new RecordBatch(schema,
            [id.Build(), s.Build(), d.Build(), ts.Build(), amount.Build(), score.Build(), st], count);
    }
}
