// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Collections.Generic;
using Apache.Arrow;
using Apache.Arrow.Types;

// Shared by the Delta and Iceberg benchmarks of #1210 (linked into the Iceberg project).
namespace EngineeredWood.Benchmarks.Nv1210;

/// <summary>The column a #1210 table holds besides its <c>id</c>.</summary>
public enum ViewShape
{
    /// <summary>The flat control: a double, an int and a nullable long.</summary>
    Flat,

    /// <summary>A nullable struct of a long and a string.</summary>
    Struct,

    /// <summary>A nullable list of 0-4 longs.</summary>
    List,

    /// <summary>A map of 0-3 strings to nullable longs.</summary>
    Map,

    /// <summary>A nullable struct of a long and a list of 0-3 strings.</summary>
    StructOfList,
}

/// <summary>What a #1210 table's deletes remove from each file.</summary>
public enum ViewDeletes
{
    /// <summary>Nothing.</summary>
    None,

    /// <summary>1,000 rows a file, evenly spread: about 8 in each 65,536-row view, so the views are cut into slices.</summary>
    Spread,

    /// <summary>The last 65,536 rows of each row group: the last view of every row group is dropped whole.</summary>
    TailView,
}

/// <summary>
/// #1210's data: files of <see cref="GroupsPerFile"/> row groups of <see cref="GroupRows"/> rows, read in views of
/// <see cref="ViewRows"/> rows. <c>id</c> is the row's position in the table.
/// </summary>
public static class NestedViewData
{
    public const int GroupRows = 1 << 20;

    public const int ViewRows = 1 << 16;

    public static bool Deleted(ViewDeletes deletes, long positionInFile)
    {
        switch (deletes)
        {
            case ViewDeletes.Spread:
            {
                const long step = (2L * GroupRows) / 1000;
                return positionInFile % step == step / 2 && positionInFile / step < 1000;
            }
            case ViewDeletes.TailView:
                return positionInFile % GroupRows >= GroupRows - ViewRows;
            default:
                return false;
        }
    }

    public static long DeletedPerFile(ViewDeletes deletes, long rowsPerFile)
    {
        long n = 0;
        for (long p = 0; p < rowsPerFile; p++)
        {
            if (Deleted(deletes, p))
                n++;
        }
        return n;
    }

    private static Field F(string name, IArrowType type, bool nullable, int? id) =>
        id is { } i
            ? new Field(name, type, nullable, [new KeyValuePair<string, string>("PARQUET:field_id", i.ToString(System.Globalization.CultureInfo.InvariantCulture))])
            : new Field(name, type, nullable);

    /// <summary>The table's schema, with Iceberg field ids when <paramref name="ids"/> (id 1, the column 2, below it 3 on).</summary>
    public static Schema SchemaOf(ViewShape shape, bool ids)
    {
        int? Id(int i) => ids ? i : null;
        var fields = new List<Field> { F("id", Int64Type.Default, false, Id(1)) };
        switch (shape)
        {
            case ViewShape.Flat:
                fields.Add(F("amount", DoubleType.Default, false, Id(2)));
                fields.Add(F("qty", Int32Type.Default, false, Id(3)));
                fields.Add(F("ref", Int64Type.Default, true, Id(4)));
                break;
            case ViewShape.Struct:
                fields.Add(F("s", StructOf(ids), true, Id(2)));
                break;
            case ViewShape.List:
                fields.Add(F("l", new ListType(F("element", Int64Type.Default, true, Id(3))), true, Id(2)));
                break;
            case ViewShape.Map:
                fields.Add(F("m", MapOf(ids), true, Id(2)));
                break;
            case ViewShape.StructOfList:
                fields.Add(F("s", StructOfListOf(ids), true, Id(2)));
                break;
        }
        return new Schema(fields, null);
    }

    private static StructType StructOf(bool ids) => new(
    [
        F("x", Int64Type.Default, true, ids ? 3 : null),
        F("y", StringType.Default, true, ids ? 4 : null),
    ]);

    private static MapType MapOf(bool ids) => new(
        F("key", StringType.Default, false, ids ? 3 : null), F("value", Int64Type.Default, true, ids ? 4 : null));

    private static StructType StructOfListOf(bool ids) => new(
    [
        F("x", Int64Type.Default, true, ids ? 3 : null),
        F("tags", new ListType(F("element", StringType.Default, true, ids ? 5 : null)), true, ids ? 4 : null),
    ]);

    /// <summary>Rows <paramref name="first"/> to <paramref name="first"/> + <paramref name="rows"/> of the table.</summary>
    public static RecordBatch Rows(ViewShape shape, long first, int rows, bool ids)
    {
        var random = new System.Random(unchecked((int)(first * 31 + 1210)));
        var schema = SchemaOf(shape, ids);
        var idValues = new Int64Array.Builder().Reserve(rows);
        for (int i = 0; i < rows; i++)
            idValues.Append(first + i);
        var columns = new List<IArrowArray> { idValues.Build() };
        switch (shape)
        {
            case ViewShape.Flat:
            {
                var amount = new DoubleArray.Builder().Reserve(rows);
                var qty = new Int32Array.Builder().Reserve(rows);
                var refs = new Int64Array.Builder().Reserve(rows);
                for (int i = 0; i < rows; i++)
                {
                    amount.Append(random.NextDouble() * 1000);
                    qty.Append(random.Next(100));
                    if (i % 7 == 3) refs.AppendNull(); else refs.Append(Long(random));
                }
                columns.Add(amount.Build());
                columns.Add(qty.Build());
                columns.Add(refs.Build());
                break;
            }
            case ViewShape.Struct:
                columns.Add(Struct(StructOf(ids), rows, random, (r, n) => [Longs(r, n), Strings(n, i => "y" + (i % 1000))]));
                break;
            case ViewShape.List:
                columns.Add(List((ListType)schema.GetFieldByName("l").DataType, rows, random, 5, i => i % 9 == 4,
                    (r, n) => Longs(r, n)));
                break;
            case ViewShape.Map:
                columns.Add(Map(MapOf(ids), rows, random));
                break;
            case ViewShape.StructOfList:
            {
                var type = StructOfListOf(ids);
                columns.Add(Struct(type, rows, random, (r, n) =>
                [
                    Longs(r, n),
                    List((ListType)type.Fields[1].DataType, n, r, 4, i => i % 13 == 6, (r2, m) => Strings(m, k => "t" + (k % 100))),
                ]));
                break;
            }
        }
        return new RecordBatch(schema, columns, rows);
    }

    private static long Long(System.Random random) => ((long)random.Next() << 31) ^ random.Next();

    private static Int64Array Longs(System.Random random, int n)
    {
        var b = new Int64Array.Builder().Reserve(n);
        for (int i = 0; i < n; i++)
            b.Append(Long(random));
        return b.Build();
    }

    private static StringArray Strings(int n, System.Func<int, string> value)
    {
        var b = new StringArray.Builder();
        for (int i = 0; i < n; i++)
            b.Append(value(i));
        return b.Build();
    }

    private static StructArray Struct(
        StructType type, int rows, System.Random random, System.Func<System.Random, int, IArrowArray[]> children)
    {
        var nulls = new ArrowBuffer.BitmapBuilder(rows);
        int nullCount = 0;
        for (int i = 0; i < rows; i++)
        {
            bool isNull = i % 11 == 5;
            nulls.Append(!isNull);
            if (isNull) nullCount++;
        }
        return new StructArray(type, rows, children(random, rows), nulls.Build(), nullCount);
    }

    private static ListArray List(
        ListType type, int rows, System.Random random, int maxElements, System.Func<int, bool> isNull,
        System.Func<System.Random, int, IArrowArray> values)
    {
        var offsets = new ArrowBuffer.Builder<int>(rows + 1);
        var nulls = new ArrowBuffer.BitmapBuilder(rows);
        int nullCount = 0, total = 0;
        offsets.Append(0);
        for (int i = 0; i < rows; i++)
        {
            if (isNull(i))
            {
                nulls.Append(false);
                nullCount++;
            }
            else
            {
                nulls.Append(true);
                total += random.Next(maxElements);
            }
            offsets.Append(total);
        }
        return new ListArray(type, rows, offsets.Build(), values(random, total), nulls.Build(), nullCount);
    }

    private static MapArray Map(MapType type, int rows, System.Random random)
    {
        var offsets = new ArrowBuffer.Builder<int>(rows + 1);
        var keys = new StringArray.Builder();
        var values = new Int64Array.Builder();
        int total = 0;
        offsets.Append(0);
        for (int i = 0; i < rows; i++)
        {
            int entries = random.Next(4);
            for (int k = 0; k < entries; k++)
            {
                keys.Append("k" + k);
                if (k == 2) values.AppendNull(); else values.Append(random.Next());
            }
            total += entries;
            offsets.Append(total);
        }
        var keyArray = keys.Build();
        var valueArray = values.Build();
        var entriesArray = new StructArray(
            (StructType)type.Fields[0].DataType, total, [keyArray, valueArray], ArrowBuffer.Empty, 0);
        return new MapArray(type, rows, offsets.Build(), entriesArray, ArrowBuffer.Empty, 0);
    }
}
