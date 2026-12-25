// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Arrow;
using EngineeredWood.Expressions.Arrow.Spark;
using EngineeredWood.Iceberg.Planning;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// Stores a computed value in a table column as Spark 4.1's ANSI store assignment does for an Iceberg 1.12 table, as
/// both UPDATE's and MERGE's assignments store them (measured: <c>INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST</c> for
/// a string into an int, <c>CAST_OVERFLOW_IN_TABLE_INSERT</c> for a value the column cannot hold). <c>verb</c> names the
/// command in messages: <c>UPDATE</c> or <c>MERGE</c>.
/// </summary>
internal static class StoreAssignment
{
    private static readonly ArrowRowEvaluator Evaluator = new(new SparkFunctionRegistry());

    /// <summary>
    /// A struct, list or map column takes NULL or a column of the same type (field ids aside): the evaluator
    /// builds no nested values, and a struct it reads is positional (<see cref="ResidualEvaluation.View"/>), so
    /// only a type known to be the column's own can be mapped back to it field by field.
    /// </summary>
    public static void CheckNested(StructType scope, NestedField column, Expression value, string verb)
    {
        if (value is LiteralExpression { Value.IsNull: true })
            return;
        if (value is UnboundReference or BoundReference)
        {
            var source = Source(value, scope);
            if (source is null || SameShape(source.Type, column.Type))
                return; // an unknown reference is reported when the values are bound
            string name = value is BoundReference b ? b.Name : ((UnboundReference)value).Name;
            throw new ArgumentException(
                $"{verb} cannot store column '{name}', of type {Describe(source.Type)}, in column " +
                $"'{column.Name}', of type {Describe(column.Type)}: Spark refuses it " +
                "(INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST).", "assignments");
        }
        throw new ArgumentException(
            $"{verb}'s value for '{column.Name}', of type {Describe(column.Type)}, is {value}: a nested column can " +
            "only be assigned NULL or a column of its own type.", "assignments");
    }

    /// <summary>The field a reference names: an unbound one by its path, a bound one by its field id; null when there is none.</summary>
    private static NestedField? Source(Expression reference, StructType schema)
    {
        if (reference is UnboundReference r)
            return ResidualEvaluation.Field(r.NameParts, schema);
        try
        {
            var path = BoundReferences.Resolve((BoundReference)reference, schema);
            return path[path.Count - 1].Field;
        }
        catch (Exception e) when (e is UnboundReferenceException or ArgumentException)
        {
            return null; // refused, with its reason, when the values are bound
        }
    }

    /// <summary>
    /// Whether two Iceberg types are the same, names and optionality included, field ids not. With
    /// <paramref name="assignable"/>, optionality is not compared (the data-file writer refuses a null where the column
    /// takes none), and an unknown type, which holds only nulls, in <paramref name="a"/> is the same as any.
    /// </summary>
    public static bool SameShape(IcebergType a, IcebergType b, bool assignable = false) => (a, b) switch
    {
        (UnknownType, _) when assignable => true,
        (StructType s, StructType t) => s.Fields.Count == t.Fields.Count && s.Fields.Zip(t.Fields, (f, g) =>
            f.Name == g.Name && (assignable || f.IsRequired == g.IsRequired)
            && SameShape(f.Type, g.Type, assignable)).All(same => same),
        (ListType s, ListType t) => (assignable || s.ElementRequired == t.ElementRequired)
            && SameShape(s.ElementType, t.ElementType, assignable),
        (MapType s, MapType t) => (assignable || s.ValueRequired == t.ValueRequired)
            && SameShape(s.KeyType, t.KeyType, assignable) && SameShape(s.ValueType, t.ValueType, assignable),
        (NestedType, _) or (_, NestedType) => false,
        _ => a == b,
    };

    /// <summary>The type as an error message names it, Iceberg's spelling where it has one.</summary>
    public static string Describe(IcebergType type) => type switch
    {
        StructType s => $"struct<{string.Join(", ", s.Fields.Select(f => $"{f.Name}: {Describe(f.Type)}"))}>",
        ListType l => $"list<{Describe(l.ElementType)}>",
        MapType m => $"map<{Describe(m.KeyType)}, {Describe(m.ValueType)}>",
        FixedType f => $"fixed[{f.Length}]",
        DecimalType d => $"decimal({d.Precision}, {d.Scale})",
        _ => type.GetType().Name.Replace("Type", "").ToLowerInvariant(),
    };


    /// <summary>
    /// <paramref name="value"/> as the column's Arrow type, converted as Spark's ANSI store assignment converts it
    /// (measured on Spark 4.1 with Iceberg 1.12): a number to any numeric column (an ANSI cast, so a value the
    /// column cannot hold fails), any primitive value to a string column, and a date or timestamp to a date or
    /// timestamp column. Anything else is refused, as Spark refuses it with
    /// <c>INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST</c>.
    /// </summary>
    public static IArrowArray Store(IArrowArray value, NestedField column, A.IArrowType target, string verb)
    {
        var source = value.Data.DataType;
        if (source.TypeId == A.ArrowTypeId.Null)
            return ArrowCompute.MakeNullArray(target, value.Length);
        if (SameType(source, target))
            return target is A.NestedType ? ArrowArrayFactory.BuildArray(Relabel(value.Data.SliceShared(0, value.Length), target)) : value;
        if (column.Type is StructType && source is A.StructType)
            return Unview(value, column.Type, target, verb);
        // The evaluator sees a fixed or uuid column as binary (ResidualEvaluation.View); its own values go back.
        if (target is A.FixedSizeBinaryType fixedType && source is A.BinaryType)
            return ToFixed((BinaryArray)value, fixedType, column, verb);

        string? castTo = CastTarget(source, column.Type, verb);
        if (castTo is null)
            throw new ArgumentException(
                $"{verb} cannot store a value of Arrow type {source} in column '{column.Name}', of type " +
                $"{column.Type}: Spark refuses it (INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST). Convert the " +
                "value with an explicit cast.", "assignments");

        const string name = "v";
        var batch = new RecordBatch(new Apache.Arrow.Schema([new Field(name, source, true)], null), [Share(value)], value.Length);
        IArrowArray cast;
        try
        {
            using (batch)
            {
                cast = Evaluator.EvaluateExpression(
                    new FunctionCall("cast", [new UnboundReference(name), new LiteralExpression(LiteralValue.Of(castTo))]),
                    batch);
            }
        }
        catch (SparkEvaluationException e) when (
            e.ErrorClass is "CAST_OVERFLOW" || e.ErrorClass.StartsWith("NUMERIC_VALUE_OUT_OF_RANGE", StringComparison.Ordinal))
        {
            throw new OverflowException(
                $"{verb} cannot store a value of Arrow type {source} in column '{column.Name}', of type " +
                $"{column.Type}: it overflows the column (Spark's CAST_OVERFLOW_IN_TABLE_INSERT). {e.Message}", e);
        }
        if (!SameType(cast.Data.DataType, target))
        {
            cast.Dispose();
            throw new NotSupportedException(
                $"{verb} cannot yet store a value of Arrow type {source} in column '{column.Name}', of type " +
                $"{column.Type}: converting it is not supported.");
        }
        return cast;
    }

    /// <summary>
    /// The cast a value of <paramref name="source"/> is stored in a <paramref name="column"/> column with, under
    /// Spark's ANSI store assignment; null when it may not be.
    /// </summary>
    private static string? CastTarget(A.IArrowType source, IcebergType column, string verb)
    {
        bool numeric = source is A.Int8Type or A.Int16Type or A.Int32Type or A.Int64Type
            or A.UInt8Type or A.UInt16Type or A.UInt32Type or A.UInt64Type
            or A.HalfFloatType or A.FloatType or A.DoubleType or A.Decimal32Type or A.Decimal64Type
            or A.Decimal128Type or A.Decimal256Type;
        bool datetime = source is A.Date32Type or A.Date64Type or A.TimestampType;
        bool primitive = source is not (A.NestedType or A.NullType);
        return column switch
        {
            IntegerType when numeric => "INT",
            LongType when numeric => "BIGINT",
            FloatType when numeric => "FLOAT",
            DoubleType when numeric => "DOUBLE",
            DecimalType d when numeric => $"DECIMAL({d.Precision},{d.Scale})",
            StringType when primitive => "STRING",
            DateType when datetime => "DATE",
            TimestamptzType when datetime => "TIMESTAMP",
            // Spark stores these too; the evaluator has no cast to timestamp_ntz yet.
            TimestampType when datetime => throw new NotSupportedException(
                $"{verb} cannot yet store a value of Arrow type {source} in a timestamp (without zone) column: " +
                "converting to it is not supported."),
            _ => null,
        };
    }

    /// <summary>
    /// A nested source column <paramref name="value"/> as a new array of <paramref name="column"/>'s type, its struct fields
    /// matched by name at every depth and its primitive values converted as <see cref="Store"/> converts them, as Spark's
    /// store assignment does (measured, #1121). A field the column lacks, or one the value lacks, is refused, as Spark
    /// refuses it; so is a map key whose conversion could make two keys equal.
    /// </summary>
    public static IArrowArray Conform(IArrowArray value, NestedField column, A.IArrowType target, string verb)
    {
        var made = new List<IArrowArray>(); // the converted parts, copied into the result
        try
        {
            var data = ConformData(value, column.Type, target, column.Name, isKey: false, verb, made);
            // The mapped array shares buffers with the source's rows and the converted parts; a copy is this method's own.
            var copy = ArrowCompute.Take(ArrowArrayFactory.BuildArray(data), Enumerable.Range(0, value.Length).ToList());
            if (SameType(copy.Data.DataType, target))
                return copy;
            copy.Dispose();
            throw new NotSupportedException($"{verb} cannot yet store a nested value in column '{column.Name}', of type {target}.");
        }
        finally
        {
            foreach (var array in made)
                array.Dispose();
        }
    }

    private static ArrayData ConformData(
        IArrowArray value, IcebergType type, A.IArrowType target, string path, bool isKey, string verb, List<IArrowArray> made)
    {
        var source = value.Data.DataType;
        if (SameType(source, target))
            return Relabel(value.Data, target);
        if (source is A.NullType)
        {
            var nulls = ArrowCompute.MakeNullArray(target, value.Length);
            made.Add(nulls);
            return nulls.Data;
        }
        switch (value)
        {
            case StructArray rows when type is StructType st && target is A.StructType ts && source is A.StructType from:
            {
                var names = new HashSet<string>(StringComparer.Ordinal);
                foreach (var field in from.Fields)
                {
                    if (!names.Add(field.Name))
                        throw new ArgumentException(
                            $"{verb}: the source has two fields named '{path}.{field.Name}': Spark refuses it " +
                            "(INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME).", "assignments");
                    if (!st.Fields.Any(f => f.Name == field.Name))
                        throw new ArgumentException(
                            $"{verb} cannot store the source's field '{field.Name}' in '{path}', of type {Describe(type)}, which " +
                            "has no such field: Spark refuses it (INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_STRUCT_FIELDS).", "assignments");
                }
                var children = new ArrayData[st.Fields.Count];
                for (int i = 0; i < children.Length; i++)
                {
                    string name = st.Fields[i].Name;
                    int at = from.Fields.ToList().FindIndex(f => f.Name == name);
                    if (at < 0)
                        throw new ArgumentException(
                            $"{verb}: the source has no field for '{path}.{name}', and a struct is written whole: Spark refuses it " +
                            "(INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA). Add the field to the source.", "assignments");
                    var child = ArrowArrayFactory.BuildArray(rows.Data.Children[at].Slice(rows.Data.Offset, rows.Length));
                    if (rows.NullCount > 0 && !SameType(child.Data.DataType, ts.Fields[i].DataType))
                        child = Under(rows, child, made);
                    children[i] = ConformData(child, st.Fields[i].Type, ts.Fields[i].DataType, $"{path}.{name}", isKey, verb, made);
                }
                return new ArrayData(ts, rows.Length, rows.NullCount, 0, [Validity(rows)], children);
            }
            case MapArray map when type is MapType mt && target is A.MapType tm:
            {
                var entries = map.Data.Children[0];
                var entryType = (A.StructType)tm.Fields[0].DataType;
                var key = ArrowArrayFactory.BuildArray(entries.Children[0].Slice(entries.Offset, entries.Length));
                var item = ArrowArrayFactory.BuildArray(entries.Children[1].Slice(entries.Offset, entries.Length));
                var children = new[]
                {
                    ConformData(key, mt.KeyType, entryType.Fields[0].DataType, path + ".key", isKey: true, verb, made),
                    ConformData(item, mt.ValueType, entryType.Fields[1].DataType, path + ".value", isKey, verb, made),
                };
                var rebuilt = new ArrayData(entryType, entries.Length, 0, 0, [ArrowBuffer.Empty], children);
                return new ArrayData(tm, map.Length, map.NullCount, map.Data.Offset, map.Data.Buffers, [rebuilt]);
            }
            case ListArray list and not MapArray when type is ListType lt && target is A.ListType tl:
            {
                var elements = ArrowArrayFactory.BuildArray(list.Data.Children[0]);
                var child = ConformData(elements, lt.ElementType, tl.ValueDataType, path + ".element", isKey, verb, made);
                return new ArrayData(tl, list.Length, list.NullCount, list.Data.Offset, list.Data.Buffers, [child]);
            }
        }

        if (type is NestedType || source is A.NestedType || (isKey && !IsLossless(source, target)))
            throw new ArgumentException(
                $"{verb} cannot store the source's '{path}', of Arrow type {source}, as {Describe(type)}: Spark refuses it.",
                "assignments");
        var stored = Store(value, new NestedField(0, path, type, IsRequired: false), target, verb);
        made.Add(stored);
        return stored.Data;
    }

    /// <summary>Whether every value of <paramref name="source"/> has its own value in <paramref name="target"/>.</summary>
    private static bool IsLossless(A.IArrowType source, A.IArrowType target) => (source, target) switch
    {
        (A.Int8Type or A.Int16Type or A.UInt8Type or A.UInt16Type, A.Int32Type or A.Int64Type) => true,
        (A.Int32Type or A.UInt32Type, A.Int64Type) => true,
        (A.HalfFloatType, A.FloatType or A.DoubleType) or (A.FloatType, A.DoubleType) => true,
        // A float holds every integer of 24 bits, and a double every one of 53.
        (A.Int8Type or A.Int16Type or A.UInt8Type or A.UInt16Type, A.FloatType or A.DoubleType) => true,
        (A.Int32Type or A.UInt32Type, A.DoubleType) => true,
        (A.LargeStringType or A.StringViewType, A.StringType) => true,
        (_, A.IntegerType) => false,
        _ => Decimal(source) is { } s && Decimal(target) is { } t
            && t.Scale >= s.Scale && t.Precision - t.Scale >= s.Precision - s.Scale,
    };

    /// <summary>The digits a decimal or an integer can have; null for any other type.</summary>
    private static (int Precision, int Scale)? Decimal(A.IArrowType type) => type switch
    {
        A.Int8Type or A.UInt8Type => (3, 0),
        A.Int16Type or A.UInt16Type => (5, 0),
        A.Int32Type or A.UInt32Type => (10, 0),
        A.Int64Type => (19, 0),
        A.UInt64Type => (20, 0),
        A.Decimal32Type d => (d.Precision, d.Scale),
        A.Decimal64Type d => (d.Precision, d.Scale),
        A.Decimal128Type d => (d.Precision, d.Scale),
        A.Decimal256Type d => (d.Precision, d.Scale),
        _ => null,
    };

    /// <summary>
    /// <paramref name="child"/>, a field of <paramref name="parent"/>, null wherever the parent is: what a null struct's
    /// field holds is undefined, and must not fail its conversion. Copied, so a null list keeps no elements either.
    /// </summary>
    private static IArrowArray Under(StructArray parent, IArrowArray child, List<IArrowArray> made)
    {
        var data = child.Data;
        if (data.DataType is A.NullType)
            return child; // null already, and with no validity to say so
        // Made null before the copy, which then gathers none of their elements.
        var validity = new byte[(data.Offset + data.Length + 7) / 8];
        int nulls = 0;
        for (int i = 0; i < data.Length; i++)
        {
            int slot = data.Offset + i;
            if (parent.IsNull(i) || child.IsNull(i))
                nulls++;
            else
                validity[slot / 8] |= (byte)(1 << (slot % 8));
        }
        var masked = ArrowArrayFactory.BuildArray(new ArrayData(
            data.DataType, data.Length, nulls, data.Offset, [new ArrowBuffer(validity), .. data.Buffers.Skip(1)], data.Children,
            data.Dictionary));
        var copy = ArrowCompute.Take(masked, Enumerable.Range(0, data.Length).ToList());
        made.Add(copy);
        return copy;
    }

    /// <summary>An array's validity as a bitmap from bit 0; empty when it has no nulls.</summary>
    private static ArrowBuffer Validity(IArrowArray array)
    {
        if (array.NullCount == 0)
            return ArrowBuffer.Empty;
        var validity = new byte[(array.Length + 7) / 8];
        for (int i = 0; i < array.Length; i++)
        {
            if (!array.IsNull(i))
                validity[i / 8] |= (byte)(1 << (i % 8));
        }
        return new ArrowBuffer(validity);
    }

    private static IArrowArray ToFixed(BinaryArray value, A.FixedSizeBinaryType type, NestedField? column, string verb)
    {
        int width = type.ByteWidth;
        var values = new byte[checked(value.Length * width)];
        var validity = new byte[(value.Length + 7) / 8];
        int nulls = 0;
        for (int i = 0; i < value.Length; i++)
        {
            if (value.IsNull(i))
            {
                nulls++;
                continue;
            }
            var bytes = value.GetBytes(i);
            if (bytes.Length != width)
                throw new ArgumentException(
                    $"{verb} cannot store a {bytes.Length}-byte value in column '{column?.Name}', of type " +
                    $"{column?.Type}, which holds {width} bytes.", "assignments");
            bytes.CopyTo(values.AsSpan(i * width));
            validity[i / 8] |= (byte)(1 << (i % 8));
        }
        return ArrowArrayFactory.BuildArray(new ArrayData(
            type, value.Length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity), new ArrowBuffer(values)]));
    }

    /// <summary>
    /// A struct column's value as the evaluator read it (positional field names, and fixed or uuid fields as
    /// binary: <see cref="ResidualEvaluation.View"/>) as a new array of the column's own type,
    /// <paramref name="target"/>. <see cref="CheckNested"/> has made sure it is a column of that type.
    /// </summary>
    private static IArrowArray Unview(IArrowArray value, IcebergType type, A.IArrowType target, string verb)
    {
        // The mapped array shares the view's buffers, which the batch it was read from owns; a copy is this
        // method's own.
        var mapped = ArrowArrayFactory.BuildArray(UnviewData(value.Data, type, target));
        var batch = new RecordBatch(new Apache.Arrow.Schema([new Field("v", target, true)], null), [mapped], value.Length);
        using var copy = ArrowCompute.Take(batch, batch.Schema, Enumerable.Range(0, value.Length).ToList());
        var column = copy.Column(0);
        var owned = Share(column);
        if (!SameType(owned.Data.DataType, target))
        {
            owned.Dispose();
            throw new NotSupportedException(
                $"{verb} cannot yet store a struct value in a column of type {target}.");
        }
        return owned;
    }

    private static ArrayData UnviewData(ArrayData data, IcebergType type, A.IArrowType target)
    {
        switch (type)
        {
            case StructType { Fields.Count: > 0 } st when target is A.StructType ts && data.DataType is A.StructType:
            {
                // Children are unsliced; the parent's offset still applies to them.
                var children = new ArrayData[data.Children.Length];
                for (int i = 0; i < children.Length; i++)
                    children[i] = UnviewData(data.Children[i], st.Fields[i].Type, ts.Fields[i].DataType);
                return new ArrayData(ts, data.Length, data.NullCount, data.Offset, data.Buffers, children);
            }
            case FixedType or UuidType when target is A.FixedSizeBinaryType fixedType && data.DataType is A.BinaryType:
                // Copied out of the binary view, whatever its offsets, at the child's own positions.
                return ToFixed((BinaryArray)ArrowArrayFactory.BuildArray(data), fixedType, null, "").Data;
            default:
                return SameType(data.DataType, target) ? Relabel(data, target) : data;
        }
    }

    /// <summary>
    /// <paramref name="data"/>, of the <see cref="SameType"/> as <paramref name="target"/>, with that type at every depth.
    /// Its own nested fields can carry field ids, of another table or of another column, and the data-file writer matches
    /// by id before name: left in place, they put a value in the wrong field. The result has the same buffers.
    /// </summary>
    private static ArrayData Relabel(ArrayData data, A.IArrowType target) => target is not A.NestedType nested
        ? data
        : new ArrayData(
            target, data.Length, data.NullCount, data.Offset, data.Buffers,
            data.Children.Select((child, i) => Relabel(child, nested.Fields[i].DataType)).ToArray());

    /// <summary>
    /// Whether two Arrow types hold the same values: nested field names, units, and decimal precision and scale
    /// included; field nullability and metadata not. So a nullable source field may stand for a required one: a null
    /// in it is refused by the data-file writer, row by row, before anything is committed.
    /// </summary>
    public static bool SameType(A.IArrowType a, A.IArrowType b)
    {
        if (a.TypeId != b.TypeId)
            return false;
        switch (a)
        {
            // Every decimal width before FixedSizeBinaryType, which each derives from: by byte width alone, a scale-2
            // and a scale-3 Decimal64 would pass for one type.
            case A.Decimal32Type d:
                return d.Precision == ((A.Decimal32Type)b).Precision && d.Scale == ((A.Decimal32Type)b).Scale;
            case A.Decimal64Type d:
                return d.Precision == ((A.Decimal64Type)b).Precision && d.Scale == ((A.Decimal64Type)b).Scale;
            case A.Decimal128Type d:
                return d.Precision == ((A.Decimal128Type)b).Precision && d.Scale == ((A.Decimal128Type)b).Scale;
            case A.Decimal256Type d:
                return d.Precision == ((A.Decimal256Type)b).Precision && d.Scale == ((A.Decimal256Type)b).Scale;
            case A.TimestampType t:
                var u = (A.TimestampType)b;
                return t.Unit == u.Unit && string.IsNullOrEmpty(t.Timezone) == string.IsNullOrEmpty(u.Timezone);
            case A.Time32Type t:
                return t.Unit == ((A.Time32Type)b).Unit;
            case A.Time64Type t:
                return t.Unit == ((A.Time64Type)b).Unit;
            case A.FixedSizeBinaryType f:
                return f.ByteWidth == ((A.FixedSizeBinaryType)b).ByteWidth;
            case A.NestedType n:
                var m = (A.NestedType)b;
                if (n.Fields.Count != m.Fields.Count)
                    return false;
                for (int i = 0; i < n.Fields.Count; i++)
                {
                    if (n.Fields[i].Name != m.Fields[i].Name || !SameType(n.Fields[i].DataType, m.Fields[i].DataType))
                        return false;
                }
                return true;
            default:
                return a.GetType() == b.GetType();
        }
    }

    /// <summary>
    /// A second array over <paramref name="array"/>'s data that keeps its buffers alive (reference-counted), so each
    /// batch holding it can dispose its own.
    /// </summary>
    private static IArrowArray Share(IArrowArray array) => ArrowArrayFactory.BuildArray(array.Data.SliceShared(0, array.Length));
}
