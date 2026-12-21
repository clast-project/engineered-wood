// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Data.SqlTypes;
using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;
using Apache.Arrow.Scalars.Variant;
using Apache.Arrow.Types;

namespace EngineeredWood.Parquet.Data;

/// <summary>A shredded decimal <c>typed_value</c>'s type for a whole file.</summary>
/// <param name="Width">The variant decimal width the column holds: only values of that width are shredded.</param>
internal readonly record struct VariantDecimalLayout(ShredType Width, int Precision, int Scale)
{
    /// <summary>The variant primitive the column holds.</summary>
    public VariantPrimitiveType Primitive => Width switch
    {
        ShredType.Decimal4 => VariantPrimitiveType.Decimal4,
        ShredType.Decimal8 => VariantPrimitiveType.Decimal8,
        _ => VariantPrimitiveType.Decimal16,
    };

    /// <summary>Whether <paramref name="value"/> is shredded into the column: Iceberg Java's
    /// <c>DecimalPrimitiveWriter.canWrite</c>, for a value of the column's width.</summary>
    public bool Fits(VariantValue value, out SqlDecimal scaled)
    {
        scaled = default;
        if (value.PrimitiveType != Primitive)
            return false;
        var d = value.AsSqlDecimal();
        if (d.Scale > Scale || VariantShredLayout.IntegerDigits(d) + Scale > Precision)
            return false;
        scaled = d.Scale == Scale ? d : SqlDecimal.AdjustScale(d, Scale - d.Scale, fRound: false);
        return true;
    }
}

/// <summary>
/// A variant column's shred layout for one file: the <see cref="ShredSchema"/>, and each shredded decimal's precision
/// and scale, which a <see cref="ShredSchema"/> cannot say. Arrow's builder takes a decimal's scale from each batch it
/// is handed, so a file written from several batches had no one type for the column (#1252); and it cannot build a
/// 16-byte decimal at all (apache/arrow-dotnet#498). So the decimals are built here.
/// </summary>
internal sealed class VariantShredLayout
{
    // Keyed by path, not by schema node: a caller may hand one decimal node to several fields (#1254 review).
    private readonly Dictionary<string, VariantDecimalLayout> _decimals;
    private readonly ShredSchema _upstream;

    private VariantShredLayout(ShredSchema schema, Dictionary<string, VariantDecimalLayout> decimals)
    {
        Schema = schema;
        _decimals = decimals;
        // Arrow shreds the rest; each decimal leaf is a binary placeholder it fills (values that are binaries), which
        // the rebuild replaces.
        _upstream = decimals.Count == 0 ? schema : WithoutDecimals(schema);
    }

    /// <summary>The layout's schema, as given.</summary>
    public ShredSchema Schema { get; }

    /// <summary>
    /// The layout of <paramref name="schema"/> for a file whose shape is decided from <paramref name="sample"/>: each
    /// decimal leaf's precision and scale from the decimals at its path, as Iceberg Java's
    /// <c>VariantShreddingAnalyzer.createDecimalTypedValue</c> takes them, kept within the leaf's width.
    /// </summary>
    public static VariantShredLayout For(ShredSchema schema, IReadOnlyList<VariantValue> sample, ReadOnlySpan<bool> isSqlNull)
    {
        var decimals = new Dictionary<string, VariantDecimalLayout>(StringComparer.Ordinal);
        if (ContainsDecimal(schema))
        {
            var present = new List<VariantValue>(sample.Count);
            for (int i = 0; i < sample.Count; i++)
            {
                if (isSqlNull.IsEmpty || !isSqlNull[i])
                    present.Add(sample[i]);
            }
            Collect(schema, present, decimals, "");
        }
        return new VariantShredLayout(schema, decimals);
    }

    /// <summary>A field's path under <paramref name="path"/>: its name length-prefixed, so no name can forge another path.</summary>
    private static string FieldPath(string path, string name) =>
        path + "." + name.Length.ToString(System.Globalization.CultureInfo.InvariantCulture) + ":" + name;

    private static string ElementPath(string path) => path + "[]";

    private static void Collect(
        ShredSchema node, List<VariantValue> values, Dictionary<string, VariantDecimalLayout> decimals, string path)
    {
        switch (node.TypedValueType)
        {
            case ShredType.Object:
                foreach (var field in node.ObjectFields)
                {
                    if (!ContainsDecimal(field.Value))
                        continue;
                    var children = new List<VariantValue>();
                    foreach (var value in values)
                    {
                        if (value.IsObject && value.AsObject().TryGetValue(field.Key, out var child))
                            children.Add(child);
                    }
                    Collect(field.Value, children, decimals, FieldPath(path, field.Key));
                }
                break;

            case ShredType.Array:
            {
                var elements = new List<VariantValue>();
                foreach (var value in values)
                {
                    if (value.IsArray)
                        elements.AddRange(value.AsArray());
                }
                Collect(node.ArrayElement, elements, decimals, ElementPath(path));
                break;
            }

            case ShredType.Decimal4 or ShredType.Decimal8 or ShredType.Decimal16:
                decimals[path] = DecimalLayout(node.TypedValueType, values);
                break;
        }
    }

    private static VariantDecimalLayout DecimalLayout(ShredType width, List<VariantValue> values)
    {
        var (low, high) = width switch
        {
            ShredType.Decimal4 => (1, 9),
            ShredType.Decimal8 => (10, 18),
            _ => (19, 38),
        };

        bool any = false;
        int maxIntegerDigits = 0, maxScale = 0;
        foreach (var value in values)
        {
            if (value.PrimitiveType is not (VariantPrimitiveType.Decimal4 or VariantPrimitiveType.Decimal8 or VariantPrimitiveType.Decimal16))
                continue;
            any = true;
            var d = value.AsSqlDecimal();
            maxIntegerDigits = Math.Max(maxIntegerDigits, IntegerDigits(d));
            maxScale = Math.Max(maxScale, d.Scale);
        }

        if (!any)
            return new VariantDecimalLayout(width, high, 0);

        int precision = Math.Min(maxIntegerDigits + maxScale, 38);
        int scale = Math.Min(maxScale, Math.Max(0, 38 - maxIntegerDigits));
        // A layout inferred as Java infers it has the width its precision needs. One declared, or inferred otherwise,
        // may name another: the Parquet type follows the precision, and a reader shreds a value back as the width of
        // the Parquet type, so the precision is kept within the width's range.
        if (precision > high)
        {
            scale = Math.Max(0, Math.Min(scale, high - maxIntegerDigits));
            precision = high;
        }
        precision = Math.Max(precision, low);
        return new VariantDecimalLayout(width, precision, scale);
    }

    /// <summary>A decimal's integer digits as Java's <c>BigDecimal.precision() - scale()</c>: zero has one digit.</summary>
    internal static int IntegerDigits(SqlDecimal value)
    {
        var data = value.Data;
        var unscaled = new BigInteger((uint)data[0])
            | (new BigInteger((uint)data[1]) << 32)
            | (new BigInteger((uint)data[2]) << 64)
            | (new BigInteger((uint)data[3]) << 96);
        return unscaled.ToString(System.Globalization.CultureInfo.InvariantCulture).Length - value.Scale;
    }

    /// <summary>Whether <paramref name="schema"/> shreds a decimal, so that its layout needs the sample's values.</summary>
    internal static bool NeedsSample(ShredSchema schema) => ContainsDecimal(schema);

    private static bool ContainsDecimal(ShredSchema node) => node.TypedValueType switch
    {
        ShredType.Decimal4 or ShredType.Decimal8 or ShredType.Decimal16 => true,
        ShredType.Object => node.ObjectFields.Values.Any(ContainsDecimal),
        ShredType.Array => ContainsDecimal(node.ArrayElement),
        _ => false,
    };

    private static ShredSchema WithoutDecimals(ShredSchema node) => node.TypedValueType switch
    {
        ShredType.Decimal4 or ShredType.Decimal8 or ShredType.Decimal16 => ShredSchema.Primitive(ShredType.Binary),
        // In the same order: the builder lays an object's fields out as its schema enumerates them.
        ShredType.Object => ShredSchema.ForObject(
            node.ObjectFields.ToDictionary(f => f.Key, f => WithoutDecimals(f.Value), StringComparer.Ordinal)),
        ShredType.Array => ShredSchema.ForArray(WithoutDecimals(node.ArrayElement)),
        _ => node,
    };

    /// <summary>The schema Arrow's shredder is handed: <see cref="Schema"/> with each decimal leaf a placeholder.</summary>
    internal ShredSchema UpstreamSchema => _upstream;

    /// <summary>
    /// Builds each decimal leaf of <paramref name="shredded"/>, which Arrow shredded by <see cref="UpstreamSchema"/>
    /// from <paramref name="values"/> (one per row, <paramref name="isSqlNull"/> marking placeholders), as this layout
    /// types it. Each value at a decimal leaf's path is shredded if it fits the leaf, and otherwise kept whole in the
    /// residual: the bytes Arrow wrote, or for a value Arrow put in the placeholder (a binary), its own encoding.
    /// </summary>
    internal VariantArray BuildDecimals(VariantArray shredded, IReadOnlyList<VariantValue> values, ReadOnlySpan<bool> isSqlNull)
    {
        if (_decimals.Count == 0)
            return shredded;

        var storage = shredded.StorageArray.Data;
        RequireUnsliced(storage);
        var type = (StructType)storage.DataType;
        int valueIndex = type.GetFieldIndex("value");
        int typedIndex = type.GetFieldIndex("typed_value");

        var slots = new VariantValue?[values.Count];
        for (int i = 0; i < slots.Length; i++)
            slots[i] = !isSqlNull.IsEmpty && isSqlNull[i] ? null : values[i];

        var children = storage.Children.ToArray();
        (children[valueIndex], children[typedIndex]) = Build(Schema, children[valueIndex], children[typedIndex], slots, "");
        var newStorage = new ArrayData(
            WithChildTypes(type, children), storage.Length, storage.NullCount, 0, storage.Buffers, children,
            storage.Dictionary);
        // The extension type from the new storage: the old one's storage type has each placeholder's binary.
        var built = new VariantArray(Apache.Arrow.ArrowArrayFactory.BuildArray(newStorage));
        // Build reads validity bitmaps off shredded's buffers (IsValid); the result shares them besides.
        GC.KeepAlive(shredded);
        return built;
    }

    // One {value, typed_value} pair, its slots the original values at its path (null where none is: a missing field,
    // a row its parent did not shred, a SQL null).
    private (ArrayData Value, ArrayData Typed) Build(
        ShredSchema node, ArrayData value, ArrayData typed, VariantValue?[] slots, string path)
    {
        if (!ContainsDecimal(node))
            return (value, typed);
        RequireUnsliced(value);
        RequireUnsliced(typed);

        switch (node.TypedValueType)
        {
            case ShredType.Object:
            {
                var type = (StructType)typed.DataType;
                var groups = typed.Children.ToArray();
                for (int f = 0; f < type.Fields.Count; f++)
                {
                    string name = type.Fields[f].Name;
                    var child = node.ObjectFields[name];
                    if (!ContainsDecimal(child))
                        continue;
                    var childSlots = new VariantValue?[slots.Length];
                    for (int i = 0; i < slots.Length; i++)
                    {
                        if (IsValid(typed, i) && slots[i] is { IsObject: true } obj
                            && obj.AsObject().TryGetValue(name, out var fieldValue))
                        {
                            childSlots[i] = fieldValue;
                        }
                    }
                    groups[f] = BuildGroup(child, groups[f], childSlots, FieldPath(path, name));
                }
                return (value, new ArrayData(
                    WithChildTypes(type, groups), typed.Length, typed.NullCount, 0, typed.Buffers, groups, typed.Dictionary));
            }

            case ShredType.Array:
            {
                var type = (ListType)typed.DataType;
                var offsets = MemoryMarshalOffsets(typed);
                var element = typed.Children[0];
                var elementSlots = new VariantValue?[element.Length];
                for (int i = 0; i < slots.Length; i++)
                {
                    if (!IsValid(typed, i) || slots[i] is not { IsArray: true } array)
                        continue;
                    var items = array.AsArray();
                    int start = offsets[i];
                    if (offsets[i + 1] - start != items.Count)
                        throw new InvalidOperationException("A shredded array's element count differs from its value's.");
                    for (int e = 0; e < items.Count; e++)
                        elementSlots[start + e] = items[e];
                }
                var built = BuildGroup(node.ArrayElement, element, elementSlots, ElementPath(path));
                var f = type.ValueField;
                var newType = new ListType(new Field(f.Name, built.DataType, f.IsNullable, f.Metadata));
                return (value, new ArrayData(
                    newType, typed.Length, typed.NullCount, 0, typed.Buffers, [built], typed.Dictionary));
            }

            default:
                return BuildLeaf(_decimals[path], value, slots);
        }
    }

    private ArrayData BuildGroup(ShredSchema node, ArrayData group, VariantValue?[] slots, string path)
    {
        RequireUnsliced(group);
        var type = (StructType)group.DataType;
        int valueIndex = type.GetFieldIndex("value");
        int typedIndex = type.GetFieldIndex("typed_value");
        var children = group.Children.ToArray();
        (children[valueIndex], children[typedIndex]) = Build(node, children[valueIndex], children[typedIndex], slots, path);
        return new ArrayData(
            WithChildTypes(type, children), group.Length, group.NullCount, 0, group.Buffers, children, group.Dictionary);
    }

    private static (ArrayData Value, ArrayData Typed) BuildLeaf(VariantDecimalLayout layout, ArrayData valueData, VariantValue?[] slots)
    {
        var residual = (BinaryArray)Apache.Arrow.ArrowArrayFactory.BuildArray(valueData);
        var values = new BinaryArray.Builder();
        var typed = new Decimal128Array.Builder(new Decimal128Type(layout.Precision, layout.Scale));
        VariantBuilder? encoder = null;
        for (int i = 0; i < slots.Length; i++)
        {
            if (slots[i] is { } slot && layout.Fits(slot, out var scaled))
            {
                values.AppendNull();
                typed.Append(scaled);
                continue;
            }

            typed.AppendNull();
            if (residual.IsValid(i))
                values.Append(residual.GetBytes(i));
            else if (slots[i] is { } other)
                // Arrow shredded it into the placeholder, so it is a binary: a primitive, whose encoding names no field.
                values.Append((encoder ??= new VariantBuilder()).Encode(other).Value.AsSpan());
            else
                values.AppendNull();
        }
        GC.KeepAlive(residual);
        return (values.Build().Data, typed.Build().Data);
    }

    private static bool IsValid(ArrayData data, int index) =>
        data.NullCount == 0 || data.Buffers[0].IsEmpty || BitUtility.GetBit(data.Buffers[0].Span, index);

    private static int[] MemoryMarshalOffsets(ArrayData list)
    {
        var span = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(list.Buffers[1].Span);
        return span.Slice(0, list.Length + 1).ToArray();
    }

    private static StructType WithChildTypes(StructType type, ArrayData[] children)
    {
        var fields = new Field[type.Fields.Count];
        for (int i = 0; i < fields.Length; i++)
        {
            var f = type.Fields[i];
            fields[i] = ReferenceEquals(f.DataType, children[i].DataType)
                ? f
                : new Field(f.Name, children[i].DataType, f.IsNullable, f.Metadata);
        }
        return new StructType(fields);
    }

    private static void RequireUnsliced(ArrayData data)
    {
        if (data.Offset != 0)
            throw new NotSupportedException($"Cannot rebuild a sliced shredded variant array (offset {data.Offset}).");
    }
}
