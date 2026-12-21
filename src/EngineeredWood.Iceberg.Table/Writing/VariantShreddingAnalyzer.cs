// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Data.SqlTypes;
using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;
using Apache.Arrow.Scalars.Variant;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// Iceberg Java 1.12's <c>org.apache.iceberg.parquet.VariantShreddingAnalyzer</c>: the shred layout of a variant
/// column, inferred from a file's first rows (#1252).
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item>A value's type is its variant physical type, the two booleans counting as one. A field is shredded only if
/// every value of it falls in one family: the integers (8 to 64 bits) widen to the widest seen, as do the decimals (4 to
/// 16 bytes); every other type is a family of its own (float and double apart, microseconds and nanoseconds apart).
/// Variant nulls are not observed.</item>
/// <item>A column whose values are of more than one family is not shredded. A field whose values are is left out,
/// and its siblings still shred.</item>
/// <item>A field seen in under 10% of the column's observed (non-null) values is left out. The denominator is the
/// column's count at every level, as in Java's <c>pruneInfrequentFields(child, totalRows)</c>, not the parent object's
/// or array's: a field of a nested object present in few rows is left out with it. A field inside an array is counted
/// once per element. Past 300 fields at a level, the most frequent are kept, the earlier name winning a tie.</item>
/// <item>Recursion stops 50 levels down. A level stops taking new fields once it has 1000.</item>
/// <item>An object's fields are laid out by name, in ordinal order; an object or array none of whose fields or
/// elements shred is not shredded.</item>
/// <item>A decimal's width follows its precision, the most integer digits plus the largest scale (at most 38): 4 bytes
/// to 9 digits, 8 to 18, else 16. The Parquet writer takes the same precision and scale for the column from the same
/// rows (<see cref="EngineeredWood.Parquet.ParquetWriteOptions.VariantShredSampleRows"/>).</item>
/// </list>
/// </remarks>
internal static class VariantShreddingAnalyzer
{
    private const double MinFieldFrequency = 0.10;
    private const int MaxShreddedFields = 300;
    private const int MaxShreddingDepth = 50;
    private const int MaxIntermediateFields = 1000;

    private const ShredType ObjectKind = ShredType.Object;
    private const ShredType ArrayKind = ShredType.Array;

    private static readonly ShredType[] Integers = [ShredType.Int8, ShredType.Int16, ShredType.Int32, ShredType.Int64];
    private static readonly ShredType[] Decimals = [ShredType.Decimal4, ShredType.Decimal8, ShredType.Decimal16];

    /// <summary>The layout of <paramref name="values"/>' column, or null when it is not to be shredded.</summary>
    public static ShredSchema? Analyze(VariantArray values)
    {
        var root = new PathNode(null);
        for (int i = 0; i < values.Length; i++)
        {
            if (!values.IsNull(i))
                Traverse(root, values.GetLogicalVariantValue(i), 0);
        }

        var rootType = root.Info.AdmittedType();
        if (rootType is null)
            return null;
        Prune(root, root.Info.Observations);
        return BuildTypedValue(root, rootType.Value);
    }

    private static void Traverse(PathNode node, VariantValue value, int depth)
    {
        if (value.IsNull)
            return;
        node.Info.Observe(value);

        if (value.IsObject && depth < MaxShreddingDepth)
        {
            foreach (var field in value.AsObject())
            {
                if (!node.ObjectChildren.TryGetValue(field.Key, out var child))
                {
                    if (node.ObjectChildren.Count >= MaxIntermediateFields)
                        continue;
                    node.ObjectChildren[field.Key] = child = new PathNode(field.Key);
                }
                Traverse(child, field.Value, depth + 1);
            }
        }
        else if (value.IsArray && depth < MaxShreddingDepth)
        {
            node.ArrayElement ??= new PathNode(null);
            foreach (var element in value.AsArray())
                Traverse(node.ArrayElement, element, depth + 1);
        }
    }

    private static void Prune(PathNode node, int total)
    {
        if (node.ObjectChildren.Count == 0 && node.ArrayElement is null)
            return;

        foreach (string name in node.ObjectChildren
                     .Where(c => (double)c.Value.Info.Observations / total < MinFieldFrequency)
                     .Select(c => c.Key).ToList())
            node.ObjectChildren.Remove(name);

        if (node.ObjectChildren.Count > MaxShreddedFields)
        {
            var keep = new HashSet<string>(
                node.ObjectChildren
                    .OrderByDescending(c => c.Value.Info.Observations)
                    .ThenBy(c => c.Key, StringComparer.Ordinal)
                    .Take(MaxShreddedFields)
                    .Select(c => c.Key),
                StringComparer.Ordinal);
            foreach (string name in node.ObjectChildren.Keys.Where(k => !keep.Contains(k)).ToList())
                node.ObjectChildren.Remove(name);
        }

        foreach (var child in node.ObjectChildren.Values)
            Prune(child, total);
        if (node.ArrayElement is not null)
            Prune(node.ArrayElement, total);
    }

    private static ShredSchema? BuildTypedValue(PathNode node, ShredType type) => type switch
    {
        ArrayKind => ArrayTypedValue(node),
        ObjectKind => ObjectTypedValue(node),
        ShredType.Decimal4 or ShredType.Decimal8 or ShredType.Decimal16 => ShredSchema.Primitive(node.Info.DecimalWidth()),
        _ => ShredSchema.Primitive(type),
    };

    private static ShredSchema? ObjectTypedValue(PathNode node)
    {
        // Added in name order: the shredder lays the fields out as the schema enumerates them.
        var fields = new Dictionary<string, ShredSchema>(StringComparer.Ordinal);
        foreach (var child in node.ObjectChildren.OrderBy(c => c.Key, StringComparer.Ordinal))
        {
            if (child.Value.Info.AdmittedType() is { } type && BuildTypedValue(child.Value, type) is { } schema)
                fields.Add(child.Key, schema);
        }
        return fields.Count == 0 ? null : ShredSchema.ForObject(fields);
    }

    private static ShredSchema? ArrayTypedValue(PathNode node)
    {
        if (node.ArrayElement?.Info.AdmittedType() is not { } type)
            return null;
        return BuildTypedValue(node.ArrayElement, type) is { } element ? ShredSchema.ForArray(element) : null;
    }

    private sealed class PathNode(string? name)
    {
        public string? Name { get; } = name;

        public Dictionary<string, PathNode> ObjectChildren { get; } = new(StringComparer.Ordinal);

        public PathNode? ArrayElement { get; set; }

        public FieldInfo Info { get; } = new();
    }

    private sealed class FieldInfo
    {
        private readonly Dictionary<ShredType, int> _counts = new();
        private int _maxDecimalScale;
        private int _maxDecimalIntegerDigits;

        public int Observations { get; private set; }

        public void Observe(VariantValue value)
        {
            Observations++;
            var kind = value.IsObject ? ObjectKind
                : value.IsArray ? ArrayKind
                : ShredSchema.ShredTypeFromPrimitive(value.PrimitiveType);
            _counts[kind] = _counts.TryGetValue(kind, out int n) ? n + 1 : 1;

            if (System.Array.IndexOf(Decimals, kind) >= 0)
            {
                var d = value.AsSqlDecimal();
                _maxDecimalIntegerDigits = Math.Max(_maxDecimalIntegerDigits, IntegerDigits(d));
                _maxDecimalScale = Math.Max(_maxDecimalScale, d.Scale);
            }
        }

        /// <summary>The one family every observation falls in, widened; null when they span several.</summary>
        public ShredType? AdmittedType()
        {
            ShredType? admitted = null;
            foreach (var kind in _counts.Keys)
            {
                if (admitted is not { } current)
                {
                    admitted = kind;
                    continue;
                }
                if (current == kind)
                    continue;
                var family = System.Array.IndexOf(Integers, current) >= 0 ? Integers
                    : System.Array.IndexOf(Decimals, current) >= 0 ? Decimals
                    : null;
                if (family is null)
                    return null;
                int a = System.Array.IndexOf(family, current), b = System.Array.IndexOf(family, kind);
                if (b < 0)
                    return null;
                admitted = family[Math.Max(a, b)];
            }
            return admitted;
        }

        /// <summary>The decimal width Java's <c>createDecimalTypedValue</c> gives the observed decimals.</summary>
        public ShredType DecimalWidth()
        {
            int precision = Math.Min(_maxDecimalIntegerDigits + _maxDecimalScale, 38);
            return precision <= 9 ? ShredType.Decimal4 : precision <= 18 ? ShredType.Decimal8 : ShredType.Decimal16;
        }

        // BigDecimal.precision() - scale(): the unscaled value's digits (zero has one) less the scale.
        private static int IntegerDigits(SqlDecimal value)
        {
            var data = value.Data;
            var unscaled = new BigInteger((uint)data[0])
                | (new BigInteger((uint)data[1]) << 32)
                | (new BigInteger((uint)data[2]) << 64)
                | (new BigInteger((uint)data[3]) << 96);
            return unscaled.ToString(System.Globalization.CultureInfo.InvariantCulture).Length - value.Scale;
        }
    }
}
