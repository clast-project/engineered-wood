// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.RegularExpressions;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// How much of a column's metrics a data file records: <c>none</c>, <c>counts</c>, <c>truncate(N)</c> or
/// <c>full</c>, as <c>write.metadata.metrics.*</c> spells them.
/// </summary>
/// <param name="Kind">Which mode.</param>
/// <param name="Length">The truncation length of <c>truncate(N)</c>; 0 for the other modes.</param>
internal readonly record struct MetricsMode(MetricsModeKind Kind, int Length)
{
    public static readonly MetricsMode None = new(MetricsModeKind.None, 0);
    public static readonly MetricsMode Counts = new(MetricsModeKind.Counts, 0);
    public static readonly MetricsMode Full = new(MetricsModeKind.Full, 0);
    public static readonly MetricsMode Default = Truncate(16);

    public static MetricsMode Truncate(int length) => new(MetricsModeKind.Truncate, length);

    /// <summary>Whether the mode records value, null and NaN counts.</summary>
    public bool RecordsCounts => Kind != MetricsModeKind.None;

    /// <summary>Whether the mode records lower and upper bounds.</summary>
    public bool RecordsBounds => Kind is MetricsModeKind.Truncate or MetricsModeKind.Full;

    /// <summary>The length string and binary bounds are truncated to: unlimited for <c>full</c>.</summary>
    public int BoundLength => Kind == MetricsModeKind.Full ? int.MaxValue : Length;

    private static readonly Regex TruncatePattern = new(@"^truncate\((\d+)\)$", RegexOptions.CultureInvariant);

    /// <summary>Parses a mode as Java's <c>MetricsModes.fromString</c> does: case-insensitive, untrimmed.</summary>
    public static bool TryParse(string text, out MetricsMode mode)
    {
        if (string.Equals(text, "none", StringComparison.OrdinalIgnoreCase))
            mode = None;
        else if (string.Equals(text, "counts", StringComparison.OrdinalIgnoreCase))
            mode = Counts;
        else if (string.Equals(text, "full", StringComparison.OrdinalIgnoreCase))
            mode = Full;
        else if (TruncatePattern.Match(text.ToLowerInvariant()) is { Success: true } m
                 && int.TryParse(m.Groups[1].Value, NumberStyles.None, CultureInfo.InvariantCulture, out int length)
                 && length > 0)
            mode = Truncate(length);
        else
        {
            mode = default;
            return false;
        }

        return true;
    }

    public override string ToString() => Kind switch
    {
        MetricsModeKind.None => "none",
        MetricsModeKind.Counts => "counts",
        MetricsModeKind.Full => "full",
        _ => $"truncate({Length.ToString(CultureInfo.InvariantCulture)})",
    };
}

/// <summary>The metrics modes.</summary>
internal enum MetricsModeKind
{
    None,
    Counts,
    Truncate,
    Full,
}

/// <summary>
/// Each column's metrics mode under a table's properties, as Iceberg Java's <c>MetricsConfig.from</c> derives it.
/// </summary>
/// <remarks>
/// <para>A column is named by its full dotted path (<c>st.a</c>, <c>ls.element</c>, <c>m.key</c>, <c>m.value</c>),
/// and a mode set for a column applies to it alone, not to the fields under it.</para>
/// <para>Without <c>write.metadata.metrics.default</c>, a table of more than
/// <c>write.metadata.metrics.max-inferred-column-defaults</c> (100) fields, struct, list and map fields included,
/// gets metrics for its first 100 primitive columns only, taken a struct's direct columns before its nested ones.
/// Columns of the default sort order whose transform preserves order are then raised to <c>truncate(16)</c> when the
/// default records no bounds. Per-column properties override all of that. A value that does not parse is ignored,
/// as Java ignores it after a warning.</para>
/// </remarks>
internal sealed class MetricsConfig
{
    public const string DefaultModeProperty = "write.metadata.metrics.default";
    public const string ColumnModePrefix = "write.metadata.metrics.column.";
    public const string MaxInferredColumnsProperty = "write.metadata.metrics.max-inferred-column-defaults";
    public const int DefaultMaxInferredColumns = 100;

    private readonly MetricsMode _default;
    private readonly Dictionary<string, MetricsMode> _columns;

    private MetricsConfig(MetricsMode defaultMode, Dictionary<string, MetricsMode> columns)
    {
        _default = defaultMode;
        _columns = columns;
    }

    /// <summary>The mode of the column named <paramref name="columnName"/>, its full dotted path.</summary>
    public MetricsMode ModeOf(string columnName) =>
        _columns.TryGetValue(columnName, out var mode) ? mode : _default;

    public static MetricsConfig From(
        IReadOnlyDictionary<string, string> properties, Schema schema, SortOrder? sortOrder)
    {
        var columns = new Dictionary<string, MetricsMode>(StringComparer.Ordinal);
        var names = ColumnNames.Of(schema);

        MetricsMode defaultMode;
        if (properties.TryGetValue(DefaultModeProperty, out string? text))
        {
            defaultMode = MetricsMode.TryParse(text, out var parsed) ? parsed : MetricsMode.Default;
        }
        else
        {
            int max = DefaultMaxInferredColumns;
            if (properties.TryGetValue(MaxInferredColumnsProperty, out string? maxText)
                && int.TryParse(maxText, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int parsedMax)
                && parsedMax >= 0)
                max = parsedMax;

            if (CountIds(schema.Fields) <= max)
            {
                defaultMode = MetricsMode.Default;
            }
            else
            {
                defaultMode = MetricsMode.None;
                foreach (int id in LimitFieldIds(schema, max))
                    columns[names[id]] = MetricsMode.Default;
            }
        }

        if (sortOrder is not null && !defaultMode.RecordsBounds)
        {
            foreach (var field in sortOrder.Fields)
            {
                if (field.SourceIds is not { Count: > 1 } && PreservesOrder(field.Transform) && names.TryGetValue(field.SourceId, out string? name))
                    columns[name] = MetricsMode.Default;
            }
        }

        foreach (var (key, value) in properties)
        {
            if (key.StartsWith(ColumnModePrefix, StringComparison.Ordinal)
                && MetricsMode.TryParse(value, out var mode))
                columns[key.Substring(ColumnModePrefix.Length)] = mode;
        }

        return new MetricsConfig(defaultMode, columns);
    }

    private static bool PreservesOrder(Transform transform) =>
        transform is IdentityTransform or TruncateTransform or YearTransform or MonthTransform or DayTransform or HourTransform;

    /// <summary>Every field id the schema holds: structs, lists, maps and their elements, keys and values included.</summary>
    private static int CountIds(IReadOnlyList<NestedField> fields)
    {
        int count = 0;
        foreach (var field in fields)
            count += 1 + CountIds(field.Type);
        return count;
    }

    private static int CountIds(IcebergType type) => type switch
    {
        StructType s => CountIds(s.Fields),
        ListType l => 1 + CountIds(l.ElementType),
        MapType m => 2 + CountIds(m.KeyType) + CountIds(m.ValueType),
        _ => 0,
    };

    /// <summary>
    /// The first <paramref name="limit"/> primitive columns, as Java's <c>MetricsConfig.limitFieldIds</c> takes them:
    /// at each struct its direct primitive fields in order, then the fields under its nested ones.
    /// </summary>
    private static List<int> LimitFieldIds(Schema schema, int limit)
    {
        var ids = new List<int>();
        if (limit > 0)
            VisitStruct(schema.Fields);
        return ids;

        bool Full() => ids.Count >= limit;

        void Add(int id, IcebergType type)
        {
            if (!Full() && (type is PrimitiveType || type is VariantType))
                ids.Add(id);
        }

        void VisitStruct(IReadOnlyList<NestedField> fields)
        {
            foreach (var field in fields)
            {
                Add(field.Id, field.Type);
                if (Full())
                    return;
            }

            foreach (var field in fields)
            {
                if (Full())
                    return;
                Visit(field.Type);
            }
        }

        void Visit(IcebergType type)
        {
            switch (type)
            {
                case StructType s:
                    VisitStruct(s.Fields);
                    break;
                case ListType l:
                    Add(l.ElementId, l.ElementType);
                    if (!Full())
                        Visit(l.ElementType);
                    break;
                case MapType m:
                    Add(m.KeyId, m.KeyType);
                    Add(m.ValueId, m.ValueType);
                    if (!Full())
                        Visit(m.KeyType);
                    if (!Full())
                        Visit(m.ValueType);
                    break;
            }
        }
    }
}

/// <summary>Each field's full dotted name, as Java's <c>Schema.findColumnName</c> gives it.</summary>
internal static class ColumnNames
{
    public static Dictionary<int, string> Of(Schema schema)
    {
        var names = new Dictionary<int, string>();
        foreach (var field in schema.Fields)
            Add(field.Id, field.Name, field.Type);
        return names;

        void Add(int id, string name, IcebergType type)
        {
            names[id] = name;
            switch (type)
            {
                case StructType s:
                    foreach (var field in s.Fields)
                        Add(field.Id, name + "." + field.Name, field.Type);
                    break;
                case ListType l:
                    Add(l.ElementId, name + ".element", l.ElementType);
                    break;
                case MapType m:
                    Add(m.KeyId, name + ".key", m.KeyType);
                    Add(m.ValueId, name + ".value", m.ValueType);
                    break;
            }
        }
    }
}
