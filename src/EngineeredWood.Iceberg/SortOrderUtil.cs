// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg;

/// <summary>
/// Iceberg Java 1.12's <c>SortOrderUtil</c> and the transform ordering rules it relies on (<c>preservesOrder</c>,
/// <c>satisfiesOrderOf</c>), from the 1.12.0 bytecode; see issue #1163.
/// </summary>
internal static class SortOrderUtil
{
    /// <summary>
    /// Java's <c>buildSortOrder(schema, spec, order)</c>: <paramref name="order"/> with the partition fields of
    /// <paramref name="spec"/> it does not already cluster by prepended, ascending with nulls first, so that rows come
    /// out grouped by partition.
    /// </summary>
    /// <remarks>
    /// The fields to cluster by are the spec's non-void fields, less any that another field on the same source orders
    /// more finely (<c>hour(ts)</c> drops <c>day(ts)</c>). A leading run of sort fields that are exactly partition
    /// fields satisfies those; the first sort field that is not satisfies any partition field on its source whose order
    /// it implies, and ends the walk. The fields left are prepended in spec order. An unsorted order of an
    /// unpartitioned spec stays unsorted. Void sort fields are dropped, as Java's <c>SortOrderVisitor</c> skips them.
    /// </remarks>
    public static IReadOnlyList<SortField> BuildSortOrder(PartitionSpec spec, IReadOnlyList<SortField> order)
    {
        if (order.Count == 0 && spec.Fields.Count == 0)
            return [];

        var required = RequiredClusteringFields(spec);
        foreach (var field in order)
        {
            var key = (TransformConverter.Format(field.Transform), field.SourceId);
            int at = required.FindIndex(r => Key(r) == key);
            if (at >= 0)
            {
                required.RemoveAt(at);
                continue;
            }

            foreach (var partitionField in spec.Fields)
            {
                if (field.SourceId == partitionField.SourceId && SatisfiesOrderOf(field.Transform, partitionField.Transform))
                    required.RemoveAll(r => Key(r) == Key(partitionField));
            }

            break;
        }

        var result = new List<SortField>(required.Count + order.Count);
        foreach (var field in required)
            result.Add(new SortField(field.SourceId, field.Transform, SortDirection.Asc, NullOrder.NullsFirst));
        result.AddRange(order.Where(f => f.Transform is not VoidTransform));
        return result;
    }

    /// <summary>
    /// Java's <c>findTableSortOrder</c>: the first of the table's sort orders with the same fields as
    /// <paramref name="order"/> (<see cref="SameOrder"/>), or <see cref="SortOrder.Unsorted"/>.
    /// </summary>
    public static SortOrder FindTableSortOrder(IEnumerable<SortOrder> tableOrders, IReadOnlyList<SortField> order) =>
        tableOrders.FirstOrDefault(o => SameOrder(o.Fields, order)) ?? SortOrder.Unsorted;

    /// <summary>
    /// Java's <c>SortOrder.sameOrder</c>: the same fields in the same order, each with the same transform, source,
    /// direction and null order. Order ids are not compared.
    /// </summary>
    public static bool SameOrder(IReadOnlyList<SortField> left, IReadOnlyList<SortField> right)
    {
        if (left.Count != right.Count)
            return false;
        for (int i = 0; i < left.Count; i++)
        {
            var a = left[i];
            var b = right[i];
            if (a.SourceId != b.SourceId || a.Direction != b.Direction || a.NullOrder != b.NullOrder
                || TransformConverter.Format(a.Transform) != TransformConverter.Format(b.Transform))
                return false;
        }

        return true;
    }

    /// <summary>Java's <c>Transform.preservesOrder</c>: whether a transform keeps its source's order.</summary>
    public static bool PreservesOrder(Transform transform) => transform is IdentityTransform or TruncateTransform
        or YearTransform or MonthTransform or DayTransform or HourTransform;

    /// <summary>
    /// Java's <c>Transform.satisfiesOrderOf</c>: whether data ordered by <paramref name="transform"/> is also ordered
    /// by <paramref name="other"/>.
    /// </summary>
    public static bool SatisfiesOrderOf(Transform transform, Transform other)
    {
        switch (transform)
        {
            case IdentityTransform:
                return PreservesOrder(other);
            case TruncateTransform t:
                return other is TruncateTransform o && o.Width <= t.Width;
            case YearTransform or MonthTransform or DayTransform or HourTransform:
                // TransformUtil.satisfiesOrderOf: this granularity's duration in hours is at most the other's.
                return Hours(other) is { } otherHours && Hours(transform)!.Value <= otherHours;
            default:
                // Bucket, void and unknown transforms: Transform's default, equality.
                return TransformConverter.Format(transform) == TransformConverter.Format(other);
        }
    }

    /// <summary><c>ChronoUnit.getDuration().toHours()</c> of a time transform's granularity.</summary>
    private static long? Hours(Transform transform) => transform switch
    {
        HourTransform => 1,
        DayTransform => 24,
        // Java's estimated durations: a month is 31556952 / 12 seconds, a year 31556952 seconds.
        MonthTransform => 31556952L / 12 / 3600,
        YearTransform => 31556952L / 3600,
        _ => null,
    };

    /// <summary>
    /// Java's <c>requiredClusteringFields</c>: the spec's non-void fields, keyed by transform and source, less any that
    /// another field on the same source satisfies the order of.
    /// </summary>
    private static List<PartitionField> RequiredClusteringFields(PartitionSpec spec)
    {
        var fields = new List<PartitionField>();
        foreach (var field in spec.Fields)
        {
            if (field.Transform is VoidTransform)
                continue;
            // A LinkedHashMap's put keeps the first position and takes the later value.
            int at = fields.FindIndex(f => Key(f) == Key(field));
            if (at >= 0)
                fields[at] = field;
            else
                fields.Add(field);
        }

        foreach (var field in spec.Fields)
        {
            foreach (var other in spec.Fields)
            {
                if (!ReferenceEquals(field, other) && !field.Equals(other) && field.SourceId == other.SourceId
                    && SatisfiesOrderOf(field.Transform, other.Transform))
                    fields.RemoveAll(f => Key(f) == Key(other));
            }
        }

        return fields;
    }

    private static (string Transform, int SourceId) Key(PartitionField field) =>
        (TransformConverter.Format(field.Transform), field.SourceId);
}
