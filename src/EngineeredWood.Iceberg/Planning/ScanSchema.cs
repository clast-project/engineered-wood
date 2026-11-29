// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Planning;

/// <summary>
/// The schema a scan reads with, indexed for binding a filter and for reading file metrics by field id.
/// </summary>
/// <remarks>
/// <para>A filter binds by path, case-sensitively, as Iceberg Java's scans do by default. A path walks struct
/// fields only: a field inside a list or map has no single value per row, so it is not a column a row filter
/// can name (Java refuses it too, having no accessor for it). A struct, list or map column itself binds
/// (<c>st IS NULL</c>), as it does in Java, but has no metrics, so it never prunes a file. A path the schema
/// does not have is refused with
/// <see cref="UnboundReferenceException"/>, as Java refuses it with a <c>ValidationException</c>: the
/// corpus's time-travel captures show Java refusing a column the snapshot's schema does not have yet.</para>
/// <para>The shared <see cref="StatisticsEvaluator"/> hands an accessor a bound reference's
/// <see cref="BoundReference.Name"/>, not its id, so every bindable field gets a name of its own: its full
/// dotted name, which Iceberg requires to be unique. A schema that breaks that rule (a top-level column named
/// <c>s.x</c> beside struct <c>s</c>'s field <c>x</c>) still binds each path to its own field, and the fields
/// whose full names collide get an alias, <c>s.x#id</c> (with more <c>#</c>s until it is unused), so neither can
/// read the other's metrics (#771).</para>
/// </remarks>
internal sealed class ScanSchema
{
    private readonly Dictionary<int, (string Name, PrimitiveType? Type)> _byId = new();
    private readonly Dictionary<string, int> _byName = new(StringComparer.Ordinal);

    public ScanSchema(Schema schema)
    {
        Schema = schema;
        var fullNames = new List<(int Id, string FullName, PrimitiveType? Type)>();
        Collect(schema.Fields, prefix: null);

        // An alias must not take a name some other field has, or one an earlier alias took: a top-level column
        // may be named "s.x#12" too.
        var taken = new HashSet<string>(fullNames.Select(f => f.FullName), StringComparer.Ordinal);
        var collisions = new HashSet<string>(
            fullNames.GroupBy(f => f.FullName, StringComparer.Ordinal).Where(g => g.Count() > 1).Select(g => g.Key),
            StringComparer.Ordinal);
        foreach (var (id, fullName, type) in fullNames)
        {
            string name = fullName;
            if (collisions.Contains(fullName))
            {
                name = fullName + "#" + id.ToString(System.Globalization.CultureInfo.InvariantCulture);
                while (!taken.Add(name))
                    name += "#";
            }
            _byId[id] = (name, type);
            _byName[name] = id;
        }

        BoundTypes = ManifestValues.BoundColumnTypes(schema);
        Accessor = new IcebergStatisticsAccessor(this);

        void Collect(IReadOnlyList<NestedField> fields, string? prefix)
        {
            foreach (var field in fields)
            {
                string fullName = prefix is null ? field.Name : prefix + "." + field.Name;
                // Every struct-reachable field binds; only a primitive one has metrics. Nothing inside a list or
                // a map is a row filter's column.
                fullNames.Add((field.Id, fullName, field.Type as PrimitiveType));
                if (field.Type is StructType s)
                    Collect(s.Fields, fullName);
            }
        }
    }

    /// <summary>The schema itself.</summary>
    public Schema Schema { get; }

    /// <summary>
    /// The columns whose raw bounds planning decodes, by field id (see
    /// <see cref="ManifestValues.BoundColumnTypes"/>).
    /// </summary>
    public IReadOnlyDictionary<int, PrimitiveType> BoundTypes { get; }

    /// <summary>Reads a data file's metrics for the shared evaluator.</summary>
    public IcebergStatisticsAccessor Accessor { get; }

    /// <summary>
    /// <paramref name="filter"/> with every column reference bound to its field. Throws
    /// <see cref="UnboundReferenceException"/> for a path the schema does not have.
    /// </summary>
    public Predicate Bind(Predicate filter) =>
        filter is TruePredicate ? filter : new ExpressionBinder(Resolve).Bind(filter);

    /// <summary>
    /// The primitive field an accessor is handed for <paramref name="column"/>, the bound name. False for a
    /// struct, list or map column, which has no metrics.
    /// </summary>
    public bool TryGetField(IReadOnlyList<string> column, out int fieldId, out PrimitiveType type)
    {
        if (column.Count == 1 && _byName.TryGetValue(column[0], out fieldId) && _byId[fieldId].Type is { } primitive)
        {
            type = primitive;
            return true;
        }
        fieldId = 0;
        type = null!;
        return false;
    }

    private BoundReference? Resolve(IReadOnlyList<string> path)
    {
        IReadOnlyList<NestedField> fields = Schema.Fields;
        NestedField? field = null;
        for (int i = 0; i < path.Count; i++)
        {
            field = null;
            foreach (var f in fields)
            {
                if (string.Equals(f.Name, path[i], StringComparison.Ordinal))
                {
                    field = f;
                    break;
                }
            }
            if (field is null)
                return null;
            if (i < path.Count - 1)
            {
                if (field.Type is not StructType s)
                    return null;
                fields = s.Fields;
            }
        }

        return field is not null && _byId.TryGetValue(field.Id, out var bound)
            ? new BoundReference(field.Id, bound.Name)
            : null;
    }
}

/// <summary>
/// Adapts a <see cref="DataFile"/>'s metrics for the shared <see cref="StatisticsEvaluator"/>, which hands
/// it a bound reference's name; <see cref="ScanSchema"/> gives each field a name of its own.
/// </summary>
internal sealed class IcebergStatisticsAccessor : IStatisticsAccessor<DataFile>, INanCountAccessor<DataFile>
{
    private readonly ScanSchema _schema;

    public IcebergStatisticsAccessor(ScanSchema schema)
    {
        _schema = schema;
    }

    public LiteralValue? GetMinValue(DataFile stats, IReadOnlyList<string> column) =>
        _schema.TryGetField(column, out int id, out _) && stats.ColumnLowerBounds is { } b && b.TryGetValue(id, out var v)
            ? v : (LiteralValue?)null;

    public LiteralValue? GetMaxValue(DataFile stats, IReadOnlyList<string> column) =>
        _schema.TryGetField(column, out int id, out _) && stats.ColumnUpperBounds is { } b && b.TryGetValue(id, out var v)
            ? v : (LiteralValue?)null;

    public long? GetNullCount(DataFile stats, IReadOnlyList<string> column) =>
        _schema.TryGetField(column, out int id, out _) && stats.NullValueCounts is { } c && c.TryGetValue(id, out long n)
            ? n : null;

    public long? GetNanCount(DataFile stats, IReadOnlyList<string> column) =>
        _schema.TryGetField(column, out int id, out _) && stats.NanValueCounts is { } c && c.TryGetValue(id, out long n)
            ? n : null;

    /// <summary>
    /// The column's value count, which Iceberg defines as every value, null and NaN ones included (spec field 109,
    /// <c>value_counts</c>), as the shared evaluator wants it. Without one, the record count: every bindable column
    /// is reached through structs only, so it has exactly one value, possibly null, per row.
    /// </summary>
    public long? GetValueCount(DataFile stats, IReadOnlyList<string> column)
    {
        if (!_schema.TryGetField(column, out int id, out _))
            return null;
        return stats.ValueCounts is { } c && c.TryGetValue(id, out long n) ? n : stats.RecordCount;
    }

    // Iceberg truncates string and binary bounds (the default metrics mode is truncate(16)): a truncated
    // lower bound is a prefix and an upper bound is rounded up, so both still bound the values, but neither is
    // a value.
    public bool IsMinExact(DataFile stats, IReadOnlyList<string> column) => !MayBeTruncated(column);

    public bool IsMaxExact(DataFile stats, IReadOnlyList<string> column) => !MayBeTruncated(column);

    private bool MayBeTruncated(IReadOnlyList<string> column) =>
        !_schema.TryGetField(column, out _, out var type) || type is StringType or BinaryType or FixedType;
}
