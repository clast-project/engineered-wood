// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Evolves a table's partition spec, as Iceberg Java 1.12's <c>UpdatePartitionSpec</c> does. Call
/// <see cref="Apply"/> to produce the updated metadata, and commit it through the catalog.</para>
/// <list type="bullet">
///   <item><b>Names.</b> A field added without a name gets Java's: the source column's name for <c>identity</c>, else
///   <c>col_bucket_N</c>, <c>col_trunc_W</c>, <c>col_year</c>, <c>col_month</c>, <c>col_day</c> or <c>col_hour</c>
///   (a nested source by its dotted name).</item>
///   <item><b>Removal.</b> From format version 2 a removed field leaves the spec. In version 1, whose specs must keep
///   every field's position, it becomes a <c>void</c> field, and is renamed <c>name_&lt;field id&gt;</c> if a later
///   field takes its name.</item>
///   <item><b>Field ids.</b> From version 2, a field whose source and transform match a field of any of the table's
///   specs (and whose name matches it, when one is given) is that field again: same id, and its old name when none
///   is given. Otherwise it gets the next id after <c>last-partition-id</c>.</item>
///   <item><b>Spec ids.</b> A result with the same fields (source, transform and name, in order) as one of the
///   table's specs is that spec; otherwise it is a new spec. An unchanged spec leaves the metadata as it was.</item>
///   <item><b>Refusals</b> (<see cref="ArgumentException"/>, with Java's messages): a field that duplicates one of
///   the spec's or of this update's, two time transforms of one source in one update, a name used twice or that is
///   another schema column's, removing or renaming a field added in this update, renaming and removing one field, a
///   source that is missing, not primitive or that the transform cannot take, and any change to a spec with a
///   transform this library does not know.</item>
/// </list>
/// <para>Names are matched case-sensitively, as Java's default is; there is no case-insensitive mode.</para>
/// </summary>
public sealed class PartitionSpecUpdate
{
    private readonly TableMetadata _metadata;
    private readonly PartitionSpec _spec;
    private readonly Schema _schema;
    private int _lastPartitionId;
    private bool _setAsDefault = true;

    private readonly Dictionary<string, PartitionField> _nameToField = new(StringComparer.Ordinal);
    private readonly Dictionary<(int SourceId, string Transform), PartitionField> _transformToField = [];
    private readonly List<PartitionField> _adds = [];
    private readonly Dictionary<string, PartitionField> _nameToAddedField = new(StringComparer.Ordinal);
    private readonly Dictionary<(int SourceId, string Transform), PartitionField> _transformToAddedField = [];
    private readonly Dictionary<int, PartitionField> _addedTimeFields = [];
    private readonly HashSet<int> _deletes = [];
    private readonly Dictionary<string, string> _renames = new(StringComparer.Ordinal);

    /// <summary>Starts an update of <paramref name="metadata"/>'s default partition spec.</summary>
    /// <exception cref="ArgumentException">The default spec has a transform this library does not know.</exception>
    public PartitionSpecUpdate(TableMetadata metadata)
    {
        _metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
        _spec = metadata.PartitionSpecs.First(s => s.SpecId == metadata.DefaultSpecId);
        _schema = metadata.Schemas.First(s => s.SchemaId == metadata.CurrentSchemaId);
        _lastPartitionId = metadata.LastPartitionId;

        if (_spec.Fields.FirstOrDefault(f => f.Transform is UnknownTransform) is { } unknown)
            throw new ArgumentException($"Cannot update partition spec with unknown transform: {JavaField(unknown)}");

        foreach (var field in _spec.Fields)
        {
            _nameToField[field.Name] = field;
            _transformToField[(field.SourceId, TransformText(field.Transform))] = field;
        }
    }

    /// <summary>Adds an <c>identity</c> partition field on <paramref name="sourceColumn"/>, named after it.</summary>
    public PartitionSpecUpdate AddField(string sourceColumn) => AddField(sourceColumn, Transform.Identity);

    /// <summary>
    /// Adds a partition field: <paramref name="transform"/> of <paramref name="sourceColumn"/> (a dotted name for a
    /// field inside a struct), named <paramref name="name"/> or, without one, as Java names it.
    /// </summary>
    /// <exception cref="ArgumentException">See the remarks on <see cref="PartitionSpecUpdate"/>.</exception>
    public PartitionSpecUpdate AddField(string sourceColumn, Transform transform, string? name = null)
    {
        if (sourceColumn is null) throw new ArgumentNullException(nameof(sourceColumn));
        if (transform is null) throw new ArgumentNullException(nameof(transform));

        if (name is not null && _nameToAddedField.TryGetValue(name, out var alreadyAdded))
            throw new ArgumentException($"Cannot add duplicate partition field: {JavaField(alreadyAdded)}", nameof(name));

        int sourceId = Resolve(sourceColumn, transform);
        var key = (sourceId, TransformText(transform));
        string term = JavaTerm(sourceColumn, transform);

        if (_transformToField.TryGetValue(key, out var existing) && _deletes.Contains(existing.FieldId))
        {
            // Removed and added back in one update: the field stays, renamed if the add names it otherwise.
            _deletes.Remove(existing.FieldId);
            return name is null || existing.Name == name ? this : RenameField(existing.Name, name);
        }

        if (existing is not null)
            throw new ArgumentException(
                $"Cannot add duplicate partition field {name ?? "null"}={term}, conflicts with {JavaField(existing)}", nameof(transform));
        if (_transformToAddedField.TryGetValue(key, out var added))
            throw new ArgumentException(
                $"Cannot add duplicate partition field {name ?? "null"}={term}, already added: {JavaField(added)}", nameof(transform));

        var newField = RecycleOrCreate(sourceId, transform, name);
        if (newField.Name is null)
            newField = newField with { Name = DefaultName(sourceColumn, transform) };

        if (IsTimeTransform(transform))
        {
            if (_addedTimeFields.TryGetValue(sourceId, out var timeField))
                throw new ArgumentException(
                    $"Cannot add redundant partition field: {JavaField(timeField)} conflicts with {JavaField(newField)}", nameof(transform));
            _addedTimeFields[sourceId] = newField;
        }

        _transformToAddedField[key] = newField;

        if (_nameToField.TryGetValue(newField.Name, out var sameName))
        {
            if (!_deletes.Contains(sameName.FieldId))
            {
                // Only a void field (v1's removed one) gives up its name, by taking its field id as a suffix.
                if (sameName.Transform is not VoidTransform)
                    throw new ArgumentException($"Cannot add duplicate partition field name: {name ?? "null"}", nameof(name));
                RenameField(sameName.Name, $"{sameName.Name}_{sameName.FieldId}");
            }
            else
            {
                _renames[sameName.Name] = $"{sameName.Name}_{sameName.FieldId}";
            }
        }

        _nameToAddedField[newField.Name] = newField;
        _adds.Add(newField);
        return this;
    }

    /// <summary>
    /// Removes the partition field named <paramref name="partitionFieldName"/>: from format version 2 it leaves the
    /// spec; in version 1 it becomes <c>void</c>.
    /// </summary>
    /// <exception cref="ArgumentException">There is no such field, or it was added or renamed in this update.</exception>
    public PartitionSpecUpdate RemoveField(string partitionFieldName)
    {
        if (partitionFieldName is null) throw new ArgumentNullException(nameof(partitionFieldName));
        if (_nameToAddedField.TryGetValue(partitionFieldName, out var added))
            throw new ArgumentException($"Cannot delete newly added field: {JavaField(added)}", nameof(partitionFieldName));
        if (_renames.ContainsKey(partitionFieldName))
            throw new ArgumentException($"Cannot rename and delete partition field: {partitionFieldName}", nameof(partitionFieldName));
        if (!_nameToField.TryGetValue(partitionFieldName, out var field))
            throw new ArgumentException($"Cannot find partition field to remove: {partitionFieldName}", nameof(partitionFieldName));
        _deletes.Add(field.FieldId);
        return this;
    }

    /// <summary>Removes the partition field that is <paramref name="transform"/> of <paramref name="sourceColumn"/>.</summary>
    /// <exception cref="ArgumentException">There is no such field, or it was added or renamed in this update.</exception>
    public PartitionSpecUpdate RemoveField(string sourceColumn, Transform transform)
    {
        if (sourceColumn is null) throw new ArgumentNullException(nameof(sourceColumn));
        if (transform is null) throw new ArgumentNullException(nameof(transform));
        int sourceId = Resolve(sourceColumn, transform);
        var key = (sourceId, TransformText(transform));
        if (_transformToAddedField.TryGetValue(key, out var added))
            throw new ArgumentException($"Cannot delete newly added field: {JavaField(added)}", nameof(transform));
        if (!_transformToField.TryGetValue(key, out var field))
            throw new ArgumentException(
                $"Cannot find partition field to remove: {JavaTerm(sourceColumn, transform)}", nameof(transform));
        if (_renames.ContainsKey(field.Name))
            throw new ArgumentException($"Cannot rename and delete partition field: {field.Name}", nameof(transform));
        _deletes.Add(field.FieldId);
        return this;
    }

    /// <summary>Renames the partition field <paramref name="name"/> to <paramref name="newName"/>.</summary>
    /// <exception cref="ArgumentException">There is no such field, it was added or removed in this update, or (when
    /// applied) the new name is used twice or is another column's.</exception>
    public PartitionSpecUpdate RenameField(string name, string newName)
    {
        if (name is null) throw new ArgumentNullException(nameof(name));
        if (newName is null) throw new ArgumentNullException(nameof(newName));
        if (_nameToField.TryGetValue(newName, out var taken) && taken.Transform is VoidTransform)
            RenameField(taken.Name, $"{taken.Name}_{taken.FieldId}");
        if (_nameToAddedField.ContainsKey(name))
            throw new ArgumentException($"Cannot rename newly added partition field: {name}", nameof(name));
        if (!_nameToField.TryGetValue(name, out var field))
            throw new ArgumentException($"Cannot find partition field to rename: {name}", nameof(name));
        if (_deletes.Contains(field.FieldId))
            throw new ArgumentException($"Cannot delete and rename partition field: {name}", nameof(name));
        _renames[name] = newName;
        return this;
    }

    /// <summary>Adds the new spec to the table without making it the default spec.</summary>
    public PartitionSpecUpdate AddNonDefaultSpec()
    {
        _setAsDefault = false;
        return this;
    }

    /// <summary>
    /// Applies the changes and returns the updated metadata: the new spec (or the table's spec it equals) as the
    /// default spec, unless <see cref="AddNonDefaultSpec"/> was called. An unchanged spec returns the metadata as it
    /// was.
    /// </summary>
    /// <exception cref="ArgumentException">A name is empty, used twice, or is the name of another schema column.</exception>
    public TableMetadata Apply()
    {
        var fields = new List<PartitionField>();
        foreach (var field in _spec.Fields)
        {
            string name = _renames.TryGetValue(field.Name, out var renamed) ? renamed : field.Name;
            if (!_deletes.Contains(field.FieldId))
                fields.Add(field with { Name = name });
            else if (_metadata.FormatVersion < 2)
                // v1 specs carry no field ids of their own: every spec must keep each field's position, so a removed
                // field stays as one that is always null.
                fields.Add(field with { Name = name, Transform = Transform.Void });
        }

        fields.AddRange(_adds);
        ValidateNames(fields, _schema);
        ThrowIfIncompatible(fields, _schema);

        // Java's TableMetadata.Builder reuses the first spec this one is compatible with (same source, transform and
        // name per field; field ids aside), and keeps last-partition-id when it does.
        var reused = _metadata.PartitionSpecs.FirstOrDefault(s => Compatible(s.Fields, fields));
        if (reused is not null && (!_setAsDefault || reused.SpecId == _metadata.DefaultSpecId))
            return _metadata;

        var specs = _metadata.PartitionSpecs.ToList();
        int specId = reused?.SpecId ?? _metadata.PartitionSpecs.Max(s => s.SpecId) + 1;
        if (reused is null)
            specs.Add(new PartitionSpec(specId, fields));

        return _metadata with
        {
            LastUpdatedMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            DefaultSpecId = _setAsDefault ? specId : _metadata.DefaultSpecId,
            PartitionSpecs = specs,
            LastPartitionId = reused is null ? Math.Max(_metadata.LastPartitionId, _lastPartitionId) : _metadata.LastPartitionId,
        };
    }

    /// <summary>
    /// The checks Java's <c>PartitionSpec.Builder</c> makes of each field's name: not empty, not the name of a schema
    /// column other than the field's source, and not used twice. The second is skipped for a field whose source is no
    /// longer in the schema (a v1 void field whose column was dropped, and another later took its name), as Java
    /// skips it.
    /// </summary>
    internal static void ValidateNames(IEnumerable<PartitionField> fields, Schema schema)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var field in fields)
        {
            if (field.Name.Length == 0)
                throw new ArgumentException("Invalid column name: (empty)");
            if (FindField(schema, field.Name) is { } column && column.Id != field.SourceId && HasField(schema, field.SourceId))
                throw new ArgumentException(
                    $"Cannot create identity partition sourced from different field in schema: {field.Name}");
            if (!names.Add(field.Name))
                throw new ArgumentException($"Cannot use partition name more than once: {field.Name}");
        }
    }

    /// <summary>
    /// Java's <c>PartitionSpec.checkCompatibility</c>, which every spec it builds and every schema it adds goes
    /// through: each field's source must be in the schema (a <c>void</c> field's may be gone, as a v1 table's dropped
    /// one is), primitive, and of a type the field's transform takes.
    /// </summary>
    /// <exception cref="ArgumentException">A field fails one of those, with Java's message.</exception>
    internal static void ThrowIfIncompatible(IEnumerable<PartitionField> fields, Schema schema)
    {
        foreach (var field in fields)
        {
            var source = FindById(schema.Fields, field.SourceId);
            if (field.Transform is VoidTransform && source is null)
                continue;
            if (source is null)
                throw new ArgumentException($"Cannot find source column for partition field: {JavaField(field)}");
            if (field.Transform is VoidTransform or UnknownTransform)
                continue;
            if (source.Type is NestedType)
                throw new ArgumentException(
                    $"Cannot partition by non-primitive source field: {IcebergLiterals.JavaTypeText(source.Type)}");
            if (!field.Transform.CanTransform(source.Type))
                throw new ArgumentException(
                    $"Invalid source type {IcebergLiterals.JavaTypeText(source.Type)} for transform: {TransformText(field.Transform)}");
        }

        static NestedField? FindById(IReadOnlyList<NestedField> fields, int id)
        {
            foreach (var field in fields)
            {
                if (field.Id == id)
                    return field;
                if (field.Type is StructType st && FindById(st.Fields, id) is { } inner)
                    return inner;
            }
            return null;
        }
    }

    /// <summary>Java's <c>PartitionSpec.compatibleWith</c>: the same source, transform and name, field by field (field ids
    /// aside).</summary>
    internal static bool Compatible(IReadOnlyList<PartitionField> a, IReadOnlyList<PartitionField> b)
    {
        if (a.Count != b.Count)
            return false;
        for (int i = 0; i < a.Count; i++)
        {
            if (a[i].SourceId != b[i].SourceId || TransformText(a[i].Transform) != TransformText(b[i].Transform)
                || a[i].Name != b[i].Name)
                return false;
        }
        return true;
    }

    /// <summary>
    /// The field for <paramref name="transform"/> of a source: from format version 2, a field of any of the table's
    /// specs with that source and transform (and name, if one is given), name and id included; otherwise a new field
    /// with the next id. Its name is <see langword="null"/> when it is new and none was given.
    /// </summary>
    private PartitionField RecycleOrCreate(int sourceId, Transform transform, string? name)
    {
        if (_metadata.FormatVersion >= 2)
        {
            // The latest spec's copy wins, so a field renamed since keeps its latest name (Java picks from a set).
            foreach (var spec in _metadata.PartitionSpecs.OrderByDescending(s => s.SpecId))
            {
                foreach (var field in spec.Fields)
                {
                    if (field.SourceId == sourceId && TransformText(field.Transform) == TransformText(transform)
                        && (name is null || field.Name == name))
                        return field;
                }
            }
        }

        return new PartitionField(sourceId, ++_lastPartitionId, name!, transform);
    }

    /// <summary>
    /// The source column's field id, as Java binds the term: the column must exist (a dotted name reaches into
    /// structs), be primitive, and be a type the transform takes.
    /// </summary>
    private int Resolve(string sourceColumn, Transform transform)
    {
        var field = FindField(_schema, sourceColumn)
            ?? throw new ArgumentException($"Cannot find field '{sourceColumn}' in struct: {_schema.AsStruct()}");
        if (field.Type is NestedType)
            throw new ArgumentException(
                $"Cannot partition by non-primitive source field: {IcebergLiterals.TypeName(field.Type)}");
        if (!transform.CanTransform(field.Type))
            throw new ArgumentException(
                $"Cannot bind: {TransformText(transform)} cannot transform {IcebergLiterals.TypeName(field.Type)} values from '{sourceColumn}'");
        return field.Id;
    }

    /// <summary>Whether the schema has a field of this id, at any depth.</summary>
    private static bool HasField(Schema schema, int id)
    {
        return Has(schema.Fields);

        bool Has(IReadOnlyList<NestedField> fields) => fields.Any(f => f.Id == id || f.Type switch
        {
            StructType st => Has(st.Fields),
            ListType lt => lt.ElementId == id || (lt.ElementType is StructType es && Has(es.Fields)),
            MapType mt => mt.KeyId == id || mt.ValueId == id || (mt.ValueType is StructType vs && Has(vs.Fields)),
            _ => false,
        });
    }

    /// <summary>A schema field by its full dotted name, through structs.</summary>
    private static NestedField? FindField(Schema schema, string dottedName)
    {
        return Walk(schema.Fields, "").FirstOrDefault(f => f.Name == dottedName).Field;

        static IEnumerable<(NestedField? Field, string Name)> Walk(IReadOnlyList<NestedField> fields, string prefix)
        {
            foreach (var field in fields)
            {
                string name = prefix + field.Name;
                yield return (field, name);
                if (field.Type is StructType st)
                {
                    foreach (var inner in Walk(st.Fields, name + "."))
                        yield return inner;
                }
            }
        }
    }

    private static string DefaultName(string source, Transform transform) => transform switch
    {
        IdentityTransform => source,
        BucketTransform b => $"{source}_bucket_{b.NumBuckets}",
        TruncateTransform t => $"{source}_trunc_{t.Width}",
        YearTransform => $"{source}_year",
        MonthTransform => $"{source}_month",
        DayTransform => $"{source}_day",
        HourTransform => $"{source}_hour",
        _ => $"{source}_null",
    };

    private static bool IsTimeTransform(Transform transform) =>
        transform is YearTransform or MonthTransform or DayTransform or HourTransform;

    internal static string TransformText(Transform transform) => TransformConverter.Format(transform);

    /// <summary>A partition field as Java's <c>PartitionField.toString</c> writes it, for messages.</summary>
    internal static string JavaField(PartitionField field) =>
        $"{field.FieldId}: {field.Name}: {TransformText(field.Transform)}({field.SourceId})";

    /// <summary>A term as Java's <c>toString</c> writes it, for messages.</summary>
    private static string JavaTerm(string source, Transform transform) => transform is IdentityTransform
        ? $"ref(name=\"{source}\")"
        : $"{TransformText(transform)}(ref(name=\"{source}\"))";
}
