// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Builds a schema evolution transaction for an Iceberg table, supporting column additions, drops,
/// renames, type promotions, defaults, and identifier field changes. Call <see cref="Apply"/> to produce updated
/// metadata.</para>
/// <para>Defaults follow Iceberg Java 1.12's <c>UpdateSchema</c>: a column added with a default gets it as both its
/// <c>initial-default</c> (the value of rows written before the column existed) and its <c>write-default</c> (the
/// value a writer gives a row that leaves the column out). <see cref="UpdateColumnDefault"/> changes only the
/// <c>write-default</c>; the <c>initial-default</c> is fixed once set. A non-null <c>initial-default</c> needs format
/// version 3, as do the types v3 introduced; a <c>write-default</c> is allowed in every version.</para>
/// <para>Columns are named at the top level only: there is no nested add, and no default for a field inside a
/// struct.</para>
/// <para>The table's identifier fields are kept, by id, unless <see cref="SetIdentifierFields"/> replaces them: a
/// rename or a promotion keeps them, and dropping one (or a struct that holds one) is refused unless the same update
/// sets identifier fields without it, as in Iceberg Java 1.12.</para>
/// </summary>
public sealed class SchemaUpdate
{
    private readonly TableMetadata _metadata;
    private readonly Schema _current;
    private int _nextColumnId;
    private readonly List<NestedField> _addedColumns = [];
    private readonly HashSet<string> _droppedColumns = [];
    private readonly Dictionary<string, string> _renamedColumns = []; // old -> new
    private readonly Dictionary<string, IcebergType> _typeUpdates = [];
    private readonly HashSet<string> _madeOptional = [];
    // Existing column -> its nested type with the fields UnionByName added or widened inside it.
    private readonly Dictionary<string, IcebergType> _nestedUpdates = [];
    // Existing column -> new write-default, and the type it is a value of: the column's type when it was set, so a
    // promotion in the same update converts a default set before it and leaves one set after it as it is.
    private readonly Dictionary<string, (JsonElement? Json, IcebergType Type)> _writeDefaults = [];
    // The identifier fields SetIdentifierFields named, by full name, as Java's SchemaUpdate keeps them; null keeps the
    // table's own, by id.
    private List<string>? _identifierFieldNames;
    private bool _allowIncompatibleChanges;

    public SchemaUpdate(TableMetadata metadata)
    {
        _metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
        _current = metadata.Schemas.First(s => s.SchemaId == metadata.CurrentSchemaId);
        _nextColumnId = metadata.LastColumnId;
    }

    /// <summary>
    /// Allows changes that existing data may not satisfy: adding a required column without a default, which rows
    /// written before it have no value for.
    /// </summary>
    public SchemaUpdate AllowIncompatibleChanges()
    {
        _allowIncompatibleChanges = true;
        return this;
    }

    /// <summary>Adds an optional column.</summary>
    /// <param name="name">The column's name.</param>
    /// <param name="type">The column's type. Ids inside a nested type are ignored: every field, element, key and value
    /// gets a new id after the column's, as in Iceberg Java, so they cannot collide with the table's.</param>
    /// <param name="doc">Optional documentation.</param>
    /// <param name="defaultValue">The column's <c>initial-default</c> and <c>write-default</c>, or
    /// <see langword="null"/> (or <see cref="LiteralValue.Null"/>) for none. It must be a value of
    /// <paramref name="type"/> (an <c>int</c> is taken for a <c>long</c>, a <c>float</c> for a <c>double</c>); a
    /// nested type takes none.</param>
    /// <exception cref="ArgumentException">The default is not a value of the type.</exception>
    public SchemaUpdate AddColumn(string name, IcebergType type, string? doc = null, LiteralValue? defaultValue = null) =>
        Add(name, type, required: false, doc, defaultValue);

    /// <summary>
    /// Adds a required column. Rows written before it existed read as its default, so it needs one unless
    /// <see cref="AllowIncompatibleChanges"/> was called.
    /// </summary>
    /// <inheritdoc cref="AddColumn" path="/param"/>
    /// <exception cref="ArgumentException">There is no default, and incompatible changes are not allowed; or the
    /// default is not a value of the type.</exception>
    public SchemaUpdate AddRequiredColumn(
        string name, IcebergType type, string? doc = null, LiteralValue? defaultValue = null) =>
        Add(name, type, required: true, doc, defaultValue);

    private SchemaUpdate Add(string name, IcebergType type, bool required, string? doc, LiteralValue? defaultValue)
    {
        if (name is null) throw new ArgumentNullException(nameof(name));
        if (type is null) throw new ArgumentNullException(nameof(type));
        var json = DefaultJson(type, defaultValue);
        if (required && json is null && !_allowIncompatibleChanges)
            throw new ArgumentException(
                $"Incompatible change: cannot add required column without a default value: {name}", nameof(defaultValue));

        int id = ++_nextColumnId;
        type = AssignFreshIds(type);
        _addedColumns.Add(new NestedField(id, name, type, required, doc, json, json));
        return this;
    }

    /// <summary>
    /// <paramref name="type"/> with every nested field, element, key and value id replaced by a new one, as Iceberg
    /// Java's <c>TypeUtil.assignFreshIds</c> does when a column is added: the ids a caller gave are ignored (they would
    /// collide with the table's), and the table's <c>last-column-id</c> covers the new ones. Ids go breadth first:
    /// a struct's fields before anything inside them, a list's element and a map's key and value before their
    /// contents. Names, docs, requiredness and defaults are kept.
    /// </summary>
    private IcebergType AssignFreshIds(IcebergType type)
    {
        switch (type)
        {
            case StructType st:
            {
                var ids = st.Fields.Select(_ => ++_nextColumnId).ToList();
                var fields = new List<NestedField>(st.Fields.Count);
                for (int i = 0; i < st.Fields.Count; i++)
                    fields.Add(st.Fields[i] with { Id = ids[i], Type = AssignFreshIds(st.Fields[i].Type) });
                return new StructType(fields);
            }
            case ListType lt:
            {
                int elementId = ++_nextColumnId;
                return lt with { ElementId = elementId, ElementType = AssignFreshIds(lt.ElementType) };
            }
            case MapType mt:
            {
                int keyId = ++_nextColumnId;
                int valueId = ++_nextColumnId;
                var keyType = AssignFreshIds(mt.KeyType);
                return mt with { KeyId = keyId, ValueId = valueId, KeyType = keyType, ValueType = AssignFreshIds(mt.ValueType) };
            }
            default:
                return type;
        }
    }

    /// <summary>
    /// Sets a column's <c>write-default</c>, the value a writer gives a row that leaves the column out, or clears it
    /// with <see langword="null"/>. Its <c>initial-default</c> does not change. A column added in this update may be
    /// named too. As in Iceberg Java, the value must be one of the column's type as it stands at this call: after an
    /// <see cref="UpdateColumnType"/> in the same update, the promoted type; before one, the original type, and the
    /// promotion then converts it.
    /// </summary>
    /// <exception cref="ArgumentException">There is no such column, it is nested (a struct, list or map takes no
    /// default), or the value is not one of its type's.</exception>
    public SchemaUpdate UpdateColumnDefault(string name, LiteralValue? defaultValue)
    {
        if (name is null) throw new ArgumentNullException(nameof(name));
        ThrowIfDropped(name, "update");
        int added = _addedColumns.FindIndex(f => f.Name == name);
        var type = added >= 0
            ? _addedColumns[added].Type
            : _typeUpdates.TryGetValue(name, out var pending) ? pending
            : _current.Fields.FirstOrDefault(f => f.Name == name)?.Type
              ?? throw new ArgumentException($"Cannot update missing column: {name}", nameof(name));
        var json = DefaultJson(type, defaultValue);
        if (added >= 0)
            _addedColumns[added] = _addedColumns[added] with { WriteDefault = json };
        else
            _writeDefaults[name] = (json, type);
        return this;
    }

    /// <summary>
    /// A default as its JSON single value, or <see langword="null"/> for none. As Iceberg Java's
    /// <c>NestedField</c> requires, a nested type's default must be null.
    /// </summary>
    private static JsonElement? DefaultJson(IcebergType type, LiteralValue? value)
    {
        if (value is not { IsNull: false } literal)
            return null;
        if (type is NestedType)
            throw new ArgumentException(
                $"Invalid default value for {IcebergLiterals.TypeName(type)}: {literal} (must be null)", nameof(value));
        if (type is UnknownType or VariantType or GeometryType or GeographyType)
            throw new ArgumentException(
                $"Cannot cast default value to {IcebergLiterals.TypeName(type)}: {literal}", nameof(value));
        try
        {
            return SingleValueJson.ToJsonElement(type, IcebergLiterals.Coerce(type, literal));
        }
        catch (ArgumentException e)
        {
            throw new ArgumentException($"Cannot cast default value to {IcebergLiterals.TypeName(type)}: {literal}", nameof(value), e);
        }
    }

    /// <summary>Removes a column from the schema by name.</summary>
    /// <exception cref="ArgumentException">This update also changes the column's default, type or name: Iceberg
    /// Java refuses to drop a column that has updates.</exception>
    public SchemaUpdate DropColumn(string name)
    {
        // Java resolves the name in the table's schema: a column added in this update is as missing as one never added.
        if (!InTable(name))
            throw new ArgumentException($"Cannot delete missing column: {name}", nameof(name));
        if (_writeDefaults.ContainsKey(name) || _typeUpdates.ContainsKey(name) || _renamedColumns.ContainsKey(name))
            throw new ArgumentException($"Cannot delete a column that has updates: {name}", nameof(name));
        _droppedColumns.Add(name);
        return this;
    }

    /// <summary>
    /// Refuses a change to a column this update drops, as Iceberg Java does, rather than applying it to a column that
    /// is then gone.
    /// </summary>
    private void ThrowIfDropped(string name, string verb)
    {
        if (_droppedColumns.Contains(name))
            throw new ArgumentException($"Cannot {verb} a column that will be deleted: {name}", nameof(name));
    }

    /// <summary>Renames an existing column.</summary>
    public SchemaUpdate RenameColumn(string oldName, string newName)
    {
        if (!InTable(oldName))
            throw new ArgumentException($"Cannot rename missing column: {oldName}", nameof(oldName));
        ThrowIfDropped(oldName, "rename");
        _renamedColumns[oldName] = newName;
        // As Java's renameColumn does, an identifier field named by SetIdentifierFields follows the rename.
        if (_identifierFieldNames is not null)
        {
            int named = _identifierFieldNames.IndexOf(oldName);
            if (named >= 0)
            {
                _identifierFieldNames.RemoveAt(named);
                if (!_identifierFieldNames.Contains(newName))
                    _identifierFieldNames.Insert(named, newName);
            }
        }
        return this;
    }

    /// <summary>
    /// Promotes a column to a wider type, as Iceberg Java's <c>UpdateSchema.updateColumn</c> allows: int to long,
    /// float to double, or a decimal to a greater precision at the same scale. The same type is no change. The
    /// column's defaults are converted to the new type.
    /// </summary>
    public SchemaUpdate UpdateColumnType(string name, IcebergType newType)
    {
        ThrowIfDropped(name, "update");
        int added = _addedColumns.FindIndex(f => f.Name == name);
        if (added >= 0)
        {
            // A column added in this update takes the promotion now, with its defaults, as Java's does.
            var field = _addedColumns[added];
            ValidateTypePromotion(name, field.Type, newType);
            _addedColumns[added] = field with
            {
                Type = newType,
                InitialDefault = Promote(field.Type, newType, field.InitialDefault),
                WriteDefault = Promote(field.Type, newType, field.WriteDefault),
            };
            return this;
        }

        if (!InTable(name))
            throw new ArgumentException($"Cannot update missing column: {name}", nameof(name));
        _typeUpdates[name] = newType;
        return this;
    }

    /// <summary>Makes a required column optional, one added in this update included.</summary>
    public SchemaUpdate MakeOptional(string name)
    {
        int added = _addedColumns.FindIndex(f => f.Name == name);
        if (added >= 0)
        {
            _addedColumns[added] = _addedColumns[added] with { IsRequired = false };
            return this;
        }

        if (!InTable(name))
            throw new ArgumentException($"Cannot update missing column: {name}", nameof(name));
        _madeOptional.Add(name);
        return this;
    }

    /// <summary>
    /// <para>Changes the schema to take rows of <paramref name="source"/>'s columns, matched by name, as Spark 4.1 changes
    /// an Iceberg 1.12 table for <c>MERGE WITH SCHEMA EVOLUTION</c> (measured, #1121). For an update of nothing else.</para>
    /// <list type="bullet">
    /// <item>A column the table lacks is added at the end, optional, in <paramref name="source"/>'s order; so is a field a
    /// struct lacks, at any depth outside a map's key (whose fields Iceberg does not let change). Ids go to the new fields
    /// inside existing columns first, in the table's order, then to the new columns.</item>
    /// <item>A column or nested field takes the source's type where Iceberg allows the promotion
    /// (<see cref="UpdateColumnType"/>). Where it does not, the type is kept, and the writer decides whether the value can
    /// be stored; Spark refuses the MERGE instead, even for an <c>int</c> into a <c>long</c>.</item>
    /// </list>
    /// </summary>
    /// <param name="source">The columns; their ids are ignored.</param>
    /// <exception cref="ArgumentException">A name differs from one the table has only in case, or is a metadata
    /// column's.</exception>
    internal SchemaUpdate UnionByName(IReadOnlyList<NestedField> source)
    {
        foreach (var field in _current.Fields)
        {
            if (Match(source, field.Name) is not { } from)
                continue;
            if (field.Type is NestedType)
            {
                var merged = Union(field.Type, from.Type, field.Name);
                if (!ReferenceEquals(merged, field.Type))
                    _nestedUpdates[field.Name] = merged;
            }
            else if (from.Type != field.Type && IsPromotion(field.Type, from.Type))
            {
                UpdateColumnType(field.Name, from.Type);
            }
        }
        foreach (var added in Missing(_current.Fields, source, null))
        {
            if (MetadataColumns.IsReservedName(added.Name))
                throw new ArgumentException($"Cannot add column '{added.Name}': it is the name of a metadata column.", nameof(source));
            AddColumn(added.Name, added.Type);
        }
        return this;
    }

    private static NestedField? Match(IReadOnlyList<NestedField> fields, string name) =>
        fields.FirstOrDefault(f => string.Equals(f.Name, name, StringComparison.Ordinal));

    /// <summary>The fields of <paramref name="source"/> that <paramref name="table"/> has none of the name of.</summary>
    private static List<NestedField> Missing(
        IReadOnlyList<NestedField> table, IReadOnlyList<NestedField> source, string? path)
    {
        var missing = new List<NestedField>();
        foreach (var field in source)
        {
            if (Match(table, field.Name) is not null)
                continue;
            // Two names that differ only in case would make the table unreadable to Spark, which ignores case.
            if (table.Concat(missing).FirstOrDefault(f => string.Equals(f.Name, field.Name, StringComparison.OrdinalIgnoreCase)) is { } like)
            {
                string prefix = path is null ? "" : path + ".";
                throw new ArgumentException(
                    $"Cannot add '{prefix}{field.Name}': " + (like.Name == field.Name
                        ? "the source has two fields of that name." : $"its name differs from '{prefix}{like.Name}' only in case."),
                    nameof(source));
            }
            CheckAdded(field.Type, path is null ? field.Name : $"{path}.{field.Name}");
            missing.Add(field);
        }
        return missing;
    }

    /// <summary>Refuses a new column or field that at any depth has a struct with a name twice or in two cases, or the
    /// unknown type, which the data-file writer does not write.</summary>
    private static void CheckAdded(IcebergType type, string path)
    {
        switch (type)
        {
            case StructType s:
                Missing([], s.Fields, path);
                break;
            case ListType l:
                CheckAdded(l.ElementType, path + ".element");
                break;
            case MapType m:
                CheckAdded(m.KeyType, path + ".key");
                CheckAdded(m.ValueType, path + ".value");
                break;
            case UnknownType:
                throw new NotSupportedException($"Cannot add '{path}': the source gives it no type, only nulls.");
        }
    }

    /// <summary><paramref name="table"/> changed to take <paramref name="source"/>; the same instance if nothing changes.</summary>
    private IcebergType Union(IcebergType table, IcebergType source, string path)
    {
        switch (table, source)
        {
            case (StructType t, StructType s):
            {
                bool changed = false;
                var fields = new List<NestedField>(t.Fields.Count);
                foreach (var field in t.Fields)
                {
                    var type = Match(s.Fields, field.Name) is { } from ? Union(field.Type, from.Type, $"{path}.{field.Name}") : field.Type;
                    if (ReferenceEquals(type, field.Type))
                    {
                        fields.Add(field);
                        continue;
                    }
                    changed = true;
                    fields.Add(field with
                    {
                        Type = type,
                        InitialDefault = Promote(field.Type, type, field.InitialDefault),
                        WriteDefault = Promote(field.Type, type, field.WriteDefault),
                    });
                }
                foreach (var added in Missing(t.Fields, s.Fields, path))
                {
                    changed = true;
                    int id = ++_nextColumnId;
                    fields.Add(new NestedField(id, added.Name, AssignFreshIds(added.Type), IsRequired: false));
                }
                return changed ? new StructType(fields) : table;
            }
            case (ListType t, ListType s):
            {
                var element = Union(t.ElementType, s.ElementType, path + ".element");
                return ReferenceEquals(element, t.ElementType) ? table : t with { ElementType = element };
            }
            case (MapType t, MapType s):
            {
                var value = Union(t.ValueType, s.ValueType, path + ".value");
                return ReferenceEquals(value, t.ValueType) ? table : t with { ValueType = value };
            }
            default:
                return table != source && IsPromotion(table, source) ? source : table;
        }
    }

    /// <summary>Whether the table's current schema has a top-level column of this name.</summary>
    private bool InTable(string name) => _current.Fields.Any(f => f.Name == name);

    /// <summary>
    /// <para>Replaces the identifier (primary key) fields of the new schema. Without a call, the table's are kept.</para>
    /// <para>As in Iceberg Java, a name is a field's full name (<c>s.k</c> for the field <c>k</c> of the struct
    /// <c>s</c>), resolved in the new schema when the update is applied: a column added in this update can be named,
    /// and a column renamed in this update by its new name. A <see cref="RenameColumn"/> after this call carries the
    /// name along. The fields this names are checked against the table's current schema too: one this update drops
    /// cannot be named, even if a column added under the same name replaces it.</para>
    /// </summary>
    /// <param name="fieldNames">The full names of the identifier fields; none to clear them.</param>
    public SchemaUpdate SetIdentifierFields(params string[] fieldNames)
    {
        if (fieldNames is null) throw new ArgumentNullException(nameof(fieldNames));
        _identifierFieldNames = [];
        foreach (var name in fieldNames)
        {
            if (name is null) throw new ArgumentException("Identifier field names cannot be null.", nameof(fieldNames));
            if (!_identifierFieldNames.Contains(name))
                _identifierFieldNames.Add(name);
        }
        return this;
    }

    /// <summary>Applies all pending changes and returns updated table metadata with a new schema version.</summary>
    /// <exception cref="ArgumentException">A type change is not a promotion Iceberg Java allows, or a field of an added
    /// column has a default that is not a value of its type.</exception>
    /// <exception cref="InvalidOperationException">The new schema has a type or a non-null <c>initial-default</c>
    /// the table's format version does not allow.</exception>
    /// <exception cref="ArgumentException">The new schema no longer has a column the default partition spec uses
    /// (Java: "Cannot find source column for partition field"), or an identifier field is not a required primitive
    /// (not a float or a double) inside required structs only.</exception>
    /// <exception cref="ArgumentException">A dropped column is an identifier field or holds one, and
    /// <see cref="SetIdentifierFields"/> was not called without it; or a name given to
    /// <see cref="SetIdentifierFields"/> is not a field of the new schema.</exception>
    public TableMetadata Apply()
    {
        ThrowIfDroppingIdentifierField();

        var fields = new List<NestedField>();

        foreach (var field in _current.Fields)
        {
            if (_droppedColumns.Contains(field.Name))
                continue;

            var updated = field;

            // The write-default's own type: the column's, or the type it had when a default was set in this update.
            var writeDefaultType = field.Type;
            if (_writeDefaults.TryGetValue(field.Name, out var writeDefault))
                (updated, writeDefaultType) = (updated with { WriteDefault = writeDefault.Json }, writeDefault.Type);

            if (_renamedColumns.TryGetValue(field.Name, out var newName))
                updated = updated with { Name = newName };

            if (_typeUpdates.TryGetValue(field.Name, out var newType))
            {
                ValidateTypePromotion(field.Name, field.Type, newType);
                updated = updated with
                {
                    Type = newType,
                    InitialDefault = Promote(field.Type, newType, updated.InitialDefault),
                    WriteDefault = Promote(writeDefaultType, newType, updated.WriteDefault),
                };
            }

            if (_nestedUpdates.TryGetValue(field.Name, out var nested))
                updated = updated with { Type = nested };

            if (_madeOptional.Contains(field.Name))
                updated = updated with { IsRequired = false };

            fields.Add(updated);
        }

        fields.AddRange(_addedColumns);

        // The table's identifier fields, by id (a rename or a promotion keeps a field's id), or the ones
        // SetIdentifierFields named, resolved in the new schema as Java resolves them.
        var identifierFieldIds = _current.IdentifierFieldIds;
        if (_identifierFieldNames is not null)
        {
            var newIndex = FieldIndex.Of(fields);
            identifierFieldIds = _identifierFieldNames
                .Select(name => newIndex.FindIdentifier(name, refuseAmbiguous: true) is { } field
                    ? field.Id
                    : throw new ArgumentException(
                        $"Cannot add field {name} as an identifier field: not found in current schema or added columns"))
                .ToList();
        }

        var newSchemaId = _metadata.Schemas.Max(s => s.SchemaId) + 1;
        var newSchema = new Schema(newSchemaId, fields, identifierFieldIds);
        try
        {
            // An added column's type may carry defaults of its own (a struct's fields); one that is not a value of its
            // type would make the committed table unloadable. Java cannot even build such a field.
            SchemaDefaults.Validate(newSchema);
        }
        catch (InvalidDataException e)
        {
            throw new ArgumentException(e.Message, e);
        }

        // Java's Schema constructor refuses invalid identifier fields (an optional column, a float, ...).
        SchemaChecks.Validate(newSchema);
        SchemaDefaults.CheckCompatibility(newSchema, _metadata.FormatVersion);
        // As Java's builder checks the default spec against a schema it adds: a column the spec partitions by cannot
        // be dropped (remove the partition field first; a v1 void field's source may go).
        PartitionSpecUpdate.ThrowIfIncompatible(
            _metadata.PartitionSpecs.First(s => s.SpecId == _metadata.DefaultSpecId).Fields, newSchema);

        // As Java's TableMetadata.Builder adds it: a schema identical to one the table has takes that one's id rather
        // than a new one (dropping a column just added makes the earlier schema current again), and the current
        // schema with no new column id is no change at all.
        var existing = _metadata.Schemas.FirstOrDefault(s => MetadataBuilder.SameSchema(s, newSchema));
        if (existing is not null && existing.SchemaId == _metadata.CurrentSchemaId && _nextColumnId == _metadata.LastColumnId)
            return _metadata;

        var schemas = _metadata.Schemas.ToList();
        if (existing is null)
            schemas.Add(newSchema);

        return _metadata with
        {
            LastUpdatedMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            LastColumnId = _nextColumnId,
            CurrentSchemaId = existing?.SchemaId ?? newSchemaId,
            Schemas = schemas,
        };
    }

    /// <summary>
    /// Refuses to drop an identifier field, or a struct that holds one, as Java's <c>applyChanges</c> does: the
    /// identifier fields are the table's, or those <see cref="SetIdentifierFields"/> named, looked up by name in the
    /// table's current schema (a name it does not have is skipped).
    /// </summary>
    private void ThrowIfDroppingIdentifierField()
    {
        if (_droppedColumns.Count == 0)
            return;
        var current = FieldIndex.Of(_current.Fields);
        var dropped = new HashSet<int>(_current.Fields.Where(f => _droppedColumns.Contains(f.Name)).Select(f => f.Id));

        var identifiers = _identifierFieldNames is not null
            ? _identifierFieldNames.Select(name => current.FindIdentifier(name, refuseAmbiguous: false))
            : (_current.IdentifierFieldIds ?? []).Select(id => current.ById.TryGetValue(id, out var f) ? f : null);
        foreach (var field in identifiers)
        {
            if (field is null)
                continue;
            if (dropped.Contains(field.Id))
                throw new ArgumentException(
                    $"Cannot delete identifier field {IcebergLiterals.JavaNestedField(field)}. To force deletion, also call " +
                    "setIdentifierFields to update identifier fields.");
            for (int id = field.Id; current.Parents.TryGetValue(id, out var parentId); id = parentId)
            {
                if (dropped.Contains(parentId))
                    throw new ArgumentException(
                        $"Cannot delete field {IcebergLiterals.JavaNestedField(current.ById[parentId])} as it will delete " +
                        $"nested identifier field {IcebergLiterals.JavaNestedField(field)}");
            }
        }
    }

    /// <summary>
    /// A schema's fields by full name (as Java's <c>TypeUtil.indexByName</c> names them: <c>s.k</c>, <c>l.element</c>,
    /// <c>m.key</c>, <c>m.value</c>) and by id, and each nested field's parent id.
    /// </summary>
    private sealed class FieldIndex
    {
        private readonly Dictionary<string, NestedField> _byName = [];
        // A full name two fields share (a top-level "s.k" beside struct s's field k), with the second field's id.
        private readonly Dictionary<string, int> _ambiguous = [];
        public Dictionary<int, NestedField> ById { get; } = [];
        public Dictionary<int, int> Parents { get; } = [];

        /// <summary>
        /// The field a name given to <see cref="SetIdentifierFields"/> names, or <see langword="null"/> if none does.
        /// A name two fields share is never resolved by schema order: it is refused, or, in the table's current
        /// schema (where it only decides whether the update drops the named field), taken as no field, leaving the
        /// new schema to resolve it. Java cannot get here: its <c>Schema</c> refuses a schema with such a name
        /// ("Invalid schema: multiple fields for name").
        /// </summary>
        public NestedField? FindIdentifier(string name, bool refuseAmbiguous)
        {
            if (_ambiguous.TryGetValue(name, out var second))
                return !refuseAmbiguous ? null : throw new ArgumentException(
                    $"Cannot add field {name} as an identifier field: the name is ambiguous, fields {_byName[name].Id} " +
                    $"and {second} have it");
            return _byName.TryGetValue(name, out var field) ? field : null;
        }

        public static FieldIndex Of(IReadOnlyList<NestedField> fields)
        {
            var index = new FieldIndex();
            foreach (var field in fields)
                index.Add(field, null, null);
            return index;
        }

        private void Add(NestedField field, string? prefix, int? parent)
        {
            var name = prefix is null ? field.Name : prefix + "." + field.Name;
            if (!_byName.ContainsKey(name))
                _byName.Add(name, field);
            else if (!_ambiguous.ContainsKey(name))
                _ambiguous.Add(name, field.Id);
            if (!ById.ContainsKey(field.Id))
            {
                ById.Add(field.Id, field);
                if (parent is { } p)
                    Parents.Add(field.Id, p);
            }
            switch (field.Type)
            {
                case StructType st:
                    foreach (var child in st.Fields)
                        Add(child, name, field.Id);
                    break;
                case ListType lt:
                    Add(new NestedField(lt.ElementId, "element", lt.ElementType, lt.ElementRequired), name, field.Id);
                    break;
                case MapType mt:
                    Add(new NestedField(mt.KeyId, "key", mt.KeyType, true), name, field.Id);
                    Add(new NestedField(mt.ValueId, "value", mt.ValueType, mt.ValueRequired), name, field.Id);
                    break;
            }
        }
    }

    /// <summary>A default of <paramref name="from"/> as the same value of the promoted type.</summary>
    private static JsonElement? Promote(IcebergType from, IcebergType to, JsonElement? json)
    {
        // The same type is no change: the default is kept as written (a date outside .NET's years would not reparse).
        if (json is not { ValueKind: not JsonValueKind.Null } value || from is NestedType || from == to)
            return json;
        // A float default becomes the double the float holds, as Java converts it (0.1f is 0.10000000149011612).
        return SingleValueJson.ToJsonElement(to, IcebergLiterals.Coerce(to, SingleValueJson.Parse(from, value)));
    }

    /// <summary>
    /// The promotions Iceberg Java 1.12's <c>UpdateSchema</c> allows (<c>TypeUtil.isPromotionAllowed</c>): int to
    /// long, float to double, and a decimal to a greater precision at the same scale. The v3 promotions the spec
    /// lists for reading (date to timestamp, unknown to any type) are not among them.
    /// </summary>
    internal static void ValidateTypePromotion(string name, IcebergType from, IcebergType to)
    {
        if (from != to && !IsPromotion(from, to))
            throw new ArgumentException(
                $"Cannot change column type: {name}: {IcebergLiterals.TypeName(from)} -> {IcebergLiterals.TypeName(to)}");
    }

    /// <summary>Whether <paramref name="to"/> is a wider type <paramref name="from"/> may be promoted to (see
    /// <see cref="ValidateTypePromotion"/>); the same type is none.</summary>
    internal static bool IsPromotion(IcebergType from, IcebergType to) => (from, to) switch
    {
        (IntegerType, LongType) => true,
        (FloatType, DoubleType) => true,
        (DecimalType d1, DecimalType d2) => d2.Precision > d1.Precision && d2.Scale == d1.Scale,
        _ => false,
    };
}
