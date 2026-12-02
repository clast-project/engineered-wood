// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg;

/// <summary>
/// The checks Iceberg Java's <c>Schema</c> constructor makes, in its order. First the <c>identifier-field-ids</c>
/// (<c>validateIdentifierField</c>): each must name a field that exists, is a required primitive (a variant is not
/// one), is not a float or a double, and sits only inside required structs (not in a list or a map). Then every field
/// id must be unique: Java indexes the fields by id and refuses a duplicate.
/// </summary>
internal static class SchemaChecks
{
    /// <summary>Throws <see cref="ArgumentException"/>, with Java's message, when the schema breaks a rule.</summary>
    public static void Validate(Schema schema)
    {
        // Every field in pre-order, with its full name and the id of the field that contains it (list elements and
        // map keys and values are fields too).
        var all = new List<(NestedField Field, string Name, int? Parent)>();
        foreach (var field in schema.Fields)
            Index(field, null, null);

        if (schema.IdentifierFieldIds is { Count: > 0 } ids)
            ValidateIdentifierFields(ids, all);

        // Java's message names the duplicate it met second, then the first. Its order follows a hash map's, which
        // this one matches except where a list's element reuses the list's own id.
        var first = new Dictionary<int, string>();
        foreach (var (field, name, _) in all)
        {
            if (first.TryGetValue(field.Id, out var earlier))
                throw new ArgumentException($"Multiple entries with same key: {field.Id}={name} and {field.Id}={earlier}");
            first.Add(field.Id, name);
        }

        void Index(NestedField field, string? prefix, int? parent)
        {
            var name = prefix is null ? field.Name : prefix + "." + field.Name;
            all.Add((field, name, parent));
            switch (field.Type)
            {
                case StructType st:
                    foreach (var child in st.Fields)
                        Index(child, name, field.Id);
                    break;
                case ListType lt:
                    Index(new NestedField(lt.ElementId, "element", lt.ElementType, lt.ElementRequired), name, field.Id);
                    break;
                case MapType mt:
                    Index(new NestedField(mt.KeyId, "key", mt.KeyType, true), name, field.Id);
                    Index(new NestedField(mt.ValueId, "value", mt.ValueType, mt.ValueRequired), name, field.Id);
                    break;
            }
        }
    }

    private static void ValidateIdentifierFields(
        IReadOnlyList<int> ids, List<(NestedField Field, string Name, int? Parent)> all)
    {
        // Each id's first field in pre-order, and that field's parent. Taking the first, each step up the parents
        // reaches a field that comes strictly earlier, so the walk ends even when ids repeat. (Java's walk can loop
        // forever on such a schema; the duplicate is refused after this.)
        var fields = new Dictionary<int, NestedField>();
        var parents = new Dictionary<int, int>();
        foreach (var (field, _, parent) in all)
        {
            if (fields.ContainsKey(field.Id))
                continue;
            fields.Add(field.Id, field);
            if (parent is { } p)
                parents.Add(field.Id, p);
        }

        foreach (var id in ids)
        {
            if (!fields.TryGetValue(id, out var field))
                throw new ArgumentException($"Cannot add fieldId {id} as an identifier field: field does not exist");
            if (field.Type is NestedType or VariantType)
                throw new ArgumentException($"Cannot add field {field.Name} as an identifier field: not a primitive type field");
            if (!field.IsRequired)
                throw new ArgumentException($"Cannot add field {field.Name} as an identifier field: not a required field");
            if (field.Type is FloatType or DoubleType)
                throw new ArgumentException($"Cannot add field {field.Name} as an identifier field: must not be float or double field");

            for (int current = field.Id; parents.TryGetValue(current, out var parentId); current = parentId)
            {
                var parent = fields[parentId];
                if (parent.Type is not StructType)
                    throw new ArgumentException(
                        $"Cannot add field {field.Name} as an identifier field: must not be nested in {IcebergLiterals.JavaNestedField(parent)}");
                if (!parent.IsRequired)
                    throw new ArgumentException(
                        $"Cannot add field {field.Name} as an identifier field: must not be nested in an optional field {IcebergLiterals.JavaNestedField(parent)}");
            }
        }
    }
}
