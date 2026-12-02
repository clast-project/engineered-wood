// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg;

/// <summary>
/// The rules Iceberg Java's <c>Schema</c> constructor applies to a schema's <c>identifier-field-ids</c>
/// (<c>validateIdentifierField</c>): each must name a field that exists, is a required primitive, is not a float or a
/// double, and sits only inside required structs (not in a list or a map).
/// </summary>
internal static class SchemaIdentifierFields
{
    /// <summary>Throws <see cref="ArgumentException"/>, with Java's message, when an identifier field breaks a
    /// rule.</summary>
    public static void Validate(Schema schema)
    {
        if (schema.IdentifierFieldIds is not { Count: > 0 } ids)
            return;

        // Every field by id, with the field that contains it (list elements and map keys and values are fields too).
        var fields = new Dictionary<int, NestedField>();
        var parents = new Dictionary<int, int>();
        foreach (var field in schema.Fields)
            Index(field, null);

        foreach (var id in ids)
        {
            if (!fields.TryGetValue(id, out var field))
                throw new ArgumentException($"Cannot add fieldId {id} as an identifier field: field does not exist");
            if (field.Type is NestedType)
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

        void Index(NestedField field, int? parent)
        {
            fields[field.Id] = field;
            if (parent is { } p)
                parents[field.Id] = p;
            switch (field.Type)
            {
                case StructType st:
                    foreach (var child in st.Fields)
                        Index(child, field.Id);
                    break;
                case ListType lt:
                    Index(new NestedField(lt.ElementId, "element", lt.ElementType, lt.ElementRequired), field.Id);
                    break;
                case MapType mt:
                    Index(new NestedField(mt.KeyId, "key", mt.KeyType, true), field.Id);
                    Index(new NestedField(mt.ValueId, "value", mt.ValueType, mt.ValueRequired), field.Id);
                    break;
            }
        }
    }
}
