// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// The columns and nested fields a write gave new values for in its data files, by the field ids the files hold them
/// under. Readers match columns by id, so if another writer drops one of them and adds a field of the same name, which
/// gets a new id, before the files are committed, the values would silently read as null: each commit attempt refuses
/// that (#1284). Iceberg Java 1.12 commits it (measured).
/// </summary>
/// <param name="schema">The schema the files were written as.</param>
/// <param name="fieldIds">The ids of the fields given values, nested ones and those that hold them included. Not the
/// fields of rows only copied from the table, nor those the write left to their defaults.</param>
internal sealed class SuppliedColumns(Schema schema, IReadOnlyCollection<int> fieldIds)
{
    private readonly HashSet<int> _fieldIds = [.. fieldIds];

    /// <summary>
    /// Refuses <paramref name="current"/> if a supplied field is gone from its current schema and another field has its
    /// name in the same parent (or has taken its place as a list's element or a map's key or value). Parents are matched
    /// by id, so renaming one hides nothing. A field renamed keeps its id and one only dropped has no successor: neither
    /// is refused, nor is any other schema change.
    /// </summary>
    /// <exception cref="CommitValidationException">A supplied field was replaced. Retrying cannot help.</exception>
    public void ThrowIfReplaced(TableMetadata current)
    {
        var now = current.Schemas.FirstOrDefault(s => s.SchemaId == current.CurrentSchemaId)
            ?? throw new InvalidDataException(
                $"Table {current.TableUuid}'s current-schema-id {current.CurrentSchemaId} names no schema in its metadata.");
        if (!ReferenceEquals(now, schema))
            Check(schema.Fields, now.Fields, "", current);
    }

    private void Check(IReadOnlyList<NestedField> written, IReadOnlyList<NestedField> now, string parent, TableMetadata current)
    {
        foreach (var field in written)
        {
            if (!_fieldIds.Contains(field.Id))
                continue;
            if (now.FirstOrDefault(f => f.Id == field.Id) is { } same)
                Check(field.Type, same.Type, parent + field.Name, current);
            else if (now.FirstOrDefault(f => string.Equals(f.Name, field.Name, StringComparison.Ordinal)) is { } other)
                throw Replaced(parent + field.Name, field.Id, other.Id, current);
        }
    }

    private void Check(IcebergType written, IcebergType now, string path, TableMetadata current)
    {
        switch (written, now)
        {
            case (StructType a, StructType b):
                Check(a.Fields, b.Fields, path + ".", current);
                break;
            case (ListType a, ListType b):
                CheckOnly(a.ElementId, a.ElementType, b.ElementId, b.ElementType, path + ".element", current);
                break;
            case (MapType a, MapType b):
                CheckOnly(a.KeyId, a.KeyType, b.KeyId, b.KeyType, path + ".key", current);
                CheckOnly(a.ValueId, a.ValueType, b.ValueId, b.ValueType, path + ".value", current);
                break;
        }
    }

    // A list's element, or a map's key or value: there is always exactly one.
    private void CheckOnly(int id, IcebergType written, int nowId, IcebergType now, string path, TableMetadata current)
    {
        if (!_fieldIds.Contains(id))
            return;
        if (id != nowId)
            throw Replaced(path, id, nowId, current);
        Check(written, now, path, current);
    }

    private static CommitValidationException Replaced(string path, int id, int nowId, TableMetadata current) => new(
        $"Cannot commit to table {current.TableUuid}: the data files hold values written for column '{path}' (field id {id}), " +
        $"which was dropped since, and the table now has another column of that name (field id {nowId}). The values would " +
        "read as null. Run the write again to write the new column.");
}
