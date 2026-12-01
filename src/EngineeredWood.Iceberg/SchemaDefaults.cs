// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using System.Text.Json;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg;

/// <summary>
/// The rules Iceberg Java 1.12 applies to a schema's field defaults (<c>initial-default</c>, <c>write-default</c>)
/// and to the types a format version allows.
/// </summary>
internal static class SchemaDefaults
{
    /// <summary>
    /// <para>Throws <see cref="InvalidDataException"/> when a field's default is not a value of its type, as Java's
    /// metadata parser refuses to load such a table. A primitive default must be the type's JSON single value; a
    /// default of a list or map, or of <c>unknown</c>, <c>variant</c>, <c>geometry</c> or <c>geography</c>, must be
    /// null. A JSON null is read as no default.</para>
    /// <para>One deliberate departure: a struct's default may be <c>{}</c> (non-null, every field at its own default),
    /// as the spec allows, if the struct has fields; one with none has no non-null value. Java can only represent null, and refuses to load <c>{}</c>.</para>
    /// </summary>
    public static void Validate(Schema schema)
    {
        foreach (var field in schema.Fields)
            Validate(field, field.Name);
    }

    private static void Validate(NestedField field, string path)
    {
        ValidateDefault(field, path, field.InitialDefault, "initial-default");
        ValidateDefault(field, path, field.WriteDefault, "write-default");
        foreach (var (child, childPath) in Children(field.Type, path))
            Validate(child, childPath);
    }

    private static void ValidateDefault(NestedField field, string path, JsonElement? value, string which)
    {
        if (value is not { } json || json.ValueKind == JsonValueKind.Null)
            return;

        // A struct with no fields has no non-null value to read or write, so its {} is refused like any other.
        if (field.Type is StructType { Fields.Count: > 0 } && json.ValueKind == JsonValueKind.Object && !json.EnumerateObject().Any())
            return;

        string? problem = null;
        if (field.Type is NestedType)
        {
            problem = "a struct's default may only be null or {}, and a list's or map's only null";
        }
        else if (field.Type is GeometryType or GeographyType)
        {
            // Java refuses any non-null default of these types when it loads the table.
            problem = "a geometry's or geography's default may only be null";
        }
        else
        {
            try
            {
                // Validate, not Parse: a well-formed date or timestamp outside the years .NET's types hold is a
                // value Java reads (a date of +10000-01-01, say); refusing it would make the whole table unloadable.
                SingleValueJson.Validate(field.Type, json);
            }
            catch (Exception e) when (e is FormatException or NotSupportedException or ArgumentException)
            {
                problem = e.Message;
            }
        }

        if (problem is not null)
            throw new InvalidDataException(
                $"Field {field.Id} ({path}) of type {IcebergLiterals.TypeName(field.Type)} has an invalid {which} {json.GetRawText()}: {problem}");
    }

    /// <summary>
    /// Throws <see cref="InvalidOperationException"/> when <paramref name="schema"/> cannot be a schema of a table of
    /// <paramref name="formatVersion"/>, as Java's <c>Schema.checkCompatibility</c> does whenever a schema is added
    /// to a table: before v3, a type v3 introduced (<c>timestamp_ns</c>, <c>timestamptz_ns</c>, <c>variant</c>,
    /// <c>unknown</c>, <c>geometry</c>, <c>geography</c>) or a non-null <c>initial-default</c>. A
    /// <c>write-default</c> is allowed in every version, as in Java.
    /// </summary>
    public static void CheckCompatibility(Schema schema, int formatVersion)
    {
        if (formatVersion >= 3)
            return;

        // Java collects the problems by field id, in id order, and reports them together.
        var problems = new SortedDictionary<int, string>();
        foreach (var field in schema.Fields)
            Collect(field, field.Name, problems);
        if (problems.Count == 0)
            return;

        var message = new StringBuilder($"Invalid schema for v{formatVersion}:");
        foreach (var problem in problems.Values)
            message.Append("\n- ").Append(problem);
        throw new InvalidOperationException(message.ToString());

        static void Collect(NestedField field, string path, SortedDictionary<int, string> problems)
        {
            if (field.Type is TimestampNsType or TimestamptzNsType or VariantType or UnknownType or GeometryType
                or GeographyType)
                problems[field.Id] = $"Invalid type for {path}: {IcebergLiterals.TypeName(field.Type)} is not supported until v3";
            // Java reports one problem per field, and a default's replaces its type's.
            if (field.InitialDefault is { ValueKind: not JsonValueKind.Null } json)
                problems[field.Id] =
                    $"Invalid initial default for {path}: non-null default ({json.GetRawText()}) is not supported until v3";
            foreach (var (child, childPath) in Children(field.Type, path))
                Collect(child, childPath, problems);
        }
    }

    /// <summary>The fields nested in <paramref name="type"/>, with their dotted paths as Java names them.</summary>
    private static IEnumerable<(NestedField Field, string Path)> Children(IcebergType type, string path) => type switch
    {
        StructType st => st.Fields.Select(f => (f, $"{path}.{f.Name}")),
        ListType lt => [(new NestedField(lt.ElementId, "element", lt.ElementType, lt.ElementRequired), $"{path}.element")],
        MapType mt =>
        [
            (new NestedField(mt.KeyId, "key", mt.KeyType, true), $"{path}.key"),
            (new NestedField(mt.ValueId, "value", mt.ValueType, mt.ValueRequired), $"{path}.value"),
        ],
        _ => [],
    };
}
