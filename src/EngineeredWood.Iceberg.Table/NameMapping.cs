// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// A table's name mapping (<c>schema.name-mapping.default</c>): field ids for the columns of data files written
/// without them, such as files added from a Hive table.
/// </summary>
/// <remarks>
/// The property is a JSON list of fields, each with an optional <c>field-id</c>, the <c>names</c> it may appear
/// under, and the mapping of its own <c>fields</c>: a struct's fields, a list's <c>element</c>, a map's
/// <c>key</c> and <c>value</c>. Names are matched exactly.
/// </remarks>
internal sealed class NameMapping
{
    /// <summary>The table property that holds the mapping.</summary>
    public const string Property = "schema.name-mapping.default";

    private readonly Dictionary<string, MappedField> _byName;

    private NameMapping(Dictionary<string, MappedField> byName) => _byName = byName;

    /// <summary>The field mapped under <paramref name="name"/> at this level, or null.</summary>
    public MappedField? Find(string name) => _byName.TryGetValue(name, out var field) ? field : null;

    /// <summary>The table's mapping, or null when it has none.</summary>
    /// <exception cref="InvalidDataException">The property is not a name mapping.</exception>
    public static NameMapping? FromProperties(IReadOnlyDictionary<string, string> properties) =>
        properties.TryGetValue(Property, out string? json) ? Parse(json) : null;

    /// <summary>Reads a mapping's JSON.</summary>
    /// <exception cref="InvalidDataException">The text is not a name mapping.</exception>
    public static NameMapping Parse(string json)
    {
        try
        {
            using var document = JsonDocument.Parse(json);
            return Level(document.RootElement, "$");
        }
        catch (JsonException e)
        {
            throw new InvalidDataException($"{Property} is not JSON: {e.Message}", e);
        }
    }

    private static NameMapping Level(JsonElement list, string where)
    {
        if (list.ValueKind != JsonValueKind.Array)
            throw Invalid(where, "is not a list of fields");

        var byName = new Dictionary<string, MappedField>(StringComparer.Ordinal);
        int index = 0;
        foreach (var entry in list.EnumerateArray())
        {
            string at = $"{where}[{index++}]";
            if (entry.ValueKind != JsonValueKind.Object)
                throw Invalid(at, "is not an object");

            int? id = null;
            if (entry.TryGetProperty("field-id", out var idJson) && idJson.ValueKind != JsonValueKind.Null)
            {
                if (idJson.ValueKind != JsonValueKind.Number || !idJson.TryGetInt32(out int value))
                    throw Invalid(at, "has a field-id that is not an int");
                id = value;
            }

            NameMapping? nested = null;
            if (entry.TryGetProperty("fields", out var fields) && fields.ValueKind != JsonValueKind.Null)
                nested = Level(fields, at + ".fields");

            var field = new MappedField(id, nested);
            if (!entry.TryGetProperty("names", out var names) || names.ValueKind != JsonValueKind.Array)
                throw Invalid(at, "has no names");
            foreach (var name in names.EnumerateArray())
            {
                if (name.ValueKind != JsonValueKind.String)
                    throw Invalid(at, "has a name that is not a string");
                // Java's MappedFields indexes names in an immutable map, which refuses a name two fields claim: no
                // reader can apply such a mapping.
                string key = name.GetString()!;
                if (byName.ContainsKey(key))
                    throw Invalid(at, $"maps the name \"{key}\", which another field at its level maps");
                byName[key] = field;
            }
        }

        return new NameMapping(byName);
    }

    private static InvalidDataException Invalid(string where, string what) =>
        new($"{Property} at {where} {what}.");
}

/// <summary>A field of a <see cref="NameMapping"/>.</summary>
/// <param name="FieldId">The field's id, or null for a name the mapping knows but gives no id.</param>
/// <param name="Fields">The mapping of the field's own fields, or null.</param>
internal sealed record MappedField(int? FieldId, NameMapping? Fields);
