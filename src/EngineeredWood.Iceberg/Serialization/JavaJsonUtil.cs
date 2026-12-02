// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;

namespace EngineeredWood.Iceberg.Serialization;

/// <summary>
/// Reads fields of a JSON object as Iceberg Java's <c>JsonUtil</c> does, refusing what it refuses with its messages
/// (as <see cref="JsonException"/>), so that a REST request reads the same here as on a Java server.
/// </summary>
internal static class JavaJsonUtil
{
    public static JsonElement Get(JsonElement node, string property) =>
        node.TryGetProperty(property, out var value)
            ? value
            : throw new JsonException($"Cannot parse missing field: {property}");

    public static string GetString(JsonElement node, string property)
    {
        if (!node.TryGetProperty(property, out var value))
            throw new JsonException($"Cannot parse missing string: {property}");
        return value.ValueKind == JsonValueKind.String
            ? value.GetString()!
            : throw new JsonException($"Cannot parse to a string value: {property}: {Text(value)}");
    }

    public static int GetInt(JsonElement node, string property)
    {
        if (!node.TryGetProperty(property, out var value))
            throw new JsonException($"Cannot parse missing int: {property}");
        return value.ValueKind == JsonValueKind.Number && value.TryGetInt32(out var result)
            ? result
            : throw new JsonException($"Cannot parse to an integer value: {property}: {Text(value)}");
    }

    public static int? GetIntOrNull(JsonElement node, string property) =>
        node.TryGetProperty(property, out var value) && value.ValueKind != JsonValueKind.Null
            ? GetInt(node, property)
            : null;

    public static long GetLong(JsonElement node, string property)
    {
        if (!node.TryGetProperty(property, out var value))
            throw new JsonException($"Cannot parse missing long: {property}");
        return value.ValueKind == JsonValueKind.Number && value.TryGetInt64(out var result)
            ? result
            : throw new JsonException($"Cannot parse to a long value: {property}: {Text(value)}");
    }

    public static long? GetLongOrNull(JsonElement node, string property) =>
        node.TryGetProperty(property, out var value) && value.ValueKind != JsonValueKind.Null
            ? GetLong(node, property)
            : null;

    public static Dictionary<string, string> GetStringMap(JsonElement node, string property)
    {
        if (!node.TryGetProperty(property, out var value))
            throw new JsonException($"Cannot parse missing map: {property}");
        if (value.ValueKind != JsonValueKind.Object)
            throw new JsonException($"Cannot parse string map from non-object value: {property}: {Text(value)}");
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var entry in value.EnumerateObject())
        {
            map[entry.Name] = entry.Value.ValueKind == JsonValueKind.String
                ? entry.Value.GetString()!
                : throw new JsonException($"Cannot parse to a string value: {entry.Name}: {Text(entry.Value)}");
        }
        return map;
    }

    public static List<string> GetStringList(JsonElement node, string property)
    {
        var array = Array(node, property, "string");
        var list = new List<string>(array.GetArrayLength());
        foreach (var item in array.EnumerateArray())
        {
            list.Add(item.ValueKind == JsonValueKind.String
                ? item.GetString()!
                : throw new JsonException($"Cannot parse string from non-text value in {property}: {Text(item)}"));
        }
        return list;
    }

    public static List<int> GetIntList(JsonElement node, string property)
    {
        var array = Array(node, property, "integer");
        var list = new List<int>(array.GetArrayLength());
        foreach (var item in array.EnumerateArray())
        {
            list.Add(item.ValueKind == JsonValueKind.Number && item.TryGetInt32(out var value)
                ? value
                : throw new JsonException($"Cannot parse integer from non-int value in {property}: {Text(item)}"));
        }
        return list;
    }

    public static List<long>? GetLongListOrNull(JsonElement node, string property)
    {
        if (!node.TryGetProperty(property, out var array) || array.ValueKind == JsonValueKind.Null)
            return null;
        if (array.ValueKind != JsonValueKind.Array)
            throw new JsonException($"Cannot parse long set from non-array value: {property}: {Text(array)}");
        var list = new List<long>(array.GetArrayLength());
        foreach (var item in array.EnumerateArray())
        {
            list.Add(item.ValueKind == JsonValueKind.Number && item.TryGetInt64(out var value)
                ? value
                : throw new JsonException($"Cannot parse long from non-long value in {property}: {Text(item)}"));
        }
        return list;
    }

    private static JsonElement Array(JsonElement node, string property, string kind)
    {
        if (!node.TryGetProperty(property, out var array))
            throw new JsonException($"Cannot parse missing list: {property}");
        return array.ValueKind == JsonValueKind.Array
            ? array
            : throw new JsonException($"Cannot parse {kind} list from non-array value: {property}: {Text(array)}");
    }

    /// <summary>A value as Jackson's <c>JsonNode.toString</c> writes it in Java's messages.</summary>
    public static string Text(JsonElement value) => value.GetRawText();
}
