// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg.Tests.Lineage;

/// <summary>
/// Checks that a commit can be sent to a REST catalog: <see cref="TableCommit.Diff"/> of it, applied to the base as
/// Java's server applies it (<see cref="TableCommit.Apply(TableMetadata?, string?)"/>), must give the committed
/// metadata back, apart from what the server derives itself. <see cref="ValidatingCatalog"/> runs it on every commit
/// and create, so every producer the tests drive is checked.
/// </summary>
internal static class CommitRoundTrip
{
    /// <summary>What a server sets itself, so a commit does not carry it.</summary>
    private static readonly string[] Derived = ["last-updated-ms", "metadata-log"];

    public static void Check(TableMetadata? current, TableMetadata updated)
    {
        var commit = TableCommit.Diff(current, updated);
        // Through JSON, as a REST client sends it.
        commit = IcebergJsonSerializer.Deserialize<TableCommit>(IcebergJsonSerializer.Serialize(commit));
        var applied = commit.Apply(current, null, () => updated.LastUpdatedMs);

        var expected = Canonical(updated);
        var actual = Canonical(applied);
        if (expected != actual)
            throw new InvalidOperationException(
                $"The commit does not round-trip through REST updates.{Environment.NewLine}" +
                $"updates: {IcebergJsonSerializer.Serialize(commit)}{Environment.NewLine}" +
                $"expected: {expected}{Environment.NewLine}actual:   {actual}");
    }

    private static string Canonical(TableMetadata metadata)
    {
        var json = JsonNode.Parse(IcebergJsonSerializer.Serialize(metadata))!.AsObject();
        foreach (var key in Derived)
            json.Remove(key);
        return Sorted(json)!.ToJsonString();
    }

    /// <summary>Objects with their keys in order, so maps compare whatever order they were built in.</summary>
    private static JsonNode? Sorted(JsonNode? node) => node switch
    {
        JsonObject o => new JsonObject(o.OrderBy(p => p.Key, StringComparer.Ordinal)
            .Select(p => KeyValuePair.Create(p.Key, Sorted(p.Value?.DeepClone())))),
        JsonArray a => new JsonArray(a.Select(e => Sorted(e?.DeepClone())).ToArray()),
        _ => node?.DeepClone(),
    };
}
