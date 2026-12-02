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

    /// <summary>
    /// Checks that a REST server's result is the metadata the commit was made from: what the server committed must be
    /// <paramref name="expected"/>, apart from what the server derives itself, and the snapshot log's times (the
    /// server stamps an entry for a ref it moves to an older snapshot with its own clock).
    /// </summary>
    public static void CheckServer(TableMetadata expected, TableMetadata committed)
    {
        var want = Canonical(expected, untimedLog: true);
        var got = Canonical(committed, untimedLog: true);
        if (want != got)
            throw new InvalidOperationException(
                $"The server committed other metadata than the commit was made from.{Environment.NewLine}" +
                $"expected: {want}{Environment.NewLine}server:   {got}");
    }

    private static string Canonical(TableMetadata metadata, bool untimedLog = false)
    {
        var json = JsonNode.Parse(IcebergJsonSerializer.Serialize(metadata))!.AsObject();
        foreach (var key in Derived)
            json.Remove(key);
        // The server strips a location's trailing slashes.
        json["location"] = MetadataBuilder.StripTrailingSlash(metadata.Location);

        // One table written two ways: no statistics as an empty list or none, no current snapshot as -1 or none, and
        // a current snapshot with no main ref, which this library reads as a main branch at it (a server builds it
        // out when it changes the refs).
        foreach (var key in new[] { "statistics", "partition-statistics" })
            if (json[key] is JsonArray { Count: 0 })
                json.Remove(key);
        if (json["current-snapshot-id"] is JsonValue current && current.GetValue<long>() == -1)
            json.Remove("current-snapshot-id");
        if (json["current-snapshot-id"] is JsonValue id && json["refs"]?["main"] is null)
        {
            var refs = json["refs"] as JsonObject ?? [];
            refs["main"] = new JsonObject { ["snapshot-id"] = id.GetValue<long>(), ["type"] = "branch" };
            json["refs"] = refs;
        }

        // Lists keyed by an id, which some writers keep in a hash map's order (iceberg-rust's snapshots and schemas):
        // the order means nothing, and a server appends what it adds.
        foreach (var (key, idKey) in new[]
                 {
                     ("schemas", "schema-id"), ("partition-specs", "spec-id"), ("sort-orders", "order-id"),
                     ("snapshots", "snapshot-id"), ("statistics", "snapshot-id"),
                     ("partition-statistics", "snapshot-id"), ("encryption-keys", "key-id"),
                 })
        {
            if (json[key] is JsonArray list)
                json[key] = new JsonArray(list.OrderBy(e => e?[idKey]?.ToJsonString(), StringComparer.Ordinal)
                    .Select(e => e?.DeepClone()).ToArray());
        }
        if (untimedLog && json["snapshot-log"] is JsonArray log)
            foreach (var entry in log.OfType<JsonObject>())
                entry.Remove("timestamp-ms");
        return Sorted(json)!.ToJsonString();
    }

    /// <summary>Objects with their keys in order, so maps compare whatever order they were built in.</summary>
    private static JsonNode? Sorted(JsonNode? node) => node switch
    {
        JsonObject o => new JsonObject(o.OrderBy(p => p.Key, StringComparer.Ordinal)
            .Select(p => new KeyValuePair<string, JsonNode?>(p.Key, Sorted(p.Value?.DeepClone())))),
        JsonArray a => new JsonArray(a.Select(e => Sorted(e?.DeepClone())).ToArray()),
        _ => node?.DeepClone(),
    };
}
