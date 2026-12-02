// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <para>The REST commit model (<see cref="TableRequirement"/>, <see cref="TableUpdate"/>, <see cref="TableCommit"/>,
/// #1068) against Iceberg Java 1.12 itself. <c>TestData/rest-model/RestModelOracle.java</c> read each update and
/// requirement with Java's parsers and wrote it back, and applied each request to a base table through
/// <c>CatalogHandlers</c>, the code Iceberg's REST server and its test fixture run.</para>
/// <para>Parsing: EW reads the same JSON and writes the same JSON, and refuses what Java refuses, with Java's message.
/// Applying: EW builds the same metadata (Java's wall-clock time is the test's clock), changes nothing where Java changes
/// nothing, and refuses where Java refuses: <see cref="CommitFailedException"/> where Java throws
/// <c>CommitFailedException</c> (a failed requirement, or an update Java calls retryable), and
/// <see cref="CommitValidationException"/> for every other refusal, with Java's message.</para>
/// <para>The intended divergences are listed in <see cref="ApplyDivergences"/> and <see cref="ParseDivergences"/>, and
/// each must still diverge.</para>
/// </summary>
public class TableCommitOracleTests
{
    private const long Now = 1_800_000_000_000;

    private static readonly Lazy<JsonElement> Root = new(() =>
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "rest-model", "rest-model-vectors.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return doc.RootElement.Clone();
    });

    private static JsonElement Case(string section, string name) =>
        Root.Value.GetProperty(section).EnumerateArray().Single(c => c.GetProperty("name").GetString() == name);

    private static TheoryData<string> Names(string section, string? kind = null)
    {
        var data = new TheoryData<string>();
        foreach (var c in Root.Value.GetProperty(section).EnumerateArray())
        {
            if (kind is null || c.GetProperty("kind").GetString() == kind)
                data.Add(c.GetProperty("name").GetString()!);
        }
        return data;
    }

    public static TheoryData<string> UpdateParseCases() => Names("parse", "update");
    public static TheoryData<string> RequirementParseCases() => Names("parse", "requirement");
    public static TheoryData<string> ApplyCases() => Names("apply");

    /// <summary>Parse cases where EW does not do what Java does, and why.</summary>
    private static readonly Dictionary<string, string> ParseDivergences = new()
    {
        // Java reads a field without an id and fails only when it writes it back (a NullPointerException). EW gives it
        // the id Java gives it when the spec is applied (1000, 1001, ... by position), so it writes it back with that.
        ["add-spec field without field-id"] = "accepted",
        // Java names the two fields in a hash map's order, which here puts the list after its element.
        ["add-schema with a list element reusing the list's id"] = "message",
    };

    /// <summary>Apply cases where EW does not do what Java does, and why.</summary>
    private static readonly Dictionary<string, string> ApplyDivergences = new()
    {
        // This library reads and writes format versions 1 to 3 only.
        ["upgrade 2 to 4"] = "refused",
        ["upgrade 2 to 5"] = "message", // names v3 as the highest supported version, where Java names v4
        // Java's create with no updates builds nothing and "commits" no metadata; EW refuses it.
        ["create with no updates"] = "refused",
        ["create with only no-op updates"] = "refused",
        // Java's message lists the requirement objects by identity hash.
        ["assert-create with another requirement"] = "message",
        // Java fails these with a NullPointerException.
        ["create without a schema"] = "message",
        ["set-default-spec unknown"] = "message",
        ["set-default-sort-order unknown"] = "message",
        // Java's transform binding names only the type ("Unsupported type: string"); EW's check names the transform too.
        ["add-spec bad transform for type"] = "message",
        // A default that is not a value of its type: EW's message names the field (as when it loads metadata).
        ["add-schema identical but for a float default's spelling"] = "message",
    };

    // ── Parsing ──

    [Theory]
    [MemberData(nameof(UpdateParseCases))]
    public void Update_ReadsAndWritesAsJavaDoes(string name) =>
        AssertParse(name, json => IcebergJsonSerializer.Deserialize<TableUpdate>(json),
            value => IcebergJsonSerializer.Serialize((TableUpdate)value));

    [Theory]
    [MemberData(nameof(RequirementParseCases))]
    public void Requirement_ReadsAndWritesAsJavaDoes(string name) =>
        AssertParse(name, json => IcebergJsonSerializer.Deserialize<TableRequirement>(json),
            value => IcebergJsonSerializer.Serialize((TableRequirement)value));

    private static void AssertParse(string name, Func<string, object> read, Func<object, string> write)
    {
        var c = Case("parse", name);
        var json = c.GetProperty("json").GetRawText();
        ParseDivergences.TryGetValue(name, out var divergence);

        if (c.TryGetProperty("written", out var written))
        {
            Assert.Null(divergence);
            AssertJsonEqual(written.GetRawText(), write(read(json)));
            return;
        }

        var error = c.GetProperty("error");
        if (divergence == "accepted")
        {
            write(read(json));
            return;
        }
        var ex = Assert.Throws<JsonException>(() => read(json));
        if (divergence is null)
            Assert.Equal(error.GetProperty("message").GetString(), ex.Message);
    }

    // ── Applying ──

    [Theory]
    [MemberData(nameof(ApplyCases))]
    public void Commit_AppliesAsJavasServerDoes(string name)
    {
        var c = Case("apply", name);
        ApplyDivergences.TryGetValue(name, out var divergence);

        TableMetadata? current = null;
        string? currentLocation = null;
        if (c.GetProperty("base").ValueKind == JsonValueKind.String)
        {
            var b = Root.Value.GetProperty("bases").GetProperty(c.GetProperty("base").GetString()!);
            current = IcebergJsonSerializer.Deserialize<TableMetadata>(b.GetProperty("metadata").GetRawText());
            currentLocation = b.GetProperty("metadata-file").GetString();
        }

        var commit = IcebergJsonSerializer.Deserialize<TableCommit>(c.GetProperty("request").GetRawText());
        TableMetadata Act() => commit.Apply(current, currentLocation, () => Now);

        if (divergence == "refused")
        {
            Assert.Throws<CommitValidationException>(Act);
            return;
        }

        if (c.TryGetProperty("error", out var error))
        {
            var javaMessage = error.GetProperty("message").GetString();
            Exception ex = error.GetProperty("exception").GetString() == "CommitFailedException"
                ? Assert.Throws<CommitFailedException>(Act)
                : Assert.ThrowsAny<CommitValidationException>(Act);
            if (divergence == "message")
                Assert.NotEqual(javaMessage, ex.Message); // still a divergence; otherwise drop it from the list
            else
                Assert.Equal(javaMessage, ex.Message);
            return;
        }

        Assert.Null(divergence);
        var result = Act();
        if (c.TryGetProperty("unchanged", out _))
        {
            Assert.Same(current, result);
            return;
        }

        Assert.NotSame(current, result);
        var expected = JavaResult(c.GetProperty("result"), result.TableUuid);
        AssertJsonEqual(Normalize(IcebergJsonSerializer.Serialize(expected)), Normalize(IcebergJsonSerializer.Serialize(result)));
    }

    /// <summary>Java's result as EW metadata: its build time is the test's clock, a uuid Java generated is the one EW
    /// generated, and Java's <c>current-snapshot-id: -1</c> is EW's "no current snapshot".</summary>
    private static TableMetadata JavaResult(JsonElement result, string generatedUuid)
    {
        var node = JsonNode.Parse(result.GetRawText())!.AsObject();
        node["last-updated-ms"] = Now;
        if (node["table-uuid"]?.GetValue<string>() == "<random>")
            node["table-uuid"] = generatedUuid;
        if (node["current-snapshot-id"] is JsonValue current && current.GetValue<long>() == -1)
            node.Remove("current-snapshot-id");
        if (node["snapshot-log"] is JsonArray log)
        {
            foreach (var entry in log.OfType<JsonObject>())
            {
                if (entry["timestamp-ms"] is JsonValue ts && ts.TryGetValue(out string? text) && text == "<now>")
                    entry["timestamp-ms"] = Now;
            }
        }
        return IcebergJsonSerializer.Deserialize<TableMetadata>(node.ToJsonString());
    }

    /// <summary>Metadata JSON with what may differ without meaning anything removed: empty optional lists and maps (one
    /// side writes <c>[]</c>, the other nothing), and the order of statistics files (Java keeps them in a hash map).</summary>
    private static string Normalize(string json)
    {
        var node = JsonNode.Parse(json)!.AsObject();
        foreach (var key in node.Select(p => p.Key).ToList())
        {
            if (node[key] is JsonArray { Count: 0 } or JsonObject { Count: 0 } or null)
                node.Remove(key);
        }
        foreach (var key in new[] { "statistics", "partition-statistics" })
        {
            if (node[key] is JsonArray files)
            {
                var sorted = files.Select(f => f!.DeepClone()).OrderBy(f => f["snapshot-id"]!.GetValue<long>()).ToList();
                node[key] = new JsonArray([.. sorted]);
            }
        }
        return node.ToJsonString();
    }

    // ── Beyond the oracle ──

    [Fact]
    public void ConcreteUpdatesAndRequirements_SerializeThroughTheirBase()
    {
        Assert.Equal("""{"action":"set-location","location":"file:/t"}""",
            IcebergJsonSerializer.Serialize(new TableUpdate.SetLocation("file:/t")));
        Assert.Equal("""{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":null}""",
            IcebergJsonSerializer.Serialize(new TableRequirement.AssertRefSnapshotId("main", null)));
    }

    [Fact]
    public void Commit_RoundTripsAsTheRestRequestBody()
    {
        var commit = new TableCommit(
            [new TableRequirement.AssertTableUuid("u"), new TableRequirement.AssertRefSnapshotId("main", 5)],
            [new TableUpdate.SetProperties(new Dictionary<string, string> { ["a"] = "1" }), new TableUpdate.RemoveSnapshots([1, 2])]);
        var json = IcebergJsonSerializer.Serialize(commit);
        Assert.Equal(
            """{"requirements":[{"type":"assert-table-uuid","uuid":"u"},{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":5}],"updates":[{"action":"set-properties","updates":{"a":"1"}},{"action":"remove-snapshots","snapshot-ids":[1,2]}]}""",
            json);
        Assert.Equal(json, IcebergJsonSerializer.Serialize(IcebergJsonSerializer.Deserialize<TableCommit>(json)));
    }

    [Fact]
    public void Commit_ReadsMissingListsAsEmptyAndIgnoresTheIdentifier()
    {
        var commit = IcebergJsonSerializer.Deserialize<TableCommit>("""{"identifier":{"namespace":["db"],"name":"t"}}""");
        Assert.Empty(commit.Requirements);
        Assert.Empty(commit.Updates);
    }

    /// <summary>
    /// Metadata whose refs disagree with its snapshots: Java's parser refuses to load it (its <c>TableMetadata</c>
    /// constructor runs these checks), so the oracle cannot have it as a base; EW loads it, and a commit to it is
    /// refused with Java's messages.
    /// </summary>
    [Theory]
    [InlineData("b", 99L, 1001L, "Snapshot for reference b does not exist in the existing snapshots list")]
    [InlineData("main", 1000L, 1001L, "Current snapshot ID does not match main branch (1001 != 1000)")]
    [InlineData("main", 1000L, null, "Current snapshot is not set, but main branch exists: 1000")]
    // No refs: like Java's parser, the builder gives the table a main branch at its current snapshot, which is missing.
    [InlineData(null, null, 99L, "Snapshot for reference main does not exist in the existing snapshots list")]
    public void Commit_ToMetadataWithInconsistentRefs_IsRefused(string? refName, long? refSnapshot, long? current, string message)
    {
        var b = Root.Value.GetProperty("bases").GetProperty("v2");
        var md = IcebergJsonSerializer.Deserialize<TableMetadata>(b.GetProperty("metadata").GetRawText());
        var refs = new Dictionary<string, SnapshotRef>();
        if (refName is not null)
            refs[refName] = SnapshotRef.Branch(refSnapshot!.Value);
        if (refName != "main" && current is { } c && c != 99)
            refs["main"] = SnapshotRef.Branch(c);
        md = md with { Refs = refs, CurrentSnapshotId = current };

        var commit = new TableCommit([], [new TableUpdate.SetProperties(new Dictionary<string, string> { ["k"] = "v" })]);
        var ex = Assert.Throws<CommitValidationException>(() => commit.Apply(md, null, () => Now));
        Assert.Equal(message, ex.Message);
    }

    [Fact]
    public void AddSchema_DefaultsSpelledDifferently_AreTheSameSchema()
    {
        // Java compares defaults as values. The oracle cannot carry this case: Jackson rewrites the escape when it
        // writes the request, so the vectors hold the plain spelling.
        var b = Root.Value.GetProperty("bases").GetProperty("v3-defaults");
        var md = IcebergJsonSerializer.Deserialize<TableMetadata>(b.GetProperty("metadata").GetRawText());
        var schema = JsonNode.Parse(b.GetProperty("metadata").GetProperty("schemas")[0].GetRawText())!.ToJsonString();
        var escaped = schema.Replace("\"write-default\":\"a\"", "\"write-default\":\"" + "\\" + "u0061\"");
        Assert.NotEqual(schema, escaped);
        var commit = IcebergJsonSerializer.Deserialize<TableCommit>(
            "{\"updates\":[{\"action\":\"add-schema\",\"schema\":" + escaped + "},{\"action\":\"set-current-schema\",\"schema-id\":-1}]}");

        var ex = Assert.Throws<CommitValidationException>(() => commit.Apply(md, null, () => Now));
        Assert.Equal("Cannot set last added schema: no schema has been added", ex.Message);
    }

    [Fact]
    public void AddSchema_BuiltInCode_ChecksIdentifierFields()
    {
        // The parser refuses these (as Java's does); a schema built in code is checked when it is applied.
        var b = Root.Value.GetProperty("bases").GetProperty("v2");
        var md = IcebergJsonSerializer.Deserialize<TableMetadata>(b.GetProperty("metadata").GetRawText());
        var schema = md.Schemas.Single(s => s.SchemaId == 1) with { SchemaId = 2, IdentifierFieldIds = [2] };
        var commit = new TableCommit([], [new TableUpdate.AddSchema(schema)]);

        var ex = Assert.Throws<CommitValidationException>(() => commit.Apply(md, null, () => Now));
        Assert.Equal("Cannot add field cat as an identifier field: not a required field", ex.Message);
    }

    [Fact]
    public void AddSnapshot_BuiltInCode_NeedsAManifestList()
    {
        // The parser refuses a null manifest-list, as Java's does; a snapshot built in code is checked when applied.
        var b = Root.Value.GetProperty("bases").GetProperty("v2");
        var md = IcebergJsonSerializer.Deserialize<TableMetadata>(b.GetProperty("metadata").GetRawText());
        var snapshot = new Snapshot(1002, 1001, 3, 1700000003000, null!, new Dictionary<string, string> { ["operation"] = "append" });
        var commit = new TableCommit([], [new TableUpdate.AddSnapshot(snapshot)]);

        var ex = Assert.Throws<CommitValidationException>(() => commit.Apply(md, null, () => Now));
        Assert.Equal("Cannot add snapshot 1002 without a manifest list", ex.Message);
    }

    [Fact]
    public void Commit_WithoutCreateNeedsATable()
    {
        var commit = new TableCommit([], [new TableUpdate.SetLocation("file:/t")]);
        Assert.Throws<ArgumentNullException>(() => commit.Apply(null));
    }

    // ── JSON comparison ──

    private static void AssertJsonEqual(string expected, string actual)
    {
        var e = JsonNode.Parse(expected);
        var a = JsonNode.Parse(actual);
        Assert.True(JsonEquals(e, a), $"JSON differs.\nexpected: {e?.ToJsonString()}\nactual:   {a?.ToJsonString()}");
    }

    /// <summary>Structural equality: objects compare by key (in any order), arrays in order, numbers by value.</summary>
    private static bool JsonEquals(JsonNode? a, JsonNode? b) => (a, b) switch
    {
        (null, null) => true,
        (JsonObject x, JsonObject y) => x.Count == y.Count &&
                                        x.All(p => y.TryGetPropertyValue(p.Key, out var v) && JsonEquals(p.Value, v)),
        (JsonArray x, JsonArray y) => x.Count == y.Count && x.Zip(y, JsonEquals).All(eq => eq),
        (JsonValue x, JsonValue y) => ValueText(x) == ValueText(y),
        _ => false,
    };

    private static string ValueText(JsonValue value)
    {
        var element = value.GetValue<JsonElement>();
        return element.ValueKind == JsonValueKind.Number && element.TryGetDecimal(out var number)
            ? number.ToString(System.Globalization.CultureInfo.InvariantCulture)
            : element.GetRawText();
    }
}
