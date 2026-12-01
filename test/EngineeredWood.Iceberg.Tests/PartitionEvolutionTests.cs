// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg.Tests;

/// <summary>
/// <para>Partition evolution (#1067) against Iceberg Java 1.12 itself.
/// <c>TestData/partition-evolution/PartitionEvolutionOracle.java</c> created each case's table in Java's
/// <c>InMemoryCatalog</c>, committed its <c>UpdatePartitionSpec</c>s, and recorded the specs, default spec id and
/// <c>last-partition-id</c>, or the exception. This replays every case through <see cref="PartitionSpecUpdate"/>, from
/// the spec and schema the catalog created, and requires Java's outcome exactly, messages included.</para>
/// <para>Java binds a term with a <c>ValidationException</c> whose message spells the whole schema struct; EW's spells
/// it differently, so those messages are compared up to the struct.</para>
/// </summary>
public class PartitionEvolutionTests
{
    private static readonly Lazy<JsonElement> Root = new(() =>
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "partition-evolution", "partition-evolution-vectors.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return doc.RootElement.Clone();
    });

    private static List<JsonElement> Cases() => Root.Value.GetProperty("cases").EnumerateArray().ToList();

    public static TheoryData<int, string> AllCases()
    {
        var data = new TheoryData<int, string>();
        var cases = Cases();
        for (int i = 0; i < cases.Count; i++)
        {
            var c = cases[i];
            data.Add(i, $"v{c.GetProperty("format_version").GetInt32()} {c.GetProperty("initial").GetString()} {c.GetProperty("commits").GetRawText()}");
        }
        return data;
    }

    [Fact]
    public void TheVectorsCoverEveryVersion()
    {
        // Regenerate with PartitionEvolutionOracle.java if this changes.
        Assert.Equal(187, Cases().Count);
        Assert.Equal([1, 2, 3], Cases().Select(c => c.GetProperty("format_version").GetInt32()).Distinct().OrderBy(v => v));
    }

    private static List<PartitionSpec> Specs(JsonElement specs) => specs.EnumerateArray()
        .Select(s => new PartitionSpec(s.GetProperty("spec-id").GetInt32(), s.GetProperty("fields").EnumerateArray()
            .Select(f => new PartitionField(f.GetProperty("source-id").GetInt32(), f.GetProperty("field-id").GetInt32(),
                f.GetProperty("name").GetString()!, TransformConverter.Parse(f.GetProperty("transform").GetString())))
            .ToList()))
        .ToList();

    private static string Describe(IEnumerable<PartitionSpec> specs) => string.Join(" ", specs.Select(s =>
        $"{{{s.SpecId}:{string.Concat(s.Fields.Select(f => $" {f.FieldId}/{f.Name}/{f.SourceId}/{TransformConverter.Format(f.Transform)}"))}}}"));

    [Theory]
    [MemberData(nameof(AllCases))]
    public void Update_MatchesJava(int index, string label)
    {
        _ = label;
        var java = Cases()[index];
        int formatVersion = java.GetProperty("format_version").GetInt32();
        TableMetadata metadata;
        if (java.TryGetProperty("metadata", out var loaded))
        {
            // A table registered from its metadata JSON, in a state only metadata can give.
            metadata = IcebergJsonSerializer.Deserialize<TableMetadata>(loaded.GetString()!);
        }
        else
        {
            var schema = IcebergJsonSerializer.Deserialize<Schema>(Root.Value.GetProperty("schema").GetRawText());
            var created = Assert.Single(Specs(java.GetProperty("created")));
            metadata = TableMetadata.Create(schema, created, formatVersion: formatVersion);
            if (created.Fields.Count == 0)
                Assert.Equal(999, metadata.LastPartitionId); // Java's: partition field ids start at 1000
        }

        TableMetadata Run()
        {
            var md = metadata;
            foreach (var commit in java.GetProperty("commits").EnumerateArray())
            {
                if (commit.GetArrayLength() > 0 && commit[0].GetProperty("op").GetString()!.StartsWith("schema_", StringComparison.Ordinal))
                {
                    // A schema change between spec changes, as its own commit.
                    var schemaUpdate = new SchemaUpdate(md);
                    foreach (var op in commit.EnumerateArray())
                    {
                        string name = op.GetProperty("name").GetString()!;
                        if (op.GetProperty("op").GetString() == "schema_delete")
                            schemaUpdate.DropColumn(name);
                        else
                            schemaUpdate.AddColumn(name, IcebergJsonSerializer.Deserialize<IcebergType>(JsonSerializer.Serialize(op.GetProperty("type").GetString())));
                    }
                    md = schemaUpdate.Apply();
                    continue;
                }

                var update = new PartitionSpecUpdate(md);
                foreach (var op in commit.EnumerateArray())
                    Apply(update, op);
                md = update.Apply();
            }
            return md;
        }

        if (java.TryGetProperty("error", out var errorElement))
        {
            string error = errorElement.GetString()!;
            string javaMessage = error.Substring(error.IndexOf(": ", StringComparison.Ordinal) + 2);
            var ex = Assert.ThrowsAny<ArgumentException>(Run);
            string ours = WithoutParameterName(ex.Message);
            int structAt = javaMessage.IndexOf("struct<", StringComparison.Ordinal);
            if (structAt >= 0)
                Assert.StartsWith(javaMessage.Substring(0, structAt), ours);
            else
                Assert.Equal(javaMessage, ours);
            return;
        }

        var result = Run();
        Assert.Equal(Describe(Specs(java.GetProperty("specs"))), Describe(result.PartitionSpecs));
        Assert.Equal(java.GetProperty("default_spec_id").GetInt32(), result.DefaultSpecId);
        Assert.Equal(java.GetProperty("last_partition_id").GetInt32(), result.LastPartitionId);
    }

    private static void Apply(PartitionSpecUpdate update, JsonElement op)
    {
        switch (op.GetProperty("op").GetString())
        {
            case "add":
                update.AddField(op.GetProperty("source").GetString()!, TransformConverter.Parse(op.GetProperty("transform").GetString()),
                    op.TryGetProperty("name", out var name) ? name.GetString() : null);
                break;
            case "remove":
                update.RemoveField(op.GetProperty("name").GetString()!);
                break;
            case "remove_term":
                update.RemoveField(op.GetProperty("source").GetString()!, TransformConverter.Parse(op.GetProperty("transform").GetString()));
                break;
            case "rename":
                update.RenameField(op.GetProperty("from").GetString()!, op.GetProperty("to").GetString()!);
                break;
            case "non_default":
                update.AddNonDefaultSpec();
                break;
            default:
                throw new InvalidOperationException($"unknown op {op}");
        }
    }

    /// <summary>An <see cref="ArgumentException"/>'s message without the parameter name .NET appends to it, which
    /// .NET writes as " (Parameter 'x')" and .NET Framework as a new line "Parameter name: x".</summary>
    private static string WithoutParameterName(string message)
    {
        int i = message.IndexOf(" (Parameter '", StringComparison.Ordinal);
        if (i < 0)
            i = message.IndexOf(Environment.NewLine + "Parameter name:", StringComparison.Ordinal);
        return i < 0 ? message : message.Substring(0, i);
    }
}
