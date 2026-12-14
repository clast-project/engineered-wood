// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Tests;

/// <summary>
/// <para>Identifier fields through schema changes (#1086) against Iceberg Java 1.12 itself.
/// <c>TestData/identifier-fields/IdentifierFieldsOracle.java</c> ran each case through Java's <c>UpdateSchema</c>
/// commits on an <c>InMemoryCatalog</c> table whose schema has identifier fields, and recorded the schema Java committed
/// or the exception. This replays every case through <see cref="SchemaUpdate"/> committed via
/// <see cref="TestCatalogs"/>, and requires Java's outcome: the same schema with the same identifier fields, or the
/// same refusal.</para>
/// <para>Cases that name a nested column to drop or rename are skipped: <see cref="SchemaUpdate"/> names columns at
/// the top level only. One divergence is intended (decision on #1086): a table's identifier fields are carried by
/// id, so renaming a struct that holds one keeps it, where Java's name-based carry refuses the rename.</para>
/// </summary>
public class IdentifierFieldsOracleTests
{
    private static readonly Lazy<JsonElement> Root = new(() =>
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "identifier-fields", "identifier-fields-vectors.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return doc.RootElement.Clone();
    });

    private static List<JsonElement> Cases() => Root.Value.GetProperty("cases").EnumerateArray().ToList();

    public static TheoryData<int, string> AllCases()
    {
        var data = new TheoryData<int, string>();
        var cases = Cases();
        for (int i = 0; i < cases.Count; i++)
            data.Add(i, cases[i].GetProperty("base").GetString() + " " + cases[i].GetProperty("commits").GetRawText());
        return data;
    }

    /// <summary>The case Java refuses and EW, carrying identifier fields by id, commits: the struct <c>s</c> holding the
    /// identifier field <c>s.k</c> renamed to <c>t</c>.</summary>
    private const string RenameStructHoldingIdentifier = "nested [[{\"op\":\"rename\",\"name\":\"s\",\"to\":\"t\"}]]";

    [Fact]
    public void Vectors_AreFromJava112()
    {
        Assert.StartsWith("1.12", Root.Value.GetProperty("iceberg_version").GetString());
        Assert.Equal(48, Cases().Count);
        Assert.Contains(Cases(), c => c.TryGetProperty("error", out _));
        Assert.Contains(Cases(), c => !c.TryGetProperty("error", out _));
    }

    [Theory]
    [MemberData(nameof(AllCases))]
    public async Task SchemaUpdate_MatchesJava(int index, string label)
    {
        var java = Cases()[index];
        var commits = java.GetProperty("commits");
        if (commits.EnumerateArray().SelectMany(c => c.EnumerateArray())
            .Any(op => op.GetProperty("op").GetString() is "delete" or "rename" && op.GetProperty("name").GetString()!.Contains('.')))
        {
            return; // A nested column named to drop or rename: SchemaUpdate has top-level names only.
        }

        var baseSchema = IcebergJsonSerializer.Deserialize<Schema>(
            Root.Value.GetProperty("bases").GetProperty(java.GetProperty("base").GetString()!).GetRawText());
        var catalog = TestCatalogs.InMemory();
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var table = await catalog.CreateTableAsync(
            new TableIdentifier(Namespace.Of("db"), "t"), baseSchema, properties: TestCatalogs.FormatVersion(3));

        async Task<Table> RunAsync()
        {
            foreach (var commit in commits.EnumerateArray())
            {
                var update = new SchemaUpdate(table.Metadata);
                foreach (var op in commit.EnumerateArray())
                    Apply(update, op);
                table = await catalog.CommitTableAsync(table, update.Apply());
            }
            return table;
        }

        if (label == RenameStructHoldingIdentifier)
        {
            // The intended divergence: Java refuses, EW keeps the identifier field under its struct's new name.
            Assert.StartsWith("IllegalArgumentException: Cannot add field s.k as an identifier field: not found",
                java.GetProperty("error").GetString());
            var renamed = await RunAsync();
            var schema = Current(renamed.Metadata);
            Assert.Equal([5], schema.IdentifierFieldIds!);
            Assert.Equal("t", schema.Fields.Single(f => f.Id == 3).Name);
            return;
        }

        if (java.TryGetProperty("error", out var errorElement))
        {
            string error = errorElement.GetString()!;
            const string prefix = "IllegalArgumentException: ";
            Assert.StartsWith(prefix, error);
            var ex = await Assert.ThrowsAnyAsync<ArgumentException>(RunAsync);
            Assert.Equal(error.Substring(prefix.Length), WithoutParameterName(ex.Message));
            return;
        }

        var result = await RunAsync();
        var current = Current(result.Metadata);
        var expected = IcebergJsonSerializer.Deserialize<Schema>(
            "{\"type\":\"struct\",\"schema-id\":0,\"fields\":" + java.GetProperty("fields").GetRawText() +
            ",\"identifier-field-ids\":" + java.GetProperty("identifier_field_ids").GetRawText() + "}");
        Assert.True(MetadataBuilder.SameSchema(expected, current),
            $"Java: {IcebergJsonSerializer.Serialize(expected)}\nEW:   {IcebergJsonSerializer.Serialize(current)}");
    }

    private static Schema Current(TableMetadata metadata) =>
        metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId);

    private static void Apply(SchemaUpdate update, JsonElement op)
    {
        string? name = op.TryGetProperty("name", out var n) ? n.GetString() : null;
        switch (op.GetProperty("op").GetString())
        {
            case "add":
            {
                var type = IcebergJsonSerializer.Deserialize<IcebergType>(op.GetProperty("type").GetRawText());
                LiteralValue? value = op.TryGetProperty("default", out var d) ? SingleValueJson.Parse(type, d) : (LiteralValue?)null;
                if (op.GetProperty("required").GetBoolean())
                    update.AddRequiredColumn(name!, type, defaultValue: value);
                else
                    update.AddColumn(name!, type, defaultValue: value);
                break;
            }
            case "rename":
                update.RenameColumn(name!, op.GetProperty("to").GetString()!);
                break;
            case "promote":
                update.UpdateColumnType(name!, IcebergJsonSerializer.Deserialize<IcebergType>(op.GetProperty("type").GetRawText()));
                break;
            case "optional":
                update.MakeOptional(name!);
                break;
            case "delete":
                update.DropColumn(name!);
                break;
            case "identifiers":
                update.SetIdentifierFields(op.GetProperty("names").EnumerateArray().Select(e => e.GetString()!).ToArray());
                break;
            case "allow_incompatible":
                update.AllowIncompatibleChanges();
                break;
            default:
                throw new InvalidOperationException($"unknown op {op}");
        }
    }

    /// <summary>An <see cref="ArgumentException"/>'s message without the parameter name .NET appends to it.</summary>
    private static string WithoutParameterName(string message)
    {
        int i = message.IndexOf(" (Parameter '", StringComparison.Ordinal);
        if (i < 0)
            i = message.IndexOf(Environment.NewLine + "Parameter name:", StringComparison.Ordinal);
        return i < 0 ? message : message.Substring(0, i);
    }
}
