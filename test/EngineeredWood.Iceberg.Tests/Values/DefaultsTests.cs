// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Tests.Values;

/// <summary>
/// <para>Field defaults (#1067) against Iceberg Java 1.12 itself. <c>TestData/defaults/DefaultsOracle.java</c> ran each
/// case through Java's metadata parser ("load") or through <c>UpdateSchema</c> commits on an <c>InMemoryCatalog</c>
/// table ("update"), and recorded the fields Java read back or the exception. This replays every case through
/// <see cref="IcebergJsonSerializer"/>, or through <see cref="SchemaUpdate"/> committed via
/// <see cref="TestCatalogs"/>, and requires Java's outcome: the same fields with the same defaults, or a refusal.</para>
/// <para>Java's <c>IllegalArgumentException</c> maps to <see cref="ArgumentException"/>, its
/// <c>IllegalStateException</c> (an invalid schema for the format version) to <see cref="InvalidOperationException"/>.
/// Two divergences are intended: a struct default of <c>{}</c>, which the spec allows and Java cannot represent, loads;
/// and an explicit <c>"initial-default": null</c>, on which Java's parser fails with a NullPointerException, reads as no
/// default.</para>
/// </summary>
public class DefaultsTests
{
    private static readonly Lazy<JsonElement> Root = new(() =>
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "defaults", "defaults-vectors.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return doc.RootElement.Clone();
    });

    private static List<JsonElement> Cases(string op) =>
        Root.Value.GetProperty("cases").EnumerateArray().Where(c => c.GetProperty("op").GetString() == op).ToList();

    private static TheoryData<int, string> Data(string op, string key)
    {
        var data = new TheoryData<int, string>();
        var cases = Cases(op);
        for (int i = 0; i < cases.Count; i++)
            data.Add(i, $"v{cases[i].GetProperty("format_version").GetInt32()} {cases[i].GetProperty(key).GetRawText()}");
        return data;
    }

    public static TheoryData<int, string> LoadCases() => Data("load", "field");
    public static TheoryData<int, string> UpdateCases() => Data("update", "commits");

    [Fact]
    public void TheVectorsCoverEveryType()
    {
        // Regenerate with DefaultsOracle.java if these change.
        Assert.Equal(116, Cases("load").Count);
        Assert.Equal(158, Cases("update").Count);
        Assert.Contains(Cases("update"), c => c.TryGetProperty("error", out _));
        Assert.Contains(Cases("update"), c => !c.TryGetProperty("error", out _));
    }

    private static IcebergType ParseType(string text) =>
        IcebergJsonSerializer.Deserialize<IcebergType>(JsonSerializer.Serialize(text));

    // ── Load ──

    private static string Metadata(int formatVersion, string field) =>
        "{\"format-version\":" + formatVersion + ",\"table-uuid\":\"f2421770-dd06-4eff-b004-b1a4f73a0468\",\"location\":\"file:/t\"," +
        "\"last-sequence-number\":0,\"last-updated-ms\":1,\"last-column-id\":9,\"current-schema-id\":0," +
        "\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,\"fields\":[" + field + "]}],\"default-spec-id\":0," +
        "\"partition-specs\":[{\"spec-id\":0,\"fields\":[]}],\"last-partition-id\":999,\"default-sort-order-id\":0," +
        "\"sort-orders\":[{\"order-id\":0,\"fields\":[]}],\"properties\":{},\"current-snapshot-id\":null" +
        (formatVersion >= 3 ? ",\"next-row-id\":0" : "") + ",\"refs\":{},\"snapshots\":[],\"snapshot-log\":[],\"metadata-log\":[]}";

    [Theory]
    [MemberData(nameof(LoadCases))]
    public void Load_MatchesJava(int index, string label)
    {
        _ = label;
        var java = Cases("load")[index];
        var field = java.GetProperty("field");
        string text = Metadata(java.GetProperty("format_version").GetInt32(), field.GetRawText());
        TableMetadata Load() => IcebergJsonSerializer.Deserialize<TableMetadata>(text);

        bool emptyStructDefault = field.GetProperty("type").ValueKind == JsonValueKind.Object
            && field.GetProperty("type").GetProperty("type").GetString() == "struct"
            && field.GetProperty("type").GetProperty("fields").GetArrayLength() > 0
            && (Default(field, "initial-default") ?? Default(field, "write-default")) is { ValueKind: JsonValueKind.Object } d
            && !d.EnumerateObject().Any();
        bool explicitNull = Default(field, "initial-default") is { ValueKind: JsonValueKind.Null };

        if (java.TryGetProperty("error", out var error) && !emptyStructDefault && !explicitNull)
        {
            var ex = Assert.ThrowsAny<Exception>(Load);
            Assert.True(ex is InvalidDataException || ex.InnerException is InvalidDataException, $"{ex.GetType()}: {ex.Message} (Java: {error})");
            return;
        }

        var schema = Load().Schemas.Single();
        if (emptyStructDefault || explicitNull)
        {
            // The intended divergences: EW loads the field and keeps the default as it was written.
            var loaded = schema.Fields.Single();
            static string? Text(JsonElement? e) => e is { ValueKind: not JsonValueKind.Null } v ? v.GetRawText() : null;
            Assert.Equal(Text(Default(field, "initial-default")), Text(loaded.InitialDefault));
            Assert.Equal(Text(Default(field, "write-default")), Text(loaded.WriteDefault));
            return;
        }

        AssertSameFields(java.GetProperty("fields"), schema.Fields);
    }

    private static JsonElement? Default(JsonElement field, string which) =>
        field.TryGetProperty(which, out var value) ? value : null;

    /// <summary>
    /// Creating a table checks its schema as adding one does in Java (<c>newTableMetadata</c> goes through
    /// <c>Builder.addSchema</c>): before v3 the v3 types and a non-null <c>initial-default</c> are refused, and a
    /// default that is not a value of its type is refused in any version.
    /// </summary>
    [Fact]
    public void Create_ChecksTheSchemaAgainstTheFormatVersion()
    {
        using var five = JsonDocument.Parse("5");
        using var text = JsonDocument.Parse("\"x\"");
        var nanos = new Schema(0, [new NestedField(1, "t", IcebergType.TimestampNs, false)]);
        var initial = new Schema(0, [new NestedField(1, "i", IcebergType.Int, false, InitialDefault: five.RootElement.Clone())]);
        var write = new Schema(0, [new NestedField(1, "i", IcebergType.Int, false, WriteDefault: five.RootElement.Clone())]);
        var invalid = new Schema(0, [new NestedField(1, "i", IcebergType.Int, false, WriteDefault: text.RootElement.Clone())]);

        foreach (int v in new[] { 1, 2 })
        {
            Assert.Equal($"Invalid schema for v{v}:\n- Invalid type for t: timestamp_ns is not supported until v3",
                Assert.Throws<InvalidOperationException>(() => TableMetadata.Create(nanos, formatVersion: v)).Message);
            Assert.Equal($"Invalid schema for v{v}:\n- Invalid initial default for i: non-null default (5) is not supported until v3",
                Assert.Throws<InvalidOperationException>(() => TableMetadata.Create(initial, formatVersion: v)).Message);
            Assert.Equal(v, TableMetadata.Create(write, formatVersion: v).FormatVersion);
        }

        Assert.Equal(3, TableMetadata.Create(nanos, formatVersion: 3).FormatVersion);
        Assert.Equal(3, TableMetadata.Create(initial, formatVersion: 3).FormatVersion);
        Assert.Throws<InvalidDataException>(() => TableMetadata.Create(invalid, formatVersion: 3));
    }

    /// <summary>
    /// A column added with a type whose fields carry defaults of their own: a default that is not a value of its
    /// field's type is refused when the update is applied, so it never reaches a committed table (which would then not
    /// load). Java cannot even build such a field.
    /// </summary>
    [Fact]
    public void AnAddedStructWithAnInvalidNestedDefault_IsRefused()
    {
        using var text = JsonDocument.Parse("\"x\"");
        using var five = JsonDocument.Parse("5");
        var md = TableMetadata.Create(new Schema(0, [new NestedField(1, "id", IcebergType.Int, true)]), formatVersion: 3);
        StructType Struct(JsonElement d) => new([new NestedField(3, "a", IcebergType.Int, false, WriteDefault: d)]);

        var ex = Assert.Throws<ArgumentException>(() =>
            new SchemaUpdate(md).AddColumn("s", Struct(text.RootElement.Clone())).Apply());
        Assert.Contains("write-default", ex.Message);
        var applied = new SchemaUpdate(md).AddColumn("s", Struct(five.RootElement.Clone())).Apply();
        Assert.Equal("5", ((StructType)applied.Schemas[^1].Fields[1].Type).Fields[0].WriteDefault!.Value.GetRawText());
    }

    /// <summary>
    /// Promoting a column to its own type changes nothing, so its defaults are kept as written: a date default
    /// outside .NET's years, which a table may carry (Java writes them), must not be reparsed.
    /// </summary>
    [Fact]
    public void ASameTypePromotion_KeepsADefaultOutsideDotNetsYears()
    {
        var md = IcebergJsonSerializer.Deserialize<TableMetadata>(Metadata(3,
            "{\"id\":1,\"name\":\"d\",\"required\":false,\"type\":\"date\",\"initial-default\":\"+10000-01-01\",\"write-default\":\"-0001-01-01\"}"));
        var applied = new SchemaUpdate(md).UpdateColumnType("d", IcebergType.Date).Apply();
        var field = applied.Schemas.Single(s => s.SchemaId == applied.CurrentSchemaId).Fields.Single();
        Assert.Equal(("\"+10000-01-01\"", "\"-0001-01-01\""), (field.InitialDefault!.Value.GetRawText(), field.WriteDefault!.Value.GetRawText()));
    }

    // ── Update ──

    [Theory]
    [MemberData(nameof(UpdateCases))]
    public async Task Update_MatchesJava(int index, string label)
    {
        _ = label;
        var java = Cases("update")[index];
        int formatVersion = java.GetProperty("format_version").GetInt32();
        var baseSchema = IcebergJsonSerializer.Deserialize<Schema>(Root.Value.GetProperty("base_schema").GetRawText());

        var catalog = TestCatalogs.InMemory();
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var id = new TableIdentifier(Namespace.Of("db"), "t");
        var table = await catalog.CreateTableAsync(id, baseSchema, properties: TestCatalogs.FormatVersion(formatVersion));

        async Task<Table> RunAsync()
        {
            foreach (var commit in java.GetProperty("commits").EnumerateArray())
            {
                var update = new SchemaUpdate(table.Metadata);
                foreach (var op in commit.EnumerateArray())
                    Apply(update, op, table.Metadata);
                table = await catalog.CommitTableAsync(table, update.Apply());
            }
            return table;
        }

        if (java.TryGetProperty("error", out var errorElement))
        {
            string error = errorElement.GetString()!;
            var ex = await Assert.ThrowsAnyAsync<Exception>(RunAsync);
            if (error.StartsWith("IllegalStateException: "))
            {
                Assert.IsType<InvalidOperationException>(ex);
                // Java prints its own form of the value; the first line, and which field and what, are the same.
                string javaMessage = error.Substring("IllegalStateException: ".Length);
                Assert.StartsWith(javaMessage.Split('\n')[0], ex.Message);
                Assert.Equal(javaMessage.Split('\n')[1].Split('(')[0], ex.Message.Split('\n')[1].Split('(')[0]);
            }
            else if (!error.StartsWith("IllegalArgumentException: "))
            {
                // Java fails some casts from inside its literals ("AboveMax has no value"); EW refuses the argument.
                Assert.IsAssignableFrom<ArgumentException>(ex);
            }
            else
            {
                Assert.IsAssignableFrom<ArgumentException>(ex);
                string javaMessage = error.Substring("IllegalArgumentException: ".Length);
                if (javaMessage.StartsWith("Invalid default value for "))
                    Assert.EndsWith("(must be null)", WithoutParameterName(ex.Message));
                else
                    Assert.Equal(javaMessage, WithoutParameterName(ex.Message));
            }
            return;
        }

        var result = await RunAsync();
        Assert.Equal(java.GetProperty("last_column_id").GetInt32(), result.Metadata.LastColumnId);
        var current = result.Metadata.Schemas.Single(s => s.SchemaId == result.Metadata.CurrentSchemaId);
        AssertSameFields(java.GetProperty("fields"), current.Fields);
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

    private static void Apply(SchemaUpdate update, JsonElement op, TableMetadata metadata)
    {
        string? name = op.TryGetProperty("name", out var n) ? n.GetString() : null;
        switch (op.GetProperty("op").GetString())
        {
            case "add":
            {
                // A nested type is given as its JSON, with ids SchemaUpdate must replace (they collide on purpose).
                var typeJson = op.GetProperty("type");
                var type = typeJson.ValueKind == JsonValueKind.String ? ParseType(typeJson.GetString()!) : ParseTypeJson(typeJson);
                LiteralValue? value = op.TryGetProperty("default", out var d) ? SingleValueJson.Parse(type, d) : (LiteralValue?)null;
                if (op.GetProperty("required").GetBoolean())
                    update.AddRequiredColumn(name!, type, defaultValue: value);
                else
                    update.AddColumn(name!, type, defaultValue: value);
                break;
            }
            case "update_default":
            {
                var d = op.GetProperty("default");
                // As the oracle does: a literal of the type "as" names, else of the column's type, an int for a column
                // that does not exist, and a bare number for a nested column (which takes no default).
                var type = op.TryGetProperty("as", out var asType) ? ParseType(asType.GetString()!)
                    : metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId).Fields
                        .FirstOrDefault(f => f.Name == name)?.Type ?? IcebergType.Int;
                LiteralValue? value = d.ValueKind == JsonValueKind.Null ? (LiteralValue?)null
                    : type is NestedType ? LiteralValue.Of(d.GetInt32())
                    : SingleValueJson.Parse(type, d);
                update.UpdateColumnDefault(name!, value);
                break;
            }
            case "promote":
                update.UpdateColumnType(name!, ParseType(op.GetProperty("type").GetString()!));
                break;
            case "rename":
                update.RenameColumn(name!, op.GetProperty("to").GetString()!);
                break;
            case "optional":
                update.MakeOptional(name!);
                break;
            case "delete":
                update.DropColumn(name!);
                break;
            case "allow_incompatible":
                update.AllowIncompatibleChanges();
                break;
            default:
                throw new InvalidOperationException($"unknown op {op}");
        }
    }

    /// <summary>
    /// The fields Java read back, field by field: id, name, requiredness, type, and each default as the value it
    /// means (Java writes binary as upper-case hex and EW keeps the text it was given, so the texts may differ).
    /// </summary>
    private static void AssertSameFields(JsonElement javaFields, IReadOnlyList<NestedField> fields)
    {
        var java = javaFields.EnumerateArray().ToList();
        Assert.Equal(java.Count, fields.Count);
        for (int i = 0; i < java.Count; i++)
        {
            var j = java[i];
            var f = fields[i];
            Assert.Equal(j.GetProperty("id").GetInt32(), f.Id);
            Assert.Equal(j.GetProperty("name").GetString(), f.Name);
            Assert.Equal(j.GetProperty("required").GetBoolean(), f.IsRequired);
            Assert.Equal(j.TryGetProperty("doc", out var doc) ? doc.GetString() : null, f.Doc);
            AssertSameType(j.GetProperty("type"), f.Type);
            AssertSameDefault(f.Type, Default(j, "initial-default"), f.InitialDefault, $"{f.Name} initial-default");
            AssertSameDefault(f.Type, Default(j, "write-default"), f.WriteDefault, $"{f.Name} write-default");
        }
    }

    /// <summary>A type as Java wrote it, ids included at any depth: a struct's fields, a list's element, a map's key and
    /// value.</summary>
    private static void AssertSameType(JsonElement java, IcebergType ours)
    {
        if (java.ValueKind == JsonValueKind.String)
        {
            Assert.Equal(ParseTypeJson(java), ours);
            return;
        }

        switch (java.GetProperty("type").GetString())
        {
            case "struct":
                AssertSameFields(java.GetProperty("fields"), Assert.IsType<StructType>(ours).Fields);
                break;
            case "list":
                var list = Assert.IsType<ListType>(ours);
                Assert.Equal((java.GetProperty("element-id").GetInt32(), java.GetProperty("element-required").GetBoolean()),
                    (list.ElementId, list.ElementRequired));
                AssertSameType(java.GetProperty("element"), list.ElementType);
                break;
            default:
                var map = Assert.IsType<MapType>(ours);
                Assert.Equal((java.GetProperty("key-id").GetInt32(), java.GetProperty("value-id").GetInt32(),
                    java.GetProperty("value-required").GetBoolean()), (map.KeyId, map.ValueId, map.ValueRequired));
                AssertSameType(java.GetProperty("key"), map.KeyType);
                AssertSameType(java.GetProperty("value"), map.ValueType);
                break;
        }
    }

    private static IcebergType ParseTypeJson(JsonElement type) => IcebergJsonSerializer.Deserialize<IcebergType>(type.GetRawText());

    private static bool IsInDotNetRange(IcebergType type, JsonElement value)
    {
        try
        {
            SingleValueJson.Parse(type, value);
            return true;
        }
        catch (NotSupportedException)
        {
            return false;
        }
    }

    private static void AssertSameDefault(IcebergType type, JsonElement? java, JsonElement? ours, string what)
    {
        bool javaHas = java is { ValueKind: not JsonValueKind.Null };
        bool oursHas = ours is { ValueKind: not JsonValueKind.Null };
        Assert.True(javaHas == oursHas, $"{what}: Java {java?.GetRawText() ?? "none"}, EW {ours?.GetRawText() ?? "none"}");
        if (!javaHas)
            return;
        // A date or timestamp outside .NET's years has no LiteralValue; its text is compared below.
        if (type is not (DateType or TimestampType or TimestamptzType) || IsInDotNetRange(type, java!.Value))
            Assert.True(
                SingleValueJson.Parse(type, java!.Value).Equals(SingleValueJson.Parse(type, ours!.Value)),
                $"{what}: Java {java.Value.GetRawText()}, EW {ours!.Value.GetRawText()}");
        // EW writes what Java writes, but binary as lower-case hex (as the spec's example does).
        Assert.Equal(java.Value.GetRawText().ToLowerInvariant(), ours.Value.GetRawText().ToLowerInvariant());
    }
}
