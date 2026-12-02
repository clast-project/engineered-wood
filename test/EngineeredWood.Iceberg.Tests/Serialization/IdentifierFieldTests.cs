// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg.Tests.Serialization;

/// <summary>
/// Identifier fields are checked wherever a schema enters, as Iceberg Java's <c>Schema</c> constructor checks them: a
/// metadata file is refused (Java 1.12's <c>TableMetadataParser</c> refuses it, whichever schema holds the bad field,
/// with "Cannot add field cat as an identifier field: not a required field"), and so are <c>TableMetadata.Create</c>
/// and <c>SchemaUpdate</c>. The rules themselves are checked against Java's parser in <c>TableCommitOracleTests</c>.
/// </summary>
public class IdentifierFieldTests
{
    private const string Message = "Cannot add field cat as an identifier field: not a required field";

    private static readonly Schema Valid = new(0, [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(2, "cat", IcebergType.String, false),
    ]);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Load_RefusesAnInvalidIdentifierField_InAnySchema(bool current)
    {
        var md = TableMetadata.Create(Valid, location: "file:/t");
        var bad = Valid with { SchemaId = 1, IdentifierFieldIds = [2] };
        var good = Valid with { SchemaId = 1 };
        // Built with `with`, which runs no check, then written and read back as a metadata file would be.
        md = md with { Schemas = [Valid, current ? bad : good], CurrentSchemaId = 1 };
        var json = JsonNode.Parse(IcebergJsonSerializer.Serialize(md))!.AsObject();
        if (!current)
            json["schemas"]![0]!["identifier-field-ids"] = new JsonArray(2);

        var ex = Assert.Throws<InvalidDataException>(() => IcebergJsonSerializer.Deserialize<TableMetadata>(json.ToJsonString()));
        Assert.Equal(Message, ex.Message);
    }

    [Fact]
    public void Load_RefusesADuplicateFieldId()
    {
        var md = TableMetadata.Create(Valid, location: "file:/t");
        var json = JsonNode.Parse(IcebergJsonSerializer.Serialize(md))!.AsObject();
        json["schemas"]![0]!["fields"]![1]!["id"] = 1;

        var ex = Assert.Throws<InvalidDataException>(() => IcebergJsonSerializer.Deserialize<TableMetadata>(json.ToJsonString()));
        Assert.Equal("Multiple entries with same key: 1=cat and 1=id", ex.Message);
    }

    /// <summary>
    /// a(1){b(2){z(3)}}, c(2){d(1){w(4)}} with identifier field 3. Indexing each id by its last field, the walk up from
    /// z goes 2 (c), 1 (d), 2 (c), ... and never ends; Java 1.12 indexes this way and hangs on such a schema. Each id's
    /// first field ends the walk at a, and the duplicate is then refused.
    /// </summary>
    [Fact]
    public void Validate_EndsOnAParentCycle_FromRepeatedIds()
    {
        static NestedField Struct(int id, string name, NestedField child) => new(id, name, new StructType([child]), true);
        var schema = new Schema(0, [
            Struct(1, "a", Struct(2, "b", new NestedField(3, "z", IcebergType.Long, true))),
            Struct(2, "c", Struct(1, "d", new NestedField(4, "w", IcebergType.Long, true))),
        ]) { IdentifierFieldIds = [3] };

        var task = Task.Run(() => Assert.Throws<ArgumentException>(() => TableMetadata.Create(schema, location: "file:/t")));
        Assert.True(task.Wait(TimeSpan.FromSeconds(30)), "the identifier-field walk did not end");
        Assert.Equal("Multiple entries with same key: 2=c and 2=a.b", task.Result.Message);
    }

    [Fact]
    public void Create_RefusesAnInvalidIdentifierField()
    {
        var ex = Assert.Throws<ArgumentException>(() =>
            TableMetadata.Create(Valid with { IdentifierFieldIds = [2] }, location: "file:/t"));
        Assert.Equal(Message, ex.Message);
    }

    [Fact]
    public void SchemaUpdate_RefusesAnInvalidIdentifierField_AndTakesAValidOne()
    {
        var md = TableMetadata.Create(Valid, location: "file:/t");
        var ex = Assert.Throws<ArgumentException>(() => new SchemaUpdate(md).SetIdentifierFields("cat").Apply());
        Assert.Equal(Message, ex.Message);

        var updated = new SchemaUpdate(md).SetIdentifierFields("id").Apply();
        Assert.Equal([1], updated.Schemas.Single(s => s.SchemaId == updated.CurrentSchemaId).IdentifierFieldIds!);
    }
}
