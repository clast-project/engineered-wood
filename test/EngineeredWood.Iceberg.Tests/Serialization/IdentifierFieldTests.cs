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
