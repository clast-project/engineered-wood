// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg.Tests;

public class V3TypeTests
{
    [Theory]
    [InlineData("unknown")]
    [InlineData("variant")]
    public void V3PrimitiveType_RoundTrips(string typeString)
    {
        var json = $"\"{typeString}\"";
        var type = IcebergJsonSerializer.Deserialize<IcebergType>(json);
        var serialized = IcebergJsonSerializer.Serialize(type);
        Assert.Equal(json, serialized);
    }

    [Fact]
    public void GeometryType_RoundTrips()
    {
        var type = IcebergType.Geometry("OGC:CRS84");
        var json = IcebergJsonSerializer.Serialize(type);
        Assert.Equal("\"geometry(OGC:CRS84)\"", json);

        var deserialized = IcebergJsonSerializer.Deserialize<IcebergType>(json);
        Assert.IsType<GeometryType>(deserialized);
        Assert.Equal("OGC:CRS84", ((GeometryType)deserialized).Crs);
    }

    [Fact]
    public void GeographyType_RoundTrips()
    {
        var type = IcebergType.Geography("OGC:CRS84", "spherical");
        var json = IcebergJsonSerializer.Serialize(type);
        Assert.Equal("\"geography(OGC:CRS84, spherical)\"", json);

        var deserialized = IcebergJsonSerializer.Deserialize<IcebergType>(json);
        Assert.IsType<GeographyType>(deserialized);
        var geo = (GeographyType)deserialized;
        Assert.Equal("OGC:CRS84", geo.Crs);
        Assert.Equal("spherical", geo.Algorithm);
    }

    [Fact]
    public void UnknownType_Singleton()
    {
        Assert.IsType<UnknownType>(IcebergType.Unknown);
        var a = IcebergJsonSerializer.Deserialize<IcebergType>("\"unknown\"");
        var b = IcebergJsonSerializer.Deserialize<IcebergType>("\"unknown\"");
        Assert.Same(a, b);
    }

    [Fact]
    public void VariantType_Singleton()
    {
        Assert.IsType<VariantType>(IcebergType.Variant);
    }
}

public class V3DefaultValueTests
{
    [Fact]
    public void NestedField_WithDefaults_RoundTrips()
    {
        var json = """
            {
                "id": 1,
                "name": "status",
                "required": false,
                "type": "string",
                "initial-default": "active",
                "write-default": "active"
            }
            """;

        var field = IcebergJsonSerializer.Deserialize<NestedField>(json);
        Assert.Equal("active", field.InitialDefault?.GetString());
        Assert.Equal("active", field.WriteDefault?.GetString());

        var serialized = IcebergJsonSerializer.Serialize(field);
        var roundTripped = IcebergJsonSerializer.Deserialize<NestedField>(serialized);
        Assert.Equal("active", roundTripped.InitialDefault?.GetString());
    }

    [Fact]
    public void NestedField_WithNumericDefault_RoundTrips()
    {
        var json = """
            {
                "id": 1,
                "name": "count",
                "required": false,
                "type": "int",
                "initial-default": 0,
                "write-default": 0
            }
            """;

        var field = IcebergJsonSerializer.Deserialize<NestedField>(json);
        Assert.Equal(0, field.InitialDefault?.GetInt32());
    }

    [Fact]
    public void NestedField_WithoutDefaults_OmitsInJson()
    {
        var field = new NestedField(1, "id", IcebergType.Long, true);
        var json = IcebergJsonSerializer.Serialize(field);

        using var doc = JsonDocument.Parse(json);
        Assert.False(doc.RootElement.TryGetProperty("initial-default", out _));
        Assert.False(doc.RootElement.TryGetProperty("write-default", out _));
    }
}

public class V3SchemaEvolutionTests
{
    // The spec lets a reader widen unknown to any type and date to a timestamp, but Iceberg Java 1.12's UpdateSchema
    // does not make those changes (TypeUtil.isPromotionAllowed), in v3 either: TestData/defaults/DefaultsOracle.java
    // records them as "Cannot change column type". SchemaUpdate refuses them the same way.

    [Theory]
    [InlineData("unknown", "string")]
    [InlineData("unknown", "variant")]
    [InlineData("date", "timestamp")]
    [InlineData("date", "timestamp_ns")]
    public void PromotionsJavaRefuses_AreRefused(string from, string to)
    {
        static IcebergType Parse(string name) => name switch
        {
            "unknown" => IcebergType.Unknown,
            "string" => IcebergType.String,
            "variant" => IcebergType.Variant,
            "date" => IcebergType.Date,
            "timestamp" => IcebergType.Timestamp,
            _ => IcebergType.TimestampNs,
        };
        var schema = new Schema(0, [new NestedField(1, "c", Parse(from), false)]);
        var metadata = TableMetadata.Create(schema, location: "/test", formatVersion: 3);

        var ex = Assert.Throws<ArgumentException>(() => new SchemaUpdate(metadata).UpdateColumnType("c", Parse(to)).Apply());
        Assert.Equal($"Cannot change column type: c: {from} -> {to}", ex.Message);
    }
}
