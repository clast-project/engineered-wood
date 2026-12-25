// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Table;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;

/// <summary>#1270: column defaults of an IcebergCompatV3 table are <c>write-default</c>s of its Iceberg schema.</summary>
public sealed partial class IcebergConversionTests
{
    /// <summary>Commits the change Spark's <c>ALTER COLUMN ... SET DEFAULT</c> makes, or DROP DEFAULT for null; and the
    /// widening of the column from an integer to <paramref name="widenTo"/>, when given.</summary>
    private static async Task SetDefaultAsync(DeltaTable table, string column, string? text, string? widenTo = null)
    {
        var metadata = table.CurrentSnapshot.Metadata;
        var fields = table.CurrentSnapshot.Schema.Fields.Select(f =>
        {
            if (f.Name != column)
                return f;
            var entries = f.Metadata!.ToDictionary(p => p.Key, p => p.Value);
            entries.Remove(Delta.IcebergCompat.CurrentDefaultKey);
            if (text is not null)
                entries[Delta.IcebergCompat.CurrentDefaultKey] = text;
            if (widenTo is not null)
            {
                entries[Delta.TypeWidening.TypeChangesKey] = Delta.TypeWidening.SerializeTypeChanges(
                    [new Delta.TypeChange { FromType = "integer", ToType = widenTo }]);
            }
            var type = widenTo is null ? f.Type : new Delta.PrimitiveType { TypeName = widenTo };
            return new Delta.StructField { Name = f.Name, Type = type, Nullable = f.Nullable, Metadata = entries };
        }).ToList();
        await table.CommitDataFilesAsync(System.Array.Empty<WrittenDataFile>(), extraActions:
            [metadata with { SchemaString = Delta.DeltaSchemaSerializer.Serialize(new Delta.StructType { Fields = fields }) }]);
    }

    private static Ice.NestedField CurrentField(Ice.TableMetadata metadata, string name) =>
        metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId).Fields.Single(f => f.Name == name);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADefaultSetChangedAndDropped_IsTheWriteDefault_AndOldRowsStayNull(bool replayed)
    {
        var (converter, _) = Replaying();
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
        {
            await table.WriteAsync([Ids(0, 3)]);
            await table.AddColumnAsync(new Apache.Arrow.Field("extra", Int64Type.Default, true));
            int schemas = (await IcebergAsync()).Metadata.Schemas.Count;

            converter.On = !replayed;
            await SetDefaultAsync(table, "extra", "7");
            if (!replayed)
                Assert.Equal("7", CurrentField((await IcebergAsync()).Metadata, "extra").WriteDefault!.Value.GetRawText());
            await SetDefaultAsync(table, "extra", "8L");
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([Ids(10, 2)]);

            await AssertConvertedV3Async(table, failures); // Rows without the column read as null, not as the default.
            var metadata = (await IcebergAsync()).Metadata;
            Assert.Equal("8", CurrentField(metadata, "extra").WriteDefault!.Value.GetRawText());
            Assert.Null(CurrentField(metadata, "extra").InitialDefault);
            Assert.Equal(schemas + 2, metadata.Schemas.Count); // One per default, and none for the write after them.

            // Dropped, the schema is the one before any default, whose id comes back.
            await SetDefaultAsync(table, "extra", null);
            await AssertConvertedV3Async(table, failures);
            metadata = (await IcebergAsync()).Metadata;
            Assert.Null(CurrentField(metadata, "extra").WriteDefault);
            Assert.Equal(schemas + 2, metadata.Schemas.Count);
        }
    }

    /// <summary>The new default is no value of the type the column had in an earlier schema, which the conversion compares
    /// the new schema with (#1282 review).</summary>
    [Fact]
    public async Task ADefaultPastTheOldType_AfterAWidening_Converts()
    {
        var configuration = UniForm(Delta.IcebergCompat.EnableV3Key);
        configuration[Delta.TypeWidening.EnableKey] = "true";
        var (table, failures) = await CreateAsync(configuration: configuration);
        await using (table)
        {
            await table.AddColumnAsync(new Apache.Arrow.Field("extra", Int32Type.Default, true));
            await SetDefaultAsync(table, "extra", "1");
            await SetDefaultAsync(table, "extra", "1", widenTo: "long");
            await SetDefaultAsync(table, "extra", "2147483648");

            await AssertConvertedV3Async(table, failures);
            var field = CurrentField((await IcebergAsync()).Metadata, "extra");
            Assert.Equal(Ice.IcebergType.Long, field.Type);
            Assert.Equal("2147483648", field.WriteDefault!.Value.GetRawText());
        }
    }
}
