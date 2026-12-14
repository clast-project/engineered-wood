// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;

namespace EngineeredWood.Iceberg.Tests;

/// <summary>
/// A table's identifier fields through <see cref="SchemaUpdate"/> commits (#1086). As in Iceberg Java 1.12's
/// <c>SchemaUpdate</c>, a change that does not call <see cref="SchemaUpdate.SetIdentifierFields"/> keeps them, and an
/// identifier column cannot be dropped unless the same update sets identifier fields without it.
/// <c>IdentifierFieldsOracleTests</c> replays Java's own outcomes.
/// </summary>
public class IdentifierFieldEvolutionTests
{
    private static readonly Schema Base = new(0,
    [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(2, "x", IcebergType.Int, false),
        new NestedField(3, "s", new StructType(
        [
            new NestedField(5, "k", IcebergType.Int, true),
            new NestedField(6, "v", IcebergType.String, false),
        ]), true),
        new NestedField(4, "i", IcebergType.Int, true),
    ]);

    private static async Task<(ValidatingCatalog Catalog, Table Table)> CreateAsync(params int[] identifierFieldIds)
    {
        var catalog = TestCatalogs.InMemory();
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var table = await catalog.CreateTableAsync(
            new TableIdentifier(Namespace.Of("db"), "t"), Base with { IdentifierFieldIds = identifierFieldIds },
            properties: TestCatalogs.FormatVersion(3));
        return (catalog, table);
    }

    private static async Task<Schema> CommitAsync(ValidatingCatalog catalog, Table table, Func<SchemaUpdate, SchemaUpdate> change)
    {
        var committed = await catalog.CommitTableAsync(table, change(new SchemaUpdate(table.Metadata)).Apply());
        return Current(committed.Metadata);
    }

    private static Schema Current(TableMetadata metadata) =>
        metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId);

    // ── Carried forward ──

    [Fact]
    public async Task AddingAnOptionalColumn_KeepsIdentifierFields()
    {
        var (catalog, table) = await CreateAsync(1);
        var schema = await CommitAsync(catalog, table, u => u.AddColumn("y", IcebergType.Int));
        Assert.Equal([1], schema.IdentifierFieldIds!);
        Assert.Contains(schema.Fields, f => f.Name == "y");
    }

    [Fact]
    public async Task RenamingTheIdentifierColumn_KeepsItsId()
    {
        var (catalog, table) = await CreateAsync(1);
        var schema = await CommitAsync(catalog, table, u => u.RenameColumn("id", "key"));
        Assert.Equal([1], schema.IdentifierFieldIds!);
        Assert.Equal("key", schema.Fields.Single(f => f.Id == 1).Name);
    }

    [Fact]
    public async Task RenamingAnotherColumn_KeepsIdentifierFields()
    {
        var (catalog, table) = await CreateAsync(1);
        var schema = await CommitAsync(catalog, table, u => u.RenameColumn("x", "y"));
        Assert.Equal([1], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task WideningTheIdentifierColumn_KeepsIt()
    {
        var (catalog, table) = await CreateAsync(1, 4);
        var schema = await CommitAsync(catalog, table, u => u.UpdateColumnType("i", IcebergType.Long));
        Assert.Equal([1, 4], schema.IdentifierFieldIds!.OrderBy(id => id));
        Assert.Equal(IcebergType.Long, schema.Fields.Single(f => f.Id == 4).Type);
    }

    [Fact]
    public async Task ANestedIdentifierField_IsKept()
    {
        var (catalog, table) = await CreateAsync(5);
        var schema = await CommitAsync(catalog, table, u => u.AddColumn("y", IcebergType.Int).DropColumn("x"));
        Assert.Equal([5], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task IdentifierFields_SurviveSeveralCommits()
    {
        var (catalog, table) = await CreateAsync(1);
        table = await catalog.CommitTableAsync(table, new SchemaUpdate(table.Metadata).AddColumn("y", IcebergType.Int).Apply());
        table = await catalog.CommitTableAsync(table, new SchemaUpdate(table.Metadata).RenameColumn("id", "key").Apply());
        var schema = await CommitAsync(catalog, table, u => u.UpdateColumnType("i", IcebergType.Long));
        Assert.Equal([1], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task ATableWithoutIdentifierFields_GetsNone()
    {
        var (catalog, table) = await CreateAsync();
        var schema = await CommitAsync(catalog, table, u => u.AddColumn("y", IcebergType.Int));
        Assert.True(schema.IdentifierFieldIds is null or { Count: 0 });
    }

    // ── Dropping an identifier column ──

    [Fact]
    public async Task DroppingTheIdentifierColumn_IsRefused()
    {
        var (_, table) = await CreateAsync(1);
        var ex = Assert.Throws<ArgumentException>(() => new SchemaUpdate(table.Metadata).DropColumn("id").Apply());
        Assert.StartsWith(
            "Cannot delete identifier field 1: id: required long. To force deletion, also call setIdentifierFields to update identifier fields.",
            ex.Message);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DroppingTheIdentifierColumn_WithSetIdentifierFields_IsAllowed(bool setFirst)
    {
        var (catalog, table) = await CreateAsync(1);
        var schema = await CommitAsync(catalog, table, u => setFirst
            ? u.SetIdentifierFields("i").DropColumn("id")
            : u.DropColumn("id").SetIdentifierFields("i"));
        Assert.Equal([4], schema.IdentifierFieldIds!);
        Assert.DoesNotContain(schema.Fields, f => f.Id == 1);
    }

    [Fact]
    public async Task DroppingTheIdentifierColumn_WithNoIdentifierFieldsLeft_IsAllowed()
    {
        var (catalog, table) = await CreateAsync(1);
        var schema = await CommitAsync(catalog, table, u => u.DropColumn("id").SetIdentifierFields());
        Assert.Empty(schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task DroppingAStructThatHoldsAnIdentifierField_IsRefused()
    {
        var (catalog, table) = await CreateAsync(5);
        var ex = Assert.Throws<ArgumentException>(() => new SchemaUpdate(table.Metadata).DropColumn("s").Apply());
        Assert.StartsWith(
            "Cannot delete field 3: s: required struct<5: k: required int, 6: v: optional string> as it will delete " +
            "nested identifier field 5: k: required int",
            ex.Message);

        var schema = await CommitAsync(catalog, table, u => u.DropColumn("s").SetIdentifierFields("id"));
        Assert.Equal([1], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task DroppingAnotherColumn_IsAllowed()
    {
        var (catalog, table) = await CreateAsync(1);
        var schema = await CommitAsync(catalog, table, u => u.DropColumn("x"));
        Assert.Equal([1], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task DroppingAndReAddingTheIdentifierColumn_IsRefused_EvenWhenNamedAgain()
    {
        // As in Java: the names are checked against the table's schema, where "id" is the field this update drops.
        var (_, table) = await CreateAsync(1);
        var ex = Assert.Throws<ArgumentException>(() => new SchemaUpdate(table.Metadata)
            .DropColumn("id").AddRequiredColumn("id", IcebergType.Long, defaultValue: EngineeredWood.Expressions.LiteralValue.Of(7L))
            .SetIdentifierFields("id").Apply());
        Assert.StartsWith("Cannot delete identifier field 1: id: required long.", ex.Message);
    }

    // ── Renames and SetIdentifierFields ──

    [Fact]
    public async Task RenamingAStructThatHoldsAnIdentifierField_KeepsIt()
    {
        // Java refuses this rename (it carries the field as "s.k"); EW carries it by id (decision on #1086).
        var (catalog, table) = await CreateAsync(5);
        var schema = await CommitAsync(catalog, table, u => u.RenameColumn("s", "t"));
        Assert.Equal([5], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task SetIdentifierFields_TakesANestedFieldsFullName()
    {
        var (catalog, table) = await CreateAsync();
        var schema = await CommitAsync(catalog, table, u => u.SetIdentifierFields("id", "s.k"));
        Assert.Equal([1, 5], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task SetIdentifierFields_NamesAFieldOnce()
    {
        // Java keeps the names as a set.
        var (catalog, table) = await CreateAsync();
        var schema = await CommitAsync(catalog, table, u => u.SetIdentifierFields("id", "id"));
        Assert.Equal([1], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task ANamedField_FollowsALaterRename()
    {
        var (catalog, table) = await CreateAsync(1);
        var schema = await CommitAsync(catalog, table, u => u.SetIdentifierFields("i").RenameColumn("i", "j"));
        Assert.Equal([4], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task ANamedField_IsResolvedInTheNewSchema()
    {
        var (catalog, table) = await CreateAsync(1);
        var schema = await CommitAsync(catalog, table, u => u.RenameColumn("id", "key").SetIdentifierFields("key"));
        Assert.Equal([1], schema.IdentifierFieldIds!);

        var ex = Assert.Throws<ArgumentException>(() =>
            new SchemaUpdate(table.Metadata).RenameColumn("id", "key").SetIdentifierFields("id").Apply());
        Assert.StartsWith(
            "Cannot add field id as an identifier field: not found in current schema or added columns", ex.Message);
    }

    // ── A full name two fields share ──

    /// <summary>A top-level column named "s.k" beside struct s's field k: both full names are "s.k". EW allows such a
    /// schema (#771); Java refuses it ("Invalid schema: multiple fields for name s.k").</summary>
    private static async Task<(ValidatingCatalog Catalog, Table Table)> CreateCollidingAsync(bool structFirst, params int[] identifierFieldIds)
    {
        var dotted = new NestedField(1, "s.k", IcebergType.Int, true);
        var s = new NestedField(2, "s", new StructType([new NestedField(3, "k", IcebergType.Int, true)]), true);
        var catalog = TestCatalogs.InMemory();
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var table = await catalog.CreateTableAsync(
            new TableIdentifier(Namespace.Of("db"), "t"),
            new Schema(0, structFirst ? [s, dotted] : [dotted, s], identifierFieldIds),
            properties: TestCatalogs.FormatVersion(3));
        return (catalog, table);
    }

    [Theory]
    [InlineData(true, "fields 3 and 1")]
    [InlineData(false, "fields 1 and 3")]
    public async Task SetIdentifierFields_RefusesANameTwoFieldsShare(bool structFirst, string fields)
    {
        var (_, table) = await CreateCollidingAsync(structFirst);
        var ex = Assert.Throws<ArgumentException>(() => new SchemaUpdate(table.Metadata).SetIdentifierFields("s.k").Apply());
        Assert.StartsWith($"Cannot add field s.k as an identifier field: the name is ambiguous, {fields} have it", ex.Message);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task IdentifierFieldsCarriedById_DoNotDependOnNames(int identifierFieldId)
    {
        var (catalog, table) = await CreateCollidingAsync(structFirst: true, identifierFieldId);
        var schema = await CommitAsync(catalog, table, u => u.AddColumn("y", IcebergType.Int));
        Assert.Equal([identifierFieldId], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task ANameTwoFieldsShare_ResolvesOnceTheUpdateDropsOne()
    {
        // The table's schema only decides whether a named field is dropped; the new schema has one "s.k".
        var (catalog, table) = await CreateCollidingAsync(structFirst: false);
        var schema = await CommitAsync(catalog, table, u => u.DropColumn("s.k").SetIdentifierFields("s.k"));
        Assert.Equal([3], schema.IdentifierFieldIds!);
    }

    [Fact]
    public async Task AnUpdateThatChangesNothing_IsNoChange()
    {
        var (_, table) = await CreateAsync(1);
        Assert.Same(table.Metadata, new SchemaUpdate(table.Metadata).Apply());
    }
}
