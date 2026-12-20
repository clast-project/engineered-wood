// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Lineage;

/// <summary>
/// An <see cref="ICatalog"/> that checks every commit with <see cref="LineageValidator"/> before passing it to the
/// catalog it wraps, so a commit that breaks row lineage fails the test that made it and is never written. Once the
/// catalog takes a commit (or a create), <see cref="CommitRoundTrip"/> checks it can be sent as REST updates. Tests
/// build catalogs through <see cref="TestCatalogs"/>, and <c>CatalogConstructionTests</c> fails if one does not.
/// </summary>
internal class ValidatingCatalog(ICatalog inner, StorageResolver? resolver) : ICatalog
{
    /// <summary>The wrapped catalog, for what <see cref="ICatalog"/> does not expose.</summary>
    public ICatalog Inner { get; } = inner;

    public Task<IReadOnlyList<Namespace>> ListNamespacesAsync(Namespace? parent = null, CancellationToken ct = default) =>
        Inner.ListNamespacesAsync(parent, ct);

    public Task CreateNamespaceAsync(Namespace ns, IReadOnlyDictionary<string, string>? properties = null, CancellationToken ct = default) =>
        Inner.CreateNamespaceAsync(ns, properties, ct);

    public Task<IReadOnlyDictionary<string, string>> GetNamespacePropertiesAsync(Namespace ns, CancellationToken ct = default) =>
        Inner.GetNamespacePropertiesAsync(ns, ct);

    public Task UpdateNamespacePropertiesAsync(
        Namespace ns, IReadOnlyList<string>? removals = null, IReadOnlyDictionary<string, string>? updates = null,
        CancellationToken ct = default) =>
        Inner.UpdateNamespacePropertiesAsync(ns, removals, updates, ct);

    public Task DropNamespaceAsync(Namespace ns, CancellationToken ct = default) => Inner.DropNamespaceAsync(ns, ct);

    public Task<bool> NamespaceExistsAsync(Namespace ns, CancellationToken ct = default) => Inner.NamespaceExistsAsync(ns, ct);

    public Task<IReadOnlyList<TableIdentifier>> ListTablesAsync(Namespace ns, CancellationToken ct = default) =>
        Inner.ListTablesAsync(ns, ct);

    public async Task<Table> CreateTableAsync(
        TableIdentifier identifier, Schema schema, PartitionSpec? spec = null, SortOrder? sortOrder = null,
        string? location = null, IReadOnlyDictionary<string, string>? properties = null, CancellationToken ct = default)
    {
        var table = await Inner.CreateTableAsync(identifier, schema, spec, sortOrder, location, properties, ct).ConfigureAwait(false);
        CommitRoundTrip.Check(null, table.Metadata);
        return table;
    }

    public virtual Task<Table> LoadTableAsync(TableIdentifier identifier, CancellationToken ct = default) =>
        Inner.LoadTableAsync(identifier, ct);

    public Task DropTableAsync(TableIdentifier identifier, bool purge = false, CancellationToken ct = default) =>
        Inner.DropTableAsync(identifier, purge, ct);

    public Task RenameTableAsync(TableIdentifier from, TableIdentifier to, CancellationToken ct = default) =>
        Inner.RenameTableAsync(from, to, ct);

    public Task<bool> TableExistsAsync(TableIdentifier identifier, CancellationToken ct = default) =>
        Inner.TableExistsAsync(identifier, ct);

    public virtual async Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
    {
        if (baseTable is not null && newMetadata is not null)
            await LineageValidator.ValidateAsync(resolver, baseTable.Metadata, newMetadata).ConfigureAwait(false);
        var committed = await Inner.CommitTableAsync(baseTable!, newMetadata!, ct).ConfigureAwait(false);
        CommitRoundTrip.Check(baseTable!.Metadata, newMetadata!);
        return committed;
    }

    public virtual async Task<Table> CommitTableAsync(
        Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default)
    {
        if (baseTable is not null && newMetadata is not null)
            await LineageValidator.ValidateAsync(resolver, baseTable.Metadata, newMetadata).ConfigureAwait(false);
        var committed = await Inner.CommitTableAsync(baseTable!, newMetadata!, requirements, ct).ConfigureAwait(false);
        CommitRoundTrip.Check(baseTable!.Metadata, newMetadata!);
        return committed;
    }
}

/// <summary>
/// A validating <see cref="EngineeredWood.Iceberg.Rest.RestCatalog"/>. A REST server applies a commit's updates to the
/// table as it stands, so beyond the round trip of <see cref="ValidatingCatalog"/> the metadata it committed is checked
/// against the metadata the commit was made from, when that was based on the version the server held. A real
/// server's result checks <see cref="TableCommit.Diff"/> against Java's own <c>Apply</c>.
/// </summary>
internal sealed class ValidatingRestCatalog(EngineeredWood.Iceberg.Rest.RestCatalog inner, StorageResolver? resolver)
    : ValidatingCatalog(inner, resolver), IDisposable
{
    public EngineeredWood.Iceberg.Rest.RestCatalog Rest => inner;

    public override async Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
    {
        var committed = await base.CommitTableAsync(baseTable, newMetadata, ct).ConfigureAwait(false);
        CheckServer(baseTable, newMetadata, committed);
        return committed;
    }

    public override async Task<Table> CommitTableAsync(
        Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default)
    {
        var committed = await base.CommitTableAsync(baseTable, newMetadata, requirements, ct).ConfigureAwait(false);
        CheckServer(baseTable, newMetadata, committed);
        return committed;
    }

    private static void CheckServer(Table baseTable, TableMetadata newMetadata, Table committed)
    {
        // A commit on an older version is applied to the newer one; only one on the version it was based on gives
        // exactly the metadata it was made from.
        if (committed.Metadata.MetadataLog.LastOrDefault()?.MetadataFile == baseTable.MetadataLocation &&
            !ReferenceEquals(committed, baseTable))
            CommitRoundTrip.CheckServer(newMetadata, committed.Metadata);
    }

    public void Dispose() => inner.Dispose();
}

/// <summary>A validating <see cref="FileSystemCatalog"/>, with its own members passed through.</summary>
internal sealed class ValidatingFileSystemCatalog(FileSystemCatalog inner) : ValidatingCatalog(inner, inner.Resolver)
{
    public StorageResolver Resolver => inner.Resolver;

    public StorageLocation Warehouse => inner.Warehouse;

    public Task<PurgeResult> PurgeTableAsync(TableIdentifier identifier, CancellationToken ct = default) =>
        inner.PurgeTableAsync(identifier, ct);
}

/// <summary>
/// The catalogs tests use: each wrapped in a <see cref="ValidatingCatalog"/>. A test that commits metadata breaking
/// lineage on purpose builds its catalog with <see cref="Unvalidated"/>, which says so.
/// </summary>
internal static class TestCatalogs
{
    public static ValidatingFileSystemCatalog FileSystem(LocalTableFileSystem fs) => new(new FileSystemCatalog(fs));

    public static ValidatingFileSystemCatalog FileSystem(StorageResolver resolver, StorageLocation warehouse) =>
        new(new FileSystemCatalog(resolver, warehouse));

    /// <summary>An in-memory catalog. Its tables' files are reached through <paramref name="resolver"/> when given;
    /// without one, only the metadata of each commit is checked.</summary>
    public static ValidatingCatalog InMemory(string warehouseLocation = "memory://warehouse", StorageResolver? resolver = null) =>
        new(new InMemoryCatalog(warehouseLocation), resolver);

    /// <summary>Table properties that create a table of <paramref name="formatVersion"/>, as Iceberg Java reads them.</summary>
    public static IReadOnlyDictionary<string, string> FormatVersion(int formatVersion) =>
        new Dictionary<string, string> { [TableMetadata.FormatVersionProperty] = formatVersion.ToString(System.Globalization.CultureInfo.InvariantCulture) };

    /// <summary>Upgrades <paramref name="metadata"/> by setting its <c>format-version</c> property, as
    /// <c>ALTER TABLE ... SET TBLPROPERTIES ('format-version' = ...)</c> does.</summary>
    public static TableMetadata UpgradedTo(TableMetadata metadata, int formatVersion) =>
        new PropertiesUpdate(metadata)
            .Set(TableMetadata.FormatVersionProperty, formatVersion.ToString(System.Globalization.CultureInfo.InvariantCulture))
            .Apply();

    /// <summary>A REST catalog. Its tables' files are reached through <paramref name="resolver"/> when given; each
    /// commit's result is also checked against the metadata it was made from.</summary>
    public static ValidatingRestCatalog Rest(EngineeredWood.Iceberg.Rest.RestCatalog catalog, StorageResolver? resolver = null) =>
        new(catalog, resolver);

    /// <summary>A catalog whose commits are not checked, for a test that commits invalid lineage on purpose.</summary>
    public static ICatalog Unvalidated(ICatalog catalog) => catalog;
}
