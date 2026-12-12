// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// Defines the operations for managing Iceberg namespaces and tables.
/// Implementations provide the storage and coordination layer for catalog metadata.
/// </summary>
public interface ICatalog
{
    // Namespace operations

    /// <summary>Lists child namespaces under the given parent, or top-level namespaces if <paramref name="parent"/> is <see langword="null"/>.</summary>
    /// <param name="parent">The parent namespace, or <see langword="null"/> for top-level.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The list of matching namespaces.</returns>
    Task<IReadOnlyList<Namespace>> ListNamespacesAsync(
        Namespace? parent = null, CancellationToken ct = default);

    /// <summary>Creates a new namespace with optional properties.</summary>
    /// <param name="ns">The namespace to create.</param>
    /// <param name="properties">Optional key-value properties to associate with the namespace.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <exception cref="NamespaceAlreadyExistsException">The namespace already exists.</exception>
    Task CreateNamespaceAsync(
        Namespace ns,
        IReadOnlyDictionary<string, string>? properties = null,
        CancellationToken ct = default);

    /// <summary>Returns the properties associated with a namespace.</summary>
    /// <param name="ns">The namespace to query.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The namespace properties.</returns>
    /// <exception cref="NoSuchNamespaceException">The namespace does not exist.</exception>
    Task<IReadOnlyDictionary<string, string>> GetNamespacePropertiesAsync(
        Namespace ns, CancellationToken ct = default);

    /// <summary>Removes and/or sets properties on an existing namespace.</summary>
    /// <param name="ns">The namespace to update.</param>
    /// <param name="removals">Property keys to remove.</param>
    /// <param name="updates">Property key-value pairs to set or overwrite.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <exception cref="NoSuchNamespaceException">The namespace does not exist.</exception>
    Task UpdateNamespacePropertiesAsync(
        Namespace ns,
        IReadOnlyList<string>? removals = null,
        IReadOnlyDictionary<string, string>? updates = null,
        CancellationToken ct = default);

    /// <summary>Drops an existing namespace.</summary>
    /// <param name="ns">The namespace to drop.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <exception cref="NoSuchNamespaceException">The namespace does not exist.</exception>
    /// <exception cref="NamespaceNotEmptyException">The namespace contains tables or child namespaces.</exception>
    Task DropNamespaceAsync(Namespace ns, CancellationToken ct = default);

    /// <summary>Returns whether the given namespace exists in the catalog.</summary>
    /// <param name="ns">The namespace to check.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns><see langword="true"/> if the namespace exists; otherwise <see langword="false"/>.</returns>
    Task<bool> NamespaceExistsAsync(Namespace ns, CancellationToken ct = default);

    // Table operations

    /// <summary>Lists all tables in the given namespace.</summary>
    /// <param name="ns">The namespace to list tables from.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The list of table identifiers in the namespace.</returns>
    /// <exception cref="NoSuchNamespaceException">The namespace does not exist.</exception>
    Task<IReadOnlyList<TableIdentifier>> ListTablesAsync(
        Namespace ns, CancellationToken ct = default);

    /// <summary>Creates a new Iceberg table with the given schema and optional configuration.</summary>
    /// <param name="identifier">The fully-qualified table identifier.</param>
    /// <param name="schema">The table schema.</param>
    /// <param name="spec">The partition spec, or <see langword="null"/> for unpartitioned.</param>
    /// <param name="sortOrder">The sort order, or <see langword="null"/> for unsorted.</param>
    /// <param name="location">An explicit table location, or <see langword="null"/> to use the catalog default.</param>
    /// <param name="properties">Optional table properties.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The newly created <see cref="Table"/>.</returns>
    /// <exception cref="TableAlreadyExistsException">A table with the same identifier already exists.</exception>
    Task<Table> CreateTableAsync(
        TableIdentifier identifier,
        Schema schema,
        PartitionSpec? spec = null,
        SortOrder? sortOrder = null,
        string? location = null,
        IReadOnlyDictionary<string, string>? properties = null,
        CancellationToken ct = default);

    /// <summary>Loads an existing table by its identifier.</summary>
    /// <param name="identifier">The table to load.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The loaded <see cref="Table"/>.</returns>
    /// <exception cref="NoSuchTableException">The table does not exist.</exception>
    Task<Table> LoadTableAsync(
        TableIdentifier identifier, CancellationToken ct = default);

    /// <summary>Drops a table from the catalog.</summary>
    /// <param name="identifier">The table to drop.</param>
    /// <param name="purge">If <see langword="true"/>, delete the underlying data files as well.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <exception cref="NoSuchTableException">The table does not exist.</exception>
    Task DropTableAsync(
        TableIdentifier identifier, bool purge = false, CancellationToken ct = default);

    /// <summary>Renames a table, optionally moving it to a different namespace.</summary>
    /// <param name="from">The current table identifier.</param>
    /// <param name="to">The new table identifier.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <exception cref="NoSuchTableException">The source table does not exist.</exception>
    /// <exception cref="TableAlreadyExistsException">A table with the target identifier already exists.</exception>
    /// <exception cref="NotSupportedException">The catalog cannot rename tables, as <see cref="FileSystemCatalog"/>
    /// cannot.</exception>
    Task RenameTableAsync(
        TableIdentifier from, TableIdentifier to, CancellationToken ct = default);

    /// <summary>Returns whether a table with the given identifier exists in the catalog.</summary>
    /// <param name="identifier">The table to check.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns><see langword="true"/> if the table exists; otherwise <see langword="false"/>.</returns>
    Task<bool> TableExistsAsync(
        TableIdentifier identifier, CancellationToken ct = default);

    /// <summary>
    /// <para>Commits <paramref name="newMetadata"/> as the next version of the table that
    /// <paramref name="baseTable"/> was loaded from.</para>
    /// <para>The commit is optimistic: it succeeds only if the table is still at the version
    /// <paramref name="baseTable"/> was loaded at, and the check and the write are one atomic step. When
    /// another writer committed first, nothing is written and <see cref="CommitFailedException"/> is thrown;
    /// reload the table, re-apply the change and commit again, or use
    /// <see cref="CatalogCommitExtensions.CommitWithRetryAsync"/>.</para>
    /// </summary>
    /// <param name="baseTable">The table as loaded (or last committed) from this catalog.</param>
    /// <param name="newMetadata">The metadata to commit, derived from <paramref name="baseTable"/>'s.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The committed <see cref="Table"/>, which a further commit can be based on.</returns>
    /// <exception cref="NoSuchTableException">The table does not exist.</exception>
    /// <exception cref="CommitFailedException">The table changed after <paramref name="baseTable"/> was loaded.</exception>
    /// <exception cref="ArgumentException"><paramref name="baseTable"/> was not loaded from this catalog, or
    /// <paramref name="newMetadata"/> belongs to a different table.</exception>
    Task<Table> CommitTableAsync(
        Table baseTable, TableMetadata newMetadata, CancellationToken ct = default);

    /// <summary>
    /// <para>Commits <paramref name="newMetadata"/> as <see cref="CommitTableAsync(Table, TableMetadata, CancellationToken)"/>
    /// does, and only while every one of <paramref name="requirements"/> still holds for the table.</para>
    /// <para>An operation names here the state of <paramref name="baseTable"/> its change was decided from, beyond what
    /// the change itself implies. A catalog that applies a commit as updates to the table as it then stands (REST) sends
    /// them with the requirements it derives from the change (<see cref="TableCommit.Diff"/>), so the server refuses the
    /// commit when one no longer holds. A catalog that replaces the whole metadata only when the table is still at
    /// <paramref name="baseTable"/>'s version already refuses any concurrent change, so for it they need only hold for
    /// <paramref name="baseTable"/>.</para>
    /// </summary>
    /// <param name="baseTable">The table as loaded (or last committed) from this catalog.</param>
    /// <param name="newMetadata">The metadata to commit, derived from <paramref name="baseTable"/>'s.</param>
    /// <param name="requirements">What must still hold of the table for the commit to be written, each true of
    /// <paramref name="baseTable"/>.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The committed <see cref="Table"/>, which a further commit can be based on.</returns>
    /// <exception cref="NoSuchTableException">The table does not exist.</exception>
    /// <exception cref="CommitFailedException">The table changed after <paramref name="baseTable"/> was loaded, or a
    /// requirement no longer holds.</exception>
    /// <exception cref="ArgumentException"><paramref name="baseTable"/> was not loaded from this catalog,
    /// <paramref name="newMetadata"/> belongs to a different table, or a requirement does not hold for
    /// <paramref name="baseTable"/>.</exception>
    Task<Table> CommitTableAsync(
        Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements,
        CancellationToken ct = default);
}
