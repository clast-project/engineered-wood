// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Tests.Writing;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary>
/// <see cref="RestCatalog"/> against Iceberg Java 1.12.0's own REST server (<see cref="RestFixture"/>). EW writes the
/// data and manifests, the server writes the metadata, and every commit is checked as all test commits are, plus:
/// the metadata the server committed must be the metadata EW's commit was made from, so the server's own
/// <c>Apply</c> agrees with what <see cref="TableCommit.Diff"/> sent.
/// </summary>
public sealed class RestFixtureTests(RestFixture fixture) : IClassFixture<RestFixture>
{
    private async Task<(ValidatingRestCatalog Catalog, StorageResolver Resolver, Namespace Ns)> StartAsync()
    {
        await fixture.StartAsync();
        var resolver = TestResolvers.For(new LocalTableFileSystem(fixture.Warehouse));
        var catalog = await fixture.CatalogAsync(resolver);
        var ns = new Namespace(["ew_" + Guid.NewGuid().ToString("N").Substring(0, 8)]);
        await catalog.CreateNamespaceAsync(ns, new Dictionary<string, string> { ["owner"] = "ew" });
        return (catalog, resolver, ns);
    }

    [SkippableFact]
    public async Task NamespacesAndTables_GoThroughTheServer()
    {
        var (catalog, _, ns) = await StartAsync();
        using var _ = catalog;

        Assert.Contains(ns, await catalog.ListNamespacesAsync());
        Assert.True(await catalog.NamespaceExistsAsync(ns));
        await catalog.UpdateNamespacePropertiesAsync(ns, ["owner"], new Dictionary<string, string> { ["k"] = "v" });
        var properties = await catalog.GetNamespacePropertiesAsync(ns);
        Assert.Equal("v", properties["k"]);
        Assert.False(properties.ContainsKey("owner"));

        var id = new TableIdentifier(ns, "t");
        var table = await catalog.CreateTableAsync(id, WriterRows.Schema(), properties: TestCatalogs.FormatVersion(2));
        Assert.Equal(2, table.Metadata.FormatVersion);
        Assert.StartsWith(fixture.WarehouseUri, table.Location);
        await Assert.ThrowsAsync<TableAlreadyExistsException>(() => catalog.CreateTableAsync(id, WriterRows.Schema()));
        Assert.Equal([id], await catalog.ListTablesAsync(ns));
        Assert.True(await catalog.TableExistsAsync(id));

        var renamed = new TableIdentifier(ns, "u");
        await catalog.RenameTableAsync(id, renamed);
        Assert.False(await catalog.TableExistsAsync(id));
        Assert.Equal(table.Metadata.TableUuid, (await catalog.LoadTableAsync(renamed)).Metadata.TableUuid);
        await Assert.ThrowsAsync<NamespaceNotEmptyException>(() => catalog.DropNamespaceAsync(ns));
        // Into a namespace that does not exist: that namespace is the missing one.
        var nowhere = new Namespace(["nowhere_" + ns.Levels[0]]);
        var missing = await Assert.ThrowsAsync<NoSuchNamespaceException>(() =>
            catalog.RenameTableAsync(renamed, new TableIdentifier(nowhere, "u")));
        Assert.Equal(nowhere, missing.Namespace);

        await catalog.DropTableAsync(renamed);
        await Assert.ThrowsAsync<NoSuchTableException>(() => catalog.LoadTableAsync(renamed));
        await catalog.DropNamespaceAsync(ns);
        Assert.False(await catalog.NamespaceExistsAsync(ns));
    }

    [SkippableTheory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task Appends_AreCommittedByTheServer_AndReadBack(int formatVersion)
    {
        var (catalog, resolver, ns) = await StartAsync();
        using var _ = catalog;
        var spec = new PartitionSpec(0, [new PartitionField(1, 1000, "id_bucket", Transform.Bucket(4))]);
        var table = await catalog.CreateTableAsync(new TableIdentifier(ns, "t"), WriterRows.Schema(), spec,
            properties: TestCatalogs.FormatVersion(formatVersion));
        Assert.Equal(formatVersion, table.Metadata.FormatVersion);

        foreach (var (start, count) in new[] { (0, 50), (50, 30) })
            table = await AppendAsync(catalog, resolver, table, start, count);

        var loaded = await catalog.LoadTableAsync(table.Identifier);
        Assert.Equal(table.MetadataLocation, loaded.MetadataLocation);
        Assert.Equal(2, loaded.Metadata.Snapshots.Count);
        Assert.Equal(Enumerable.Range(0, 80).Select(i => (long)i), await IdsAsync(loaded, resolver));
        if (formatVersion >= 3)
            Assert.Equal(80, loaded.Metadata.NextRowId);
    }

    [SkippableFact]
    public async Task AStaleAppend_IsRefused_AndARetryOnTheNewVersionCommits()
    {
        var (catalog, resolver, ns) = await StartAsync();
        using var _ = catalog;
        var id = new TableIdentifier(ns, "t");
        var created = await catalog.CreateTableAsync(id, WriterRows.Schema(), properties: TestCatalogs.FormatVersion(2));

        // Two writers load the same version; the first commits.
        var first = await AppendAsync(catalog, resolver, created, 0, 10);
        var stale = await new TestTableOps(resolver).AppendFilesAsync(created.Metadata, await WriteAsync(created, resolver, 10, 10));
        await Assert.ThrowsAsync<CommitFailedException>(() => catalog.CommitTableAsync(created, stale));

        // The retry re-applies the change to the version the server now holds.
        var ops = new TestTableOps(resolver);
        var files = await WriteAsync(first, resolver, 10, 10);
        var retried = await catalog.CommitWithRetryAsync(id, (metadata, ct) => ops.AppendFilesAsync(metadata, files, ct));
        Assert.Equal(2, retried.Metadata.Snapshots.Count);
        Assert.Equal(Enumerable.Range(0, 20).Select(i => (long)i), await IdsAsync(retried, resolver));
    }

    [SkippableFact]
    public async Task SchemaSpecAndPropertyChanges_AreCommittedByTheServer()
    {
        var (catalog, resolver, ns) = await StartAsync();
        using var _ = catalog;
        var table = await catalog.CreateTableAsync(new TableIdentifier(ns, "t"), WriterRows.Schema(), properties: TestCatalogs.FormatVersion(2));
        table = await AppendAsync(catalog, resolver, table, 0, 10);

        table = await catalog.CommitTableAsync(table, new SchemaUpdate(table.Metadata).AddColumn("note", IcebergType.String).Apply());
        table = await catalog.CommitTableAsync(table, new PartitionSpecUpdate(table.Metadata).AddField("s").Apply());
        table = await catalog.CommitTableAsync(table, new PropertiesUpdate(table.Metadata).Set("k", "v").Apply());
        // Dropping the column again makes the earlier schema current, as Java's server reuses its id.
        table = await catalog.CommitTableAsync(table, new SchemaUpdate(table.Metadata).DropColumn("note").Apply());

        var loaded = await catalog.LoadTableAsync(table.Identifier);
        Assert.Equal(0, loaded.Metadata.CurrentSchemaId);
        Assert.Equal(1, loaded.Metadata.DefaultSpecId);
        Assert.Equal("v", loaded.Metadata.Properties["k"]);
        Assert.Equal(Enumerable.Range(0, 10).Select(i => (long)i), await IdsAsync(loaded, resolver));
    }

    /// <summary>
    /// A table's identifier fields go through the server with each schema change: a rename and an added column keep
    /// them, and the server stores the schema EW sent (#1086).
    /// </summary>
    [SkippableFact]
    public async Task IdentifierFields_AreKeptThroughSchemaChanges()
    {
        var (catalog, _, ns) = await StartAsync();
        using var _ = catalog;
        var table = await catalog.CreateTableAsync(
            new TableIdentifier(ns, "t"), WriterRows.Schema() with { IdentifierFieldIds = [1] },
            properties: TestCatalogs.FormatVersion(2));

        table = await catalog.CommitTableAsync(table, new SchemaUpdate(table.Metadata).RenameColumn("id", "key").Apply());
        table = await catalog.CommitTableAsync(table, new SchemaUpdate(table.Metadata).AddColumn("note", IcebergType.String).Apply());
        Assert.Throws<ArgumentException>(() => new SchemaUpdate(table.Metadata).DropColumn("key").Apply());

        var loaded = await catalog.LoadTableAsync(table.Identifier);
        var schema = loaded.Metadata.Schemas.Single(s => s.SchemaId == loaded.Metadata.CurrentSchemaId);
        Assert.Equal([1], schema.IdentifierFieldIds!);
        Assert.Equal("key", schema.Fields.Single(f => f.Id == 1).Name);
        Assert.Contains(schema.Fields, f => f.Name == "note");
    }

    /// <summary>
    /// A rollback of <c>main</c> onto the snapshot an expiration is removing lands between its plan and its commit. The
    /// expiration asserts the refs it planned from, so the server refuses its commit; it replans from the rolled-back
    /// table and expires the snapshot <c>main</c> left instead. <c>main</c> and its snapshot survive (#1161).
    /// </summary>
    [SkippableFact]
    public async Task ARollbackRacingAnExpiration_FailsItsCommit_AndItReplans()
    {
        var (catalog, resolver, ns) = await StartAsync();
        using var _ = catalog;
        var id = new TableIdentifier(ns, "t");
        var table = await catalog.CreateTableAsync(id, WriterRows.Schema(), properties: TestCatalogs.FormatVersion(2));
        table = await AppendAsync(catalog, resolver, table, 0, 10);
        long s0 = table.Metadata.CurrentSnapshotId!.Value;
        table = await AppendAsync(catalog, resolver, table, 10, 10);
        long s1 = table.Metadata.CurrentSnapshotId!.Value;

        var racing = new Commits.SnapshotProducerTests.RacingCatalog(catalog, async inner =>
        {
            var current = await inner.LoadTableAsync(id);
            await inner.CommitTableAsync(current, TimeTravel.Rollback(current.Metadata, s0));
        });
        var result = await new ExpireSnapshots(resolver).ExpireOlderThan(long.MaxValue).CommitAsync(racing, id);

        Assert.Equal([s1], result.ExpiredSnapshotIds);
        var loaded = await catalog.LoadTableAsync(id);
        Assert.Equal(s0, loaded.Metadata.Refs[SnapshotRefs.MainBranch].SnapshotId);
        Assert.Equal(s0, loaded.Metadata.CurrentSnapshotId);
        Assert.Equal([s0], loaded.Metadata.Snapshots.Select(s => s.SnapshotId));
        Assert.Equal(Enumerable.Range(0, 10).Select(i => (long)i), await IdsAsync(loaded, resolver));
    }

    /// <summary>
    /// Why the expiration asserts its refs: the same stale removal sent with only the requirements Iceberg Java derives
    /// from it (<c>assert-table-uuid</c>) is applied to the rolled-back table. Java's metadata builder removes the
    /// snapshot <c>main</c> now points at, then drops <c>main</c> as dangling.
    /// </summary>
    [SkippableFact]
    public async Task WithOnlyJavasRequirements_ARollbackRacingAnExpiration_LosesMain()
    {
        var (catalog, resolver, ns) = await StartAsync();
        using var _ = catalog;
        var id = new TableIdentifier(ns, "t");
        var table = await catalog.CreateTableAsync(id, WriterRows.Schema(), properties: TestCatalogs.FormatVersion(2));
        table = await AppendAsync(catalog, resolver, table, 0, 10);
        long s0 = table.Metadata.CurrentSnapshotId!.Value;
        table = await AppendAsync(catalog, resolver, table, 10, 10);

        var plan = await new ExpireSnapshots(resolver).ExpireOlderThan(long.MaxValue).PlanAsync(table.Metadata);
        Assert.Equal([s0], plan.ExpiredSnapshotIds);
        await catalog.CommitTableAsync(table, TimeTravel.Rollback(table.Metadata, s0));
        Assert.Equal(
            [new TableRequirement.AssertTableUuid(table.Metadata.TableUuid)],
            TableCommit.Diff(table.Metadata, plan.Metadata).Requirements);
        await catalog.CommitTableAsync(table, plan.Metadata);

        var loaded = await catalog.LoadTableAsync(id);
        Assert.DoesNotContain(SnapshotRefs.MainBranch, loaded.Metadata.Refs.Keys);
        Assert.DoesNotContain(loaded.Metadata.Snapshots, s => s.SnapshotId == s0);
    }

    /// <summary>
    /// <para>A v1 table whose metadata lists no refs. With an explicitly empty <c>refs</c> map, which Java's parser keeps
    /// empty, the server has no <c>main</c>, though EW's retention implies one at the current snapshot: the expiration
    /// asserts <c>main</c> absent, as the server holds it. Asserting the implied <c>main</c> would be refused as a missing
    /// ref on every attempt.</para>
    /// <para>With no <c>refs</c> field at all (writers older than refs), Java's parser gives the server <c>main</c> at the
    /// current snapshot, and its load response lists it; the expiration asserts that <c>main</c>. Either way the commit
    /// lands.</para>
    /// </summary>
    [SkippableTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnExpiration_OfAV1TableThatListsNoRefs_Commits(bool fieldMissing)
    {
        var (catalog, resolver, ns) = await StartAsync();
        using var _ = catalog;
        var table = await catalog.CreateTableAsync(new TableIdentifier(ns, "t"), WriterRows.Schema(), properties: TestCatalogs.FormatVersion(1));
        table = await AppendAsync(catalog, resolver, table, 0, 10);
        long s0 = table.Metadata.CurrentSnapshotId!.Value;
        table = await AppendAsync(catalog, resolver, table, 10, 10);
        long s1 = table.Metadata.CurrentSnapshotId!.Value;

        // The same table, registered from a copy of its metadata that lists no refs.
        var json = System.Text.Json.Nodes.JsonNode.Parse(System.IO.File.ReadAllText(StorageLocation.Parse(table.MetadataLocation!).LocalPath!))!;
        if (fieldMissing)
            json.AsObject().Remove("refs");
        else
            json["refs"] = new System.Text.Json.Nodes.JsonObject();
        var copy = StorageLocation.Parse(table.Location).Combine("metadata").Combine("no-refs.metadata.json");
        System.IO.File.WriteAllText(copy.LocalPath!, json.ToJsonString());
        var id = new TableIdentifier(ns, "no_refs");
        var registered = await catalog.Rest.RegisterTableAsync(id, copy.ToString());
        Assert.Equal(1, registered.Metadata.FormatVersion);
        if (fieldMissing)
            Assert.Equal(s1, registered.Metadata.Refs[SnapshotRefs.MainBranch].SnapshotId);
        else
            Assert.Empty(registered.Metadata.Refs);
        Assert.Equal(s1, registered.Metadata.CurrentSnapshotId);

        var result = await new ExpireSnapshots(resolver).ExpireOlderThan(long.MaxValue).CommitAsync(catalog, id,
            new CommitRetryOptions(0, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromMinutes(1)));

        Assert.Equal([s0], result.ExpiredSnapshotIds);
        var loaded = await catalog.LoadTableAsync(id);
        Assert.Equal([s1], loaded.Metadata.Snapshots.Select(s => s.SnapshotId));
        Assert.Equal(s1, loaded.Metadata.CurrentSnapshotId);
        Assert.Equal(Enumerable.Range(0, 20).Select(i => (long)i), await IdsAsync(loaded, resolver));
    }

    /// <summary>With <c>write.metadata.path</c> set (#1172), the server writes the metadata JSON under it
    /// (<c>BaseMetastoreTableOperations</c>), and EW's manifests and manifest lists go with it, as Java's
    /// <c>RESTTableOperations</c> places them; an expiration deletes the expired ones there.</summary>
    [SkippableFact]
    public async Task WriteMetadataPath_PutsEwsManifestsWithTheServersMetadata_AndExpiryCleansThem()
    {
        var (catalog, resolver, ns) = await StartAsync();
        using var _ = catalog;
        string meta = fixture.WarehouseUri + "/meta_" + ns.Levels[0];
        var properties = TestCatalogs.FormatVersion(2).ToDictionary(p => p.Key, p => p.Value);
        properties["write.metadata.path"] = meta + "/";
        var id = new TableIdentifier(ns, "t");
        var table = await catalog.CreateTableAsync(id, WriterRows.Schema(), properties: properties);
        Assert.StartsWith(meta + "/", table.MetadataLocation, StringComparison.Ordinal);

        foreach (var (start, count) in new[] { (0, 10), (10, 10), (20, 5) })
        {
            var append = new AppendFiles(resolver);
            foreach (var file in await WriteAsync(table, resolver, start, count))
                append.AppendFile(file);
            table = await append.CommitAsync(catalog, id);
        }

        var loaded = await catalog.LoadTableAsync(id);
        Assert.StartsWith(meta + "/", loaded.MetadataLocation, StringComparison.Ordinal);
        var fs = new LocationFileSystem(resolver);
        foreach (var snapshot in loaded.Metadata.Snapshots)
        {
            Assert.StartsWith(meta + "/snap-", snapshot.ManifestList, StringComparison.Ordinal);
            foreach (var manifest in await ManifestIO.ReadManifestListAsync(fs, snapshot.ManifestList))
                Assert.StartsWith(meta + "/", manifest.ManifestPath, StringComparison.Ordinal);
        }
        Assert.False(Directory.Exists(Path.Combine(new Uri(loaded.Location).LocalPath, "metadata")));
        Assert.Equal(Enumerable.Range(0, 25).Select(i => (long)i), await IdsAsync(loaded, resolver));

        var first = loaded.Metadata.Snapshots.OrderBy(s => s.SequenceNumber).First();
        var expired = await new ExpireSnapshots(resolver).ExpireSnapshotId(first.SnapshotId).CommitAsync(catalog, id);
        Assert.Contains(first.ManifestList, expired.DeletedFiles);
        Assert.Empty(expired.FilesOutsideTable);
        Assert.False(File.Exists(new Uri(first.ManifestList).LocalPath));
    }

    /// <summary>
    /// Orphan removal over <c>write.metadata.path</c> (#1173), with the metadata files Java's server writes. The property
    /// moves from <c>meta1</c> to <c>meta2</c>: <c>meta1</c> is found as a former directory from the server's own
    /// metadata files, which the log reaches, and is swept. Then a second table is created with <c>meta2</c> too, and
    /// the server writes that table's metadata file there, so <c>meta2</c> is refused as shared.
    /// </summary>
    [SkippableFact]
    public async Task WriteMetadataPath_OrphanRemovalSweepsTheCurrentAndFormerDirectories_AndRefusesASharedOne()
    {
        var (catalog, resolver, ns) = await StartAsync();
        using var _ = catalog;
        string meta1 = fixture.WarehouseUri + "/meta1_" + ns.Levels[0];
        string meta2 = fixture.WarehouseUri + "/meta2_" + ns.Levels[0];
        var properties = TestCatalogs.FormatVersion(2).ToDictionary(p => p.Key, p => p.Value);
        properties["write.metadata.path"] = meta1;
        var id = new TableIdentifier(ns, "t");
        var table = await catalog.CreateTableAsync(id, WriterRows.Schema(), properties: properties);
        table = await AppendAsync(catalog, resolver, table, 0, 10);
        await catalog.CommitWithRetryAsync(id, (md, _) =>
            new ValueTask<TableMetadata>(new PropertiesUpdate(md).Set("write.metadata.path", meta2).Apply()));
        table = await AppendAsync(catalog, resolver, await catalog.LoadTableAsync(id), 10, 10);
        string Stray(string directory)
        {
            string path = Path.Combine(new Uri(directory).LocalPath, $"{Guid.NewGuid()}-m0.avro");
            File.WriteAllBytes(path, [1, 2, 3]);
            return new Uri(path).AbsoluteUri;
        }
        string stray1 = Stray(meta1);
        string stray2 = Stray(meta2);

        OrphanFilesResult result;
        using (OperationClock.Fix(DateTimeOffset.UtcNow.AddDays(10)))
            result = await new DeleteOrphanFiles(resolver).Location(meta1).ExecuteAsync(catalog, id);
        Assert.Equal([StorageLocation.Parse(stray1)], result.DeletedFiles.Select(StorageLocation.Parse));
        Assert.Empty(result.FailedDeletes);
        var loaded = await catalog.LoadTableAsync(id);
        Assert.Equal(Enumerable.Range(0, 20).Select(i => (long)i), await IdsAsync(loaded, resolver));
        Assert.All(loaded.Metadata.MetadataLog, e => Assert.True(File.Exists(new Uri(e.MetadataFile).LocalPath), e.MetadataFile));

        var other = await catalog.CreateTableAsync(new TableIdentifier(ns, "u"), WriterRows.Schema(),
            properties: new Dictionary<string, string> { ["write.metadata.path"] = meta2 });
        using (OperationClock.Fix(DateTimeOffset.UtcNow.AddDays(10)))
        {
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(resolver).Location(meta2).ExecuteAsync(catalog, id));
            Assert.Contains(other.Metadata.TableUuid, ex.Message);
        }
        Assert.True(File.Exists(new Uri(stray2).LocalPath));
    }

    private static async Task<Table> AppendAsync(ICatalog catalog, StorageResolver resolver, Table table, int start, int count) =>
        await catalog.CommitTableAsync(table,
            await new TestTableOps(resolver).AppendFilesAsync(table.Metadata, await WriteAsync(table, resolver, start, count)));

    private static async Task<IReadOnlyList<DataFile>> WriteAsync(Table table, StorageResolver resolver, int start, int count)
    {
        await using var writer = new IcebergDataFileWriter(table.Metadata, resolver);
        await writer.WriteAsync(WriterRows.Batch(start, count));
        return await writer.CompleteAsync();
    }

    private static async Task<List<long>> IdsAsync(Table table, StorageResolver resolver)
    {
        var ids = new List<long>();
        var plan = await new TableScan(table.Metadata, resolver).PlanFilesAsync();
        await foreach (var batch in new IcebergTableReader(table.Metadata, resolver).ReadAsync(plan))
        {
            var column = (Apache.Arrow.Int64Array)batch.Column("id");
            for (int i = 0; i < column.Length; i++)
                ids.Add(column.GetValue(i)!.Value);
        }
        ids.Sort();
        return ids;
    }
}
