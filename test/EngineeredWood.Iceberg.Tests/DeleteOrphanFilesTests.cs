// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests;

/// <summary>
/// Orphan-file removal (#1159): what it finds, what it keeps, and what it refuses. The files here are written now, so a
/// test that wants them older than the cutoff runs with the clock ten days ahead.
/// </summary>
public class DeleteOrphanFilesTests : IDisposable
{
    private static readonly Namespace Ns = Namespace.Of("db");
    private static readonly TableIdentifier Id = new(Ns, "t");

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), $"iceberg-orphans-{Guid.NewGuid():N}");
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public DeleteOrphanFilesTests() => Directory.CreateDirectory(_tempDir);

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private static IDisposable Later() => OperationClock.Fix(DateTimeOffset.UtcNow.AddDays(10));

    private sealed record Fixture(
        ValidatingFileSystemCatalog Catalog, StorageResolver Resolver, StorageLocation Location, DataFile Live);

    /// <summary>A table with one appended file, <c>data/live.parquet</c>.</summary>
    private async Task<Fixture> CreateAsync(IReadOnlyDictionary<string, string>? properties = null)
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var resolver = TestResolvers.For(fs);
        var catalog = TestCatalogs.FileSystem(fs);
        await catalog.CreateNamespaceAsync(Ns);
        var created = await catalog.CreateTableAsync(Id, _schema, properties: properties);
        var location = StorageLocation.Parse(created.Location);
        var live = DataFile(location, "data/live.parquet");
        await new AppendFiles(resolver).AppendFile(live).CommitAsync(catalog, Id);
        return new Fixture(catalog, resolver, location, live);
    }

    private static DataFile DataFile(StorageLocation table, string relative)
    {
        string path = Write(table, relative);
        return new DataFile { FilePath = path, RecordCount = 1, FileSizeInBytes = 3 };
    }

    private static string Write(StorageLocation table, string relative)
    {
        var location = table.Combine(relative);
        Directory.CreateDirectory(Path.GetDirectoryName(location.LocalPath)!);
        File.WriteAllBytes(location.LocalPath!, [1, 2, 3]);
        return location.ToString();
    }

    private static bool Exists(string location) => File.Exists(StorageLocation.Parse(location).LocalPath);

    private static List<string> Names(IEnumerable<string> files, StorageLocation table) =>
        files.Select(f => StorageLocation.Parse(f).RelativeTo(table)).OrderBy(f => f, StringComparer.Ordinal).ToList();

    [Fact]
    public async Task Plan_FindsTheFilesTheTableDoesNotReference_AndDeletesNothing()
    {
        var t = await CreateAsync();
        string orphan = Write(t.Location, "data/orphan.parquet");
        string stray = Write(t.Location, "metadata/stray-m0.avro");
        Write(t.Location, "data/_temporary/0/task.parquet");
        Write(t.Location, "data/.orphan.parquet.crc");

        OrphanFilesPlan plan;
        using (Later())
            plan = await new DeleteOrphanFiles(t.Resolver).PlanAsync(t.Catalog, Id);

        Assert.Equal(["data/orphan.parquet", "metadata/stray-m0.avro"], Names(plan.OrphanFiles, t.Location));
        Assert.True(Exists(orphan));
        Assert.True(Exists(stray));
    }

    [Fact]
    public async Task Execute_DeletesTheOrphans_AndTheTableStillReads()
    {
        var t = await CreateAsync();
        string orphan = Write(t.Location, "data/orphan.parquet");
        var table = await t.Catalog.LoadTableAsync(Id);

        OrphanFilesResult result;
        using (Later())
            result = await new DeleteOrphanFiles(t.Resolver).ExecuteAsync(t.Catalog, Id);

        Assert.Equal([orphan], result.DeletedFiles);
        Assert.Empty(result.FailedDeletes);
        Assert.False(Exists(orphan));
        Assert.True(Exists(t.Live.FilePath));
        Assert.True(Exists(table.MetadataLocation!));
        Assert.True(Exists(t.Location.Combine("metadata/version-hint.text").ToString()));
        foreach (var entry in table.Metadata.MetadataLog)
            Assert.True(Exists(entry.MetadataFile), entry.MetadataFile);

        var files = await new TestTableOps(t.Resolver).ScanFilesAsync((await t.Catalog.LoadTableAsync(Id)).Metadata);
        Assert.Equal([t.Live.FilePath], files.DataFiles.Select(f => f.FilePath));
        using (Later())
            Assert.Empty((await new DeleteOrphanFiles(t.Resolver).PlanAsync(t.Catalog, Id)).OrphanFiles);
    }

    /// <summary>
    /// A metadata file the log names that exists but does not parse fails the removal: the earlier files only its own
    /// log names would otherwise look orphaned.
    /// </summary>
    [Fact]
    public async Task AMetadataFileTheLogNamesThatCannotBeRead_FailsTheRemoval()
    {
        var t = await CreateAsync();
        var table = await t.Catalog.LoadTableAsync(Id);
        string earlier = table.Metadata.MetadataLog[0].MetadataFile;
        File.WriteAllText(StorageLocation.Parse(earlier).LocalPath!, "{ not metadata");

        using (Later())
        {
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                () => new DeleteOrphanFiles(t.Resolver).PlanAsync(t.Catalog, Id));
            Assert.Contains(earlier, ex.Message, StringComparison.Ordinal);
        }
        Assert.True(Exists(earlier));
    }

    /// <summary>
    /// A load that does not say where its metadata file is (a REST response may leave it out) fails the removal: the
    /// current file, which the log does not name, would look orphaned.
    /// </summary>
    [Fact]
    public async Task ALoadWithoutItsMetadataLocation_FailsTheRemoval()
    {
        var t = await CreateAsync();
        var loaded = await t.Catalog.LoadTableAsync(Id);

        using (Later())
        {
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(t.Resolver).PlanCoreAsync(
                    t.Resolver, _ => Task.FromResult(new Table(Id, loaded.Metadata, null, t.Resolver)),
                    CancellationToken.None));
            Assert.Contains("current metadata file", ex.Message, StringComparison.Ordinal);
        }
        Assert.True(Exists(loaded.MetadataLocation!));
    }

    [Fact]
    public async Task TheFilesAnExpirationLeft_AreOrphans()
    {
        var t = await CreateAsync();
        var first = (await t.Catalog.LoadTableAsync(Id)).Metadata.Snapshots[^1];
        var next = DataFile(t.Location, "data/next.parquet");
        await new OverwriteFiles(t.Resolver).DeleteFile(t.Live).AddFile(next).CommitAsync(t.Catalog, Id);
        var manifests = await ManifestIO.ReadManifestListAsync(
            new LocationFileSystem(t.Resolver), first.ManifestList);
        await new ExpireSnapshots(t.Resolver).ExpireOlderThan(long.MaxValue).CleanupLevel(ExpireCleanupLevel.None)
            .CommitAsync(t.Catalog, Id);

        OrphanFilesPlan plan;
        using (Later())
            plan = await new DeleteOrphanFiles(t.Resolver).PlanAsync(t.Catalog, Id);

        Assert.Equal(
            Names([t.Live.FilePath, first.ManifestList, .. manifests.Select(m => m.ManifestPath)], t.Location),
            Names(plan.OrphanFiles, t.Location));
    }

    [Fact]
    public async Task RecentFiles_AreKept()
    {
        var t = await CreateAsync();
        Write(t.Location, "data/orphan.parquet");

        var plan = await new DeleteOrphanFiles(t.Resolver).PlanAsync(t.Catalog, Id);

        Assert.Empty(plan.OrphanFiles);
    }

    [Fact]
    public async Task ACutoffUnderADay_IsRefused_UnlessAllowed()
    {
        var t = await CreateAsync();
        string orphan = Write(t.Location, "data/orphan.parquet");
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        var ex = await Assert.ThrowsAsync<ArgumentException>(() =>
            new DeleteOrphanFiles(t.Resolver).OlderThan(now - 3_600_000).PlanAsync(t.Catalog, Id));
        Assert.Contains("AllowCutoffUnderOneDay", ex.Message);

        var plan = await new DeleteOrphanFiles(t.Resolver).OlderThan(now + 60_000).AllowCutoffUnderOneDay()
            .PlanAsync(t.Catalog, Id);
        Assert.Equal([orphan], plan.OrphanFiles);
    }

    [Fact]
    public async Task ALocationOutsideTheTable_IsRefused()
    {
        var t = await CreateAsync();
        string sibling = StorageLocation.Parse(_tempDir).Combine("db").ToString();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            new DeleteOrphanFiles(t.Resolver).Location(sibling).PlanAsync(t.Catalog, Id));
    }

    [Fact]
    public async Task ALocationUnderTheTable_ListsOnlyThere()
    {
        var t = await CreateAsync();
        string orphan = Write(t.Location, "data/orphan.parquet");
        Write(t.Location, "metadata/stray-m0.avro");

        OrphanFilesPlan plan;
        using (Later())
            plan = await new DeleteOrphanFiles(t.Resolver).Location(t.Location.Combine("data").ToString())
                .PlanAsync(t.Catalog, Id);

        Assert.Equal([orphan], plan.OrphanFiles);
    }

    [Fact]
    public async Task ATableWithGcDisabled_IsRefused()
    {
        var t = await CreateAsync(new Dictionary<string, string> { [ExpireSnapshots.GcEnabledProperty] = "false" });

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new DeleteOrphanFiles(t.Resolver).PlanAsync(t.Catalog, Id));
        Assert.Equal("Cannot delete orphan files: GC is disabled (deleting files may corrupt other tables)", ex.Message);
    }

    [Fact]
    public async Task AFileCommittedWhileTheFilesAreListed_IsKept()
    {
        var t = await CreateAsync();
        var landing = DataFile(t.Location, "data/landing.parquet");
        string orphan = Write(t.Location, "data/orphan.parquet");

        OrphanFilesPlan plan;
        using (Later())
        {
            plan = await new DeleteOrphanFiles(t.Resolver)
            {
                AfterListing = async ct => await new AppendFiles(t.Resolver).AppendFile(landing).CommitAsync(t.Catalog, Id, ct: ct),
            }.PlanAsync(t.Catalog, Id);
        }

        Assert.Equal([orphan], plan.OrphanFiles);
    }

    [Theory]
    [InlineData("data/_temporary/x.parquet", true)]
    [InlineData("data/.x.parquet.crc", true)]
    [InlineData("_x/data/y.parquet", true)]
    [InlineData("data/a_b/x.parquet", false)]
    [InlineData("data/_p=1/x.parquet", false)]
    [InlineData("data/_q=1/x.parquet", true)]
    [InlineData("data/x.parquet", false)]
    public void HiddenNames_AreSkipped_ExceptAPartitionDirectoryNamedSo(string path, bool hidden)
    {
        var metadata = new TableMetadata
        {
            FormatVersion = 2,
            TableUuid = Guid.NewGuid().ToString(),
            Location = "file:/t",
            LastUpdatedMs = 0,
            LastColumnId = 1,
            CurrentSchemaId = 0,
            DefaultSpecId = 0,
            LastPartitionId = 1000,
            Schemas = [_schema],
            PartitionSpecs =
            [
                new PartitionSpec(0, [new PartitionField(1, 1000, "_p", Transform.Identity)]),
            ],
        };

        Assert.Equal(hidden, DeleteOrphanFiles.IsHidden(path, DeleteOrphanFiles.HiddenPartitionDirectories(metadata)));
    }

    // ── Prefix mismatches: a table in s3://bucket, whose metadata names a file in s3://other at the same path ──

    private async Task<(ValidatingFileSystemCatalog Catalog, StorageResolver Resolver, StorageLocation Location, string Listed)>
        CreateMismatchedAsync(string referencedPrefix = "s3://other/")
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var resolver = new StorageResolver()
            .Register(StorageLocation.Parse("s3://bucket/"), fs)
            .Register(StorageLocation.Parse("s3://other/"), fs);
        var catalog = TestCatalogs.FileSystem(resolver, StorageLocation.Parse("s3://bucket/wh"));
        await catalog.CreateNamespaceAsync(Ns);
        var created = await catalog.CreateTableAsync(Id, _schema);
        var location = StorageLocation.Parse(created.Location);
        string relative = location.Combine("data/f.parquet").NormalizedPath;
        Directory.CreateDirectory(Path.Combine(_tempDir, Path.GetDirectoryName(relative)!));
        File.WriteAllBytes(Path.Combine(_tempDir, relative), [1, 2, 3]);
        var referenced = new DataFile { FilePath = referencedPrefix + relative, RecordCount = 1, FileSizeInBytes = 3 };
        await new AppendFiles(resolver).AppendFile(referenced).CommitAsync(catalog, Id);
        return (catalog, resolver, location, "s3://bucket/" + relative);
    }

    [Fact]
    public async Task APrefixMismatch_IsRefusedByDefault()
    {
        var t = await CreateMismatchedAsync();

        InvalidOperationException ex;
        using (Later())
            ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(t.Resolver).PlanAsync(t.Catalog, Id));

        Assert.Contains("(authority other, bucket)", ex.Message);
    }

    [Fact]
    public async Task APrefixMismatch_IsResolvedByEqualAuthorities_OrByTheMode()
    {
        var t = await CreateMismatchedAsync();

        using (Later())
        {
            var equal = await new DeleteOrphanFiles(t.Resolver)
                .EqualAuthorities(new Dictionary<string, string> { ["other"] = "bucket" }).PlanAsync(t.Catalog, Id);
            Assert.Empty(equal.OrphanFiles);

            var ignored = await new DeleteOrphanFiles(t.Resolver).PrefixMismatch(PrefixMismatchMode.Ignore)
                .PlanAsync(t.Catalog, Id);
            Assert.Empty(ignored.OrphanFiles);

            var deleted = await new DeleteOrphanFiles(t.Resolver).PrefixMismatch(PrefixMismatchMode.Delete)
                .PlanAsync(t.Catalog, Id);
            Assert.Equal([t.Listed], deleted.OrphanFiles);
        }
    }

    /// <summary>
    /// A reference with no scheme and no authority matches the listed file whatever its prefix, as Java's
    /// uriComponentMatch, so even <see cref="PrefixMismatchMode.Delete"/> keeps it.
    /// </summary>
    [Fact]
    public async Task AReferenceWithoutASchemeOrAuthority_MatchesAnyListedPrefix()
    {
        var t = await CreateMismatchedAsync(referencedPrefix: "/");

        using (Later())
        {
            var plan = await new DeleteOrphanFiles(t.Resolver).PrefixMismatch(PrefixMismatchMode.Delete)
                .PlanAsync(t.Catalog, Id);
            Assert.Empty(plan.OrphanFiles);
        }
    }

    [Theory]
    [InlineData("s3://b/k", true)]
    [InlineData("hdfs:/warehouse/t", true)]
    [InlineData("file:///t", true)]
    [InlineData("/warehouse/t", false)]
    [InlineData("C:\\t\\x", false)]
    [InlineData("C:/t/x", false)]
    public void HasUriScheme_TellsASchemeFromADriveLetter(string text, bool expected) =>
        Assert.Equal(expected, DeleteOrphanFiles.HasUriScheme(text));
}
