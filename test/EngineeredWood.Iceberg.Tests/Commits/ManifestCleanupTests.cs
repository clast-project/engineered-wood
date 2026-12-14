// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using static EngineeredWood.Iceberg.Tests.Commits.ConflictMatrixTests;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <para>The manifests and manifest lists a snapshot producer's attempts write, and what is left of them once its commit
/// ends (#1176):</para>
/// <list type="bullet">
///   <item>committed: only what the committed snapshot names, whichever attempt it was;</item>
///   <item>known not to be written: nothing new;</item>
///   <item>unknown: the final attempt's manifest list and every manifest it names, and nothing of the attempts refused
///   before it;</item>
///   <item>never a file the table names, nor a manifest the caller handed over.</item>
/// </list>
/// </summary>
public sealed class ManifestCleanupTests : IDisposable
{
    private static readonly CommitRetryOptions NoRetry = new(0, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromMinutes(1));
    private static readonly CommitRetryOptions Retry = new(3, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-manifest-cleanup-{Guid.NewGuid():N}");
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");
    private readonly FailingDeletes _fs;
    private readonly StorageResolver _resolver;
    private readonly ValidatingFileSystemCatalog _catalog;

    public ManifestCleanupTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new FailingDeletes(new LocalTableFileSystem(_warehouse));
        _catalog = TestResolvers.Catalog(_fs, _warehouse);
        _resolver = _catalog.Resolver;
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    public enum Producer
    {
        FastAppend,
        MergingAppend,
        Overwrite,
        Delete,
        RowDeltaDv,
        RowDeltaPositionDelete,
        RowDeltaUpdate,
        RewriteFiles,
        RewriteManifests,
        RewriteManifestsWithCallerManifest,
    }

    public enum Outcome
    {
        /// <summary>The catalog refuses the only attempt: a known failure.</summary>
        Refused,

        /// <summary>A rival commits first, then the retry is refused for good (<see cref="CommitValidationException"/>).</summary>
        LostRaceThenInvalid,

        /// <summary><see cref="CommitStateUnknownException"/>, the commit not written.</summary>
        Unknown,

        /// <summary>A rival commits first, then the retry's outcome is unknown.</summary>
        LostRaceThenUnknown,

        /// <summary><see cref="CommitStateUnknownException"/> after the commit was written.</summary>
        UnknownAfterLanding,

        /// <summary>A rival commits first, then the retry is written and its outcome is unknown.</summary>
        LostRaceThenUnknownAfterLanding,

        /// <summary>A rival commits first; the retry succeeds.</summary>
        LostRaceThenCommitted,

        /// <summary>The first attempt succeeds.</summary>
        Committed,
    }

    public static TheoryData<Producer, Outcome> Cases()
    {
        var data = new TheoryData<Producer, Outcome>();
        foreach (var producer in Enum.GetValues(typeof(Producer)).Cast<Producer>())
            foreach (var outcome in Enum.GetValues(typeof(Outcome)).Cast<Outcome>())
                data.Add(producer, outcome);
        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task ACommitLeavesOnlyWhatTheTableMayUse(Producer producer, Outcome outcome)
    {
        int version = producer == Producer.RowDeltaPositionDelete ? 2 : 3;
        await CreateAsync(version, merging: producer == Producer.MergingAppend);
        string? callerManifest = null;
        var change = await BuildAsync(producer, path => callerManifest = path);
        var before = MetadataFiles();
        var hooked = Hook(outcome);

        var thrown = await Record.ExceptionAsync(() => change.CommitAsync(hooked, _id, Raced(outcome) ? Retry : NoRetry));

        if (Expected(outcome) is { } expected)
            Assert.IsType(expected, thrown);
        else
            Assert.Null(thrown);
        var table = (await _catalog.LoadTableAsync(_id)).Metadata;
        var referenced = await ReferencedAsync(table);
        // Nothing the table names is gone.
        Assert.All(referenced, path => Assert.True(File.Exists(path), $"'{Path.GetFileName(path)}' is named by the table and was deleted."));
        // Nor is the caller's manifest.
        if (callerManifest is not null)
            Assert.True(File.Exists(callerManifest), "The caller's manifest was deleted.");
        Assert.All(before, path => Assert.True(File.Exists(path), $"'{Path.GetFileName(path)}' was there before and was deleted."));

        var left = MetadataFiles().Except(before).Where(f => !referenced.Contains(f)).ToList();
        if (outcome is Outcome.Unknown or Outcome.LostRaceThenUnknown)
        {
            // The final attempt's list and everything it names are kept, and nothing else of this change's.
            var lists = left.Where(IsList).ToList();
            string list = Assert.Single(lists);
            Assert.Contains($"-{(outcome == Outcome.Unknown ? 0 : 1)}-", Path.GetFileName(list));
            var named = (await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs.Inner), list)).Select(m => LocalOf(m.ManifestPath)).ToHashSet();
            Assert.All(named, path => Assert.True(File.Exists(path), $"'{Path.GetFileName(path)}' is named by the final attempt and was deleted."));
            Assert.All(left.Where(f => !IsList(f)), path => Assert.Contains(path, named));
        }
        else
        {
            Assert.Empty(left.Select(Path.GetFileName));
        }
        Assert.Empty(change.WrittenMetadata);
    }

    /// <summary>A delete that fails leaves the file, and neither the commit's result nor its exception changes.</summary>
    [Theory]
    [InlineData(Outcome.Refused)]
    [InlineData(Outcome.LostRaceThenCommitted)]
    public async Task ADeleteThatFails_ChangesNothingTheCallerSees(Outcome outcome)
    {
        await CreateAsync(3, merging: false);
        var change = new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(R1);
        var before = MetadataFiles();
        _fs.FailDeletes = true;

        var thrown = await Record.ExceptionAsync(() => change.CommitAsync(Hook(outcome), _id, Raced(outcome) ? Retry : NoRetry));

        if (outcome == Outcome.Refused)
            Assert.Equal("Commit to db.t failed: refused", Assert.IsType<CommitFailedException>(thrown).Message);
        else
            Assert.Null(thrown);
        var referenced = await ReferencedAsync((await _catalog.LoadTableAsync(_id)).Metadata);
        Assert.Contains(MetadataFiles().Except(before), f => !referenced.Contains(f));
    }

    /// <summary>
    /// A caller commits what <see cref="SnapshotProducer.ApplyAsync"/> made through the catalog itself, then commits the
    /// same change: that commit fails (its snapshot is already in the table) before its catalog call, and must not
    /// delete the published snapshot's manifest list or manifests (review of #1183).
    /// </summary>
    [Fact]
    public async Task ACommitAfterTheCallerPublishedApplyAsync_KeepsWhatWasPublished()
    {
        await CreateAsync(3, merging: false);
        var change = new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(R1);
        var loaded = await _catalog.LoadTableAsync(_id);
        await _catalog.CommitTableAsync(loaded, await change.ApplyAsync(loaded.Metadata));

        await Record.ExceptionAsync(() => change.CommitAsync(_catalog, _id, NoRetry));

        var metadata = (await _catalog.LoadTableAsync(_id)).Metadata;
        Assert.All(await ReferencedAsync(metadata),
            path => Assert.True(File.Exists(path), $"'{Path.GetFileName(path)}' is named by the table and is missing."));
    }

    /// <summary>
    /// A commit the catalog refuses with a cleanable failure other than a conflict, then the same change committed again
    /// failing to write its manifest list, before any catalog call: that failure is known too, and leaves nothing
    /// (review of #1183: the first commit's catalog-call state must not carry over).
    /// </summary>
    [Fact]
    public async Task ACommitAgainAfterACleanableCatalogFailure_StartsOutsideTheCall()
    {
        await CreateAsync(3, merging: false);
        var change = new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(R1);
        var before = MetadataFiles();
        var hooked = new HookedCatalog(_catalog);
        hooked.OnCommit = _ => throw new CommitValidationException("Injected: refused by the catalog's own check.");
        await Assert.ThrowsAsync<CommitValidationException>(() => change.CommitAsync(hooked, _id, NoRetry));
        hooked.OnCommit = null;
        _fs.FailListWrites = true;

        await Assert.ThrowsAsync<IOException>(() => change.CommitAsync(hooked, _id, NoRetry));

        Assert.Empty(MetadataFiles().Except(before).Select(Path.GetFileName));
    }

    /// <summary>
    /// A change committed again after a known failure deleted its manifests writes them again, rather than naming the
    /// deleted ones.
    /// </summary>
    [Theory]
    [InlineData(Producer.FastAppend)]
    [InlineData(Producer.MergingAppend)]
    [InlineData(Producer.Overwrite)]
    [InlineData(Producer.RewriteManifests)]
    public async Task AChangeCommittedAgainAfterAKnownFailure_WritesItsManifestsAgain(Producer producer)
    {
        await CreateAsync(3, merging: producer == Producer.MergingAppend);
        var change = await BuildAsync(producer, _ => { });
        await Assert.ThrowsAsync<CommitFailedException>(() => change.CommitAsync(Hook(Outcome.Refused), _id, NoRetry));

        var table = await change.CommitAsync(_catalog, _id, NoRetry);

        var referenced = await ReferencedAsync(table.Metadata);
        Assert.All(referenced, path => Assert.True(File.Exists(path), $"'{Path.GetFileName(path)}' is named by the table and is missing."));
    }

    /// <summary>
    /// A merging append whose merge holds only base manifests: the new manifest packs alone, and the two base manifests
    /// share a bin, which merges whatever the min count. A known failure deletes the merged manifest, and the change
    /// committed again must merge again rather than name it.
    /// </summary>
    [Fact]
    public async Task AMergeOfBaseManifestsOnly_IsWrittenAgainAfterAKnownFailure()
    {
        await CreateAsync(3, merging: true);
        var loaded = await _catalog.LoadTableAsync(_id);
        var current = loaded.Metadata.Snapshots.Single(s => s.SnapshotId == loaded.Metadata.CurrentSnapshotId);
        var bases = await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs.Inner), current.ManifestList);
        Assert.Equal(2, bases.Count);
        await _catalog.CommitTableAsync(loaded, new PropertiesUpdate(loaded.Metadata)
            .Set(RewriteManifests.TargetSizeProperty, bases.Sum(m => m.ManifestLength).ToString(System.Globalization.CultureInfo.InvariantCulture))
            .Apply());
        var change = new AppendFiles(_resolver).AppendFile(DataFile("f4", 1, 3, 31, 33)).MergeManifests();
        await Assert.ThrowsAsync<CommitFailedException>(() => change.CommitAsync(Hook(Outcome.Refused), _id, NoRetry));

        var table = await change.CommitAsync(_catalog, _id, NoRetry);

        var snapshot = table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId);
        // The new manifest, and the base manifests merged into one.
        Assert.Equal(2, (await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs.Inner), snapshot.ManifestList)).Count);
        var referenced = await ReferencedAsync(table.Metadata);
        Assert.All(referenced, path => Assert.True(File.Exists(path), $"'{Path.GetFileName(path)}' is named by the table and is missing."));
    }

    /// <summary>
    /// A change committed again after an unknown outcome that had landed is refused (its snapshot is there), and that
    /// refusal deletes nothing of the landed commit.
    /// </summary>
    [Fact]
    public async Task AChangeCommittedAgainAfterItLandedUnknowingly_DeletesNothingOfIt()
    {
        await CreateAsync(3, merging: false);
        var change = new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(R1);
        await Assert.ThrowsAsync<CommitStateUnknownException>(() => change.CommitAsync(Hook(Outcome.UnknownAfterLanding), _id, NoRetry));

        await Assert.ThrowsAsync<CommitValidationException>(() => change.CommitAsync(_catalog, _id, NoRetry));

        var referenced = await ReferencedAsync((await _catalog.LoadTableAsync(_id)).Metadata);
        Assert.All(referenced, path => Assert.True(File.Exists(path), $"'{Path.GetFileName(path)}' is named by the table and was deleted."));
    }

    /// <summary>The same rules through <see cref="FileSystemTables"/>.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFileSystemTablesCommit_CleansUpToo(bool raced)
    {
        var tables = new FileSystemTables(_resolver);
        string location = new Uri(Path.Combine(_warehouse, "loose")).AbsoluteUri;
        await tables.CreateTableAsync(location, TableSchema, Spec, properties: TestCatalogs.FormatVersion(3));
        await new AppendFiles(_resolver).AppendFile(F1).AppendFile(F2).AppendFile(F3).CommitAsync(tables, location);
        var change = new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(R1);
        // The change applied before this commit, its rewritten manifest cached; with a rival, that rewrite's source is
        // replaced, so the commit writes another. What that ApplyAsync wrote is the caller's: it is not counted.
        await change.ApplyAsync((await tables.LoadTableAsync(location)).Metadata);
        if (raced)
            await new DeleteFiles(_resolver).DeleteFile(F3).CommitAsync(tables, location);
        var before = Directory.EnumerateFiles(Path.Combine(_warehouse, "loose", "metadata")).ToList();

        var thrown = await Record.ExceptionAsync(() => change.CommitAsync(tables, location, Retry));

        Assert.Null(thrown);
        var metadata = (await tables.LoadTableAsync(location)).Metadata;
        var referenced = await ReferencedAsync(metadata);
        var left = Directory.EnumerateFiles(Path.Combine(_warehouse, "loose", "metadata")).Select(Path.GetFullPath)
            .Except(before.Select(Path.GetFullPath))
            .Where(f => f.EndsWith(".avro", StringComparison.Ordinal) && !referenced.Contains(f));
        Assert.Empty(left.Select(Path.GetFileName));
    }

    /// <summary>
    /// A <see cref="FileSystemTables"/> commit whose write of the new version throws: its outcome is unknown, so the
    /// attempt's manifest list and manifests are kept.
    /// </summary>
    [Fact]
    public async Task AFileSystemTablesCommitOfUnknownOutcome_KeepsItsAttempt()
    {
        var tables = new FileSystemTables(_resolver);
        string location = new Uri(Path.Combine(_warehouse, "loose")).AbsoluteUri;
        await tables.CreateTableAsync(location, TableSchema, Spec, properties: TestCatalogs.FormatVersion(3));
        await new AppendFiles(_resolver).AppendFile(F1).AppendFile(F2).AppendFile(F3).CommitAsync(tables, location);
        string dir = Path.Combine(_warehouse, "loose", "metadata");
        var before = Directory.EnumerateFiles(dir, "*.avro").ToList();
        var change = new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(R1);
        _fs.FailVersionWrites = true;

        var thrown = await Record.ExceptionAsync(() => change.CommitAsync(tables, location, NoRetry));

        Assert.NotNull(thrown);
        Assert.IsNotType<CommitFailedException>(thrown);
        var left = Directory.EnumerateFiles(dir, "*.avro").Except(before).ToList();
        Assert.Single(left, f => IsList(f));
        Assert.Equal(3, left.Count); // the list, the new files' manifest and the rewrite of f1..f3's
    }

    private static bool Raced(Outcome outcome) => outcome.ToString().StartsWith("LostRace", StringComparison.Ordinal);

    private static Type? Expected(Outcome outcome) => outcome switch
    {
        Outcome.Refused => typeof(CommitFailedException),
        Outcome.LostRaceThenInvalid => typeof(CommitValidationException),
        Outcome.Unknown or Outcome.LostRaceThenUnknown or Outcome.UnknownAfterLanding
            or Outcome.LostRaceThenUnknownAfterLanding => typeof(CommitStateUnknownException),
        _ => null,
    };

    /// <summary>
    /// The catalog for <paramref name="outcome"/>. In a race, a rival first removes f3, rewriting the manifest that holds
    /// f1..f3, so that the retry plans again over a changed base: a rewrite, merge or manifest rewrite the first attempt
    /// wrote is no longer used.
    /// </summary>
    private ICatalog Hook(Outcome outcome)
    {
        var hooked = new HookedCatalog(_catalog);
        bool raced = false;
        hooked.OnCommit = async commit =>
        {
            if (Raced(outcome) && !raced)
            {
                raced = true;
                await new DeleteFiles(_resolver).DeleteFile(F3).CommitAsync(_catalog, _id);
                return await commit(); // refused: the table moved
            }
            switch (outcome)
            {
                case Outcome.Refused:
                    throw new CommitFailedException(_id, "refused");
                case Outcome.LostRaceThenInvalid:
                    throw new CommitValidationException("does not apply");
                case Outcome.Unknown or Outcome.LostRaceThenUnknown:
                    throw new CommitStateUnknownException(_id, "the server failed");
                case Outcome.UnknownAfterLanding or Outcome.LostRaceThenUnknownAfterLanding:
                    await commit();
                    throw new CommitStateUnknownException(_id, "the server failed after writing");
                default:
                    return await commit();
            }
        };
        return hooked;
    }

    private async Task<SnapshotProducer> BuildAsync(Producer producer, Action<string> callerManifest)
    {
        switch (producer)
        {
            case Producer.FastAppend:
                return new AppendFiles(_resolver).AppendFile(DataFile("f4", 1, 3, 31, 33));
            case Producer.MergingAppend:
                return new AppendFiles(_resolver).AppendFile(DataFile("f4", 1, 3, 31, 33)).MergeManifests();
            case Producer.Overwrite:
                return new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(R1);
            case Producer.Delete:
                return new DeleteFiles(_resolver).DeleteFile(F2);
            case Producer.RowDeltaDv:
                return new RowDelta(_resolver).AddDeletes(PositionDelete(3, "x", "f1", 1));
            case Producer.RowDeltaPositionDelete:
                return new RowDelta(_resolver).AddDeletes(PositionDelete(2, "x", "f1", 1));
            case Producer.RowDeltaUpdate:
                return new RowDelta(_resolver).RemoveRows(F1).AddRows(R1).AddDeletes(PositionDelete(3, "x", "f2", 1));
            case Producer.RewriteFiles:
                return new RewriteFiles(_resolver).DeleteFile(F1).DeleteFile(F2).AddFile(DataFile("r", 1, 15, 1, 15));
            case Producer.RewriteManifests:
                return new RewriteManifests(_resolver).ClusterBy(_ => "all");
            case Producer.RewriteManifestsWithCallerManifest:
            {
                // f5's manifest, handed over as a copy of EXISTING entries in the table's own metadata directory.
                var md = (await _catalog.LoadTableAsync(_id)).Metadata;
                var current = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
                var io = TestResolvers.Io(_fs.Inner);
                var source = (await ManifestIO.ReadManifestListAsync(io, current.ManifestList)).Single(m => m.AddedRowsCount == 4);
                var entries = await ManifestIO.ReadSnapshotManifestAsync(io, md, current, source, default);
                string path = $"{md.Location}/metadata/external.avro";
                long length = await ManifestIO.WriteManifestAsync(io, path,
                    entries.Select(e => e with { Status = ManifestEntryStatus.Existing }).ToList(),
                    ManifestWriteOptions.For(md, 0, ManifestContent.Data));
                callerManifest(LocalOf(path));
                return new RewriteManifests(_resolver).DeleteManifest(source).AddManifest(source with
                {
                    ManifestPath = path, ManifestLength = length, AddedDataFilesCount = 0, ExistingDataFilesCount = 1,
                    AddedRowsCount = 0, ExistingRowsCount = 4, FirstRowId = null,
                    AddedSnapshotId = ManifestListEntry.Unassigned, SequenceNumber = ManifestListEntry.Unassigned,
                });
            }
            default:
                throw new ArgumentOutOfRangeException(nameof(producer));
        }
    }

    /// <summary>A table of f1..f3 in one manifest and f5 in another (two manifests, so a merging append has a bin).</summary>
    private async Task CreateAsync(int version, bool merging)
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        var properties = TestCatalogs.FormatVersion(version).ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
        if (merging)
            properties[SnapshotProducer.MinCountToMergeProperty] = "2";
        await _catalog.CreateTableAsync(_id, TableSchema, Spec, properties: properties);
        await new AppendFiles(_resolver).AppendFile(F1).AppendFile(F2).AppendFile(F3).CommitAsync(_catalog, _id);
        await new AppendFiles(_resolver).AppendFile(DataFile("f5", 2, 4, 41, 44)).CommitAsync(_catalog, _id);
    }

    private List<string> MetadataFiles() =>
        Directory.EnumerateFiles(Path.Combine(_warehouse, "db", "t", "metadata"))
            .Where(f => f.EndsWith(".avro", StringComparison.Ordinal))
            .Select(Path.GetFullPath).OrderBy(f => f, StringComparer.Ordinal).ToList();

    private static bool IsList(string path) => Path.GetFileName(path).StartsWith("snap-", StringComparison.Ordinal);

    /// <summary>Every manifest list and manifest a snapshot of <paramref name="metadata"/> names.</summary>
    private async Task<HashSet<string>> ReferencedAsync(TableMetadata metadata)
    {
        var io = TestResolvers.Io(_fs.Inner);
        var result = new HashSet<string>(StringComparer.Ordinal);
        foreach (var snapshot in metadata.Snapshots)
        {
            result.Add(LocalOf(snapshot.ManifestList));
            foreach (var manifest in await ManifestIO.ReadManifestListAsync(io, snapshot.ManifestList))
                result.Add(LocalOf(manifest.ManifestPath));
        }
        return result;
    }

    private static string LocalOf(string location) => Path.GetFullPath(TestResolvers.LocalPath(location));

    /// <summary>A catalog whose commits go through <see cref="OnCommit"/>.</summary>
    private sealed class HookedCatalog(ICatalog inner) : ValidatingCatalog(inner, null)
    {
        public Func<Func<Task<Table>>, Task<Table>>? OnCommit { get; set; }

        public override Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default) =>
            OnCommit is { } hook
                ? hook(() => Inner.CommitTableAsync(baseTable, newMetadata, ct))
                : Inner.CommitTableAsync(baseTable, newMetadata, ct);

        public override Task<Table> CommitTableAsync(
            Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default) =>
            OnCommit is { } hook
                ? hook(() => Inner.CommitTableAsync(baseTable, newMetadata, requirements, ct))
                : Inner.CommitTableAsync(baseTable, newMetadata, requirements, ct);
    }

    /// <summary>A local file system that can fail every delete.</summary>
    private sealed class FailingDeletes(LocalTableFileSystem inner) : ITableFileSystem
    {
        public LocalTableFileSystem Inner => inner;

        public bool FailDeletes { get; set; }

        /// <summary>Fails every create of a table version (a commit) with an I/O error, the version not written.</summary>
        public bool FailVersionWrites { get; set; }

        /// <summary>Fails every write of a manifest list.</summary>
        public bool FailListWrites { get; set; }

        public PathNameConstraints PathConstraints => inner.PathConstraints;

        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken ct = default) => inner.ListAsync(prefix, ct);

        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken ct = default) => inner.OpenReadAsync(path, ct);

        public ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken ct = default) =>
            inner.CreateAsync(path, overwrite, ct);

        public ValueTask DeleteAsync(string path, CancellationToken ct = default) =>
            FailDeletes ? throw new IOException($"Injected: cannot delete '{path}'.") : inner.DeleteAsync(path, ct);

        public ValueTask<bool> ExistsAsync(string path, CancellationToken ct = default) => inner.ExistsAsync(path, ct);

        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken ct = default) => inner.ReadAllBytesAsync(path, ct);

        public ValueTask<bool> TryWriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken ct = default) =>
            FailVersionWrites && path.EndsWith(".metadata.json", StringComparison.Ordinal)
                ? throw new IOException($"Injected: the connection dropped writing '{path}'.")
                : inner.TryWriteAllBytesAsync(path, data, ct);

        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken ct = default) =>
            FailListWrites && IsList(path)
                ? throw new IOException($"Injected: the write of '{path}' failed.")
                : inner.WriteAllBytesAsync(path, data, ct);
    }
}
