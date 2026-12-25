// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Net;
using System.Net.Http;
using System.Text;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Rest;
using EngineeredWood.Iceberg.Tests.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary>
/// A failed write's files (#1123) over Iceberg Java 1.12.0's own REST server (<see cref="RestFixture"/>), where a
/// commit's outcome can be unknown for real: the reply is lost, or the caller gives up while the request is out. Files
/// are deleted only after the server refused the commit.
/// </summary>
public sealed class RestFailedWriteCleanupTests(RestFixture fixture) : IClassFixture<RestFixture>
{
    private static readonly CommitRetryOptions NoRetry = new(0, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromMinutes(1));

    /// <summary>The reply to the commit is lost after the server wrote it: the client reconciles, finds its snapshot,
    /// and the append succeeds with its files in place.</summary>
    [SkippableFact]
    public async Task AReplyLostAfterTheCommitLanded_IsReconciled_AndTheFilesStay()
    {
        var (table, hook) = await StartAsync();
        var metadataBefore = MetadataFiles(await table.LoadAsync());
        hook.OnCommit = async (send, _) =>
        {
            using var response = await send();
            throw new HttpRequestException("The connection was reset.", new IOException("reset"));
        };

        var result = await table.AppendAsync([RowLevelRows.Batch([(2, "b", null)])], retry: NoRetry);

        hook.OnCommit = null;
        Assert.All(result.AddedFiles, f => Assert.True(File.Exists(LocalPath(f.FilePath))));
        Assert.Equal(["1:a", "2:b"], await RowsAsync(table));
        Assert.Empty(await UnreferencedMetadataAsync(table, metadataBefore));
    }

    /// <summary>
    /// The first attempt loses a race (a real 409), and the retry's reply is lost after the server wrote it: the client
    /// reconciles, and the commit succeeds. Only the committed snapshot's manifest list is left of the two attempts.
    /// </summary>
    [SkippableFact]
    public async Task ALostRaceThenAReconciledReply_LeavesOnlyTheCommittedMetadata()
    {
        var (table, hook) = await StartAsync();
        var rival = new IcebergTable(await fixture.CatalogAsync(Resolver), table.Identifier, Resolver);
        var metadataBefore = MetadataFiles(await table.LoadAsync());
        int calls = 0;
        hook.OnCommit = async (send, _) =>
        {
            if (++calls == 1)
            {
                await rival.AppendAsync([RowLevelRows.Batch([(9, "z", null)])]);
                return await send();
            }
            using var response = await send();
            throw new HttpRequestException("The connection was reset.", new IOException("reset"));
        };

        await table.AppendAsync([RowLevelRows.Batch([(2, "b", null)])],
            retry: new CommitRetryOptions(3, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromMinutes(1)));

        hook.OnCommit = null;
        Assert.Equal(2, calls);
        Assert.Equal(["1:a", "2:b", "9:z"], await RowsAsync(table));
        Assert.Empty(await UnreferencedMetadataAsync(table, metadataBefore));
    }

    /// <summary>The commit request never gets an answer and the server has no trace of it: the outcome is unknown, so
    /// nothing is deleted (orphan-file removal is what collects these files).</summary>
    [SkippableFact]
    public async Task ACommitWithNoAnswer_IsOfUnknownOutcome_AndItsFilesStay()
    {
        var (table, hook) = await StartAsync();
        var before = DataFiles(await table.LoadAsync());
        var metadataBefore = MetadataFiles(await table.LoadAsync());
        hook.OnCommit = (_, _) => throw new HttpRequestException("The connection was reset.", new IOException("reset"));

        await Assert.ThrowsAsync<CommitStateUnknownException>(
            () => table.AppendAsync([RowLevelRows.Batch([(2, "b", null)])], retry: NoRetry));

        hook.OnCommit = null;
        var after = DataFiles(await table.LoadAsync());
        Assert.NotEmpty(after.Except(before));
        Assert.Equal(["1:a"], await RowsAsync(table));
        // The attempt's manifest list and manifest are kept: it may yet land.
        var left = await UnreferencedMetadataAsync(table, metadataBefore);
        Assert.Equal(2, left.Count);
        Assert.Single(left, f => Path.GetFileName(f).StartsWith("snap-", StringComparison.Ordinal));
    }

    /// <summary>The caller times out while the commit request is out, after the server wrote it: nothing is deleted,
    /// and the table reads the committed rows from the files the append wrote.</summary>
    [SkippableFact]
    public async Task ACommitThatTimesOutAfterLanding_LeavesTheTableReadable()
    {
        var (table, hook) = await StartAsync();
        var metadataBefore = MetadataFiles(await table.LoadAsync());
        using var timeout = new CancellationTokenSource();
        hook.OnCommit = async (send, ct) =>
        {
            using var response = await send();
            timeout.Cancel();
            await Task.Delay(Timeout.Infinite, ct);
            throw new InvalidOperationException("unreachable");
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => table.AppendAsync(
            [RowLevelRows.Batch([(2, "b", null)])], retry: NoRetry, cancellationToken: timeout.Token));

        hook.OnCommit = null;
        Assert.Equal(["1:a", "2:b"], await RowsAsync(table));
        Assert.Empty(await UnreferencedMetadataAsync(table, metadataBefore));
    }

    /// <summary>Another writer commits first and the server refuses this commit (409): it is known not to have been
    /// written, so the files go.</summary>
    [SkippableFact]
    public async Task ACommitTheServerRefuses_DeletesTheFilesWritten()
    {
        var (table, hook) = await StartAsync();
        var rival = new IcebergTable(await fixture.CatalogAsync(Resolver), table.Identifier, Resolver);
        var before = DataFiles(await table.LoadAsync());
        var metadataBefore = MetadataFiles(await table.LoadAsync());
        bool raced = false;
        hook.OnCommit = async (send, _) =>
        {
            if (!raced)
            {
                raced = true;
                await rival.AppendAsync([RowLevelRows.Batch([(9, "z", null)])]);
            }
            return await send();
        };

        await Assert.ThrowsAsync<CommitFailedException>(
            () => table.AppendAsync([RowLevelRows.Batch([(2, "b", null)])], retry: NoRetry));

        hook.OnCommit = null;
        var rivals = DataFiles(await table.LoadAsync()).Except(before).ToList();
        // Only the rival's file is new, and the table references it.
        Assert.Single(rivals);
        Assert.Equal(["1:a", "9:z"], await RowsAsync(table));
        Assert.Empty(await UnreferencedMetadataAsync(table, metadataBefore));
    }

    /// <summary>The server refuses the commit as an illegal argument (a 400 that Java's client, and EW's, throw as
    /// <c>IllegalArgumentException</c> / <see cref="ArgumentException"/>): it was not written, so the files go.</summary>
    [SkippableFact]
    public async Task ACommitRefusedAsAnIllegalArgument_DeletesTheFilesWritten()
    {
        var (table, hook) = await StartAsync();
        var before = DataFiles(await table.LoadAsync());
        var metadataBefore = MetadataFiles(await table.LoadAsync());
        hook.OnCommit = (_, _) => Task.FromResult(new HttpResponseMessage(HttpStatusCode.BadRequest)
        {
            Content = new StringContent(
                """{"error":{"message":"bad update","type":"IllegalArgumentException","code":400}}""",
                Encoding.UTF8, "application/json"),
        });

        await Assert.ThrowsAsync<RestIllegalArgumentException>(
            () => table.AppendAsync([RowLevelRows.Batch([(2, "b", null)])], retry: NoRetry));

        hook.OnCommit = null;
        Assert.Equal(before, DataFiles(await table.LoadAsync()));
        Assert.Equal(["1:a"], await RowsAsync(table));
        Assert.Empty(await UnreferencedMetadataAsync(table, metadataBefore));
    }

    /// <summary>
    /// The schema changes after the append's last load, as the server gets its commit. Nothing else in the commit
    /// conflicts with that, so the server would write it: the schema it names makes the server refuse (409), and the
    /// retry finds the column dropped and added again (#1284), or unrelated to the change and commits.
    /// </summary>
    [SkippableTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ASchemaChangedAsTheCommitIsSent_IsCheckedByTheRetry(bool readds)
    {
        var (table, hook) = await StartAsync();
        var rival = await fixture.CatalogAsync(Resolver);
        var before = DataFiles(await table.LoadAsync());
        var metadataBefore = MetadataFiles(await table.LoadAsync());
        async Task AlterAsync(Action<SchemaUpdate> alter)
        {
            var loaded = await rival.LoadTableAsync(table.Identifier);
            var update = new SchemaUpdate(loaded.Metadata);
            alter(update);
            await rival.CommitTableAsync(loaded, update.Apply());
        }
        int calls = 0;
        hook.OnCommit = async (send, _) =>
        {
            if (++calls == 1)
            {
                if (readds)
                {
                    string name = RowLevelRows.Schema().Fields[1].Name;
                    await AlterAsync(u => u.DropColumn(name));
                    await AlterAsync(u => u.AddColumn(name, IcebergType.String));
                }
                else
                    await AlterAsync(u => u.AddColumn("other", IcebergType.Long));
            }
            return await send();
        };
        Task AppendAsync() => table.AppendAsync([RowLevelRows.Batch([(2, "b", null)])],
            retry: new CommitRetryOptions(3, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromMinutes(1)));

        if (readds)
        {
            await Assert.ThrowsAsync<CommitValidationException>(AppendAsync);
            Assert.Equal(1, calls);
            hook.OnCommit = null;
            Assert.Equal(before, DataFiles(await table.LoadAsync()));
        }
        else
        {
            await AppendAsync();
            Assert.Equal(2, calls);
            hook.OnCommit = null;
            Assert.Equal(2, (await table.LoadAsync()).Metadata.Snapshots.Count);
        }
        Assert.Empty(await UnreferencedMetadataAsync(table, metadataBefore));
    }

    private StorageResolver Resolver => TestResolvers.For(new LocalTableFileSystem(fixture.Warehouse));

    private async Task<(IcebergTable Table, CommitHook Hook)> StartAsync()
    {
        await fixture.StartAsync();
        var hook = new CommitHook(new HttpClientHandler());
        var catalog = TestCatalogs.Rest(await RestCatalog.ConnectAsync(new RestCatalogOptions { Uri = fixture.Uri, StorageResolver = Resolver, HttpMessageHandler = hook }), Resolver);
        var ns = new Namespace(["ew_" + Guid.NewGuid().ToString("N").Substring(0, 8)]);
        await catalog.CreateNamespaceAsync(ns);
        var id = new TableIdentifier(ns, "t");
        await catalog.CreateTableAsync(id, RowLevelRows.Schema(), PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(catalog, id, Resolver);
        await table.AppendAsync([RowLevelRows.Batch([(1, "a", null)])]);
        return (table, hook);
    }

    private async Task<List<string>> RowsAsync(IcebergTable table) =>
        await RowLevelRows.ReadAsync((await table.LoadAsync()).Metadata, Resolver, lineage: false);

    /// <summary>The Parquet files under the table's data directory.</summary>
    private static List<string> DataFiles(Table table)
    {
        string data = Path.Combine(LocalPath(table.Metadata.Location), "data");
        return Directory.Exists(data)
            ? Directory.EnumerateFiles(data, "*.parquet", SearchOption.AllDirectories).OrderBy(f => f, StringComparer.Ordinal).ToList()
            : [];
    }

    /// <summary>The manifests and manifest lists under the table's metadata directory.</summary>
    private static List<string> MetadataFiles(Table table)
    {
        string metadata = Path.Combine(LocalPath(table.Metadata.Location), "metadata");
        return Directory.Exists(metadata)
            ? Directory.EnumerateFiles(metadata, "*.avro").Select(Path.GetFullPath).OrderBy(f => f, StringComparer.Ordinal).ToList()
            : [];
    }

    /// <summary>The manifests and manifest lists written since <paramref name="before"/> that no snapshot names; every
    /// one a snapshot names must exist.</summary>
    private async Task<List<string>> UnreferencedMetadataAsync(IcebergTable table, List<string> before)
    {
        var loaded = await table.LoadAsync();
        var io = new LocationFileSystem(Resolver);
        var referenced = new HashSet<string>(StringComparer.Ordinal);
        foreach (var snapshot in loaded.Metadata.Snapshots)
        {
            referenced.Add(LocalPath(snapshot.ManifestList));
            foreach (var manifest in await Iceberg.Manifest.ManifestIO.ReadManifestListAsync(io, snapshot.ManifestList))
                referenced.Add(LocalPath(manifest.ManifestPath));
        }
        Assert.All(referenced, path => Assert.True(File.Exists(path), $"'{path}' is named by the table and was deleted."));
        return MetadataFiles(loaded).Except(before).Where(f => !referenced.Contains(f)).ToList();
    }

    private static string LocalPath(string location) => Path.GetFullPath(TestResolvers.LocalPath(location));

    /// <summary>Passes every request to the server, except that a table commit (a POST to a table) goes through
    /// <see cref="OnCommit"/>, which is given the way to send it.</summary>
    private sealed class CommitHook(HttpMessageHandler inner) : DelegatingHandler(inner)
    {
        public Func<Func<Task<HttpResponseMessage>>, CancellationToken, Task<HttpResponseMessage>>? OnCommit { get; set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            bool commit = request.Method == HttpMethod.Post
                && request.RequestUri!.AbsolutePath.IndexOf("/tables/", StringComparison.Ordinal) >= 0;
            return commit && OnCommit is { } hook
                ? hook(() => base.SendAsync(request, cancellationToken), cancellationToken)
                : base.SendAsync(request, cancellationToken);
        }
    }
}
