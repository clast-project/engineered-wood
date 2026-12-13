// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Removes the delete files that apply to no live data file, as Iceberg Java 1.12's
/// <c>RemoveDanglingDeleteFilesAction</c> does. A compaction leaves them behind: it replaces the data files a
/// position-delete or equality-delete file applied to, but keeps the delete file. They delete no row, but scans
/// still read their manifests and index them.</para>
/// <para>A delete file is dangling when a scan of the whole branch head attaches it to no data file, by the rules
/// scans match them by (see <see cref="TableScan"/>): an equality delete must be newer than a data file of its
/// partition (or, unpartitioned, of any) whose key ranges it may overlap; a position delete must be no older than a
/// data file it may name; a deletion vector must name a live data file, and a data file with one takes none of its
/// position deletes. Each deletion vector in a Puffin file is judged on its own.</para>
/// <para>The dangling files leave in one <c>replace</c> snapshot. As in Java, the commit is refused with
/// <see cref="CommitValidationException"/> if anything was committed to the branch since it was scanned, on a retry
/// too. It is also refused if the branch (other than <c>main</c>) was removed since: Java's check then sees the current
/// snapshot, and would recreate the branch. When nothing dangles, nothing is committed.</para>
/// <para>EngineeredWood may keep an equality delete Java removes, never the reverse: it does not rule out a float or
/// double key whose data and deletes may both hold NaN by its bounds, and it does not decode UUID bounds.</para>
/// </summary>
/// <example>
/// <code>
/// var result = await new RemoveDanglingDeletes(resolver).ExecuteAsync(catalog, id);
/// </code>
/// </example>
public sealed class RemoveDanglingDeletes
{
    private readonly StorageResolver _resolver;
    private string _branch = SnapshotRefs.MainBranch;
    private readonly Dictionary<string, string> _properties = new(StringComparer.Ordinal);

    /// <summary>Creates an action that reads and writes the table's manifests through <paramref name="resolver"/>.</summary>
    public RemoveDanglingDeletes(StorageResolver resolver)
    {
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
    }

    /// <summary>Scans and commits to <paramref name="branch"/> instead of <c>main</c>.</summary>
    public RemoveDanglingDeletes ToBranch(string branch)
    {
        _branch = branch ?? throw new ArgumentNullException(nameof(branch), "Invalid branch name: null");
        return this;
    }

    /// <summary>Sets a property in the commit's snapshot summary.</summary>
    public RemoveDanglingDeletes SnapshotProperty(string key, string value)
    {
        _properties[key ?? throw new ArgumentNullException(nameof(key))] = value ?? throw new ArgumentNullException(nameof(value));
        return this;
    }

    /// <summary>Finds the dangling delete files of the branch's head and removes them.</summary>
    /// <param name="catalog">The catalog holding the table.</param>
    /// <param name="identifier">The table.</param>
    /// <param name="retry">Retry limits for the commit; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="ArgumentException">The branch does not exist (other than <c>main</c>, which has no snapshot
    /// in an empty table), or is a tag.</exception>
    /// <exception cref="CommitValidationException">Another commit reached the branch after it was scanned, or the branch
    /// was removed since.</exception>
    public async Task<RemoveDanglingDeletesResult> ExecuteAsync(
        ICatalog catalog, TableIdentifier identifier, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        if (catalog is null) throw new ArgumentNullException(nameof(catalog));
        var table = await catalog.LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        return await ExecuteAsync(
            table, rewrite => rewrite.CommitAsync(catalog, identifier, retry, cancellationToken), cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>Finds the dangling delete files of the branch's head of the table at <paramref name="location"/>, and
    /// removes them, as the catalog overload does.</summary>
    public async Task<RemoveDanglingDeletesResult> ExecuteAsync(
        FileSystemTables tables, string location, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        if (tables is null) throw new ArgumentNullException(nameof(tables));
        var table = await tables.LoadTableAsync(location, cancellationToken).ConfigureAwait(false);
        return await ExecuteAsync(
            table, rewrite => rewrite.CommitAsync(tables, location, retry, cancellationToken), cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>Finds and removes the dangling deletes of <paramref name="table"/>, as loaded.</summary>
    internal async Task<RemoveDanglingDeletesResult> ExecuteAsync(
        Table table, Func<RewriteFiles, Task<Table>> commit, CancellationToken cancellationToken)
    {
        var metadata = table.Metadata;
        long? headId = null;
        if (metadata.Refs.TryGetValue(_branch, out var head))
        {
            if (head.Type != SnapshotRefType.Branch)
                throw new ArgumentException($"Cannot commit to '{_branch}': it is a tag, not a branch.");
            headId = head.SnapshotId;
        }
        else if (_branch == SnapshotRefs.MainBranch && metadata.CurrentSnapshotId is { } current and not -1)
        {
            headId = current;
        }

        // As Java: a missing main is an empty table, with nothing to remove; any other missing branch is refused.
        if (headId is not { } start)
        {
            if (_branch != SnapshotRefs.MainBranch)
                throw new ArgumentException(
                    $"Cannot remove dangling delete files from branch {_branch}: branch does not exist");
            return new RemoveDanglingDeletesResult(table, null, []);
        }

        var dangling = await new TableScan(metadata, _resolver).UseSnapshot(start)
            .PlanDanglingDeletesAsync(cancellationToken).ConfigureAwait(false);
        if (dangling.Count == 0)
            return new RemoveDanglingDeletesResult(table, null, []);

        var rewrite = new RewriteFiles(_resolver).BasedOn(metadata).ValidateFromSnapshot(start)
            .RequireBranchHead(start, found => string.Format(
                CultureInfo.InvariantCulture, "Cannot remove dangling deletes: current snapshot changed from {0} to {1}",
                start, found?.ToString(CultureInfo.InvariantCulture) ?? "null"))
            .ToBranch(_branch);
        foreach (var d in dangling)
            rewrite.DeleteFile(d.File);
        foreach (var pair in _properties)
            rewrite.Set(pair.Key, pair.Value);
        var committed = await commit(rewrite).ConfigureAwait(false);
        return new RemoveDanglingDeletesResult(committed, rewrite.SnapshotId, dangling.Select(d => d.File).ToList());
    }
}

/// <summary>What <see cref="RemoveDanglingDeletes"/> did, as Iceberg Java's <c>RemoveDanglingDeleteFiles.Result</c>.</summary>
/// <param name="Table">The table after the commit; as loaded when nothing was committed.</param>
/// <param name="SnapshotId">The <c>replace</c> snapshot committed, or null when nothing dangled.</param>
/// <param name="RemovedDeleteFiles">The delete files removed, in the order the branch head's manifests list them.</param>
public sealed record RemoveDanglingDeletesResult(
    Table Table, long? SnapshotId, IReadOnlyList<DataFile> RemovedDeleteFiles);
