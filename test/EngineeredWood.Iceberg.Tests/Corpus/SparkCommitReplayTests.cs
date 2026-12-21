// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// <para>Replays Spark's commits with EW's snapshot producers and holds the result to what Spark (Iceberg Java 1.12)
/// wrote (#1064). Each Spark snapshot's added and removed files are read from its manifests and committed to an
/// empty copy of the table through <see cref="AppendFiles"/>, <see cref="OverwriteFiles"/> or <see cref="RowDelta"/>.
/// Then the snapshot summary, <c>first-row-id</c>, <c>added-rows</c>, <c>next-row-id</c> and every live file's row id
/// must be Spark's.</para>
/// <para>Only main-branch tables with one schema and spec are replayed, and a replay stops at an operation EW has no
/// producer for (<c>replace</c>). Keys Spark adds that a producer does not compute (<c>app-name</c>,
/// <c>engine-*</c>, <c>spark.*</c>) are left out of the comparison.</para>
/// </summary>
public class SparkCommitReplayTests : IDisposable
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.Spark;
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"iceberg-replay-{Guid.NewGuid():N}");
    private readonly TestTableOps _ops;

    public SparkCommitReplayTests()
    {
        Directory.CreateDirectory(_dir);
        _ops = new TestTableOps(TestResolvers.For(new LocalTableFileSystem(_dir)));
    }

    public void Dispose()
    {
        if (Directory.Exists(_dir))
            Directory.Delete(_dir, recursive: true);
    }

    // What Spark adds to a summary that is not the producer's: the engine, the app, and Spark's own settings.
    private static bool ProducerKey(string key) =>
        key is not ("app-name" or "app-id" or "engine-name" or "engine-version" or "iceberg-version")
        && !key.StartsWith("spark.", StringComparison.Ordinal);

    public static TheoryData<string> Tables() =>
        ["rewrite_lineage", "compacted", "dv_multi", "v2_posdel", "v2_eqdel", "v2_to_v3", "t_bucket", "t_truncate", "defaults", "variant", "evolve", "spec_evo"];

    [Theory]
    [MemberData(nameof(Tables))]
    public async Task EwCommitsMatchSparks(string table)
    {
        var spark = Corpus.Metadata(table);
        var history = MainBranchHistory(spark);
        bool upgraded = history.Any(s => s.FirstRowId is null) && spark.FormatVersion >= 3;

        var md = spark with
        {
            Location = Path.Combine(_dir, table),
            FormatVersion = upgraded ? 2 : spark.FormatVersion,
            NextRowId = upgraded ? null : spark.FormatVersion >= 3 ? 0 : null,
            Snapshots = [],
            CurrentSnapshotId = null,
            Refs = new Dictionary<string, SnapshotRef>(),
            SnapshotLog = [],
            MetadataLog = [],
            Statistics = [],
            PartitionStatistics = [],
            LastSequenceNumber = 0,
        };

        int replayed = 0;
        foreach (var snapshot in history)
        {
            var operation = snapshot.Summary["operation"];
            if (operation == "replace")
                break;
            if (upgraded && snapshot.FirstRowId is not null && md.FormatVersion < 3)
                md = md.UpgradeFormatVersion(3);

            var (added, removed) = await ChangesAsync(spark, snapshot);
            SnapshotProducer producer;
            if (operation == "append" && removed.Count == 0 && added.All(f => f.Content == FileContent.Data))
            {
                var append = new AppendFiles(_ops.Resolver);
                added.ForEach(f => append.AppendFile(f));
                producer = append;
            }
            else if (added.Concat(removed).All(f => f.Content == FileContent.Data))
            {
                var overwrite = new OverwriteFiles(_ops.Resolver);
                removed.ForEach(f => overwrite.DeleteFile(f));
                added.ForEach(f => overwrite.AddFile(f));
                producer = overwrite;
            }
            else
            {
                var delta = new RowDelta(_ops.Resolver);
                foreach (var f in removed)
                {
                    if (f.Content == FileContent.Data) delta.RemoveRows(f); else delta.RemoveDeletes(f);
                }
                foreach (var f in added)
                {
                    if (f.Content == FileContent.Data) delta.AddRows(f); else delta.AddDeletes(f);
                }
                producer = delta;
            }

            md = await _ops.ApplyAsync(producer, md);
            var ours = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
            string at = $"{table} snapshot {snapshot.SnapshotId} ({operation})";

            var expected = snapshot.Summary.Where(kv => ProducerKey(kv.Key)).OrderBy(kv => kv.Key, StringComparer.Ordinal);
            // Spark's iceberg-version names Iceberg Java, EW's names EW.
            Assert.Equal(IcebergEnvironment.IcebergVersion, ours.Summary[IcebergEnvironment.IcebergVersionKey]);
            var actual = ours.Summary.Where(kv => ProducerKey(kv.Key)).OrderBy(kv => kv.Key, StringComparer.Ordinal);
            Assert.True(expected.SequenceEqual(actual),
                $"{at}: summary{Environment.NewLine}  Spark: {Show(expected)}{Environment.NewLine}  EW:    {Show(actual)}");
            Assert.True((snapshot.FirstRowId, snapshot.AddedRows) == (ours.FirstRowId, ours.AddedRows),
                $"{at}: Spark first-row-id/added-rows {snapshot.FirstRowId}/{snapshot.AddedRows}, EW {ours.FirstRowId}/{ours.AddedRows}");
            Assert.Equal(await RowIdsAsync(spark, snapshot, Corpus.FileSystem), await RowIdsAsync(md, ours, new LocationFileSystem(_ops.Resolver)));
            replayed++;
        }

        Assert.True(replayed > 0);
        if (replayed == history.Count && spark.FormatVersion >= 3)
            Assert.Equal(spark.NextRowId, md.NextRowId);
    }

    /// <summary>The snapshots of main, oldest first.</summary>
    private static List<Snapshot> MainBranchHistory(TableMetadata metadata)
    {
        var byId = metadata.Snapshots.ToDictionary(s => s.SnapshotId);
        var history = new List<Snapshot>();
        for (long? id = metadata.CurrentSnapshotId; id is { } current; id = byId[current].ParentSnapshotId)
            history.Add(byId[current]);
        history.Reverse();
        return history;
    }

    /// <summary>The files <paramref name="snapshot"/> added and removed, as its own manifests record them.</summary>
    private static async Task<(List<DataFile> Added, List<DataFile> Removed)> ChangesAsync(TableMetadata metadata, Snapshot snapshot)
    {
        var fs = Corpus.FileSystem;
        var added = new List<DataFile>();
        var removed = new List<DataFile>();
        foreach (var manifest in await ManifestIO.ReadSnapshotManifestListAsync(fs, metadata, snapshot, default))
        {
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, metadata, snapshot, manifest, default))
            {
                if (entry.SnapshotId != snapshot.SnapshotId)
                    continue;
                // A new file carries no row id of its own: it inherits one from the manifest list.
                if (entry.Status == ManifestEntryStatus.Added)
                    added.Add(entry.DataFile with { FirstRowId = null });
                else if (entry.Status == ManifestEntryStatus.Deleted)
                    removed.Add(entry.DataFile);
            }
        }
        return (added, removed);
    }

    /// <summary>Each live data file's row id, by file name.</summary>
    private static async Task<Dictionary<string, long?>> RowIdsAsync(TableMetadata metadata, Snapshot snapshot, IO.ITableFileSystem fs)
    {
        var ids = new Dictionary<string, long?>(StringComparer.Ordinal);
        foreach (var manifest in await ManifestIO.ReadSnapshotManifestListAsync(fs, metadata, snapshot, default))
        {
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, metadata, snapshot, manifest, default))
            {
                if (entry.Status != ManifestEntryStatus.Deleted && entry.DataFile.Content == FileContent.Data)
                    ids[Path.GetFileName(entry.DataFile.FilePath)] = entry.DataFile.FirstRowId;
            }
        }
        return ids;
    }

    private static string Show(IEnumerable<KeyValuePair<string, string>> summary) =>
        string.Join(", ", summary.Select(kv => $"{kv.Key}={kv.Value}"));
}
