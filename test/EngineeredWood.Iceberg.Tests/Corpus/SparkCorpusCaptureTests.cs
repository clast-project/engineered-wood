// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// The Spark corpus's time-travel, metadata-column and planner captures (<c>rows_by_snapshot</c>,
/// <c>metadata_columns</c>, <c>plan</c>), checked against the committed tables themselves: they cover
/// every snapshot, name only files those snapshots hold, and agree with their own counters. This is
/// what keeps a stale or mis-captured oracle from passing silently until the reader and planner
/// tests that consume these captures arrive.
/// </summary>
public class SparkCorpusCaptureTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.Spark;

    /// <summary>
    /// The plans in which Iceberg Java's planner leaves out a file that holds a matching row: the only
    /// ones whose <c>missed_files</c> may be non-empty. A recapture that adds or loses one fails here.
    /// </summary>
    private static readonly HashSet<(string Table, string Filter)> KnownUnsoundPlans =
    [
        // Java compares UUIDs as signed 64-bit halves; Parquet's bounds are unsigned bytes (#978,
        // apache/iceberg#14216), so the file holding row 1 (and 123e4567-...) is pruned.
        ("t_javatypes", "u = 'f79c3e09-677c-4bbd-a479-3f349cb785e7'"),
        // The same signed order when a file's row groups are merged: the bounds hold in neither order (#1263).
        ("uuid_row_groups", "u = '80000000-0000-4000-8000-000000000003'"),
    ];

    [Theory]
    [MemberData(nameof(IcebergCorpus.SparkTables), MemberType = typeof(IcebergCorpus))]
    public void CapturesCoverEverySnapshot(string table)
    {
        var md = Corpus.Metadata(table);
        var expected = Corpus.Expected(table);
        var snapshots = md.Snapshots.Select(s => s.SnapshotId.ToString(System.Globalization.CultureInfo.InvariantCulture))
            .OrderBy(s => s, StringComparer.Ordinal).ToList();

        Assert.Equal(snapshots, Keys(expected.GetProperty("rows_by_snapshot")));
        Assert.Equal(snapshots, Keys(expected.GetProperty("plan")));

        var filters = expected.GetProperty("plan_filters").EnumerateArray().Select(f => f.GetString()!).ToList();
        Assert.Equal("true", filters[0]);
        foreach (var plans in expected.GetProperty("plan").EnumerateObject())
            Assert.Equal(filters.OrderBy(f => f, StringComparer.Ordinal), Keys(plans.Value));

        // Reading the current snapshot by id is reading the table.
        var atCurrent = expected.GetProperty("rows_by_snapshot").GetProperty(md.CurrentSnapshotId!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(RawRows(expected.GetProperty("rows")), RawRows(atCurrent));
    }

    [Theory]
    [MemberData(nameof(IcebergCorpus.SparkTables), MemberType = typeof(IcebergCorpus))]
    public async Task MetadataColumnsNameTheCurrentFiles(string table)
    {
        var md = Corpus.Metadata(table);
        var expected = Corpus.Expected(table);
        var columns = expected.GetProperty("metadata_columns");
        Assert.Equal(JsonValueKind.Array, columns.ValueKind);
        Assert.Equal(expected.GetProperty("rows").GetArrayLength(), columns.GetArrayLength());
        // The same rows, not only as many: a capture pointing at a deleted row's position would hold that row's
        // id in the file and pass the position check below.
        Assert.Equal(
            expected.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("id").GetInt64()).OrderBy(i => i),
            columns.EnumerateArray().Select(r => r.GetProperty("id").GetInt64()).OrderBy(i => i));

        var live = await LiveFilesAsync(md, md.CurrentSnapshotId!.Value);
        // Spark's files table, whose partition tuples ManifestsMatchSpark holds to the manifests.
        var filesPartition = expected.GetProperty("files").EnumerateArray()
            .Where(f => f.GetProperty("content").GetInt32() == 0)
            .ToDictionary(f => f.GetProperty("file_path").GetString()!,
                f => f.TryGetProperty("partition", out var p) ? JsonSerializer.Serialize(p) : null);
        var ids = new Dictionary<string, List<long?>>(StringComparer.Ordinal);
        var positions = new HashSet<(string, long)>();
        foreach (var row in columns.EnumerateArray())
        {
            string file = row.GetProperty("_file").GetString()!;
            long pos = row.GetProperty("_pos").GetInt64();
            string where = $"{table}: ({file}, {pos})";
            Assert.True(live.TryGetValue(Key(file, null), out var f) && f.Entry.DataFile.Content == FileContent.Data,
                $"{table}: _file {file} is not a live data file");
            Assert.True(pos >= 0 && pos < f.Entry.DataFile.RecordCount, where + " _pos outside the file");
            Assert.Equal(f.SpecId, row.GetProperty("_spec_id").GetInt32());
            Assert.True(positions.Add((file, pos)), where + " twice");
            Assert.Equal(filesPartition[file], row.TryGetProperty("_partition", out var part) ? JsonSerializer.Serialize(part) : null);

            // The row at (_file, _pos) is this row: its id, read from the data file itself.
            if (!ids.TryGetValue(file, out var fileIds))
                ids[file] = fileIds = await ReadIdsAsync(file);
            Assert.True(fileIds[(int)pos] == row.GetProperty("id").GetInt64(), where + $" holds id {fileIds[(int)pos]}");
        }
    }

    /// <summary>A data file's <c>id</c> column, in file order. Every corpus table keeps that column's name.</summary>
    private static async Task<List<long?>> ReadIdsAsync(string location)
    {
        var ids = new List<long?>();
        await foreach (var batch in ReadIdColumnAsync(location))
        {
            switch (batch.Column(0))
            {
                case Apache.Arrow.Int64Array longs:
                    for (int i = 0; i < longs.Length; i++)
                        ids.Add(longs.GetValue(i));
                    break;
                case Apache.Arrow.Int32Array ints:
                    for (int i = 0; i < ints.Length; i++)
                        ids.Add(ints.GetValue(i));
                    break;
                case var other:
                    throw new InvalidDataException($"{location}: id is {other.Data.DataType}");
            }
        }

        return ids;
    }

    /// <summary>A data file's <c>id</c> column, in Parquet, Avro (<c>avro_v3</c>) or ORC (<c>orc_v3</c>).</summary>
    private static async IAsyncEnumerable<Apache.Arrow.RecordBatch> ReadIdColumnAsync(string location)
    {
        var file = new EngineeredWood.IO.Local.LocalRandomAccessFile(Corpus.LocalPath(location));
        if (location.EndsWith(".parquet", StringComparison.Ordinal))
        {
            using var reader = new EngineeredWood.Parquet.ParquetFileReader(file, ownsFile: true);
            await foreach (var batch in reader.ReadAllAsync(["id"]))
                yield return batch;
            yield break;
        }

        EngineeredWood.Iceberg.Data.IRowDataFile rows = location.EndsWith(".avro", StringComparison.Ordinal)
            ? await EngineeredWood.Iceberg.Data.AvroDataFile.OpenAsync(file, location, CancellationToken.None)
            : await EngineeredWood.Iceberg.Data.OrcDataFile.OpenAsync(file, location, CancellationToken.None);
        await using (rows)
        {
            await foreach (var batch in rows.ReadAsync(["id"], CancellationToken.None))
                yield return rows.Conform(batch);
        }
    }

    [Theory]
    [MemberData(nameof(IcebergCorpus.SparkTables), MemberType = typeof(IcebergCorpus))]
    public async Task PlansNameTheSnapshotsFiles(string table)
    {
        var md = Corpus.Metadata(table);
        var expected = Corpus.Expected(table);
        var unsound = new List<(string, string)>();

        foreach (var bySnapshot in expected.GetProperty("plan").EnumerateObject())
        {
            long snapshotId = long.Parse(bySnapshot.Name, System.Globalization.CultureInfo.InvariantCulture);
            var live = await LiveFilesAsync(md, snapshotId);
            var manifests = await ManifestListAsync(md, snapshotId);
            var liveData = live.Values.Where(f => f.Entry.DataFile.Content == FileContent.Data).ToList();

            foreach (var byFilter in bySnapshot.Value.EnumerateObject())
            {
                string where = $"{table} @{bySnapshot.Name} [{byFilter.Name}]";
                var plan = byFilter.Value;
                if (plan.TryGetProperty("error", out var error))
                {
                    // Java binds a filter to the snapshot's schema; the one refusal expected is a column that
                    // snapshot does not have yet.
                    Assert.True(byFilter.Name != "true", where + " the unfiltered plan failed");
                    Assert.StartsWith("org.apache.iceberg.exceptions.ValidationException: Cannot find field", error.GetString());
                    continue;
                }

                var tasks = plan.GetProperty("tasks").EnumerateArray().ToList();
                var planned = new HashSet<string>(StringComparer.Ordinal);
                foreach (var task in tasks)
                {
                    string path = task.GetProperty("data_file").GetString()!;
                    Assert.True(planned.Add(path), $"{where} plans {path} twice");
                    Assert.True(live.TryGetValue(Key(path, null), out var data) && data.Entry.DataFile.Content == FileContent.Data,
                        $"{where} plans {path}, not a live data file");
                    Assert.True(task.GetProperty("spec_id").GetInt32() == data.SpecId, $"{where} {path} spec id");
                    Assert.True(task.GetProperty("record_count").GetInt64() == data.Entry.DataFile.RecordCount, $"{where} {path} record count");

                    foreach (var delete in task.GetProperty("deletes").EnumerateArray())
                    {
                        string deletePath = delete.GetProperty("path").GetString()!;
                        long? offset = delete.GetProperty("content_offset").ValueKind == JsonValueKind.Null
                            ? null : delete.GetProperty("content_offset").GetInt64();
                        Assert.True(live.TryGetValue(Key(deletePath, offset), out var df), $"{where} attaches {deletePath}, not a live delete file");
                        var d = df.Entry.DataFile;
                        Assert.Equal(delete.GetProperty("content").GetString() switch
                        {
                            "POSITION_DELETES" => FileContent.PositionDeletes,
                            "EQUALITY_DELETES" => FileContent.EqualityDeletes,
                            var other => throw new InvalidDataException($"{where}: delete content {other}"),
                        }, d.Content);
                        Assert.True(delete.GetProperty("spec_id").GetInt32() == df.SpecId, $"{where} {deletePath} spec id");
                        Assert.True(delete.GetProperty("record_count").GetInt64() == d.RecordCount, $"{where} {deletePath} record count");
                        var ids = delete.GetProperty("equality_ids");
                        Assert.Equal(ids.ValueKind == JsonValueKind.Null ? [] : ids.EnumerateArray().Select(i => i.GetInt32()).ToList(),
                            d.EqualityIds ?? []);
                        Assert.True(delete.GetProperty("format").GetString() == d.FileFormat.ToString().ToUpperInvariant(), $"{where} {deletePath} format");
                        var contentSize = delete.GetProperty("content_size_in_bytes");
                        Assert.True((contentSize.ValueKind == JsonValueKind.Null ? null : contentSize.GetInt64()) == d.ContentSizeInBytes,
                            $"{where} {deletePath} content_size_in_bytes");
                        var referenced = delete.GetProperty("referenced_data_file");
                        if (referenced.ValueKind != JsonValueKind.Null)
                            Assert.Equal(path, referenced.GetString()); // a file-scoped delete attaches only to its file
                    }
                }

                AssertCounters(plan.GetProperty("metrics"), tasks, live, manifests, where);

                // The unfiltered plan is every live data file.
                if (byFilter.Name == "true")
                {
                    Assert.Equal(liveData.Select(f => f.Entry.DataFile.FilePath).OrderBy(p => p, StringComparer.Ordinal),
                        planned.OrderBy(p => p, StringComparer.Ordinal));
                    Assert.All(tasks, t => Assert.Equal("true", t.GetProperty("residual").GetString()));
                    Assert.True(Counter(plan.GetProperty("metrics"), "skipped-data-files") == 0, where + " skipped-data-files");
                    // With no filter, Java skips only the data manifests that hold no live file (all DELETED entries).
                    Assert.True(Counter(plan.GetProperty("metrics"), "skipped-data-manifests") == manifests.Count(m =>
                        m.Content == ManifestContent.Data && m.AddedDataFilesCount == 0 && m.ExistingDataFilesCount == 0),
                        where + " skipped-data-manifests");
                }

                var missed = plan.GetProperty("missed_files");
                Assert.Equal(JsonValueKind.Array, missed.ValueKind);
                foreach (var m in missed.EnumerateArray())
                {
                    string path = m.GetString()!;
                    Assert.True(live.ContainsKey(Key(path, null)), $"{where} misses {path}, not a live file");
                    Assert.DoesNotContain(path, planned);
                }
                if (missed.GetArrayLength() > 0)
                    unsound.Add((table, byFilter.Name));
            }
        }

        Assert.Equal(KnownUnsoundPlans.Where(p => p.Table == table).OrderBy(p => p.Filter, StringComparer.Ordinal),
            unsound.Distinct().OrderBy(p => p.Item2, StringComparer.Ordinal));
    }

    /// <summary>The UUID plan Java gets wrong misses exactly the file that holds the matching row.</summary>
    [Fact]
    public void JavasUuidMissIsTheFileHoldingTheRow()
    {
        var expected = Corpus.Expected("t_javatypes");
        var md = Corpus.Metadata("t_javatypes");
        var plan = expected.GetProperty("plan").GetProperty(md.CurrentSnapshotId!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture))
            .GetProperty("u = 'f79c3e09-677c-4bbd-a479-3f349cb785e7'");
        string holder = expected.GetProperty("metadata_columns").EnumerateArray()
            .Single(r => r.GetProperty("id").GetInt64() == 1).GetProperty("_file").GetString()!;

        Assert.Empty(plan.GetProperty("tasks").EnumerateArray());
        Assert.Equal([holder], plan.GetProperty("missed_files").EnumerateArray().Select(m => m.GetString()!));
    }

    /// <summary>
    /// The scan report's counters against the tasks and the snapshot's manifests. What Java counts was measured
    /// on this corpus. A delete attached to several tasks counts once per task (spec_evo's spec-0 equality delete).
    /// A DV's size is its blob's. <c>dvs</c>, <c>positional-delete-files</c> and <c>equality-delete-files</c>
    /// count the delete index, not the attached deletes: dv_multi's <c>id &lt; 50</c> indexes three DVs and
    /// attaches one.
    /// </summary>
    private static void AssertCounters(
        JsonElement metrics, List<JsonElement> tasks, Dictionary<string, (ManifestEntry Entry, int SpecId)> live,
        List<ManifestListEntry> manifests, string where)
    {
        void Check(string counter, long expected) =>
            Assert.True(Counter(metrics, counter) == expected, $"{where} {counter}: {Counter(metrics, counter)}, expected {expected}");

        var dataFiles = tasks.Select(t => live[Key(t.GetProperty("data_file").GetString()!, null)].Entry.DataFile).ToList();
        var attached = tasks.SelectMany(t => t.GetProperty("deletes").EnumerateArray())
            .Select(d => live[Key(d.GetProperty("path").GetString()!, d.GetProperty("content_offset").ValueKind == JsonValueKind.Null
                ? null : d.GetProperty("content_offset").GetInt64())].Entry.DataFile)
            .ToList();
        static bool IsDv(DataFile d) => d.FileFormat == FileFormat.Puffin;

        Check("result-data-files", tasks.Count);
        Check("total-file-size-in-bytes", dataFiles.Sum(d => d.FileSizeInBytes));
        Check("result-delete-files", attached.Count);
        Check("total-delete-file-size-in-bytes", attached.Sum(d => IsDv(d) ? d.ContentSizeInBytes!.Value : d.FileSizeInBytes));

        int dataManifests = manifests.Count(m => m.Content == ManifestContent.Data);
        Check("total-data-manifests", dataManifests);
        Check("total-delete-manifests", manifests.Count - dataManifests);
        Check("scanned-data-manifests", dataManifests - Counter(metrics, "skipped-data-manifests"));
        Check("scanned-delete-manifests", manifests.Count - dataManifests - Counter(metrics, "skipped-delete-manifests"));

        // The delete index: what the deletes it holds add up to, and that it holds every attached delete.
        long indexed = Counter(metrics, "indexed-delete-files");
        Check("indexed-delete-files", Counter(metrics, "dvs") + Counter(metrics, "positional-delete-files") + Counter(metrics, "equality-delete-files"));
        var distinct = attached.Distinct().ToList();
        Assert.True(Counter(metrics, "dvs") >= distinct.Count(IsDv), where + " dvs below the attached DVs");
        Assert.True(Counter(metrics, "positional-delete-files") >= distinct.Count(d => d.Content == FileContent.PositionDeletes && !IsDv(d)),
            where + " positional-delete-files below the attached ones");
        Assert.True(Counter(metrics, "equality-delete-files") >= distinct.Count(d => d.Content == FileContent.EqualityDeletes),
            where + " equality-delete-files below the attached ones");
        int liveDeletes = live.Values.Count(f => f.Entry.DataFile.Content != FileContent.Data);
        Assert.True(indexed + Counter(metrics, "skipped-delete-files") <= liveDeletes, where + " indexed + skipped exceeds the live deletes");
        Assert.True(tasks.Count + Counter(metrics, "skipped-data-files") <= live.Count - liveDeletes, where + " result + skipped exceeds the live data files");
    }

    private static long Counter(JsonElement metrics, string name) => metrics.GetProperty(name).GetInt64();

    private static async Task<List<ManifestListEntry>> ManifestListAsync(TableMetadata md, long snapshotId) =>
        await ManifestIO.ReadSnapshotManifestListAsync(Corpus.FileSystem, md, md.Snapshots.Single(s => s.SnapshotId == snapshotId), default);

    private static string Key(string path, long? offset) => offset is { } o ? $"{path}@{o}" : path;

    /// <summary>A snapshot's live files (data and delete), keyed by path and, for a DV, its offset.</summary>
    private static async Task<Dictionary<string, (ManifestEntry Entry, int SpecId)>> LiveFilesAsync(TableMetadata md, long snapshotId)
    {
        var snapshot = md.Snapshots.Single(s => s.SnapshotId == snapshotId);
        var fs = Corpus.FileSystem;
        var files = new Dictionary<string, (ManifestEntry, int)>(StringComparer.Ordinal);
        foreach (var mle in await ManifestIO.ReadSnapshotManifestListAsync(fs, md, snapshot, default))
        {
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, md, snapshot, mle, default))
            {
                if (entry.Status != ManifestEntryStatus.Deleted)
                    files.Add(Key(entry.DataFile.FilePath, entry.DataFile.ContentOffset), (entry, mle.PartitionSpecId));
            }
        }

        return files;
    }

    private static List<string> Keys(JsonElement obj) =>
        obj.EnumerateObject().Select(p => p.Name).OrderBy(k => k, StringComparer.Ordinal).ToList();

    /// <summary>Each row as compact JSON: the raw text carries its nesting depth's indentation.</summary>
    private static List<string> RawRows(JsonElement rows) =>
        rows.EnumerateArray().Select(r => JsonSerializer.Serialize(r)).ToList();
}
