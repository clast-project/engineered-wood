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

        var live = await LiveFilesAsync(md, md.CurrentSnapshotId!.Value);
        var positions = new HashSet<(string, long)>();
        foreach (var row in columns.EnumerateArray())
        {
            string file = row.GetProperty("_file").GetString()!;
            long pos = row.GetProperty("_pos").GetInt64();
            Assert.True(live.TryGetValue(Key(file, null), out var f) && f.Entry.DataFile.Content == FileContent.Data,
                $"{table}: _file {file} is not a live data file");
            Assert.True(pos >= 0 && pos < f.Entry.DataFile.RecordCount, $"{table}: _pos {pos} outside {file}");
            Assert.Equal(f.SpecId, row.GetProperty("_spec_id").GetInt32());
            Assert.True(positions.Add((file, pos)), $"{table}: ({file}, {pos}) twice");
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
            var live = await LiveFilesAsync(md, long.Parse(bySnapshot.Name, System.Globalization.CultureInfo.InvariantCulture));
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
                        var referenced = delete.GetProperty("referenced_data_file");
                        if (referenced.ValueKind != JsonValueKind.Null)
                            Assert.Equal(path, referenced.GetString()); // a file-scoped delete attaches only to its file
                    }
                }

                // The counters agree with the tasks, and the unfiltered plan is every live data file.
                var metrics = plan.GetProperty("metrics");
                Assert.True(metrics.GetProperty("result-data-files").GetInt32() == tasks.Count, where + " result-data-files");
                Assert.True(metrics.GetProperty("result-data-files").GetInt32() + metrics.GetProperty("skipped-data-files").GetInt32() <= liveData.Count,
                    where + " result + skipped exceeds the live data files");
                if (byFilter.Name == "true")
                {
                    Assert.Equal(liveData.Select(f => f.Entry.DataFile.FilePath).OrderBy(p => p, StringComparer.Ordinal),
                        planned.OrderBy(p => p, StringComparer.Ordinal));
                    Assert.All(tasks, t => Assert.Equal("true", t.GetProperty("residual").GetString()));
                    Assert.Equal(0, metrics.GetProperty("skipped-data-files").GetInt32());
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
