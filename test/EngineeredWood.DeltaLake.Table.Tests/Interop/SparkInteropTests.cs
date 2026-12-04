// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Numerics;
using System.Runtime.InteropServices;
using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.ChangeDataFeed;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Schema;
using EngineeredWood.DeltaLake.DeletionVectors;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;

namespace EngineeredWood.DeltaLake.Table.Tests.Interop;

/// <summary>
/// <para><b>Tier 3</b> external validation against the Delta reference implementation. See
/// <see cref="Spark"/> for setup and cost.</para>
///
/// <para>These tests deliberately do NOT duplicate tier 1. Each one covers something delta-rs
/// structurally cannot: reading the legacy column-mapping protocol, <c>DESCRIBE DETAIL</c>,
/// clustering metadata, Spark <i>mutating</i> an EW-written table, or data skipping with the count of
/// files actually touched. Anything delta-rs can check belongs in <see cref="DeltaRsInteropTests"/>,
/// which runs in seconds.</para>
/// </summary>
[Collection("Interop")]
public class SparkInteropTests : IDisposable
{
    private readonly string _tempDir;

    public SparkInteropTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_spark_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
        {
            try { Directory.Delete(_tempDir, recursive: true); } catch { }
        }
    }

    private static Apache.Arrow.Schema IdRegionSchema { get; } = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field("region", StringType.Default, false))
        .Build();

    private static RecordBatch IdRegionBatch(long[] ids, string[] regions)
    {
        var idArray = new Int64Array.Builder().AppendRange(ids).Build();
        var regionBuilder = new StringArray.Builder();
        foreach (string r in regions)
            regionBuilder.Append(r);
        return new RecordBatch(IdRegionSchema, [idArray, regionBuilder.Build()], ids.Length);
    }

    private static async Task<List<(long Id, string Region)>> ReadAllViaEw(DeltaTable table)
    {
        var rows = new List<(long, string)>();
        await foreach (var batch in table.ReadAllAsync())
        {
            var ids = (Int64Array)batch.Column("id");
            var regions = (StringArray)batch.Column("region");
            for (int i = 0; i < batch.Length; i++)
                rows.Add((ids.GetValue(i)!.Value, regions.GetString(i)));
        }

        rows.Sort();
        return rows;
    }

    private static List<(long Id, string Region)> RowsFromJson(JsonElement result)
    {
        var rows = new List<(long, string)>();
        foreach (var row in result.GetProperty("rows").EnumerateArray())
            rows.Add((row.GetProperty("id").GetInt64(), row.GetProperty("region").GetString()!));

        rows.Sort();
        return rows;
    }

    /// <summary>Creates an EW table with the standard schema and one batch of rows.</summary>
    private async Task<DeltaTable> CreateEwTable(
        long[] ids,
        string[] regions,
        ColumnMappingMode columnMapping = ColumnMappingMode.None,
        IReadOnlyList<string>? clusteringColumns = null)
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var table = await DeltaTable.CreateAsync(
            fs, IdRegionSchema, columnMappingMode: columnMapping, clusteringColumns: clusteringColumns);
        await table.WriteAsync([IdRegionBatch(ids, regions)]);
        return table;
    }

    // ── Baseline + protocol shape ──

    /// <summary>
    /// EW writes, the reference implementation reads. Also asserts the protocol shape as Spark
    /// resolves it, via DESCRIBE DETAIL — a surface tier 1 does not have at all.
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_SimpleTable_SparkReadsSameRowsAndProtocol()
    {
        Spark.Require();

        await using var table = await CreateEwTable([1, 2, 3], ["us", "eu", "us"]);

        var result = Spark.Invoke("read", new { path = _tempDir });

        Assert.Equal(3, result.GetProperty("row_count").GetInt32());
        Assert.Equal(await ReadAllViaEw(table), RowsFromJson(result));

        var detail = result.GetProperty("detail");
        Assert.Equal("delta", detail.GetProperty("format").GetString());
        Assert.Empty(detail.GetProperty("partition_columns").EnumerateArray());
        // A plain table must not silently declare features it does not need — over-declaring locks
        // out readers for no reason, and is invisible without an engine that resolves features.
        Assert.Equal(1, detail.GetProperty("min_reader_version").GetInt32());
        Assert.Equal(2, detail.GetProperty("min_writer_version").GetInt32());
    }

    /// <summary>
    /// <para>EW writes a FLOAT and a DOUBLE column; the reference implementation must decode the
    /// values, not merely plan the scan. Every other schema in this tier is integers and strings, so
    /// until this test existed Spark had never been asked to materialize a floating-point column EW
    /// wrote — and EW's default encoding for one was BYTE_STREAM_SPLIT, which Spark's vectorized
    /// reader rejects outright (issue #269).</para>
    ///
    /// <para>This looks like something tier 1 covers, and it is not: delta-rs, DuckDB and PyArrow all
    /// decode BYTE_STREAM_SPLIT without complaint, so every cheaper oracle passed while the files were
    /// unreadable by the most widely deployed one. The distinguishing capability here is Spark's
    /// VECTORIZED reader specifically, which is a separate decoder from the parquet-java path Spark
    /// falls back to, and it is on by default.</para>
    ///
    /// <para>Note where the failure lands: Spark reads the log, prunes on our stats and reports the
    /// right row count before throwing, so a row-count-only assertion passes on an unreadable table.
    /// The values must be compared for this test to bite. They are also chosen distinct enough that
    /// the writer's dictionary declines them, so the fallback encoding — the thing under test —
    /// is what actually reaches the file.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_FloatAndDoubleColumns_SparkDecodesTheValues()
    {
        Spark.Require();

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("f32", FloatType.Default, false))
            .Field(new Field("f64", DoubleType.Default, false))
            .Build();

        long[] ids = [1, 2, 3, 4, 5, 6, 7, 8];
        float[] f32 = [0.25f, 1.75f, -2.5f, 3.125f, 4.5f, -5.75f, 6.0f, 7.875f];
        double[] f64 = [0.25, 1.75, -2.5, 3.125, 4.5, -5.75, 6.0, 7.875];

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, schema);
        await table.WriteAsync(
        [
            new RecordBatch(
                schema,
                [
                    new Int64Array.Builder().AppendRange(ids).Build(),
                    new FloatArray.Builder().AppendRange(f32).Build(),
                    new DoubleArray.Builder().AppendRange(f64).Build(),
                ],
                ids.Length),
        ]);

        var result = Spark.Invoke("read", new { path = _tempDir });

        Assert.Equal(ids.Length, result.GetProperty("row_count").GetInt32());

        var decoded = new List<(long Id, float F32, double F64)>();
        foreach (var row in result.GetProperty("rows").EnumerateArray())
        {
            decoded.Add((
                row.GetProperty("id").GetInt64(),
                row.GetProperty("f32").GetSingle(),
                row.GetProperty("f64").GetDouble()));
        }

        decoded.Sort();
        Assert.Equal(
            Enumerable.Range(0, ids.Length).Select(i => (ids[i], f32[i], f64[i])).ToList(),
            decoded);
    }

    /// <summary>
    /// <para>Two independent EW handles blind-append concurrently (slice 9 step 3). The second holds a
    /// stale snapshot, so its commit collides and REBASES onto the winner through the optimistic-
    /// concurrency loop rather than failing. The reference implementation must then read all rows.</para>
    ///
    /// <para>This is the one cross-engine surface the OCC work touches. The race logic itself is
    /// single-process and unit-tested, but the ARTIFACT a rebase leaves on disk had never been read by
    /// a foreign engine. The claim being measured is that a rebased commit is byte-for-byte an ordinary
    /// sequential commit (same add action, next version number) with nothing special for Spark to
    /// interpret — if a rebase ever mis-numbered a commit or duplicated an action, the row count here
    /// would be wrong. A round-trip through EW alone could not catch that.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwConcurrentAppends_Rebased_SparkReadsAllRows()
    {
        Spark.Require();

        await using (var setup = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdRegionSchema))
        {
            await setup.WriteAsync([IdRegionBatch([1], ["us"])]);
        }

        // Two handles at the same base version; each blind-appends without seeing the other.
        await using var tableA = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        await using var tableB = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        long baseVersion = tableA.CurrentSnapshot.Version;

        long vA = await tableA.WriteAsync([IdRegionBatch([2], ["eu"])]);
        long vB = await tableB.WriteAsync([IdRegionBatch([3], ["apac"])]); // stale -> collides -> rebases

        Assert.Equal(baseVersion + 1, vA);
        Assert.Equal(baseVersion + 2, vB); // landed one version past the winner, not thrown

        var result = Spark.Invoke("read", new { path = _tempDir });
        Assert.Equal(3, result.GetProperty("row_count").GetInt32());
        Assert.Equal([(1L, "us"), (2L, "eu"), (3L, "apac")], RowsFromJson(result));
    }

    /// <summary>
    /// <para>The BUFFERED-TRANSACTION flagship (slice 9 buffered seam): a schema ALTER (ADD COLUMN), an
    /// eagerly-written INSERT under the pending schema, and a deletion-vector DELETE are fused into ONE atomic
    /// Delta version via <c>ComputeAddColumn</c> + <c>WriteDataFilesAsync</c> +
    /// <c>ComputeDeletionVectorActionsAsync</c> + <c>CommitDataFilesAsync(extraActions:)</c>. The reference
    /// implementation must read the single commit correctly: the new column NULL-backfilled on the old files,
    /// valued on the new file, and the DV-deleted row gone.</para>
    ///
    /// <para>This is the cross-engine claim the seam rests on — that a fused metaData + add + DV-remove commit
    /// is a spec-legal ordinary version, not something only EW can interpret. A round-trip through EW alone
    /// could not catch a mis-shaped commit (a stray second metaData, an add referencing the pending schema
    /// Spark doesn't know, a DV a foreign reader ignores). Spark 4.0 supports deletion vectors, so the deleted
    /// row being absent here proves the fused DV lands for a foreign reader too.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwFusedAlterInsertDelete_SparkReadsOneAtomicVersion()
    {
        Spark.Require();

        var baseSchema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("value", StringType.Default, true))
            .Build();

        await using var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), baseSchema, enableDeletionVectors: true);
        await table.WriteAsync([new RecordBatch(baseSchema,
        [
            new Int64Array.Builder().Append(1).Append(2).Append(3).Append(4).Append(5).Build(),
            new StringArray.Builder().Append("v1").Append("v2").Append("v3").Append("v4").Append("v5").Build(),
        ], 5)]);
        var pinned = table.CurrentSnapshot; // v1: ids 1..5, one file

        // ALTER ADD COLUMN extra INT — computed, not committed
        var change = table.ComputeAddColumn(new Field("extra", Int32Type.Default, true));

        // INSERT (6, 7) under the pending schema — file written now, add deferred
        var widened = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("value", StringType.Default, true))
            .Field(new Field("extra", Int32Type.Default, true))
            .Build();
        var files = await table.WriteDataFilesAsync([new RecordBatch(widened,
        [
            new Int64Array.Builder().Append(6).Append(7).Build(),
            new StringArray.Builder().Append("v6").Append("v7").Build(),
            new Int32Array.Builder().Append(60).Append(70).Build(),
        ], 2)], schemaOverride: change.NewSchema);

        // DELETE WHERE id = 2 — position 1 of ordinal 0 in the pinned snapshot
        var (dvActions, _) = await table.ComputeDeletionVectorActionsAsync(
            new Dictionary<int, IReadOnlyCollection<long>> { [0] = new long[] { 1 } }, resolveAgainst: pinned);

        var extra = new List<DeltaLake.Actions.DeltaAction>();
        extra.AddRange(change.Actions);
        extra.AddRange(dvActions);
        long committed = await table.CommitDataFilesAsync(files, DeltaWriteMode.Append,
            extraActions: extra, expectedVersion: pinned.Version, operation: "TRANSACTION");
        Assert.Equal(pinned.Version + 1, committed); // ONE version past the pin

        // Spark reads the fused commit: id 2 gone, extra NULL-backfilled on old rows, valued on new rows.
        var result = Spark.Invoke("read", new { path = _tempDir });
        Assert.Equal(6, result.GetProperty("row_count").GetInt32());
        var seen = new Dictionary<long, int?>();
        foreach (var row in result.GetProperty("rows").EnumerateArray())
        {
            long id = row.GetProperty("id").GetInt64();
            var extraProp = row.GetProperty("extra");
            seen[id] = extraProp.ValueKind == JsonValueKind.Null ? null : extraProp.GetInt32();
        }
        Assert.Equal(new long[] { 1, 3, 4, 5, 6, 7 }, seen.Keys.OrderBy(k => k).ToArray());
        Assert.Null(seen[1]);
        Assert.Null(seen[5]);
        Assert.Equal(60, seen[6]);
        Assert.Equal(70, seen[7]);
    }

    /// <summary>
    /// <para>The Databricks row-level-concurrency artifact — a UNIONED deletion vector from two concurrent
    /// EW deletes of disjoint rows of the SAME file (slice 9 Layer 3 sub-problem A) — read by a DV-capable
    /// engine. Two EW handles delete the first and last of three rows in one file; the loser rebases its DV
    /// onto the winner's, so the file ends up carrying DV {0, 2}. Spark must apply that union and return
    /// only the middle row.</para>
    ///
    /// <para>This is the cross-engine half tier 1 cannot cover: deltalake 1.6.2's reader does not support
    /// deletion vectors and refuses the table (its counterpart pins that safe refusal). Spark 4.0 does
    /// support them, so this is where the claim "the resulting DV is spec-legal and reads correctly" is
    /// actually measured — the union masks exactly the two deleted positions, not all-or-nothing.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_UnionedDeletionVector_SparkReadsSurvivingRow()
    {
        Spark.Require();

        await using (var setup = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdRegionSchema, enableDeletionVectors: true))
        {
            await setup.WriteAsync([IdRegionBatch([5, 7, 9], ["us", "eu", "us"])]); // one file, rows 0/1/2
        }

        await using var tableA = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        await using var tableB = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));

        var (_, vA) = await tableA.DeleteAsync(DeleteId(5)); // pos 0
        var (_, vB) = await tableB.DeleteAsync(DeleteId(9)); // pos 2 — stale, collides, DV-union rebase
        Assert.True(vB > vA);

        await using var reader = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        Assert.Equal([(7L, "eu")], await ReadAllViaEw(reader)); // EW applies the union

        var result = Spark.Invoke("read", new { path = _tempDir });
        Assert.Equal(1, result.GetProperty("row_count").GetInt32());
        Assert.Equal([(7L, "eu")], RowsFromJson(result)); // Spark applies it too
    }

    /// <summary>
    /// <para>EW appends to a row-tracking table (<c>delta.enableRowTracking=true</c>); the reference engine
    /// reads back each row's stable id via Delta's <c>_metadata.row_id</c> generated column. Two appends
    /// (2 rows then 1) span two files, so the ids come from BOTH files' <c>add.baseRowId</c> plus physical
    /// position — 0,1 in the first file, 2 in the second — with no materialized column on disk.</para>
    ///
    /// <para>This is the cross-engine claim that matters for Milestone 1: EW's freshly-appended
    /// <c>baseRowId</c> / <c>defaultRowCommitVersion</c> are spec-correct, so a conformant reader derives the
    /// intended stable ids. A round-trip through EW alone cannot prove it — EW does not itself expose row ids
    /// yet, and it would agree with its own (possibly wrong) convention. Spark computing 0,1,2 with no gaps or
    /// duplicates is the actual measurement.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwAppended_RowTracking_SparkReadsBaseRowIdPositionIds()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var table = await DeltaTable.CreateAsync(fs, IdRegionSchema, enableRowTracking: true))
        {
            await table.WriteAsync([IdRegionBatch([10, 20], ["us", "eu"])]);   // file 0: row ids 0, 1
            await table.WriteAsync([IdRegionBatch([30], ["apac"])]);           // file 1: row id 2
        }

        var result = Spark.Invoke("read_row_ids", new { path = _tempDir });

        var rowIds = result.GetProperty("row_ids").EnumerateArray().Select(e => e.GetInt64()).ToList();
        Assert.Equal([0L, 1L, 2L], rowIds); // contiguous, unique -> baseRowId + position across both files

        // Spark must actually recognize the writer feature to expose the metadata column.
        var features = result.GetProperty("detail").GetProperty("table_features")
            .EnumerateArray().Select(e => e.GetString()).ToList();
        Assert.Contains("rowTracking", features);
    }

    /// <summary>
    /// <para>Milestone 2: a copy-on-write UPDATE on a row-tracking table must PRESERVE each surviving row's
    /// stable id by materializing it into the declared hidden column. EW appends ids 0,1,2, then updates the
    /// middle row (region eu → EU) — which rewrites the whole file and REORDERS rows (the matched row moves to
    /// physical position 0). Spark reads each row's <c>_metadata.row_id</c>.</para>
    ///
    /// <para>This is the measurement that distinguishes correct materialization from the fallback: if EW wrote
    /// the materialized column under the wrong physical name (or not at all), Spark would fall back to the new
    /// file's <c>baseRowId + position</c> and read a DIFFERENT, reordered id set. Reading the ORIGINAL ids back
    /// (id 10→0, 20→1, 30→2) proves the materialized column is present, correctly named, and correctly valued.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwUpdated_RowTracking_SparkReadsPreservedIds()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var table = await DeltaTable.CreateAsync(fs, IdRegionSchema, enableRowTracking: true))
        {
            await table.WriteAsync([IdRegionBatch([10, 20, 30], ["us", "eu", "apac"])]); // ids 0,1,2

            // UPDATE the eu row (id 20) → region "EU": a copy-on-write rewrite of the single file.
            await table.UpdateAsync(
                b =>
                {
                    var region = (StringArray)b.Column("region");
                    var mask = new BooleanArray.Builder();
                    for (int i = 0; i < region.Length; i++)
                        mask.Append(region.GetString(i) == "eu");
                    return mask.Build();
                },
                b =>
                {
                    var region = new StringArray.Builder();
                    for (int i = 0; i < b.Length; i++)
                        region.Append("EU");
                    return new RecordBatch(IdRegionSchema, [b.Column("id"), region.Build()], b.Length);
                });
        }

        var result = Spark.Invoke("read_row_ids", new { path = _tempDir });
        var idToRowId = result.GetProperty("rows").EnumerateArray()
            .ToDictionary(r => r.GetProperty("id").GetInt64(), r => r.GetProperty("row_id").GetInt64());

        Assert.Equal(0L, idToRowId[10]);
        Assert.Equal(1L, idToRowId[20]); // the UPDATED row keeps its original id through the rewrite
        Assert.Equal(2L, idToRowId[30]);
    }

    /// <summary>
    /// <para>The same preservation claim as <see cref="EwUpdated_RowTracking_SparkReadsPreservedIds"/> on a
    /// PARTITIONED table, and updated TWICE. Both differences are load-bearing.</para>
    ///
    /// <para>Partitioning changes how EW builds each file's read column list: it names the schema's fields
    /// explicitly instead of reading every column, and the hidden materialized row-tracking columns are not
    /// schema fields. A single UPDATE cannot see the difference — its source is a fresh append, whose ids come
    /// from <c>baseRowId + position</c> with no materialized column to miss. Only the SECOND rewrite has to
    /// read materialized ids back off the first one's output. Before the read path was taught to ask for those
    /// columns, this test read 3,4,5: the ids were re-derived from the rewritten file's own fresh
    /// <c>baseRowId</c>, so every row silently changed identity while keeping its data.</para>
    ///
    /// <para>Spark is the oracle that makes it a conformance claim rather than EW agreeing with itself — it
    /// resolves <c>_metadata.row_id</c> from the declared materialized column independently.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwUpdatedTwice_RowTracking_Partitioned_SparkReadsPreservedIds()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var table = await DeltaTable.CreateAsync(
            fs, IdValueRegionSchema, partitionColumns: ["region"], enableRowTracking: true))
        {
            // One partition -> one file: ids 0,1,2. The partitioning, not the file fan-out, is under test.
            await table.WriteAsync([IdValueRegionBatch([10, 20, 30], ["a", "b", "c"], ["us", "us", "us"])]);

            await UpdateValueAsync(table, "b", "B"); // rewrite 1: materializes ids 0,1,2
            await UpdateValueAsync(table, "a", "A"); // rewrite 2: must READ those back
        }

        var idToRowId = RowIdsById(Spark.Invoke("read_row_ids", new { path = _tempDir }));
        Assert.Equal(0L, idToRowId[10]);
        Assert.Equal(1L, idToRowId[20]);
        Assert.Equal(2L, idToRowId[30]);
    }

    /// <summary>
    /// The partitioned double-rewrite preservation claim again, under NAME-mode column mapping — the other
    /// branch of the same read-path column list, where the schema's fields resolve to physical
    /// <c>col-&lt;guid&gt;</c> names before the file is read. The materialized row-tracking columns carry their
    /// own declared physical names and are NOT part of that mapping, so they have to survive a code path that
    /// translates every other column. Spark reads the ids through both the column mapping and the row-tracking
    /// materialization at once.
    /// </summary>
    [SkippableFact]
    public async Task EwUpdatedTwice_RowTracking_MappedPartitioned_SparkReadsPreservedIds()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var table = await DeltaTable.CreateAsync(
            fs, IdValueRegionSchema, partitionColumns: ["region"],
            columnMappingMode: ColumnMappingMode.Name, enableRowTracking: true))
        {
            await table.WriteAsync([IdValueRegionBatch([10, 20, 30], ["a", "b", "c"], ["us", "us", "us"])]);

            await UpdateValueAsync(table, "b", "B");
            await UpdateValueAsync(table, "a", "A");
        }

        var idToRowId = RowIdsById(Spark.Invoke("read_row_ids", new { path = _tempDir }));
        Assert.Equal(0L, idToRowId[10]);
        Assert.Equal(1L, idToRowId[20]);
        Assert.Equal(2L, idToRowId[30]);
    }

    /// <summary>
    /// <para>The read-side conformance claim: EW's own <c>ReadAllWithRowTrackingAsync</c> must resolve every
    /// row's <c>_metadata.row_id</c> and <c>_metadata.row_commit_version</c> to the SAME values Spark
    /// resolves for the same rows. Every other row-tracking interop test measures what EW WRITES; this is the
    /// first that measures what EW READS, which is a separate claim — EW could write a spec-correct
    /// materialized column and still resolve it wrongly on the way back (prefer the wrong override, mis-handle
    /// the null fallback, count surviving rows instead of physical positions).</para>
    ///
    /// <para>The table deliberately mixes both resolution paths in one read: the UPDATE rewrites the first
    /// file, so its rows' ids come from the MATERIALIZED column, while the second file's are still
    /// <c>baseRowId + position</c>. Asserting agreement row by row — rather than against hardcoded 0,1,2 —
    /// is what makes Spark the oracle instead of a second opinion on EW's own convention.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwReadsRowTracking_MatchesSparksRowIdAndCommitVersion()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        var ewTracking = new Dictionary<long, (long? RowId, long? Version)>();

        await using (var table = await DeltaTable.CreateAsync(fs, IdRegionSchema, enableRowTracking: true))
        {
            await table.WriteAsync([IdRegionBatch([10, 20], ["us", "eu"])]); // file 0: ids 0,1
            await table.WriteAsync([IdRegionBatch([30], ["apac"])]);         // file 1: id 2

            // Rewrites file 0 only -> its ids become materialized; file 1's stay positional.
            await table.UpdateAsync(
                b =>
                {
                    var region = (StringArray)b.Column("region");
                    var mask = new BooleanArray.Builder();
                    for (int i = 0; i < region.Length; i++)
                        mask.Append(region.GetString(i) == "eu");
                    return mask.Build();
                },
                b =>
                {
                    var region = new StringArray.Builder();
                    for (int i = 0; i < b.Length; i++)
                        region.Append("EU");
                    return new RecordBatch(IdRegionSchema, [b.Column("id"), region.Build()], b.Length);
                });

            await foreach (var batch in table.ReadAsync(new DeltaReadOptions { Metadata = DeltaRowMetadata.RowTracking }))
            {
                var ids = (Int64Array)batch.Column("id");
                var rowIds = (Int64Array)batch.Column(
                    EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig.RowIdColumnName);
                var versions = (Int64Array)batch.Column(
                    EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig.RowCommitVersionColumnName);
                for (int i = 0; i < batch.Length; i++)
                {
                    ewTracking[ids.GetValue(i)!.Value] = (
                        rowIds.IsNull(i) ? null : rowIds.GetValue(i),
                        versions.IsNull(i) ? null : versions.GetValue(i));
                }
            }
        }

        static long? Val(System.Text.Json.JsonElement row, string name) =>
            row.GetProperty(name).ValueKind == System.Text.Json.JsonValueKind.Null
                ? null : row.GetProperty(name).GetInt64();

        var sparkTracking = Spark.Invoke("read_row_ids", new { path = _tempDir })
            .GetProperty("rows").EnumerateArray()
            .ToDictionary(
                r => r.GetProperty("id").GetInt64(),
                r => (RowId: Val(r, "row_id"), Version: Val(r, "row_commit_version")));

        Assert.Equal(sparkTracking.Count, ewTracking.Count);
        foreach (var (id, expected) in sparkTracking.OrderBy(kv => kv.Key))
            Assert.Equal(expected, ewTracking[id]); // EW's resolution == Spark's, row by row

        // Guard against agreeing vacuously: all three rows are present, with the ids the mixed
        // materialized/positional table is supposed to produce.
        Assert.Equal(3, sparkTracking.Count);
        Assert.Equal([0L, 1L, 2L], sparkTracking.Values.Select(v => v.RowId!.Value).OrderBy(v => v).ToArray());
    }

    // ── the FOREIGN → EW direction: a row-tracking table Spark created, wrote, and materialized ──
    //
    // Everything above measures EW's output. These measure EW against SPARK's output, which is the
    // direction that exercises what EW cannot control: Spark picks its own materialized column names
    // (measured: `_row-id-col-<uuid>` / `_row-commit-version-col-<uuid>` -- HYPHENATED, unlike EW's own
    // `_row_id_<hex>`), its own high-water mark, and its own rewrite layout.
    //
    // The setup below is deliberately post-UPDATE, because that is the only shape where the two possible
    // readings differ: Spark's UPDATE rewrites the file, so the survivors' ids live in the MATERIALIZED
    // column (0,1,2) while the new file's own baseRowId is 3. A reader that ignores the materialized column
    // reports 3,4,5 -- every row silently renamed. A fresh append cannot distinguish the two.

    /// <summary>Spark creates a row-tracking table, writes three rows, then UPDATEs one — which rewrites the
    /// file and materializes every survivor's original id under Spark's own column name. Returns Spark's
    /// view of each row's stable id.</summary>
    private async Task<Dictionary<long, long>> WriteSparkRowTrackingTableWithMaterializedIdsAsync()
    {
        var written = Spark.Invoke("write", new
        {
            path = _tempDir,
            schema = "id long, region string",
            rows = new object[]
            {
                new object[] { 10L, "us" }, new object[] { 20L, "eu" }, new object[] { 30L, "apac" },
            },
            options = new Dictionary<string, string> { ["delta.enableRowTracking"] = "true" },
            sql = new[] { "UPDATE delta.`{path}` SET region = 'EU' WHERE region = 'eu'" },
        });

        // Spark must actually have enabled the feature and declared BOTH materialized column names — without
        // them EW would (correctly) refuse to rewrite, and the tests below would be measuring the refusal.
        var properties = written.GetProperty("detail").GetProperty("properties");
        Assert.Equal("true", properties.GetProperty(
            EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig.EnableKey).GetString());
        foreach (string key in new[]
        {
            EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig.MaterializedRowIdColumnNameKey,
            EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig.MaterializedRowCommitVersionColumnNameKey,
        })
        {
            Assert.False(string.IsNullOrEmpty(properties.GetProperty(key).GetString()));
        }

        var ids = RowIdsById(Spark.Invoke("read_row_ids", new { path = _tempDir }));
        Assert.Equal([0L, 1L, 2L], ids.Values.OrderBy(v => v).ToArray());

        // The setup is only meaningful if those ids are MATERIALIZED rather than positional. Spark's UPDATE
        // rewrote the file, so what it left behind starts past the ids it reports — meaning 0,1,2 cannot be
        // derived from baseRowId + position and can only have come from the hidden column. Asserted, not
        // assumed: if a future Spark stopped materializing here, every test below would quietly degrade into
        // a positional check that proves nothing.
        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        foreach (var add in table.CurrentSnapshot.ActiveFiles.Values)
            Assert.True(add.BaseRowId >= 3, $"expected a rewritten file past id 2, got baseRowId {add.BaseRowId}");

        return ids;
    }

    /// <summary>
    /// EW READS a foreign row-tracking table and resolves the same stable ids Spark does. The materialized
    /// column is Spark-named and Spark-valued — EW has to find it through the table's declared property
    /// rather than by any convention of its own — and must resolve it in preference to the file's
    /// <c>baseRowId</c>, which after Spark's rewrite points somewhere else entirely.
    /// </summary>
    [SkippableFact]
    public async Task SparkWritten_RowTracking_EwReadsTheSameStableIds()
    {
        Spark.Require();

        var sparkIds = await WriteSparkRowTrackingTableWithMaterializedIdsAsync();

        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));

        var ewIds = new Dictionary<long, long?>();
        await foreach (var batch in table.ReadAsync(new DeltaReadOptions { Metadata = DeltaRowMetadata.RowTracking }))
        {
            var ids = (Int64Array)batch.Column("id");
            var rowIds = (Int64Array)batch.Column(
                EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig.RowIdColumnName);
            for (int i = 0; i < batch.Length; i++)
                ewIds[ids.GetValue(i)!.Value] = rowIds.IsNull(i) ? null : rowIds.GetValue(i);
        }

        Assert.Equal(sparkIds.Count, ewIds.Count);
        foreach (var (id, expected) in sparkIds.OrderBy(kv => kv.Key))
            Assert.Equal(expected, ewIds[id]);

        // Spark's hidden column must not leak into an ordinary read either.
        await foreach (var batch in table.ReadAllAsync())
            Assert.Equal(["id", "region"], batch.Schema.FieldsList.Select(f => f.Name).ToArray());
    }

    /// <summary>
    /// The claim item 5 exists for, and the one this effort had never measured: EW REWRITES a table whose ids
    /// a FOREIGN engine materialized, and every row keeps the identity Spark gave it. EW must read Spark's
    /// materialized values, carry them through its own copy-on-write UPDATE, and write them back under
    /// Spark's column name — then Spark, reading its own table afterwards, must still recognize every row.
    /// <para>The row EW updates is deliberately NOT the row Spark updated, so the result distinguishes
    /// "carried the materialized column through" from "happened to leave the file alone".</para>
    /// </summary>
    [SkippableFact]
    public async Task SparkWritten_RowTracking_EwUpdatePreservesSparksMaterializedIds()
    {
        Spark.Require();

        var sparkIds = await WriteSparkRowTrackingTableWithMaterializedIdsAsync();

        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir)))
        {
            // EW rewrites the file again, updating the 'us' row Spark did not touch.
            await table.UpdateAsync(
                b =>
                {
                    var region = (StringArray)b.Column("region");
                    var mask = new BooleanArray.Builder();
                    for (int i = 0; i < region.Length; i++)
                        mask.Append(region.GetString(i) == "us");
                    return mask.Build();
                },
                b =>
                {
                    var region = new StringArray.Builder();
                    for (int i = 0; i < b.Length; i++)
                        region.Append("US");
                    // Rebuild on the batch's OWN schema: a Spark-created table's columns are nullable, and
                    // substituting EW's stricter IdRegionSchema would misdescribe them.
                    return new RecordBatch(b.Schema, [b.Column("id"), region.Build()], b.Length);
                });
        }

        var afterEw = RowIdsById(Spark.Invoke("read_row_ids", new { path = _tempDir }));

        Assert.Equal(sparkIds.Count, afterEw.Count);
        foreach (var (id, expected) in sparkIds.OrderBy(kv => kv.Key))
            Assert.Equal(expected, afterEw[id]); // Spark's ids survived EW's rewrite

        var regions = Spark.Invoke("read", new { path = _tempDir });
        Assert.Equal(
            [(10L, "US"), (20L, "EU"), (30L, "apac")],
            RowsFromJson(regions).OrderBy(r => r.Id).ToArray());
    }

    /// <summary>
    /// The same preservation claim through COMPACTION, which is a separate rewrite path
    /// (<c>CompactionExecutor</c>, not the DML rewrite) and merges rows from several files into one — so a
    /// single <c>baseRowId</c> cannot describe the result and the materialized column is the only way the
    /// foreign ids can survive.
    /// </summary>
    [SkippableFact]
    public async Task SparkWritten_RowTracking_EwCompactionPreservesSparksMaterializedIds()
    {
        Spark.Require();

        var sparkIds = await WriteSparkRowTrackingTableWithMaterializedIdsAsync();

        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir)))
        {
            // A second file, so the compaction genuinely merges rather than rewriting one file in place.
            await table.WriteAsync([IdRegionBatch([40], ["latam"])]);
            Assert.Equal(2, table.CurrentSnapshot.ActiveFiles.Count);

            Assert.NotNull(await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue }));

            // The merge actually happened — otherwise "ids preserved" would only mean "files untouched".
            await using var compacted = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
            Assert.Single(compacted.CurrentSnapshot.ActiveFiles);
        }

        var afterEw = RowIdsById(Spark.Invoke("read_row_ids", new { path = _tempDir }));

        foreach (var (id, expected) in sparkIds.OrderBy(kv => kv.Key))
            Assert.Equal(expected, afterEw[id]);
        Assert.Equal(4, afterEw.Count);
        Assert.DoesNotContain(afterEw[40], sparkIds.Values); // the appended row got a fresh, unused id
    }

    /// <summary>Sets <c>value</c> to <paramref name="newValue"/> on the rows currently holding
    /// <paramref name="matchValue"/>, over <see cref="IdValueRegionSchema"/>. The updater receives the
    /// partition column materialized by the read and must hand it back.</summary>
    private static async Task UpdateValueAsync(DeltaTable table, string matchValue, string newValue)
    {
        await table.UpdateAsync(
            b =>
            {
                var value = (StringArray)b.Column("value");
                var mask = new BooleanArray.Builder();
                for (int i = 0; i < value.Length; i++)
                    mask.Append(value.GetString(i) == matchValue);
                return mask.Build();
            },
            b =>
            {
                var value = new StringArray.Builder();
                for (int i = 0; i < b.Length; i++)
                    value.Append(newValue);
                return new RecordBatch(IdValueRegionSchema,
                    [b.Column("id"), value.Build(), b.Column("region")], b.Length);
            });
    }

    /// <summary>The <c>read_row_ids</c> result as id → stable row id.</summary>
    private static Dictionary<long, long> RowIdsById(System.Text.Json.JsonElement result) =>
        result.GetProperty("rows").EnumerateArray()
            .ToDictionary(r => r.GetProperty("id").GetInt64(), r => r.GetProperty("row_id").GetInt64());

    /// <summary>
    /// The copy-on-write DELETE-by-row-id (gap 2): a host reads rows with their transient rowids and deletes one
    /// by rewriting its file WITHOUT deletion vectors — the maximally reader-compatible path. On a row-tracking
    /// table the rewrite must still PRESERVE the survivors' stable ids (materialized column). EW writes ids 0,1,2,
    /// deletes the middle row (id 20) by its rowid, and Spark reads the survivors' <c>_metadata.row_id</c>.
    ///
    /// <para>Measured cross-engine: the result is a plain remove+add (no DV artifact), so Spark reads exactly the
    /// two survivors, and their ORIGINAL ids (0 and 2) come back — proving the rewrite carried the materialized
    /// id column even on the position-addressed delete path, not just the predicate UPDATE.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwDeletedByRowId_CopyOnWrite_RowTracking_SparkReadsSurvivorsWithPreservedIds()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var table = await DeltaTable.CreateAsync(fs, IdRegionSchema, enableRowTracking: true))
        {
            await table.WriteAsync([IdRegionBatch([10, 20, 30], ["us", "eu", "apac"])]); // ids 0,1,2

            // the transient rowid of the id-20 row, then a copy-on-write delete of exactly it
            long rid20 = -1;
            await foreach (var b in table.ReadAsync(new DeltaReadOptions { Metadata = DeltaRowMetadata.RowAddress }))
            {
                var id = (Int64Array)b.Column("id");
                var rowId = (Int64Array)b.Column(TransientRowAddress.ColumnName);
                for (int i = 0; i < b.Length; i++)
                    if (id.GetValue(i) == 20) rid20 = rowId.GetValue(i)!.Value;
            }
            Assert.True(rid20 >= 0);
            var (deleted, _) = await table.DeleteRowsAsync(
                RowSelection.FromRowAddresses([rid20], table.CurrentSnapshot), RowDeleteMode.CopyOnWrite);
            Assert.Equal(1, deleted);
        }

        var result = Spark.Invoke("read_row_ids", new { path = _tempDir });
        var idToRowId = result.GetProperty("rows").EnumerateArray()
            .ToDictionary(r => r.GetProperty("id").GetInt64(), r => r.GetProperty("row_id").GetInt64());

        Assert.Equal([10L, 30L], idToRowId.Keys.OrderBy(k => k).ToArray()); // id 20 gone
        Assert.Equal(0L, idToRowId[10]); // survivors keep their ORIGINAL ids through the copy-on-write rewrite
        Assert.Equal(2L, idToRowId[30]);

        // No deletion vector was written — the point of the copy-on-write path.
        await using var check = await DeltaTable.OpenAsync(fs);
        Assert.DoesNotContain(check.CurrentSnapshot.ActiveFiles.Values, a => a.DeletionVector is not null);
    }

    /// <summary>
    /// Milestone 2: compaction (OPTIMIZE) must preserve each row's stable id. EW writes three single-row files
    /// (ids 0,1,2), compacts them into one, and Spark reads each row's <c>_metadata.row_id</c>. Because rows
    /// from several source files mix into one compacted file, a single <c>baseRowId</c> cannot represent them —
    /// the compacted file MUST carry the materialized id column. Reading 10→0, 20→1, 30→2 proves it does.
    /// </summary>
    [SkippableFact]
    public async Task EwCompacted_RowTracking_SparkReadsPreservedIds()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var table = await DeltaTable.CreateAsync(fs, IdRegionSchema, enableRowTracking: true))
        {
            await table.WriteAsync([IdRegionBatch([10], ["us"])]);   // id 0
            await table.WriteAsync([IdRegionBatch([20], ["eu"])]);   // id 1
            await table.WriteAsync([IdRegionBatch([30], ["apac"])]); // id 2
            await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });
        }

        var result = Spark.Invoke("read_row_ids", new { path = _tempDir });
        var idToRowId = result.GetProperty("rows").EnumerateArray()
            .ToDictionary(r => r.GetProperty("id").GetInt64(), r => r.GetProperty("row_id").GetInt64());

        Assert.Equal(0L, idToRowId[10]);
        Assert.Equal(1L, idToRowId[20]);
        Assert.Equal(2L, idToRowId[30]);
    }

    /// <summary>
    /// The same compaction, but REBASED — the artifact #109 newly makes possible, and the one nothing
    /// else observes. A stale handle plans an OPTIMIZE, a concurrent append takes the version it was
    /// aiming at, and the compaction rebases onto it instead of throwing its whole rewrite away. What
    /// Spark then reads is a compacted file whose <c>baseRowId</c> was re-reserved out of the high-water
    /// mark that append advanced, rather than assigned when the rewrite was planned.
    ///
    /// <para><b>What each half of this test is actually worth — measured, by disabling the rebase and
    /// re-running.</b> The two assertions do NOT overlap, and the division is the opposite of the
    /// intuitive one:</para>
    /// <list type="number">
    /// <item>The <b>EW-side</b> <c>baseRowId</c> assertion is what catches a broken re-reservation. With
    /// <c>CompactionRebaseHandler</c> disabled, this test fails there.</item>
    /// <item>The <b>Spark</b> assertions do not catch it at all: with the same break, and that assertion
    /// relaxed, Spark still answers 0/1/2/3 and the test PASSES. The compacted file carries a
    /// materialized id column, so a conformant reader takes the ids from there and never falls back to
    /// <c>baseRowId + position</c> — which means the overlapping range the break produces is INVISIBLE
    /// to the reader even though the spec forbids it.</item>
    /// </list>
    ///
    /// <para>That is worth stating plainly rather than leaving implied: <b>the interop tier cannot police
    /// row-id range overlap.</b> Only EW's own assertions can, here and in
    /// <c>MetadataCommitConcurrencyTests</c>. What Spark contributes instead is the other half, and it is
    /// not covered anywhere else: that a REBASED compaction is still read correctly — the materialized
    /// column keeps winning after the id range moved underneath it, and the concurrently appended row
    /// keeps the id it committed with. A future change that dropped the materialized columns on the
    /// rebase path, or disturbed <c>defaultRowCommitVersion</c>, would fail here and nowhere else.</para>
    ///
    /// <para>The version assertion is not decoration either. Without it this test degrades silently into
    /// <see cref="EwCompacted_RowTracking_SparkReadsPreservedIds"/> the moment the race stops happening,
    /// and would keep passing while measuring nothing.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwCompacted_RowTracking_RebasedPastAConcurrentAppend_SparkReadsPreservedIds()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var setup = await DeltaTable.CreateAsync(fs, IdRegionSchema, enableRowTracking: true))
        {
            await setup.WriteAsync([IdRegionBatch([10], ["us"])]);   // id 0
            await setup.WriteAsync([IdRegionBatch([20], ["eu"])]);   // id 1
            await setup.WriteAsync([IdRegionBatch([30], ["apac"])]); // id 2
        }

        // This handle plans its compaction against the three-file version and never sees the append
        // below, so its candidate set is those three and its commit collides.
        await using var stale = await DeltaTable.OpenAsync(fs);
        long baseVersion = stale.CurrentSnapshot.Version;

        await using (var other = await DeltaTable.OpenAsync(fs))
            await other.WriteAsync([IdRegionBatch([40], ["us"])]); // id 3, and the mark moves to 4

        long? committed = await stale.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });

        // It rebased rather than aborted, and rather than winning the race outright.
        Assert.Equal(baseVersion + 2, committed);

        // The re-reservation itself. This assertion, NOT the Spark one below, is what catches a broken
        // rebase — see the remarks above for the measurement that establishes which is which.
        await using (var check = await DeltaTable.OpenAsync(fs))
        {
            var compacted = check.CurrentSnapshot.ActiveFiles.Values.Single(f => f.BaseRowId >= 4);
            Assert.Equal(4L, compacted.BaseRowId); // re-reserved ABOVE the append, not overlapping it
        }

        var result = Spark.Invoke("read_row_ids", new { path = _tempDir });
        var idToRowId = result.GetProperty("rows").EnumerateArray()
            .ToDictionary(r => r.GetProperty("id").GetInt64(), r => r.GetProperty("row_id").GetInt64());

        // The three compacted rows keep their ORIGINAL ids — from the materialized column, not from the
        // re-reserved range — and the concurrently appended row keeps the id it committed with.
        Assert.Equal(0L, idToRowId[10]);
        Assert.Equal(1L, idToRowId[20]);
        Assert.Equal(2L, idToRowId[30]);
        Assert.Equal(3L, idToRowId[40]);
    }

    /// <summary>
    /// <para>Layer 3 sub-problem (B), cross-engine: a stale EW DELETE remapped across a concurrent EW
    /// COMPACTION. One handle compacts two files into one (materialized ids preserved); a second, stale handle
    /// then deletes a row whose original file is gone — EW relocates it by STABLE ROW ID and soft-deletes it
    /// with a deletion vector on the compacted file. Spark 4.0 (DV- and row-tracking-capable) must return the
    /// surviving rows with their ORIGINAL ids and omit exactly the remapped-away row.</para>
    ///
    /// <para>This is the measurement the remap's on-disk result demands: the artifact is a deletion vector on a
    /// materialized-id file, and only a conformant reader proves the vector masks the row the remap chose by
    /// stable id (not a position that shifted under the compaction) while every other row keeps its id. A
    /// round-trip through EW alone would agree with its own convention; Spark computing 10→0, 30→2, 40→3, 50→4
    /// with id 20 absent is the actual cross-engine confirmation.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwDeleteRemappedThroughCompaction_SparkReadsSurvivorsWithPreservedIds()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var setup = await DeltaTable.CreateAsync(
            fs, IdRegionSchema, enableDeletionVectors: true, enableRowTracking: true))
        {
            await setup.WriteAsync([IdRegionBatch([10, 20, 30], ["us", "eu", "apac"])]); // file 0: ids 0,1,2
            await setup.WriteAsync([IdRegionBatch([40, 50], ["us", "eu"])]);             // file 1: ids 3,4
        }

        await using var tableA = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        await using var tableB = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));

        // A compacts both files into one; B (stale) deletes id 20, whose source file is now gone — the row is
        // remapped by stable id onto the compacted file.
        await tableA.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });
        var (deleted, _) = await tableB.DeleteAsync(DeleteId(20));
        Assert.Equal(1, deleted);

        var result = Spark.Invoke("read_row_ids", new { path = _tempDir });
        var idToRowId = result.GetProperty("rows").EnumerateArray()
            .ToDictionary(r => r.GetProperty("id").GetInt64(), r => r.GetProperty("row_id").GetInt64());

        Assert.False(idToRowId.ContainsKey(20)); // the remapped delete removed exactly id 20
        Assert.Equal(new long[] { 10, 30, 40, 50 }, idToRowId.Keys.OrderBy(k => k).ToArray());
        Assert.Equal(0L, idToRowId[10]); // every survivor keeps its original id through the compaction
        Assert.Equal(2L, idToRowId[30]);
        Assert.Equal(3L, idToRowId[40]);
        Assert.Equal(4L, idToRowId[50]);
    }

    /// <summary>
    /// A row-tracking append that REBASES past a concurrent append must still assign spec-correct row ids: the
    /// loser's baseRowId is re-derived from the advanced high-water mark, so Spark reads contiguous, unique ids
    /// across both files (0,1 from the winner, 2 from the rebased loser). This is the cross-engine proof for
    /// "limitation 2"'s append half — a wrong re-derivation would surface as a DUPLICATE row id (the loser
    /// reusing the winner's space) or a gap, which a round-trip through EW alone could not detect.
    /// </summary>
    [SkippableFact]
    public async Task EwConcurrentAppends_RowTracking_Rebased_SparkReadsContiguousIds()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var setup = await DeltaTable.CreateAsync(fs, IdRegionSchema, enableRowTracking: true))
        {
            // create only — the two appends below race from the same base version
        }

        await using var tableA = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        await using var tableB = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));

        long vA = await tableA.WriteAsync([IdRegionBatch([10, 20], ["us", "eu"])]); // ids 0, 1
        long vB = await tableB.WriteAsync([IdRegionBatch([30], ["apac"])]);          // stale -> rebases -> id 2
        Assert.True(vB > vA);

        var result = Spark.Invoke("read_row_ids", new { path = _tempDir });
        var rowIds = result.GetProperty("row_ids").EnumerateArray()
            .Select(e => e.GetInt64()).OrderBy(x => x).ToList();
        Assert.Equal([0L, 1L, 2L], rowIds); // contiguous + unique -> the rebased file's baseRowId was re-derived
    }

    /// <summary>
    /// <para>EW writes deletion vectors with RUN containers (#610): each 65,536-row container takes its smallest
    /// form, as CRoaring's <c>runOptimize</c> picks it, where Delta Spark itself never runs that and so writes
    /// arrays and bitmaps only. A conformant reader must still decode runs: the portable format has them, and
    /// Spark reads through Java's RoaringBitmap. This is the measurement that says it does.</para>
    ///
    /// <para>Two files. The first (400,000 rows) ends with a seven-container vector mixing all three forms
    /// under the run cookie: a range across containers 0-3 makes 0-2 runs, a dense stripe makes 3-4 bitmaps,
    /// and scattered points alone leave 5-6 arrays. That is past the four containers from which the run cookie
    /// carries an offset header, and the vector is stored in a <c>.bin</c>. The second file ends with a single
    /// range: a few bytes of runs, stored inline in the log. The forms are asserted, not assumed.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_RunContainerDeletionVectors_SparkAppliesThem()
    {
        Spark.Require();

        const long Big = 400_000, SmallStart = 1_000_000, Small = 100_000;
        static bool DeletedFromBig(long id) =>
            (id >= 60_000 && id < 200_000)                   // a range: runs in containers 0-2
            || id % 1000 == 7                                // points everywhere: arrays where alone (5-6)
            || (id >= 250_000 && id < 300_000 && id % 3 == 0); // a dense stripe: bitmaps in containers 3-4
        static bool DeletedFromSmall(long id) => id >= SmallStart + 10_000 && id < SmallStart + 90_000;

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var table = await DeltaTable.CreateAsync(fs, IdRegionSchema, enableDeletionVectors: true))
        {
            await table.WriteAsync([IdRegionBatch(Ids(0, Big), Regions(Big))]);
            await table.WriteAsync([IdRegionBatch(Ids(SmallStart, Small), Regions(Small))]);
            Assert.Equal(2, table.CurrentSnapshot.ActiveFiles.Count);

            // Three deletes on the big file, so its vector is a union of unions; one on the small file.
            await table.DeleteAsync(IdWhere(id => id >= 60_000 && id < 200_000));
            await table.DeleteAsync(IdWhere(id => id < Big && id % 1000 == 7));
            await table.DeleteAsync(IdWhere(id => id >= 250_000 && id < 300_000 && id % 3 == 0));
            await table.DeleteAsync(IdWhere(DeletedFromSmall));

            // The vectors are what this test claims: the big file's in a .bin with every form under the run
            // cookie, the small file's inline and all runs.
            var reader = new DeletionVectorReader(fs);
            var dvs = table.CurrentSnapshot.ActiveFiles.Values.Select(f => f.DeletionVector!).ToList();
            var fileDv = Assert.Single(dvs, dv => dv.StorageType == "u");
            var inlineDv = Assert.Single(dvs, dv => dv.StorageType == "i");
            Assert.Equal(
                ["run", "run", "run", "bitmap", "bitmap", "array", "array"],
                await ContainerKinds(reader, fileDv));
            Assert.Equal(["run", "run"], await ContainerKinds(reader, inlineDv));
        }

        var survivors = Ids(0, Big).Where(id => !DeletedFromBig(id))
            .Concat(Ids(SmallStart, Small).Where(id => !DeletedFromSmall(id)))
            .ToList();
        await using (var reopened = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir)))
        {
            var ewIds = (await ReadAllViaEw(reopened)).Select(r => r.Id).ToList();
            Assert.Equal(survivors, ewIds);
        }

        var digest = Spark.Invoke("read_id_digest", new { path = _tempDir });
        Assert.Equal(survivors.Count, digest.GetProperty("row_count").GetInt64());
        Assert.Equal(survivors.Sum(), digest.GetProperty("sum").GetInt64());
        Assert.Equal(survivors.Sum(id => id * id), digest.GetProperty("sum_squares").GetInt64());
    }

    // The form of each container in a deletion vector's single sub-bitmap, after checking it uses the run cookie.
    private static async Task<List<string>> ContainerKinds(DeletionVectorReader reader, DeletionVector dv)
    {
        byte[] blob = (await reader.ReadAsync(dv)).SerializedBytes();
        Assert.Equal(1L, BinaryPrimitives.ReadInt64LittleEndian(blob.AsSpan(4)));                  // one sub-bitmap
        Assert.Equal(12347u, BinaryPrimitives.ReadUInt32LittleEndian(blob.AsSpan(16)) & 0xFFFFu);  // run cookie
        var containers = new List<EngineeredWood.Encodings.RoaringContainer>();
        EngineeredWood.Encodings.RoaringBitmap.ParseContainers(
            blob.AsSpan(16), EngineeredWood.Encodings.RoaringBitmap.RoaringFormat.CRoaring, containers);
        return containers.Select(c => c.Kind.ToString().ToLowerInvariant()).ToList();
    }

    private static long[] Ids(long start, long count) =>
        Enumerable.Range(0, (int)count).Select(i => start + i).ToArray();

    private static string[] Regions(long count) =>
        Enumerable.Range(0, (int)count).Select(i => i % 2 == 0 ? "us" : "eu").ToArray();

    private static Func<RecordBatch, BooleanArray> IdWhere(Func<long, bool> deleted) => batch =>
    {
        var ids = (Int64Array)batch.Column("id");
        var mask = new BooleanArray.Builder().Reserve(ids.Length);
        for (int i = 0; i < ids.Length; i++)
            mask.Append(deleted(ids.GetValue(i)!.Value));
        return mask.Build();
    };

    /// <summary>"delete the row(s) with this id" as the functional predicate DeleteAsync takes.</summary>
    private static Func<RecordBatch, BooleanArray> DeleteId(long target) => batch =>
    {
        var ids = (Int64Array)batch.Column("id");
        var mask = new BooleanArray.Builder();
        for (int i = 0; i < ids.Length; i++)
            mask.Append(ids.GetValue(i) == target);
        return mask.Build();
    };

    /// <summary>
    /// A copy-on-write UPDATE on a PARTITIONED table must write the rewritten file into the partition
    /// directory the reference engine expects, not the table root. EW rewrites the <c>region='us'</c>
    /// partition file (id → id+100), then Spark reads it back whole and partition-scoped. The partition
    /// scan touches exactly the two partition files (us + eu) and returns the updated us rows — proving the
    /// rewritten file landed where Spark's planner finds it for a <c>region='us'</c> query.
    /// </summary>
    [SkippableFact]
    public async Task EwUpdated_PartitionedTable_SparkReadsRewrittenFile()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(
            fs, IdRegionSchema, partitionColumns: ["region"]);
        await table.WriteAsync([IdRegionBatch([1, 2, 3], ["us", "eu", "us"])]); // us: {1,3}, eu: {2}

        await table.UpdateAsync(
            b =>
            {
                var region = (StringArray)b.Column("region");
                var mask = new BooleanArray.Builder();
                for (int i = 0; i < region.Length; i++) mask.Append(region.GetString(i) == "us");
                return mask.Build();
            },
            b =>
            {
                var id = (Int64Array)b.Column("id");
                var newIds = new Int64Array.Builder();
                for (int i = 0; i < id.Length; i++) newIds.Append(id.GetValue(i)!.Value + 100);
                return new RecordBatch(IdRegionSchema, [newIds.Build(), b.Column("region")], b.Length);
            });

        var all = Spark.Invoke("read", new { path = _tempDir });
        Assert.Equal([(2L, "eu"), (101L, "us"), (103L, "us")], RowsFromJson(all));

        var us = Spark.Invoke("scan", new { path = _tempDir, filter = "region = 'us'" });
        Assert.Equal(2, us.GetProperty("files_total").GetInt32());   // one file per partition
        Assert.Equal(1, us.GetProperty("files_scanned").GetInt32()); // only region=us pruned in
        Assert.Equal([(101L, "us"), (103L, "us")], RowsFromJson(us));
    }

    /// <summary>The reference implementation writes, EW reads.</summary>
    [SkippableFact]
    public async Task SparkWritten_SimpleTable_EwReadsSameRows()
    {
        Spark.Require();

        Spark.Invoke("write", new
        {
            path = _tempDir,
            schema = "id long, region string",
            rows = new object[]
            {
                new object[] { 1L, "us" },
                new object[] { 2L, "eu" },
                new object[] { 3L, "apac" },
            },
        });

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.OpenAsync(fs);

        Assert.Equal([(1L, "us"), (2L, "eu"), (3L, "apac")], await ReadAllViaEw(table));
    }

    // ── The tier-1 blind spot: legacy column mapping (slice 6, `aa3f0e2`). ──

    /// <summary>
    /// <para>The gap <see cref="DeltaRsInteropTests.EwWritten_ColumnMapping_CommitShapeIsSpecCorrect_ReadBackNeedsTier3"/>
    /// documents. EW declares column mapping with <c>minReader=2</c>/<c>minWriter=5</c>, which
    /// delta-rs refuses to open; Spark reads it.</para>
    ///
    /// <para>This is the scenario that crashed PySpark on physical names — data lives in Parquet under
    /// physical column names, and the engine must resolve them back to logical ones through the
    /// schema metadata. A round-trip cannot test this: EW resolves against its own mapping either way.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_ColumnMapping_SparkResolvesPhysicalNamesToLogical()
    {
        Spark.Require();

        await using var table = await CreateEwTable(
            [1, 2, 3], ["us", "eu", "apac"], columnMapping: ColumnMappingMode.Name);

        var result = Spark.Invoke("read", new { path = _tempDir });

        // LOGICAL names must surface, not the physical UUIDs the Parquet files actually carry.
        var columns = result.GetProperty("columns").EnumerateArray().Select(c => c.GetString()!).ToList();
        Assert.Equal(["id", "region"], columns);
        Assert.Equal(await ReadAllViaEw(table), RowsFromJson(result));

        var detail = result.GetProperty("detail");
        Assert.Equal("name", detail.GetProperty("properties")
            .GetProperty("delta.columnMapping.mode").GetString());
    }

    // ── Clustering (slice 10, `093185f`). ──

    /// <summary>
    /// <para>EW's clustered-table interop stores clustering columns as <b>physical</b> names in the
    /// domain metadata, because OSS Delta <c>None.get</c>-crashes otherwise. That decision was made
    /// from reading the OSS source; this is the test that actually exercises it.</para>
    ///
    /// <para>DESCRIBE DETAIL's <c>clusteringColumns</c> is the only external surface that reports what
    /// an engine resolved the domain to, so tier 3 is the only tier that can check it.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_Clustered_SparkResolvesClusteringColumns()
    {
        Spark.Require();

        await using var table = await CreateEwTable([1, 2, 3], ["us", "eu", "apac"],
            clusteringColumns: ["region"]);

        var result = Spark.Invoke("read", new { path = _tempDir });

        Assert.Equal(await ReadAllViaEw(table), RowsFromJson(result));

        var clustering = result.GetProperty("detail").GetProperty("clustering_columns")
            .EnumerateArray().Select(c => c.GetString()!).ToList();
        Assert.Equal(["region"], clustering);
    }

    // ── Writer-side: Spark MUTATING an EW table. ──

    /// <summary>
    /// <para>Spark running OPTIMIZE over an EW-written table, then EW reading the result. Being
    /// readable is a weaker property than being writable-through: OPTIMIZE rewrites data files and
    /// commits removes plus adds against EW's log, so it fails if EW's commit shape, stats or paths
    /// are subtly off in ways a read tolerates.</para>
    ///
    /// <para>The row set must be identical afterwards — OPTIMIZE is purely a layout change.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_SparkOptimize_PreservesRowsAndEwReadsBack()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdRegionSchema);

        // Several small files so OPTIMIZE has something to compact.
        for (long i = 0; i < 5; i++)
            await table.WriteAsync([IdRegionBatch([i], [i % 2 == 0 ? "us" : "eu"])]);

        var expected = await ReadAllViaEw(table);

        var result = Spark.Invoke("sql", new
        {
            path = _tempDir,
            sql = new[] { "OPTIMIZE delta.`{path}`" },
        });

        Assert.Equal(expected, RowsFromJson(result));

        // And EW must read back what Spark rewrote.
        await table.RefreshAsync();
        Assert.Equal(expected, await ReadAllViaEw(table));
    }

    /// <summary>
    /// <para>Deletion vectors produced by the reference implementation, read by EW. Slice 2 rewrote
    /// DV serialization (64-bit RoaringBitmapArray + on-disk <c>.bin</c> framing) against the spec
    /// text; this checks EW against a DV that Spark actually wrote.</para>
    ///
    /// <para>Spark DELETE with <c>delta.enableDeletionVectors</c> soft-deletes via a DV rather than
    /// rewriting the file, so EW must apply the DV to get the right rows — a reader that ignored it
    /// entirely would return the deleted row and pass every round-trip test EW has.</para>
    /// </summary>
    [SkippableFact]
    public async Task SparkWritten_DeletionVector_EwAppliesItOnRead()
    {
        Spark.Require();

        Spark.Invoke("write", new
        {
            path = _tempDir,
            schema = "id long, region string",
            rows = new object[]
            {
                new object[] { 1L, "us" },
                new object[] { 2L, "eu" },
                new object[] { 3L, "apac" },
                new object[] { 4L, "us" },
            },
            options = new Dictionary<string, string> { ["delta.enableDeletionVectors"] = "true" },
            sql = new[] { "DELETE FROM delta.`{path}` WHERE id = 2" },
        });

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.OpenAsync(fs);

        Assert.Equal([(1L, "us"), (3L, "apac"), (4L, "us")], await ReadAllViaEw(table));
    }

    /// <summary>
    /// <para>Spark packs the deletion vectors of many data files into ONE <c>.bin</c>, each at its own offset,
    /// and EW reads each by a ranged read of just its own bytes (#614). A single-file table yields a
    /// single-DV file, where reading at the wrong offset would go unnoticed; this one has a DV per partition
    /// file, all from one DELETE.</para>
    ///
    /// <para>The packing is asserted, not assumed: a Spark that wrote one file per DV would leave the
    /// offsets untested and still pass the row check.</para>
    /// </summary>
    [SkippableFact]
    public async Task SparkWritten_PackedDeletionVectors_EwReadsEachFromItsOwnOffset()
    {
        Spark.Require();

        Spark.Invoke("write", new
        {
            path = _tempDir,
            schema = "id long, region string",
            rows = new object[]
            {
                new object[] { 1L, "us" }, new object[] { 2L, "us" }, new object[] { 3L, "us" },
                new object[] { 4L, "eu" }, new object[] { 5L, "eu" }, new object[] { 6L, "eu" },
                new object[] { 7L, "apac" }, new object[] { 8L, "apac" }, new object[] { 9L, "apac" },
            },
            partition_by = new[] { "region" },
            options = new Dictionary<string, string> { ["delta.enableDeletionVectors"] = "true" },
            // One row per file at a DIFFERENT position: the DVs are the same size but differ in content, so a
            // read at the wrong offset passes the size check and the checksum and returns the wrong rows.
            sql = new[] { "DELETE FROM delta.`{path}` WHERE id IN (1, 5, 9)" },
        });

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.OpenAsync(fs);

        var vectors = table.CurrentSnapshot.ActiveFiles.Values
            .Select(a => a.DeletionVector)
            .Where(dv => dv is { StorageType: "u" or "p" })
            .Select(dv => dv!)
            .ToList();
        Assert.Equal(3, vectors.Count);
        var packed = vectors.GroupBy(dv => (dv.StorageType, dv.PathOrInlineDv)).OrderByDescending(g => g.Count()).First();
        Assert.True(packed.Count() >= 2, "Spark wrote one DV file per data file; the packed layout went untested.");
        Assert.Equal(packed.Count(), packed.Select(dv => dv.Offset).Distinct().Count());

        Assert.Equal(
            [(2L, "us"), (3L, "us"), (4L, "eu"), (6L, "eu"), (7L, "apac"), (8L, "apac")],
            await ReadAllViaEw(table));
    }

    // ── Data skipping. Wrong stats lose rows silently; only a pruning engine notices. ──

    /// <summary>
    /// <para>Spark consults each file's <c>minValues</c>/<c>maxValues</c> and skips files whose range
    /// cannot match the predicate. If EW records a range that is too narrow, Spark drops a file it
    /// should have read and the query returns fewer rows — with no error anywhere.</para>
    ///
    /// <para>Asserting <c>files_scanned &lt; files_total</c> is what keeps this honest: row
    /// correctness alone would also pass on an engine that never pruned, proving nothing.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_MinMaxStats_SparkSkipsFilesWithoutLosingRows()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdRegionSchema);
        await table.WriteAsync([IdRegionBatch([10, 11, 12], ["us", "eu", "us"])]);
        await table.WriteAsync([IdRegionBatch([100, 101], ["eu", "apac"])]);
        await table.WriteAsync([IdRegionBatch([200], ["us"])]);

        var result = Spark.Invoke("scan", new { path = _tempDir, filter = "id >= 100" });

        Assert.Equal(3, result.GetProperty("files_total").GetInt32());
        Assert.Equal(2, result.GetProperty("files_scanned").GetInt32());
        Assert.Equal([(100L, "eu"), (101L, "apac"), (200L, "us")], RowsFromJson(result));
    }

    /// <summary>
    /// DATE column statistics written by EW must let the reference implementation skip files. Delta stores
    /// date bounds as "yyyy-MM-dd" strings; EW previously emitted a raw day number, which Spark cannot
    /// decode as a date bound, so it pruned nothing. This writes three single-row files spanning three
    /// years and asserts Spark skips the out-of-range one under a date predicate — proving EW's date stats
    /// are in the format a foreign reader actually prunes on.
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_DateStats_SparkSkipsFilesWithoutLosingRows()
    {
        Spark.Require();

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("d", Date32Type.Default, false))
            .Build();

        RecordBatch DateRow(long id, DateTime day)
        {
            var ids = new Int64Array.Builder().Append(id).Build();
            var dates = new Date32Array.Builder()
                .Append(DateTime.SpecifyKind(day, DateTimeKind.Utc)).Build();
            return new RecordBatch(schema, [ids, dates], 1);
        }

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, schema);
        await table.WriteAsync([DateRow(1, new DateTime(2020, 1, 15))]);  // pruned
        await table.WriteAsync([DateRow(2, new DateTime(2021, 6, 20))]);
        await table.WriteAsync([DateRow(3, new DateTime(2022, 12, 31))]);

        var result = Spark.Invoke("scan", new { path = _tempDir, filter = "d >= DATE '2021-06-01'" });

        Assert.Equal(3, result.GetProperty("files_total").GetInt32());
        Assert.Equal(2, result.GetProperty("files_scanned").GetInt32()); // the 2020 file is skipped
        Assert.Equal(2, result.GetProperty("row_count").GetInt32());
    }

    /// <summary>
    /// DECIMAL column statistics written by EW must let the reference implementation skip files. Delta
    /// stores decimal bounds as JSON numbers; EW previously collected no decimal stats at all, so it pruned
    /// nothing. This writes three single-row files and asserts Spark skips the out-of-range one under a
    /// decimal predicate — proving EW's decimal stats are in the numeric form a foreign reader prunes on.
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_DecimalStats_SparkSkipsFilesWithoutLosingRows()
    {
        Spark.Require();

        var type = new Decimal128Type(12, 2);
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("amt", type, false))
            .Build();

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, schema);
        await table.WriteAsync([DecimalRow(schema, type, 1, 10.00m)]);    // pruned
        await table.WriteAsync([DecimalRow(schema, type, 2, 500.00m)]);
        await table.WriteAsync([DecimalRow(schema, type, 3, 2000.00m)]);

        var result = Spark.Invoke("scan", new { path = _tempDir, filter = "amt >= 100" });

        Assert.Equal(3, result.GetProperty("files_total").GetInt32());
        Assert.Equal(2, result.GetProperty("files_scanned").GetInt32()); // the 10.00 file is skipped
        Assert.Equal(2, result.GetProperty("row_count").GetInt32());
    }

    /// <summary>
    /// <para>The same thing one level down. Slice 8 landed nested stats end-to-end
    /// (<c>minValues.payload.score</c> and friends), and nothing external has ever read them — a
    /// round-trip cannot, because EW's own reader does not prune on them.</para>
    ///
    /// <para>Nested stats are the easier ones to get wrong: the paths have to be built recursively and
    /// a struct that is skipped or mis-keyed produces a log that still parses and still round-trips.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_NestedStats_SparkSkipsOnNestedFieldWithoutLosingRows()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, NestedSchema);
        await table.WriteAsync([NestedBatch([1, 2], [10, 11])]);
        await table.WriteAsync([NestedBatch([3, 4], [100, 101])]);
        await table.WriteAsync([NestedBatch([5], [200])]);

        var result = Spark.Invoke("scan", new { path = _tempDir, filter = "payload.score >= 100" });

        Assert.Equal(3, result.GetProperty("files_total").GetInt32());
        Assert.Equal(2, result.GetProperty("files_scanned").GetInt32());

        var scores = result.GetProperty("rows").EnumerateArray()
            .Select(r => r.GetProperty("payload").GetProperty("score").GetInt64())
            .OrderBy(v => v).ToList();
        Assert.Equal([100L, 101L, 200L], scores);
    }

    // ── Checkpoints. Everything above reads the table through its JSON commits; these read it
    //    through the CHECKPOINT, which carries its own copy of the statistics. ──

    /// <summary>
    /// <para>Every stats test above answers from the commit JSONs, so the copy of the statistics that
    /// a checkpoint carries has never been read by anything but EW. This hides every commit at or
    /// below the checkpoint version before Spark opens the table, leaving the checkpoint as the only
    /// source — so a checkpoint whose stats are missing, mistyped or misaligned prunes a file it
    /// should have read and quietly returns fewer rows.</para>
    ///
    /// <para>Asserting <c>files_scanned &lt; files_total</c> is what keeps this honest, exactly as in
    /// the commit-JSON cases: correct rows alone would also pass on an engine that never pruned.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwCheckpointed_MinMaxStats_SparkSkipsFilesReadingTheCheckpointAlone()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        // A checkpoint per commit, so the last one summarises all three files.
        await using var table = await DeltaTable.CreateAsync(
            fs, IdRegionSchema, new DeltaTableOptions { CheckpointInterval = 1 });
        await table.WriteAsync([IdRegionBatch([10, 11, 12], ["us", "eu", "us"])]);
        await table.WriteAsync([IdRegionBatch([100, 101], ["eu", "apac"])]);
        await table.WriteAsync([IdRegionBatch([200], ["us"])]);

        var result = Spark.Invoke("checkpoint_stats",
            new { path = _tempDir, filter = "id >= 100", stats_column = "id" });

        Assert.NotEmpty(result.GetProperty("hidden_commits").EnumerateArray());
        Assert.Equal(3, result.GetProperty("files_total").GetInt32());
        Assert.Equal(2, result.GetProperty("files_scanned").GetInt32());
        Assert.Equal([(100L, "eu"), (101L, "apac"), (200L, "us")], RowsFromJson(result));
    }

    /// <summary>
    /// <para>The decimal case is the one that broke: <c>stats_parsed</c> gives every float, double and
    /// decimal column a floating-point bounds column, and those were written with
    /// <c>BYTE_STREAM_SPLIT</c> — an encoding Spark's vectorized Parquet reader rejects outright. One
    /// such column made the entire checkpoint unreadable, so the table stopped opening in the reference
    /// implementation altogether once its commits aged out. Nothing caught it: EW's own reader supports
    /// the encoding, and no test had ever put Spark in front of an EW checkpoint.</para>
    ///
    /// <para>Hence a decimal table specifically, read through its checkpoint: this fails on the read,
    /// not on the pruning, if checkpoints ever go back to an exotic encoding.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwCheckpointed_DecimalStats_SparkReadsTheCheckpointAndPrunes()
    {
        Spark.Require();

        var type = new Decimal128Type(12, 2);
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("amt", type, false))
            .Build();

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(
            fs, schema, new DeltaTableOptions { CheckpointInterval = 1 });
        await table.WriteAsync([DecimalRow(schema, type, 1, 10.00m)]);    // pruned
        await table.WriteAsync([DecimalRow(schema, type, 2, 500.00m)]);
        await table.WriteAsync([DecimalRow(schema, type, 3, 2000.00m)]);

        var result = Spark.Invoke("checkpoint_stats",
            new { path = _tempDir, filter = "amt >= 100", stats_column = "amt" });

        Assert.NotEmpty(result.GetProperty("hidden_commits").EnumerateArray());
        Assert.Equal(3, result.GetProperty("files_total").GetInt32());
        Assert.Equal(2, result.GetProperty("files_scanned").GetInt32());
        Assert.Equal(2, result.GetProperty("row_count").GetInt32());
    }

    /// <summary>
    /// <para>The typed half of a checkpoint's statistics. EW writes bounds twice — once as the JSON
    /// <c>stats</c> string every engine reads, once as a typed <c>stats_parsed</c> struct — and the two
    /// are built by different code from the same source, so they can disagree without anything
    /// noticing: EW's own checkpoint reader parses only the JSON.</para>
    ///
    /// <para>Spark reads the checkpoint as Parquet here, which is the only way to see the typed values
    /// at all — a table read cannot, because Delta prefers the JSON string when a checkpoint carries
    /// both. The reference's own checkpoint is captured alongside to record what it carries.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwCheckpoint_TypedStats_AgreeWithTheJsonStatsSparkReads()
    {
        Spark.Require();

        string ewDir = Path.Combine(_tempDir, "ew");
        string referenceDir = Path.Combine(_tempDir, "reference");
        Directory.CreateDirectory(ewDir);
        Directory.CreateDirectory(referenceDir);

        var fs = new LocalTableFileSystem(ewDir);
        await using var table = await DeltaTable.CreateAsync(
            fs, IdRegionSchema, new DeltaTableOptions { CheckpointInterval = 1 });
        await table.WriteAsync([IdRegionBatch([10, 11, 12], ["us", "eu", "us"])]);
        await table.WriteAsync([IdRegionBatch([100, 101], ["eu", "apac"])]);

        var result = Spark.Invoke("checkpoint_stats",
            new { path = ewDir, filter = (string?)null, stats_column = "id" });

        Assert.NotNull(result.GetProperty("stats_parsed_at").GetString());

        var typed = result.GetProperty("typed_stats").EnumerateArray().ToList();
        Assert.Equal(2, typed.Count);   // one per data file

        foreach (var row in typed)
        {
            using var json = JsonDocument.Parse(row.GetProperty("stats_json").GetString()!);
            var stats = json.RootElement;

            Assert.Equal(stats.GetProperty("numRecords").GetInt64(),
                row.GetProperty("num_records").GetInt64());
            Assert.Equal(stats.GetProperty("minValues").GetProperty("id").GetInt64(),
                row.GetProperty("min_value").GetInt64());
            Assert.Equal(stats.GetProperty("maxValues").GetProperty("id").GetInt64(),
                row.GetProperty("max_value").GetInt64());
            Assert.Equal(stats.GetProperty("nullCount").GetProperty("id").GetInt64(),
                row.GetProperty("null_count").GetInt64());
        }

        // What the reference itself puts in a checkpoint, asked explicitly for typed stats. Two states
        // are legitimate and both are asserted, because the answer depends on the delta-spark build:
        // 4.0.0 writes none (its buildCheckpoint adds only partitionValues_parsed), while 4.1.0 writes
        // them by default, INSIDE the add struct — never top-level, which is where EW puts its own.
        // Anything else means Delta moved the column and EW's placement question needs revisiting.
        // The JSON string is written either way (checkpoint.writeStatsAsJson defaults to true), which
        // is what every reader here actually prunes on.
        var reference = Spark.Invoke("reference_checkpoint_schema",
            new { path = referenceDir, stats_as_struct = true });
        Assert.Equal("string", reference.GetProperty("checkpoint_schema")
            .GetProperty("add.stats").GetString());
        string? referencePlacement = reference.GetProperty("stats_parsed_at").GetString();
        Assert.True(referencePlacement is null or "add.stats_parsed",
            $"delta-spark put typed stats at '{referencePlacement}'; EW writes a top-level "
            + "stats_parsed column and would need to follow.");
    }

    /// <summary>
    /// <para>The typed statistics, actually driving a query. With
    /// <c>delta.checkpoint.writeStatsAsJson=false</c> the checkpoint carries no <c>add.stats</c> string
    /// at all, so <c>add.stats_parsed</c> is the only source of bounds there is: Spark's
    /// <c>Snapshot.loadActions</c> spots the missing JSON column and re-encodes the typed struct back
    /// into a stats string. If Spark still skips a file, it read EW's typed values — the placement,
    /// the field names and the per-column types all have to be right for that to happen.</para>
    ///
    /// <para>Requires delta-spark 4.1+: 4.0 neither writes nor reads the column (its
    /// <c>loadActions</c> maps <c>add.stats</c> and nothing else), so on the pinned 4.0 pairing this
    /// self-skips rather than asserting something the build cannot do.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwCheckpointed_StructStatsOnly_SparkPrunesFromTheTypedStats()
    {
        Spark.Require();
        Skip.IfNot(SparkReadsStructStats(),
            "delta-spark behind this tier does not read add.stats_parsed (needs 4.1+); "
            + $"resolved {Spark.Version}");

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(
            fs, IdRegionSchema, new DeltaTableOptions { CheckpointInterval = 1 },
            configuration: new Dictionary<string, string>
            {
                ["delta.checkpoint.writeStatsAsJson"] = "false",
                ["delta.checkpoint.writeStatsAsStruct"] = "true",
            });

        // The file that must be pruned goes in the first commit, which the driver hides.
        await table.WriteAsync([IdRegionBatch([10, 11, 12], ["us", "eu", "us"])]);
        await table.WriteAsync([IdRegionBatch([100, 101], ["eu", "apac"])]);
        await table.WriteAsync([IdRegionBatch([200], ["us"])]);

        var result = Spark.Invoke("checkpoint_stats",
            new { path = _tempDir, filter = "id >= 100", stats_column = "id" });

        // No JSON stats anywhere — the typed struct is carrying the query.
        Assert.DoesNotContain("add.stats",
            result.GetProperty("checkpoint_schema").EnumerateObject().Select(p => p.Name));
        Assert.Equal("add.stats_parsed", result.GetProperty("stats_parsed_at").GetString());

        Assert.Equal(3, result.GetProperty("files_total").GetInt32());
        Assert.Equal(2, result.GetProperty("files_scanned").GetInt32());
        Assert.Equal([(100L, "eu"), (101L, "apac"), (200L, "us")], RowsFromJson(result));
    }

    /// <summary>
    /// True when the delta-spark behind this tier reads <c>add.stats_parsed</c> — 4.1 and later. Asked
    /// by writing a reference checkpoint and seeing whether Delta puts typed stats in it: a build that
    /// writes the column is a build that reads it (both landed together), and the check needs no
    /// version parsing that a patch release could invalidate.
    /// </summary>
    private bool SparkReadsStructStats()
    {
        string probeDir = Path.Combine(_tempDir, "reference-probe");
        Directory.CreateDirectory(probeDir);
        var reference = Spark.Invoke("reference_checkpoint_schema",
            new { path = probeDir, stats_as_struct = true });
        return reference.GetProperty("stats_parsed_at").GetString() is not null;
    }

    /// <summary>Builds a one-row batch of (id, decimal) for the decimal statistics cases.</summary>
    private static RecordBatch DecimalRow(
        Apache.Arrow.Schema schema, Decimal128Type type, long id, decimal amount)
    {
        var ids = new Int64Array.Builder().Append(id).Build();
        var unscaled = new BigInteger(amount * 100m); // scale 2
        var bytes = new byte[16];
        var dest = bytes.AsSpan();
        dest.Fill(unscaled.Sign < 0 ? (byte)0xFF : (byte)0x00);
#if NET6_0_OR_GREATER
        unscaled.TryWriteBytes(dest, out _, isUnsigned: false, isBigEndian: false);
#else
        var bb = unscaled.ToByteArray();
        bb.AsSpan(0, Math.Min(bb.Length, 16)).CopyTo(dest);
#endif
        var data = new ArrayData(type, 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]);
        return new RecordBatch(schema, [ids, new Decimal128Array(data)], 1);
    }

    // ── VACUUM: a destructive operation validated by the reference implementation. ──

    /// <summary>
    /// <para>Spark writes a table and DELETEs a row, producing a deletion-vector <c>.bin</c>. EW then
    /// vacuums with zero retention — the most aggressive setting there is — and Spark reads again.</para>
    ///
    /// <para>This is the acceptance test for the vacuum rewrite. EW must resolve a DV path written by
    /// ANOTHER engine (Z85-encoded UUID, possibly with a directory prefix) well enough to protect the
    /// file. Get it wrong and the <c>.bin</c> is swept, the mask disappears, and the deleted row
    /// silently returns as live data. EW's own reader would report the same wrong answer, so only a
    /// foreign reader can catch it — and only after a vacuum that actually deleted something.</para>
    /// </summary>
    [SkippableFact]
    public void SparkWrittenDeletionVector_SurvivesEwVacuum()
    {
        Spark.Require();

        Spark.Invoke("write", new
        {
            path = _tempDir,
            schema = "id long, region string",
            rows = new object[]
            {
                new object[] { 1L, "us" },
                new object[] { 2L, "eu" },
                new object[] { 3L, "apac" },
                new object[] { 4L, "us" },
            },
            options = new Dictionary<string, string> { ["delta.enableDeletionVectors"] = "true" },
            sql = new[] { "DELETE FROM delta.`{path}` WHERE id = 2" },
        });

        int binsBefore = Directory.GetFiles(_tempDir, "*.bin", SearchOption.AllDirectories).Length;
        Assert.True(binsBefore > 0, "expected Spark to write a deletion-vector .bin");

        VacuumViaEw();

        Assert.Equal(binsBefore, Directory.GetFiles(_tempDir, "*.bin", SearchOption.AllDirectories).Length);

        var result = Spark.Invoke("read", new { path = _tempDir });
        Assert.Equal([(1L, "us"), (3L, "apac"), (4L, "us")], RowsFromJson(result));
    }

    /// <summary>
    /// The complementary direction: after EW collects genuinely orphaned files, the reference
    /// implementation must still read the table. A vacuum that deletes one file too many shows up here
    /// as a read failure rather than as wrong data.
    /// </summary>
    [SkippableFact]
    public async Task EwVacuumed_SparkStillReadsTable()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        await using (var table = await DeltaTable.CreateAsync(fs, IdRegionSchema))
        {
            await table.WriteAsync([IdRegionBatch([1, 2], ["us", "eu"])]);
            await table.WriteAsync([IdRegionBatch([3, 4], ["apac", "us"])], DeltaWriteMode.Overwrite);

            var vacuumed = await table.VacuumAsync(retentionPeriod: TimeSpan.Zero, dryRun: false);
            Assert.NotEmpty(vacuumed.FilesToDelete);
        }

        var result = Spark.Invoke("read", new { path = _tempDir });
        Assert.Equal([(3L, "apac"), (4L, "us")], RowsFromJson(result));
    }

    /// <summary>Opens the Spark-written table with EW and vacuums it at zero retention.</summary>
    private void VacuumViaEw()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var task = Task.Run(async () =>
        {
            await using var table = await DeltaTable.OpenAsync(fs);
            await table.VacuumAsync(retentionPeriod: TimeSpan.Zero, dryRun: false);
        });

        task.GetAwaiter().GetResult();
    }

    // ── Fail-closed on features EW cannot evaluate. ──

    /// <summary>
    /// <para>A CHECK constraint carries arbitrary SQL that EW cannot evaluate, so
    /// <c>HonorWriterFeatures</c> rejects the write rather than committing possibly-violating data —
    /// Delta constraints are enforced at write time only, so one bad commit poisons the table for
    /// every reader afterwards.</para>
    ///
    /// <para>That check keys on the <c>delta.constraints.</c> configuration prefix, which is an
    /// ASSUMPTION about what Spark emits. If the real key ever differed, the guard would silently
    /// never fire and EW would write straight through it. This pins the assumption against a
    /// constraint Spark actually created.</para>
    /// </summary>
    [SkippableFact]
    public async Task SparkWritten_CheckConstraint_EwRefusesToWrite()
    {
        Spark.Require();

        Spark.Invoke("write", new
        {
            path = _tempDir,
            schema = "id long, score long",
            rows = new object[] { new object[] { 1L, 50L } },
            sql = new[] { "ALTER TABLE delta.`{path}` ADD CONSTRAINT score_pos CHECK (score > 0)" },
        });

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("score", Int64Type.Default, false))
            .Build();

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.OpenAsync(fs);

        var ids = new Int64Array.Builder().Append(2L).Build();
        var scores = new Int64Array.Builder().Append(-1L).Build();
        var batch = new RecordBatch(schema, [ids, scores], 1);

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(
            async () => await table.WriteAsync([batch]));
        Assert.Contains("score_pos", ex.Message);
    }

    /// <summary>
    /// The same fail-closed contract for generated columns, whose expression lives in FIELD metadata
    /// rather than table configuration — a separate code path with its own assumed key
    /// (<c>delta.generationExpression</c>). Writing without computing the generated value would
    /// produce a column that silently disagrees with its own definition.
    /// </summary>
    [SkippableFact]
    public async Task SparkWritten_GeneratedColumn_EwRefusesToWrite()
    {
        Spark.Require();

        Spark.Invoke("create", new
        {
            path = _tempDir,
            columns = new object[]
            {
                new { name = "id", type = "LONG" },
                new { name = "doubled", type = "LONG", generated_always_as = "id * 2" },
            },
        });

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("doubled", Int64Type.Default, false))
            .Build();

        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.OpenAsync(fs);

        var ids = new Int64Array.Builder().Append(5L).Build();
        var doubled = new Int64Array.Builder().Append(999L).Build(); // deliberately not 10
        var batch = new RecordBatch(schema, [ids, doubled], 1);

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(
            async () => await table.WriteAsync([batch]));
        Assert.Contains("doubled", ex.Message);
    }

    private static Apache.Arrow.Schema NestedSchema { get; } = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field("payload", new Apache.Arrow.Types.StructType(
        [
            new Field("score", Int64Type.Default, false),
            new Field("label", StringType.Default, false),
        ]), false))
        .Build();

    private static RecordBatch NestedBatch(long[] ids, long[] scores)
    {
        var idArray = new Int64Array.Builder().AppendRange(ids).Build();
        var scoreArray = new Int64Array.Builder().AppendRange(scores).Build();
        var labelBuilder = new StringArray.Builder();
        foreach (long s in scores)
            labelBuilder.Append($"s{s}");

        var structType = (Apache.Arrow.Types.StructType)NestedSchema.GetFieldByName("payload").DataType;
        var payload = new StructArray(
            structType, ids.Length, [scoreArray, labelBuilder.Build()], ArrowBuffer.Empty, nullCount: 0);

        return new RecordBatch(NestedSchema, [idArray, payload], ids.Length);
    }

    // ── Change Data Feed on a column-mapping, partitioned table ──

    private static Apache.Arrow.Schema IdValueRegionSchema { get; } = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field("value", StringType.Default, true))
        .Field(new Field("region", StringType.Default, true))
        .Build();

    private static RecordBatch IdValueRegionBatch(long[] ids, string[] values, string[] regions)
    {
        var idArray = new Int64Array.Builder().AppendRange(ids).Build();
        var valueBuilder = new StringArray.Builder();
        foreach (string v in values) valueBuilder.Append(v);
        var regionBuilder = new StringArray.Builder();
        foreach (string r in regions) regionBuilder.Append(r);
        return new RecordBatch(IdValueRegionSchema, [idArray, valueBuilder.Build(), regionBuilder.Build()], ids.Length);
    }

    // Creates a Name-mode column-mapping table partitioned by region with CDF enabled (CreateAsync has no CDF
    // switch, so the property is patched into the generated, correctly-mapped metadata as a follow-up commit).
    private async Task<DeltaTable> CreateMappedPartitionedCdfTableAsync() =>
        await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdValueRegionSchema,
            partitionColumns: ["region"],
            columnMappingMode: ColumnMappingMode.Name,
            configuration: new Dictionary<string, string> { [CdfConfig.EnableKey] = "true" });

    /// <summary>
    /// <para>The cross-engine proof for the CDF write layout: EW writes a Change Data Feed on a
    /// COLUMN-MAPPING, PARTITIONED table (INSERT inferred from the AddFile, then an UPDATE that writes
    /// <c>_change_data</c> files), and Spark reads it back via <c>readChangeFeed</c>.</para>
    ///
    /// <para>The <c>_change_data</c> files (and the data files the insert is inferred from) are stored in the
    /// PHYSICAL layout — physical <c>col-&lt;guid&gt;</c> names + parquet field ids, partition column absent.
    /// Spark resolves them through the table's column mapping and re-materializes the partition column, so it
    /// reports the LOGICAL names (<c>id</c>/<c>value</c>/<c>region</c>) with the right partition value and change
    /// types. If EW wrote the feed with logical names (the old behavior), Spark would fail to resolve the
    /// physical layout or surface the wrong columns — an EW-only round-trip could never catch that.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_ChangeDataFeed_MappedPartitioned_SparkReadsLogicalNamesAndPartition()
    {
        Spark.Require();

        long insertVersion, updateVersion;
        await using (var table = await CreateMappedPartitionedCdfTableAsync())
        {
            insertVersion = table.CurrentSnapshot.Version + 1;
            await table.WriteAsync([IdValueRegionBatch([1, 2], ["a", "b"], ["emea", "emea"])]);
            updateVersion = table.CurrentSnapshot.Version + 1;

            // UPDATE id=1's value → "z": a copy-on-write rewrite that emits update_preimage/postimage cdc files.
            await table.UpdateAsync(
                b =>
                {
                    var id = (Int64Array)b.Column("id");
                    var mask = new BooleanArray.Builder();
                    for (int i = 0; i < b.Length; i++) mask.Append(id.GetValue(i) == 1);
                    return mask.Build();
                },
                b =>
                {
                    int vIdx = b.Schema.GetFieldIndex("value");
                    var cols = new IArrowArray[b.ColumnCount];
                    for (int i = 0; i < b.ColumnCount; i++)
                        cols[i] = i == vIdx ? new StringArray.Builder().Append("z").Build() : b.Column(i);
                    return new RecordBatch(b.Schema, cols, b.Length);
                });
        }

        var result = Spark.Invoke("read_changes",
            new { path = _tempDir, start = insertVersion, end = updateVersion });

        // Spark resolved the physical layout to the table's LOGICAL columns + the partition column.
        var columns = result.GetProperty("columns").EnumerateArray().Select(e => e.GetString()!).ToList();
        Assert.Contains("id", columns);
        Assert.Contains("value", columns);
        Assert.Contains("region", columns);
        Assert.Contains("_change_type", columns);
        Assert.DoesNotContain(columns, c => c!.StartsWith("col-", StringComparison.Ordinal));

        // Gather (change_type, id, value, region) tuples.
        var rows = result.GetProperty("rows").EnumerateArray()
            .Select(r => (
                Ct: r.GetProperty("_change_type").GetString(),
                Id: r.GetProperty("id").GetInt64(),
                Value: r.GetProperty("value").GetString(),
                Region: r.GetProperty("region").GetString()))
            .ToList();

        // Every row carries the re-materialized partition value.
        Assert.All(rows, t => Assert.Equal("emea", t.Region));
        // The two inserts, the pre-image (old value "a") and the post-image (new value "z") for id=1.
        Assert.Contains(rows, t => t.Ct == "insert" && t.Id == 2 && t.Value == "b");
        Assert.Contains(rows, t => t.Ct == "update_preimage" && t.Id == 1 && t.Value == "a");
        Assert.Contains(rows, t => t.Ct == "update_postimage" && t.Id == 1 && t.Value == "z");
    }

    /// <summary>
    /// Issue #732: a MERGE's inserted rows share its change files with its updates and deletes, one file per
    /// partition, as Spark's MERGE writes them. Spark reads the feed of such a MERGE on a column-mapped, partitioned,
    /// row-tracking table, whose change files carry the materialized row-tracking columns: every change type, with the
    /// right values and partitions, and the inserts exactly once.
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_MergeChangeFeedWithInserts_SparkReadsEveryChangeType()
    {
        Spark.Require();

        long mergeVersion;
        await using (var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdValueRegionSchema,
            partitionColumns: ["region"],
            columnMappingMode: ColumnMappingMode.Name,
            enableRowTracking: true,
            configuration: new Dictionary<string, string> { [CdfConfig.EnableKey] = "true" }))
        {
            await table.WriteAsync([IdValueRegionBatch([1, 2, 3], ["a", "b", "c"], ["emea", "emea", "apac"])]);
            (_, mergeVersion) = await table.MergeAsync(
                [IdValueRegionBatch([1, 3, 4, 5], ["A", "DEL", "d", "e"], ["emea", "apac", "emea", "apac"])],
                new MergeOptions
                {
                    Keys = ["id"],
                    WhenMatched =
                    [
                        MergeAction.Delete.When(EngineeredWood.Expressions.Expressions.Equal(
                            EngineeredWood.Expressions.UnboundReference.FromParts(["source", "value"]),
                            EngineeredWood.Expressions.Expressions.Lit("DEL"))),
                        MergeAction.Update,
                    ],
                    WhenNotMatched = [MergeAction.Insert],
                });
        }

        var cdc = (await new TransactionLog(new LocalTableFileSystem(_tempDir)).ReadCommitAsync(mergeVersion))
            .OfType<CdcFile>().ToList();
        Assert.Equal(2, cdc.Count);

        var result = Spark.Invoke("read_changes", new { path = _tempDir, start = mergeVersion, end = mergeVersion });
        var rows = result.GetProperty("rows").EnumerateArray()
            .Select(r => (
                Ct: r.GetProperty("_change_type").GetString()!,
                Id: r.GetProperty("id").GetInt64(),
                Value: r.GetProperty("value").GetString()!,
                Region: r.GetProperty("region").GetString()!))
            .OrderBy(t => t.Id).ThenBy(t => t.Ct, StringComparer.Ordinal)
            .ToList();
        Assert.Equal(
            [
                ("update_postimage", 1L, "A", "emea"),
                ("update_preimage", 1L, "a", "emea"),
                ("delete", 3L, "c", "apac"),
                ("insert", 4L, "d", "emea"),
                ("insert", 5L, "e", "apac"),
            ],
            rows);
    }

    /// <summary>
    /// Issue #447: a change feed over a range that spans an ADD COLUMN has ONE schema, and which one depends on
    /// column mapping. EW builds the issue's table (v1 inserts id = 1, v2 adds <c>extra</c>, v3 inserts
    /// (2, 20)) and both engines read the same range; the columns and rows must agree. Spark takes the LATEST
    /// schema without mapping, so an old-version-only read still shows <c>extra</c> as NULL, and the END
    /// version's schema under mapping, so the same read in name mode has no <c>extra</c>. Before the fix EW
    /// returned a batch without <c>extra</c> for the v1 row in every case.
    /// </summary>
    [SkippableTheory]
    [InlineData(ColumnMappingMode.None, false)]
    [InlineData(ColumnMappingMode.None, true)]
    [InlineData(ColumnMappingMode.Name, false)]
    [InlineData(ColumnMappingMode.Name, true)]
    public async Task EwWritten_ChangeDataFeedAcrossAddColumn_EwAndSparkAgreeOnTheSchema(
        ColumnMappingMode mode, bool throughLatest)
    {
        Spark.Require();

        var idOnly = new Apache.Arrow.Schema.Builder().Field(new Field("id", Int64Type.Default, false)).Build();
        var idExtra = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("extra", Int64Type.Default, true))
            .Build();

        long v1, v3;
        var ewColumns = new List<List<string>>();
        var ewRows = new List<(long Id, long? Extra)>();
        await using (var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), idOnly, columnMappingMode: mode,
            configuration: new Dictionary<string, string> { [CdfConfig.EnableKey] = "true" }))
        {
            v1 = await table.WriteAsync([new RecordBatch(idOnly, [new Int64Array.Builder().Append(1).Build()], 1)]);
            await table.AddColumnAsync(new Field("extra", Int64Type.Default, true));
            v3 = await table.WriteAsync([new RecordBatch(idExtra,
                [new Int64Array.Builder().Append(2).Build(), new Int64Array.Builder().Append(20).Build()], 1)]);

            await foreach (var b in table.ReadChangesAsync(new DeltaChangeReadOptions
                { StartVersion = v1, EndVersion = throughLatest ? v3 : v1 }))
            {
                ewColumns.Add(b.Schema.FieldsList.Select(f => f.Name).ToList());
                var id = (Int64Array)b.Column(b.Schema.GetFieldIndex("id"));
                int extraIdx = b.Schema.GetFieldIndex("extra");
                for (int i = 0; i < b.Length; i++)
                    ewRows.Add((id.GetValue(i)!.Value,
                        extraIdx < 0 ? null : ((Int64Array)b.Column(extraIdx)).GetValue(i)));
            }
        }

        var result = Spark.Invoke("read_changes",
            new { path = _tempDir, start = v1, end = throughLatest ? v3 : v1 });

        var sparkColumns = result.GetProperty("columns").EnumerateArray().Select(e => e.GetString()!).ToList();
        bool sparkHasExtra = sparkColumns.Contains("extra");
        var sparkRows = result.GetProperty("rows").EnumerateArray()
            .Select(r => (
                Id: r.GetProperty("id").GetInt64(),
                Extra: sparkHasExtra && r.GetProperty("extra").ValueKind != JsonValueKind.Null
                    ? r.GetProperty("extra").GetInt64() : (long?)null))
            .OrderBy(t => t.Id).ToList();

        // The measured table of the issue: only the name-mode old-version read leaves `extra` out.
        Assert.Equal(mode == ColumnMappingMode.None || throughLatest, sparkHasExtra);

        // One schema for the whole feed, and it is Spark's.
        Assert.NotEmpty(ewColumns);
        Assert.All(ewColumns, c => Assert.Equal(sparkColumns, c));
        Assert.Equal(sparkRows, ewRows.OrderBy(t => t.Id).ToList());
    }

    /// <summary>
    /// EW writes a ROW TRACKING + CDF table and Spark reads the feed. The claim is that the two hidden
    /// materialized columns EW now puts in every <c>_change_data</c> file — which is how a change row carries
    /// any identity at all, a <c>cdc</c> action having no <c>baseRowId</c> — do not disturb a conformant
    /// reader: Spark reports the table's own columns and change types and nothing else.
    ///
    /// <para>Worth measuring rather than assuming, because Spark's <c>readChangeFeed</c> does NOT surface
    /// row ids (measured: <c>_metadata</c> does not even resolve on the feed), so the columns are ones it
    /// never asked for. A reader that resolved the change file against the table schema positionally, rather
    /// than by name, would surface them as data.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_RowTrackingChangeDataFeed_SparkReadsTheFeedWithoutTheHiddenColumns()
    {
        Spark.Require();

        long insertVersion, updateVersion;
        string matRowIdName, matRowVerName;
        await using (var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdRegionSchema,
            enableRowTracking: true,
            configuration: new Dictionary<string, string> { [CdfConfig.EnableKey] = "true" }))
        {
            var (rid, rver) = EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig
                .TryGetMaterializedColumnNames(table.CurrentSnapshot.Metadata.Configuration);
            matRowIdName = rid!;
            matRowVerName = rver!;

            insertVersion = table.CurrentSnapshot.Version + 1;
            await table.WriteAsync([IdRegionBatch([10, 20, 30], ["us", "eu", "apac"])]);
            updateVersion = table.CurrentSnapshot.Version + 1;
            await table.UpdateAsync(
                b =>
                {
                    var id = (Int64Array)b.Column("id");
                    var mask = new BooleanArray.Builder();
                    for (int i = 0; i < b.Length; i++) mask.Append(id.GetValue(i) == 20);
                    return mask.Build();
                },
                b =>
                {
                    int rIdx = b.Schema.GetFieldIndex("region");
                    var cols = new IArrowArray[b.ColumnCount];
                    for (int i = 0; i < b.ColumnCount; i++)
                        cols[i] = i == rIdx ? new StringArray.Builder().Append("EU").Build() : b.Column(i);
                    return new RecordBatch(b.Schema, cols, b.Length);
                });
        }

        var result = Spark.Invoke("read_changes",
            new { path = _tempDir, start = insertVersion, end = updateVersion });

        var columns = result.GetProperty("columns").EnumerateArray().Select(e => e.GetString()!).ToList();
        Assert.Equal(
            ["id", "region", "_change_type", "_commit_version", "_commit_timestamp"],
            columns);
        Assert.DoesNotContain(matRowIdName, columns);
        Assert.DoesNotContain(matRowVerName, columns);

        var rows = result.GetProperty("rows").EnumerateArray()
            .Select(r => (Ct: r.GetProperty("_change_type").GetString(),
                          Id: r.GetProperty("id").GetInt64(),
                          Region: r.GetProperty("region").GetString()))
            .ToList();
        Assert.Equal(5, rows.Count); // 3 inserts + pre-image + post-image
        Assert.Contains(rows, t => t.Ct == "update_preimage" && t.Id == 20 && t.Region == "eu");
        Assert.Contains(rows, t => t.Ct == "update_postimage" && t.Id == 20 && t.Region == "EU");

        // And the ids themselves still resolve for Spark on the TABLE — the change files did not disturb them.
        var ids = RowIdsById(Spark.Invoke("read_row_ids", new { path = _tempDir }));
        Assert.Equal([0L, 1L, 2L], ids.Values.OrderBy(v => v).ToArray());
    }

    /// <summary>
    /// <para>ID-MODE column mapping + row tracking + CDF — the combination that decides whether the hidden
    /// materialized columns need a parquet <c>field_id</c>. In <c>id</c> mode a conformant reader resolves
    /// data-file columns by field id, but the two materialized row-tracking columns are NOT in the table
    /// schema, so no id exists for them: EW appends them after
    /// <see cref="ColumnMappingRecursive.ToPhysical(Apache.Arrow.RecordBatch, Schema.StructType, ColumnMappingMode)"/> has stamped every mapped field, and the
    /// <c>_change_data</c> files inherit that shape. Whether that leaves them unresolvable was open.</para>
    ///
    /// <para>MEASURED against Spark 4.0.1 / delta-spark 4.0.0 — both halves of the answer:</para>
    /// <list type="bullet">
    /// <item>Spark resolves EW's ids THROUGH id-mode mapping: a materializing UPDATE preserves 0,1,2 with each
    /// row's original commit version, exactly as in name mode.</item>
    /// <item>Spark's OWN id-mode row-tracking files stamp NO field id on the materialized columns or on
    /// <c>_change_type</c>, in data files and change files alike, and <c>delta.columnMapping.maxColumnId</c>
    /// counts only the user columns — so the declared physical NAME is the sole lookup key for these columns in
    /// BOTH mapping modes. The footer assertions below pin EW to that shape, so a later change that
    /// "helpfully" invents an id for them fails here rather than in a foreign reader.</item>
    /// </list>
    /// </summary>
    [SkippableFact]
    public async Task EwUpdated_RowTracking_IdModeColumnMapping_SparkResolvesIdsAndFeed()
    {
        Spark.Require();

        long insertVersion, updateVersion;
        string matRowIdName, matRowVerName;
        await using (var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdRegionSchema,
            columnMappingMode: ColumnMappingMode.Id,
            enableRowTracking: true,
            configuration: new Dictionary<string, string> { [CdfConfig.EnableKey] = "true" }))
        {
            var (rid, rver) = EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig
                .TryGetMaterializedColumnNames(table.CurrentSnapshot.Metadata.Configuration);
            matRowIdName = rid!;
            matRowVerName = rver!;

            insertVersion = table.CurrentSnapshot.Version + 1;
            await table.WriteAsync([IdRegionBatch([10, 20, 30], ["us", "eu", "apac"])]); // ids 0,1,2
            updateVersion = table.CurrentSnapshot.Version + 1;
            await table.UpdateAsync(
                b =>
                {
                    var id = (Int64Array)b.Column("id");
                    var mask = new BooleanArray.Builder();
                    for (int i = 0; i < b.Length; i++) mask.Append(id.GetValue(i) == 20);
                    return mask.Build();
                },
                b =>
                {
                    int rIdx = b.Schema.GetFieldIndex("region");
                    var cols = new IArrowArray[b.ColumnCount];
                    for (int i = 0; i < b.ColumnCount; i++)
                        cols[i] = i == rIdx ? new StringArray.Builder().Append("EU").Build() : b.Column(i);
                    return new RecordBatch(b.Schema, cols, b.Length);
                });
        }

        // The rewrite moved every row to a new file, so these ids can only come from the materialized column —
        // resolved by Spark under id-mode mapping, which is the claim.
        var rowIdResult = Spark.Invoke("read_row_ids", new { path = _tempDir });
        var idToRowId = RowIdsById(rowIdResult);
        Assert.Equal(0L, idToRowId[10]);
        Assert.Equal(1L, idToRowId[20]);
        Assert.Equal(2L, idToRowId[30]);

        // Only the updated row's commit version advances; the untouched rows keep the version that created them.
        var idToVersion = rowIdResult.GetProperty("rows").EnumerateArray().ToDictionary(
            r => r.GetProperty("id").GetInt64(),
            r => r.GetProperty("row_commit_version").GetInt64());
        Assert.Equal(insertVersion, idToVersion[10]);
        Assert.Equal(updateVersion, idToVersion[20]);
        Assert.Equal(insertVersion, idToVersion[30]);

        // The footer shape, against Spark's own: mapped columns carry their field id; the materialized columns
        // and _change_type carry NONE and are found by name.
        var files = await ParquetFieldIdsAsync();
        foreach (var (file, columns) in files)
        {
            foreach (var (name, fieldId) in columns)
            {
                if (name == matRowIdName || name == matRowVerName || name == CdfConfig.ChangeTypeColumn)
                    Assert.Null(fieldId);
                else
                    Assert.NotNull(fieldId);
            }
        }

        // Both kinds of file must actually carry the materialized columns, or the assertion above is vacuous:
        // the rewritten data file (its rows moved) and the change file (a cdc action has no baseRowId at all).
        var materializing = files
            .Where(f => f.Columns.Any(c => c.Name == matRowIdName))
            .Select(f => f.File).ToList();
        Assert.Contains(materializing, f => !f.Contains(CdfConfig.ChangeDataDir, StringComparison.Ordinal));
        Assert.Contains(materializing, f => f.Contains(CdfConfig.ChangeDataDir, StringComparison.Ordinal));

        // And the feed itself still reads clean: logical columns only, no hidden column leaking out as data.
        var changes = Spark.Invoke("read_changes",
            new { path = _tempDir, start = insertVersion, end = updateVersion });
        Assert.Equal(
            ["id", "region", "_change_type", "_commit_version", "_commit_timestamp"],
            changes.GetProperty("columns").EnumerateArray().Select(e => e.GetString()!).ToList());
    }

    /// <summary>
    /// Every data file and <c>_change_data</c> file of the table under test, as (path relative to the table
    /// root, top-level columns with their parquet field id). Reading the FOOTER is the point: it is the only
    /// way to see what a foreign reader resolves against, which an Arrow-level round-trip through EW's own
    /// reader cannot show.
    /// </summary>
    private async Task<List<(string File, List<(string Name, int? FieldId)> Columns)>> ParquetFieldIdsAsync()
    {
        var result = new List<(string, List<(string, int?)>)>();
        string changeDataDir = Path.Combine(_tempDir, CdfConfig.ChangeDataDir);

        // OrderBy rather than Order(), and the manual relative path below rather than Path.GetRelativePath:
        // this project also targets net472, where neither exists.
        var paths = Directory.GetFiles(_tempDir, "*.parquet")
            .OrderBy(p => p, StringComparer.Ordinal).ToList();
        if (Directory.Exists(changeDataDir))
        {
            paths.AddRange(Directory.GetFiles(changeDataDir, "*.parquet")
                .OrderBy(p => p, StringComparer.Ordinal));
        }

        foreach (string path in paths)
        {
            await using var file = new LocalRandomAccessFile(path);
            using var reader = new EngineeredWood.Parquet.ParquetFileReader(file, ownsFile: false);
            var schema = await reader.GetSchemaAsync();
            result.Add((
                path.Substring(_tempDir.Length)
                    .TrimStart(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar),
                schema.Root.Children.Select(c => (c.Name, c.Element.FieldId)).ToList()));
        }

        Assert.NotEmpty(result);
        return result;
    }

    /// <summary>
    /// The direction that decides whether EW's feed-side resolution is conformant or merely self-consistent:
    /// SPARK writes a row-tracking + CDF table and does its own UPDATE and DELETE, and EW reads the resulting
    /// CHANGE FEED with <c>ReadChangesWithRowTrackingAsync</c>. Every identity in the feed must be the one
    /// Spark assigned, resolved out of Spark's own change files.
    ///
    /// <para>Two things make this discriminating, both MEASURED from Spark 4.0.1 rather than assumed.
    /// Spark's materialized columns are named <c>_row-id-col-&lt;uuid&gt;</c> — hyphenated, unlike EW's
    /// <c>_row_id_&lt;hex&gt;</c> — so EW has to find them through the table's declared property. And Spark
    /// writes the <c>update_postimage</c> row's commit version as NULL, leaving it to be defaulted; a reader
    /// that reported that null verbatim would say the post-image row has no version, when it plainly belongs
    /// to the commit that produced it.</para>
    /// </summary>
    [SkippableFact]
    public async Task SparkWritten_RowTrackingChangeDataFeed_EwResolvesSparksIds()
    {
        Spark.Require();

        Spark.Invoke("write", new
        {
            path = _tempDir,
            schema = "id long, region string",
            rows = new object[]
            {
                new object[] { 10L, "us" }, new object[] { 20L, "eu" }, new object[] { 30L, "apac" },
            },
            options = new Dictionary<string, string>
            {
                ["delta.enableRowTracking"] = "true",
                ["delta.enableChangeDataFeed"] = "true",
            },
            sql = new[] { "UPDATE delta.`{path}` SET region = 'EU' WHERE id = 20" },
        });

        // Spark's own view of each surviving row's stable id, taken BEFORE the delete removes one of them.
        var sparkIds = RowIdsById(Spark.Invoke("read_row_ids", new { path = _tempDir }));
        Assert.Equal([0L, 1L, 2L], sparkIds.Values.OrderBy(v => v).ToArray());

        Spark.Invoke("sql", new { path = _tempDir, sql = new[] { "DELETE FROM delta.`{path}` WHERE id = 30" } });

        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        var feed = new List<(string Change, long Id, long? RowId, long? RowVersion, long Commit)>();
        await foreach (var batch in table.ReadChangesAsync(new DeltaChangeReadOptions { StartVersion = 0, EndVersion = table.CurrentSnapshot.Version, Metadata = DeltaRowMetadata.RowTracking }))
        {
            var change = (StringArray)batch.Column("_change_type");
            var id = (Int64Array)batch.Column("id");
            var rowId = (Int64Array)batch.Column(
                EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig.RowIdColumnName);
            var rowVer = (Int64Array)batch.Column(
                EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig.RowCommitVersionColumnName);
            var commit = (Int64Array)batch.Column("_commit_version");
            for (int i = 0; i < batch.Length; i++)
            {
                feed.Add((change.GetString(i), id.GetValue(i)!.Value,
                          rowId.IsNull(i) ? null : rowId.GetValue(i),
                          rowVer.IsNull(i) ? null : rowVer.GetValue(i),
                          commit.GetValue(i)!.Value));
            }

            // Spark's hidden columns are Spark-named; none of them may reach the feed.
            Assert.DoesNotContain(batch.Schema.FieldsList,
                f => f.Name.StartsWith("_row-id-col-", StringComparison.Ordinal)
                     || f.Name.StartsWith("_row-commit-version-col-", StringComparison.Ordinal));
        }

        // The UPDATE: both images of id=20 report the id SPARK gave that row, not a fresh or positional one.
        var pre = Assert.Single(feed, r => r.Change == "update_preimage");
        var post = Assert.Single(feed, r => r.Change == "update_postimage");
        Assert.Equal(20, pre.Id);
        Assert.Equal(sparkIds[20], pre.RowId);
        Assert.Equal(sparkIds[20], post.RowId);

        // Spark leaves the post-image's commit version NULL, meaning "the version being committed".
        Assert.Equal(post.Commit, post.RowVersion);
        Assert.True(pre.RowVersion < post.RowVersion,
            $"the pre-image should belong to an earlier version than the post-image, got "
            + $"{pre.RowVersion} and {post.RowVersion}");

        // The DELETE: the removed row reports the identity it had while it was still in the table.
        var deleted = Assert.Single(feed, r => r.Change == "delete");
        Assert.Equal(30, deleted.Id);
        Assert.Equal(sparkIds[30], deleted.RowId);
    }

    // Creates an UNMAPPED table partitioned by region with CDF enabled at creation.
    private async Task<DeltaTable> CreatePartitionedCdfTableAsync() =>
        await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdValueRegionSchema,
            partitionColumns: ["region"],
            configuration: new Dictionary<string, string> { [CdfConfig.EnableKey] = "true" });

    /// <summary>Transient row addresses (<c>_ew_row_address</c>) of the rows whose <c>id</c> is listed.</summary>
    private static async Task<List<long>> RowIdsOfAsync(DeltaTable table, params long[] ids)
    {
        var wanted = new HashSet<long>(ids);
        var result = new List<long>();
        await foreach (var b in table.ReadAsync(new DeltaReadOptions { Metadata = DeltaRowMetadata.RowAddress }))
        {
            var id = (Int64Array)b.Column("id");
            var rid = (Int64Array)b.Column(TransientRowAddress.ColumnName);
            for (int i = 0; i < b.Length; i++)
                if (wanted.Contains(id.GetValue(i)!.Value))
                    result.Add(rid.GetValue(i)!.Value);
        }
        return result;
    }

    /// <summary>
    /// <para>The cross-engine proof for Change Data Feed on the COPY-ON-WRITE row-id DML paths
    /// (<see cref="DeltaTable.UpdateByRowIdsAsync(RecordBatch, string?, CancellationToken)"/> and
    /// <see cref="DeltaTable.DeleteByRowIdsAsync"/>). Both commit <c>remove</c>(old)+<c>add</c>(new) for each
    /// rewritten file, so without change files the feed would be INFERRED — reporting every surviving row of
    /// the file as deleted and re-inserted. Each path therefore writes <c>_change_data</c> files for exactly
    /// the rows it touched, and a version carrying <c>cdc</c> actions is read cdc-only.</para>
    ///
    /// <para>The table is PARTITIONED so the change files' partition values are exercised end to end. Note what
    /// this tier does and does not prove: Spark resolves a change file by NAME, so it reads the feed correctly
    /// whether or not the partition column is in the file bytes (MEASURED — it passes with the writer's
    /// partition-column strip disabled). The strict reader is EW's own, which re-materializes partition columns
    /// POSITIONALLY; that half is pinned by <c>RowIdDmlTests</c>. What Spark alone can prove is that the cdc
    /// actions make the rewrite commit read as three row-level changes instead of an inferred whole-file
    /// delete + insert.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwRowIdDml_CopyOnWrite_ChangeDataFeed_SparkReadsPreImagePostImageAndDelete()
    {
        Spark.Require();

        long updateVersion, deleteVersion;
        await using (var table = await CreatePartitionedCdfTableAsync())
        {
            await table.WriteAsync([IdValueRegionBatch([1, 2, 3], ["a", "b", "c"], ["emea", "emea", "emea"])]);

            // UPDATE id=2's value → "z" by transient rowid (copy-on-write rewrite of its file).
            updateVersion = table.CurrentSnapshot.Version + 1;
            var selection2 = RowSelection.FromRowAddresses(
                await RowIdsOfAsync(table, 2), table.CurrentSnapshot);
            Assert.Equal(updateVersion, await table.UpdateRowsAsync(selection2, (_, batches, _) =>
            {
                var outp = new List<RecordBatch>(batches.Count);
                foreach (var b in batches)
                {
                    var id = (Int64Array)b.Column("id");
                    var value = (StringArray)b.Column("value");
                    var nb = new StringArray.Builder();
                    for (int i = 0; i < b.Length; i++)
                        nb.Append(id.GetValue(i) == 2 ? "z" : value.GetString(i));
                    var columns = new IArrowArray[b.ColumnCount];
                    for (int c = 0; c < b.ColumnCount; c++)
                        columns[c] = b.Schema.FieldsList[c].Name == "value" ? nb.Build() : b.Column(c);
                    outp.Add(new RecordBatch(b.Schema, columns, b.Length));
                }
                return outp;
            }));

            // DELETE id=3 by transient rowid (copy-on-write again — no deletion vectors on this table).
            deleteVersion = table.CurrentSnapshot.Version + 1;
            var (deleted, version) = await table.DeleteRowsAsync(
                RowSelection.FromRowAddresses(await RowIdsOfAsync(table, 3), table.CurrentSnapshot),
                RowDeleteMode.CopyOnWrite);
            Assert.Equal(1, deleted);
            Assert.Equal(deleteVersion, version);
        }

        var result = Spark.Invoke("read_changes",
            new { path = _tempDir, start = updateVersion, end = deleteVersion });

        var rows = result.GetProperty("rows").EnumerateArray()
            .Select(r => (
                Ct: r.GetProperty(CdfConfig.ChangeTypeColumn).GetString(),
                Id: r.GetProperty("id").GetInt64(),
                Value: r.GetProperty("value").GetString(),
                Region: r.GetProperty("region").GetString()))
            .OrderBy(t => t.Ct, StringComparer.Ordinal).ThenBy(t => t.Id)
            .ToList();

        // Exactly the touched rows: id=1 was rewritten by neither statement, and the delete's surviving rows
        // are not re-inserted. Every row carries the re-materialized partition value.
        Assert.Equal(
            [
                ("delete", 3L, "c", "emea"),
                ("update_postimage", 2L, "z", "emea"),
                ("update_preimage", 2L, "b", "emea"),
            ],
            rows);

        // …and the table itself reads as the two survivors with the update applied.
        var table_ = Spark.Invoke("read", new { path = _tempDir });
        var data = table_.GetProperty("rows").EnumerateArray()
            .Select(r => (Id: r.GetProperty("id").GetInt64(), Value: r.GetProperty("value").GetString()))
            .OrderBy(t => t.Id).ToList();
        Assert.Equal([(1L, "a"), (2L, "z")], data);
    }

    // ── CDF inference over a deletion-vector-carrying file ──

    // Creates an unmapped table with BOTH deletion vectors and CDF enabled at creation.
    private async Task<DeltaTable> CreateCdfDvTableAsync() =>
        await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdRegionSchema,
            enableDeletionVectors: true,
            configuration: new Dictionary<string, string> { [CdfConfig.EnableKey] = "true" });

    /// <summary>
    /// <para>A commit that carries no <c>cdc</c> action is read by INFERENCE — the removed files' rows become
    /// deletes, the added files' rows become inserts. When the removed file carries a DELETION VECTOR, the rows
    /// it marks are NOT part of that change: they were reported as deletes when the DV itself committed. This
    /// pins EW's inference against the reference implementation's.</para>
    ///
    /// <para>The scenario: append five rows, DV-delete <c>id=2</c> (a soft delete, so v3 writes a
    /// <c>_change_data</c> file and reports that one delete), then OVERWRITE — which removes the DV-carrying
    /// file and emits no cdc action, so v4 is inferred. Spark must report only the four SURVIVORS as deletes;
    /// re-reporting <c>id=2</c> would count one row's deletion twice across the history.</para>
    ///
    /// <para>Spark is a true oracle here: it reads the on-disk log and data files, which are identical whether
    /// or not EW's own reader honors the DV. Measured against Spark 4.0 — before the DV-aware inference fix EW
    /// reported five deletes at v4 where Spark reported four.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwWritten_CdfInference_OverDeletionVector_MatchesSparkFeed()
    {
        Spark.Require();

        long appendVersion, deleteVersion, overwriteVersion;
        await using (var table = await CreateCdfDvTableAsync())
        {
            appendVersion = table.CurrentSnapshot.Version + 1;
            await table.WriteAsync([IdRegionBatch([1, 2, 3, 4, 5], ["emea", "emea", "emea", "emea", "emea"])]);

            deleteVersion = table.CurrentSnapshot.Version + 1;
            await table.DeleteAsync(b =>
            {
                var id = (Int64Array)b.Column("id");
                var mask = new BooleanArray.Builder();
                for (int i = 0; i < b.Length; i++) mask.Append(id.GetValue(i) == 2);
                return mask.Build();
            });

            // The scenario is only meaningful if the DELETE actually soft-deleted via a DV rather than
            // rewriting the file — otherwise the removed file below carries nothing to double-count.
            Assert.Contains(table.CurrentSnapshot.ActiveFiles.Values, a => a.DeletionVector is not null);

            overwriteVersion = table.CurrentSnapshot.Version + 1;
            await table.WriteAsync([IdRegionBatch([9], ["emea"])], DeltaWriteMode.Overwrite);
        }

        // The inferred version, as each engine sees it.
        var sparkInferred = SparkChanges(overwriteVersion, overwriteVersion);
        var ewInferred = await EwChangesAsync(overwriteVersion, overwriteVersion);

        // id=2 was already reported deleted at the DV commit; only the four survivors are deleted here.
        var expected = new List<(string, long)>
        {
            ("delete", 1), ("delete", 3), ("delete", 4), ("delete", 5), ("insert", 9),
        };
        Assert.Equal(expected, sparkInferred);
        Assert.Equal(expected, ewInferred);
        Assert.Equal(sparkInferred, ewInferred);

        // Across the whole history the deletion of id=2 is reported EXACTLY once — at the DV commit, not
        // again at the overwrite. This is the property the double-count broke.
        var sparkAll = SparkChanges(appendVersion, overwriteVersion);
        var ewAll = await EwChangesAsync(appendVersion, overwriteVersion);
        Assert.Equal(sparkAll, ewAll);
        Assert.Single(sparkAll, t => t is { Ct: "delete", Id: 2 });
    }

    /// <summary>
    /// <para>EW compacts a table whose live files span ADD/DROP/RENAME COLUMN vintages, and Spark reads the
    /// result. ADD and DROP are metadata-only commits, so the files being merged carry DIFFERENT column sets;
    /// compaction has to reconcile each to the current schema before they can share an output file, and pair
    /// their columns BY NAME, since position no longer means the same thing across vintages.</para>
    ///
    /// <para>This is the case where being wrong is silent. A positional pairing lands one column's values
    /// under another column's name; when the types happen to be compatible nothing raises, and the table
    /// simply holds different data than it did before the OPTIMIZE. An EW-only round-trip cannot rule that
    /// out — it would read its own mislabeled output back through the same mapping and agree with itself.
    /// Spark resolves the compacted file through the table's column mapping independently, so it is the check
    /// that the physical names, field ids and values still line up.</para>
    ///
    /// <para>Compaction is a pure reorganization (<c>dataChange: false</c>), so Spark must see exactly the
    /// rows it saw before — asserted here against the same query run on both sides of the compaction.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwCompacted_SchemaEvolvedMappedTable_SparkReadsSameRows()
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);
        var v1Schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, true))
            .Field(new Field("amount", Int64Type.Default, true))
            .Build();

        await using (var table = await DeltaTable.CreateAsync(
            fs, v1Schema, columnMappingMode: ColumnMappingMode.Name))
        {
            // Vintage 1: (id, amount).
            await table.WriteAsync([new RecordBatch(v1Schema,
                [
                    new Int64Array.Builder().AppendRange([1L, 2L]).Build(),
                    new Int64Array.Builder().AppendRange([10L, 20L]).Build(),
                ], 2)]);

            await table.RenameColumnAsync("amount", "total");
            await table.AddColumnAsync(new Field("note", StringType.Default, true));

            // Vintage 2: (id, total, note) — renamed column plus one the first file has never heard of.
            await table.WriteAsync([new RecordBatch(
                new Apache.Arrow.Schema.Builder()
                    .Field(new Field("id", Int64Type.Default, true))
                    .Field(new Field("total", Int64Type.Default, true))
                    .Field(new Field("note", StringType.Default, true))
                    .Build(),
                [
                    new Int64Array.Builder().Append(3L).Build(),
                    new Int64Array.Builder().Append(30L).Build(),
                    new StringArray.Builder().Append("n3").Build(),
                ], 1)]);

            await table.DropColumnAsync("total");

            // Vintage 3: (id, note) — and now the first two files carry a column the schema has dropped.
            await table.WriteAsync([new RecordBatch(
                new Apache.Arrow.Schema.Builder()
                    .Field(new Field("id", Int64Type.Default, true))
                    .Field(new Field("note", StringType.Default, true))
                    .Build(),
                [
                    new Int64Array.Builder().Append(4L).Build(),
                    new StringArray.Builder().Append("n4").Build(),
                ], 1)]);

            Assert.Equal(3, table.CurrentSnapshot.ActiveFiles.Count);
        }

        var before = SparkIdNoteRows();
        Assert.Equal(
            [(1L, null), (2L, null), (3L, "n3"), (4L, "n4")],
            before);

        await using (var table = await DeltaTable.OpenAsync(fs))
        {
            var version = await table.CompactAsync(
                new CompactionOptions { MinFileSize = long.MaxValue, TargetFileSize = long.MaxValue });
            Assert.NotNull(version);
            Assert.Single(table.CurrentSnapshot.ActiveFiles);
        }

        // The reference implementation reads the merged file: same rows, and the dropped column does not
        // reappear in the schema it resolves.
        Assert.Equal(before, SparkIdNoteRows());

        var columns = Spark.Invoke("read", new { path = _tempDir })
            .GetProperty("columns").EnumerateArray().Select(e => e.GetString()!).ToList();
        Assert.Equal(["id", "note"], columns);
    }

    private List<(long Id, string? Note)> SparkIdNoteRows()
    {
        var result = Spark.Invoke("read", new { path = _tempDir });
        var rows = result.GetProperty("rows").EnumerateArray()
            .Select(r => (
                r.GetProperty("id").GetInt64(),
                r.GetProperty("note").ValueKind == JsonValueKind.Null
                    ? null
                    : r.GetProperty("note").GetString()))
            .ToList();
        rows.Sort();
        return rows;
    }

    private List<(string Ct, long Id)> SparkChanges(long start, long end)
    {
        var result = Spark.Invoke("read_changes", new { path = _tempDir, start, end });
        return result.GetProperty("rows").EnumerateArray()
            .Select(r => (r.GetProperty(CdfConfig.ChangeTypeColumn).GetString()!,
                          r.GetProperty("id").GetInt64()))
            .OrderBy(t => t.Item1, StringComparer.Ordinal).ThenBy(t => t.Item2)
            .ToList();
    }

    private async Task<List<(string Ct, long Id)>> EwChangesAsync(long start, long end)
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.OpenAsync(fs);
        var rows = new List<(string, long)>();
        await foreach (var b in table.ReadChangesAsync(new DeltaChangeReadOptions { StartVersion = start, EndVersion = end }))
        {
            var ids = (Int64Array)b.Column("id");
            var ct = (StringArray)b.Column(b.Schema.GetFieldIndex(CdfConfig.ChangeTypeColumn));
            for (int i = 0; i < b.Length; i++)
                rows.Add((ct.GetString(i), ids.GetValue(i)!.Value));
        }

        return rows.OrderBy(t => t.Item1, StringComparer.Ordinal).ThenBy(t => t.Item2).ToList();
    }

    // ── Create-time feature enablement ──
    //
    // `CreateAsync(configuration: …)` turns a `delta.enable*` property into a real feature: the property in
    // the metadata AND the matching entry in the commit-0 protocol. Getting only the first half is precisely
    // what a strict reader rejects (DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH: "enabled in metadata but not
    // listed in protocol"), and nothing inside EngineeredWood notices — its own reader does not consult the
    // feature lists. The reference implementation is the only oracle for that half, so each test below has
    // Spark not merely READ the table but WRITE THROUGH it, which is where the protocol check actually runs.

    /// <summary>
    /// <para>In-commit timestamps: EW creates the table with <c>delta.enableInCommitTimestamps</c>, Spark
    /// mutates it, and Spark stamps its OWN commit with an <c>inCommitTimestamp</c> that follows EW's.</para>
    ///
    /// <para>The timestamps are read RAW off disk rather than through
    /// <see cref="Snapshot.Snapshot.InCommitTimestamp"/>, because <c>InCommitTimestamp.GetTimestamp</c> falls
    /// back to commitInfo's informational <c>timestamp</c> field — so a snapshot value proves nothing about
    /// whether the feature is live. The key's presence in the JSON does.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwCreated_InCommitTimestampsProperty_SparkWritesThroughAndStampsItsOwnCommit()
    {
        Spark.Require();

        long ewVersion;
        await using (var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdRegionSchema,
            configuration: new Dictionary<string, string> { [InCommitTimestamp.EnableKey] = "true" }))
        {
            await table.WriteAsync([IdRegionBatch([1, 2, 3], ["us", "eu", "us"])]);
            ewVersion = table.CurrentSnapshot.Version;
        }

        var result = Spark.Invoke("sql", new
        {
            path = _tempDir,
            sql = new[] { "DELETE FROM delta.`{path}` WHERE id = 2" },
        });

        Assert.Contains("inCommitTimestamp", TableFeatures(result));

        long ewStamp = CommitInfoOnDisk(ewVersion).GetProperty("inCommitTimestamp").GetInt64();
        long sparkStamp = CommitInfoOnDisk(ewVersion + 1).GetProperty("inCommitTimestamp").GetInt64();
        Assert.True(sparkStamp >= ewStamp, $"Spark's stamp {sparkStamp} must not precede EW's {ewStamp}");

        // Commit 0 carries one too: enabling at CREATION is what makes the enablement-version/timestamp
        // pair unnecessary, and that only holds if the creation commit itself is stamped.
        Assert.True(CommitInfoOnDisk(0).TryGetProperty("inCommitTimestamp", out _));

        await using var reopened = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        Assert.Equal([(1L, "us"), (3L, "us")], await ReadAllViaEw(reopened));
    }

    /// <summary>
    /// IcebergCompat V1 / V2: the reference implementation resolves the declared feature and reads the
    /// rows. Column mapping is a hard dependency of both, and at writer 7 it must be spelled out in BOTH
    /// feature lists — if it were not, Spark would read the table as unmapped and fail to resolve the
    /// physical <c>col-&lt;guid&gt;</c> column names in the data files.
    /// </summary>
    [SkippableTheory]
    [InlineData(IcebergCompat.EnableV1Key, "icebergCompatV1")]
    [InlineData(IcebergCompat.EnableV2Key, "icebergCompatV2")]
    public async Task EwCreated_IcebergCompatProperty_SparkResolvesFeatureAndReadsRows(
        string enableKey, string feature)
    {
        Spark.Require();

        await using var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdRegionSchema,
            columnMappingMode: ColumnMappingMode.Name,
            configuration: new Dictionary<string, string> { [enableKey] = "true" });
        await table.WriteAsync([IdRegionBatch([1, 2, 3], ["us", "eu", "us"])]);

        var result = Spark.Invoke("read", new { path = _tempDir });

        Assert.Equal(await ReadAllViaEw(table), RowsFromJson(result));
        var features = TableFeatures(result);
        Assert.Contains(feature, features);
        Assert.Contains("columnMapping", features);
    }

    /// <summary>
    /// <para>Every property-enabled feature at once on one table — deletion vectors, row tracking,
    /// in-commit timestamps, change data feed, column mapping — then Spark DELETEs through it.</para>
    ///
    /// <para>Spark's writer-side protocol check runs against the WHOLE declaration set, so this is the
    /// test that fails if any one of them is enabled in metadata without being listed (or listed without
    /// its dependency: <c>rowTracking</c> needs <c>domainMetadata</c>). EW then reads Spark's result,
    /// and its own change feed for the version it wrote.</para>
    /// </summary>
    [SkippableFact]
    public async Task EwCreated_AllFeaturesViaProperties_SparkDeletesThroughItAndEwReadsBack()
    {
        Spark.Require();

        long insertVersion;
        await using (var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdRegionSchema,
            columnMappingMode: ColumnMappingMode.Name,
            configuration: new Dictionary<string, string>
            {
                [EngineeredWood.DeltaLake.DeletionVectors.DeletionVectorConfig.EnableKey] = "true",
                [EngineeredWood.DeltaLake.RowTracking.RowTrackingConfig.EnableKey] = "true",
                [InCommitTimestamp.EnableKey] = "true",
                [CdfConfig.EnableKey] = "true",
            }))
        {
            insertVersion = table.CurrentSnapshot.Version + 1;
            await table.WriteAsync([IdRegionBatch([1, 2, 3], ["us", "eu", "us"])]);
        }

        var result = Spark.Invoke("sql", new
        {
            path = _tempDir,
            sql = new[] { "DELETE FROM delta.`{path}` WHERE id = 2" },
        });

        var features = TableFeatures(result);
        Assert.All(
            new[]
            {
                "deletionVectors", "rowTracking", "domainMetadata",
                "inCommitTimestamp", "changeDataFeed", "columnMapping",
            },
            f => Assert.Contains(f, features));

        var sparkRows = result.GetProperty("rows").EnumerateArray()
            .Select(r => (r.GetProperty("id").GetInt64(), r.GetProperty("region").GetString()!))
            .OrderBy(t => t.Item1).ToList();
        Assert.Equal([(1L, "us"), (3L, "us")], sparkRows);

        await using var reopened = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        Assert.Equal([(1L, "us"), (3L, "us")], await ReadAllViaEw(reopened));
        Assert.Equal(
            [("insert", 1L), ("insert", 2L), ("insert", 3L)],
            await EwChangesAsync(insertVersion, insertVersion));
    }

    private static List<string?> TableFeatures(JsonElement result) =>
        result.GetProperty("detail").GetProperty("table_features")
            .EnumerateArray().Select(f => f.GetString()).ToList();

    // ── What Spark's own idempotent-write rule IS ──

    /// <summary>
    /// Pins the behaviour <see cref="AppTransactionPrecondition.NotApplied"/> was defined to match, because
    /// the definition rests on a MEASUREMENT of Spark rather than on anything the protocol states — the spec
    /// describes the <c>txn</c> action's shape and leaves the policy to the engine, and delta-rs 1.6.2
    /// implements no deduplication at all. If a future Spark changes this, that must surface here rather than
    /// silently make our documentation wrong.
    ///
    /// <para>Three things at once, since a Spark session costs 15-20s: an already-recorded version is skipped
    /// SILENTLY (no exception, and no new table version — the skip is total), a GAP is applied, and the skip
    /// is by <c>&gt;=</c> rather than by equality, so an older batch is skipped too.</para>
    /// </summary>
    [SkippableFact]
    public void Spark_IdempotentWrite_SkipsAtOrBelowTheRecordedVersion_AndToleratesAGap()
    {
        Spark.Require();

        // Records version 5 for the producer.
        Spark.Invoke("write", new
        {
            path = _tempDir,
            rows = new[] { new object[] { 1L } },
            schema = "id long",
            mode = "overwrite",
            options = new Dictionary<string, object> { ["txnAppId"] = AppId, ["txnVersion"] = 5 },
        });
        Assert.Equal(5, RecordedTxnVersionOnDisk(AppId));

        // Equal, then lower: both skipped, and skipped SILENTLY — the row count is the proof, since a
        // refusal would have surfaced as an error from the driver rather than as a quiet no-op.
        foreach (int replayed in new[] { 5, 4 })
        {
            var result = SparkIdempotentAppend(id: 90 + replayed, version: replayed);
            Assert.Single(result.GetProperty("rows").EnumerateArray());
            Assert.Equal(5, RecordedTxnVersionOnDisk(AppId));
        }

        // A GAP over 6 applies — which is why a host may use an externally-issued id rather than a dense
        // counter, and why NotApplied does not require contiguity either.
        var applied = SparkIdempotentAppend(id: 2, version: 7);
        Assert.Equal(2, applied.GetProperty("rows").EnumerateArray().Count());
        Assert.Equal(7, RecordedTxnVersionOnDisk(AppId));
    }

    /// <summary>
    /// Spark REFUSES to write a negative <c>txnVersion</c>, though the protocol constrains no sign and both
    /// EW and delta-rs permit one. Pinned because it is the fact that makes "the recorded version is the
    /// application's own counter, so every long is legitimate" true of the FORMAT but false of the reference
    /// implementation — and therefore the reason EW does not reserve a negative as a sentinel.
    /// </summary>
    [SkippableFact]
    public void Spark_IdempotentWrite_RefusesANegativeVersion()
    {
        Spark.Require();

        var rejected = Spark.InvokeRaw("write", new
        {
            path = _tempDir,
            rows = new[] { new object[] { 1L } },
            schema = "id long",
            mode = "overwrite",
            options = new Dictionary<string, object> { ["txnAppId"] = AppId, ["txnVersion"] = -1 },
        });

        Assert.False(rejected.GetProperty("ok").GetBoolean());
        string error = rejected.GetProperty("error").GetString()!;
        Assert.Contains("txnVersion", error);
        Assert.Contains("non-negative", error);
    }

    private const string AppId = "ew-probe-producer";

    private JsonElement SparkIdempotentAppend(long id, int version) => Spark.Invoke("write", new
    {
        path = _tempDir,
        rows = new[] { new object[] { id } },
        schema = "id long",
        mode = "append",
        options = new Dictionary<string, object> { ["txnAppId"] = AppId, ["txnVersion"] = version },
    });

    /// <summary>
    /// The version the log records for <paramref name="appId"/>, read straight off disk — last-wins across
    /// commits, which is how a snapshot reconciles <c>txn</c> actions.
    /// </summary>
    private long? RecordedTxnVersionOnDisk(string appId)
    {
        long? recorded = null;
        foreach (string file in Directory
            .GetFiles(Path.Combine(_tempDir, "_delta_log"), "*.json")
            .OrderBy(f => f, StringComparer.Ordinal))
        {
            foreach (string line in File.ReadAllLines(file))
            {
                if (string.IsNullOrWhiteSpace(line))
                    continue;
                using var doc = JsonDocument.Parse(line);
                if (doc.RootElement.TryGetProperty("txn", out var txn)
                    && txn.GetProperty("appId").GetString() == appId)
                {
                    recorded = txn.GetProperty("version").GetInt64();
                }
            }
        }

        return recorded;
    }

    /// <summary>
    /// The raw <c>commitInfo</c> action of one version, straight off disk. Needed wherever the question is
    /// which KEYS a commit carries — every accessor in the library normalizes that away.
    /// </summary>
    private JsonElement CommitInfoOnDisk(long version)
    {
        string path = Path.Combine(_tempDir, "_delta_log", $"{version:D20}.json");
        foreach (string line in File.ReadAllLines(path))
        {
            using var doc = JsonDocument.Parse(line);
            if (doc.RootElement.TryGetProperty("commitInfo", out var commitInfo))
                return commitInfo.Clone();
        }

        throw new InvalidOperationException($"version {version} has no commitInfo action");
    }

    // ── Partition path encoding ──

    /// <summary>
    /// Partition values chosen to exercise every corner of Spark's escape table: non-ASCII (never
    /// escaped), the always-escaped <c>#</c>/<c>?</c>, and the four characters Spark escapes ONLY on
    /// Windows — <c>' '</c>, <c>'&lt;'</c>, <c>'&gt;'</c>, <c>'|'</c>. The trailing space is the case
    /// that used to leave a stray stripped-name directory behind on Windows and then throw
    /// (GitHub issue #84); <c>}</c> is here because EW escaped it and Spark never has.
    /// </summary>
    private static readonly string[] AwkwardPartitionValues =
        ["café", "日本", "a b#c?d", "a<b>c|d", "a b ", "a}b"];

    /// <summary>Partition directories under a table root, relative and slash-normalised.</summary>
    private static List<string> PartitionDirectories(string root) =>
        Directory.GetDirectories(root)
            .Select(d => Path.GetFileName(d)!)
            .Where(d => d != "_delta_log")
            .OrderBy(d => d, StringComparer.Ordinal)
            .ToList();

    /// <summary>
    /// <para><b>The reference encoding for partition values, measured rather than assumed.</b> Two
    /// distinct layers: the physical directory is Hive-escaped, and <c>add.path</c> is a URL-encoding
    /// of that directory-relative path — so a <c>%</c> the first layer produced appears as <c>%25</c>
    /// in the log.</para>
    ///
    /// <para>The finding that matters is what Spark does NOT escape. Non-ASCII stays literal at BOTH
    /// layers: <c>region=café</c> on disk and <c>region=café</c> in the log. Spark's
    /// <c>ExternalCatalogUtils.escapePathName</c> bounds its escape table at <c>c &lt; 128</c>, so no
    /// character above ASCII is ever escaped. <c>}</c> is absent from the table too, even though the
    /// three other bracket characters are in it — layer 2 is where it finally gets escaped, which makes
    /// it the one value here that the two layers treat differently.</para>
    ///
    /// <para><b>Space is the platform-dependent one, and the expectation below has to branch because
    /// Spark does.</b> Spark's <c>charToEscape</c> adds <c>' '</c>, <c>'&lt;'</c>, <c>'&gt;'</c> and
    /// <c>'|'</c> under <c>if (Shell.WINDOWS)</c>, so the SAME Spark build writes <c>region=a b…</c> on
    /// macOS and <c>region=a%20b…</c> on Windows. Pinning either form unconditionally makes this test
    /// fail on the other OS through no fault of EW's, which is exactly what it did until issue #85.</para>
    ///
    /// <para>This is worth pinning because delta-rs does something DIFFERENT — it percent-encodes
    /// non-ASCII as UTF-8 bytes (<c>region=caf%C3%A9</c>), as
    /// <c>DeltaRsInteropTests.DeltaRs_NonAsciiPartition_PathEncodingGroundTruth</c> records. Reading
    /// only that measurement would suggest EW is the odd one out and should be "fixed" to match, which
    /// would break parity with the reference implementation instead of achieving it. Note that on
    /// Windows the two converge on the four characters above — delta-rs escapes them everywhere — so a
    /// Windows-only measurement cannot tell the two encodings apart. It is still the non-ASCII case
    /// that separates them, on every platform.</para>
    /// </summary>
    [SkippableFact]
    public void Spark_NonAsciiPartition_PathEncodingGroundTruth()
    {
        Spark.Require();

        var written = Spark.Invoke("partition_paths", new
        {
            path = _tempDir,
            schema = "id long, region string",
            partition_by = new[] { "region" },
            rows = new object[]
            {
                new object[] { 1L, "café" },
                new object[] { 2L, "日本" },
                new object[] { 3L, "a b#c?d" },
                new object[] { 4L, "a}b" },
            },
        });

        var dirs = written.GetProperty("directories").EnumerateArray()
            .Select(d => d.GetString()!).ToList();
        var addPaths = written.GetProperty("add_paths").EnumerateArray()
            .Select(p => p.GetString()!).ToList();

        bool windows = RuntimeInformation.IsOSPlatform(OSPlatform.Windows);

        // Layer 1 — non-ASCII literal; '#' and '?' escaped; '}' left alone; space only escaped on Windows.
        Assert.Contains("region=café", dirs);
        Assert.Contains("region=日本", dirs);
        Assert.Contains("region=a}b", dirs);
        Assert.Contains(windows ? "region=a%20b%23c%3Fd" : "region=a b%23c%3Fd", dirs);

        // Layer 2 — non-ASCII STILL literal, because Spark's layer 2 is Java's URI quoting via
        // Path.toUri().toString(), and toString() leaves non-ASCII alone (toASCIIString() would not).
        // A space becomes %20 whether or not layer 1 escaped it, so layer 1's Windows '%20' shows up
        // here as '%2520'. And '}' — untouched by layer 1 on every platform — IS escaped here, which is
        // the only place in the two layers that it ever gets escaped.
        Assert.Contains(addPaths, p => p.StartsWith("region=café/", StringComparison.Ordinal));
        Assert.Contains(addPaths, p => p.StartsWith("region=日本/", StringComparison.Ordinal));
        Assert.Contains(addPaths, p => p.StartsWith("region=a%7Db/", StringComparison.Ordinal));
        Assert.Contains(addPaths, p => p.StartsWith(
            windows ? "region=a%2520b%2523c%253Fd/" : "region=a%20b%2523c%253Fd/", StringComparison.Ordinal));
    }

    /// <summary>
    /// EW's partition paths are byte-identical to Spark's, for the same values, at both layers.
    /// </summary>
    /// <remarks>
    /// <para>Asserted against Spark's output captured in the same test run rather than against literals,
    /// so the two can never drift apart silently — if delta-spark ever changes its escaping, this fails
    /// rather than quietly pinning a stale expectation. That property is what makes this test
    /// platform-agnostic for free: Spark's escape table differs on Windows, and both sides of the
    /// comparison move together.</para>
    ///
    /// <para>Three of <see cref="AwkwardPartitionValues"/> could not be written by EW on Windows at all
    /// before issue #84 — <c>&lt;</c>, <c>&gt;</c> and <c>|</c> reached <c>CreateDirectory</c> literally
    /// and Win32 rejected them, and a trailing space created a stripped-name directory and then threw.
    /// So on Windows this test now also covers "EW can write these", not only "EW agrees with Spark".</para>
    /// </remarks>
    [SkippableFact]
    public async Task EwPartitionPaths_AreIdenticalToSparks()
    {
        Spark.Require();

        string sparkDir = Path.Combine(_tempDir, "spark");
        string ewDir = Path.Combine(_tempDir, "ew");
        Directory.CreateDirectory(sparkDir);
        Directory.CreateDirectory(ewDir);

        long[] ids = [.. Enumerable.Range(1, AwkwardPartitionValues.Length).Select(i => (long)i)];

        var written = Spark.Invoke("partition_paths", new
        {
            path = sparkDir,
            schema = "id long, region string",
            partition_by = new[] { "region" },
            rows = ids.Select(id => new object[] { id, AwkwardPartitionValues[id - 1] }).ToArray(),
        });

        await using (var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(ewDir), IdRegionSchema, partitionColumns: ["region"]))
        {
            await table.WriteAsync([IdRegionBatch(ids, AwkwardPartitionValues)]);
        }

        // Layer 1: the directory names on disk.
        var sparkDirs = written.GetProperty("directories").EnumerateArray()
            .Select(d => d.GetString()!)
            .Where(d => !d.StartsWith("_delta_log", StringComparison.Ordinal))
            .OrderBy(d => d, StringComparer.Ordinal)
            .ToList();
        Assert.Equal(sparkDirs, PartitionDirectories(ewDir));

        // Layer 2: the partition prefix of add.path, with the generated file name dropped.
        static List<string> PartitionPrefixes(IEnumerable<string> paths) =>
            paths.Select(p => p[..p.IndexOf('/')])
                .OrderBy(p => p, StringComparer.Ordinal)
                .ToList();

        var sparkPrefixes = PartitionPrefixes(
            written.GetProperty("add_paths").EnumerateArray().Select(p => p.GetString()!));

        await using var reopened = await DeltaTable.OpenAsync(new LocalTableFileSystem(ewDir));
        var ewPrefixes = PartitionPrefixes(
            reopened.CurrentSnapshot.ActiveFiles.Values.Select(a => a.Path));

        Assert.Equal(sparkPrefixes, ewPrefixes);
    }

    // ── V2 checkpoints written by the reference implementation ──

    /// <summary>
    /// <para>EW's V2 checkpoint reader had only ever been pointed at checkpoints EW itself wrote — a
    /// round trip through one implementation validates that implementation's assumptions, not the
    /// format. This is the first time a foreign-written V2 checkpoint reaches it.</para>
    ///
    /// <para>The commit files at or below the checkpoint version are DELETED before EW opens the
    /// table, so a successful read proves the checkpoint carried the state. Without that, EW would
    /// replay the commits and the V2 path would never be exercised at all.</para>
    ///
    /// <para>A <c>DELETE</c> runs first so the table has a remove tombstone. Tombstones are the part
    /// no file-set comparison would notice were missing — a checkpoint that drops them still yields
    /// the correct ACTIVE file set, and only VACUUM safety and streaming readers break. That is the
    /// bug this repository shipped in its own V2 writer (#73), so the assertion is deliberate.</para>
    ///
    /// <para>Run against BOTH bodies the spec defines. Which one a V2 checkpoint gets is a Spark
    /// session config, not something derived from the table, so a reader meets whichever the producer
    /// happened to be configured for. The default is JSON, which is why the parquet arm went
    /// unexercised for so long — and why "EW reads Spark's V2 output" was true of only half the
    /// format.</para>
    /// </summary>
    [SkippableTheory]
    [InlineData("json")]
    [InlineData("parquet")]
    public async Task SparkWrittenV2Checkpoint_EwReadsFromTheCheckpointAlone(string body)
    {
        Spark.Require();

        var written = Spark.Invoke("v2_checkpoint", new
        {
            path = _tempDir,
            schema = "id long, region string",
            rows = new object[]
            {
                new object[] { 1L, "us" },
                new object[] { 2L, "eu" },
                new object[] { 3L, "ap" },
            },
            sql = new[] { "DELETE FROM delta.`{path}` WHERE id = 2" },
            top_level_file_format = body,
        });

        // Spark actually emitted the body that was asked for — without this the parquet arm could
        // silently be a second run of the json one.
        var logFiles = written.GetProperty("log_files").EnumerateArray()
            .Select(f => f.GetString()!).ToList();
        Assert.Contains(logFiles, f =>
            f.Contains(".checkpoint.", StringComparison.Ordinal) &&
            f.EndsWith("." + body, StringComparison.Ordinal));

        // File actions went to a sidecar, so the sidecar resolution path is exercised too.
        Assert.NotEmpty(written.GetProperty("sidecars").EnumerateArray());

        long checkpointVersion = ParseCheckpointVersion(logFiles, body);

        // Hide everything the checkpoint subsumes. A read that still works came from the checkpoint.
        string logDir = Path.Combine(_tempDir, "_delta_log");
        foreach (string commit in Directory.GetFiles(logDir, "*.json"))
        {
            string name = Path.GetFileName(commit);
            if (name.Contains(".checkpoint.", StringComparison.Ordinal)) continue;
            if (long.TryParse(Path.GetFileNameWithoutExtension(name), out long v) &&
                v <= checkpointVersion)
            {
                File.Delete(commit);
            }
        }

        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        var snapshot = table.CurrentSnapshot;

        Assert.Equal(checkpointVersion, snapshot.Version);

        // Protocol and metadata survived as non-file actions in the checkpoint body.
        Assert.Contains("v2Checkpoint", snapshot.Protocol.ReaderFeatures ?? []);
        Assert.NotEmpty(snapshot.Metadata.Id);

        // The data: the DELETE removed id=2.
        var rows = await ReadAllViaEw(table);
        Assert.Equal([(1L, "us"), (3L, "ap")], rows);

        // NOT just file-set parity. The DELETE rewrote a file, so the checkpoint must carry the
        // remove tombstone for the file it replaced.
        Assert.NotEmpty(snapshot.Tombstones);
    }

    // ── V2 checkpoints written by EW, read by the reference implementation ──

    /// <summary>
    /// The direction that had no coverage at all: Spark rebuilding a table's state from a V2 checkpoint
    /// EW wrote. Run in both arms — file actions inline, and file actions in sidecars.
    /// </summary>
    /// <remarks>
    /// <para>Before this, no V2 checkpoint EW produced had ever been read by anything but EW, and not by
    /// oversight: both interop drivers located a checkpoint by globbing the classic name, which a
    /// <c>&lt;n&gt;.checkpoint.&lt;uuid&gt;.json</c> never matches. Every checkpoint assertion in this
    /// suite silently applied to V1 only, so switching a table to V2 would have moved it OUT of coverage
    /// rather than into it.</para>
    ///
    /// <para><b>The VACUUM assertion is the part that can actually fail.</b> Reading rows back proves the
    /// add actions survived, which a file-set comparison would also show — but a checkpoint that drops
    /// its unexpired REMOVE tombstones yields exactly the same rows, and only VACUUM retention safety
    /// breaks. Spark's <c>VacuumCommand</c> builds its reachable set from the snapshot's add AND remove
    /// actions, so a data file named by a surviving tombstone is not listed as vacuumable and one whose
    /// tombstone was lost is. That is the bug this repository shipped in its own V2 writer (#73), and it
    /// is the reason the DELETE is here.</para>
    ///
    /// <para>delta-rs covers the same checkpoints from the other side, but only as far as the
    /// reconstruction — it exposes no tombstone API, and deltalake's Python layer declines to
    /// materialize rows from a <c>v2Checkpoint</c> table. So the tombstone half of this is Spark's
    /// alone. See
    /// <c>DeltaRsInteropTests.EwWrittenV2Checkpoint_DeltaRsRebuildsStateFromTheCheckpointAlone</c>.</para>
    /// </remarks>
    [SkippableTheory]
    [InlineData(10_000, 0)] // threshold above the file count → all file actions inline
    [InlineData(1, 1)]      // threshold below → one sidecar
    [InlineData(1, 2)]      // split across two, so multi-sidecar resolution is exercised
    public async Task EwWrittenV2Checkpoint_SparkReadsFromTheCheckpointAlone(
        int sidecarThreshold, int expectedSidecars)
    {
        Spark.Require();

        var fs = new LocalTableFileSystem(_tempDir);

        await using var table = await DeltaTable.CreateAsync(fs, IdRegionSchema,
            configuration: new Dictionary<string, string> { ["delta.checkpointPolicy"] = "v2" },
            // Checkpointed explicitly below, so the version it lands on is not left to an interval.
            options: new DeltaTableOptions { CheckpointInterval = 0 });

        for (long i = 1; i <= 6; i++)
            await table.WriteAsync([IdRegionBatch([i], [i % 2 == 0 ? "us" : "eu"])]);

        // Copy-on-write: the file holding id=3 is rewritten without it, leaving a remove tombstone and
        // an unreferenced data file on disk — which is what the VACUUM assertion turns on.
        await table.DeleteAsync(b =>
        {
            var ids = (Int64Array)b.Column(0);
            var doomed = new BooleanArray.Builder();
            for (int i = 0; i < b.Length; i++)
                doomed.Append(ids.GetValue(i) == 3);
            return doomed.Build();
        });

        Assert.NotEmpty(table.CurrentSnapshot.Tombstones);

        await new EngineeredWood.DeltaLake.Checkpoint.CheckpointWriter(fs)
        {
            V2Writer = new EngineeredWood.DeltaLake.Checkpoint.V2CheckpointWriter(fs)
            {
                SidecarThreshold = sidecarThreshold,
                // 6 adds + 1 tombstone: a cap of 4 splits them in two.
                MaxActionsPerSidecar = expectedSidecars > 1 ? 4 : int.MaxValue,
            },
        }.WriteCheckpointAsync(table.CurrentSnapshot);

        // One commit ABOVE the checkpoint. Spark's log segment is "a checkpoint plus the commits after
        // it" and it refuses a table whose newest version is a checkpoint with no commit file — but the
        // requirement is welcome here anyway: it means the checkpoint version and everything below it
        // are hidden outright, so the tombstone asserted on below has nowhere to come from except the
        // checkpoint.
        await table.WriteAsync([IdRegionBatch([7], ["us"])]);

        var result = Spark.Invoke("checkpoint_only_read", new { path = _tempDir });

        // It really was a UUID-named V2 checkpoint Spark read — otherwise this is a V1 test in disguise.
        string checkpointFile = result.GetProperty("checkpoint_file").GetString()!;
        Assert.Contains(".checkpoint.", checkpointFile, StringComparison.Ordinal);
        Assert.EndsWith(".json", checkpointFile, StringComparison.Ordinal);
        Assert.Equal(expectedSidecars, result.GetProperty("sidecars").GetArrayLength());
        Assert.NotEmpty(result.GetProperty("hidden_commits").EnumerateArray());

        // Spark declares it understands the feature, and reconstructed the same rows EW sees.
        Assert.Contains("v2Checkpoint",
            result.GetProperty("detail").GetProperty("table_features").EnumerateArray()
                .Select(f => f.GetString()));
        Assert.Equal(await ReadAllViaEw(table), RowsFromJson(result));

        // NOT file-set equality, and the assertion that can actually fail. Spark's own reconstructed
        // tombstones, taken twice — once from the full log, once from the checkpoint alone — must agree.
        // A checkpoint that dropped its unexpired removes yields identical ROWS, so nothing above would
        // notice; this is where it shows up.
        static List<string> Paths(JsonElement e) =>
            e.EnumerateArray().Select(f => f.GetString()!).ToList();

        var fromLog = Paths(result.GetProperty("tombstones_with_commits"));
        var fromCheckpoint = Paths(result.GetProperty("tombstones_from_checkpoint"));

        // Non-empty first: equal-but-empty would pass while asserting nothing.
        Assert.NotEmpty(fromLog);
        Assert.Equal(fromLog, fromCheckpoint);
    }

    /// <summary>The version of the UUID-named checkpoint with the given body in a log listing.</summary>
    private static long ParseCheckpointVersion(IEnumerable<string> logFiles, string body)
    {
        foreach (string f in logFiles)
        {
            int marker = f.IndexOf(".checkpoint.", StringComparison.Ordinal);
            if (marker > 0 && f.EndsWith("." + body, StringComparison.Ordinal) &&
                long.TryParse(f[..marker], out long v))
            {
                return v;
            }
        }

        throw new InvalidOperationException(
            $"no UUID-named .{body} checkpoint in the log: " + string.Join(", ", logFiles));
    }
}
