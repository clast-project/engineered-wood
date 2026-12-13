// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Tests.Interop;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.TableFormat;

namespace EngineeredWood.Iceberg.Tests.DmlFuzz;

/// <summary>What one engine reads of one snapshot: the rows by id, and (v3) each row's lineage.</summary>
internal sealed record FuzzRead(IReadOnlyList<FuzzRow> Rows, IReadOnlyDictionary<long, (long? RowId, long? Sequence)> Lineage);

/// <summary>A plan's failure: the seed, the steps up to the one that failed, and why.</summary>
internal sealed class DmlFuzzFailure(string message) : Exception(message);

/// <summary>
/// <para>Runs a <see cref="FuzzPlan"/> on one table (#1109). Each step runs on its engine. Spark's steps go in
/// batches, so one driver command runs every Spark step up to the next EW step. After every step both engines read
/// the snapshot it committed: EW at once, and Spark in that batch, or in the next one for an EW step.</para>
///
/// <para>Then, step by step, both engines must read exactly the model's rows. Each step must commit exactly one
/// snapshot on top of the last one. On v3 both engines read the same <c>_row_id</c> and
/// <c>_last_updated_sequence_number</c> for every row, and those are as the model says. A row the step left alone
/// keeps both. A row it updated keeps its <c>_row_id</c> and takes the snapshot's sequence number. A row it inserted
/// takes a <c>_row_id</c> from the snapshot's <c>first-row-id</c> range and the snapshot's sequence number. Row ids
/// are unique.</para>
///
/// <para>Without Spark (<c>spark: false</c>) EW runs every step and only the model checks it: a quick check of the
/// generator and the model, run per commit.</para>
/// </summary>
internal sealed class DmlFuzzRunner
{
    private static readonly Apache.Arrow.Schema ArrowSchema = new(
    [
        new Field("id", Apache.Arrow.Types.Int64Type.Default, false),
        new Field("s", Apache.Arrow.Types.StringType.Default, true),
        new Field("part", Apache.Arrow.Types.Int32Type.Default, true),
        new Field("n", Apache.Arrow.Types.Int64Type.Default, true),
    ], null);

    private readonly string _warehouse;
    private readonly FuzzPlan _plan;
    private readonly bool _spark;
    private readonly bool _v3;
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _identifier;
    private readonly IcebergTable _table;

    private readonly long?[] _snapshots;
    private readonly FuzzRead?[] _ewReads;
    private readonly FuzzRead?[] _sparkReads;
    private readonly List<int> _sparkBatch = [];
    private readonly List<int> _pendingSparkReads = [];
    private int _verified = -1;

    // The step a failure outside a check names: the EW step being run or read, the Spark step being read, or the last
    // step of a Spark batch while the driver runs it (-1 while creating the table). Never a step not yet attempted.
    private int _reached = -1;
    private IReadOnlyDictionary<long, (long? RowId, long? Sequence)> _lineage = new Dictionary<long, (long?, long?)>();

    public DmlFuzzRunner(string warehouse, ValidatingFileSystemCatalog catalog, FuzzPlan plan, bool spark)
    {
        _warehouse = warehouse;
        _catalog = catalog;
        _plan = plan;
        _spark = spark;
        _v3 = plan.Config.FormatVersion == 3;
        _identifier = new TableIdentifier(Namespace.Of("db"), TableName);
        _table = new IcebergTable(catalog, _identifier, catalog.Resolver);
        _snapshots = new long?[plan.Steps.Count];
        _ewReads = new FuzzRead?[plan.Steps.Count];
        _sparkReads = new FuzzRead?[plan.Steps.Count];
    }

    /// <summary>The table's name: one per seed, so many plans can share a warehouse (and Spark's catalog over it).</summary>
    public string TableName => "fz" + ((ulong)_plan.Config.Seed).ToString(CultureInfo.InvariantCulture);

    /// <summary>The number of steps checked, for the caller's counts.</summary>
    public int StepsChecked => _verified + 1;

    /// <summary>A test seam: runs after each EW step's own reads (see DmlFuzzModelTests).</summary>
    internal Func<int, Task>? AfterEwStep { get; set; }

    /// <summary>
    /// Runs the plan. Every failure is a <see cref="DmlFuzzFailure"/> carrying the seed, the steps so far and the
    /// replay line, whether a check failed or anything threw: a reader, the Spark driver or the catalog. The nightly
    /// loop then reports the seed and goes on to the next one.
    /// </summary>
    public async Task RunAsync()
    {
        try
        {
            await RunStepsAsync();
        }
        catch (Exception e) when (e is not DmlFuzzFailure)
        {
            throw Failure(_reached, $"{e.GetType().Name} outside a step's own change: {e.Message}", e);
        }
    }

    private async Task RunStepsAsync()
    {
        await CreateAsync();
        for (int i = 0; i < _plan.Steps.Count; i++)
        {
            var step = _plan.Steps[i];
            if (_spark && step.Engine == FuzzEngine.Spark)
            {
                _sparkBatch.Add(i);
                continue;
            }

            await FlushSparkAsync();
            _reached = i;
            try
            {
                await RunOnEwAsync(step);
            }
            catch (Exception e) when (e is not DmlFuzzFailure)
            {
                // Check what came before, so the report names the first step that went wrong.
                await FlushSparkAsync();
                await VerifyAsync();
                throw Failure(i, $"EW threw {e.GetType().Name}: {e.Message}", e);
            }

            _snapshots[i] = (await _catalog.LoadTableAsync(_identifier)).Metadata.CurrentSnapshotId;
            _ewReads[i] = await ReadWithEwAsync(_snapshots[i]!.Value);
            if (_spark)
                _pendingSparkReads.Add(i);
            else
                await VerifyAsync();
            if (AfterEwStep is not null)
                await AfterEwStep(i);
        }

        await FlushSparkAsync();
        await VerifyAsync();
    }

    private async Task CreateAsync()
    {
        var config = _plan.Config;
        var properties = config.Properties.ToDictionary(p => p.Key, p => p.Value);
        properties[TableMetadata.FormatVersionProperty] = config.FormatVersion.ToString(CultureInfo.InvariantCulture);
        if (config.Creator == FuzzEngine.Ew || !_spark)
        {
            await _catalog.CreateTableAsync(_identifier,
                new Schema(0,
                [
                    new NestedField(1, "id", IcebergType.Long, true),
                    new NestedField(2, "s", IcebergType.String, false),
                    new NestedField(3, "part", IcebergType.Int, false),
                    new NestedField(4, "n", IcebergType.Long, false),
                ]),
                config.Partitioned ? new PartitionSpec(0, [new PartitionField(3, 1000, "part", Transform.Identity)]) : PartitionSpec.Unpartitioned,
                properties: properties);
            return;
        }

        string ddl = "CREATE TABLE {table} (id BIGINT NOT NULL, s STRING, part INT, n BIGINT) USING iceberg"
            + (config.Partitioned ? " PARTITIONED BY (part)" : "")
            + " TBLPROPERTIES (" + string.Join(", ", properties.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => $"'{p.Key}' = '{p.Value}'")) + ")";
        var result = IcebergSpark.DmlFuzz(_warehouse, TableName, _v3, [ddl], [], []);
        if (result.TryGetProperty("error", out var error))
            throw Failure(-1, $"Spark could not create the table: {error}", null);
    }

    private async Task RunOnEwAsync(FuzzStep step)
    {
        if (!_spark && step.SetProperties.Count > 0)
        {
            var table = await _catalog.LoadTableAsync(_identifier);
            var update = new PropertiesUpdate(table.Metadata);
            foreach (var p in step.SetProperties)
                update.Set(p.Key, p.Value);
            await _catalog.CommitTableAsync(table, update.Apply());
        }

        RowDeleteMode? mode;
        switch (step.Command)
        {
            case FuzzCommand.Append:
                await _table.AppendAsync([Batch(step.Rows)]);
                return;
            case FuzzCommand.Delete:
                mode = (await _table.DeleteAsync(SparkSqlParser.ParsePredicate(step.Filter!.Sql(spark: false)), step.ModeOverride)).Mode;
                break;
            case FuzzCommand.Update:
                mode = (await _table.UpdateAsync(SparkSqlParser.ParsePredicate(step.Filter!.Sql(spark: false)),
                    step.Assignments.Select(Assign), step.ModeOverride)).Mode;
                break;
            default:
                mode = (await _table.MergeAsync([Batch(step.Rows)], new MergeOptions
                {
                    Keys = ["id"],
                    WhenMatched = [.. step.Clauses.Where(c => c.Kind == ClauseKind.Matched).Select(Action)],
                    WhenNotMatched = [.. step.Clauses.Where(c => c.Kind == ClauseKind.NotMatched).Select(Action)],
                    WhenNotMatchedBySource = [.. step.Clauses.Where(c => c.Kind == ClauseKind.NotMatchedBySource).Select(Action)],
                    DeleteMode = step.ModeOverride,
                })).Mode;
                break;
        }

        // The mode EW chose: the call's, else the table's property for the command. (Without Spark, a Spark step's
        // properties were set just above.)
        if (_plan.ExpectedEwMode(step.Index) is { } expected && mode != expected)
            throw Failure(step.Index, $"EW ran in mode {mode}, expected {expected}", null);

        static ColumnAssignment Assign(Assignment a) => new(a.Column, SparkSqlParser.ParseExpression(a.Value.Sql(spark: false)));

        static MergeAction Action(MergeClause clause)
        {
            var action = clause.Action switch
            {
                ClauseAction.Delete => MergeAction.Delete,
                ClauseAction.UpdateStar => MergeAction.Update,
                ClauseAction.InsertStar => MergeAction.Insert,
                ClauseAction.UpdateSet => MergeAction.UpdateSet([.. clause.Assignments.Select(Assign)]),
                _ => MergeAction.InsertValues([.. clause.Assignments.Select(Assign)]),
            };
            return clause.When is null ? action : action.When(SparkSqlParser.ParsePredicate(clause.When.Sql(spark: false)));
        }
    }

    /// <summary>Runs the Spark steps batched so far, and reads with Spark every EW snapshot it has not read yet.</summary>
    private async Task FlushSparkAsync()
    {
        if (!_spark || (_sparkBatch.Count == 0 && _pendingSparkReads.Count == 0))
            return;

        var batch = _sparkBatch.ToList();
        var reads = _pendingSparkReads.ToList();
        _sparkBatch.Clear();
        _pendingSparkReads.Clear();
        if (batch.Count > 0)
            _reached = batch[batch.Count - 1];  // A driver failure can't say which batched step it reached.
        var result = IcebergSpark.DmlFuzz(_warehouse, TableName, _v3, [],
            [.. reads.Select(i => _snapshots[i]!.Value)], [.. batch.Select(i => _plan.Steps[i].SparkStatements())]);

        var byId = result.GetProperty("reads");
        foreach (int i in reads)
            _sparkReads[i] = SparkRead(byId.GetProperty(_snapshots[i]!.Value.ToString(CultureInfo.InvariantCulture)));

        var steps = result.GetProperty("steps").EnumerateArray().ToList();
        for (int k = 0; k < steps.Count; k++)
        {
            int i = batch[k];
            _reached = i;
            _snapshots[i] = steps[k].GetProperty("snapshot_id").GetInt64();
            _sparkReads[i] = SparkRead(steps[k]);
            _ewReads[i] = await ReadWithEwAsync(_snapshots[i]!.Value);
        }

        if (result.TryGetProperty("error", out var error))
        {
            int failed = batch[error.GetProperty("step").GetInt32()];
            await VerifyAsync();
            throw Failure(failed, "Spark threw " + error.GetProperty("message").GetString(), null);
        }
    }

    /// <summary>Checks every step whose reads are all in, in order.</summary>
    private async Task VerifyAsync()
    {
        TableMetadata? metadata = null;
        while (_verified + 1 < _plan.Steps.Count)
        {
            int i = _verified + 1;
            var ew = _ewReads[i];
            var spark = _sparkReads[i];
            if (ew is null || (_spark && spark is null))
                return;

            metadata ??= (await _catalog.LoadTableAsync(_identifier)).Metadata;
            Verify(i, metadata, ew, spark);
            _verified = i;
        }
    }

    private void Verify(int i, TableMetadata metadata, FuzzRead ew, FuzzRead? spark)
    {
        var expected = _plan.Expected[i];
        // Both engines' differences, so a report tells an engine's own mistake from one the other reads back.
        var mismatches = new[] { Mismatch("EW", expected.Rows, ew.Rows), spark is null ? null : Mismatch("Spark", expected.Rows, spark.Rows) }
            .OfType<string>().ToList();
        if (mismatches.Count > 0)
            throw Failure(i, string.Join(Environment.NewLine, mismatches), null);

        // One snapshot per step, on top of the last step's; or none, for a step that changes nothing.
        var snapshot = metadata.Snapshots.SingleOrDefault(s => s.SnapshotId == _snapshots[i])
            ?? throw Failure(i, $"snapshot {_snapshots[i]} is not in the table's metadata", null);
        long? parent = i == 0 ? null : _snapshots[i - 1];
        if (i > 0 && snapshot.SnapshotId == parent)
        {
            // Spark commits nothing for a DELETE or UPDATE whose filter matches no file (`id < 28 AND id >= 28`, say),
            // as Iceberg Java does for a change with nothing in it.
            if (!ChangesNothing(_plan.Expected[i - 1], expected))
                throw Failure(i, $"the step committed no snapshot (the table is still at {snapshot.SnapshotId}), though it changes rows", null);
        }
        else if (snapshot.ParentSnapshotId != parent)
            throw Failure(i, $"snapshot {snapshot.SnapshotId}'s parent is {snapshot.ParentSnapshotId?.ToString(CultureInfo.InvariantCulture) ?? "none"}, "
                + $"not the last step's snapshot {parent?.ToString(CultureInfo.InvariantCulture) ?? "(none)"}: the step committed more than once", null);

        if (!_v3)
            return;

        if (spark is not null)
        {
            foreach (var row in expected.Rows)
            {
                if (ew.Lineage[row.Id] != spark.Lineage[row.Id])
                    throw Failure(i, $"row {row.Id}: EW reads lineage {ew.Lineage[row.Id]}, Spark {spark.Lineage[row.Id]}", null);
            }
        }

        long sequence = snapshot.SequenceNumber;
        long first = snapshot.FirstRowId ?? throw Failure(i, "the v3 snapshot has no first-row-id", null);
        long end = first + (snapshot.AddedRows ?? 0);
        var seen = new HashSet<long>();
        foreach (var row in expected.Rows)
        {
            var (rowId, seq) = ew.Lineage[row.Id];
            if (rowId is not { } id || seq is null)
                throw Failure(i, $"row {row.Id} reads lineage {ew.Lineage[row.Id]}, with a null", null);
            if (!seen.Add(id))
                throw Failure(i, $"row id {id} is read twice", null);

            string? wrong = null;
            if (expected.Inserted.Contains(row.Id))
            {
                if (id < first || id >= end || seq != sequence)
                    wrong = $"an inserted row must take a row id in [{first}, {end}) and sequence number {sequence}";
            }
            else if (!_lineage.TryGetValue(row.Id, out var before))
                wrong = "the row was not in the table before the step";
            else if (expected.Updated.Contains(row.Id))
            {
                if (id != before.RowId || seq != sequence)
                    wrong = $"an updated row must keep row id {before.RowId} and take sequence number {sequence}";
            }
            else if ((rowId, seq) != before)
                wrong = $"a row the step left alone must keep its lineage {before}";

            if (wrong is not null)
                throw Failure(i, $"row {row.Id} reads lineage ({rowId}, {seq}): {wrong}", null);
        }

        _lineage = ew.Lineage;
    }

    /// <summary>Whether a step may commit no snapshot: it inserts and updates nothing, and leaves the rows it found.
    /// An UPDATE that writes a row's own values back still updates it (the row takes the step's sequence number), so it
    /// must commit.</summary>
    internal static bool ChangesNothing(FuzzExpected before, FuzzExpected after) =>
        after.Inserted.Count == 0 && after.Updated.Count == 0 && before.Rows.SequenceEqual(after.Rows);

    private static string? Mismatch(string engine, IReadOnlyList<FuzzRow> expected, IReadOnlyList<FuzzRow> actual)
    {
        if (expected.SequenceEqual(actual))
            return null;
        var missing = expected.Except(actual).ToList();
        var extra = actual.Except(expected).ToList();
        return $"{engine} reads {actual.Count} rows, the model {expected.Count}. "
            + $"Model only: {string.Join(", ", missing.Take(10))}; {engine} only: {string.Join(", ", extra.Take(10))}";
    }

    private DmlFuzzFailure Failure(int step, string why, Exception? inner) =>
        new($"DML fuzz failure {(step < 0 ? "creating the table" : $"at step {step}")}: {why}{Environment.NewLine}{_plan.Describe(step)}{Environment.NewLine}"
            + $"Replay: EW_ICEBERG_DML_FUZZ_REPLAY={_plan.Config.Seed} EW_ICEBERG_DML_FUZZ_TAIL={_plan.Config.TailSteps} "
            + $"(IcebergSparkInteropTests.DmlFuzz_Replay)"
            + (inner is null ? "" : Environment.NewLine + inner));

    private async Task<FuzzRead> ReadWithEwAsync(long snapshotId)
    {
        var metadata = (await _catalog.LoadTableAsync(_identifier)).Metadata;
        var plan = await new TableScan(metadata, _catalog.Resolver).UseSnapshot(snapshotId).PlanFilesAsync();
        var schema = _v3
            ? new Schema(plan.Schema.SchemaId, [.. plan.Schema.Fields, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber])
            : plan.Schema;
        var rows = new List<FuzzRow>();
        var lineage = new Dictionary<long, (long?, long?)>();
        await foreach (var batch in new IcebergTableReader(metadata, _catalog.Resolver).ReadAsync(plan, schema))
        {
            using (batch)
            {
                var id = (Int64Array)batch.Column("id");
                var s = (StringArray)batch.Column("s");
                var part = (Int32Array)batch.Column("part");
                var n = (Int64Array)batch.Column("n");
                var rowIds = _v3 ? (Int64Array)batch.Column(MetadataColumns.RowId.Name) : null;
                var sequences = _v3 ? (Int64Array)batch.Column(MetadataColumns.LastUpdatedSequenceNumber.Name) : null;
                for (int k = 0; k < batch.Length; k++)
                {
                    long key = id.GetValue(k)!.Value;
                    rows.Add(new FuzzRow(key, s.GetString(k), part.GetValue(k), n.GetValue(k)));
                    if (_v3)
                        lineage[key] = (rowIds!.GetValue(k), sequences!.GetValue(k));
                }
            }
        }

        return new FuzzRead([.. rows.OrderBy(r => r.Id)], lineage);
    }

    private static FuzzRead SparkRead(JsonElement read)
    {
        var rows = new List<FuzzRow>();
        var lineage = new Dictionary<long, (long?, long?)>();
        foreach (var row in read.GetProperty("rows").EnumerateArray())
        {
            // to_json leaves a null field out.
            long id = row.GetProperty("id").GetInt64();
            rows.Add(new FuzzRow(id,
                row.TryGetProperty("s", out var s) ? s.GetString() : null,
                row.TryGetProperty("part", out var part) ? part.GetInt32() : null,
                row.TryGetProperty("n", out var n) ? n.GetInt64() : null));
            lineage[id] = (row.TryGetProperty("_row_id", out var r) ? r.GetInt64() : null,
                row.TryGetProperty("_last_updated_sequence_number", out var q) ? q.GetInt64() : null);
        }

        return new FuzzRead([.. rows.OrderBy(r => r.Id)], lineage);
    }

    internal static RecordBatch Batch(IReadOnlyList<FuzzRow> rows)
    {
        var id = new Int64Array.Builder();
        var s = new StringArray.Builder();
        var part = new Int32Array.Builder();
        var n = new Int64Array.Builder();
        foreach (var row in rows)
        {
            id.Append(row.Id);
            if (row.S is null) s.AppendNull(); else s.Append(row.S);
            if (row.Part is { } p) part.Append(p); else part.AppendNull();
            if (row.N is { } v) n.Append(v); else n.AppendNull();
        }

        return new RecordBatch(ArrowSchema, [id.Build(), s.Build(), part.Build(), n.Build()], rows.Count);
    }
}
