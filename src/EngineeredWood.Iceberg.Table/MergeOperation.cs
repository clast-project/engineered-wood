// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Arrow;
using EngineeredWood.Expressions.Arrow.Spark;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.Iceberg.Values;
using EngineeredWood.IO;
using EngineeredWood.TableFormat;
using A = Apache.Arrow.Types;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// A key-based MERGE into an Iceberg table, as Spark 4.1 with Iceberg 1.12 runs one: the source indexed by its keys, the
/// target files it may match read once, each clause applied in order, and one commit. See
/// <see cref="IcebergTable.MergeAsync"/>.
/// </summary>
/// <remarks>
/// <para>Without a not-matched-by-source clause only a file that can hold a source key is read: the plan is filtered by
/// the source keys' range (<see cref="KeyRange"/>), which prunes by partition and by column bounds. With one every file
/// is read, since any target row may be unmatched.</para>
/// <para>Each file is read once with its row lineage and positions. Its matched and unmatched rows go through their
/// clauses there, and the rows an update changes are written at once. A file with a row the MERGE changed is then either
/// rewritten (copy-on-write: its other rows copied by a second read, as <see cref="RowLevelOperation"/> copies them) or
/// given a deletion vector or position delete (merge-on-read). A file with no changed row is left alone, even when it
/// holds a matched row no clause took: Spark rewrites such a file under copy-on-write, and every file once a
/// not-matched-by-source clause reads them all, with the same rows and lineage either way (decided on #1108).</para>
/// <para>Conditions and values are evaluated over a "pair" view of the rows a clause sees: the target row's columns under
/// a struct <c>target</c>, the source row's under <c>source</c>, and each column only one side has under its bare name
/// too. The view is an Iceberg schema, resolved and shown to the evaluator as <see cref="ResidualEvaluation"/> resolves a
/// residual: case-sensitively, with fixed and uuid columns as binary.</para>
/// </remarks>
internal static class MergeOperation
{
    // Spark's rules, as the reader evaluates a residual.
    private static readonly ArrowRowEvaluator Evaluator = new(new SparkFunctionRegistry());

    /// <summary>The error class Spark 4.1 reports a MERGE cardinality violation in an Iceberg table under.</summary>
    internal const string CardinalityErrorClass = "MERGE_CARDINALITY_VIOLATION";

    internal const string TargetName = "target", SourceName = "source";

    public static async Task<IcebergMergeResult> RunAsync(
        ICatalog catalog, TableIdentifier identifier, StorageResolver resolver, IReadOnlyList<RecordBatch> source,
        MergeOptions options, IsolationLevel? isolation, string? branch, CommitRetryOptions? retry,
        CancellationToken cancellationToken)
    {
        // Clock words in the conditions and values name one instant for the whole operation, as Spark resolves them once
        // per query (see RowLevelOperation).
        var now = OperationClock.Now;
        var table = await catalog.LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var metadata = table.Metadata;
        var schema = CurrentSchema(metadata);

        var (sourceRows, ownsSource) = PrepareSource(source, schema);
        try
        {
            // The MERGE reads, plans and writes against the evolved schema, which its commit then adds with the snapshot.
            var evolution = options.MergeSchema && MergeSchemaEvolution.IsEnabled(metadata)
                ? MergeSchemaEvolution.Create(options, metadata, schema, sourceRows.Schema)
                : null;
            if (evolution is not null)
                (metadata, schema) = (evolution.Metadata, evolution.Schema);
            var plan = MergePlan.Create(options, schema, sourceRows.Schema, now, evolution);
            return await RunAsync(
                catalog, identifier, resolver, metadata, schema, sourceRows, plan, options.DeleteMode, isolation, branch,
                retry, evolution is { ChangesSchema: true } ? evolution.Apply : null, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            if (ownsSource)
                sourceRows.Dispose();
        }
    }

    private static async Task<IcebergMergeResult> RunAsync(
        ICatalog catalog, TableIdentifier identifier, StorageResolver resolver, TableMetadata metadata, Schema schema,
        RecordBatch source, MergePlan plan, RowDeleteMode? mode, IsolationLevel? isolation, string? branch,
        CommitRetryOptions? retry, Func<TableMetadata, TableMetadata>? schemaChange, CancellationToken cancellationToken)
    {
        bool insertOnly = plan.Matched.Count == 0 && plan.NotMatchedBySource.Count == 0;
        var chosenMode = RowLevelOperation.Mode(metadata, RowLevelCommand.Merge, mode);
        var level = RowLevelOperation.Isolation(metadata, RowLevelCommand.Merge, isolation);
        if (!insertOnly && chosenMode == RowDeleteMode.DeletionVector && metadata.FormatVersion < 2)
        {
            throw new NotSupportedException(
                $"The table is format version {metadata.FormatVersion}, which has no delete files, so a merge-on-read " +
                $"MERGE cannot be written. Use {nameof(RowDeleteMode)}.{nameof(RowDeleteMode.CopyOnWrite)}, or upgrade " +
                "the table to format version 2 or later.");
        }

        // The source's key index: each key's rows chained through `next`, so a duplicated key costs no list. A row with
        // a NULL key matches nothing and is not indexed.
        var sourceKeys = plan.Keys.Select(k => source.Column(source.Schema.GetFieldIndex(k))).ToArray();
        var index = new Dictionary<byte[], int>(MergeKeyComparer.Instance);
        var next = new int[source.Length];
        for (int r = 0; r < source.Length; r++)
        {
            var key = MergeKeys.Encode(sourceKeys, r);
            if (key is null)
            {
                next[r] = -1;
                continue;
            }
            next[r] = index.TryGetValue(key, out int head) ? head : -1;
            index[key] = r;
        }

        // Without a not-matched-by-source clause only a file that can hold a source key matters: none needs reading when
        // no source key can match, and the keys' range prunes the rest by partition and column bounds.
        bool readsWholeTable = plan.NotMatchedBySource.Count > 0;
        bool scanned = readsWholeTable || index.Count > 0;
        Predicate? keyRange = scanned && !readsWholeTable ? KeyRange(plan.Keys, sourceKeys, schema) : null;

        ScanPlan? scanPlan = null;
        IReadOnlyList<(FileScanTask Task, Predicate Residual)> tasks = [];
        long? start;
        if (scanned)
        {
            var scan = new TableScan(metadata, resolver);
            if (branch is not null && metadata.Refs.ContainsKey(branch))
                scan.UseRef(branch);
            scanPlan = await scan.Filter(keyRange ?? X.True).PlanFilesAsync(cancellationToken).ConfigureAwait(false);
            start = scanPlan.Snapshot?.SnapshotId;
            tasks = await RowLevelOperation.WithEveryDeleteAsync(metadata, resolver, scanPlan, cancellationToken)
                .ConfigureAwait(false);
        }
        else
        {
            start = Head(metadata, branch);
        }

        bool lineage = metadata.FormatVersion >= 3;
        var readSchema = new Schema(
            schema.SchemaId,
            [
                .. schema.Fields,
                .. lineage ? new[] { MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber } : [],
                MetadataColumns.RowPosition,
            ]);
        int positionColumn = readSchema.Fields.Count - 1;
        var targetKeyColumns = plan.Keys.Select(k => schema.Fields.ToList().FindIndex(f => f.Name == k)).ToArray();

        var counts = new Counts { SourceRows = source.Length };
        var sourceMatched = new bool[source.Length];
        var removed = new List<DataFile>();
        IcebergDataFileWriter? writer = null;
        // An insert-only MERGE is a plain append, which writes no lineage columns (measured); any other writes its new
        // rows beside rewritten ones, with both columns null.
        IcebergDataFileWriter Writer() =>
            writer ??= new IcebergDataFileWriter(metadata, resolver, rowLineage: lineage && !insertOnly);
        // What the writers returned, deleted if the MERGE fails before its commit or its commit is known to have failed
        // (see RowLevelOperation). A writer that fails deletes its own.
        var uncommitted = new UncommittedFiles(resolver);
        SnapshotProducer? producer = null;
        try
        {
            var deletes = chosenMode == RowDeleteMode.DeletionVector && !insertOnly
                ? new RowLevelOperation.DeleteWriter(metadata, resolver, start)
                : null;
            var reader = new IcebergTableReader(metadata, resolver);
            foreach (var (task, _) in tasks)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var changed = new List<long>();
                long live = 0;
                await foreach (var batch in reader.ReadAsync(task, readSchema, cancellationToken).ConfigureAwait(false))
                {
                    using (batch)
                    {
                        live += batch.Length;
                        var targetKeys = targetKeyColumns.Select(c => batch.Column(c)).ToArray();
                        var matchedRows = new List<int>();
                        var matchedSources = new List<int>();
                        var unmatchedRows = new List<int>();
                        for (int i = 0; i < batch.Length; i++)
                        {
                            var key = MergeKeys.Encode(targetKeys, i);
                            if (key is null || !index.TryGetValue(key, out int first))
                            {
                                unmatchedRows.Add(i);
                                continue;
                            }
                            int count = 0;
                            for (int r = first; r >= 0; r = next[r])
                            {
                                sourceMatched[r] = true;
                                count++;
                            }
                            if (count > 1 && plan.ChecksCardinality)
                                throw CardinalityViolation(task.File.FilePath);
                            if (plan.Matched.Count > 0)
                            {
                                matchedRows.Add(i);
                                matchedSources.Add(first);
                            }
                        }

                        await ApplyAsync(
                            plan.Matched, ClauseKind.Matched, batch, matchedRows, matchedSources).ConfigureAwait(false);
                        await ApplyAsync(
                            plan.NotMatchedBySource, ClauseKind.NotMatchedBySource, batch, unmatchedRows, null)
                            .ConfigureAwait(false);
                    }
                }

                if (changed.Count == 0)
                    continue; // left alone, matched or not
                changed.Sort();
                if (deletes is null)
                {
                    removed.Add(task.File);
                    long copies = live - changed.Count;
                    counts.Copied += copies;
                    if (copies > 0)
                    {
                        await RowLevelOperation.RewriteAsync(
                            reader, readSchema, new RowLevelOperation.Matches(task, changed, live), update: null, copy: true,
                            Writer(), cancellationToken).ConfigureAwait(false);
                    }
                }
                else
                {
                    deletes.Delete(task, changed);
                }

                // The clauses over one batch's rows: each row takes the first clause of its kind whose condition is TRUE,
                // and an update's post-images are written at once.
                async Task ApplyAsync(
                    IReadOnlyList<MergeClause> clauses, ClauseKind kind, RecordBatch batch, List<int> rows,
                    List<int>? sources)
                {
                    var positions = (Int64Array)batch.Column(positionColumn);
                    foreach (var clause in clauses)
                    {
                        if (rows.Count == 0)
                            return;
                        var (takenRows, takenSources, restRows, restSources) = Take(clause, kind, batch, rows, sources);
                        rows = restRows;
                        sources = restSources;
                        if (takenRows.Count == 0)
                            continue;
                        foreach (int i in takenRows)
                            changed.Add(positions.GetValue(i)!.Value);
                        if (clause.Kind == MergeActionKind.Delete)
                        {
                            if (kind == ClauseKind.Matched)
                                counts.MatchedDeleted += takenRows.Count;
                            else
                                counts.NotMatchedBySourceDeleted += takenRows.Count;
                            continue;
                        }

                        if (kind == ClauseKind.Matched)
                            counts.MatchedUpdated += takenRows.Count;
                        else
                            counts.NotMatchedBySourceUpdated += takenRows.Count;
                        using var target = RowLevelOperation.Rows(batch, takenRows);
                        using var matched = takenSources is null ? null : Rows(source, takenSources);
                        using var post = PostImage(plan, clause, kind, target, schema.Fields.Count, matched, positionColumn);
                        await Writer().WriteAsync(
                            post, supplied: clause.Assignments.Select(a => a.Column.Id).ToList(), cancellationToken)
                            .ConfigureAwait(false);
                    }
                }
            }

            // WHEN NOT MATCHED: the source rows no target row matched, each inserted by the first clause that takes it.
            var unmatched = new List<int>();
            for (int r = 0; r < source.Length; r++)
            {
                if (!sourceMatched[r])
                    unmatched.Add(r);
            }
            foreach (var clause in plan.NotMatched)
            {
                if (unmatched.Count == 0)
                    break;
                var (taken, _, rest, _) = Take(clause, ClauseKind.NotMatched, null, unmatched, unmatched);
                unmatched = rest;
                if (taken.Count == 0)
                    continue;
                counts.Inserted += taken.Count;
                using var rows = Rows(source, taken);
                using var inserted = InsertRows(plan, clause, rows, schema);
                await Writer().WriteAsync(inserted, cancellationToken).ConfigureAwait(false);
            }

            IReadOnlyList<DataFile> added = writer is null
                ? []
                : await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
            uncommitted.Add(added);
            DeleteWriteResult? deleted = deletes is null
                ? null
                : await deletes.CompleteAsync(cancellationToken).ConfigureAwait(false);
            if (deleted is not null)
                uncommitted.Add(deleted);

            // The rows a concurrent commit must not have changed: those the source's keys can match. A row outside every
            // key's range matches no source row, so the range is a sound conflict filter (decided on #1108; Spark uses
            // only the target-only conjuncts of ON, which a key-based MERGE has none of). With no scan nothing was read.
            Predicate conflicts = keyRange ?? (scanned ? X.True : X.False);
            if (insertOnly)
            {
                // Spark rewrites an insert-only MERGE into an anti-join append, with no conflict checks (measured).
                // Through Java's merging append, as Spark's newAppend() is.
                var append = new AppendFiles(resolver).MergeManifests().BasedOn(metadata);
                foreach (var file in added)
                    append.AppendFile(file);
                if (branch is not null)
                    append.ToBranch(branch);
                producer = append;
            }
            else if (deleted is null)
            {
                var overwrite = new OverwriteFiles(resolver).BasedOn(metadata);
                foreach (var file in removed)
                    overwrite.DeleteFile(file);
                foreach (var file in added)
                    overwrite.AddFile(file);
                if (start is { } read)
                    overwrite.ValidateFromSnapshot(read);
                overwrite.ConflictDetectionFilter(conflicts).WithIsolation(level);
                if (branch is not null)
                    overwrite.ToBranch(branch);
                producer = overwrite;
            }
            else
            {
                var delta = new RowDelta(resolver).BasedOn(metadata);
                foreach (var file in added)
                    delta.AddRows(file);
                delta.AddDeletes(deleted);
                if (start is { } read)
                    delta.ValidateFromSnapshot(read);
                delta.ConflictDetectionFilter(conflicts).WithIsolation(level, RowLevelCommand.Merge);
                if (branch is not null)
                    delta.ToBranch(branch);
                producer = delta;
            }

            // A MERGE that changed nothing still commits, as Spark's does (measured): an empty overwrite, or an empty
            // append for an insert-only MERGE.
            producer.CommitsEmptyChange = true;
            producer.SchemaChange = schemaChange;
            var committed = await producer.CommitAsync(catalog, identifier, retry, cancellationToken).ConfigureAwait(false);
            uncommitted.Committed();
            var metrics = new MergeMetrics(
                counts.SourceRows, counts.Inserted, counts.MatchedUpdated, counts.NotMatchedBySourceUpdated,
                counts.MatchedDeleted, counts.NotMatchedBySourceDeleted, counts.Copied, added.Count, removed.Count);
            return new IcebergMergeResult(
                committed, producer.SnapshotId, chosenMode, metrics, added, deleted?.DeleteFiles ?? [],
                scanPlan?.Metrics ?? new ScanMetrics());
        }
        catch (Exception e)
        {
            await uncommitted.AbandonAsync(e, producer).ConfigureAwait(false);
            throw;
        }
        finally
        {
            if (writer is not null)
                await writer.DisposeAsync().ConfigureAwait(false);
        }

        // The rows a clause takes (all of them when it is unconditional, else those its condition is TRUE for) and the
        // rows it leaves for the next clause, each with its source row.
        (List<int> Rows, List<int>? Sources, List<int> RestRows, List<int>? RestSources) Take(
            MergeClause clause, ClauseKind kind, RecordBatch? batch, List<int> rows, List<int>? sources)
        {
            if (clause.Condition is null)
                return (rows, sources, [], sources is null ? null : []);
            using var target = batch is null ? null : RowLevelOperation.Rows(batch, rows);
            using var matched = sources is null ? null : Rows(source, sources);
            var pair = plan.Pair(kind, target, schema.Fields.Count, matched);
            using var mask = Evaluator.EvaluatePredicate(clause.Condition.Predicate, clause.Condition.View(pair));
            var taken = new HashSet<int>(ArrowCompute.SelectedIndices(mask)); // NULL takes no row, as in SQL
            var (takenRows, restRows) = (new List<int>(), new List<int>());
            List<int>? takenSources = sources is null ? null : [], restSources = sources is null ? null : [];
            for (int i = 0; i < rows.Count; i++)
            {
                (taken.Contains(i) ? takenRows : restRows).Add(rows[i]);
                if (sources is not null)
                    (taken.Contains(i) ? takenSources! : restSources!).Add(sources[i]);
            }
            return (takenRows, takenSources, restRows, restSources);
        }
    }

    private static RecordBatch Rows(RecordBatch batch, List<int> indices) =>
        ArrowCompute.Take(batch, batch.Schema, indices);

    private static MergeCardinalityException CardinalityViolation(string path) => new(
        CardinalityErrorClass,
        $"{CardinalityErrorClass}: the ON search condition of the MERGE matched a single row from the target table " +
        $"(in '{path}') with multiple rows of the source, so which source row's clause applies is undefined. As in " +
        "Spark, this is refused whatever the clause conditions say: make the source's keys unique. Only a MERGE with no " +
        "matched clause, or whose sole matched clause is an unconditional DELETE, may match a row more than once.");

    /// <summary>
    /// An update's post-images: <paramref name="target"/> (read as the table's columns, then the lineage columns and
    /// <c>_pos</c>) with the clause's assignments applied, its <c>_pos</c> dropped and its
    /// <c>_last_updated_sequence_number</c> null. Its <c>_row_id</c> is kept.
    /// </summary>
    private static RecordBatch PostImage(
        MergePlan plan, MergeClause clause, ClauseKind kind, RecordBatch target, int tableColumns, RecordBatch? source,
        int positionColumn)
    {
        var pair = plan.Pair(kind, target, tableColumns, source);
        var columns = new IArrowArray[target.ColumnCount];
        for (int i = 0; i < target.ColumnCount; i++)
        {
            columns[i] = FieldId(target.Schema.GetFieldByIndex(i)) == MetadataColumns.LastUpdatedSequenceNumberId
                ? ArrowCompute.MakeNullArray(target.Schema.GetFieldByIndex(i).DataType, target.Length)
                : RowLevelOperation.Share(target.Column(i));
        }
        try
        {
            foreach (var assignment in clause.Assignments)
            {
                var stored = assignment.Compute(pair, target.Schema.GetFieldByIndex(assignment.Index).DataType);
                columns[assignment.Index].Dispose();
                columns[assignment.Index] = stored;
            }
        }
        catch
        {
            foreach (var column in columns)
                column.Dispose();
            throw;
        }

        var fields = new List<Field>(target.ColumnCount);
        var kept = new List<IArrowArray>(target.ColumnCount);
        for (int i = 0; i < target.ColumnCount; i++)
        {
            if (i == positionColumn)
            {
                columns[i].Dispose();
                continue;
            }
            var field = target.Schema.GetFieldByIndex(i);
            fields.Add(new Field(field.Name, columns[i].Data.DataType, field.IsNullable, field.Metadata));
            kept.Add(columns[i]);
        }
        return new RecordBatch(new Apache.Arrow.Schema(fields, metadata: null), kept, target.Length);
    }

    /// <summary>
    /// The rows an insert writes for <paramref name="source"/>: only the columns it assigns, in the table's order, so the
    /// writer writes each column it leaves out as its <c>write-default</c>, else NULL, as Spark's INSERT does.
    /// </summary>
    private static RecordBatch InsertRows(MergePlan plan, MergeClause clause, RecordBatch source, Schema schema)
    {
        var pair = plan.Pair(ClauseKind.NotMatched, null, 0, source);
        var fields = new List<Field>();
        var columns = new List<IArrowArray>();
        try
        {
            foreach (var assignment in clause.Assignments.OrderBy(a => a.Index))
            {
                var field = IcebergArrowSchema.ToArrowField(schema.Fields[assignment.Index]);
                var stored = assignment.Compute(pair, field.DataType);
                columns.Add(stored);
                fields.Add(new Field(field.Name, stored.Data.DataType, field.IsNullable, field.Metadata));
            }
        }
        catch
        {
            foreach (var column in columns)
                column.Dispose();
            throw;
        }
        return new RecordBatch(new Apache.Arrow.Schema(fields, metadata: null), columns, source.Length);
    }

    private static int? FieldId(Field field) =>
        field.Metadata is { } m && m.TryGetValue(IcebergArrowSchema.FieldIdKey, out var id)
            ? int.Parse(id, System.Globalization.CultureInfo.InvariantCulture)
            : null;

    internal static Schema CurrentSchema(TableMetadata metadata) =>
        metadata.Schemas.FirstOrDefault(s => s.SchemaId == metadata.CurrentSchemaId)
        ?? throw new InvalidDataException(
            $"Table {metadata.TableUuid}'s current-schema-id {metadata.CurrentSchemaId} names no schema in its metadata.");

    /// <summary>The snapshot a change to <paramref name="branch"/> reads: its head, or the current snapshot for
    /// <c>main</c> or a branch that does not exist yet.</summary>
    private static long? Head(TableMetadata metadata, string? branch) =>
        branch is not null && branch != SnapshotRefs.MainBranch && metadata.Refs.TryGetValue(branch, out var r)
            ? r.SnapshotId
            : metadata.CurrentSnapshotId;

    /// <summary>
    /// The source as one batch: its batches, which must have the same columns, concatenated. With no batches at all, an
    /// empty batch of the table's columns stands in, so the clauses are still checked as Spark analyzes them.
    /// </summary>
    private static (RecordBatch Rows, bool Owned) PrepareSource(IReadOnlyList<RecordBatch> source, Schema schema)
    {
        if (source.Count == 0)
        {
            var arrow = IcebergArrowSchema.ToArrowSchema(schema);
            return (new RecordBatch(arrow, arrow.FieldsList.Select(f => ArrowCompute.MakeNullArray(f.DataType, 0)), 0), true);
        }
        var first = source[0] ?? throw new ArgumentException("MERGE: a source batch is null.", nameof(source));
        for (int b = 1; b < source.Count; b++)
        {
            var other = source[b] ?? throw new ArgumentException("MERGE: a source batch is null.", nameof(source));
            if (other.ColumnCount != first.ColumnCount || Enumerable.Range(0, first.ColumnCount).Any(c =>
                    other.Schema.GetFieldByIndex(c).Name != first.Schema.GetFieldByIndex(c).Name
                    || !StoreAssignment.SameType(other.Schema.GetFieldByIndex(c).DataType, first.Schema.GetFieldByIndex(c).DataType)))
            {
                throw new ArgumentException(
                    $"MERGE: source batch {b} does not have the first batch's columns: every source batch must have the " +
                    "same columns, of the same types, in the same order.", nameof(source));
            }
        }
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var field in first.Schema.FieldsList)
        {
            if (!names.Add(field.Name))
                throw new ArgumentException($"MERGE: the source has two columns named '{field.Name}'.", nameof(source));
        }
        if (source.Count == 1)
            return (first, false);
        var columns = new IArrowArray[first.ColumnCount];
        for (int c = 0; c < columns.Length; c++)
            columns[c] = ArrowCompute.Concatenate(source.Select(b => b.Column(c)).ToList());
        return (new RecordBatch(first.Schema, columns, source.Sum(b => b.Length)), true);
    }

    /// <summary>
    /// <c>min(k) &lt;= k AND k &lt;= max(k)</c> over the source's non-null values of each key whose type the plan can bound
    /// exactly: <c>int</c>, <c>long</c>, <c>date</c>, <c>timestamp</c> and <c>timestamptz</c> (in microseconds),
    /// <c>decimal</c> (a source of the column's scale) and <c>string</c> (all of it well-formed UTF-8). Every target row a
    /// source row can match satisfies it, so a file whose partition or column bounds refute it holds no match. Null when
    /// no key can be bounded; FALSE when an integer key's source values all lie outside an <c>int</c> column's range.
    /// </summary>
    /// <remarks>
    /// Each bound is the literal kind the column's bounds decode to (<see cref="SingleValueBinary.TryDecodeBound"/>), so
    /// they compare exactly. Not bounded: <c>float</c> and <c>double</c> (NaN and -0.0 match as Spark's join compares
    /// them, not as the bounds order them), <c>uuid</c> (whose order the spec leaves open), and the other types. A MERGE
    /// on such a key reads every file, which is correct, only slower.
    /// </remarks>
    internal static Predicate? KeyRange(IReadOnlyList<string> keys, IArrowArray[] sourceKeys, Schema schema)
    {
        var bounds = new List<Predicate>();
        for (int k = 0; k < keys.Count; k++)
        {
            var type = schema.Fields.First(f => f.Name == keys[k]).Type;
            var values = sourceKeys[k];
            (LiteralValue Min, LiteralValue Max)? range = null;
            switch (type)
            {
                case IntegerType or LongType when MergeKeyRange.Extremes(values) is { } at
                    && values is Int8Array or Int16Array or Int32Array or Int64Array:
                {
                    long min = Integer(values, at.Min), max = Integer(values, at.Max);
                    if (type is LongType)
                    {
                        range = (LiteralValue.Of(min), LiteralValue.Of(max));
                        break;
                    }
                    if (max < int.MinValue || min > int.MaxValue)
                        return X.False; // no source key fits the column, so none matches
                    range = (LiteralValue.Of((int)Math.Max(min, int.MinValue)), LiteralValue.Of((int)Math.Min(max, int.MaxValue)));
                    break;
                }
                case DateType when values is Date32Array dates && MergeKeyRange.Extremes(values) is { } at:
                    if (IcebergLiterals.TryDateLiteral(dates.GetValue(at.Min)!.Value, out var minDate)
                        && IcebergLiterals.TryDateLiteral(dates.GetValue(at.Max)!.Value, out var maxDate))
                        range = (minDate, maxDate);
                    break;
                case TimestampType or TimestamptzType when values is TimestampArray ts
                    && string.IsNullOrEmpty(((A.TimestampType)ts.Data.DataType).Timezone) == type is TimestampType
                    && MergeKeyRange.Extremes(values) is { } at: // microseconds only
                    if (IcebergLiterals.TryMicrosLiteral(ts.GetValue(at.Min)!.Value, out var minTs)
                        && IcebergLiterals.TryMicrosLiteral(ts.GetValue(at.Max)!.Value, out var maxTs))
                        range = (minTs, maxTs);
                    break;
                case DecimalType decimalType when DecimalScale(values) == decimalType.Scale
                    && MergeKeyRange.Extremes(values) is { } at:
                    if (SingleValueBinary.TryDecodeBound(decimalType, BigEndian(values, at.Min), out var minDecimal)
                        && SingleValueBinary.TryDecodeBound(decimalType, BigEndian(values, at.Max), out var maxDecimal))
                        range = (minDecimal, maxDecimal);
                    break;
                case StringType when values is StringArray strings:
                    range = StringRange(strings);
                    break;
            }
            if (range is not { } bound)
                continue;
            var column = UnboundReference.FromParts([keys[k]]);
            bounds.Add(X.GreaterThanOrEqual(column, new LiteralExpression(bound.Min)));
            bounds.Add(X.LessThanOrEqual(column, new LiteralExpression(bound.Max)));
        }
        return bounds.Count == 0 ? null : X.And(bounds.ToArray());

        static long Integer(IArrowArray array, int row) => array switch
        {
            Int8Array a => a.GetValue(row)!.Value,
            Int16Array a => a.GetValue(row)!.Value,
            Int32Array a => a.GetValue(row)!.Value,
            _ => ((Int64Array)array).GetValue(row)!.Value,
        };

        static int? DecimalScale(IArrowArray array) => array.Data.DataType switch
        {
            A.Decimal32Type t => t.Scale,
            A.Decimal64Type t => t.Scale,
            A.Decimal128Type t => t.Scale,
            A.Decimal256Type t => t.Scale,
            _ => null,
        };

        // A decimal's unscaled value as Iceberg's single-value form holds it: big-endian two's complement.
        static byte[] BigEndian(IArrowArray array, int row)
        {
            var bytes = new System.Numerics.BigInteger(
                ((Apache.Arrow.Arrays.FixedSizeBinaryArray)array).GetBytes(row).ToArray()).ToByteArray();
            System.Array.Reverse(bytes);
            return bytes;
        }

        // Ordered as UTF-8 bytes, as the bounds are: for well-formed UTF-8 that is code point order. An ill-formed key
        // leaves the key unbounded, as Delta's does (#663): it decodes to U+FFFD, which can sort on the other side of a
        // bound than its bytes do.
        static (LiteralValue, LiteralValue)? StringRange(StringArray a)
        {
            var strict = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
            int min = -1, max = -1;
            for (int i = 0; i < a.Length; i++)
            {
                if (a.IsNull(i))
                    continue;
                var bytes = a.GetBytes(i);
                try
                {
                    strict.GetCharCount(bytes.ToArray());
                }
                catch (DecoderFallbackException)
                {
                    return null;
                }
                if (min < 0 || bytes.SequenceCompareTo(a.GetBytes(min)) < 0)
                    min = i;
                if (max < 0 || bytes.SequenceCompareTo(a.GetBytes(max)) > 0)
                    max = i;
            }
            return min < 0 ? null : (LiteralValue.Of(a.GetString(min)), LiteralValue.Of(a.GetString(max)));
        }
    }

    private sealed class Counts
    {
        public long SourceRows, Inserted, MatchedUpdated, NotMatchedBySourceUpdated, MatchedDeleted,
            NotMatchedBySourceDeleted, Copied;
    }

    /// <summary>Which rows a clause sees: a matched pair, a target row alone, or a source row alone.</summary>
    internal enum ClauseKind
    {
        Matched,
        NotMatchedBySource,
        NotMatched,
    }

    /// <summary>One clause, checked: its condition resolved over its pair view, and its assignments.</summary>
    internal sealed class MergeClause(MergeActionKind kind, ResidualEvaluation? condition, IReadOnlyList<MergeAssignment> assignments)
    {
        public MergeActionKind Kind { get; } = kind;

        /// <summary>The condition, resolved against the clause's pair view; null for an unconditional clause.</summary>
        public ResidualEvaluation? Condition { get; } = condition;

        /// <summary>The columns an update or insert writes; empty for a delete.</summary>
        public IReadOnlyList<MergeAssignment> Assignments { get; } = assignments;
    }

    /// <summary>One column an update or insert writes, with its value resolved over the clause's pair view.</summary>
    /// <remarks>A nested column can take a source column whose type is not quite its own (under schema evolution, a field in
    /// another order, or narrower): <c>conformed</c> is then where that column is in the pair view, and the value is
    /// matched to the column by field name rather than evaluated. So is a source column of the column's own type, which
    /// is copied: the evaluator does not compute with every type (a <c>time</c>, say).</remarks>
    internal sealed class MergeAssignment(
        int index, NestedField column, Expression value, ResidualEvaluation view, (int Side, int Column)? conformed = null)
    {
        /// <summary>The column's position in the table's schema.</summary>
        public int Index { get; } = index;

        public NestedField Column { get; } = column;

        /// <summary>
        /// The value over <paramref name="pair"/> (a batch of the clause's pair view), stored as a
        /// <paramref name="target"/> column as Spark's ANSI store assignment stores it. A new array, the caller's.
        /// </summary>
        public IArrowArray Compute(RecordBatch pair, A.IArrowType target)
        {
            if (conformed is { } from)
            {
                var rows = ((StructArray)pair.Column(from.Side)).Fields[from.Column];
                if (!StoreAssignment.SameType(rows.Data.DataType, target))
                    return StoreAssignment.Conform(rows, Column, target, "MERGE");
                var copied = StoreAssignment.Store(rows, Column, target, "MERGE");
                return ReferenceEquals(copied, rows) ? RowLevelOperation.Share(rows) : copied;
            }

            // A bare reference evaluates to the view's own array, over the rows' buffers: it is shared, not taken over.
            var computed = Evaluator.EvaluateExpression(value, view.View(pair));
            bool owned = value is not (UnboundReference or BoundReference);
            IArrowArray stored;
            try
            {
                stored = StoreAssignment.Store(computed, Column, target, "MERGE");
            }
            catch
            {
                if (owned)
                    computed.Dispose();
                throw;
            }
            if (ReferenceEquals(stored, computed))
                return owned ? computed : RowLevelOperation.Share(computed);
            if (owned)
                computed.Dispose();
            return stored;
        }
    }

    /// <summary>
    /// The MERGE's options checked against the table and the source: its keys, its clauses (conditions and values
    /// resolved over their pair views, their types checked over no rows, as Spark's analysis refuses a mistyped MERGE
    /// whatever its rows), and the pair views themselves.
    /// </summary>
    internal sealed class MergePlan
    {
        private readonly Dictionary<ClauseKind, PairView> _views;

        private MergePlan(
            IReadOnlyList<string> keys, Dictionary<ClauseKind, PairView> views, IReadOnlyList<MergeClause> matched,
            IReadOnlyList<MergeClause> notMatched, IReadOnlyList<MergeClause> notMatchedBySource)
        {
            Keys = keys;
            _views = views;
            Matched = matched;
            NotMatched = notMatched;
            NotMatchedBySource = notMatchedBySource;
            // Spark's RewriteMergeIntoTable.shouldCheckCardinality: no matched clause, or one unconditional DELETE, may
            // see a target row more than once; anything else is refused whatever the conditions say (measured).
            ChecksCardinality = matched.Count > 0
                && !(matched.Count == 1 && matched[0].Kind == MergeActionKind.Delete && matched[0].Condition is null);
        }

        public IReadOnlyList<string> Keys { get; }

        public IReadOnlyList<MergeClause> Matched { get; }

        public IReadOnlyList<MergeClause> NotMatched { get; }

        public IReadOnlyList<MergeClause> NotMatchedBySource { get; }

        /// <summary>Whether a target row two source rows' keys equal is refused.</summary>
        public bool ChecksCardinality { get; }

        /// <summary>
        /// The batch a <paramref name="kind"/> clause's condition and values are evaluated over, built from the target
        /// rows (whose first <paramref name="tableColumns"/> columns are the table's) and the source rows. Shares their
        /// arrays: it is used while they are alive, and never disposed.
        /// </summary>
        public RecordBatch Pair(ClauseKind kind, RecordBatch? target, int tableColumns, RecordBatch? source)
        {
            var view = _views[kind];
            int length = target?.Length ?? source!.Length;
            var fields = new List<Field>(view.Columns.Count);
            var columns = new List<IArrowArray>(view.Columns.Count);
            foreach (var (side, column) in view.Columns)
            {
                var rows = side == 0 ? target! : source!;
                int count = side == 0 ? tableColumns : rows.ColumnCount;
                if (column >= 0)
                {
                    fields.Add(rows.Schema.GetFieldByIndex(column));
                    columns.Add(rows.Column(column));
                    continue;
                }
                var children = Enumerable.Range(0, count).Select(c => rows.Column(c)).ToList();
                var type = new A.StructType(Enumerable.Range(0, count).Select(c => rows.Schema.GetFieldByIndex(c)).ToList());
                fields.Add(new Field(side == 0 ? TargetName : SourceName, type, nullable: false));
                columns.Add(new StructArray(type, length, children, ArrowBuffer.Empty, nullCount: 0));
            }
            return new RecordBatch(new Apache.Arrow.Schema(fields, metadata: null), columns, length);
        }

        /// <exception cref="ArgumentException">A key or clause the table or source cannot take, or a condition or value
        /// that names a column its rows do not have or of a type its column cannot store.</exception>
        /// <exception cref="NotSupportedException">A condition or value this library cannot evaluate.</exception>
        /// <remarks><paramref name="schema"/> is the evolved one when there is an <paramref name="evolution"/>.</remarks>
        public static MergePlan Create(
            MergeOptions options, Schema schema, Apache.Arrow.Schema source, DateTimeOffset now,
            MergeSchemaEvolution? evolution = null)
        {
            var table = schema.AsStruct();
            if (options.Keys is not { Count: > 0 } keys)
                throw new ArgumentException("MERGE needs at least one key column.", nameof(options));
            if (keys.Distinct(StringComparer.Ordinal).Count() != keys.Count)
                throw new ArgumentException("MERGE: a key column is named twice.", nameof(options));

            // The source's columns as Iceberg types: a column of a table column's name and Arrow type is that column's.
            var sourceFields = source.FieldsList.Select(f =>
            {
                var tableField = schema.Fields.FirstOrDefault(t => t.Name == f.Name);
                var type = tableField is not null
                    && StoreAssignment.SameType(f.DataType, IcebergArrowSchema.ToArrowType(tableField.Type))
                        ? tableField.Type
                        : SourceType(f.DataType, f.Name);
                return new NestedField(0, f.Name, type, IsRequired: false);
            }).ToList();

            foreach (string key in keys)
            {
                // Under evolution too: no row has a value of a key the MERGE adds, so nothing would match, every source row
                // would be inserted again, and a not-matched-by-source delete would empty the table. Spark does so (measured).
                var field = (evolution?.Base ?? schema).Fields.Any(f => f.Name == key)
                    ? schema.Fields.First(f => f.Name == key)
                    : throw new ArgumentException(
                        $"MERGE: key '{key}' is not a top-level column of the table (names are compared case-sensitively).",
                        nameof(options));
                var sourceField = sourceFields.FirstOrDefault(f => f.Name == key)
                    ?? throw new ArgumentException($"MERGE: the source has no key column '{key}'.", "source");
                if (KeyFamily(field.Type) is not { } family)
                {
                    throw new ArgumentException(
                        $"MERGE: key '{key}' is a {StoreAssignment.Describe(field.Type)} column, which cannot be " +
                        "compared for equality.", nameof(options));
                }
                if (KeyFamily(sourceField.Type) != family)
                {
                    throw new ArgumentException(
                        $"MERGE: key '{key}' is {StoreAssignment.Describe(field.Type)} in the table but " +
                        $"{StoreAssignment.Describe(sourceField.Type)} in the source, which do not compare.", "source");
                }
            }

            var views = new Dictionary<ClauseKind, PairView>
            {
                [ClauseKind.Matched] = PairView.Create(schema.Fields, sourceFields, evolution?.AddedColumns),
                [ClauseKind.NotMatchedBySource] = PairView.Create(schema.Fields, null),
                [ClauseKind.NotMatched] = PairView.Create(null, sourceFields),
            };

            var matched = Check(options.WhenMatched, "WhenMatched", ClauseKind.Matched, MergeActionKind.Update, MergeActionKind.Delete);
            var notMatched = Check(options.WhenNotMatched, "WhenNotMatched", ClauseKind.NotMatched, MergeActionKind.Insert);
            var sourceless = Check(
                options.WhenNotMatchedBySource, "WhenNotMatchedBySource", ClauseKind.NotMatchedBySource,
                MergeActionKind.Update, MergeActionKind.Delete);
            if (matched.Count == 0 && notMatched.Count == 0 && sourceless.Count == 0)
                throw new ArgumentException("MERGE needs at least one clause.", nameof(options));
            return new MergePlan(keys, views, matched, notMatched, sourceless);

            // As in Spark, only the last clause of a kind may be unconditional: one before it would take every row and
            // leave the clauses after it unreachable.
            List<MergeClause> Check(
                IReadOnlyList<MergeAction>? actions, string name, ClauseKind kind, params MergeActionKind[] allowed)
            {
                if (actions is null)
                    throw new ArgumentException($"MERGE: {name} is null; leave it empty for no clauses.", nameof(options));
                var clauses = new List<MergeClause>(actions.Count);
                for (int i = 0; i < actions.Count; i++)
                {
                    var action = actions[i] ?? throw new ArgumentException($"MERGE: {name}[{i}] is null.", nameof(options));
                    if (!allowed.Contains(action.Kind))
                    {
                        throw new ArgumentException(
                            $"MERGE: {name} cannot be {action}; it takes {string.Join(" or ", allowed)}.", nameof(options));
                    }
                    if (action.Condition is null && i < actions.Count - 1)
                    {
                        throw new ArgumentException(
                            $"MERGE: {name}[{i}] ({action}) has no condition, so the clauses after it could never apply. " +
                            "Only the last clause of a kind may be unconditional.", nameof(options));
                    }
                    if (kind == ClauseKind.NotMatchedBySource && action.Kind == MergeActionKind.Update
                        && action.Assignments is null)
                    {
                        throw new ArgumentException(
                            $"MERGE: WhenNotMatchedBySource cannot be {action}: a target row no source row matches has no " +
                            "source columns to copy. Assign values with MergeAction.UpdateSet.", nameof(options));
                    }
                    clauses.Add(Clause(action, $"{name}[{i}]", kind));
                }
                return clauses;
            }

            MergeClause Clause(MergeAction action, string name, ClauseKind kind)
            {
                var view = views[kind];
                var evaluation = ResidualEvaluation.Create(X.True, view.Schema);
                ResidualEvaluation? condition = null;
                if (action.Condition is { } written)
                {
                    var resolved = (Predicate)Resolve(written, $"{name}'s condition");
                    condition = ResidualEvaluation.Create(resolved, view.Schema);
                    // Its types, over no rows, as Spark's analysis checks them whatever the rows.
                    using var mask = Evaluator.EvaluatePredicate(condition.Predicate, condition.View(view.Empty()));
                }

                var assignments = new List<MergeAssignment>();
                if (action.Kind != MergeActionKind.Delete)
                {
                    foreach (var (column, value) in Written(action, kind, name))
                    {
                        int index = schema.Fields.ToList().FindIndex(f => f.Name == column);
                        var field = schema.Fields[index];
                        // The source column the value is, if it is nothing else: an ambiguous name is none, and Resolve refuses it.
                        int? from = kind == ClauseKind.NotMatchedBySource ? null : MergeSchemaEvolution.SourceColumn(
                            value, kind == ClauseKind.NotMatched ? null : evolution?.Base ?? schema, source);
                        int side = kind == ClauseKind.Matched ? 1 : 0; // the view's `source` struct
                        var type = IcebergArrowSchema.ToArrowType(field.Type);
                        if (from is { } same && StoreAssignment.SameType(source.GetFieldByIndex(same).DataType, type))
                        {
                            assignments.Add(new MergeAssignment(index, field, value, evaluation, (side, same)));
                            continue;
                        }
                        var resolved = Resolve(value, $"{name}'s value for '{column}'");
                        // A nested source column is matched to the table's by field name: under evolution whatever its shape,
                        // else when only its Arrow spelling differs (a list's element named "item", say). Arrow says nothing
                        // here of what is required: the data-file writer refuses a null where the column takes none.
                        if (field.Type is NestedType && from is { } nested
                            && (evolution is not null || StoreAssignment.SameShape(sourceFields[nested].Type, field.Type, assignable: true)))
                        {
                            // Its fields and types, over no rows of the source's own type, as below.
                            var none = ArrowCompute.MakeNullArray(source.GetFieldByIndex(nested).DataType, 0);
                            using var conformed = StoreAssignment.Conform(
                                none, field, type, "MERGE");
                            assignments.Add(new MergeAssignment(index, field, resolved, evaluation, (side, nested)));
                            continue;
                        }
                        if (field.Type is NestedType)
                            StoreAssignment.CheckNested(view.Schema, field, resolved, "MERGE");
                        var bound = evaluation.Value(resolved);
                        var assignment = new MergeAssignment(index, field, bound, evaluation);
                        // Its type, and its conversion to the column, over no rows.
                        var empty = view.Empty();
                        using var stored = assignment.Compute(empty, type);
                        assignments.Add(assignment);
                    }
                    if (action.Kind == MergeActionKind.Insert)
                    {
                        // Spark refuses an INSERT that leaves out a required column with no default at analysis.
                        foreach (var field in schema.Fields)
                        {
                            if (field.IsRequired && field.WriteDefault is null && !assignments.Any(a => a.Column.Id == field.Id))
                            {
                                throw new ArgumentException(
                                    $"MERGE: {name} inserts no value for '{field.Name}', a required column with no " +
                                    "write-default.", nameof(options));
                            }
                        }
                    }
                }
                return new MergeClause(action.Kind, condition, assignments);

                // The expression with its clock words read at the MERGE's instant and each bound reference (a table field
                // by id) turned into the target path it names, its name checked as #1118 checks it; then resolved over the
                // view, so a name its rows do not have is reported here.
                Expression Resolve(Expression expression, string what)
                {
                    var resolved = SparkClockWords.Resolve(expression, now);
                    try
                    {
                        resolved = TargetPaths(resolved, table);
                        evaluation.Value(resolved);
                    }
                    catch (UnboundReferenceException e)
                    {
                        string rows = kind switch
                        {
                            ClauseKind.Matched => "the target or the source row",
                            ClauseKind.NotMatched => "the source row (an insert sees only the source row)",
                            _ => "the target row (a not-matched-by-source clause sees only the target row)",
                        };
                        throw new ArgumentException(
                            $"MERGE: {what}, {expression}, names '{e.Name}', which is not a column of {rows}. Name the " +
                            "target row's columns as target.c and the source row's as source.c.", nameof(options), e);
                    }
                    catch (ArgumentException e) when (e is not ArgumentNullException)
                    {
                        throw new ArgumentException($"MERGE: {what}, {expression}, is refused: {e.Message}", nameof(options), e);
                    }
                    return resolved;
                }
            }

            // The columns an action writes, by the table's names (case-sensitively), each with its value: a column it
            // copies from the source is the value source.c.
            IEnumerable<(string Column, Expression Value)> Written(MergeAction action, ClauseKind kind, string name)
            {
                string verb = action.Kind == MergeActionKind.Insert ? "inserts" : "updates";
                if (action.Assignments is { } assigned)
                {
                    return assigned.Select(a => schema.Fields.Any(f => f.Name == a.Column)
                        ? (a.Column, a.Value)
                        : throw new ArgumentException(
                            $"MERGE: {name} {verb} '{a.Column}', which is not a top-level column of the table (names are " +
                            "compared case-sensitively).", nameof(options))).ToList();
                }
                // Under schema evolution the table has every source column by now, and `*` is the columns the source has:
                // an update keeps the others as they are, and an insert leaves them to their defaults (measured).
                var columns = action.Columns ?? schema.Fields.Select(f => f.Name)
                    .Where(c => evolution is null || source.FieldsList.Any(f => f.Name == c)).ToList();
                var written = new List<(string, Expression)>();
                foreach (string column in columns)
                {
                    if (!schema.Fields.Any(f => f.Name == column))
                    {
                        throw new ArgumentException(
                            $"MERGE: {name} {verb} '{column}', which is not a top-level column of the table (names are " +
                            "compared case-sensitively).", nameof(options));
                    }
                    if (!source.FieldsList.Any(f => f.Name == column))
                    {
                        throw new ArgumentException(
                            action.Columns is null
                                ? $"MERGE: {name} ({action}) takes every column of the table from the source, which has " +
                                  $"no '{column}'. Name the columns to take, or add the missing ones to the source."
                                : $"MERGE: {name} {verb} '{column}', which the source does not carry.",
                            "source");
                    }
                    written.Add((column, UnboundReference.FromParts([SourceName, column])));
                }
                return written;
            }
        }

        /// <summary>
        /// <paramref name="expression"/> with each bound reference (a table field by id, its name the field's full dotted
        /// name) turned into the path under <c>target</c> it names: the source has no field ids, so an id is always the
        /// target's.
        /// </summary>
        private static Expression TargetPaths(Expression expression, StructType table)
        {
            return Rewrite(expression);

            Expression Rewrite(Expression e) => e switch
            {
                BoundReference b => UnboundReference.FromParts(
                    [TargetName, .. BoundReferences.Resolve(b, table).Select(p => p.Field.Name)]),
                FunctionCall f => f with { Arguments = f.Arguments.Select(Rewrite).ToList() },
                AndPredicate a => new AndPredicate(a.Children.Select(c => (Predicate)Rewrite(c)).ToList()),
                OrPredicate o => new OrPredicate(o.Children.Select(c => (Predicate)Rewrite(c)).ToList()),
                NotPredicate n => new NotPredicate((Predicate)Rewrite(n.Child)),
                ComparisonPredicate c => c with { Left = Rewrite(c.Left), Right = Rewrite(c.Right) },
                UnaryPredicate u => u with { Operand = Rewrite(u.Operand) },
                SetPredicate s => s with { Operand = Rewrite(s.Operand), Values = s.Values.Select(Rewrite).ToList() },
                _ => e,
            };
        }

        /// <summary>
        /// What a key compares as: its value family, as <see cref="MergeKeys"/> encodes it (an int equals a long of the same
        /// value, a decimal any decimal of the same value). Null for a type that is not compared for equality here.
        /// </summary>
        private static string? KeyFamily(IcebergType type) => type switch
        {
            BooleanType => "boolean",
            IntegerType or LongType => "integer",
            FloatType or DoubleType => "floating point",
            DecimalType => "decimal",
            DateType => "date",
            TimeType => "time",
            TimestampType or TimestampNsType => "timestamp",
            TimestamptzType or TimestamptzNsType => "timestamptz",
            StringType => "string",
            BinaryType or FixedType => "binary",
            UuidType => "uuid",
            _ => null,
        };

        /// <summary>
        /// The Iceberg type a source column of Arrow type <paramref name="type"/> is evaluated as. Its ids are assigned when
        /// the pair view is built.
        /// </summary>
        internal static IcebergType SourceType(A.IArrowType type, string name) => type switch
        {
            A.BooleanType => new BooleanType(),
            A.Int8Type or A.Int16Type or A.Int32Type or A.UInt8Type or A.UInt16Type => new IntegerType(),
            A.Int64Type or A.UInt32Type => new LongType(),
            A.HalfFloatType or A.FloatType => new FloatType(),
            A.DoubleType => new DoubleType(),
            A.Decimal32Type d => new DecimalType(d.Precision, d.Scale),
            A.Decimal64Type d => new DecimalType(d.Precision, d.Scale),
            A.Decimal128Type d => new DecimalType(d.Precision, d.Scale),
            A.Decimal256Type d => new DecimalType(d.Precision, d.Scale),
            A.Date32Type or A.Date64Type => new DateType(),
            A.Time32Type or A.Time64Type => new TimeType(),
            A.TimestampType t when t.Unit == A.TimeUnit.Nanosecond =>
                string.IsNullOrEmpty(t.Timezone) ? new TimestampNsType() : new TimestamptzNsType(),
            A.TimestampType t => string.IsNullOrEmpty(t.Timezone) ? new TimestampType() : new TimestamptzType(),
            A.StringType or A.LargeStringType or A.StringViewType => new StringType(),
            A.BinaryType or A.LargeBinaryType or A.BinaryViewType => new BinaryType(),
            A.FixedSizeBinaryType f => new FixedType(f.ByteWidth),
            Apache.Arrow.VariantType => new VariantType(),
            A.NullType => IcebergType.Unknown, // NULL, in whatever column takes it
            A.StructType s => new StructType(
                s.Fields.Select(f => new NestedField(0, f.Name, SourceType(f.DataType, name), IsRequired: false)).ToList()),
            A.ListType l => new ListType(0, SourceType(l.ValueDataType, name), ElementRequired: false),
            A.MapType m => new MapType(
                0, SourceType(m.KeyField.DataType, name), 0, SourceType(m.ValueField.DataType, name), ValueRequired: false),
            _ => throw new NotSupportedException(
                $"MERGE cannot read source column '{name}', of Arrow type {type}: it has no Iceberg type here."),
        };
    }

    /// <summary>
    /// A pair view's Iceberg schema, every field with a fresh id, and where each of its columns comes from: side 0 is the
    /// target, 1 the source; a column of -1 is the side's struct (<c>target</c> or <c>source</c>), otherwise the side's
    /// column of that position, under its bare name.
    /// </summary>
    private sealed class PairView
    {
        private PairView(StructType schema, IReadOnlyList<(int Side, int Column)> columns)
        {
            Schema = schema;
            Columns = columns;
        }

        public StructType Schema { get; }

        public IReadOnlyList<(int Side, int Column)> Columns { get; }

        /// <remarks>A target column in <paramref name="added"/> is one the MERGE itself adds, which has no bare name: that
        /// still names the source's column, as Spark resolves it (measured).</remarks>
        public static PairView Create(
            IReadOnlyList<NestedField>? target, IReadOnlyList<NestedField>? source, ISet<string>? added = null)
        {
            int nextId = 0;
            var fields = new List<NestedField>();
            var columns = new List<(int, int)>();
            var sides = new[] { target, source };
            for (int s = 0; s < 2; s++)
            {
                if (sides[s] is { } side)
                {
                    fields.Add(new NestedField(
                        ++nextId, s == 0 ? TargetName : SourceName,
                        Fresh(new StructType(side.Select(f => f with { IsRequired = false }).ToList())), IsRequired: true));
                    columns.Add((s, -1));
                }
            }

            // A name both sides have is ambiguous bare, and must be qualified; the side names themselves are taken.
            var shared = new HashSet<string>(StringComparer.Ordinal) { TargetName, SourceName };
            if (target is not null && source is not null)
                shared.UnionWith(target.Select(f => f.Name)
                    .Where(n => added is null || !added.Contains(n)).Intersect(source.Select(f => f.Name), StringComparer.Ordinal));
            for (int s = 0; s < 2; s++)
            {
                if (sides[s] is not { } side)
                    continue;
                for (int c = 0; c < side.Count; c++)
                {
                    if (shared.Contains(side[c].Name) || (s == 0 && added is not null && added.Contains(side[c].Name)))
                        continue;
                    fields.Add(side[c] with { Id = ++nextId, Type = Fresh(side[c].Type), IsRequired = false });
                    columns.Add((s, c));
                }
            }
            return new PairView(new StructType(fields), columns);

            IcebergType Fresh(IcebergType type)
            {
                switch (type)
                {
                    case StructType st:
                        // The view makes each side's columns optional, but a nested field keeps its optionality: it is
                        // part of its column's type, and SET s = target.s assigns a column its own type.
                        return new StructType(st.Fields
                            .Select(f => f with { Id = ++nextId, Type = Fresh(f.Type) }).ToList());
                    case ListType lt:
                    {
                        int elementId = ++nextId;
                        return lt with { ElementId = elementId, ElementType = Fresh(lt.ElementType) };
                    }
                    case MapType mt:
                    {
                        int keyId = ++nextId, valueId = ++nextId;
                        var keyType = Fresh(mt.KeyType);
                        return mt with { KeyId = keyId, ValueId = valueId, KeyType = keyType, ValueType = Fresh(mt.ValueType) };
                    }
                    default:
                        return type;
                }
            }
        }

        /// <summary>A batch of the view with no rows, for checking types as Spark's analysis does.</summary>
        public RecordBatch Empty()
        {
            var arrow = IcebergArrowSchema.ToArrowSchema(new Schema(0, Schema.Fields));
            return new RecordBatch(arrow, arrow.FieldsList.Select(f => ArrowCompute.MakeNullArray(f.DataType, 0)), 0);
        }
    }
}
