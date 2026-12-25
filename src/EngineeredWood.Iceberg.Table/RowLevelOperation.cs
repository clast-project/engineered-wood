// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Arrow;
using EngineeredWood.Expressions.Arrow.Spark;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.IO;
using EngineeredWood.TableFormat;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// A row-level DELETE or UPDATE of an Iceberg table, as Spark 4.1 with Iceberg 1.12 runs one: the mode and isolation
/// level chosen, the rows found, the files written and the commit made. See <see cref="IcebergTable.DeleteAsync"/> and
/// <see cref="IcebergTable.UpdateAsync"/>.
/// </summary>
/// <remarks>
/// <para>A DELETE first tries Spark's metadata-only path: when the filter provably matches every row of every file the
/// scan plans (by the file's partition, or else its column metrics), the files are removed with
/// <see cref="DeleteFiles.DeleteFromRowFilter"/>, with no conflict checks, as Spark's <c>deleteWhere</c> removes them.
/// A plan with no files proves this too, so a DELETE that matches nothing commits an empty <c>delete</c>.</para>
/// <para>Otherwise the rows are read. A first pass finds, per data file, the positions of the rows the filter is true
/// for, reading only the columns it names. A second pass reads the files that need it in full: under copy-on-write each
/// file holding a matched row (but not one every row of which a DELETE removes), and under merge-on-read the files an
/// UPDATE changes. Both passes read a file's rows with every delete file its snapshot applies to it, not only those
/// the filtered plan kept, so a copied row is never one an earlier delete removed.</para>
/// </remarks>
internal static class RowLevelOperation
{
    // Spark's rules, as the reader evaluates a residual.
    private static readonly ArrowRowEvaluator Evaluator = new(new SparkFunctionRegistry());

    public static async Task<IcebergRowLevelResult> RunAsync(
        ICatalog catalog, TableIdentifier identifier, StorageResolver resolver, RowLevelCommand command,
        Predicate filter, IReadOnlyList<ColumnAssignment> assignments, RowDeleteMode? mode, IsolationLevel? isolation,
        string? branch, CommitRetryOptions? retry, CancellationToken cancellationToken)
    {
        // Clock words (CAST('now' AS TIMESTAMP) and the like) name one instant for the whole operation, as Spark
        // resolves them once per query: the evaluator would otherwise fold them per batch, so values stored in
        // different files, and the rows the filter matches in each, would see different instants. The resolved filter
        // is also the commit's conflict-detection filter.
        var now = OperationClock.Now;
        filter = SparkClockWords.Resolve(filter, now);
        assignments = assignments
            .Select(a => a is null ? a! : new ColumnAssignment(a.Column, SparkClockWords.Resolve(a.Value, now)))
            .ToList();

        var table = await catalog.LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var metadata = table.Metadata;
        var chosenMode = Mode(metadata, command, mode);
        var level = Isolation(metadata, command, isolation);
        if (chosenMode == RowDeleteMode.DeletionVector && metadata.FormatVersion < 2)
            throw new NotSupportedException(
                $"The table is format version {metadata.FormatVersion}, which has no delete files, so a merge-on-read " +
                $"{Verb(command)} cannot be written. Use {nameof(RowDeleteMode)}.{nameof(RowDeleteMode.CopyOnWrite)}, " +
                "or upgrade the table to format version 2 or later.");

        var scan = new TableScan(metadata, resolver);
        if (branch is not null && metadata.Refs.ContainsKey(branch))
            scan.UseRef(branch);
        var plan = await scan.Filter(filter).PlanFilesAsync(cancellationToken).ConfigureAwait(false);
        long? start = plan.Snapshot?.SnapshotId;
        var update = command == RowLevelCommand.Update ? new Assignments(plan.Schema, assignments) : null;

        if (command == RowLevelCommand.Delete && ProvesEveryRow(metadata, filter, plan))
        {
            var delete = new DeleteFiles(resolver).BasedOn(metadata).DeleteFromRowFilter(filter);
            if (branch is not null)
                delete.ToBranch(branch);
            var deleted = await delete.CommitAsync(catalog, identifier, retry, cancellationToken).ConfigureAwait(false);
            return new IcebergRowLevelResult(deleted, delete.SnapshotId, chosenMode, null, [], []);
        }

        var tasks = await WithEveryDeleteAsync(metadata, resolver, plan, cancellationToken).ConfigureAwait(false);
        var reader = new IcebergTableReader(metadata, resolver);
        var matches = new List<Matches>(tasks.Count);
        foreach (var task in tasks)
        {
            var found = await MatchAsync(reader, plan.Schema, filter, task, cancellationToken).ConfigureAwait(false);
            if (found.Positions.Count > 0)
                matches.Add(found);
        }
        long affected = matches.Sum(m => (long)m.Positions.Count);

        bool lineage = metadata.FormatVersion >= 3;
        var readSchema = new Schema(
            plan.Schema.SchemaId,
            [
                .. plan.Schema.Fields,
                .. lineage ? new[] { MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber } : [],
                MetadataColumns.RowPosition,
            ]);
        update?.Bind(readSchema);

        IReadOnlyList<DataFile> added = [];
        IcebergDataFileWriter? writer = null;
        // What the operation's writers returned, deleted if it fails before its commit or its commit is known to have
        // failed. A writer that fails deletes its own (IcebergDataFileWriter.DisposeAsync, the delete writers).
        var uncommitted = new UncommittedFiles(resolver);
        SnapshotProducer? producer = null;
        try
        {
            DeleteWriteResult? deletes = null;
            if (chosenMode == RowDeleteMode.CopyOnWrite)
            {
                var overwrite = new OverwriteFiles(resolver).BasedOn(metadata);
                foreach (var found in matches)
                {
                    overwrite.DeleteFile(found.Task.File);
                    // A DELETE of every row of a file removes it with nothing to copy.
                    if (update is null && found.Positions.Count == found.LiveRows)
                        continue;
                    writer ??= new IcebergDataFileWriter(metadata, resolver, rowLineage: lineage);
                    await RewriteAsync(reader, readSchema, found, update, copy: true, writer, cancellationToken).ConfigureAwait(false);
                }
                if (writer is not null)
                    added = await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
                uncommitted.Add(added);
                foreach (var file in added)
                    overwrite.AddFile(file);
                if (start is { } read)
                    overwrite.ValidateFromSnapshot(read);
                overwrite.ConflictDetectionFilter(filter).WithIsolation(level);
                if (branch is not null)
                    overwrite.ToBranch(branch);
                producer = overwrite;
            }
            else
            {
                var positions = new DeleteWriter(metadata, resolver, start);
                foreach (var found in matches)
                {
                    positions.Delete(found.Task, found.Positions);
                    if (update is null)
                        continue;
                    writer ??= new IcebergDataFileWriter(metadata, resolver, rowLineage: lineage);
                    await RewriteAsync(reader, readSchema, found, update, copy: false, writer, cancellationToken).ConfigureAwait(false);
                }
                if (writer is not null)
                    added = await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
                uncommitted.Add(added);
                deletes = await positions.CompleteAsync(cancellationToken).ConfigureAwait(false);
                uncommitted.Add(deletes);

                var delta = new RowDelta(resolver).BasedOn(metadata);
                foreach (var file in added)
                    delta.AddRows(file);
                delta.AddDeletes(deletes);
                if (start is { } read)
                    delta.ValidateFromSnapshot(read);
                delta.ConflictDetectionFilter(filter).WithIsolation(level, command);
                if (branch is not null)
                    delta.ToBranch(branch);
                producer = delta;
            }

            // A change that matched no row still commits, as Spark's does: an empty overwrite (or, for a DELETE,
            // the metadata-only path's empty delete above).
            producer.CommitsEmptyChange = true;
            var committed = await producer.CommitAsync(catalog, identifier, retry, cancellationToken).ConfigureAwait(false);
            uncommitted.Committed();
            return new IcebergRowLevelResult(committed, producer.SnapshotId, chosenMode, affected, added, deletes?.DeleteFiles ?? []);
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
    }

    /// <summary>
    /// The mode to write in: the one asked for, else the table's <c>write.delete.mode</c>, <c>write.update.mode</c> or
    /// <c>write.merge.mode</c>, else copy-on-write, as Spark's <c>SparkRowLevelOperationBuilder</c> chooses it.
    /// </summary>
    internal static RowDeleteMode Mode(TableMetadata metadata, RowLevelCommand command, RowDeleteMode? mode)
    {
        if (mode is { } asked)
            return asked is RowDeleteMode.CopyOnWrite or RowDeleteMode.DeletionVector
                ? asked
                : throw new ArgumentOutOfRangeException(nameof(mode), asked, "Unknown row delete mode.");
        string key = command switch
        {
            RowLevelCommand.Delete => "write.delete.mode",
            RowLevelCommand.Update => "write.update.mode",
            _ => "write.merge.mode",
        };
        if (!metadata.Properties.TryGetValue(key, out var value))
            return RowDeleteMode.CopyOnWrite;
        if (string.Equals(value, "copy-on-write", StringComparison.OrdinalIgnoreCase))
            return RowDeleteMode.CopyOnWrite;
        if (string.Equals(value, "merge-on-read", StringComparison.OrdinalIgnoreCase))
            return RowDeleteMode.DeletionVector;
        throw new ArgumentException(
            $"The table's {key} is '{value}', which is not a row-level operation mode: 'copy-on-write' or " +
            "'merge-on-read'.", nameof(mode));
    }

    /// <summary>
    /// The isolation level to check the commit at: the one asked for, else the table's
    /// <c>write.delete.isolation-level</c>, <c>write.update.isolation-level</c> or <c>write.merge.isolation-level</c>, else
    /// serializable, as Spark reads it.
    /// </summary>
    internal static IsolationLevel Isolation(TableMetadata metadata, RowLevelCommand command, IsolationLevel? isolation)
    {
        if (isolation is { } asked)
            return asked is IsolationLevel.Serializable or IsolationLevel.Snapshot
                ? asked
                : throw new ArgumentOutOfRangeException(nameof(isolation), asked, "Unknown isolation level.");
        string key = command switch
        {
            RowLevelCommand.Delete => "write.delete.isolation-level",
            RowLevelCommand.Update => "write.update.isolation-level",
            _ => "write.merge.isolation-level",
        };
        if (!metadata.Properties.TryGetValue(key, out var value))
            return IsolationLevel.Serializable;
        if (string.Equals(value, "serializable", StringComparison.OrdinalIgnoreCase))
            return IsolationLevel.Serializable;
        if (string.Equals(value, "snapshot", StringComparison.OrdinalIgnoreCase))
            return IsolationLevel.Snapshot;
        throw new ArgumentException(
            $"The table's {key} is '{value}', which is not an isolation level: 'serializable' or 'snapshot'.",
            nameof(isolation));
    }

    internal static string Verb(RowLevelCommand command) => command switch
    {
        RowLevelCommand.Delete => "DELETE",
        RowLevelCommand.Update => "UPDATE",
        _ => "MERGE",
    };

    /// <summary>
    /// Whether the filter provably matches every row of every planned file, as Spark's
    /// <c>SparkTable.canDeleteUsingMetadata</c> asks: each file's partition proves it (Java's strict projection), or
    /// else its metrics do (<c>StrictMetricsEvaluator</c>). The files' delete files are not consulted.
    /// </summary>
    private static bool ProvesEveryRow(TableMetadata metadata, Predicate filter, ScanPlan plan)
    {
        var rows = new RowFilter(metadata, filter);
        return plan.Tasks.All(t => rows.AllRowsMatch(new TrackedFile(rows.Decode(t.File), t.SpecId, t.DataSequenceNumber)));
    }

    /// <summary>
    /// The plan's tasks, each with every delete file its snapshot applies to its data file and the residual true, so a
    /// read yields every live row. A filtered plan may leave off a delete file whose metrics rule the filter out, which
    /// is sound for a read of the matching rows but would bring that file's deleted rows back into a copy.
    /// </summary>
    internal static async Task<IReadOnlyList<(FileScanTask Task, Predicate Residual)>> WithEveryDeleteAsync(
        TableMetadata metadata, StorageResolver resolver, ScanPlan plan, CancellationToken cancellationToken)
    {
        if (plan.Snapshot is null || plan.Tasks.Count == 0)
            return [];
        var index = await new TableScan(metadata, resolver).UseSnapshot(plan.Snapshot.SnapshotId)
            .PlanDeletesAsync(cancellationToken).ConfigureAwait(false);
        return plan.Tasks.Select(t =>
        {
            var deletes = index?.For(new TrackedFile(t.File, t.SpecId, t.DataSequenceNumber))
                .Select(d => new ScanDeleteFile(d.File, d.SpecId, d.DataSequenceNumber)).ToList() ?? [];
            return (t with { Deletes = deletes, Residual = EngineeredWood.Expressions.Expressions.True }, t.Residual);
        }).ToList();
    }

    /// <summary>The positions of the task's live rows its residual is true for, reading only the columns it names.</summary>
    private static async Task<Matches> MatchAsync(
        IcebergTableReader reader, Schema planSchema, Predicate filter, (FileScanTask Task, Predicate Residual) task,
        CancellationToken cancellationToken)
    {
        var positions = new List<long>();
        long live = 0;
        if (task.Residual is FalsePredicate)
            return new Matches(task.Task, positions, live);

        var names = new HashSet<string>(StringComparer.Ordinal);
        References(filter, planSchema.AsStruct(), names);
        var schema = new Schema(
            planSchema.SchemaId, [.. planSchema.Fields.Where(f => names.Contains(f.Name)), MetadataColumns.RowPosition]);
        int position = schema.Fields.Count - 1;
        var residual = task.Residual is TruePredicate ? null : ResidualEvaluation.Create(task.Residual, schema.AsStruct());

        await foreach (var batch in reader.ReadAsync(task.Task, schema, cancellationToken).ConfigureAwait(false))
        {
            using (batch)
            {
                var rows = (Int64Array)batch.Column(position);
                live += batch.Length;
                if (residual is null)
                {
                    for (int i = 0; i < rows.Length; i++)
                        positions.Add(rows.GetValue(i)!.Value);
                    continue;
                }
                using var mask = Evaluator.EvaluatePredicate(residual.Predicate, residual.View(batch));
                foreach (int i in ArrowCompute.SelectedIndices(mask)) // a null matches no row, as in a WHERE
                    positions.Add(rows.GetValue(i)!.Value);
            }
        }
        return new Matches(task.Task, positions, live);
    }

    /// <summary>
    /// Writes the task's rows that the change keeps or makes: with <paramref name="copy"/> (copy-on-write) the rows it
    /// does not match, as read, and for an UPDATE its matched rows changed, with their row ids and a null sequence
    /// number. A copied row keeps its lineage as read.
    /// </summary>
    internal static async Task RewriteAsync(
        IcebergTableReader reader, Schema readSchema, Matches found, Assignments? update, bool copy,
        IcebergDataFileWriter writer, CancellationToken cancellationToken)
    {
        int positionColumn = readSchema.Fields.Count - 1;
        int next = 0;
        await foreach (var batch in reader.ReadAsync(found.Task, readSchema, cancellationToken).ConfigureAwait(false))
        {
            using (batch)
            {
                // Rows come in position order, as the first pass found them.
                var rows = (Int64Array)batch.Column(positionColumn);
                var matched = new List<int>();
                var other = new List<int>();
                for (int i = 0; i < rows.Length; i++)
                {
                    long at = rows.GetValue(i)!.Value;
                    while (next < found.Positions.Count && found.Positions[next] < at)
                        next++;
                    (next < found.Positions.Count && found.Positions[next] == at ? matched : other).Add(i);
                }

                if (copy && other.Count > 0)
                {
                    using var kept = Rows(batch, other);
                    using var written = WithoutPositions(kept);
                    await writer.WriteAsync(written, supplied: [], cancellationToken).ConfigureAwait(false);
                }
                if (update is not null && matched.Count > 0)
                {
                    using var changing = Rows(batch, matched);
                    using var changed = update.Apply(changing, positionColumn);
                    await writer.WriteAsync(changed, update.ColumnIds, cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    internal static RecordBatch Rows(RecordBatch batch, List<int> indices) =>
        ArrowCompute.Take(batch, batch.Schema, indices);

    /// <summary><paramref name="batch"/> without its last column, <c>_pos</c>, sharing the other columns' arrays.</summary>
    internal static RecordBatch WithoutPositions(RecordBatch batch)
    {
        int count = batch.ColumnCount - 1;
        var fields = batch.Schema.FieldsList.Take(count).ToList();
        var columns = Enumerable.Range(0, count).Select(i => Share(batch.Column(i))).ToList();
        return new RecordBatch(new Apache.Arrow.Schema(fields, metadata: null), columns, batch.Length);
    }

    /// <summary>
    /// A second array over <paramref name="array"/>'s data that keeps its buffers alive (reference-counted), so each
    /// batch holding it can dispose its own.
    /// </summary>
    internal static IArrowArray Share(IArrowArray array) => ArrowArrayFactory.BuildArray(array.Data.SliceShared(0, array.Length));

    /// <summary>
    /// Adds the top-level column names <paramref name="expression"/> refers to: a path's first part, and the top-level
    /// column holding a bound reference's field (planning checked it against <paramref name="schema"/>).
    /// </summary>
    private static void References(Expression expression, StructType schema, HashSet<string> names)
    {
        switch (expression)
        {
            case UnboundReference r:
                names.Add(r.NameParts[0]);
                break;
            case BoundReference b:
                names.Add(BoundReferences.Resolve(b, schema)[0].Field.Name);
                break;
            case FunctionCall f:
                foreach (var argument in f.Arguments)
                    References(argument, schema, names);
                break;
            case AndPredicate a:
                foreach (var child in a.Children)
                    References(child, schema, names);
                break;
            case OrPredicate o:
                foreach (var child in o.Children)
                    References(child, schema, names);
                break;
            case NotPredicate n:
                References(n.Child, schema, names);
                break;
            case ComparisonPredicate c:
                References(c.Left, schema, names);
                References(c.Right, schema, names);
                break;
            case UnaryPredicate u:
                References(u.Operand, schema, names);
                break;
            case SetPredicate s:
                References(s.Operand, schema, names);
                foreach (var value in s.Values)
                    References(value, schema, names);
                break;
        }
    }

    /// <summary>A data file's rows the filter matches: their positions, ascending, and how many live rows it has.</summary>
    internal sealed record Matches(FileScanTask Task, List<long> Positions, long LiveRows);

    /// <summary>The deletion-vector writer (v3) or the position-delete writer (v2).</summary>
    internal sealed class DeleteWriter(TableMetadata metadata, StorageResolver resolver, long? snapshotId)
    {
        private readonly IcebergDeletionVectorWriter? _dvs =
            metadata.FormatVersion >= 3 ? new IcebergDeletionVectorWriter(metadata, resolver, snapshotId) : null;
        private readonly IcebergPositionDeleteWriter? _files =
            metadata.FormatVersion >= 3 ? null : new IcebergPositionDeleteWriter(metadata, resolver, snapshotId);

        public void Delete(FileScanTask task, IEnumerable<long> positions)
        {
            if (_dvs is not null)
                _dvs.Delete(task, positions);
            else
                _files!.Delete(task, positions);
        }

        public ValueTask<DeleteWriteResult> CompleteAsync(CancellationToken cancellationToken) =>
            _dvs?.CompleteAsync(cancellationToken) ?? _files!.CompleteAsync(cancellationToken);
    }

    /// <summary>
    /// An UPDATE's assignments, checked against the table's schema: each names a top-level column, at most once, and
    /// its value's type can be stored in the column, as Spark's ANSI store assignment allows.
    /// </summary>
    internal sealed class Assignments
    {
        private readonly IReadOnlyList<(NestedField Column, Expression Value)> _assigned;
        private ResidualEvaluation? _view;
        private IReadOnlyList<(int Index, NestedField Column, Expression Value)>? _bound;

        /// <exception cref="ArgumentException">No assignment, an assignment of a column the schema does not have or of
        /// one column twice, or a value of a type the column cannot take.</exception>
        public Assignments(Schema tableSchema, IReadOnlyList<ColumnAssignment> assignments)
        {
            if (assignments.Count == 0)
                throw new ArgumentException("An UPDATE needs at least one assignment.", nameof(assignments));
            var assigned = new List<(NestedField, Expression)>(assignments.Count);
            var seen = new HashSet<int>();
            foreach (var assignment in assignments)
            {
                if (assignment is null)
                    throw new ArgumentException("An assignment is null.", nameof(assignments));
                var column = tableSchema.Fields.FirstOrDefault(f => string.Equals(f.Name, assignment.Column, StringComparison.Ordinal))
                    ?? throw new ArgumentException(
                        $"UPDATE assigns '{assignment.Column}', which is not a top-level column of the table (names " +
                        "are compared case-sensitively).", nameof(assignments));
                if (!seen.Add(column.Id))
                    throw new ArgumentException($"UPDATE assigns column '{column.Name}' more than once.", nameof(assignments));
                if (column.Type is NestedType)
                    StoreAssignment.CheckNested(tableSchema.AsStruct(), column, assignment.Value, "UPDATE");
                assigned.Add((column, assignment.Value));
            }
            _assigned = assigned;
            ColumnIds = seen;

            // The values' types are checked over no rows, so a mistyped assignment is refused even when nothing
            // matches, as Spark refuses it when it analyzes the statement.
            Bind(tableSchema);
            using var empty = Empty(tableSchema);
            using var checkedEmpty = Apply(empty, positionColumn: -1);
        }

        /// <summary>The ids of the columns assigned; a changed row's others are copied.</summary>
        public IReadOnlyCollection<int> ColumnIds { get; }

        /// <summary>Resolves the values against <paramref name="readSchema"/>, the rows they are computed over.</summary>
        public void Bind(Schema readSchema)
        {
            _view = ResidualEvaluation.Create(EngineeredWood.Expressions.Expressions.True, readSchema.AsStruct());
            _bound = _assigned.Select(a =>
            {
                int index = -1;
                for (int i = 0; i < readSchema.Fields.Count; i++)
                {
                    if (readSchema.Fields[i].Id == a.Column.Id)
                        index = i;
                }
                Expression value;
                try
                {
                    value = _view.Value(a.Value);
                }
                catch (UnboundReferenceException e)
                {
                    throw new ArgumentException(
                        $"UPDATE's value for '{a.Column.Name}', {a.Value}, names '{e.Name}', which is not a column of " +
                        "the table.", "assignments", e);
                }
                catch (ArgumentException e)
                {
                    // A bound reference whose name is not its field's.
                    throw new ArgumentException(
                        $"UPDATE's value for '{a.Column.Name}', {a.Value}, is refused: {e.Message}", "assignments", e);
                }
                return (index, a.Column, value);
            }).ToList();
        }

        /// <summary>
        /// <paramref name="rows"/> (read as the bound schema) with the assignments applied, its <c>_pos</c> column (at
        /// <paramref name="positionColumn"/>, if any) dropped and its <c>_last_updated_sequence_number</c> null.
        /// </summary>
        public RecordBatch Apply(RecordBatch rows, int positionColumn)
        {
            var view = _view!.View(rows);
            var columns = new IArrowArray[rows.ColumnCount];
            for (int i = 0; i < rows.ColumnCount; i++)
                columns[i] = rows.Schema.GetFieldByIndex(i) is var f && FieldId(f) == MetadataColumns.LastUpdatedSequenceNumberId
                    ? ArrowCompute.MakeNullArray(f.DataType, rows.Length)
                    : Share(rows.Column(i));
            try
            {
                foreach (var (index, column, value) in _bound!)
                {
                    // A bare reference evaluates to the view's own array, over the rows' buffers: it is shared, not
                    // taken over. Anything else is a new array, this method's to keep or dispose.
                    var computed = Evaluator.EvaluateExpression(value, view);
                    bool owned = value is not (UnboundReference or BoundReference);
                    IArrowArray stored;
                    try
                    {
                        stored = StoreAssignment.Store(computed, column, rows.Schema.GetFieldByIndex(index).DataType, "UPDATE");
                    }
                    catch
                    {
                        if (owned)
                            computed.Dispose();
                        throw;
                    }
                    if (ReferenceEquals(stored, computed))
                        stored = owned ? computed : Share(computed);
                    else if (owned)
                        computed.Dispose();
                    columns[index].Dispose();
                    columns[index] = stored;
                }
            }
            catch
            {
                foreach (var column in columns)
                    column.Dispose();
                throw;
            }

            var fields = new List<Field>(rows.ColumnCount);
            var kept = new List<IArrowArray>(rows.ColumnCount);
            for (int i = 0; i < rows.ColumnCount; i++)
            {
                if (i == positionColumn)
                {
                    columns[i].Dispose();
                    continue;
                }
                var field = rows.Schema.GetFieldByIndex(i);
                fields.Add(new Field(field.Name, columns[i].Data.DataType, field.IsNullable, field.Metadata));
                kept.Add(columns[i]);
            }
            return new RecordBatch(new Apache.Arrow.Schema(fields, metadata: null), kept, rows.Length);
        }

        private static int? FieldId(Field field) =>
            field.Metadata is { } m && m.TryGetValue(IcebergArrowSchema.FieldIdKey, out var id)
                ? int.Parse(id, System.Globalization.CultureInfo.InvariantCulture)
                : null;

        private static RecordBatch Empty(Schema schema)
        {
            var arrow = IcebergArrowSchema.ToArrowSchema(schema);
            var columns = arrow.FieldsList.Select(f => ArrowCompute.MakeNullArray(f.DataType, 0)).ToList();
            return new RecordBatch(arrow, columns, 0);
        }

    }
}
