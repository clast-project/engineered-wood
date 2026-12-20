// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.Encodings;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Arrow;
using EngineeredWood.Expressions.Arrow.Spark;
using EngineeredWood.Iceberg.Deletes;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.IO;
using EngineeredWood.Parquet;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// Reads the rows of a planned Iceberg scan (<see cref="TableScan.PlanFilesAsync"/>) as Arrow batches of the scan's
/// schema.
/// </summary>
/// <remarks>
/// <para>Each data file's columns are matched to the schema by field id, so renamed, reordered, dropped and re-added
/// columns read as the schema says, at any depth. A field a file does not hold reads as its identity-partition value,
/// its column under the table's name mapping (for files written without field ids), its <c>initial-default</c>, or
/// null, in that order. A column written before its type was promoted (int to long, float to double, a decimal's
/// precision, date to timestamp or timestamp_ns) reads at the promoted type, as does an identity-partition value. The
/// rows' Arrow types are <see cref="IcebergArrowSchema"/>'s.</para>
/// <para>A task's rows are those its <see cref="FileScanTask.Residual"/> keeps: the residual is evaluated on each
/// batch as Spark evaluates the same filter (a literal compared with a column of another type is cast as Spark casts
/// it), and a row for which it is false or null is left out.</para>
/// <para>A task's deletion vector (v3) or position-delete files (v2) remove the rows they name; row groups and runs of
/// rows deleted whole are not read. The vector's blob is read at the offset and size its entry gives, so one stored in a
/// Delta Lake <c>.bin</c> file reads as one stored in Puffin does. A position-delete file deletes the rows of the task's
/// file whose <c>file_path</c> is the file's location as its manifest entry spells it, whether the delete file is scoped
/// to that one file or to its partition; only Parquet position-delete files are read.</para>
/// <para>A task's equality-delete files remove the rows whose values of a delete file's <c>equality_ids</c> fields
/// equal one of its rows, as Iceberg Java compares them: a null equals a null, a NaN equals a NaN, and <c>-0.0</c> is
/// not <c>0.0</c>. The equality fields are read even when the schema to read leaves them out. Only Parquet
/// equality-delete files with field ids, on top-level primitive fields, are read. A reader keeps the equality-delete
/// rows it has read, so that a delete file shared by many data files (a partition-scoped one) is read once rather than
/// once per task, however many tasks read at once: up to 256 MiB of them, the least recently used let go first, for as
/// long as the reader is kept.</para>
/// <para>The schema to read may add <see cref="MetadataColumns"/> (<c>_file</c>, <c>_pos</c>, <c>_spec_id</c>,
/// <c>_partition</c>, and v3's row lineage <c>_row_id</c> and <c>_last_updated_sequence_number</c>), which are filled
/// as that class says; <c>_pos</c> counts every row of the file, deleted ones included. <c>_partition</c>'s type must
/// be <see cref="MetadataColumns.Partition"/>'s for the reader's table, or a struct of some of its fields. Other
/// reserved field ids, such as <c>_deleted</c>'s, are refused.</para>
/// <para>A variant column reads as <see cref="IcebergArrowSchema"/> says, a shredded one reassembled.</para>
/// <para>Avro and ORC data files are read as Iceberg Java writes them (<see cref="AvroDataFile"/>,
/// <see cref="OrcDataFile"/>), matched by field id or name mapping as Parquet files are. Neither has a row index: each
/// is decoded from its start, and the rows a delete removes are dropped before any value is converted to its Iceberg
/// type. Their equality deletes are applied to the rows read rather than pushed into the read. A variant column reads
/// from either (never shredded there).</para>
/// </remarks>
public sealed class IcebergTableReader
{
    private static readonly ParquetReadOptions ReadOptions = new()
    {
        // One Arrow decimal type per Iceberg decimal, whatever physical type the writer stored it in.
        DecimalOutput = DecimalOutputKind.Decimal128,
        // A VARIANT group reads as Arrow's variant extension, its shredding reassembled; without the registry it
        // would read as the bare struct of the file.
        ExtensionRegistry = VariantRegistry(),
    };

    private static ExtensionTypeRegistry VariantRegistry()
    {
        var registry = new ExtensionTypeRegistry();
        registry.Register(VariantExtensionDefinition.Instance);
        return registry;
    }

    // Spark's comparison rules: the planner's literal conversions follow them, and the corpus's answers are Spark's.
    private static readonly ArrowRowEvaluator Evaluator = new(new SparkFunctionRegistry());

    private readonly TableMetadata _metadata;
    private readonly StorageResolver _resolver;
    private readonly NameMapping? _nameMapping;
    private StructType? _partitionType;

    /// <summary>Creates a reader of <paramref name="metadata"/>'s data files, reached through <paramref name="resolver"/>.</summary>
    /// <param name="metadata">The table's metadata: its partition specs and its name mapping.</param>
    /// <param name="resolver">Resolves the data files' absolute locations, as the planner's resolver does.</param>
    /// <exception cref="InvalidDataException">The table's <c>schema.name-mapping.default</c> is not a name mapping.</exception>
    public IcebergTableReader(TableMetadata metadata, StorageResolver resolver)
    {
        _metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
        _nameMapping = NameMapping.FromProperties(metadata.Properties);
    }

    /// <summary>The rows of every task of <paramref name="plan"/>, as batches of the plan's schema, task by task.</summary>
    public IAsyncEnumerable<RecordBatch> ReadAsync(ScanPlan plan, CancellationToken cancellationToken = default) =>
        ReadAsync(plan, plan?.Schema!, cancellationToken);

    /// <summary>The rows of every task of <paramref name="plan"/>, as batches of <paramref name="schema"/>, task by task.</summary>
    /// <param name="plan">The plan.</param>
    /// <param name="schema">
    /// The schema to read the rows as: the plan's, or a projection of it that keeps every column the tasks' residuals
    /// name, with or without <see cref="MetadataColumns"/>.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async IAsyncEnumerable<RecordBatch> ReadAsync(
        ScanPlan plan, Schema schema, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (plan is null)
            throw new ArgumentNullException(nameof(plan));
        if (schema is null)
            throw new ArgumentNullException(nameof(schema));
        _metadata.ThrowIfDataInaccessible(plan.Snapshot);
        foreach (var task in plan.Tasks)
        {
            await foreach (var batch in ReadAsync(task, schema, cancellationToken).ConfigureAwait(false))
                yield return batch;
        }
    }

    /// <summary>The rows of one task's data file, as batches of <paramref name="schema"/>.</summary>
    /// <param name="task">The task.</param>
    /// <param name="schema">
    /// The schema to read the rows as: the plan's, or a projection of it that keeps every column the task's residual
    /// names, with or without <see cref="MetadataColumns"/>.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="NotSupportedException">The task needs what this reader does not do yet; see the remarks.</exception>
    /// <exception cref="UnsupportedTableFeatureException">
    /// The table's format version is not supported, or the table or the data file is encrypted.
    /// </exception>
    /// <exception cref="InvalidDataException">The data file cannot be read as the schema says.</exception>
    /// <exception cref="ArgumentException">
    /// The task's residual names a column <paramref name="schema"/> does not have, or a metadata column of
    /// <paramref name="schema"/> has another type than its own.
    /// </exception>
    public async IAsyncEnumerable<RecordBatch> ReadAsync(
        FileScanTask task, Schema schema, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (task is null)
            throw new ArgumentNullException(nameof(task));
        if (schema is null)
            throw new ArgumentNullException(nameof(schema));
        // The planner refuses these already; a task built by hand must be refused as well, not read as plaintext.
        _metadata.ThrowIfDataInaccessible(snapshot: null);
        if (task.File.KeyMetadata is not null)
            throw new UnsupportedTableFeatureException(
                $"Data file '{task.File.FilePath}' is encrypted (it has key metadata); table encryption is not supported, " +
                "so it cannot be read.");
        if (task.Deletes.FirstOrDefault(d => d.File.Content is not (FileContent.PositionDeletes or FileContent.EqualityDeletes))
            is { } notDeletes)
            throw new InvalidDataException(
                $"{task.File.FilePath} has {notDeletes.File.FilePath} as a delete file, but it holds {notDeletes.File.Content}.");
        var positionDeletes = task.Deletes.Where(d => d.File.Content == FileContent.PositionDeletes).Select(d => d.File).ToList();
        var equalityDeletes = task.Deletes.Where(d => d.File.Content == FileContent.EqualityDeletes).Select(d => d.File).ToList();
        var dvs = positionDeletes.Where(DeletionVectors.IsDeletionVector).ToList();
        if (dvs.Count > 1)
            throw new InvalidDataException(
                $"{task.File.FilePath} has {dvs.Count} deletion vectors; a data file has at most one.");
        if (dvs.Count == 1 && positionDeletes.Count > 1)
            throw new InvalidDataException(
                $"{task.File.FilePath} has a deletion vector and {positionDeletes.Count - 1} other position-delete " +
                "file(s); a data file's deletion vector replaces its position-delete files.");
        if (task.File.FileFormat is not (FileFormat.Parquet or FileFormat.Avro or FileFormat.Orc))
            throw new NotSupportedException(
                $"{task.File.FilePath} is {task.File.FileFormat}; only Parquet, Avro and ORC data files are read.");
        // A planned task's clock words were read when its scan was planned, once for every task of the plan (#1117).
        // A task built by hand may still hold some: read them once for the task here, rather than once per batch, as
        // the row evaluator would fold them.
        var taskResidual = SparkClockWords.Resolve(task.Residual, OperationClock.Now);
        ResidualEvaluation? residual = null;
        if (taskResidual is FalsePredicate)
            yield break;
        if (taskResidual is not TruePredicate)
        {
            ThrowIfUnresolved(taskResidual, schema, task);
            residual = ResidualEvaluation.Create(taskResidual, schema.AsStruct());
        }

        RoaringPositionBitmap? deleted = null;
        if (dvs.Count == 1)
            deleted = await DeletionVectors.ReadAsync(dvs[0], task.File.FilePath, _resolver, cancellationToken)
                .ConfigureAwait(false);
        else if (positionDeletes.Count > 0)
            deleted = await PositionDeletes.ReadAsync(positionDeletes, task.File.FilePath, _resolver, cancellationToken)
                .ConfigureAwait(false);
        if (deleted is { Count: 0 })
            deleted = null;

        EqualityDeletes? equality = null;
        if (equalityDeletes.Count > 0)
        {
            equality = await EqualityDeletes.ReadAsync(
                    equalityDeletes, task.File.FilePath, id => EqualityField(id, schema), _resolver, EqualityDeleteCache,
                    cancellationToken, TypedEqualityDeletes)
                .ConfigureAwait(false);
        }
        // Only a Parquet read takes a row filter.
        bool pushDown = equality is not null && PushesEqualityDeletes && task.File.FileFormat == FileFormat.Parquet;

        // Applied after the read, the equality deletes need their fields the schema to read lacks: those are read too,
        // and dropped once the deleted rows are. Pushed down, the row filter reads them itself.
        var readFields = schema.Fields;
        if (equality is not null && !pushDown)
            readFields = [.. schema.Fields, .. equality.Fields.Where(f => !schema.Fields.Any(s => s.Id == f.Id))];
        var filter = new TaskRowFilter(pushDown ? null : equality, readFields, schema.Fields.Count, residual);
        var metadataColumns = TaskMetadataColumns.Create(task, readFields, PartitionType);

        var resolved = _resolver.Resolve(task.File.FilePath);
        var file = await resolved.FileSystem.OpenReadAsync(resolved.Path, cancellationToken).ConfigureAwait(false);
        if (task.File.FileFormat != FileFormat.Parquet)
        {
            IRowDataFile rowFile = task.File.FileFormat == FileFormat.Avro
                ? await AvroDataFile.OpenAsync(file, task.File.FilePath, cancellationToken).ConfigureAwait(false)
                : await OrcDataFile.OpenAsync(file, task.File.FilePath, cancellationToken).ConfigureAwait(false);
            await using (rowFile.ConfigureAwait(false))
            {
                var rowProjection = new FileProjection(
                    metadataColumns?.FileFields ?? readFields, IdentityConstants(task), DataFileSchema.Of(rowFile.Schema), _nameMapping);
                await foreach (var batch in ReadRowsAsync(rowFile, rowProjection, metadataColumns, filter, deleted, cancellationToken)
                    .ConfigureAwait(false))
                    yield return batch;
            }
            yield break;
        }
        using var reader = new ParquetFileReader(file, ownsFile: true, ReadOptions);
        var fileSchema = await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false);
        var constants = IdentityConstants(task);
        var projection = new FileProjection(metadataColumns?.FileFields ?? readFields, constants, fileSchema, _nameMapping);

        EngineeredWood.Parquet.RowFilter? rowFilter = null;
        if (pushDown)
        {
            rowFilter = EqualityRowFilter(equality!, constants, fileSchema, _nameMapping, out bool deletesEveryRow);
            if (deletesEveryRow)
                yield break;
        }

        if (projection.ReadColumns.Count == 0 && rowFilter is null)
        {
            // Nothing to decode: every row is constants, defaults and nulls. The footer still says how many rows.
            var metadata = await reader.ReadMetadataAsync(cancellationToken).ConfigureAwait(false);
            var empty = new Apache.Arrow.Schema([], metadata: null);
            long firstRow = 0;
            foreach (var rowGroup in metadata.RowGroups)
            {
                int count = checked((int)rowGroup.NumRows);
                int rows = LiveRows(deleted, firstRow, count);
                if (rows > 0)
                {
                    using var positions = deleted is not null && rows < count && metadataColumns is { NeedsPositions: true }
                        ? LivePositions(deleted, firstRow, count, rows)
                        : null;
                    var batch = Assemble(metadataColumns, projection.Project(new RecordBatch(empty, [], rows)), firstRow, positions);
                    if (filter.Apply(batch) is { } kept)
                        yield return kept;
                }
                firstRow += count;
            }
            yield break;
        }

        var columns = ColumnSelection.ByNames(projection.ReadColumns);
        if (deleted is null && rowFilter is null)
        {
            long firstRow = 0;
            await foreach (var batch in reader.ReadAllAsync(columns, cancellationToken).ConfigureAwait(false))
            {
                int rows = batch.Length;
                if (filter.Apply(Assemble(metadataColumns, projection.Project(batch), firstRow, positions: null)) is { } kept)
                    yield return kept;
                firstRow += rows;
            }
            yield break;
        }

        // Deleted rows are dropped as the file is decoded; row groups and runs of rows deleted whole are not read. The
        // equality deletes, pushed down, are asked about the rows left, inside each row group's read.
        // The positions of rows left with gaps between them are listed only for a metadata column that needs them: the
        // list costs a long per row, built for every batch (#1187).
        var scan = new ParquetScan
        {
            Selection = columns, ExcludedRows = deleted, RowFilter = rowFilter,
            ExplicitPositions = metadataColumns is { NeedsPositions: true },
        };
        await foreach (var selected in reader.ReadSelectedAsync(scan, cancellationToken).ConfigureAwait(false))
        {
            RecordBatch? kept;
            using (selected.Positions.Explicit)
            {
                var positions = selected.Positions;
                kept = filter.Apply(Assemble(metadataColumns, projection.Project(selected.Batch), positions.FirstRow, positions.Explicit));
            }
            if (kept is not null)
                yield return kept;
        }
    }

    /// <summary>
    /// The rows of a data file read row by row from its start (Avro, ORC): each batch decoded whole, the deleted rows
    /// then dropped before the batch is conformed to its Iceberg types and projected, so a value of a deleted row is
    /// never converted or checked.
    /// </summary>
    private static async IAsyncEnumerable<RecordBatch> ReadRowsAsync(
        IRowDataFile file, FileProjection projection, TaskMetadataColumns? metadataColumns, TaskRowFilter filter,
        RoaringPositionBitmap? deleted, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        long firstRow = 0;
        await foreach (var batch in file.ReadAsync(projection.ReadColumns, cancellationToken).ConfigureAwait(false))
        {
            int count = batch.Length;
            int live = LiveRows(deleted, firstRow, count);
            if (live == 0)
            {
                batch.Dispose();
                firstRow += count;
                continue;
            }

            RecordBatch rows = batch;
            Int64Array? positions = null;
            if (live < count)
            {
                positions = LivePositions(deleted!, firstRow, count, live);
                using (batch)
                {
                    rows = batch.ColumnCount == 0
                        ? new RecordBatch(batch.Schema, [], live)
                        : ArrowCompute.Take(batch, batch.Schema, Indices(positions, firstRow));
                }
            }

            RecordBatch? kept;
            using (positions)
                kept = filter.Apply(Assemble(metadataColumns, projection.Project(file.Conform(rows)), firstRow, positions));
            if (kept is not null)
                yield return kept;
            firstRow += count;
        }

        static int[] Indices(Int64Array positions, long firstRow)
        {
            var indices = new int[positions.Length];
            for (int i = 0; i < indices.Length; i++)
                indices[i] = (int)(positions.GetValue(i)!.Value - firstRow);
            return indices;
        }
    }

    /// <summary>
    /// <paramref name="projected"/> with the task's metadata columns, if any, its rows being those of the file from
    /// <paramref name="firstRow"/> on, or at <paramref name="positions"/> when given. Takes over <paramref name="projected"/>.
    /// </summary>
    private static RecordBatch Assemble(
        TaskMetadataColumns? metadataColumns, RecordBatch projected, long firstRow, Int64Array? positions)
    {
        if (metadataColumns is null)
            return projected;
        try
        {
            return metadataColumns.Assemble(projected, firstRow, positions);
        }
        catch
        {
            projected.Dispose();
            throw;
        }
    }

    /// <summary>The positions of the <paramref name="live"/> rows of <paramref name="rowCount"/> from <paramref name="firstRow"/> on that are not deleted.</summary>
    private static Int64Array LivePositions(RoaringPositionBitmap deleted, long firstRow, int rowCount, int live)
    {
        var builder = new Int64ArrayWriter(live);
        for (long position = firstRow; position < firstRow + rowCount; position++)
        {
            if (!deleted.Contains(position))
                builder.Append(position);
        }
        return builder.Build();
    }

    /// <summary>The table's <c>_partition</c> type, built once.</summary>
    private StructType PartitionType() => _partitionType ??= (StructType)MetadataColumns.Partition(_metadata).Type;

    /// <summary>How many of the <paramref name="rowCount"/> rows from <paramref name="firstRow"/> on are not deleted.</summary>
    private static int LiveRows(RoaringPositionBitmap? deleted, long firstRow, int rowCount)
    {
        if (deleted is null || rowCount == 0)
            return rowCount;
        if (deleted.ContainsRange(firstRow, rowCount))
            return 0;
        int live = rowCount;
        long end = firstRow + rowCount;
        for (long position = firstRow; deleted.TryGetNext(position, out long next) && next < end; position = next + 1)
            live--;
        return live;
    }

    /// <summary>
    /// Whether a task's equality deletes go into the Parquet read's row filter (#1057 part 1), rather than being applied
    /// to the batches it returns. On by default; off for the A/B benchmark and as the tests' oracle.
    /// </summary>
    internal bool PushesEqualityDeletes { get; set; } = true;

    /// <summary>
    /// The equality-delete rows this reader has read, kept for the other tasks whose data files share a delete file
    /// (#1057 part 4): a partition-scoped delete file is read and hashed once per reader, not once per data file. At most
    /// <see cref="Data.EqualityDeleteCache.DefaultMaxBytes"/> are kept; null reads every task's delete files afresh (the
    /// benchmark's baseline).
    /// </summary>
    internal EqualityDeleteCache? EqualityDeleteCache { get; set; } = new();

    /// <summary>
    /// Whether an equality-delete group of one field is held as a typed set, probed off the column's buffers (#1057 part
    /// 3), rather than as byte keys. On by default; off as the tests' oracle.
    /// </summary>
    internal bool TypedEqualityDeletes { get; set; } = true;

    /// <summary>
    /// The row filter that keeps the rows of a data file no equality-delete group matches: one predicate per group,
    /// over the file's columns holding the group's fields. A predicate is asked about the file's own values (its own
    /// column names and types), and projects them as <see cref="FileProjection"/> does, matching by field id or name
    /// mapping and promoting types, before probing, so it matches as the rows read do. A field the file does not
    /// hold, or an identity-partition field, has one value for every row of the file: a group of only such fields is
    /// answered here, once, and either deletes every row (<paramref name="deletesEveryRow"/>) or none. Null when no
    /// group is left to ask about the rows.
    /// </summary>
    /// <remarks>
    /// Membership cannot raise, so pushing it down cannot surface an error a later filter would have spared, as
    /// Delta's residual could (doc/row-level-filtering.md §30). A group of one column is value-wise: its answer depends on
    /// the row's value alone, so the reader may answer it from the column's dictionary.
    /// </remarks>
    private static EngineeredWood.Parquet.RowFilter? EqualityRowFilter(
        EqualityDeletes equality, IReadOnlyDictionary<int, PartitionValue> constants,
        EngineeredWood.Parquet.Schema.SchemaDescriptor fileSchema, NameMapping? mapping, out bool deletesEveryRow)
    {
        deletesEveryRow = false;
        var predicates = new List<RowPredicate>();
        for (int group = 0; group < equality.GroupCount; group++)
        {
            var groupFields = equality.GroupFields(group);
            var projection = new FileProjection(groupFields, constants, fileSchema, mapping);
            if (projection.ReadColumns.Count == 0)
            {
                // Every row holds the same values of this group's fields: answer one row for the file.
                using var constantRow = projection.Project(new RecordBatch(new Apache.Arrow.Schema([], metadata: null), [], 1));
                using var keeps = equality.Keeps(group, Columns(constantRow), 1);
                if (keeps.GetValue(0) != true)
                {
                    deletesEveryRow = true;
                    return null;
                }
                continue;
            }

            int g = group;
            var columns = projection.ReadColumns;
            predicates.Add(new RowPredicate(columns, batch =>
            {
                // The batch's fields carry the file's field ids, as every read's do (ArrowSchemaConverter).
                using var projected = projection.ProjectBorrowed(batch);
                return equality.Keeps(g, Columns(projected), projected.Length);
            })
            {
                ValueWise = columns.Count == 1,
            });
        }
        return predicates.Count == 0 ? null : new EngineeredWood.Parquet.RowFilter(predicates);

        static IArrowArray[] Columns(RecordBatch batch) => Enumerable.Range(0, batch.ColumnCount).Select(batch.Column).ToArray();
    }

    /// <summary>
    /// The top-level field with id <paramref name="id"/> an equality-delete file matches rows on: the schema to read's,
    /// or else the table's current schema's, or else the newest other schema's (by schema id: the metadata's list of
    /// schemas need not be in order), as Iceberg Java takes a field the read does not project from the table's schema.
    /// </summary>
    /// <exception cref="NotSupportedException">The field is nested in a struct.</exception>
    private NestedField? EqualityField(int id, Schema schema)
    {
        var schemas = new List<Schema> { schema };
        schemas.AddRange(_metadata.Schemas.Where(s => s.SchemaId == _metadata.CurrentSchemaId));
        schemas.AddRange(_metadata.Schemas.OrderByDescending(s => s.SchemaId));
        if (schemas.SelectMany(s => s.Fields).FirstOrDefault(f => f.Id == id) is { } field)
            return field;
        if (schemas.Select(s => PartitionTypes.FindField(s.Fields, id)).FirstOrDefault(f => f is not null) is { } nested)
            throw new NotSupportedException(
                $"Equality field '{nested.Name}' (id {id}) is nested in a struct; deleting by a nested field is not supported.");
        return null;
    }

    /// <summary>
    /// Takes the rows of one data file as projected (the schema to read's fields, then the equality fields it lacks) to
    /// the rows the task yields: those no equality delete matches and the residual keeps, as the schema to read.
    /// </summary>
    private sealed class TaskRowFilter
    {
        private readonly EqualityDeletes? _equality;
        private readonly Dictionary<int, int> _columns = new();
        private readonly int _keep;
        private readonly ResidualEvaluation? _residual;

        public TaskRowFilter(EqualityDeletes? equality, IReadOnlyList<NestedField> readFields, int keep, ResidualEvaluation? residual)
        {
            _equality = equality;
            for (int i = 0; i < readFields.Count; i++)
                _columns[readFields[i].Id] = i;
            _keep = keep;
            _residual = residual;
        }

        /// <summary>
        /// The rows of <paramref name="batch"/> to yield, or null when there are none. Takes ownership of
        /// <paramref name="batch"/>: it is returned as it is when every row and column is kept, and disposed otherwise.
        /// </summary>
        public RecordBatch? Apply(RecordBatch batch)
        {
            if (_equality is not null)
            {
                int[] live;
                try
                {
                    live = _equality.Kept(batch, id => _columns[id]);
                }
                catch
                {
                    batch.Dispose();
                    throw;
                }
                if (Take(batch, live) is not { } taken)
                    return null;
                batch = taken.ColumnCount > _keep ? Drop(taken, _keep) : taken;
            }
            if (_residual is null)
                return batch;
            int[] kept;
            try
            {
                using var mask = Evaluator.EvaluatePredicate(_residual.Predicate, _residual.View(batch));
                kept = ArrowCompute.SelectedIndices(mask); // a null keeps no row, as in a WHERE
            }
            catch
            {
                batch.Dispose();
                throw;
            }
            return Take(batch, kept);
        }

        /// <summary>The rows <paramref name="kept"/> of <paramref name="batch"/>, which is taken over.</summary>
        private static RecordBatch? Take(RecordBatch batch, int[] kept)
        {
            if (kept.Length == batch.Length)
                return batch;
            using (batch)
                return kept.Length == 0 ? null : ArrowCompute.Take(batch, batch.Schema, kept);
        }

        /// <summary><paramref name="batch"/>'s first <paramref name="count"/> columns; the others are disposed.</summary>
        private static RecordBatch Drop(RecordBatch batch, int count)
        {
            var fields = batch.Schema.FieldsList.Take(count).ToList();
            var columns = Enumerable.Range(0, count).Select(batch.Column).ToList();
            for (int i = count; i < batch.ColumnCount; i++)
                batch.Column(i).Dispose();
            return new RecordBatch(new Apache.Arrow.Schema(fields, metadata: null), columns, batch.Length);
        }
    }

    /// <summary>
    /// Refuses a residual naming a path or field id <paramref name="schema"/> does not have: the planner bound it to the plan's
    /// schema, and a projection of that schema may have dropped a column the residual needs.
    /// </summary>
    private static void ThrowIfUnresolved(Predicate residual, Schema schema, FileScanTask task)
    {
        var top = schema.AsStruct();
        try
        {
            new ExpressionBinder(path => ResidualEvaluation.Field(path, top) is { } field
                ? new BoundReference(field.Id, string.Join(".", path))
                : null).Bind(residual);
            BoundReferences.Check(residual, top);
        }
        catch (UnboundReferenceException e)
        {
            throw new ArgumentException(
                $"{task.File.FilePath}'s residual {residual} names '{e.Name}', which the schema to read does not have; " +
                "read with a schema that keeps the residual's columns.",
                nameof(schema),
                e);
        }
    }

    /// <summary>
    /// The values every row of the task's file holds, by source field id: its identity partition values under the
    /// spec it was written with, nulls included.
    /// </summary>
    private Dictionary<int, PartitionValue> IdentityConstants(FileScanTask task)
    {
        var constants = new Dictionary<int, PartitionValue>();
        var spec = _metadata.PartitionSpecs.FirstOrDefault(s => s.SpecId == task.SpecId)
            ?? throw new InvalidDataException($"{task.File.FilePath} names partition spec {task.SpecId}, which the table does not have.");
        if (task.File.Partition is not { } partition)
            return constants;

        foreach (var field in spec.Fields)
        {
            // A v3 spec may spell a single source as "source-ids": [id]; SourceId is then that id.
            if (field.Transform is not IdentityTransform || field.SourceIds is { Count: > 1 })
                continue;
            foreach (var value in partition.Values)
            {
                if (value.FieldId == field.FieldId)
                    constants[field.SourceId] = value;
            }
        }
        return constants;
    }
}
