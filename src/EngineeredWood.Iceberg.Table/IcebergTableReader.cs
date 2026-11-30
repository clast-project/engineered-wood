// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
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
/// <para>Not supported yet, and refused rather than read wrongly: a task with delete files, a task whose residual is
/// not <c>true</c> (its rows would have to be filtered), a variant column, and data files other than Parquet.</para>
/// </remarks>
public sealed class IcebergTableReader
{
    private static readonly ParquetReadOptions ReadOptions = new()
    {
        // One Arrow decimal type per Iceberg decimal, whatever physical type the writer stored it in.
        DecimalOutput = DecimalOutputKind.Decimal128,
    };

    private readonly TableMetadata _metadata;
    private readonly StorageResolver _resolver;
    private readonly NameMapping? _nameMapping;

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
    public async IAsyncEnumerable<RecordBatch> ReadAsync(
        ScanPlan plan, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (plan is null)
            throw new ArgumentNullException(nameof(plan));
        _metadata.ThrowIfDataInaccessible(plan.Snapshot);
        foreach (var task in plan.Tasks)
        {
            await foreach (var batch in ReadAsync(task, plan.Schema, cancellationToken).ConfigureAwait(false))
                yield return batch;
        }
    }

    /// <summary>The rows of one task's data file, as batches of <paramref name="schema"/>.</summary>
    /// <param name="task">The task.</param>
    /// <param name="schema">The schema to read the rows as: the plan's, or a projection of it.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="NotSupportedException">The task needs what this reader does not do yet; see the remarks.</exception>
    /// <exception cref="UnsupportedTableFeatureException">
    /// The table's format version is not supported, or the table or the data file is encrypted.
    /// </exception>
    /// <exception cref="InvalidDataException">The data file cannot be read as the schema says.</exception>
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
        if (task.Deletes.Count > 0)
            throw new NotSupportedException(
                $"{task.File.FilePath} has {task.Deletes.Count} delete file(s); applying deletes is not supported yet.");
        if (task.Residual is not TruePredicate)
            throw new NotSupportedException(
                $"{task.File.FilePath} has residual {task.Residual}; filtering rows is not supported yet.");
        if (task.File.FileFormat != FileFormat.Parquet)
            throw new NotSupportedException($"{task.File.FilePath} is {task.File.FileFormat}; only Parquet data files are read.");

        var resolved = _resolver.Resolve(task.File.FilePath);
        var file = await resolved.FileSystem.OpenReadAsync(resolved.Path, cancellationToken).ConfigureAwait(false);
        using var reader = new ParquetFileReader(file, ownsFile: true, ReadOptions);
        var projection = new FileProjection(
            schema.Fields,
            IdentityConstants(task),
            await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false),
            _nameMapping);

        if (projection.ReadColumns.Count == 0)
        {
            // Nothing to decode: every row is constants, defaults and nulls. The footer still says how many rows.
            var metadata = await reader.ReadMetadataAsync(cancellationToken).ConfigureAwait(false);
            var empty = new Apache.Arrow.Schema([], metadata: null);
            foreach (var rowGroup in metadata.RowGroups)
            {
                if (rowGroup.NumRows > 0)
                    yield return projection.Project(new RecordBatch(empty, [], checked((int)rowGroup.NumRows)));
            }
            yield break;
        }

        await foreach (var batch in reader.ReadAllAsync(ColumnSelection.ByNames(projection.ReadColumns), cancellationToken)
            .ConfigureAwait(false))
        {
            yield return projection.Project(batch);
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
