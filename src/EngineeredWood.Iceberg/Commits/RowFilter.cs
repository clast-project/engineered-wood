// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>A row filter evaluated against the files a commit reads, as Iceberg Java's commit path evaluates one: the
/// filter projected onto each file's partition spec, then the file's column metrics. It answers two questions:</para>
/// <list type="bullet">
///   <item><see cref="MayMatch(TrackedFile)"/>: whether a row of the file may match (Java's inclusive projection and
///   <c>InclusiveMetricsEvaluator</c>), for conflict checks;</item>
///   <item><see cref="AllRowsMatch"/>: whether every row provably matches (the partition residual and Java's
///   <c>StrictMetricsEvaluator</c>), for deleting by filter, which removes a file only then.</item>
/// </list>
/// <para>An equality delete's metrics count for its key columns only (see <see cref="TableScan"/>): it deletes every
/// row with one of its keys, whatever its other columns hold. Java uses them all, which is unsound.</para>
/// </summary>
internal sealed class RowFilter
{
    private readonly ScanSchema _schema;
    private readonly Predicate _bound;
    private readonly PartitionFilter? _partitions;
    private readonly IReadOnlyDictionary<int, PrimitiveType> _columnTypes;

    /// <summary>Binds <paramref name="filter"/> to <paramref name="table"/>'s current schema.</summary>
    /// <exception cref="UnboundReferenceException">The filter names a column the schema does not have.</exception>
    public RowFilter(TableMetadata table, Predicate filter)
    {
        var schema = table.Schemas.FirstOrDefault(s => s.SchemaId == table.CurrentSchemaId)
            ?? throw new InvalidDataException(
                $"Table {table.TableUuid}'s current-schema-id {table.CurrentSchemaId} names no schema in its metadata.");
        Filter = filter;
        _schema = new ScanSchema(schema);
        _bound = _schema.Bind(filter);
        _columnTypes = ManifestValues.BoundColumnTypes(schema);
        PartitionSpec? Spec(int id) => table.PartitionSpecs.FirstOrDefault(s => s.SpecId == id);
        _partitions = filter is TruePredicate ? null : new PartitionFilter(schema, filter, _bound, _schema.Bind, Spec);
    }

    /// <summary>The filter as the caller wrote it.</summary>
    public Predicate Filter { get; }

    /// <summary>The schema the filter is bound to, which file bounds are decoded against.</summary>
    public Schema Schema => _schema.Schema;

    /// <summary>False when no file a manifest lists can hold a matching row, from its partition summaries.</summary>
    public bool MayMatch(ManifestListEntry manifest) => _partitions?.MayMatch(manifest) != false;

    /// <summary>False when no row of <paramref name="file"/> can match.</summary>
    public bool MayMatch(TrackedFile file)
    {
        if (_bound is TruePredicate)
            return true;
        if (_partitions?.MayMatch(file) == false)
            return false;
        return StatisticsEvaluator.Evaluate(_bound, Metrics(file.File), _schema.Accessor) != FilterResult.AlwaysFalse;
    }

    /// <summary>
    /// True when every row of <paramref name="file"/> matches, as its partition and metrics prove: the filter's
    /// residual for the file's partition is true, or its metrics prove the residual true for every row.
    /// </summary>
    public bool AllRowsMatch(TrackedFile file)
    {
        var residual = _partitions?.Residual(file) ?? Filter;
        return residual switch
        {
            TruePredicate => true,
            FalsePredicate => false,
            // The proof reads unbound references (column paths), which the accessor resolves against the schema.
            _ => StatisticsEvaluator.ProvesEveryRowTrue(residual, Metrics(file.File), _schema.Accessor),
        };
    }

    /// <summary><paramref name="file"/> with its bounds decoded against the filter's schema, which
    /// <see cref="MayMatch(TrackedFile)"/> and <see cref="AllRowsMatch"/> read.</summary>
    public DataFile Decode(DataFile file) => ManifestValues.WithDecodedBounds(file, _columnTypes);

    private static DataFile Metrics(DataFile file) =>
        file.Content == FileContent.Data ? file : TableScan.DeleteMetrics(file);

    public override string ToString() => Filter.ToString() ?? "";
}
