// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Reflection;
using EngineeredWood.IO;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Puffin;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// <para>Computes the number of distinct values (NDV) of a snapshot's columns as theta sketches, writes them to a
/// Puffin statistics file and registers it in the table's metadata, as Iceberg Java 1.12's <c>ComputeTableStats</c>
/// action (Spark's <c>compute_table_stats</c> procedure) does. Read them back with <see cref="TableStatisticsFiles"/>.</para>
/// <para>As in Java:</para>
/// <list type="bullet">
/// <item>The columns are the top-level primitive columns of the snapshot's schema, or those <see cref="Columns"/>
/// names (a nested one by its dotted name through structs). The snapshot's live rows are read, every delete
/// applied.</item>
/// <item>Each column gets one <c>apache-datasketches-theta-v1</c> blob, stored zstd-compressed, holding the compact
/// theta sketch of its non-null values (see <see cref="ThetaSketchColumn"/> for the bytes each value is fed as, which
/// are Spark's), with the snapshot's id and sequence number and an <c>ndv</c> property: the sketch's estimate,
/// truncated. An exact sketch (fewer than 4096 distinct values) is the same bytes Spark writes, but for four unused
/// bytes (the sampling probability) datasketches-java 6 sets and readers ignore.</item>
/// <item>The file is named <c>&lt;snapshot id&gt;-&lt;uuid&gt;.stats</c>, in <c>write.metadata.path</c> when the table
/// sets it, else in the table's <c>metadata</c> directory, and replaces any statistics file the snapshot had (which is
/// not deleted).</item>
/// <item>A table with no snapshot gets no file and no commit.</item>
/// </list>
/// <para>Beyond Java, the registration is retried when another commit wins the race, and refused with
/// <see cref="CommitValidationException"/> if the snapshot was expired meanwhile (over a REST catalog that check is
/// the client's, as for <see cref="ComputePartitionStatistics"/>), or if the table was dropped and re-created since the
/// statistics were computed. When the registration is known not to have happened (it failed before or between catalog
/// commit calls, a cancellation included, or the catalog refused it), the file written for it is deleted; after a
/// failure whose outcome is unknown, it stays. Java can read no table with a <c>time</c> column, nor sketch a <c>timestamp_ns</c> one; here they
/// are sketched by their spec serialization. <c>variant</c>, <c>geometry</c> and <c>geography</c> columns are not
/// sketched: left out of the default columns, and refused when named.</para>
/// </summary>
/// <example>
/// <code>
/// var result = await new ComputeTableStatistics(resolver).Columns("id", "name").ExecuteAsync(catalog, id);
/// var ndvs = await TableStatisticsFiles.ReadAsync(result.Table.Metadata, resolver);
/// </code>
/// </example>
public sealed class ComputeTableStatistics
{
    /// <summary>The blob type of a theta sketch.</summary>
    public const string ThetaBlobType = "apache-datasketches-theta-v1";

    /// <summary>The blob property holding a theta sketch's estimate.</summary>
    public const string NdvProperty = "ndv";

    private readonly StorageResolver _resolver;
    private long? _snapshotId;
    private IReadOnlyList<string>? _columns;

    /// <summary>Creates an action that reads the table's files and writes its statistics file through
    /// <paramref name="resolver"/>.</summary>
    public ComputeTableStatistics(StorageResolver resolver)
    {
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
    }

    /// <summary>Computes the statistics of snapshot <paramref name="snapshotId"/> instead of the current one.</summary>
    public ComputeTableStatistics Snapshot(long snapshotId)
    {
        _snapshotId = snapshotId;
        return this;
    }

    /// <summary>
    /// Sketches only <paramref name="columns"/>, in the order given (a repeated name counts once): primitive columns of
    /// the snapshot's schema, by name as written (case-sensitively), a nested one by its dotted name through structs.
    /// </summary>
    /// <exception cref="ArgumentException">No columns are given.</exception>
    public ComputeTableStatistics Columns(params string[] columns)
    {
        if (columns is null || columns.Length == 0)
            throw new ArgumentException("Columns cannot be null/empty", nameof(columns));
        if (columns.Any(c => c is null))
            throw new ArgumentException("Columns cannot contain null", nameof(columns));
        _columns = columns.Distinct(StringComparer.Ordinal).ToList();
        return this;
    }

    /// <summary>Computes, writes and registers the statistics of the table's snapshot.</summary>
    /// <param name="catalog">The catalog holding the table.</param>
    /// <param name="identifier">The table.</param>
    /// <param name="retry">Retry limits for the registration; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="ArgumentException">The table has no snapshot the <see cref="Snapshot"/> id names; a column
    /// is not in the snapshot's schema or is not primitive; or there is no column to sketch.</exception>
    /// <exception cref="NotSupportedException">A named column is a <c>geometry</c> or <c>geography</c>, or lies inside
    /// a list or map.</exception>
    /// <exception cref="CommitValidationException">The snapshot was expired before the file could be registered.</exception>
    public async Task<ComputeTableStatisticsResult> ExecuteAsync(
        ICatalog catalog, TableIdentifier identifier, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        if (catalog is null) throw new ArgumentNullException(nameof(catalog));
        var table = await catalog.LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        return await ExecuteAsync(
            table,
            (update, progress) => CatalogCommitExtensions.CommitWithRetryCoreAsync(
                identifier, token => catalog.LoadTableAsync(identifier, token), catalog.CommitTableAsync,
                update, retry, cancellationToken, progress),
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Computes, writes and registers the statistics of the table at <paramref name="location"/>, as the
    /// catalog overload does.</summary>
    public async Task<ComputeTableStatisticsResult> ExecuteAsync(
        FileSystemTables tables, string location, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        if (tables is null) throw new ArgumentNullException(nameof(tables));
        var table = await tables.LoadTableAsync(location, cancellationToken).ConfigureAwait(false);
        return await ExecuteAsync(
            table,
            (update, progress) => tables.CommitWithProgressAsync(location, update, retry, cancellationToken, progress),
            cancellationToken).ConfigureAwait(false);
    }

    private async Task<ComputeTableStatisticsResult> ExecuteAsync(
        Table table,
        Func<Func<TableMetadata, CancellationToken, ValueTask<TableMetadata>>, CommitProgress, Task<Table>> commit,
        CancellationToken cancellationToken)
    {
        var metadata = table.Metadata;
        if (_snapshotId is null && metadata.CurrentSnapshotId is null or -1)
            return new ComputeTableStatisticsResult(table, null);

        long snapshotId = _snapshotId ?? metadata.CurrentSnapshotId!.Value;
        var snapshot = metadata.Snapshots.FirstOrDefault(s => s.SnapshotId == snapshotId)
            ?? throw new ArgumentException(
                string.Format(CultureInfo.InvariantCulture, "Snapshot not found: {0}", snapshotId));

        var plan = await new TableScan(metadata, _resolver).UseSnapshot(snapshotId).PlanFilesAsync(cancellationToken)
            .ConfigureAwait(false);
        var columns = Resolve(plan.Schema, _columns);
        var projection = new Schema(plan.Schema.SchemaId, Project(plan.Schema.Fields, columns));
        var sketches = columns.Select(c => new ThetaSketchColumn(c.Field, Path(projection.Fields, c.Ids))).ToList();

        var reader = new IcebergTableReader(metadata, _resolver);
        foreach (var task in plan.Tasks)
        {
            await foreach (var batch in reader.ReadAsync(task, projection, cancellationToken).ConfigureAwait(false))
            {
                using (batch)
                {
                    foreach (var sketch in sketches)
                        sketch.Add(batch);
                }
            }
            foreach (var sketch in sketches)
                sketch.EndTask();
        }

        var fs = new LocationFileSystem(_resolver);
        string path = MetadataFileLocations.Directory(metadata) + "/" + string.Format(
            CultureInfo.InvariantCulture, "{0}-{1}.stats", snapshotId, Guid.NewGuid());
        StatisticsFile file;
        var output = await fs.CreateAsync(path, overwrite: false, cancellationToken).ConfigureAwait(false);
        await using (var puffin = new PuffinWriter(output))
        {
            foreach (var sketch in sketches)
            {
                var result = sketch.Result();
                await puffin.WriteBlobAsync(
                    ThetaBlobType,
                    [sketch.Field.Id],
                    result.ToByteArray(),
                    PuffinCompressionCodec.Zstd,
                    new Dictionary<string, string>
                    {
                        [NdvProperty] = ((long)result.Estimate).ToString(CultureInfo.InvariantCulture),
                    },
                    snapshotId,
                    snapshot.SequenceNumber,
                    cancellationToken).ConfigureAwait(false);
            }
            var footer = await puffin.CompleteAsync(
                new Dictionary<string, string> { ["created-by"] = CreatedBy }, cancellationToken).ConfigureAwait(false);
            file = new StatisticsFile(
                snapshotId,
                path,
                output.Position,
                footer.FooterSize,
                footer.Blobs.Select(b => new BlobMetadata(
                    b.Type, b.SnapshotId, b.SequenceNumber, b.Fields, b.Properties.Count > 0 ? b.Properties : null))
                    .ToList());
        }

        Table committed;
        var progress = new CommitProgress();
        try
        {
            committed = await commit((current, _) =>
            {
                // The retry loop guards against a re-created table only from its own first load, which comes after the
                // computation: check against the table the statistics were computed from.
                if (current.TableUuid != metadata.TableUuid)
                    throw new CommitValidationException(string.Format(
                        CultureInfo.InvariantCulture,
                        "Cannot register statistics computed for table {0}: the table is now {1} (it was dropped and re-created)",
                        metadata.TableUuid, current.TableUuid));
                if (!current.Snapshots.Any(s => s.SnapshotId == snapshotId))
                    throw new CommitValidationException(string.Format(
                        CultureInfo.InvariantCulture,
                        "Cannot register statistics for snapshot {0}: the snapshot no longer exists", snapshotId));
                return new ValueTask<TableMetadata>(new UpdateStatistics(current).Set(file).Apply());
            }, progress).ConfigureAwait(false);
        }
        catch (Exception e) when (progress.LeavesNothingCommitted(e))
        {
            // Nothing references the file: the registration failed outside a catalog commit call (preparing, reloading,
            // waiting to retry, a cancellation then), or the catalog refused it, or the table is gone. After anything
            // else from inside a call (CommitStateUnknownException, a cancellation or I/O error while the request was
            // out) it may be registered, so it stays.
            try
            {
                await fs.DeleteAsync(path, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Best effort: orphan-file removal finds it later.
            }
            throw;
        }
        return new ComputeTableStatisticsResult(committed, file);
    }

    /// <summary>A column to sketch: its field, and the ids of the fields on its path from the top level.</summary>
    private sealed record Column(NestedField Field, IReadOnlyList<int> Ids);

    /// <summary>The columns to sketch, as Java's <c>validateColumns</c> checks them.</summary>
    private static List<Column> Resolve(Schema schema, IReadOnlyList<string>? names)
    {
        List<Column> columns;
        if (names is null)
        {
            // Java takes every top-level primitive column; those this cannot sketch (geometry, geography) are left out.
            columns = schema.Fields
                .Where(f => ThetaSketchColumn.IsSupported(f.Type))
                .Select(f => new Column(f, [f.Id]))
                .ToList();
            if (columns.Count == 0)
                throw new ArgumentException("No columns found to compute stats");
            return columns;
        }

        columns = new List<Column>(names.Count);
        foreach (string name in names)
        {
            var column = Find(schema.Fields, name, [])
                ?? throw new ArgumentException($"Can't find column {name} in {SchemaText(schema)}");
            var type = column.Field.Type;
            if (type is not PrimitiveType || type is VariantType)
                throw new ArgumentException($"Can't compute stats on non-primitive type column: {name} ({type})");
            if (!ThetaSketchColumn.IsSupported(type))
                throw new NotSupportedException($"Can't compute stats on column {name}: {type} values are not sketched");
            columns.Add(column);
        }
        return columns;
    }

    /// <summary>
    /// The field <paramref name="name"/> names, through structs: an exact name at a level before any path through one
    /// of its fields, so a top-level <c>a.b</c> is found whatever the schema order. A name found only inside a list or
    /// map is refused, as Spark cannot resolve one.
    /// </summary>
    private static Column? Find(IReadOnlyList<NestedField> fields, string name, List<int> ids)
    {
        foreach (var field in fields)
        {
            if (name == field.Name)
                return new Column(field, [.. ids, field.Id]);
        }

        NestedField? collection = null;
        foreach (var field in fields)
        {
            if (!name.StartsWith(field.Name + ".", StringComparison.Ordinal))
                continue;
            switch (field.Type)
            {
                case StructType st:
                    if (Find(st.Fields, name.Substring(field.Name.Length + 1), [.. ids, field.Id]) is { } found)
                        return found;
                    break;
                case ListType or MapType:
                    collection ??= field;
                    break;
            }
        }
        if (collection is not null)
            throw new NotSupportedException(
                $"Can't compute stats on column {name}: it is inside {collection.Name}, a {(collection.Type is ListType ? "list" : "map")}");
        return null;
    }

    private static string SchemaText(Schema schema) =>
        "table {" + string.Join(", ", schema.Fields.Select(f => $"{f.Id}: {f.Name}: {(f.IsRequired ? "required" : "optional")} {f.Type}")) + "}";

    /// <summary><paramref name="fields"/> pruned to the columns' paths.</summary>
    private static List<NestedField> Project(IReadOnlyList<NestedField> fields, IReadOnlyList<Column> columns)
    {
        var wanted = new HashSet<int>(columns.Select(c => c.Field.Id));
        var onPath = new HashSet<int>(columns.SelectMany(c => c.Ids));
        return Prune(fields);

        List<NestedField> Prune(IReadOnlyList<NestedField> level)
        {
            var kept = new List<NestedField>();
            foreach (var field in level)
            {
                if (wanted.Contains(field.Id))
                    kept.Add(field);
                else if (onPath.Contains(field.Id) && field.Type is StructType st)
                    kept.Add(field with { Type = new StructType(Prune(st.Fields)) });
            }
            return kept;
        }
    }

    /// <summary>The indexes of the fields <paramref name="ids"/> names, level by level, in the projection.</summary>
    private static List<int> Path(IReadOnlyList<NestedField> fields, IReadOnlyList<int> ids)
    {
        var path = new List<int>(ids.Count);
        var level = fields;
        foreach (int id in ids)
        {
            int index = level.ToList().FindIndex(f => f.Id == id);
            path.Add(index);
            if (level[index].Type is StructType st)
                level = st.Fields;
        }
        return path;
    }

    private static readonly string CreatedBy = Version();

    private static string Version()
    {
        var assembly = typeof(ComputeTableStatistics).Assembly;
        string version = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
            ?? assembly.GetName().Version?.ToString()
            ?? "0.0.0";
        int plus = version.IndexOf('+');
        return "EngineeredWood " + (plus < 0 ? version : version.Substring(0, plus));
    }
}

/// <summary>What <see cref="ComputeTableStatistics"/> did.</summary>
/// <param name="Table">The table after the registration; as loaded when nothing was registered.</param>
/// <param name="StatisticsFile">The statistics file registered, or null when the table has no snapshot.</param>
public sealed record ComputeTableStatisticsResult(Table Table, StatisticsFile? StatisticsFile);
