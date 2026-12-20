// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// <para>Computes a snapshot's partition statistics, writes them to a partition-statistics file and registers it in
/// the table's metadata, as Iceberg Java 1.12's <c>ComputePartitionStats</c> action (Spark's
/// <c>compute_partition_stats</c> procedure) does. Read them back with <see cref="PartitionStatisticsFiles"/>.</para>
/// <para>As in Java:</para>
/// <list type="bullet">
/// <item>The statistics are computed <b>incrementally</b> from the file of the snapshot's nearest ancestor (itself
/// included) that has one, reading only the manifests added since; in full when no ancestor has one, or its file
/// cannot be read. When the snapshot itself has a file, that file is returned and nothing is written.
/// <see cref="FullCompute"/> always computes in full instead (see <see cref="PartitionStatisticsComputer"/> for how the
/// two can differ).</item>
/// <item>The file is written in the format <c>write.format.default</c> names: Parquet (the default) or Avro; any other is
/// refused, once a file is to be written. It is named <c>partition-stats-&lt;snapshot id&gt;-&lt;uuid&gt;</c>, in
/// <c>write.metadata.path</c> when the table sets it, else in the table's <c>metadata</c> directory, as manifests are
/// placed (Java's metastore rule; <see cref="FileSystemCatalog"/> and <see cref="FileSystemTables"/> refuse the
/// property, as Java's Hadoop catalog does).</item>
/// <item>An unpartitioned table is refused. A table with no snapshot, or whose snapshot has no file to count, gets no
/// file and no commit.</item>
/// </list>
/// <para>Beyond Java, the registration is retried when another commit wins the race (statistics belong to their
/// snapshot, so a newer commit does not make them wrong), and refused with <see cref="CommitValidationException"/> if
/// the snapshot was expired meanwhile. Over a REST catalog that check is the client's: the server is sent the update
/// with no requirement that the snapshot exist, since none can say so, so an expiry landing between the two can leave
/// the file registered for a snapshot the table no longer has. A table dropped and re-created since the statistics
/// were computed is refused too. When the registration is known not to have happened (it failed before or between
/// catalog commit calls, a cancellation included, or the catalog refused it), the file written for it is deleted; after
/// a failure whose outcome is unknown, it stays. Java commits
/// once and leaves the file. A file the new one replaces (with <see cref="FullCompute"/>) is not deleted.</para>
/// </summary>
/// <example>
/// <code>
/// var result = await new ComputePartitionStatistics(resolver).ExecuteAsync(catalog, id);
/// var rows = await PartitionStatisticsFiles.ReadAsync(result.Table.Metadata, resolver);
/// </code>
/// </example>
public sealed class ComputePartitionStatistics
{
    private readonly StorageResolver _resolver;
    private long? _snapshotId;
    private bool _full;

    /// <summary>Creates an action that reads the table's manifests and writes its file through <paramref name="resolver"/>.</summary>
    public ComputePartitionStatistics(StorageResolver resolver)
    {
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
    }

    /// <summary>Computes the statistics of snapshot <paramref name="snapshotId"/> instead of the current one.</summary>
    public ComputePartitionStatistics Snapshot(long snapshotId)
    {
        _snapshotId = snapshotId;
        return this;
    }

    /// <summary>
    /// Computes from all the snapshot's manifests, never from an ancestor's file, and replaces any file the snapshot
    /// has. Unlike an incremental compute, the rows then hold no partition whose files are all gone from the
    /// snapshot's manifests.
    /// </summary>
    public ComputePartitionStatistics FullCompute(bool full = true)
    {
        _full = full;
        return this;
    }

    /// <summary>Computes, writes and registers the statistics of the table's snapshot.</summary>
    /// <param name="catalog">The catalog holding the table.</param>
    /// <param name="identifier">The table.</param>
    /// <param name="retry">Retry limits for the registration; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="ArgumentException">The table has no snapshot the <see cref="Snapshot"/> id names, or
    /// <c>write.format.default</c> names no format.</exception>
    /// <exception cref="InvalidOperationException">The table is not partitioned.</exception>
    /// <exception cref="NotSupportedException"><c>write.format.default</c> is a format other than Parquet or Avro, or
    /// a partition spec has a field of an unknown transform.</exception>
    /// <exception cref="CommitValidationException">The snapshot was expired before the file could be registered.</exception>
    public async Task<ComputePartitionStatisticsResult> ExecuteAsync(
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
    public async Task<ComputePartitionStatisticsResult> ExecuteAsync(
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

    private async Task<ComputePartitionStatisticsResult> ExecuteAsync(
        Table table,
        Func<Func<TableMetadata, CancellationToken, ValueTask<TableMetadata>>, CommitProgress, Task<Table>> commit,
        CancellationToken cancellationToken)
    {
        var metadata = table.Metadata;
        // As Spark's action: no snapshot, nothing to compute.
        if (_snapshotId is null && metadata.CurrentSnapshotId is null or -1)
            return new ComputePartitionStatisticsResult(table, null, PartitionStatisticsComputation.None);

        var partitionType = PartitionStatisticsSchema.PartitionType(metadata);
        long snapshotId = _snapshotId ?? metadata.CurrentSnapshotId!.Value;
        var snapshot = metadata.Snapshots.FirstOrDefault(s => s.SnapshotId == snapshotId)
            ?? throw new ArgumentException(
                string.Format(CultureInfo.InvariantCulture, "Snapshot not found: {0}", snapshotId));
        var schema = PartitionStatisticsSchema.For(partitionType, metadata.FormatVersion);
        var fs = new LocationFileSystem(_resolver);
        var computer = new PartitionStatisticsComputer(fs, metadata, partitionType);

        List<PartitionStatistics>? rows = null;
        var how = PartitionStatisticsComputation.Full;
        if (!_full && PartitionStatisticsComputer.LatestStatisticsFile(metadata, snapshotId) is { } latest)
        {
            if (latest.SnapshotId == snapshotId)
                return new ComputePartitionStatisticsResult(table, latest, PartitionStatisticsComputation.Existing);
            List<PartitionStatistics>? baseRows = null;
            try
            {
                baseRows = await PartitionStatisticsFiles.ReadFileAsync(fs, latest.StatisticsPath, schema, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                // As Java: a base file that cannot be read means a full compute.
            }
            if (baseRows is not null)
            {
                rows = await computer.ComputeIncrementalAsync(snapshot, latest.SnapshotId, baseRows, cancellationToken)
                    .ConfigureAwait(false);
                how = PartitionStatisticsComputation.Incremental;
            }
        }
        rows ??= await computer.ComputeFullAsync(snapshot, cancellationToken).ConfigureAwait(false);
        if (rows.Count == 0)
            return new ComputePartitionStatisticsResult(table, null, how);

        // As Java, the format is read only once a file is to be written: a snapshot's own file, or no rows, needs none.
        var format = WriteFormat(metadata);
        string path = MetadataFileLocations.Directory(metadata) + "/" + string.Format(
            CultureInfo.InvariantCulture, "partition-stats-{0}-{1}.{2}",
            snapshotId, Guid.NewGuid(), format == FileFormat.Avro ? "avro" : "parquet");
        long size = await PartitionStatisticsFiles.WriteFileAsync(fs, path, format, schema, rows, cancellationToken)
            .ConfigureAwait(false);
        var file = new PartitionStatisticsFile(snapshotId, path, size);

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
                        "Cannot register partition statistics computed for table {0}: the table is now {1} (it was dropped and re-created)",
                        metadata.TableUuid, current.TableUuid));
                if (!current.Snapshots.Any(s => s.SnapshotId == snapshotId))
                    throw new CommitValidationException(string.Format(
                        CultureInfo.InvariantCulture,
                        "Cannot register partition statistics for snapshot {0}: the snapshot no longer exists", snapshotId));
                return new ValueTask<TableMetadata>(new UpdatePartitionStatistics(current).Set(file).Apply());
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
        return new ComputePartitionStatisticsResult(committed, file, how);
    }


    /// <summary>The format of <c>write.format.default</c>, as Java's <c>FileFormat.fromString</c> reads it and its
    /// <c>InternalData</c> writes it: Parquet or Avro.</summary>
    private static FileFormat WriteFormat(TableMetadata metadata)
    {
        string name = metadata.Properties.TryGetValue("write.format.default", out var value) ? value : "parquet";
        return name.ToUpperInvariant() switch
        {
            "PARQUET" => FileFormat.Parquet,
            "AVRO" => FileFormat.Avro,
            "ORC" or "PUFFIN" or "METADATA" => throw new NotSupportedException(
                $"Cannot write using unregistered internal data format: {name.ToUpperInvariant()}"),
            _ => throw new ArgumentException($"No enum constant org.apache.iceberg.FileFormat.{name.ToUpperInvariant()}"),
        };
    }
}

/// <summary>How <see cref="ComputePartitionStatistics"/> came by its file.</summary>
public enum PartitionStatisticsComputation
{
    /// <summary>The table has no snapshot: nothing was computed.</summary>
    None,

    /// <summary>The snapshot already had a file, which was returned as it is.</summary>
    Existing,

    /// <summary>From an ancestor's file and the manifests added since.</summary>
    Incremental,

    /// <summary>From all the snapshot's manifests.</summary>
    Full,
}

/// <summary>What <see cref="ComputePartitionStatistics"/> did.</summary>
/// <param name="Table">The table after the registration; as loaded when nothing was registered.</param>
/// <param name="StatisticsFile">The snapshot's partition-statistics file, or null when there was nothing to count.</param>
/// <param name="Computation">How the file came about.</param>
public sealed record ComputePartitionStatisticsResult(
    Table Table, PartitionStatisticsFile? StatisticsFile, PartitionStatisticsComputation Computation);
