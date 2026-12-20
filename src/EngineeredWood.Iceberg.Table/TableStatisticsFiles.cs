// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Clast.Sketches.Theta;
using EngineeredWood.IO;
using EngineeredWood.Iceberg.Puffin;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// Reads the column NDV sketches of a table-statistics (Puffin) file, as <see cref="ComputeTableStatistics"/> and
/// Spark's <c>compute_table_stats</c> write them.
/// </summary>
public static class TableStatisticsFiles
{
    /// <summary>
    /// The theta sketches of the statistics file registered for snapshot <paramref name="snapshotId"/> (the current one
    /// when null), in the file's order: none when no file is registered for it or the table has no snapshot.
    /// </summary>
    /// <param name="metadata">The table's metadata.</param>
    /// <param name="resolver">Resolves the file's location.</param>
    /// <param name="snapshotId">The snapshot; the current one when null.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>Only <c>apache-datasketches-theta-v1</c> blobs of one field are read; other blobs are skipped.</remarks>
    /// <exception cref="ArgumentException">The table has no snapshot <paramref name="snapshotId"/>.</exception>
    /// <exception cref="InvalidDataException">The file is not a Puffin file, or a blob is not a theta sketch.</exception>
    public static async Task<IReadOnlyList<ColumnThetaSketch>> ReadAsync(
        TableMetadata metadata, StorageResolver resolver, long? snapshotId = null,
        CancellationToken cancellationToken = default)
    {
        if (metadata is null) throw new ArgumentNullException(nameof(metadata));
        if (resolver is null) throw new ArgumentNullException(nameof(resolver));
        long id;
        if (snapshotId is { } requested)
        {
            if (!metadata.Snapshots.Any(s => s.SnapshotId == requested))
                throw new ArgumentException($"Cannot find snapshot with ID {requested}", nameof(snapshotId));
            id = requested;
        }
        else if (metadata.CurrentSnapshotId is { } current and not -1)
        {
            id = current;
        }
        else
        {
            return [];
        }

        if (metadata.Statistics?.FirstOrDefault(f => f.SnapshotId == id) is not { } file)
            return [];
        return await ReadFileAsync(new LocationFileSystem(resolver), file.StatisticsPath, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>The theta sketches of the statistics file at <paramref name="path"/>.</summary>
    internal static async Task<IReadOnlyList<ColumnThetaSketch>> ReadFileAsync(
        ITableFileSystem fs, string path, CancellationToken cancellationToken)
    {
        var file = await fs.OpenReadAsync(path, cancellationToken).ConfigureAwait(false);
        await using var reader = new PuffinReader(file);
        var footer = await reader.ReadFileMetadataAsync(cancellationToken).ConfigureAwait(false);
        var sketches = new List<ColumnThetaSketch>();
        foreach (var blob in footer.Blobs)
        {
            if (blob.Type != ComputeTableStatistics.ThetaBlobType || blob.Fields.Count != 1)
                continue;
            byte[] data = await reader.ReadBlobAsync(blob, cancellationToken).ConfigureAwait(false);
            CompactThetaSketch sketch;
            try
            {
                sketch = CompactThetaSketch.Deserialize(data);
            }
            catch (InvalidDataException e)
            {
                throw new InvalidDataException(
                    $"The {blob.Type} blob of field {blob.Fields[0]} in '{path}' is not a compact theta sketch: {e.Message}", e);
            }
            long ndv = blob.Properties.TryGetValue(ComputeTableStatistics.NdvProperty, out var text)
                && long.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var parsed)
                ? parsed
                : (long)sketch.Estimate;
            sketches.Add(new ColumnThetaSketch(blob.Fields[0], ndv, sketch, blob));
        }
        return sketches;
    }
}

/// <summary>One column's theta sketch in a table-statistics file.</summary>
/// <param name="FieldId">The column's field id.</param>
/// <param name="Ndv">The number of distinct values the blob's <c>ndv</c> property records, or, without one, the
/// sketch's estimate truncated.</param>
/// <param name="Sketch">The sketch, to merge with others or to bound the estimate
/// (<see cref="Clast.Sketches.Theta.ThetaSketch.GetLowerBound"/>).</param>
/// <param name="Blob">The blob as the file's footer describes it.</param>
public sealed record ColumnThetaSketch(int FieldId, long Ndv, CompactThetaSketch Sketch, PuffinBlob Blob);
