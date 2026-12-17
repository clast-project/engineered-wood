// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// #1208: <see cref="ScanBatchMarker"/> measures a batch the one before it shares memory with by the buffers it holds
/// that the batches before it in their run do not: a slice's own metadata columns, a copy's every buffer.
/// </summary>
public class ScanBatchMarkerTests
{
    private static RecordBatch Decoded(int rows)
    {
        var ids = new Int64Array.Builder();
        var names = new StringArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            ids.Append(i);
            if (i % 3 == 0) names.AppendNull(); else names.Append("name " + i);
        }

        var schema = new Apache.Arrow.Schema(
            [new Field("id", Int64Type.Default, false), new Field("name", StringType.Default, true)], null);
        return new RecordBatch(schema, [ids.Build(), names.Build()], rows);
    }

    // A slice of the batch, with a metadata column of its own appended, as a scan's metadata columns are.
    private static RecordBatch SliceWithMetadata(RecordBatch batch, int start, int length, out long metadataBytes)
    {
        var slice = RowRuns.Slice(batch, start, length);
        var positions = new Int64Array.Builder();
        for (int i = 0; i < length; i++)
            positions.Append(start + i);
        var metadata = positions.Build();
        metadataBytes = ArrowSizes.EstimatedBytes(new RecordBatch(
            new Apache.Arrow.Schema([new Field("p", Int64Type.Default, false)], null), [metadata], length));
        var fields = slice.Schema.FieldsList.Append(new Field("p", Int64Type.Default, false)).ToList();
        return new RecordBatch(
            new Apache.Arrow.Schema(fields, null), [.. Enumerable.Range(0, slice.ColumnCount).Select(slice.Column), metadata],
            length);
    }

    [Fact]
    public void ASliceAfterTheFirst_IsMeasuredByItsOwnBuffers()
    {
        using var decoded = Decoded(100);
        var marker = new ScanBatchMarker(measure: true);

        var first = marker.Next(SliceWithMetadata(decoded, 0, 30, out _), sharesWithNext: true);
        var second = marker.Next(SliceWithMetadata(decoded, 31, 40, out long secondOwn), sharesWithNext: true);
        var last = marker.Next(SliceWithMetadata(decoded, 72, 28, out long lastOwn), sharesWithNext: false);

        Assert.Equal(0, first.OwnBytes); // measured whole by the scan's sizeOf
        Assert.Equal(secondOwn, second.OwnBytes);
        Assert.Equal(lastOwn, last.OwnBytes);
        Assert.True(secondOwn > 0);
        Assert.Equal((true, true, false), (first.SharesWithNext, second.SharesWithNext, last.SharesWithNext));

        // The run ended: the next batch shares nothing with it, and a copy after a run is measured whole.
        using var other = Decoded(10);
        var alone = marker.Next(other, sharesWithNext: true);
        using var copy = RowRuns.Gather(Decoded(10), [0, 1, 2]);
        var copied = marker.Next(copy, sharesWithNext: false);
        Assert.Equal(0, alone.OwnBytes);
        Assert.Equal(ArrowSizes.EstimatedBytes(copy), copied.OwnBytes);
    }

    [Fact]
    public void WithoutABudget_NothingIsMeasured()
    {
        using var decoded = Decoded(100);
        var marker = new ScanBatchMarker(measure: false);
        marker.Next(RowRuns.Slice(decoded, 0, 10), sharesWithNext: true);
        var second = marker.Next(SliceWithMetadata(decoded, 20, 10, out _), sharesWithNext: false);
        Assert.Equal(0, second.OwnBytes);
        Assert.False(second.SharesWithNext);
    }
}
