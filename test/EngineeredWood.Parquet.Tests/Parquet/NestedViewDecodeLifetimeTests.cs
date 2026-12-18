// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// #1211 review: a nested row group's decode lives exactly as long as its views. Once the last view is handed on, the
/// reader holds none of it, so a step that lets the last view's buffers go (a gather) frees the decode then, not when
/// the read is next asked for a batch: a scan whose queue is full may not ask for a while, and no item it holds is
/// charged for the decode.
/// </summary>
[Collection(NativeMemoryCollection.Name)]
public class NestedViewDecodeLifetimeTests : IDisposable
{
    private const int Rows = 1_000;
    private const int ViewRows = 300;

    private readonly string _dir = Directory.CreateDirectory(
        Path.Combine(Path.GetTempPath(), "ew-view-lifetime-" + Guid.NewGuid().ToString("N"))).FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, true); } catch { }
    }

    [Fact]
    public async Task TheLastViewHandedOn_IsAllThatHoldsTheDecode()
    {
        string path = await WriteFileAsync();
        using var reader = new ParquetFileReader(new LocalRandomAccessFile(path), ownsFile: true, new ParquetReadOptions
        {
            BatchSize = ViewRows,
        });
        var plan = new ParquetFileReader.RowGroupPlan(0, 0, null, null);

        long atLastView = -1;
        int views = 0;
        long before = NativeMemoryTracker.LiveBytes;
        await foreach (var positioned in reader.ReadPlannedAsync(
                           plan, ColumnSelection.FromNames(["id", "tags"]), CancellationToken.None))
        {
            views++;
            bool last = !positioned.SharesBuffersWithNext;
            positioned.Batch.Dispose();
            if (last)
                atLastView = NativeMemoryTracker.LiveBytes; // the read has not been asked for another batch
        }

        long after = NativeMemoryTracker.LiveBytes;
        Assert.Equal(4, views);
        Assert.Equal(after, atLastView);
        Assert.Equal(before, after);
    }

    private async Task<string> WriteFileAsync()
    {
        string path = Path.Combine(_dir, "views.parquet");
        var id = new Int64Array.Builder();
        var tags = new ListArray.Builder(Int32Type.Default);
        var tagValues = (Int32Array.Builder)tags.ValueBuilder;
        for (int r = 0; r < Rows; r++)
        {
            id.Append(r);
            tags.Append();
            for (int t = 0; t < r % 4; t++)
                tagValues.Append(r * 10 + t);
        }

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("tags", new ListType(Int32Type.Default), true))
            .Build();
        using var batch = new RecordBatch(schema, [id.Build(), tags.Build()], Rows);
        await using var output = new LocalSequentialFile(path);
        await using var writer = new ParquetFileWriter(output, ownsFile: false, ParquetWriteOptions.Default);
        await writer.WriteRowGroupAsync(batch);
        await writer.CloseAsync();
        return path;
    }
}
