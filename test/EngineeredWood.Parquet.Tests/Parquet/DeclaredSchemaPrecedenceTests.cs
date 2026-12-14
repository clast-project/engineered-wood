// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Data;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// <see cref="ParquetFileWriter.DeclareSchema"/> is a footer fallback for a file with no batches. The Parquet schema
/// followed the first batch, but <c>ARROW:schema</c> kept the declaration, so a batch's zone, field metadata and
/// schema metadata were replaced by the declaration's on read. Sibling-divergence audit finding #7.
/// </summary>
public class DeclaredSchemaPrecedenceTests : IDisposable
{
    private readonly string _tempDir;

    public DeclaredSchemaPrecedenceTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-declared-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    // Buffered and BufferedEmpty append to BufferedParquetWriter, whose DeclareSchema shares the contract (#1110).
    public enum Write { RowGroup, Batch, EmptyBatch, Buffered, BufferedEmpty }

    public enum When { Before, After }

    private static Apache.Arrow.Schema Zoned(string zone, Dictionary<string, string>? fieldMetadata = null,
        Dictionary<string, string>? schemaMetadata = null) =>
        new([new Field("ts", new TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, zone), true, fieldMetadata)],
            schemaMetadata);

    private static RecordBatch Batch(Apache.Arrow.Schema schema, int rows)
    {
        var values = new long[rows];
        for (int i = 0; i < rows; i++)
            values[i] = 1_700_000_000_000_000 + i;
        var array = new TimestampArray(new ArrayData(schema.FieldsList[0].DataType, rows, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer.Builder<long>().AppendRange(values).Build()]));
        return new RecordBatch(schema, [array], rows);
    }

    private async Task<string> WriteAsync(Apache.Arrow.Schema? declared, When when, Write write, RecordBatch? batch)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var file = new LocalSequentialFile(path);
        if (write is Write.Buffered or Write.BufferedEmpty)
        {
            await using var buffered = new BufferedParquetWriter(file, ownsFile: false);
            if (declared is not null && when == When.Before)
                buffered.DeclareSchema(declared);
            if (batch is not null)
                await buffered.AppendAsync(write == Write.BufferedEmpty ? batch.Slice(0, 0) : batch);
            if (declared is not null && when == When.After)
                buffered.DeclareSchema(declared);
            await buffered.CloseAsync();
            return path;
        }

        await using var writer = new ParquetFileWriter(file, ownsFile: false);
        if (declared is not null && when == When.Before)
            writer.DeclareSchema(declared);
        if (batch is not null)
        {
            switch (write)
            {
                case Write.RowGroup:
                    await writer.WriteRowGroupAsync(batch);
                    break;
                default:
                    await writer.WriteBatchAsync(write == Write.EmptyBatch ? batch.Slice(0, 0) : batch);
                    break;
            }
        }
        if (declared is not null && when == When.After)
            writer.DeclareSchema(declared);
        await writer.CloseAsync();
        return path;
    }

    private static async Task<(Apache.Arrow.Schema Arrow, Apache.Arrow.Schema? Recorded, IReadOnlyList<EngineeredWood.Parquet.Metadata.SchemaElement> Parquet)>
        ReadAsync(string path)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        return (await reader.GetArrowSchemaAsync(), ArrowSchemaMetadata.Decode(metadata.KeyValueMetadata), metadata.Schema);
    }

    private static string? ZoneOf(Apache.Arrow.Schema schema) => ((TimestampType)schema.FieldsList[0].DataType).Timezone;

    public static TheoryData<Write, When> WritesAndWhens()
    {
        var data = new TheoryData<Write, When>();
        foreach (var write in (Write[])Enum.GetValues(typeof(Write)))
            foreach (var when in (When[])Enum.GetValues(typeof(When)))
                data.Add(write, when);
        return data;
    }

    // The audit's probe: declared UTC, written America/New_York, read back UTC.
    [Theory]
    [MemberData(nameof(WritesAndWhens))]
    public async Task TheZoneOfTheBatch_WinsOverTheDeclaredZone(Write write, When when)
    {
        string path = await WriteAsync(Zoned("UTC"), when, write, Batch(Zoned("America/New_York"), 3));

        var (arrow, recorded, _) = await ReadAsync(path);
        Assert.Equal("America/New_York", ZoneOf(arrow));
        Assert.Equal("America/New_York", ZoneOf(recorded!));
    }

    // A declaration that differs from the batch only in metadata: ARROW:schema records the batch's field and schema
    // metadata, and the Parquet field id, which comes from the batch's field metadata, agrees with it.
    [Theory]
    [MemberData(nameof(WritesAndWhens))]
    public async Task TheMetadataOfTheBatch_WinsOverTheDeclaredMetadata(Write write, When when)
    {
        var declared = Zoned("UTC",
            new Dictionary<string, string> { ["PARQUET:field_id"] = "1", ["origin"] = "declared" },
            new Dictionary<string, string> { ["origin"] = "declared" });
        var written = Zoned("UTC",
            new Dictionary<string, string> { ["PARQUET:field_id"] = "2", ["origin"] = "batch" },
            new Dictionary<string, string> { ["origin"] = "batch" });

        string path = await WriteAsync(declared, when, write, Batch(written, 3));

        var (_, recorded, parquet) = await ReadAsync(path);
        Assert.Equal("batch", recorded!.FieldsList[0].Metadata["origin"]);
        Assert.Equal("2", recorded.FieldsList[0].Metadata["PARQUET:field_id"]);
        Assert.Equal("batch", recorded.Metadata["origin"]);
        Assert.Equal(2, parquet[1].FieldId);
    }

    // With no batch at all, the declaration is all there is, zone and metadata included.
    [Theory]
    [InlineData(Write.Batch)]
    [InlineData(Write.Buffered)]
    public async Task WithNoBatch_TheDeclarationIsRecorded(Write write)
    {
        var declared = Zoned("America/New_York", new Dictionary<string, string> { ["PARQUET:field_id"] = "7" },
            new Dictionary<string, string> { ["origin"] = "declared" });
        string path = await WriteAsync(declared, When.Before, write, batch: null);

        var (arrow, recorded, parquet) = await ReadAsync(path);
        Assert.Equal("America/New_York", ZoneOf(arrow));
        Assert.Equal("America/New_York", ZoneOf(recorded!));
        Assert.Equal(7, parquet[1].FieldId);
        Assert.Equal("7", recorded!.FieldsList[0].Metadata["PARQUET:field_id"]);
        Assert.Equal("declared", recorded.Metadata["origin"]);
    }

    // A first batch the schema converter refuses captures nothing: the next batch's schema is the file's, in the Parquet
    // schema and ARROW:schema both. BufferedParquetWriter kept a refused batch's schema for ARROW:schema the same way.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARefusedFirstBatch_LeavesNothingBehind(bool buffered)
    {
        var refusedType = new LargeListType(Int32Type.Default);
        var refused = new RecordBatch(
            new Apache.Arrow.Schema([new Field("ts", refusedType, true)], null),
            [new LargeListArray(refusedType, 1, new ArrowBuffer.Builder<long>().Append(0).Append(1).Build(),
                new Int32Array.Builder().Append(1).Build(), ArrowBuffer.Empty, 0, 0)],
            1);

        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using (var file = new LocalSequentialFile(path))
        {
            if (buffered)
            {
                await using var writer = new BufferedParquetWriter(file, ownsFile: false);
                writer.DeclareSchema(Zoned("UTC"));
                await Assert.ThrowsAsync<NotSupportedException>(async () => await writer.AppendAsync(refused));
                await writer.AppendAsync(Batch(Zoned("America/New_York"), 2));
                await writer.CloseAsync();
            }
            else
            {
                await using var writer = new ParquetFileWriter(file, ownsFile: false);
                writer.DeclareSchema(Zoned("UTC"));
                await Assert.ThrowsAsync<NotSupportedException>(async () => await writer.WriteRowGroupAsync(refused));
                await writer.WriteRowGroupAsync(Batch(Zoned("America/New_York"), 2));
                await writer.CloseAsync();
            }
        }

        var (arrow, recorded, parquet) = await ReadAsync(path);
        Assert.Equal("America/New_York", ZoneOf(arrow));
        Assert.Equal("America/New_York", ZoneOf(recorded!));
        Assert.Equal(PhysicalType.Int64, parquet[1].Type);
    }
}
