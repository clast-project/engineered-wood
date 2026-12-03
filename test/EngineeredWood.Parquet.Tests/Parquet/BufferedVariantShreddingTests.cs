// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;
using Apache.Arrow.Operations.VariantJson;
using Apache.Arrow.Scalars.Variant;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// <see cref="ParquetWriteOptions.ShredVariants"/> and <see cref="ParquetWriteOptions.VariantShredSchemas"/> are
/// options of every writer. <see cref="BufferedParquetWriter"/> never read either, so it wrote a variant column
/// unshredded, without an error, where <see cref="ParquetFileWriter"/> shredded it. Sibling-divergence audit finding #10.
/// </summary>
public class BufferedVariantShreddingTests : IDisposable
{
    private readonly string _tempDir;

    public BufferedVariantShreddingTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-buffered-shred-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    public enum Writer { RowGroup, Batch, Buffered }

    public enum Shredding { Declared, Inferred }

    private static ExtensionTypeRegistry VariantRegistry()
    {
        var registry = new ExtensionTypeRegistry();
        registry.Register(VariantExtensionDefinition.Instance);
        return registry;
    }

    private static VariantValue FromJson(string json)
    {
        var (metadata, value) = VariantJsonReader.Parse(json);
        return new VariantReader(metadata, value).ToVariantValue();
    }

    private static string Json(VariantValue v) => VariantJsonWriter.ToJson(v, indented: false);

    private static RecordBatch Batch(int start, params string?[] values)
    {
        var builder = new VariantArray.Builder();
        foreach (var v in values)
        {
            if (v is null)
                builder.AppendNull();
            else
                builder.Append(FromJson(v));
        }
        var variant = builder.Build(allocator: null);
        var ids = new Int32Array.Builder().AppendRange(Enumerable.Range(start, values.Length)).Build();
        var schema = new Apache.Arrow.Schema(
            [new Field("id", ids.Data.DataType, nullable: false), new Field("v", variant.Data.DataType, nullable: true)],
            metadata: null);
        return new RecordBatch(schema, [ids, variant], values.Length);
    }

    // The second batch's shape is not the first's: it must fall to the residual, not change the layout.
    private static RecordBatch[] Batches() =>
    [
        Batch(0, """{"a":1,"b":"x"}""", """{"a":2,"b":"y"}""", null, """{"a":3}"""),
        Batch(4, "17", """{"b":"only b","c":true}""", """{"a":"not an int","b":"z"}"""),
    ];

    private static ParquetWriteOptions Options(Shredding shredding) => shredding switch
    {
        Shredding.Declared => new ParquetWriteOptions
        {
            VariantShredSchemas = new Dictionary<string, ShredSchema>
            {
                ["v"] = ShredSchema.ForObject(new Dictionary<string, ShredSchema>
                {
                    ["a"] = ShredSchema.Primitive(ShredType.Int32),
                    ["b"] = ShredSchema.Primitive(ShredType.String),
                }),
            },
        },
        _ => new ParquetWriteOptions { ShredVariants = ShredOptions.Default },
    };

    private async Task<string> WriteAsync(Writer writer, ParquetWriteOptions options, RecordBatch[] batches)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var file = new LocalSequentialFile(path);
        switch (writer)
        {
            case Writer.RowGroup:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false, options);
                foreach (var batch in batches)
                    await w.WriteRowGroupAsync(batch);
                await w.CloseAsync();
                break;
            }
            case Writer.Batch:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false, options);
                foreach (var batch in batches)
                    await w.WriteBatchAsync(batch);
                await w.CloseAsync();
                break;
            }
            default:
            {
                await using var w = new BufferedParquetWriter(file, ownsFile: false, options);
                foreach (var batch in batches)
                    await w.AppendAsync(batch);
                await w.CloseAsync();
                break;
            }
        }

        return path;
    }

    private static async Task<(FileMetaData Meta, List<string> Rows)> ReadAsync(string path)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false,
            new ParquetReadOptions { ExtensionRegistry = VariantRegistry() });
        var meta = await reader.ReadMetadataAsync();
        var rows = new List<string>();
        await foreach (var batch in reader.ReadAllAsync())
        {
            var ids = (Int32Array)batch.Column(0);
            var variant = Assert.IsType<VariantArray>(batch.Column(1));
            for (int i = 0; i < batch.Length; i++)
                rows.Add($"{ids.GetValue(i)}: {(variant.IsNull(i) ? "null" : Json(variant.GetLogicalVariantValue(i)))}");
        }
        return (meta, rows);
    }

    private static List<string> Layout(FileMetaData meta) =>
        [.. meta.Schema.Select(e => $"{e.Name} {e.RepetitionType} {e.Type} {e.LogicalType} {e.NumChildren}")];

    [Theory]
    [InlineData(Shredding.Declared)]
    [InlineData(Shredding.Inferred)]
    public async Task TheBufferedWriter_ShredsAsParquetFileWriterDoes(Shredding shredding)
    {
        var batches = Batches();
        var (reference, referenceRows) = await ReadAsync(await WriteAsync(Writer.RowGroup, Options(shredding), batches));
        Assert.Contains(reference.Schema, e => e.Name == "typed_value");

        foreach (var writer in new[] { Writer.Batch, Writer.Buffered })
        {
            var (meta, rows) = await ReadAsync(await WriteAsync(writer, Options(shredding), batches));
            Assert.Equal(Layout(reference), Layout(meta));
            Assert.Equal(referenceRows, rows);
        }

        // And the values are the ones written.
        var expected = batches.SelectMany(b => Enumerable.Range(0, b.Length).Select(i =>
        {
            var v = (VariantArray)b.Column(1);
            return $"{((Int32Array)b.Column(0)).GetValue(i)}: {(v.IsNull(i) ? "null" : Json(v.GetLogicalVariantValue(i)))}";
        })).ToList();
        Assert.Equal(expected, referenceRows);
    }

    // Decided once, from the first batch, by every writer: a first batch of ints shreds as an int, and the objects of
    // the batch after it fall to the residual.
    [Theory]
    [InlineData(Writer.RowGroup)]
    [InlineData(Writer.Batch)]
    [InlineData(Writer.Buffered)]
    public async Task TheLayout_IsDecidedFromTheFirstBatch(Writer writer)
    {
        RecordBatch[] batches = [Batch(0, "1", "2", "3"), Batch(3, """{"a":1,"b":"x"}""", """{"a":2,"b":"y"}""")];
        var (meta, rows) = await ReadAsync(await WriteAsync(writer, Options(Shredding.Inferred), batches));

        var typedValue = Assert.Single(meta.Schema, e => e.Name == "typed_value");
        Assert.Equal(PhysicalType.Int32, typedValue.Type);
        Assert.Equal(["0: 1", "1: 2", "2: 3", """3: {"a":1,"b":"x"}""", """4: {"a":2,"b":"y"}"""], rows);
    }

    // An explicit layout is the same in every file a rolling writer cuts; each file's writer takes it from the options.
    [Fact]
    public async Task ARollingWriter_KeepsADeclaredLayout_InEveryFile()
    {
        string root = Path.Combine(_tempDir, "rolling");
        var fs = new LocalTableFileSystem(root);
        int next = 0;
        var options = Options(Shredding.Declared) with { RowGroupMaxRows = 2 };
        await using var writer = new RollingParquetWriter(fs, () => $"part-{next++}.parquet", options, targetFileSize: 1);
        foreach (var batch in Batches())
            await writer.WriteAsync(batch);
        var files = await writer.CompleteAsync();

        Assert.True(files.Count > 1);
        var layouts = files.Select(f => string.Join("|", Layout(f.Metadata))).Distinct().ToList();
        Assert.Single(layouts);
        Assert.Contains("typed_value", layouts[0], StringComparison.Ordinal);
    }

    // A first batch the schema converter refuses must not leave its shredding decision behind: decided from a batch
    // with no variant column it is empty, and the variant batch written after it went out unshredded (#1101 review).
    [Theory]
    [InlineData(Writer.RowGroup, Shredding.Declared)]
    [InlineData(Writer.RowGroup, Shredding.Inferred)]
    [InlineData(Writer.Batch, Shredding.Declared)]
    [InlineData(Writer.Batch, Shredding.Inferred)]
    [InlineData(Writer.Buffered, Shredding.Declared)]
    [InlineData(Writer.Buffered, Shredding.Inferred)]
    public async Task ARefusedFirstBatch_LeavesNoShreddingDecisionBehind(Writer writer, Shredding shredding)
    {
        var refusedType = new Apache.Arrow.Types.LargeListType(Apache.Arrow.Types.Int32Type.Default);
        var refused = new RecordBatch(
            new Apache.Arrow.Schema([new Field("id", refusedType, true)], null),
            [new LargeListArray(refusedType, 1, new ArrowBuffer.Builder<long>().Append(0).Append(1).Build(),
                new Int32Array.Builder().Append(1).Build(), ArrowBuffer.Empty, 0, 0)],
            1);
        var batch = Batches()[0];

        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using (var file = new LocalSequentialFile(path))
        {
            if (writer == Writer.Buffered)
            {
                await using var w = new BufferedParquetWriter(file, ownsFile: false, Options(shredding));
                await Assert.ThrowsAsync<NotSupportedException>(async () => await w.AppendAsync(refused));
                await w.AppendAsync(batch);
                await w.CloseAsync();
            }
            else
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false, Options(shredding));
                if (writer == Writer.RowGroup)
                {
                    await Assert.ThrowsAsync<NotSupportedException>(async () => await w.WriteRowGroupAsync(refused));
                    await w.WriteRowGroupAsync(batch);
                }
                else
                {
                    await Assert.ThrowsAsync<NotSupportedException>(async () => await w.WriteBatchAsync(refused));
                    await w.WriteBatchAsync(batch);
                }
                await w.CloseAsync();
            }
        }

        var (reference, referenceRows) = await ReadAsync(await WriteAsync(Writer.RowGroup, Options(shredding), [batch]));
        var (meta, rows) = await ReadAsync(path);
        Assert.Contains(meta.Schema, e => e.Name == "typed_value");
        Assert.Equal(Layout(reference), Layout(meta));
        Assert.Equal(referenceRows, rows);
    }
}
