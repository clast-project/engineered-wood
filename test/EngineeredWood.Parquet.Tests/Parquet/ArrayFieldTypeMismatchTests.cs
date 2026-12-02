// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using ArrowSchema = Apache.Arrow.Schema;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// #1080: Arrow's RecordBatch does not check that each column's array has its field's type. The writers took the
/// Parquet column type from the field and the values from the array, so a UInt8 array under an Int8 field was
/// written as INT(8, signed) holding 128, and the reader then threw OverflowException.
/// </summary>
public class ArrayFieldTypeMismatchTests : IDisposable
{
    private readonly string _tempDir;

    public ArrayFieldTypeMismatchTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-typemismatch-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
        {
            Directory.Delete(_tempDir, recursive: true);
        }
    }

    public enum Writer { File, Buffered }

    private string NewPath() => Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");

    private static async Task WriteAsync(Writer kind, string path, params RecordBatch[] batches)
    {
        await using var file = new LocalSequentialFile(path);
        if (kind == Writer.File)
        {
            await using var w = new ParquetFileWriter(file, ownsFile: false);
            foreach (var b in batches)
            {
                await w.WriteRowGroupAsync(b);
            }
            await w.CloseAsync();
        }
        else
        {
            await using var w = new BufferedParquetWriter(file, ownsFile: false);
            foreach (var b in batches)
            {
                await w.AppendAsync(b);
            }
            await w.CloseAsync();
        }
    }

    private static RecordBatch Single(IArrowType fieldType, IArrowArray array) =>
        new(new ArrowSchema.Builder().Field(f => f.Name("status_code").DataType(fieldType).Nullable(false)).Build(),
            [array], array.Length);

    [Theory]
    [InlineData(Writer.File)]
    [InlineData(Writer.Buffered)]
    public async Task UInt8ArrayUnderInt8Field_IsRefused(Writer kind)
    {
        var array = new UInt8Array.Builder().Append(128).Append(0).Append(127).Build();
        var batch = Single(Int8Type.Default, array);

        var ex = await Assert.ThrowsAsync<ArgumentException>(() => WriteAsync(kind, NewPath(), batch));
        Assert.Contains("status_code", ex.Message);
        Assert.Contains("int8", ex.Message);
        Assert.Contains("uint8", ex.Message);
    }

    // Wider than the array: the writer read the 4-byte buffer as 8-byte values, [1, 2, 3] read back as
    // [8589934593, 3, 0] with no error anywhere.
    [Theory]
    [InlineData(Writer.File)]
    [InlineData(Writer.Buffered)]
    public async Task Int32ArrayUnderInt64Field_IsRefused(Writer kind)
    {
        var array = new Int32Array.Builder().Append(1).Append(2).Append(3).Build();

        var ex = await Assert.ThrowsAsync<ArgumentException>(
            () => WriteAsync(kind, NewPath(), Single(Int64Type.Default, array)));
        Assert.Contains("status_code", ex.Message);
    }

    [Theory]
    [InlineData(Writer.File)]
    [InlineData(Writer.Buffered)]
    public async Task MismatchInLaterBatch_IsRefused(Writer kind)
    {
        var good = Single(Int64Type.Default, new Int64Array.Builder().Append(1).Build());
        var bad = Single(Int64Type.Default, new Int32Array.Builder().Append(2).Build());

        var ex = await Assert.ThrowsAsync<ArgumentException>(() => WriteAsync(kind, NewPath(), good, bad));
        Assert.Contains("status_code", ex.Message);
    }

    [Theory]
    [InlineData(Writer.File)]
    [InlineData(Writer.Buffered)]
    public async Task MismatchInStructChild_IsRefused(Writer kind)
    {
        // The struct's own array type agrees with its field; only the child array is wrong.
        var child = new Int32Array.Builder().Append(1).Append(2).Build();
        var structType = new StructType([new Field("inner", Int64Type.Default, nullable: false)]);
        var structArray = new StructArray(structType, 2, [child], ArrowBuffer.Empty, nullCount: 0);
        var batch = new RecordBatch(
            new ArrowSchema.Builder().Field(new Field("s", structType, nullable: false)).Build(), [structArray], 2);

        var ex = await Assert.ThrowsAsync<ArgumentException>(() => WriteAsync(kind, NewPath(), batch));
        Assert.Contains("s.inner", ex.Message);
    }

    [Theory]
    [InlineData(Writer.File)]
    [InlineData(Writer.Buffered)]
    public async Task MismatchInListElement_IsRefused(Writer kind)
    {
        var listArray = new ListArray.Builder(Int32Type.Default);
        var values = (Int32Array.Builder)listArray.ValueBuilder;
        listArray.Append();
        values.Append(1).Append(2);
        var built = listArray.Build();
        var declared = new ListType(new Field("item", Int64Type.Default, nullable: true));
        var batch = new RecordBatch(
            new ArrowSchema.Builder().Field(new Field("l", declared, nullable: true)).Build(), [built], 1);

        var ex = await Assert.ThrowsAsync<ArgumentException>(() => WriteAsync(kind, NewPath(), batch));
        Assert.Contains("'l'", ex.Message);
    }

    // What the check must not refuse: an array whose field differs only in what Parquet does not record.
    [Theory]
    [InlineData(Writer.File)]
    [InlineData(Writer.Buffered)]
    public async Task NullabilityAndChildNames_AreNotCompared(Writer kind)
    {
        var listArray = new ListArray.Builder(Int64Type.Default);
        var values = (Int64Array.Builder)listArray.ValueBuilder;
        listArray.Append();
        values.Append(1).Append(2);
        var built = listArray.Build();
        // The builder names its child "item" and makes it nullable; the field says "element", non-nullable.
        var declared = new ListType(new Field("element", Int64Type.Default, nullable: false));
        var batch = new RecordBatch(
            new ArrowSchema.Builder().Field(new Field("l", declared, nullable: true)).Build(), [built], 1);

        string path = NewPath();
        await WriteAsync(kind, path, batch);

        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        using var read = await reader.ReadRowGroupAsync(0);
        var list = (ListArray)read.Column(0);
        Assert.Equal([1L, 2L], ((Int64Array)list.Values).Values.ToArray());
    }
}
