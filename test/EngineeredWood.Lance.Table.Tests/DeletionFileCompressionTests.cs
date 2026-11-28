// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Ipc;
using EngineeredWood.IO.Local;
using EngineeredWood.Lance.Table.Deletions;
using EngineeredWood.Lance.Table.Proto;
using ArrowCompressionFactory = Apache.Arrow.Compression.CompressionCodecFactory;

namespace EngineeredWood.Lance.Table.Tests;

/// <summary>
/// ARROW_ARRAY deletion files under each Arrow IPC buffer compression, written by Apache.Arrow's own IPC
/// writer. Pylance writes ZSTD; LZ4_FRAME used to be decoded as a raw LZ4 block and always threw (#909).
/// </summary>
public class DeletionFileCompressionTests : IDisposable
{
    private readonly string _path = Path.Combine(
        Path.GetTempPath(), "ew-lance-deletion-codec-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_path)) Directory.Delete(_path, recursive: true);
    }

    [Theory]
    [InlineData(CompressionCodecType.Lz4Frame, 3, 0)]
    [InlineData(CompressionCodecType.Lz4Frame, 200_000, 0)]
    [InlineData(CompressionCodecType.Lz4Frame, 50_000, 9)]
    [InlineData(CompressionCodecType.Zstd, 3, 0)]
    [InlineData(CompressionCodecType.Zstd, 200_000, 0)]
    [InlineData(CompressionCodecType.Zstd, 50_000, 9)]
    public async Task ArrowArrayDeletionFile_Decodes(CompressionCodecType codec, int deletedCount, int nullsBetween)
    {
        // Every third row. With no nulls the column has no validity buffer: Arrow writes it as an empty
        // body, which the reader still hands to the codec. 200,000 distinct offsets don't compress under
        // LZ4, so Arrow stores that buffer raw. Nulls between the offsets make both buffers compressible
        // and 2 MB long: a frame of many linked 64 KiB blocks whose matches cross block edges.
        int[] deleted = Enumerable.Range(0, deletedCount).Select(i => i * 3).ToArray();
        var deletionFile = new DeletionFile
        {
            FileType = DeletionFile.Types.DeletionFileType.ArrowArray,
            ReadVersion = 1,
            Id = 7,
            NumDeletedRows = (ulong)deletedCount,
        };
        const ulong FragmentId = 0;
        byte[] bytes = WriteArrowFile(deleted, nullsBetween, codec);

        if (codec == CompressionCodecType.Lz4Frame && nullsBetween > 0)
        {
            // Apache.Arrow.Compression writes through K4os with its default linked blocks, and the file is
            // under a quarter of the values' 4 bytes a row, so the buffers really were compressed.
            int frame = IndexOf(bytes, [0x04, 0x22, 0x4D, 0x18]);
            Assert.True(frame >= 0, "no LZ4 frame");
            Assert.Equal(0, bytes[frame + 4] & 0x20);
            Assert.True(bytes.Length < deletedCount * (nullsBetween + 1), $"{bytes.Length} bytes");
        }

        Directory.CreateDirectory(Path.Combine(_path, "_deletions"));
        File.WriteAllBytes(
            Path.Combine(_path, "_deletions", DeletionFileReader.FileName(FragmentId, deletionFile)), bytes);

        var fs = new LocalTableFileSystem(_path);
        DeletionMask mask = await DeletionFileReader.ReadAsync(fs, FragmentId, deletionFile);

        Assert.Equal(deletedCount, mask.DeletedCount);
        Assert.All(deleted, offset => Assert.True(mask.IsDeleted(offset)));
        Assert.False(mask.IsDeleted(1));
    }

    private static byte[] WriteArrowFile(int[] deleted, int nullsBetween, CompressionCodecType codec)
    {
        var builder = new Int32Array.Builder();
        foreach (int offset in deleted)
        {
            builder.Append(offset);
            for (int i = 0; i < nullsBetween; i++)
                builder.AppendNull();
        }
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(f => f.Name("row_id").DataType(Apache.Arrow.Types.Int32Type.Default).Nullable(nullsBetween > 0))
            .Build();
        Int32Array column = builder.Build();
        var batch = new RecordBatch(schema, [column], column.Length);

        var options = new IpcOptions
        {
            CompressionCodec = codec,
            CompressionCodecFactory = new ArrowCompressionFactory(),
        };
        var ms = new MemoryStream();
        using (var writer = new ArrowFileWriter(ms, schema, leaveOpen: true, options))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        return ms.ToArray();
    }

    private static int IndexOf(byte[] haystack, byte[] needle)
    {
        for (int i = 0; i + needle.Length <= haystack.Length; i++)
        {
            if (haystack.AsSpan(i, needle.Length).SequenceEqual(needle))
                return i;
        }
        return -1;
    }
}
