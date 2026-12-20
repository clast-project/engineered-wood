// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using EngineeredWood.Iceberg.Puffin;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Puffin;

/// <summary>
/// <see cref="PuffinWriter"/> writes Iceberg Java's own Puffin test files byte for byte, and what it writes reads back
/// through <see cref="PuffinReader"/>.
/// </summary>
public sealed class PuffinWriterTests : IDisposable
{
    private static readonly string Vectors = Path.Combine(AppContext.BaseDirectory, "TestData", "java-vectors", "puffin", "v1");

    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"puffin-writer-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;

    public PuffinWriterTests()
    {
        Directory.CreateDirectory(_dir);
        _fs = new LocalTableFileSystem(_dir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    [Fact]
    public async Task AnEmptyFileIsJavasEmptyFile()
    {
        await using (var writer = new PuffinWriter(await _fs.CreateAsync("empty.bin")))
        {
            var footer = await writer.CompleteAsync();
            Assert.Empty(footer.Blobs);
        }

        Assert.Equal(File.ReadAllBytes(Path.Combine(Vectors, "empty-puffin-uncompressed.bin")), File.ReadAllBytes(Path.Combine(_dir, "empty.bin")));
    }

    [Fact]
    public async Task TwoBlobsAndACreatorAreJavasSampleFile()
    {
        PuffinFile footer;
        await using (var writer = new PuffinWriter(await _fs.CreateAsync("sample.bin")))
        {
            // TestPuffinWriter.testWriteMetric: two uncompressed blobs and created-by "Test 1234".
            var first = await writer.WriteBlobAsync("some-blob", [1], Encoding.UTF8.GetBytes("abcdefghi"), snapshotId: 2, sequenceNumber: 1);
            Assert.Equal((4L, 9L), (first.Offset, first.Length));
            await writer.WriteBlobAsync("some-other-blob", [2],
                Encoding.UTF8.GetBytes("some blob \0 binary data \U0001F92F that is not very very very very very very long, is it?"),
                snapshotId: 2, sequenceNumber: 1);
            footer = await writer.CompleteAsync(new Dictionary<string, string> { ["created-by"] = "Test 1234" });
        }

        byte[] written = File.ReadAllBytes(Path.Combine(_dir, "sample.bin"));
        Assert.Equal(File.ReadAllBytes(Path.Combine(Vectors, "sample-metric-data-uncompressed.bin")), written);

        await using var reader = new PuffinReader(await _fs.OpenReadAsync("sample.bin"));
        var read = await reader.ReadFileMetadataAsync();
        Assert.Equal(footer.FooterSize, read.FooterSize);
        Assert.Equal(footer.Blobs.Select(b => (b.Type, b.Offset, b.Length)), read.Blobs.Select(b => (b.Type, b.Offset, b.Length)));
        Assert.Equal("Test 1234", read.Properties["created-by"]);
        Assert.Equal("abcdefghi"u8.ToArray(), await reader.ReadBlobAsync(read.Blobs[0]));
    }

    [Fact]
    public async Task ZstdBlobsReadBack_AsJavasCompressedSampleDoes()
    {
        // TestPuffinWriter.testWriteMetricZstd's blobs, zstd-compressed. Java's zstd-jni and ZstdSharp need not emit the
        // same frames, so the file is compared by what it holds, against Java's own.
        var second = Encoding.UTF8.GetBytes("some blob \0 binary data \U0001F92F that is not very very very very very very long, is it?");
        await using (var writer = new PuffinWriter(await _fs.CreateAsync("zstd.bin")))
        {
            var blob = await writer.WriteBlobAsync("some-blob", [1], Encoding.UTF8.GetBytes("abcdefghi"), PuffinCompressionCodec.Zstd,
                snapshotId: 2, sequenceNumber: 1);
            Assert.Equal("zstd", blob.CompressionCodec);
            await writer.WriteBlobAsync("some-other-blob", [2], second, PuffinCompressionCodec.Zstd, snapshotId: 2, sequenceNumber: 1);
            await writer.CompleteAsync(new Dictionary<string, string> { ["created-by"] = "Test 1234" });
        }

        var java = new LocalTableFileSystem(Vectors);
        await using var ours = new PuffinReader(await _fs.OpenReadAsync("zstd.bin"));
        await using var theirs = new PuffinReader(await java.OpenReadAsync("sample-metric-data-compressed-zstd.bin"));
        var ourFooter = await ours.ReadFileMetadataAsync();
        var theirFooter = await theirs.ReadFileMetadataAsync();
        Assert.Equal(theirFooter.Blobs.Select(b => (b.Type, b.CompressionCodec)), ourFooter.Blobs.Select(b => (b.Type, b.CompressionCodec)));
        for (int i = 0; i < 2; i++)
            Assert.Equal(await theirs.ReadBlobAsync(theirFooter.Blobs[i]), await ours.ReadBlobAsync(ourFooter.Blobs[i]));
    }

    [Fact]
    public async Task ADeletionVector_IsNeverCompressed()
    {
        await using var writer = new PuffinWriter(await _fs.CreateAsync("dv.bin"));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await writer.WriteBlobAsync("deletion-vector-v1", [1], new byte[] { 1 }, PuffinCompressionCodec.Zstd));
    }

    [Fact]
    public async Task BlobPropertiesAndNonAsciiPathsReadBack()
    {
        const string path = "s3://bucket/t/data/café \"quoted\"/a.parquet";
        await using (var writer = new PuffinWriter(await _fs.CreateAsync("props.bin")))
        {
            await writer.WriteBlobAsync("deletion-vector-v1", [int.MaxValue - 2], new byte[] { 1, 2, 3 },
                new Dictionary<string, string> { ["referenced-data-file"] = path, ["cardinality"] = "7" });
            await writer.CompleteAsync();
        }

        Assert.Contains("café", Encoding.UTF8.GetString(File.ReadAllBytes(Path.Combine(_dir, "props.bin"))));
        await using var reader = new PuffinReader(await _fs.OpenReadAsync("props.bin"));
        var blob = Assert.Single((await reader.ReadFileMetadataAsync()).Blobs);
        Assert.Equal(path, blob.Properties["referenced-data-file"]);
        Assert.Equal((-1L, -1L, (string?)null), (blob.SnapshotId, blob.SequenceNumber, blob.CompressionCodec));
        Assert.Equal(new byte[] { 1, 2, 3 }, await reader.ReadBlobAsync(blob));
    }

    [Fact]
    public async Task AFileDisposedBeforeCompletingIsNotPublished()
    {
        await using (var writer = new PuffinWriter(await _fs.CreateAsync("abandoned.bin")))
            await writer.WriteBlobAsync("some-blob", [1], new byte[] { 1 });

        Assert.False(await _fs.ExistsAsync("abandoned.bin"));
    }

    [Fact]
    public async Task ACompletedWriterRefusesMore()
    {
        await using var writer = new PuffinWriter(await _fs.CreateAsync("done.bin"));
        await writer.CompleteAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await writer.WriteBlobAsync("b", [1], new byte[] { 1 }));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await writer.CompleteAsync());
    }
}
