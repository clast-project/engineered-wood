// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Text;
using System.Text.Json;
using EngineeredWood.Iceberg.Puffin;
using EngineeredWood.IO.Local;
using K4os.Compression.LZ4;

namespace EngineeredWood.Iceberg.Tests.Puffin;

/// <summary>
/// <see cref="PuffinReader"/> over Iceberg Java's Puffin vectors (<c>TestData/java-vectors</c>) and over files built
/// here for what Java does not write: an LZ4 footer, LZ4 blobs, and malformed files.
/// </summary>
public sealed class PuffinReaderTests : IDisposable
{
    private static readonly string Vectors = Path.Combine(AppContext.BaseDirectory, "TestData", "java-vectors");

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"puffin-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;

    public PuffinReaderTests()
    {
        Directory.CreateDirectory(_root);
        _fs = new LocalTableFileSystem(_root);
    }

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { }
    }

    public static TheoryData<string> JavaPuffinFiles()
    {
        var data = new TheoryData<string>();
        foreach (var f in VectorSpecs().EnumerateObject())
        {
            if (f.Value.GetProperty("kind").GetString() == "puffin")
                data.Add(f.Name);
        }
        return data;
    }

    /// <summary>Java's files read as Java's tests say: properties, blob types, fields, and each blob's data.</summary>
    [Theory]
    [MemberData(nameof(JavaPuffinFiles))]
    public async Task JavaFilesRead(string name)
    {
        var spec = VectorSpecs().GetProperty(name);
        var local = new LocalTableFileSystem(Vectors);
        await using var reader = new PuffinReader(await local.OpenReadAsync(name));

        var file = await reader.ReadFileMetadataAsync();

        Assert.Equal(
            spec.GetProperty("properties").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetString()!),
            file.Properties);
        if (spec.TryGetProperty("footer_size", out var footerSize))
            Assert.Equal(footerSize.GetInt64(), file.FooterSize);
        var expected = spec.GetProperty("blobs").EnumerateArray().ToList();
        Assert.Equal(expected.Count, file.Blobs.Count);
        foreach (var (blob, want) in file.Blobs.Zip(expected, (a, b) => (a, b)))
        {
            Assert.Equal(want.GetProperty("type").GetString(), blob.Type);
            Assert.Equal(want.GetProperty("fields").EnumerateArray().Select(f => f.GetInt32()), blob.Fields);
            Assert.Equal(spec.GetProperty("codec").ValueKind == JsonValueKind.Null ? null : spec.GetProperty("codec").GetString(),
                blob.CompressionCodec);
            Assert.Equal(want.GetProperty("data").GetString(), Encoding.UTF8.GetString(await reader.ReadBlobAsync(blob)));
        }
    }

    [Fact]
    public async Task AnLz4FooterAndLz4AndZstdBlobsRead()
    {
        byte[] text = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("compressible puffin blob ", 200)));
        string path = await WriteAsync("lz4.puffin", BuildPuffin(
            [("a", Lz4Frame(text, compress: true), "lz4"), ("b", Lz4Frame(text, compress: false), "lz4"), ("c", text, null)],
            lz4Footer: true));

        await using var reader = new PuffinReader(await _fs.OpenReadAsync(path));
        var file = await reader.ReadFileMetadataAsync();

        Assert.Equal(["a", "b", "c"], file.Blobs.Select(b => b.Type));
        Assert.Equal("EW test", file.Properties["created-by"]);
        Assert.Equal(-1, file.Blobs[0].SnapshotId);
        Assert.Equal([7, 8], file.Blobs[0].Fields);
        Assert.Equal("v", file.Blobs[1].Properties["k"]);
        foreach (var blob in file.Blobs)
            Assert.Equal(text, await reader.ReadBlobAsync(blob));
    }

    [Fact]
    public async Task AnUnknownFlagIsRefused()
    {
        byte[] file = BuildPuffin([("a", [1, 2, 3], null)]);
        file[file.Length - 8] |= 0x02; // byte 0, bit 1
        await AssertRefusedAsync<InvalidDataException>(file, "flags");

        file = BuildPuffin([("a", [1, 2, 3], null)]);
        file[file.Length - 5] |= 0x80; // byte 3, bit 7
        await AssertRefusedAsync<InvalidDataException>(file, "flags");
    }

    [Fact]
    public async Task AMissingMagicIsRefused()
    {
        byte[] file = BuildPuffin([("a", [1, 2, 3], null)]);
        file[file.Length - 1] = (byte)'2';
        await AssertRefusedAsync<InvalidDataException>(file, "PFA1");

        file = BuildPuffin([("a", [1, 2, 3], null)]);
        int payloadSize = BinaryPrimitives.ReadInt32LittleEndian(file.AsSpan(file.Length - 12));
        file[file.Length - 12 - payloadSize - 4] = (byte)'X'; // the footer's opening magic
        await AssertRefusedAsync<InvalidDataException>(file, "PFA1");
    }

    [Fact]
    public async Task APayloadSizeThatDoesNotFitIsRefused()
    {
        byte[] file = BuildPuffin([("a", [1, 2, 3], null)]);
        BinaryPrimitives.WriteInt32LittleEndian(file.AsSpan(file.Length - 12), file.Length);
        await AssertRefusedAsync<InvalidDataException>(file, "payload size");

        BinaryPrimitives.WriteInt32LittleEndian(file.AsSpan(file.Length - 12), -1);
        await AssertRefusedAsync<InvalidDataException>(file, "payload size");

        await AssertRefusedAsync<InvalidDataException>("PFA1"u8.ToArray(), "at least");
    }

    [Theory]
    [InlineData("""{"blobs":[{"type":"a","fields":[1],"snapshot-id":1,"sequence-number":1,"offset":0,"length":3}]}""", "outside")]
    [InlineData("""{"blobs":[{"type":"a","fields":[1],"snapshot-id":1,"sequence-number":1,"offset":4,"length":4}]}""", "outside")]
    [InlineData("""{"blobs":[{"type":"a","fields":[1],"snapshot-id":1,"sequence-number":1,"offset":4}]}""", "'length'")]
    [InlineData("""{"blobs":[{"fields":[1],"snapshot-id":1,"sequence-number":1,"offset":4,"length":3}]}""", "'type'")]
    [InlineData("""{"blobs":[{"type":"a","fields":["x"],"snapshot-id":1,"sequence-number":1,"offset":4,"length":3}]}""", "not valid")]
    [InlineData("""{"properties":{"a":1},"blobs":[]}""", "not valid")]
    [InlineData("""{"properties":{}}""", "'blobs'")]
    [InlineData("""[]""", "JSON object")]
    [InlineData("""{"blobs":[""", "not valid")]
    public async Task AnInvalidFooterIsRefused(string footer, string message)
    {
        await AssertRefusedAsync<InvalidDataException>(BuildPuffin([3], footer, lz4Footer: false), message);
    }

    [Fact]
    public async Task AnUnknownBlobCodecIsRefusedWhenTheBlobIsRead()
    {
        string path = await WriteAsync("snappy.puffin", BuildPuffin([("a", [1, 2, 3], "snappy")]));
        await using var reader = new PuffinReader(await _fs.OpenReadAsync(path));
        var file = await reader.ReadFileMetadataAsync(); // the footer itself is fine
        var e = await Assert.ThrowsAsync<NotSupportedException>(async () => await reader.ReadBlobAsync(file.Blobs[0]));
        Assert.Contains("snappy", e.Message);
    }

    [Fact]
    public async Task AnLz4BlobWithoutAContentSizeIsRefused()
    {
        byte[] frame = Lz4Frame([1, 2, 3], compress: false, contentSize: false);
        string path = await WriteAsync("nosize.puffin", BuildPuffin([("a", frame, "lz4")]));
        await using var reader = new PuffinReader(await _fs.OpenReadAsync(path));
        var file = await reader.ReadFileMetadataAsync();
        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await reader.ReadBlobAsync(file.Blobs[0]));
        Assert.Contains("content size", e.Message);
    }

    /// <summary>
    /// A frame header claiming more than its stored bytes could ever decompress to is refused before the buffer is
    /// allocated: a few bytes must not be able to ask for gigabytes.
    /// </summary>
    [Theory]
    [InlineData("lz4", 1L << 30)]
    [InlineData("zstd", 1L << 30)]
    [InlineData("zstd", 1L << 40)] // past what an int can size
    public async Task AFrameClaimingMoreThanItsBytesCanHoldIsRefused(string codec, long claimed)
    {
        byte[] frame = codec == "lz4" ? Lz4Frame([1, 2, 3], compress: false) : ZstdHeader(claimed);
        if (codec == "lz4")
            BinaryPrimitives.WriteUInt64LittleEndian(frame.AsSpan(6), (ulong)claimed); // header checksum left stale
        string path = await WriteAsync($"huge-{codec}-{claimed}.puffin", BuildPuffin([("a", frame, codec)]));
        await using var reader = new PuffinReader(await _fs.OpenReadAsync(path));
        var file = await reader.ReadFileMetadataAsync();

        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await reader.ReadBlobAsync(file.Blobs[0]));
        // Refused by the bound, not by a decode after the allocation (the LZ4 header checksum is stale too).
        Assert.Contains(claimed > int.MaxValue ? "does not decompress" : "more than", e.Message);

        // The same in the footer: flag bit 0 makes the payload an LZ4 frame.
        if (codec == "lz4")
        {
            byte[] puffin = BuildPuffin([], """{"blobs":[]}""", lz4Footer: false);
            var withFrame = puffin.Take(8).Concat(frame).Concat(LittleEndian(frame.Length)).Concat(LittleEndian(1))
                .Concat("PFA1"u8.ToArray()).ToArray();
            await AssertRefusedAsync<InvalidDataException>(withFrame, "more than");
        }
    }

    [Fact]
    public async Task ABlobNotWhereTheFooterSaysIsRefusedWhenRead()
    {
        string path = await WriteAsync("where.puffin", BuildPuffin([("a", [1, 2, 3], null)]));
        await using var reader = new PuffinReader(await _fs.OpenReadAsync(path));
        var file = await reader.ReadFileMetadataAsync();
        var elsewhere = file.Blobs[0] with { Offset = 2 };
        await Assert.ThrowsAsync<InvalidDataException>(async () => await reader.ReadBlobAsync(elsewhere));
    }

    // ── Helpers ──

    private static JsonElement VectorSpecs() =>
        JsonDocument.Parse(File.ReadAllText(Path.Combine(Vectors, "vectors.json"))).RootElement.GetProperty("files");

    private async Task AssertRefusedAsync<T>(byte[] file, string message)
        where T : Exception
    {
        string path = await WriteAsync($"bad-{Guid.NewGuid():N}.puffin", file);
        await using var reader = new PuffinReader(await _fs.OpenReadAsync(path));
        var e = await Assert.ThrowsAsync<T>(async () => await reader.ReadFileMetadataAsync());
        Assert.Contains(message, e.Message, StringComparison.Ordinal);
    }

    private async Task<string> WriteAsync(string name, byte[] bytes)
    {
        await _fs.WriteAllBytesAsync(name, bytes);
        return name;
    }

    /// <summary>A Puffin file of <paramref name="blobs"/>, stored as given, back to back after the magic.</summary>
    private static byte[] BuildPuffin(
        IReadOnlyList<(string Type, byte[] Stored, string? Codec)> blobs, bool lz4Footer = false)
    {
        var metadata = new List<object>();
        long offset = 4;
        foreach (var (type, stored, codec) in blobs)
        {
            var blob = new Dictionary<string, object>
            {
                ["type"] = type,
                ["fields"] = new[] { 7, 8 },
                ["snapshot-id"] = -1,
                ["sequence-number"] = -1,
                ["offset"] = offset,
                ["length"] = stored.Length,
                ["properties"] = new Dictionary<string, string> { ["k"] = "v" },
            };
            if (codec is not null)
                blob["compression-codec"] = codec;
            metadata.Add(blob);
            offset += stored.Length;
        }

        string footer = JsonSerializer.Serialize(new Dictionary<string, object>
        {
            ["blobs"] = metadata,
            ["properties"] = new Dictionary<string, string> { ["created-by"] = "EW test" },
        });
        return BuildPuffin(blobs.SelectMany(b => b.Stored).ToArray(), footer, lz4Footer);
    }

    private static byte[] BuildPuffin(byte[] blobs, string footer, bool lz4Footer)
    {
        byte[] payload = Encoding.UTF8.GetBytes(footer);
        if (lz4Footer)
            payload = Lz4Frame(payload, compress: true);
        var file = new List<byte>();
        file.AddRange("PFA1"u8.ToArray());
        file.AddRange(blobs);
        file.AddRange("PFA1"u8.ToArray());
        file.AddRange(payload);
        file.AddRange(LittleEndian(payload.Length));
        file.AddRange(LittleEndian(lz4Footer ? 1 : 0));
        file.AddRange("PFA1"u8.ToArray());
        return file.ToArray();
    }

    private static byte[] LittleEndian(int value)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, value);
        return bytes;
    }

    /// <summary>
    /// A whole zstd frame claiming <paramref name="size"/> bytes of content (single segment, 8-byte content size)
    /// and holding none: its one block is the last, raw and empty.
    /// </summary>
    private static byte[] ZstdHeader(long size)
    {
        var frame = new byte[4 + 1 + 8 + 3];
        BinaryPrimitives.WriteUInt32LittleEndian(frame, 0xFD2FB528);
        frame[4] = 0xE0; // content size field 8 bytes, single segment
        BinaryPrimitives.WriteUInt64LittleEndian(frame.AsSpan(5), (ulong)size);
        frame[13] = 0x01; // block header: last block, raw, size 0
        return frame;
    }

    /// <summary>One LZ4 frame of one block, compressed or stored, recording its content size unless told not to.</summary>
    private static byte[] Lz4Frame(byte[] content, bool compress, bool contentSize = true)
    {
        var frame = new List<byte> { 0x04, 0x22, 0x4D, 0x18 };
        var descriptor = new List<byte> { (byte)(0x40 | 0x20 | (contentSize ? 0x08 : 0)), 0x70 }; // v1, independent, 4 MiB
        if (contentSize)
        {
            var size = new byte[8];
            BinaryPrimitives.WriteUInt64LittleEndian(size, (ulong)content.Length);
            descriptor.AddRange(size);
        }
        frame.AddRange(descriptor);
        frame.Add((byte)(System.IO.Hashing.XxHash32.HashToUInt32(descriptor.ToArray()) >> 8));

        byte[] block = content;
        uint header = (uint)content.Length | 0x80000000; // stored
        if (compress)
        {
            var encoded = new byte[LZ4Codec.MaximumOutputSize(content.Length)];
            int length = LZ4Codec.Encode(content, encoded);
            block = encoded.AsSpan(0, length).ToArray();
            header = (uint)length;
        }
        var blockHeader = new byte[4];
        BinaryPrimitives.WriteUInt32LittleEndian(blockHeader, header);
        frame.AddRange(blockHeader);
        frame.AddRange(block);
        frame.AddRange(new byte[4]); // end mark
        return frame.ToArray();
    }
}
