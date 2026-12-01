// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.IO.Hashing;
using System.Text;
using System.Text.Json;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Tests.Puffin;

/// <summary>
/// <para>Writes a deletion vector as Iceberg Java's <c>BaseDVFileWriter</c> does: a Puffin file holding one
/// <c>deletion-vector-v1</c> blob, and the delete-file record that names it. EW has no DV writer yet; the tests that
/// commit a DV for other engines to apply use this one, and <see cref="TestDeletionVectorsTests"/> checks it against
/// EW's own DV reader.</para>
/// <para>The blob (spec, "Deletion Vector"): its length (magic and bitmap) as a big-endian int, the magic
/// <c>D1 D3 39 64</c>, a portable 64-bit Roaring bitmap, and the CRC-32 of magic and bitmap, big-endian. The bitmap
/// here is one 32-bit bitmap (key 0) with one array container, so it holds up to 4,096 positions, each below 65,536:
/// a portable Roaring reader takes a non-run container of more than 4,096 values for a bitmap container.</para>
/// </summary>
internal static class TestDeletionVectors
{
    /// <summary>The field id Java's DV writer lists for a DV blob: <c>MetadataColumns.ROW_POSITION</c>.</summary>
    private const int RowPositionFieldId = int.MaxValue - 2;

    /// <summary>The most values an array container holds; Roaring stores more as a bitmap container.</summary>
    private const int MaxArrayCardinality = 4096;

    /// <summary>
    /// Writes a DV deleting <paramref name="positions"/> of <paramref name="dataFile"/> to <paramref name="location"/>
    /// and returns its record: under the data file's spec and partition, as Java lists a DV.
    /// </summary>
    public static async Task<DataFile> WriteAsync(
        ITableFileSystem fs, string location, DataFile dataFile, IReadOnlyCollection<long> positions)
    {
        var sorted = positions.Distinct().OrderBy(p => p).ToArray();
        if (sorted.Length is 0 or > MaxArrayCardinality || sorted[0] < 0 || sorted[^1] > ushort.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(positions),
                $"Between one and {MaxArrayCardinality} distinct positions, each below 65,536 (one array container).");

        byte[] blob = Blob(sorted);
        const int blobOffset = 4; // after the leading magic
        var footer = new
        {
            blobs = new[]
            {
                new Dictionary<string, object>
                {
                    ["type"] = "deletion-vector-v1",
                    ["fields"] = new[] { RowPositionFieldId },
                    ["snapshot-id"] = -1,
                    ["sequence-number"] = -1,
                    ["offset"] = blobOffset,
                    ["length"] = blob.Length,
                    ["properties"] = new Dictionary<string, string>
                    {
                        ["referenced-data-file"] = dataFile.FilePath,
                        ["cardinality"] = sorted.Length.ToString(System.Globalization.CultureInfo.InvariantCulture),
                    },
                },
            },
            properties = new Dictionary<string, string> { ["created-by"] = "EngineeredWood tests" },
        };
        byte[] payload = JsonSerializer.SerializeToUtf8Bytes(footer);

        var tail = new byte[8];
        BinaryPrimitives.WriteInt32LittleEndian(tail, payload.Length);
        BinaryPrimitives.WriteInt32LittleEndian(tail.AsSpan(4), 0); // flags: the footer is not compressed
        byte[] bytes = [.. Magic, .. blob, .. Magic, .. payload, .. tail, .. Magic];
        await fs.WriteAllBytesAsync(location, bytes);

        return new DataFile
        {
            Content = FileContent.PositionDeletes,
            FilePath = location,
            FileFormat = FileFormat.Puffin,
            RecordCount = sorted.Length,
            FileSizeInBytes = bytes.Length,
            ReferencedDataFile = dataFile.FilePath,
            ContentOffset = blobOffset,
            ContentSizeInBytes = blob.Length,
            SpecId = dataFile.SpecId,
            Partition = dataFile.Partition,
        };
    }

    private static readonly byte[] Magic = [(byte)'P', (byte)'F', (byte)'A', (byte)'1'];

    private static byte[] Blob(long[] positions)
    {
        var bitmap = new List<byte>();
        var buffer = new byte[8];
        void Int64(long v) { BinaryPrimitives.WriteInt64LittleEndian(buffer, v); bitmap.AddRange(buffer.Take(8)); }
        void Int32(int v) { BinaryPrimitives.WriteInt32LittleEndian(buffer, v); bitmap.AddRange(buffer.Take(4)); }
        void UInt16(int v) { BinaryPrimitives.WriteUInt16LittleEndian(buffer, (ushort)v); bitmap.AddRange(buffer.Take(2)); }

        Int64(1);     // one 32-bit bitmap
        Int32(0);     // its key: the positions' high 32 bits
        Int32(12346); // SERIAL_COOKIE_NO_RUNCONTAINER
        Int32(1);     // one container
        UInt16(0);    // its key: the positions' bits 16-31
        UInt16(positions.Length - 1);
        Int32(16);    // its offset: cookie, count, key and cardinality, offset
        foreach (long p in positions)
            UInt16((int)p);

        byte[] magicAndBitmap = [0xD1, 0xD3, 0x39, 0x64, .. bitmap];
        byte[] blob = new byte[4 + magicAndBitmap.Length + 4];
        BinaryPrimitives.WriteInt32BigEndian(blob, magicAndBitmap.Length);
        magicAndBitmap.CopyTo(blob, 4);
        BinaryPrimitives.WriteUInt32BigEndian(blob.AsSpan(blob.Length - 4), Crc32.HashToUInt32(magicAndBitmap));
        return blob;
    }
}

/// <summary>The test DV writer's output reads back through EW's DV and Puffin readers.</summary>
public class TestDeletionVectorsTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"iceberg-testdv-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_dir))
            Directory.Delete(_dir, recursive: true);
    }

    [Fact]
    public async Task ADvReadsBackAsItsPositions()
    {
        Directory.CreateDirectory(_dir);
        var resolver = TestResolvers.For(new IO.Local.LocalTableFileSystem(_dir));
        var fs = new LocationFileSystem(resolver);
        string location = StorageLocation.Parse(_dir).Combine("dv.puffin").ToString();
        var data = new DataFile { FilePath = "s3://bucket/t/data/a.parquet", RecordCount = 100, FileSizeInBytes = 1, SpecId = 3 };

        var dv = await TestDeletionVectors.WriteAsync(fs, location, data, [7, 0, 65535, 7]);
        Assert.Equal((3L, 3), (dv.RecordCount, dv.SpecId));

        var positions = await Deletes.DeletionVectors.ReadAsync(dv, data.FilePath, resolver, default);
        Assert.Equal([0L, 7L, 65535L], positions.ToArray());

        // A full array container reads back; one more value would need a bitmap container, which this writer refuses.
        var full = await TestDeletionVectors.WriteAsync(fs, StorageLocation.Parse(_dir).Combine("full.puffin").ToString(), data, Enumerable.Range(0, 4096).Select(i => (long)i * 16).ToList());
        Assert.Equal(4096, (await Deletes.DeletionVectors.ReadAsync(full, data.FilePath, resolver, default)).Count);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => TestDeletionVectors.WriteAsync(fs, location, data, Enumerable.Range(0, 4097).Select(i => (long)i).ToList()));

        await using var reader = new Iceberg.Puffin.PuffinReader(await fs.OpenReadAsync(location));
        var blob = Assert.Single((await reader.ReadFileMetadataAsync()).Blobs);
        Assert.Equal(("deletion-vector-v1", dv.ContentOffset, dv.ContentSizeInBytes), (blob.Type, (long?)blob.Offset, (long?)blob.Length));
    }
}
