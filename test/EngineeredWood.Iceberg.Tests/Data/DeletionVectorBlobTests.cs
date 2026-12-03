// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Text.Json;
using EngineeredWood.Encodings;
using EngineeredWood.TableFormat;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <see cref="DeletionVectorBlob"/>, the framing Delta Lake and Iceberg share, over Iceberg Java's
/// <c>deletion-vector-v1</c> vectors and over damaged copies of them.
/// </summary>
public class DeletionVectorBlobTests
{
    private static readonly string Root = Path.Combine(AppContext.BaseDirectory, "TestData", "java-vectors");

    public static TheoryData<string> JavaBlobs()
    {
        var data = new TheoryData<string>();
        foreach (var f in Specs().EnumerateObject())
        {
            if (f.Value.GetProperty("kind").GetString() == "dv")
                data.Add(f.Name);
        }
        return data;
    }

    /// <summary>Each Java blob decodes to the bitmap inside it (which <c>JavaVectorTests</c> checks independently).</summary>
    [Theory]
    [MemberData(nameof(JavaBlobs))]
    public void JavasBlobsDecode(string name)
    {
        byte[] blob = Read(name);
        var bitmap = RoaringPositionBitmap.Deserialize(blob.AsSpan(8, blob.Length - 12));

        var decoded = DeletionVectorBlob.Decode(blob.ToArray());

        Assert.Equal(bitmap.Count, decoded.Count);
        Assert.Equal(bitmap, decoded);
    }

    /// <summary>
    /// Each Java blob is what <see cref="DeletionVectorBlob.Encode(RoaringPositionBitmap)"/> writes for its positions
    /// alone, built as the DV writers build a bitmap: Java checks byte equality against its own serializer.
    /// </summary>
    [Theory]
    [MemberData(nameof(JavaBlobs))]
    public void JavasBlobsAreWhatEncodeWritesForTheirPositions(string name)
    {
        byte[] blob = Read(name);
        var positions = DeletionVectorBlob.Decode(blob.ToArray()).ToArray();

        var rebuilt = RoaringPositionBitmapBuilder.Build(null, positions, null);

        Assert.Equal(blob, DeletionVectorBlob.Encode(rebuilt));
        Assert.Equal(blob.Length, DeletionVectorBlob.EncodedLength(rebuilt));
    }

    [Fact]
    public void EncodeRefusesATooSmallDestination()
    {
        var bitmap = RoaringPositionBitmap.FromPositions([1, 2, 3]);
        Assert.Throws<ArgumentException>(() => DeletionVectorBlob.Encode(bitmap, new byte[DeletionVectorBlob.EncodedLength(bitmap) - 1]));
    }

    [Fact]
    public void ADamagedBlobIsRefused()
    {
        byte[] blob = Read("deletes/all-container-types-position-index.bin");

        var crc = blob.ToArray();
        crc[crc.Length - 5] ^= 1; // the bitmap's last byte
        Assert.Contains("checksum", Assert.Throws<InvalidDataException>(() => DeletionVectorBlob.Decode(crc)).Message);

        var magic = blob.ToArray();
        magic[4] ^= 1;
        Assert.Contains("magic", Assert.Throws<InvalidDataException>(() => DeletionVectorBlob.Decode(magic)).Message);

        var length = blob.ToArray();
        BinaryPrimitives.WriteInt32BigEndian(length, BinaryPrimitives.ReadInt32BigEndian(length) - 1);
        Assert.Contains("does not match", Assert.Throws<InvalidDataException>(() => DeletionVectorBlob.Decode(length)).Message);

        // One byte short: the stored length no longer accounts for every byte.
        Assert.Throws<InvalidDataException>(() => DeletionVectorBlob.Decode(blob.AsSpan(0, blob.Length - 1).ToArray()));
        Assert.Throws<InvalidDataException>(() => DeletionVectorBlob.Decode(new byte[11]));
    }

    /// <summary>
    /// A bitmap shorter than the blob says, its CRC recomputed: the bitmap ends early, so the bytes after it would be
    /// read as part of the next structure. The length must account for the bitmap exactly or more, never less.
    /// </summary>
    [Fact]
    public void ABitmapRunningIntoTheChecksumIsRefused()
    {
        byte[] blob = Read("deletes/small-alternating-values-position-index.bin");
        int length = BinaryPrimitives.ReadInt32BigEndian(blob);
        // Cut the bitmap's last 4 bytes, keeping the stated length consistent with the blob's size.
        var cut = new byte[blob.Length - 4];
        blob.AsSpan(0, 4 + length - 4).CopyTo(cut);
        BinaryPrimitives.WriteInt32BigEndian(cut, length - 4);
        BinaryPrimitives.WriteUInt32BigEndian(cut.AsSpan(cut.Length - 4), System.IO.Hashing.Crc32.HashToUInt32(cut.AsSpan(4, length - 4)));

        Assert.Throws<InvalidDataException>(() => DeletionVectorBlob.Decode(cut));
    }

    private static JsonElement Specs() =>
        JsonDocument.Parse(File.ReadAllText(Path.Combine(Root, "vectors.json"))).RootElement.GetProperty("files");

    private static byte[] Read(string name) =>
        File.ReadAllBytes(Path.Combine(Root, name.Replace('/', Path.DirectorySeparatorChar)));
}
