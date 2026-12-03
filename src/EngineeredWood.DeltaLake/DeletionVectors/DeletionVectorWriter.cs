// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.Encodings;
using EngineeredWood.IO;
using EngineeredWood.TableFormat;

namespace EngineeredWood.DeltaLake.DeletionVectors;

/// <summary>
/// Stores deletion vectors.
/// Small DVs are stored inline (Base85-encoded); large DVs are written to files.
/// </summary>
public sealed class DeletionVectorWriter
{
    private readonly ITableFileSystem _fs;

    /// <summary>
    /// Maximum size in bytes for inline DVs. DVs larger than this are written to files.
    /// Default: 1 KB.
    /// </summary>
    public int InlineThreshold { get; init; } = 1024;

    public DeletionVectorWriter(ITableFileSystem fileSystem)
    {
        _fs = fileSystem;
    }

    /// <summary>
    /// Stores <paramref name="deletedRows"/> (inline when its serialized form is at most
    /// <see cref="InlineThreshold"/> bytes, otherwise in a new file) and returns the descriptor to put on the
    /// <see cref="AddFile"/>. The descriptor's cardinality is the vector's own count.
    /// </summary>
    public async ValueTask<DeletionVector> CreateAsync(
        RoaringPositionBitmap deletedRows,
        CancellationToken cancellationToken = default)
    {
        if (deletedRows is null)
            throw new ArgumentNullException(nameof(deletedRows));
        // The size the threshold compares is the magic and the bitmap. Only an inline DV needs them as an array; a
        // file-backed one is serialized once, straight into the file's bytes.
        long size = (long)RoaringBitmapReader.MagicLength + deletedRows.SerializedLength;
        if (size <= InlineThreshold)
            return CreateInline(deletedRows.SerializedBytes(), deletedRows.Count);

        return await CreateFileAsync(deletedRows, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// As <see cref="CreateAsync(RoaringPositionBitmap, CancellationToken)"/> for the vector deleting
    /// <paramref name="deletedRowIndices"/> (any order; duplicates count once).
    /// </summary>
    public ValueTask<DeletionVector> CreateAsync(
        IEnumerable<long> deletedRowIndices,
        CancellationToken cancellationToken = default)
    {
        if (deletedRowIndices is null)
            throw new ArgumentNullException(nameof(deletedRowIndices));
        var bitmap = RoaringPositionBitmapBuilder.Build(
            null, RoaringPositionBitmapBuilder.SortedDistinct(deletedRowIndices, nameof(deletedRowIndices)), null);
        return CreateAsync(bitmap, cancellationToken);
    }

    private DeletionVector CreateInline(byte[] dvBlob, long cardinality)
    {
        // Pad to multiple of 4 for Z85 encoding
        byte[] padded = dvBlob;
        int remainder = dvBlob.Length % 4;
        if (remainder != 0)
        {
            padded = new byte[dvBlob.Length + (4 - remainder)];
            dvBlob.CopyTo(padded, 0);
        }

        string encoded = Base85.Encode(padded);

        return new DeletionVector
        {
            StorageType = "i",
            PathOrInlineDv = encoded,
            SizeInBytes = dvBlob.Length,
            Cardinality = cardinality,
        };
    }

    private async ValueTask<DeletionVector> CreateFileAsync(
        RoaringPositionBitmap deletedRows, CancellationToken cancellationToken)
    {
        // Spec on-disk DV file (the shape Spark writes AND reads): stored in the TABLE ROOT (next to the
        // data files — NOT _delta_log/) as "deletion_vector_<uuid>.bin", where <uuid> is the CANONICAL
        // (big-endian) rendering of the same 16 bytes z85-encoded into pathOrInlineDv. File layout:
        // <format version: 1 byte = 1><dataSize: 4-byte big-endian int><magic + bitmap><CRC-32 of the
        // magic and bitmap: 4-byte big-endian>, with the descriptor's offset pointing at the size field.
        string uuid = Guid.NewGuid().ToString();
        string fileName = $"deletion_vector_{uuid}.bin";

        // Canonical big-endian UUID bytes = the string's hex digits in order (NOT Guid.ToByteArray(),
        // which shuffles the first three groups little-endian).
        string hex = uuid.Replace("-", "");
        byte[] uuidBytes = new byte[16];
        for (int i = 0; i < 16; i++)
            uuidBytes[i] = Convert.ToByte(hex.Substring(i * 2, 2), 16);
        string encodedUuid = Base85.Encode(uuidBytes);

        // The version byte, then the blob Iceberg's deletion-vector-v1 also stores: big-endian length, magic,
        // bitmap, big-endian CRC-32.
        int blobLength = DeletionVectorBlob.EncodedLength(deletedRows);
        byte[] fileBytes = new byte[1 + blobLength];
        fileBytes[0] = 1; // format version
        DeletionVectorBlob.Encode(deletedRows, fileBytes.AsSpan(1));

        try
        {
            await _fs.WriteAllBytesAsync(fileName, fileBytes, cancellationToken)
                .ConfigureAwait(false);
        }
        catch
        {
            // Not every backend writes this in one atomic step (the local one writes in place), so a failure
            // can leave a partial file — and no caller can collect it, since the descriptor naming it is never
            // returned. The name is a fresh UUID, so whatever is there is ours to delete.
            await Checkpoint.CheckpointWriter.DeleteQuietlyAsync(_fs, fileName).ConfigureAwait(false);
            throw;
        }

        return new DeletionVector
        {
            StorageType = "u",
            PathOrInlineDv = encodedUuid,
            Offset = 1,
            // The descriptor counts the magic and the bitmap: the blob without its length and checksum.
            SizeInBytes = blobLength - 8,
            Cardinality = deletedRows.Count,
        };
    }
}
