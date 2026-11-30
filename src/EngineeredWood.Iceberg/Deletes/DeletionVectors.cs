// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Encodings;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.TableFormat;

namespace EngineeredWood.Iceberg.Deletes;

/// <summary>Reads a v3 deletion vector: the rows of one data file it deletes.</summary>
internal static class DeletionVectors
{
    /// <summary>Whether <paramref name="file"/> is a deletion vector: a position delete stored in Puffin.</summary>
    internal static bool IsDeletionVector(DataFile file) =>
        file.Content == FileContent.PositionDeletes && file.FileFormat == FileFormat.Puffin;

    /// <summary>
    /// The positions <paramref name="dv"/> deletes from <paramref name="dataFile"/>. Only the blob's bytes are read,
    /// at the entry's <c>content_offset</c> and <c>content_size_in_bytes</c>, never the Puffin footer: a DV written
    /// for Iceberg by Delta Lake (IcebergCompatV3) sits inside a Delta <c>.bin</c> file, which has none.
    /// </summary>
    /// <remarks>
    /// The checks are Iceberg Java's (<c>BaseDeleteLoader.validateDV</c> and
    /// <c>BitmapPositionDeleteIndex.deserialize</c>): the entry names the data file it is read for and where its
    /// blob is, the blob's length, magic and checksum hold, and it deletes as many rows as the entry's
    /// <c>record_count</c> says.
    /// </remarks>
    /// <exception cref="InvalidDataException">The DV is not one of the data file's, or its blob is not valid.</exception>
    /// <exception cref="UnsupportedTableFeatureException">The DV is encrypted (it has key metadata).</exception>
    internal static async ValueTask<RoaringPositionBitmap> ReadAsync(
        DataFile dv, string dataFile, StorageResolver resolver, CancellationToken cancellationToken)
    {
        string what = $"Deletion vector {dv.FilePath} for {dataFile}";
        if (dv.KeyMetadata is not null)
            throw new UnsupportedTableFeatureException(
                $"{what} is encrypted (it has key metadata); table encryption is not supported.");
        if (dv.ReferencedDataFile != dataFile)
            throw new InvalidDataException($"{what} references {dv.ReferencedDataFile ?? "no data file"}.");
        if (dv.ContentOffset is not { } offset || dv.ContentSizeInBytes is not { } size)
            throw new InvalidDataException($"{what} does not say where its blob is (content_offset and content_size_in_bytes).");
        if (offset < 0 || size < DeletionVectorBlob.Overhead || size > int.MaxValue)
            throw new InvalidDataException($"{what} has an invalid content_offset ({offset}) or content_size_in_bytes ({size}).");

        var resolved = resolver.Resolve(dv.FilePath);
        byte[] blob;
        var file = await resolved.FileSystem.OpenReadAsync(resolved.Path, cancellationToken).ConfigureAwait(false);
        await using (file.ConfigureAwait(false))
        {
            using var stored = await file.ReadAsync(new FileRange(offset, size), cancellationToken).ConfigureAwait(false);
            blob = stored.Memory.Span.Slice(0, (int)size).ToArray();
        }

        RoaringPositionBitmap positions;
        try
        {
            positions = DeletionVectorBlob.Decode(blob);
        }
        catch (InvalidDataException e)
        {
            throw new InvalidDataException($"{what}, at offset {offset}: {e.Message}", e);
        }

        if (positions.Count != dv.RecordCount)
            throw new InvalidDataException($"{what} deletes {positions.Count} rows; its entry's record_count says {dv.RecordCount}.");
        return positions;
    }
}
