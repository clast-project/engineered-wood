// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using EngineeredWood.Encodings;

namespace EngineeredWood.DeltaLake.DeletionVectors;

/// <summary>
/// Reads a deletion vector's bitmap: Delta's RoaringBitmapArray, a 4-byte magic followed by a portable 64-bit
/// Roaring bitmap (<see cref="RoaringPositionBitmap"/>). Iceberg's <c>deletion-vector-v1</c> blob stores the
/// same magic and bitmap.
/// </summary>
internal static class RoaringBitmapReader
{
    /// <summary>
    /// Magic number for the "RoaringBitmapArray" format used by Delta Lake DVs: <c>0x6439D3D1</c>, stored
    /// little-endian as <c>D1 D3 39 64</c>.
    /// </summary>
    internal const uint RoaringBitmapArrayMagic = 1681511377;

    internal const int MagicLength = 4;

    /// <summary>
    /// Deserializes a RoaringBitmapArray (Delta Lake DV format: 4-byte magic + portable Roaring serialization)
    /// into the rows it deletes. Copies <paramref name="data"/>; the <see cref="Deserialize(byte[])"/> overload
    /// does not.
    /// </summary>
    public static RoaringPositionBitmap Deserialize(ReadOnlySpan<byte> data) => Deserialize(data.ToArray());

    /// <summary>
    /// Deserializes a RoaringBitmapArray into the rows it deletes, reading <paramref name="data"/> in place:
    /// the result keeps it, so the caller must not change it afterwards.
    /// </summary>
    public static RoaringPositionBitmap Deserialize(byte[] data)
    {
        if (data is null)
            throw new ArgumentNullException(nameof(data));
        if (data.Length < MagicLength)
            throw new DeltaFormatException(
                DeltaErrorCodes.InvalidDeletionVector, "Deletion vector data too short.");

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(data);
        if (magic != RoaringBitmapArrayMagic)
            throw new DeltaFormatException(
                DeltaErrorCodes.InvalidDeletionVector,
                $"Invalid deletion vector magic: 0x{magic:X8}, expected 0x{RoaringBitmapArrayMagic:X8}.");

        // Portable RoaringBitmapArray: int64 sub-bitmap count, then per sub-bitmap an int32 high-32-bit key +
        // a standard portable 32-bit CRoaring bitmap. This is the only accepted form — the writer emits it and
        // Spark / delta-kernel / Fabric all read and write it.
        try
        {
            return RoaringPositionBitmap.Parse(data, MagicLength, out _);
        }
        catch (InvalidDataException ex)
        {
            throw new DeltaFormatException(
                DeltaErrorCodes.InvalidDeletionVector, $"Invalid deletion vector: {ex.Message}", ex);
        }
    }
}
