// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.IO.Hashing;
using EngineeredWood.Encodings;

namespace EngineeredWood.TableFormat;

/// <summary>
/// A stored deletion vector, as Delta Lake's file-backed DVs and Iceberg's <c>deletion-vector-v1</c> Puffin blobs
/// both store one, byte for byte: a 4-byte big-endian length, the magic <c>D1 D3 39 64</c>, a portable 64-bit
/// Roaring bitmap (<see cref="RoaringPositionBitmap"/>), and a big-endian CRC-32 of the magic and the bitmap. The
/// length counts the magic and the bitmap.
/// </summary>
/// <remarks>
/// What surrounds the blob stays with each format: Delta's version byte, descriptor and inline (Z85) form, and
/// Iceberg's Puffin file and manifest entry. Both formats locate a blob by offset and size and read only its
/// bytes, so an Iceberg DV may sit inside a Delta <c>.bin</c> file (Databricks' IcebergCompatV3 DVs do, at offset 1).
/// </remarks>
internal static class DeletionVectorBlob
{
    /// <summary>The magic, <c>0x6439D3D1</c>, stored little-endian as <c>D1 D3 39 64</c>.</summary>
    internal const uint Magic = 0x6439D3D1;

    /// <summary>The bytes of a blob that are not the bitmap: length, magic and CRC.</summary>
    internal const int Overhead = 12;

    private const int LengthSize = 4;
    private const int MagicSize = 4;
    private const int CrcSize = 4;

    /// <summary>The size of the blob that stores <paramref name="bitmap"/>.</summary>
    /// <exception cref="ArgumentException">The bitmap is too large for a blob's 4-byte length.</exception>
    internal static int EncodedLength(RoaringPositionBitmap bitmap)
    {
        if (bitmap is null)
            throw new ArgumentNullException(nameof(bitmap));
        if (bitmap.SerializedLength > int.MaxValue - Overhead)
            throw new ArgumentException(
                $"A {bitmap.SerializedLength}-byte bitmap does not fit in a deletion vector blob.", nameof(bitmap));
        return Overhead + bitmap.SerializedLength;
    }

    /// <summary>The blob storing <paramref name="bitmap"/>: length, magic, bitmap and checksum.</summary>
    internal static byte[] Encode(RoaringPositionBitmap bitmap)
    {
        var blob = new byte[EncodedLength(bitmap)];
        Encode(bitmap, blob);
        return blob;
    }

    /// <summary>
    /// Writes the blob storing <paramref name="bitmap"/> to the start of <paramref name="destination"/>, which must
    /// hold at least <see cref="EncodedLength"/> bytes.
    /// </summary>
    internal static void Encode(RoaringPositionBitmap bitmap, Span<byte> destination)
    {
        int size = EncodedLength(bitmap);
        if (destination.Length < size)
            throw new ArgumentException(
                $"The blob needs {size} bytes; the destination holds {destination.Length}.", nameof(destination));

        int length = MagicSize + bitmap.SerializedLength;
        BinaryPrimitives.WriteInt32BigEndian(destination, length);
        BinaryPrimitives.WriteUInt32LittleEndian(destination.Slice(LengthSize), Magic);
        bitmap.WriteTo(destination.Slice(LengthSize + MagicSize));
        BinaryPrimitives.WriteUInt32BigEndian(
            destination.Slice(LengthSize + length), Crc32.HashToUInt32(destination.Slice(LengthSize, length)));
    }

    /// <summary>
    /// The rows the blob <paramref name="blob"/> deletes. Takes ownership of <paramref name="blob"/>: the bitmap is
    /// read in place, so it must not change afterwards.
    /// </summary>
    /// <param name="blob">Exactly one blob: its length field must account for every byte.</param>
    /// <exception cref="InvalidDataException">
    /// The length field disagrees with the blob's size, the magic or the checksum is wrong, or the bitmap is malformed
    /// or overruns the checksum.
    /// </exception>
    internal static RoaringPositionBitmap Decode(byte[] blob)
    {
        if (blob is null)
            throw new ArgumentNullException(nameof(blob));
        if (blob.Length < Overhead)
            throw new InvalidDataException($"A deletion vector blob is at least {Overhead} bytes; this one is {blob.Length}.");

        int length = BinaryPrimitives.ReadInt32BigEndian(blob);
        if (length != blob.Length - LengthSize - CrcSize)
            throw new InvalidDataException(
                $"The deletion vector's stored length {length} does not match its size: {blob.Length} bytes hold " +
                $"{blob.Length - LengthSize - CrcSize} bytes of magic and bitmap.");

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(blob.AsSpan(LengthSize));
        if (magic != Magic)
            throw new InvalidDataException($"Invalid deletion vector magic 0x{magic:X8}, expected 0x{Magic:X8}.");

        uint expected = BinaryPrimitives.ReadUInt32BigEndian(blob.AsSpan(blob.Length - CrcSize));
        uint actual = Crc32.HashToUInt32(blob.AsSpan(LengthSize, length));
        if (actual != expected)
            throw new InvalidDataException(
                $"Deletion vector checksum mismatch (stored 0x{expected:X8}, computed 0x{actual:X8}).");

        var bitmap = RoaringPositionBitmap.Parse(blob, LengthSize + MagicSize, out int end);
        if (end > blob.Length - CrcSize)
            throw new InvalidDataException("The deletion vector's bitmap runs past its length into the checksum.");
        return bitmap;
    }
}
