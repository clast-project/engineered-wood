// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using K4os.Compression.LZ4;

namespace EngineeredWood.Compression;

/// <summary>
/// Decodes the <a href="https://github.com/lz4/lz4/blob/dev/doc/lz4_Frame_format.md">LZ4 frame
/// format</a> (magic <c>04 22 4D 18</c>) from one span into another. This is the format Arrow IPC calls
/// <c>LZ4_FRAME</c>; some Parquet writers (parquet-go) also use it under the deprecated <c>LZ4</c> codec.
/// </summary>
/// <remarks>
/// <para>Both block modes are decoded. In a frame with linked blocks (FLG bit 5 clear, the reference
/// library's default), a block's matches may reach up to 64 KiB back into the output of the blocks
/// before it, so each block is decoded with that output as its dictionary.</para>
/// <para>The header checksum is always verified, and the block and content checksums when the frame
/// carries them. A declared content size must match the decoded length. Concatenated frames are decoded
/// one after another, and skippable frames are passed over. A frame that names a preset dictionary is
/// refused, since no dictionary can be supplied.</para>
/// </remarks>
internal static class Lz4FrameDecoder
{
    /// <summary>The frame magic number. On disk: 04 22 4D 18.</summary>
    internal const uint FrameMagic = 0x184D2204;

    /// <summary>Skippable frames have magic numbers 0x184D2A50 to 0x184D2A5F.</summary>
    private const uint SkippableMagicMask = 0xFFFFFFF0;
    private const uint SkippableMagicBase = 0x184D2A50;

    /// <summary>How far back a linked block's matches can reach.</summary>
    private const int LinkedWindow = 64 * 1024;

    // FLG bits
    private const int FlgIndependentBlocks = 0x20;
    private const int FlgBlockChecksum = 0x10;
    private const int FlgContentSize = 0x08;
    private const int FlgContentChecksum = 0x04;
    private const int FlgReserved = 0x02;
    private const int FlgDictionaryId = 0x01;

    private const uint UncompressedBlockFlag = 0x80000000;

    /// <summary>Whether <paramref name="source"/> starts with an LZ4 frame or a skippable frame. The format
    /// permits a skippable frame first, though it discourages one.</summary>
    public static bool StartsWithFrame(ReadOnlySpan<byte> source)
    {
        if (source.Length < 4)
            return false;
        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(source);
        return magic == FrameMagic || (magic & SkippableMagicMask) == SkippableMagicBase;
    }

    /// <summary>
    /// Decodes every frame in <paramref name="source"/> into <paramref name="destination"/>.
    /// </summary>
    /// <returns>The number of bytes written to <paramref name="destination"/>.</returns>
    /// <exception cref="InvalidDataException">The data is not a valid LZ4 frame, a checksum or the
    /// declared content size does not match, or the output does not fit in
    /// <paramref name="destination"/>.</exception>
    /// <exception cref="NotSupportedException">A frame names a preset dictionary.</exception>
    public static int Decode(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        if (!StartsWithFrame(source))
            throw new InvalidDataException("Data does not start with an LZ4 frame or skippable frame magic number.");

        int srcOffset = 0;
        int dstOffset = 0;
        while (srcOffset < source.Length)
        {
            if (source.Length - srcOffset < 4)
                throw new InvalidDataException("LZ4 frame data has trailing bytes after the last frame.");

            uint magic = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(srcOffset));
            if ((magic & SkippableMagicMask) == SkippableMagicBase)
            {
                if (source.Length - srcOffset < 8)
                    throw new InvalidDataException("LZ4 skippable frame is truncated.");
                uint skip = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(srcOffset + 4));
                if (skip > (uint)(source.Length - srcOffset - 8))
                    throw new InvalidDataException("LZ4 skippable frame is truncated.");
                srcOffset += 8 + (int)skip;
                continue;
            }

            if (magic != FrameMagic)
                throw new InvalidDataException("LZ4 frame data has trailing bytes after the last frame.");

            DecodeFrame(source, ref srcOffset, destination, ref dstOffset);
        }

        return dstOffset;
    }

    /// <summary>
    /// Decodes <paramref name="source"/> as LZ4 frames if it starts with a frame magic number and
    /// decodes cleanly; otherwise returns <see langword="false"/>. For callers that guess among framings.
    /// </summary>
    public static bool TryDecode(ReadOnlySpan<byte> source, Span<byte> destination, out int bytesWritten)
    {
        bytesWritten = 0;
        if (!StartsWithFrame(source))
            return false;
        try
        {
            bytesWritten = Decode(source, destination);
            return true;
        }
        catch (InvalidDataException)
        {
            return false;
        }
        catch (NotSupportedException)
        {
            return false;
        }
    }

    private static void DecodeFrame(
        ReadOnlySpan<byte> source, ref int srcOffset, Span<byte> destination, ref int dstOffset)
    {
        // magic(4) FLG(1) BD(1) [content size(8)] [dictionary ID(4)] HC(1)
        int descriptorStart = srcOffset + 4;
        if (source.Length - descriptorStart < 3)
            throw new InvalidDataException("LZ4 frame header is truncated.");

        int flg = source[descriptorStart];
        int bd = source[descriptorStart + 1];

        if ((flg >> 6) != 1)
            throw new InvalidDataException($"LZ4 frame version {flg >> 6} is not supported (expected 1).");
        if ((flg & FlgReserved) != 0 || (bd & 0x8F) != 0)
            throw new InvalidDataException("LZ4 frame header has reserved bits set.");

        int blockMaxCode = (bd >> 4) & 0x7;
        if (blockMaxCode < 4)
            throw new InvalidDataException($"LZ4 frame block maximum size code {blockMaxCode} is invalid.");
        int blockMaxSize = 1 << (2 * blockMaxCode + 8); // 4 → 64 KiB, 5 → 256 KiB, 6 → 1 MiB, 7 → 4 MiB

        bool independent = (flg & FlgIndependentBlocks) != 0;
        bool hasBlockChecksum = (flg & FlgBlockChecksum) != 0;
        bool hasContentSize = (flg & FlgContentSize) != 0;
        bool hasContentChecksum = (flg & FlgContentChecksum) != 0;
        bool hasDictionaryId = (flg & FlgDictionaryId) != 0;

        int descriptorLength = 2 + (hasContentSize ? 8 : 0) + (hasDictionaryId ? 4 : 0);
        if (source.Length - descriptorStart < descriptorLength + 1)
            throw new InvalidDataException("LZ4 frame header is truncated.");

        ReadOnlySpan<byte> descriptor = source.Slice(descriptorStart, descriptorLength);
        byte headerChecksum = source[descriptorStart + descriptorLength];
        if (headerChecksum != (byte)(XxHash32.Hash(descriptor) >> 8))
            throw new InvalidDataException("LZ4 frame header checksum does not match.");

        ulong contentSize = hasContentSize ? BinaryPrimitives.ReadUInt64LittleEndian(descriptor.Slice(2)) : 0;
        if (hasDictionaryId)
        {
            uint dictionaryId = BinaryPrimitives.ReadUInt32LittleEndian(descriptor.Slice(hasContentSize ? 10 : 2));
            throw new NotSupportedException(
                $"LZ4 frame names preset dictionary {dictionaryId}; preset dictionaries are not supported.");
        }

        if (hasContentSize && contentSize > (ulong)(destination.Length - dstOffset))
            throw new InvalidDataException(
                $"LZ4 frame declares {contentSize} bytes of content, more than the {destination.Length - dstOffset} " +
                "bytes of space left in the destination.");

        srcOffset = descriptorStart + descriptorLength + 1;
        int frameStart = dstOffset;

        while (true)
        {
            if (source.Length - srcOffset < 4)
                throw new InvalidDataException("LZ4 frame is truncated: no end mark.");

            uint blockHeader = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(srcOffset));
            srcOffset += 4;
            if (blockHeader == 0)
                break; // end mark

            bool uncompressed = (blockHeader & UncompressedBlockFlag) != 0;
            int blockSize = (int)(blockHeader & ~UncompressedBlockFlag);
            if (blockSize > blockMaxSize)
                throw new InvalidDataException(
                    $"LZ4 frame block of {blockSize} bytes exceeds the frame's {blockMaxSize}-byte maximum.");
            if (source.Length - srcOffset < blockSize + (hasBlockChecksum ? 4 : 0))
                throw new InvalidDataException("LZ4 frame block is truncated.");

            ReadOnlySpan<byte> block = source.Slice(srcOffset, blockSize);
            srcOffset += blockSize;

            if (hasBlockChecksum)
            {
                uint expected = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(srcOffset));
                srcOffset += 4;
                if (XxHash32.Hash(block) != expected)
                    throw new InvalidDataException("LZ4 frame block checksum does not match.");
            }

            int room = destination.Length - dstOffset;
            if (uncompressed)
            {
                if (blockSize > room)
                    throw new InvalidDataException("LZ4 frame content does not fit in the destination.");
                block.CopyTo(destination.Slice(dstOffset));
                dstOffset += blockSize;
                continue;
            }

            Lz4BlockValidator.ThrowIfZeroMatchOffset(block);
            Span<byte> target = destination.Slice(dstOffset, Math.Min(room, blockMaxSize));
            int decoded;
            if (independent || dstOffset == frameStart)
            {
                decoded = LZ4Codec.Decode(block, target);
            }
            else
            {
                int windowStart = Math.Max(frameStart, dstOffset - LinkedWindow);
                decoded = LZ4Codec.Decode(block, target, destination.Slice(windowStart, dstOffset - windowStart));
            }

            if (decoded < 0)
                throw new InvalidDataException(
                    "LZ4 frame block is corrupt, or its content does not fit in the destination.");
            dstOffset += decoded;
        }

        int frameLength = dstOffset - frameStart;

        if (hasContentChecksum)
        {
            if (source.Length - srcOffset < 4)
                throw new InvalidDataException("LZ4 frame is truncated: no content checksum.");
            uint expected = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(srcOffset));
            srcOffset += 4;
            if (XxHash32.Hash(destination.Slice(frameStart, frameLength)) != expected)
                throw new InvalidDataException("LZ4 frame content checksum does not match.");
        }

        if (hasContentSize && (ulong)frameLength != contentSize)
            throw new InvalidDataException(
                $"LZ4 frame declares {contentSize} bytes of content but decoded {frameLength}.");
    }
}
