// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Compression;

/// <summary>
/// Walks the sequences of an <a href="https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md">LZ4
/// block</a> without decoding it, to find a match whose offset is 0.
/// </summary>
/// <remarks>
/// <para>The block format reserves offset 0. K4os.Compression.LZ4 before 1.3.9 accepts it
/// (<a href="https://github.com/MiloszKrajewski/K4os.Compression.LZ4/issues/118">K4os #118</a>): the match
/// then copies whatever bytes already sit at the current output position. When the destination is a
/// reused <see cref="System.Buffers.ArrayPool{T}"/> buffer, those are a previous renter's bytes, and the
/// decoded length is still right, so no size check notices. 1.3.9 refuses offset 0 but no longer ships a
/// netstandard2.0 build, so Core's netstandard2.0 build (the one .NET Framework gets) still uses 1.3.8,
/// and checks each block here before decoding it.</para>
/// <para>Each sequence is a token (high nibble: literal length, low nibble: match length - 4, a nibble of
/// 15 continued by bytes that add up until one is below 255), the literals, then a little-endian 2-byte
/// match offset and the match length's extra bytes. The last sequence ends after its literals and has no
/// offset. A structurally broken block is not judged here: the walk stops and leaves it to the decoder,
/// which refuses it.</para>
/// </remarks>
internal static class Lz4BlockValidator
{
    /// <summary>
    /// Whether this build checks blocks before decoding them. Only netstandard2.0 does: every other
    /// target uses K4os 1.3.9, which refuses offset 0 itself.
    /// </summary>
#if NETSTANDARD2_0
    internal const bool IsEnabled = true;
#else
    internal const bool IsEnabled = false;
#endif

    /// <summary>The message for a block refused for a zero offset.</summary>
    internal const string ZeroOffsetMessage = "LZ4 block has a match with offset 0, which the format reserves.";

    /// <summary>
    /// Whether some sequence of <paramref name="block"/> has a match offset of 0. Returns
    /// <see langword="false"/> for a block too malformed to walk to the end; the decoder refuses those.
    /// </summary>
    public static unsafe bool HasZeroMatchOffset(ReadOnlySpan<byte> block)
    {
        // Pointers, not span indexing: the walk is one long dependency chain through the block, and bounds
        // checks on every byte made it cost as much as the decode itself on blocks of short sequences (int32
        // columns, text). Measured on .NET Framework 4.8, x64: 59-71% of LZ4Codec.Decode's time on such
        // blocks, against 98-118% with span indexing; 3% on nearly-all-literal or nearly-all-match blocks.
        fixed (byte* start = block)
        {
            byte* ip = start;
            byte* end = start + block.Length;
            while (ip < end)
            {
                uint token = *ip++;

                nuint literals = token >> 4;
                if (literals == 15)
                {
                    uint b;
                    do
                    {
                        if (ip >= end)
                            return false;
                        b = *ip++;
                        literals += b;
                        // A literal run can't be longer than what's left of the block. Stopping here also
                        // keeps a 32-bit nuint from overflowing on a long run of 255s.
                        if (literals > (nuint)(end - ip))
                            return false;
                    }
                    while (b == 255);
                }

                if (literals > (nuint)(end - ip))
                    return false;
                ip += literals;

                if (ip == end)
                    return false; // the last sequence: literals only

                if (end - ip < 2)
                    return false;
                if ((ip[0] | ip[1]) == 0)
                    return true;
                ip += 2;

                if ((token & 0xF) == 15)
                {
                    uint b;
                    do
                    {
                        if (ip >= end)
                            return false;
                        b = *ip++;
                    }
                    while (b == 255);
                }
            }
        }

        // Ended right after a match: not a valid end of block, which the decoder will report.
        return false;
    }

    /// <summary>
    /// Throws <see cref="InvalidDataException"/> if this build checks blocks (<see cref="IsEnabled"/>) and
    /// <paramref name="block"/> has a match offset of 0.
    /// </summary>
    public static void ThrowIfZeroMatchOffset(ReadOnlySpan<byte> block)
    {
        if (IsEnabled && HasZeroMatchOffset(block))
            throw new InvalidDataException(ZeroOffsetMessage);
    }
}
