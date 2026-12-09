// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers;
using System.Buffers.Binary;
using EngineeredWood.Compression;
using K4os.Compression.LZ4;
using K4os.Hash.xxHash;

namespace EngineeredWood.Core.Tests.Compression;

/// <summary>
/// K4os.Compression.LZ4 #118: a match with the reserved offset 0 copies whatever already sits at the output
/// position, so decoding into a reused pool buffer leaks a previous renter's bytes at the right length.
/// net472 loads Core's netstandard2.0 build, which uses K4os 1.3.8 and so refuses such blocks itself
/// (<see cref="Lz4BlockValidator"/>); net10.0 and later load K4os 1.3.9, which refuses them.
/// </summary>
public class Lz4ZeroOffsetTests
{
    private const byte Marker = 0xEE;

    private static readonly byte[] Literals = "ABCDEFGH"u8.ToArray();

    /// <summary>8 literals, a 15-byte match at offset 0, then 5 final literals: 28 bytes. K4os 1.3.8
    /// replicates the 4 bytes already at the output position across the match, so the destination's old
    /// bytes come back at the right length. (1.3.8's literal copy runs in 8-byte steps: with literal runs
    /// that aren't a multiple of 8, it overwrites some or all of those bytes with input bytes first.)</summary>
    private static readonly byte[] ZeroOffsetBlock =
    [
        0x8B, .. Literals, 0x00, 0x00,
        0x50, (byte)'v', (byte)'w', (byte)'x', (byte)'y', (byte)'z',
    ];

    private const int ZeroOffsetBlockLength = 28;

    // --- the validator itself, on every target ---------------------------------------------------------

    public static TheoryData<string, byte[]> ZeroOffsetBlocks() => new()
    {
        { "#118 reproducer", ZeroOffsetBlock },
        { "no literals first", [0x0B, 0x00, 0x00, 0x50, 1, 2, 3, 4, 5] },
        {
            // 20 literals (15 + 5) and a match length of 15 + 255 + 3 before the zero offset is reached
            // in the second sequence: both length extensions are walked.
            "after extended lengths",
            [
                0xFF, 5, .. Bytes(20, 0x10), 0x01, 0x00, 0xFF, 3,
                0x10, (byte)'q', 0x00, 0x00,
                0x50, 1, 2, 3, 4, 5,
            ]
        },
        { "zero offset is the last thing in the block", [0x10, (byte)'q', 0x00, 0x00] },
    };

    [Theory]
    [MemberData(nameof(ZeroOffsetBlocks))]
    public void Validator_FindsZeroOffset(string name, byte[] block)
    {
        _ = name;
        Assert.True(Lz4BlockValidator.HasZeroMatchOffset(block));
    }

    public static TheoryData<string, byte[]> CleanBlocks() => new()
    {
        { "empty span", [] },
        { "empty block", [0x00] },
        { "literal-only block", [0x50, 1, 2, 3, 4, 5] },
        { "literal-only block, extended length", [0xF0, 0x00, .. Bytes(15, 0x20)] },
        { "literal-only block, length extension of 255", [0xF0, 0xFF, 0x00, .. Bytes(270, 0x30)] },
        { "a match, then final literals", [0x40, 1, 2, 3, 4, 0x04, 0x00, 0x50, 1, 2, 3, 4, 5] },
        // Ends right after a match, with no final literals. Not a valid block, but not this check's
        // business: the decoder refuses it.
        { "ends after a match", [0x40, 1, 2, 3, 4, 0x04, 0x00] },
        { "ends after a match's length extension", [0x4F, 1, 2, 3, 4, 0x04, 0x00, 0xFF, 0x01] },
        // Truncated mid-sequence: the walk stops, and the decoder refuses it.
        { "truncated literal length", [0xF0, 0xFF] },
        { "truncated literals", [0x50, 1, 2] },
        { "truncated offset", [0x10, 1, 0x00] },
        { "truncated match length", [0x1F, 1, 0x01, 0x00, 0xFF] },
    };

    [Theory]
    [MemberData(nameof(CleanBlocks))]
    public void Validator_PassesBlockWithoutZeroOffset(string name, byte[] block)
    {
        _ = name;
        Assert.False(Lz4BlockValidator.HasZeroMatchOffset(block));
    }

    [Theory]
    [InlineData("periodic", false)]
    [InlineData("periodic", true)]
    [InlineData("random", false)]
    [InlineData("runs", false)]
    [InlineData("runs", true)]
    [InlineData("mixed", false)]
    [InlineData("mixed", true)]
    public void Validator_PassesK4osEncodedBlocks(string input, bool highCompression)
    {
        byte[] data = Input(input);
        byte[] block = Encode(data, highCompression);
        Assert.False(Lz4BlockValidator.HasZeroMatchOffset(block));

        // And every path decodes them as before.
        byte[] output = new byte[data.Length];
        Assert.Equal(data.Length, Decompressor.Decompress(CompressionCodec.Lz4, block, output));
        Assert.Equal(data, output);
    }

    [Fact]
    public void IsEnabled_OnlyWhereK4osAcceptsZeroOffset()
    {
        // The check runs in exactly the builds whose K4os decodes the #118 block.
        byte[] output = new byte[ZeroOffsetBlockLength];
        int decoded = LZ4Codec.Decode(ZeroOffsetBlock, output);
        Assert.Equal(Lz4BlockValidator.IsEnabled, decoded == ZeroOffsetBlockLength);
        if (!Lz4BlockValidator.IsEnabled)
            Assert.True(decoded < 0);
    }

    // --- each decode path refuses the block ------------------------------------------------------------

    [Fact]
    public void RawLz4_RefusesZeroOffset()
    {
        var ex = Assert.Throws<InvalidDataException>(
            () => Decompressor.Decompress(CompressionCodec.Lz4, ZeroOffsetBlock, new byte[ZeroOffsetBlockLength]));
        AssertOurMessageWhereEnabled(ex);
    }

    [Fact]
    public void HadoopLz4_RefusesZeroOffset()
    {
        // Hadoop framing passes its header checks, the block fails, and the fallbacks fail too: the frame
        // decoder sees no magic, and the raw block decoder's first sequence reads the header's size bytes.
        byte[] framed = HadoopFramed(ZeroOffsetBlock, ZeroOffsetBlockLength);
        var ex = Assert.Throws<InvalidDataException>(
            () => Decompressor.Decompress(CompressionCodec.Lz4Hadoop, framed, new byte[ZeroOffsetBlockLength]));
        AssertOurMessageWhereEnabled(ex);
    }

    [Fact]
    public void HadoopLz4_StillDecodesCleanBlocks()
    {
        byte[] data = Input("mixed");
        byte[] framed = HadoopFramed(Encode(data, highCompression: false), data.Length);
        byte[] output = new byte[data.Length];
        Assert.Equal(data.Length, Decompressor.Decompress(CompressionCodec.Lz4Hadoop, framed, output));
        Assert.Equal(data, output);
    }

    [Fact]
    public void Frame_RefusesZeroOffset_IndependentBlock()
    {
        byte[] frame = Frame(linked: false, ZeroOffsetBlock);
        var ex = Assert.Throws<InvalidDataException>(
            () => Decompressor.DecompressLz4Frame(frame, new byte[ZeroOffsetBlockLength]));
        AssertOurMessageWhereEnabled(ex);
        Assert.False(Lz4FrameDecoder.TryDecode(frame, new byte[ZeroOffsetBlockLength], out _));
    }

    [Fact]
    public void Frame_RefusesZeroOffset_LinkedBlockWithDictionary()
    {
        // The second block of a linked frame is decoded with the first block's output as its dictionary
        // (the LZ4Codec.Decode overload with a window), and must be refused too.
        byte[] first = [0xF0, 0x01, .. Bytes(16, 0x40)]; // 16 literals
        byte[] frame = Frame(linked: true, first, ZeroOffsetBlock);
        var ex = Assert.Throws<InvalidDataException>(
            () => Decompressor.DecompressLz4Frame(frame, new byte[16 + ZeroOffsetBlockLength]));
        AssertOurMessageWhereEnabled(ex);

        // The first block alone is fine, so it's the second that's refused.
        byte[] output = new byte[16];
        Assert.Equal(16, Decompressor.DecompressLz4Frame(Frame(linked: true, first), output));
        Assert.Equal(Bytes(16, 0x40), output);
    }

    [Fact]
    public void Frame_ViaHadoopFallback_RefusesZeroOffset()
    {
        byte[] frame = Frame(linked: false, ZeroOffsetBlock);
        Assert.Throws<InvalidDataException>(
            () => Decompressor.Decompress(CompressionCodec.Lz4Hadoop, frame, new byte[ZeroOffsetBlockLength]));
    }

    [Fact]
    public void EveryLiteralRunLength_IsRefused()
    {
        // 1.3.8 leaks a different number of old bytes for each literal run length before the match, and
        // none for some: whichever it is, the block is refused.
        for (int literals = 0; literals <= 40; literals++)
        {
            var block = new List<byte> { (byte)((Math.Min(literals, 15) << 4) | 0x0B) };
            if (literals >= 15)
                block.Add((byte)(literals - 15));
            block.AddRange(Bytes(literals, 0x10));
            block.AddRange([0x00, 0x00, 0x50, 1, 2, 3, 4, 5]);
            byte[] bytes = [.. block];
            int length = literals + 15 + 5;

            Assert.True(Lz4BlockValidator.HasZeroMatchOffset(bytes));
            Assert.Throws<InvalidDataException>(
                () => Decompressor.Decompress(CompressionCodec.Lz4, bytes, Seeded(length)));
            Assert.Throws<InvalidDataException>(
                () => Decompressor.DecompressLz4Frame(Frame(linked: false, bytes), Seeded(length)));
        }

        static byte[] Seeded(int length)
        {
            byte[] buffer = new byte[length];
            buffer.AsSpan().Fill(Marker);
            return buffer;
        }
    }

    // --- a seeded pool never reaches the output ---------------------------------------------------------

    public static TheoryData<string> Paths() => new() { "raw", "hadoop", "frame", "linked frame" };

    [Theory]
    [MemberData(nameof(Paths))]
    public void SeededPool_NeverReachesTheOutput(string path)
    {
        // A private pool, so another test's rentals can't interfere: seed a buffer with the marker, return
        // it, and rent it back, as a page reader does between pages.
        var pool = ArrayPool<byte>.Create();
        byte[] seeded = pool.Rent(64);
        seeded.AsSpan().Fill(Marker);
        pool.Return(seeded);
        byte[] destination = pool.Rent(64);
        Assert.Same(seeded, destination);

        byte[] prefix = Bytes(16, 0x40);
        int length = path == "linked frame" ? prefix.Length + ZeroOffsetBlockLength : ZeroOffsetBlockLength;
        byte[] source = path switch
        {
            "raw" => ZeroOffsetBlock,
            "hadoop" => HadoopFramed(ZeroOffsetBlock, ZeroOffsetBlockLength),
            "frame" => Frame(linked: false, ZeroOffsetBlock),
            "linked frame" => Frame(linked: true, [0xF0, 0x01, .. prefix], ZeroOffsetBlock),
            _ => throw new ArgumentOutOfRangeException(nameof(path)),
        };

        // No decode returns, so no caller ever sees the buffer's contents as output.
        Assert.Throws<InvalidDataException>(() =>
        {
            Span<byte> target = destination.AsSpan(0, length);
            if (path is "raw" or "hadoop")
                Decompressor.Decompress(path == "raw" ? CompressionCodec.Lz4 : CompressionCodec.Lz4Hadoop, source, target);
            else
                Decompressor.DecompressLz4Frame(source, target);
        });
    }

    [Fact]
    public void SeededPool_WouldLeakThroughUnguardedK4os()
    {
        // The hazard the guard closes, shown against whichever K4os this target loads: 1.3.8 decodes the
        // block at full length with marker bytes in it; 1.3.9 refuses it.
        var pool = ArrayPool<byte>.Create();
        byte[] seeded = pool.Rent(64);
        seeded.AsSpan().Fill(Marker);
        pool.Return(seeded);
        byte[] destination = pool.Rent(64);

        int decoded = LZ4Codec.Decode(ZeroOffsetBlock, destination.AsSpan(0, ZeroOffsetBlockLength));
        if (Lz4BlockValidator.IsEnabled)
        {
            Assert.Equal(ZeroOffsetBlockLength, decoded);
            Assert.Equal(
                [.. Literals, .. Enumerable.Repeat(Marker, 15), (byte)'v', (byte)'w', (byte)'x', (byte)'y', (byte)'z'],
                destination.AsSpan(0, decoded).ToArray());
        }
        else
        {
            Assert.True(decoded < 0);
        }
    }

    // --- edge cases decode exactly as K4os decodes them -------------------------------------------------

    public static TheoryData<string, byte[], int> EdgeBlocks() => new()
    {
        // (name, block, expected length; -1 = refused)
        { "empty block", [0x00], -1 }, // K4os 1.3.8 and 1.3.9 both refuse it
        { "literal-only block", [0x50, 1, 2, 3, 4, 5], 5 },
        { "literal-only block, extended length", [0xF0, 0x00, .. Bytes(15, 0x20)], 15 },
        { "ends at a sequence boundary", [0x40, 1, 2, 3, 4, 0x04, 0x00, 0x50, 1, 2, 3, 4, 5], 13 },
        { "ends after a match", [0x40, 1, 2, 3, 4, 0x04, 0x00], -1 },
    };

    [Theory]
    [MemberData(nameof(EdgeBlocks))]
    public void EdgeBlocks_DecodeAsBefore(string name, byte[] block, int expected)
    {
        _ = name;
        byte[] reference = new byte[64];
        int k4os = LZ4Codec.Decode(block, reference);
        Assert.Equal(expected, k4os < 0 ? -1 : k4os);

        byte[] output = new byte[64];
        if (expected < 0)
        {
            Assert.Throws<InvalidDataException>(() => Decompressor.Decompress(CompressionCodec.Lz4, block, output));
            Assert.Throws<InvalidDataException>(
                () => Decompressor.DecompressLz4Frame(Frame(linked: false, block), output));
            return;
        }

        Assert.Equal(expected, Decompressor.Decompress(CompressionCodec.Lz4, block, output));
        Assert.Equal(reference, output);

        Array.Clear(output, 0, output.Length);
        Assert.Equal(expected, Decompressor.DecompressLz4Frame(Frame(linked: false, block), output));
        Assert.Equal(reference, output);
    }

    [Fact]
    public void EmptySource_DecodesAsK4osDoes()
    {
        int k4os = LZ4Codec.Decode(ReadOnlySpan<byte>.Empty, new byte[16]);
        if (k4os < 0)
            Assert.Throws<InvalidDataException>(() => Decompressor.Decompress(CompressionCodec.Lz4, [], new byte[16]));
        else
            Assert.Equal(k4os, Decompressor.Decompress(CompressionCodec.Lz4, [], new byte[16]));
    }

    // --- helpers ----------------------------------------------------------------------------------------

    private static void AssertOurMessageWhereEnabled(InvalidDataException ex)
    {
        if (Lz4BlockValidator.IsEnabled)
            Assert.Equal(Lz4BlockValidator.ZeroOffsetMessage, ex.Message);
    }

    private static byte[] HadoopFramed(byte[] block, int decompressedLength)
    {
        byte[] framed = new byte[8 + block.Length];
        BinaryPrimitives.WriteUInt32BigEndian(framed, (uint)decompressedLength);
        BinaryPrimitives.WriteUInt32BigEndian(framed.AsSpan(4), (uint)block.Length);
        block.CopyTo(framed, 8);
        return framed;
    }

    /// <summary>A version-1 frame of 64 KiB compressed blocks, no checksums, no content size.</summary>
    private static byte[] Frame(bool linked, params byte[][] blocks)
    {
        byte[] descriptor = [(byte)(0x40 | (linked ? 0 : 0x20)), 0x40];
        var frame = new List<byte> { 0x04, 0x22, 0x4D, 0x18 };
        frame.AddRange(descriptor);
        frame.Add((byte)(XXH32.DigestOf(descriptor) >> 8));
        byte[] size = new byte[4];
        foreach (byte[] block in blocks)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(size, (uint)block.Length);
            frame.AddRange(size);
            frame.AddRange(block);
        }
        frame.AddRange(new byte[4]); // end mark
        return [.. frame];
    }

    private static byte[] Encode(byte[] data, bool highCompression)
    {
        byte[] block = new byte[LZ4Codec.MaximumOutputSize(data.Length)];
        int n = LZ4Codec.Encode(data, block, highCompression ? LZ4Level.L12_MAX : LZ4Level.L00_FAST);
        Assert.True(n > 0);
        return block.AsSpan(0, n).ToArray();
    }

    private static byte[] Bytes(int length, byte start)
    {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++)
            data[i] = (byte)(start + i);
        return data;
    }

    private static byte[] Input(string name)
    {
        var random = new System.Random(118);
        switch (name)
        {
            case "periodic":
            {
                byte[] pattern = new byte[1000];
                random.NextBytes(pattern);
                byte[] data = new byte[200 * 1024];
                for (int i = 0; i < data.Length; i++)
                    data[i] = pattern[i % pattern.Length];
                return data;
            }
            case "random":
            {
                byte[] data = new byte[100 * 1024];
                random.NextBytes(data);
                return data;
            }
            case "runs":
            {
                // Long runs of one byte: long matches at offset 1, with match-length extensions of 255.
                byte[] data = new byte[100 * 1024];
                for (int i = 0; i < data.Length; i++)
                    data[i] = (byte)(i / 3000);
                return data;
            }
            case "mixed":
            {
                // Random stretches (long literal runs) between copies of earlier stretches (matches).
                byte[] data = new byte[150 * 1024];
                int pos = 0;
                while (pos < data.Length)
                {
                    int n = Math.Min(data.Length - pos, random.Next(1, 600));
                    if (pos >= n && random.Next(2) == 0)
                    {
                        Array.Copy(data, random.Next(0, pos - n + 1), data, pos, n);
                    }
                    else
                    {
                        byte[] stretch = new byte[n];
                        random.NextBytes(stretch);
                        stretch.CopyTo(data, pos);
                    }
                    pos += n;
                }
                return data;
            }
            default:
                throw new ArgumentOutOfRangeException(nameof(name));
        }
    }
}
