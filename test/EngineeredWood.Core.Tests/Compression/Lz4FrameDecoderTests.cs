// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using EngineeredWood.Compression;
using K4os.Compression.LZ4.Streams;
using K4os.Hash.xxHash;

namespace EngineeredWood.Core.Tests.Compression;

/// <summary>
/// <see cref="Lz4FrameDecoder"/> against frames written by K4os.Compression.LZ4.Streams, an independent
/// LZ4 frame writer, in every FLG combination; K4os can't write a content size or dictionary ID, so those
/// are patched into its headers, as is corruption.
/// </summary>
public class Lz4FrameDecoderTests
{
    private const int Kib = 1024;

    /// <summary>300 KiB with a 1000-byte period: compressible, and its matches cross 64 KiB block edges,
    /// so linked blocks really do reach into the previous block.</summary>
    private static readonly byte[] Periodic = MakePeriodic(300 * Kib, 1000);

    /// <summary>Incompressible, so the writer stores blocks uncompressed (size high bit set).</summary>
    private static readonly byte[] Random = MakeRandom(200 * Kib, seed: 909);

    public static TheoryData<string, bool, int, bool, bool, bool> Settings()
    {
        var data = new TheoryData<string, bool, int, bool, bool, bool>();
        foreach (string input in new[] { "periodic", "random", "small", "empty" })
        foreach (bool chain in new[] { true, false })
        foreach (int blockSize in new[] { 64 * Kib, 256 * Kib })
        foreach (bool contentChecksum in new[] { false, true })
        foreach (bool blockChecksum in new[] { false, true })
        foreach (bool contentLength in new[] { false, true })
            data.Add(input, chain, blockSize, contentChecksum, blockChecksum, contentLength);
        return data;
    }

    [Theory]
    [MemberData(nameof(Settings))]
    public void Decodes_K4osFrame(
        string input, bool chain, int blockSize, bool contentChecksum, bool blockChecksum, bool contentLength)
    {
        byte[] expected = Input(input);
        byte[] frame = Encode(expected, new LZ4EncoderSettings
        {
            ChainBlocks = chain,
            BlockSize = blockSize,
            ContentChecksum = contentChecksum,
            BlockChecksum = blockChecksum,
        });
        if (contentLength)
            frame = WithContentSize(frame, (ulong)expected.Length);

        // The writer set the flags we asked for.
        byte flg = frame[4];
        Assert.Equal(!chain, (flg & 0x20) != 0);
        Assert.Equal(blockChecksum, (flg & 0x10) != 0);
        Assert.Equal(contentLength, (flg & 0x08) != 0);
        Assert.Equal(contentChecksum, (flg & 0x04) != 0);

        AssertDecodes(expected, frame);
    }

    [Fact]
    public void LinkedFrame_NeedsThePreviousBlocks()
    {
        // The frame the issue measured: linked 64 KiB blocks whose matches cross block edges. Decoding its
        // second block without the first block's output fails, so the linked path is really exercised.
        byte[] frame = Encode(Periodic, new LZ4EncoderSettings { ChainBlocks = true, BlockSize = 64 * Kib });
        int offset = 7; // magic, FLG, BD, HC
        uint first = BinaryPrimitives.ReadUInt32LittleEndian(frame.AsSpan(offset));
        Assert.Equal(0u, first & 0x80000000);
        offset += 4 + (int)first;
        uint second = BinaryPrimitives.ReadUInt32LittleEndian(frame.AsSpan(offset));
        Assert.Equal(0u, second & 0x80000000);
        byte[] scratch = new byte[64 * Kib];
        Assert.True(K4os.Compression.LZ4.LZ4Codec.Decode(frame.AsSpan(offset + 4, (int)second), scratch) < 0);

        AssertDecodes(Periodic, frame);
    }

    [Fact]
    public void EmptyFrame_DecodesToNothing()
    {
        byte[] frame = Encode([], new LZ4EncoderSettings());
        Assert.Equal(0, Decompressor.DecompressLz4Frame(frame, []));
        Assert.True(Lz4FrameDecoder.TryDecode(frame, [], out int written));
        Assert.Equal(0, written);
    }

    [Fact]
    public void ConcatenatedAndSkippableFrames_DecodeInOrder()
    {
        byte[] a = Encode(Periodic, new LZ4EncoderSettings { ChainBlocks = true });
        byte[] b = Encode(Random, new LZ4EncoderSettings { ContentChecksum = true });

        byte[] expected = [.. Periodic, .. Random];
        AssertDecodes(expected, [.. a, .. Skippable(0x184D2A5A, 5), .. b]);
    }

    [Fact]
    public void LeadingSkippableFrame_IsPassedOver()
    {
        // The format discourages a skippable frame first but permits one.
        byte[] frame = Encode(Periodic, new LZ4EncoderSettings { ChainBlocks = true });
        byte[] stream = [.. Skippable(0x184D2A50, 3), .. Skippable(0x184D2A5F, 0), .. frame];
        AssertDecodes(Periodic, stream);

        byte[] output = new byte[Periodic.Length];
        Assert.True(Lz4FrameDecoder.TryDecode(stream, output, out int written));
        Assert.Equal(Periodic.Length, written);
        Assert.Equal(Periodic.Length, Decompressor.Decompress(CompressionCodec.Lz4Hadoop, stream, output));
        Assert.Equal(Periodic, output);

        // Only skippable frames: no content.
        Assert.Equal(0, Decompressor.DecompressLz4Frame(Skippable(0x184D2A55, 4), []));
    }

    [Fact]
    public void TruncatedSkippableFrame_IsRejected()
    {
        byte[] skippable = Skippable(0x184D2A50, 10);
        AssertRejected(skippable.AsSpan(0, 6).ToArray(), 0, "skippable");
        AssertRejected(skippable.AsSpan(0, 12).ToArray(), 0, "skippable");
    }

    [Fact]
    public void DictionaryId_IsRefused()
    {
        byte[] frame = PatchDescriptor(
            Encode(Periodic, new LZ4EncoderSettings()),
            (flg, descriptor) => ((byte)(flg | 0x01), [.. descriptor, 0x78, 0x56, 0x34, 0x12]));

        var ex = Assert.Throws<NotSupportedException>(
            () => Decompressor.DecompressLz4Frame(frame, new byte[Periodic.Length]));
        Assert.Contains("305419896", ex.Message); // 0x12345678
        Assert.False(Lz4FrameDecoder.TryDecode(frame, new byte[Periodic.Length], out _));
    }

    [Fact]
    public void WrongHeaderChecksum_IsRejected()
    {
        byte[] frame = Encode(Periodic, new LZ4EncoderSettings());
        frame[6] ^= 0xFF;
        AssertRejected(frame, Periodic.Length, "header checksum");
    }

    [Fact]
    public void WrongBlockChecksum_IsRejected()
    {
        byte[] frame = Encode(Periodic, new LZ4EncoderSettings { BlockChecksum = true });
        int blockSize = (int)(BinaryPrimitives.ReadUInt32LittleEndian(frame.AsSpan(7)) & 0x7FFFFFFF);
        frame[7 + 4 + blockSize] ^= 0x01;
        AssertRejected(frame, Periodic.Length, "block checksum");
    }

    [Fact]
    public void WrongContentChecksum_IsRejected()
    {
        byte[] frame = Encode(Periodic, new LZ4EncoderSettings { ContentChecksum = true });
        frame[^1] ^= 0x01;
        AssertRejected(frame, Periodic.Length, "content checksum");
    }

    [Fact]
    public void WrongContentSize_IsRejected()
    {
        byte[] frame = WithContentSize(Encode(Periodic, new LZ4EncoderSettings()), (ulong)Periodic.Length - 1);
        AssertRejected(frame, Periodic.Length, "declares");
    }

    [Fact]
    public void DestinationTooSmall_IsRejected()
    {
        AssertRejected(Encode(Periodic, new LZ4EncoderSettings()), Periodic.Length - 1, "destination");
        AssertRejected(Encode(Random, new LZ4EncoderSettings()), Random.Length - 1, "destination");
        AssertRejected(
            WithContentSize(Encode(Periodic, new LZ4EncoderSettings()), (ulong)Periodic.Length),
            Periodic.Length - 1, "destination");
    }

    [Fact]
    public void Truncated_IsRejected()
    {
        byte[] frame = Encode(Periodic, new LZ4EncoderSettings());
        foreach (int length in new[] { 5, 7, 12, frame.Length / 2, frame.Length - 1 })
            AssertRejected(frame.AsSpan(0, length).ToArray(), Periodic.Length, null);
    }

    [Fact]
    public void TrailingGarbage_IsRejected()
    {
        byte[] frame = Encode(Periodic, new LZ4EncoderSettings());
        AssertRejected([.. frame, 1, 2, 3, 4, 5], Periodic.Length, "trailing");
    }

    [Fact]
    public void NotAFrame_IsRejected()
    {
        byte[] block = new byte[K4os.Compression.LZ4.LZ4Codec.MaximumOutputSize(Periodic.Length)];
        int n = K4os.Compression.LZ4.LZ4Codec.Encode(Periodic, block);
        AssertRejected(block.AsSpan(0, n).ToArray(), Periodic.Length, "magic");
    }

    [Fact]
    public void Lz4Hadoop_DecodesLinkedFrame()
    {
        // The deprecated Parquet LZ4 codec's frame fallback (parquet-go) shares the decoder, so it now reads
        // linked blocks, and an empty frame.
        byte[] frame = Encode(Periodic, new LZ4EncoderSettings { ChainBlocks = true, BlockSize = 64 * Kib });
        byte[] output = new byte[Periodic.Length];
        Assert.Equal(Periodic.Length, Decompressor.Decompress(CompressionCodec.Lz4Hadoop, frame, output));
        Assert.Equal(Periodic, output);

        Assert.Equal(0, Decompressor.Decompress(CompressionCodec.Lz4Hadoop, Encode([], new LZ4EncoderSettings()), []));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(15)]
    [InlineData(16)]
    [InlineData(17)]
    [InlineData(31)]
    [InlineData(32)]
    [InlineData(1000)]
    [InlineData(65537)]
    public void XxHash32_MatchesK4os(int length)
    {
        byte[] data = MakeRandom(length, seed: length);
        Assert.Equal(XXH32.DigestOf(data), XxHash32.Hash(data));
    }

    private static void AssertDecodes(byte[] expected, byte[] frame)
    {
        // Exactly sized, as Arrow IPC sizes it, and with room to spare.
        foreach (int slack in new[] { 0, 100 })
        {
            byte[] output = new byte[expected.Length + slack];
            Assert.Equal(expected.Length, Decompressor.DecompressLz4Frame(frame, output));
            Assert.True(expected.AsSpan().SequenceEqual(output.AsSpan(0, expected.Length)));
        }
    }

    private static void AssertRejected(byte[] frame, int destinationLength, string? messagePart)
    {
        var ex = Assert.Throws<InvalidDataException>(
            () => Decompressor.DecompressLz4Frame(frame, new byte[destinationLength]));
        if (messagePart is not null)
            Assert.Contains(messagePart, ex.Message);
        Assert.False(Lz4FrameDecoder.TryDecode(frame, new byte[destinationLength], out _));
    }

    private static byte[] Encode(byte[] data, LZ4EncoderSettings settings)
    {
        var ms = new MemoryStream();
        using (var encoder = LZ4Stream.Encode(ms, settings, leaveOpen: true))
            encoder.Write(data, 0, data.Length);
        return ms.ToArray();
    }

    /// <summary>A skippable frame with the given magic and <paramref name="length"/> bytes of user data.</summary>
    private static byte[] Skippable(uint magic, int length)
    {
        byte[] frame = new byte[8 + length];
        BinaryPrimitives.WriteUInt32LittleEndian(frame, magic);
        BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(4), (uint)length);
        for (int i = 0; i < length; i++)
            frame[8 + i] = (byte)(0xA0 + i);
        return frame;
    }

    /// <summary>Adds a content size to a frame's header: K4os can't write one.</summary>
    private static byte[] WithContentSize(byte[] frame, ulong contentSize)
        => PatchDescriptor(frame, (flg, descriptor) =>
        {
            Assert.Equal(0, flg & 0x09); // no content size or dictionary ID yet
            byte[] size = new byte[8];
            BinaryPrimitives.WriteUInt64LittleEndian(size, contentSize);
            return ((byte)(flg | 0x08), [.. descriptor, .. size]);
        });

    /// <summary>Rewrites a frame's FLG byte and descriptor (FLG through dictionary ID) and recomputes the
    /// header checksum with K4os's XXH32.</summary>
    private static byte[] PatchDescriptor(byte[] frame, Func<byte, byte[], (byte Flg, byte[] Descriptor)> patch)
    {
        byte flg = frame[4];
        int length = 2 + ((flg & 0x08) != 0 ? 8 : 0) + ((flg & 0x01) != 0 ? 4 : 0);
        byte[] descriptor = frame.AsSpan(4, length).ToArray();
        (byte newFlg, byte[] newDescriptor) = patch(flg, descriptor);
        newDescriptor[0] = newFlg;
        byte hc = (byte)(XXH32.DigestOf(newDescriptor) >> 8);
        return [.. frame.AsSpan(0, 4), .. newDescriptor, hc, .. frame.AsSpan(4 + length + 1)];
    }

    private static byte[] Input(string name) => name switch
    {
        "periodic" => Periodic,
        "random" => Random,
        "small" => MakePeriodic(4 * Kib, 100),
        "empty" => [],
        _ => throw new ArgumentOutOfRangeException(nameof(name)),
    };

    private static byte[] MakePeriodic(int length, int period)
    {
        byte[] pattern = MakeRandom(period, seed: period);
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++)
            data[i] = pattern[i % period];
        return data;
    }

    private static byte[] MakeRandom(int length, int seed)
    {
        byte[] data = new byte[length];
        new System.Random(seed).NextBytes(data);
        return data;
    }
}
