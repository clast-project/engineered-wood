// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow.Ipc;
using EwCodec = EngineeredWood.Compression.CompressionCodec;
using EwDecompressor = EngineeredWood.Compression.Decompressor;

namespace EngineeredWood.Lance.Table.Deletions;

/// <summary>
/// Adapter that lets <see cref="ArrowFileReader"/> decompress its
/// per-buffer compressed payloads (LZ4-frame, ZSTD) by delegating to
/// <see cref="EwDecompressor"/>. Pylance's deletion <c>.arrow</c> files
/// are ZSTD-compressed Arrow IPC streams, so we have to plug in a
/// factory at reader-construction time or the reader throws "no
/// ICompressionCodecFactory has been configured". Other writers may use
/// LZ4_FRAME, which is decoded as the LZ4 frame format (#909).
/// </summary>
internal sealed class LanceArrowCompressionFactory : ICompressionCodecFactory
{
    public static LanceArrowCompressionFactory Instance { get; } = new();

    public ICompressionCodec CreateCodec(CompressionCodecType compressionCodecType)
        => CreateCodec(compressionCodecType, compressionLevel: null);

    public ICompressionCodec CreateCodec(CompressionCodecType compressionCodecType, int? compressionLevel)
        => compressionCodecType switch
        {
            CompressionCodecType.Zstd => new ZstdCodec(),
            CompressionCodecType.Lz4Frame => new Lz4FrameCodec(),
            _ => throw new NotSupportedException(
                $"Arrow IPC compression codec '{compressionCodecType}' is not supported."),
        };

    private sealed class ZstdCodec : ICompressionCodec
    {
        public int Decompress(ReadOnlyMemory<byte> source, Memory<byte> destination)
            => EwDecompressor.Decompress(EwCodec.Zstd, source.Span, destination.Span);

        public void Compress(ReadOnlyMemory<byte> source, Stream destination)
            => throw new NotSupportedException(
                "LanceArrowCompressionFactory is decompress-only; pylance deletion files are read, not written, through Arrow IPC.");

        public void Dispose() { }
    }

    private sealed class Lz4FrameCodec : ICompressionCodec
    {
        // Arrow IPC LZ4_FRAME is the LZ4 frame format, not a raw block (EwCodec.Lz4). An empty buffer, such
        // as the validity buffer of a column without nulls, is written as an empty body, not as a frame,
        // and the reader still passes it here.
        public int Decompress(ReadOnlyMemory<byte> source, Memory<byte> destination)
            => source.IsEmpty ? 0 : EwDecompressor.DecompressLz4Frame(source.Span, destination.Span);

        public void Compress(ReadOnlyMemory<byte> source, Stream destination)
            => throw new NotSupportedException(
                "LanceArrowCompressionFactory is decompress-only; pylance deletion files are read, not written, through Arrow IPC.");

        public void Dispose() { }
    }
}
