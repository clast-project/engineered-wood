// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// A read-only, seekable <see cref="Stream"/> over an <see cref="IRandomAccessFile"/>, for readers that take a stream
/// (the Avro container reader). Each read past what it holds fetches the next <see cref="ChunkSize"/> bytes.
/// </summary>
internal sealed class RandomAccessFileStream : Stream
{
    /// <summary>How many bytes one read of the file fetches, at most.</summary>
    internal const int ChunkSize = 1 << 20;

    private readonly IRandomAccessFile _file;
    private readonly bool _ownsFile;
    private readonly long _length;
    private long _position;
    private byte[] _chunk = [];
    private long _chunkStart;

    private RandomAccessFileStream(IRandomAccessFile file, bool ownsFile, long length)
    {
        _file = file;
        _ownsFile = ownsFile;
        _length = length;
    }

    /// <summary>A stream over <paramref name="file"/>, positioned at its start.</summary>
    public static async ValueTask<RandomAccessFileStream> OpenAsync(
        IRandomAccessFile file, bool ownsFile, CancellationToken cancellationToken)
    {
        long length = await file.GetLengthAsync(cancellationToken).ConfigureAwait(false);
        return new RandomAccessFileStream(file, ownsFile, length);
    }

    public override bool CanRead => true;
    public override bool CanSeek => true;
    public override bool CanWrite => false;
    public override long Length => _length;

    public override long Position
    {
        get => _position;
        set => Seek(value, SeekOrigin.Begin);
    }

    public override int Read(byte[] buffer, int offset, int count) =>
        ReadAsync(buffer.AsMemory(offset, count), CancellationToken.None).AsTask().GetAwaiter().GetResult();

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

#if NETSTANDARD2_0
    public ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
        ReadCoreAsync(buffer, cancellationToken);
#else
    public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
        ReadCoreAsync(buffer, cancellationToken);
#endif

    private async ValueTask<int> ReadCoreAsync(Memory<byte> buffer, CancellationToken cancellationToken)
    {
        if (buffer.Length == 0 || _position >= _length)
            return 0;
        if (_position < _chunkStart || _position >= _chunkStart + _chunk.Length)
        {
            int size = (int)Math.Min(ChunkSize, _length - _position);
            using var owner = await _file.ReadAsync(new FileRange(_position, size), cancellationToken).ConfigureAwait(false);
            _chunk = owner.Memory.Slice(0, size).ToArray();
            _chunkStart = _position;
        }
        int start = (int)(_position - _chunkStart);
        int count = Math.Min(buffer.Length, _chunk.Length - start);
        _chunk.AsMemory(start, count).CopyTo(buffer);
        _position += count;
        return count;
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        long position = origin switch
        {
            SeekOrigin.Begin => offset,
            SeekOrigin.Current => _position + offset,
            SeekOrigin.End => _length + offset,
            _ => throw new ArgumentOutOfRangeException(nameof(origin)),
        };
        if (position < 0)
            throw new IOException("Cannot seek before the start of the file.");
        _position = position;
        return position;
    }

    public override void Flush()
    {
    }

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && _ownsFile)
            _file.Dispose();
        base.Dispose(disposing);
    }
}
