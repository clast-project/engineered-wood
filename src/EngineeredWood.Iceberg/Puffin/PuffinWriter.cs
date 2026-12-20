// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Text.Encodings.Web;
using System.Text.Json;
using EngineeredWood.Compression;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Puffin;

/// <summary>
/// Writes a <a href="https://iceberg.apache.org/puffin-spec/">Puffin</a> file: blobs one after another, then the footer
/// describing them.
/// </summary>
/// <remarks>
/// <para>The file is laid out as <see cref="PuffinReader"/> reads it and as Iceberg Java 1.12's <c>PuffinWriter</c>
/// writes it: the magic <c>PFA1</c>, the blobs, and a footer of the magic, a JSON payload, the payload's size, four
/// bytes of flags (all clear) and the magic again. The payload is Java's too, key for key: a blob's
/// <c>compression-codec</c> and <c>properties</c>, and the file's <c>properties</c>, are left out when there are none.
/// The footer is stored uncompressed, and so are blobs unless written with <see cref="PuffinCompressionCodec.Zstd"/>:
/// a <c>deletion-vector-v1</c> blob must be.</para>
/// <para>Nothing is published until <see cref="CompleteAsync"/> succeeds; disposing the writer before then discards
/// the file. Not thread-safe.</para>
/// </remarks>
public sealed class PuffinWriter : IAsyncDisposable, IDisposable
{
    private static ReadOnlySpan<byte> Magic => "PFA1"u8;

    private const int MagicSize = 4;

    private readonly ISequentialFile _file;
    private readonly bool _ownsFile;
    private readonly List<PuffinBlob> _blobs = new();
    private bool _started;
    private bool _completed;
    private bool _faulted;
    private bool _disposed;

    /// <summary>Creates a writer of a Puffin file to <paramref name="file"/>, which must be empty.</summary>
    /// <param name="file">The file to write. Its position must be 0.</param>
    /// <param name="ownsFile">Whether disposing the writer disposes <paramref name="file"/>.</param>
    public PuffinWriter(ISequentialFile file, bool ownsFile = true)
    {
        _file = file ?? throw new ArgumentNullException(nameof(file));
        if (file.Position != 0)
            throw new ArgumentException($"A Puffin file starts at position 0; this file is at {file.Position}.", nameof(file));
        _ownsFile = ownsFile;
    }

    /// <summary>The blobs written so far, as the footer will describe them.</summary>
    public IReadOnlyList<PuffinBlob> Blobs => _blobs;

    /// <summary>Writes a blob, uncompressed, and returns its footer entry.</summary>
    /// <param name="type">The blob type, such as <c>deletion-vector-v1</c>.</param>
    /// <param name="fields">The ids of the fields the blob was computed from.</param>
    /// <param name="data">The blob's bytes.</param>
    /// <param name="properties">The blob's properties, or null for none.</param>
    /// <param name="snapshotId">The snapshot the blob was computed for, or -1 when it is written before one exists.</param>
    /// <param name="sequenceNumber">That snapshot's sequence number, or -1 likewise.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    public ValueTask<PuffinBlob> WriteBlobAsync(
        string type,
        IReadOnlyList<int> fields,
        ReadOnlyMemory<byte> data,
        IReadOnlyDictionary<string, string>? properties = null,
        long snapshotId = -1,
        long sequenceNumber = -1,
        CancellationToken cancellationToken = default) =>
        WriteBlobAsync(type, fields, data, PuffinCompressionCodec.None, properties, snapshotId, sequenceNumber, cancellationToken);

    /// <summary>Writes a blob, compressed with <paramref name="codec"/>, and returns its footer entry.</summary>
    /// <param name="type">The blob type, such as <c>apache-datasketches-theta-v1</c>.</param>
    /// <param name="fields">The ids of the fields the blob was computed from.</param>
    /// <param name="data">The blob's bytes, uncompressed.</param>
    /// <param name="codec">How to store the bytes. A <c>zstd</c> blob is a single frame that records its decompressed
    /// size, as Iceberg Java writes one (and as <see cref="PuffinReader"/> requires). A <c>deletion-vector-v1</c> blob
    /// must be stored uncompressed.</param>
    /// <param name="properties">The blob's properties, or null for none.</param>
    /// <param name="snapshotId">The snapshot the blob was computed for, or -1 when it is written before one exists.</param>
    /// <param name="sequenceNumber">That snapshot's sequence number, or -1 likewise.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    public async ValueTask<PuffinBlob> WriteBlobAsync(
        string type,
        IReadOnlyList<int> fields,
        ReadOnlyMemory<byte> data,
        PuffinCompressionCodec codec,
        IReadOnlyDictionary<string, string>? properties = null,
        long snapshotId = -1,
        long sequenceNumber = -1,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(type))
            throw new ArgumentException("A blob has a type.", nameof(type));
        if (fields is null)
            throw new ArgumentNullException(nameof(fields));
        if (codec is not (PuffinCompressionCodec.None or PuffinCompressionCodec.Zstd))
            throw new ArgumentOutOfRangeException(nameof(codec), codec, "Blobs are written uncompressed or with zstd.");
        if (codec != PuffinCompressionCodec.None && type == "deletion-vector-v1")
            throw new ArgumentException("A deletion-vector-v1 blob is stored uncompressed.", nameof(codec));
        ThrowIfUnusable();

        try
        {
            await StartAsync(cancellationToken).ConfigureAwait(false);
            ReadOnlyMemory<byte> stored = codec == PuffinCompressionCodec.Zstd ? Zstd(data.Span) : data;
            long offset = _file.Position;
            await _file.WriteAsync(stored, cancellationToken).ConfigureAwait(false);
            var blob = new PuffinBlob(
                type,
                fields.ToArray(),
                snapshotId,
                sequenceNumber,
                offset,
                stored.Length,
                CompressionCodec: codec == PuffinCompressionCodec.Zstd ? "zstd" : null,
                properties is null ? Empty : properties.ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal));
            _blobs.Add(blob);
            return blob;
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    /// <summary>
    /// Writes the footer and publishes the file. The file's size afterwards is the underlying file's
    /// <see cref="ISequentialFile.Position"/>.
    /// </summary>
    /// <param name="properties">The file's properties, such as <c>created-by</c>, or null for none.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <returns>The footer as written.</returns>
    public async ValueTask<PuffinFile> CompleteAsync(
        IReadOnlyDictionary<string, string>? properties = null, CancellationToken cancellationToken = default)
    {
        ThrowIfUnusable();
        try
        {
            await StartAsync(cancellationToken).ConfigureAwait(false);
            byte[] payload = Footer(_blobs, properties);
            var footer = new byte[MagicSize + payload.Length + 4 + 4 + MagicSize];
            Magic.CopyTo(footer);
            payload.CopyTo(footer, MagicSize);
            BinaryPrimitives.WriteInt32LittleEndian(footer.AsSpan(MagicSize + payload.Length), payload.Length);
            // Flags: all clear, so the payload is not compressed.
            Magic.CopyTo(footer.AsSpan(footer.Length - MagicSize));
            await _file.WriteAsync(footer, cancellationToken).ConfigureAwait(false);
            await _file.CompleteAsync(cancellationToken).ConfigureAwait(false);
            _completed = true;

            var fileProperties = properties is null
                ? Empty
                : properties.ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
            return new PuffinFile(_blobs.ToArray(), fileProperties, footer.Length);
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;
        _disposed = true;
        if (_ownsFile)
            await _file.DisposeAsync().ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed)
            return;
        _disposed = true;
        if (_ownsFile)
            _file.Dispose();
    }

    private static readonly IReadOnlyDictionary<string, string> Empty = new Dictionary<string, string>();

    /// <summary><paramref name="data"/> as one zstd frame, at the library's default level, as Java's
    /// <c>ZstdCompressor</c> writes it.</summary>
    private static byte[] Zstd(ReadOnlySpan<byte> data)
    {
        var buffer = new byte[Compressor.GetMaxCompressedLength(CompressionCodec.Zstd, data.Length)];
        int written = Compressor.Compress(CompressionCodec.Zstd, data, buffer);
        Array.Resize(ref buffer, written);
        return buffer;
    }

    private async ValueTask StartAsync(CancellationToken cancellationToken)
    {
        if (_started)
            return;
        await _file.WriteAsync(Magic.ToArray(), cancellationToken).ConfigureAwait(false);
        _started = true;
    }

    private void ThrowIfUnusable()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(PuffinWriter));
        if (_completed)
            throw new InvalidOperationException("The Puffin file is already complete.");
        if (_faulted)
            throw new InvalidOperationException("An earlier write to the Puffin file failed; dispose the writer.");
    }

    /// <summary>The footer payload, as Iceberg Java's <c>FileMetadataParser</c> writes it.</summary>
    internal static byte[] Footer(IReadOnlyList<PuffinBlob> blobs, IReadOnlyDictionary<string, string>? properties)
    {
        using var buffer = new MemoryStream();
        // Paths go into blob properties: written as UTF-8, as Java writes them, rather than escaped.
        using (var json = new Utf8JsonWriter(
            buffer, new JsonWriterOptions { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping }))
        {
            json.WriteStartObject();
            json.WriteStartArray("blobs");
            foreach (var blob in blobs)
            {
                json.WriteStartObject();
                json.WriteString("type", blob.Type);
                json.WriteStartArray("fields");
                foreach (int field in blob.Fields)
                    json.WriteNumberValue(field);
                json.WriteEndArray();
                json.WriteNumber("snapshot-id", blob.SnapshotId);
                json.WriteNumber("sequence-number", blob.SequenceNumber);
                json.WriteNumber("offset", blob.Offset);
                json.WriteNumber("length", blob.Length);
                if (blob.CompressionCodec is { } codec)
                    json.WriteString("compression-codec", codec);
                WriteProperties(json, blob.Properties);
                json.WriteEndObject();
            }
            json.WriteEndArray();
            WriteProperties(json, properties);
            json.WriteEndObject();
        }
        return buffer.ToArray();
    }

    private static void WriteProperties(Utf8JsonWriter json, IReadOnlyDictionary<string, string>? properties)
    {
        if (properties is null || properties.Count == 0)
            return;
        json.WriteStartObject("properties");
        foreach (var property in properties)
            json.WriteString(property.Key, property.Value);
        json.WriteEndObject();
    }
}
