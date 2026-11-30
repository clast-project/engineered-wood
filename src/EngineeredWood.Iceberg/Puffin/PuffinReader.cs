// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Text.Json;
using EngineeredWood.Compression;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Puffin;

/// <summary>
/// Reads a <a href="https://iceberg.apache.org/puffin-spec/">Puffin</a> file: the footer's description of its blobs,
/// and each blob's bytes, decompressed.
/// </summary>
/// <remarks>
/// <para>A file is the magic <c>PFA1</c>, the blobs, and a footer: the magic, a JSON payload, the payload's size, four
/// bytes of flags and the magic again. The payload is stored as it is or, when flag bit 0 is set, as one LZ4 frame;
/// a flag this reader does not know is refused, as Iceberg Java refuses it. A blob is stored as it is or compressed
/// with <c>lz4</c> or <c>zstd</c>, each a single frame that records its decompressed size.</para>
/// <para>A deletion vector is not read through the footer: its manifest entry gives the blob's offset and size, and
/// Iceberg reads just those bytes. The reader of a table's rows does the same.</para>
/// </remarks>
public sealed class PuffinReader : IAsyncDisposable, IDisposable
{
    /// <summary>The magic that starts a Puffin file and starts and ends its footer: <c>PFA1</c>.</summary>
    private static ReadOnlySpan<byte> Magic => "PFA1"u8;

    private const int MagicSize = 4;

    // The footer's fixed tail: payload size, flags, magic.
    private const int TailSize = 12;

    private const int FooterPayloadCompressed = 1; // byte 0, bit 0

    private readonly IRandomAccessFile _file;
    private readonly bool _ownsFile;
    private PuffinFile? _metadata;

    /// <summary>Creates a reader of <paramref name="file"/>.</summary>
    /// <param name="file">The Puffin file.</param>
    /// <param name="ownsFile">Whether disposing the reader disposes <paramref name="file"/>.</param>
    public PuffinReader(IRandomAccessFile file, bool ownsFile = true)
    {
        _file = file ?? throw new ArgumentNullException(nameof(file));
        _ownsFile = ownsFile;
    }

    /// <summary>The file's footer: its blobs and properties. Read once, then kept.</summary>
    /// <exception cref="InvalidDataException">The file is not a valid Puffin file.</exception>
    /// <exception cref="NotSupportedException">The footer payload is compressed with a codec other than LZ4.</exception>
    public async ValueTask<PuffinFile> ReadFileMetadataAsync(CancellationToken cancellationToken = default)
    {
        if (_metadata is not null)
            return _metadata;

        long fileLength = await _file.GetLengthAsync(cancellationToken).ConfigureAwait(false);
        if (fileLength < MagicSize + MagicSize + TailSize)
            throw new InvalidDataException(
                $"A Puffin file is at least {MagicSize + MagicSize + TailSize} bytes; this one is {fileLength}.");

        int payloadSize;
        int flags;
        using (var tail = await _file.ReadAsync(new FileRange(fileLength - TailSize, TailSize), cancellationToken)
            .ConfigureAwait(false))
        {
            var bytes = tail.Memory.Span.Slice(0, TailSize);
            CheckMagic(bytes.Slice(8), fileLength - MagicSize);
            payloadSize = BinaryPrimitives.ReadInt32LittleEndian(bytes);
            flags = BinaryPrimitives.ReadInt32LittleEndian(bytes.Slice(4));
        }

        long footerSize = (long)MagicSize + payloadSize + TailSize;
        // The footer follows the file's leading magic, at the least.
        if (payloadSize < 0 || footerSize > fileLength - MagicSize)
            throw new InvalidDataException(
                $"The Puffin footer's payload size {payloadSize} does not fit in a file of {fileLength} bytes.");
        if ((flags & ~FooterPayloadCompressed) != 0)
            throw new InvalidDataException($"The Puffin footer sets flags 0x{flags:X8}; only bit 0 (an LZ4-compressed payload) is defined.");

        long footerStart = fileLength - footerSize;
        byte[] payload;
        using (var footer = await _file.ReadAsync(new FileRange(footerStart, MagicSize + payloadSize), cancellationToken)
            .ConfigureAwait(false))
        {
            var bytes = footer.Memory.Span.Slice(0, MagicSize + payloadSize);
            CheckMagic(bytes, footerStart);
            payload = (flags & FooterPayloadCompressed) != 0
                ? Decompress("lz4", bytes.Slice(MagicSize), "the footer payload")
                : bytes.Slice(MagicSize).ToArray();
        }

        return _metadata = ParseFooter(payload, footerStart, footerSize);
    }

    /// <summary>The bytes of <paramref name="blob"/>, decompressed.</summary>
    /// <exception cref="InvalidDataException">
    /// The blob's bytes are not where the footer says, or do not decompress to the size their frame records.
    /// </exception>
    /// <exception cref="NotSupportedException">The blob's codec is not <c>lz4</c> or <c>zstd</c>.</exception>
    public async ValueTask<byte[]> ReadBlobAsync(PuffinBlob blob, CancellationToken cancellationToken = default)
    {
        if (blob is null)
            throw new ArgumentNullException(nameof(blob));
        var metadata = await ReadFileMetadataAsync(cancellationToken).ConfigureAwait(false);
        long footerStart = await _file.GetLengthAsync(cancellationToken).ConfigureAwait(false) - metadata.FooterSize;
        if (blob.Offset < MagicSize || blob.Length < 0 || blob.Offset > footerStart - blob.Length)
            throw new InvalidDataException(
                $"The {blob.Type} blob at offset {blob.Offset}, {blob.Length} bytes, is not between the file's magic and its footer.");
        if (blob.CompressionCodec is { } codec)
            ThrowIfUnknownCodec(codec, blob.Type);

        using var stored = await _file.ReadAsync(new FileRange(blob.Offset, blob.Length), cancellationToken)
            .ConfigureAwait(false);
        var bytes = stored.Memory.Span.Slice(0, checked((int)blob.Length));
        return blob.CompressionCodec is { } c ? Decompress(c, bytes, $"the {blob.Type} blob") : bytes.ToArray();
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_ownsFile)
            _file.Dispose();
    }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => _ownsFile ? _file.DisposeAsync() : default;

    private static void CheckMagic(ReadOnlySpan<byte> bytes, long offset)
    {
        if (!bytes.Slice(0, MagicSize).SequenceEqual(Magic))
            throw new InvalidDataException($"Not a Puffin file: no magic PFA1 at offset {offset}.");
    }

    private static void ThrowIfUnknownCodec(string codec, string what)
    {
        if (codec is not ("lz4" or "zstd"))
            throw new NotSupportedException($"The {what} blob is compressed with '{codec}'; Puffin defines only lz4 and zstd.");
    }

    /// <summary>
    /// Decompresses one frame of <paramref name="codec"/> to the size it records. That size is checked against the most
    /// the stored bytes can decompress to before anything is allocated, so a few bytes of header cannot claim gigabytes.
    /// </summary>
    private static byte[] Decompress(string codec, ReadOnlySpan<byte> stored, string what)
    {
        try
        {
            var kind = codec == "zstd" ? CompressionCodec.Zstd : CompressionCodec.Lz4;
            int size = kind == CompressionCodec.Zstd
                ? Decompressor.GetDecompressedLength(CompressionCodec.Zstd, stored)
                : Lz4ContentSize(stored, what);
            if (size > Decompressor.MaxDecompressedLength(kind, stored.Length))
                throw new InvalidDataException(
                    $"{what}'s {codec} frame records {size} bytes, more than its {stored.Length} stored bytes can hold.");

            var data = new byte[size];
            int written = kind == CompressionCodec.Zstd
                ? Decompressor.Decompress(CompressionCodec.Zstd, stored, data)
                : Lz4FrameDecoder.Decode(stored, data);
            if (written != data.Length)
                throw new InvalidDataException($"{what} decompressed to {written} bytes, not the {data.Length} its frame records.");
            return data;
        }
        catch (Exception e) when (e is not InvalidDataException and not NotSupportedException)
        {
            // OverflowException included: a zstd frame recording more than 2 GiB.
            throw new InvalidDataException($"{what} does not decompress as {codec}: {e.Message}", e);
        }
    }

    /// <summary>The content size an LZ4 frame's header records; Puffin requires one.</summary>
    private static int Lz4ContentSize(ReadOnlySpan<byte> frame, string what)
    {
        const int ContentSizeFlag = 0x08;
        if (frame.Length < 7 || BinaryPrimitives.ReadUInt32LittleEndian(frame) != Lz4FrameDecoder.FrameMagic)
            throw new InvalidDataException($"{what} is not an LZ4 frame.");
        if ((frame[4] & ContentSizeFlag) == 0 || frame.Length < 14)
            throw new InvalidDataException($"{what}'s LZ4 frame does not record its content size, which Puffin requires.");
        ulong size = BinaryPrimitives.ReadUInt64LittleEndian(frame.Slice(6));
        if (size > int.MaxValue)
            throw new InvalidDataException($"{what} decompresses to {size} bytes, past the 2 GiB a blob can hold.");
        return (int)size;
    }

    private static PuffinFile ParseFooter(byte[] payload, long footerStart, long footerSize)
    {
        try
        {
            using var document = JsonDocument.Parse(payload);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
                throw new InvalidDataException("The Puffin footer payload is not a JSON object.");
            if (!root.TryGetProperty("blobs", out var blobsElement) || blobsElement.ValueKind != JsonValueKind.Array)
                throw new InvalidDataException("The Puffin footer payload has no 'blobs' list.");

            var blobs = new List<PuffinBlob>();
            foreach (var element in blobsElement.EnumerateArray())
            {
                var fields = new List<int>();
                foreach (var field in Required(element, "fields", JsonValueKind.Array).EnumerateArray())
                    fields.Add(field.GetInt32());
                string? codec = element.TryGetProperty("compression-codec", out var c) && c.ValueKind != JsonValueKind.Null
                    ? c.GetString()
                    : null;
                var blob = new PuffinBlob(
                    Required(element, "type", JsonValueKind.String).GetString()!,
                    fields,
                    Required(element, "snapshot-id", JsonValueKind.Number).GetInt64(),
                    Required(element, "sequence-number", JsonValueKind.Number).GetInt64(),
                    Required(element, "offset", JsonValueKind.Number).GetInt64(),
                    Required(element, "length", JsonValueKind.Number).GetInt64(),
                    codec,
                    Properties(element));
                if (blob.Offset < MagicSize || blob.Length < 0 || blob.Offset > footerStart - blob.Length)
                    throw new InvalidDataException(
                        $"The footer places a {blob.Type} blob at offset {blob.Offset}, {blob.Length} bytes, outside the " +
                        $"blobs' area [{MagicSize}, {footerStart}).");
                blobs.Add(blob);
            }

            return new PuffinFile(blobs, Properties(root), footerSize);
        }
        catch (Exception e) when (e is JsonException or FormatException or InvalidOperationException)
        {
            throw new InvalidDataException($"The Puffin footer payload is not valid: {e.Message}", e);
        }
    }

    private static JsonElement Required(JsonElement element, string name, JsonValueKind kind)
    {
        if (!element.TryGetProperty(name, out var value) || value.ValueKind != kind)
            throw new InvalidDataException($"A Puffin blob's '{name}' is missing or is not a {kind.ToString().ToLowerInvariant()}.");
        return value;
    }

    private static Dictionary<string, string> Properties(JsonElement element)
    {
        var properties = new Dictionary<string, string>(StringComparer.Ordinal);
        if (!element.TryGetProperty("properties", out var p) || p.ValueKind == JsonValueKind.Null)
            return properties;
        if (p.ValueKind != JsonValueKind.Object)
            throw new InvalidDataException("Puffin 'properties' is not a JSON object.");
        foreach (var property in p.EnumerateObject())
            properties[property.Name] = property.Value.GetString()
                ?? throw new InvalidDataException($"Puffin property '{property.Name}' is null.");
        return properties;
    }
}
