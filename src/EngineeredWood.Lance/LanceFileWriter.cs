// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;
using EngineeredWood.IO;
using EngineeredWood.Lance.Format;
using EngineeredWood.Lance.Proto;
using EngineeredWood.Lance.Proto.Encodings.V20;
using EngineeredWood.Lance.Proto.Encodings.V21;
using EngineeredWood.Lance.Proto.V2;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;

namespace EngineeredWood.Lance;

/// <summary>
/// Writer for v2.0, v2.1 and v2.2 Lance files (v2.2 by default; the v2.0 path is in
/// <c>LanceFileWriter.V20.cs</c>). Phase 13 MVP: produces a single-file
/// (no Lance dataset wrapper, no manifest) Lance file containing
/// one or more columns of either fixed-width primitives
/// (<see cref="sbyte"/>, <see cref="short"/>, <see cref="int"/>,
/// <see cref="long"/> and unsigned counterparts, <see cref="float"/>,
/// <see cref="double"/>) or variable-length strings/binary, nullable
/// or not, packed into a single MiniBlockLayout page per column with
/// as many chunks as needed (each chunk capped at 32 KB by the v2.1
/// chunk-meta word). Fixed-width columns use <see cref="Proto.Encodings.V21.Flat"/> value
/// compression; strings/binary use <see cref="Proto.Encodings.V21.Variable"/> with
/// Flat(u32) offsets.
///
/// <para><b>What this writer covers</b>:</para>
/// <list type="bullet">
///   <item>v2.1 file envelope: page buffers → column metadata blobs →
///   CMO table → FileDescriptor (global buffer 0) → GBO table →
///   40-byte footer + <c>"LANC"</c> magic.</item>
///   <item><see cref="MiniBlockLayout"/> with <c>num_buffers=1</c>,
///   <c>layers=[ALL_VALID_ITEM]</c> for null-free columns or
///   <c>layers=[NULLABLE_ITEM]</c> with <c>def_compression=Flat(16)</c>
///   for nullable ones; single chunk, no rep.</item>
///   <item>Schema: top-level primitive leaves with sequential field
///   ids.</item>
/// </list>
///
/// <para><b>What's deferred</b>:</para>
/// <list type="bullet">
///   <item>Booleans (bit-packed encoding, not byte-aligned).</item>
///   <item>Lists, structs, FSL.</item>
///   <item>Other value encodings (FullZip, Bitpacking, FSST,
///   Dictionary, ByteStreamSplit, ...).</item>
///   <item>Multi-page columns (Lance splits at the page boundary too,
///   typically once a page approaches its preferred size). Right now
///   we always emit exactly one page per column.</item>
///   <item>Lance dataset wrapper (manifest, fragments, _versions/).</item>
///   <item>Cloud / multipart upload — only <see cref="ISequentialFile"/>
///   to a local file or memory.</item>
/// </list>
/// </summary>
public sealed partial class LanceFileWriter : IAsyncDisposable
{
    private const int MiniBlockAlignment = 8;

    // pylance aligns page-buffer file positions to 64 bytes (the typical
    // local-disk minimum-read sector for lance-rs). lance-rs's reader
    // assumes this alignment when computing buffer ranges, and panics on
    // unaligned input — so we mirror it.
    private const int PageBufferAlignment = 64;

    private readonly ISequentialFile _file;
    private readonly bool _ownsFile;
    private readonly LanceVersion _version;
    private readonly LanceCompressionScheme _compression;
    private readonly List<Proto.Field> _fields = new();
    private readonly List<ColumnMetadata> _columns = new();
    private long _totalRows = -1;
    private long _finalSizeBytes = -1;
    private bool _finalized;
    private bool _disposed;

    /// <summary>
    /// Schema fields accumulated from per-column writes, in declaration
    /// order. Stable after <see cref="FinishAsync"/>; read by
    /// <c>LanceDatasetWriter</c> when building a dataset manifest.
    /// </summary>
    internal IReadOnlyList<Proto.Field> SchemaFields => _fields;

    /// <summary>
    /// Number of rows written to the file (matches the row count of every
    /// column). <c>0</c> if no columns have been added yet.
    /// </summary>
    internal long TotalRows => Math.Max(0L, _totalRows);

    /// <summary>
    /// Total file size in bytes after <see cref="FinishAsync"/>; <c>-1</c>
    /// before finish completes.
    /// </summary>
    internal long FinalSizeBytes => _finalSizeBytes;

    /// <summary>
    /// The file's Lance version: the one the writer was created with, or
    /// <see cref="LanceVersion.V2_2"/> by default. A 2.0 writer reports
    /// <see cref="LanceVersion.V2_0"/> whichever 2.0 numbering it was given,
    /// and writes the footer's legacy (0, 3) numbers, as lance does.
    /// </summary>
    public LanceVersion Version => _version;

    private LanceFileWriter(
        ISequentialFile file, bool ownsFile, LanceVersion? version,
        LanceCompressionScheme compression)
    {
        _file = file;
        _ownsFile = ownsFile;
        _version = ResolveVersion(version, compression);
        _compression = compression;
    }

    /// <summary>
    /// Creates a writer over a caller-provided <see cref="ISequentialFile"/>.
    /// The caller controls the file's lifetime when <paramref name="ownsFile"/>
    /// is <c>false</c>. <paramref name="compression"/> controls per-chunk
    /// value-buffer compression; see <see cref="LanceCompressionScheme"/>.
    /// <paramref name="version"/> is the file version; see
    /// <see cref="ResolveVersion"/>.
    /// </summary>
    public static LanceFileWriter Create(
        ISequentialFile file, bool ownsFile = false,
        LanceCompressionScheme compression = LanceCompressionScheme.None,
        LanceVersion? version = null)
    {
        if (file is null) throw new ArgumentNullException(nameof(file));
        return new LanceFileWriter(file, ownsFile, version, compression);
    }

    /// <summary>
    /// Creates a writer that emits to <paramref name="path"/> on the local
    /// filesystem, overwriting any existing file. The returned writer owns
    /// the underlying file handle. <paramref name="compression"/> controls
    /// per-chunk value-buffer compression; see <see cref="LanceCompressionScheme"/>.
    /// <paramref name="version"/> is the file version; see
    /// <see cref="ResolveVersion"/>.
    /// </summary>
    public static async ValueTask<LanceFileWriter> CreateAsync(
        string path, CancellationToken cancellationToken = default,
        LanceCompressionScheme compression = LanceCompressionScheme.None,
        LanceVersion? version = null)
    {
        ResolveVersion(version, compression);  // validate before creating the file
        var fs = new EngineeredWood.IO.Local.LocalTableFileSystem(
            System.IO.Path.GetDirectoryName(System.IO.Path.GetFullPath(path))!);
        var seq = await fs.CreateAsync(
            System.IO.Path.GetFileName(path), overwrite: true, cancellationToken).ConfigureAwait(false);
        return new LanceFileWriter(seq, ownsFile: true, version, compression);
    }

    /// <summary>
    /// The file version. With <paramref name="version"/> null it is
    /// <see cref="LanceVersion.V2_2"/>, the version pylance writes by default
    /// since 12.0.0 and lance 14's <c>stable</c> alias. pylance reads v2.2
    /// files from 2.0.0 on; pass <see cref="LanceVersion.V2_1"/> for readers
    /// back to pylance 0.33. A v2.1 file can't hold a Map column, since
    /// pylance reads maps only from v2.2 files. <see cref="LanceVersion.V2_0"/>
    /// (or its legacy numbering <see cref="LanceVersion.V2_0_Legacy"/>) writes
    /// the older v2.0 encodings, for 2.0 datasets; it takes no compression and
    /// can't hold a Map column or a struct with nulls.
    /// </summary>
    private static LanceVersion ResolveVersion(LanceVersion? version, LanceCompressionScheme compression)
    {
        LanceVersion v = version ?? LanceVersion.V2_2;
        if (v.IsV2_0)
        {
            if (compression != LanceCompressionScheme.None)
                throw new NotSupportedException(
                    $"LanceFileWriter writes Lance 2.0 files uncompressed only; got compression {compression}.");
            return LanceVersion.V2_0;
        }
        if (!v.IsV2_1 && !v.IsV2_2)
            throw new ArgumentOutOfRangeException(
                nameof(version), v, "LanceFileWriter writes Lance v2.0, v2.1 and v2.2 files only.");
        return v;
    }

    private static CompressiveEncoding FlatEncoding(int bitsPerValue) =>
        new() { Flat = new Proto.Encodings.V21.Flat { BitsPerValue = (ulong)bitsPerValue } };

    /// <summary>
    /// ZSTD-compress every chunk's value buffer in-place (as a new array
    /// of <see cref="PageChunk"/>). Each chunk's <c>ValueBuf</c> is
    /// replaced with a single ZSTD frame; the rep / def streams are
    /// preserved verbatim. Used when wrapping a Flat value encoding in
    /// <c>General(ZSTD, Flat(...))</c>.
    /// </summary>
    private static IReadOnlyList<PageChunk> CompressFlatChunksZstd(
        IReadOnlyList<PageChunk> chunks)
    {
        var result = new PageChunk[chunks.Count];
        for (int c = 0; c < chunks.Count; c++)
        {
            var src = chunks[c].ValueBuf;
            int maxOut = EngineeredWood.Compression.Compressor
                .GetMaxCompressedLength(EngineeredWood.Compression.CompressionCodec.Zstd, src.Length);
            byte[] scratch = new byte[maxOut];
            int actual = EngineeredWood.Compression.Compressor.Compress(
                EngineeredWood.Compression.CompressionCodec.Zstd, src, scratch);
            byte[] compressed = new byte[actual];
            new ReadOnlySpan<byte>(scratch, 0, actual).CopyTo(compressed);
            result[c] = new PageChunk(
                chunks[c].ItemStart, chunks[c].ItemCount, compressed,
                RepLevels: chunks[c].RepLevels, DefLevels: chunks[c].DefLevels);
        }
        return result;
    }

    /// <summary>
    /// Test-only: write a non-nullable <see cref="int"/> column whose values
    /// are split across multiple pages. Each entry of
    /// <paramref name="valuesPerPage"/> becomes one page; the column ends up
    /// with <c>valuesPerPage.Count</c> pages and a row count equal to the
    /// total. Lets tests deterministically exercise the multi-page reader
    /// path the public typed Write methods don't currently expose.
    /// </summary>
    internal Task WriteInt32ColumnPagedAsync(
        string name, IReadOnlyList<int[]> valuesPerPage,
        CancellationToken cancellationToken = default)
    {
        if (_version.IsV2_0)
            return WriteColumnAsync(
                name, valuesPerPage.Select(v => (IArrowArray)new Int32Array.Builder().AppendRange(v).Build()).ToList(),
                cancellationToken);
        var pageBytes = new byte[valuesPerPage.Count][];
        for (int i = 0; i < valuesPerPage.Count; i++)
            pageBytes[i] = MemoryMarshal.AsBytes(valuesPerPage[i].AsSpan()).ToArray();
        return WriteFlatPagedColumnAsync(name, "int32", bytesPerValue: 4, pageBytes, cancellationToken);
    }

    /// <summary>
    /// Test-only: write a non-nullable string column whose values are split
    /// across multiple pages. Each <see cref="StringArray"/> in
    /// <paramref name="pagesValues"/> becomes one page.
    /// </summary>
    internal async Task WriteStringColumnPagedAsync(
        string name, IReadOnlyList<StringArray> pagesValues,
        CancellationToken cancellationToken = default)
    {
        if (_version.IsV2_0)
        {
            await WriteColumnAsync(name, pagesValues.Cast<IArrowArray>().ToList(), cancellationToken)
                .ConfigureAwait(false);
            return;
        }
        ThrowIfFinalized();
        int totalItems = 0;
        foreach (var p in pagesValues) totalItems += p.Length;
        if (_totalRows < 0) _totalRows = totalItems;
        else if (_totalRows != totalItems)
            throw new ArgumentException(
                $"Column '{name}' has {totalItems} rows but earlier columns have {_totalRows}.",
                nameof(pagesValues));

        var valueEncoding = new CompressiveEncoding
        {
            Variable = new Proto.Encodings.V21.Variable
            {
                Offsets = new CompressiveEncoding
                {
                    Flat = new Proto.Encodings.V21.Flat { BitsPerValue = 32 },
                },
            },
        };

        var pageProtos = new List<ColumnMetadata.Types.Page>(pagesValues.Count);
        foreach (var arr in pagesValues)
        {
            int pageRows = arr.Length;
            // Re-use the same Variable chunking algorithm via a helper.
            var chunks = new List<PageChunk>();
            int idx = 0;
            while (idx < pageRows)
            {
                int items = 0;
                int dataBytes = 0;
                while (idx + items < pageRows)
                {
                    int newCount = items + 1;
                    int newDataBytes = dataBytes + arr.GetBytes(idx + items).Length;
                    int valueBufLen = (newCount + 1) * sizeof(uint) + newDataBytes;
                    int total = ChunkTotalBytes(newCount, valueBufLen, hasDef: false);
                    if (total > MaxChunkBytes) break;
                    items = newCount;
                    dataBytes = newDataBytes;
                }
                if (items == 0)
                    throw new InvalidOperationException(
                        $"Variable item at index {idx} alone exceeds chunk budget.");
                bool isLast = idx + items == pageRows;
                int finalItems = isLast ? items : Pow2Floor(items);
                byte[] valueBuf = BuildVariableChunkValueBuffer(arr, idx, finalItems);
                chunks.Add(new PageChunk(idx, finalItems, valueBuf));
                idx += finalItems;
            }

            var page = await BuildAndWritePageAsync(
                valueEncoding, pageRows, chunks,
                new[] { RepDefLayer.RepdefAllValidItem }, cancellationToken)
                .ConfigureAwait(false);
            pageProtos.Add(page);
        }

        RegisterColumn(name, "string", valueEncoding, pageProtos);
    }

    /// <summary>Append a non-nullable <see cref="sbyte"/> column.</summary>
    public Task WriteInt8ColumnAsync(string name, ReadOnlySpan<sbyte> values, CancellationToken cancellationToken = default)
        => WriteFlatPageAsync(name, "int8", 1, values.Length, MemoryMarshal.AsBytes(values).ToArray(), null, 0, cancellationToken);

    /// <summary>Append a non-nullable <see cref="byte"/> column.</summary>
    public Task WriteUInt8ColumnAsync(string name, ReadOnlySpan<byte> values, CancellationToken cancellationToken = default)
        => WriteFlatPageAsync(name, "uint8", 1, values.Length, values.ToArray(), null, 0, cancellationToken);

    /// <summary>Append a non-nullable <see cref="short"/> column.</summary>
    public Task WriteInt16ColumnAsync(string name, ReadOnlySpan<short> values, CancellationToken cancellationToken = default)
        => WriteFlatPageAsync(name, "int16", 2, values.Length, MemoryMarshal.AsBytes(values).ToArray(), null, 0, cancellationToken);

    /// <summary>Append a non-nullable <see cref="ushort"/> column.</summary>
    public Task WriteUInt16ColumnAsync(string name, ReadOnlySpan<ushort> values, CancellationToken cancellationToken = default)
        => WriteFlatPageAsync(name, "uint16", 2, values.Length, MemoryMarshal.AsBytes(values).ToArray(), null, 0, cancellationToken);

    /// <summary>
    /// Append a non-nullable <see cref="int"/> column to the file.
    /// Every column added must have the same length as the first; the
    /// length becomes the file's row count.
    /// </summary>
    public Task WriteInt32ColumnAsync(string name, ReadOnlySpan<int> values, CancellationToken cancellationToken = default)
        => WriteFlatPageAsync(name, "int32", 4, values.Length, MemoryMarshal.AsBytes(values).ToArray(), null, 0, cancellationToken);

    /// <summary>Append a non-nullable <see cref="uint"/> column.</summary>
    public Task WriteUInt32ColumnAsync(string name, ReadOnlySpan<uint> values, CancellationToken cancellationToken = default)
        => WriteFlatPageAsync(name, "uint32", 4, values.Length, MemoryMarshal.AsBytes(values).ToArray(), null, 0, cancellationToken);

    /// <summary>Append a non-nullable <see cref="long"/> column.</summary>
    public Task WriteInt64ColumnAsync(string name, ReadOnlySpan<long> values, CancellationToken cancellationToken = default)
        => WriteFlatPageAsync(name, "int64", 8, values.Length, MemoryMarshal.AsBytes(values).ToArray(), null, 0, cancellationToken);

    /// <summary>Append a non-nullable <see cref="ulong"/> column.</summary>
    public Task WriteUInt64ColumnAsync(string name, ReadOnlySpan<ulong> values, CancellationToken cancellationToken = default)
        => WriteFlatPageAsync(name, "uint64", 8, values.Length, MemoryMarshal.AsBytes(values).ToArray(), null, 0, cancellationToken);

    /// <summary>Append a non-nullable <see cref="float"/> (Float32) column.</summary>
    public Task WriteFloatColumnAsync(string name, ReadOnlySpan<float> values, CancellationToken cancellationToken = default)
        => WriteFlatPageAsync(name, "float", 4, values.Length, MemoryMarshal.AsBytes(values).ToArray(), null, 0, cancellationToken);

    /// <summary>Append a non-nullable <see cref="double"/> (Float64) column.</summary>
    public Task WriteDoubleColumnAsync(string name, ReadOnlySpan<double> values, CancellationToken cancellationToken = default)
        => WriteFlatPageAsync(name, "double", 8, values.Length, MemoryMarshal.AsBytes(values).ToArray(), null, 0, cancellationToken);

    /// <summary>
    /// Append an Apache Arrow column. Supported types:
    /// fixed-width primitives (Int8/16/32/64, UInt8/16/32/64, Float,
    /// Double) plus variable-length <see cref="StringArray"/> and
    /// <see cref="BinaryArray"/>. The array's null bitmap (if any) is
    /// converted to a Lance <c>NULLABLE_ITEM</c> def buffer; if the array
    /// has no nulls the page uses <c>ALL_VALID_ITEM</c>.
    /// </summary>
    public Task WriteColumnAsync(string name, IArrowArray array, CancellationToken cancellationToken = default)
    {
        if (array is null) throw new ArgumentNullException(nameof(array));
        ThrowIfUnrepresentable(name, array.Data.DataType);
        if (_version.IsV2_0) return WriteV20ColumnAsync(name, array, cancellationToken);

        var rebased = RebaseForWrite(array);
        if (ReferenceEquals(rebased, array))
            return WriteColumnCoreAsync(name, array, cancellationToken);
        return KeepAliveAsync(WriteColumnCoreAsync(name, rebased, cancellationToken), array);
    }

    /// <summary>
    /// <paramref name="array"/> in the layout the 2.1/2.2 encoders read (#1015): every node at offset 0, every
    /// offsets buffer starting at 0, every child exactly its parent's rows. The encoders index buffers from
    /// slot 0, so a sliced array would otherwise be written with its validity, values or children taken from
    /// the wrong rows. Unsliced input is returned as is. A rebased array is a view onto the source's memory
    /// that does not keep it alive (see <see cref="ZeroOffsetView"/>), so the caller must root the source
    /// until the write is done.
    /// </summary>
    private static IArrowArray RebaseForWrite(IArrowArray array)
    {
        if (ZeroOffsetView.IsZeroOffset(array))
            return array;
        if (ZeroOffsetView.TrySlice(array, 0, array.Length) is { } view)
            return view;

        // The view rebases every type this writer accepts. It declines only a node that reports nulls without
        // a bitmap, and types (dictionary, views, unions) the dispatch goes on to refuse; gather those.
        var identity = new int[array.Length];
        for (int i = 0; i < identity.Length; i++)
            identity[i] = i;
        return ArrowCompute.Take(array, identity);
    }

    private static async Task KeepAliveAsync(Task write, IArrowArray source)
    {
        await write.ConfigureAwait(false);
        GC.KeepAlive(source);
    }

    private Task WriteColumnCoreAsync(string name, IArrowArray array, CancellationToken cancellationToken)
    {
        // StringArray inherits from BinaryArray, so test it first; the only
        // wire-level difference is the schema's logical_type string.
        if (array is StringArray sa)
            return WriteVariableColumnAsync(name, "string", sa, cancellationToken);
        if (array is BinaryArray ba)
            return WriteVariableColumnAsync(name, "binary", ba, cancellationToken);
        if (array is BooleanArray boolArr)
            return WriteBoolColumnAsync(name, boolArr, cancellationToken);
        if (array is StructArray sarr)
            return WriteStructColumnAsync(name, sarr, cancellationToken);
        if (array is FixedSizeListArray fsl)
            return WriteFixedSizeListColumnAsync(name, fsl, cancellationToken);
        // Decimal128 and Decimal256 derive from FixedSizeBinaryType, so they
        // match the FSB pattern below — but the schema's logical_type must be
        // "decimal:{width}:{precision}:{scale}", not "fixed_size_binary:N".
        // Dispatch them first so the FSB fallback only sees true FSB columns.
        if (array is Decimal128Array dec128)
        {
            var dt = (Decimal128Type)dec128.Data.DataType;
            return WriteFixedWidthFlatColumnAsync(
                name, $"decimal:128:{dt.Precision}:{dt.Scale}", dt.ByteWidth,
                dec128, cancellationToken);
        }
        if (array is Decimal256Array dec256)
        {
            var dt = (Decimal256Type)dec256.Data.DataType;
            return WriteFixedWidthFlatColumnAsync(
                name, $"decimal:256:{dt.Precision}:{dt.Scale}", dt.ByteWidth,
                dec256, cancellationToken);
        }
        if (array is Apache.Arrow.Arrays.FixedSizeBinaryArray fsb)
        {
            int width = ((FixedSizeBinaryType)fsb.Data.DataType).ByteWidth;
            return WriteFixedWidthFlatColumnAsync(
                name, $"fixed_size_binary:{width}", width, fsb, cancellationToken);
        }
        // MapArray extends ListArray, so dispatch on it FIRST: a list-of-
        // struct shape with 2 leaves (key + value), parent logical_type
        // "map", v2.2 file version.
        if (array is MapArray mapArr)
            return WriteMapColumnAsync(name, mapArr, cancellationToken);
        if (array is ListArray list)
        {
            int[] offsets = list.ValueOffsets.Slice(0, list.Length + 1).ToArray();
            return WriteListColumnCommonAsync(
                name, parentLogical: "list",
                outerLength: list.Length, outerNullCount: list.NullCount,
                outerValidity: ExtractValidityBitmap(list),
                outerOffsets: offsets, innerValues: list.Values,
                listType: (Apache.Arrow.Types.ListType)list.Data.DataType,
                cancellationToken);
        }
        if (array is LargeListArray largeList)
        {
            // Large lists use i64 offsets, but Lance's leaf encoding only ever
            // sees one page worth of visible items at a time — well under 2^31.
            // Narrow each offset to int; throw if the column genuinely exceeds it.
            var srcOffsets = largeList.ValueOffsets.Slice(0, largeList.Length + 1);
            int[] offsets = new int[srcOffsets.Length];
            for (int i = 0; i < srcOffsets.Length; i++)
                offsets[i] = checked((int)srcOffsets[i]);
            return WriteListColumnCommonAsync(
                name, parentLogical: "large_list",
                outerLength: largeList.Length, outerNullCount: largeList.NullCount,
                outerValidity: ExtractValidityBitmap(largeList),
                outerOffsets: offsets, innerValues: largeList.Values,
                listType: ((LargeListType)largeList.Data.DataType),
                cancellationToken);
        }

        var (logicalType, bytesPerValue, valueBytes) = array switch
        {
            Int8Array a => ("int8", 1, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt8Array a => ("uint8", 1, a.Values.ToArray()),
            Int16Array a => ("int16", 2, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt16Array a => ("uint16", 2, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Int32Array a => ("int32", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt32Array a => ("uint32", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Int64Array a => ("int64", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt64Array a => ("uint64", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            FloatArray a => ("float", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            DoubleArray a => ("double", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),

            // Date / Time / Timestamp / Duration are fixed-width primitives
            // backed by int32 or int64 with a Lance logical-type string
            // that encodes the unit (and timezone for Timestamp). The
            // reader's LanceSchemaConverter already understands these
            // strings; the wire encoding is just Flat.
            Date32Array a => ("date32:day", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Date64Array a => ("date64:ms", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Time32Array a => ($"time:{TimeUnitToString(((Time32Type)a.Data.DataType).Unit)}",
                              4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Time64Array a => ($"time:{TimeUnitToString(((Time64Type)a.Data.DataType).Unit)}",
                              8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            TimestampArray a => (TimestampLogicalType((TimestampType)a.Data.DataType),
                                 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            DurationArray a => ($"duration:{TimeUnitToString(((DurationType)a.Data.DataType).Unit)}",
                                8, MemoryMarshal.AsBytes(a.Values).ToArray()),

            _ => throw new NotSupportedException(
                $"LanceFileWriter doesn't yet support Arrow array type '{array.GetType().Name}'."),
        };

        return WriteFlatPageAsync(
            name, logicalType, bytesPerValue, array.Length, valueBytes,
            ExtractValidityBitmap(array), array.NullCount, cancellationToken);
    }

    /// <summary>
    /// Append an Apache Arrow column whose data is split into one or more
    /// pages, with one page per entry of <paramref name="pageArrays"/>.
    /// All entries must share the same Arrow type. Pages are stitched into
    /// a single column-metadata entry; the column's row count is the sum
    /// of all page lengths. Each page records its starting top-level row
    /// number in <c>Page.priority</c>, matching the upstream Lance
    /// convention used for deterministic page ordering.
    ///
    /// <para>Currently supports leaf-shaped types: fixed-width primitives,
    /// Date/Time/Timestamp/Duration, FixedSizeBinary, Decimal128/256,
    /// String, Binary, Bool. Nested types (Struct, FSL, List, LargeList)
    /// remain single-page; calling this overload with a nested type
    /// throws <see cref="NotSupportedException"/>.</para>
    /// </summary>
    public async Task WriteColumnAsync(
        string name, IReadOnlyList<IArrowArray> pageArrays,
        CancellationToken cancellationToken = default)
    {
        if (pageArrays is null) throw new ArgumentNullException(nameof(pageArrays));
        if (pageArrays.Count == 0)
            throw new ArgumentException(
                "At least one Arrow array is required.", nameof(pageArrays));
        if (pageArrays.Count == 1)
        {
            await WriteColumnAsync(name, pageArrays[0], cancellationToken).ConfigureAwait(false);
            return;
        }

        var firstType = pageArrays[0].Data.DataType;
        for (int i = 1; i < pageArrays.Count; i++)
        {
            if (!pageArrays[i].Data.DataType.Equals(firstType))
                throw new ArgumentException(
                    $"All page arrays must have the same Arrow type; pageArrays[0]={firstType}, " +
                    $"pageArrays[{i}]={pageArrays[i].Data.DataType}.",
                    nameof(pageArrays));
        }
        ThrowIfUnrepresentable(name, firstType);
        if (firstType is StructType
            or FixedSizeListType
            or Apache.Arrow.Types.ListType
            or LargeListType)
        {
            throw new NotSupportedException(
                $"Multi-page writing is not yet supported for nested types ({firstType}); " +
                "pass a single array to WriteColumnAsync.");
        }
        if (_version.IsV2_0)
        {
            await WriteV20PagedColumnAsync(name, pageArrays, cancellationToken).ConfigureAwait(false);
            return;
        }

        int totalRows = 0;
        foreach (var a in pageArrays) totalRows = checked(totalRows + a.Length);

        ThrowIfFinalized();
        if (_totalRows < 0) _totalRows = totalRows;
        else if (_totalRows != totalRows)
            throw new ArgumentException(
                $"Column '{name}' has {totalRows} rows but earlier columns have {_totalRows}.",
                nameof(name));

        var pages = new List<ColumnMetadata.Types.Page>(pageArrays.Count);
        string logicalType = string.Empty;
        CompressiveEncoding? encoding = null;
        long priority = 0;
        foreach (var arr in pageArrays)
        {
            // A sliced page (e.g. one of a batch split into pages) is rebased first, #1015. The source stays
            // rooted by pageArrays, which the KeepAlive below holds past the last write.
            (var page, string lt, var enc) = await BuildLeafPageProtoAsync(
                RebaseForWrite(arr), cancellationToken).ConfigureAwait(false);
            page.Priority = (ulong)priority;
            priority += arr.Length;
            pages.Add(page);
            logicalType = lt;
            encoding = enc;
        }

        RegisterColumn(name, logicalType, encoding!, pages);
        GC.KeepAlive(pageArrays);
    }

    /// <summary>
    /// Build a Page proto for a single leaf-shaped Arrow array without
    /// touching <see cref="_columns"/> or <see cref="_totalRows"/>. Used by
    /// the multi-page <see cref="WriteColumnAsync(string, IReadOnlyList{IArrowArray}, CancellationToken)"/>
    /// path; each call writes the page's payload buffers to the file
    /// (BuildAndWritePageAsync side effect) and returns the proto so the
    /// caller can register all pages in one column metadata entry at the
    /// end.
    /// </summary>
    private async Task<(ColumnMetadata.Types.Page Page, string LogicalType, CompressiveEncoding Encoding)>
        BuildLeafPageProtoAsync(IArrowArray array, CancellationToken cancellationToken)
    {
        if (array is BooleanArray ba)
            return await BuildBoolPageProtoAsync(ba, cancellationToken).ConfigureAwait(false);
        if (array is StringArray sa)
            return await BuildVariablePageProtoAsync(sa, "string", cancellationToken).ConfigureAwait(false);
        if (array is BinaryArray binArr)
            return await BuildVariablePageProtoAsync(binArr, "binary", cancellationToken).ConfigureAwait(false);
        if (array is Decimal128Array d128)
        {
            var dt = (Decimal128Type)d128.Data.DataType;
            byte[] bytes = ExtractFsbStyleBytes(d128, dt.ByteWidth);
            return await BuildFlatPageProtoAsync(
                $"decimal:128:{dt.Precision}:{dt.Scale}", dt.ByteWidth,
                d128.Length, bytes, ExtractValidityBitmap(d128), d128.NullCount,
                cancellationToken).ConfigureAwait(false);
        }
        if (array is Decimal256Array d256)
        {
            var dt = (Decimal256Type)d256.Data.DataType;
            byte[] bytes = ExtractFsbStyleBytes(d256, dt.ByteWidth);
            return await BuildFlatPageProtoAsync(
                $"decimal:256:{dt.Precision}:{dt.Scale}", dt.ByteWidth,
                d256.Length, bytes, ExtractValidityBitmap(d256), d256.NullCount,
                cancellationToken).ConfigureAwait(false);
        }
        if (array is Apache.Arrow.Arrays.FixedSizeBinaryArray fsb)
        {
            int width = ((FixedSizeBinaryType)fsb.Data.DataType).ByteWidth;
            byte[] bytes = ExtractFsbStyleBytes(fsb, width);
            return await BuildFlatPageProtoAsync(
                $"fixed_size_binary:{width}", width,
                fsb.Length, bytes, ExtractValidityBitmap(fsb), fsb.NullCount,
                cancellationToken).ConfigureAwait(false);
        }

        // Fixed-width primitives and Date/Time/Timestamp/Duration.
        var (logicalType, bytesPerValue, valueBytes) = ExtractPrimitiveBytes(array);
        return await BuildFlatPageProtoAsync(
            logicalType, bytesPerValue, array.Length, valueBytes,
            ExtractValidityBitmap(array), array.NullCount, cancellationToken)
            .ConfigureAwait(false);
    }

    private static byte[] ExtractFsbStyleBytes(IArrowArray array, int bytesPerValue)
    {
        byte[] bytes = new byte[array.Length * bytesPerValue];
        array.Data.Buffers[1].Span.Slice(0, array.Length * bytesPerValue).CopyTo(bytes);
        GC.KeepAlive(array);   // roots the source buffer across the copy; doc/arrow-span-lifetime.md
        return bytes;
    }

    private static (string LogicalType, int BytesPerValue, byte[] ValueBytes)
        ExtractPrimitiveBytes(IArrowArray array)
    {
        return array switch
        {
            Int8Array a => ("int8", 1, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt8Array a => ("uint8", 1, a.Values.ToArray()),
            Int16Array a => ("int16", 2, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt16Array a => ("uint16", 2, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Int32Array a => ("int32", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt32Array a => ("uint32", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Int64Array a => ("int64", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt64Array a => ("uint64", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            FloatArray a => ("float", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            DoubleArray a => ("double", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Date32Array a => ("date32:day", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Date64Array a => ("date64:ms", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Time32Array a => ($"time:{TimeUnitToString(((Time32Type)a.Data.DataType).Unit)}",
                              4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Time64Array a => ($"time:{TimeUnitToString(((Time64Type)a.Data.DataType).Unit)}",
                              8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            TimestampArray a => (TimestampLogicalType((TimestampType)a.Data.DataType),
                                 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            DurationArray a => ($"duration:{TimeUnitToString(((DurationType)a.Data.DataType).Unit)}",
                                8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            _ => throw new NotSupportedException(
                $"LanceFileWriter doesn't yet support Arrow array type '{array.GetType().Name}'."),
        };
    }

    private async Task<(ColumnMetadata.Types.Page, string, CompressiveEncoding)>
        BuildFlatPageProtoAsync(
            string logicalType, int bytesPerValue, int numItems, byte[] valueBytes,
            byte[]? validityBitmap, int nullCount, CancellationToken cancellationToken)
    {
        bool hasDef = nullCount > 0 && validityBitmap is not null;
        var encoding = FlatEncoding(bytesPerValue * 8);

        // Build chunks via the same logic as the single-page path.
        int chunkSize = LargestPow2FlatChunkSize(bytesPerValue, hasDef);
        var pageChunks = new List<PageChunk>();
        if (numItems > 0
            && ChunkTotalBytes(numItems, numItems * bytesPerValue, hasDef) <= MaxChunkBytes)
        {
            byte[] chunkValBytes = new byte[numItems * bytesPerValue];
            new ReadOnlySpan<byte>(valueBytes, 0, numItems * bytesPerValue)
                .CopyTo(chunkValBytes);
            pageChunks.Add(BuildPageChunkWithValidity(
                0, numItems, chunkValBytes, validityBitmap, hasDef));
        }
        else
        {
            int idx = 0;
            while (idx < numItems)
            {
                int items = Math.Min(numItems - idx, chunkSize);
                byte[] chunkValBytes = new byte[items * bytesPerValue];
                new ReadOnlySpan<byte>(valueBytes, idx * bytesPerValue, items * bytesPerValue)
                    .CopyTo(chunkValBytes);
                pageChunks.Add(BuildPageChunkWithValidity(
                    idx, items, chunkValBytes, validityBitmap, hasDef));
                idx += items;
            }
        }

        var layers = new List<RepDefLayer>
        {
            hasDef ? RepDefLayer.RepdefNullableItem : RepDefLayer.RepdefAllValidItem,
        };
        var page = await BuildAndWritePageAsync(
            encoding, numItems, pageChunks, layers, cancellationToken)
            .ConfigureAwait(false);
        return (page, logicalType, encoding);
    }

    private async Task<(ColumnMetadata.Types.Page, string, CompressiveEncoding)>
        BuildVariablePageProtoAsync(
            BinaryArray array, string logicalType, CancellationToken cancellationToken)
    {
        int numItems = array.Length;
        bool hasDef = array.NullCount > 0;
        byte[]? validityBitmap = hasDef ? ExtractValidityBitmap(array) : null;

        var pageChunks = new List<PageChunk>();
        int idx = 0;
        while (idx < numItems)
        {
            int items = 0;
            int dataBytes = 0;
            while (idx + items < numItems)
            {
                int newCount = items + 1;
                int newDataBytes = dataBytes + array.GetBytes(idx + items).Length;
                int valueBufLen = (newCount + 1) * sizeof(uint) + newDataBytes;
                int total = ChunkTotalBytes(newCount, valueBufLen, hasDef);
                if (total > MaxChunkBytes) break;
                items = newCount;
                dataBytes = newDataBytes;
            }
            if (items == 0)
                throw new InvalidOperationException(
                    $"Variable item at index {idx} alone exceeds the {MaxChunkBytes}-byte chunk limit.");
            bool isLast = idx + items == numItems;
            int finalItems = isLast ? items : Pow2Floor(items);
            byte[] valueBuf = BuildVariableChunkValueBuffer(array, idx, finalItems);
            pageChunks.Add(BuildPageChunkWithValidity(
                idx, finalItems, valueBuf, validityBitmap, hasDef));
            idx += finalItems;
        }

        var encoding = new CompressiveEncoding
        {
            Variable = new Proto.Encodings.V21.Variable
            {
                Offsets = new CompressiveEncoding
                {
                    Flat = new Proto.Encodings.V21.Flat { BitsPerValue = 32 },
                },
            },
        };
        var layers = new List<RepDefLayer>
        {
            hasDef ? RepDefLayer.RepdefNullableItem : RepDefLayer.RepdefAllValidItem,
        };
        var page = await BuildAndWritePageAsync(
            encoding, numItems, pageChunks, layers, cancellationToken)
            .ConfigureAwait(false);
        return (page, logicalType, encoding);
    }

    private async Task<(ColumnMetadata.Types.Page, string, CompressiveEncoding)>
        BuildBoolPageProtoAsync(BooleanArray array, CancellationToken cancellationToken)
    {
        int len = array.Length;
        int valueBytesLen = (len + 7) / 8;
        byte[] valueBytes = new byte[valueBytesLen];
        var srcBuf = array.Data.Buffers[1].Span;
        int srcOffset = array.Data.Offset;
        for (int i = 0; i < len; i++)
        {
            int srcIdx = srcOffset + i;
            if ((srcBuf[srcIdx >> 3] & (1 << (srcIdx & 7))) != 0)
                valueBytes[i >> 3] |= (byte)(1 << (i & 7));
        }
        GC.KeepAlive(array);   // roots `srcBuf` across the row loop; doc/arrow-span-lifetime.md
        bool hasDef = array.NullCount > 0;
        byte[]? validity = hasDef ? ExtractValidityBitmap(array) : null;
        ushort[]? def = null;
        if (hasDef)
        {
            def = new ushort[len];
            for (int i = 0; i < len; i++)
            {
                bool valid = (validity![i >> 3] & (1 << (i & 7))) != 0;
                def[i] = valid ? (ushort)0 : (ushort)1;
            }
        }

        int defByteLen = hasDef ? len * sizeof(ushort) : 0;
        int chunkTotalBytes = AlignUp(
            AlignUp(2 + (hasDef ? 2 : 0) + 2, MiniBlockAlignment)
                + (hasDef ? AlignUp(defByteLen, MiniBlockAlignment) : 0)
                + AlignUp(valueBytesLen, MiniBlockAlignment),
            MiniBlockAlignment);
        if (chunkTotalBytes > MaxChunkBytes)
            throw new NotSupportedException(
                $"Bool page with {len} items exceeds 32 KiB chunk budget; " +
                "multi-chunk bool pages are not yet supported by the writer.");

        var chunk = new PageChunk(0, len, valueBytes, RepLevels: null, DefLevels: def);
        var encoding = FlatEncoding(1);
        var layers = new List<RepDefLayer>
        {
            hasDef ? RepDefLayer.RepdefNullableItem : RepDefLayer.RepdefAllValidItem,
        };
        var page = await BuildAndWritePageAsync(
            encoding, len, new[] { chunk }, layers, cancellationToken)
            .ConfigureAwait(false);
        return (page, "bool", encoding);
    }

    /// <summary>
    /// Build a <see cref="PageChunk"/> for a fixed-width / variable / FSL
    /// chunk with no rep stream, deriving per-chunk def levels from a
    /// page-level validity bitmap. Shared by every leaf-shaped page builder
    /// that needs item-level NULLABLE_ITEM / ALL_VALID_ITEM def encoding.
    /// </summary>
    private static PageChunk BuildPageChunkWithValidity(
        int itemStart, int itemCount, byte[] valueBuf,
        byte[]? validityBitmap, bool hasDef)
    {
        if (!hasDef)
            return new PageChunk(itemStart, itemCount, valueBuf,
                RepLevels: null, DefLevels: null);
        var def = new ushort[itemCount];
        for (int i = 0; i < itemCount; i++)
        {
            int globalIdx = itemStart + i;
            bool valid = (validityBitmap![globalIdx >> 3] & (1 << (globalIdx & 7))) != 0;
            def[i] = valid ? (ushort)0 : (ushort)1;
        }
        return new PageChunk(itemStart, itemCount, valueBuf,
            RepLevels: null, DefLevels: def);
    }

    private static string TimeUnitToString(Apache.Arrow.Types.TimeUnit unit) => unit switch
    {
        Apache.Arrow.Types.TimeUnit.Second => "s",
        Apache.Arrow.Types.TimeUnit.Millisecond => "ms",
        Apache.Arrow.Types.TimeUnit.Microsecond => "us",
        Apache.Arrow.Types.TimeUnit.Nanosecond => "ns",
        _ => throw new NotSupportedException($"Unknown TimeUnit {unit}."),
    };

    private static string TimestampLogicalType(Apache.Arrow.Types.TimestampType ts)
    {
        // Lance writes "timestamp:{unit}:{tz}" with "-" as the placeholder
        // for a missing timezone. Match exactly what pylance emits so the
        // schema text round-trips byte-for-byte.
        string unit = TimeUnitToString(ts.Unit);
        string tz = string.IsNullOrEmpty(ts.Timezone) ? "-" : ts.Timezone;
        return $"timestamp:{unit}:{tz}";
    }

    /// <summary>
    /// Helper: write a fixed-width column whose value bytes live contiguously
    /// in <c>array.Data.Buffers[1]</c>. Used for the FSB-shaped types
    /// (FixedSizeBinary, Decimal128, Decimal256) where the bytes are
    /// already laid out width-per-row and we just need to slice and ship.
    /// </summary>
    private Task WriteFixedWidthFlatColumnAsync(
        string name, string logicalType, int bytesPerValue,
        IArrowArray array, CancellationToken cancellationToken)
    {
        byte[] bytes = new byte[array.Length * bytesPerValue];
        array.Data.Buffers[1].Span.Slice(0, array.Length * bytesPerValue).CopyTo(bytes);
        return WriteFlatPageAsync(
            name, logicalType, bytesPerValue, array.Length, bytes,
            ExtractValidityBitmap(array), array.NullCount, cancellationToken);
    }

    private static byte[]? ExtractValidityBitmap(IArrowArray array)
    {
        if (array.NullCount <= 0) return null;
        // Validity bitmap lives on Apache.Arrow.ArrayData.Buffers[0] for
        // every primitive/variable-length Arrow array. Spec: LSB-first,
        // bit set = valid.
        var span = array.Data.Buffers[0].Span;
        var bitmap = span.IsEmpty ? null : span.ToArray();
        GC.KeepAlive(array);   // roots the source buffer across the copy; doc/arrow-span-lifetime.md
        return bitmap;
    }

    /// <summary>
    /// Plans a multi-chunk Flat-encoded page. Thin wrapper over
    /// <see cref="WriteFixedWidthPageAsync"/>.
    /// </summary>
    private Task WriteFlatPageAsync(
        string name, string logicalType, int bytesPerValue,
        int numItems, byte[] valueBytes,
        byte[]? validityBitmap, int nullCount,
        CancellationToken cancellationToken)
        // Only the typed span overloads reach here on a 2.0 writer, without nulls;
        // WriteColumnAsync routes Arrow arrays to the 2.0 path first.
        => _version.IsV2_0
            ? WriteV20FlatColumnAsync(name, logicalType, bytesPerValue, numItems, valueBytes, cancellationToken)
            : WriteFixedWidthPageAsync(
                name, logicalType, bytesPerValue, FlatEncoding(bytesPerValue * 8),
                numItems, valueBytes, validityBitmap, nullCount, cancellationToken);

    /// <summary>
    /// Plans a multi-chunk page for any value encoding that lays out
    /// <paramref name="bytesPerItem"/>-byte items contiguously
    /// (Flat values, FSL rows, etc.). Picks the largest power-of-2 item
    /// count whose chunk fits in 32 KB, then carves the input value
    /// bytes into chunks of that size.
    /// </summary>
    private Task WriteFixedWidthPageAsync(
        string name, string logicalType, int bytesPerItem,
        CompressiveEncoding valueEncoding,
        int numItems, byte[] valueBytes,
        byte[]? validityBitmap, int nullCount,
        CancellationToken cancellationToken)
    {
        bool hasDef = nullCount > 0 && validityBitmap is not null;
        int chunkSize = LargestPow2FlatChunkSize(bytesPerItem, hasDef);

        var chunks = new List<(int itemStart, int itemCount, byte[] valueBuf)>();
        int idx = 0;
        // Fast path: if all items fit in a single chunk, emit one chunk
        // covering everything. The spec lets the LAST chunk have any item
        // count (only non-last chunks need power-of-2 sizes), so this is
        // valid even when numItems isn't a power of 2 — and lets us avoid
        // multi-chunk encoding for FSL (the reader's FSL path is single-
        // chunk only) and similar layouts.
        if (numItems > 0
            && ChunkTotalBytes(numItems, numItems * bytesPerItem, hasDef) <= MaxChunkBytes)
        {
            byte[] chunkValBytes = new byte[numItems * bytesPerItem];
            new ReadOnlySpan<byte>(valueBytes, 0, numItems * bytesPerItem)
                .CopyTo(chunkValBytes);
            chunks.Add((0, numItems, chunkValBytes));
        }
        else
        {
            while (idx < numItems)
            {
                int items = Math.Min(numItems - idx, chunkSize);
                byte[] chunkValBytes = new byte[items * bytesPerItem];
                new ReadOnlySpan<byte>(valueBytes, idx * bytesPerItem, items * bytesPerItem)
                    .CopyTo(chunkValBytes);
                chunks.Add((idx, items, chunkValBytes));
                idx += items;
            }
        }

        return WriteMultiChunkPageAsync(
            name, logicalType, valueEncoding, numItems, chunks,
            validityBitmap, nullCount, cancellationToken);
    }

    private Task WriteFixedSizeListColumnAsync(
        string name, FixedSizeListArray array, CancellationToken cancellationToken)
    {
        // v2.1 encodes FSL-of-primitive in a single column whose
        // value_compression is FixedSizeList { items_per_value, values=Flat }.
        // Each "item" from the chunker's perspective is one FSL row of
        // dim*inner_bytes wide; the row-level rep/def cascade is just
        // [ALL_VALID_ITEM] or [NULLABLE_ITEM]. Inner-element nulls would
        // require has_validity=true plus an inner-validity bitmap per
        // chunk — deferred (this is the simpler primitive-no-inner-nulls
        // path; pylance handles the inner-nulls path on its own writer
        // and our reader supports it).
        if (array.Data.DataType is not Apache.Arrow.Types.FixedSizeListType fslType)
            throw new InvalidOperationException(
                $"FixedSizeListArray has unexpected data type {array.Data.DataType}.");
        if (fslType.ValueDataType is not Apache.Arrow.Types.FixedWidthType innerFw)
            throw new NotSupportedException(
                $"LanceFileWriter only supports FixedSizeList of fixed-width primitives " +
                $"(got inner {fslType.ValueDataType}).");

        // Resolve the inner type's logical-type string so the schema
        // matches what the reader's LanceSchemaConverter expects.
        string innerLogical = innerFw switch
        {
            Apache.Arrow.Types.Int8Type => "int8",
            Apache.Arrow.Types.UInt8Type => "uint8",
            Apache.Arrow.Types.Int16Type => "int16",
            Apache.Arrow.Types.UInt16Type => "uint16",
            Apache.Arrow.Types.Int32Type => "int32",
            Apache.Arrow.Types.UInt32Type => "uint32",
            Apache.Arrow.Types.Int64Type => "int64",
            Apache.Arrow.Types.UInt64Type => "uint64",
            Apache.Arrow.Types.FloatType => "float",
            Apache.Arrow.Types.DoubleType => "double",
            _ => throw new NotSupportedException(
                $"FixedSizeList inner type {innerFw} is not yet supported by the writer."),
        };

        int dim = fslType.ListSize;
        int innerBytes = innerFw.BitWidth / 8;
        int bytesPerRow = dim * innerBytes;
        int numItems = array.Length;

        // Inner array's value buffer holds dim*numItems items concatenated
        // in row order. Apache.Arrow stores them on the child array's
        // Buffers[1] (Buffers[0] = inner validity bitmap, which we don't
        // emit for now since has_validity=false).
        var innerValuesBuf = array.Values.Data.Buffers[1];
        if (innerValuesBuf.IsEmpty)
            throw new LanceFormatException(
                "FixedSizeListArray inner values buffer is empty.");
        int totalBytes = checked(numItems * bytesPerRow);
        if (innerValuesBuf.Length < totalBytes)
            throw new LanceFormatException(
                $"FixedSizeListArray inner buffer {innerValuesBuf.Length} bytes < expected {totalBytes}.");
        var valueBytes = new byte[totalBytes];
        innerValuesBuf.Span.Slice(0, totalBytes).CopyTo(valueBytes);

        // Inner array nulls would force has_validity=true; reject for now
        // with a clear pointer (the reader-side cascade handles it).
        if (array.Values.NullCount > 0)
            throw new NotSupportedException(
                "FixedSizeListArray with inner-element nulls (has_validity=true) " +
                "is not yet supported by the writer.");

        var valueEncoding = new CompressiveEncoding
        {
            FixedSizeList = new Proto.Encodings.V21.FixedSizeList
            {
                ItemsPerValue = (ulong)dim,
                HasValidity = false,
                Values = new CompressiveEncoding
                {
                    Flat = new Proto.Encodings.V21.Flat { BitsPerValue = (ulong)(innerBytes * 8) },
                },
            },
        };
        string logicalType = $"fixed_size_list:{innerLogical}:{dim}";

        return WriteFixedWidthPageAsync(
            name, logicalType, bytesPerRow, valueEncoding,
            numItems, valueBytes,
            ExtractValidityBitmap(array), array.NullCount, cancellationToken);
    }

    /// <summary>
    /// Write a Boolean column. Values are bit-packed LSB-first (1 bit per
    /// value, ceil(N/8) bytes total) and emitted with
    /// <see cref="Proto.Encodings.V21.Flat"/> { BitsPerValue = 1 }. Nullable bools use a Flat(16)
    /// def buffer with the same NULLABLE_ITEM cascade as other primitives.
    /// Currently single-chunk only — at 1 bit per value the 32 KiB chunk
    /// budget covers up to ~256K bools, comfortably handling typical pages.
    /// </summary>
    private async Task WriteBoolColumnAsync(
        string name, BooleanArray array, CancellationToken cancellationToken)
    {
        ThrowIfFinalized();
        int len = array.Length;
        if (_totalRows < 0) _totalRows = len;
        else if (_totalRows != len)
            throw new ArgumentException(
                $"Column '{name}' has {len} rows but earlier columns have {_totalRows}.",
                nameof(name));

        // Apache.Arrow's BooleanArray stores bits in Buffers[1], LSB-first
        // within each byte, with array.Data.Offset giving the bit-offset of
        // the first element (non-zero for sliced arrays). Repack into a
        // fresh buffer that starts at bit 0.
        int valueBytesLen = (len + 7) / 8;
        byte[] valueBytes = new byte[valueBytesLen];
        var srcBuf = array.Data.Buffers[1].Span;
        int srcOffset = array.Data.Offset;
        for (int i = 0; i < len; i++)
        {
            int srcIdx = srcOffset + i;
            if ((srcBuf[srcIdx >> 3] & (1 << (srcIdx & 7))) != 0)
                valueBytes[i >> 3] |= (byte)(1 << (i & 7));
        }

        bool hasDef = array.NullCount > 0;
        byte[]? validity = hasDef ? ExtractValidityBitmap(array) : null;
        ushort[]? def = null;
        if (hasDef)
        {
            def = new ushort[len];
            for (int i = 0; i < len; i++)
            {
                bool valid = (validity![i >> 3] & (1 << (i & 7))) != 0;
                def[i] = valid ? (ushort)0 : (ushort)1;
            }
        }

        // Single-chunk budget check: header (8 padded) + def (when present)
        // + value buffer (padded). Multi-chunk bool is a follow-up if anyone
        // ever needs >256K bools per page.
        int defByteLen = hasDef ? len * sizeof(ushort) : 0;
        int chunkTotalBytes = AlignUp(
            AlignUp(2 + (hasDef ? 2 : 0) + 2, MiniBlockAlignment)
                + (hasDef ? AlignUp(defByteLen, MiniBlockAlignment) : 0)
                + AlignUp(valueBytesLen, MiniBlockAlignment),
            MiniBlockAlignment);
        if (chunkTotalBytes > MaxChunkBytes)
            throw new NotSupportedException(
                $"Bool column with {len} items exceeds 32 KiB chunk budget; " +
                "multi-chunk bool pages are not yet supported by the writer.");

        var chunk = new PageChunk(0, len, valueBytes, RepLevels: null, DefLevels: def);
        var valueEncoding = FlatEncoding(1);
        var layers = new List<RepDefLayer>
        {
            hasDef ? RepDefLayer.RepdefNullableItem : RepDefLayer.RepdefAllValidItem,
        };

        var page = await BuildAndWritePageAsync(
            valueEncoding, len, new[] { chunk }, layers, cancellationToken)
            .ConfigureAwait(false);
        RegisterColumn(name, "bool", valueEncoding, new[] { page });
    }

    /// <summary>
    /// Snapshot of the rep/def cascade above a field being emitted: the
    /// outer Struct (and grandparent Struct, etc.) layers in innermost-first
    /// order plus, for each top-level row, the index in <see cref="Layers"/>
    /// of the OUTERMOST null ancestor at that row (-1 = all valid). When
    /// emitting a leaf the writer selects the outermost null's def value so
    /// the reader's cascade clears every layer bitmap from the leaf up
    /// through that ancestor — matching Apache.Arrow's struct-null
    /// propagation semantics.
    /// </summary>
    private readonly record struct AncestorCascade(
        IReadOnlyList<RepDefLayer> Layers,
        int[] OutermostNullAncestorPerRow);

    private static AncestorCascade EmptyCascade(int rows)
    {
        var per = new int[rows];
        per.AsSpan().Fill(-1);
        return new AncestorCascade(System.Array.Empty<RepDefLayer>(), per);
    }

    /// <summary>
    /// Writes a top-level <see cref="StructArray"/>. Registers the parent
    /// struct field, then recursively emits each child via
    /// <see cref="WriteFieldRecursiveAsync"/>, threading the struct's own
    /// null cascade into every descendant leaf.
    /// </summary>
    private async Task WriteStructColumnAsync(
        string name, StructArray array, CancellationToken cancellationToken)
    {
        ThrowIfFinalized();
        int rows = array.Length;
        if (_totalRows < 0) _totalRows = rows;
        else if (_totalRows != rows)
            throw new ArgumentException(
                $"Column '{name}' has {rows} rows but earlier columns have {_totalRows}.",
                nameof(name));

        int parentId = _fields.Count;
        _fields.Add(new Proto.Field
        {
            Name = name,
            Id = parentId,
            ParentId = -1,
            LogicalType = "struct",
            Nullable = true,
            Encoding = Proto.Encoding.Plain,
        });

        var cascade = ExtendCascadeWithStruct(EmptyCascade(rows), array, rows);
        var structType = (StructType)array.Data.DataType;
        for (int i = 0; i < structType.Fields.Count; i++)
        {
            await WriteFieldRecursiveAsync(
                structType.Fields[i].Name, parentId,
                array.Fields[i], cascade, rows, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Extend an ancestor cascade by adding a struct's own layer at the
    /// front (innermost-first ordering). The struct's null bitmap merges
    /// into the per-row cascade: a row is now flagged null at this
    /// ancestor if either it was already flagged at a deeper layer (which
    /// shifts up by one) or this struct itself is null at that row and no
    /// inner ancestor was already null.
    /// </summary>
    private static AncestorCascade ExtendCascadeWithStruct(
        AncestorCascade old, StructArray structArr, int rows)
    {
        bool nullable = structArr.NullCount > 0;
        byte[]? validity = nullable ? ExtractValidityBitmap(structArr) : null;
        var newLayer = nullable
            ? RepDefLayer.RepdefNullableItem
            : RepDefLayer.RepdefAllValidItem;

        var newLayers = new List<RepDefLayer>(old.Layers.Count + 1) { newLayer };
        newLayers.AddRange(old.Layers);

        var newPer = new int[rows];
        for (int i = 0; i < rows; i++)
        {
            int oldOuter = old.OutermostNullAncestorPerRow[i];
            if (oldOuter >= 0)
            {
                // Existing null was at oldOuter in old.Layers; that ancestor
                // is now at index oldOuter+1 in the new (prepended) list,
                // and remains the OUTERMOST null since nothing more outer
                // has been added — we're only adding a new INNER ancestor.
                newPer[i] = oldOuter + 1;
            }
            else if (nullable && (validity![i >> 3] & (1 << (i & 7))) == 0)
            {
                newPer[i] = 0;
            }
            else
            {
                newPer[i] = -1;
            }
        }

        return new AncestorCascade(newLayers, newPer);
    }

    /// <summary>
    /// Emit the column(s) for one field under a parent (struct or root).
    /// Dispatches by Arrow type:
    /// <list type="bullet">
    ///   <item>Nested <see cref="StructArray"/>: registers the intermediate
    ///   struct field, extends the cascade, and recurses into each child.</item>
    ///   <item><see cref="FixedSizeListArray"/> / leaf primitives / strings /
    ///   binary / FSB / Decimal / Bool: emits exactly one column whose
    ///   value encoding matches the type and whose def stream merges the
    ///   ancestor cascade with the field's own nulls.</item>
    /// </list>
    /// List children inside a struct (which would add a list layer between
    /// the leaf and the struct cascade) are deferred.
    /// </summary>
    private async Task WriteFieldRecursiveAsync(
        string fieldName, int parentId, IArrowArray array,
        AncestorCascade cascade, int rows, CancellationToken cancellationToken)
    {
        if (array is StructArray nestedStruct)
        {
            int sid = _fields.Count;
            _fields.Add(new Proto.Field
            {
                Name = fieldName,
                Id = sid,
                ParentId = parentId,
                LogicalType = "struct",
                Nullable = true,
                Encoding = Proto.Encoding.Plain,
            });
            var newCascade = ExtendCascadeWithStruct(cascade, nestedStruct, rows);
            var nestedType = (StructType)nestedStruct.Data.DataType;
            for (int i = 0; i < nestedType.Fields.Count; i++)
            {
                await WriteFieldRecursiveAsync(
                    nestedType.Fields[i].Name, sid,
                    nestedStruct.Fields[i], newCascade, rows, cancellationToken)
                    .ConfigureAwait(false);
            }
            return;
        }

        if (array is ListArray childList)
        {
            int[] offsets = childList.ValueOffsets.Slice(0, childList.Length + 1).ToArray();
            await WriteListColumnCommonAsync(
                fieldName, parentLogical: "list",
                outerLength: childList.Length, outerNullCount: childList.NullCount,
                outerValidity: ExtractValidityBitmap(childList),
                outerOffsets: offsets, innerValues: childList.Values,
                listType: (Apache.Arrow.Types.ListType)childList.Data.DataType,
                cancellationToken,
                ancestorCascade: cascade, parentId: parentId)
                .ConfigureAwait(false);
            return;
        }
        if (array is LargeListArray childLargeList)
        {
            var srcOffsets = childLargeList.ValueOffsets.Slice(0, childLargeList.Length + 1);
            int[] offsets = new int[srcOffsets.Length];
            for (int i = 0; i < srcOffsets.Length; i++)
                offsets[i] = checked((int)srcOffsets[i]);
            await WriteListColumnCommonAsync(
                fieldName, parentLogical: "large_list",
                outerLength: childLargeList.Length, outerNullCount: childLargeList.NullCount,
                outerValidity: ExtractValidityBitmap(childLargeList),
                outerOffsets: offsets, innerValues: childLargeList.Values,
                listType: (LargeListType)childLargeList.Data.DataType,
                cancellationToken,
                ancestorCascade: cascade, parentId: parentId)
                .ConfigureAwait(false);
            return;
        }

        await WriteLeafFieldAsync(fieldName, parentId, array, cascade, rows, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Emits a single column for a leaf-shaped field (primitive, string,
    /// binary, FSB, Decimal, Bool, FSL). Builds the layer list as
    /// <c>[item_layer, ...ancestor_layers]</c>, computes per-layer def slot
    /// positions, and walks rows producing a def value that encodes the
    /// outermost ancestor null (when present), the field's own null, or 0.
    /// </summary>
    private async Task WriteLeafFieldAsync(
        string fieldName, int parentId, IArrowArray array,
        AncestorCascade cascade, int rows, CancellationToken cancellationToken)
    {
        if (array.Length != rows)
            throw new InvalidOperationException(
                $"Leaf field '{fieldName}' has {array.Length} rows but the parent reports {rows}.");

        // Resolve value encoding + bytes via type dispatch. FSL is its own
        // single-leaf shape with FSL value-compression; everything else
        // is a flat or variable leaf.
        byte[] valueBytes;
        CompressiveEncoding valueEncoding;
        string innerLogical;
        if (array is FixedSizeListArray childFsl)
        {
            (valueBytes, valueEncoding, innerLogical) = BuildFslLeaf(childFsl);
        }
        else if (array is BooleanArray childBool)
        {
            (valueBytes, valueEncoding, innerLogical) = BuildBoolLeaf(childBool);
        }
        else if (array is StringArray childStr)
        {
            (valueBytes, valueEncoding, innerLogical) = BuildVariableLeafSingleChunk(childStr, "string");
        }
        else if (array is BinaryArray childBin)
        {
            (valueBytes, valueEncoding, innerLogical) = BuildVariableLeafSingleChunk(childBin, "binary");
        }
        else if (array is Decimal128Array dec128)
        {
            var dt = (Decimal128Type)dec128.Data.DataType;
            (valueBytes, valueEncoding, innerLogical) = BuildFixedLeaf(
                dec128, dt.ByteWidth, $"decimal:128:{dt.Precision}:{dt.Scale}");
        }
        else if (array is Decimal256Array dec256)
        {
            var dt = (Decimal256Type)dec256.Data.DataType;
            (valueBytes, valueEncoding, innerLogical) = BuildFixedLeaf(
                dec256, dt.ByteWidth, $"decimal:256:{dt.Precision}:{dt.Scale}");
        }
        else if (array is Apache.Arrow.Arrays.FixedSizeBinaryArray childFsb)
        {
            int width = ((FixedSizeBinaryType)childFsb.Data.DataType).ByteWidth;
            (valueBytes, valueEncoding, innerLogical) = BuildFixedLeaf(
                childFsb, width, $"fixed_size_binary:{width}");
        }
        else
        {
            (valueBytes, valueEncoding, innerLogical) = BuildPrimitiveFlatLeaf(array);
        }

        // Build layers: item first, then ancestors innermost-first.
        bool childNullable = array.NullCount > 0;
        byte[]? childValidity = childNullable ? ExtractValidityBitmap(array) : null;
        var itemLayer = childNullable
            ? RepDefLayer.RepdefNullableItem
            : RepDefLayer.RepdefAllValidItem;
        var layers = new List<RepDefLayer>(cascade.Layers.Count + 1) { itemLayer };
        layers.AddRange(cascade.Layers);

        // Assign def slots in cascade-walker order (next++ across layers
        // 0..n-1). ALL_VALID layers get -1 (no slot).
        int[] layerNullDef = new int[layers.Count];
        int next = 1;
        for (int k = 0; k < layers.Count; k++)
        {
            layerNullDef[k] = layers[k] == RepDefLayer.RepdefNullableItem ? next++ : -1;
        }
        bool hasDef = false;
        for (int k = 0; k < layerNullDef.Length; k++)
            if (layerNullDef[k] >= 0) { hasDef = true; break; }

        ushort[]? def = null;
        if (hasDef)
        {
            def = new ushort[rows];
            for (int i = 0; i < rows; i++)
            {
                int outer = cascade.OutermostNullAncestorPerRow[i];
                if (outer >= 0)
                {
                    // outer indexes into cascade.Layers; full layers list
                    // prepends item, so the absolute index is outer + 1.
                    int slot = layerNullDef[outer + 1];
                    if (slot < 0)
                        throw new InvalidOperationException(
                            $"Cascade marked row {i} null at ancestor {outer} " +
                            "but the corresponding layer has no def slot.");
                    def[i] = (ushort)slot;
                }
                else if (childNullable
                    && (childValidity![i >> 3] & (1 << (i & 7))) == 0)
                {
                    def[i] = (ushort)layerNullDef[0];
                }
                else
                {
                    def[i] = 0;
                }
            }
        }

        var chunk = new PageChunk(0, rows, valueBytes, RepLevels: null, DefLevels: def);
        var page = await BuildAndWritePageAsync(
            valueEncoding, rows, new[] { chunk }, layers, cancellationToken)
            .ConfigureAwait(false);

        // Register one column for this leaf.
        var columnEncoding = ValuesColumnEncoding();
        var columnMeta = new ColumnMetadata { Encoding = columnEncoding };
        columnMeta.Pages.Add(page);
        _columns.Add(columnMeta);

        var fieldEncoding = valueEncoding.CompressionCase
                == CompressiveEncoding.CompressionOneofCase.Variable
            ? Proto.Encoding.VarBinary
            : Proto.Encoding.Plain;
        _fields.Add(new Proto.Field
        {
            Name = fieldName,
            Id = _fields.Count,
            ParentId = parentId,
            LogicalType = innerLogical,
            Nullable = true,
            Encoding = fieldEncoding,
        });
    }

    /// <summary>
    /// Build the value buffer + encoding for an FSL-shaped leaf used inside
    /// a struct (or other ancestor cascade). Mirrors
    /// <see cref="WriteFixedSizeListColumnAsync"/>'s value-compression
    /// shape but returns the bytes + encoding so the caller can wrap them
    /// in a cascade-aware page.
    /// </summary>
    private static (byte[] ValueBytes, CompressiveEncoding Encoding, string LogicalType)
        BuildFslLeaf(FixedSizeListArray array)
    {
        var fslType = (FixedSizeListType)array.Data.DataType;
        if (fslType.ValueDataType is not FixedWidthType innerFw)
            throw new NotSupportedException(
                $"FixedSizeList<{fslType.ValueDataType}> inside a struct requires a fixed-width inner type.");
        if (array.Values.NullCount > 0)
            throw new NotSupportedException(
                "FixedSizeList with inner-element nulls (has_validity=true) " +
                "inside a struct is not yet supported by the writer.");

        string innerLogical = innerFw switch
        {
            Int8Type => "int8",
            UInt8Type => "uint8",
            Int16Type => "int16",
            UInt16Type => "uint16",
            Int32Type => "int32",
            UInt32Type => "uint32",
            Int64Type => "int64",
            UInt64Type => "uint64",
            FloatType => "float",
            DoubleType => "double",
            _ => throw new NotSupportedException(
                $"FSL inner type {innerFw} is not yet supported by the writer."),
        };

        int dim = fslType.ListSize;
        int innerBytes = innerFw.BitWidth / 8;
        int rows = array.Length;
        int totalBytes = checked(rows * dim * innerBytes);
        var bytes = new byte[totalBytes];
        array.Values.Data.Buffers[1].Span.Slice(0, totalBytes).CopyTo(bytes);
        GC.KeepAlive(array);   // roots the child's buffer across the copy; doc/arrow-span-lifetime.md
        var encoding = new CompressiveEncoding
        {
            FixedSizeList = new Proto.Encodings.V21.FixedSizeList
            {
                ItemsPerValue = (ulong)dim,
                HasValidity = false,
                Values = new CompressiveEncoding
                {
                    Flat = new Proto.Encodings.V21.Flat { BitsPerValue = (ulong)(innerBytes * 8) },
                },
            },
        };
        return (bytes, encoding, $"fixed_size_list:{innerLogical}:{dim}");
    }

    /// <summary>
    /// Bit-pack a <see cref="BooleanArray"/> into a Flat(1) value buffer for
    /// use inside an ancestor cascade. Mirrors the top-level bool writer's
    /// repacking of sliced inputs.
    /// </summary>
    private static (byte[] ValueBytes, CompressiveEncoding Encoding, string LogicalType)
        BuildBoolLeaf(BooleanArray array)
    {
        int len = array.Length;
        var bytes = new byte[(len + 7) / 8];
        var src = array.Data.Buffers[1].Span;
        int srcOffset = array.Data.Offset;
        for (int i = 0; i < len; i++)
        {
            int srcIdx = srcOffset + i;
            if ((src[srcIdx >> 3] & (1 << (srcIdx & 7))) != 0)
                bytes[i >> 3] |= (byte)(1 << (i & 7));
        }
        GC.KeepAlive(array);   // roots `src` across the row loop; doc/arrow-span-lifetime.md
        return (bytes, FlatEncoding(1), "bool");
    }

    private static (byte[] ValueBytes, CompressiveEncoding Encoding, string LogicalType)
        BuildPrimitiveFlatLeaf(IArrowArray array)
    {
        var (logicalType, bytesPerValue, valueBytes) = array switch
        {
            Int8Array a => ("int8", 1, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt8Array a => ("uint8", 1, a.Values.ToArray()),
            Int16Array a => ("int16", 2, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt16Array a => ("uint16", 2, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Int32Array a => ("int32", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt32Array a => ("uint32", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Int64Array a => ("int64", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            UInt64Array a => ("uint64", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            FloatArray a => ("float", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            DoubleArray a => ("double", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Date32Array a => ("date32:day", 4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Date64Array a => ("date64:ms", 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Time32Array a => ($"time:{TimeUnitToString(((Time32Type)a.Data.DataType).Unit)}",
                              4, MemoryMarshal.AsBytes(a.Values).ToArray()),
            Time64Array a => ($"time:{TimeUnitToString(((Time64Type)a.Data.DataType).Unit)}",
                              8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            TimestampArray a => (TimestampLogicalType((TimestampType)a.Data.DataType),
                                 8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            DurationArray a => ($"duration:{TimeUnitToString(((DurationType)a.Data.DataType).Unit)}",
                                8, MemoryMarshal.AsBytes(a.Values).ToArray()),
            _ => throw new NotSupportedException(
                $"LanceFileWriter doesn't yet support struct child of type '{array.GetType().Name}'."),
        };
        return (valueBytes, FlatEncoding(bytesPerValue * 8), logicalType);
    }

    private static (byte[] ValueBytes, CompressiveEncoding Encoding, string LogicalType)
        BuildFixedLeaf(IArrowArray array, int bytesPerValue, string logicalType)
    {
        byte[] bytes = new byte[array.Length * bytesPerValue];
        array.Data.Buffers[1].Span.Slice(0, array.Length * bytesPerValue).CopyTo(bytes);
        GC.KeepAlive(array);   // roots the source buffer across the copy; doc/arrow-span-lifetime.md
        return (bytes, FlatEncoding(bytesPerValue * 8), logicalType);
    }

    private static (byte[] ValueBytes, CompressiveEncoding Encoding, string LogicalType)
        BuildVariableLeafSingleChunk(BinaryArray array, string logicalType)
    {
        int rows = array.Length;
        int totalDataLen = 0;
        for (int i = 0; i < rows; i++) totalDataLen += array.GetBytes(i).Length;
        int offsetsBytes = checked((rows + 1) * sizeof(uint));
        byte[] buf = new byte[offsetsBytes + totalDataLen];
        uint cursor = (uint)offsetsBytes;
        BinaryPrimitives.WriteUInt32LittleEndian(buf.AsSpan(0, sizeof(uint)), cursor);
        for (int i = 0; i < rows; i++)
        {
            var rowBytes = array.GetBytes(i);
            rowBytes.CopyTo(buf.AsSpan((int)cursor));
            cursor += (uint)rowBytes.Length;
            BinaryPrimitives.WriteUInt32LittleEndian(
                buf.AsSpan((i + 1) * sizeof(uint), sizeof(uint)), cursor);
        }
        var enc = new CompressiveEncoding
        {
            Variable = new Proto.Encodings.V21.Variable
            {
                Offsets = new CompressiveEncoding
                {
                    Flat = new Proto.Encodings.V21.Flat { BitsPerValue = 32 },
                },
            },
        };
        return (buf, enc, logicalType);
    }

    /// <summary>
    /// Writes a v2.2 Map column. On disk this is exactly a
    /// <c>List&lt;Struct&lt;key, value&gt;&gt;</c>: one column metadata
    /// entry per leaf (2 total: key + value), each carrying the same rep
    /// stream (= map outer list boundaries) but its own def stream
    /// (combining the shared list-level cascade with the leaf's own
    /// nulls). The schema records 4 fields — parent map → entries struct →
    /// key + value. Bumps the file version to <see cref="LanceVersion.V2_2"/>
    /// since pylance's writer only supports Map in v2.2+; pylance v2.2 is
    /// the canonical reader for these files.
    ///
    /// <para>Scope: single-page columns, single-chunk per page; key &amp;
    /// value leaves can be fixed-width primitives, FSB, Decimal, Date /
    /// Time / Timestamp / Duration, String, or Binary. Bool / FSL / nested
    /// map keys/values are not yet supported.</para>
    /// </summary>
    private async Task WriteMapColumnAsync(
        string name, MapArray array, CancellationToken cancellationToken)
    {
        ThrowIfFinalized();
        // pylance won't read maps from a v2.1 file.
        if (_version != LanceVersion.V2_2)
            throw new NotSupportedException(
                $"Map column '{name}' needs a Lance v2.2 file, but this writer was created for v{_version}.");

        var mapType = (MapType)array.Data.DataType;
        var entriesField = mapType.Fields[0];  // typically "entries"
        var entriesStruct = (StructType)entriesField.DataType;
        if (entriesStruct.Fields.Count != 2)
            throw new InvalidOperationException(
                $"MapType entries struct must have exactly 2 fields; got {entriesStruct.Fields.Count}.");
        var keyField = entriesStruct.Fields[0];
        var valueField = entriesStruct.Fields[1];

        // The MapArray's child (= entries StructArray) lives at
        // Data.Children[0]. Its own children[0..1] are the key and value
        // leaf arrays.
        var entriesData = array.Data.Children[0];
        var keyArr = ArrowArrayFactory.BuildArray(entriesData.Children[0]);
        var valueArr = ArrowArrayFactory.BuildArray(entriesData.Children[1]);

        int outerRows = array.Length;
        if (_totalRows < 0) _totalRows = outerRows;
        else if (_totalRows != outerRows)
            throw new ArgumentException(
                $"Column '{name}' has {outerRows} rows but earlier columns have {_totalRows}.",
                nameof(name));

        var outerOffsetsSpan = array.ValueOffsets;
        var outerOffsets = new int[outerRows + 1];
        for (int i = 0; i <= outerRows; i++) outerOffsets[i] = outerOffsetsSpan[i];
        byte[]? outerValidity = ExtractValidityBitmap(array);

        // Detect outer null/empty content so we pick the minimal list layer.
        bool anyMapNull = array.NullCount > 0;
        bool anyMapEmpty = false;
        for (int i = 0; i < outerRows; i++)
        {
            bool isNull = anyMapNull && (outerValidity![i >> 3] & (1 << (i & 7))) == 0;
            if (!isNull && outerOffsets[i + 1] == outerOffsets[i]) { anyMapEmpty = true; break; }
        }
        RepDefLayer listLayer = (anyMapNull, anyMapEmpty) switch
        {
            (true, true) => RepDefLayer.RepdefNullAndEmptyList,
            (true, false) => RepDefLayer.RepdefNullableList,
            (false, true) => RepDefLayer.RepdefEmptyableList,
            _ => RepDefLayer.RepdefAllValidList,
        };

        // --- Register schema fields up front (parent → entries → key, value) ---
        int parentId = _fields.Count;
        _fields.Add(new Proto.Field
        {
            Name = name, Id = parentId, ParentId = -1,
            LogicalType = "map", Nullable = true, Encoding = Proto.Encoding.Plain,
        });
        int entriesId = _fields.Count;
        _fields.Add(new Proto.Field
        {
            Name = entriesField.Name, Id = entriesId, ParentId = parentId,
            LogicalType = "struct", Nullable = false, Encoding = Proto.Encoding.Plain,
        });

        // Emit the two leaf columns.
        await EmitMapLeafColumnAsync(
            keyField.Name, keyArr, parentId: entriesId, isKey: true,
            outerRows, outerOffsets, outerValidity, anyMapNull, anyMapEmpty,
            listLayer, cancellationToken).ConfigureAwait(false);
        await EmitMapLeafColumnAsync(
            valueField.Name, valueArr, parentId: entriesId, isKey: false,
            outerRows, outerOffsets, outerValidity, anyMapNull, anyMapEmpty,
            listLayer, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Build and write one leaf column of a Map: rep stream identical to
    /// the outer-list rep stream; def stream encodes the shared list
    /// cascade plus this leaf's own nulls. Single chunk; multi-chunk +
    /// multi-page deferred.
    /// </summary>
    private async Task EmitMapLeafColumnAsync(
        string fieldName, IArrowArray leaf, int parentId, bool isKey,
        int outerRows, int[] outerOffsets, byte[]? outerValidity,
        bool anyMapNull, bool anyMapEmpty, RepDefLayer listLayer,
        CancellationToken cancellationToken)
    {
        // Resolve leaf encoding + bytes.
        byte[] leafBytes;
        CompressiveEncoding leafEncoding;
        string leafLogical;
        bool isVariable = leaf is StringArray or BinaryArray;
        if (leaf is StringArray sa)
            (leafBytes, leafEncoding, leafLogical) = BuildVariableLeafSingleChunk(sa, "string");
        else if (leaf is BinaryArray ba)
            (leafBytes, leafEncoding, leafLogical) = BuildVariableLeafSingleChunk(ba, "binary");
        else if (leaf is Decimal128Array d128)
        {
            var dt = (Decimal128Type)d128.Data.DataType;
            (leafBytes, leafEncoding, leafLogical) = BuildFixedLeaf(
                d128, dt.ByteWidth, $"decimal:128:{dt.Precision}:{dt.Scale}");
        }
        else if (leaf is Decimal256Array d256)
        {
            var dt = (Decimal256Type)d256.Data.DataType;
            (leafBytes, leafEncoding, leafLogical) = BuildFixedLeaf(
                d256, dt.ByteWidth, $"decimal:256:{dt.Precision}:{dt.Scale}");
        }
        else if (leaf is Apache.Arrow.Arrays.FixedSizeBinaryArray fsb)
        {
            int width = ((FixedSizeBinaryType)fsb.Data.DataType).ByteWidth;
            (leafBytes, leafEncoding, leafLogical) = BuildFixedLeaf(
                fsb, width, $"fixed_size_binary:{width}");
        }
        else
        {
            (leafBytes, leafEncoding, leafLogical) = BuildPrimitiveFlatLeaf(leaf);
        }

        bool leafNullable = leaf.NullCount > 0;
        byte[]? leafValidity = leafNullable ? ExtractValidityBitmap(leaf) : null;

        // Layers: [item, entries-struct, list]. The entries struct never
        // has its own nullability in Apache.Arrow's Map model — it's
        // ALL_VALID_ITEM (a marker layer that the cascade walker uses to
        // build a StructArray of length = visibleItems with no own nulls).
        // Slot positions assigned in cascade order (item first → list last).
        var itemLayer = leafNullable
            ? RepDefLayer.RepdefNullableItem
            : RepDefLayer.RepdefAllValidItem;
        var entriesLayer = RepDefLayer.RepdefAllValidItem;
        var layers = new List<RepDefLayer> { itemLayer, entriesLayer, listLayer };

        int next = 1;
        int itemNullDef = leafNullable ? next++ : 0;
        // entries layer is ALL_VALID — no slot bump.
        int listNullDef = 0, listEmptyDef = 0;
        switch (listLayer)
        {
            case RepDefLayer.RepdefNullAndEmptyList:
                listNullDef = next++; listEmptyDef = next++;
                break;
            case RepDefLayer.RepdefNullableList:
                listNullDef = next++;
                break;
            case RepDefLayer.RepdefEmptyableList:
                listEmptyDef = next++;
                break;
        }
        bool hasDef = leafNullable || anyMapNull || anyMapEmpty;

        // Compute level count and visible items in one pass.
        int totalLevels = 0;
        int visibleItems = 0;
        for (int i = 0; i < outerRows; i++)
        {
            bool isNull = anyMapNull && (outerValidity![i >> 3] & (1 << (i & 7))) == 0;
            int len = isNull ? 0 : outerOffsets[i + 1] - outerOffsets[i];
            if (isNull || len == 0) totalLevels += 1;
            else { totalLevels += len; visibleItems += len; }
        }

        // Build rep + def streams.
        var rep = new ushort[totalLevels];
        var def = hasDef ? new ushort[totalLevels] : null;
        var consumesPerLevel = new bool[totalLevels];
        int writePos = 0;
        for (int i = 0; i < outerRows; i++)
        {
            bool isNull = anyMapNull && (outerValidity![i >> 3] & (1 << (i & 7))) == 0;
            int len = isNull ? 0 : outerOffsets[i + 1] - outerOffsets[i];
            int rowStart = isNull ? 0 : outerOffsets[i];
            if (isNull)
            {
                rep[writePos] = 1;
                def![writePos] = (ushort)listNullDef;
                consumesPerLevel[writePos] = false;
                writePos++;
            }
            else if (len == 0)
            {
                rep[writePos] = 1;
                if (hasDef) def![writePos] = (ushort)listEmptyDef;
                consumesPerLevel[writePos] = false;
                writePos++;
            }
            else
            {
                for (int j = 0; j < len; j++)
                {
                    rep[writePos] = (ushort)(j == 0 ? 1 : 0);
                    if (hasDef)
                    {
                        bool itemValid = !leafNullable
                            || (leafValidity![(rowStart + j) >> 3]
                                & (1 << ((rowStart + j) & 7))) != 0;
                        def![writePos] = itemValid ? (ushort)0 : (ushort)itemNullDef;
                    }
                    consumesPerLevel[writePos] = true;
                    writePos++;
                }
            }
        }

        // For Variable inner: BuildVariableLeafSingleChunk built `leafBytes`
        // assuming all leaf items are visible (= length-prefixed offsets +
        // data for every row of the inner array). That matches when the
        // inner array length == visibleItems, which is true here because
        // there's no cascade-skipping (map-null rows simply don't appear in
        // the inner array — the inner is laid out contiguously).
        if (isVariable && leaf.Length != visibleItems)
            throw new InvalidOperationException(
                $"Map leaf '{fieldName}' length {leaf.Length} doesn't match visible-item " +
                $"count {visibleItems}; the inner array must contain exactly the visible items.");

        // Sanity: fixed-width leaves should likewise have leaf.Length = visibleItems.
        if (!isVariable && leaf.Length != visibleItems)
            throw new InvalidOperationException(
                $"Map leaf '{fieldName}' length {leaf.Length} doesn't match visible-item " +
                $"count {visibleItems}.");

        // Single-chunk page only.
        var chunk = new PageChunk(0, visibleItems, leafBytes,
            RepLevels: rep, DefLevels: def);

        // Repetition index (depth=1 = one list level).
        byte[] repIndex = BuildRepetitionIndex(new[] { chunk }, consumesPerLevel);

        var page = await BuildAndWritePageAsync(
            leafEncoding, visibleItems, new[] { chunk }, layers, cancellationToken,
            pageLength: outerRows,
            repetitionIndexBytes: repIndex,
            repetitionIndexDepth: 1)
            .ConfigureAwait(false);

        // Register column metadata + the leaf's schema field.
        var columnEncoding = ValuesColumnEncoding();
        var columnMeta = new ColumnMetadata { Encoding = columnEncoding };
        columnMeta.Pages.Add(page);
        _columns.Add(columnMeta);

        var fieldEncoding = leafEncoding.CompressionCase
                == CompressiveEncoding.CompressionOneofCase.Variable
            ? Proto.Encoding.VarBinary
            : Proto.Encoding.Plain;
        _fields.Add(new Proto.Field
        {
            Name = fieldName,
            Id = _fields.Count,
            ParentId = parentId,
            LogicalType = leafLogical,
            // Map keys are non-nullable in Apache Arrow's MapArray model;
            // values are nullable. We respect that here.
            Nullable = !isKey,
            Encoding = fieldEncoding,
        });
    }

    private async Task WriteListColumnCommonAsync(
        string name, string parentLogical,
        int outerLength, int outerNullCount, byte[]? outerValidity,
        int[] outerOffsets, IArrowArray innerValues,
        Apache.Arrow.Types.NestedType listType,
        CancellationToken cancellationToken,
        // When non-default the list is a child of an outer struct cascade.
        // The cascade's per-row "outermost null ancestor" indicators add a
        // null-def slot on top of the list's own layers.
        AncestorCascade? ancestorCascade = null,
        int parentId = -1)
    {
        IArrowType innerType = listType switch
        {
            Apache.Arrow.Types.ListType lt => lt.ValueDataType,
            LargeListType llt => llt.ValueDataType,
            _ => throw new InvalidOperationException(
                $"Unexpected list type {listType.GetType().Name}."),
        };

        // Decide value encoding from inner type. Fixed-width primitive →
        // Flat(N); string/binary → Variable with Flat(u32) offsets.
        bool isVariableInner = innerType is StringType or BinaryType;
        Apache.Arrow.Types.FixedWidthType? innerFw =
            innerType as Apache.Arrow.Types.FixedWidthType;
        if (!isVariableInner && innerFw is null)
            throw new NotSupportedException(
                $"LanceFileWriter doesn't yet support List<{innerType}> " +
                "(only fixed-width primitives, strings, and binary).");

        string innerLogical = isVariableInner
            ? (innerType is StringType ? "string" : "binary")
            : innerFw! switch
            {
                Apache.Arrow.Types.Int8Type => "int8",
                Apache.Arrow.Types.UInt8Type => "uint8",
                Apache.Arrow.Types.Int16Type => "int16",
                Apache.Arrow.Types.UInt16Type => "uint16",
                Apache.Arrow.Types.Int32Type => "int32",
                Apache.Arrow.Types.UInt32Type => "uint32",
                Apache.Arrow.Types.Int64Type => "int64",
                Apache.Arrow.Types.UInt64Type => "uint64",
                Apache.Arrow.Types.FloatType => "float",
                Apache.Arrow.Types.DoubleType => "double",
                _ => throw new NotSupportedException(
                    $"List inner type {innerFw} is not yet supported by the writer."),
            };

        int outerRows = outerLength;
        int innerBytesPerItem = isVariableInner ? 0 : innerFw!.BitWidth / 8;

        // Detect null/empty content so we pick the minimal layer combination.
        // pylance and lance-rs's reader both happily accept e.g.
        // NULL_AND_EMPTY_LIST when neither nulls nor empties exist, but the
        // tighter encoding produces smaller def buffers (or no def buffer at
        // all for ALL_VALID_LIST).
        bool anyNull = outerNullCount > 0;
        bool anyEmpty = false;
        for (int i = 0; i < outerRows; i++)
        {
            bool isNull = anyNull && (outerValidity![i >> 3] & (1 << (i & 7))) == 0;
            if (isNull) continue;
            int len = outerOffsets[i + 1] - outerOffsets[i];
            if (len == 0) { anyEmpty = true; break; }
        }

        // Inner-element nulls trigger NULLABLE_ITEM at the leaf layer.
        bool anyInnerNull = innerValues.NullCount > 0;
        byte[]? innerValidity = anyInnerNull ? ExtractValidityBitmap(innerValues) : null;

        // Layer order is leaf-first, so layers[0] is the item layer and
        // layers[1] is the list layer. Ancestor layers (struct cascade
        // above the list) follow at indices 2..N. The reader walks them
        // outermost-last → innermost-first, assigning def slots in
        // ascending layer order.
        var itemLayer = anyInnerNull
            ? RepDefLayer.RepdefNullableItem
            : RepDefLayer.RepdefAllValidItem;

        int next = 1;
        int itemNullDef = anyInnerNull ? next++ : 0;
        int listNullDef = 0, listEmptyDef = 0;

        Proto.Encodings.V21.RepDefLayer listLayer;
        if (anyNull && anyEmpty)
        {
            listLayer = RepDefLayer.RepdefNullAndEmptyList;
            listNullDef = next++; listEmptyDef = next++;
        }
        else if (anyNull)
        {
            listLayer = RepDefLayer.RepdefNullableList;
            listNullDef = next++;
        }
        else if (anyEmpty)
        {
            listLayer = RepDefLayer.RepdefEmptyableList;
            listEmptyDef = next++;
        }
        else
        {
            listLayer = RepDefLayer.RepdefAllValidList;
        }

        // Resolve ancestor layer slots. layerNullDef[2..] tracks the def
        // slot for each ancestor; -1 for ALL_VALID ancestors.
        IReadOnlyList<RepDefLayer> ancestorLayers = ancestorCascade?.Layers
            ?? System.Array.Empty<RepDefLayer>();
        int[] ancestorNullDef = new int[ancestorLayers.Count];
        for (int k = 0; k < ancestorLayers.Count; k++)
            ancestorNullDef[k] = ancestorLayers[k] == RepDefLayer.RepdefNullableItem
                ? next++ : -1;

        int[]? perRowAncestorOuter = ancestorCascade?.OutermostNullAncestorPerRow;
        bool anyAncestorNull = false;
        if (perRowAncestorOuter is not null)
        {
            for (int i = 0; i < outerRows; i++)
                if (perRowAncestorOuter[i] >= 0) { anyAncestorNull = true; break; }
        }
        bool hasDef = anyInnerNull || anyNull || anyEmpty || anyAncestorNull;

        // Compute level count and visible items in one pass. Ancestor-null
        // rows behave like list-null rows for level counting (single rep
        // event, no value slots consumed) — the def value comes from the
        // outermost ancestor layer rather than the list's own layer.
        int totalLevels = 0;
        int visibleItems = 0;
        for (int i = 0; i < outerRows; i++)
        {
            bool ancestorNull = perRowAncestorOuter is not null
                && perRowAncestorOuter[i] >= 0;
            bool isNull = anyNull && (outerValidity![i >> 3] & (1 << (i & 7))) == 0;
            int len = (ancestorNull || isNull) ? 0 : outerOffsets[i + 1] - outerOffsets[i];
            if (ancestorNull || isNull || len == 0) totalLevels += 1;
            else { totalLevels += len; visibleItems += len; }
        }

        // Build rep/def streams along with a parallel "consumes a value
        // slot" indicator per level (true for inner-item entries, false for
        // null/empty/cascade markers). The chunker uses this indicator to
        // align chunk boundaries with visible-item counts.
        var rep = new ushort[totalLevels];
        var def = hasDef ? new ushort[totalLevels] : null;
        var consumesPerLevel = new bool[totalLevels];
        int writePos = 0;
        for (int i = 0; i < outerRows; i++)
        {
            int ancestorIdx = perRowAncestorOuter is not null
                ? perRowAncestorOuter[i] : -1;
            bool ancestorNull = ancestorIdx >= 0;
            bool isNull = anyNull && (outerValidity![i >> 3] & (1 << (i & 7))) == 0;
            int len = (ancestorNull || isNull) ? 0 : outerOffsets[i + 1] - outerOffsets[i];
            int rowStart = (ancestorNull || isNull) ? 0 : outerOffsets[i];

            if (ancestorNull)
            {
                // Outer struct cascade dominates — emit one event using the
                // outermost ancestor's def slot.
                rep[writePos] = 1;
                int slot = ancestorNullDef[ancestorIdx];
                if (slot < 0)
                    throw new InvalidOperationException(
                        $"Cascade marked row {i} null at ancestor {ancestorIdx} but the layer has no def slot.");
                def![writePos] = (ushort)slot;
                consumesPerLevel[writePos] = false;
                writePos++;
            }
            else if (isNull)
            {
                rep[writePos] = 1;
                def![writePos] = (ushort)listNullDef;
                consumesPerLevel[writePos] = false;
                writePos++;
            }
            else if (len == 0)
            {
                rep[writePos] = 1;
                if (hasDef) def![writePos] = (ushort)listEmptyDef;
                consumesPerLevel[writePos] = false;
                writePos++;
            }
            else
            {
                for (int j = 0; j < len; j++)
                {
                    rep[writePos] = (ushort)(j == 0 ? 1 : 0);
                    if (hasDef)
                    {
                        // Item-level null is detected against the inner Arrow
                        // array's own validity bitmap at index = rowStart + j.
                        bool itemValid = !anyInnerNull
                            || (innerValidity![(rowStart + j) >> 3] & (1 << ((rowStart + j) & 7))) != 0;
                        def![writePos] = itemValid ? (ushort)0 : (ushort)itemNullDef;
                    }
                    consumesPerLevel[writePos] = true;
                    writePos++;
                }
            }
        }

        // Build per-visible-item byte data for the chunker. For fixed-width
        // inner: a contiguous valueBytes (visibleItems × bpv). For variable
        // inner: a flat data buffer (no offsets — the chunker rebuilds them
        // per chunk) plus a per-visible-item byte length array.
        // Helper: returns true if row i should contribute NO visible items
        // (either ancestor cascade null, list null, or list empty).
        bool RowSkipsValueSlots(int i)
        {
            if (perRowAncestorOuter is not null && perRowAncestorOuter[i] >= 0)
                return true;
            if (anyNull && (outerValidity![i >> 3] & (1 << (i & 7))) == 0)
                return true;
            return false;
        }

        byte[] flatValueBytes;
        int[]? dataBytesPerVisible = null;
        CompressiveEncoding valueEncoding;
        if (isVariableInner)
        {
            var binArr = (BinaryArray)innerValues;
            dataBytesPerVisible = new int[visibleItems];
            int totalDataLen = 0;
            int v = 0;
            for (int i = 0; i < outerRows; i++)
            {
                if (RowSkipsValueSlots(i)) continue;
                int start = outerOffsets[i];
                int end = outerOffsets[i + 1];
                for (int k = start; k < end; k++)
                {
                    int rowLen = binArr.GetBytes(k).Length;
                    dataBytesPerVisible[v++] = rowLen;
                    totalDataLen += rowLen;
                }
            }
            flatValueBytes = new byte[totalDataLen];
            int writeCursor = 0;
            for (int i = 0; i < outerRows; i++)
            {
                if (RowSkipsValueSlots(i)) continue;
                int start = outerOffsets[i];
                int end = outerOffsets[i + 1];
                for (int k = start; k < end; k++)
                {
                    var rowBytes = binArr.GetBytes(k);
                    rowBytes.CopyTo(flatValueBytes.AsSpan(writeCursor));
                    writeCursor += rowBytes.Length;
                }
            }
            valueEncoding = new CompressiveEncoding
            {
                Variable = new Proto.Encodings.V21.Variable
                {
                    Offsets = new CompressiveEncoding
                    {
                        Flat = new Proto.Encodings.V21.Flat { BitsPerValue = 32 },
                    },
                },
            };
        }
        else
        {
            int valueBytesLen = checked(visibleItems * innerBytesPerItem);
            flatValueBytes = new byte[valueBytesLen];
            if (visibleItems > 0)
            {
                var innerValuesBuf = innerValues.Data.Buffers[1];
                int outBytes = 0;
                for (int i = 0; i < outerRows; i++)
                {
                    if (RowSkipsValueSlots(i)) continue;
                    int start = outerOffsets[i];
                    int end = outerOffsets[i + 1];
                    int rowLen = end - start;
                    if (rowLen == 0) continue;
                    int byteCount = rowLen * innerBytesPerItem;
                    innerValuesBuf.Span.Slice(start * innerBytesPerItem, byteCount)
                        .CopyTo(flatValueBytes.AsSpan(outBytes, byteCount));
                    outBytes += byteCount;
                }
            }
            valueEncoding = FlatEncoding(innerBytesPerItem * 8);
        }

        // Chunk the page. Each non-last chunk gets a power-of-2 visible-item
        // count; the last chunk takes whatever's left. Boundaries can sit
        // inside a single list (the rep/def streams concatenate transparently
        // across chunks; only the visible-item count determines log_num_values).
        var pageChunks = ChunkListPage(
            rep, def, consumesPerLevel,
            isVariableInner, innerBytesPerItem, dataBytesPerVisible,
            flatValueBytes, hasDef, totalLevels, visibleItems);

        var layers = new List<RepDefLayer>(2 + ancestorLayers.Count) { itemLayer, listLayer };
        layers.AddRange(ancestorLayers);

        ThrowIfFinalized();
        if (_totalRows < 0) _totalRows = outerRows;
        else if (_totalRows != outerRows)
            throw new ArgumentException(
                $"Column '{name}' has {outerRows} rows but earlier columns have {_totalRows}.",
                nameof(name));

        // Compute the repetition_index buffer: per chunk, (depth+1) u64
        // values. For our single-list-level pages depth=1, so 2 u64 per
        // chunk: [rowsClosingInChunk, leftoverItemsAtEndOfChunk].
        // Pylance's reader uses this for random row access — without it,
        // lance.dataset() and even lance.file.LanceFileReader stop reading
        // after the first chunk.
        byte[] repIndex = BuildRepetitionIndex(pageChunks, consumesPerLevel);

        var page = await BuildAndWritePageAsync(
            valueEncoding, visibleItems, pageChunks, layers, cancellationToken,
            pageLength: outerRows,
            repetitionIndexBytes: repIndex,
            repetitionIndexDepth: 1)
            .ConfigureAwait(false);

        // Keep the Arrow list's child name ("item" from pyarrow, "element" from Parquet-derived schemas):
        // a dataset rewrite checks the file's fields against the manifest's by name (#998).
        string itemName = listType switch
        {
            Apache.Arrow.Types.ListType lt => lt.ValueField.Name,
            LargeListType llt => llt.ValueField.Name,
            _ => "item",
        };
        RegisterListColumn(name, parentLogical, innerLogical, valueEncoding, new[] { page }, parentId, itemName);
    }

    /// <summary>
    /// Build the repetition_index buffer for a list page (depth=1). Writes
    /// 2×N u64s (where N = #chunks): per chunk i, <c>[rowsClosed,
    /// leftoverItems]</c>. <c>rowsClosed</c> counts top-level list rows that
    /// finish within chunk i (including null/empty rows that close in one
    /// step); <c>leftoverItems</c> is the count of items already emitted
    /// into the still-open row at end of chunk (or 0 if no row is open).
    /// At end-of-stream any still-open row is implicitly closed and recorded
    /// in the last chunk's <c>rowsClosed</c>.
    /// </summary>
    private static byte[] BuildRepetitionIndex(
        IReadOnlyList<PageChunk> chunks, bool[] consumesPerLevel)
    {
        int n = chunks.Count;
        var buf = new byte[n * 2 * sizeof(ulong)];
        bool rowOpen = false;
        int itemsInRow = 0;
        int globalLevelCursor = 0;
        for (int c = 0; c < n; c++)
        {
            int rowsClosed = 0;
            ushort[]? rep = chunks[c].RepLevels;
            if (rep is null)
            {
                // No-rep page: there's nothing list-shaped here. Emit zeros.
                BinaryPrimitives.WriteUInt64LittleEndian(
                    buf.AsSpan(c * 16 + 0, 8), 0);
                BinaryPrimitives.WriteUInt64LittleEndian(
                    buf.AsSpan(c * 16 + 8, 8), 0);
                continue;
            }
            for (int k = 0; k < rep.Length; k++)
            {
                bool consuming = consumesPerLevel[globalLevelCursor + k];
                if (rep[k] == 1)
                {
                    if (rowOpen)
                    {
                        rowsClosed++;
                        rowOpen = false;
                        itemsInRow = 0;
                    }
                    if (consuming)
                    {
                        rowOpen = true;
                        itemsInRow = 1;
                    }
                    else
                    {
                        rowsClosed++;
                        rowOpen = false;
                        itemsInRow = 0;
                    }
                }
                else
                {
                    // rep=0 = continuation; must be consuming.
                    itemsInRow++;
                }
            }
            if (c == n - 1 && rowOpen)
            {
                // Implicit close at end-of-stream — the still-open row
                // counts as "closing in" the last chunk.
                rowsClosed++;
                rowOpen = false;
                itemsInRow = 0;
            }
            BinaryPrimitives.WriteUInt64LittleEndian(
                buf.AsSpan(c * 16 + 0, 8), (ulong)rowsClosed);
            BinaryPrimitives.WriteUInt64LittleEndian(
                buf.AsSpan(c * 16 + 8, 8), (ulong)itemsInRow);
            globalLevelCursor += rep.Length;
        }
        return buf;
    }

    /// <summary>
    /// Slice a list page's full rep/def/value streams into one or more
    /// 32 KiB-bounded chunks. Non-last chunks contain exactly 2^k visible
    /// items (so the chunk meta word's <c>log_num_values</c> field can
    /// represent them); the last chunk may contain any number of remaining
    /// items. Boundaries are picked greedily — try the largest 2^k that
    /// fits in budget — and trailing non-consuming levels (null / empty /
    /// cascade markers right after a 2^k boundary) are folded into the
    /// current chunk so the next chunk starts on a value-slot-consuming
    /// entry.
    /// </summary>
    private static List<PageChunk> ChunkListPage(
        ushort[] rep, ushort[]? def, bool[] consumesPerLevel,
        bool isVariableInner, int innerBytesPerItem,
        int[]? dataBytesPerVisible,
        byte[] flatValueBytes,
        bool hasDef, int totalLevels, int visibleItems)
    {
        var chunks = new List<PageChunk>();
        int levelCursor = 0;
        int visibleCursor = 0;
        int dataByteCursor = 0;

        while (levelCursor < totalLevels || (chunks.Count == 0 && visibleItems == 0))
        {
            int remainingLevels = totalLevels - levelCursor;
            int remainingVisible = visibleItems - visibleCursor;

            // Try fitting EVERYTHING remaining in one (last) chunk.
            int trialDataBytes = isVariableInner
                ? SumDataBytes(dataBytesPerVisible!, visibleCursor, visibleCursor + remainingVisible)
                : 0;
            if (FitsInChunkBudget(remainingLevels, remainingVisible, trialDataBytes,
                    isVariableInner, innerBytesPerItem, hasDef))
            {
                chunks.Add(BuildListChunk(
                    rep, def, levelCursor, remainingLevels,
                    visibleCursor, remainingVisible,
                    isVariableInner, innerBytesPerItem,
                    dataBytesPerVisible, flatValueBytes,
                    dataByteCursor, trialDataBytes));
                break;
            }

            // Need a non-last chunk. Try the largest power-of-2 visible-item
            // count whose chunk fits in budget, walking down from the largest
            // viable 2^k.
            int targetK = Log2Floor(remainingVisible);
            // Cap so we leave at least 1 visible for a future last chunk.
            // (Equal would have been the "all remaining fits" branch above.)
            if ((1 << targetK) >= remainingVisible) targetK--;
            int chosen = -1;
            int chosenLevels = 0;
            int chosenDataBytes = 0;
            for (int k = targetK; k >= 1; k--)
            {
                int v = 1 << k;
                if (v >= remainingVisible) continue;

                // Find the level after which we've consumed v visible items.
                int found = levelCursor;
                int consumed = 0;
                while (found < totalLevels && consumed < v)
                {
                    if (consumesPerLevel[found]) consumed++;
                    found++;
                }
                int trialNumLevels = found - levelCursor;
                int trialDB = isVariableInner
                    ? SumDataBytes(dataBytesPerVisible!, visibleCursor, visibleCursor + v)
                    : 0;
                if (FitsInChunkBudget(trialNumLevels, v, trialDB,
                        isVariableInner, innerBytesPerItem, hasDef))
                {
                    // Greedily fold trailing non-consuming levels into this
                    // chunk if they still fit; otherwise leave them for the
                    // next chunk.
                    int extended = found;
                    while (extended < totalLevels && !consumesPerLevel[extended])
                        extended++;
                    int extendedNumLevels = extended - levelCursor;
                    if (FitsInChunkBudget(extendedNumLevels, v, trialDB,
                            isVariableInner, innerBytesPerItem, hasDef))
                    {
                        found = extended;
                        trialNumLevels = extendedNumLevels;
                    }

                    chosen = v;
                    chosenLevels = trialNumLevels;
                    chosenDataBytes = trialDB;
                    levelCursor += chosenLevels;
                    visibleCursor += v;
                    chunks.Add(BuildListChunk(
                        rep, def, levelCursor - chosenLevels, chosenLevels,
                        visibleCursor - v, v,
                        isVariableInner, innerBytesPerItem,
                        dataBytesPerVisible, flatValueBytes,
                        dataByteCursor, chosenDataBytes));
                    dataByteCursor += chosenDataBytes;
                    break;
                }
            }
            if (chosen < 0)
                throw new NotSupportedException(
                    "List page cannot fit even a 2-item non-last chunk in the 32 KiB budget; " +
                    "very large per-item payloads are not yet supported by the writer.");
        }

        if (chunks.Count == 0)
        {
            // Empty page (visibleItems = 0 and totalLevels = 0). Emit a
            // single zero-item chunk to keep the chunk-meta buffer non-empty.
            chunks.Add(new PageChunk(0, 0, System.Array.Empty<byte>(),
                RepLevels: rep, DefLevels: def));
        }
        return chunks;
    }

    private static int SumDataBytes(int[] perVisible, int start, int end)
    {
        int total = 0;
        for (int i = start; i < end; i++) total += perVisible[i];
        return total;
    }

    private static bool FitsInChunkBudget(
        int numLevels, int visibleItems, int dataBytes,
        bool isVariableInner, int innerBytesPerItem, bool hasDef)
    {
        // Size the header for the v2.2 grammar (u32 value-buffer size), which
        // is never smaller than the v2.1 one (u16), so one budget fits both.
        int header = 2 + 2 + (hasDef ? 2 : 0) + 4;
        int headerPadded = AlignUp(header, MiniBlockAlignment);
        int repPadded = AlignUp(numLevels * sizeof(ushort), MiniBlockAlignment);
        int defPadded = hasDef ? AlignUp(numLevels * sizeof(ushort), MiniBlockAlignment) : 0;
        int valueBytes = isVariableInner
            ? checked((visibleItems + 1) * sizeof(uint) + dataBytes)
            : visibleItems * innerBytesPerItem;
        int chunkTotal = AlignUp(
            headerPadded + repPadded + defPadded + AlignUp(valueBytes, MiniBlockAlignment),
            MiniBlockAlignment);
        // dividedBytes is 12 bits → max chunkTotal = (4096 + 1) * 8 = 32 KiB.
        return chunkTotal <= MaxChunkBytes;
    }

    private static PageChunk BuildListChunk(
        ushort[] rep, ushort[]? def,
        int levelStart, int numLevels,
        int visibleStart, int visibleCount,
        bool isVariableInner, int innerBytesPerItem,
        int[]? dataBytesPerVisible, byte[] flatValueBytes,
        int dataByteCursor, int chunkDataBytes)
    {
        var repSlice = new ushort[numLevels];
        System.Array.Copy(rep, levelStart, repSlice, 0, numLevels);
        ushort[]? defSlice = null;
        if (def is not null)
        {
            defSlice = new ushort[numLevels];
            System.Array.Copy(def, levelStart, defSlice, 0, numLevels);
        }

        byte[] valueBuf;
        if (isVariableInner)
        {
            int offsetsLen = checked((visibleCount + 1) * sizeof(uint));
            valueBuf = new byte[offsetsLen + chunkDataBytes];
            uint cursor = (uint)offsetsLen;
            BinaryPrimitives.WriteUInt32LittleEndian(valueBuf.AsSpan(0, 4), cursor);
            for (int i = 0; i < visibleCount; i++)
            {
                cursor += (uint)dataBytesPerVisible![visibleStart + i];
                BinaryPrimitives.WriteUInt32LittleEndian(
                    valueBuf.AsSpan((i + 1) * sizeof(uint), 4), cursor);
            }
            if (chunkDataBytes > 0)
            {
                flatValueBytes.AsSpan(dataByteCursor, chunkDataBytes)
                    .CopyTo(valueBuf.AsSpan(offsetsLen));
            }
        }
        else
        {
            int byteCount = visibleCount * innerBytesPerItem;
            valueBuf = new byte[byteCount];
            if (byteCount > 0)
            {
                flatValueBytes.AsSpan(visibleStart * innerBytesPerItem, byteCount)
                    .CopyTo(valueBuf);
            }
        }

        return new PageChunk(visibleStart, visibleCount, valueBuf,
            RepLevels: repSlice, DefLevels: defSlice);
    }

    private Task WriteVariableColumnAsync(
        string name, string logicalType, BinaryArray array,
        CancellationToken cancellationToken)
    {
        // Lance v2.1 Variable wire format (per chunk):
        //   value buffer = (chunkItems + 1) × u32 absolute offsets, then
        //                  concatenated data bytes
        // offsets[0] = (chunkItems + 1) * 4 (start of data section in this
        // chunk's value buffer); offsets[i+1] = offsets[i] + len(item i).
        // Multi-chunk: each chunk has its own self-contained offsets array
        // (relative within the chunk), so we just need to chunk by byte
        // budget. Non-last chunks must have power-of-2 item counts.
        int numItems = array.Length;
        bool hasDef = array.NullCount > 0;

        var chunks = new List<(int itemStart, int itemCount, byte[] valueBuf)>();
        int idx = 0;
        while (idx < numItems)
        {
            int items = 0;
            int dataBytes = 0;
            while (idx + items < numItems)
            {
                int newCount = items + 1;
                int newDataBytes = dataBytes + array.GetBytes(idx + items).Length;
                int valueBufLen = (newCount + 1) * sizeof(uint) + newDataBytes;
                int total = ChunkTotalBytes(newCount, valueBufLen, hasDef);
                if (total > MaxChunkBytes) break;
                items = newCount;
                dataBytes = newDataBytes;
            }
            if (items == 0)
                throw new InvalidOperationException(
                    $"Variable item at index {idx} alone exceeds the {MaxChunkBytes}-byte chunk limit.");
            bool isLast = idx + items == numItems;
            int finalItems = isLast ? items : Pow2Floor(items);
            byte[] valueBuf = BuildVariableChunkValueBuffer(array, idx, finalItems);
            chunks.Add((idx, finalItems, valueBuf));
            idx += finalItems;
        }

        var valueEncoding = new CompressiveEncoding
        {
            Variable = new Proto.Encodings.V21.Variable
            {
                Offsets = new CompressiveEncoding
                {
                    Flat = new Proto.Encodings.V21.Flat { BitsPerValue = 32 },
                },
                // values: leave unset = no further compression on the data bytes
            },
        };

        return WriteMultiChunkPageAsync(
            name, logicalType, valueEncoding, numItems, chunks,
            ExtractValidityBitmap(array), array.NullCount, cancellationToken);
    }

    private const int MaxChunkBytes = 4096 * MiniBlockAlignment; // 32 KiB; v2.1 chunk-meta divided_bytes is 12 bits

    private static int LargestPow2FlatChunkSize(int bytesPerValue, bool hasDef)
    {
        // Find largest 2^k such that the resulting chunk fits in MaxChunkBytes.
        for (int log2 = 15; log2 >= 1; log2--)
        {
            int items = 1 << log2;
            int valueBufLen = items * bytesPerValue;
            if (ChunkTotalBytes(items, valueBufLen, hasDef) <= MaxChunkBytes)
                return items;
        }
        return 1;
    }

    private static int ChunkTotalBytes(int items, int valueBufLen, bool hasDef)
    {
        int headerPadded = AlignUp(hasDef ? 6 : 4, MiniBlockAlignment);
        int defPadded = hasDef ? AlignUp(items * sizeof(ushort), MiniBlockAlignment) : 0;
        return headerPadded + defPadded + AlignUp(valueBufLen, MiniBlockAlignment);
    }

    private static int Pow2Floor(int n)
    {
        if (n < 1) return 1;
        int p = 1;
        while ((p << 1) <= n) p <<= 1;
        return p;
    }

    private static byte[] BuildVariableChunkValueBuffer(BinaryArray array, int itemStart, int itemCount)
    {
        int totalDataLen = 0;
        for (int i = 0; i < itemCount; i++)
            totalDataLen += array.GetBytes(itemStart + i).Length;
        int offsetsBytes = checked((itemCount + 1) * sizeof(uint));
        byte[] buf = new byte[offsetsBytes + totalDataLen];
        uint dataCursor = (uint)offsetsBytes;
        BinaryPrimitives.WriteUInt32LittleEndian(buf.AsSpan(0, sizeof(uint)), dataCursor);
        for (int i = 0; i < itemCount; i++)
        {
            var rowBytes = array.GetBytes(itemStart + i);
            rowBytes.CopyTo(buf.AsSpan((int)dataCursor));
            dataCursor += (uint)rowBytes.Length;
            BinaryPrimitives.WriteUInt32LittleEndian(
                buf.AsSpan((i + 1) * sizeof(uint), sizeof(uint)), dataCursor);
        }
        return buf;
    }

    /// <summary>
    /// Per-chunk page payload. <see cref="ItemCount"/> is the number of
    /// visible items in the chunk (used to derive <c>log_num_values</c> in
    /// the chunk metadata word). <see cref="RepLevels"/> and
    /// <see cref="DefLevels"/> are the pre-encoded chunk-local rep/def
    /// streams when the page carries them — both must have the same length
    /// (= <c>num_levels</c> in the chunk header). Either may be null when
    /// the corresponding compression isn't set on the layout.
    /// </summary>
    private readonly record struct PageChunk(
        int ItemStart,
        int ItemCount,
        byte[] ValueBuf,
        ushort[]? RepLevels = null,
        ushort[]? DefLevels = null);

    /// <summary>
    /// Single-page wrapper around <see cref="BuildAndWritePageAsync"/> +
    /// <see cref="RegisterColumn"/> — the common path for the typed Write
    /// methods when each column is one page.
    /// </summary>
    private async Task WriteMultiChunkPageAsync(
        string name,
        string logicalType,
        CompressiveEncoding valueEncoding,
        int numItems,
        IReadOnlyList<(int itemStart, int itemCount, byte[] valueBuf)> chunks,
        byte[]? validityBitmap,
        int nullCount,
        CancellationToken cancellationToken)
    {
        ThrowIfFinalized();
        if (_totalRows < 0) _totalRows = numItems;
        else if (_totalRows != numItems)
            throw new ArgumentException(
                $"Column '{name}' has {numItems} rows but earlier columns have {_totalRows}.",
                nameof(numItems));

        bool hasDef = nullCount > 0 && validityBitmap is not null;
        var pageChunks = new PageChunk[chunks.Count];
        for (int c = 0; c < chunks.Count; c++)
        {
            var (itemStart, itemCount, valueBuf) = chunks[c];
            ushort[]? defLevels = null;
            if (hasDef)
            {
                defLevels = new ushort[itemCount];
                for (int i = 0; i < itemCount; i++)
                {
                    int globalIdx = itemStart + i;
                    bool valid = (validityBitmap![globalIdx >> 3] & (1 << (globalIdx & 7))) != 0;
                    defLevels[i] = valid ? (ushort)0 : (ushort)1;
                }
            }
            pageChunks[c] = new PageChunk(itemStart, itemCount, valueBuf,
                RepLevels: null, DefLevels: defLevels);
        }

        var layers = new List<RepDefLayer>
        {
            hasDef ? RepDefLayer.RepdefNullableItem : RepDefLayer.RepdefAllValidItem,
        };

        var page = await BuildAndWritePageAsync(
            valueEncoding, numItems, pageChunks, layers, cancellationToken)
            .ConfigureAwait(false);
        RegisterColumn(name, logicalType, valueEncoding, new[] { page });
    }

    /// <summary>
    /// Emits a multi-chunk MiniBlockLayout page for any value encoding with
    /// <c>num_buffers = 1</c>. Each entry in <paramref name="chunks"/>
    /// supplies that chunk's items range and its post-def value buffer
    /// (Flat: raw little-endian values; Variable: per-chunk
    /// <c>(items+1)</c> absolute u32 offsets followed by data bytes). The
    /// helper assembles each chunk's header + def bytes (if any) + value
    /// buffer, packs all chunks into buffer 1, and writes a u16-per-chunk
    /// metadata word into buffer 0. Non-last chunks must have power-of-2
    /// item counts (encoded as <c>log_num_values</c>); the last chunk's
    /// item count is recovered as <c>numItems - sum(prior chunks)</c>.
    ///
    /// <para>Returns a fully-populated <see cref="ColumnMetadata.Types.Page"/>
    /// the caller can attach to a column proto. Does NOT touch
    /// <see cref="_columns"/> / <see cref="_fields"/>; multi-page columns
    /// call this once per page and register the column at the end.</para>
    /// </summary>
    private async Task<ColumnMetadata.Types.Page> BuildAndWritePageAsync(
        CompressiveEncoding valueEncoding,
        int numItems,
        IReadOnlyList<PageChunk> chunks,
        IReadOnlyList<RepDefLayer> layers,
        CancellationToken cancellationToken,
        // For list pages outer rows ≠ visible items: Page.length carries the
        // logical (top-level) row count while MiniBlockLayout.num_items
        // carries the value-slot count. When pageLength is null we use
        // numItems for both (correct for non-list shapes).
        int? pageLength = null,
        // List pages also carry a 3rd page buffer (repetition_index) plus a
        // repetition_index_depth on the layout. The buffer holds
        // (depth+1) × num_chunks u64 values describing how many top-level
        // rows close in each chunk and how many leftover items are in the
        // currently-open row at end of chunk.
        byte[]? repetitionIndexBytes = null,
        int repetitionIndexDepth = 0)
    {
        int N = chunks.Count;
        bool hasRep = N > 0 && chunks[0].RepLevels is not null;
        bool hasDef = N > 0 && chunks[0].DefLevels is not null;

        // Optionally wrap the value buffer in General(ZSTD, original) per
        // chunk. The reader's DecodeFixedWidthMiniBlock unwraps this for
        // fixed-width primitive Flat values; FSL, Bool, Variable, and
        // nested cascades aren't yet supported on the reader's compressed
        // path so we limit wrapping to the scope they accept.
        if (_compression == LanceCompressionScheme.Zstd
            && !hasRep
            && layers.Count == 1
            && valueEncoding.CompressionCase == CompressiveEncoding.CompressionOneofCase.Flat
            && valueEncoding.Flat.BitsPerValue >= 8
            && valueEncoding.Flat.BitsPerValue % 8 == 0)
        {
            chunks = CompressFlatChunksZstd(chunks);
            valueEncoding = new CompressiveEncoding
            {
                General = new Proto.Encodings.V21.General
                {
                    Compression = new Proto.Encodings.V21.BufferCompression
                    {
                        Scheme = Proto.Encodings.V21.CompressionScheme.CompressionAlgorithmZstd,
                    },
                    Values = valueEncoding,
                },
            };
        }

        // v2.2 files require the "large chunk" grammar (lance-file
        // v2_2/reader.rs refuses a mini-block page without has_large_chunk)
        // and v2.1 files forbid it: u32 chunk-metadata words and a u32
        // value-buffer size in each chunk header instead of u16s.
        bool largeChunk = _version == LanceVersion.V2_2;

        // num_levels (u16) + optional rep_size (u16) + optional def_size (u16)
        // + value_buf_size (u16, or u32 with the large-chunk grammar).
        int headerLen = 2 + (hasRep ? 2 : 0) + (hasDef ? 2 : 0) + (largeChunk ? 4 : 2);
        int headerPadded = AlignUp(headerLen, MiniBlockAlignment);

        byte[][] chunkBytes = new byte[N][];
        uint[] metaWords = new uint[N];
        long dataTotal = 0;

        for (int c = 0; c < N; c++)
        {
            PageChunk chunk = chunks[c];
            int itemCount = chunk.ItemCount;
            byte[] chunkValueBuf = chunk.ValueBuf;
            int valueBufLen = chunkValueBuf.Length;

            int numLevels = chunk.RepLevels?.Length ?? chunk.DefLevels?.Length ?? 0;
            if (chunk.RepLevels is not null && chunk.DefLevels is not null
                && chunk.RepLevels.Length != chunk.DefLevels.Length)
                throw new InvalidOperationException(
                    $"Chunk {c}: rep ({chunk.RepLevels.Length}) and def " +
                    $"({chunk.DefLevels.Length}) level counts must match.");

            int repByteLen = chunk.RepLevels is null ? 0 : chunk.RepLevels.Length * sizeof(ushort);
            int repPadded = hasRep ? AlignUp(repByteLen, MiniBlockAlignment) : 0;
            int defByteLen = chunk.DefLevels is null ? 0 : chunk.DefLevels.Length * sizeof(ushort);
            int defPadded = hasDef ? AlignUp(defByteLen, MiniBlockAlignment) : 0;
            int chunkTotal = AlignUp(headerPadded + repPadded + defPadded + valueBufLen, MiniBlockAlignment);
            int dividedBytes = (chunkTotal / MiniBlockAlignment) - 1;
            if (dividedBytes < 0 || (!largeChunk && dividedBytes > 0xFFF))
                throw new InvalidOperationException(
                    $"Chunk {c} byte length {chunkTotal} cannot be encoded as a v2.1 mini-block word.");

            int logNumValues;
            bool isLast = c == N - 1;
            if (isLast)
            {
                // The reader spec says log_num_values is ignored for the last
                // chunk (size = items_in_page - prior_values), but pylance
                // always writes 0 there and its lance.dataset() decoder
                // appears to rely on that. Match the convention so v2.1
                // datasets we produce open via lance.dataset().
                logNumValues = 0;
            }
            else
            {
                int log2 = Log2Floor(itemCount);
                if ((1 << log2) != itemCount || log2 == 0)
                    throw new InvalidOperationException(
                        $"Non-last chunk {c} item count {itemCount} must be a power of 2 >= 2.");
                logNumValues = log2;
            }
            metaWords[c] = ((uint)dividedBytes << 4) | (uint)(logNumValues & 0xF);

            byte[] cb = new byte[chunkTotal];
            int cursor = 0;
            // num_levels: for chunks that carry rep or def, this is the
            // count of levels in the rep/def buffers. For the FSL
            // value-compression path the reader asserts num_levels ==
            // num_rows even without def; otherwise (no rep, no def, not FSL)
            // the reader treats num_levels = 0.
            bool isFsl = valueEncoding.CompressionCase
                == CompressiveEncoding.CompressionOneofCase.FixedSizeList;
            int numLevelsHeader = (hasRep || hasDef) ? numLevels : (isFsl ? itemCount : 0);
            BinaryPrimitives.WriteUInt16LittleEndian(
                cb.AsSpan(cursor, 2), checked((ushort)numLevelsHeader));
            cursor += 2;
            if (hasRep)
            {
                BinaryPrimitives.WriteUInt16LittleEndian(
                    cb.AsSpan(cursor, 2), checked((ushort)repByteLen));
                cursor += 2;
            }
            if (hasDef)
            {
                BinaryPrimitives.WriteUInt16LittleEndian(
                    cb.AsSpan(cursor, 2), checked((ushort)defByteLen));
                cursor += 2;
            }
            // The recorded value-buffer size is what lance's decompressor is
            // handed, so it must be what pylance records; the chunk itself is
            // still padded to the 8-byte mini-block alignment.
            //  - Flat / FSL / General(ZSTD): the EXACT length. lance 14 checks
            //    a Flat buffer's size exactly ("Flat buffer has 16 bytes,
            //    expected 12"), and ZSTD rejects trailing padding.
            //  - Variable: rounded up to the offset width (4 for u32 offsets).
            //    pylance pads each chunk to that, and lance's legacy binary
            //    decoder refuses a size that is not a multiple of it.
            int valueBufLenOnDisk =
                valueEncoding.CompressionCase == CompressiveEncoding.CompressionOneofCase.Variable
                    ? AlignUp(valueBufLen, VariableOffsetBytes(valueEncoding.Variable))
                    : valueBufLen;
            if (largeChunk)
            {
                BinaryPrimitives.WriteUInt32LittleEndian(
                    cb.AsSpan(cursor, 4), checked((uint)valueBufLenOnDisk));
            }
            else
            {
                BinaryPrimitives.WriteUInt16LittleEndian(
                    cb.AsSpan(cursor, 2), checked((ushort)valueBufLenOnDisk));
            }

            int writeCursor = headerPadded;
            if (hasRep)
            {
                Span<byte> repOut = cb.AsSpan(writeCursor, repByteLen);
                for (int i = 0; i < chunk.RepLevels!.Length; i++)
                    BinaryPrimitives.WriteUInt16LittleEndian(
                        repOut.Slice(i * sizeof(ushort), sizeof(ushort)),
                        chunk.RepLevels[i]);
                writeCursor += repPadded;
            }
            if (hasDef)
            {
                Span<byte> defOut = cb.AsSpan(writeCursor, defByteLen);
                for (int i = 0; i < chunk.DefLevels!.Length; i++)
                    BinaryPrimitives.WriteUInt16LittleEndian(
                        defOut.Slice(i * sizeof(ushort), sizeof(ushort)),
                        chunk.DefLevels[i]);
                writeCursor += defPadded;
            }
            chunkValueBuf.CopyTo(cb, writeCursor);

            chunkBytes[c] = cb;
            dataTotal += chunkTotal;
        }

        // Buffer 0: one chunk-meta word per chunk (u16, or u32 with the
        // large-chunk grammar).
        int wordBytes = largeChunk ? sizeof(uint) : sizeof(ushort);
        byte[] metaBuf = new byte[checked(N * wordBytes)];
        for (int c = 0; c < N; c++)
        {
            if (largeChunk)
                BinaryPrimitives.WriteUInt32LittleEndian(metaBuf.AsSpan(c * wordBytes, wordBytes), metaWords[c]);
            else
                BinaryPrimitives.WriteUInt16LittleEndian(metaBuf.AsSpan(c * wordBytes, wordBytes), (ushort)metaWords[c]);
        }

        // Buffer 1: concatenated chunk bytes.
        byte[] dataBuf = new byte[checked((int)dataTotal)];
        int writePos = 0;
        for (int c = 0; c < N; c++)
        {
            chunkBytes[c].CopyTo(dataBuf, writePos);
            writePos += chunkBytes[c].Length;
        }

        // --- Write the page's two buffers, recording their offsets ---
        await PadToAlignmentAsync(PageBufferAlignment, cancellationToken).ConfigureAwait(false);
        long buf0Offset = _file.Position;
        await _file.WriteAsync(metaBuf, cancellationToken).ConfigureAwait(false);
        long buf0Size = metaBuf.Length;

        await PadToAlignmentAsync(PageBufferAlignment, cancellationToken).ConfigureAwait(false);
        long buf1Offset = _file.Position;
        await _file.WriteAsync(dataBuf, cancellationToken).ConfigureAwait(false);
        long buf1Size = dataBuf.Length;

        long buf2Offset = 0, buf2Size = 0;
        if (repetitionIndexBytes is not null)
        {
            await PadToAlignmentAsync(PageBufferAlignment, cancellationToken).ConfigureAwait(false);
            buf2Offset = _file.Position;
            await _file.WriteAsync(repetitionIndexBytes, cancellationToken).ConfigureAwait(false);
            buf2Size = repetitionIndexBytes.Length;
        }

        // --- Build the page's encoding (PageLayout → Any → DirectEncoding → Encoding) ---
        var miniBlock = new MiniBlockLayout
        {
            ValueCompression = valueEncoding,
            NumBuffers = 1,
            NumItems = (ulong)numItems,
            RepetitionIndexDepth = (uint)repetitionIndexDepth,
            HasLargeChunk = largeChunk,
        };
        if (hasRep)
        {
            // Reader expects Flat(16) for the rep buffer.
            miniBlock.RepCompression = new CompressiveEncoding
            {
                Flat = new Proto.Encodings.V21.Flat { BitsPerValue = 16 },
            };
        }
        if (hasDef)
        {
            // Reader expects Flat(16) for the def buffer per the v2.1 chunk
            // layout (each def level is a u16; 0 = valid, !=0 = null).
            miniBlock.DefCompression = new CompressiveEncoding
            {
                Flat = new Proto.Encodings.V21.Flat { BitsPerValue = 16 },
            };
        }
        foreach (var layer in layers) miniBlock.Layers.Add(layer);

        var pageLayout = new PageLayout { MiniBlockLayout = miniBlock };

        var pageAny = new Any
        {
            // The reader doesn't validate this URL — it parses Any.value
            // directly as PageLayout. Use the upstream-style URL anyway so
            // a future tool that does check it sees the right thing.
            TypeUrl = "/lance.encodings21.PageLayout",
            Value = pageLayout.ToByteString(),
        };
        var pageEncoding = new Proto.V2.Encoding
        {
            Direct = new DirectEncoding { Encoding = pageAny.ToByteString() },
        };

        // --- Build the Page proto ---
        var page = new ColumnMetadata.Types.Page
        {
            Length = (ulong)(pageLength ?? numItems),
            Encoding = pageEncoding,
            Priority = 0,
        };
        page.BufferOffsets.Add((ulong)buf0Offset);
        page.BufferOffsets.Add((ulong)buf1Offset);
        page.BufferSizes.Add((ulong)buf0Size);
        page.BufferSizes.Add((ulong)buf1Size);
        if (repetitionIndexBytes is not null)
        {
            page.BufferOffsets.Add((ulong)buf2Offset);
            page.BufferSizes.Add((ulong)buf2Size);
        }
        return page;
    }

    /// <summary>
    /// Refuses a type this writer would otherwise write as a different type. Decimal32 and Decimal64 derive from
    /// <see cref="FixedSizeBinaryType"/>, so every version's fixed-size-binary fallback would write them as
    /// <c>fixed_size_binary:4</c>/<c>:8</c> and lose the decimal type, precision and scale; Lance has no logical type
    /// for them (EW's reader parses <c>decimal:128</c> and <c>decimal:256</c> only). Walks nested types, so a
    /// struct child, list item or fixed-size-list item is refused too.
    /// </summary>
    private static void ThrowIfUnrepresentable(string name, IArrowType type)
    {
        switch (type)
        {
            case Decimal32Type or Decimal64Type:
                throw new NotSupportedException(
                    $"Column '{name}' is {type.Name}, which Lance files cannot hold; cast it to Decimal128.");
            case NestedType nested:
                foreach (var field in nested.Fields)
                    ThrowIfUnrepresentable(name, field.DataType);
                break;
        }
    }

    /// <summary>
    /// The column-level encoding of a non-blob column, which lance-rs's reader unwraps:
    /// <c>ColumnEncoding { values = Empty }</c> in an <c>Any</c> inside <c>DirectEncoding</c>.
    /// </summary>
    private static Proto.V2.Encoding ValuesColumnEncoding()
    {
        var columnEncodingProto = new ColumnEncoding { Values = new Empty() };
        var columnAny = new Any
        {
            TypeUrl = "/lance.encodings.ColumnEncoding",
            Value = columnEncodingProto.ToByteString(),
        };
        return new Proto.V2.Encoding
        {
            Direct = new DirectEncoding { Encoding = columnAny.ToByteString() },
        };
    }

    private void RegisterColumn(
        string name, string logicalType, CompressiveEncoding valueEncoding,
        IEnumerable<ColumnMetadata.Types.Page> pages)
    {
        // --- Column-level encoding (lance-rs's reader unwraps this) ---
        // For non-blob columns the official writer emits ColumnEncoding {
        // column_encoding = Values(Empty) }, then wraps it in Any and
        // stores Any-bytes inside DirectEncoding.encoding. The wrapping
        // layers exactly mirror the per-page Encoding above.
        var columnEncoding = ValuesColumnEncoding();

        // --- Build the ColumnMetadata + accumulate the schema field ---
        var columnMeta = new ColumnMetadata { Encoding = columnEncoding };
        foreach (var page in pages) columnMeta.Pages.Add(page);
        _columns.Add(columnMeta);

        int fieldId = _fields.Count;
        // pylance fills in the deprecated v1 `encoding` and leaves `type` at
        // its proto3 default (0 = PARENT), even when writing v2.x files. The
        // Lance file reader on the dataset code path uses `encoding` as a
        // dispatch hint — strings/binary need VAR_BINARY or `lance.dataset()`
        // panics trying to interpret the offsets+data buffer as a fixed-
        // width slice. Match the convention so our datasets open in pylance.
        var fieldEncoding = valueEncoding.CompressionCase
                == CompressiveEncoding.CompressionOneofCase.Variable
            ? Proto.Encoding.VarBinary
            : Proto.Encoding.Plain;
        _fields.Add(new Proto.Field
        {
            // Type left at default (PARENT). pylance does the same; the
            // logical_type string is the real type discriminator.
            Name = name,
            Id = fieldId,
            ParentId = -1,
            LogicalType = logicalType,
            Nullable = true,
            Encoding = fieldEncoding,
        });
    }

    /// <summary>
    /// Schema variant for a List column: registers exactly one column-metadata
    /// entry (the leaf carries rep/def/values) but two schema fields — the
    /// outer list parent (logical_type "list" or "large_list") and the inner
    /// item child (logical_type for the primitive type).
    /// </summary>
    private void RegisterListColumn(
        string name, string parentLogical, string innerLogical,
        CompressiveEncoding valueEncoding,
        IEnumerable<ColumnMetadata.Types.Page> pages,
        int parentId = -1,
        string itemName = "item")
    {
        var columnEncoding = ValuesColumnEncoding();

        var columnMeta = new ColumnMetadata { Encoding = columnEncoding };
        foreach (var page in pages) columnMeta.Pages.Add(page);
        _columns.Add(columnMeta);

        int listFieldId = _fields.Count;
        _fields.Add(new Proto.Field
        {
            Name = name,
            Id = listFieldId,
            ParentId = parentId,
            LogicalType = parentLogical,
            Nullable = true,
            Encoding = Proto.Encoding.Plain,
        });
        var innerFieldEncoding = valueEncoding.CompressionCase
                == CompressiveEncoding.CompressionOneofCase.Variable
            ? Proto.Encoding.VarBinary
            : Proto.Encoding.Plain;
        _fields.Add(new Proto.Field
        {
            Name = itemName,
            Id = listFieldId + 1,
            ParentId = listFieldId,
            LogicalType = innerLogical,
            Nullable = true,
            Encoding = innerFieldEncoding,
        });
    }

    /// <summary>
    /// Multi-page Flat-encoded column. Each entry of
    /// <paramref name="valueChunksPerPage"/> is the raw little-endian byte
    /// buffer for one page's items. Pages are stitched into a single
    /// <see cref="ColumnMetadata"/> entry; the column's row count is the sum.
    /// </summary>
    private async Task WriteFlatPagedColumnAsync(
        string name, string logicalType, int bytesPerValue,
        IReadOnlyList<byte[]> valueChunksPerPage,
        CancellationToken cancellationToken)
    {
        ThrowIfFinalized();
        int totalItems = 0;
        foreach (var b in valueChunksPerPage) totalItems += b.Length / bytesPerValue;
        if (_totalRows < 0) _totalRows = totalItems;
        else if (_totalRows != totalItems)
            throw new ArgumentException(
                $"Column '{name}' has {totalItems} rows but earlier columns have {_totalRows}.",
                nameof(valueChunksPerPage));

        var encoding = FlatEncoding(bytesPerValue * 8);
        var pageProtos = new List<ColumnMetadata.Types.Page>(valueChunksPerPage.Count);

        foreach (byte[] valueBytes in valueChunksPerPage)
        {
            int numItems = valueBytes.Length / bytesPerValue;
            int chunkSize = LargestPow2FlatChunkSize(bytesPerValue, hasDef: false);
            var chunks = new List<PageChunk>();
            int idx = 0;
            while (idx < numItems)
            {
                int items = Math.Min(numItems - idx, chunkSize);
                byte[] chunkValBytes = new byte[items * bytesPerValue];
                new ReadOnlySpan<byte>(valueBytes, idx * bytesPerValue, items * bytesPerValue)
                    .CopyTo(chunkValBytes);
                chunks.Add(new PageChunk(idx, items, chunkValBytes));
                idx += items;
            }

            var page = await BuildAndWritePageAsync(
                encoding, numItems, chunks,
                new[] { RepDefLayer.RepdefAllValidItem }, cancellationToken)
                .ConfigureAwait(false);
            pageProtos.Add(page);
        }

        RegisterColumn(name, logicalType, encoding, pageProtos);
    }

    /// <summary>
    /// Gives schema field <c>i</c> (in <see cref="SchemaFields"/> order) the id <paramref name="ids"/>[i],
    /// rewriting parent ids to match. A dataset writer calls it before <see cref="FinishAsync"/> so that a file it
    /// writes into an existing dataset carries the manifest's field ids, which need not be <c>0..n-1</c> once a
    /// column has been dropped (#995).
    /// </summary>
    internal void RenumberFields(IReadOnlyList<int> ids)
    {
        ThrowIfFinalized();
        if (ids.Count != _fields.Count)
            throw new ArgumentException(
                $"Expected {_fields.Count} field ids, got {ids.Count}.", nameof(ids));
        var map = new Dictionary<int, int>(_fields.Count);
        for (int i = 0; i < _fields.Count; i++)
            map[_fields[i].Id] = ids[i];
        foreach (var f in _fields)
        {
            f.Id = map[f.Id];
            if (map.TryGetValue(f.ParentId, out int parent))
                f.ParentId = parent;
        }
    }

    /// <summary>
    /// Finalises the file: writes column metadata blobs, the CMO table,
    /// the FileDescriptor (global buffer 0), the GBO table, and the
    /// 40-byte footer with <c>"LANC"</c> magic, then completes the
    /// underlying <see cref="ISequentialFile"/>, which is what publishes
    /// it. Once called, the writer rejects further <see cref="WriteInt32ColumnAsync"/> calls.
    /// </summary>
    public async Task FinishAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfFinalized();
        if (_columns.Count == 0)
            throw new InvalidOperationException(
                "Cannot finalise a Lance file with no columns.");

        // The order below is mandatory: lance-rs's reader assumes
        // `column_meta_start >= schema_start` and computes
        // `column_meta_start - schema_start` as a u64, panicking on
        // underflow. So the FileDescriptor (global buffer 0) MUST come
        // before the column metadata blobs.

        // --- FileDescriptor (global buffer 0) ---
        // Global buffer positions are 64-byte alignment-checked by the
        // reader for v2.1 (see do_decode_gbo_table). Page writes already
        // pad to PageBufferAlignment after each buffer, so the position
        // here is normally already 64-aligned, but be defensive.
        var fileDescriptor = new FileDescriptor
        {
            Schema = new Proto.Schema(),
            Length = checked((ulong)Math.Max(0L, _totalRows)),
        };
        foreach (var f in _fields)
            fileDescriptor.Schema.Fields.Add(f);

        await PadToAlignmentAsync(PageBufferAlignment, cancellationToken).ConfigureAwait(false);
        long fdOffset = _file.Position;
        byte[] fdBytes = fileDescriptor.ToByteArray();
        await _file.WriteAsync(fdBytes, cancellationToken).ConfigureAwait(false);

        // --- Column metadata blobs (back-to-back, no padding) ---
        long columnMetaStart = _file.Position;
        var columnEntries = new OffsetSizeEntry[_columns.Count];
        for (int i = 0; i < _columns.Count; i++)
        {
            long pos = _file.Position;
            byte[] bytes = _columns[i].ToByteArray();
            await _file.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
            columnEntries[i] = new OffsetSizeEntry(pos, bytes.Length);
        }

        // --- CMO table ---
        long cmoTableOffset = _file.Position;
        {
            byte[] cmoTable = new byte[_columns.Count * OffsetSizeEntry.Bytes];
            for (int i = 0; i < _columns.Count; i++)
                columnEntries[i].WriteTo(cmoTable.AsSpan(i * OffsetSizeEntry.Bytes));
            await _file.WriteAsync(cmoTable, cancellationToken).ConfigureAwait(false);
        }

        // --- GBO table (single entry: FileDescriptor) ---
        long gboTableOffset = _file.Position;
        {
            byte[] gboTable = new byte[OffsetSizeEntry.Bytes];
            new OffsetSizeEntry(fdOffset, fdBytes.Length).WriteTo(gboTable);
            await _file.WriteAsync(gboTable, cancellationToken).ConfigureAwait(false);
        }

        // --- Footer (40 bytes) ---
        var footer = new LanceFooter(
            ColumnMetaStart: columnMetaStart,
            CmoTableOffset: cmoTableOffset,
            GboTableOffset: gboTableOffset,
            NumGlobalBuffers: 1,
            NumColumns: _columns.Count,
            // lance writes 2.0 files with the legacy footer numbers (lance-file
            // to_embedded_footer_numbers), and so does pylance 14.0.3.
            Version: _version.IsV2_0 ? LanceVersion.V2_0_Legacy : _version);
        byte[] footerBytes = new byte[LanceFooter.Size];
        footer.WriteTo(footerBytes);
        await _file.WriteAsync(footerBytes, cancellationToken).ConfigureAwait(false);

        await _file.CompleteAsync(cancellationToken).ConfigureAwait(false);
        _finalSizeBytes = _file.Position;
        _finalized = true;
    }

    private async ValueTask PadToAlignmentAsync(int alignment, CancellationToken cancellationToken)
    {
        long pos = _file.Position;
        long aligned = (pos + (alignment - 1)) & ~(alignment - 1L);
        int padBytes = checked((int)(aligned - pos));
        if (padBytes == 0) return;
        byte[] zeros = new byte[padBytes];
        await _file.WriteAsync(zeros, cancellationToken).ConfigureAwait(false);
    }

    private static int Log2Floor(int n)
    {
        if (n <= 1) return 0;
        int log = 0;
        int v = n;
        while (v > 1) { v >>= 1; log++; }
        return log;
    }

    private static int VariableOffsetBytes(Proto.Encodings.V21.Variable variable) =>
        variable.Offsets?.CompressionCase == CompressiveEncoding.CompressionOneofCase.Flat
            ? checked((int)variable.Offsets.Flat.BitsPerValue / 8)
            : sizeof(uint);

    private static int AlignUp(int value, int alignment) =>
        (value + (alignment - 1)) & ~(alignment - 1);

    private void ThrowIfFinalized()
    {
#if NET8_0_OR_GREATER
        ObjectDisposedException.ThrowIf(_disposed, this);
#else
        if (_disposed) throw new ObjectDisposedException(GetType().FullName);
#endif
        if (_finalized)
            throw new InvalidOperationException(
                "LanceFileWriter has already been finalised; no further writes are allowed.");
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        if (_ownsFile)
            await _file.DisposeAsync().ConfigureAwait(false);
    }
}

/// <summary>
/// Per-chunk value-buffer compression scheme applied by
/// <see cref="LanceFileWriter"/>. Currently the writer only wraps fixed-
/// width primitive Flat-encoded chunks (int / uint / float / double /
/// Decimal128/256 / FixedSizeBinary / Date / Time / Timestamp / Duration)
/// in a <c>General(scheme, Flat(...))</c> envelope. Bool, FSL, list inner
/// values, and Variable string/binary stay uncompressed (the reader
/// doesn't yet unwrap General(ZSTD) on those shapes).
/// </summary>
public enum LanceCompressionScheme
{
    /// <summary>No compression — raw Flat encoding (default).</summary>
    None = 0,
    /// <summary>ZSTD frame per chunk value buffer.</summary>
    Zstd = 1,
}
