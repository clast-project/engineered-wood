// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using EngineeredWood.Expressions;

namespace EngineeredWood.Parquet;

/// <summary>
/// Controls the Arrow output type for BYTE_ARRAY (string/binary) columns.
/// </summary>
public enum ByteArrayOutputKind
{
    /// <summary>
    /// Default: UTF8-annotated columns produce <c>StringType</c>; all others produce <c>BinaryType</c>.
    /// Uses 32-bit offsets (max 2 GB of string data per column per row group).
    /// </summary>
    Default,

    /// <summary>
    /// Produces <c>StringViewType</c> or <c>BinaryViewType</c>.
    /// Values ≤12 bytes are stored inline in the 16-byte view entry (no overflow copy).
    /// Longer values share a single overflow buffer. Best for short-string or prefix-scan workloads.
    /// </summary>
    ViewType,

    /// <summary>
    /// Produces <c>LargeStringType</c> or <c>LargeBinaryType</c> with 64-bit offsets.
    /// Removes the 2 GB per-column limit. Decode path is otherwise identical to <see cref="Default"/>.
    /// </summary>
    LargeOffsets,
}

/// <summary>
/// Controls the Arrow output type for DECIMAL columns.
/// </summary>
public enum DecimalOutputKind
{
    /// <summary>
    /// Default: the narrowest Arrow decimal that fits — <c>Decimal32Type</c> for an INT32-backed column,
    /// <c>Decimal64Type</c> for INT64, and by precision for FIXED_LEN_BYTE_ARRAY. Preserves the physical
    /// width, at the cost of producing types some consumers do not handle (see <see cref="Decimal128"/>).
    /// </summary>
    Default,

    /// <summary>
    /// Always produce the classic <c>Decimal128Type</c> (<c>Decimal256Type</c> when precision &gt; 38),
    /// whatever the parquet physical width. The narrow <c>Decimal32</c>/<c>Decimal64</c> Arrow types are
    /// newer and not reliably handled by Arrow C-data-interface consumers — DuckDB, for one, reads the
    /// exported format string as 128-bit over the 4/8-byte buffer and corrupts the values. The decoders
    /// sign-extend to any target width, so widening is lossless and precision/scale are preserved.
    /// Choose this when the batches cross the C data interface or feed a consumer of unknown vintage.
    /// </summary>
    Decimal128,
}

/// <summary>
/// Controls the Arrow output type for INT96 columns.
/// </summary>
/// <remarks>
/// INT96 is deprecated in the Parquet format and nothing writes it today, but Hive, Impala and
/// Spark before 3.0 wrote it for every timestamp, so it is common in files that already exist.
/// The physical layout is settled — 8 bytes of nanoseconds-within-day little-endian, then a
/// 4-byte Julian day — so only the Arrow unit is a choice.
/// </remarks>
public enum Int96OutputKind
{
    /// <summary>
    /// Default: <c>timestamp[us]</c> with no timezone. Reads every date a writer can express,
    /// including the far-future values Spark overflowed on write. DuckDB reads INT96 this way.
    /// </summary>
    /// <remarks>
    /// The conversion floors: an INT96 carrying sub-microsecond precision — Impala wrote true
    /// nanoseconds — loses the last three digits without warning. Choose
    /// <see cref="TimestampNanoseconds"/> when that matters.
    /// </remarks>
    TimestampMicroseconds = 0,

    /// <summary>
    /// <c>timestamp[ns]</c> with no timezone, preserving everything INT96 can express.
    /// PyArrow and Polars read INT96 this way, so this is the choice that matches them value
    /// for value.
    /// </summary>
    /// <remarks>
    /// <c>timestamp[ns]</c> only spans roughly 1677-09-21 to 2262-04-11, and INT96's Julian day
    /// reaches well past both ends — 9999-12-31 is an everyday Spark value. A timestamp outside
    /// that window throws <see cref="ParquetFormatException"/> naming the row and this option,
    /// rather than wrapping into a plausible-looking date the way PyArrow does. The same file read
    /// as <see cref="TimestampMicroseconds"/> gives the right answer.
    /// </remarks>
    TimestampNanoseconds,

    /// <summary>
    /// The undecoded 12 bytes as <c>FixedSizeBinaryType(12)</c> — the behaviour before INT96 was
    /// interpreted. Nothing is lost either way; this only declines to say what the bytes mean.
    /// </summary>
    FixedSizeBinary,
}

/// <summary>
/// Controls the Arrow output type for a TIMESTAMP-annotated <c>FIXED_LEN_BYTE_ARRAY(12)</c> column —
/// the extended-precision carrier proposed in apache/parquet-format#600.
/// </summary>
/// <remarks>
/// <para>The carrier holds a signed 96-bit little-endian count of the column's declared
/// <c>TimeUnit</c> since the Unix epoch, which spans the whole ANSI SQL TIMESTAMP(9) range.
/// INT64 nanoseconds does not: it stops at 1677-09-21 and 2262-04-11.</para>
///
/// <para>This is deliberately a sibling of <see cref="Int96OutputKind"/> rather than the same enum.
/// INT96 carries no logical annotation, so its unit is the reader's choice; here the file declares
/// MILLIS, MICROS or NANOS and reading at any other unit would be a rescale, not an output kind.</para>
///
/// <para><b>The byte order is not settled upstream.</b> The proposal, the parquet-java reference
/// implementation and the proposed conformance fixture are all little-endian, but the choice was
/// still open on the spec PR when this was written. Nothing on the wire distinguishes the two
/// orders, so if it flips, files already written become silently wrong-valued rather than
/// unreadable.</para>
/// </remarks>
[Experimental("EWPARQUET0004")]
public enum ExtendedTimestampOutputKind
{
    /// <summary>
    /// Default: <c>timestamp[us]</c>, rescaled from the unit the file declares, UTC when
    /// <c>isAdjustedToUTC</c> is set and naive otherwise. Microseconds span roughly ±292,000 years,
    /// so this reads the whole ANSI SQL range and a long way past it.
    /// </summary>
    /// <remarks>
    /// <para>A NANOS column loses its last three digits, and the conversion floors rather than
    /// truncating toward zero so that a pre-epoch value rounds the same way as a post-epoch one.
    /// Choose <see cref="Timestamp"/> when those digits matter.</para>
    ///
    /// <para>This is the default for the same reason
    /// <see cref="Int96OutputKind.TimestampMicroseconds"/> is INT96's: it is the mode that produces
    /// an answer for every value a writer would sensibly emit. It is not unconditional — the carrier
    /// holds ±2^95 units, so a value outside ±292,000 years still overflows int64 and is reported —
    /// but nothing representing a date can reach that.</para>
    /// </remarks>
    TimestampMicroseconds = 0,

    /// <summary>
    /// <c>timestamp</c> at the unit the file declares, keeping every digit that was written.
    /// </summary>
    /// <remarks>
    /// Arrow timestamps are int64, so a value the carrier holds but int64 cannot — year 9999 in
    /// nanoseconds is the ordinary case here, not a corrupt file — throws
    /// <see cref="ParquetFormatException"/> naming the row and this option rather than wrapping into
    /// a plausible-looking date. That refusal is the point of the mode: it is for callers who would
    /// rather be told than lose precision silently. Use the default
    /// <see cref="TimestampMicroseconds"/> to read such a column anyway, or
    /// <see cref="FixedSizeBinary"/> for the raw bytes.
    /// </remarks>
    Timestamp,

    /// <summary>
    /// The undecoded 12 bytes as <c>FixedSizeBinaryType(12)</c>. Nothing is lost; this only declines
    /// to say what the bytes mean.
    /// </summary>
    FixedSizeBinary,
}

/// <summary>
/// What to do with a column chunk whose <c>file_path</c> says it is stored in another file.
/// </summary>
/// <remarks>
/// <para>A chunk's <c>file_path</c> names the file its pages are in, and its offsets are offsets into
/// that file. Parquet's own summary files (<c>_metadata</c>, written by Hive, Spark and pyarrow's
/// <c>write_metadata</c>) set it on every chunk: they hold only a footer, indexing the data files
/// beside them. Reading such a chunk from the file at hand reads unrelated bytes, which is a decode
/// error at best and wrong values at worst. EngineeredWood does not open other files, so it cannot
/// follow the path.</para>
/// <para>Readers differ. DuckDB refuses these files. pyarrow, arrow-rs (DataFusion) and Spark ignore the
/// field and read their own bytes, which is right only for a file whose data really is local. None of
/// the 245 files in the parquet-testing corpus sets the field.</para>
/// </remarks>
public enum ColumnChunkFilePathKind
{
    /// <summary>
    /// Default: refuse to read a chunk that has a <c>file_path</c>, empty or not, with a
    /// <see cref="NotSupportedException"/>. The footer can still be read, and so can every chunk
    /// without one. A Bloom filter that such a chunk points to is not used for pruning either,
    /// so it cannot rule out a row group whose data would have been refused.
    /// </summary>
    Refuse,

    /// <summary>
    /// Ignore <c>file_path</c> and read the chunk from this file at its offsets, as pyarrow, arrow-rs
    /// and Spark do. Use this only for files known to hold their own data despite the field.
    /// </summary>
    Ignore,
}

/// <summary>
/// Options that control how Parquet data is read and mapped to Apache Arrow types.
/// </summary>
/// <remarks>
/// A <c>record</c> (like its <see cref="ParquetWriteOptions"/> sibling) so callers can derive one set
/// of options from another with <c>with</c>. That matters for correctness, not just convenience: a
/// layer that needs to adjust ONE option — e.g. the Delta table registering the
/// <c>arrow.parquet.variant</c> extension — gets a compiler-generated copy of every other member, so
/// adding an option here can never silently drop it on the derived path.
/// </remarks>
public sealed record ParquetReadOptions
{
    /// <summary>
    /// Default options, producing standard Arrow types. Each option documents its own default; most
    /// optional behaviour is off, but <see cref="FilterUseDictionaries"/> is on.
    /// </summary>
    public static readonly ParquetReadOptions Default = new();

    /// <summary>
    /// Controls the Arrow output type for BYTE_ARRAY (string/binary) columns.
    /// </summary>
    public ByteArrayOutputKind ByteArrayOutput { get; init; } = ByteArrayOutputKind.Default;

    /// <summary>
    /// Controls the Arrow output type for DECIMAL columns.
    /// </summary>
    public DecimalOutputKind DecimalOutput { get; init; } = DecimalOutputKind.Default;

    /// <summary>
    /// Controls the Arrow output type for INT96 columns. Defaults to
    /// <see cref="Int96OutputKind.TimestampMicroseconds"/> — an INT96 column reads back as a
    /// naive <c>timestamp[us]</c>, not as raw bytes.
    /// </summary>
    public Int96OutputKind Int96Output { get; init; } = Int96OutputKind.TimestampMicroseconds;

    /// <summary>
    /// Controls the Arrow output type for a TIMESTAMP-annotated <c>FIXED_LEN_BYTE_ARRAY(12)</c>
    /// column. Defaults to <see cref="ExtendedTimestampOutputKind.TimestampMicroseconds"/> — the
    /// column reads back as <c>timestamp[us]</c>, which spans every date the carrier exists to hold,
    /// so a generic read of a conforming file never fails.
    /// </summary>
    /// <remarks>
    /// The carrier is an unratified parquet-format proposal (apache/parquet-format#600) whose byte
    /// order was still under discussion when this shipped; see
    /// <see cref="ExtendedTimestampOutputKind"/>.
    /// </remarks>
    [Experimental("EWPARQUET0004")]
    public ExtendedTimestampOutputKind ExtendedTimestampOutput { get; init; }
        = ExtendedTimestampOutputKind.TimestampMicroseconds;

    /// <summary>
    /// Maximum number of rows per <see cref="Apache.Arrow.RecordBatch"/>. When set, row groups
    /// larger than this limit are split across multiple batches. When <see langword="null"/>
    /// (the default), each row group produces exactly one batch.
    /// </summary>
    /// <remarks>
    /// The limit bounds the decoded batch, not what is read: the compressed pages of as many batches
    /// as fit in 8 MiB are fetched in one request, so that a row group split into many batches costs
    /// one round trip per window rather than one per batch. The same holds for
    /// <see cref="MaxBatchByteSize"/>.
    /// </remarks>
    public int? BatchSize { get; init; }

    /// <summary>
    /// Approximate maximum uncompressed size (in bytes) of a single <see cref="Apache.Arrow.RecordBatch"/>.
    /// The budget is measured as the sum of uncompressed Parquet page sizes across all columns;
    /// the actual Arrow representation may be somewhat larger due to validity bitmaps, offset
    /// arrays, and alignment padding. When both <see cref="BatchSize"/> and
    /// <see cref="MaxBatchByteSize"/> are set, the more restrictive limit wins.
    /// When <see langword="null"/> (the default), no size limit is applied.
    /// </summary>
    public long? MaxBatchByteSize { get; init; }

    /// <summary>
    /// Optional row group filter predicate. When set, the reader evaluates the
    /// predicate against each row group's column statistics; row groups that
    /// can be proven empty of matching rows (per <see cref="StatisticsEvaluator"/>)
    /// are skipped without reading data pages.
    /// </summary>
    /// <remarks>
    /// Predicates that statistics can't evaluate (function calls, two-column
    /// comparisons, missing stats) are conservatively kept. The reader does not
    /// re-apply the predicate to rows; callers wanting exact row-level
    /// filtering must do that on the returned batches themselves.
    /// <para>
    /// This is a property of the reader, so it applies to every
    /// <see cref="ParquetFileReader.ReadAllAsync(IReadOnlyList{string}?, CancellationToken)"/> made with these options,
    /// and a skipped row group leaves no trace in the batches. A layer that issues reads with different intents, or
    /// that counts rows to know their positions in the file, should leave it unset and call
    /// <see cref="ParquetFileReader.GetCandidateRowGroupsAsync(Predicate, System.Threading.CancellationToken)"/>
    /// per read instead.
    /// </para>
    /// </remarks>
    public Predicate? Filter { get; init; }

    /// <summary>
    /// When <see langword="true"/>, row-group pruning (by <see cref="Filter"/>, or by
    /// <see cref="ParquetFileReader.GetCandidateRowGroupsAsync(Predicate, System.Threading.CancellationToken)"/>)
    /// also probes Bloom filters for equality and IN predicates that the
    /// statistics evaluator and dictionary pages could not decide.
    /// </summary>
    /// <remarks>
    /// Reads the filters of the named columns, only in row groups statistics left undecided, many row
    /// groups to a call, as <see cref="FilterUseDictionaries"/> does. Measured on 32 row groups through
    /// the cloud readers' coalescer with 20 ms per GET: +3% time and one more GET per group when no
    /// group can be ruled out, -85% when all but one can. Opt-in, since few writers produce Bloom
    /// filters by default and a filter that cannot rule a value out still costs its GET. A filter that
    /// cannot be parsed is declined, not thrown. Default: <see langword="false"/>.
    /// </remarks>
    public bool FilterUseBloomFilters { get; init; }

    /// <summary>
    /// When <see langword="true"/>,
    /// <see cref="ParquetFileReader.ReadAllAsync(IReadOnlyList{string}?, CancellationToken)"/> under a
    /// <see cref="Filter"/> also prunes within each row group it keeps: it reads the page index of the columns the
    /// filter names, and decodes only the rows whose pages might match, as
    /// <see cref="ParquetFileReader.GetCandidateRowRangesAsync"/> selects them and
    /// <see cref="ParquetFileReader.ReadRowRangesAsync(int, IReadOnlyList{RowRange}, IReadOnlyList{string}?, CancellationToken)"/>
    /// reads them.
    /// </summary>
    /// <remarks>
    /// <para>The result is still a superset: the rows of a page that might match are all returned. A
    /// batch never spans rows the index ruled out, so a row group can come back as more, shorter
    /// batches, and the rows between them leave no trace. As with <see cref="Filter"/> itself, a
    /// layer that counts rows to know their positions in the file should read through
    /// <see cref="ParquetFileReader.ReadWithPositionsAsync(EngineeredWood.Expressions.Predicate?, IReadOnlyList{string}?, CancellationToken)"/> instead, which this option governs
    /// too.</para>
    /// <para>It costs one more read call (one more round trip) per window of up to 64 row groups
    /// statistics leave undecided, for their indexes, and saves the pages it rules out; the indexes
    /// also carry the OffsetIndexes the read's page maps need, and a column's dictionary page comes with
    /// its first data pages. Through the object-storage readers' coalescer a call whose ranges lie far
    /// apart becomes several GETs, sent concurrently, so the GET count can rise by more than the call
    /// count while the round trips do not.
    /// Measured with 20 ms per GET (<c>-- pageindex-read-ab</c>), on a sorted column: a point or 1%
    /// range reads 47–55% faster at 100 MB/s and 8–11% faster at 400 MB/s, and a 10% range 34% faster
    /// and 5% slower; a filter no page can narrow reads 4–6% slower. Columns without a usable index are read whole and cut to the same
    /// rows, and so are the columns of a row group with any nested column.
    /// Default: <see langword="true"/> (#435), as in DataFusion, which reads the page index by default.
    /// Set it false for filters on unclustered columns over a fast link, where the index read is
    /// all cost, or when extra GETs cost more than round trips.</para>
    /// </remarks>
    public bool FilterUsePageIndex { get; init; } = true;

    /// <summary>
    /// When <see langword="true"/>, row-group pruning (by <see cref="Filter"/>, or by
    /// <see cref="ParquetFileReader.GetCandidateRowGroupsAsync(Predicate, System.Threading.CancellationToken)"/>)
    /// also reads the dictionary page of each column an equality or IN predicate names, when the
    /// statistics evaluator could not decide, and rules the row group out when no value is in it.
    /// Unlike a Bloom filter the answer is exact, and it needs nothing from the writer beyond the
    /// dictionary encoding most writers use by default.
    /// </summary>
    /// <remarks>
    /// <para>A chunk is only asked when its <c>encoding_stats</c> prove every data page is
    /// dictionary-encoded: a chunk that fell back to PLAIN holds values its dictionary does not, and its
    /// encoding list alone cannot show that it did. A chunk without those stats is read as usual.</para>
    /// <para>Reads the dictionary pages of the named columns, only in row groups statistics left
    /// undecided, many row groups to a call (up to 32 MiB or 64 pages each). On object storage a call's
    /// pages go out as concurrent GETs, one per page, so what this saves is round trips, not GETs.
    /// Measured on 32 row groups through the cloud readers' coalescer with 20 ms per GET: +3% time and
    /// 32 more GETs when no group can be ruled out, and -89% time with the same GET count when all but
    /// one can. Default: <see langword="true"/>, as parquet-mr's <c>parquet.filter.dictionary.enabled</c>.
    /// Set it false when extra GETs cost more than round trips, for instance under a request quota.</para>
    /// </remarks>
    public bool FilterUseDictionaries { get; init; } = true;

    /// <summary>
    /// Whether to validate CRC-32C checksums when present in page headers.
    /// When enabled and a page header contains a <c>crc</c> field, the compressed
    /// page data is verified before decompression. Mismatches throw
    /// <see cref="ParquetFormatException"/>. Default is <see langword="false"/>.
    /// </summary>
    public bool PageChecksumValidation { get; init; }

    /// <summary>
    /// The largest <c>uncompressed_page_size</c> a page of a compressed column chunk may declare, in
    /// bytes. A page declaring more is refused with a <see cref="ParquetFormatException"/> before
    /// anything is allocated for it. Default: <see langword="null"/>, no limit.
    /// </summary>
    /// <remarks>
    /// <para>A compressed page is decompressed into a buffer of the size its header declares, and
    /// compression ratios have no useful bound (zstd shrinks a run of zeros a thousandfold), so a
    /// page of a few bytes can ask for up to 2 GiB. Set this when reading files from a source you do
    /// not trust, to bound what one page can allocate.</para>
    /// <para>There is no default limit because real pages can be large: one value cannot span pages,
    /// so a column of large blobs has pages at least that large, and parquet-testing's
    /// <c>large_string_map.brotli.parquet</c> has a 1 GiB page. EW's writer cuts pages at
    /// <see cref="ParquetWriteOptions.DataPageSize"/>, 1 MiB by default.</para>
    /// <para>Without this limit a page is still refused when it declares more than its column chunk's
    /// <c>total_uncompressed_size</c>, when the footer records one. That catches a corrupt page header,
    /// but the footer is the file's own word too: only this limit bounds what a file built to lie can
    /// make the reader allocate.</para>
    /// </remarks>
    public int? MaxPageUncompressedSize { get; init; }

    /// <summary>
    /// How many bytes at the end of the file to read in the first request for the footer. Default 64 KiB.
    /// When the footer and its 8-byte suffix fit in that tail, the footer costs one request; a larger
    /// footer costs a second, exactly sized one. A value of 8 or less reads exactly what the footer
    /// needs: the 8-byte suffix, then the footer, always two requests.
    /// </summary>
    /// <remarks>
    /// <para>The footer's length is stored just before the file's trailing <c>PAR1</c>, so a reader that
    /// reads only what it needs must wait for one request before it can send the next. On an object
    /// store each is a round trip, so this default trades a few KiB of transfer for one of them, as
    /// pyarrow's reader (64 KiB) and DataFusion's metadata size hint do. A file shorter than this is read
    /// whole. On a local file either way is a pair of small reads; set this to 0 to read exactly.</para>
    /// </remarks>
    public int FooterReadSize { get; init; } = DefaultFooterReadSize;

    /// <summary>The default <see cref="FooterReadSize"/>: 64 KiB.</summary>
    public const int DefaultFooterReadSize = 64 * 1024;

    /// <summary>
    /// What to do with a column chunk whose <c>file_path</c> says it is stored in another file.
    /// Defaults to <see cref="ColumnChunkFilePathKind.Refuse"/>.
    /// </summary>
    public ColumnChunkFilePathKind ColumnChunkFilePath { get; init; } = ColumnChunkFilePathKind.Refuse;

    /// <summary>
    /// When <see langword="true"/>, the reader probes the encoded definition and repetition level
    /// streams of single-level list columns for the fixed-length, fully-defined shape that vector
    /// data (embeddings, coordinates, fixed feature rows) takes. On a match, the levels are never
    /// decoded or materialised and the list offsets are computed arithmetically.
    /// Default: <see langword="false"/>.
    /// </summary>
    /// <remarks>
    /// <para>The probe is cheap — it walks RLE/bit-packed runs, not values — but a column that is only
    /// ragged part-way through a chunk is read twice, so this stays opt-in.
    /// Results are identical either way; only the decode cost changes.</para>
    /// <para>Prototype. The option is read-only and output-equivalent — it never changes the bytes on
    /// disk or the Arrow data produced — so it is safe to enable, but its shape may still change: it
    /// currently applies file-wide (no per-column control) and only on the whole-row-group read
    /// entry points, not the batched <see cref="BatchSize"/> / <see cref="MaxBatchByteSize"/> path.</para>
    /// </remarks>
    public bool FixedListFastPath { get; init; }

    /// <summary>
    /// Optional registry of Arrow extension types. When supplied, columns whose
    /// Parquet logical type matches a registered extension are materialised as
    /// the corresponding <see cref="Apache.Arrow.ExtensionArray"/> rather than
    /// the default storage type. For example, registering
    /// <c>GuidExtensionDefinition</c> causes <c>UUID</c>-annotated columns to
    /// produce <see cref="GuidArray"/> instead of <see cref="Apache.Arrow.Arrays.FixedSizeBinaryArray"/>.
    /// When <see langword="null"/> (the default), the reader produces the
    /// underlying storage types and ignores extension annotations.
    /// </summary>
    public ExtensionTypeRegistry? ExtensionRegistry { get; init; }

    /// <summary>
    /// How many row groups of one file
    /// <see cref="ParquetFileReader.ReadAllAsync(IReadOnlyList{string}?, CancellationToken)"/> and
    /// <see cref="ParquetFileReader.ReadWithPositionsAsync(EngineeredWood.Expressions.Predicate?, IReadOnlyList{string}?, CancellationToken)"/>
    /// read and decode at once. Default: null, which means what the file suggests when it implements
    /// <see cref="EngineeredWood.IO.IReadConcurrencyHint"/> (the S3, Azure Blob and GCS files suggest the requests
    /// they let be in flight, 16 by default), and otherwise <c>min(4, Environment.ProcessorCount)</c>. 1 reads them
    /// one after another, as before #612.
    /// </summary>
    /// <remarks>
    /// <para>Batches still come out in file order, with the same rows and positions a serial read gives,
    /// whatever order the row groups finish in. Which row groups (and which rows of them) are read is decided
    /// first, in order, by the same pruning as a serial read; only the reads and decodes overlap. An error
    /// surfaces where a serial read would have thrown it, after every batch before it. However the read ends —
    /// completion, an early <c>break</c>, an error, cancellation — everything read ahead is cancelled, and every
    /// batch the caller did not receive is disposed.</para>
    /// <para>Each row group's columns are decoded in parallel too, so a local read gains most from 2 to 4; a
    /// read from cloud storage, where the time goes to requests, gains from more. The memory held is bounded
    /// by <see cref="MaxBufferedReadBytes"/>, not by this. The entry points that read a single row group
    /// (<c>ReadRowGroupAsync</c>, <c>ReadRowGroupBatchesAsync</c>, <c>ReadRowRangesAsync</c>) are not affected.</para>
    /// </remarks>
    public int? MaxConcurrentRowGroups
    {
        get => _maxConcurrentRowGroups;
        init
        {
            if (value is < 1)
                throw new ArgumentOutOfRangeException(nameof(value), value, "Must be at least 1, or null for the default.");
            _maxConcurrentRowGroups = value;
        }
    }
    private readonly int? _maxConcurrentRowGroups;

    /// <summary>
    /// The decoded data, in bytes of Arrow buffers, a read of several row groups at once
    /// (<see cref="MaxConcurrentRowGroups"/>) may hold that the caller has not yet received. Default: 256 MiB.
    /// </summary>
    /// <remarks>
    /// <para>A row group reserves budget BEFORE each batch is decoded, and the reservation is released when the
    /// caller takes the batch. A row group waits while the budget is full, so a slow consumer holds the reads
    /// back, and a row group larger than the budget is read alone. Two exceptions keep the read from stalling:
    /// a batch is always admitted when nothing else is held, even if it alone is larger than the budget; and
    /// the row group the caller is waiting on may decode one batch over the budget.</para>
    /// <para>A row group holds its projected compressed size from the footer for as long as it is being read,
    /// since its column chunks are kept across the batches it yields. A row group whose chunks are larger than the
    /// budget is not fetched whole ahead of its decode: a read split into batches fetches its pages in windows. Its first batch reserves the projected
    /// uncompressed size, scaled up by the largest ratio of decoded to uncompressed size seen so far in the read
    /// (learnt from row groups read as one batch). A batch that comes out larger is charged in full without
    /// waiting. The footer UNDERestimates dictionary-encoded strings, so the first row groups in flight can
    /// overrun their reservations; once one has been decoded, the ratio corrects the rest. A serial read
    /// (<see cref="MaxConcurrentRowGroups"/> of 1) does not use the budget at all.</para>
    /// <para>A row group a row filter reads in two passes, the predicate's columns and then the rest for the rows it
    /// keeps, reserves its first pass before the read and its second once the first has said how many rows survive.
    /// Where the second pass decodes only the kept rows (when they fit one batch), it reserves for those rows and room
    /// for each column's largest page, and a row group the batch size splits also holds that decode for the pass.
    /// Otherwise, as when it reads only the blocks holding a kept row, it reserves a whole batch's share of the
    /// columns, as if no row were dropped: a batch holds the whole pages it touches. A row group may wait for budget
    /// between its two passes, holding what its first pass keeps for the group.</para>
    /// </remarks>
    public long MaxBufferedReadBytes
    {
        get => _maxBufferedReadBytes;
        init
        {
            if (value < 1)
                throw new ArgumentOutOfRangeException(nameof(value), value, "Must be at least 1.");
            _maxBufferedReadBytes = value;
        }
    }
    private readonly long _maxBufferedReadBytes = 256L * 1024 * 1024;

    /// <summary>
    /// A budget that a read of several row groups at once (<see cref="MaxConcurrentRowGroups"/>) draws from on
    /// top of its own <see cref="MaxBufferedReadBytes"/>. Default: null, a budget of the read's own.
    /// </summary>
    /// <remarks>
    /// <para>Each such read charges a child of this budget capped at <see cref="MaxBufferedReadBytes"/>, so
    /// <see cref="MaxBufferedReadBytes"/> caps one read and this budget caps all of them together: give the same
    /// budget to several readers (or to a <c>DeltaTableOptions</c>) to bound their total. A read waits while
    /// either is full, except that the batch the caller is waiting on is always admitted, so one read can never
    /// be stalled by the others. See <see cref="EngineeredWood.Memory.MemoryBudget"/> for what is counted.</para>
    /// </remarks>
    public EngineeredWood.Memory.MemoryBudget? MemoryBudget { get; init; }

    /// <summary>
    /// Leaves read as the INT32 values they store rather than as the Arrow type their INT(8)/INT(16) (or
    /// INT_8/INT_16) annotation names: each listed leaf comes back as <see cref="Apache.Arrow.Types.Int32Type"/>.
    /// Keyed by the <see cref="Metadata.SchemaElement"/> INSTANCE of one file's footer, so it only means anything
    /// on that file's reader; see <see cref="ParquetFileReader.ReadStoredInt32"/>. Null: none.
    /// </summary>
    /// <remarks>
    /// For a Delta table that widened a <c>byte</c>/<c>short</c> column to <c>int</c> or wider (#839): the read
    /// would otherwise narrow every value with a checked cast, and the table widen it straight back. Only
    /// signed INT(8)/INT(16) on physical INT32 is honoured, where the relabel is lossless. It drops the checked
    /// cast's range check, so a value outside the annotation's range reads as itself instead of throwing.
    /// </remarks>
    internal HashSet<Metadata.SchemaElement>? StoredInt32Columns { get; init; }

    /// <summary>
    /// Shorthand for <c>ByteArrayOutput == ByteArrayOutputKind.ViewType</c>.
    /// When set to <see langword="true"/>, sets <see cref="ByteArrayOutput"/> to
    /// <see cref="ByteArrayOutputKind.ViewType"/>; setting to <see langword="false"/>
    /// reverts to <see cref="ByteArrayOutputKind.Default"/>.
    /// </summary>
    public bool UseViewTypes
    {
        get => ByteArrayOutput == ByteArrayOutputKind.ViewType;
        init => ByteArrayOutput = value ? ByteArrayOutputKind.ViewType : ByteArrayOutputKind.Default;
    }
}
