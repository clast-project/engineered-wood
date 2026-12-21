// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using EngineeredWood.Compression;

namespace EngineeredWood.Parquet;

/// <summary>
/// Parquet data page version.
/// </summary>
public enum DataPageVersion
{
    /// <summary>Data page V1: levels and values are concatenated and compressed together.</summary>
    V1 = 1,

    /// <summary>Data page V2: levels are stored separately (uncompressed); only values are compressed.</summary>
    V2 = 2,
}

/// <summary>
/// Controls the non-dictionary fallback encoding for FLOAT and DOUBLE columns, on both data page
/// versions.
/// </summary>
public enum FloatingPointEncoding
{
    /// <summary>
    /// BYTE_STREAM_SPLIT: byte-interleaving encoding that pairs well with a generic compressor.
    /// Compresses far better than PLAIN on smooth series and costs nothing on high-entropy data,
    /// but it is opt-in rather than the default because a major reader cannot decode it.
    /// </summary>
    /// <remarks>
    /// <para><b>Spark's vectorized Parquet reader cannot read this encoding</b>, in either data page
    /// version, and that reader is on by default. A file written this way fails with
    /// <c>SparkUnsupportedOperationException: Unsupported encoding: BYTE_STREAM_SPLIT</c> the moment
    /// the column is materialized — planning, pruning, and row counts all succeed first, so the
    /// failure surfaces late. Measured on Spark 4.0.1 and 4.1.1; SPARK-37975 tracks it and is open
    /// with no fix version, while its parent SPARK-36879 delivered every other V2 encoding in 3.3.0.
    /// Reading with <c>spark.sql.parquet.enableVectorizedReader=false</c> works, because that path
    /// goes through parquet-java, which has supported the encoding since 1.12.0.</para>
    /// <para>fastparquet also refuses it. PyArrow, Polars, DuckDB, and DataFusion all read it.</para>
    /// </remarks>
    ByteStreamSplit,

    /// <summary>
    /// ADAPTIVE_LOSSLESS_FLOATING_POINT (ALP, encoding 10): decimal-aware integer encoding plus
    /// frame-of-reference and bit-packing. Strong for monetary, sensor, and scientific data with
    /// limited decimal precision.
    /// Specified in parquet-format 2.14.0 as a Preview encoding: the wire format is final, but few
    /// readers decode it yet (arrow-rs from 60.0.0; not arrow C++, parquet-java or DuckDB as of
    /// this writing), which is why it is opt-in.
    /// </summary>
    /// <remarks>
    /// Data with no decimal structure — raw coordinates, high-precision irrational values — cannot
    /// be encoded this way at all, and is stored value by value alongside a position, which costs
    /// more than writing it plainly. The writer falls back to PLAIN per page when that happens, so
    /// as with <see cref="ByteArrayEncoding.Fsst"/>, choosing this setting cannot make a file
    /// bigger than leaving it alone. Pages within one column chunk may therefore differ in
    /// encoding, which is what the format allows for.
    /// </remarks>
    Alp,

    /// <summary>
    /// PLAIN: write IEEE-754 values uncompressed. Universal lowest-common-denominator —
    /// readable by every Parquet implementation, including Spark's vectorized reader. This is the
    /// default, for that reason. An outer codec (e.g. Zstd) still exploits byte-level correlation,
    /// which recovers part of what <see cref="ByteStreamSplit"/> would have bought.
    /// </summary>
    Plain,
}

/// <summary>
/// Controls the encoding of BOOLEAN values, on both data page versions. Booleans are never
/// dictionary-encoded.
/// </summary>
public enum BooleanEncoding
{
    /// <summary>
    /// RLE: runs of equal values run-length encoded, the rest bit-packed. Read by parquet-mr, arrow-rs,
    /// pyarrow, DuckDB and Spark's own vectorized reader, and much smaller on long runs. This is the
    /// default.
    /// </summary>
    Rle,

    /// <summary>
    /// PLAIN: one bit per value. Read by every Parquet reader, including Iceberg Java's vectorized
    /// (Arrow) reader, which Spark uses for Iceberg tables and which refuses RLE booleans. Iceberg
    /// Java's own writer writes booleans PLAIN.
    /// </summary>
    Plain,
}

/// <summary>
/// Controls the non-dictionary fallback encoding for INT32 and INT64 columns, on both data page
/// versions.
/// </summary>
public enum IntegerEncoding
{
    /// <summary>
    /// DELTA_BINARY_PACKED: differences between successive values, bit-packed in blocks. Ratified
    /// and read by every current implementation, and strong on sorted or sequential integers.
    /// This is the default.
    /// </summary>
    DeltaBinaryPacked,

    /// <summary>
    /// PFOR (encoding 11): frame of reference plus bit-packing, with the values that do not fit
    /// the chosen width stored separately as exceptions. Strong on columns that cluster tightly
    /// but carry occasional outliers — foreign keys, sequence IDs with sentinel values, measures
    /// with a null sentinel — where one outlier would otherwise widen the packing for everyone.
    /// New in parquet-format and <b>not yet ratified</b>; older readers cannot decode it.
    /// </summary>
    /// <remarks>
    /// <para>Each vector independently chooses whether to pack values or the differences between
    /// them, so a column that is sorted in stretches gets the delta treatment on those stretches
    /// and frame-of-reference on the rest. That per-vector choice is what distinguishes it from
    /// <see cref="DeltaBinaryPacked"/>, which always differences.</para>
    /// <para>The writer measures the result and falls back to PLAIN for any page PFOR did not
    /// shrink, so as with <see cref="FloatingPointEncoding.Alp"/> and
    /// <see cref="ByteArrayEncoding.Fsst"/>, choosing this setting cannot make a file bigger.
    /// Pages within one column chunk may therefore differ in encoding.</para>
    /// </remarks>
    [Experimental("EWPARQUET0005")]
    Pfor,

    /// <summary>
    /// PLAIN: write the integers uncompressed. Universal lowest-common-denominator — readable by
    /// every Parquet implementation. Choose this when an outer codec already does the work, or
    /// for maximum reader compatibility.
    /// </summary>
    Plain,
}

/// <summary>
/// Controls the non-dictionary fallback encoding for BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY columns.
/// Every value but <see cref="ByteArrayEncoding.Fsst"/> and <see cref="ByteArrayEncoding.Fsst16"/>
/// applies to both data page versions; those two are V2 only and are refused on V1 rather than
/// silently downgraded.
/// </summary>
public enum ByteArrayEncoding
{
    /// <summary>
    /// DELTA_LENGTH_BYTE_ARRAY: delta-encodes value lengths, concatenates raw bytes.
    /// Good general-purpose encoding for variable-length data. This is the default.
    /// </summary>
    DeltaLengthByteArray,

    /// <summary>
    /// DELTA_BYTE_ARRAY: delta-encodes prefix lengths and suffix lengths, then stores suffixes.
    /// Most effective for sorted or prefix-heavy data (URLs, file paths, dictionary-like keys).
    /// </summary>
    DeltaByteArray,

    /// <summary>
    /// FSST (encoding 12): trains a per-column-chunk symbol table that maps frequent 1-8 byte
    /// substrings to single-byte codes, then stores each value as a sequence of codes. Strong
    /// for high-cardinality machine-generated text — URLs, UUIDs, log lines, identifiers —
    /// where a dictionary cannot help but the values still share substrings.
    /// </summary>
    /// <remarks>
    /// <para>BYTE_ARRAY columns only; a FIXED_LEN_BYTE_ARRAY column falls back to its usual
    /// encoding. The writer also falls back per column chunk when FSST does not actually
    /// shrink the data, so this setting cannot make a file bigger.</para>
    /// <para>New in parquet-format and <b>not yet ratified</b>; older readers cannot decode it,
    /// and this library writes the encoding as 12 rather than the proposal's 10 — see
    /// <see cref="Encoding.Fsst"/>.</para>
    /// </remarks>
    [Experimental("EWPARQUET0003")]
    Fsst,

    /// <summary>
    /// FSST_16 (encoding 12 with a 16-bit symbol table): as <see cref="Fsst"/>, but codes are
    /// two bytes, so the table can hold up to 65,535 symbols instead of 255.
    /// </summary>
    /// <remarks>
    /// <para>Which width wins is data-dependent and there is no universally right answer, so
    /// this is an explicit choice rather than something the writer infers. The proposal's
    /// Appendix C measures FSST_16 ahead on compression ratio, while noting FSST may still be
    /// preferred for encode time on low-cardinality data; two bytes per code also means the
    /// symbols have to be longer than two bytes to pay for themselves. <b>Measure on your own
    /// data</b> — for short, name-like values the 8-bit variant is usually the better default.</para>
    /// <para>Every caveat on <see cref="Fsst"/> applies unchanged: BYTE_ARRAY columns only, V2
    /// data pages only, per-chunk fallback when it does not shrink the data, and a wire format
    /// that is <b>not yet ratified</b>.</para>
    /// </remarks>
    [Experimental("EWPARQUET0003")]
    Fsst16,

    /// <summary>
    /// PLAIN: a 4-byte little-endian length before each value (BYTE_ARRAY), or the raw fixed-width
    /// bytes with no length at all (FIXED_LEN_BYTE_ARRAY). The lowest common denominator, readable
    /// by every Parquet implementation ever written.
    /// </summary>
    /// <remarks>
    /// Until #270, <see cref="DataPageVersion.V1"/> wrote PLAIN for every type no matter what these
    /// options said, so selecting V1 was the only way to ask for plain byte arrays. Now that a V1
    /// page honours the encoding options like a V2 page does, this value is how you ask for it — on
    /// either page version.
    /// </remarks>
    Plain,
}

/// <summary>
/// Sort order recorded for FLOAT, DOUBLE, and FLOAT16 columns' min/max
/// statistics (the Parquet <c>ColumnOrder</c> union, PARQUET-2249).
/// </summary>
public enum FloatingPointColumnOrder
{
    /// <summary>
    /// <c>TypeDefinedOrder</c> — the historical ordering. NaN is excluded from
    /// min/max and a <c>nan_count</c> is recorded. Readable by every Parquet
    /// implementation; this is the default.
    /// </summary>
    TypeDefined,

    /// <summary>
    /// <c>IEEE754TotalOrder</c> — the spec-recommended total order
    /// (<c>-0 &lt; +0</c>; NaN bounds only when every non-null value is NaN).
    /// Readers that do not recognize this union member will ignore min/max for
    /// the affected columns, losing predicate pushdown on them.
    /// </summary>
    Ieee754TotalOrder,
}

/// <summary>
/// Options that control how Arrow data is written to Parquet files.
/// </summary>
public sealed record ParquetWriteOptions
{
    /// <summary>Default options with sensible defaults for general-purpose use.</summary>
    public static readonly ParquetWriteOptions Default = new();

    /// <summary>
    /// Compression codec applied to data pages. Default is <see cref="CompressionCodec.Snappy"/>.
    /// </summary>
    public CompressionCodec Compression { get; init; } = CompressionCodec.Snappy;

    /// <summary>
    /// Codec-agnostic compression level applied to data and dictionary pages.
    /// <see langword="null"/> (the default) preserves each codec's historical default.
    /// Codecs without a tunable level (Snappy, Lz4Hadoop) ignore this setting.
    /// </summary>
    public BlockCompressionLevel? CompressionLevel { get; init; }

    /// <summary>
    /// Optional explicit native compression level. When set, overrides <see cref="CompressionLevel"/>.
    /// Honored by Zstd (1..22), Brotli (0..11), and Lz4 (LZ4Level enum value).
    /// Ignored by Gzip/Deflate (BCL exposes only an enum-valued level).
    /// </summary>
    public int? CustomCompressionLevel { get; init; }

    /// <summary>
    /// Data page version. Default is <see cref="DataPageVersion.V2"/>.
    /// </summary>
    public DataPageVersion DataPageVersion { get; init; } = DataPageVersion.V2;

    /// <summary>
    /// Target uncompressed size of a data page in bytes. Default is 1 MB.
    /// </summary>
    public int DataPageSize { get; init; } = 1024 * 1024;

    /// <summary>
    /// The most rows a data page holds, whatever its size. Default is 20,000. <see langword="null"/>
    /// cuts pages by <see cref="DataPageSize"/> alone.
    /// </summary>
    /// <remarks>
    /// <see cref="DataPageSize"/> is measured before encoding, at a value's plain width, so without
    /// this limit a column that encodes small gets few pages. At the default 1 MiB, an INT64 page would
    /// hold 131,072 rows, and a dictionary column with 256 or fewer distinct values would fit a 1M-row
    /// row group in one page. A reader can skip data only a page at a time, using the page index, so
    /// those columns could never be pruned below the row group. parquet-mr and parquet-cpp cap a page
    /// at 20,000 rows; arrow-rs checks the same limit only between its 1,024-row write batches, so its
    /// pages hold 20,480. A page of a repeated column ends on a row boundary and holds at most this
    /// many rows too.
    /// <para>The cost of the default, measured on 500k rows: files 0.1–0.3% larger, writes unchanged,
    /// and reads unchanged except for dictionary columns with narrow indexes, which read up to about
    /// 12% slower (doc/parquet-page-index.md, open question 3).</para>
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">The value is zero or negative.</exception>
    public int? DataPageRowCountLimit
    {
        get => _dataPageRowCountLimit;
        init
        {
            if (value is <= 0)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(DataPageRowCountLimit), value,
                    "Must be positive, or null to cut pages by size alone.");
            }

            _dataPageRowCountLimit = value;
        }
    }

    private readonly int? _dataPageRowCountLimit = 20_000;

    /// <summary>
    /// Maximum byte size of a dictionary page before dictionary encoding is abandoned
    /// for that column. Default is 1 MB.
    /// </summary>
    public int DictionaryPageSizeLimit { get; init; } = 1024 * 1024;

    /// <summary>
    /// Whether dictionary encoding is enabled. When enabled, columns are analyzed
    /// before writing and dictionary encoding is used if the cardinality is sufficiently low.
    /// Default is <see langword="true"/>.
    /// </summary>
    /// <remarks>
    /// <see cref="ParquetFileWriter"/> remembers a refusal across a file's row groups: a column whose dictionary did
    /// not pay in one row group skips the trial in the next 1, then 2, 4 and at most 8 row groups, and a kept
    /// dictionary resets that. parquet-mr and arrow-cpp try in every row group.
    /// </remarks>
    public bool DictionaryEnabled { get; init; } = true;

    /// <summary>
    /// Maximum number of rows per row group. Default is 1,000,000.
    /// </summary>
    public int RowGroupMaxRows { get; init; } = 1_000_000;

    /// <summary>
    /// The size at which <see cref="ParquetFileWriter.WriteBatchAsync"/> closes a row group, by an estimate of its
    /// encoded size: the pages written so far, and the open pages and dictionary pages at their uncompressed size
    /// (#936). Default is 128 MB.
    /// </summary>
    /// <remarks>
    /// The estimate costs no extra encoding, so it is not exact: it is usually within a few percent once a column's
    /// dictionary has decided, but values held while it is undecided (up to 1 MiB a column) count at the smaller of
    /// their PLAIN and dictionary sizes, which overstates a column that another encoding shrinks further.
    /// <see cref="ParquetFileWriter.WriteRowGroupAsync"/> writes each batch as it is given, cut only by
    /// <see cref="RowGroupMaxRows"/>.
    /// </remarks>
    public long RowGroupMaxBytes { get; init; } = 128L * 1024 * 1024;

    /// <summary>
    /// Non-dictionary fallback encoding for BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY columns
    /// when using V2 data pages. Default is <see cref="ByteArrayEncoding.DeltaLengthByteArray"/>.
    /// Set to <see cref="ByteArrayEncoding.DeltaByteArray"/> for sorted or prefix-heavy data.
    /// </summary>
    public ByteArrayEncoding ByteArrayEncoding { get; init; } = ByteArrayEncoding.DeltaLengthByteArray;

    /// <summary>
    /// Non-dictionary fallback encoding for FLOAT and DOUBLE columns when using V2 data pages.
    /// Default is <see cref="FloatingPointEncoding.Plain"/>, the only choice every reader can
    /// decode — notably Spark's vectorized reader, which rejects
    /// <see cref="FloatingPointEncoding.ByteStreamSplit"/>. Set
    /// <see cref="FloatingPointEncoding.ByteStreamSplit"/> for a substantially smaller file when the
    /// consumers are known, or <see cref="FloatingPointEncoding.Alp"/> for decimal-like data.
    /// </summary>
    public FloatingPointEncoding FloatingPointEncoding { get; init; } = FloatingPointEncoding.Plain;

    /// <summary>
    /// Non-dictionary fallback encoding for INT32 and INT64 columns when using V2 data pages.
    /// Default is <see cref="IntegerEncoding.DeltaBinaryPacked"/>; set to
    /// <see cref="IntegerEncoding.Pfor"/> for clustered integers with occasional outliers.
    /// </summary>
    public IntegerEncoding IntegerEncoding { get; init; } = IntegerEncoding.DeltaBinaryPacked;

    /// <summary>
    /// Encoding for BOOLEAN values. Default is <see cref="BooleanEncoding.Rle"/>; set to
    /// <see cref="BooleanEncoding.Plain"/> for readers that refuse RLE booleans (Iceberg Java's
    /// vectorized reader).
    /// </summary>
    public BooleanEncoding BooleanEncoding { get; init; } = BooleanEncoding.Rle;

    /// <summary>
    /// Per-column compression codec overrides, keyed by dotted column path (e.g. "col1" or "struct1.field1").
    /// Columns not listed use <see cref="Compression"/>.
    /// </summary>
    public IReadOnlyDictionary<string, CompressionCodec>? ColumnCodecs { get; init; }

    /// <summary>
    /// Per-column compression-level overrides, keyed by dotted column path.
    /// Columns not listed use <see cref="CompressionLevel"/>.
    /// </summary>
    public IReadOnlyDictionary<string, BlockCompressionLevel>? ColumnCompressionLevels { get; init; }

    /// <summary>
    /// Per-column encoding overrides for BYTE_ARRAY/FIXED_LEN_BYTE_ARRAY columns,
    /// keyed by dotted column path. Columns not listed use <see cref="ByteArrayEncoding"/>.
    /// </summary>
    public IReadOnlyDictionary<string, ByteArrayEncoding>? ColumnEncodings { get; init; }

    /// <summary>
    /// Dotted paths of timestamp columns to write as the extended-precision carrier —
    /// <c>FIXED_LEN_BYTE_ARRAY(12)</c> annotated TIMESTAMP, holding a signed 96-bit little-endian count
    /// of the column's unit since the epoch (apache/parquet-format#600). Columns not listed write as
    /// INT64, which is what every ratified reader expects.
    /// </summary>
    /// <remarks>
    /// <para>This is a deliberate schema choice, never an automatic one, and it cannot be needed for
    /// correctness: an Arrow timestamp is int64, so a column that fits in Arrow at all fits in INT64.
    /// What it is for is producing files in that shape — interop fixtures, and readers being tested
    /// against the proposal.</para>
    ///
    /// <para>Only top-level columns. A path inside a struct, list or map is rejected rather than
    /// ignored, because the schema and the data are decided in different places and a promotion that
    /// reached one but not the other would write a file whose footer disagrees with its pages.</para>
    ///
    /// <para>The proposal is unratified and its byte order was still under discussion when this
    /// shipped; see <see cref="ExtendedTimestampOutputKind"/>.</para>
    /// </remarks>
    [Experimental("EWPARQUET0004")]
    public IReadOnlyCollection<string>? ExtendedTimestampColumns { get; init; }

    /// <summary>
    /// Per-column dictionary-encoding overrides, keyed by dotted column path. Columns not listed use
    /// <see cref="DictionaryEnabled"/>.
    ///
    /// <para>For a producer that already knows a column's cardinality. Deciding a column is unsuitable
    /// otherwise costs a full analysis pass that ends in nothing: the encoder hashes its way to a fifth of
    /// the row count in distinct values before giving up, and the column is then read again and written
    /// PLAIN. Measured on a 1M-row column of distinct strings, that attempt cost 17.5 MB and 13 ms and
    /// produced a byte-identical file. Setting <see langword="false"/> for such a column skips it.</para>
    ///
    /// <para>A map rather than a list of exclusions, so it overrides in both directions: dictionary
    /// encoding is on by default, and a column set <see langword="true"/> here is still analyzed when
    /// <see cref="DictionaryEnabled"/> is <see langword="false"/> globally.</para>
    ///
    /// <para>This is a switch, not an assertion about the data — <see langword="true"/> means "analyze it",
    /// not "it is low-cardinality". The cardinality threshold and
    /// <see cref="DictionaryPageSizeLimit"/> still decide the outcome, so a column left on cannot produce
    /// an oversized dictionary however it is annotated.</para>
    /// </summary>
    public IReadOnlyDictionary<string, bool>? ColumnDictionaryEnabled { get; init; }

    /// <summary>
    /// Whether to compute and write column-chunk statistics. Default <see langword="true"/>.
    /// </summary>
    /// <remarks>
    /// <para><b>Off means the column chunk carries NO <c>Statistics</c> at all</b> — not merely no bounds.
    /// The null count, distinct count and NaN count go with the min/max, because that is what
    /// "statistics off" means everywhere else: MEASURED, pyarrow's <c>write_statistics=False</c> leaves
    /// <c>statistics</c> null on every column chunk, null count included, and parquet-cpp's
    /// <c>disable_statistics</c> is the same switch underneath. An option by that name that quietly kept
    /// some of them would be the surprising one.</para>
    ///
    /// <para>Turning them off saves both footer bytes and write time: the collector is not run, so a
    /// column that is not dictionary-encoded skips a full scan of its values. Binary bounds are already
    /// truncated at 64 bytes each, so the footer saving is bounded per column — it is a wide schema, not
    /// a single wide column, where it adds up.</para>
    ///
    /// <para>Statistics are how a reader prunes row groups it does not need. A file written without them
    /// is read correctly by everything, just without that shortcut.</para>
    /// </remarks>
    public bool WriteStatistics { get; init; } = true;

    /// <summary>
    /// Per-column statistics overrides, keyed by dotted column path (e.g. "col1" or "struct1.field1").
    /// Columns not listed use <see cref="WriteStatistics"/>.
    /// </summary>
    /// <remarks>
    /// A map rather than a list of exclusions, so it overrides in both directions: a column set
    /// <see langword="true"/> here still gets statistics when <see cref="WriteStatistics"/> is
    /// <see langword="false"/> globally, which is the shape that lets a caller keep bounds on the one
    /// column it prunes by and drop them everywhere else.
    /// </remarks>
    public IReadOnlyDictionary<string, bool>? ColumnWriteStatistics { get; init; }

    /// <summary>
    /// Enables VARIANT shredding on write, using these inference thresholds. Default
    /// <see langword="null"/>: variant columns are written in the canonical <c>struct&lt;metadata,
    /// value&gt;</c> form, which is spec-legal and what every reader accepts.
    /// </summary>
    /// <remarks>
    /// <para>Shredding hoists part of each value into a typed <c>typed_value</c> child, which is what
    /// buys per-field statistics, predicate pruning and better encoding than an opaque variant blob —
    /// and matches the layout Spark 4.x and DuckDB emit by default. It is an optimisation, not a
    /// compatibility requirement, which is why it is opt-in.</para>
    ///
    /// <para><b>The shape is decided by the FIRST row group.</b> A parquet file has one schema, so
    /// the writer infers each variant column's layout from the first batch it sees and reuses it for
    /// the rest of the file; later rows that do not fit fall to the residual <c>value</c> rather than
    /// failing. An unrepresentative first batch therefore costs space, not correctness. Supply
    /// <see cref="VariantShredSchemas"/> when the shape is known ahead of the data.</para>
    ///
    /// <para>Top-level variant columns only. A variant nested inside a struct, list or map is written
    /// unshredded regardless.</para>
    /// </remarks>
    public Apache.Arrow.Operations.Shredding.ShredOptions? ShredVariants { get; init; }

    /// <summary>
    /// Explicit shred layout per top-level variant column, keyed by column name. Bypasses inference
    /// for the columns it names, and applies whether or not <see cref="ShredVariants"/> is set.
    /// </summary>
    /// <remarks>
    /// For a producer that knows the shape — a table format carrying a declared variant schema, or a
    /// host writing many files that must agree on one layout. Build one with
    /// <see cref="Apache.Arrow.Operations.Shredding.ShredSchema.ForObject"/> and friends, or capture
    /// one from <see cref="VariantShredding.InferSchema(Apache.Arrow.VariantArray, Apache.Arrow.Operations.Shredding.ShredOptions)"/>
    /// over a representative sample. A column named here is shredded even if inference would have
    /// declined it.
    /// </remarks>
    public IReadOnlyDictionary<string, Apache.Arrow.Operations.Shredding.ShredSchema>? VariantShredSchemas { get; init; }

    /// <summary>
    /// Infers a top-level variant column's shred layout in place of <see cref="ShredVariants"/>' inference: called once
    /// per file and column with the column's name and the rows the layout is decided from (see
    /// <see cref="VariantShredSampleRows"/>), it returns the layout, or <see langword="null"/> to leave the column
    /// unshredded in that file.
    /// </summary>
    /// <remarks>
    /// For a producer whose inference policy is not the one <see cref="Apache.Arrow.Operations.Shredding.ShredOptions"/>
    /// describes: a table format that must shred as another engine does, as the Iceberg writer shreds as Iceberg Java's
    /// <c>VariantShreddingAnalyzer</c> does. A column <see cref="VariantShredSchemas"/> names takes that layout instead,
    /// and this takes precedence over <see cref="ShredVariants"/>. The column name is the one the batch carries.
    /// </remarks>
    public Func<string, Apache.Arrow.VariantArray, Apache.Arrow.Operations.Shredding.ShredSchema?>? VariantShredSchemaInference { get; init; }

    /// <summary>
    /// How many of a file's first rows its variant shred layout is decided from: the rows inference reads, and the rows
    /// a shredded decimal's precision and scale are taken from. Default <see langword="null"/>: the first batch the file
    /// is written from, up to a row group's rows.
    /// </summary>
    /// <remarks>
    /// <para>The rows come from the file's first batch only: a first batch with fewer rows decides from those it has.
    /// Iceberg Java decides from a file's first 100 rows (<c>write.parquet.variant-inference-buffer-size</c>).</para>
    /// <para>A shredded decimal <c>typed_value</c> takes one precision and scale for the whole file, as Iceberg Java's
    /// writer does: precision the most integer digits plus the largest scale among these rows' decimals at its path,
    /// scale the largest scale, kept within the decimal width the layout names. A value is shredded only if it has that
    /// width, its scale is at most the column's and its integer digits fit, and is then scaled up to the column's scale;
    /// any other value stays whole in the residual <c>value</c>. With no decimal among these rows, the column takes its
    /// width's largest precision (9, 18 or 38) and scale 0.</para>
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">The value is zero or negative.</exception>
    public int? VariantShredSampleRows
    {
        get => _variantShredSampleRows;
        init
        {
            if (value is <= 0)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(VariantShredSampleRows), value,
                    "Must be positive, or null to decide from the file's first batch.");
            }

            _variantShredSampleRows = value;
        }
    }

    private readonly int? _variantShredSampleRows;

    /// <summary>Whether any option asks for variant columns to be shredded.</summary>
    internal bool MayShredVariants =>
        ShredVariants is not null || VariantShredSchemas is not null || VariantShredSchemaInference is not null;

    /// <summary>
    /// When <see langword="true"/>, consecutive bit-packed groups in RLE/bit-packed hybrid streams —
    /// definition levels, repetition levels, dictionary indices and RLE booleans — are batched into a
    /// single literal run (up to 63 groups) instead of emitting a run header for every 8 values.
    /// Default: <see langword="true"/>.
    /// </summary>
    /// <remarks>
    /// <para>The output is spec-conformant either way; multi-group literal runs are what parquet-mr
    /// and arrow already emit, and every reader handles them (validated against ParquetSharp,
    /// pyarrow, fastparquet, DuckDB and arrow-rs). At widths above 1, batching only removes run
    /// headers: every value goes RLE or bit-packed exactly as unbatched, so no stream grows. Width-1
    /// streams (flat definition levels, single-level repetition levels, RLE booleans) are instead
    /// packed to bits and keep a short run bit-packed where RLE would cost more. That rule is a
    /// heuristic: over many streams they come out smaller (14% random nulls: about 42% smaller than
    /// unbatched), but a single stream can be a few bytes larger than unbatched. Batching gives
    /// decoders a contiguous block instead of header-interleaved single bytes, which the reader's
    /// bulk unpacker needs. See doc/batched-bitpacked-runs.md.</para>
    /// <para>Set <see langword="false"/> to reproduce the framing written before batching became the
    /// default, byte for byte.</para>
    /// </remarks>
    public bool BatchBitPackedRuns { get; init; } = true;

    /// <summary>
    /// Number of bit-packed groups to batch per literal run, derived from
    /// <see cref="BatchBitPackedRuns"/>.
    /// </summary>
    internal int MaxLiteralGroups =>
        BatchBitPackedRuns ? Data.RleBitPackedEncoder.MaxLiteralGroups : 1;

    /// <summary>
    /// Application identifier written to the file footer's <c>created_by</c> field. Defaults to
    /// <c>EngineeredWood version &lt;semver&gt; (build &lt;commit&gt;)</c>.
    /// </summary>
    /// <remarks>
    /// <para>The spelling matters, and a bare application name is actively harmful. Readers use
    /// <c>created_by</c> to decide whether a file needs a version-keyed workaround, and they fail
    /// CLOSED: parquet-java's <c>CorruptDeltaByteArrays</c> treats a <c>created_by</c> its
    /// <c>VersionParser</c> cannot parse as possibly affected by PARQUET-246, so Spark's
    /// non-vectorized reader refused every DELTA_BYTE_ARRAY column we wrote — for a bug in
    /// parquet-mr before 1.8.0 that our writer never had.</para>
    /// <para>MEASURED: identical rows and encoding, only this string differing, the bare name
    /// fails and every <c>&lt;app&gt; version &lt;v&gt;</c> spelling is read correctly. Supplying
    /// your own value is fine; keeping the <c>version</c> keyword in it is what stops readers
    /// assuming the worst.</para>
    /// </remarks>
    public string CreatedBy { get; init; } = CreatedByDefault.Value;

    /// <summary>
    /// Holds the default <see cref="CreatedBy"/>, built once from the assembly's own version.
    /// </summary>
    /// <remarks>
    /// A nested type rather than a static field on <see cref="ParquetWriteOptions"/>, because
    /// <see cref="Default"/> is itself a static field declared FURTHER UP this class. Static field
    /// initializers run in declaration order, so a sibling field here would still be null when
    /// <c>Default = new()</c> ran, and <c>Default.CreatedBy</c> would be null with nothing to say
    /// so. A nested class initializes on first access to its own field instead, whatever order the
    /// outer class's fields are declared in.
    /// </remarks>
    private static class CreatedByDefault
    {
        internal static readonly string Value = Build();

        private static string Build()
        {
            var assembly = typeof(ParquetWriteOptions).Assembly;
            string version =
                assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
                ?? assembly.GetName().Version?.ToString()
                ?? "0.0.0";

            // SourceLink stamps the informational version as "<semver>+<commit sha>". parquet-mr's
            // own format puts the commit in a "(build ...)" suffix, so split it there rather than
            // leaving a "+" in the middle of the version token.
            int plus = version.IndexOf('+');
            return plus < 0
                ? $"EngineeredWood version {version}"
                : $"EngineeredWood version {version.Substring(0, plus)} (build {version.Substring(plus + 1)})";
        }
    }

    /// <summary>
    /// Optional key-value metadata to include in the file footer.
    /// </summary>
    public IReadOnlyList<Metadata.KeyValue>? KeyValueMetadata { get; init; }

    /// <summary>
    /// Records the written Arrow schema in the footer under <c>ARROW:schema</c>, the convention
    /// PyArrow and Polars use. Default true.
    /// </summary>
    /// <remarks>
    /// Parquet stores an instant and a unit of MILLIS, MICROS or NANOS, with no room for a zone
    /// NAME or for second precision. Without this entry a <c>timestamp[us, tz=America/New_York]</c>
    /// comes back as UTC and a <c>timestamp[s]</c> comes back as milliseconds — which is exactly
    /// what DuckDB, the one mainstream writer that omits it, does. Set false to write a footer
    /// carrying nothing Arrow-specific.
    /// </remarks>
    public bool WriteArrowSchema { get; init; } = true;

    /// <summary>
    /// Whether to compute and write CRC-32C checksums for each data and dictionary page.
    /// When enabled, each page header includes a <c>crc</c> field covering the compressed
    /// page data (excluding the header itself). Default is <see langword="false"/>.
    /// </summary>
    public bool PageChecksumEnabled { get; init; }

    /// <summary>
    /// Whether to write a page index — a ColumnIndex and an OffsetIndex per column chunk — so that
    /// readers such as DataFusion, Trino and parquet-mr can skip pages inside a row group. Default is
    /// <see langword="true"/>, as in parquet-mr and arrow-rs.
    /// </summary>
    /// <remarks>
    /// <para>The OffsetIndex locates every data page and is written for every column. The ColumnIndex
    /// holds each page's bounds, null count and (for FLOAT/DOUBLE/FLOAT16) NaN count, and is written
    /// only for columns that also get chunk statistics (see <see cref="WriteStatistics"/>). It is
    /// omitted for INT96, whose statistics have no defined order, and, as the format requires, for a
    /// FLOAT/DOUBLE/FLOAT16 chunk under <see cref="FloatingPointColumnOrder.TypeDefined"/> in which
    /// some page holds only NaNs.</para>
    /// <para>The indexes are written after the last row group, before the footer, and kept in memory
    /// until <c>CloseAsync</c>: a few bytes per page.</para>
    /// <para>Measured cost at the default page size, over plain, dictionary, string-heavy and nested
    /// schemas: write time within noise except for repeated (list/map) columns, about +3% to +5%;
    /// allocations about +0.1% at most; files +0.01%. See doc/parquet-page-index.md. Set
    /// <see langword="false"/> to omit them.</para>
    /// </remarks>
    public bool WritePageIndex { get; init; } = true;

    /// <summary>
    /// Whether to record each BYTE_ARRAY column chunk's value bytes, length prefixes excluded: the
    /// chunk's <c>SizeStatistics.unencoded_byte_array_data_bytes</c>, and each page's in the
    /// OffsetIndex when <see cref="WritePageIndex"/> is on. Default is <see langword="true"/>, as in
    /// parquet-mr (1.14 and later) and Arrow C++.
    /// </summary>
    /// <remarks>
    /// A reader sizes a string column's buffers from these before decoding it. Without them a
    /// dictionary, DELTA_BYTE_ARRAY or FSST chunk says nothing about what it decodes to, since its
    /// stored size is no bound on that, and its buffers grow as values arrive. They cost a few bytes
    /// per chunk and per page. The repetition and definition level histograms that
    /// <c>SizeStatistics</c> can also carry are not written.
    /// </remarks>
    public bool WriteSizeStatistics { get; init; } = true;

    /// <summary>
    /// The longest BYTE_ARRAY bound, in bytes, that a page index records. Longer bounds are shortened:
    /// a minimum to a prefix, a maximum to a prefix that is then incremented so it still bounds the
    /// page. UTF-8 strings are cut and incremented on code-point boundaries, so the result stays valid
    /// UTF-8. Default is 64, parquet-mr's default. <see langword="null"/> records bounds in full.
    /// </summary>
    /// <remarks>
    /// Only BYTE_ARRAY bounds are shortened. FIXED_LEN_BYTE_ARRAY values (decimals, UUIDs, the
    /// extended timestamp carrier) are short and are never truncated, since a shortened decimal or
    /// timestamp would no longer be a value of its type. Chunk statistics are not affected by this
    /// setting.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">The value is zero or negative.</exception>
    public int? PageIndexTruncateLength
    {
        get => _pageIndexTruncateLength;
        init
        {
            if (value is <= 0)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(PageIndexTruncateLength), value,
                    "Must be positive, or null to record page-index bounds in full.");
            }

            _pageIndexTruncateLength = value;
        }
    }

    private readonly int? _pageIndexTruncateLength = 64;

    /// <summary>
    /// Column names (dotted paths) for which Bloom filters should be written.
    /// <c>null</c> (the default) disables Bloom filter writing for all columns.
    /// Use a <see cref="HashSet{T}"/> for efficient lookup.
    /// </summary>
    public IReadOnlyCollection<string>? BloomFilterColumns { get; init; }

    /// <summary>
    /// Target false positive probability for Bloom filters. Default is 0.05 (5%).
    /// Lower values produce larger filters with fewer false positives.
    /// </summary>
    public double BloomFilterFpp { get; init; } = 0.05;

    /// <summary>
    /// Maximum Bloom filter size in bytes per column per row group. Default is 1 MB.
    /// </summary>
    public int BloomFilterMaxBytes { get; init; } = 1024 * 1024;

    /// <summary>
    /// <para>Whether to omit the <c>path_in_schema</c> field from each column chunk's metadata.
    /// Default is <see langword="false"/> — the field IS written.</para>
    ///
    /// <para><b>Setting this to <see langword="true"/> produces files that no other Parquet
    /// implementation can read.</b> <c>path_in_schema</c> is required by the current Parquet spec.
    /// Although row group columns are matched to the schema by ordinal position (making the field
    /// redundant in principle) and an in-progress spec change would make it optional, that change is
    /// not ratified. Readers in the field — pyarrow, ParquetSharp, delta-kernel-rs — fail to
    /// deserialize the thrift footer entirely, reporting the file as corrupt rather than as using an
    /// unsupported feature.</para>
    ///
    /// <para>EngineeredWood's own reader tolerates the omission, so a round-trip through this library
    /// will not detect the incompatibility. Only enable this for size experiments on files that stay
    /// inside EngineeredWood.</para>
    /// </summary>
    [Experimental("EWPARQUET0002")]
    public bool OmitPathInSchema { get; init; }

    /// <summary>
    /// Sort order recorded for FLOAT/DOUBLE columns in the footer's
    /// <c>column_orders</c> field. Default is
    /// <see cref="FloatingPointColumnOrder.TypeDefined"/>, which every reader
    /// understands; a <c>nan_count</c> is written for floating-point columns
    /// under either setting. Use
    /// <see cref="FloatingPointColumnOrder.Ieee754TotalOrder"/> for the
    /// spec-recommended total order at the cost of pushdown on readers that do
    /// not recognize it.
    /// </summary>
    public FloatingPointColumnOrder FloatingPointOrder { get; init; } = FloatingPointColumnOrder.TypeDefined;

    /// <summary>
    /// Maps <see cref="FloatingPointOrder"/> to the metadata-level
    /// <see cref="Metadata.ColumnOrder"/> recorded for FLOAT/DOUBLE columns.
    /// </summary>
    internal Metadata.ColumnOrder FloatColumnOrder =>
        FloatingPointOrder == FloatingPointColumnOrder.Ieee754TotalOrder
            ? Metadata.ColumnOrder.Ieee754TotalOrder
            : Metadata.ColumnOrder.TypeDefined;

    /// <summary>
    /// Returns whether the given column should have a Bloom filter.
    /// </summary>
    internal bool HasBloomFilter(IReadOnlyList<string> pathInSchema)
    {
        if (BloomFilterColumns == null) return false;
        var dottedPath = string.Join(".", pathInSchema);
        // Use efficient Contains for HashSet, linear scan for other collections.
        if (BloomFilterColumns is HashSet<string> hs)
            return hs.Contains(dottedPath);
        foreach (var col in BloomFilterColumns)
            if (col == dottedPath) return true;
        return false;
    }

    /// <summary>
    /// Resolves the compression codec for a column, checking per-column overrides first.
    /// </summary>
    internal CompressionCodec GetCodec(IReadOnlyList<string> pathInSchema) =>
        ColumnCodecs != null && ColumnCodecs.TryGetValue(string.Join(".", pathInSchema), out var codec)
            ? codec
            : Compression;

    /// <summary>
    /// Resolves the compression level for a column, checking per-column overrides first.
    /// </summary>
    internal BlockCompressionLevel? GetCompressionLevel(IReadOnlyList<string> pathInSchema) =>
        ColumnCompressionLevels != null &&
        ColumnCompressionLevels.TryGetValue(string.Join(".", pathInSchema), out var level)
            ? level
            : CompressionLevel;

    /// <summary>
    /// Resolves the byte-array encoding for a column, checking per-column overrides first.
    /// </summary>
    internal ByteArrayEncoding GetByteArrayEncoding(IReadOnlyList<string> pathInSchema) =>
        ColumnEncodings != null && ColumnEncodings.TryGetValue(string.Join(".", pathInSchema), out var enc)
            ? enc
            : ByteArrayEncoding;

    /// <summary>
    /// True when this column was asked for as the extended-precision timestamp carrier.
    /// </summary>
    /// <remarks>
    /// A linear scan rather than a set lookup: the collection holds the handful of columns a caller
    /// deliberately named, and this runs once per column per row group.
    /// </remarks>
    internal bool IsExtendedTimestampColumn(IReadOnlyList<string> pathInSchema)
        => IsExtendedTimestampColumn(string.Join(".", pathInSchema));

    internal bool IsExtendedTimestampColumn(string dottedPath)
    {
#pragma warning disable EWPARQUET0004 // The experimental signal lives on the option, not internal dispatch.
        var columns = ExtendedTimestampColumns;
#pragma warning restore EWPARQUET0004
        if (columns is null)
            return false;

        foreach (var column in columns)
        {
            if (string.Equals(column, dottedPath, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Resolves whether a column is dictionary-analyzed at all, checking per-column overrides first.
    /// </summary>
    internal bool GetDictionaryEnabled(IReadOnlyList<string> pathInSchema) =>
        ColumnDictionaryEnabled != null &&
        ColumnDictionaryEnabled.TryGetValue(string.Join(".", pathInSchema), out bool enabled)
            ? enabled
            : DictionaryEnabled;

    /// <summary>
    /// Resolves whether a column carries statistics, checking per-column overrides first.
    /// </summary>
    internal bool GetWriteStatistics(IReadOnlyList<string> pathInSchema) =>
        ColumnWriteStatistics != null &&
        ColumnWriteStatistics.TryGetValue(string.Join(".", pathInSchema), out bool enabled)
            ? enabled
            : WriteStatistics;
}
