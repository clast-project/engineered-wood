# Known Issues and Feature Gaps

Feature gaps and known runtime issues, by feature area. Each area splits
into **Missing features** (the spec defines it; we do not implement it) and
**Correctness / interop issues** (we diverge from the spec or from other
tools in a way that affects round-tripping).

Expression-library and predicate-pushdown status:
[`predicate-pushdown-design.md`](predicate-pushdown-design.md). Encryption
design: [`encryption-design.md`](encryption-design.md).

> **Last verified against the code: 2026-11-08.** This file records
> absences, which nothing fails on when they stop being true: confirm an
> entry against the code before relying on it. Delta entries also have
> external coverage (delta-rs and PySpark) in
> `test/EngineeredWood.DeltaLake.Table.Tests/Interop/`.

---

## Parquet

### Missing features

**Modular encryption (PARQUET-1375).** Encrypted files can be neither read
nor written. See [`encryption-design.md`](encryption-design.md).

**Page-index pruning skips no pages in some row groups.** With
`ParquetReadOptions.FilterUsePageIndex` (default true) a filtered read reads
only the pages the ColumnIndex cannot rule out. Columns without a usable
index, and every column of a row group that has a nested column, are read
whole and then cut to the same rows: the result is right, but no I/O is
saved.

**Column chunks stored in another file (`file_path`).** EW does not open
other files. By default such a chunk (as in Hive/Spark/pyarrow `_metadata`
summary files) is refused with `NotSupportedException` wherever its offsets
would be read; the footer and other columns stay readable.
`ParquetReadOptions.ColumnChunkFilePath = Ignore` reads the chunk from the
file at hand, as pyarrow, arrow-rs and Spark do, which is right only when
the data really is local.

**Extended-precision timestamps: three limits.** The
`FIXED_LEN_BYTE_ARRAY(12)` `TIMESTAMP` carrier
([parquet-format#600](https://github.com/apache/parquet-format/issues/600),
gated behind `EWPARQUET0004`) is supported for top-level columns only; a
nested column named in `ExtendedTimestampColumns` is refused. There is no
Arrow extension type for it, so a `FixedSizeBinary` read does not
round-trip to the carrier unless the column is named again on write. And
this library cannot write the values that motivate the type: an Arrow
timestamp is `int64`, so anything Arrow can hold already fits `INT64`. See
[`parquet-extended-precision-timestamps.md`](parquet-extended-precision-timestamps.md).

**LZO compression.** `CompressionCodec.Lzo` decodes from Thrift, but
`Decompressor` (`src/EngineeredWood.Core/Compression/Decompressor.cs`)
throws `NotSupportedException` for it, so files with LZO pages fail to read.

**Logical / converted types on read:**

- `INTERVAL` (12-byte FLBA) is not mapped; it reads as
  `FixedSizeBinaryType(12)`.
- `BSON` is not mapped in `ArrowSchemaConverter`; it reads as `BinaryType`.

**Logical types on write:**

- `JSON` and `ENUM` are never emitted (Arrow has no enum type; `StringType`
  is always written as `STRING`).
- `UUID` is emitted only for a field with the `arrow.uuid` extension type. A
  bare `FixedSizeBinaryType(16)` is written as unannotated FLBA.

**Geospatial types.** `GEOMETRY` / `GEOGRAPHY` are not supported on either
path.

**`BYTE_STREAM_SPLIT` for integers and FLBA on write.** The decoder supports
BSS for `INT32`/`INT64`/`FIXED_LEN_BYTE_ARRAY`, but `EncodingStrategyResolver`
emits it only for `FLOAT`/`DOUBLE`, and only when asked for by name. The
default float encoding is `PLAIN`, because Spark's vectorized reader rejects
BSS.

**Arrow types rejected on write.** `ArrowToSchemaConverter.MapArrowType`
throws `NotSupportedException` for `Date64Type`, `IntervalType`,
`DurationType`, `DictionaryType`, `UnionType` and `ListViewType`, for a
run-end-encoded column over a nested type, and for a decimal whose scale is
negative or above its precision. (`FixedSizeListType` is written as an
ordinary `LIST`; its width is lost.)

**Metadata fields not produced on write:**

- `ColumnMetaData.key_value_metadata` (per-column) is neither read nor
  written.
- `RowGroup.SortingColumns` is encoded and decoded, but
  `ParquetWriteOptions` has no way to set it.
- `Statistics.distinct_count` is never computed, so it is always absent.

### Correctness / interop issues

**VARIANT caveats** (none affects the common annotated path):

- *The shredded layout is not preserved on read.* A shredded column is
  reassembled into an unshredded `VariantArray`; `typed_value` cannot be
  inspected afterwards.
- *An unannotated nested variant is not wrapped.* A variant inside a
  struct/list/map with no logical-type annotation (Spark 4.0.x output, or
  EW's with `EmitVariantLogicalType=false`) reads back as a bare struct. The
  Delta layer's repair is top-level only.
- *Upstream Arrow gaps are worked around in `VariantShredding`*:
  apache/arrow-dotnet#398 and #399 are fixed upstream but not released as
  of Apache.Arrow 23.0.0, and
  [apache/arrow-dotnet#499](https://github.com/apache/arrow-dotnet/issues/499)
  (nullable shredded field groups, which Spark 4.1 reads as
  `MALFORMED_VARIANT`) is open. EW's output is spec-conformant either way.
- *A shredded narrow DECIMAL loses its trailing zeros.* A `typed_value`
  decimal of precision 18 or less reads back with the right value but a
  normalised scale (DuckDB's `12.30::DECIMAL(9,2)` comes back as `12.3`).
  The scale is lost in Apache.Arrow 23's `Decimal32Array.GetValue` /
  `Decimal64Array.GetValue`, which reassembly calls. 16-byte decimals (on
  .NET 7+) and decimals in the residual `value` keep their scale. Pinned by
  `DuckDbWritten_NarrowDecimal_KeepsItsValueButLosesTrailingZeros`.

**Deprecated `min`/`max` only for signed-order types.** The deprecated
signed-order `Statistics.min`/`max` are written only for booleans, signed
integers (including date/time/timestamp) and floats. UTF-8, binary,
unsigned and FLBA-decimal columns get only `min_value`/`max_value`, as
parquet-mr does, so a legacy reader gets no bounds for them.

**Files written by EngineeredWood 0.3.0 and earlier can have inverted
decimal and unsigned-integer statistics.** Until #398 the writer compared
FLBA decimals (every `Decimal128`/`Decimal256` column) as unsigned bytes and
`UInt32`/`UInt64` as signed. A chunk with decimals of both signs, or
unsigned values on both sides of 2^31 (or 2^63), recorded a minimum above
its maximum. This affects every release to 0.3.0 and `main` builds up to
`edabc29`; `created_by` cannot tell them apart from fixed builds. The values
are correct; only the statistics are wrong.

- *EW's own pruning* is safe: `StatisticsEvaluator` treats min > max as
  unknown and reads the row group.
- *Other readers are not.* DataFusion, Spark and other engines that trust the
  bounds skip these row groups and silently return none of their rows.
  Rewrite affected files with a current build.

**`ARROW:schema` is not fully restored on read.** EW writes the
`ARROW:schema` footer entry and restores the time zone from it, but:

- A `timestamp[s]` column reads back as `timestamp[ms]`, as PyArrow does.
- A fixed-size list reads back as an ordinary list (as DuckDB returns it);
  the width cannot be verified against the data, and PyArrow's attempt to
  restore it fails on files whose lists are not uniform.

---

## ORC

### Missing features

**Column-level encryption.** Not implemented for read or write; only the
generated protobuf definitions in
`src/EngineeredWood.Orc/Proto/orc_proto.proto` exist. See
[`encryption-design.md`](encryption-design.md).

**Public predicate-pushdown API.** Bloom-filter evaluation exists
internally, but `OrcReaderOptions` has no filter option comparable to
`ParquetReadOptions.Filter`. Row indexes are written on every stripe, but
the reader has no seek or row-group-skip API, so they are unused. Tracked as
Phase 14 in [`predicate-pushdown-design.md`](predicate-pushdown-design.md).

**VARCHAR / CHAR.** Arrow `StringType` always writes as ORC `String`, and
`Varchar`/`Char` read as `StringType`, so max length is never written or
surfaced.

**RLE v1 / DictionaryV1 on write.** `RleDecoderV1` exists for read, but the
`EncodingFamily` enum (`OrcWriterOptions.DefaultIntegerEncoding`,
`DefaultStringEncoding`, `ColumnEncodings`) offers only `V2` /
`DictionaryV2`, so files for V1-only readers (Hive 0.11) cannot be produced.

**Compression codecs.** `OrcCompression.ToCodec` maps `NONE`, `ZLIB`,
`SNAPPY`, `LZ4` and `ZSTD`. `LZO` and `Brotli` throw
`NotSupportedException`.

**ACID / transactional ORC.** Hive 3 ACID columns and base/delta files are
not implemented.

**ColumnarStripeStatistics (ORC v2 layout).** Only the v1 per-stripe
`StripeStatistics` is written and read.

**Missing footer field.** `Footer.Calendar` is never set (the spec
recommends `PROLEPTIC_GREGORIAN`), so Date/Timestamp interpretation is
ambiguous to conformant readers. Every stripe names `GMT` as its writer
time zone.

**Writer identification.** `OrcWriter` sets both `Footer.Writer` and
`PostScript.WriterVersion` to `6`. `WriterVersion = 6` is correct (non-Java
writers start their own sequence at 6). `Footer.Writer = 6` is not a
registered producer id (`orc_proto.proto` documents 0-5), so readers cannot
identify an EW file's producer. Because `writer_version` is interpreted
relative to the writer id, a reader that falls back to Java semantics reads
6 as "ORC-135 fixed" (UTC timestamp statistics); EW meets that, but any
other version-gated behaviour is a guess.

### Correctness / interop issues

**Files EngineeredWood wrote before #584 / #583 / #585.** Earlier writers
stored timestamps against the Unix epoch with their own nanosecond scale,
zigzag-encoded signed RLEv2 Patched Base runs, and (until #585) wrote struct
fields for null struct rows. EW still reads files with `software_version`
`"EngineeredWood.Orc 0.1"` (and `"0.2"` for the struct layout) as they were
written; other readers misread them. Rewrite them with the current writer.

**TIMESTAMP in a writer time zone on .NET Framework.** A non-instant
`Timestamp` column from a stripe whose writer time zone is not UTC (Hive and
Java writers record the JVM's zone) needs IANA zone rules. On .NET
Framework, reading one throws `NotSupportedException` naming the zone.

**Bloom filter v1 with `Bitset.Count == 1`.** `OrcBloomFilter` accepts a v1
bitset only when `Utf8Bitset` is present or `Bitset.Count > 1`, so a valid
single-word v1 bitset is rejected.

**Arrow types rejected on write.** `OrcWriter.cs` and
`ColumnWriters/ColumnWriter.cs` throw `NotSupportedException` for some
union and dictionary shapes. Primitives, struct/list/map, decimal, date and
timestamp are covered.

---

## Avro

### Missing features

**OCF codecs `bzip2` and `xz`.** Not in `AvroCodec`; such files cannot be
read or written.

**`big-decimal` logical type (Avro 1.12).** Not supported. A decimal with
precision > 38 is silently clamped to Decimal128 by `DecimalBytesBuilder`.

**Record / enum / fixed aliases in schema resolution.** Parsed, but
`SchemaResolver` consults only field aliases, so a writer record whose name
matches a reader alias is not matched.

**Field `order` attribute.** Not parsed or written, so it is lost on round
trip.

**Union schema evolution beyond nullable.** `SchemaResolver` only unwraps
2-branch nullable unions; the spec's general branch-matching rules are not
implemented.

**Complex-type default values.** `DefaultValueApplicator` substitutes `null`
for a missing reader field whose default is an `array`/`map`/`record`/
`fixed`. Primitive, enum and logical-typed `fixed` (decimal) defaults are
honoured.

**Schema registry integration.** `SchemaStore` is a local ID-to-schema map.
SOE, Confluent and Apicurio framing is supported, but fetching from a live
registry is the caller's job.

**Avro IDL / Protocol / RPC.** Not implemented, and not in scope.

### Correctness / interop issues

**`lz4` codec is non-standard.** LZ4 is not in the OCF spec. `AvroCodec.Lz4`
writes a 4-byte LE size prefix plus LZ4 block; spec-compliant tools cannot
read such files.

**Recursive schemas are depth-limited.** `ArrowSchemaConverter`,
`RecordBatchAssembler` and `SchemaResolver` stop at depth 64, so genuinely
cyclic data throws on Arrow conversion.

**Schema round-trip drops attributes.** `AvroSchemaWriter` writes no
`aliases` and no `doc`, so parse-then-write loses them.

**Arrow-Avro type mapping gaps.** `Schema/ArrowSchemaConverter.cs` and
`Data/RecordBatchEncoder.cs` throw `NotSupportedException` for some unusual
Arrow shapes.

---

## Delta Lake

### Missing features

**Unsupported table features.** These are absent from
`SupportedReaderFeatures` / `SupportedWriterFeatures` in
`ProtocolVersions.cs`, so tables requiring them are refused:

| Feature | Role | Impact |
|---|---|---|
| `allowColumnDefaults` / `columnDefaults` | Writer | Column defaults on write not supported. |
| `collations` | Writer | String collations not supported. |
| `catalogOwned` / `catalogOwned-preview` | Reader-Writer | Catalog-owned tables not supported. |
| `coordinatedCommits` / `managedCommits` | Writer | No commit-coordinator client; commits are create-if-absent log writes only. |
| `checkpointProtection` | Reader-Writer | Not honoured. |

**CHECK constraints, invariants and generated columns are enforced only
where EW sees the rows.** `appendOnly`, `invariants`, `checkConstraints`,
`generatedColumns` and `changeDataFeed` are supported writer features;
listing them in a protocol imposes nothing. When a table actively uses
`delta.constraints.*`, `delta.invariants` or `delta.generationExpression`,
the paths that build or receive the rows (`WriteAsync`, create-with-data,
`UpdateAsync`, `UpdateRowsAsync`, `MergeAsync`, `OverwriteWhereAsync`, and
their transaction forms) evaluate them and refuse a violating commit; DELETE
writes no new values and is not refused. `CommitDataFilesAsync` and
`DeltaTransaction.StageDataFiles` / `StageDataFilesAsync` take finished
files, so they refuse such a table unless the caller passes
`constraintsEnforcedByCaller: true`, an assertion nothing verifies.
`SupportsExternalDataFileCommit` reports false for such a table.
`delta.appendOnly=true` blocks non-append data changes. See
[Expressions](#expressions) for evaluator limits.

**Liquid clustering is interop-only.** `clustering` is supported: the
`delta.clustering` domain survives commits and checkpoints,
`add.clusteringProvider` round-trips, and `CreateAsync(clusteringColumns:)`
/ `SetClusteringColumnsAsync` declare the layout (stored as physical column
names, as OSS Delta requires). But EW writes no clustered layout (no
Hilbert ordering, no provider tagging); rows stay where they land until a
clustering engine reorganizes them.

**VOID columns are read-only.** A `void` column (Spark's `NullType`; PROTOCOL.md,
"Void Type") reads as an all-null Arrow `NullType` column at any depth, whatever
a file stores under its name, as in Delta Kernel 4.5 (#1195). No table feature
gates the type, so nothing in the protocol warns a client that lacks it.
Creating such a table, changing its metadata and deleting by deletion vector
work; anything that writes or commits a data or change file (append, UPDATE,
MERGE, copy-on-write DELETE, compaction) is refused with
`DELTA_VOID_TYPE_DATA_WRITE_NOT_SUPPORTED`, as in Kernel. That is stricter than
the protocol, which has writers leave the column out of the file, as delta-spark
does, and requires a refusal only for `void` inside an array or map, a struct
of nothing but `void`, and a table of nothing but `void` (#1289). With a change
data feed, a delete writes no change file either and readers infer its rows, so
it cannot share a transaction with change files.
Drop the column or give it another type to write. A `void` partition column is
refused, as in Spark, and a map with `void` keys cannot be read if it has
entries. Data files a host commits as raw actions (`StageActions`, or
`extraActions` of `CommitDataFilesAsync`) are not checked, nor are change files
in `StageActions`.

**Variant shredding and variant pruning.** `variantShredding` and
`variantShredding-preview` are supported (#671); `delta.enableVariantShredding
= true` at creation declares `variantShredding` (delta-spark 4.3.1 declares
the preview name instead). Shredded writes (`ParquetWriteOptions.ShredVariants`
/ `VariantShredSchemas`) to any other table with a top-level variant column
are refused with `DELTA_SHREDDING_TABLE_PROPERTY_DISABLED`. Checkpoints are
never shredded. EW derives per-path variant bounds from the footers it
writes, as delta-spark 4.3 does, and prunes files (#677) and, inside the
Parquet reader, row groups and pages (#682) on `variant_get`,
`try_variant_get` and `v:a::int` predicates. An equality or `IN` on a path
also asks the shredded leaf's dictionary or Bloom filter (#772), in a row
group whose residual is null throughout. delta-spark 4.3.1 and DuckDB do not
prune on these bounds. Gaps:

- *A FIXED_LEN_BYTE_ARRAY decimal leaf is probed but untested on a real
  file.* EW cannot write one with values: the Arrow shredder fails on a
  `Decimal16` value
  ([apache/arrow-dotnet#498](https://github.com/apache/arrow-dotnet/issues/498)),
  and takes the column's scale from its values, so a leaf with none is
  written as `DECIMAL(38,0)` whatever the shredding schema declared. The
  probe's bytes are checked against the statistics decoder instead.
- *Row-level `variant_get` (#681) refuses some casts.* DML predicates and
  CHECK constraints on a variant path are evaluated row by row, but an
  object or array cast to `string`, a `timestamp_ntz` or nested target, and
  a TIME or nanosecond-timestamp value are refused. A generated column on a
  variant path is refused (`DELTA_UNSUPPORTED_EXPRESSION_GENERATED_COLUMN`,
  or `DELTA_UNSUPPORTED_DATA_TYPE_IN_GENERATED_COLUMN` for a VARIANT column)
  at the first write, not when declared. A failed cast while checking a
  constraint reports `DELTA_UNEVALUABLE_TABLE_EXPRESSION` wrapping
  `INVALID_VARIANT_CAST`, where Spark reports `TASK_WRITE_FAILED`.
- *Floats prune one way at file level.* Delta keeps no NaN count, so a
  variant float bound skips a file for `<` and `=` but not `>`.
- *delta-spark writes no variant bounds by default.* It needs
  `spark.databricks.delta.variantShredding.parseFooterForStats=true` and
  `spark.databricks.delta.stats.limitPerVariant` above 0. EW has no path cap.
- *Only top-level variant columns are bounded.* A host `IDataFileWriter`'s
  file is bounded from its footer read back after the write (one extra
  footer read per file); a footer that cannot be read fails the write.
  Files committed through `CommitDataFilesAsync` or `StageDataFiles*` get
  only `nullCount` unless the host supplies bounds, and with
  `EmitVariantLogicalType=false` a host's file stays unbounded.
- *Host files are not inspected.* `CommitDataFilesAsync`,
  `StageDataFiles*` and an `IDataFileWriter` that ignores the Parquet
  options can commit a shredded file to a table that does not enable
  shredding; that is the host's obligation. DuckDB shreds by default.
- *Turning it on later.* `AlterTablePropertiesAsync` sets it on an existing
  table and declares the feature (#1147).

**Row tracking: rewrite of a table without materialized column names.**
`RejectRowTrackingWrite` refuses a copy-on-write rewrite (UPDATE, OVERWRITE,
DELETE, compaction) of a row-tracking table that does not declare its
materialized column-name properties, since EW cannot then preserve row ids.
EW never creates such a table; appending to and reading one is allowed.

**Multi-part V1 checkpoints on write.** Read is supported; `CheckpointWriter`
always writes a single `.checkpoint.parquet`.

**delta-rs cannot materialize rows from a `v2Checkpoint` table.** Not an EW
gap. deltalake 1.6.2 reconstructs such a table (`version()`,
`file_uris()`, `get_add_actions()` work from the checkpoint alone), but
`to_pyarrow_dataset` / `to_pandas` refuse it (deltalake's Python
`SUPPORTED_READER_FEATURES` is `{timestampNtz, variantType,
variantType-preview}`), and the DataFusion `QueryBuilder` fails with
"Unsupported table features required: [V2Checkpoint]". Pinned by
`DeltaRsInteropTests.EwWrittenV2Checkpoint_DeltaRsRebuildsStateFromTheCheckpointAlone`.

**delta-kernel-rs refuses to write V1 checkpoints on a `v2Checkpoint`
table**, which PROTOCOL.md allows. EW's default
(`CheckpointFormat.Automatic`) follows the spec and delta-spark: a classic V1
checkpoint unless `delta.checkpointPolicy=v2`. Kernel reads that fine.
`CheckpointFormat.V2WhenSupported` adopts kernel's rule; it is opt-in
because it disagrees with delta-spark and overrides an explicit
`delta.checkpointPolicy=classic`.

**`_last_checkpoint` `checksum` is not written.** A wrong checksum is worse
than none (a validating reader would reject a good hint), so it is omitted.
delta-spark writes it.

**Version-checksum optional fields.** EW writes `_delta_log/<version>.crc`
after every commit (`DeltaTableOptions.WriteVersionChecksums`, default true)
with the required fields plus `inCommitTimestampOpt`, `setTransactions` and
`domainMetadata`. Omitted, as delta-kernel-rs omits them: `txnId`,
`allFiles`, `numDeletedRecordsOpt`, `numDeletionVectorsOpt`,
`deletedRecordCountsHistogramOpt`. `fileSizeHistogram` is omitted too:
delta-spark writes it as `histogramOpt`, and kernel rejects a file carrying
both names.

**Version checksums are not read by default.** Snapshots are built by
replaying the log; `VersionChecksumValidator` compares a snapshot against
its `.crc` on request and returns (does not throw) the disagreements. The
one shortcut, `DeltaTableOptions.ChangeFeedSchemaFromVersionChecksum`
(default false), takes a change feed's end-version schema under column
mapping from that version's checksum; an absent or unusable checksum falls
back to replay, but a wrong one can rename or drop columns in the feed.

**`_last_checkpoint` parsing is partial.** `CheckpointReader` reads
`version`, `size`, `parts`, `sizeInBytes`, `numOfAddFiles` and
`v2Checkpoint.path`; `checkpointSchema`, `checksum`,
`v2Checkpoint.nonFileActions` and `v2Checkpoint.sidecarFiles` are ignored.
That costs performance (the checkpoint is always opened), not correctness.

**Absolute-path deletion vectors (storage type `p`).**
`DeletionVectorWriter` writes only inline (`i`) and UUID-relative (`u`)
vectors. Each delete writes a new DV file; vectors are not packed into
shared files.

**Table properties.** Audited 2026-10-05 against delta-spark 4.4.0 (every
key `DeltaConfigs` defines, plus `delta.constraints.*`, `delta.feature.*`,
the row-tracking column names and the symlink-manifest flag). To repeat it,
run `javap` over `DeltaConfigsBase` and collect the first argument of each
`buildConfig` call.

*Honoured:* `delta.appendOnly`; `delta.checkpointInterval` (wins unless
`DeltaTableOptions.CheckpointInterval` <= 0); `delta.checkpointPolicy`;
`delta.checkpoint.writeStatsAsJson` / `writeStatsAsStruct`;
`delta.columnMapping.mode` / `maxColumnId`; `delta.constraints.*`;
`delta.deletedFileRetentionDuration`; `delta.enableChangeDataFeed`;
`delta.enableDeletionVectors`; `delta.enableExpiredLogCleanup` and
`delta.logRetentionDuration` (by modification time, or by in-commit
timestamps where the file system cannot date files, #115; otherwise nothing
is deleted); `delta.enableIcebergCompatV1` / `V2` / `V3` (below);
`delta.enableInCommitTimestamps` and its enablement version/timestamp
(#598); `delta.enableRowTracking` and its column names;
`delta.enableTypeWidening`; `delta.isolationLevel` (#472);
`delta.dataSkippingStatsColumns`; `delta.dataSkippingNumIndexedCols`;
`delta.dataSkippingStringPrefixLength`. Two differences from Spark:

- An absent `delta.isolationLevel` reads as `WriteSerializable`
  (Databricks' default). OSS delta-spark uses `Serializable`, so on a table
  neither engine configured, EW lets a DML commit past a concurrent blind
  append that OSS Spark would abort. This is deliberate: `Serializable` would
  also turn off EW's row-level concurrency by default. Set
  `delta.isolationLevel=Serializable` for Spark's behaviour.
- String prefix bounds differ: EW counts UTF-16 code units where Spark counts
  code points, and bumps the last kept character of a max where Spark
  appends U+007F or U+10FFFF. Both are valid bounds.

*Refused unless a converter is registered or the caller opts in:*
`delta.universalFormat.enabledFormats` (UniForm). The Iceberg converter is
`IcebergUniversalFormatConverter` in `EngineeredWood.DeltaLake.UniForm.Iceberg`
(#1128; user guide: [delta-uniform-iceberg.md](delta-uniform-iceberg.md)); there is no Hudi converter
([#490](https://github.com/clast-project/engineered-wood/issues/490)).
A host can register an `IUniversalFormatConverter` per format in
`DeltaTableOptions.UniversalFormatConverters`; it runs after each commit, and
its failures go to `OnPostCommitMaintenanceFailure` without failing the
write. Every commit to (or creation or REPLACE of) a table enabling a format
with no registered converter is refused with
`DELTA_UNIVERSAL_FORMAT_NOT_MAINTAINED`. Reads, checkpoints and VACUUM are
unaffected. `DeltaTableOptions.AllowWritesWithoutUniversalFormatConversion`
allows the writes. Creating an IcebergCompat table sets
`delta.universalFormat.iceberg.atomicConversion.supported=true` unless the
caller sets it, as delta-spark does; nothing reads it.

*UniForm for Iceberg* (#1128) writes the Iceberg metadata under
`<table>/metadata/` in the Hadoop layout (`vN.metadata.json` +
`version-hint.text`), after each commit, for IcebergCompatV1, V2 and V3 tables.
pyiceberg, DuckDB and iceberg-go read the tables it writes on every commit,
and Spark (Iceberg Java, by path) nightly
(`Interop/UniFormReaderInteropTests`). Its metrics are compared, field id by
field id, with delta-spark 4.4.1's on a committed corpus of tables delta-spark
wrote (`Corpus/DeltaSparkMetricsCorpusTests`), and both converters' tables
are read against the rows delta-spark reads, row lineage included
(`Corpus/DeltaSparkCorpusRowsTests`); a second corpus comes from delta-spark
4.3.1, which writes each file's record count and no column metrics at all
(no null counts, no bounds; MEASURED, cause unexamined). It differs from
delta-spark 4.4.1 in these ways:

- A conversion replays each Delta commit since the last one as its own
  Iceberg snapshot (#1129), classified as delta-spark 4.4.1 classifies it
  (append, delete, overwrite, replace, or none), with two differences: a
  commit that adds files and mixes `dataChange` values is an overwrite, or
  an append if it removes none (delta-spark fails it, "Unsupported
  combination of actions for incremental conversion", and as it converts
  before committing, the Delta commit is never written; a commit that only
  removes files is a delete in both, whatever its flags), and a file added again where
  Iceberg lists it (COMPUTE STATS, a re-add with new statistics) is a
  `replace` that gives it fresh metrics (delta-spark adds no snapshot). The
  catch-up is one Iceberg commit, as delta-spark's one transaction.
- The replay starts from the Delta table at the last converted version, as
  delta-spark's does: its schema and partitioning are put back first, in
  case another Iceberg writer changed them.
- It converts in ONE snapshot instead, by diffing the files, when more than
  `IcebergConversionOptions.MaxPendingCommits` (100, delta-spark's default)
  commits are pending, the table was never converted, UniForm or
  IcebergCompat was off at a commit in between, or the Iceberg table does
  not list the files Delta listed at the last converted version or lists a
  delete file (another writer changed it; a conversion in one snapshot
  removes such delete files). Where a commit file to replay, or the Delta table at
  the last converted version, is gone (log cleanup), it does too;
  delta-spark fails the conversion there instead. EW also uses one snapshot when replaying a
  commit fails but the table as it is now converts (#1280): a refused column
  added, then dropped, or a file VACUUM has deleted since. A REPLACE is replayed as an
  overwrite. `OnConverted` reports which and why. A file re-added with new
  statistics keeps its old metrics through a conversion in one snapshot.
- Snapshot ids are random, as delta-spark's are (4.5.0 removed the
  version-derived generator it never called; #1204), and sequence numbers are
  the Delta versions, unless another Iceberg writer used one up. delta-spark
  numbers its snapshots one after another, skipping the commits that add
  none.
- Metrics: EW writes BIGINT bounds (delta-spark writes none), raises a
  timestamp maximum by 999µs (Delta's statistics truncate to the
  millisecond), drops NaN bounds (delta-spark writes NaN as a maximum) and
  widens a zero bound to cover both zeros (a lower +0 becomes -0, an upper -0
  becomes +0). delta-spark also writes a null count under a top-level list's
  or map's own field id, from Delta's statistics; EW writes none there, as
  Iceberg Java's writers count only primitive fields. Every other metric is
  byte for byte delta-spark's.
- A file whose log records no row count gets it from the Parquet footer.
  delta-spark cannot convert such a file at all: it refuses to commit one to
  an IcebergCompat table, and enabling UniForm over a table that has one
  fails ("Record count is required", from Iceberg's `DataFiles` builder).
- The name mapping (`schema.name-mapping.default`, which a reader uses for a
  file without Parquet field ids) maps each field from its physical name as
  well as its logical name: Delta files name their columns physically, so a
  file written before column mapping was enabled reads correctly after a
  rename. delta-spark maps logical names only. A logical name that is another
  field's physical name is left out.
- A REPLACE gives a path-based Delta table a new id (in delta-spark too); the
  Iceberg table keeps its `table-uuid` and history, as Iceberg's own REPLACE
  does, so after one the two ids differ. An Iceberg table at the location
  that no conversion wrote (no `delta-version`) is reported and left alone.
- Renaming a partition column and then giving its old name to another column
  stops the conversion, with a clear error: Iceberg checks the name of every
  partition field, in old specs too, against the current schema, and a spec
  cannot change once written. delta-spark names its partition fields the same
  way, and its Iceberg library refuses the same schema.
- Data files are named under the table location as the caller spelled it
  when registering the converter. Iceberg removes a file by its path's
  text, so another converter that commits on top of EW's metadata must spell
  it the same way: delta-spark names local files `file:/C:/x` or
  `file:/tmp/x` (Hadoop) and S3 files `s3a://`, and given EW's metadata under
  `file:///C:/x`, its DELETE removed nothing and the rewritten file was
  listed twice (MEASURED with delta-spark 4.3.1, #1131). Readers are not
  affected.
- Snapshots expire as delta-spark expires them (#1131): in the commit that
  converts an OPTIMIZE, those older than `history.expire.max-snapshot-age-ms`
  beyond the last `history.expire.min-snapshots-to-keep`, and of the files no
  kept snapshot reaches only those under `metadata/` are deleted (none when
  `write.metadata.path` moves the metadata), after the commit lands. That
  includes the Puffin files deletion vectors were copied into and expired
  snapshots' statistics files; data files are Delta's, for VACUUM. `history.expire.max-snapshot-age-ms` is the shorter of
  `delta.logRetentionDuration` and `delta.deletedFileRetentionDuration` where
  the table sets them (zero included, as VACUUM takes it) and that is under
  5 days, and an Iceberg value longer than the shorter of the two (defaults
  30 days and 7) is refused, as delta-spark's `RetentionPeriodComputer`
  does. A value Delta no longer gives is removed from Iceberg (#1147), but
  one Iceberg still holds that the retention does not allow (set on the
  Iceberg table directly, by another converter, or left by a conversion
  that could not read the Delta version it last converted) is capped at
  that retention when snapshots expire rather than refused (delta-spark
  would trust it). Old `metadata.json` files are
  kept. `OnConverted` reports `SnapshotsExpired`.
- `delta-timestamp` is the in-commit timestamp, or the `commitInfo`
  timestamp. delta-spark converts before it commits, and without an
  in-commit timestamp it writes `-1`.
- An IcebergCompat table's data files are written with PLAIN booleans,
  whatever `ParquetWriteOptions.BooleanEncoding` says: Iceberg Java's
  vectorized Parquet reader (Spark's default for Iceberg) refuses RLE
  booleans, so Spark could not read a UniForm table with a boolean column.
- Column defaults are not converted, not even to a format-version 3 table.
- A `variant` column converts under IcebergCompatV3 (#1269), with the
  per-path bounds Delta's statistics hold. A file without them gets none: the
  conversion does not read its footer. pyiceberg 0.12 has no `variant` type
  and refuses such a table.
- `delta.universalformat.config.iceberg.<key>` is copied to Iceberg as
  `<key>`, and removed from Iceberg once Delta no longer sets it, as
  delta-spark removes it (#1147). So is the
  `history.expire.max-snapshot-age-ms` a Delta retention set, as
  delta-spark 4.3.1 removes it too (measured,
  `UniFormDeltaSparkInteropTests`). Like delta-spark, a
  conversion only knows what to remove from the Delta version it last
  converted: when the log no longer has that version, nothing is removed.
  Properties set on the Iceberg table directly are left alone.
- IcebergCompatV3 (#1130): the Iceberg table's `next-row-id` is past Delta's
  high-water mark, but not always exactly one past it, as delta-spark makes
  it: Iceberg's own counter also moves past the ids of each manifest it
  writes, and a file listed again keeps its Delta row ids. Readers see the
  same `_row_id` either way. Deletion vectors are copied into Puffin files
  under `metadata/` (delta-spark lists the Delta `.bin` in place, which
  pyiceberg refuses, and refuses inline vectors). Two delta-spark 4.4.1 bugs
  this conversion does not share: after a CREATE TABLE AS SELECT with data
  at version 0, every later conversion fails ("Invalid minimum data sequence
  number: -1"), and OPTIMIZE on a V3 table fails ("Invalid snapshot with
  sequence number 6 greater than last sequence number 5").

*Column mapping under IcebergCompat* (#757): `CreateAsync` /
`CreateOrReplaceAsync` turn on `name` mode when an IcebergCompat property is
set and the mode is left out, as delta-spark does; explicit `none` is refused
with `DELTA_ICEBERG_COMPAT_VIOLATION`. Turning IcebergCompat on for an
existing unmapped table is refused, as Spark refuses it.

*`delta.enableIcebergCompatV3`* (#745) follows delta-spark 4.4's checks,
including Iceberg's reserved row-lineage field ids on materialized
row-tracking columns. Every IcebergCompat version stores partition values
in data files, on appends, compaction and DML rewrites (#756). Gaps:

- A V3 table created by delta-spark 4.3.1 lacks `delta.enableRowTracking`,
  and EW refuses to write it (delta-spark 4.4 adds the property on its next
  commit; EW does not change properties on a write).
- delta-spark 4.4 refuses V3 writes unless
  `spark.databricks.delta.uniform.iceberg.v3.enabled` is set; EW has no such
  switch.
- V3's geospatial types are not modelled.

*`delta.enableIcebergCompatV1` / `V2`* (#1276) make delta-spark's checks: one
version at a time, column mapping, types (V1 refuses arrays, maps and `void`;
V2 has an allow-list, without `variant`), no deletion vectors, no change to a
partitioned table's partition columns, and no type change Iceberg cannot
follow. As in delta-spark they run on every commit, so a table that already
breaks one refuses every commit but the one that fixes it: a V2 table with a
`variant` column can drop the column or turn V2 off. V1 lets `variant`
through, as delta-spark's does, though no conversion supports it. A decimal
partition column is allowed under V2 and V3, as in delta-spark 4.5.0; 4.4.1
and earlier refused it (#1198). One difference: V1 and V2 let a partition
column be renamed. delta-spark refuses that, because it compares the partition
columns by name; the protocol blocks only replacing the table with other ones.

*`delta.feature.<name>`* (#601) and *`delta.minReaderVersion` /
`delta.minWriterVersion`* (#639) are consumed at `CreateAsync` /
`CreateOrReplaceAsync`, not stored, as in Spark 4.0.0. A version floor
becomes the smallest legacy protocol implying exactly the requested
features, so it can be lower than asked (writer 7 alone is `(1, 1)`). One
difference: Spark refuses a REPLACE that brings a legacy writer floor to a
reader-3 table (`DELTA_READ_FEATURE_PROTOCOL_REQUIRES_WRITE`); EW merges it.
A caller-supplied `metaData` action introducing any of these keys is
refused; use a `protocol` action.

*Not read, with consequences for a table EW writes to:*

| Property | What EW does instead |
|---|---|
| `delta.compatibility.symlinkFormatManifest.enabled` | Symlink manifests are not regenerated. |
| `delta.setTransactionRetentionDuration` | Expired `txn` identifiers are never dropped from checkpoints. |
| `delta.rowTrackingSuspended` | Not read; Spark's writer expectations while suspended are unverified. |
| `delta.enableChangeDataCapture` | Not read; how Spark uses it is unverified. |
| `delta.randomizeFilePrefixes`, `delta.randomPrefixLength` | Data files get no random prefixes. |
| `delta.checkpointRetentionDuration` | Not read; log cleanup uses `delta.logRetentionDuration`. |

*Moot, because EW refuses the table's feature:*
`delta.coordinatedCommits.*-preview`, `delta.redirectReaderWriter-preview`,
`delta.redirectWriterOnly-preview`,
`delta.enableMaterializePartitionColumnsFeature` /
`delta.writePartitionColumnsToParquet`,
`delta.requireCheckpointProtectionBeforeVersion`.

*Not relevant to EW:* `delta.autoOptimize*`, `delta.castIcebergTimeType`,
`delta.ignoreIcebergBucketPartition`, `delta.ignoreProtocolDefaults`,
`delta.sampleRetentionDuration`,
`delta.dropFeatureTruncateHistory.retentionDuration`,
`delta.enableFullRetentionRollback` (EW has no DROP FEATURE),
`delta.parquet.format.version`, `delta.lastCommitTimestamp`,
`delta.lastUpdateVersion`.

**Second and nanosecond timestamps are refused, not converted.** Delta
writes (`SchemaConverter`, and the batch checks in
`ComputeWriteActionsAsync` / `WriteDataFilesAsync`) refuse
`TimeUnit.Nanosecond` (Delta is microsecond precision) and
`TimeUnit.Second`. Cast to `TimeUnit.Microsecond` first. Both could be
converted; that needs a value-converting pass and is deferred. The Parquet
writer itself accepts all four units.

**Stats collection: `tightBounds`.** EW sets `tightBounds=false` only when a
deletion vector is attached; fresh files leave it off (read as `true`).
`nullCount` is not rewritten for wide bounds, which is correct because EW
counts physical rows. EW does not answer `MIN`/`MAX`/`COUNT` from
statistics, so the flag matters only to other engines.

**`stats_parsed`.** `StatsParsedBuilder` writes typed per-file bounds as
`add.stats_parsed`, matching delta-spark 4.1.0's layout (it is not in
PROTOCOL.md). Boolean, binary, array and map columns have no
`minValues`/`maxValues` there, only `nullCount`. A bound that does not fit
the column's type is written as null. delta-spark 4.0.0 neither reads nor
writes the field; 4.1.0 writes it by default but reads it only when `stats`
is absent; delta-rs 1.6.2 writes JSON stats only. EW reads it for pruning
(`DeltaTableOptions.PreferTypedCheckpointStats`, default true, decides only
when both copies exist) and falls back to JSON for columns it does not bound.
Code that reads row counts or rewrites stats must use
`AddFile.GetNumRecords()` / `AddFile.GetStatsJson()`, not `Stats`: a
struct-only checkpoint has no JSON string.

**CommitInfo.** EW writes `timestamp`, `operation`, `inCommitTimestamp`,
`engineInfo`, `operationParameters`, `isBlindAppend` (when the caller says),
`txnId`, `userMetadata`, and caller `CommitProperties` keys (#564), which may
not be any field of Spark's `CommitInfo`. `operationMetrics` (Spark's names,
as strings) is written by DELETE, UPDATE, MERGE (#577) and VACUUM, not by
WRITE, OPTIMIZE or metadata commits, and never Spark's timing metrics.
`operationParameters` carries the condition of a DELETE, UPDATE, MERGE or
replaceWhere (#591) as Spark SQL from `SparkSqlRenderer` (`(id = 2L)`), not
Spark's own Catalyst debug text for DML. A transaction records metrics and
parameters only when everything it staged is one kind of DELETE, UPDATE or
MERGE. A delegate condition, a row selection, or a condition with no Spark
SQL form records no parameters. Never written: `readVersion`,
`isolationLevel`, `userId`, `userName`, `clusterId`, `notebook`.

**Property changes on an existing table (#1147).**
`AlterTablePropertiesAsync` sets and unsets properties in one commit, as
`ALTER TABLE ... SET` / `UNSET TBLPROPERTIES`, and declares the features
they enable, checked against delta-spark 4.4.1 by
`AlterTablePropertiesInteropTests`. Where delta-spark does more:

- *No row-id backfill.* Row tracking (or its feature) is refused on a table
  with data files that carry no `baseRowId`; Spark re-commits those files
  first. A table that supported row tracking from its creation can turn it
  on, and so can an empty one. IcebergCompatV3 needs row tracking, so it is
  refused on the same tables.
- *No column-mapping removal.* Unsetting `delta.columnMapping.mode`, or
  setting it to `none`, is refused; Spark rewrites every data file to do it.
  `none` to `name` works, as in Spark (physical names are the column names).
- *Old files are not checked for IcebergCompat.* Turning V1 or V2 on refuses
  a table whose files still carry deletion vectors, but files written before
  IcebergCompat may lack the partition columns it materializes. Spark's ALTER
  does not check them either (its `REORG ... UPGRADE UNIFORM` rewrites them);
  the Iceberg spec has a reader take an identity partition's value from the
  manifest when the file lacks the column.
- *A concurrent append always loses to a property change.* Spark lets an
  append rebase past a change limited to an allowlist (deletion vectors,
  `checkpointPolicy`, in-commit timestamps, row tracking, column mapping);
  here it fails with `DELTA_METADATA_CHANGED` and must be retried.
- *Unknown `delta.` keys are kept.* Spark refuses them
  (`DELTA_UNKNOWN_CONFIGURATION`); EW stores them, as `CreateAsync` does.
- *Two spellings of one key are refused.* Here and in `CreateAsync`, where
  known configs are also stored in Spark's spelling (#1149), keys like
  `delta.appendOnly` and `DELTA.APPENDONLY` in one call are an
  `ArgumentException`. Spark accepts them and keeps one value, but which one
  depends on its version. Both paths also refuse two IcebergCompat versions
  at once, and a `delta.logRetentionDuration` shorter than
  `delta.deletedFileRetentionDuration`, as delta-spark 4.3 and later do.
  delta-spark 4.0 accepts that second one at creation.
- *`delta.columnMapping.mode` is stored lower-case.* Spark reads the value
  without regard to case and stores it as given (`NAME`).
- *History.* A call that both sets and unsets is recorded as `SET
  TBLPROPERTIES` with the unset keys under `unsetProperties`, a shape Spark
  never writes. `ifExists` is recorded as a string.

**High-level DML limits.** `DeleteAsync`, `UpdateAsync`, `DeleteRowsAsync`,
`UpdateRowsAsync`, `MergeAsync` (#563) and `RestoreAsync` (#567) exist, and
on a DV table UPDATE and MERGE mask rows with deletion vectors as Spark does
(#704, #574). `UpdateRowsAsync` always copy-on-writes. Limits:

- *MERGE* takes key-equality conditions only, not an arbitrary ON
  condition. An assignment names a top-level column, not a nested field. A
  `timestamp_ntz`, struct, array or map column takes only a value already of
  its type (the expression library cannot cast to those), and a column
  copied from the source (`*`, a column list) must already have the table's
  type, where Spark casts it. A source column differing from a table column
  only in case is refused (Spark matches it). Key-range file pruning (#578)
  covers `byte`, `short`, `integer`, `long`, `date`, `timestamp`,
  `timestamp_ntz`, `decimal` and `string` keys, not `float`, `double`,
  `boolean` or `binary`. `MergeOptions.MergeSchema` (#604) shares the
  `mergeSchema` limits below.
- *RESTORE* also refuses a missing deletion-vector file (Spark does not),
  resolves a timestamp by `commitInfo.timestamp` where Spark uses the commit
  file's modification time (they agree unless the log was copied), and
  cannot downgrade the protocol.
- *Missing:* CLONE (shallow/deep), and an incremental read by version range
  outside the Change Data Feed.

**Schema evolution API: partial.** Top-level and nested ADD / RENAME / DROP,
`SetSchemaAsync`, and `WriteAsync(..., mergeSchema: true)` (#568, #603)
exist. `mergeSchema` refuses a name differing from a column only in case
(Spark would write into the existing column), does not widen integer to
double or decimal, widens no partition column or column a CHECK constraint
or generation expression reads, and never casts a narrower batch type up to
the table's. Missing: column reorder and nullability changes. Column
mapping mode is fixed at `CreateAsync`.

**Vacuum does not collect expired change-data-feed files.** `_change_data/`
is excluded from the sweep because `cdc` files are not in the snapshot's
active files and the snapshot does not track `cdc` actions. This
under-deletes; it cannot lose data. Spark and delta-rs do sweep it; see
[`vacuum-hidden-directories.md`](vacuum-hidden-directories.md).

**Absolute file paths (shallow clones) and vacuum.** An `add`, `remove` or
`cdc` path may be an absolute URI, and a `storageType: "p"` deletion vector
always is. Vacuum places each against the table's own location: one inside
the table is kept like a relative one, and one outside is never deleted or
reported (the sweep lists only the table, and a file a clone stopped using
may still be its source's). When the table's file system does not say where
it is rooted (`ILocatedFileSystem`; every built-in backend does, a custom
wrapper may not), an absolute path cannot be placed, and vacuum throws
`NotSupportedException` rather than guess. delta-spark differs in one case:
an absolute path on another file system (another bucket) fails its VACUUM
with `DELTA_FAIL_RELATIVIZE_PATH` unless
`spark.databricks.delta.vacuum.relativize.ignoreError` is set; EW compares
locations instead and needs no such switch. EW never writes `p` vectors or
absolute paths.

**A rooted file path without a scheme is refused.** `/data/x.parquet` or
`C:/data/x.parquet` in an action fails with `DELTA_INVALID_FILE_PATH`.
delta-spark opens such a path on its default file system, delta-kernel-rs
under the table root's bucket, so no reading of it is portable.

### Correctness / interop issues

**Deletion vectors are opt-in; without them a DELETE rewrites.**
`CreateAsync(..., enableDeletionVectors: true)` sets
`delta.enableDeletionVectors` and declares the `deletionVectors` feature
(reader 3 / writer 7). Only then does a DELETE that matches part of a file
write a deletion vector; otherwise it rewrites the file (copy-on-write,
#562), as Spark and delta-rs do. `RowDeleteMode` on `DeleteAsync` /
`DeleteRowsAsync` / `StageRowDeletesAsync` chooses explicitly;
`DeletionVector` on a non-DV table refuses a partial-file delete with
`InvalidOperationException`. IcebergCompat V1/V2 tables cannot have DVs
(#756). DVs cannot be enabled on an existing table. delta-rs 1.6.2 refuses
to read DV tables (`DeltaProtocolError: ... not yet supported`); Spark 4.0
reads them.

**Binary partition values are unsupported.**
`PartitionUtils.GetStringValue` throws `NotSupportedException` for `binary`
(and nested) partition types; the spec defines a binary encoding.

**V2 sidecar paths.** `CheckpointReader` treats a sidecar path containing
`/` as table-relative as written, and a bare name as under
`_delta_log/_sidecars/`; other spellings (such as an absolute URI) are not
resolved.

**Non-ASCII partition paths: Spark and delta-rs disagree; EW follows
Spark.** Spark 4.0 leaves non-ASCII literal in both the directory and
`add.path`; delta-rs 1.6.2 percent-encodes it as UTF-8:

| value | Spark 4.0 / delta-spark 4.0.0 | delta-rs 1.6.2 |
| --- | --- | --- |
| directory | `region=café` | `region=caf%C3%A9` |
| `add.path` | `region=café` | `region=caf%25C3%25A9` |

EW is byte-identical to Spark at both layers (pinned by
`EwPartitionPaths_AreIdenticalToSparks`), including the characters Spark
does escape. A table written by both Spark (or EW) and delta-rs gets two
directories for one partition value. Reads are unaffected, since partition
values come from `add.partitionValues`.

**Column-mapping protocol shape differs from Spark's.** EW emits the legacy
`minReader=2` / `minWriter=5`; Spark emits `minReader=2`, `minWriter=7`,
`writerFeatures: [columnMapping, invariants, appendOnly]`. Both are
spec-legal and Spark reads EW's form. delta-rs reads neither (column mapping
is unimplemented there). Writer 5's implied `checkConstraints` /
`generatedColumns` / `changeDataFeed` impose obligations only on a table
that uses them, and EW enforces them (see above), so the difference is
cosmetic. Likewise, when another feature forces reader 3 / writer 7, EW
names every feature the legacy pair implied where Spark names only
`[appendOnly, columnMapping, invariants, ...]` (#605). Full v3/v7 would
only raise the reader bar; EW detects column mapping from
`delta.columnMapping.mode`, so it reads Spark's form.

---

## Iceberg

**Manifests.** The codec decodes every manifest and manifest list by field
id against the file's own writer schema, so it reads any writer's manifests,
v1 to v3 (#586). It checks itself against iceberg-go in both directions:
EW's reading of iceberg-go's manifests, and iceberg-go's reading of a
manifest EW rewrote. Remaining gaps:

- **Bounds.** Reading a manifest through a snapshot decodes each column's
  Appendix D bounds into `ColumnLowerBounds`/`ColumnUpperBounds` against
  the current schema, and scan planning prunes on them. A bound written
  before a type promotion is read by its length. A bound that can't be
  used safely (NaN, an unknown type, a field the schema no longer has) is
  left out, so the file is kept. The raw bytes stay in
  `LowerBounds`/`UpperBounds` and are written back unchanged.
- **UUID bounds (#1261).** Iceberg Java merges the UUID bounds of a file's
  row groups by the UUIDs' signed 64-bit halves, over Parquet statistics in
  unsigned byte order, so a bound can hold in neither order. A file's UUID
  bounds are therefore used only when the `iceberg-version` of the snapshot
  that added it names a library known to merge them as unsigned bytes:
  iceberg-go (every version that writes the key, 0.7.0 on) or EngineeredWood
  0.6.0 or later. (0.5.0 merged as Java does.) They stay unused for any other
  writer, for iceberg-rust, which writes no version, when that snapshot has
  expired, and for a cherry-picked file unless the snapshot it was picked
  from qualifies too. The version names the library that committed the file,
  not the one that computed its metrics, so an EW commit drops the UUID bounds
  of a new file that EW's data file writer did not write, a host-built
  `DataFile` for one.
  EW writes UUID bounds only when they hold in Java's order as well, or Java
  would skip files that match. A file whose UUIDs differ in their first bit,
  as random (version 4) ones do, therefore usually has none; time-ordered
  (version 7) ones do.
- **Partition summaries.** A commit writes the manifest-list `partitions`
  of a new manifest: whether any value is null or NaN, and the least and
  greatest value. A UUID field gets no summary, because implementations
  disagree on UUID order. Summaries are then left out for the whole
  manifest (`partitions = null`, which readers treat as unknown), never
  written with a bound missing. Foreign summaries are carried through
  unchanged. Scan planning prunes data manifests by them; a UUID summary
  written by another implementation bounds nothing.
- **Rewrites refuse what they can't keep.** A commit rewrites a manifest
  only if every field it holds is modelled. A manifest with a populated
  field this library doesn't know throws `NotSupportedException` instead
  of losing that field. The same goes for the manifest list a commit
  carries forward. The two deliberate exceptions are the ones the spec
  requires on a format upgrade: `block_size_in_bytes` isn't written past
  v1, and `distinct_counts` isn't written in v3.
- **Fixed partition values (apache/iceberg#17501).** Since 1.8, Iceberg Java writes a bare
  `fixed[N]` partition value (in practice an identity partition on a `fixed` column) with a
  length prefix that the manifest's own schema says it doesn't have, and it reads the value
  back the same way. EW reads both encodings: it decodes as the schema says, and falls back to
  Java's form only if that fails. It refuses to write a non-null bare `fixed` partition value,
  because either encoding would be misread by one group of readers. UUID and decimal values,
  also stored as `fixed`, aren't affected.
- **Row lineage follows Iceberg Java 1.12.** The snapshot producers
  (`AppendFiles`, `OverwriteFiles`, `RowDelta`) give every data manifest without
  a `first_row_id` a range when the manifest list is written. That includes a
  rewritten manifest, so its EXISTING rows use up row ids, as Java's do; each
  entry keeps the id it had, so `_row_id` doesn't change.
- **Format version and table properties follow Iceberg Java 1.12 (#1067).**
  - **Create.** `TableMetadata.Create` and both catalogs take the format version from the `format-version`
    property (default 2). They store none of Java's reserved properties (`format-version`, `uuid`,
    `snapshot-count`, `current-snapshot-*`, `current-schema`, `default-partition-spec`, `default-sort-order`), and
    they store `write.parquet.compression-codec=zstd` unless a codec is given, as Java's `newTableMetadata` does.
  - **Upgrades.** `PropertiesUpdate` follows Java's `UpdateProperties`: reserved properties are dropped, and setting
    `format-version` upgrades the table through `TableMetadata.UpgradeFormatVersion` (a lower version is refused;
    the same version changes nothing). The first commit after an upgrade to v3 gives row ids to the manifests it
    carries over, as Java's does. `Catalog/FormatVersionTests` checks all of this against
    `TestData/format-version/FormatVersionOracle.java`.
  - **Deviations from Java:**
    - **Only versions 1 to 3.** Java creates and upgrades to any version up to 4, including 0 and negative ones.
      EW refuses anything outside 1 to 3, as it does on read and write.
    - **ASCII digits only.** Java parses `format-version` with `Integer.parseInt`, which also takes non-ASCII digits.
    - **No metrics-config check.** Java's `UpdateProperties` also checks the `write.metadata.metrics.*`
      properties against the schema, and refuses a column the schema does not have. `PropertiesUpdate` stores
      them as given, and the data writer ignores a value it cannot parse, as Java's writers do.
- **Partition evolution follows Iceberg Java 1.12 (#1067).** `PartitionSpecUpdate` is a port of Java's
  `BaseUpdatePartitionSpec`, checked against `TestData/partition-evolution/PartitionEvolutionOracle.java`
  (`PartitionEvolutionTests`).
  - **Names.** A field added without a name gets Java's: the source column's (dotted) name for `identity`, else
    `col_bucket_N`, `col_trunc_W`, `col_year`/`_month`/`_day`/`_hour`.
  - **Removal.** From v2 a removed field leaves the spec. In v1 it becomes `void`, and a `void` field whose name a
    new field takes is renamed `name_<field id>`.
  - **Ids.** From v2, a field matching an earlier spec's source and transform (and name, if one is given) is that
    field again, with its id and old name. A spec matching one of the table's (source, transform and name per
    field, field ids aside) reuses that spec's id. An unpartitioned table's `last-partition-id` is 999, so the
    first partition field is 1000.
  - **Also:** `RenameField`, `RemoveField` by source and transform, `AddNonDefaultSpec`, and Java's refusals with
    its messages.
  - **Compatibility.** Every spec `PartitionSpecUpdate` applies goes through Java's `checkCompatibility`: each
    field's source must be in the schema (a `void` field's may be gone), primitive, and of a type the transform
    takes. `SchemaUpdate` refuses to drop a column the default spec partitions by; remove the partition field
    first, as in Java.
  - **The corpus.** Every Spark corpus table whose spec evolved replays to Spark's exact specs
    (`Corpus/SparkPartitionEvolutionReplayTests`). EW rebuilds each one and writes its rows under each spec, and
    Spark, pyiceberg, DuckDB and iceberg-go read them back (`Interop/IcebergPartitionEvolutionInteropTests`).
    The iceberg-go and iceberg-rust corpora have no evolved specs.
  - **Deviations from Java:**
    - **No case-insensitive mode.** Names match case-sensitively, Java's default.
    - **One recycled field among several.** When several earlier fields match, the latest spec's is recycled.
      Java picks one from a hash set.
    - **v1 metadata with only `schema` and `partition-spec`** (as older writers wrote it) loads as Java loads it:
      one schema and spec 0, field ids from 1000 where absent. Java also loads v1 metadata without a `table-uuid`;
      EW refuses it.
    - **Loading a spec that no longer fits.** Java refuses to load a table whose default spec partitions by a
      column the schema lacks. EW loads it, and refuses to update its spec or drop more columns.
  - **iceberg-go v0.8.0-rc0 cannot open a file under an escaped partition path.** EW, like Java, escapes a
    partition value in the path (a truncated binary's base64 `=` is `%3D`), and iceberg-go decodes it. It fails
    on Spark's own tables the same way. `IcebergPartitionEvolutionInteropTests` pins it.
- **Identifier fields survive schema changes (#1086).** `SchemaUpdate` keeps the table's identifier fields unless
  `SetIdentifierFields` replaces them. Until #1086, any schema change without that call wrote a schema with none,
  and a dropped identifier column was accepted. Checked against `TestData/identifier-fields/IdentifierFieldsOracle.java`
  (`IdentifierFieldsOracleTests`).
  - **Carried by id.** A rename or a promotion keeps an identifier field. Dropping one, or the struct that holds one,
    is refused with Java's message, unless the same update calls `SetIdentifierFields` without it.
  - **`SetIdentifierFields` follows Java's names.** Full names (`s.k` for a nested field) are resolved in the new
    schema. A later `RenameColumn` of a named field carries the name. A name is also checked against the table's
    schema, so dropping `id`, re-adding a column called `id` and naming it in one update is refused, as in Java.
    A name two fields share (a top-level column named `s.k` beside struct `s`'s field `k`, which EW allows, #771)
    is refused rather than resolved by schema order. Java refuses such a schema outright.
  - **Deviation from Java:** renaming a struct that holds an identifier field keeps the field. Java refuses the
    rename: it carries the field by its old dotted name, which the new schema doesn't have.
  - **Tables changed by an earlier release lost theirs.** Every release up to v0.4.0 dropped them. The table's
    earlier schemas still list `identifier-field-ids`. `SetIdentifierFields` with those fields' current names
    restores them. EW does not restore them by itself: it can't tell a lost set from one cleared on purpose.
- **v1 metadata is written as Java writes it (#1067).** The current schema as `schema` and the default spec's
  fields as `partition-spec`, and no `last-sequence-number` or snapshot `sequence-number`. pyiceberg refuses v1
  metadata without `schema`, and iceberg-go refuses v1 metadata with sequence numbers. When v1 metadata is read,
  `schema` and `partition-spec` are not kept as unmodelled properties: an upgraded table used to carry a stale copy of
  them into its v2 or v3 metadata (#1068). v1 metadata without `sort-orders` reads as unsorted, and a schema without a
  `schema-id` as schema 0, as Java's parser reads them (#1083).
- **The highest field id counts container fields (#1083).** A struct, list or map field can have an id above its
  contents'. `TableMetadata.Create` used to set `last-column-id` from the contents only, so a column added later could
  reuse the container's id.
- **The REST commit model follows Iceberg Java 1.12 (#1068).** `TableRequirement`, `TableUpdate` and `TableCommit`
  are the REST spec's commit request, read and written as Java's `UpdateRequirementParser` and
  `MetadataUpdateParser` read and write them (the legacy `updated`/`removed` keys included).
  `TableCommit.Apply(current, currentMetadataLocation)` is what Java's REST server does with a commit
  (`CatalogHandlers` over `TableMetadata.Builder`). It is checked against `TestData/rest-model/RestModelOracle.java`
  (`Commits/TableCommitOracleTests`).
  - **What a server derives.** Schema, spec and sort-order ids are assigned on apply (an identical one is reused);
    `last-column-id` and `last-partition-id` only grow; `next-row-id` grows by a snapshot's `added-rows`, whatever
    its `first-row-id`; the metadata log gains the current file (trimmed to `write.metadata.previous-versions-max`),
    and `last-updated-ms` is now. An update that changes nothing writes no new version, but some that look empty
    still do, as in Java (`remove-properties` of an absent key, `remove-schemas` of an unknown id).
  - **What a server checks.** An added schema's identifier fields (required primitives other than a variant, not
    float or double, inside required structs only), that no two of its fields share an id, its defaults (compared
    as values when looking for an identical schema; a float or double `0.0` and `-0.0` differ, as in Java), and,
    when a schema becomes current, every spec's partition-field names against it. Setting a snapshot's statistics
    replaces every file listed for it. The schema rules apply wherever a schema enters, as Java's `Schema`
    constructor applies them: loading metadata (any schema), `TableMetadata.Create` and `SchemaUpdate` refuse an
    invalid one too. A schema whose repeated ids make a loop of parents is refused; Java 1.12 never returns on one.
    The duplicate-id message names the two fields in Java's order, except that where a list's element reuses the
    list's id, Java names the list first.
  - **Java's server, not Java's client.** `set-properties` stores what it is given: `format-version` is a plain
    property there, not an upgrade (that is `upgrade-format-version`). `assign-uuid` can replace an existing
    table's uuid. A spec field without a `field-id` gets 1000, 1001, ... by position, as in Java, even where that
    reuses an id another spec gave a different field.
  - **Deviations from Java:** format versions above 3 are refused, as everywhere in this library (Java accepts 4); a
    create whose updates change nothing is refused (Java's builds no metadata); an `add-snapshot` with v1's embedded
    `manifests` list instead of a `manifest-list` is refused; some refusals have EW's own message where Java's
    is a `NullPointerException` or names the transform's type only.
  - **`TableCommit.Diff(current, updated)` sends what Java's client sends.** EW's producers return whole metadata,
    so `Diff` works out the updates Java would have recorded for the same change, and the requirements Java's
    `UpdateRequirements.forUpdateTable` derives from them (`[assert-create]` for a create). It is checked against
    `TestData/rest-model/DiffOracle.java`, Java's own operations from create to expiry
    (`Commits/TableCommitDiffTests`). Every commit the tests' catalogs take, and each version of each Spark,
    iceberg-go and iceberg-rust corpus table, must also round-trip: `Apply(current, Diff(current, updated))` is
    `updated`, apart from what the server derives.
    - Updates come in one fixed order: uuid and version; schemas, specs and sort orders, each added in id order and
      made current by `-1` when it is the last added (a spec or sort order on a column the commit drops goes before
      the schemas, while it can bind); location; properties; new snapshots, each followed by the refs at it; other
      refs; statistics; removals. Java sends a transaction's updates in the order its operations ran, which the
      metadata does not record, so the order there can differ from Java's. The updates are the same.
    - A change no update can carry, or that a server would apply differently, is refused (`ArgumentException`): a
      schema, spec, sort order, snapshot or encryption key changed under an id it keeps; a schema, spec or sort order
      added under an id the server would not give it (it takes the next id, or an identical item's); a sort order
      removed; a current snapshot that is not `main`'s; a snapshot left with several statistics files that changed
      (setting one replaces them all, in any order); `stats-fields` set or changed, a create's included; a change to
      properties this library does not model (unknown keys at the top level, on a schema or its fields), which no
      update carries; a lower format version; a ref to a snapshot the table does not have, or statistics kept for a
      snapshot the change removes (removing a snapshot removes both); or a spec or sort order on a column neither the
      current schema nor the new one has (added and dropped within the commit).
    - What the server normalizes is not a change: a location that differs only in trailing slashes, which the server
      strips; and `main` absent from a table's refs, read as a branch at the current snapshot (a v1 table may list no
      refs, and a branch added to it then stands alone).
  - **Producers that differed from Java's builder (found by the round trip and review).** `SchemaUpdate` gave a new
    id to a schema identical to one the table has; it now reuses that id (dropping a column just added makes the
    earlier schema current again, and a change that changes nothing commits nothing). `SnapshotRefs.SetBranch` moved
    `main` without a snapshot-log entry and rewrote a ref set the same way. `ExpireSnapshots` kept the snapshot-log
    history before an expired snapshot, which Java drops. `TimeTravel.Rollback` and `CherryPick` moved
    `current-snapshot-id` and left `main` where it was; they now move `main`, keeping its retention, and
    `CherryPick` logs the snapshot at its own timestamp. `ExpireSnapshots` ignored refs, so it could expire a tag's or
    branch's snapshot and leave the ref dangling; it now keeps every ref's snapshot and refuses to expire one by id
    ("Cannot expire {id}. Still referenced by refs: [...]"), as Java's `RemoveSnapshots` does, the current snapshot
    (`main`'s) included, where it used to skip it silently.
  - **Expiry follows Java 1.12's `RemoveSnapshots` (#1158)**, checked against Java itself
    (`TestData/expire-snapshots/ExpireSnapshotsOracle.java`, 37 vectors). Its rules:
    - **Refs.** `main` is never removed. Any other ref goes once its snapshot is older than its `max-ref-age-ms`, or the
      table's `history.expire.max-ref-age-ms`. A ref to a missing snapshot goes too.
    - **Branches.** Each branch keeps its ancestors per its own `min-snapshots-to-keep` and `max-snapshot-age-ms`.
      Where a branch sets neither, `RetainLast` / `ExpireOlderThan` apply, and failing those the table's
      `history.expire.*` (keep 1, 5 days). These apply even with no calls at all. A `history.expire.*` value that is
      not a number of its type (an `int` count, `long` milliseconds) refuses the expiration, as Java's
      `PropertyUtil` throws.
    - **Unreferenced snapshots** are kept by the default cutoff alone.
    - **Explicit ids.** `ExpireSnapshotId` wins over the age and count rules, unless a kept ref points at the snapshot.
    - **`gc.enabled`** set to anything but `true` (Java's `Boolean.parseBoolean`: any case, untrimmed) refuses the
      expiration.

    `CommitAsync` retries per `commit.retry.*`, and deletes only after the commit has landed. A failed delete is
    reported in `FailedDeletes`, not thrown. `ApplyAsync`, which deleted before the caller committed, is gone.

    Where EW deliberately differs from Java:
    - A file outside both the table's location and the directory its `write.metadata.path` names (#1172) is never
      deleted. It is reported in `FilesOutsideTable` instead.
    - File references are compared as locations, not strings.
    - A statistics file that a kept snapshot still reaches as a deletion vector's Puffin file is kept.
    - A kept snapshot's manifest list that cannot be read fails the expiration before anything is committed, and so
      does a kept manifest whose entries the cleanup needs (at `All`, or when an expired statistics file is to go).
      Java commits, then deletes no data files.
    - As in Java, an expired snapshot's manifest list or manifest that cannot be read is skipped: the file itself is
      deleted, the files it names are not, and it is reported in `UnreadFiles`.
    - **EW does not reproduce a Java bug.** Java's incremental cleanup is the one it picks for an expiration by age
      alone on a table whose only branch is `main`. It deletes the path of every file an expired snapshot removed, so
      it deletes a Puffin file that still holds a kept snapshot's live deletion vector. This happens when a DV is
      replaced but another DV in the same file is not: Spark writes a task's DVs to one Puffin file. The oracle's
      `shared-puffin-kept` vector records it as `deletedButLive`. EW keeps the file, as Java's own reachable cleanup
      (explicit ids) does. Fixed upstream by apache/iceberg#18408 and backported to 1.12.x by apache/iceberg#18944.
      Neither is in a release yet (1.12.0 is the newest); regenerate the vectors once 1.12.1 ships.
    - Not ported: `deleteWith`, `executeDeleteWith` and `planWith`.
  - **Orphan-file removal follows Java 1.12's `DeleteOrphanFiles` action, with stricter safety rules (#1159).**
    `DeleteOrphanFiles` has `PlanAsync` (a dry run) and `ExecuteAsync`.

    As in Java:
    - **Cutoff.** A file is an orphan if it was last modified before the cutoff (three days ago by default) and the
      current metadata does not reach it.
    - **Reachable files.** The metadata file and its log, followed recursively. Also `version-hint.text`, the
      statistics files, and every snapshot's manifest list, manifests and live content files.
    - **Hidden names.** Names starting with `_` or `.` are skipped, unless they are the partition directory of a field
      named that way.
    - **Matching schemes and authorities.** `s3a` and `s3n` count as `s3`, and `EqualSchemes` / `EqualAuthorities`
      add more. A reference with no scheme, or no authority, matches any listed one (`/warehouse/t/...`,
      `hdfs:/warehouse/...`). A prefix mismatch fails the removal unless `PrefixMismatch` is `Ignore` or `Delete`.
    - **`gc.enabled`** set to anything but `true` (any case, untrimmed) is refused.

    Beyond Java:
    - A cutoff less than a day ago is refused unless `AllowCutoffUnderOneDay()` is called.
    - The location must be under the table's, or under a directory the table's `write.metadata.path` names or once
      named (#1173). Java accepts any location. A former directory is one that a metadata file the log reaches
      names. As in Java, the table's location is the default, so a directory outside the table is swept only when it
      is passed as the location.
    - Under such a directory outside the table, every metadata file (`*.metadata.json`, gzip-compressed or not) is
      read first, whatever its age. One that belongs to another table, by its `table-uuid`, or that cannot be read
      refuses the removal. Manifests, manifest lists and statistics files do not say which table wrote them, so
      another table's would all look orphaned; Java has no such check. The check cannot see a table whose metadata
      files are written elsewhere or are already gone, so give each table its own `write.metadata.path`.
    - The table is loaded again after the listing, so a commit that lands meanwhile keeps its files.
    - A file whose modification time the store does not report is kept.
    - A reference that is not an absolute location fails the removal, and so does a load that does not say where
      the current metadata file is.
    - A metadata file the log names that exists but cannot be read fails the removal. Java logs it and goes on, which
      can leave the earlier files only its own log names looking orphaned.
    - Failed deletes are reported in `FailedDeletes`.

    As in Java, a commit that lands after the second load and references a file already older than the cutoff (one
    registered in place, not newly written) can still lose that file: the stores offer no delete conditional on the
    table's state. Don't register existing files under the table's location while orphan removal runs.
  - **Metadata files follow `write.metadata.path` as Java 1.12's metastore catalogs place them (#1172).** Manifests,
    manifest lists (from every change, merge at commit and `RewriteManifests` included) and partition statistics files
    go under `write.metadata.path` when the table sets it, else under `<location>/metadata`. That is
    `BaseMetastoreTableOperations.metadataFileLocation`, which `RESTTableOperations` repeats. The oracle in
    `TestData/metadata-path` replays Java's core `InMemoryCatalog` and `HadoopTables`. The REST tier checks that Java's
    REST server writes its metadata JSON under the same directory, and the Spark tier that Spark and EW put their
    manifests in one place and read each other's commits.

    As in Java:
    - **Trailing slashes** are stripped, every one of them (`LocationUtil.stripTrailingSlash`). An **empty value** is
      refused with Java's message, "path must not be null or empty", by every commit that writes a manifest.
    - **When the value is read.** Each commit attempt reads it from the metadata it is based on. A manifest keeps the
      path its first attempt gave it; a retry places its manifest list by the new base.
    - **The Hadoop layout refuses it.** `FileSystemCatalog` and `FileSystemTables` refuse a create or commit whose
      metadata sets the property, as `HadoopTableOperations.commit` does ("Hadoop path-based tables cannot relocate
      metadata"), so their metadata files stay under `<location>/metadata`. A table that carries the property still
      loads, and a commit that removes it is accepted. The Delta UniForm converter writes that layout whatever Delta
      sets, as before.
    - `InMemoryCatalog`'s metadata location follows the rule too.

    Beyond Java:
    - A value that is not an absolute location is refused. Java writes `relative/meta/snap-...`, `/snap-...` or
      `s3:///snap-...` for the values `relative/meta`, `/` and `s3://`.
    - Expiry deletes the expired files under the configured directory, as under the table's location, but not one
      under a directory the property named before it changed (`FilesOutsideTable`). Orphan removal collects those
      once nothing references them, when that directory is passed as its location (#1173).
  - **Compaction follows Java 1.12's `RewriteDataFiles` action with the bin-pack, sort and z-order strategies (#1163).**
    `RewriteDataFiles` (in `EngineeredWood.Iceberg.Table`) has `PlanAsync` (a dry run) and `ExecuteAsync`. The
    oracle in `TestData/rewrite-data-files` replays Java's `BinPackRewriteFilePlanner` and its commit, the sort
    strategy's `SparkShufflingDataRewritePlanner`, and `SortOrderUtil`. A second oracle, `ZOrderOracle.java`, calls
    Spark's z-order UDF and `SparkZOrderFileRewriteRunner` for their bytes, column checks and option checks.

    As in Java:
    - **Options and defaults.** These match Java's: target, min and max file size; min-input-files; rewrite-all;
      max file-group size and input files; delete-file and delete-ratio thresholds; max-files-to-rewrite; output
      spec; job order; use-starting-sequence-number; partial progress with max-commits and max-failed-commits.
      Option errors use Java's messages.
    - **Which files and groups.** File selection, grouping by partition, packing, the group filter and output file
      sizing are Java's. A file of an older spec joins one group with the others, written under the current spec.
    - **The commit.** One `replace` snapshot per commit, validated from the planned snapshot at its sequence number.
      A position delete or deletion vector committed meanwhile for an input file refuses it; an append or an equality
      delete does not. The deletion vectors of rewritten files are removed. Position-delete files and equality-delete
      files stay, as in Java, though they may apply to no file now.
    - **Dangling deletes** (`RemoveDanglingDeletes()`, Java's `remove-dangling-deletes`, off by default; #1164). After
      the rewrite, even one that rewrote nothing, the delete files that apply to no live data file leave in a
      `replace` snapshot of their own, without the rewrite's snapshot properties. The same step is a builder of its
      own, `RemoveDanglingDeletes` (in `EngineeredWood.Iceberg`), Java's core `RemoveDanglingDeleteFilesAction`. As in
      Java, a delete file dangles when a scan of the whole branch head attaches it to no data file, by the scan's own
      rules: sequence numbers, spec and partition, the referenced data file, a deletion vector hiding a file's
      position deletes, and an equality delete's key bounds. Its commit is refused if anything reached the branch since
      the scan. The oracle (`dangling-vectors.json`) replays the action, and the Spark tier checks that EW removes the
      files Spark's own `rewrite_data_files` removes.
    - **Row lineage.** In v3 the new files store each row's `_row_id` and `_last_updated_sequence_number`, and take a
      new row-id range, as Spark's rewrite does.
    - **Cleanup.** A group whose write or commit fails has its new files deleted, unless the commit's outcome is
      unknown.
    - **Sort** (`Sort()` by the table's order, `Sort(order)`). Files are chosen and grouped as for bin-pack;
      `compression-factor` scales the files a group expects. When a group's first file is of another spec than the
      output spec, the output spec's partition fields go first in the order, by Java's `buildSortOrder`. Each new file
      records the id of the table's order with the same fields as the order sorted by, or 0. Refusals use Java's
      messages. The Spark tier checks that EW's sorted files are Spark's own: as many, with the same rows in the same
      order.
    - **Z-order** (`ZOrder(columns)`, `ZOrder(caseSensitive, columns)`). Groups and cuts are the sort strategy's, and
      rows are ordered by Java's z-value. Each column contributes 8 bytes, or `var-length-contribution` bytes (default
      8) for a string, uuid, binary or fixed column. The bytes interleave most significant bit first, and a column out
      of bytes is skipped. The value is cut to `max-output-size` bytes (no limit by default).
      - Value encodings are Java's. Whole numbers and dates have their sign bit flipped. Floating point is widened to
        double, with the order-preserving bit flip. Booleans: true is `0x81` then seven zero bytes. Timestamps are
        microseconds, but a `timestamptz` is whole seconds, floored, as Spark casts one to long. A string is its
        UTF-8 prefix, cut at a character, and a uuid is its lowercase text. Nulls are zeros.
      - Columns are checked as Java checks them, with its messages. Names are matched case-insensitively by default,
        as Spark's default `spark.sql.caseSensitive`. Identity partition columns of the current spec are dropped, and
        duplicates kept. A table column named `ICEZVALUE` is refused. When matching case-insensitively, two fields whose
        names differ only in case are refused, as Java's lower-case index refuses them. Java names the pair in hash
        order, EW in schema order.
      - When a group's spec is not the output spec, the output partition fields come before the z-value.
      - Each file records sort order 0, since no table order names Java's z-value column.
      - The Spark tier checks that EW's files are Spark's own `zorder(...)` rewrite's, over a `timestamptz`, a string
        and a long.

    Where EW differs from Java:
    - Groups run one at a time by default (`MaxConcurrentFileGroupRewrites`; Java's default is 5).
    - Groups come in a stable order: partitions in scan order, not Java's hash order.
    - With partial progress, failed commits are counted against the commits actually attempted. Java counts
      `min(groups, max-commits) - succeeded`, which can count a commit that never existed.
    - When every group fails under partial progress, the result reports the failures rather than throwing.
    - A failure without partial progress rethrows the original exception; Java wraps it.
    - A failure to remove dangling deletes, after the rewrite has committed a snapshot, is returned in the result
      (`DanglingDeletesError`) rather than thrown, so the rewrite's result is not lost. When the rewrite committed
      nothing, the failure is thrown, as in Java. A cancellation is always thrown.
    - Removing dangling deletes from a branch other than `main` is refused if the branch was removed after the scan.
      Java's check of the branch head falls back to the current snapshot for a missing branch (`latestSnapshot`), so
      Java would pass it and recreate the branch.
    - EW may keep an equality delete that Java removes as dangling, never the reverse. It does not rule out a float or
      double key by its bounds when data and deletes may both hold NaN, and it uses UUID bounds only from known writers
      (#1261).
    - The plan reads every delete file of the scanned snapshot. Java's filtered scan may prune equality deletes.
    - A tag given to `ToBranch` is refused when planning. Java writes the files first; its commit then refuses the tag
      and leaves them, as Java deletes only on a `CleanableFailure`. For the same reason Java leaves the files of a
      commit refused as it is built, or by its `Invalid REPLACE operation` check, and EW deletes them. A canceled run deletes the groups it wrote but never sent
      to a commit. A commit already under way keeps its files either way, since its outcome is unknown.
    - A removed file the table no longer holds fails with EW's `Cannot remove files the table does not contain`
      message, not Java's `Missing required files to delete`.
    - **How a sort runs.** Spark range-partitions a group's rows into as many partitions as files it expects and sorts
      each. EW sorts the group (in memory up to `SortBufferBytes`, 256 MiB by default, past that by spilling sorted
      runs to `SpillDirectory` and merging them, at most 64 runs at a time) and cuts the sorted rows where Spark's
      `RangePartitioner` puts its bounds when it samples every row: file `i` ends at the run of equal keys holding
      row `ceil(i * rows / files)`, or the next key past the last cut. Spark samples a large group, so its cuts there
      fall near these but not on them. Ties keep the order rows were read in.
    - **The sort's value order** is Spark's: strings by their UTF-8 bytes, `binary`, `fixed` and `uuid` by their bytes
      unsigned, floating point as Java's `Double.compare` (`-0` before `0`, NaN last). Java's core comparators order a
      UUID by its signed halves; Spark sorts its text.
    - `shuffle-partitions-per-file` is not offered: it changes only how Spark shuffles, not the files written.
    - A sort order this library cannot evaluate (an unknown or multi-argument transform, a missing source column) is
      refused when planning. Java plans, and then fails each group as it rewrites it.
    - **The z-value is not a column.** Spark adds an `ICEZVALUE` column and sorts by it. EW computes each row's
      z-value as a sort key, and a sort's buffer counts its bytes alongside the rows.
    - **Z-order columns Java cannot encode are refused when planning.** These are nested columns, and `decimal`,
      `time` or nested types. Java accepts them when the action is built, then fails each group as Spark resolves the
      column or meets a type its UDF does not take.
  - **Partition statistics files follow Java 1.12's `PartitionStatsHandler` (#1170).** `ComputePartitionStatistics`
    (in `EngineeredWood.Iceberg.Table`, also `IcebergTable.ComputePartitionStatisticsAsync`) computes a snapshot's
    file, writes it and registers it. `PartitionStatisticsFiles.ReadAsync` reads one back, as Java's
    `PartitionStatisticsScan` does. `UpdatePartitionStatistics` (in `EngineeredWood.Iceberg`) sets and removes the
    metadata entries. The oracle in `TestData/partition-stats` replays Java's core classes. The Spark tier checks
    that Spark's scan reads EW's files, that Spark's `compute_partition_stats` computes incrementally from them, and
    that EW reads Spark's files.

    As in Java:
    - **The file.** The schema follows Java's for each format version. In v3 the delete counts are required, and
      `dv_count` is added with a default of 0. `total_record_count` is always null. The file is Parquet or Avro, by
      `write.format.default`; any other format is refused with Java's message, once a file is to be written. It is
      named `partition-stats-<snapshot>-<uuid>.<ext>`, in the table's metadata directory, as manifests are placed
      (see `write.metadata.path` below).
    - **Required counts.** A file whose rows lack `spec_id` or a data count, which every format version requires, is
      refused rather than read as zeros. As the base of an incremental compute it means a full compute. A delete count
      or `dv_count` missing from a file written before v3 reads as 0.
    - **The counts.** Rows are keyed by spec and partition. The partition is coerced into the table's unified
      partition type, and rows are sorted with nulls first. A deletion vector adds to `dv_count` and to the
      position-delete record count, but not to the position-delete file count. A row is dated by the latest snapshot
      that added to it, while that snapshot still exists.
    - **Incremental compute.** The base is the file of the nearest ancestor that has one; a snapshot that already
      has a file gets that file back. The manifests added since the base are applied: added entries add and deleted
      entries subtract. A base that cannot be read means a full compute. As in Java, an incremental compute keeps a
      row whose counts reach zero, while a full compute drops a partition only older deleted entries named.
    - **Reading.** A file is read only for the exact snapshot it belongs to. Scan planning does not use the files.

    Where EW differs from Java:
    - `FullCompute()` computes in full even when a base file exists. Java has no such option.
    - The registration retries on a conflicting commit, as EW's other commits do; Java tries once. Each attempt
      refuses a snapshot that was expired in the meantime, or a table dropped and re-created since the computation. A
      registration known not to have happened deletes the file it wrote (also when the table was dropped, or the
      operation was cancelled before or between catalog calls); one whose outcome is unknown keeps it. Java leaves the
      file.
    - Over a REST catalog the expired-snapshot check is the client's, made against the metadata the attempt loaded.
      The server gets the update with no requirement that the snapshot exist, since no requirement can say that. An
      expiry that lands between the two leaves the file registered for a snapshot the table no longer has: an entry no
      reader matches, which `UpdatePartitionStatistics.Remove` drops. Java checks nothing, so its registration can
      always do this.
  - **Table statistics files follow Java 1.12's `ComputeTableStats` (#1239).** `ComputeTableStatistics` (in
    `EngineeredWood.Iceberg.Table`, also `IcebergTable.ComputeTableStatisticsAsync`) sketches the distinct values of a
    snapshot's columns, writes the sketches to a Puffin file and registers it. `TableStatisticsFiles.ReadAsync` reads
    the sketches back. `UpdateStatistics` (in `EngineeredWood.Iceberg`) sets and removes the metadata entries. The
    sketches are `Clast.Sketches` theta sketches. The Spark tier checks that Java reads EW's files, that EW reads
    Spark's, and that every exact sketch EW writes is the one Spark's `compute_table_stats` writes for the same rows.

    As in Java:
    - **The columns** are the snapshot schema's top-level primitive columns, or those named (case-sensitively; a nested
      one by its dotted name through structs). A name that is missing or not primitive is refused with Java's message.
      Each column's sketch counts the snapshot's live rows, with every delete applied, and skips nulls (also a value
      under a null struct).
    - **The sketch** is Spark's `ThetaSketchAgg`'s: an Alpha-family update sketch per task (a data file here), with
      the default seed and 4096 nominal entries, merged through a default union into an ordered compact sketch. Each
      value is fed its Iceberg single-value serialization, as the type Spark reads the column as. For a `uuid` that
      is its lowercase text, not its 16 bytes. Floats are fed by their bits, so `-0.0` and `0.0` count twice, and an
      empty string or binary is not counted, as DataSketches skips empty input.
    - **The file** holds one `apache-datasketches-theta-v1` blob per column, zstd-compressed, with the snapshot's id
      and sequence number and an `ndv` property (the estimate, truncated). It is named `<snapshot>-<uuid>.stats`, in
      the table's metadata directory (or `write.metadata.path`), and replaces the snapshot's earlier file in the
      metadata, leaving it on disk. A table with no snapshot gets nothing.

    Where EW differs from Java:
    - An exact sketch (fewer than 4096 distinct values) matches Spark's except for bytes 12-15, the unused sampling
      probability. datasketches-java 6 writes 1.0 there and `Clast.Sketches`, like current DataSketches, writes 0.0.
      Readers ignore it. A larger sketch depends on how the rows were split into tasks, in Spark as here.
    - Spark reads no table with a `time` column, and cannot sketch `timestamp_ns`. EW sketches both, fed their spec
      serialization (8 little-endian bytes). `variant`, `geometry` and `geography` columns are left out of the
      default columns and refused when named. Java's default list includes `geometry` and `geography`.
    - The registration retries and checks for an expired snapshot, and a failed registration deletes the file, as for
      partition statistics above. `created-by` is `EngineeredWood <version>`.
    - Scan planning does not use the NDVs.
  - **Not yet used by EW's catalogs.** `FileSystemCatalog` and `InMemoryCatalog` still commit whole metadata with
    their own checks; moving them onto `Apply` is #1026. The REST client (#1069) sends `Diff`'s `TableCommit`s.
- **The REST catalog client follows Iceberg Java 1.12's `RESTCatalog` (#1069).**
  `EngineeredWood.Iceberg.Rest.RestCatalog` is an `ICatalog`: the `v1/config` handshake (`defaults` < client
  properties < `overrides`, the `endpoints` it lists or Java's defaults), RFC 3986 paths with the `%1F` separator,
  pagination, Java's error handlers, `header.*` properties, `Idempotency-Key`s (UUIDv7) when the configuration offers
  them, and Java's HTTP retries (a `429`, or a `503` with `Retry-After`, always; a `5xx` or `408` only for an
  idempotent or keyed request; 1 s doubling to 64 s). It is checked against transcripts of Java's own client
  (`TestData/rest-client`) and against Java's own REST server (`RESTCatalogServer`, the REST tier), with pyiceberg
  and DuckDB (per commit) and Spark (nightly) writing to the same catalog.
  - **Auth is Java 1.12's.** `rest.auth.type` is `none`, `basic` or `oauth2`; without it, `oauth2` when the
    client's properties set `credential` or `token`, else none (the type is read before the server's configuration,
    so a `token` only the configuration supplies is not used unless the type is `oauth2`). A `credential`
    (`id:secret`, or a secret alone) is a `client_credentials` form POST to `oauth2-server-uri` (default
    `v1/oauth/tokens`, relative to the URI) with `scope` (default `catalog`), `audience` and `resource`, before
    `GET v1/config`; the catalog keeps that token even when the configuration overrides `token`. A token whose expiry
    is known (`expires_in`, a JWT's `exp`, or `token-expires-in-ms` for a static token) is refreshed at expiry minus
    min(10%, 5 min) by an RFC 8693 token exchange bearing it, or a new `client_credentials` request with
    `token-exchange-enabled=false`; a JWT already expired is exchanged with the credential (HTTP basic) instead. A
    refresh is tried six times (100 ms apart, doubling); if all fail, the session keeps its token and stops
    refreshing. A refresh whose response has no `expires_in` is the last one, even when the new token is a JWT with
    an `exp`: Java's `AuthSession.refresh` reschedules only from `expires_in`. A `401` is never answered by re-authenticating. A table whose load response `config` holds a `token`
    (or a token under a token-type key, exchanged with the catalog's token as actor) commits with it; such sessions
    are shared by token and dropped `auth.session-timeout-ms` (1 h) after the last load that used them. As in Java,
    whose table operations keep the session they were loaded with, a `Table` keeps its session after it is dropped;
    the session then stops refreshing, so a table held past its token's expiry without being reloaded commits with
    an expired token (a `401`). Reload the table to get a live session. Token endpoint errors are
    mapped by their OAuth error code (`invalid_client` is `RestNotAuthorizedException`, the other RFC 6749 codes
    `RestBadRequestException`), as Java's `OAuthErrorHandler` maps them. Checked against Java's transcripts
    (`auth.txt`, `refresh.txt`, `misc.txt`) and an in-process fake token endpoint; the REST tier authenticates EW and
    Spark against Java's own token endpoint. *Not supported:* `sigv4` and `google` (refused), a custom
    `AuthManager`, Java's per-user `SessionCatalog` contexts, and `rest.client.user-agent`. When a refresh fails six
    times, Java also tries one `client_credentials` request whose result it discards; EW does not send it. A JWT
    whose `exp` is before 1970 is taken as expired (Java's refresh arithmetic overflows on one far enough back).
  - **Each table has its own `StorageResolver`.** `Table.Resolver` (new) is, for a REST table, a resolver of its own
    whose fallback is `RestCatalogOptions.StorageResolver`, so a file system registered in it serves that table only;
    a commit's result keeps its base's. `StorageResolver` gains that fallback: its own registrations win over the
    fallback's, however specific. The load response's `config` and `storage-credentials` are kept
    (`GetTableConfig`, `GetStorageCredentials`), but no storage client is built from them: that, and refreshing
    them, is #989. `FileSystemCatalog`'s tables carry its resolver; `InMemoryCatalog`'s carry none.
  - **A commit sends `Diff` of the base and new metadata, and the server applies it to the table as it stands.** A
    commit on an older version still succeeds where its requirements hold (a property change on a table another
    writer appended to), and the table returned is the server's. A `409` is `CommitFailedException`; a `5xx` is
    `CommitStateUnknownException` (new in `EngineeredWood.Iceberg`), except that a commit that only adds one snapshot
    (moving `main` to it, or no ref at all, as Java's `expectedSnapshotIdIfSnapshotAddOnly` allows) is reloaded and
    counts as done when the snapshot is there, as Java 1.12 does. Where an attempt fails with a `5xx`
    and its retry is refused with a `409`, the first may have been written: Java's client calls that a failure and
    its snapshot producer finds its snapshot on the retry; EW reconciles it the same way, and otherwise reports the
    state unknown rather than a failure a caller would retry.
  - **Deviations from Java's client:** dropping a table or namespace that does not exist throws, as `ICatalog` says
    (Java's answers `false`); creating a table in a missing namespace is `NoSuchNamespaceException` (Java's, given a
    `404` without a type, `NoSuchTableException`); requests say `X-Client-Version: EngineeredWood <version>`; a
    commit whose connection fails once the request could have reached the server is reconciled like a `5xx` or else
    `CommitStateUnknownException` (Java's client reports a plain `RESTException`, which a caller could retry into a
    second write).
  - **Every table is loaded whole.** `snapshot-loading-mode=refs` is not honoured: Java's client then loads the other
    snapshots lazily when it needs them, and EW's `TableMetadata` has no such step, so a table loaded with only its
    refs' snapshots would look like a table that has lost its history. An operation whose endpoint the configuration
    does not list is refused without a request, as Java's client refuses it.
  - **Not yet:** stage-create, replace and multi-table transactions; views; scan planning; `ETag` /
    `If-None-Match` on loads; storage clients from vended credentials and `/credentials` (#989).
  - **The server makes a new table's metadata.** Iceberg Java's server gives the schema, spec and sort order fresh
    ids, as its `newTableMetadata` does; the `Table` `CreateTableAsync` returns has them.
- **`current-snapshot-id` of `-1` is no current snapshot.** Iceberg Java writes `-1` for a v1 or v2 table with no
  snapshots (its REST server's new tables have it) and reads it as none. EW kept the `-1`, so a producer appending
  to such a table failed ("names no snapshot"); it now reads it as none, found by the REST tier.
- **The data writer writes booleans PLAIN (#1067).** Iceberg Java's vectorized reader (Spark's default for
  Iceberg tables) refuses RLE booleans, which EW's Parquet writer writes by default; `IcebergDataFileWriter` sets
  `ParquetWriteOptions.BooleanEncoding = Plain`, as Java's writer writes them. Before this, Spark could not read a
  boolean column EW had written.
- **Field defaults follow Iceberg Java 1.12 (#1067).**
  - **Load.** A field's `initial-default` or `write-default` that is not a value of its type refuses the table
    (`InvalidDataException`), in any schema, as Java's parser does. A list's or map's default, and one of
    `unknown`, `variant`, `geometry` or `geography`, must be null. A date or timestamp default outside the years
    .NET's types hold (`+10000-01-01`) loads, as in Java; only a reader or writer that needs its value refuses it.
  - **Create and `SchemaUpdate`.** Java's `Schema.checkCompatibility` runs whenever a schema is added: before v3,
    the v3 types and a non-null `initial-default` are refused (`InvalidOperationException`). A `write-default` is
    allowed in every version, as in Java.
  - **`SchemaUpdate`.** `AddColumn`/`AddRequiredColumn` take a default, which becomes both the `initial-default`
    and the `write-default`. A required column needs one unless `AllowIncompatibleChanges` was called.
    `UpdateColumnDefault` changes the `write-default` only, so the `initial-default` is fixed once set. Its value
    is cast to the column's type as it stands at the call, as in Java: after `UpdateColumnType` in the same
    update, the promoted type. A promotion converts the defaults set before it (a float's becomes the double the
    float holds); a promotion to the same type changes nothing. A column this update drops cannot also be given a
    default, promoted or renamed, in either order, as in Java. Names resolve in the table's schema, as in Java: a
    column added in the same update can be given a default, promoted or made optional, but not renamed or dropped,
    and a name the table does not have is refused. A field of an added column whose default is not a
    value of its type is refused. A nested type's
    field, element, key and value ids are replaced with new ones after the column's, breadth first, as Java's
    `TypeUtil.assignFreshIds` does; the ids a caller gave are ignored. The promotions are Java's
    `UpdateSchema` ones: int to long, float to double, and decimal precision. Java refuses date to timestamp and
    unknown to any type there, though the spec lets a reader widen them. `TestData/defaults/DefaultsOracle.java`
    pins all of this (`Values/DefaultsTests`).
  - **Writing.** `IcebergDataFileWriter` fills a column the batch leaves out with its `write-default`, as Spark
    does.
  - **Deviations from Java:**
    - **A struct default of `{}` loads**, as the spec allows, for a struct with fields: the struct is non-null and
      each field takes its own default. A struct with no fields has no non-null value, so its `{}` is refused. Java can represent only a null struct default, and refuses to load `{}`. `SchemaUpdate` never sets
      one.
    - **An explicit `"initial-default": null` reads as no default.** Java's parser fails on it.
    - **A default is a value of the column's type.** `SchemaUpdate` takes a `LiteralValue` of the type, except
      that it takes an `int` for a `long` and a `float` for a `double`. Java also converts a string to a date or a
      timestamp, and a long that fits to an int.
    - **A decimal default must fit its precision**, at load too. Java accepts `12.50` for `decimal(3, 2)`.
  - **iceberg-go v0.8.0-rc0 cannot read a date, time or timestamp default.** It takes them for JSON numbers, but
    the spec and Java write ISO-8601 strings. `IcebergDefaultsInteropTests` pins the failure.
- **Conflict validation follows Java's `OverwriteFiles` (#1065).**
  - **Opt-in.** `OverwriteFiles` and `DeleteFiles` check other writers' commits only when asked:
    `ValidateFromSnapshot`, `ConflictDetectionFilter`, and
    `WithIsolation(Snapshot | Serializable)` (or `ValidateNoConflictingDeletes` /
    `ValidateNoConflictingData`).
  - **Java parity.** The rules are Java 1.12's, and `Commits/ConflictMatrixTests` checks them
    against every scenario that `TestData/conflicts/ConflictOracle.java` ran through Java.
  - **Failures.** A failed check is a `CommitValidationException`, which is not retried. A lost
    race is a `CommitFailedException`, which is.
  - **Deviations from Java:**
    - **A named file that is no longer in the table is refused at every level.** Java ignores
      it unless some validation is on: it will commit a rewrite of a file that a concurrent
      delete already removed.
    - **`DeleteFiles` can opt in to the overwrite checks.** Java's `DeleteFiles` has no
      isolation. The opt-in checks are the ones Java's `OverwriteFiles` runs when it adds
      nothing, which is how Spark commits a copy-on-write DELETE.
- **`RowDelta` conflict validation follows Java's `BaseRowDelta` (#1105).**
  - **Opt-in, as in Java.** `ValidateFromSnapshot`, `ConflictDetectionFilter`,
    `ValidateDataFilesExist`, `ValidateDeletedFiles`, `ValidateNoConflictingDataFiles` and
    `ValidateNoConflictingDeleteFiles`. `WithIsolation(level, RowLevelCommand)` turns them on as
    Spark's merge-on-read write does: an UPDATE or MERGE also checks concurrent deletes, a DELETE
    does not. `Commits/ConflictMatrixTests` replays `TestData/conflicts/rowdelta-vectors.json`
    (`ConflictOracle.java rowdelta`).
  - **An expired starting snapshot is refused**, as Java's `RowDelta` refuses it. `OverwriteFiles`
    accepts one whose first child is kept, as Java's overwrite does.
  - **Deviations from Java:**
    - **One deletion vector per data file, checked against the table.** A DV is refused when the
      table would be left with another for the same data file, with or without any option. Java
      checks only the history, so without `validateFromSnapshot` it refuses to replace a DV, and
      fails every DV commit once a snapshot has expired. EW commits both.
    - **The conflict filter does not narrow the DV checks.** Java 1.12 prunes its concurrent-DV
      check by the filter, and can commit two DVs for one data file, which no scan can read
      (apache/iceberg#15966, apache/iceberg#17206).
    - **Two DVs for one data file in one change are refused** when added. Java merges them.
    - **A file to remove that the table no longer holds is refused at every level**, as for
      overwrites. Java ignores it unless `validateDeletedFiles` is on.
- **Row-level DELETE and UPDATE follow Spark 4.1 with Iceberg 1.12 (#1107).** `IcebergTable.DeleteAsync`
  and `UpdateAsync` take a filter (and, for an UPDATE, `ColumnAssignment`s of top-level columns), and
  write in the table's `write.delete.mode` / `write.update.mode` (default copy-on-write) at its
  `write.*.isolation-level` (default serializable), unless the call names a mode or level.
  - **Copy-on-write** rewrites each file with a matching row through `OverwriteFiles`. **Merge-on-read**
    writes deletion vectors (v3) or position-delete files (v2) through `RowDelta`, and an UPDATE's
    changed rows as new data files; v1 has no delete files, so it is refused there.
  - **As Spark:** a DELETE whose filter provably matches every row of every file it plans removes those
    files without reading them (`DeleteFiles`, no conflict checks, `RowsAffected` null); a change that
    matches no row still commits an empty snapshot; the snapshot's operation and summary, `next-row-id`
    and each row's `_row_id` / `_last_updated_sequence_number` are Spark's
    (`Data/RowLevelSparkVectorTests`, from `TestData/row-level/spark_row_level_probe.py`). A retry is
    checked as Spark checks it at each isolation level (`Data/RowLevelConcurrencyTests`).
  - **Assignment typing is Spark's ANSI store assignment**: a number to any numeric column (overflow
    throws `OverflowException`), any primitive to a string, a date or timestamp to a date or
    timestamp; anything else is refused when the call starts, even if no row matches.
  - **Clock words** (`CAST('now' AS TIMESTAMP)` and the like) are read once per operation, as Spark reads
    them once per query, for the filter and every assigned value.
  - **Differs from Spark: EW's metadata-only DELETE keeps rows SQL keeps (#1124).** Spark's metadata-only DELETE
    can drop rows whose compared column is NULL, for `<>` and `NOT (x = v)`. A single-value `NOT IN` is
    affected too, because Spark rewrites it to `NOT (x = v)`. It does so when it proves each planned file matches
    whole by a NULL partition value or by the column's stats, and one NULL among other values is enough. For
    example, `part <> 1` drops the rows with NULL `part`. This was measured on Spark 4.1.2 with Iceberg 1.12, on
    v2 and v3 in both modes. The cause is Iceberg's `SparkV2Filters`, which adds a `notNull` guard only for a
    multi-value `NOT IN`, while Iceberg's own `notEqual` matches NULL. It is reported upstream on
    [apache/iceberg#18701](https://github.com/apache/iceberg/issues/18701#issuecomment-7423933413) and is
    unfixed on Iceberg main as of 2026-12-04. EW's proof follows three-valued logic, so it keeps those rows, as
    SQL and Spark's own row-level DELETE do. The differential DML fuzz test (#1109) found it, and it keeps
    negation out of the DELETEs Spark runs.
    The same gap reaches Spark's **merge-on-read UPDATE and its SELECT**. A filter on the partition column alone
    that holds `<>` under an OR, such as `part = 2 OR part <> 3`, matches rows with NULL `part`, because Spark
    does not evaluate a filter on identity partition columns again after the scan. A bare `part <> 3` is
    unaffected. Spark's copy-on-write UPDATE, an UPDATE that filters a non-partition column, and MERGE clause
    conditions were all measured correct (Spark 4.1.2, Iceberg 1.12, 2026-12-06). EW's UPDATE and its reads
    follow three-valued logic. The nightly DML fuzz found it, and the fuzz now keeps negation out of the UPDATEs
    Spark runs as well.
  - **Limits:** only top-level columns are assigned, and a struct, list or map column
    takes only NULL or a column of its own type (field ids aside); a value cannot yet be stored in a
    `timestamp` (without zone) column by conversion (Spark can), so it throws `NotSupportedException`;
    equality deletes are applied but never written. These hold for MERGE too (below).
- **MERGE follows Spark 4.1 with Iceberg 1.12 (#1108).** `IcebergTable.MergeAsync` takes the shared
  `MergeOptions` (key columns and clauses, as Delta's MERGE does), in the table's `write.merge.mode` at its
  `write.merge.isolation-level`, unless the options name a mode or the call a level. Conditions and values
  name `target.c` and `source.c` (a column only one side has may be named bare), or a table field by id.
  - **As Spark:** the snapshot's operation and summary (without Spark's own `spark.merge-into.*` metrics,
    which `IcebergMergeResult.Metrics` returns instead), `next-row-id` and each row's lineage are Spark's
    (`Data/MergeSparkVectorTests`, from `TestData/row-level/spark_merge_probe.py`). An insert-only MERGE is
    a merging `append` with no conflict checks; a MERGE that changes nothing commits an empty snapshot;
    typing is ANSI store assignment and clock words are read once, as for UPDATE; a retry is checked as an
    UPDATE's (`Data/MergeConcurrencyTests`).
  - **Cardinality:** a target row two source rows match throws `MergeCardinalityException`
    (`MERGE_CARDINALITY_VIOLATION`) whatever the clause conditions say, unless the MERGE has no matched
    clause or only one unconditional DELETE. (Delta's MERGE also refuses a MERGE with only
    not-matched-by-source clauses; Iceberg's Spark does not.)
  - **Differs from Spark, on purpose:**
    - Copy-on-write rewrites only the files with a row the MERGE changes. Spark rewrites every file with an
      ON match, and every file once a not-matched-by-source clause reads them all, to the same rows and lineage.
    - Without a not-matched-by-source clause, only the files the source keys' range can match are read: the
      range prunes by partition and column bounds (`IcebergMergeResult.Scan`). It is also the conflict filter,
      where Spark's is `true`, so a concurrent commit outside the range is no conflict. Keys of `float`,
      `double`, `uuid`, `boolean`, binary or `time` type are not bounded, so such a MERGE reads every file.
    - Spark's copy-on-write writes a target row twice when duplicate source keys match it in a MERGE with
      only not-matched-by-source clauses (measured on #1108); EW keeps it once.
  - **Schema evolution (`MergeOptions.MergeSchema`, #1121)** follows Spark's `MERGE WITH SCHEMA EVOLUTION`
    (measured on Spark 4.1.2 with Iceberg 1.12): which source columns evolve the schema, the order and field ids of
    what is added, the type promotions, and no evolution when `write.spark.auto-schema-evolution.enabled` is
    `false` (`Data/MergeSchemaEvolutionTests`, and live in `Interop/IcebergSparkInteropTests.MergeSchema`).
    It differs on purpose:
    - The schema and the rows are one commit. Spark commits the schema first, so it stays changed when the MERGE
      then fails.
    - A source type the column cannot be promoted to (an `int` into a `long` column, say) is stored by ANSI store
      assignment, as without evolution. Spark 4.1 refuses the MERGE.
    - Once a clause adds a column, any clause may assign it any value. Spark refuses a matched or not-matched
      clause that assigns a new column anything but the source's own.
    - A column or field whose name differs from the table's only in case is refused. Spark matches it, or, when
      case-sensitive, adds it, and then cannot read the table by default.
    - A source column of Arrow's null type is NULL in whatever column takes it, as in a plain MERGE. Spark refuses it.
    - A key the table lacks is refused. Spark adds the column, so no row matches: every source row is inserted, and
      `WHEN NOT MATCHED BY SOURCE THEN DELETE` removes every row the table had.
    - A retry is refused when another writer changed the schema, unless it made the same change: the data files
      already hold the new columns' field ids.
  - **Schema evolution over REST:** another writer that changes the schema and then changes it back between the MERGE's last load of the
    table and its commit leaves the MERGE's snapshot naming the schema in between, so time travel to it shows that
    schema's columns. The table's own schema and rows are right. The server numbers the new schema after the snapshot
    has named it, and no REST requirement covers the schemas a table has had; Iceberg Java's requirements are the same.
  - **Limits:** only key-equality ON conditions; the source is read into memory. A new column of Arrow's null type
    is refused.
- **A write to a column that was dropped and re-added meanwhile is refused (#1284). Iceberg Java commits it.** Data files
  hold columns by field id, and a re-added column gets a new one. So if another writer drops `v` and adds a new `v`
  between a write's data files and its commit, the values written would read as null. Java 1.12's `newAppend`,
  `newFastAppend`, `newOverwrite` and `newRowDelta` commit that with no error, conflict validation or not (measured,
  nested fields too). Here each commit attempt throws `CommitValidationException`, which is not retried, and the write's
  files are deleted; run the write again (`Data/ReAddedColumnTests`).
  - **What is checked:** the columns and nested fields the write gave values for: an append's or overwrite's batch
    columns, an UPDATE's or MERGE's assigned columns. The name is compared, case-sensitively, within the same parent.
  - **What still commits:** a renamed column (it keeps its id), an added, widened or only dropped one (a dropped column's
    values go with it, as in Java), and a write that only copies the column's old values: a copy-on-write copy, an UPDATE or
    MERGE of other columns, a DELETE, `RewriteFiles` and `RewriteDataFiles`. Those values were lost with the column.
  - **Over REST** such a commit also carries `assert-current-schema-id`, which Java's does not, so a schema changed between
    the last load and the commit is caught too. Any schema change in that window costs one more attempt.
  - **Not checked:** a `DataFile` that `IcebergDataFileWriter` did not return (made by hand, or read from a manifest, as
    `CherryPick`'s are), since it does not say which columns it gives values for. A caller's own commit loop over
    `ApplyAsync` checks each attempt, but sends no `assert-current-schema-id`.
  - **Stricter than needed:** a file that `IcebergDataFileWriter` wrote for a caller's own copy-on-write counts every column
    of its batches as given a value, copied or not, unless `RewriteFiles` commits it.
- **A failed write deletes its files, under Spark's rule, with Spark's job-level gap closed (#1123).**
  `IcebergTable`'s writes (append, overwrite, row-level DELETE and UPDATE, MERGE) and `RewriteDataFiles`
  delete the data files, deletion vectors and position-delete files they wrote when they fail before the
  commit, or when the commit is known not to have been written.
  - **Known not written:** a failure thrown before the catalog commit call starts, of any type. This covers
    writing, a cancellation, the reload and wait between attempts, and the producer's checks. Inside the call,
    only an `ICleanableFailure` (Java's `CleanableFailure`) counts: `CommitFailedException`,
    `CommitValidationException`, `NoSuchTableException`, `NoSuchNamespaceException`, and the REST 400, 401
    and 403 errors, plus a 503 outside a commit.
  - **Kept:** files are kept whenever the outcome is unknown. That covers `CommitStateUnknownException`, and a
    cancellation, an I/O error or any other exception while the commit request was out. The table may
    reference the files. The table's own files are never deleted, including the delete files a new deletion
    vector or position-delete file replaces.
  - **Writers clean up after themselves:**
    - `IcebergDataFileWriter` deletes the files it closed when disposed without a successful `CompleteAsync`.
    - The deletion-vector and position-delete writers delete what they wrote when their `CompleteAsync`
      throws.
  - **Differs from Spark, on purpose:** Spark deletes at job level only after a `CleanableFailure` from the
    commit. A job that fails between its tasks and the commit keeps its files. Its task writers delete their
    own files, as EW's writers do.
  - **Best effort:** cleanup takes no cancellation token, ignores a delete that fails, and never replaces the
    exception being thrown. There is no opt-out, as in Java. What is left is for `DeleteOrphanFiles`.
  - **Manifests and manifest lists** follow the same rule, in every snapshot producer's `CommitAsync` (#1176).
    See "Commit attempts' manifests" below.
- **Deleting by filter removes whole files only.** `OverwriteFiles.OverwriteByRowFilter`,
  `DeleteFiles.DeleteFromRowFilter` and `IcebergTable.OverwriteAsync` remove a data
  file only when its partition, or its column metrics, prove that every row matches.
  - **Partial matches.** A file the filter matches only in part is refused, as in Java. Rewriting
    it is `IcebergTable.DeleteAsync` (above).
  - **Proofs are stricter than Java's.** The proof follows `StatisticsEvaluator.ProvesEveryRowTrue`.
    It does not prove a literal whose type differs from the column's (a `long` against an
    `int`), so such a filter can be refused where Java would match whole files.
- **Merging commits drop delete files that apply to nothing, as Java does.** `OverwriteFiles`,
  `DeleteFiles` and `RowDelta` remove the deletion vectors of the data files they remove.
  They also remove every delete file whose data sequence number is below that of every data
  manifest kept. These removals show up in the summary's `removed-*` fields.
- **Expiring a snapshot keeps its children's `parent-snapshot-id`, as Java does.** A child's id
  for an expired parent now dangles, as it does after Java's expiry. That lets a commit
  validated from the expired snapshot see that the history since then is complete. EW
  previously cleared the parent id.
- **A file's partition spec is in memory only (#1074).** `DataFile.SpecId` is
  the spec a file was written for, as Java's `ContentFile.specId()` is. A
  manifest entry doesn't store it: a file read through a manifest list takes
  that manifest's `partition_spec_id`, and `IcebergDataFileWriter` sets it.
  A producer puts each new file in a manifest of its spec, one per spec and
  content, so a deletion vector for a file under an older spec goes under that
  spec, as Java lists it. A file with no `SpecId` (a record built by hand) goes
  under the spec the change is bound to: `BasedOn`'s default spec, or else the
  default at the first attempt. A new file's spec must still be in the table,
  and its partition tuple must fit that spec. This is checked when the file is
  added to a bound change, or else before the first attempt writes anything.
- **Manifests are listed and merged as Java does, but a plain append does not
  merge (#1156).** A fast append (`AppendFiles`) lists its new manifests by
  ascending spec id, then the base manifests. The merging changes are
  `OverwriteFiles`, `RowDelta`, `RewriteFiles`, `DeleteFiles` and an append
  made with `MergeManifests()`. They list data manifests before delete
  manifests, new ones first. Unless `commit.manifest-merge.enabled` is
  `false`, they also group each kind by descending spec id and merge small
  manifests, as Java's `ManifestMergeManager` does. Each spec's manifests are
  packed into bins of `commit.manifest.target-size-bytes`. A bin is merged
  once it holds two manifests, except the bin with the commit's newest
  manifest, which waits for `commit.manifest.min-count-to-merge` (100). In v3
  the order decides which manifest gets which row ids. The gaps:
  - `AppendFiles` is Java's fast append (`newFastAppend()`) unless it is given
    `MergeManifests()`; Java's `Table.newAppend()`, which Spark uses, merges.
    So a table EW appends to often keeps one manifest per commit until an
    append opts in or `RewriteManifests` regroups them.
  - Bins are packed by manifest length in bytes. For the same entries, EW's
    manifests are not the same length as Java's. So when manifests are near
    the target, the bins, and so which manifests merge, can differ from Java's.
  - A bin with a base manifest that holds fields EW does not model is left
    unmerged, where Java merges it: merging would drop those fields.
  - A merged manifest from an attempt that lost a race is deleted once the
    commit ends, as Java deletes it (#1176). A manifest folded into a merged
    one is never written.
- **`RewriteManifests` splits a group evenly instead of rolling.** Java's
  `RewriteManifests` writes each group (cluster key and spec) to a manifest
  until it reaches `commit.manifest.target-size-bytes`, then starts another. EW
  estimates an entry's encoded size from the group's first 1,024 entries and
  splits the group evenly across as many manifests as that estimate needs, so it
  never encodes a whole large group at once. EW's manifests come out near the
  target, usually a little under it; Java's are at or a little over it, except
  the last.
  Java's group order (and so, in v3, which manifest gets which new row-id range)
  depends on a hash map and a worker pool; EW's follows the base manifest list.
  Like Java's, it rewrites data manifests only, on `main` only.
- **`changed-partition-count` counts (spec, tuple) pairs.** Java's
  `SnapshotSummary` counts distinct partition paths
  (`PartitionSpec.partitionToPath`). The two differ only when two specs render
  the same path, such as a field dropped and re-added under the same name, in
  one commit.
- **A change's summary property wins over the host's (#1260).** Every snapshot
  records `iceberg-version` (`EngineeredWood <version> (commit <sha>)`) and the
  properties the host sets in `IcebergEnvironment`, Java's `EnvironmentContext`.
  When a change's `Set` names a key the host also set, such as `engine-name`,
  Java refuses the commit (a duplicate key); EW records the change's value.
  Neither may set `iceberg-version`.

### Missing features

**Commits take pre-built files.** `AppendFiles`, `OverwriteFiles` and
`RowDelta` commit `DataFile` records; EngineeredWood.Iceberg is a metadata
library. `IcebergDataFileWriter` (EngineeredWood.Iceberg.Table) writes the
Parquet data files and their records. It writes Parquet only, whatever
`write.format.default` says; ORC and Avro data files are read but not
written (#1241). It refuses a `geometry`, `geography` or `unknown` column,
and a table that sets `write.object-storage.enabled`.

**Row-level operations.** DELETE, UPDATE and MERGE are
`IcebergTable.DeleteAsync` / `UpdateAsync` / `MergeAsync` (above). No
equality deletes are written.

**Catalogs.** `FileSystemCatalog`, `InMemoryCatalog` and an Iceberg REST client
(`EngineeredWood.Iceberg.Rest`; see above). No Glue, Hive or
JDBC catalog of its own. `FileSystemTables` keeps a table at any location,
by path, as Iceberg Java's `HadoopTables` does (#1128); it shares
`FileSystemCatalog`'s layout and commit code.

**Delete files.** `TableScan` attaches to each `FileScanTask` the deletes
that apply to its data file (by sequence number, partition and referenced
data file, with a deletion vector replacing the file's position deletes),
and `IcebergTableReader` applies them: deletion vectors, and position and
equality delete files in Parquet, Avro or ORC (#1243). An equality delete
on a field nested in a struct, or on a `variant`, `geometry`, `geography`
or `unknown` field, is refused (`NotSupportedException`).

**Scan planning (#954 item 8).** `TableScan` prunes data manifests by their
partition summaries and data files by their partition tuples and column
metrics, and simplifies each task's residual by its partition, as Iceberg
Java does; on the Spark corpus it plans exactly Java's data files. Where the
two order values differently it keeps more: a partition or manifest that
may hold NaN is kept for `x > 5`, since NaN sorts above every number in the
row evaluator's order. A literal compared with a column of another type is
converted only where Java's binding and Spark's cast agree: `yyyy-MM-dd`
for a date, an ISO date-time without an offset for a `timestamp` and with a
zero offset for a `timestamptz`, and a decimal a double holds exactly for a
float or double. Any other literal of another type prunes nothing, and IN
lists aren't converted. Delete manifests and files are pruned the same
way, and an equality delete is left off a data file whose key ranges it
cannot overlap (Java's `canContainEqDeletesForFile`); on the corpus the
attached deletes and every delete counter are Java's. Three deliberate
departures keep a delete Java drops: an equality delete is pruned by its
key columns' metrics only (Java also uses any other column it stores,
although the delete removes every row with its key); a float or double key
that may be NaN in both the data and the deletes is not ruled out by its
range (bounds leave NaN out); and a required key inside an optional struct
is treated as nullable (a null parent makes the key null; Java reads the
field's own flag only). `AsOfTime` picks the latest snapshot of any branch at or before the
time (`TimeTravel.AsOfTimestamp`), where Java follows the main branch's
snapshot log. No incremental scans or split planning.

**Reading rows (#954 item 9).** `IcebergTableReader` filters each task's rows
by its residual as Spark evaluates the filter. A uuid column is compared by
its bytes, unsigned, which is the order of Spark's canonical text (and of
Parquet's statistics); Iceberg Java orders UUIDs by their signed halves
(#978), so a range over uuids can keep different rows there. A uuid compared
with anything but a canonical (lower-case, hyphenated) UUID string or a UUID
literal is refused: Spark compares the text and Java parses it, so an
upper-case literal matches in one and not the other. A `time`,
`timestamp_ns` or `timestamptz_ns` column may only be tested for null in a
residual: the row evaluator has no time values and reads timestamps to
100 ns ticks, and Spark, the reference, has neither type. A schema passed
to the per-task overload must keep every column the residual names. Clock
words (`CAST('now' AS TIMESTAMP)`, `today`, `yesterday`, `tomorrow`) are
read once per plan, in `TableScan.PlanFilesAsync`, and every task's residual
carries that instant (#1117); a task built by hand with the words unresolved
reads them once per task. See the Expressions section for how this differs
from Delta.

**Metadata operations.** No `SortOrderUpdate`. `SchemaUpdate` has no
reorder, nested add, `FIRST`/`AFTER`, or required-making change
(`requireColumn`), and sets defaults on top-level columns only.

**Cherry-pick follows Iceberg Java 1.12's `CherryPickOperation` (#1265).**
`CherryPick` fast-forwards `main` when the picked snapshot's parent is its
head. Otherwise it commits the picked snapshot's own changes on top of
`main`: an `append`'s added data files, or a dynamic partition overwrite's
(`replace-partitions=true`) added and removed data files. It refuses
anything else, a snapshot `main` already holds or was picked from, a
`wap.id` already published, and an overwrite whose partitions `main` has
changed since. The summary is computed as every commit's is, plus
`source-snapshot-id` and `published-wap-id`. Releases up to 0.4.0 reused the
picked snapshot's manifest list instead, so `main` became the table as the
picked snapshot saw it: what `main` had gained since that snapshot's parent
was dropped, and what a rollback had removed came back. Deviations from
Java:

- Java chooses between the cases once, from the table when the operation is
  built. EW chooses at every commit attempt, so a retry after a concurrent
  commit may fast-forward where the first attempt could not, or the reverse.
- It commits to `main` only, as Java's `ManageSnapshots.cherrypick` does.
- A snapshot those releases recorded as picked (`cherry-pick-snapshot-id`)
  is not picked again.
- When expired snapshots break `main`'s history, Java checks only what it
  can still reach. EW refuses a pick it cannot check: one no newer than the
  oldest snapshot `main` still reaches (it may be an ancestor behind the
  gap), and a dynamic overwrite with no parent, whose check covers the whole
  history.

**Views, materialized views.** Not implemented.

**Table encryption.** Not implemented. A table with `encryption-keys`, a
snapshot with `key-id`, a manifest or data file with `key_metadata` are
refused (`UnsupportedTableFeatureException`) by scans and commits.

### Commits

`ICatalog.CommitTableAsync(baseTable, newMetadata)` commits optimistically:
it fails with `CommitFailedException` when the table moved on after
`baseTable` was loaded. `CatalogCommitExtensions.CommitWithRetryAsync`
reloads and re-applies the change, with Iceberg Java's `commit.retry.*`
limits. `FileSystemCatalog` and `FileSystemTables` commit by creating
`v<N+1>.metadata.json` with an atomic create-if-absent. `version-hint.text` is only a hint: loads walk
past a stale one and fall back to listing when it is missing or
unreadable. Gaps:

- Conflict validation is opt-in, as in Java (#1065, #1105; above). Without
  it, a change only refuses to remove a file the table no longer holds
  (`CommitValidationException`), so an overwrite or delete commits over a
  concurrent append that added rows its filter would have matched.
  `IcebergTable`'s row-level writes turn it on at their isolation level.
- **Commit attempts' manifests (#1176).** A snapshot producer's `CommitAsync`
  records every manifest and manifest list its attempts write, and once the
  commit ends deletes the ones the table can't be using:
  - committed: everything but the committed snapshot's manifest list and the
    manifests it names, whichever attempt landed (after a REST reconcile too);
  - known not to be written (#1123's rule: a failure before the catalog call,
    or an `ICleanableFailure` from it): everything;
  - unknown: everything but the final attempt's list and the manifests it
    names. That attempt may have been written, and every earlier one was
    refused. **Differs from Java**, which deletes nothing here.
  - A manifest handed to `RewriteManifests.AddManifest` is copied, and never
    deleted. Java's merging producers also delete a caller's appended
    manifest once a merge folds it away; EW has no `appendManifest`.
  - Only the commit's own attempts count: what `ApplyAsync` wrote when the
    caller called it before `CommitAsync` is never deleted, since the caller
    may have committed it.
  - Not covered, and left to `DeleteOrphanFiles`: a caller's own retry loop
    over `ApplyAsync` (`CatalogCommitExtensions.CommitWithRetryAsync`), and
    the Delta UniForm converter, which builds new producers each attempt.
  - Best effort, as #1123's cleanup is: no cancellation token, a delete that
    fails is ignored, and the commit's result or exception is unchanged.
- Over REST, a commit carries the requirements Iceberg Java derives from its
  updates, and an operation can add its own
  (`CommitTableAsync(baseTable, newMetadata, requirements)`). A snapshot
  expiration asserts every ref it was planned from, and `main` even when it
  is absent (#1161). These assert each ref's snapshot id and that it
  exists, nothing more. So a commit that lands after the plan and moves,
  creates under a planned name, or removes a ref (a rollback, an append, a
  ref moved to a newer snapshot) fails the commit, and the expiration
  replans. A change to retention alone is not caught: a ref's
  `max-ref-age-ms`, `min-snapshots-to-keep` or `max-snapshot-age-ms` set
  without moving it, or the table's `history.expire.*` properties. REST has
  no requirement on ref retention or on properties, so the stale plan still
  removes what the new settings would keep, for example an aged-out tag
  whose age limit was just extended. Nor is a change of a ref's type: a
  branch replaced by a tag at the same snapshot, or the reverse, passes the
  assert, though retention treats the two differently. A branch keeps its
  ancestors; a tag keeps only its snapshot. Refs are read as Java's parser
  reads them: metadata with no `refs` field (v1 writers older than refs)
  has `main` at its current snapshot, and an empty `refs` map stays empty.
  So a v1 table that lists `refs: {}` has `main` asserted as absent, as
  Java's server holds it. Java derives only `assert-table-uuid` for an expiration, and
  Java's server drops a ref left dangling by a removed snapshot. So without
  the asserts, a rollback onto an expiring snapshot would lose `main`. A
  ref created under a **new** name on an expiring snapshot after the plan
  is not caught: a requirement can't name a ref that did not exist yet, and
  REST has no requirement that no other refs exist. The server then drops
  that ref with the snapshot, and the committed metadata doesn't show that
  it ever existed. `FileSystemCatalog`, `InMemoryCatalog` and
  `FileSystemTables` replace the whole metadata against the base version,
  so they refuse any concurrent commit and have no such gap.
- A commit is checked against the base's metadata version and table UUID.
  A drop and re-create that lands between that check and the
  create-if-absent is not detected.
- A Hadoop-layout commit whose create of `v<N+1>.metadata.json` doesn't say
  whether it landed reads the version back (#1181). It can throw after the
  request was sent, or report "already exists" when an S3 or Azure SDK
  re-sent a PUT whose reply was lost. This commit's bytes are a commit;
  another writer's are `CommitFailedException`. An absent version after a
  throw, or one that can't be read, is `CommitStateUnknownException`, and
  the files the commit wrote are kept. A create of version 1 that reports
  "already exists" is likewise the table it created when v1 holds its bytes.
- A drop can't be made conditional on concurrent commits in the Hadoop
  layout; only a tombstone version, which other Hadoop-catalog readers would
  see as a broken table, could do that. So `FileSystemCatalog` narrows the
  window: a drop deletes versions until a listing finds none, and gives up
  with `CommitFailedException` after 5 rounds. A commit that publishes after
  the last check still re-creates the dropped table at its version. Iceberg
  Java's Hadoop catalog doesn't guard drop either. Use a catalog with
  server-side commits (`RestCatalog`) when drops race with writers.
- Only uncompressed `v<N>.metadata.json` is recognised, not
  `v<N>.gz.metadata.json`, and not the `<NNNNN>-<uuid>.metadata.json` names
  of catalogs that don't use the Hadoop layout.
- `DropTableAsync` and `PurgeTableAsync` delete what the table's metadata
  references, not what a listing of its directory finds (#983). A drop
  deletes the version files, the hint, and the manifest lists, manifests and
  statistics files, and keeps data and delete files. A purge deletes those
  too, as Iceberg Java's `CatalogUtil.dropTableData` does. Both delete only
  files under the table's location. A purge reports any other referenced file in
  `PurgeResult.FilesOutsideTable` and leaves it in place. Neither deletes a
  file under the table's directory that no metadata references, such as one
  a failed commit left behind, and neither removes empty directories. If a
  manifest list or manifest is missing or unreadable, a purge refuses before
  deleting anything; a drop without `purge` skips it. A purge that races a
  commit leaves the files that commit added.
- A purge reads every manifest twice: once to check that the table can be
  purged in full, and again to delete the files each one lists, a few
  manifests at a time (#1027). That bounds its memory by the table's
  manifests rather than its data files, but `PurgeResult.DeletedFileCount`
  counts a data or delete file once for each manifest that lists it. A
  manifest that disappears between the passes (a concurrent snapshot expiry
  can delete one) is skipped.
- A purge that fails partway through can't be resumed (#1029). It removes
  the table's version files and hint first, so that a failure can never
  leave a live table that references deleted files, and only then deletes
  the files the metadata references. If one of those deletes fails (a
  backend error, a cancellation, a crash), the table is already gone:
  `PurgeTableAsync` and `DropTableAsync` throw `NoSuchTableException`, and
  the files not yet deleted stay on storage with nothing referencing them.
  Only a listing of the table's location finds them.
- `RenameTableAsync` throws `NotSupportedException`, as Iceberg Java's
  `HadoopCatalog` does (#983). In the Hadoop layout a table is its directory.
  A rename that moved no files would leave the table's manifests and data in
  the old directory, which a later table of that name also uses; that
  table's drop would delete them (Java's Hadoop catalog deletes the whole
  directory, even without `purge`). Moving them means rewriting every
  manifest list and manifest. Catalogs that keep the table pointer
  elsewhere (JDBC, Hive, REST) rename by moving the pointer and keep the
  table's location; see #1026 for where `FileSystemCatalog` goes from here.

### Correctness / interop issues

The divergences from Iceberg Java, Spark and the other readers are listed
with each feature at the start of this section.

---

## Expressions

### Missing features

**Write-time expressions** (`delta.constraints.*`, `delta.invariants`,
`delta.generationExpression`) are evaluated by `DeltaConstraintEnforcer` and
`DeltaGeneratedColumns`; a violation, or an expression that cannot be parsed
or evaluated, refuses the commit. `AddConstraintAsync` /
`DropConstraintAsync` (#565) follow Spark 4.0. Which write paths evaluate
them is under
[Delta Lake](#delta-lake). Rows an UPDATE did not change are not
re-checked, so an UPDATE does not fail over existing rows another engine
wrote.

**NOT NULL is enforced against the table's schema** (`DeltaNotNullEnforcer`,
#514) on `WriteAsync`, the transactional append, create-with-data,
`WriteDataFilesAsync`, and `UpdateAsync` / `UpdateRowsAsync` post-images,
with `DELTA_NOT_NULL_CONSTRAINT_VIOLATED`. It also checks NOT NULL inside
arrays and maps, which Spark refuses to create
(`DELTA_NESTED_NOT_NULL_CONSTRAINT`), so EW can refuse a null element Spark
would write. Files a host commits through the commit seam are not checked
for nulls.

**Gaps inside the parser and registry** (each refused by name, never
answered wrongly):

- The timezone for temporal conversions is fixed at UTC
  ([#133](https://github.com/clast-project/engineered-wood/issues/133)).
- `INTERVAL` literals, the `Y` and `S` literal suffixes, subqueries, window
  functions and `*` are not parsed. `current_date` / `current_timestamp` are
  deliberately absent (Delta forbids non-deterministic expressions in
  constraints and generated columns).

**No row-level post-filter on the Parquet or Delta read paths.** Both
filters are superset-safe: surviving batches still contain non-matching
rows, which the caller must filter. `ArrowRowEvaluator` is used by Delta
DML and `LanceTable.ReadAsync`, not by either reader.

**Dictionary-page pruning needs `encoding_stats`.**
`ParquetReadOptions.FilterUseDictionaries` (default true, #57) rules out a
row group when an equality or IN value is absent from a chunk's dictionary,
but only for chunks whose `encoding_stats` prove every data page is
dictionary-encoded; files without them (e.g. arrow-rs output) are not
pruned. On object storage it adds GETs (sent concurrently); set it false
where GETs are rationed. Dictionaries never reach Arrow, so they do not
speed row-level filtering.

### Correctness / interop issues

**Clock words have a different scope in Delta and Iceberg.** Spark reads
`CAST('now' AS TIMESTAMP)`, `CAST('today' AS DATE)`, `yesterday` and
`tomorrow` once per query. Both formats resolve them with `SparkClockWords`
(now in `EngineeredWood.Expressions`) before anything evaluates them, but at
different points:

- **Delta: once per operation.** `DeltaTable` pins an instant for the async
  flow when an operation starts (`OperationClock` in
  `EngineeredWood.DeltaLake.Table`, #801). A read, a DML statement or a
  MERGE shares it with the CHECK constraints and generated columns it
  evaluates. A Delta read plans and reads in one call, so the operation and
  the scan are the same thing.
- **Iceberg: once per plan.** A read is two public calls, planning and then
  reading (`TableScan`, then `IcebergTableReader`), and `IcebergTable` has
  no filtered read, so the first place to see the filter is planning, which
  is below `EngineeredWood.Expressions.Arrow`. `TableScan.PlanFilesAsync`
  reads the instant and resolves the filter, so every task's residual carries
  it, however many reader calls read the plan (#1117). A row-level DELETE
  or UPDATE reads its own instant before it plans (#1107).

As a result, two Iceberg plans made for what the caller thinks of as one
query see two instants. Each format also has its own internal test clock
(an `OperationClock` in each assembly). A common approach, such as one
clock both formats read or an instant the caller passes in, is still open.

**Spark refuses an `IN` list whose members share no type; EW answers.**
`a IN (bl)` is an analysis error in both Spark dialects, and `bl IN
('true')` is one under the legacy dialect (Spark's string promotion excludes
boolean and binary). EW has no analysis phase and evaluates both. Closed as
not adopted
([#261](https://github.com/clast-project/engineered-wood/issues/261));
pinned by the `string-coercion` group of `spark-expression-corpus.json`.
