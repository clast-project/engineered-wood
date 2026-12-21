# Iceberg v3: inventory, gaps and implementation plan

Status: proposal, 2026-11-25. Baseline: `main` @ ef5c8c7f. Phases 0-4 (#953-#957) and Delta UniForm (#490) are
done, as of 2026-12-21; phase 5 (#958) is open. §1 describes the code at the baseline, not as it is now: for that,
see `ARCHITECTURE.md` and the Iceberg section of `known-issues.md`.

Research notes behind this plan (written by agents and not reviewed line by line, so check anything
marked "from memory" before code relies on it):

- [iceberg-v3-research/iceberg-v3-spec-digest.md](iceberg-v3-research/iceberg-v3-spec-digest.md): spec
  requirements by feature, with the DV byte layout, row-lineage rules, Appendix C/D mappings and spec
  changes since 1.12.0.
- [iceberg-v3-research/iceberg-v3-ecosystem.md](iceberg-v3-research/iceberg-v3-ecosystem.md): v3 status
  in Java/Spark/pyiceberg/rust/go/DuckDB/Trino, known interop pitfalls, and which oracles are on this machine.
- [iceberg-v3-research/ew-reusable-inventory.md](iceberg-v3-research/ew-reusable-inventory.md): what
  Parquet, Delta, Avro, Expressions and storage already provide, with file:line references.

**Target:** read every v1-v3 table that Spark 4.1 / Iceberg 1.12 writes, correctly. Append to v3 tables,
and do row-level DML on them (deletion vectors and copy-on-write), so that Spark, pyiceberg and DuckDB
read the results back identically. Refuse anything unsupported with a clear error and never misread it.

---

## 1. What we have today

`src/EngineeredWood.Iceberg` is about 3.4k lines, depends on Core, Avro and Expressions, and handles
**metadata only**. Nothing in it reads or writes data files.

| Area | State | Notes |
|---|---|---|
| Type model | Mostly there | Every v3 type is modelled, including variant, geometry(C), geography(C,A), timestamp(tz)_ns and unknown, and they round-trip through JSON. Defaults are kept as raw `JsonElement`, with no typed parse or validation. |
| Table metadata JSON | Partial | Missing: `statistics`, `partition-statistics`, `encryption-keys`, snapshot `key-id`, `stats-fields` (new on main), and partition/sort `source-ids`. There is no unknown-field passthrough, so **rewriting another engine's metadata drops these fields**. Nothing checks `format-version`, so a v4 table would be opened. |
| Row lineage | Fields only | `next-row-id`, `first-row-id`, `added-rows` and `first_row_id` exist in the model. No commit assigns or advances them, and the manifest codec writes none of them. |
| Manifest codec (`ManifestIO`) | **Not conformant** (#586) | Decodes by position against EW's own schema and refuses any other writer schema (#775). Writes an empty `partition` record and no bounds, nan counts, `equality_ids`, `referenced_data_file`, `content_offset/size`, `key_metadata` or v3 fields. Manifest-list `partitions` is written null. No OCF header metadata. Cannot read v1. |
| Commits | **Unsafe** | `FileSystemCatalog` overwrites `vN.metadata.json` and `version-hint.text` unconditionally, so two writers can each lose the other's commit. `TableOperations` rewrites manifests through the lossy codec. Planning and commits silently `continue` past a missing manifest, so a table reads as smaller than it is. |
| Scan planning | Toy | Prunes only on bounds built in-process. Ignores partition summaries and partition values (no transform evaluation). Returns every delete file, with no matching by sequence number, partition or referenced file. Uses the current schema even when time-travelling. |
| Transforms | Data only | No murmur3_x86_32 bucket, truncate or temporal evaluation, and no predicate projection. |
| Catalogs | In-memory and Hadoop-layout filesystem | No REST client. |
| Snapshot maintenance | Expire snapshots (Java 1.12 retention, #1158), orphan-file removal (#1159), refs, time travel | |
| Tests | Unit only | Nothing is checked against another engine, and there are no foreign fixtures. |

Building blocks elsewhere in the repo (details in the inventory note):

- **Parquet.** Reads and writes field ids on every node. `WrittenMetadata` gives per-leaf min/max/null/nan/value
  counts and sizes. Also present: TIMESTAMP(NANOS); variant read and write including shredding (interop-tested);
  `IExcludedRows` row exclusion; row positions.
  *Gaps:* GEOMETRY/GEOGRAPHY, and a public rolling writer. (Projection by nested field id was one; item 9's first PR
  closed it with `ColumnSelection.ByFieldIds` and `SchemaDescriptor.FindFieldId`.)
- **Delta.** The DV roaring code serializes the *same* portable 64-bit layout Iceberg uses, with the same
  big-endian length + CRC-32 framing, **and the same magic**: Delta's `1681511377` is `0x6439D3D1`, stored
  little-endian as `D1 D3 39 64`. So a Delta DV blob *is* an Iceberg `deletion-vector-v1` blob. The only
  difference is the container: Delta's `.bin` has a leading version byte (hence Databricks' `content_offset=1`),
  while Iceberg normally uses Puffin. (Checked in `DeletionVectorBuilder.cs` / `DeletionVectorWriter.cs`;
  the inventory note says the magic differs, which is wrong.)
  The row-tracking model matches row lineage, and `IcebergCompat` already uses the reserved lineage field ids.
  The table layer (plan → read pipeline → transaction/OCC → DML modes) is the template to mirror.
- **Avro.** Resolves a writer schema against a reader schema (validated against fastavro).
  *Gaps:* `field-id` attributes are dropped on parse and on write, and there is no custom OCF header metadata.
- **Storage.** `TryWriteAllBytesAsync` is a real atomic create-if-absent on local, S3, Azure and GCS, which is
  exactly what a Hadoop-style metadata commit needs.
- **Not present anywhere:** a Puffin reader or writer, and murmur3_x86_32 (ORC has only x64_128).

## 2. What the spec requires, in brief

The digest is the reference. These are the v3 obligations most likely to bite:

1. **Row lineage is mandatory.**
   - Every v3 snapshot carries `first-row-id` and `added-rows`, and commits advance `next-row-id`, on every branch.
   - Manifest-list `first_row_id` (520) is assigned to data manifests that lack one.
   - Entries that are not ADDED must have `first_row_id` (142) materialized.
   - The first commit after a v2→v3 upgrade assigns ids to *every* carried-over manifest.
   - A retry must recompute all of this.
   - Rewrites (compaction, copy-on-write, MERGE) must physically write the old `_row_id`. They null
     `_last_updated_sequence_number` for modified rows and copy it for unmodified ones.
2. **Deletion vectors replace position deletes.**
   - New position-delete files are prohibited in v3.
   - A data file has at most one DV per snapshot. A new DV must absorb the existing DV and any v2 position
     deletes, and the old entry is removed in the same commit.
   - Removing a data file removes its DV.
   - Readers ignore position deletes for any file that has a DV.
   - Read the blob by `content_offset`/`content_size_in_bytes`, not via the Puffin footer: Databricks
     IcebergCompatV3 DVs live in Delta `.bin` files.
3. **Defaults.** A field id missing from a data file resolves in this order: identity-partition constant,
   then name mapping, then `initial-default`, then null. Writers apply `write-default`. Struct defaults are
   `null`/`{}` only, and variant/geo/unknown default to null.
4. **Types.**
   - ns timestamps are converted to µs before bucket hashing.
   - Bounds are decoded by length after a type promotion (date → timestamp_ns).
   - Variant and geo allow only the `void` transform.
   - Variant and geo bounds have their own encodings.
5. **Equality deletes are still legal in v3.** Readers must apply them (data seq < delete seq, scoped by partition).
6. **Encryption keys, `source-ids` and `stats-fields`** must at least be preserved, and refused when they
   would change semantics: an encrypted table must not be read as plaintext.

## 3. Gaps, prioritized

Priorities: **P0** = a correctness or safety hole, or a blocker for everything else. **P1** = needed to read
real v3 tables. **P2** = needed to write v3. **P3** = row-level DML. **P4** = maintenance and breadth.
**P5** = niche.

| # | Gap | Pri | Why |
|---|---|---|---|
| G1 | Non-atomic `FileSystemCatalog` commit; no OCC or retry | P0 | Silent lost updates today |
| G2 | Missing manifest silently skipped in plan and commit | P0 | Reads return wrong (smaller) results |
| G3 | Metadata JSON drops unknown and unmodelled fields on rewrite; no `format-version` > 3 refusal | P0 | A commit corrupts other engines' tables |
| G4 | Lossy, self-only manifest codec (#586), including no v1 | P0 | Blocks every foreign table; commits corrupt them |
| G5 | No single-value binary (Appendix D) or JSON single-value codecs | P0 | Bounds, partition tuples, defaults and summaries all depend on them |
| G6 | No interop oracle or fixture corpus | P0 | "Production-quality" can't be shown without it |
| G7 | Transforms not executable (bucket/murmur3, truncate, temporal incl. ns); no predicate projection | P1 | Partition pruning, and writing partitioned tables |
| G8 | Scan planning: partition-summary and partition pruning; correct delete-file matching; snapshot schema | P1 | Correct, efficient reads |
| G9 | No data read path: id-based nested projection, name mapping, defaults, promotion, identity constants | P1 | The core of a reader |
| G10 | No Puffin or DV reader; no v2 position-delete or equality-delete application | P1 | v3 tables in the wild carry DVs |
| G11 | Row-lineage read columns `_row_id` / `_last_updated_sequence_number`, plus `_file`, `_pos`, `_spec_id`, `_partition` | P1 | Required by spec for readers that expose them; needed by rewrites |
| G12 | No data write path: field-id Parquet, Iceberg metrics (truncation, metrics modes), partition fan-out, rollover | P2 | Append |
| G13 | Commit producer: append, overwrite, delete-files; summaries; lineage assignment; conflict validation; retry recompute | P2 | Append, done right |
| G14 | Schema evolution with defaults; v2→v3 upgrade | P2 | Common v3 workflow |
| G15 | REST catalog client | P2 | Production deployments (Polaris, Unity, Glue, S3 Tables), and how DuckDB writes |
| G16 | DV/Puffin writer and DV merge rules | P3 | Merge-on-read DELETE/UPDATE/MERGE |
| G17 | DELETE/UPDATE/MERGE (DV and copy-on-write modes) with lineage carry-over and isolation checks | P3 | Row-level DML |
| G18 | Expire snapshots aware of delete and Puffin files; orphan removal; compaction carrying lineage; rewrite manifests; merge manifests at commit | P4 | Operating a table |
| G19 | Partition statistics (v3 `dv_count`) and table statistics (Puffin theta) | P4 | Preserve at P0; write later |
| G20 | Variant bounds; ORC/Avro data files (EW has both codecs) | P4 | Breadth |
| G21 | Geometry/geography: Parquet logical types, geo bbox bounds | P5 | Rarely deployed; Parquet work first |
| G22 | Encryption | P5 | Refuse cleanly now (P0, part of G3); implementing it is a project of its own |
| G23 | Equality-delete *writing* | P5 | Streaming writers' need; v4 forbids it |
| G24 | Multi-arg transforms | P5 | Preserve and refuse to evaluate; none exist yet |

## 4. Implementation plan

Work lands in reviewable PRs, roughly one per bullet. Phases overlap where noted.

### Phase 0: make it safe and lossless (G1-G6), #953

1. **Commit safety.**
   - `FileSystemCatalog` writes `vN+1.metadata.json` with `TryWriteAllBytesAsync`; losing the race throws
     `CommitFailedException`. `version-hint.text` stays a best-effort hint, and readers fall back to listing.
   - Add Iceberg-style update requirements (`assert-ref-snapshot-id`, `assert-current-schema-id`, …) and a
     retry loop in `TableOperations`, mirroring Delta's `LogCommitter`.
   - Any missing manifest or manifest list throws.
2. **Metadata JSON.**
   - Model `statistics`, `partition-statistics`, `encryption-keys`, `key-id`, `source-ids`, `stats-fields`.
   - Keep unknown top-level, snapshot and field properties through a round-trip.
   - Accept `decimal(P, S)` with or without whitespace.
   - Refuse `format-version` ≥ 4.
   - Refuse to read data from a table with `encryption-keys`, or a snapshot or file with `key-id`/`key_metadata`.
3. **Avro.** Preserve `field-id`, `element-id`, `key-id` and `value-id` on parse and write, and support
   OCF header metadata on read and write. The Avro package gets a small API addition.
4. **Manifest codec rewrite (#586).** This is the largest Phase 0 item.
   - Decode by **field id** against the file's own writer schema, using `SchemaResolver`, so manifests from
     Java, pyiceberg, rust and go all read.
   - v1 manifests get sequence-number 0 and inheritance from snapshot ids.
   - Decode the partition tuple using the spec id from the header or the manifest list.
   - Encode the full v2 and v3 schemas, including `partition` typed by the spec, bounds, every metric and all
     v3 fields. Write header metadata: `schema`, `partition-spec`, `partition-spec-id`, `format-version`, `content`.
   - Write manifest-list partition summaries.
   - Rewrite a manifest only if every field round-trips. Otherwise carry the manifest forward, or refuse.
   - Then drop the #775 refusal.
5. **Value codecs.** Appendix D single-value binary for every type (including bounds decoded by length after
   promotion) and JSON single-value serialization (defaults, partition stats). Typed `LiteralValue`s, with an
   ns timestamp literal (Expressions currently has none). Bounds decoded from manifests feed the existing
   `StatisticsEvaluator`.
6. **Oracles and corpus.** Per-commit tiers run without a JVM; Spark runs nightly. Each tier copies
   `test/Shared/InteropDriver.cs`, and `EW_REQUIRE_ICEBERG_*` turns its skips into failures in CI.

   | Tier | Role | Cadence | v3 coverage (from the ecosystem note; verify in the spike) |
   |---|---|---|---|
   | **iceberg-go** 0.7/0.8, a small Go CLI driver built once | Live foreign **writer and reader**, the main per-commit oracle | Per commit | Writes DVs (partitioned too), row lineage, defaults, multi-arg transforms, Puffin. Reads shredded variant and WKB geo. **Doesn't write** shredded variant or geo stats. Go 1.x is installed here. |
   | **DuckDB** 2.0 `iceberg_scan` | Reader of EW-written tables | Per commit | Reads DVs, lineage, variant, ns timestamps and defaults. Writes need a REST catalog, so its writes join the REST tier (item 15). The venvs have DuckDB 1.5.5, so this needs an upgrade. |
   | **pyiceberg** 0.12 + sqlite SqlCatalog | Reader of EW-written tables | Per commit | Reads DVs and geo; no variant. Measured: a scan can't select `_row_id`, refuses equality deletes, and its default file IO can't open `file:///C:/` locations (the tier uses FsspecFileIO). Can't write v3, but **writes v2**, so it's the v2 writer oracle. |
   | **iceberg-rust** 0.11 (Rust driver, or `pyiceberg-core`) | Writer of a committed corpus (`TestData/corpus/iceberg-rust`), no live tier (#954) | Once | Reads DVs and lineage. Known promotion/default bugs (#3387, #3404, #3261), so a disagreement is weaker evidence: its corpus carries pyiceberg's and DuckDB's scans too. Write side lags: appends only, no DVs or delete files. Its v2/v3 manifests declare the v3-only fields (#3399). |
   | **Spark 4.1 + Iceberg 1.12** | Generates the committed corpus; live round-trips | Nightly | The only writer of everything: shredded variant, MoR and CoW UPDATE/MERGE, v2 position deletes, geo, compaction carrying lineage. Equality deletes go through the Java API. |

   - A committed corpus, generated by the Spark driver: partitioned (every transform), DVs (including several
     in one Puffin file), v2 position deletes and equality deletes, a v2→v3 upgraded table, schema evolution
     with defaults, unshredded and shredded variant, branches, and a compacted table carrying lineage.
     A second, smaller corpus comes from iceberg-go, so a Java quirk can't be mistaken for the spec, and a third from
     iceberg-rust (appends only: v1-v3, identity, bucket, truncate and time partitions, schema evolution, defaults, lineage).
   - Vendor Java's DV blob and Puffin test vectors.
   - Start with a spike: confirm that iceberg-go's local-filesystem catalog and `file://` paths work on Windows
     (sql catalog with sqlite), and that the claimed v3 write features actually produce tables Spark reads.
   - Coverage gaps without Spark per commit: shredded-variant writes by others, CoW/MERGE written by others, and
     geo. The committed corpus covers the read side of those. Only EW-write → Spark-read of those features
     waits for the nightly run.

**Exit:** EW reads the manifests of every corpus table losslessly. Committing an append to a Spark-written table
leaves Spark reading identical rows and identical other metadata. Two concurrent EW committers never lose a commit.

### Phase 1: a correct v1-v3 reader (G7-G11), #954

7. **Transforms.**
   - murmur3_x86_32 bucket with the per-type rules, checked against the Appendix B vectors.
   - truncate, and year/month/day/hour including ns.
   - Inclusive and strict predicate projection through each transform.
   - Unknown transforms are ignored for filtering but still used for partition equality.
8. **Planner.**
   - Manifest pruning by partition summaries, then file pruning by partition tuple plus metrics.
   - Use the snapshot's schema when time-travelling.
   - Delete index: equality deletes by sequence number and partition; position deletes by sequence number,
     partition and `referenced_data_file`; a DV overrides position deletes.
   - The output is `FileScanTask(data file, deletes, residual)`, the equivalent of Delta's `PlannedFile`.
9. **New `EngineeredWood.Iceberg.Table` project** (Parquet + Iceberg), mirroring `DeltaLake.Table` and `Lance.Table`.
   - Parquet gains an id → nested-path resolver and projection by field id. This is the main Parquet change.
     *Done:* `SchemaDescriptor.FindFieldId` (its `SchemaNode.Path` names a node unambiguously, dots and all), and
     `ColumnSelection.ByFieldIds`, which every read method and `ParquetScan.Selection` take.
   - Iceberg projection: id match → rename; missing id → identity partition constant / name mapping
     (`schema.name-mapping.default`) / `initial-default` / null; type promotion.
     *Done:* `IcebergTableReader` (namespace `EngineeredWood.Iceberg.Data`, since
     `EngineeredWood.Iceberg.Table` is a class) reads every Spark-corpus snapshot without deletes
     row-identical to Spark, variant columns included (#1059: Arrow's variant extension, shredding reassembled), promoted columns included (int to long, float to double, decimal precision, and v3's
     date to timestamp/timestamp_ns, where a date the type cannot hold fails the read). As Iceberg Java does, an identity-partition value wins even over a column the
     file holds, and a file with ids never consults the name mapping. Java's positional fallback ids for a file
     with neither are not in the spec, and not done.
   - Residual evaluation with `ArrowRowEvaluator`.
     *Done:* each task's residual is evaluated per batch under `SparkFunctionRegistry` (Spark's casts, which the
     planner's literal conversions follow), and every Spark-corpus snapshot under each of the corpus's filters reads
     row-identical to Spark (`rows_by_filter`). A uuid reads as `fixed_size_binary(16)`, so a canonical UUID literal
     compared with it is taken as its bytes, which order unsigned as Spark's text does; any other literal against a
     uuid is refused, as is any use but a null test of a `time`, `timestamp_ns` or `timestamptz_ns` column. Names
     resolve case-sensitively, as Iceberg's do (the evaluator sees positional names).
10. **Deletes.**
    - Use the shared position-delete bitmap (see §6). Iceberg adds only the Puffin container, and reading by
      offset and length means Databricks-style DVs inside Delta `.bin` files work unchanged.
    - A Puffin reader for statistics. The footer payload is uncompressed or LZ4 (a single frame); `zstd` is valid
      only as a *blob* codec, alongside `lz4`, so a zstd-compressed footer is refused rather than accepted. DVs
      are read by offset and length.
    - v2 position-delete files and equality deletes (anti-join on field ids) feed `IExcludedRows` and a row mask.
    *Done (DVs):* `EngineeredWood.TableFormat` opens with `DeletionVectorBlob` (length, magic, CRC, bitmap), which
    Delta's file-backed DVs now decode through too. `PuffinReader` reads the footer (plain or LZ4; an unknown flag is
    refused, as Java refuses it) and `lz4`/`zstd` blobs, checked against Java's vectors and every corpus DV. The
    reader applies a task's DV through `ParquetScan.ExcludedRows`, after Java's checks (referenced data file,
    offset and size present, cardinality = `record_count`); Spark's and iceberg-go's DV tables read as they did.
    *Done (position deletes):* Parquet position-delete files are read as Java's `BaseDeleteLoader` reads them: the
    rows whose `file_path` is the data file's location, file-scoped or partition-scoped alike, with `file_path =
    location` pruning row groups; the positions of all of a task's files go into one bitmap and through the same
    `ExcludedRows` path. A negative or null position is refused, as Java's bitmap refuses it. Spark's `v2_posdel`,
    `v1_v2`, `spec_evo` and `v2_to_v3` (before its upgrade) now read as Spark read them. Avro and ORC delete files
    are read too (#1243), scanned whole.
    *Done (equality deletes):* as Java's `DeleteFilter` applies them: files grouped by their `equality_ids`, each
    read by field id at the read type (promotion included, no name mapping), and a row deleted when its values of
    one group's fields equal a delete row's, compared as Java's `StructLikeSet` does (null equals null, NaN equals
    NaN, `-0.0` is not `0.0`). Equality fields the read leaves out are read and dropped. Spark's `v2_eqdel` and
    `eqdel_ranges` and iceberg-go's `v3_eqdel` now read as their writers read them. Fields nested in a struct,
    geo/variant/unknown fields and delete files without field ids are refused.
11. **Metadata columns.** `_file`, `_pos`, `_spec_id`, `_partition`, `_row_id` and `_last_updated_sequence_number`,
    with inheritance (`first_row_id + _pos`, data sequence number; null before the upgrade).
    *Done:* `MetadataColumns` holds the fields, with the spec's reserved ids; a caller adds them to the schema it
    reads, as Java joins them to a projection, and `IcebergTableReader` fills them. `_pos` counts deleted rows;
    `_partition` is Java's union of every spec's fields, null in an unpartitioned table (and typed as Arrow's null
    type, since an Arrow struct must have a field). A stored lineage value wins over the inherited one, and a file
    with no `first_row_id` reads both lineage columns as null whatever it stores, as Java's Parquet reader does.
    Every Spark capture's `metadata_columns` and `lineage`, and iceberg-go's lineage columns, read identically.
    Not done: `_deleted`, the changelog columns, and filtering on a metadata column.

**Exit:** every corpus table reads row-identical to Spark, including deletes, defaults, promotions, lineage
columns and time travel. Pruning counts are reported and tested.

### Phase 2: v2 + v3 writer and append (G12-G15), #955

12. **Data writer.**
    - Parquet with Iceberg field ids. Name the list element `element`, as Java does.
    - Iceberg metrics from `WrittenMetadata`: binary bounds, truncation to 16 chars or bytes, `write.metadata.metrics.*` modes.
    - Partition fan-out by transform; target file size via a public rolling writer (lift Delta's `RollingDataFileWriter`).
    - New rows get null or omitted lineage columns.
13. **Snapshot producer.**
    - Fast-append, overwrite (by filter or files) and delete-files, with spec summary fields.
    - Row-lineage assignment: snapshot `first-row-id`/`added-rows`, manifest `first_row_id`, materialized
      `first_row_id` on rewritten entries, `next-row-id` advance, the upgrade case.
    - Recompute the manifest list on retry.
    - Conflict validation like Java's (`validateAddedDataFiles`, `validateNoNewDeletes`), with snapshot and
      serializable isolation.
14. **Schema and spec evolution.**
    - Typed defaults: validate `initial-default` is fixed once set, apply `write-default` on write.
      *Done:* defaults are checked against their types when metadata is loaded. `SchemaUpdate` adds columns with
      defaults and changes `write-default`s, following Java's `UpdateSchema` and `Schema.checkCompatibility`.
      Spark, pyiceberg and DuckDB read the initial- and write-defaults of a table EW wrote (#1067).
    - `UpgradeFormatVersion(3)`.
      *Done:* the catalogs create a table at its `format-version` property and store no reserved property;
      `PropertiesUpdate` upgrades a table when `format-version` is set, through `TableMetadata.UpgradeFormatVersion`,
      as Java's `replaceProperties` does. Spark reads the row lineage of a table EW upgraded (#1067).
    - Partition evolution exists already. Check it against the corpus.
      *Done:* `PartitionSpecUpdate` now follows Java's `UpdatePartitionSpec` (names, v1 void vs removal, field and
      spec id reuse, renames, refusals), checked against a Java oracle; every evolved Spark corpus table replays to
      Spark's specs, and the rows EW writes under each spec read back in Spark, pyiceberg, DuckDB and iceberg-go.
      v1 metadata is now written as Java writes it (#1067).
15. **REST catalog client** (`ICatalog`): config, load, create, commit with requirements and updates, and
    OAuth2/token auth. Test against the Iceberg REST fixture container or `iceberg-rest-fixture`. This is an
    independent track that can start as soon as Phase 0 item 2 lands.
    *Done so far:* the commit model (#1068): `TableRequirement`, `TableUpdate` and `TableCommit` read and write the
    REST JSON as Java does, and `TableCommit.Apply` does what Java's REST server does with a commit, checked against a
    Java oracle. `TableCommit.Diff` turns a whole-metadata change into the updates and requirements Java's client
    sends, checked against Java's own operations, and every test commit and corpus version round-trips through it.
    The client (#1069): `EngineeredWood.Iceberg.Rest.RestCatalog`, with Java 1.12's auth (a static token, OAuth2
    client credentials, refresh by token exchange, table-scoped tokens, HTTP basic), checked against transcripts of
    Java's client and against Java 1.12's own REST server (the REST tier), which pyiceberg and DuckDB (per commit) and
    Spark (nightly) write to as well. Each loaded `Table` carries its own `StorageResolver`, the caller's as its
    fallback, and the load response's `config` and `storage-credentials` are kept for #989, which builds storage
    from them.

**Exit:** Spark, pyiceberg and DuckDB read EW-appended v3 tables row-identically, including `_row_id`. Spark can
then commit on top of EW's commits, and EW on top of Spark's. Lineage invariants are checked by a validator
test helper on every commit.

### Phase 3: row-level DML (G16-G17), #956

16. **Puffin writer and DV writer.** One DV per data file. Merge in the existing DV and v2 position deletes, and
    remove the superseded entries. Many DVs can share one Puffin file. Blob properties are `referenced-data-file`
    and `cardinality`, with `snapshot-id`/`sequence-number` set to -1.
17. **DELETE / UPDATE / MERGE.**
    - Chosen by `write.delete.mode`, `write.update.mode` and `write.merge.mode`: merge-on-read writes DVs,
      copy-on-write rewrites files.
    - Copy-on-write and MERGE carry `_row_id` and set `_last_updated_sequence_number` per row.
    - Reuse the shape of Delta's MERGE and its key-range pruning.
    - Concurrency validation: no conflicting DVs for the same file (also avoids Java #17206), and no
      deletes of files we read.

**Exit:** Spark reads identical rows and lineage after an EW DELETE, UPDATE or MERGE in both modes, and EW reads
Spark's. A differential fuzz test runs random DML sequences, alternating engines.

### Phase 4: maintenance and breadth (G18-G20), #957

- Expire snapshots that are aware of delete and Puffin files, plus orphan-file removal. This includes
  deleting the `statistics` and `partition-statistics` files of expired snapshots. Phase 0 (#969) already
  drops their metadata entries, but leaves the files in place.
- Compaction that carries lineage and drops DVs it has applied.
- Rewrite manifests.
- Merge manifests at commit, as Java's merging operations do by default (`commit.manifest-merge.enabled`,
  `commit.manifest.min-count-to-merge`), so a busy table's manifest list stays bounded without maintenance.
- Write partition stats files (including `dv_count`), and keep table statistics. Partition stats: #1170. Table
  statistics (Puffin theta NDV sketches) are written too: `ComputeTableStatistics` (#1239).
- Variant bounds. *Done (#1240):* planning decodes a `variant` column's bounds (an object keyed by normalized path,
  `$['a']['b']`) and prunes `variant_get(v, path, type)`, its `try_` form and the `v:a::type` cast, where the bound's
  Variant type converts to the target type exactly (the rules Delta's variant pruning shares). `FileMetrics` derives
  the counts and bounds from a footer as Java 1.12's `ParquetMetrics` does: checked byte for byte against Spark's
  `variant` and `variant_shred` files.
- Variant writes. *Done (#1252, merged as #1254):* `IcebergDataFileWriter` writes variant columns in Java's Parquet
  layout. Under `write.parquet.shred-variants` it shreds each data file's top-level variants as Java 1.12's
  `VariantShreddingAnalyzer` does, from the file's first `write.parquet.variant-inference-buffer-size` rows, so
  EW-written files carry the bounds above. Rewriting Spark's `variant` and `variant_shred` files gives Spark's metrics
  and footer layout, and Java prunes EW's files by those bounds as it prunes Spark's.
- ORC and Avro data files on read. *Done (#1241):* `IcebergTableReader` reads both as Iceberg Java writes them,
  matched by field id (Avro's `field-id`/`element-id`/`key-id`/`value-id`, ORC's `iceberg.id`) or the name mapping,
  with ORC's type attributes (`iceberg.long-type`, `iceberg.binary-type`, `iceberg.timestamp-unit`,
  `iceberg.struct-type`) and Avro's int-keyed maps (an array of key-value records). Variants read from both (#1242).
  ORC microsecond timestamps decode straight to microseconds, so years past 2262 read. ORC columns whose names differ
  only in case read apart. Neither format has a row index: each is decoded from its start, and deleted rows are dropped
  before any value is converted; equality deletes are applied to the rows read, not pushed down. Spark's `avro_v3`,
  `orc_v3`, `avro_types`, `orc_types`, `avro_variant` and `namemap_avro` (plain Avro added with `add_files`) read as
  Spark reads them. There is no `orc_variant`: Iceberg 1.12's Spark ORC writer fails on a variant. Avro and ORC delete
  files, position and equality, read through the same adapters (#1243): Spark's `avro_v2_deletes` and `orc_v2_deletes`
  (v2 merge-on-read, with equality deletes written through the Java API) read as Spark reads them.

### Phase 5: niche (G21-G24), #958

- Geo needs Parquet GEOMETRY/GEOGRAPHY logical types and geospatial stats first, then the Iceberg mapping and bbox bounds.
- Encryption needs a design document of its own; `doc/encryption-design.md` covers Parquet.
- Equality-delete writing.
- Multi-arg transforms.

### Delta UniForm (#490): after Phase 3, as #1127-#1131

Scheduled once Phase 3 (#956) closed. The decisions are in the #490 comments; it is split into the converter seam
(#1127), full V1/V2 conversion (#1128), incremental conversion and catch-up (#1129), V3 lineage and Puffin DVs
(#1130), and the corpus, nightly lane and docs (#1131). One decision supersedes the DV notes below: Delta DVs,
inline ones included, are copied into real Puffin files under `metadata/` instead of being referenced in place,
because a reader may check the Puffin magic (pyiceberg does).

Once the Iceberg metadata and manifest writers exist, UniForm means generating an Iceberg snapshot from each
Delta commit. The Delta side already enforces IcebergCompatV1-V3. **File-backed** DVs need no rewrite: an Iceberg
DV entry can point straight at the Delta `.bin` (§1), which is what Databricks writes.
- `content_offset` is the descriptor's resolved `offset`, the position of the length prefix. It is 1 only for the
  first DV in a file.
- `content_size_in_bytes` is the descriptor's `sizeInBytes + 8`. Delta counts only magic and bitmap; Iceberg
  counts the 4-byte length and the 4-byte CRC as well.

**Inline** DVs (Z85 in the log; EW inlines any DV of up to 1024 bytes by default) have no file and no length/CRC
framing. UniForm must either write them out as framed blobs in a Puffin file, or make IcebergCompatV3 tables write
file-backed DVs only (inline threshold 0). Check which one delta-spark does before choosing.
Row tracking maps to row lineage (the reserved field ids are already used). Partition values are already
materialized in the data files (#756). UniForm is also the first real second consumer of the shared table code
(§6), so it is a good forcing function for deciding what moves where.

### Ordering and parallelism

```
P0: 1 ─┬─ 2 ─ 3 ─ 4 ─┬─────────────────────────────────────
       │   5 ────────┤
       │   6 ────────┤   (6 starts immediately; corpus is needed by end of 4)
P1:    │             ├─ 7 ─ 8 ─┬─ 9 ─ 11
       │             │         └─ 10
P2:    │             │                 12 ─ 13 ─ 14
       └─ 15 (REST, independent after 2) ──────────────────
P3:                                          16 ─ 17
```

Items 1, 5 and 6 have no dependencies and can start in parallel.

## 5. Decisions (2026-11-25)

1. **REST catalog: in scope.** Item 15 is part of the core plan. It also unlocks DuckDB as a writer oracle.
2. **Shared DV code: yes.** Encodings in Core, shared table-format code in `EngineeredWood.TableFormat`. See §6.
3. **`EngineeredWood.Iceberg.Table`:** a new package for now, alongside the metadata-only `EngineeredWood.Iceberg`.
4. **The writer produces v2 and v3.** Format version is per table: we believe Java still defaults to 2, but
   that is unchecked. What differs:
   - Row deletes: v2 writes file-scoped position-delete files (with `referenced_data_file`); v3 writes DVs.
   - Row lineage and defaults: v3 only.
   - The manifest schema per version: no v3-only fields in v2 manifests, the mistake iceberg-rust #3399 made.

   pyiceberg (which writes v2) is the per-commit v2 writer oracle.
5. **Oracles:** per commit, iceberg-go (writer and reader), DuckDB and pyiceberg, plus a committed
   Spark-generated corpus; live Spark nightly. See item 6.
6. **UniForm: yes.** It is scheduled after Phase 2 (above), and is the first second consumer of shared table code.

Work is tracked on GitHub as one tracking issue per phase, each with a checklist. An item gets an issue of its
own when work on it starts.

| Phase | Issue |
|---|---|
| 0: safe and lossless, oracles | #953 (item 4 = #586) |
| 1: correct v1-v3 reader | #954 |
| 2: v2/v3 writer, append, REST | #955 |
| 3: row-level DML | #956 |
| 4: maintenance and breadth | #957 |
| 5: niche v3 features | #958 |
| UniForm | #490 (AMT: #497) |

## 6. Shared table-format code

**Row-position deletes are already partly shared.**

- `Core/Encodings/RoaringBitmap.cs` (internal, exposed to the format assemblies through `InternalsVisibleTo`)
  parses 32-bit portable Roaring containers. It takes a flag for the spec vs CRoaring cookie variants.
- Lance uses it for `BITMAP` deletion files and bitmap indexes.
- The 64-bit `RoaringPositionBitmap` (Core, formerly Delta's `DeletionVectorBitmap`) is built on it: an
  in-place view implementing `IExcludedRows`. Delta's `RoaringBitmapReader` adds the magic.

**How each format fits:**

| | Position space | Encoding | Container |
|---|---|---|---|
| Delta | 64-bit row index in a file | `MT1d` magic + Roaring64 portable; BE length + CRC only when file-backed | `.bin` with version byte, or inline Z85 (no length/CRC) |
| Iceberg v3 | 64-bit `_pos` in a file | **identical blob** to a file-backed Delta DV | Puffin, or a file-backed Delta `.bin` (UniForm) |
| Iceberg v2 | 64-bit `pos` | Parquet/Avro position-delete *rows* | data-format file |
| Lance | 32-bit row offset in a fragment | CRoaring 32-bit bitmap, or an Arrow `Int32` array | `_deletions/*.bin` / `*.arrow` |

Lance's positions are a subset (a single high key of 0). It currently expands deletes into a `HashSet<int>`
(`DeletionMask`), the cost Delta removed in #610. So all three formats want the same thing: build a
position set from some encoding, then exclude rows with it cheaply during the scan.

**Decision (2026-11-29).** What belongs in Core is decided by what Core *is*, not by how many formats need
a thing. Core holds what is defined without tables: byte encodings with their own specs, compression,
buffers, Arrow helpers, storage I/O and scan budgeting. Nothing in it knows about a snapshot, a data file, a
delete or a commit. Table-format code that Delta and Iceberg share goes in a new assembly instead.

1. **Encoding (Core), done in the first Phase 1 PR.** Delta's 64-bit view, builder and serializer are now
   `EngineeredWood.Encodings.RoaringPositionBitmap`: RoaringFormatSpec's portable 64-bit bitmap, with no
   magic, framing or Delta types. It reads all four of Iceberg Java's DV vectors and re-serializes them byte
   for byte from their positions alone.
2. **Consumption interface (Core), same PR.** `IExcludedRows` moved from Parquet to `EngineeredWood.Scans`.
   It is a file reader's contract, so it cannot live in a table assembly: Parquet would then depend on it.
   Lance's row filter can use it without a Parquet reference.
3. **Shared table-format code: `EngineeredWood.TableFormat`.** A new assembly at the metadata level, depending
   on Core (and Expressions if needed) but **not on Parquet**, referenced by both `EngineeredWood.DeltaLake` and
   `EngineeredWood.Iceberg`. It admits a concept only when it has two real call sites. It opens with the
   `deletion-vector-v1` blob (BE length, magic, bitmap, BE CRC-32), which Delta's file-backed DVs and Iceberg's
   Puffin DVs share, in the Puffin/DV PR (item 10), its first Iceberg caller. Likely next, each when its
   Iceberg PR lands: the "planned file + deletes + residual" scan task (Delta's `PlannedFile`), and
   row-lineage inheritance (`first_row_id + _pos`, data sequence number).
4. **Framing that stays per format.** Delta keeps the magic check and its error codes, the version byte,
   Z85 inline DVs and path encoding. Iceberg keeps Puffin until Delta needs it. Lance keeps the `.arrow` /
   `.bin` choice and stays out of `TableFormat` unless a real overlap appears.

Still open, for when UniForm lands (the first time Delta code calls Iceberg code): whether commit protocols,
OCC, the manifest or metadata-tree model (AMT, #497), lineage assignment, transforms and statistics files
move into `TableFormat`, or whether the Delta and Iceberg assemblies merge. Until then:

- Write the Iceberg pieces with clean, format-neutral seams inside the Iceberg assemblies.
- Build the Iceberg manifest abstraction so that a v4 / AMT root manifest can slot in. Don't bake
  "manifest list + Avro manifests" into the planner's interfaces.
