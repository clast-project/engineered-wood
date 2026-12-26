# Iceberg corpora

Tables written by other engines, committed with what each engine reads back from them. The Iceberg tests
are checked against these files (`Corpus/*Tests.cs`). The Spark captures are also checked against the committed
tables themselves (`SparkCorpusCaptureTests`):
- the time-travel and plan captures cover every snapshot;
- each metadata-column row is the row at its `(_file, _pos)`: the test reads the data file's `id` column,
  and checks `_spec_id` and `_partition` against the file's entry;
- every planned file and attached delete is a live file of that snapshot;
- the unfiltered plan is every live data file;
- the scan report's counters match the tasks and the manifest list. A delete attached to several tasks counts
  once per task. `dvs`, `positional-delete-files` and `equality-delete-files` count the delete index, so they
  are only bounded below by the attached deletes;
- the only non-empty `missed_files` are the ones listed in `KnownUnsoundPlans`.

| Corpus | Writer | Tables |
|---|---|---|
| `spark/` | Spark 4.1.2 + iceberg-spark-runtime-4.1_2.13 1.12.0 | 32: every partition transform (identity, bucket, truncate, year/month/day/hour, void) over int, long, decimal, string, binary, date, timestamp, timestamptz, uuid and fixed; DVs, with several in one Puffin file; v2 position deletes; v2 equality deletes scoped by partition and sequence number; a v2 → v3 upgrade; defaults of 13 types; unshredded and shredded variant; branches and tags; a compaction carrying lineage; and the nineteen below |
| `iceberg-go/` | iceberg-go v0.8.0-rc0 | 6: the driver's scenarios: `v3_dv`, `v3_part`, `v2_upgrade`, `v3_cow` and `v3_eqdel`, with timestamptz_ns columns, and `v3_uuid`, a uuid column whose values straddle the signs of both 64-bit halves over five files, the last with three row groups (#1263) |
| `iceberg-rust/` | iceberg-rust 0.11.0 (crate `iceberg`), rustc 1.100.1 | 8: `v2_part` (identity, bucket and truncate; first snapshot expired), `v2_time` (year/month/day/hour on both sides of 1970), `v2_types` (every primitive type it writes, with extremes, NaN and nulls), `v2_evolve` (add a top-level and a nested column, drop one), `v1_v2` (v1 manifests, then upgraded), `v3_lineage` (timestamp_ns/timestamptz_ns, day(timestamptz_ns), row ids over three appends), `v3_defaults` (required, optional and nested initial defaults), `v2_v3` (upgraded to v3 after two appends). It only appends: 0.11.0 commits no overwrite, replace or delete files |

The Spark tables added for Phase 1 (#954), for Phase 2 (#1064), for Avro and ORC data files (#1241, #1242), for Avro and ORC delete files (#1243), and for UUID bounds (#1263):

| Table | What it holds |
|---|---|
| `v1` | format v1, identity + bucket partitions, and a DELETE (v1 has no delete files, so it is a copy-on-write rewrite) |
| `v1_v2` | v1 with its partition field dropped (v1 keeps it as a `void` field), upgraded to v2, then position deletes over files of both specs |
| `promote` | int → long, float → double, decimal(9, 2) → decimal(18, 2), with files before and after; the int is also a bucket source |
| `evolve` | rename, drop, re-add under the same name (new id and type: the old `c` held the 7 the new one is filtered on), reorder |
| `nested` | struct, list\<struct\> and map\<string, struct\>, with add, rename, drop and int → long inside them |
| `namemap` | Parquet without field ids under `namemap/src`, added with `add_files`, read through `schema.name-mapping.default`; a column renamed afterwards |
| `hivepart` | a hive-layout directory (`hivepart/src/p=N/`) added with `add_files`: the identity-partition column `p` is in the paths, not the files |
| `spec_evo` | unpartitioned → identity(part) → + bucket(2, id); position deletes under each file's own spec, and an equality delete under spec 0 that applies to files of all three |
| `eqdel_ranges` | unpartitioned (global) equality deletes left off the data files whose key ranges they cannot overlap: ids 0-9, 100-109, null ids and 200-204 with truncated string bounds; deletes of ids 100 and 105, of the null id, and of one long string; delete files pruned by a filter through their own metrics |
| `rewrite_lineage` | v3, copy-on-write: two files in one manifest, then a DELETE of one whole file and an UPDATE. Iceberg Java gives each rewritten manifest a new `first_row_id`, so its EXISTING rows use up row ids (the DELETE has `added-rows` 3) while each entry keeps its own. `SparkCommitReplayTests` replays it with EW's producers |
| `avro_v3`, `orc_v3` | Avro and ORC data files (#1241): v3, merge-on-read (DVs in Puffin), the typed columns plus a struct, a list of structs, a map with string keys and a map with int keys (Avro writes that one as an array of key-value records), identity-partitioned; two appends, a DELETE, an UPDATE, then a column added and set by a second UPDATE |
| `avro_types`, `orc_types` | uuid and fixed in Avro (both `fixed`) and ORC (`binary` with `iceberg.binary-type`) data files, through the Java API |
| `avro_variant` | a variant in Avro data files (a record of binary `metadata` and `value`), v3 merge-on-read, then a DELETE (a DV). Iceberg 1.12's Spark ORC writer fails on a variant, so ORC has none |
| `avro_v2_deletes`, `orc_v2_deletes` | position and equality deletes in Avro and ORC: v2, merge-on-read, identity-partitioned; a DELETE and an UPDATE (position deletes), then equality deletes written through the Java API in the table's format, by id in both partitions, then, after a row is re-inserted with a deleted id, by `s` |
| `namemap_avro` | a plain Avro file without field ids (written with the Avro library), added with `add_files`, read through `schema.name-mapping.default` |
| `uuid_row_groups` | one Parquet file of three row groups whose uuid bounds hold in neither unsigned nor signed order; see "Merged UUID bounds" below |

## Layout

- `corpus.json`: writer versions, the table list, and `warehouse_uri`, the neutral location everything was
  written under. Every path inside the tables is absolute under it, so tests map that prefix onto `wh/`.
- `wh/`: the tables, exactly as written. Names are short (warehouse `wh`, namespace `db`, partition
  fields like `i_b` and `dt_m`) so the deepest path stays well inside Windows' 260-character limit. `.gitattributes` keeps them byte for byte.
- `expected/<table>.json`: what the writer reads back.
  - For Spark:
    - rows per ref (`rows`, `rows_by_ref`) and per snapshot id (`rows_by_snapshot`, read with `VERSION AS OF`);
    - the lineage columns, and `metadata_columns` (`id`, `_file`, `_pos`, `_spec_id`, `_partition`);
    - the `files`, `all_delete_files`, `manifests`, `snapshots` and `refs` metadata tables. `files` includes
      the raw bounds and `readable_metrics`;
    - `plan`: Iceberg Java's planner, `table.newScan().useSnapshot(s).filter(e).includeColumnStats().planFiles()`,
      at every snapshot for each filter in `plan_filters` (`true` plus the table's entries in the generator's
      `FILTERS`). Each task records the data file, the delete files attached to it and the residual. `metrics`
      carries the scan report's counters, such as `skipped-data-files` and `skipped-data-manifests`.
      `includeColumnStats` makes Java read the data files' metrics on an unfiltered plan too; without them its
      delete index cannot rule out an equality delete by its key ranges. It changes no other capture.
      `missed_files` checks Java's answer for soundness: it lists the data files that hold a live row
      matching the filter but are missing from the plan. The matching is done by Spark, over the snapshot's
      rows materialized with `localCheckpoint()` so the filter is not pushed back into the planner. A
      correct planner misses none. **Where `missed_files` is non-empty, the plan is not an oracle** for
      which files to keep, nor for its pruning counts. See "UUID pruning" below.
    - A capture Spark or Java cannot make is recorded as `{"error", "what"}`. For example, `defaults` planned
      at its first snapshot refuses `c_int`, which that snapshot's schema does not have.
  - For iceberg-go: its `scan` and `describe` output, and for `v3_uuid` its `plan`: the data files it plans under each of
    the generator's `FILTERS`.
  - For iceberg-rust:
    - `describe`: the metadata, and per snapshot its manifest list, manifests and entries, raw as written (an
      added entry's sequence numbers and `first_row_id` are left for a reader to inherit);
    - `scans`: iceberg-rust's own scan of every snapshot, with `_row_id` and `_last_updated_sequence_number` on
      a v3 table, or the error it raised. Values are in their Iceberg physical form: integers in the column's
      unit, a decimal as its unscaled integer in a string, NaN and the infinities as strings, a uuid as text,
      fixed and binary as base64;
    - `cross_check`: pyiceberg's and DuckDB's scans of every snapshot in the same form (pyiceberg without the
      lineage columns). iceberg-rust is a weak reader oracle, so where its scan fails, EW is held to DuckDB's
      rows, which pyiceberg must agree with (`KnownRustReaderBugs` in `IcebergRustReaderCorpusTests`).

## Regenerating

- **Spark:** `Interop/spark/generate_corpus.py` (see its docstring for the environment). It takes about 30 s.
  Spark's `owner` table property is pinned to `ew-corpus`, so no user name lands in the metadata.
  - `--mode capture` copies the committed `wh/` back to the neutral warehouse and rewrites only `expected/`.
    Use it after changing what is captured. `git diff -- wh/` must stay empty, and `corpus.json` is left
    as it is.
  - `--mode add` writes only the tables in the generator's `TABLES` that `wh/` lacks, and copies just those
    in. Use it to add a table. The committed tables keep their files and snapshot ids, and `corpus.json`
    keeps its recorded writer: only its table list grows.
  - Both `capture` and `add` refuse to run under a Spark or Iceberg version other than the one
    `corpus.json` records.
  - `--mode full` (the default) replaces the corpus, and every snapshot id, UUID and file name changes with
    it. Diff the `expected/` files before committing.
  - `--only <table> ...` narrows `capture` and `add`; `full` refuses it.
- **iceberg-go:** build the driver in `Interop/iceberg-go`, then run `Interop/iceberg-go/generate_corpus.py`.
  `--mode full` (the default) replaces the corpus. `--mode add` writes only the scenarios `corpus.json` lacks, and refuses
  an iceberg-go version, Go version or warehouse URI other than the recorded one. The committed tables hold
  absolute paths under that warehouse, a C: drive location, so run it on Windows from the C: drive.
- **iceberg-rust:** `cargo build --release` in `Interop/iceberg-rust` (Cargo.lock pins the crates), then run
  `Interop/iceberg-rust/generate_corpus.py` with `--oracle-python`, a Python with DuckDB 2.0 or newer and a
  pyiceberg newer than 0.12.0. Run it on Windows: the warehouse is a C: drive location. Every snapshot id,
  UUID and file name changes with each run.

## Gaps found while generating

Spark's own gaps are recorded in `expected/` as they are; the corpus does not work around them.

- **uuid bounds:** Iceberg 1.12's `files.readable_metrics` cannot render a uuid column (a
  `ClassCastException` in `MetricsUtil$ReadableColMetricsStruct`). For `t_javatypes`,
  `defaults` and `uuid_row_groups`, `files` is captured without `readable_metrics`, and the error is kept as `files_error`.
- **UUID pruning:** Iceberg Java's planner drops a matching row. `t_javatypes`' `u = 'f79c3e09-…'` plans
  no task, yet file `…-00001` holds that UUID (row 1). The file's Parquet bounds are unsigned byte order
  (`123e4567-…` to `f79c3e09-…`), and Java compares UUIDs as signed 64-bit halves, so `f79c…` sorts below
  the lower bound (#978, apache/iceberg#14216). The capture keeps the wrong answer and flags it in
  `missed_files`. The only other plan with a missed file is `uuid_row_groups`'.
- **Merged UUID bounds:** Iceberg Java also uses that signed order to merge a file's row groups, whose statistics
  Parquet ordered as unsigned bytes. The result can be a bound in neither order (#978, #1263). In `uuid_row_groups`:

  | | lower | upper |
  |---|---|---|
  | row group 1, unsigned | `10000000-…` | `80000000-…` |
  | row group 2, unsigned | `90000000-…` | `c0000000-…` |
  | row group 3, unsigned | `20000000-…` | `70000000-…` |
  | the file's bounds, as Java wrote them | `90000000-…` | `70000000-…` |
  | true unsigned minimum and maximum | `10000000-…` | `c0000000-…` |
  | true signed minimum and maximum | `80000000-…` | `7f000000-…` |

  Java's own planner then misses the file for `u = '80000000-…'`, and a reader comparing unsigned bytes would miss it
  for every value. iceberg-go's `v3_uuid` holds the same nine values in the same row groups, with the true unsigned
  bounds.
- **Fixed partition values:** Iceberg Java (1.8.0 through main) writes a plain `fixed[N]` in a manifest as
  length-prefixed `bytes` and reads it back the same way (apache/iceberg#17501), so `t_javatypes`' manifest,
  with its identity(fixed[4]) partition, does not match its own Avro schema. fastavro refuses it as well.
- **Shredded-variant lineage:** Spark 4.1 + Iceberg 1.12 cannot project a shredded-variant table's lineage
  columns without the variant column (`Unsupported variant: shredded typed_value primitive`). The lineage
  is captured with the variant column included.
- **Name mapping:** `add_files` sets `schema.name-mapping.default` itself, in a property-only commit
  before its append, and later renames add the new name next to the old one. Jackson pretty-prints the
  mapping with the platform's line separator, so `namemap`'s mapping JSON holds `\r\n`: it was generated
  on Windows.
- **Lineage bounds in go:** iceberg-go's copy-on-write rewrite writes bounds for the reserved lineage
  columns (`_row_id`, `_last_updated_sequence_number`).
- **iceberg-rust's manifest schema (apache/iceberg-rust#3399):** its v2 and v3 manifests share one Avro
  schema, and it declares the v3-only `data_file` fields 142 `first_row_id`, 144 `content_offset` and 145
  `content_size_in_bytes`. A v3 manifest is told apart only by its `format-version` header. The values are
  null, so the manifests read correctly.
- **iceberg-rust's `file:` locations on Windows:** its `LocalFsStorage` turns `file:///C:/x` into the path
  `/C:/x`, which Windows cannot open. The driver plugs in a storage that hands it `C:/x` and leaves the recorded
  locations as `file:///C:/...`.
- **iceberg-rust leaves out `properties`** when a table has none. The spec makes it optional. EW read it
  as null and its reader failed; fixed alongside this corpus.
- **iceberg-rust's nested-field reads:** once a field is added inside a struct (`v2_evolve`'s and `v3_defaults`'
  `st.y`), iceberg-rust 0.11.0 cannot scan a snapshot that still holds a file written before it: "Incorrect
  number of arrays for StructArray fields, expected 2 got 1". In `v3_defaults` the field has an
  `initial-default`, which it would not apply anyway (apache/iceberg-rust#3261). pyiceberg and DuckDB read
  those snapshots alike, defaults included.
- **Redundant time partitions:** iceberg-rust refuses two time transforms of one column (as Java does), so
  `v2_time`'s `hour` has a column of its own.
