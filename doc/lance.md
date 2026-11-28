# Lance support

> **Experimental.** See the maturity table in the [README](../README.md#maturity). Gaps and plans are in
> [lance-future-work.md](lance-future-work.md).

`EngineeredWood.Lance` reads and writes individual `.lance` files; `EngineeredWood.Lance.Table` adds the dataset layer
(manifests, fragments, transactions). Both are built from the protobufs and Rust source of
[`lance-format/lance`](https://github.com/lance-format/lance) and cross-validated against
[pylance](https://pypi.org/project/pylance/): many writer paths are tested by having pylance read what we write. CI runs those checks with pylance 14.0.3; see [running-tests.md](running-tests.md#lance-interop).

## Versions

- **v2.0** (footer bytes `(0, 3)` and `(2, 0)` — pylance's default for
  new writes through 4.0.x)
- **v2.1** (footer bytes `(2, 1)` — pylance's default from 6.0.0)
- **v2.2** (footer bytes `(2, 2)` — pylance's default from 12.0.0, and
  required for Map type; the file layout is v2.1's, but mini-block pages
  use u32 chunk words and value-buffer sizes)

v0.1 and any future v2.3+ are rejected with explicit errors.

## File-level reading

- Public `LanceFileReader.OpenAsync(path)` parses the footer, GBO/CMO
  tables, `FileDescriptor`, and per-column metadata.
- `ReadColumnAsync(int fieldIndex)` returns the N-th top-level Arrow
  field as an `IArrowArray`. For nested fields it reads every physical
  column needed and assembles a single nested array.
- Optimistic 64 KiB tail read brings the footer + metadata + global
  buffer 0 in one I/O on cloud storage.

## File-level writing

- `LanceFileWriter.CreateAsync(path)` writes a v2.2 file containing one
  or more columns; `version: LanceVersion.V2_1` writes v2.1 instead (no
  Map columns), and `LanceVersion.V2_0` writes v2.0 (see below).
  `LanceDatasetWriter.CreateAsync`/`OverwriteAsync` take the same choice
  as `fileVersion`; Append, Update and Compact write the dataset's own
  version, since lance refuses a dataset whose data files don't all share
  the manifest's version. Which pylance releases read each (measured on EW
  and pylance 14.0.3 output alike):

  | Version | Read by pylance |
  |---|---|
  | v2.0 | 4.0.2 and 14.0.3 measured |
  | v2.1 | ≥ 0.33.0 (Aug 2025; 0.30.0 refuses) |
  | v2.2 | ≥ 2.0.0 (Feb 2026; 1.0.4 and older refuse or panic) |
- v2.0 files (#1000) use the older v2.0 encodings, laid out as pylance
  14.0.3 writes them with `version="2.0"`: every field, struct and list
  parents included, has its own column; leaves are `Nullable(Flat)`,
  strings and binary `Binary` with u64 offsets, structs a `SimpleStruct`
  header column, lists a `List` offsets column, fixed-size lists
  `Nullable(FixedSizeList(Nullable(Flat)))`; the footer carries `(0, 3)`
  and the dataset records `(2, 0)`. They are uncompressed, and a Map
  column, a struct with nulls (2.0 has no struct validity; pylance
  refuses it too) and a fixed-size list of non-fixed-width items are
  refused before anything is written.
- `WriteColumnAsync(name, IArrowArray)` for single-page columns;
  `WriteColumnAsync(name, IReadOnlyList<IArrowArray>)` for explicit
  multi-page leaf columns. Each call appends to the schema in order.
- Optional ZSTD compression on fixed-width primitive value buffers
  (`LanceCompressionScheme.Zstd` ctor parameter) wraps Flat in
  `General(ZSTD, Flat(N))` per chunk.
- Pylance cross-validation passes for every writer surface — see
  `LanceFileWriterTests.*_CrossValidatedAgainstPylance`.

## Dataset / table layer

`EngineeredWood.Lance.Table` wraps the file writer in the Lance dataset
directory layout (`data/`, `_versions/`, `_transactions/`, `_deletions/`)
and exposes the read side via `LanceTable`.

### Reading

- `LanceTable.OpenAsync(path)` opens the latest manifest version;
  overloads accept `version: ulong` or `asOf: DateTimeOffset` for
  time travel.
- `IAsyncEnumerable<RecordBatch>` streaming, column projection,
  deletion-mask filtering applied during read.
- **Predicate pushdown**: filter passed to `ReadAsync` evaluates against
  each fragment via `ArrowRowEvaluator`. For indexed columns,
  fragment-level pruning skips fragments whose B-tree or bitmap
  index proves they can't match. An index segment answers only for the
  fragments in its `fragment_bitmap`; every fragment no segment covers
  (such as one appended after the index was built) is always scanned.
- **Index discovery** (#991): `GetIndicesAsync` lists the manifest's
  index section, one `IndexInfo` per index segment, as lance's
  `read_manifest_indexes` does. A manifest without one has no indices;
  `_transactions/` is not consulted, so a vacuumed `CreateIndex` and a
  shallow clone's inherited indices are both found. An index has several
  segments after `optimize_indices` without merging; they share its name,
  so `OpenBTreeIndexAsync(name)` refuses such an index and the
  `IndexInfo` overloads open one segment. The covering-index feature flags
  (`1 << 7`, `1 << 13`), which change what `IndexMetadata.fields` means,
  are refused at open like every unknown reader flag.
- **Index reads**: B-tree and bitmap secondary index files (read-only —
  we don't build indices yet). EW's writer carries the indices of the
  version it commits on (see *Indices across commits* below).
- **Base paths** (#963): a manifest's `base_paths` (a shallow clone's
  source, imported files, a multi-base write) are followed. A data file,
  deletion file or index with a `base_id` lies under that base:
  `{base}/data/`, `{base}/_deletions/`, `{base}/_indices/` for a base with
  `is_dataset_root`, the base directory itself otherwise (a deletion file
  under such a base is refused, as lance refuses it). A base outside the
  dataset is reached only through `LanceTableOptions.StorageResolver`;
  an unregistered one throws `UnregisteredStorageLocationException` when
  a file under it is read. A base under the dataset's own location needs
  no registration.
  - A base with a URI scheme is percent-decoded per segment; a rooted
    path with no scheme is a local path, taken literally (pylance's own
    local `shallow_clone` writes one). This follows lance 14.0.3's
    `uri_to_url` / `Path::from_url_path`.
  - A **relative** base is refused: lance resolves it against the reading
    process's working directory, not the dataset. A `.` or `..` segment
    outside a local path is refused (#963).
  - An index's base is checked when the dataset opens, as a data file's
    is, but resolved only when the index is opened: an index under an
    unregistered base gives no pruning instead of failing the read
    (#992). `IndexInfo.BaseId` names the base, and `DirectoryPath` is
    relative to it.
- **Columns by field id** (#995): each manifest field is read from the
  column its data file's `fields`/`column_indices` name, as lance-rs does,
  not from its position. `drop_columns` and a rename change only the
  manifest, so after dropping `a` from `[a, b, c]` the file still holds
  three columns and `b` is column 1. A 2.0 file lists every field with a
  column; a 2.1+ file lists only leaves. A field with no column in the
  fragment's file is refused (`NotSupportedException`): one added by
  `add_columns` without data (pylance reads it as nulls) or a column-split
  fragment. So is a nested field whose columns are no longer contiguous,
  such as a struct child dropped from a 2.0 file. A projection that leaves
  such a field out still reads. Datasets EW wrote before #995 listed a
  2.1 struct's parent with a column of its own; they are read through the
  file's schema.

### Writing

- `LanceDatasetWriter.CreateAsync(path)` — fresh dataset; refuses to
  clobber an existing one.
- `LanceDatasetWriter.AppendAsync(path)` — adds new fragments alongside
  the existing ones; schema must match.
- `LanceDatasetWriter.OverwriteAsync(path)` — replaces dataset contents;
  schema can change.
- `NewFragmentAsync()` between batches splits a single transaction
  into multiple fragments.
- `DeleteRowsAsync(path, perFragmentRowOffsets)` — emits deletion files
  (Arrow-IPC `{ row_id: uint32 }`) and bumps the manifest.
- `DeleteAsync(path, predicate)` — predicate-based delete layered on
  top of `DeleteRowsAsync`.
- `UpdateAsync(path, predicate, assignments)` — delete-and-rewrite via
  `ArrowRowEvaluator.EvaluateExpression`; matching rows are tombstoned
  in their source fragments and reappear in a fresh appended fragment
  with the assigned columns replaced.
- `CompactAsync(path)` — repacks fragments carrying deletion files into
  a single fresh fragment of survivors.
- `VacuumAsync(path, options)` — removes data, manifest, transaction,
  and deletion files and `_indices/{uuid}` directories no longer
  referenced by any retained version (`RetainVersions`, `DryRun`).
  As in lance's cleanup (#1005), a file a dropped version names goes at
  once, but one that NO manifest names may belong to a write in progress,
  so it goes only once it was last written at least `UnverifiedRetention`
  ago (default 7 days) or when `DeleteUnverified` is set; an index
  directory waits until every file in it is that old.
  `LanceVacuumResult.UnverifiedDeleted` lists what went on age alone.
  A dropped version vouches for a file only by where it names it: one it
  names through a link (a base reaching this dataset's files through a
  symlink or junction) does not match the path vacuum lists, so that file
  waits for the cutoff too. Vacuum keeps a live file whatever name reaches
  it, but deletes early only what it can place exactly.

Every commit path stamps `manifest.timestamp` for time travel.

**Concurrent commits** (#1007). A commit creates its version's manifest
only if no writer has created that version yet, in one atomic step, as
lance commits with put-if-not-exists. A writer that loses the version to
another (EW, pylance or any lance engine) gets
`LanceCommitConflictException` carrying `AttemptedVersion`. The winner's
commit stands, and the loser's staged files stay on disk, named by no
manifest, for vacuum. EW does not rebase a refused commit onto the newer
version, as lance's conflict resolver does: re-open the dataset and
write again.

**Indices across commits** (#1002). Append, delete, delete-rows, update
and compact carry the read manifest's index section forward unchanged,
as lance 14.0.3's `build_manifest` does for these operations; overwrite
drops every index, as lance does. A carried segment stays right because
EW never rewrites a fragment in place: new rows go to new fragments,
which no segment's `fragment_bitmap` names, so readers scan them; a
deletion file only hides rows; and a fragment compaction drops can stay
in a bitmap harmlessly. That last point needs fragment ids never to be
reused, so every commit numbers new fragments above the dataset's
high-water mark and keeps `max_fragment_id` (lance's
`update_max_fragment_id`). Before #1002 EW numbered them after the
largest live id, so an append after a compaction that dropped the last
fragment reused its id. A manifest without `max_fragment_id` (one an EW
writer from before #1002 committed, or a very old lance) records no
mark, so numbering starts above its largest live id, as lance's own
`max_fragment_id()` does. That is safe for indices: such a commit wrote
no index section, so every index carried since was built later, and the
lance commit that built it recorded the mark. A commit whose high-water mark would not fit
`max_fragment_id`'s u32 is refused before it writes any file (lance
never writes such an id). A commit that would carry an index EW's reader
refuses (no 16-byte uuid, an unlisted base) is refused too; overwrite,
which carries none, still works. A segment on a field the schema lacks is
dropped. When the section holds a system index (`__lance_frag_reuse`,
`__lance_mem_wal`), whose state follows lance's own rewrites, nothing is
carried. Reads are then unpruned, never wrong. Indices that need a
feature flag (tagged fragment reuse, covering columns) make the dataset
unwritable, like every unknown writer flag. Vacuum keeps an index
directory that any retained version lists by uuid, through any base, and
leaves alone a directory not named like a uuid.

**Datasets with `base_paths`** (#990). The writer does what lance 14.0.3
does when a writer names no target base:
- Every manifest it commits carries the read manifest's `base_paths`.
  Its reader and writer feature flags are recomputed from its contents,
  as lance's `apply_feature_flags` does: `FLAG_DELETION_FILES` (1) when
  any fragment has a deletion file, `FLAG_BASE_PATHS` (16) when it lists
  bases.
  Fragments it carries forward keep their files' and deletion files'
  `base_id`s. Overwrite keeps the bases too, as lance does (measured).
- Every file it creates goes under the dataset root, with no `base_id`.
  This includes a deletion file that replaces one under a base. It never
  writes or deletes anything under another base.
- Delete, delete-rows, update and compact read existing files where
  their base puts them. Each has an overload that takes
  `LanceWriteOptions { StorageResolver }`, which reaches bases outside
  the dataset as `LanceTableOptions.StorageResolver` does for reads.
  Without a resolver, an operation that must read such a file throws
  `UnregisteredStorageLocationException` before it writes anything.
  Append, overwrite and create read no existing data, so they take no
  resolver.
- Vacuum lists and deletes only under the root, as lance's cleanup does.
  It keeps a file when any retained version names that file's location
  through any base. It compares locations, not names or
  `(base_id, path)`, so a base that lies inside the root cannot make a
  live file look unreferenced. A base it cannot place, such as a relative
  path, makes it refuse. A local base, inside the root or outside it, may
  reach the root's files through a symlink or junction, so vacuum also
  keeps any file named like a live file reached through a local base.

Every operation except vacuum refuses a manifest whose writer feature
flags it does not maintain: stable row ids (2), table config (8) and any
unknown flag. Committing would silently drop them. Delete, delete-rows,
update and compact also refuse a column-split fragment (more than one data
file). Both checks happen before anything is written. They read a data
file's columns by field id, as `LanceTable` does, and a file they write
carries the manifest's field ids, which `drop_columns` leaves with gaps.
In a 2.0 dataset they write 2.0 files (#1000), as append does; lance
refuses a dataset that mixes 2.0 and 2.1+ files.

## Type coverage

| Arrow type | Read | Write | Notes |
|---|---|---|---|
| Int8/16/32/64, UInt8/16/32/64, Float, Double | yes | yes | |
| Bool | yes | yes | bit-packed `Flat(1)`, single-chunk only on the writer |
| String, Binary | yes | yes | |
| FixedSizeBinary | yes | yes | |
| Decimal128, Decimal256 | yes | yes | |
| Date32, Date64, Time32, Time64, Timestamp, Duration | yes | yes | |
| FixedSizeList | yes | yes | writer: primitive inner only; inner-element nulls (`has_validity=true`) reader-only |
| List, LargeList | yes | yes | writer: primitive / string / binary inner; inner-element nulls supported |
| Struct (recursive) | yes | yes | writer: nested struct, FSL, list children all supported |
| Map (v2.2) | yes | yes | |
| LargeString, LargeBinary | v2.0 | v2.0 | |
| HalfFloat (Float16), Union | not yet | not yet | |

## v2.0 encoding coverage

| Encoding | Status |
|---|---|
| `Flat` | yes |
| `Nullable` (NoNull / SomeNull / AllNull) | yes |
| `Binary` (variable strings/binary, with `null_adjustment` nulls) | yes |
| `Constant` | yes |
| `FixedSizeBinary` | yes |
| `Bitpacked` (simple LSB, signed/unsigned) | yes |
| `Dictionary` (1-based indices with 0 = null) | yes |
| `BitpackedForNonNeg` (Fastlanes, via `Clast.FastLanes`) | yes |
| `FixedSizeList` | yes |
| `SimpleStruct` (multi-column shred) | yes |
| `List` / `LargeList` (with `null_offset_adjustment`) | yes |
| `PackedStruct`, `Fsst`, miniblock-only encodings (`Rle`, `InlineBitpacking`, `OutOfLineBitpacking`, `GeneralMiniBlock`, `ByteStreamSplit`, `Block`) | reader: not yet |

The writer emits `Flat`, `Nullable`, `Binary`, `FixedSizeList`,
`SimpleStruct` and `List` only, uncompressed.

## v2.1 / v2.2 encoding coverage

| Layout / Encoding | Read | Write |
|---|---|---|
| `MiniBlockLayout` with `Flat` values, primitive leaves, single layer (`ALL_VALID_ITEM` / `NULLABLE_ITEM`) | yes | yes |
| `MiniBlockLayout` with `Variable` (strings/binary, u32 offsets) | yes | yes |
| `MiniBlockLayout` with `Fsst` (FSST-compressed strings/binary) | yes | not yet (writer emits `Variable`) |
| `MiniBlockLayout` with `InlineBitpacking` / `OutOfLineBitpacking` (Fastlanes) | yes | not yet (writer emits `Flat`) |
| `MiniBlockLayout` with `Dictionary` (layout-level dictionary) | yes | not yet |
| `MiniBlockLayout` with `General(ZSTD, Flat(N))` (per-chunk ZSTD wrap) | yes | yes (fixed-width primitive scope) |
| `MiniBlockLayout` with `FixedSizeList` value-compression (FSL row encoding) | yes | yes (primitive inner; inner-null reader-only) |
| `MiniBlockLayout` with rep/def cascades (every `RepDefLayer` combo, multi-list, struct-of-list) | yes | yes |
| `MiniBlockLayout` with bool (`bits_per_value=1`) | yes | yes |
| Multi-chunk pages with repetition index (`repetition_index_depth=1`) | yes | yes (lists) |
| Multi-page columns | yes | yes (leaf shapes) |
| `FullZipLayout` fixed-width with `Flat` / `FixedSizeList(Flat)` | yes | not yet |
| `FullZipLayout` variable-width / nested-leaf cascades | yes | not yet |
| `ConstantLayout` (all-null pages) | yes | not yet |
| `BlobLayout` (two-level external blob storage) | not yet | not yet |
| `Rle`, `ByteStreamSplit`, `PackedStruct` | not yet | not yet |

## Storage abstraction

Reuses the existing offset-based `IRandomAccessFile` — Lance's reader
needs `size()` + `get_range()` + coalesced `get_ranges()`, all of which
the Core API already provides. Priority-aware scheduling and HTTP
multi-range requests are perf optimizations not currently implemented.

## Bit-packing dependency

Lance's v2.0 `BitpackedForNonNeg` and v2.1 `InlineBitpacking` use the
fastlanes 1024-element packing format. `EngineeredWood.Lance` consumes
the [`Clast.FastLanes`](https://www.nuget.org/packages/Clast.FastLanes/)
NuGet package (zero Lance/Arrow dependencies; bit-for-bit compatible
with the Rust `lance_bitpacking` crate).

