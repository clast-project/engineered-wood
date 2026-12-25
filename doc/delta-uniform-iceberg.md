# Delta UniForm for Iceberg

A Delta table with UniForm for Iceberg also carries Iceberg metadata, so Iceberg readers (Spark, pyiceberg, DuckDB,
iceberg-go, Trino, ...) can read it as an Iceberg table. The data files are shared: the Delta writer writes them
once, and the Iceberg metadata names the same files.

EngineeredWood generates that metadata with `IcebergUniversalFormatConverter`, in the
`EngineeredWood.DeltaLake.UniForm.Iceberg` package. It runs after each Delta commit and brings the Iceberg table up
to that commit. delta-spark does the same job with its `delta-iceberg` module. The two converters produce
equivalent tables, and both can write to the same table: EW's converter replays delta-spark's Delta commits, while
delta-spark carries on from EW's Iceberg metadata only when its catalog points at it (see
[Working alongside delta-spark](#working-alongside-delta-spark)). The differences are listed
[below](#differences-from-delta-spark).

The gaps that remain are in [known-issues.md](known-issues.md#delta-lake), under *UniForm for Iceberg*.

## Enabling UniForm

UniForm is two table properties:

| Property | Value |
|---|---|
| `delta.universalFormat.enabledFormats` | `iceberg` |
| one of `delta.enableIcebergCompatV1`, `delta.enableIcebergCompatV2`, `delta.enableIcebergCompatV3` | `true` |

IcebergCompat keeps the data files readable as Iceberg's: column mapping, field ids in the Parquet files, and
partition values written into the files. V1 and V2 also forbid deletion vectors: enabling
`delta.enableDeletionVectors` is refused, as delta-spark refuses it. V2 also refuses a `variant` column, and no
version lets a partitioned table change which columns it is partitioned by. Choose a version as follows:

- **V2** is the usual choice. It produces an Iceberg format-version 2 table. DELETE, UPDATE and MERGE rewrite files
  (copy-on-write).
- **V3** produces an Iceberg format-version 3 table, and is the version for deletion vectors, which become Iceberg
  deletion vectors, and for `variant` columns (see [below](#variant-columns)). Delta's row tracking (`delta.enableRowTracking`) becomes Iceberg's row lineage (`_row_id`,
  `_last_updated_sequence_number`). Readers need Iceberg v3 support.
- **V1** is accepted for tables delta-spark created with it.

Set the properties when you create the table. `CreateAsync` turns on `name` column mapping, and for V3 row tracking,
when you leave them out, as delta-spark does:

```csharp
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.DeltaLake.UniForm.Iceberg;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

var fs = new LocalTableFileSystem(@"C:\data\events");
var resolver = new StorageResolver().Register(fs);

var converter = new IcebergUniversalFormatConverter(resolver, fs.Location.ToString());
var options = new DeltaTableOptions
{
    UniversalFormatConverters = [converter],
    OnPostCommitMaintenanceFailure = failure => logger.LogWarning(
        failure.Exception, "{Step} failed after version {Version}", failure.Step, failure.Version),
};

await using var table = await DeltaTable.CreateAsync(fs, schema, options, configuration: new Dictionary<string, string>
{
    ["delta.universalFormat.enabledFormats"] = "iceberg",
    ["delta.enableIcebergCompatV2"] = "true",
});
```

To turn UniForm on for a table that already exists, set the properties with `AlterTablePropertiesAsync`, from a
handle with a converter registered. Unlike creation, it does not turn column mapping on for you, as delta-spark does
not on an existing table: set `delta.columnMapping.mode` to `name` in the same call. The files already written keep
their column names, which become the physical names:

```csharp
await using var table = await DeltaTable.OpenAsync(fs, options);
await table.AlterTablePropertiesAsync(new Dictionary<string, string>
{
    ["delta.columnMapping.mode"] = "name",
    ["delta.enableIcebergCompatV2"] = "true",
    ["delta.universalFormat.enabledFormats"] = "iceberg",
});
```

The first conversion then lists every data file the table has (`IcebergFullConversionReason.NotYetConverted`). Some
tables cannot be converted this way:

- V1 and V2 are refused while deletion vectors are enabled, or while any data file still carries one. Turn
  `delta.enableDeletionVectors` off, and rewrite those files (OPTIMIZE) first.
- V2 is refused on a table with a `variant` column, at any depth. A V2 table that already has one refuses every
  commit, as in delta-spark, until you drop the column or turn V2 off.
- Every version is refused after a type change Iceberg cannot follow, `int` to `double` for example.
- V3 needs row tracking, which EngineeredWood turns on only for a table whose every data file already has row ids: an
  empty table, or one that supported row tracking from its creation. delta-spark backfills the ids instead.
- A table with column mapping in `id` mode stays as it is; a change of mode is refused, as delta-spark refuses it.

Files written before IcebergCompat may not contain the partition columns. delta-spark's own `ALTER TABLE` leaves them
so too, and the Iceberg spec has a reader take an identity partition's value from the manifest when a file lacks the
column. To have every file carry them, replace the table with `CreateOrReplaceAsync` instead.

`AlterTablePropertiesAsync` also turns UniForm off: unsetting `delta.enableIcebergCompatV2` (or V1) drops `iceberg`
from `delta.universalFormat.enabledFormats`, as delta-spark does. IcebergCompatV3 cannot be turned off.

## Registering the converter

A converter is registered per table handle, in `DeltaTableOptions.UniversalFormatConverters`. Register it everywhere
you open the table for writing, with `OpenAsync`, `CreateAsync` or `CreateOrReplaceAsync`:

- A commit to a table whose `enabledFormats` names a format that no registered converter covers is **refused**
  (`DELTA_UNIVERSAL_FORMAT_NOT_MAINTAINED`). Otherwise the other format would silently fall behind.
  `DeltaTableOptions.AllowWritesWithoutUniversalFormatConversion = true` allows such writes.
- Reads, checkpoints and VACUUM do not need a converter.
- Only one converter per format may be registered.

`IcebergUniversalFormatConverter(resolver, tableLocation, options)`:

- **`resolver`** reaches the table's location. The converter writes the Iceberg metadata there, and reads it back
  on the next conversion.
- **`tableLocation`** is the table's root as an absolute location: `file:/...`, `s3://...`, `abfss://...`.
  Iceberg records every file by absolute location, so give the location readers will use. It is written as
  given. When delta-spark also converts the table (see [below](#working-alongside-delta-spark)), spell it the way
  delta-spark does.
- **`IcebergConversionOptions.MaxPendingCommits`** (default 100, delta-spark's default) is the most commits a
  conversion replays one by one. Past it, the conversion brings the table up to date in a single snapshot.
- **`IcebergConversionOptions.OnConverted`** is told what each conversion did (see below).

The Iceberg table lives under `<table>/metadata/` in the Hadoop layout: `v<N>.metadata.json` plus
`version-hint.text`. Read it by path:

| Reader | How |
|---|---|
| Spark | `spark.read.format("iceberg").load("<table>")` (Iceberg's `HadoopTables`) |
| pyiceberg | `StaticTable.from_metadata("<table>/metadata/v<N>.metadata.json")` |
| DuckDB | `iceberg_scan('<table>/metadata/v<N>.metadata.json')` |
| EngineeredWood | `new FileSystemTables(resolver).LoadTableAsync("<table>")` |

## When conversion fails, and how to tell what it did

Conversion runs synchronously after the Delta commit is durable, on every write path: appends, DML, compaction,
schema changes. A failed conversion **does not fail the write**:

- The exception goes to `DeltaTableOptions.OnPostCommitMaintenanceFailure`, as a `PostCommitMaintenanceFailure`
  with `Step = UniversalFormatConversion`, `Format = "iceberg"`, the Delta `Version`, and the `Exception`. Keep
  the listener synchronous: an `async` lambda is `async void`, and what it throws is lost.
- Iceberg readers keep seeing the last version that converted.
- The next commit's conversion catches up, replaying every commit since that version. If one of them cannot be
  converted but the table as it is now can (a refused column added, then dropped), it catches up in one snapshot.

What a conversion refuses, and why:

- **A table with no IcebergCompat version enabled.** IcebergCompat keeps the data files readable as Iceberg's.
- **A Delta table id that is not a UUID.** The id becomes the Iceberg `table-uuid`.
- **An Iceberg table at the location that no conversion wrote** (it has no `delta-version` property). It is
  left alone.
- **`history.expire.max-snapshot-age-ms` set longer than Delta keeps files** (see
  [snapshot expiry](#snapshot-expiry)).
- **A partition column renamed, then its old name given to another column.** Iceberg refuses the schema.
- **A `variant` column under IcebergCompatV1**, which lets one through, as delta-spark does (`NotSupportedException`).
  An Iceberg table holds variants from format version 3, so it needs IcebergCompatV3.

`IcebergConversionOptions.OnConverted` gets an `IcebergConversionResult` after each conversion that commits, or
finds its version already converted:

| Member | Meaning |
|---|---|
| `FromVersion`, `ToVersion` | The Delta version the Iceberg table was at (null if never converted), and the version it is at now |
| `Mode` | `Incremental`: each commit became its own Iceberg snapshot (a commit that changes no data file adds none). `Full`: one snapshot from a diff of the files. `AlreadyConverted`: another writer's conversion got there first |
| `FullConversionReason` | Why the conversion was `Full` (below), or `None` |
| `SnapshotsAdded` | The Iceberg snapshots committed |
| `SnapshotsExpired` | The snapshots expired after an OPTIMIZE |
| `ReplayFailure` | The exception that stopped the replay, when `FullConversionReason` is `CommitNotConvertible`; otherwise null |

The `FullConversionReason` values:

| Value | When |
|---|---|
| `NotYetConverted` | The Iceberg table was just created, or has no `delta-version` |
| `TooManyPendingCommits` | More commits are pending than `MaxPendingCommits` |
| `CommitsMissing` | A commit to replay, or the table at the last converted version, is gone (log cleanup). delta-spark fails the conversion here instead |
| `UniversalFormatEnabled` | UniForm or IcebergCompat was off at some commit in between |
| `RowTrackingEnabled` | Row tracking was turned on for a V3 table whose Iceberg table predates format version 3 |
| `ReplayDiverged` | The Iceberg table's files are not the ones the last conversion left: another writer changed them |
| `CommitNotConvertible` | Replaying the commits failed, but the table as it is now converts: a commit in between set a schema Iceberg refuses, since undone, or added a file that is gone since |

A `Full` conversion is correct, only coarser: the Iceberg history shows one snapshot where Delta has several
commits. Frequent `ReplayDiverged` means something other than a converter is writing to the Iceberg table.

## Variant columns

Under IcebergCompatV3, a `variant` column, at any depth, becomes an Iceberg `variant`. Its data files are read as they
are, shredded (`delta.enableVariantShredding`) or not: both formats follow the Parquet variant specs.

- **Bounds.** Where Delta's statistics bound the paths of a shredded variant, the Iceberg metadata carries the same
  bounds, so an Iceberg reader can prune files by them. EngineeredWood records them for the shredded files it writes.
  delta-spark records none by default. The conversion does not read a file's footer to find them.
- **Readers.** Spark (Iceberg 1.12), DuckDB 2.0 and iceberg-go 0.8 read such a table. pyiceberg 0.12 has no `variant`
  type, and refuses the whole table, its other columns included.

## Column defaults

Under IcebergCompatV3, a column's default (`CURRENT_DEFAULT`) becomes the Iceberg field's `write-default`, as in
delta-spark, and follows a later `SET DEFAULT` or `DROP DEFAULT`. V1 and V2 tables carry none, also as in delta-spark.

- **Rows.** The default describes the schema only. Delta writes each default into the data files, so readers never need
  it. No `initial-default` is written: Delta refuses to add a column with a default, and rows older than the column
  read as null.
- **Defaults left out.** The field gets no `write-default` when the default is not a plain literal of the column's
  type, is `NULL`, or has no Iceberg value (a NaN or an infinity). The conversion goes on.
- **Timestamps.** A `TIMESTAMP` default without an offset is taken as UTC, as delta-spark takes it. Spark's own
  `INSERT` takes it in the session's time zone, which the table does not record.
- **Writing.** EngineeredWood does not write to a table with the `allowColumnDefaults` feature, so its conversions of
  such a table are of commits other engines made.

## Snapshot expiry

Snapshots are expired as delta-spark expires them:

- **When:** only in the conversion of an `OPTIMIZE` (`CompactAsync`), inside the same Iceberg commit.
- **What expires:** snapshots older than `history.expire.max-snapshot-age-ms` (default 5 days). The newest
  `history.expire.min-snapshots-to-keep` (default 1) are always kept.
- **What is deleted:** once the commit has landed, only the unreferenced files under `<table>/metadata/`. These
  are manifest lists, manifests, the Puffin files deletion vectors were copied into, and the statistics and
  partition-statistics files of expired snapshots (another Iceberg writer's, say), unless a kept snapshot still uses
  the same file.
  - Data files belong to Delta, and VACUUM deletes them.
  - Old `metadata.json` files are kept.
  - Nothing is deleted when `write.metadata.path` is set to another directory. The converter still writes its own
    metadata files under `<table>/metadata` in the Hadoop layout, whatever the property says (#1172); delta-spark's
    converter, which commits through a metastore's table operations, writes them under the property.

`history.expire.max-snapshot-age-ms` follows Delta's retention:

- **Default:** it is set to the shorter of `delta.logRetentionDuration` and `delta.deletedFileRetentionDuration`,
  counting only those the table sets, when that is under 5 days. A retention of zero counts, as VACUUM honours it:
  expiry then keeps only `history.expire.min-snapshots-to-keep`.
- **Overriding:** you can set it yourself with `delta.universalformat.config.iceberg.history.expire.max-snapshot-age-ms`.
  A value longer than the shorter of the two retentions (defaults 30 days and 7 days) is refused. Otherwise Iceberg
  would keep snapshots whose data files VACUUM has already deleted.
- **Precedence:** when the table sets a Delta retention under 5 days, the value computed from it replaces yours,
  even a shorter one, as delta-spark does. Your value takes effect only when no such retention is set.
- **Removed with Delta's:** when Delta stops giving a value (you unset the property, or the retention that set it),
  the next conversion removes it from Iceberg, and Iceberg's 5-day default holds again.
- **Values Delta did not give:** one set on the Iceberg table directly, or one a conversion could not remove because
  the Delta log no longer had the version it last converted, can outlive a shorter retention. Expiry caps it at
  Delta's retention rather than refusing it.

Any other Iceberg property can be set the same way: `delta.universalformat.config.iceberg.<key>` becomes `<key>`.
Unsetting it in Delta (`AlterTablePropertiesAsync(null, ["delta.universalformat.config.iceberg.<key>"])`) removes it
from Iceberg at the next conversion, as delta-spark does. Properties set on the Iceberg table directly are left alone.

## Differences from delta-spark

| | delta-spark (`delta-iceberg` 4.3 / 4.4) | EngineeredWood |
|---|---|---|
| **Catalog pointer** | Only Unity Catalog records where the metadata is. Without it, every commit rebuilds the Iceberg table from scratch into a new `metadata/00000-<uuid>.metadata.json` that nothing points at, with no history and no `version-hint.text` | No catalog. Writes `metadata/v<N>.metadata.json` and `version-hint.text`, which every reader can load by path. Register the table in a catalog yourself if you want one |
| **When it converts** | Before the Delta commit (4.3+, pre-commit), so a failed conversion fails the write | After the Delta commit is durable. A failed conversion is reported, and the next commit catches up. Iceberg readers can briefly lag Delta |
| **Deletion vectors** (V3) | Lists the Delta `.bin` file in place. pyiceberg refuses it, and inline vectors are refused | Copies each vector into a real Puffin deletion-vector file under `metadata/`, which every v3 reader reads |
| **Metrics** | 4.4.1: as below. 4.3.1: record counts only, no null counts or bounds | Adds BIGINT bounds, raises a timestamp maximum by 999 µs (Delta truncates to milliseconds), drops NaN bounds, widens a zero bound to cover both zeros, writes no null count under a list's or map's own field id |
| **Files with no row count in the log** | Refused ("Record count is required") | The count is read from the Parquet footer |
| **Commits that are gone** | The conversion fails | Converts in one snapshot (`CommitsMissing`) |
| **`variant` columns** (V3) | 4.4.1 maps them, with the bounds in Delta's statistics; 4.3.1 has no mapping for them | As 4.4.1, dropping a NaN bound and widening a zero one, as for other columns |
| **Column defaults** (V3) | A default its converter cannot parse fails the conversion. It misreads a few: `BOOLEAN DEFAULT NULL` as `false`, `'a' \|\| 'b'` as one string, `X'ABC'` as `BC00` | Left out when it is not a plain literal; `X'ABC'` is `0ABC`, as Spark writes it |
| **Name mapping** | Logical names | Logical and physical names, so files written before column mapping still read after a rename |
| **`delta-timestamp`** | `-1` without in-commit timestamps | The in-commit or `commitInfo` timestamp |
| **CTAS, then any write** (V3, 4.4.1) | Every later conversion fails ("Invalid minimum data sequence number: -1") | Converts |
| **OPTIMIZE** (V3, 4.4.1) | Fails ("Invalid snapshot with sequence number ...") | Converts, and expires snapshots |

## Working alongside delta-spark

EngineeredWood and delta-spark can write the same UniForm table, each converting its own commits on top of the
other's metadata. The nightly lane (`UniFormDeltaSparkInteropTests`) checks this with delta-spark 4.3.1: the two
writers take turns with appends, DELETE, UPDATE, MERGE and OPTIMIZE, and Spark's Iceberg reader reads every
conversion. Two things to get right:

- **Spell the location as delta-spark does.** Iceberg removes a file by the text of its path. delta-spark names
  local files `file:/C:/x` or `file:/tmp/x`, and S3 files `s3a://`. Measured with delta-spark 4.3.1: when EW's
  metadata named the files `file:///C:/x`, delta-spark's DELETE removed nothing, and Iceberg listed the rewritten
  file twice. Register the converter with the same spelling delta-spark uses.
- **delta-spark carries on only from what its catalog points at.** It reads the last converted version and metadata
  file from the catalog (`deltaUniformIceberg.convertedDeltaVersion` and `.metadataLocation`), never from
  `version-hint.text`. Without Unity Catalog nothing records them, so each delta-spark commit writes an orphan
  rebuild that readers by path never see. That is harmless: EW's metadata is left as it was, and EW's next
  conversion replays delta-spark's commits. The nightly lane points delta-spark's session catalog at EW's metadata
  to test the case where a catalog does.
