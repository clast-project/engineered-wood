# Running Tests

## Prerequisites

### .NET SDK

Install the **.NET 11 SDK** (`EngineeredWood.Core` targets `net11.0`) and the .NET 10 runtime.
The test projects run on `net11.0`, `net10.0` and `net472`, as `test/Directory.Build.props` sets
them. `net8.0` still compiles, but its tests run only with `-p:EwTestNet8=true`, which
`release.yml` sets; to run them you also need the .NET 8 runtime. A few projects are `net10.0`
only: `EngineeredWood.Parquet.Bridge`, `EngineeredWood.Parquet.Bridge.Tests`,
`EngineeredWood.Parquet.Compatibility` and `EngineeredWood.DeltaLake.DeltaDotnetBenchmarks`.

`net472` **runs** only on Windows but **compiles** anywhere: the SDK supplies the .NET Framework
reference assemblies, so you need no targeting pack and no Mono. Build it before pushing. It is
where the `netstandard2.0` gaps show up (`System.Index`/`System.Range`, `ToListAsync`, and
similar), and some results, such as floating-point formatting, differ between frameworks.

```
dotnet build engineered-wood.slnx      # every project, every TFM it declares
dotnet test engineered-wood.slnx -p:EwTestTargetFrameworks=net472   # tests on one framework (one CI leg)
```

⚠ **Do not run `dotnet build -f net472` on the solution.** It forces `net472` onto the `src/`
libraries, which target `netstandard2.0`. The build then fails with `MSB3644` ("reference
assemblies for .NETFramework,Version=v4.7.2 were not found"). Installing a targeting pack will not
fix it. Use `-f net472` only on a project that declares it:

```
dotnet build test/EngineeredWood.DeltaLake.Tests/EngineeredWood.DeltaLake.Tests.csproj -f net472
```

### Git submodules

The Parquet tests read files from the `parquet-testing` submodule:

```
git submodule update --init
```

### Python cross-validation (ORC, Avro)

Some ORC and Avro tests run Python libraries as subprocesses. They report **Skipped** when the
package is missing. CI uses Python **3.13**.

```
pip install pyarrow fastavro lz4 tzdata
```

| Suite | Package | What it checks |
|---|---|---|
| ORC | `pyarrow` | EngineeredWood writes, PyArrow reads (and the reverse for nested types) |
| Avro | `fastavro` | EngineeredWood writes, fastavro reads |
| Parquet | none (ParquetSharp NuGet) | always runs, both directions |

- **`lz4` is required with `fastavro`.** The skip check only imports `fastavro`, so without `lz4`
  the test `AvroPhase6Tests.WriteThenReadWithFastavro_Lz4` fails with `ValueError: lz4 codec is
  supported but you need to install one of the following libraries: ('lz4',)`.
- **`tzdata` is required on Windows.** PyArrow's ORC reader needs IANA time-zone data. The harness
  finds the package and sets `TZDIR` for the subprocess. If you still see time-zone errors, set it
  yourself:

  ```
  $env:TZDIR = "$(python -c "import os, tzdata; print(os.path.join(os.path.dirname(tzdata.__file__), 'zoneinfo'))")"
  ```

- **Python discovery:** the tests try `python3`, then `python` on PATH, then
  `%LOCALAPPDATA%\Programs\Python\Python*\`. On Windows, turn off the Microsoft Store
  `python.exe`/`python3.exe` app execution aliases (Settings → Apps → Advanced app settings → App
  execution aliases).

### Delta Lake interop tiers

These tests live in `test/EngineeredWood.DeltaLake.Table.Tests/Interop/`. They check
EngineeredWood against other Delta implementations in both directions: EW writes and the other
tool reads, and the reverse.

| Tier | Install | Covers |
|---|---|---|
| 1: delta-rs | `pip install "deltalake[pyarrow]" tzdata` | Log and checkpoint replay, path encoding, per-file stats, filtered reads, shredded-variant layout. Seconds. |
| 2: DuckDB | `pip install duckdb==2.0.0` | VARIANT in raw Parquet, in both directions (no Delta log). Under a second. |
| 3: PySpark | `pyspark` + `delta-spark` (see below), JDK 17+ | Writer features, DESCRIBE DETAIL, clustering, OPTIMIZE, column mapping, data skipping, VACUUM, variant reads/stats/pruning, V2 checkpoints, Delta's conflict checker, IcebergCompat. Several minutes: a nightly lane runs all three tiers in 7 to 10. |

Each tier uses the `python` on PATH unless you name another interpreter. One venv can hold all
three:

```
$env:EW_DELTA_RS_PYTHON = "…\venv\Scripts\python.exe"   # tier 1
$env:EW_DUCKDB_PYTHON   = "…\venv\Scripts\python.exe"   # tier 2
$env:EW_SPARK_PYTHON    = "…\venv\Scripts\python.exe"   # tier 3
```

**Tier 1 needs the `[pyarrow]` extra.** `deltalake` 1.6 made pyarrow optional. The probe imports
only `deltalake`, so without pyarrow the tier fails instead of skipping (`ImportError: Pyarrow is
required`). On Windows the driver also needs `tzdata` for `zoneinfo.ZoneInfo("UTC")`.

**Tier 2 versions.** Reading EW-written VARIANT files needs DuckDB **1.5+**. The cases where DuckDB
writes the file need **2.0+**. Below either version those cases skip. The pinned version is 2.0.0.
The Parquet suite's `DuckDbShreddedVariantTests` covers the same ground through the Parquet readers
tier (below).

#### Tier 3: picking a Spark

`delta-spark` must match the `pyspark` it runs on. These are the pairings in
`Spark.ValidatedAgainstVersion`, and the nightly runs one lane for each:

| Lane | pyspark / delta-spark | Notes |
|---|---|---|
| `spark-4.2` | 4.2.0 / 4.4.1 | Newest Delta. Installs without `--no-deps`. |
| `spark-4.1` | 4.1.2 / 4.3.1 | GA VARIANT. Needs `delta-spark` installed with `--no-deps`. |
| `spark-4.0` | 4.0.4 / 4.0.0 | Spark 4.0's unannotated VARIANT layout. Cases that need 4.1 skip. |

delta-rs is validated against 1.6.2 and DuckDB against 2.0.0 (`DeltaRs`/`DuckDb.ValidatedAgainstVersion`).
If tests fail after you upgrade a tool, check the tool version before you suspect EngineeredWood.

Give each Spark its own venv, because `pyspark` bundles its JARs:

```
# Python 3.13 (what CI uses)
py -3.13 -m venv spark42 && spark42\Scripts\pip install pyspark==4.2.0 delta-spark==4.4.1

py -3.13 -m venv spark41 && spark41\Scripts\pip install pyspark==4.1.2 importlib_metadata==8.7.1
spark41\Scripts\pip install --no-deps delta-spark==4.3.1

# Python 3.11
py -3.11 -m venv spark41 && spark41\Scripts\pip install pyspark==4.1.1 delta-spark==4.1.0

$env:EW_SPARK_PYTHON = "…\spark42\Scripts\python.exe"
```

The versions are not arbitrary:

- **Windows, Python 3.12+:** `pyspark` before 4.0.3 / 4.1.2 / 3.5.9 hits
  [SPARK-53759](https://issues.apache.org/jira/browse/SPARK-53759). The Python worker dies during the
  handshake, and you see `TASK_WRITE_FAILED` or `Python worker exited unexpectedly`. Linux is not
  affected. `pyspark` 4.1.0 does not import on Windows at all.
- **Spark 4.1.2+ needs `delta-spark` 4.3.1+.** Older `delta-spark` jars throw `NoSuchMethodError`
  from `CheckpointProvider.getParquetSchema` on any checkpointed table.
- **`--no-deps`:** every `delta-spark` through 4.3.1 declares `pyspark<=4.1.1`, so pip refuses
  4.1.2 + 4.3.1 with `ResolutionImpossible`. The pairing works. Install `delta-spark` alone with
  `--no-deps`, and install its other dependency, `importlib_metadata<=8.7.1`, yourself.
  `delta-spark` 4.4.x allows `pyspark<=4.2.0`, so `pyspark` 4.2.1 would need `--no-deps` again.
- **VARIANT layout:** Spark 4.1 writes and reads the VARIANT logical-type annotation. Spark 4.0.x
  writes it unannotated, and its reader fails on an annotated group (hence
  `DeltaTableOptions.EmitVariantLogicalType`). `VariantInteropTests` writes whichever layout the
  running Spark reads. Nested-variant and shredding cases skip on 4.0.x.

**Tier 3 on Windows** also needs Hadoop's `winutils.exe` and `hadoop.dll`. Apache does not
publish them; use a community build for the Hadoop version in
`pyspark/jars/hadoop-client-api-*.jar` (the 3.4.0 build works with Spark 4.2's Hadoop 3.5.0). The
harness adds `%HADOOP_HOME%\bin` to the child process's PATH.

```
$env:JAVA_HOME   = "C:\Program Files\Microsoft\jdk-17.x.x-hotspot"
$env:HADOOP_HOME = "C:\Users\<you>\.hadoop\hadoop-3.4.0"
```

#### Make a missing toolchain fail

Every optional tier skips when its tool is missing. Set the matching variable to `1` to make a
missing tool a failure that names the missing prerequisite:

| Variable | Tier | Set in |
|---|---|---|
| `EW_REQUIRE_DELTA_INTEROP` | delta-rs | `test`, nightly |
| `EW_REQUIRE_DUCKDB_INTEROP` | DuckDB (Delta) | `test`, nightly |
| `EW_REQUIRE_SPARK_INTEROP` | PySpark | nightly only (`test` has no Spark) |
| `EW_REQUIRE_PARQUET_READERS_INTEROP` | Parquet readers (DuckDB, DataFusion) | `test` |
| `EW_REQUIRE_ICEBERG_GO_INTEROP` | iceberg-go | `test` |
| `EW_REQUIRE_ICEBERG_DUCKDB_INTEROP` | DuckDB `iceberg_scan` | `test` |
| `EW_REQUIRE_ICEBERG_PYICEBERG_INTEROP` | pyiceberg | `test` |
| `EW_REQUIRE_ICEBERG_SPARK_INTEROP` | Spark 4.1 + Iceberg 1.12 | nightly only (`test` has no Spark) |
| `EW_REQUIRE_ICEBERG_REST_INTEROP` | Iceberg Java's REST server | `test`, Iceberg nightly |
| `EW_REQUIRE_LANCE_PYLANCE_INTEROP` | pylance | `test` |
| `EW_REQUIRE_PARQUET_ALP_ORACLE` | ALP vs. arrow-rs | `parquet-alp-interop` |
| `EW_REQUIRE_CLOUD_EMULATORS` | Azurite, MinIO, storage-testbench | `cloud-io` |
| `EW_REQUIRE_VORTEX_VALIDATOR`, `EW_REQUIRE_VORTEX_UPSTREAM_COMPAT` | Vortex | `vortex-interop` |

These variables do not affect cases that skip because the tool lacks the feature, such as GA
VARIANT on Spark 4.0. The tool is present in that case.

#### Notes on the Spark harness

- **All interop classes share one xUnit collection.** `Interop/InteropCollection.cs` declares
  `[Collection("Interop")]` with parallelization disabled. Every class must carry the attribute:
  they share one Spark process behind a lock, so running them in parallel makes queued commands
  hit the timeout.
- **A stalled driver looks like a failed assertion.** Each Spark command has a 600 s timeout
  (`Spark.cs`), and the test holding the lock takes the blame. If one interop test fails and the
  run took about 10 minutes longer than usual, suspect the driver, not the assertion.
- **`ConflictSemanticsInteropTests`** calls Delta through py4j
  (`DeltaLog.forTable(...).startTransaction()`, then `readWholeTable()` / `filterFiles()`), not
  through SQL. Two details: `DeltaOperations.ManualUpdate` is a nested Scala object, so reach
  `DeltaOperations$ManualUpdate$.MODULE$` by reflection. Pass Delta's own class loader to
  `Class.forName`, because ivy loads delta-spark in a child loader.

### Parquet interop

**External readers.** Some Parquet tests (page index, statistics order, decimals, shredded
variant, and others) hand EW-written files to DuckDB and DataFusion (arrow-rs). Install them into
one interpreter and point the tier at it. Tests for a missing reader skip.

```
pip install duckdb datafusion pyarrow
$env:EW_PARQUET_READERS_PYTHON = "…\venv\Scripts\python.exe"   # unset -> python on PATH
```

CI pins `duckdb==2.0.0` and `datafusion==54.0.0`.

**ALP against arrow-rs.** `AlpArrowRsInteropTests` uses a Rust oracle and skips until you build
it:

```
cd test/EngineeredWood.Parquet.Tests/Rust
cargo build --release --locked
```

**Parquity (manual).** `test/EngineeredWood.Parquet.Bridge` lets
[Parquity](https://github.com/sovsparrow/parquity) run EngineeredWood in its writer-by-reader matrix
against PyArrow, DuckDB and Polars. You run it by hand; no test depends on it. See
[its README](../test/EngineeredWood.Parquet.Bridge/README.md) for setup and exit codes.

```
pip install parquity
dotnet build test/EngineeredWood.Parquet.Bridge -c Release
```

### Iceberg interop

`EngineeredWood.Iceberg.Tests` drives [iceberg-go](https://github.com/apache/iceberg-go) through a Go
CLI in `Interop/iceberg-go`, as both writer and reader. The first test that needs it runs `go build`
in the test output, so you need Go on PATH (the version in its `go.mod`) and, the first time, network
access for the module download. Without them the tests skip. To use a binary you built yourself:

```
cd test/EngineeredWood.Iceberg.Tests/Interop/iceberg-go
go build -o iceberg-go-driver.exe .
$env:EW_ICEBERG_GO_DRIVER = "…\iceberg-go-driver.exe"
```

`go.mod` pins iceberg-go **0.8.0 or later**: 0.7.0 brings deleted rows back after a v2→v3 upgrade.
The driver keeps its tables in a sqlite SQL catalog, because iceberg-go's Hadoop catalog does not
work on Windows.

Two Python readers join it, as the `test` job installs them: DuckDB's `iceberg_scan` (validated against
DuckDB 2.0.0, which needs its `iceberg` extension and so, the first time, network access) and pyiceberg
0.12.0, which reads through a temporary sqlite SQL catalog. Without them those tests skip. They use the
`python` on PATH unless `EW_ICEBERG_PYTHON` names another interpreter:

```
py -3.13 -m venv iceberg-py
iceberg-py\Scripts\pip install duckdb==2.0.0 pyarrow==24.0.0 "pyiceberg[sql-sqlite,pyarrow]==0.12.0"
$env:EW_ICEBERG_PYTHON = "…\iceberg-py\Scripts\python.exe"
```

The Spark tier (`Interop/IcebergSparkInteropTests.cs`) has Spark 4.1 and `iceberg-spark-runtime-4.1_2.13:1.12.0`
build tables in a Hadoop catalog. EW then commits to them, and Spark reads EW's commits and commits on top. It
needs what the Delta suite's Spark tier needs (a JDK 17+, and on Windows `HADOOP_HOME` with `winutils.exe`) plus
pyspark **4.1.x**, since the runtime jar is built for one Spark minor. The jar comes from Maven through Ivy (network
access the first time) unless `EW_ICEBERG_SPARK_JAR` names a local copy. The tests use the `python` on PATH unless
`EW_ICEBERG_SPARK_PYTHON` names another interpreter.

The interpreter also needs pyarrow (and, on Windows, `tzdata`) for the UniForm reader tier below, which hands rows
over through `DataFrame.toArrow`; the tier's probe requires them, so without them every Spark Iceberg test skips:

```
$env:EW_ICEBERG_SPARK_PYTHON = "…\spark41-py\Scripts\python.exe"   # pyspark==4.1.2 pyarrow==24.0.0 tzdata
$env:EW_ICEBERG_SPARK_JAR = "file:///C:/Users/<you>/.ivy2.5.2/jars/org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar"
```

On Windows the jar must be a `file:///C:/...` URI: `spark.jars` reads a bare `C:\...` path as a URI with scheme `C`
and fails with "No FileSystem for scheme". The preflight checks the file such a URI names.

One SparkSession serves the whole run. The nightly's run of the tier, with the REST tier's Spark case, takes about
three and a half minutes (52 cases, 2026-12-21).

**The differential DML fuzz test (#1109)** is in the same tier (`IcebergSparkInteropTests.DmlFuzz.cs`, with the
generator, model and runner in `DmlFuzz/`). It runs random sequences of appends, DELETEs, UPDATEs and MERGEs, each
step on EW or Spark, and checks both engines' rows and v3 lineage against a model after every step. Four fixed seeds
(`DmlFuzz_FixedSeeds`) run with the tier. The nightly runs many more seeds through `DmlFuzz_Nightly`, which skips
unless the variables below are set. The base seed is the workflow's run id, printed in its log. A failure prints
its seed and the steps up to the failing one. `DmlFuzz_Replay` reruns a single seed:

| Variable | Meaning |
|---|---|
| `EW_ICEBERG_DML_FUZZ_SEEDS` | How many seeds `DmlFuzz_Nightly` runs (it skips when unset) |
| `EW_ICEBERG_DML_FUZZ_SEED_BASE` | The first seed (default 0) |
| `EW_ICEBERG_DML_FUZZ_TAIL` | Random steps after each plan's fixed coverage steps (default 16) |
| `EW_ICEBERG_DML_FUZZ_REPLAY` | The one seed `DmlFuzz_Replay` runs (it skips when unset) |

`DmlFuzz/DmlFuzzModelTests` runs per commit without Spark: EW runs every step of four plans, checked against the
same model.

**The REST tier** (`Rest/RestFixture.cs`) runs Iceberg Java 1.12.0's own REST server, `RESTCatalogServer`, as a
process per test class. `RestFixtureTests` and `RestFailedWriteCleanupTests` commit through EW's `RestCatalog` to it,
and `RestInteropTests` has pyiceberg, DuckDB and Spark write and read the same tables through it with EW. No fat jar
or 1.12.0 Docker image is published, so `TestData/rest-fixture/setup.sh` fetches the server's classpath with Maven
and compiles a test-only `LocalFileIO` (the server's Hadoop FileIO needs winutils on Windows). It needs a JDK 17+
(`javac`) and Maven, and the tests need Java 17+ (`JAVA_HOME`'s, else `java` on PATH). Without
`EW_ICEBERG_REST_FIXTURE_DIR` the tier skips:

```
bash test/EngineeredWood.Iceberg.Tests/TestData/rest-fixture/setup.sh ~/iceberg-rest-fixture
$env:EW_ICEBERG_REST_FIXTURE_DIR = "…\iceberg-rest-fixture"
```

The `test` job builds the fixture when Iceberg or UniForm tests are selected, and runs the tier with pyiceberg and
DuckDB. `RestInteropTests`' Spark case runs in the Iceberg nightly.

**The corpora** in `TestData/corpus/` are tables Spark, iceberg-go and iceberg-rust wrote, with what each engine
reads back. The tests over them (`Corpus/`) need no tools. [Their README](../test/EngineeredWood.Iceberg.Tests/TestData/corpus/README.md)
says what they hold and how to regenerate them.

### UniForm for Iceberg

`EngineeredWood.DeltaLake.UniForm.Iceberg.Tests` checks the Iceberg metadata the UniForm converter writes (#1128) in
three ways:

- `IcebergConversionTests` reads it with EW's own Iceberg reader. No tools needed.
- `Interop/UniFormReaderInteropTests` has the Iceberg suite's readers read it: pyiceberg, DuckDB and iceberg-go, as
  the `test` job runs them, and Spark by path (Iceberg Java's HadoopTables, which follows `version-hint.text`), as
  `iceberg-interop-nightly.yml` runs it. The readers are the Iceberg suite's, linked into this project, so the setup,
  the interpreter variables (`EW_ICEBERG_PYTHON`, `EW_ICEBERG_SPARK_PYTHON`, `EW_ICEBERG_GO_DRIVER`) and the
  `EW_REQUIRE_ICEBERG_*` gates are the ones above. Every reader's rows must equal EW's read of the Delta table.
- `Interop/UniFormDeltaSparkInteropTests` has EW and delta-spark 4.3.1 (with its own converter,
  `io.delta:delta-iceberg_2.13:4.3.1`) take turns writing one IcebergCompatV1 or V2 table, and Spark's Iceberg reader
  read each one's conversion, as `iceberg-interop-nightly.yml` runs it. delta-spark runs in a session of its own
  (`Interop/spark/uniform_delta_spark_driver.py`) on the Spark reader's interpreter (`EW_ICEBERG_SPARK_PYTHON`, pyspark
  4.1.2), under the same gate. It puts the Delta jars on its classpath from the Ivy cache (`~/.ivy2.5.2/jars`, or
  `EW_IVY_JARS_DIR`) when they are there, and resolves them from Maven otherwise; on Windows, resolving them in the
  session can hang for good while Spark copies the jars to its executor, so warm the cache first (as the nightly job
  does), and set `EW_ICEBERG_SPARK_JAR` to the Iceberg runtime jar in it for the reader.
- `Corpus/` checks EW's conversion of tables delta-spark wrote, committed in `TestData/corpus/delta-spark-4.3.1` and
  `delta-spark-4.4.1`: `DeltaSparkMetricsCorpusTests` compares its metrics with delta-spark's own conversion, and
  `DeltaSparkCorpusRowsTests` reads both conversions against the rows delta-spark reads (with row lineage on V3).
  No tools needed. The corpora's README says what they hold. `Interop/UniFormReaderInteropTests` has the four readers
  read the corpus tables as well.

To regenerate a corpus, run its generator with a JDK 17, `HADOOP_HOME` on Windows, and an interpreter with the
writer's pyspark and delta-spark, fastavro, pyarrow and (on Windows) tzdata: pyspark 4.1.2 + delta-spark 4.3.1 for
`--delta 4.3.1`, pyspark 4.2.x + delta-spark 4.4.1 for `--delta 4.4.1`. Without `--tables` it replaces the whole
directory, so every file name changes; `--tables a,b` writes only those tables and keeps the rest byte for byte, and
`--rows-only` rewrites `expected-rows.json` from the committed tables. The generator puts the writer's Delta jars on
the classpath from the Ivy cache (`~/.ivy2.5.2/jars`, or `EW_IVY_JARS_DIR`) when they are there, and resolves them
from Maven otherwise; on Windows, resolving them in the session can hang while Spark copies them to its executor:

```
cd test/EngineeredWood.DeltaLake.UniForm.Iceberg.Tests
…\spark41-py\Scripts\python.exe Interop/spark/generate_metrics_corpus.py --delta 4.3.1 --out TestData/corpus/delta-spark-4.3.1
…\spark42-py\Scripts\python.exe Interop/spark/generate_metrics_corpus.py --delta 4.4.1 --out TestData/corpus/delta-spark-4.4.1 --tables v3,v3dv
```

### Lance interop

Most Lance writer tests in `EngineeredWood.Lance.Tests` and `EngineeredWood.Lance.Table.Tests` have
[pylance](https://pypi.org/project/pylance/) read EW's output back (`test/Shared/Pylance.cs`). The
`test` job installs pylance 14.0.3, the release they were established against, and sets
`EW_REQUIRE_LANCE_PYLANCE_INTEROP`. Without pylance those tests skip (45 cases, measured 2026-11-28 on
net10.0). They use the `python` on PATH unless `EW_LANCE_PYTHON` names another interpreter:

```
py -3.13 -m venv lance-py
lance-py\Scripts\pip install pylance==14.0.3 pyarrow==24.0.0
$env:EW_LANCE_PYTHON = "…\lance-py\Scripts\python.exe"
```

A test that checks EW's own reading first and then asks pylance skips at the pylance check. So without
pylance it still runs the EW checks before that point, but not the ones after it.

### Cloud backends

The Azure, S3 and GCS tests in `EngineeredWood.Parquet.Tests` (namespace
`EngineeredWood.Tests.IO`) and some `EngineeredWood.DeltaLake.Table.Tests` tests need local
emulators. They skip when an emulator is not reachable. The `cloud-io` CI job uses these:

| Backend | Emulator | Address |
|---|---|---|
| Azure Blob | Azurite 3.36.0 | `127.0.0.1:10000` |
| S3 | MinIO (`RELEASE.2025-09-07T16-13-09Z`, user/password `minioadmin`) | `127.0.0.1:9000` |
| GCS | storage-testbench v0.63.0 | `127.0.0.1:4443` |

See the `cloud-io` job in `.github/workflows/ci.yml` for the install and start commands.

### Vortex interop

Two suites compare EngineeredWood with upstream vortex. Each uses a Rust tool built from
`test/EngineeredWood.Vortex.Tests/Rust`:

- `VortexCrossValidationTests` gives EW-written files to `vortex-validator`.
- `VortexUpstreamCompatTests` reads upstream's compatibility fixtures (one set per release since
  0.64, about 120 MB) and compares each value with what `vortex-oracle` decodes.

```
cd test/EngineeredWood.Vortex.Tests/Rust
cargo build --release --locked --bin vortex-validator --bin vortex-oracle
cd ..
python UpstreamCompat/fetch_fixtures.py
```

`UpstreamCompat/fixtures.lock.json` pins the releases and their hashes. Downloads go to the
git-ignored `UpstreamCompat/fixtures/`, or to `EW_VORTEX_COMPAT_FIXTURES`. To adopt a new upstream
release, run `fetch_fixtures.py --update` and commit the lock. Without the tools or fixtures these
tests skip. A few fixtures are committed under `TestData/upstream-compat/` and always run.

### Regenerating Avro test data

The `.avro` files in `test/EngineeredWood.Avro.Tests/TestData/` are committed. To regenerate them
(needs `fastavro`):

```
cd test/EngineeredWood.Avro.Tests/TestData
python generate_test_data.py
```

## Running tests

```
dotnet test                                     # everything, every target
dotnet test test/EngineeredWood.Parquet.Tests   # one project
dotnet test --framework net10.0                 # one target (net11.0, net10.0, net472)
dotnet test -p:EwTestNet8=true                  # adds net8.0, as a release does
dotnet test --filter "FullyQualifiedName~CrossValidat"
dotnet test test/EngineeredWood.DeltaLake.Table.Tests -f net10.0 --filter "FullyQualifiedName~Interop"
```

Opt-in tools that skip unless you set a variable:

- `EW_FUZZ_CORPUS=<corpus.json>` runs `SparkFuzzTriage` (Expressions.Arrow) over a corpus from
  `fuzz_expressions.py`.
- `EW_WRITER_CORPUS_DIR=<dir>` writes the Parquet writer byte-identity corpus
  (`WriterByteIdentityCorpus`).

### Only what a branch affects

On a pull request, CI tests only the projects that own the changed files and every project that
references them. Changes it cannot attribute to a project (`Directory.Build.props`, the solution,
`.github/`, unknown paths) run everything, as does every push to `main` that changes code. The
job summary shows what was selected and why. To do the same locally:

```
python .github/scripts/select_projects.py --base origin/main
dotnet test ci-affected.slnf
```

If the script prints `scope: full`, it writes no filter; use `engineered-wood.slnx`. A test that
reads files outside its own project at run time (for example, `EngineeredWood.Parquet.Tests` reads
`parquet-testing/`) must be listed in the script's `RUNTIME_INPUTS`.

## CI jobs

| Workflow / job | Runs on | What it tests |
|---|---|---|
| `ci.yml` / `test (net11.0)`, `test (net10.0)`, `test (net472)` | windows-latest, one job per framework, in parallel | Affected projects' tests on that framework (`-p:EwTestTargetFrameworks=<tfm>`), with delta-rs, DuckDB (and its `iceberg` extension), DataFusion, pyarrow, fastavro, pyiceberg and pylance installed. When Iceberg or UniForm tests are selected it also builds the iceberg-go driver and the Iceberg REST fixture (JDK 17). No Spark, so Spark cases skip. The net11.0 leg also checks for BOMs and packs; the net10.0 leg runs the [Arrow span-lifetime check](../build/span-lifetime-scan/README.md). |
| `ci.yml` / `build` (required) | ubuntu-latest | Passes only if every `test (…)` leg passed. It exists so the required check keeps its name. |
| `ci.yml` / `cloud-io` (required) | ubuntu-latest | Cloud backends against the emulators, net10.0. |
| `ci.yml` / `vortex-interop` | ubuntu-latest | Vortex against upstream (Rust 1.96.0). |
| `ci.yml` / `parquet-alp-interop` | ubuntu-latest | ALP against arrow-rs (Rust 1.96.0). |
| `ci.yml` / `arm64` | ubuntu-24.04-arm | `EngineeredWood.Core.Tests` on net11.0 and net10.0, so the AdvSimd branches run. |
| `interop-nightly.yml` / `interop (spark-4.x, <tfm>)` | ubuntu-latest, JDK 17, Python 3.13 | All Delta interop tiers, once per Spark lane on net10.0, and the `spark-4.2` lane again on net11.0. Also runs on PRs that change the workflow or `Interop/`. |
| `iceberg-interop-nightly.yml` / `iceberg-spark` | ubuntu-latest, JDK 17, Python 3.13 | net10.0: the Iceberg suite's Spark tier and the REST tier's Spark case, the DML fuzz over 48 seeds, and the UniForm suite's Spark reader and delta-spark tests. Also runs on PRs that change the workflow, its drivers, the REST client or fixture, the UniForm converter or its interop tests, or `test/Shared/InteropDriver.cs`. |

## Reading test output

### Skipped tests

An optional tier that cannot run reports **Skipped** with a reason:

```
Skipped ...SparkInteropTests.EwWritten_SimpleTable_SparkReadsSameRowsAndProtocol [1 ms]
  spark_driver.py toolchain unavailable: no python interpreter satisfying
  `import pyspark, delta.tables, json; ...` on PATH
```

A green run with skips has not validated the skipped tier, so read the `Skipped:` count. With
every tool installed and the `spark-4.2` pairing, `DeltaLake.Table` should report 0 skipped. On
`spark-4.1`, the two IcebergCompatV3 cases that need delta-spark 4.4 skip. On `spark-4.0`, the
cases that need Spark 4.1 or delta-spark 4.3 (GA variant, shredded tables, `add.stats_parsed`,
variant statistics) skip as well. Without Spark, every Spark case skips. The `test (…)` jobs are
in that state, so their Spark skips are expected.

### Test counts

To get current counts:

```
dotnet test engineered-wood.slnx -f net10.0 --configuration Release
```

To see how many cases depend on one tier, make that tier unreachable (for example, point its
`EW_*_PYTHON` at an interpreter without the package) and count the skips.

## Parquet compatibility tool

A separate CLI checks the Parquet reader against real-world files from other implementations
(fastparquet, parquet-dotnet, parquet-tools, DuckDB, Hugging Face datasets). It needs no Python:

```
dotnet run --project test/EngineeredWood.Parquet.Compatibility
```

The first run downloads 138 files into `%TEMP%\ew-compat-data`. The tool checks that each file's
metadata parses, decompresses and decodes.

## Benchmarks

```
dotnet run -c Release --project test/EngineeredWood.Parquet.Benchmarks -- --filter "*RowGroupRead*"
dotnet run -c Release --project test/EngineeredWood.Orc.Benchmarks
dotnet run -c Release --project test/EngineeredWood.Avro.Benchmarks
```

Add `--framework net472` to run on .NET Framework (not available for the Lance or
DeltaDotnet benchmarks).

`dotnet run -c Release --project test/EngineeredWood.Parquet.Benchmarks -- cloud` runs an Azure
Blob benchmark. It prompts for a blob URL and account key.
