#!/usr/bin/env python3
# Copyright (c) clast-project. All rights reserved.
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
"""Spark 4.1 + Iceberg 1.12 interop driver for the EngineeredWood Iceberg suite (#953 item 6).

Invoked as:  python iceberg_spark_driver.py <command> <json-args-file> [json-result-file]
        or:  python iceberg_spark_driver.py serve

The same contract as the Delta suite's spark_driver.py, whose header explains the result FILE (Spark's JVM writes
to the inherited stdout on shutdown) and the serve protocol (one request per stdin line,
`<command>\\t<args-file>\\t<result-file>`, then a `__EW_DONE__<name>` marker). The test suite runs it in serve mode:
one SparkSession for the whole run, because a session costs 15-20 s to start and a command about a second.

Tables live in Hadoop catalogs, one per warehouse directory the caller names, with Iceberg's table cache OFF: EW
commits to the same tables between commands, through its own FileSystemCatalog (the same `vN.metadata.json` +
`version-hint.text` layout), and Spark must see each of those commits.

The Iceberg runtime comes from EW_ICEBERG_SPARK_JAR (a local iceberg-spark-runtime jar) when set, else from
spark.jars.packages (Maven, cached by Ivy after the first run).
"""
import decimal
import hashlib
import json
import os
import re
import sys
import traceback

_real_stdout = sys.stdout
sys.stdout = sys.stderr

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"
NS = "db"
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
NTZ_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"

_SESSION = None
_CATALOGS = {}


def _spark():
    global _SESSION
    if _SESSION is not None:
        return _SESSION

    from pyspark.sql import SparkSession

    # Spark starts its Python workers by name. They must be this interpreter: another one fails pyspark's version
    # check, or is not there at all (a PATH with python3 but no python).
    os.environ["PYSPARK_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder.appName("ew-iceberg-interop")
        .master("local[1]")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.ui.enabled", "false")
    )
    jar = os.environ.get("EW_ICEBERG_SPARK_JAR")
    if jar:
        builder = builder.config("spark.jars", jar)
    else:
        builder = builder.config("spark.jars.packages", ICEBERG_PACKAGE)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    _SESSION = spark
    return spark


def _shutdown():
    global _SESSION
    if _SESSION is not None:
        try:
            _SESSION.stop()
        except Exception:
            pass
        _SESSION = None


def _catalog(warehouse):
    """The name of a Hadoop catalog over `warehouse`, registered on first use (Spark instantiates a catalog lazily,
    so one configured after the session started still works)."""
    warehouse = os.path.abspath(warehouse)
    name = _CATALOGS.get(warehouse)
    if name is None:
        name = "w" + hashlib.sha1(warehouse.encode("utf-8")).hexdigest()[:12]
        spark = _spark()
        prefix = f"spark.sql.catalog.{name}"
        spark.conf.set(prefix, "org.apache.iceberg.spark.SparkCatalog")
        spark.conf.set(f"{prefix}.type", "hadoop")
        spark.conf.set(f"{prefix}.warehouse", "file:///" + warehouse.replace("\\", "/").lstrip("/"))
        spark.conf.set(f"{prefix}.cache-enabled", "false")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {name}.{NS}")
        _CATALOGS[warehouse] = name
    return name


def _sql(text):
    return _spark().sql(text)


# ── Scenarios ──
#
# Each scenario builds a TARGET table and a STAGE table from the same DDL, so the two share schema and spec ids. EW
# appends the stage's data files to the target: the files are real files Spark wrote (EW's Iceberg library is
# metadata-only), and the metadata around them is EW's. `predicates` are filters Spark evaluates with its own
# pruning (partition summaries, partition values, column bounds) and again over the collected rows without any,
# so a manifest EW summarized wrongly shows up as a row Spark skipped.
#
# `more` is the change Spark commits on top of EW's commit: ("insert", ref, query) and ("delete", ref, predicate),
# ref None for main or a branch name. Declarative, so the rows main must hold afterwards can be derived without
# Iceberg (see _commit).

TYPED_COLUMNS = (
    "id BIGINT, i INT, d DECIMAL(10, 2), s STRING, bin BINARY, dt DATE, "
    "ts TIMESTAMP_NTZ, tstz TIMESTAMP, f FLOAT, db DOUBLE, flag BOOLEAN"
)

MOR = {"write.delete.mode": "merge-on-read", "write.update.mode": "merge-on-read", "write.merge.mode": "merge-on-read"}


def _typed_rows(start, count):
    rows = []
    for k in range(start, start + count):
        year = 1969 + (k * 7) % 60
        rows.append(
            f"({k}, {(k * 37) % 200 - 100}, "
            f"CAST({(k * 1234567) % 2000000 / 100 - 10000:.2f} AS DECIMAL(10, 2)), "
            f"'{['alpha', 'beta', 'gamma', 'delta', 'caf' + chr(0xE9), 'zeta', ''][k % 7]}{k}', "
            f"X'{(k * 2654435761) % (1 << 32):08x}', "
            f"DATE '{year}-{1 + k % 12:02d}-{1 + k % 28:02d}', "
            f"TIMESTAMP_NTZ '{year}-{1 + (k * 5) % 12:02d}-{1 + (k * 3) % 28:02d} {k % 24:02d}:{(k * 7) % 60:02d}:{(k * 11) % 60:02d}.{(k * 123457) % 1000000:06d}', "
            f"TIMESTAMP '{year + 1}-{1 + (k * 7) % 12:02d}-{1 + (k * 5) % 28:02d} {(k * 5) % 24:02d}:{(k * 3) % 60:02d}:{k % 60:02d}.{(k * 654321) % 1000000:06d}+00:00', "
            f"CAST({k * 1.5 - 20} AS FLOAT), {k * -2.25 + 0.125}, {'true' if k % 3 else 'false'})"
        )
    return ", ".join(rows)


def _props(version, extra=None):
    props = {"format-version": str(version)}
    props.update(extra or {})
    return ", ".join(f"'{k}' = '{v}'" for k, v in props.items())


TYPED_PREDICATES = [
    "id = 3", "id = 11", "id BETWEEN 9 AND 12", "id > 100",
    "i < 0", "d > 0", "s LIKE 'gamma%'", "dt < DATE '1990-01-01'",
    "ts >= TIMESTAMP_NTZ '2000-01-01 00:00:00'", "tstz < TIMESTAMP '1990-01-01 00:00:00+00:00'",
    "flag", "f IS NULL",
]


class V2Typed:
    """Unpartitioned, every common type, with the metadata Spark keeps beside the snapshots: a custom property, a
    sort order, a tag, and a statistics file."""

    name = "v2_typed"
    predicates = TYPED_PREDICATES

    @staticmethod
    def build(t, staged):
        _sql(f"CREATE TABLE {t} ({TYPED_COLUMNS}) USING iceberg TBLPROPERTIES ({_props(2, {'ew.custom': 'kept'})})")
        _sql(f"ALTER TABLE {t} WRITE ORDERED BY id")
        if staged:
            _sql(f"INSERT INTO {t} VALUES {_typed_rows(9, 6)}")
            return
        _sql(f"INSERT INTO {t} VALUES {_typed_rows(1, 4)}")
        _sql(f"INSERT INTO {t} VALUES {_typed_rows(5, 4)}")
        _sql(f"ALTER TABLE {t} CREATE TAG before_ew")
        catalog, _, in_catalog = t.partition(".")  # "w....db.target" -> "w...", "db.target"
        _sql(f"CALL {catalog}.system.compute_table_stats(table => '{in_catalog}')")

    more = [("insert", None, f"VALUES {_typed_rows(20, 3)}")]


class V2Partitioned:
    """Partitioned by bucket, truncate, day and identity, so EW's manifest carries partition tuples and summaries
    for four transforms."""

    name = "v2_part"
    predicates = TYPED_PREDICATES + ["flag = false", "s >= 'zeta'", "tstz >= TIMESTAMP '2020-06-01 00:00:00+00:00'"]

    @staticmethod
    def build(t, staged):
        _sql(f"""CREATE TABLE {t} ({TYPED_COLUMNS}) USING iceberg
                 PARTITIONED BY (bucket(4, id), truncate(3, s), days(tstz), flag)
                 TBLPROPERTIES ({_props(2)})""")
        _sql(f"INSERT INTO {t} VALUES {_typed_rows(9, 6) if staged else _typed_rows(1, 8)}")

    more = [("insert", None, f"VALUES {_typed_rows(20, 3)}"), ("delete", None, "id = 3")]


class V2Evolved:
    """Schema and partition evolution before EW's append: a column added and one renamed, and the spec replaced, so
    EW appends under spec 1 and schema 2 while older manifests stay under spec 0."""

    name = "v2_evolved"
    predicates = ["id = 3", "id >= 40", "part = 1", "name LIKE 'row1%'", "extra IS NULL", "extra > 5"]

    @staticmethod
    def build(t, staged):
        _sql(f"CREATE TABLE {t} (id BIGINT, s STRING, part INT) USING iceberg PARTITIONED BY (part) "
             f"TBLPROPERTIES ({_props(2)})")
        if not staged:
            _sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 3 AS INT) FROM range(0, 20)")
        _sql(f"ALTER TABLE {t} ADD COLUMN extra INT")
        _sql(f"ALTER TABLE {t} RENAME COLUMN s TO name")
        _sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD part WITH bucket(2, id)")
        start, end = (40, 50) if staged else (20, 30)
        _sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 3 AS INT), CAST(id % 7 AS INT) "
             f"FROM range({start}, {end})")

    more = [("insert", None, "SELECT id, concat('row', id), 1, 9 FROM range(60, 63)"), ("delete", None, "id = 45")]


class V2PositionDeletes:
    """Merge-on-read DELETE and UPDATE before EW's append: the position-delete files and their manifests must carry
    forward and keep applying."""

    name = "v2_posdel"
    predicates = ["id = 5", "id = 9", "id >= 100", "part = 0", "s = 'updated'"]

    @staticmethod
    def build(t, staged):
        _sql(f"CREATE TABLE {t} (id BIGINT, s STRING, part INT) USING iceberg PARTITIONED BY (part) "
             f"TBLPROPERTIES ({_props(2, MOR)})")
        if staged:
            _sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 2 AS INT) FROM range(100, 120)")
            return
        _sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 2 AS INT) FROM range(0, 40)")
        _sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 2 AS INT) FROM range(40, 80)")
        _sql(f"DELETE FROM {t} WHERE id % 5 = 0")
        _sql(f"UPDATE {t} SET s = 'updated' WHERE id % 9 = 0")

    more = [("delete", None, "id % 10 = 1")]


class V2Branches:
    """A branch and a tag beside main: EW's append moves main only, and both other refs keep reading what they
    did."""

    name = "v2_branches"
    predicates = ["id = 1", "id >= 100", "s = 'main'"]

    @staticmethod
    def build(t, staged):
        _sql(f"CREATE TABLE {t} (id BIGINT, s STRING) USING iceberg TBLPROPERTIES ({_props(2)})")
        if staged:
            _sql(f"INSERT INTO {t} SELECT id, 'ew' FROM range(200, 205)")
            return
        _sql(f"INSERT INTO {t} SELECT id, 'main' FROM range(0, 5)")
        _sql(f"ALTER TABLE {t} CREATE TAG t1")
        _sql(f"ALTER TABLE {t} CREATE BRANCH b1")
        _sql(f"INSERT INTO {t}.branch_b1 SELECT id, 'b1' FROM range(100, 103)")
        _sql(f"INSERT INTO {t} SELECT id, 'main' FROM range(5, 8)")

    more = [("insert", None, "SELECT id, 'main' FROM range(8, 10)"),
            ("insert", "b1", "SELECT id, 'b1' FROM range(103, 105)")]


class V3DeletionVectors:
    """v3 with deletion vectors, three of them in one Puffin file. EW appends the stage's file (new rows take row ids
    from the table's next-row-id), then removes one data file and its DV, which must leave every other row's _row_id
    where it was."""

    name = "v3_dv"
    predicates = ["id = 3", "id >= 100", "s = 'updated'"]
    lineage = True

    @staticmethod
    def build(t, staged):
        _sql(f"CREATE TABLE {t} (id BIGINT, s STRING) USING iceberg TBLPROPERTIES ({_props(3, MOR)})")
        if staged:
            _sql(f"INSERT INTO {t} SELECT id, concat('row', id) FROM range(500, 510)")
            return
        for start in (0, 100, 200):
            _sql(f"INSERT INTO {t} SELECT id, concat('row', id) FROM range({start}, {start + 50})")
        _sql(f"DELETE FROM {t} WHERE id % 7 = 0")
        _sql(f"UPDATE {t} SET s = 'updated' WHERE id IN (1, 101, 201)")

    more = [("insert", None, "SELECT id, concat('row', id) FROM range(300, 310)"), ("delete", None, "id = 2")]


class V3Evolved:
    """v3, merge-on-read, partitioned by part and then also by bucket(2, id), so its first files are under spec 0 and
    the rest under spec 1. EW commits, in one snapshot, the stage's rows (spec 1) and a deletion vector for a spec-0
    file, which Iceberg Java lists under spec 0 (#1074). The stage is evolved the same way, so its spec 1 is the
    target's."""

    name = "v3_evolved"
    predicates = ["id = 3", "id >= 20", "part = 1", "id >= 100"]
    lineage = True

    @staticmethod
    def build(t, staged):
        _sql(f"CREATE TABLE {t} (id BIGINT, s STRING, part INT) USING iceberg PARTITIONED BY (part) "
             f"TBLPROPERTIES ({_props(3, MOR)})")
        if not staged:
            _sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 3 AS INT) FROM range(0, 20)")
        _sql(f"ALTER TABLE {t} ADD PARTITION FIELD bucket(2, id)")
        start, end = (100, 110) if staged else (20, 30)
        _sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 3 AS INT) FROM range({start}, {end})")

    more = [("insert", None, "SELECT id, concat('row', id), 2 FROM range(300, 304)"), ("delete", None, "id IN (4, 21)")]


class V3Sorted:
    """v3, merge-on-read, with a sort order (s DESC NULLS LAST, id) and deletion vectors. Six inserts of ten rows hold
    s values out of id order, some null, so the files' ranges of the order overlap. A sorted rewrite (EW's of the
    target, Spark's own of a twin built by the same statements, `build`) writes files of ascending, disjoint ranges.
    The stage is unused."""

    name = "v3_sorted"
    predicates = ["id = 3", "s IS NULL", "s >= 'm'", "id >= 30"]
    lineage = True

    @staticmethod
    def build(t, staged):
        _sql(f"CREATE TABLE {t} (id BIGINT, s STRING) USING iceberg TBLPROPERTIES ({_props(3, MOR)})")
        _sql(f"ALTER TABLE {t} WRITE ORDERED BY s DESC NULLS LAST, id")
        if staged:
            return
        for start in range(0, 60, 10):
            _sql(f"INSERT INTO {t} SELECT id, CASE WHEN id % 11 = 0 THEN NULL "
                 f"ELSE concat(substr('qwertyuiopasdfghjklzxcvbnm', CAST(id * 7 % 26 + 1 AS INT), 1), id) END "
                 f"FROM range({start}, {start + 10})")
        _sql(f"DELETE FROM {t} WHERE id % 9 = 4")

    more = [("insert", None, "SELECT id, concat('n', id) FROM range(300, 305)"), ("delete", None, "id = 3")]


class V3ZOrdered:
    """v3, merge-on-read, with deletion vectors and a timestamptz column. Six inserts of ten rows hold s and ts values
    out of id order, ts before and after 1970 with fractions of a second and some null, so a z-order by (ts, s, id)
    puts rows far from id order. A z-ordered rewrite (EW's of the target, Spark's own of a twin built by the same
    statements, `build`) writes files of ascending, disjoint ranges of the z-value; with id among the columns no two
    rows share one. The stage is unused."""

    name = "v3_zordered"
    predicates = ["id = 3", "ts IS NULL", "s >= 'm'", "id >= 30", "ts < TIMESTAMP '1970-01-01 00:00:00+00:00'"]
    lineage = True

    @staticmethod
    def build(t, staged):
        _sql(f"CREATE TABLE {t} (id BIGINT, s STRING, ts TIMESTAMP) USING iceberg TBLPROPERTIES ({_props(3, MOR)})")
        if staged:
            return
        for start in range(0, 60, 10):
            _sql(f"INSERT INTO {t} SELECT id, "
                 f"concat(substr('qwertyuiopasdfghjklzxcvbnm', CAST(id * 7 % 26 + 1 AS INT), 1), id), "
                 f"CASE WHEN id % 13 = 0 THEN NULL "
                 f"ELSE timestamp_micros((id * 37 % 60 - 30) * 3600000000 + (id % 4 - 2) * 500000) END "
                 f"FROM range({start}, {start + 10})")
        _sql(f"DELETE FROM {t} WHERE id % 9 = 4")

    more = [("insert", None, "SELECT id, concat('n', id), timestamp_micros(id) FROM range(300, 305)"),
            ("delete", None, "id = 3")]


class V3Overwrite:
    """v3, merge-on-read, partitioned by part, with deletion vectors in every partition. EW overwrites part = 1 by
    filter with the stage's rows (OverwriteFiles, #1065), which removes that partition's files and their DVs, then
    deletes part = 2 by filter (DeleteFiles). Every surviving row keeps its _row_id and sequence number."""

    name = "v3_overwrite"
    predicates = ["part = 1", "part = 2", "id >= 500", "id = 3"]
    lineage = True

    @staticmethod
    def build(t, staged):
        _sql(f"CREATE TABLE {t} (id BIGINT, s STRING, part INT) USING iceberg PARTITIONED BY (part) "
             f"TBLPROPERTIES ({_props(3, MOR)})")
        if staged:
            _sql(f"INSERT INTO {t} SELECT id, concat('new', id), 1 FROM range(500, 510)")
            return
        for start in (0, 30):
            _sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 3 AS INT) FROM range({start}, {start + 30})")
        _sql(f"DELETE FROM {t} WHERE id % 7 = 0")

    more = [("insert", None, "SELECT id, concat('row', id), 0 FROM range(300, 310)"), ("delete", None, "id = 3")]


class EwUpgraded:
    """Not built by Spark: EW creates the target itself, a v2 table (id BIGINT, s STRING, part INT) partitioned by
    part, appends to it twice, upgrades it to v3 by setting format-version, and appends again (#1067). Spark reads the
    row lineage EW's first v3 commit assigned, then commits on top. There is no `create` for it, only `describe` and
    `commit_on_top`."""

    name = "ew_upgraded"
    predicates = ["id = 3", "part = 1", "id >= 100"]
    lineage = True
    build = None
    more = [("insert", None, "SELECT id, concat('row', id), CAST(id % 3 AS INT) FROM range(300, 305)"),
            ("delete", None, "id = 3")]


class EwDefaults:
    """Not built by Spark: EW creates a v3 target whose rows rely on initial-default and write-default (#1067; see
    IcebergDefaultsInteropTests.BuildAsync). Spark reads it, then deletes on top."""

    name = "ew_defaults"
    predicates = ["c_int = 34", "c_int = 35", "c_string = 'w'", "c_late IS NULL", "c_late = 9", "id >= 100"]
    lineage = True
    build = None
    more = [("delete", None, "id = 3")]


class EwBooleans:
    """Not built by Spark: EW writes the target's data files itself, with a required and an optional boolean column
    (IcebergSparkInteropTests.Spark_ReadsBooleansEwWrote). Spark reads them through Iceberg's vectorized reader, which
    refuses RLE booleans. There is no `create` for it, only `describe`."""

    name = "ew_booleans"
    predicates = ["flag", "NOT flag", "opt IS NULL", "opt", "id >= 50"]
    build = None
    more = []


class EwEvolved:
    """Not built by Spark: EW rebuilds one of the corpus tables whose partition spec evolved, writing its rows under
    each of its specs (IcebergPartitionEvolutionInteropTests). Spark only reads it."""

    name = "ew_evolved"
    predicates = ["id >= 0"]  # the test passes predicates over each table's partition sources
    build = None
    more = []


SCENARIOS = {s.name: s for s in (V2Typed, V2Partitioned, V2Evolved, V2PositionDeletes, V2Branches, V3DeletionVectors,
                                 V3Evolved, V3Sorted, V3ZOrdered, V3Overwrite, EwUpgraded, EwDefaults, EwBooleans, EwEvolved)}


# ── What Spark reads ──


def _rows(df):
    from pyspark.sql import functions as F

    options = {"timestampFormat": TS_FORMAT, "timestampNTZFormat": NTZ_FORMAT}
    # Non-integral numbers stay the text Spark wrote, so a decimal keeps its scale and a double its digits.
    return [json.loads(r.j, parse_float=str)
            for r in df.select(F.to_json(F.struct("*"), options).alias("j")).collect()]


def _table_rows(source, order):
    return _rows(_spark().table(source).orderBy(*order))


def _metadata_location(warehouse, table):
    """The newest vN.metadata.json of a Hadoop-layout table, by N."""
    directory = os.path.join(os.path.abspath(warehouse), NS, table, "metadata")
    versions = [int(m.group(1)) for f in os.listdir(directory) if (m := re.fullmatch(r"v(\d+)\.metadata\.json", f))]
    return os.path.join(directory, f"v{max(versions)}.metadata.json")


def _pruned_counts(t, predicates):
    """For each predicate: rows Spark returns with its own pruning, and rows that match among ALL rows of the
    table, filtered after the scan with nothing pruned. The rows are checkpointed in the JVM rather than collected
    into Python, which cannot hold a timestamp before 1970 on Windows (datetime.fromtimestamp refuses it)."""
    spark = _spark()
    spark.table(t).localCheckpoint(eager=True).createOrReplaceTempView("ew_unpruned")
    return [{"predicate": p,
             "pruned": spark.sql(f"SELECT count(*) AS n FROM {t} WHERE {p}").collect()[0].n,
             "unpruned": spark.sql(f"SELECT count(*) AS n FROM ew_unpruned WHERE {p}").collect()[0].n}
            for p in predicates]


def _describe(warehouse, table, scenario, predicates=None):
    catalog = _catalog(warehouse)
    t = f"{catalog}.{NS}.{table}"
    out = {
        "metadata_location": _metadata_location(warehouse, table),
        "rows": _table_rows(t, ["id"]),
        "snapshots": _table_rows(f"{t}.snapshots", ["committed_at", "snapshot_id"]),
        "files": _rows(_spark().table(f"{t}.files").drop("readable_metrics").orderBy("content", "file_path")),
        "manifests": _table_rows(f"{t}.manifests", ["path"]),
        "refs": _table_rows(f"{t}.refs", ["name"]),
        "pruned": _pruned_counts(t, scenario.predicates if predicates is None else predicates),
    }
    out["rows_by_ref"] = {
        ref["name"]: _table_rows(f"{t}.{'branch' if ref['type'] == 'BRANCH' else 'tag'}_{ref['name']}", ["id"])
        for ref in out["refs"] if ref["name"] != "main"
    }
    if getattr(scenario, "lineage", False):
        out["lineage"] = _rows(_sql(
            f"SELECT id, _row_id, _last_updated_sequence_number, _file FROM {t} ORDER BY id"))
    return out


# ── Commands ──


def cmd_create(args):
    """Builds a scenario's target and stage tables; returns what Spark reads of each."""
    scenario = SCENARIOS[args["scenario"]]
    catalog = _catalog(args["warehouse"])
    for table, staged in (("target", False), ("stage", True)):
        scenario.build(f"{catalog}.{NS}.{table}", staged)
    return {
        "spark_version": _spark().version,
        "target": _describe(args["warehouse"], "target", scenario),
        "stage": _describe(args["warehouse"], "stage", scenario),
    }


def cmd_describe(args):
    scenario = SCENARIOS[args["scenario"]]
    # A caller may name the predicates to prune by, for a table whose columns the scenario does not know.
    return _describe(args["warehouse"], args.get("table", "target"), scenario, args.get("predicates"))


def _plain(name):
    if not re.fullmatch(r"[A-Za-z0-9_]+", name):
        raise ValueError("table must be a plain identifier")
    return name


def cmd_build(args):
    """Builds `table` as a scenario builds its target, by the same statements: a twin to compare the target with."""
    scenario = SCENARIOS[args["scenario"]]
    table = _plain(args["table"])
    scenario.build(f"{_catalog(args['warehouse'])}.{NS}.{table}", False)
    return _describe(args["warehouse"], table, scenario)


def cmd_files_in_order(args):
    """Each live data file of `table` (path, sort_order_id, record count, spec), its live delete files (path,
    content), and the table's rows with `columns`, by file and position within it: the order each file holds its rows
    in."""
    table = _plain(args["table"])
    t = f"{_catalog(args['warehouse'])}.{NS}.{table}"
    columns = ", ".join(_plain(c) for c in args["columns"])
    return {
        "files": _rows(_sql(f"SELECT file_path, sort_order_id, record_count, spec_id FROM {t}.files "
                            f"WHERE content = 0 ORDER BY file_path")),
        "delete_files": _rows(_sql(f"SELECT file_path, content FROM {t}.delete_files ORDER BY file_path")),
        "rows": _rows(_sql(f"SELECT {columns}, _file, _pos FROM {t} ORDER BY _file, _pos")),
    }


def cmd_rewrite_data_files(args):
    """Spark's own compaction of `table`: CALL system.rewrite_data_files with `strategy`, `options` and, when given,
    `sort_order` (such as 'zorder(a, b)'). Returns the
    procedure's counts and what files_in_order lists afterwards."""
    table = _plain(args["table"])
    catalog = _catalog(args["warehouse"])
    strategy = _plain(args["strategy"])
    options = ", ".join(f"'{k}', '{v}'" for k, v in args["options"].items())
    sort_order = args.get("sort_order")
    order = "" if sort_order is None else f"sort_order => '{sort_order}', "
    result = _sql(f"CALL {catalog}.system.rewrite_data_files(table => '{NS}.{table}', strategy => '{strategy}', "
                  f"{order}options => map({options}))").collect()[0].asDict()
    return {"result": result, **cmd_files_in_order(args)}


def _commit(t, ops):
    """Runs a scenario's `more` against `t`, and returns the snapshot it started from with the rows main must hold
    afterwards. Those are derived from that snapshot's rows with plain DataFrame operations (a union for an insert,
    a filter for a delete), so a commit that lost or changed rows it should have kept does not also move the
    expected answer."""
    from pyspark.sql import functions as F

    main_snapshot = _sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'main'").collect()[0].snapshot_id
    expected = _sql(f"SELECT * FROM {t} VERSION AS OF {main_snapshot}")
    schema = expected.schema
    for kind, ref, text in ops:
        target = t if ref is None else f"{t}.branch_{ref}"
        if kind == "insert":
            _sql(f"INSERT INTO {target} {text}")
            if ref is None:
                expected = expected.unionAll(_sql(text).toDF(*schema.names).select(
                    *[F.col(f.name).cast(f.dataType) for f in schema.fields]))
        elif kind == "delete":
            _sql(f"DELETE FROM {target} WHERE {text}")
            if ref is None:
                expected = expected.filter(f"NOT coalesce({text}, false)")
        else:
            raise ValueError(f"unknown operation {kind}")
    return main_snapshot, _rows(expected.orderBy("id"))


def cmd_commit_on_top(args):
    """Spark commits the scenario's change on top of main as it now stands (EW's commit), then rewrites every
    manifest, which reads each entry EW wrote. Returns the snapshot Spark started from, the rows main must then
    hold, and what Spark reads after its commit and after the rewrite."""
    scenario = SCENARIOS[args["scenario"]]
    catalog = _catalog(args["warehouse"])
    t = f"{catalog}.{NS}.target"
    base, expected = _commit(t, scenario.more)
    after_commit = _describe(args["warehouse"], "target", scenario)
    _sql(f"CALL {catalog}.system.rewrite_manifests(table => '{NS}.target')")
    return {"base_snapshot_id": base, "expected_rows": expected,
            "after_commit": after_commit, "after_rewrite": _describe(args["warehouse"], "target", scenario)}


class _Alternating:
    """Not built by Spark: EW creates the table, and EW and Spark take turns committing to it
    (IcebergSparkInteropTests.EwAndSpark_AlternateCommits, #1066). `lineage` is set per call: a v2 table has none."""

    predicates = ["part = 0", "part = 1", "part = 2", "id >= 100"]

    def __init__(self, lineage):
        self.lineage = lineage


def cmd_steps(args):
    """Spark's turn in an alternation: runs `ops` in order against `table`, one commit each, and returns what Spark
    reads afterwards. Each op is {"kind": "insert", "rows": query} (INSERT INTO), {"kind": "overwrite", "filter":
    predicate, "rows": query} (DataFrameWriterV2.overwrite: Iceberg's overwriteByRowFilter, which replaces the files
    the filter matches whole), {"kind": "delete", "where": predicate} (DELETE FROM, in the table's own
    write.delete.mode), {"kind": "update", "set": assignments, "where": predicate} (UPDATE, in write.update.mode) or
    {"kind": "merge", "source": query, "clauses": clauses} (MERGE INTO t USING (query) s ON t.id = s.id clauses, in
    write.merge.mode, and WITH SCHEMA EVOLUTION when "evolve" is true). An overwrite's query names its columns as the table does: writeTo resolves them by name."""
    from pyspark.sql import functions as F

    table = args["table"]
    if not re.fullmatch(r"[A-Za-z0-9_]+", table):
        raise ValueError("table must be a plain identifier")
    t = f"{_catalog(args['warehouse'])}.{NS}.{table}"
    for op in args["ops"]:
        kind = op["kind"]
        if kind == "insert":
            _sql(f"INSERT INTO {t} {op['rows']}")
        elif kind == "overwrite":
            _sql(op["rows"]).writeTo(t).overwrite(F.expr(op["filter"]))
        elif kind == "delete":
            _sql(f"DELETE FROM {t} WHERE {op['where']}")
        elif kind == "update":
            _sql(f"UPDATE {t} SET {op['set']} WHERE {op['where']}")
        elif kind == "merge":
            evolve = "WITH SCHEMA EVOLUTION " if op.get("evolve") else ""
            _sql(f"MERGE {evolve}INTO {t} t USING ({op['source']}) s ON t.id = s.id {op['clauses']}")
        else:
            raise ValueError(f"unknown operation {kind}")
    return _describe(args["warehouse"], table, _Alternating(args["lineage"]))


def cmd_read(args):
    """What Spark reads of `table` now, with its lineage columns when `lineage`."""
    return _describe(args["warehouse"], args["table"], _Alternating(args["lineage"]))


def cmd_time_travel(args):
    """What Spark reads of `table` at each of `snapshot_ids` (VERSION AS OF), ordered by id, or the error it raises,
    by snapshot id; and the snapshots its `history` table names, with whether each is an ancestor of main."""
    catalog = _catalog(args["warehouse"])
    t = f"{catalog}.{NS}.{args['table']}"
    reads = {}
    for snapshot_id in args["snapshot_ids"]:
        try:
            reads[str(snapshot_id)] = {"rows": _rows(_sql(f"SELECT * FROM {t} VERSION AS OF {int(snapshot_id)} ORDER BY id"))}
        except Exception as exc:  # noqa: BLE001 - the error is the answer
            reads[str(snapshot_id)] = {"error": str(exc)}
    return {"reads": reads, "history": _table_rows(f"{t}.history", ["made_current_at", "snapshot_id"])}


def _partition_stats_rows(t, snapshot_id):
    """The rows of `t`'s partition statistics file for `snapshot_id`, as Iceberg's own PartitionStatisticsScan reads
    them (the one reader Java has): spec|partition|counts|total|last_updated_snapshot_id|last_updated_at|dv_count, the
    partition's values as Java holds them (a decimal as its unscaled value), dv_count '-' below v3."""
    spark = _spark()
    jvm = spark._jvm
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, t)
    v3 = jvm.org.apache.iceberg.TableUtil.formatVersion(table) >= 3
    obj = jvm.java.lang.Class.forName("java.lang.Object")
    rows = []
    it = table.newPartitionStatisticsScan().useSnapshot(snapshot_id).scan().iterator()
    while it.hasNext():
        r = it.next()
        p = r.partition()
        values = []
        for i in range(p.size()):
            v = p.get(i, obj)
            if isinstance(v, decimal.Decimal):
                v = int(v.scaleb(-v.as_tuple().exponent))  # py4j converts a BigDecimal; its unscaled value
            elif v is not None and not isinstance(v, (int, str, float, bool)):
                name = v.getClass().getName()
                v = v.unscaledValue().toString() if name == "java.math.BigDecimal" else v.toString()
            values.append("null" if v is None else str(v))
        fields = [r.specId(), "(" + ",".join(values) + ")", r.dataRecordCount(), r.dataFileCount(),
                  r.totalDataFileSizeInBytes(), r.positionDeleteRecordCount(), r.positionDeleteFileCount(),
                  r.equalityDeleteRecordCount(), r.equalityDeleteFileCount(), r.totalRecords(),
                  r.lastUpdatedSnapshotId(), r.lastUpdatedAt(), r.dvCount() if v3 else "-"]
        rows.append("|".join("null" if f is None else str(f) for f in fields))
    return rows


def cmd_partition_stats(args):
    """Partition statistics (#1170): runs `statements` against `table` (each with {t} for its name), then, when
    `compute`, Spark's CALL system.compute_partition_stats on main's current snapshot; and returns main's snapshot,
    the registered files (snapshot_id, path), and the rows of each snapshot in `read` as Java reads them."""
    table = _plain(args["table"])
    catalog = _catalog(args["warehouse"])
    t = f"{catalog}.{NS}.{table}"
    for statement in args.get("statements", []):
        _sql(statement.replace("{t}", t))
    computed = None
    if args.get("compute"):
        computed = _sql(f"CALL {catalog}.system.compute_partition_stats(table => '{NS}.{table}')").collect()[0][0]
    spark = _spark()
    jtable = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, t)
    current = jtable.currentSnapshot()
    files = [{"snapshot_id": f.snapshotId(), "path": f.path()} for f in jtable.partitionStatisticsFiles()]
    return {"snapshot_id": None if current is None else current.snapshotId(), "computed": computed, "files": files,
            "reads": {str(s): _partition_stats_rows(t, int(s)) for s in args.get("read", [])}}


def _statistics_files(t):
    """`t`'s registered table-statistics files as Java reads them: each file's metadata entry, and each blob of its
    Puffin footer with the codec it is stored with and its theta sketch as datasketches-java (the runtime's shaded
    copy) wraps it: the estimate and the compact image re-serialized (hex)."""
    spark = _spark()
    jvm = spark._jvm
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, t)
    sketches = jvm.org.apache.iceberg.shaded.org.apache.datasketches
    files = []
    for f in table.statisticsFiles():
        entries = [{"type": b.type(), "fields": list(b.fields()), "snapshot_id": b.sourceSnapshotId(),
                    "sequence_number": b.sourceSnapshotSequenceNumber(), "properties": dict(b.properties())}
                   for b in f.blobMetadata()]
        reader = (jvm.org.apache.iceberg.puffin.Puffin.read(table.io().newInputFile(f.path()))
                  .withFileSize(f.fileSizeInBytes()).withFooterSize(f.fileFooterSizeInBytes()).build())
        try:
            footer = reader.fileMetadata()
            blobs = []
            it = reader.readAll(footer.blobs()).iterator()
            while it.hasNext():
                pair = it.next()
                b = pair.first()
                data = jvm.org.apache.iceberg.util.ByteBuffers.toByteArray(pair.second())
                sketch = sketches.theta.CompactSketch.wrap(sketches.memory.Memory.wrap(data))
                codec = b.compressionCodec()
                blobs.append({"type": b.type(), "fields": list(b.inputFields()), "codec": None if codec is None else str(codec),
                              "estimate": sketch.getEstimate(), "sketch": bytes(sketch.toByteArray()).hex()})
            created_by = footer.properties().get("created-by")
        finally:
            reader.close()
        files.append({"snapshot_id": f.snapshotId(), "path": f.path(), "entries": entries, "blobs": blobs,
                      "created_by": created_by})
    return files


def cmd_table_stats(args):
    """Table statistics (#1239): runs `statements` against `table` (each with {t} for its name), then, when `compute`,
    Spark's CALL system.compute_table_stats on main's current snapshot (of `columns`, when given); and returns main's
    snapshot and the registered statistics files as Java reads them (`_statistics_files`)."""
    table = _plain(args["table"])
    catalog = _catalog(args["warehouse"])
    t = f"{catalog}.{NS}.{table}"
    for statement in args.get("statements", []):
        _sql(statement.replace("{t}", t))
    computed = None
    if args.get("compute"):
        columns = args.get("columns")
        extra = "" if not columns else ", columns => array(" + ", ".join(_sql_string(c) for c in columns) + ")"
        computed = _sql(f"CALL {catalog}.system.compute_table_stats(table => '{NS}.{table}'{extra})").collect()[0][0]
    spark = _spark()
    current = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, t).currentSnapshot()
    return {"snapshot_id": None if current is None else current.snapshotId(), "computed": computed,
            "files": _statistics_files(t)}


def cmd_variant_plan(args):
    """Variant writes (#1252): runs `statements` against `table` (each with {t} for its name); then, for each of
    `filters` ({"path", "type", "op", "value"}), the data files Iceberg Java's InclusiveMetricsEvaluator keeps for
    `op`(extract(`column`, path, type), value), with the rows `try_variant_get` matches among ALL rows; and every row
    as Spark reads it: id and the variant as JSON (to_json), ordered by id.

    The evaluator is Java's file pruning by column metrics, called directly on each live data file: Spark 4.1 does not
    push variant_get down to Iceberg, and Java 1.12's own TableScan.filter(extract ...).planFiles() throws ("Unsupported
    term"), because SnapshotScan logs the filter through ExpressionUtil.describe, which has no case for an extract. Each
    file's bounds are re-wrapped little-endian first (see little_endian)."""
    table = _plain(args["table"])
    column = _plain(args["column"])
    t = f"{_catalog(args['warehouse'])}.{NS}.{table}"
    for statement in args.get("statements", []):
        _sql(statement.replace("{t}", t))
    spark = _spark()
    jvm = spark._jvm
    expressions = jvm.org.apache.iceberg.expressions.Expressions
    jtable = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, t)
    little = jvm.java.nio.ByteOrder.LITTLE_ENDIAN

    def little_endian(bounds):
        # Java 1.12 parses a variant bound with Variant.from, which refuses a big-endian buffer, and a bound read from
        # a manifest is one: the evaluator throws "Unsupported byte order: big endian" for every file, Spark's too
        # (MEASURED, #1252).
        out = jvm.java.util.HashMap()
        if bounds is not None:
            for key in bounds.keySet():
                out.put(key, bounds.get(key).duplicate().order(little))
        return out

    live = []
    it = jtable.newScan().includeColumnStats().planFiles().iterator()
    while it.hasNext():
        file = it.next().file()
        metrics = jvm.org.apache.iceberg.Metrics(
            file.recordCount(), file.columnSizes(), file.valueCounts(), file.nullValueCounts(), file.nanValueCounts(),
            little_endian(file.lowerBounds()), little_endian(file.upperBounds()))
        live.append(jvm.org.apache.iceberg.DataFiles.builder(jtable.specs().get(file.specId()))
                    .copy(file).withMetrics(metrics).build())
    plans = []
    for f in args.get("filters", []):
        term = expressions.extract(column, f["path"], f["type"])
        value = f["value"]
        if f["type"] == "long":
            value = jvm.java.lang.Long.valueOf(int(value))
        predicate = {"=": expressions.equal, "<": expressions.lessThan, ">": expressions.greaterThan}[f["op"]](term, value)
        evaluator = jvm.org.apache.iceberg.expressions.InclusiveMetricsEvaluator(jtable.schema(), predicate)
        files = [str(file.location()) for file in live if evaluator.eval(file)]
        sql_type = {"int": "int", "long": "bigint", "string": "string"}[f["type"]]
        literal = _sql_string(value) if f["type"] == "string" else str(int(f["value"]))
        matching = _sql(f"SELECT count(*) AS n FROM {t} WHERE try_variant_get({column}, '{f['path']}', '{sql_type}') "
                        f"{f['op']} {literal}").collect()[0].n
        plans.append({"files": sorted(files), "matching": matching})
    rows = [{"id": r.id, "v": r.v} for r in _sql(f"SELECT id, to_json({column}) AS v FROM {t} ORDER BY id").collect()]
    files = sorted(str(r.file_path) for r in _sql(f"SELECT file_path FROM {t}.files").collect())
    return {"plans": plans, "rows": rows, "files": files}


FUZZ_COLUMNS = "id, s, part, n"


def _fuzz_read(t, snapshot_id, lineage):
    columns = FUZZ_COLUMNS + (", _row_id, _last_updated_sequence_number" if lineage else "")
    return _rows(_sql(f"SELECT {columns} FROM {t} VERSION AS OF {int(snapshot_id)} ORDER BY id"))


def _main_snapshot(t):
    rows = _sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'main'").collect()
    return rows[0].snapshot_id if rows else None


def cmd_dml_fuzz(args):
    """A batch of Spark's steps in the differential DML fuzz test (IcebergSparkInteropTests.DmlFuzz, #1109), so one
    command runs many steps instead of one each.

    First runs `setup` (SQL statements, e.g. the CREATE TABLE when Spark creates the table), then reads each snapshot
    in `reads` (the ones EW committed since the last batch). Then, for each of `steps` (a list of SQL statements, the
    last one the step's change), runs its statements, notes main's snapshot and reads it. Every statement names the
    table as `{table}`. A read is `id, s, part, n` (plus `_row_id` and `_last_updated_sequence_number` when `lineage`)
    of that snapshot, by VERSION AS OF, ordered by id.

    A step that throws ends the batch: the result holds the steps before it and the error, so the caller can still
    check them."""
    table = args["table"]
    if not re.fullmatch(r"[A-Za-z0-9_]+", table):
        raise ValueError("table must be a plain identifier")
    t = f"{_catalog(args['warehouse'])}.{NS}.{table}"
    lineage = args["lineage"]
    for statement in args.get("setup", []):
        _sql(statement.replace("{table}", t))
    reads = {str(s): {"rows": _fuzz_read(t, s, lineage)} for s in args.get("reads", [])}
    steps = []
    for index, statements in enumerate(args.get("steps", [])):
        try:
            for statement in statements:
                _sql(statement.replace("{table}", t))
            snapshot = _main_snapshot(t)
            steps.append({"snapshot_id": snapshot, "rows": _fuzz_read(t, snapshot, lineage)})
        except Exception as exc:
            return {"reads": reads, "steps": steps,
                    "error": {"step": index, "message": f"{type(exc).__name__}: {exc}"[:4000]}}
    return {"reads": reads, "steps": steps}


_REST_CATALOGS = {}


def _rest_catalog(uri, credential):
    """The name of a REST catalog at `uri`, authenticating with `credential` (an OAuth2 client credential, as
    Iceberg Java's client sends it) when given; registered on first use, with the table cache off: EW commits to the
    same tables between commands."""
    key = (uri, credential)
    name = _REST_CATALOGS.get(key)
    if name is None:
        name = "r" + hashlib.sha1(repr(key).encode("utf-8")).hexdigest()[:12]
        spark = _spark()
        prefix = f"spark.sql.catalog.{name}"
        spark.conf.set(prefix, "org.apache.iceberg.spark.SparkCatalog")
        spark.conf.set(f"{prefix}.type", "rest")
        spark.conf.set(f"{prefix}.uri", uri)
        spark.conf.set(f"{prefix}.cache-enabled", "false")
        if credential:
            spark.conf.set(f"{prefix}.credential", credential)
        _REST_CATALOGS[key] = name
    return name


def _sql_string(value):
    """`value` as a Spark SQL string literal."""
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _rest_table(args):
    if not re.fullmatch(r"[A-Za-z0-9_]+", args["namespace"]) or not re.fullmatch(r"[A-Za-z0-9_]+", args["name"]):
        raise ValueError("namespace and name must be plain identifiers")
    return _rest_catalog(args["uri"], args.get("credential")), args["namespace"], args["name"]


def cmd_rest_write(args):
    """Through the REST catalog at `uri`: create namespace `namespace` and table `name` (id BIGINT NOT NULL, name
    STRING) if they do not exist, with table `properties` when given, then insert a row per `ids` (name
    "spark<id>")."""
    catalog, ns, name = _rest_table(args)
    _sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{ns}")
    properties = args.get("properties") or {}
    tblproperties = ""
    if properties:
        quoted = ", ".join(f"{_sql_string(k)} = {_sql_string(v)}" for k, v in properties.items())
        tblproperties = f" TBLPROPERTIES ({quoted})"
    _sql(f"CREATE TABLE IF NOT EXISTS {catalog}.{ns}.{name} (id BIGINT NOT NULL, name STRING) USING iceberg"
         + tblproperties)
    values = ", ".join(f"({int(i)}, 'spark{int(i)}')" for i in args["ids"])
    _sql(f"INSERT INTO {catalog}.{ns}.{name} VALUES {values}")
    return {}


def cmd_rest_scan(args):
    """Every row of table `namespace`.`name`, read through the REST catalog at `uri`."""
    catalog, ns, name = _rest_table(args)
    return {"rows": [[r.id, r.name] for r in _sql(f"SELECT id, name FROM {catalog}.{ns}.{name} ORDER BY id").collect()]}


def _local_path(uri):
    """A file: URI (file:/C:/x, file:///C:/x, file:/tmp/x) as a normalized local path, so two spellings compare."""
    from urllib.parse import unquote, urlparse

    path = unquote(urlparse(uri).path)
    if os.name == "nt" and len(path) > 2 and path[0] == "/" and path[2] == ":":
        path = path[1:]
    return os.path.normcase(os.path.abspath(path))


def _arrow_rows(table, variants=()):
    """A pyarrow table as the iceberg-go, DuckDB and pyiceberg drivers report one: columns with their types, then rows
    of JSON-native values, with timestamps and dates as integers in the column's own unit. The columns named in
    `variants` hold a variant's JSON text."""
    import pyarrow as pa

    columns = []
    arrays = []
    for field, column in zip(table.schema, table.columns):
        columns.append({"name": field.name, "type": "variant" if field.name in variants else str(field.type)})
        if pa.types.is_timestamp(field.type) or pa.types.is_date32(field.type):
            column = column.cast(pa.int64() if pa.types.is_timestamp(field.type) else pa.int32())
        arrays.append(column.to_pylist())
    return {"columns": columns, "rows": [list(row) for row in zip(*arrays)]}


def cmd_scan_path(args):
    """Every row of a table read BY PATH, as Spark reads a table no catalog holds: `spark.read.format("iceberg")
    .load(<table directory>)`, through HadoopTables, which finds the current metadata file through version-hint.text.
    `metadata_location` names the metadata file the caller expects to be current; a table whose version hint leads
    elsewhere is an error. With `where`, a Spark SQL predicate, only the rows it keeps, with Spark's own pruning. With
    `snapshot_id`, the rows of that snapshot (Spark's `versionAsOf`, with the snapshot's schema) rather than the current one.
    With `row_lineage`, the v3 metadata columns _row_id and _last_updated_sequence_number as well. A top-level variant
    column comes as its JSON text (to_json).

    The table directory is the metadata file's grandparent (<table>/metadata/vN.metadata.json), as in the Hadoop
    layout. UniForm writes there, and nothing here needs a catalog.

    With `static`, the metadata file itself is read (HadoopTables loads a location naming a metadata file through
    StaticTableOperations), whatever version-hint.text says: the file delta-spark's UniForm converter writes is
    recorded nowhere (#1131)."""
    metadata = args["metadata_location"]
    table_dir = metadata.rsplit("/", 2)[0]
    spark = _spark()
    source = metadata if args.get("static") else table_dir
    if not args.get("static"):
        log = spark.read.format("iceberg").load(table_dir + "#metadata_log_entries").orderBy("timestamp").collect()
        current = log[-1].file if log else None
        if current is None or _local_path(current) != _local_path(metadata):
            raise ValueError(f"version-hint.text of {table_dir} leads to {current}, not {metadata}")
    reader = spark.read.format("iceberg")
    if args.get("snapshot_id") is not None:
        reader = reader.option("versionAsOf", str(args["snapshot_id"]))
    df = reader.load(source)
    if args.get("where"):
        df = df.where(args["where"])
    if args.get("row_lineage"):
        df = df.select("*", "_row_id", "_last_updated_sequence_number")
    variants = [f.name for f in df.schema.fields if f.dataType.typeName() == "variant"]
    if variants:
        from pyspark.sql import functions as F

        # Quoted: F.col reads a dot in a bare name as a nested field.
        df = df.withColumns({name: F.to_json(F.col("`" + name.replace("`", "``") + "`")) for name in variants})
    return _arrow_rows(df.toArrow(), variants)


COMMANDS = {
    "partition_stats": cmd_partition_stats,
    "table_stats": cmd_table_stats,
    "variant_plan": cmd_variant_plan,
    "create": cmd_create,
    "build": cmd_build,
    "files_in_order": cmd_files_in_order,
    "rewrite_data_files": cmd_rewrite_data_files,
    "describe": cmd_describe,
    "commit_on_top": cmd_commit_on_top,
    "dml_fuzz": cmd_dml_fuzz,
    "read": cmd_read,
    "time_travel": cmd_time_travel,
    "steps": cmd_steps,
    "rest_scan": cmd_rest_scan,
    "rest_write": cmd_rest_write,
    "scan_path": cmd_scan_path,
}


DONE_MARKER = "__EW_DONE__"


def _json_safe(value):
    if isinstance(value, float) and (value != value or value in (float("inf"), float("-inf"))):
        return "NaN" if value != value else ("Infinity" if value > 0 else "-Infinity")
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


def _emit(out_path, obj):
    payload = json.dumps(_json_safe(obj), ensure_ascii=False, default=str, allow_nan=False)
    if not out_path:
        _real_stdout.write(payload)
        return
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(payload)
    os.replace(tmp, out_path)


def _run(command, args_path):
    try:
        if command not in COMMANDS:
            return {"ok": False, "error": f"unknown command; expected one of {sorted(COMMANDS)}"}
        with open(args_path, "r", encoding="utf-8") as fh:
            args = json.load(fh)
        result = COMMANDS[command](args)
        result.setdefault("ok", True)
        return result
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:4000],
                "traceback": traceback.format_exc()[-4000:]}


def _serve():
    try:
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            if line == "shutdown":
                break
            parts = line.split("\t")
            if len(parts) != 3:
                _real_stdout.write(f"{DONE_MARKER}<malformed>\n")
                _real_stdout.flush()
                continue
            command, args_path, result_path = parts
            _emit(result_path, _run(command, args_path))
            _real_stdout.write(f"{DONE_MARKER}{os.path.basename(result_path)}\n")
            _real_stdout.flush()
    finally:
        _shutdown()


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "serve":
        _serve()
        return 0
    out_path = sys.argv[3] if len(sys.argv) > 3 else None
    args_path = sys.argv[2] if len(sys.argv) > 2 else None
    try:
        if len(sys.argv) < 2 or not args_path:
            _emit(out_path, {"ok": False, "error": "usage: <command> <args-file> [result-file]"})
            return 0
        _emit(out_path, _run(sys.argv[1], args_path))
        return 0
    finally:
        _shutdown()


if __name__ == "__main__":
    sys.exit(main())
