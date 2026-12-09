# Copyright (c) clast-project. All rights reserved.
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Generates the committed delta-spark UniForm corpora: TestData/corpus/delta-spark-<version>.

Each table is a Delta table written by delta-spark with UniForm Iceberg enabled, so delta-spark's own converter
(io.delta:delta-iceberg_2.13) has written Iceberg metadata for it. Two writers, one corpus each:

- 4.3.1 on pyspark 4.1.2: IcebergCompatV1 and V2 (4.3.1 has V3, but does not enforce it).
- 4.4.1 on pyspark 4.2.0: V1, V2 and V3, with and without deletion vectors.

The tests (Corpus/) convert each Delta table with EW's converter, compare the Iceberg metrics of each data file
with delta-spark's, field id by field id, and read both converters' Iceberg tables against the rows delta-spark
reads from the Delta table (expected-rows.json; with row tracking, each row's row id and row commit version too).

What delta-spark writes, and why only part of it is kept:
- The conversion runs before each commit, and only for a catalog table, so every table here is an external
  table in the session catalog (CREATE TABLE ... LOCATION).
- Without Unity Catalog every commit writes a FULL rebuild to metadata/00000-<uuid>.metadata.json, recorded
  nowhere, with no history and no version-hint.text. The generator keeps only the metadata file of the last
  Delta version (its `delta-version` property says which) and the manifest list and manifests it reaches.
  The other orphans hold nothing the last one does not.
- Snapshot ids are random (the version+uuid hash is never called in OSS 4.4.1), so the tests never compare them.

The tables are written under a neutral location, file:/tmp/ew-uniform-corpus/delta-spark/wh
(C:\\tmp\\... on Windows), so no machine-specific path lands in delta-spark's Iceberg metadata. The tests map
that prefix onto the committed copy. Delta's own log holds paths relative to the table, so it needs no mapping.

Run (Windows; JAVA_HOME = a JDK 17, HADOOP_HOME = a directory whose bin holds winutils.exe and hadoop.dll):

    python generate_metrics_corpus.py --delta 4.4.1 --out <TestData/corpus/delta-spark-4.4.1> [--tables v3,v3dv]
    python generate_metrics_corpus.py --delta 4.4.1 --out <TestData/corpus/delta-spark-4.4.1> --rows-only

The interpreter must carry the pyspark the version needs (above), the matching delta-spark, fastavro, pyarrow and,
on Windows, tzdata. The Delta and delta-iceberg jars come from Maven through Ivy. delta-iceberg 4.4.1 depends on
delta-spark_4.1, which is excluded: Spark 4.2 needs the _4.2 build, and the delta-iceberg classes run on it
(MEASURED 12-06).

Without --tables every table of the version is written and the output directory replaced, so every file name and
table id changes. With --tables only the named tables are written, and the rest of the corpus is kept byte for
byte. --rows-only writes nothing but expected-rows.json, read from the committed tables.
"""

import argparse
import base64
import datetime
import glob
import json
import os
import shutil
import sys
import tempfile
from urllib.parse import unquote, urlparse

WAREHOUSE_DIR = "/tmp/ew-uniform-corpus/delta-spark/wh"
WAREHOUSE_URI = "file:" + WAREHOUSE_DIR
CORPUS_USER = "ew-corpus"

UNIFORM = {
    "delta.enableIcebergCompatV2": "true",
    "delta.universalFormat.enabledFormats": "iceberg",
    "delta.columnMapping.mode": "name",
}

V1 = {
    "delta.enableIcebergCompatV1": "true",
    "delta.universalFormat.enabledFormats": "iceberg",
    "delta.columnMapping.mode": "name",
}

V3 = {
    "delta.enableIcebergCompatV3": "true",
    "delta.enableRowTracking": "true",
    "delta.universalFormat.enabledFormats": "iceberg",
    "delta.columnMapping.mode": "name",
}

spark = None
writer = None  # The WRITERS entry being generated.


def local_jars():
    """The writer's Delta jars from this machine's Ivy cache, or None. On the driver's classpath they need no
    fetching: with spark.jars.packages the local executor fetches each jar from the driver's file server, and on
    Windows that fetch can hang for good (NettyRpcEnv$FileDownloadChannel; seen 12-09)."""
    names = []
    for package in writer["packages"].split(","):
        group, artifact, version = package.split(":")
        names.append(f"{group}_{artifact}-{version}.jar")
        if artifact.startswith("delta-spark"):
            names.append(f"{group}_delta-storage-{version}.jar")
    for ivy in (os.environ.get("EW_IVY_JARS_DIR"), os.path.expanduser("~/.ivy2.5.2/jars"), os.path.expanduser("~/.ivy2/jars")):
        if ivy and all(os.path.isfile(os.path.join(ivy, n)) for n in names):
            return [os.path.join(ivy, n) for n in names]
    return None


def session(scratch):
    from pyspark.sql import SparkSession

    os.environ["HADOOP_USER_NAME"] = CORPUS_USER
    os.environ["SPARK_USER"] = CORPUS_USER
    os.environ["PYSPARK_PYTHON"] = sys.executable
    hadoop_home = os.environ.get("HADOOP_HOME")
    if hadoop_home:
        # winutils.exe and hadoop.dll must be on PATH, or every CREATE TABLE fails in NativeIO$Windows.access0.
        os.environ["PATH"] = os.path.join(hadoop_home, "bin") + os.pathsep + os.environ["PATH"]
    builder = SparkSession.builder.master("local[1]").appName("ew-uniform-corpus")
    jars = local_jars()
    if jars:
        builder = builder.config("spark.driver.extraClassPath", os.pathsep.join(jars))
    else:
        builder = builder.config("spark.jars.packages", writer["packages"])
        if writer.get("excludes"):
            builder = builder.config("spark.jars.excludes", writer["excludes"])
    for key, value in writer.get("confs", {}).items():
        builder = builder.config(key, value)
    return (
        builder
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", "file:///" + os.path.join(scratch, "spark-warehouse").replace("\\", "/").lstrip("/"))
        .config("spark.driver.extraJavaOptions",
                # Spark splits this as a shell would: quoted, a space in the path does not end it, and forward
                # slashes are not eaten as escapes.
                f"-Duser.name={CORPUS_USER} -Dderby.system.home=\"{os.path.join(scratch, 'derby').replace(os.sep, '/')}\"")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def sql(text):
    return spark.sql(text)


def create(name, columns, extra=None, partitioned_by=None, base=None):
    props = dict(base or UNIFORM)
    props.update(extra or {})
    tblprops = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
    partitioning = f" PARTITIONED BY ({partitioned_by})" if partitioned_by else ""
    sql(f"CREATE TABLE {name} ({columns}) USING delta{partitioning} "
        f"LOCATION '{WAREHOUSE_URI}/{name}' TBLPROPERTIES ({tblprops})")


# ── Tables ──
#
# Each INSERT below writes one data file (local[1], one task), so a table's files are its INSERTs.


def table_types():
    """Every type delta-spark writes bounds for, and the ones it does not (BIGINT, binary, boolean), with the edge
    values the known differences are about: NaN, both zeros, microsecond timestamps (Delta's statistics keep
    milliseconds) and strings past the prefix length, with code points on both sides of 0x7F after the prefix."""
    create("types",
           "id BIGINT, b TINYINT, sh SMALLINT, i INT, l BIGINT, f FLOAT, d DOUBLE, dec DECIMAL(10, 2), "
           "dec38 DECIMAL(38, 6), s STRING, bin BINARY, flag BOOLEAN, dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, "
           "none STRING",
           {"delta.dataSkippingStringPrefixLength": "8"})
    sql("""INSERT INTO types VALUES
        (1, -128, -32768, -2147483648, -9223372036854775808, float('NaN'), double('NaN'), -99999999.99,
         -12345678901234567890123456789012.123456, 'abcdefghij', X'00', false, DATE '0001-01-01',
         TIMESTAMP '1969-12-31 23:59:59.999999+00:00', TIMESTAMP_NTZ '1970-01-01 00:00:00.000001', NULL),
        (2, 127, 32767, 2147483647, 9223372036854775807, CAST(1.5 AS FLOAT), 0.0, 99999999.99,
         12345678901234567890123456789012.123456, 'zzzzzzzz\u00e9\u00e9', X'FF', true, DATE '9999-12-31',
         TIMESTAMP '2026-12-06 12:34:56.789123+00:00', TIMESTAMP_NTZ '2026-12-06 12:34:56.789999', NULL),
        (3, 0, 0, 0, 0, CAST(-0.0 AS FLOAT), -0.0, 0.00, 0.000000, '\u00e9t\u00e9', NULL, NULL, NULL, NULL, NULL, NULL)""")
    sql("""INSERT INTO types VALUES
        (4, -1, -1, -1, -1, CAST(-2.5 AS FLOAT), -0.0, -1.25, -1.000001, 'a\U0001F600', X'0102', true,
         DATE '1970-01-01', TIMESTAMP '1970-01-01 00:00:00.001500+00:00', TIMESTAMP_NTZ '2000-02-29 23:59:59.999000', NULL),
        (5, 1, 1, 1, 1, CAST(-0.0 AS FLOAT), -1.0, 1.25, 1.000001, 'abcdefgh\u007f\u007fx', X'03', false,
         DATE '1969-12-31', TIMESTAMP '1970-01-01 00:00:00.000000+00:00', NULL, NULL)""")


def table_partitioned():
    """Identity partitions over a string (with a null) and a date. Delta's statistics hold no partition values, so
    neither converter writes bounds for them; the partition tuples are compared instead."""
    create("partitioned", "id BIGINT, p STRING, dt DATE, v DOUBLE", partitioned_by="p, dt")
    sql("""INSERT INTO partitioned VALUES (1, 'a', DATE '2026-01-01', 1.0), (2, 'a', DATE '2026-01-01', 2.0),
        (3, 'b', DATE '2026-01-02', 3.0), (4, NULL, DATE '2026-01-02', NULL), (5, 'b', NULL, 5.0)""")


def table_nested():
    """Struct fields at two depths, which both converters key by their nested ids, and a list and a map, which
    Delta's statistics do not describe."""
    create("nested",
           "id BIGINT, st STRUCT<a: INT, b: STRING, inner: STRUCT<x: DOUBLE, ts: TIMESTAMP>>, "
           "arr ARRAY<INT>, m MAP<STRING, BIGINT>")
    sql("""INSERT INTO nested VALUES
        (1, named_struct('a', 1, 'b', 'x', 'inner', named_struct('x', 1.5, 'ts', TIMESTAMP '2026-01-01 00:00:00.123456+00:00')),
         array(1, 2), map('k', 1)),
        (2, named_struct('a', NULL, 'b', 'y', 'inner', NULL), NULL, map('k', 2, 'j', NULL)),
        (3, NULL, array(), NULL)""")


def table_mapped():
    """Column mapping at work: a rename (the id stays), a drop, and a column re-added under the dropped name (a new
    id), with files on both sides of the changes."""
    create("mapped", "id BIGINT, a STRING, c INT")
    sql("INSERT INTO mapped VALUES (1, 'one', 10), (2, NULL, 20)")
    sql("ALTER TABLE mapped RENAME COLUMN a TO a2")
    sql("ALTER TABLE mapped DROP COLUMN c")
    sql("ALTER TABLE mapped ADD COLUMNS (c BIGINT)")
    sql("INSERT INTO mapped VALUES (3, 'three', 30), (4, 'four', NULL)")


def table_nostats():
    """A file whose add has no statistics, which delta-spark 4.4.1 CANNOT convert. Returns the refusals.

    Its converter would give such a file record count -1, but no such file reaches it: delta-spark refuses to commit
    the add to an IcebergCompat table, V1 and V2 alike ("IcebergCompatV1 requires all AddFiles to contain the
    numRecords statistic"), and enabling UniForm over a table that already has one fails in Iceberg's DataFiles
    builder ("Record count is required"). MEASURED 12-06. So the table stays a plain Delta table with column
    mapping, one file without statistics and one with, and the refusals are recorded in corpus.json; EW converts
    it, taking the first file's record count from its footer."""
    refusals = {}
    create("nostats", "id BIGINT, s STRING", base={"delta.columnMapping.mode": "name"})
    sql("SET spark.databricks.delta.stats.collect = false")
    try:
        sql("INSERT INTO nostats VALUES (1, 'a'), (2, 'b'), (3, NULL)")
        for compat in ("V1", "V2"):
            refusals[f"insert_without_stats_{compat}"] = refusal(
                lambda c=compat: create(f"nostats_{c.lower()}", "id BIGINT", base=V1 if c == "V1" else UNIFORM)
                or sql(f"INSERT INTO nostats_{c.lower()} VALUES (1)"))
    finally:
        sql("SET spark.databricks.delta.stats.collect = true")
    sql("INSERT INTO nostats VALUES (4, 'd')")
    refusals["enable_v1_over_file_without_stats"] = refusal(lambda: sql(
        "ALTER TABLE nostats SET TBLPROPERTIES ("
        "'delta.enableIcebergCompatV1' = 'true', 'delta.universalFormat.enabledFormats' = 'iceberg')"))
    for compat in ("v1", "v2"):
        sql(f"DROP TABLE IF EXISTS nostats_{compat}")
        shutil.rmtree(os.path.join(os.path.abspath(WAREHOUSE_DIR), f"nostats_{compat}"), ignore_errors=True)
    # Whatever the failed conversion left behind is not a table of record.
    shutil.rmtree(os.path.join(os.path.abspath(WAREHOUSE_DIR), "nostats", "metadata"), ignore_errors=True)
    return refusals


def refusal(action):
    """The first line of the error `action` fails with, which must fail: a write that succeeds here means
    delta-spark has changed, and the corpus and its tests need another look."""
    try:
        action()
    except Exception as exc:  # noqa: BLE001 - py4j and pyspark raise unrelated types
        text = str(exc)
        for line in text.splitlines():
            if "Record count is required" in line or "numRecords" in line:
                return line.strip()
        return text.splitlines()[0].strip()
    raise RuntimeError("expected delta-spark to refuse, and it did not")


def table_v1():
    """IcebergCompatV1."""
    create("v1", "id BIGINT, s STRING, ts TIMESTAMP", base=V1)
    sql("INSERT INTO v1 VALUES (1, 'a', TIMESTAMP '2026-06-01 10:00:00.250001+00:00'), (2, NULL, NULL)")


def table_history():
    """Several commits: appends, a DELETE and an UPDATE (copy-on-write: IcebergCompatV2 has no deletion vectors)
    and an OPTIMIZE. Statistics cover the first two columns only (dataSkippingNumIndexedCols), so `v` has none."""
    create("history", "id BIGINT, s STRING, v INT", {"delta.dataSkippingNumIndexedCols": "2"})
    sql("INSERT INTO history VALUES (1, 'a', 1), (2, 'b', 2)")
    sql("INSERT INTO history VALUES (3, 'c', 3), (4, 'd', 4)")
    sql("DELETE FROM history WHERE id = 2")
    sql("UPDATE history SET v = v + 10 WHERE id = 3")
    sql("INSERT INTO history VALUES (5, NULL, NULL)")
    from delta.tables import DeltaTable

    DeltaTable.forName(spark, "history").optimize().executeCompaction()
    sql("INSERT INTO history VALUES (6, 'f', 6)")


def table_v3():
    """IcebergCompatV3 (row tracking on), without deletion vectors: two INSERTs, an UPDATE and a MERGE, both
    copy-on-write, so the files come from four commits and the rewritten rows keep their row ids (delta-spark
    materializes them). No CREATE TABLE AS SELECT and no OPTIMIZE: delta-spark 4.4.1 fails every conversion after
    data at version 0, and refuses OPTIMIZE on V3 (doc/known-issues.md)."""
    create("v3", "id BIGINT, s STRING, d DOUBLE, ts TIMESTAMP", base=V3)
    sql("""INSERT INTO v3 VALUES (1, 'a', 1.5, TIMESTAMP '2026-01-01 00:00:00.000001+00:00'),
        (2, 'b', 2.5, NULL), (3, NULL, NULL, TIMESTAMP '2026-01-03 00:00:00+00:00')""")
    sql("INSERT INTO v3 VALUES (4, 'd', 4.5, NULL), (5, 'e', 5.5, NULL)")
    sql("UPDATE v3 SET d = d * 10 WHERE id = 2")
    sql("""MERGE INTO v3 USING (SELECT * FROM VALUES (5, 'e2', 55.0), (6, 'f', 6.5) AS src(id, s, d)) src
        ON v3.id = src.id
        WHEN MATCHED THEN UPDATE SET s = src.s, d = src.d
        WHEN NOT MATCHED THEN INSERT (id, s, d, ts) VALUES (src.id, src.s, src.d, NULL)""")


def table_v3dv():
    """IcebergCompatV3 with deletion vectors: a DELETE that marks one row of the first file, a second DELETE that
    replaces that vector and starts one on the second file, and an UPDATE (a vector plus a new file). delta-spark
    lists each vector as a Puffin delete file pointing into Delta's own .bin, which this corpus keeps."""
    create("v3dv", "id BIGINT, s STRING, v INT", {"delta.enableDeletionVectors": "true"}, base=V3)
    sql("INSERT INTO v3dv VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3), (4, 'd', 4), (5, 'e', 5), (6, 'f', 6)")
    sql("INSERT INTO v3dv VALUES (7, 'g', 7), (8, 'h', 8), (9, NULL, 9)")
    sql("DELETE FROM v3dv WHERE id = 2")
    sql("DELETE FROM v3dv WHERE id IN (4, 8)")
    sql("UPDATE v3dv SET s = 'g2', v = 70 WHERE id = 7")


TABLES = {
    "types": table_types,
    "partitioned": table_partitioned,
    "nested": table_nested,
    "mapped": table_mapped,
    "nostats": table_nostats,
    "v1": table_v1,
    "history": table_history,
    "v3": table_v3,
    "v3dv": table_v3dv,
}

# The writers, each with the tables it writes. 4.3.1 runs on Spark 4.1, which delta-iceberg 4.3.1 is built for; it
# has IcebergCompatV3 but does not enforce its checks (#745), so its corpus is V1 and V2. 4.4.1 refuses V3 writes
# unless the session enables them.
WRITERS = {
    "4.3.1": {
        "pyspark": "4.1.",
        "packages": "io.delta:delta-spark_4.1_2.13:4.3.1,io.delta:delta-iceberg_2.13:4.3.1",
        "tables": ["types", "nested", "v1", "history"],
    },
    "4.4.1": {
        "pyspark": "4.2.",
        "packages": "io.delta:delta-spark_4.2_2.13:4.4.1,io.delta:delta-iceberg_2.13:4.4.1",
        "excludes": "io.delta:delta-spark_4.1_2.13",
        "confs": {"spark.databricks.delta.uniform.iceberg.v3.enabled": "true"},
        "tables": ["types", "partitioned", "nested", "mapped", "nostats", "v1", "history", "v3", "v3dv"],
    },
}


# ── Expected rows ──


EPOCH = datetime.datetime(1970, 1, 1)
EPOCH_DATE = datetime.date(1970, 1, 1)


def canonical(value, arrow_type):
    """A value as expected-rows.json holds it: JSON where JSON is exact, text where it is not. Integers are
    numbers; floating-point values are Python's repr (shortest round trip; "nan", "-0.0") as text; decimals plain
    text; binary base64; a date its days since the epoch; a timestamp its microseconds since the epoch (UTC, or
    the wall clock for one without a zone); a struct an object; a list an array; a map an array of [key, value]."""
    import pyarrow as pa
    import pyarrow.types as t

    if value is None:
        return None
    if t.is_boolean(arrow_type) or t.is_integer(arrow_type) or t.is_string(arrow_type) or t.is_large_string(arrow_type):
        return value
    if t.is_floating(arrow_type):
        return repr(float(value))
    if t.is_decimal(arrow_type):
        return format(value, "f")
    if t.is_binary(arrow_type) or t.is_large_binary(arrow_type):
        return base64.b64encode(value).decode("ascii")
    if t.is_date32(arrow_type):
        return (value - EPOCH_DATE).days
    if t.is_timestamp(arrow_type):
        delta = value.replace(tzinfo=None) - EPOCH if value.tzinfo is None else value - EPOCH.replace(tzinfo=datetime.timezone.utc)
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    if t.is_struct(arrow_type):
        return {arrow_type.field(i).name: canonical(value[arrow_type.field(i).name], arrow_type.field(i).type)
                for i in range(arrow_type.num_fields)}
    if t.is_map(arrow_type):
        return [[canonical(k, arrow_type.key_type), canonical(v, arrow_type.item_type)] for k, v in value]
    if t.is_list(arrow_type) or t.is_large_list(arrow_type):
        return [canonical(v, arrow_type.value_type) for v in value]
    raise TypeError(f"no expected-row form for {arrow_type}")


def expected_rows(table_dir):
    """The rows delta-spark reads from the Delta table at its last version, each as an object by column name, in a
    stable order. With row tracking, each row also carries `_row_id` and `_row_commit_version` (Delta's row id and
    row commit version, which a V3 conversion's `_row_id` and `_last_updated_sequence_number` must equal)."""
    path = table_dir.replace("\\", "/")
    props = {r["key"]: r["value"] for r in sql(f"SHOW TBLPROPERTIES delta.`{path}`").collect()}
    df = spark.read.format("delta").load(path)
    if props.get("delta.enableRowTracking") == "true":
        df = df.selectExpr("*", "_metadata.row_id AS _row_id", "_metadata.row_commit_version AS _row_commit_version")
    arrow = df.toArrow()
    rows = []
    for record in arrow.to_pylist():
        rows.append({f.name: canonical(record[f.name], f.type) for f in arrow.schema})
    return sorted(rows, key=lambda r: json.dumps(r, sort_keys=True, ensure_ascii=False))


def write_rows(out, tables):
    """Merges the rows of `tables` (name -> rows) into <out>/expected-rows.json, one row per line."""
    rows_file = os.path.join(out, "expected-rows.json")
    merged = {}
    if os.path.exists(rows_file):
        with open(rows_file, encoding="utf-8") as fh:
            merged = json.load(fh)["tables"]
    merged.update(tables)
    with open(rows_file, "w", encoding="utf-8", newline="\n") as fh:
        fh.write('{\n  "tables": {\n')
        names = sorted(merged)
        for n, name in enumerate(names):
            fh.write(f"    {json.dumps(name)}: [\n")
            lines = [json.dumps(r, ensure_ascii=False) for r in merged[name]]
            fh.write(",\n".join("      " + line for line in lines))
            fh.write("\n    ]" + ("," if n < len(names) - 1 else "") + "\n")
        fh.write("  }\n}\n")


# ── Keeping the last conversion ──


def local_path(uri):
    """A file: URI delta-spark's Iceberg metadata names, as a local path."""
    parsed = urlparse(uri)
    path = unquote(parsed.path)
    if os.name == "nt" and len(path) > 2 and path[0] == "/" and path[2] == ":":
        path = path[1:]
    return os.path.abspath(path)


def last_delta_version(table_dir):
    versions = [int(os.path.basename(f)[:20]) for f in glob.glob(os.path.join(table_dir, "_delta_log", "*.json"))]
    return max(versions)


def prune_metadata(table_dir):
    """Keeps the metadata file of the last Delta version and the Avro files its snapshots reach, every snapshot it
    keeps and not only the current one (a V3 conversion replays several commits into several snapshots); returns
    its name and Delta version."""
    import fastavro

    version = last_delta_version(table_dir)
    metadata_dir = os.path.join(table_dir, "metadata")
    candidates = []
    for f in glob.glob(os.path.join(metadata_dir, "*.metadata.json")):
        with open(f, encoding="utf-8") as fh:
            md = json.load(fh)
        if md.get("properties", {}).get("delta-version") == str(version):
            candidates.append((f, md))
    if len(candidates) != 1:
        raise RuntimeError(f"{table_dir}: {len(candidates)} metadata files for Delta version {version}")
    kept_file, md = candidates[0]

    keep = {os.path.normcase(kept_file)}
    for snapshot in md.get("snapshots", []):
        manifest_list = local_path(snapshot["manifest-list"])
        keep.add(os.path.normcase(manifest_list))
        with open(manifest_list, "rb") as fh:
            for entry in fastavro.reader(fh):
                keep.add(os.path.normcase(local_path(entry["manifest_path"])))

    for f in glob.glob(os.path.join(metadata_dir, "*")):
        if os.path.normcase(f) not in keep:
            os.remove(f)
    missing = [k for k in keep if not os.path.exists(k)]
    if missing:
        raise RuntimeError(f"{table_dir}: the kept metadata names files that are not under metadata/: {missing}")
    return os.path.basename(kept_file), version


def main():
    global spark, writer
    parser = argparse.ArgumentParser()
    parser.add_argument("--delta", required=True, choices=sorted(WRITERS))
    parser.add_argument("--out", required=True)
    parser.add_argument("--tables", help="comma-separated: write only these, and keep the rest of the corpus")
    parser.add_argument("--rows-only", action="store_true", help="only (re)write expected-rows.json")
    args = parser.parse_args()

    writer = WRITERS[args.delta]
    names = args.tables.split(",") if args.tables else list(writer["tables"])
    unknown = [n for n in names if n not in writer["tables"]]
    if unknown:
        parser.error(f"delta-spark {args.delta} writes no table {unknown}; it writes {writer['tables']}")

    import pyspark

    if not pyspark.__version__.startswith(writer["pyspark"]):
        parser.error(f"delta-spark {args.delta} needs pyspark {writer['pyspark']}x; this interpreter has {pyspark.__version__}")

    out = os.path.abspath(args.out)
    warehouse = os.path.abspath(WAREHOUSE_DIR)
    scratch = tempfile.mkdtemp(prefix="ew_uniform_corpus_")
    try:
        spark = session(scratch)
        spark.sparkContext.setLogLevel("ERROR")

        if args.rows_only:
            write_rows(out, {n: expected_rows(os.path.join(out, "wh", n)) for n in names})
            spark.stop()
            return

        shutil.rmtree(warehouse, ignore_errors=True)
        os.makedirs(warehouse)
        tables = {}
        rows = {}
        for name in names:
            print(f"writing {name}", flush=True)
            refusals = TABLES[name]()
            table_dir = os.path.join(warehouse, name)
            if refusals:
                tables[name] = {"metadata": None, "delta_version": last_delta_version(table_dir),
                                "delta_spark_refused": refusals}
            else:
                metadata, version = prune_metadata(table_dir)
                tables[name] = {"metadata": f"metadata/{metadata}", "delta_version": version}
            rows[name] = expected_rows(table_dir)
        spark.stop()

        info = {"tables": {}}
        if args.tables:
            with open(os.path.join(out, "corpus.json"), encoding="utf-8") as fh:
                info = json.load(fh)
            if info["writer"]["pyspark"] != pyspark.__version__:
                raise RuntimeError(f"the corpus was written with pyspark {info['writer']['pyspark']}, "
                                   f"not {pyspark.__version__}; regenerate all of it")
            for name in names:
                shutil.rmtree(os.path.join(out, "wh", name), ignore_errors=True)
        else:
            shutil.rmtree(out, ignore_errors=True)
        os.makedirs(os.path.join(out, "wh"), exist_ok=True)
        for name in names:
            shutil.copytree(os.path.join(warehouse, name), os.path.join(out, "wh", name))
            for crc in glob.glob(os.path.join(out, "wh", name, "**", ".*.crc"), recursive=True):
                os.remove(crc)  # Hadoop's checksum side files: noise, and nothing reads them.

        merged = dict(info["tables"], **tables)
        info = {
            "writer": {"pyspark": pyspark.__version__, "delta_spark": args.delta, "delta_iceberg": args.delta},
            "warehouse_uri": WAREHOUSE_URI,
            "tables": {n: merged[n] for n in writer["tables"] if n in merged},
        }
        with open(os.path.join(out, "corpus.json"), "w", encoding="utf-8", newline="\n") as fh:
            json.dump(info, fh, indent=2)
            fh.write("\n")
        write_rows(out, rows)
        print(json.dumps(info, indent=2))
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


if __name__ == "__main__":
    main()
