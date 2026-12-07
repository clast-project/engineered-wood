# Copyright (c) clast-project. All rights reserved.
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Generates the committed delta-spark UniForm corpus: TestData/corpus/delta-spark-4.4.1.

Each table is a Delta table written by delta-spark 4.4.1 with UniForm Iceberg enabled, so delta-spark's own
converter (io.delta:delta-iceberg_2.13:4.4.1) has written Iceberg metadata for it. The tests
(Corpus/DeltaSparkMetricsCorpusTests.cs) convert the same Delta table with EW's converter and compare the
Iceberg metrics of each data file with delta-spark's, field id by field id.

What delta-spark 4.4.1 writes, and why only part of it is kept:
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

    python generate_metrics_corpus.py --out <TestData/corpus/delta-spark-4.4.1>

The interpreter must carry pyspark 4.2.x, delta-spark 4.4.1 and fastavro. The Delta and delta-iceberg jars come
from Maven through Ivy. delta-iceberg 4.4.1 depends on delta-spark_4.1, which is excluded: Spark 4.2 needs the
_4.2 build, and the delta-iceberg classes run on it (MEASURED 12-06). The output directory is replaced, so every
file name and table id changes on a rerun.
"""

import argparse
import glob
import json
import os
import shutil
import sys
import tempfile
from urllib.parse import unquote, urlparse

WAREHOUSE_DIR = "/tmp/ew-uniform-corpus/delta-spark/wh"
WAREHOUSE_URI = "file:" + WAREHOUSE_DIR
DELTA_SPARK = "4.4.1"
PACKAGES = f"io.delta:delta-spark_4.2_2.13:{DELTA_SPARK},io.delta:delta-iceberg_2.13:{DELTA_SPARK}"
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

spark = None


def session(scratch):
    from pyspark.sql import SparkSession

    os.environ["HADOOP_USER_NAME"] = CORPUS_USER
    os.environ["SPARK_USER"] = CORPUS_USER
    os.environ["PYSPARK_PYTHON"] = sys.executable
    hadoop_home = os.environ.get("HADOOP_HOME")
    if hadoop_home:
        # winutils.exe and hadoop.dll must be on PATH, or every CREATE TABLE fails in NativeIO$Windows.access0.
        os.environ["PATH"] = os.path.join(hadoop_home, "bin") + os.pathsep + os.environ["PATH"]
    return (
        SparkSession.builder.master("local[1]")
        .appName("ew-uniform-corpus")
        .config("spark.jars.packages", PACKAGES)
        .config("spark.jars.excludes", "io.delta:delta-spark_4.1_2.13")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", "file:///" + os.path.join(scratch, "spark-warehouse").replace("\\", "/").lstrip("/"))
        .config("spark.driver.extraJavaOptions",
                f"-Duser.name={CORPUS_USER} -Dderby.system.home={os.path.join(scratch, 'derby')}")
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


TABLES = {
    "types": table_types,
    "partitioned": table_partitioned,
    "nested": table_nested,
    "mapped": table_mapped,
    "nostats": table_nostats,
    "v1": table_v1,
    "history": table_history,
}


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
    """Keeps the metadata file of the last Delta version and the Avro files its current snapshot reaches; returns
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
    current = md.get("current-snapshot-id")
    snapshot = next((s for s in md.get("snapshots", []) if s["snapshot-id"] == current), None)
    if snapshot is not None:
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
    global spark
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    warehouse = os.path.abspath(WAREHOUSE_DIR)
    shutil.rmtree(warehouse, ignore_errors=True)
    os.makedirs(warehouse)
    scratch = tempfile.mkdtemp(prefix="ew_uniform_corpus_")
    try:
        spark = session(scratch)
        spark.sparkContext.setLogLevel("ERROR")
        import delta
        import pyspark

        tables = {}
        for name, build in TABLES.items():
            print(f"writing {name}", flush=True)
            refusals = build()
            table_dir = os.path.join(warehouse, name)
            if refusals:
                tables[name] = {"metadata": None, "delta_version": last_delta_version(table_dir),
                                "delta_spark_refused": refusals}
            else:
                metadata, version = prune_metadata(table_dir)
                tables[name] = {"metadata": f"metadata/{metadata}", "delta_version": version}
        spark.stop()

        out = os.path.abspath(args.out)
        shutil.rmtree(out, ignore_errors=True)
        os.makedirs(out)
        shutil.copytree(warehouse, os.path.join(out, "wh"))
        for crc in glob.glob(os.path.join(out, "wh", "**", ".*.crc"), recursive=True):
            os.remove(crc)  # Hadoop's checksum side files: noise, and nothing reads them.
        info = {
            "writer": {"pyspark": pyspark.__version__, "delta_spark": DELTA_SPARK, "delta_iceberg": DELTA_SPARK},
            "warehouse_uri": WAREHOUSE_URI,
            "tables": tables,
        }
        with open(os.path.join(out, "corpus.json"), "w", encoding="utf-8", newline="\n") as fh:
            json.dump(info, fh, indent=2)
            fh.write("\n")
        print(json.dumps(info, indent=2))
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


if __name__ == "__main__":
    main()
