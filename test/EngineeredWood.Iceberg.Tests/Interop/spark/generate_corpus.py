# Copyright (c) clast-project. All rights reserved.
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Generates the committed Spark Iceberg corpus: TestData/corpus/spark.

Spark 4.1 + iceberg-spark-runtime-4.1_2.13:1.12.0 is the only engine that writes all of Iceberg v3, so its
tables are the reference a reader is held to. Each table is written into a Hadoop catalog under a neutral
warehouse, file:/tmp/ew-iceberg-corpus/spark/warehouse (C:\\tmp\\... on Windows), so no machine-specific
path lands in the committed metadata. Tests map that prefix onto the copy in TestData.

Next to the warehouse, expected/<table>.json records what Spark itself reads back from each table: rows
per ref and per snapshot, the v3 lineage columns, the _file/_pos/_spec_id/_partition metadata columns, the
`files` metadata table (bounds raw and as readable_metrics), snapshots and refs, and Iceberg Java's own
scan planning (tasks, attached deletes, residuals, pruning counters) for a fixed set of filters, with the
rows Spark keeps for each of those filters. These are the answers EngineeredWood is checked against.

Deliberately absent: timestamp_ns / timestamptz_ns columns (Spark refuses to read them; the iceberg-go
corpus carries them) and the time type (Spark has none).

Run (Windows; JAVA_HOME = a JDK 17, HADOOP_HOME = a dir whose bin holds winutils.exe and hadoop.dll):

    python generate_corpus.py --jar <iceberg-spark-runtime-4.1_2.13-1.12.0.jar> --out <TestData/corpus/spark>
                              [--mode full|capture|add] [--only <table> ...]

The interpreter must carry pyspark 4.1.x. Modes:

- full (the default): writes every table afresh and replaces the output directory. Every snapshot id,
  UUID and file name changes.
- capture: copies the committed wh/ back to the neutral warehouse and re-runs only the "what Spark reads
  back" step, rewriting expected/. No table file changes.
- add: copies the committed wh/ back, writes only the tables in TABLES that wh/ does not have yet, and
  copies just those into wh/. The committed tables are left byte for byte.

--only narrows capture and add to the named tables; it is refused in full mode, which would otherwise
drop every other table from the output.
"""

import argparse
import json
import os
import shutil
import sys
import traceback

WAREHOUSE_DIR = "/tmp/ew-iceberg-corpus/spark/wh"
WAREHOUSE_URI = "file:" + WAREHOUSE_DIR
NS = "db"
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
NTZ_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"

spark = None
jvm = None


CORPUS_USER = "ew-corpus"


def session(jar):
    from pyspark.sql import SparkSession

    # Spark stamps the OS user into every table as the "owner" property; keep it neutral.
    os.environ["HADOOP_USER_NAME"] = CORPUS_USER
    os.environ["SPARK_USER"] = CORPUS_USER
    return (
        SparkSession.builder.master("local[1]")
        .appName("ew-iceberg-corpus")
        .config("spark.jars", jar)
        # On the driver's own classpath too, so py4j's gateway sees the Iceberg classes (an ivy
        # package lands in a child loader it cannot reach).
        .config("spark.driver.extraClassPath", jar)
        .config("spark.driver.extraJavaOptions", f"-Duser.name={CORPUS_USER}")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.c", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.c.type", "hadoop")
        .config("spark.sql.catalog.c.warehouse", WAREHOUSE_URI)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def sql(text):
    return spark.sql(text)


def fq(name):
    return f"c.{NS}.{name}"


def java_table(name):
    return jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, fq(name))


def tblprops(version, extra=None):
    props = {"format-version": str(version)}
    props.update(extra or {})
    return ", ".join(f"'{k}' = '{v}'" for k, v in props.items())


MOR = {"write.delete.mode": "merge-on-read", "write.update.mode": "merge-on-read", "write.merge.mode": "merge-on-read"}
COW = {"write.delete.mode": "copy-on-write", "write.update.mode": "copy-on-write", "write.merge.mode": "copy-on-write"}

# Values for the typed columns, keyed by id. Chosen to spread across buckets, truncation widths and
# every temporal unit, and to include negatives, a zero and a non-ASCII string.
TYPED_COLUMNS = (
    "id BIGINT, i INT, l BIGINT, d DECIMAL(10, 2), s STRING, bin BINARY, dt DATE, "
    "ts TIMESTAMP_NTZ, tstz TIMESTAMP, f FLOAT, db DOUBLE, flag BOOLEAN"
)


def typed_rows(start, count):
    rows = []
    for k in range(start, start + count):
        year = 1969 + (k * 7) % 60
        rows.append(
            f"({k}, {(k * 37) % 200 - 100}, {k * 1_000_000_007 - 5_000_000_000}, "
            f"CAST({(k * 1234567) % 2000000 / 100 - 10000:.2f} AS DECIMAL(10, 2)), "
            f"'{['alpha', 'beta', 'gamma', 'delta', 'caf' + chr(0xE9), 'zeta', ''][k % 7]}{k}', "
            f"X'{(k * 2654435761) % (1 << 32):08x}', "
            f"DATE '{year}-{1 + k % 12:02d}-{1 + k % 28:02d}', "
            f"TIMESTAMP_NTZ '{year}-{1 + (k * 5) % 12:02d}-{1 + (k * 3) % 28:02d} {k % 24:02d}:{(k * 7) % 60:02d}:{(k * 11) % 60:02d}.{(k * 123457) % 1000000:06d}', "
            f"TIMESTAMP '{year + 1}-{1 + (k * 7) % 12:02d}-{1 + (k * 5) % 28:02d} {(k * 5) % 24:02d}:{(k * 3) % 60:02d}:{k % 60:02d}.{(k * 654321) % 1000000:06d}+00:00', "
            f"CAST({k * 1.5 - 20} AS FLOAT), {k * -2.25 + 0.125}, {'true' if k % 3 else 'false'})"
        )
    return ", ".join(rows)


def short_partition_names(name):
    """Renames the current spec's partition fields to short forms (i_bucket -> i_b), keeping data paths short."""
    table = java_table(name)
    suffixes = {"_bucket": "_b", "_trunc": "_t", "_year": "_y", "_month": "_m", "_day": "_d", "_hour": "_h"}
    update, changed = table.updateSpec(), False
    for field in table.spec().fields():
        old = field.name()
        for long_suffix, short_suffix in suffixes.items():
            if old.endswith(long_suffix):
                update = update.renameField(old, old[: -len(long_suffix)] + short_suffix)
                changed = True
    if changed:
        update.commit()


# ── Tables ──


def t_bucket():
    sql(f"""CREATE TABLE {fq('t_bucket')} ({TYPED_COLUMNS}) USING iceberg
            PARTITIONED BY (bucket(3, i), bucket(3, l), bucket(3, d), bucket(3, s), bucket(3, bin),
                            bucket(3, dt), bucket(3, ts), bucket(3, tstz))
            TBLPROPERTIES ({tblprops(3)})""")
    short_partition_names("t_bucket")
    sql(f"INSERT INTO {fq('t_bucket')} VALUES {typed_rows(1, 12)}")


def t_truncate():
    sql(f"""CREATE TABLE {fq('t_truncate')} ({TYPED_COLUMNS}) USING iceberg
            PARTITIONED BY (truncate(50, i), truncate(1000000000, l), truncate(100000, d),
                            truncate(3, s), truncate(2, bin))
            TBLPROPERTIES ({tblprops(3)})""")
    short_partition_names("t_truncate")
    sql(f"INSERT INTO {fq('t_truncate')} VALUES {typed_rows(1, 12)}")


def t_temporal():
    """year, month, day and hour on date, timestamp and timestamptz. Two temporal transforms of one source
    in one spec are redundant (Iceberg refuses them), so each spec takes one per source and the table
    evolves through four specs, a batch of rows written under each."""
    t = fq("t_temporal")
    sql(f"""CREATE TABLE {t} ({TYPED_COLUMNS}) USING iceberg
            PARTITIONED BY (years(dt), months(ts), days(tstz))
            TBLPROPERTIES ({tblprops(3)})""")
    short_partition_names("t_temporal")
    sql(f"INSERT INTO {t} VALUES {typed_rows(1, 6)}")
    sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD years(dt) WITH months(dt)")
    sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD months(ts) WITH days(ts)")
    sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD days(tstz) WITH hours(tstz)")
    short_partition_names("t_temporal")
    sql(f"INSERT INTO {t} VALUES {typed_rows(7, 6)}")
    sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD months(dt) WITH days(dt)")
    sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD days(ts) WITH hours(ts)")
    sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD hours(tstz) WITH years(tstz)")
    short_partition_names("t_temporal")
    sql(f"INSERT INTO {t} VALUES {typed_rows(13, 6)}")
    sql(f"ALTER TABLE {t} DROP PARTITION FIELD days(dt)")
    sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD hours(ts) WITH years(ts)")
    sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD years(tstz) WITH months(tstz)")
    short_partition_names("t_temporal")
    sql(f"INSERT INTO {t} VALUES {typed_rows(19, 6)}")


def t_javatypes():
    """uuid, fixed and the void transform: Spark SQL has no DDL for them, so the Java API makes the table."""
    T = jvm.org.apache.iceberg.types.Types
    fields = jvm.java.util.ArrayList()
    fields.add(T.NestedField.required(1, "id", T.LongType.get()))
    fields.add(T.NestedField.optional(2, "u", T.UUIDType.get()))
    fields.add(T.NestedField.optional(3, "fx", T.FixedType.ofLength(4)))
    fields.add(T.NestedField.optional(4, "s", T.StringType.get()))
    schema = jvm.org.apache.iceberg.Schema(fields)
    spec = (jvm.org.apache.iceberg.PartitionSpec.builderFor(schema)
            .bucket("u", 3).bucket("fx", 3).identity("fx").alwaysNull("s", "s_void").build())
    props = jvm.java.util.HashMap()
    props.put("format-version", "3")
    catalog().createTable(identifier("t_javatypes"), schema, spec, props)
    short_partition_names("t_javatypes")
    sql(f"""INSERT INTO {fq('t_javatypes')} VALUES
            (1, 'f79c3e09-677c-4bbd-a479-3f349cb785e7', X'00010203', 'a'),
            (2, '00000000-0000-0000-0000-000000000000', X'ffffffff', 'b'),
            (3, 'ffffffff-ffff-ffff-ffff-ffffffffffff', X'7f000001', NULL),
            (4, '123e4567-e89b-12d3-a456-426614174000', X'00010203', 'd'),
            (5, NULL, NULL, 'e')""")


def dv_multi():
    """Deletion vectors: one DELETE over three files writes three DVs into one Puffin file; a second
    DELETE merges into new DVs and removes the old ones."""
    t = fq("dv_multi")
    sql(f"CREATE TABLE {t} (id BIGINT, s STRING) USING iceberg TBLPROPERTIES ({tblprops(3, MOR)})")
    for start in (0, 100, 200):
        sql(f"INSERT INTO {t} SELECT id, concat('row', id) FROM range({start}, {start + 50})")
    sql(f"DELETE FROM {t} WHERE id % 7 = 0")
    sql(f"DELETE FROM {t} WHERE id % 11 = 0")
    sql(f"UPDATE {t} SET s = 'updated' WHERE id IN (1, 101, 201)")


def v2_posdel():
    t = fq("v2_posdel")
    sql(f"CREATE TABLE {t} (id BIGINT, s STRING, part INT) USING iceberg PARTITIONED BY (part) "
        f"TBLPROPERTIES ({tblprops(2, MOR)})")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 2 AS INT) FROM range(0, 40)")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 2 AS INT) FROM range(40, 80)")
    sql(f"DELETE FROM {t} WHERE id % 5 = 0")
    sql(f"UPDATE {t} SET s = 'updated' WHERE id % 9 = 0")


def v2_eqdel():
    """Equality deletes. Spark never writes them, so they go through the Java API. Partitioned by `part`:
    an equality delete applies only within its partition, and only to data of a lower sequence number,
    so the row re-inserted afterwards survives."""
    t = fq("v2_eqdel")
    # id is an INT: py4j hands every boxed Long back to Java as an Integer, which a long column refuses.
    sql(f"CREATE TABLE {t} (id INT, s STRING, part INT) USING iceberg PARTITIONED BY (part) "
        f"TBLPROPERTIES ({tblprops(2)})")
    sql(f"INSERT INTO {t} SELECT CAST(id AS INT), concat('row', id), CAST(id % 2 AS INT) FROM range(0, 20)")
    table = java_table("v2_eqdel")
    write_equality_deletes(table, "id", {0: [2, 4, 6, 7], 1: [1, 3, 8]})  # 7 in part 0 and 8 in part 1 match nothing
    sql(f"INSERT INTO {t} VALUES (4, 'reinserted', 0)")
    table.refresh()
    write_equality_deletes(table, "s", {1: ["row11", "row13"]})


def write_equality_deletes(table, column, by_partition, spec=None, fmt="parquet"):
    """Commits one equality-delete file per partition. `spec` defaults to the table's current spec; an
    older one writes the deletes under it. The partition None is an unpartitioned spec's; a value None
    deletes the null key. `fmt` is the delete files' format, which the writer factory takes from the
    table's write.delete.format.default (falling back to write.format.default): it only names the file,
    and must agree with the table, which is checked."""
    spec = spec or table.spec()
    schema = table.schema()
    names = jvm.java.util.ArrayList()
    names.add(column)
    delete_schema = schema.select(names)
    field_id = schema.findField(column).fieldId()
    ids = spark.sparkContext._gateway.new_array(jvm.int, 1)
    ids[0] = field_id
    # builderFor is package-private; the nested Builder's constructor is public.
    builder = getattr(jvm.org.apache.iceberg.data, "GenericFileWriterFactory$Builder")(table)
    factory = builder.equalityDeleteRowSchema(delete_schema).equalityFieldIds(ids).build()
    delta = table.newRowDelta()
    for part, values in by_partition.items():
        key = None
        if part is not None:
            key = jvm.org.apache.iceberg.PartitionKey(spec, schema)
            row = jvm.org.apache.iceberg.data.GenericRecord.create(schema)
            row.setField("part", jvm.java.lang.Integer.valueOf(part))
            key.partition(jvm.org.apache.iceberg.data.InternalRecordWrapper(schema.asStruct()).wrap(row))
        location = table.locationProvider().newDataLocation(
            spec, key, f"eq-delete-{column}-{part}-{jvm.java.util.UUID.randomUUID().toString()}.{fmt}")
        out = jvm.org.apache.iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(table.io().newOutputFile(location))
        writer = factory.newEqualityDeleteWriter(out, spec, key)
        for v in values:
            rec = jvm.org.apache.iceberg.data.GenericRecord.create(delete_schema)
            rec.setField(column, v)
            writer.write(rec)
        writer.close()
        delete_file = writer.toDeleteFile()
        if delete_file.format().name().lower() != fmt:
            raise RuntimeError(f"an equality-delete file was written as {delete_file.format()}, not {fmt}")
        delta.addDeletes(delete_file)
    delta.commit()


def eqdel_ranges():
    """Equality deletes left off the data files whose key ranges they cannot overlap (Java's
    canContainEqDeletesForFile), and pruned by a filter through their own metrics. Unpartitioned, so every
    equality delete is global. The data: ids 0-9, ids 100-109, null ids, and ids 200-204 with strings longer
    than the 16 characters metrics keep (truncated bounds). The deletes: ids 100 and 105, the null id, and
    one long string. k is 1 in every row: a filter on it prunes nothing, and no delete file has metrics for it."""
    t = fq("eqdel_ranges")
    sql(f"CREATE TABLE {t} (id INT, s STRING, k INT) USING iceberg TBLPROPERTIES ({tblprops(2)})")
    sql(f"INSERT INTO {t} SELECT CAST(id AS INT), concat('row', id), 1 FROM range(0, 10)")
    sql(f"INSERT INTO {t} SELECT CAST(id AS INT), concat('row', id), 1 FROM range(100, 110)")
    sql(f"INSERT INTO {t} SELECT CAST(NULL AS INT), concat('nullrow', id), 1 FROM range(0, 5)")
    sql(f"INSERT INTO {t} SELECT CAST(id AS INT), concat('prefix-long-string-', id), 1 FROM range(200, 205)")
    table = java_table("eqdel_ranges")
    write_equality_deletes(table, "id", {None: [100, 105]})
    table.refresh()
    write_equality_deletes(table, "id", {None: [None]})
    table.refresh()
    write_equality_deletes(table, "s", {None: ["prefix-long-string-203"]})


def v2_to_v3():
    """A v2 table with position deletes, upgraded to v3. The first DV on a file must absorb its v2
    position deletes, and the first v3 commit assigns row ids to every carried-over file."""
    t = fq("v2_to_v3")
    sql(f"CREATE TABLE {t} (id BIGINT, s STRING) USING iceberg TBLPROPERTIES ({tblprops(2, MOR)})")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id) FROM range(0, 30)")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id) FROM range(30, 60)")
    sql(f"DELETE FROM {t} WHERE id % 4 = 0")
    sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('format-version' = '3')")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id) FROM range(60, 90)")
    sql(f"DELETE FROM {t} WHERE id % 6 = 1")


def defaults():
    """Columns added with an initial-default and a write-default, of every type that can carry one, read
    for rows written before they existed."""
    t = fq("defaults")
    sql(f"CREATE TABLE {t} (id BIGINT) USING iceberg TBLPROPERTIES ({tblprops(3)})")
    sql(f"INSERT INTO {t} SELECT id FROM range(0, 5)")
    table = java_table("defaults")
    T = jvm.org.apache.iceberg.types.Types
    L = jvm.org.apache.iceberg.expressions.Literal
    BB = jvm.java.nio.ByteBuffer
    columns = [
        ("c_int", T.IntegerType.get(), L.of(jvm.java.lang.Integer.valueOf(34)), L.of(jvm.java.lang.Integer.valueOf(35))),
        ("c_long", T.LongType.get(), L.of(jvm.java.lang.Long.valueOf(-9007199254740993)), None),
        ("c_bool", T.BooleanType.get(), L.of(True), L.of(False)),
        ("c_float", T.FloatType.get(), L.of(jvm.java.lang.Float.valueOf(1.5)), None),
        ("c_double", T.DoubleType.get(), L.of(jvm.java.lang.Double.valueOf(-0.1)), None),
        ("c_decimal", T.DecimalType.of(9, 2), L.of(jvm.java.math.BigDecimal("14.20")), None),
        ("c_string", T.StringType.get(), L.of("caf" + chr(0xE9)), L.of("w")),
        ("c_date", T.DateType.get(), L.of("2017-11-16").to(T.DateType.get()), None),
        ("c_ts", T.TimestampType.withoutZone(), L.of("2017-11-16T22:31:08.123456").to(T.TimestampType.withoutZone()), None),
        ("c_tstz", T.TimestampType.withZone(), L.of("2017-11-16T22:31:08.123456+00:00").to(T.TimestampType.withZone()), None),
        ("c_uuid", T.UUIDType.get(), L.of(jvm.java.util.UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7")), None),
        ("c_fixed", T.FixedType.ofLength(3), L.of(BB.wrap(bytes_array([0, 1, 255]))).to(T.FixedType.ofLength(3)), None),
        ("c_binary", T.BinaryType.get(), L.of(BB.wrap(bytes_array([0xCA, 0xFE]))), None),
    ]
    update = table.updateSchema()
    for name, typ, initial, _ in columns:
        update = update.addColumn(name, typ, "added with a default", initial)
    update.commit()
    table.refresh()
    update = table.updateSchema()
    for name, _, _, write in columns:
        if write is not None:
            update = update.updateColumnDefault(name, write)
    update.commit()
    sql(f"INSERT INTO {t} (id, c_int, c_string) VALUES (100, 1, 'explicit')")


def uuid_row_groups():
    """A data file of three row groups whose uuid bounds hold in neither order (#1263). Parquet orders each row
    group's uuid statistics as unsigned bytes; Iceberg Java then merges them as pairs of signed longs. So the
    file's lower bound is the signed-least of the unsigned-least values (9..., where the unsigned minimum is 1...
    and the signed one 80...), and its upper bound the signed-greatest of the unsigned-greatest (70..., not c... or
    7f...). The size check runs from the third row of a row group on, and any group is over a size of 1 byte."""
    T = jvm.org.apache.iceberg.types.Types
    fields = jvm.java.util.ArrayList()
    fields.add(T.NestedField.required(1, "id", T.LongType.get()))
    fields.add(T.NestedField.optional(2, "u", T.UUIDType.get()))
    schema = jvm.org.apache.iceberg.Schema(fields)
    props = jvm.java.util.HashMap()
    props.put("format-version", "2")
    props.put("write.parquet.row-group-size-bytes", "1")
    props.put("write.parquet.row-group-check-min-record-count", "3")
    props.put("write.parquet.row-group-check-max-record-count", "3")
    catalog().createTable(identifier("uuid_row_groups"), schema, jvm.org.apache.iceberg.PartitionSpec.unpartitioned(), props)
    sql(f"""INSERT INTO {fq('uuid_row_groups')} VALUES
            (1, '10000000-0000-4000-8000-000000000001'),
            (2, '7f000000-0000-4000-8000-000000000002'),
            (3, '80000000-0000-4000-8000-000000000003'),
            (4, '90000000-0000-4000-8000-000000000004'),
            (5, 'a0000000-0000-4000-8000-000000000005'),
            (6, 'c0000000-0000-4000-8000-000000000006'),
            (7, '20000000-0000-4000-8000-000000000007'),
            (8, '30000000-0000-4000-8000-000000000008'),
            (9, '70000000-0000-4000-8000-000000000009')""")


def bytes_array(values):
    # py4j sends a Python bytes object as a Java byte[].
    return bytes(values)


def variant():
    t = fq("variant")
    sql(f"CREATE TABLE {t} (id BIGINT, v VARIANT) USING iceberg TBLPROPERTIES ({tblprops(3)})")
    sql(f"""INSERT INTO {t} VALUES
            (1, parse_json('{{"a": 1, "b": "x", "c": [1, 2, 3]}}')),
            (2, parse_json('{{"a": 2.5, "b": null, "nested": {{"k": true}}}}')),
            (3, parse_json('"a string"')),
            (4, parse_json('12345678901234567890')),
            (5, NULL),
            (6, parse_json('null'))""")


def variant_shred():
    t = fq("variant_shred")
    sql(f"CREATE TABLE {t} (id BIGINT, v VARIANT) USING iceberg "
        f"TBLPROPERTIES ({tblprops(3, {'write.parquet.shred-variants': 'true'})})")
    rows = ", ".join(
        f"({k}, parse_json('{{\"event\": \"e{k % 3}\", \"n\": {k}, \"price\": {k * 1.25}, \"tags\": [\"t{k}\"]}}'))"
        for k in range(1, 21))
    sql(f"INSERT INTO {t} VALUES {rows}, (21, parse_json('{{\"event\": 7, \"other\": true}}')), (22, NULL)")


def branches():
    t = fq("branches")
    sql(f"CREATE TABLE {t} (id BIGINT, s STRING) USING iceberg TBLPROPERTIES ({tblprops(3)})")
    sql(f"INSERT INTO {t} SELECT id, 'main' FROM range(0, 5)")
    sql(f"ALTER TABLE {t} CREATE TAG t1")
    sql(f"ALTER TABLE {t} CREATE BRANCH b1")
    sql(f"INSERT INTO {t}.branch_b1 SELECT id, 'b1' FROM range(100, 103)")
    sql(f"INSERT INTO {t} SELECT id, 'main' FROM range(5, 8)")
    sql(f"DELETE FROM {t}.branch_b1 WHERE id = 1")


def compacted():
    """Rows written in several commits, one updated, then compacted: rewritten files must carry the
    original _row_id and _last_updated_sequence_number physically."""
    t = fq("compacted")
    sql(f"CREATE TABLE {t} (id BIGINT, s STRING) USING iceberg TBLPROPERTIES ({tblprops(3, COW)})")
    for start in (0, 10, 20):
        sql(f"INSERT INTO {t} SELECT id, concat('row', id) FROM range({start}, {start + 10})")
    sql(f"UPDATE {t} SET s = 'updated' WHERE id IN (3, 13)")
    sql(f"CALL c.system.rewrite_data_files(table => '{NS}.compacted', options => map('rewrite-all', 'true'))")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id) FROM range(30, 33)")


def rewrite_lineage():
    """v3, copy-on-write: one commit writes two files into one manifest; a DELETE then removes one whole file and
    an UPDATE rewrites another, so the rewritten manifests keep EXISTING files. Iceberg Java gives a rewritten
    manifest a new first_row_id, so its EXISTING rows use up row ids while each entry keeps its own (#1064)."""
    t = fq("rewrite_lineage")
    sql(f"CREATE TABLE {t} (id BIGINT, g INT) USING iceberg TBLPROPERTIES "
        f"({tblprops(3, {**COW, 'write.distribution-mode': 'none'})})")
    # One file per value of g, both in this commit's one manifest.
    sql(f"INSERT INTO {t} SELECT /*+ REPARTITION(2, g) */ id, g FROM VALUES "
        "(1L, 1), (2L, 1), (3L, 2), (4L, 2), (5L, 2) AS v(id, g)")
    sql(f"INSERT INTO {t} VALUES (6, 3), (7, 3)")
    sql(f"DELETE FROM {t} WHERE g = 1")
    sql(f"UPDATE {t} SET g = 30 WHERE id = 6")


def v1():
    """Format v1: identity and bucket partitions, then a DELETE, which v1 can only do as a copy-on-write
    rewrite."""
    t = fq("v1")
    sql(f"CREATE TABLE {t} (id BIGINT, s STRING, p INT) USING iceberg PARTITIONED BY (p, bucket(4, id)) "
        f"TBLPROPERTIES ({tblprops(1)})")
    short_partition_names("v1")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 2 AS INT) FROM range(0, 10)")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 2 AS INT) FROM range(10, 20)")
    sql(f"DELETE FROM {t} WHERE id % 3 = 0")


def v1_v2():
    """A v1 table whose partition field is dropped (v1 keeps it as a void field), then upgraded to v2 and
    given position deletes over files written under both v1 specs."""
    t = fq("v1_v2")
    sql(f"CREATE TABLE {t} (id BIGINT, s STRING, p INT) USING iceberg PARTITIONED BY (p) "
        f"TBLPROPERTIES ({tblprops(1)})")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 2 AS INT) FROM range(0, 10)")
    sql(f"ALTER TABLE {t} DROP PARTITION FIELD p")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 2 AS INT) FROM range(10, 20)")
    sql(f"ALTER TABLE {t} SET TBLPROPERTIES ({tblprops(2, MOR)})")
    sql(f"DELETE FROM {t} WHERE id % 4 = 0")
    sql(f"INSERT INTO {t} SELECT id, concat('row', id), CAST(id % 2 AS INT) FROM range(20, 30)")


def promote():
    """int -> long, float -> double and decimal(9, 2) -> decimal(18, 2), with files written before and
    after. i is also a bucket source: int and long hash alike, so old and new files share buckets."""
    t = fq("promote")
    sql(f"CREATE TABLE {t} (id BIGINT, i INT, f FLOAT, d DECIMAL(9, 2)) USING iceberg "
        f"PARTITIONED BY (bucket(4, i)) TBLPROPERTIES ({tblprops(2)})")
    short_partition_names("promote")
    sql(f"INSERT INTO {t} SELECT id, CAST(id AS INT), CAST(id * 0.5 AS FLOAT), "
        f"CAST(id + 10.34 AS DECIMAL(9, 2)) FROM range(0, 10)")
    sql(f"ALTER TABLE {t} ALTER COLUMN i TYPE BIGINT")
    sql(f"ALTER TABLE {t} ALTER COLUMN f TYPE DOUBLE")
    sql(f"ALTER TABLE {t} ALTER COLUMN d TYPE DECIMAL(18, 2)")
    sql(f"INSERT INTO {t} SELECT id, IF(id = 15, 5, id * 1000000000), id * 0.5 + 0.1, "
        f"CAST(id * 1000000000 + 0.34 AS DECIMAL(18, 2)) FROM range(10, 20)")


def evolve():
    """Rename, drop, re-add under the same name (a new field id and type) and reorder, a row written
    between each step. The old c held a 7; the re-added c must not see it."""
    t = fq("evolve")
    sql(f"CREATE TABLE {t} (id BIGINT, a STRING, b INT, c INT) USING iceberg TBLPROPERTIES ({tblprops(2)})")
    sql(f"INSERT INTO {t} VALUES (1, 'x', 10, 7), (2, 'y', 20, 200)")
    sql(f"ALTER TABLE {t} RENAME COLUMN a TO a2")
    sql(f"INSERT INTO {t} (id, a2, b, c) VALUES (3, 'x', 30, 300)")
    sql(f"ALTER TABLE {t} DROP COLUMN c")
    sql(f"INSERT INTO {t} (id, a2, b) VALUES (4, 'z', 40)")
    sql(f"ALTER TABLE {t} ADD COLUMN c BIGINT")
    sql(f"INSERT INTO {t} (id, a2, b, c) VALUES (5, 'x', 50, 7)")
    sql(f"ALTER TABLE {t} ALTER COLUMN c FIRST")
    sql(f"ALTER TABLE {t} ALTER COLUMN b AFTER c")
    sql(f"INSERT INTO {t} (c, b, id, a2) VALUES (8, 60, 6, 'w')")


def nested():
    """struct, list<struct> and map<string, struct>, evolved inside: add, rename, drop and int -> long."""
    t = fq("nested")
    sql(f"""CREATE TABLE {t} (id BIGINT, st STRUCT<a: INT, b: STRING>,
            ls ARRAY<STRUCT<x: INT, y: STRING>>, mp MAP<STRING, STRUCT<v: INT, w: STRING>>)
            USING iceberg TBLPROPERTIES ({tblprops(2)})""")
    sql(f"""INSERT INTO {t} VALUES
            (1, named_struct('a', 1, 'b', 'x'), array(named_struct('x', 1, 'y', 'p'), named_struct('x', 2, 'y', CAST(NULL AS STRING))),
                map('k1', named_struct('v', 10, 'w', 'm'))),
            (2, named_struct('a', 2, 'b', CAST(NULL AS STRING)), CAST(array() AS ARRAY<STRUCT<x: INT, y: STRING>>),
                CAST(map() AS MAP<STRING, STRUCT<v: INT, w: STRING>>)),
            (3, named_struct('a', 3, 'b', 'z'), NULL, NULL)""")
    sql(f"ALTER TABLE {t} ADD COLUMN st.c DOUBLE")
    sql(f"ALTER TABLE {t} RENAME COLUMN st.b TO b2")
    sql(f"ALTER TABLE {t} ALTER COLUMN st.a TYPE BIGINT")
    sql(f"ALTER TABLE {t} ADD COLUMN ls.element.z STRING")
    sql(f"ALTER TABLE {t} DROP COLUMN ls.element.y")
    sql(f"ALTER TABLE {t} ADD COLUMN mp.value.u BOOLEAN")
    sql(f"ALTER TABLE {t} RENAME COLUMN mp.value.w TO w2")
    sql(f"""INSERT INTO {t} VALUES
            (4, named_struct('a', 3000000000, 'b2', 'q', 'c', 1.5), array(named_struct('x', 4, 'z', 'zz')),
                map('k4', named_struct('v', 40, 'w2', 'n', 'u', true))),
            (5, named_struct('a', 3, 'b2', CAST(NULL AS STRING), 'c', CAST(NULL AS DOUBLE)), NULL,
                map('k5', named_struct('v', 50, 'w2', CAST(NULL AS STRING), 'u', CAST(NULL AS BOOLEAN)))),
            (6, NULL, NULL, NULL)""")


def formats(fmt):
    """Avro or ORC data files (#1241): the typed columns, a struct, a list of structs, a map with string keys and one
    with int keys (Avro writes that one as an array of key-value records), under an identity partition. v3 and
    merge-on-read, so the deletes are DVs (Puffin) whatever the data format. Two appends, a DELETE, an UPDATE, then a
    column added and set by a second UPDATE, so later snapshots mix files with and without it."""
    t = fq(f"{fmt}_v3")
    sql(f"""CREATE TABLE {t} ({TYPED_COLUMNS}, part INT, st STRUCT<a: INT, b: STRING>,
            ls ARRAY<STRUCT<x: INT, y: STRING>>, mp MAP<STRING, INT>, mi MAP<INT, STRING>)
            USING iceberg PARTITIONED BY (part)
            TBLPROPERTIES ({tblprops(3, {**MOR, "write.format.default": fmt})})""")
    names = "id, i, l, d, s, bin, dt, ts, tstz, f, db, flag"  # TYPED_COLUMNS' names
    for start in (0, 30):
        sql(f"""INSERT INTO {t} SELECT *, CAST(id % 2 AS INT),
                IF(id % 5 = 0, NULL, named_struct('a', CAST(id AS INT), 'b', IF(id % 3 = 0, NULL, concat('b', id)))),
                IF(id % 4 = 0, NULL, array(named_struct('x', CAST(id AS INT), 'y', concat('y', id)),
                                           named_struct('x', CAST(-id AS INT), 'y', CAST(NULL AS STRING)))),
                IF(id % 6 = 0, NULL, map('k', CAST(id AS INT), 'j', CAST(NULL AS INT))),
                IF(id % 7 = 0, NULL, map(CAST(id AS INT), concat('v', id), CAST(id + 1000 AS INT), CAST(NULL AS STRING)))
                FROM VALUES {typed_rows(start, 30)} AS v({names})""")
    sql(f"DELETE FROM {t} WHERE id % 7 = 3")
    sql(f"UPDATE {t} SET s = 'updated' WHERE id % 11 = 0")
    sql(f"ALTER TABLE {t} ADD COLUMN extra INT")
    sql(f"UPDATE {t} SET extra = CAST(id AS INT) WHERE id < 5")


def avro_v3():
    formats("avro")


def orc_v3():
    formats("orc")


def java_formats(fmt):
    """uuid and fixed in Avro or ORC data files (#1241): Avro writes both as fixed, ORC as binary with an
    iceberg.binary-type attribute. Spark SQL has no DDL for them, so the Java API makes the table."""
    T = jvm.org.apache.iceberg.types.Types
    fields = jvm.java.util.ArrayList()
    fields.add(T.NestedField.required(1, "id", T.LongType.get()))
    fields.add(T.NestedField.optional(2, "u", T.UUIDType.get()))
    fields.add(T.NestedField.optional(3, "fx", T.FixedType.ofLength(4)))
    schema = jvm.org.apache.iceberg.Schema(fields)
    props = jvm.java.util.HashMap()
    props.put("format-version", "2")
    props.put("write.format.default", fmt)
    name = f"{fmt}_types"
    catalog().createTable(identifier(name), schema, jvm.org.apache.iceberg.PartitionSpec.unpartitioned(), props)
    sql(f"""INSERT INTO {fq(name)} VALUES
            (1, 'f79c3e09-677c-4bbd-a479-3f349cb785e7', X'00010203'),
            (2, '00000000-0000-0000-0000-000000000000', X'ffffffff'),
            (3, NULL, NULL)""")


def variant_formats(fmt):
    """A variant in Avro data files (#1242): a record of a binary metadata and value, never shredded. v3
    merge-on-read, then a DELETE (a DV). There is no ORC counterpart: Iceberg 1.12's SparkOrcWriter cannot write a
    variant (a NullPointerException in its WriteBuilder.primitive, visiting the variant's fields), so ORC's variant
    is covered by RowFormatDataFileTests only."""
    t = fq(f"{fmt}_variant")
    sql(f"CREATE TABLE {t} (id BIGINT, v VARIANT) USING iceberg "
        f"TBLPROPERTIES ({tblprops(3, {**MOR, 'write.format.default': fmt})})")
    sql(f"""INSERT INTO {t} VALUES
            (1, parse_json('{{"a": 1, "b": "x", "c": [1, 2, 3]}}')),
            (2, parse_json('{{"a": 2.5, "b": null, "nested": {{"k": true}}}}')),
            (3, parse_json('"a string"')),
            (4, NULL),
            (5, parse_json('null'))""")
    sql(f"DELETE FROM {t} WHERE id = 2")


def avro_variant():
    variant_formats("avro")


def namemap_avro():
    """Plain Avro without field ids, added with add_files and read through schema.name-mapping.default (#1242).
    Spark has no Avro writer without spark-avro, so the file is written with the Avro library Spark ships."""
    t = fq("namemap_avro")
    src = source_dir("namemap_avro")
    local = src[len("file:"):]
    os.makedirs(local, exist_ok=True)
    avro = jvm.org.apache.avro
    schema = avro.Schema.Parser().parse(
        '{"type": "record", "name": "r", "fields": [{"name": "id", "type": "long"}, '
        '{"name": "s", "type": ["null", "string"], "default": null}, {"name": "n", "type": "int"}]}')
    writer = avro.file.DataFileWriter(avro.generic.GenericDatumWriter(schema))
    writer.create(schema, jvm.java.io.File(os.path.join(local, "part-0.avro")))
    for k in range(0, 6):
        record = avro.generic.GenericData.Record(schema)
        record.put("id", jvm.java.lang.Long(k))
        record.put("s", None if k == 3 else ("x" if k % 2 else "y"))
        record.put("n", jvm.java.lang.Integer(k * 10))
        writer.append(record)
    writer.close()
    sql(f"CREATE TABLE {t} (id BIGINT, s STRING, n INT) USING iceberg TBLPROPERTIES ({tblprops(2)})")
    sql(f"CALL c.system.add_files(table => '{NS}.namemap_avro', source_table => '`avro`.`{src}`')")
    if java_table("namemap_avro").properties().get("schema.name-mapping.default") is None:
        raise RuntimeError("add_files did not set schema.name-mapping.default")


def deletes_formats(fmt):
    """Position and equality deletes in Avro or ORC (#1243). v2 and merge-on-read, so Spark's DELETE and UPDATE
    write position-delete files, in write.delete.format.default, which falls back to write.format.default.
    Equality deletes go through the Java API, as v2_eqdel's do, and are written in the same format: by id in
    both partitions (7 in part 0 matches nothing), then, after a row is re-inserted with a deleted id, by s."""
    name = f"{fmt}_v2_deletes"
    t = fq(name)
    sql(f"CREATE TABLE {t} (id INT, s STRING, part INT) USING iceberg PARTITIONED BY (part) "
        f"TBLPROPERTIES ({tblprops(2, {**MOR, 'write.format.default': fmt})})")
    sql(f"INSERT INTO {t} SELECT CAST(id AS INT), concat('row', id), CAST(id % 2 AS INT) FROM range(0, 30)")
    sql(f"INSERT INTO {t} SELECT CAST(id AS INT), concat('row', id), CAST(id % 2 AS INT) FROM range(30, 60)")
    sql(f"DELETE FROM {t} WHERE id % 5 = 0")
    sql(f"UPDATE {t} SET s = 'updated' WHERE id % 9 = 0")
    table = java_table(name)
    write_equality_deletes(table, "id", {0: [2, 4, 7], 1: [1, 33]}, fmt=fmt)
    sql(f"INSERT INTO {t} VALUES (4, 'reinserted', 0)")
    table.refresh()
    write_equality_deletes(table, "s", {1: ["row11", "row13"]}, fmt=fmt)
    formats_written = {r[0] for r in sql(f"SELECT DISTINCT file_format FROM {t}.delete_files").collect()}
    if formats_written != {fmt.upper()}:
        raise RuntimeError(f"{name}'s delete files are {formats_written}, not {fmt.upper()}")


def avro_v2_deletes():
    deletes_formats("avro")


def orc_v2_deletes():
    deletes_formats("orc")


def avro_types():
    java_formats("avro")


def orc_types():
    java_formats("orc")


def source_dir(table):
    """Where a table's add_files source lands: inside the table's own directory, so it is committed
    with it and its paths stay under the neutral warehouse."""
    return f"{WAREHOUSE_URI}/{NS}/{table}/src"


def namemap():
    """Plain Parquet (Spark writes no field ids for a plain DataFrame) added with add_files, which reads
    it through schema.name-mapping.default. A rename afterwards must keep the old name mapped."""
    t = fq("namemap")
    src = source_dir("namemap")
    for start in (0, 5):
        (sql(f"SELECT id, IF(id % 2 = 1, 'x', 'y') AS s, CAST(id * 10 AS INT) AS n FROM range({start}, {start + 5})")
         .coalesce(1).write.mode("append").parquet(src))
    sql(f"CREATE TABLE {t} (id BIGINT, s STRING, n INT) USING iceberg TBLPROPERTIES ({tblprops(2)})")
    sql(f"CALL c.system.add_files(table => '{NS}.namemap', source_table => '`parquet`.`{src}`')")
    # add_files sets the mapping itself, in a property-only commit before its append.
    if java_table("namemap").properties().get("schema.name-mapping.default") is None:
        raise RuntimeError("add_files did not set schema.name-mapping.default")
    sql(f"ALTER TABLE {t} RENAME COLUMN s TO s2")
    sql(f"INSERT INTO {t} VALUES (10, 'x', 100)")


def hivepart():
    """A hive-layout directory (p=0/, p=1/, ...) added with add_files: the identity-partition column p is
    in the paths, not in the files, so a reader must fill it from the partition tuple."""
    t = fq("hivepart")
    src = source_dir("hivepart")
    (sql("SELECT id, concat('row', id) AS s, CAST(id % 3 AS INT) AS p FROM range(0, 10)")
     .coalesce(1).write.partitionBy("p").parquet(src))
    sql(f"CREATE TABLE {t} (id BIGINT, s STRING, p INT) USING iceberg PARTITIONED BY (p) "
        f"TBLPROPERTIES ({tblprops(2)})")
    sql(f"CALL c.system.add_files(table => '{NS}.hivepart', source_table => '`parquet`.`{src}`')")


def spec_evo():
    """Unpartitioned -> identity(part) -> + bucket(2, id), a batch under each spec. A DELETE then writes
    position deletes under each file's own spec, and an equality delete is written under spec 0: being
    unpartitioned, it applies to every older data file, whatever its spec."""
    t = fq("spec_evo")
    sql(f"CREATE TABLE {t} (id INT, s STRING, part INT) USING iceberg TBLPROPERTIES ({tblprops(2, MOR)})")
    sql(f"INSERT INTO {t} SELECT CAST(id AS INT), concat('row', id), CAST(id % 2 AS INT) FROM range(0, 10)")
    sql(f"ALTER TABLE {t} ADD PARTITION FIELD part")
    sql(f"INSERT INTO {t} SELECT CAST(id AS INT), concat('row', id), CAST(id % 2 AS INT) FROM range(10, 20)")
    sql(f"ALTER TABLE {t} ADD PARTITION FIELD bucket(2, id) AS id_b")  # Spark's own name is id_bucket_2
    sql(f"INSERT INTO {t} SELECT CAST(id AS INT), concat('row', id), CAST(id % 2 AS INT) FROM range(20, 30)")
    sql(f"DELETE FROM {t} WHERE id % 5 = 0")
    table = java_table("spec_evo")
    write_equality_deletes(table, "s", {0: ["row3", "row13", "row23"]}, spec=table.specs().get(0))


TABLES = [
    t_bucket, t_truncate, t_temporal, t_javatypes,
    dv_multi, v2_posdel, v2_eqdel, v2_to_v3, defaults,
    variant, variant_shred, branches, compacted,
    v1, v1_v2, promote, evolve, nested, namemap, hivepart, spec_evo, eqdel_ranges, rewrite_lineage,
    avro_v3, orc_v3, avro_types, orc_types, avro_variant, namemap_avro, avro_v2_deletes, orc_v2_deletes,
    uuid_row_groups,
]


def catalog():
    return spark._jsparkSession.sessionState().catalogManager().catalog("c").icebergCatalog()


def identifier(name):
    return jvm.org.apache.iceberg.catalog.TableIdentifier.parse(f"{NS}.{name}")


# ── What Spark reads back ──


def rows_json(source, order="id", drop=()):
    df = spark.table(source) if not source.startswith("(") else sql(f"SELECT * FROM {source}")
    return df_json(df, order, drop)


def df_json(df, order="id", drop=()):
    from pyspark.sql import functions as F

    df = df.drop(*drop).orderBy(*[c.strip() for c in order.split(",")])
    options = {"timestampFormat": TS_FORMAT, "timestampNTZFormat": NTZ_FORMAT}
    # Non-integral numbers stay the text Spark wrote, so a decimal keeps its scale ("14.20", not 14.2)
    # and a double its exact digits.
    return [json.loads(r.j, parse_float=str) for r in df.select(F.to_json(F.struct("*"), options).alias("j")).collect()]


# ── The Java planner oracle ──
#
# Filters are tuples, so one spelling gives both the Java expression and its label in expected/:
#   ("true",), ("eq"|"lt"|"le"|"gt"|"ge", column, value), ("in", column, [values]),
#   ("is_null", column), ("starts_with", column, prefix), ("and", left, right).
# A value is a Python int, float or str, or a tagged tuple: ("dec", "12.34"), ("uuid", "..."),
# ("bytes", "00ff"). Dates and timestamps are ISO strings, which Iceberg converts to the column's type.
# Each table is planned with ("true",) plus its own list, at every snapshot.

FILTERS = {
    # identity / bucket over int, string, date; id is metrics-only (one row per file).
    "t_bucket": [("eq", "i", -63), ("in", "s", ["beta1", "zeta5"]), ("eq", "dt", "1990-04-04"), ("gt", "id", 6)],
    # truncate: equality, prefix and range projection; d is a decimal(10, 2).
    "t_truncate": [("eq", "s", "gamma2"), ("starts_with", "s", "gam"), ("lt", "i", 0), ("ge", "d", ("dec", "0.00"))],
    # year/month/day/hour over date, timestamp and timestamptz, across the table's four specs.
    "t_temporal": [("lt", "dt", "1990-01-01"), ("ge", "ts", "2000-01-01T00:00:00"),
                   ("eq", "tstz", "2026-09-13T16:24:08.234568+00:00"), ("is_null", "dt")],
    # uuid bucket, fixed identity (plus bucket), and a void-partitioned column (metrics only).
    "t_javatypes": [("eq", "u", ("uuid", "f79c3e09-677c-4bbd-a479-3f349cb785e7")),
                    ("eq", "fx", ("bytes", "00010203")), ("eq", "s", "a")],
    # Unpartitioned: metrics-only pruning, with the DVs that survive attached.
    "dv_multi": [("lt", "id", 50), ("eq", "id", 101)],
    # identity partition, position deletes matched by partition and sequence number.
    "v2_posdel": [("eq", "part", 0), ("lt", "id", 40), ("and", ("eq", "part", 1), ("ge", "id", 40))],
    # equality deletes matched by partition and sequence number.
    "v2_eqdel": [("eq", "part", 0), ("eq", "part", 1), ("eq", "id", 4)],
    # v2 position deletes, then DVs that absorb them.
    "v2_to_v3": [("ge", "id", 60)],
    # c_int is absent from the files written before it existed.
    "defaults": [("eq", "c_int", 34), ("is_null", "c_int")],
    "variant": [("gt", "id", 10)],
    "variant_shred": [("gt", "id", 10)],
    "branches": [("ge", "id", 100)],
    "compacted": [("lt", "id", 10)],
    "rewrite_lineage": [("lt", "id", 4)],
    # Filters naming a column a snapshot's schema lacks are refused by Java at that snapshot; the refusal
    # is recorded like any other answer.
    "v1": [("eq", "p", 1), ("lt", "id", 5)],
    # p is void in the second v1 spec, so those files cannot be pruned by it.
    "v1_v2": [("eq", "p", 1), ("ge", "id", 20)],
    # bucket over int and long files; float bounds read as double; decimal bounds across precisions.
    "promote": [("eq", "i", 5), ("gt", "f", 1.0), ("eq", "d", ("dec", "12.34"))],
    # a renamed column; a re-added one whose old namesake (another field id) held the same value.
    "evolve": [("eq", "a2", "x"), ("is_null", "c"), ("eq", "c", 7)],
    "nested": [("eq", "st.a", 3), ("is_null", "st.b2")],
    # metrics of name-mapped files; a column renamed after add_files.
    "namemap": [("lt", "id", 3), ("eq", "s2", "x")],
    # an identity partition the files do not carry.
    "hivepart": [("eq", "p", 1), ("gt", "id", 3)],
    # files under three specs; an equality delete under spec 0 attached across them.
    "spec_evo": [("eq", "part", 0), ("eq", "id", 3)],
    # equality deletes by key range; delete files pruned by their own metrics (the null-id delete cannot
    # match id >= 50, the 100/105 delete cannot match id < 50, the long-string delete cannot match
    # s = 'row5'), or kept for want of any (no delete has k's, the id deletes have no s).
    # Avro and ORC data files: an identity partition, metrics-only pruning, a string compared, a nested field.
    "avro_v3": [("eq", "part", 0), ("lt", "id", 10), ("eq", "s", "updated"), ("eq", "st.a", 12)],
    "orc_v3": [("eq", "part", 0), ("lt", "id", 10), ("eq", "s", "updated"), ("eq", "st.a", 12)],
    "avro_types": [("eq", "u", ("uuid", "f79c3e09-677c-4bbd-a479-3f349cb785e7")), ("eq", "fx", ("bytes", "ffffffff"))],
    "avro_variant": [("gt", "id", 2)],
    # metrics of a name-mapped Avro file.
    "namemap_avro": [("lt", "id", 3), ("eq", "s", "x")],
    # Avro and ORC position and equality deletes, matched by partition and sequence number.
    "avro_v2_deletes": [("eq", "part", 0), ("eq", "part", 1), ("eq", "id", 4)],
    "orc_v2_deletes": [("eq", "part", 0), ("eq", "part", 1), ("eq", "id", 4)],
    "orc_types": [("eq", "u", ("uuid", "f79c3e09-677c-4bbd-a479-3f349cb785e7")), ("eq", "fx", ("bytes", "ffffffff"))],
    # bounds that hold in neither order: the signed minimum is outside them as Java compares, and the unsigned
    # minimum is inside them as Java compares but outside them as unsigned bytes.
    "uuid_row_groups": [("eq", "u", ("uuid", "80000000-0000-4000-8000-000000000003")),
                        ("eq", "u", ("uuid", "10000000-0000-4000-8000-000000000001"))],
    "eqdel_ranges": [("eq", "k", 1), ("ge", "id", 50), ("lt", "id", 50), ("is_null", "id"), ("eq", "s", "row5"),
                     ("starts_with", "s", "prefix")],
}


def render_value(v):
    if isinstance(v, tuple):
        tag, text = v
        return {"dec": text, "uuid": f"'{text}'", "bytes": f"X'{text}'"}[tag]
    return f"'{v}'" if isinstance(v, str) else repr(v)


def render_filter(f):
    op = f[0]
    if op == "true":
        return "true"
    if op == "and":
        return f"({render_filter(f[1])}) AND ({render_filter(f[2])})"
    if op == "is_null":
        return f"{f[1]} IS NULL"
    if op == "in":
        return f"{f[1]} IN ({', '.join(render_value(v) for v in f[2])})"
    if op == "starts_with":
        return f"{f[1]} STARTS WITH {render_value(f[2])}"
    return f"{f[1]} {dict(eq='=', lt='<', le='<=', gt='>', ge='>=')[op]} {render_value(f[2])}"


def java_value(v):
    if isinstance(v, tuple):
        tag, text = v
        if tag == "dec":
            return jvm.java.math.BigDecimal(text)
        if tag == "uuid":
            return jvm.java.util.UUID.fromString(text)
        return jvm.java.nio.ByteBuffer.wrap(bytes.fromhex(text))
    return v


def java_filter(f):
    E = jvm.org.apache.iceberg.expressions.Expressions
    op = f[0]
    if op == "true":
        return E.alwaysTrue()
    if op == "and":
        return getattr(E, "and")(java_filter(f[1]), java_filter(f[2]))
    if op == "is_null":
        return E.isNull(f[1])
    if op == "in":
        values = jvm.java.util.ArrayList()
        for v in f[2]:
            values.add(java_value(v))
        return getattr(E, "in")(f[1], values)
    if op == "starts_with":
        return E.startsWith(f[1], f[2])
    name = dict(eq="equal", lt="lessThan", le="lessThanOrEqual", gt="greaterThan", ge="greaterThanOrEqual")[op]
    return getattr(E, name)(f[1], java_value(f[2]))


def plan_files(table, snapshot_id, f):
    """table.newScan().useSnapshot(s).filter(e).includeColumnStats().planFiles(): one entry per task, and the
    scan report's counters (manifests and files scanned and skipped). Timers are dropped; they are not
    reproducible.

    includeColumnStats: without it, and without a filter, Java reads no data-file metrics, so its delete
    index cannot rule out an equality delete by its key ranges (canContainEqDeletesForFile), which it does on
    every filtered plan. With it, every plan uses the metrics the table has, as EW's planner does."""
    reporter = jvm.org.apache.iceberg.metrics.InMemoryMetricsReporter()
    scan = (table.newScan().useSnapshot(snapshot_id).filter(java_filter(f)).includeColumnStats()
            .metricsReporter(reporter))
    tasks = []
    iterable = scan.planFiles()
    try:
        it = iterable.iterator()
        while it.hasNext():
            task = it.next()
            data = task.file()
            deletes = []
            for d in task.deletes():
                ids = d.equalityFieldIds()
                deletes.append({
                    "path": d.location(),
                    "content": d.content().toString(),
                    "format": d.format().toString(),
                    "spec_id": d.specId(),
                    "record_count": d.recordCount(),
                    "referenced_data_file": d.referencedDataFile(),
                    "equality_ids": None if ids is None else [int(i) for i in ids],
                    "content_offset": d.contentOffset(),
                    "content_size_in_bytes": d.contentSizeInBytes(),
                })
            deletes.sort(key=lambda d: (d["path"], d["content_offset"] or 0))
            tasks.append({
                "data_file": data.location(),
                "spec_id": data.specId(),
                "record_count": data.recordCount(),
                "deletes": deletes,
                "residual": task.residual().toString(),
            })
    finally:
        iterable.close()
    tasks.sort(key=lambda t: t["data_file"])
    report = json.loads(jvm.org.apache.iceberg.metrics.ScanReportParser.toJson(reporter.scanReport()))
    counters = {k: v["value"] for k, v in report.get("metrics", {}).items() if "value" in v}
    return {"tasks": tasks, "metrics": counters}


def spark_filter(f):
    """The filter as Spark SQL, for checking a plan against the rows themselves."""
    op = f[0]
    if op == "and":
        return f"({spark_filter(f[1])}) AND ({spark_filter(f[2])})"
    if op == "starts_with":
        return f"startswith({f[1]}, {render_value(f[2])})"
    return render_filter(f)


def missed_files(live, plan, f):
    """The soundness check on Java's answer: data files holding a live row that matches the filter, but
    absent from the plan. A correct planner misses none. Java can (t_javatypes' uuid filter: it compares
    UUIDs as signed halves, Parquet's bounds are unsigned bytes; #978), so a non-empty list marks a plan
    that is not an oracle for which files to keep."""
    if isinstance(live, dict):  # the snapshot could not be read
        return live
    planned = {task["data_file"] for task in plan["tasks"]}
    matching = try_capture("missed_files", lambda: {
        r[0] for r in live.where(spark_filter(f)).select("_file").distinct().collect()})
    return matching if isinstance(matching, dict) else sorted(matching - planned)


def filtered_rows(live, f):
    """The snapshot's live rows that match the filter, evaluated by Spark row by row (see missed_files)."""
    if isinstance(live, dict):  # the snapshot could not be read
        return live
    return try_capture("rows_by_filter", lambda: df_json(live.where(spark_filter(f)), drop=("_file",)))


def snapshot_ids(table):
    snaps = sorted(table.snapshots(), key=lambda s: (s.sequenceNumber(), s.timestampMillis(), s.snapshotId()))
    return [s.snapshotId() for s in snaps]


def try_capture(what, fn):
    try:
        return fn()
    except Exception as e:  # recorded, not fatal: a reader-side gap in Spark is itself an answer
        return {"error": error_text(e), "what": what}


def error_text(e):
    """For a py4j error, the Java exception's class and its root cause's message. py4j's own text names a
    gateway object id, and Spark's job-abort message names stage and task ids and the host, all of which
    change from run to run. For anything else, the exception's first line."""
    java = getattr(e, "java_exception", None)
    if java is None:
        return f"{type(e).__name__}: {str(e).splitlines()[0][:400]}"
    root = java
    while root.getCause() is not None and not root.getCause().equals(root):
        root = root.getCause()
    if root.equals(java):
        return java.toString().splitlines()[0][:400]
    return f"{java.getClass().getName()} <- {root.toString().splitlines()[0][:400]}"


def expected(name):
    t = fq(name)
    table = java_table(name)
    version = int(table.operations().current().formatVersion())
    out = {
        "table": name,
        "format_version": version,
        "metadata_location": table.operations().current().metadataFileLocation(),
        "rows": try_capture("rows", lambda: rows_json(t)),
        "refs": try_capture("refs", lambda: rows_json(f"{t}.refs", order="name")),
        "snapshots": try_capture("snapshots", lambda: rows_json(f"{t}.snapshots", order="committed_at")),
        "files": try_capture("files", lambda: rows_json(f"{t}.files", order="content, file_path")),
        "all_delete_files": try_capture("all_delete_files", lambda: rows_json(f"{t}.all_delete_files", order="file_path")),
        "manifests": try_capture("manifests", lambda: rows_json(f"{t}.manifests", order="path")),
    }
    if "error" in out["files"]:
        # Iceberg 1.12's readable_metrics cannot render a uuid column (ClassCastException in
        # MetricsUtil$ReadableColMetricsStruct). The raw bounds are still there without it.
        out["files_error"] = out["files"]
        out["files"] = try_capture("files", lambda: rows_json(
            f"{t}.files", order="content, file_path", drop=("readable_metrics",)))
    if version >= 3:
        out["lineage"] = try_capture("lineage", lambda: rows_json(
            f"(SELECT id, _row_id, _last_updated_sequence_number FROM {t}) AS q"))
        if "error" in out["lineage"]:
            # Spark 4.1 + Iceberg 1.12 cannot project the lineage columns of a shredded-variant table
            # without the variant column; with it, it can.
            out["lineage"] = try_capture("lineage", lambda: [
                {k: v for k, v in r.items() if k != "v"} for r in rows_json(
                    f"(SELECT id, _row_id, _last_updated_sequence_number, v FROM {t}) AS q")])
    ref_rows = {}
    for ref in table.refs().keySet().toArray():
        if ref == "main":
            continue
        kind = "branch" if table.refs().get(ref).isBranch() else "tag"
        source = f"{t}.{kind}_{ref}"
        ref_rows[ref] = try_capture(f"rows@{ref}", lambda s=source: rows_json(s))
    if ref_rows:
        out["rows_by_ref"] = ref_rows
    # Time travel: Spark reads each snapshot with that snapshot's schema.
    snaps = snapshot_ids(table)
    out["rows_by_snapshot"] = {
        str(s): try_capture(f"rows@{s}", lambda s=s: rows_json(f"(SELECT * FROM {t} VERSION AS OF {s}) AS q"))
        for s in snaps}
    out["metadata_columns"] = try_capture("metadata_columns", lambda: rows_json(
        f"(SELECT id, _file, _pos, _spec_id, _partition FROM {t}) AS q", order="id, _file, _pos"))
    if "error" in out["metadata_columns"]:
        # The shredded-variant projection gap again (see lineage): project the variant and drop it.
        retry = try_capture("metadata_columns", lambda: [
            {k: v for k, v in r.items() if k != "v"} for r in rows_json(
                f"(SELECT id, _file, _pos, _spec_id, _partition, v FROM {t}) AS q", order="id, _file, _pos")])
        if "error" not in retry:
            out["metadata_columns"] = retry
    filters = [("true",)] + FILTERS.get(name, [])
    out["plan_filters"] = [render_filter(f) for f in filters]
    out["plan"] = {}
    # The rows each filter keeps at each snapshot, as Spark evaluates it over the snapshot's live rows: what a
    # reader applying the plan's residuals must return. ("true" keeps rows_by_snapshot.)
    out["rows_by_filter"] = {}
    for s in snaps:
        # Every live row of the snapshot with its file, materialized so that a filter applied to it is
        # evaluated row by row in Spark and never pushed back into Iceberg's planner.
        live = try_capture(f"live@{s}", lambda s=s: sql(f"SELECT *, _file FROM {t} VERSION AS OF {s}").localCheckpoint())
        plans = {}
        for f in filters:
            plan = try_capture(f"plan@{s}", lambda s=s, f=f: plan_files(table, s, f))
            if "error" not in plan:
                plan["missed_files"] = missed_files(live, plan, f)
            plans[render_filter(f)] = plan
        out["plan"][str(s)] = plans
        out["rows_by_filter"][str(s)] = {
            render_filter(f): filtered_rows(live, f) for f in filters if f[0] != "true"}
    # The schema as Java serializes it, defaults included: what initial-default / write-default hold.
    out["schema"] = json.loads(jvm.org.apache.iceberg.SchemaParser.toJson(table.schema()))
    return out


def main():
    global spark, jvm
    parser = argparse.ArgumentParser()
    parser.add_argument("--jar", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--only", nargs="+")
    parser.add_argument("--mode", choices=("full", "capture", "add"), default="full")
    args = parser.parse_args()

    names = [build.__name__ for build in TABLES]
    if args.only is not None:
        unknown = sorted(set(args.only) - set(names))
        if unknown:
            parser.error(f"unknown tables: {unknown}")
        if args.mode == "full":
            parser.error("--only in full mode would drop every other table; use --mode capture or --mode add")

    out = os.path.abspath(args.out)
    committed_db = os.path.join(out, "wh", NS)
    committed = set(os.listdir(committed_db)) if args.mode != "full" and os.path.isdir(committed_db) else set()
    if args.mode != "full" and not committed:
        parser.error(f"--mode {args.mode} needs a committed corpus at {committed_db}")

    if args.mode == "full":
        to_build, to_capture = names, names
    elif args.mode == "capture":
        to_build = []
        to_capture = [n for n in names if n in committed and (not args.only or n in args.only)]
    else:
        to_build = [n for n in names if n not in committed and (not args.only or n in args.only)]
        to_capture = to_build

    local_warehouse = os.path.abspath(WAREHOUSE_DIR)  # C:\tmp\... on Windows
    if os.path.exists(local_warehouse):
        shutil.rmtree(local_warehouse)
    if args.mode != "full":
        # The committed tables, back under the neutral location their metadata names.
        shutil.copytree(os.path.join(out, "wh"), local_warehouse)

    corpus_json = os.path.join(out, "corpus.json")
    recorded = None
    if args.mode != "full":
        with open(corpus_json, encoding="utf-8") as fh:
            recorded = json.load(fh)

    spark = session(args.jar)
    jvm = spark._jvm
    if recorded is not None:
        # corpus.json names one writer for every table and every answer in expected/. Capturing or adding
        # under another Spark or Iceberg would put answers from that version under the recorded one.
        running = {"spark_version": spark.version, "iceberg_version": jvm.org.apache.iceberg.IcebergBuild.version()}
        mismatched = {k: (recorded.get(k), v) for k, v in running.items() if recorded.get(k) != v}
        if mismatched:
            spark.stop()
            parser.error(f"--mode {args.mode} must run the corpus's recorded versions (recorded, running): {mismatched}")
    sql(f"CREATE NAMESPACE IF NOT EXISTS c.{NS}")

    builders = {build.__name__: build for build in TABLES}
    results, failures = {}, {}
    for name in to_capture:
        print(f"== {name}", flush=True)
        try:
            if name in to_build:
                builders[name]()
            results[name] = expected(name)
        except Exception:
            failures[name] = traceback.format_exc()
            print(failures[name], file=sys.stderr, flush=True)

    ignore = shutil.ignore_patterns("*.crc", "_SUCCESS")
    if args.mode == "full":
        if os.path.exists(out):
            shutil.rmtree(out)
        shutil.copytree(local_warehouse, os.path.join(out, "wh"), ignore=ignore)
        tables = sorted(results)
    else:
        for name in results:
            if name not in committed:
                shutil.copytree(os.path.join(local_warehouse, NS, name), os.path.join(committed_db, name), ignore=ignore)
        tables = sorted(committed | set(results))
    os.makedirs(os.path.join(out, "expected"), exist_ok=True)
    for name, data in results.items():
        with open(os.path.join(out, "expected", f"{name}.json"), "w", encoding="utf-8", newline="\n") as fh:
            json.dump(data, fh, indent=1, ensure_ascii=False, sort_keys=True)
            fh.write("\n")
    if args.mode == "full":
        info = {
            "generator": "test/EngineeredWood.Iceberg.Tests/Interop/spark/generate_corpus.py",
            "spark_version": spark.version,
            "iceberg_version": jvm.org.apache.iceberg.IcebergBuild.version(),
            "java_version": jvm.java.lang.System.getProperty("java.version"),
            "warehouse_uri": WAREHOUSE_URI,
            "namespace": NS,
            "tables": tables,
            "failed": sorted(failures),
        }
    elif args.mode == "add":
        # The recorded writer stays; only the table list grows.
        # A table that failed before and was built now is no longer a failure.
        failed = (set(recorded.get("failed", [])) - set(results)) | set(failures)
        info = dict(recorded, tables=tables, failed=sorted(failed))
    else:
        info = None  # capture: corpus.json is left as it is
    if info is not None:
        with open(corpus_json, "w", encoding="utf-8", newline="\n") as fh:
            json.dump(info, fh, indent=1)
            fh.write("\n")
    spark.stop()
    print(f"wrote {len(results)} tables to {out}; {len(failures)} failed: {sorted(failures)}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
