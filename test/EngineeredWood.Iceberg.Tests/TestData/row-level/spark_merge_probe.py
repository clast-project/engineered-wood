"""#1108 probe: Spark 4.1 / Iceberg 1.12 MERGE INTO, both modes, v2 and v3.

Writes a JSON document of every step: snapshot operation + summary, the entries of the new snapshot, and the rows
with their lineage. Usage: python probe.py <warehouse dir> <out.json>
"""
import glob, json, os, shutil, sys
from pyspark.sql import SparkSession

WH = os.path.abspath(sys.argv[1]); OUT = sys.argv[2]
shutil.rmtree(WH, ignore_errors=True); os.makedirs(WH)
os.environ["PYSPARK_PYTHON"] = sys.executable
spark = (SparkSession.builder.master("local[1]")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.jars", os.environ["EW_ICEBERG_SPARK_JAR"])
         .config("spark.sql.catalog.c", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.c.type", "hadoop")
         .config("spark.sql.catalog.c.warehouse", "file:///" + WH.replace("\\", "/"))
         .config("spark.sql.catalog.c.cache-enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sql = spark.sql
sql("CREATE NAMESPACE IF NOT EXISTS c.db")
doc = {"spark": spark.version, "scenarios": []}


def last_meta(t):
    f = sorted(glob.glob(os.path.join(WH, "db", t, "metadata", "v*.metadata.json")),
               key=lambda p: int(os.path.basename(p)[1:].split(".")[0]))[-1]
    return json.load(open(f))


def state(t, v):
    m = last_meta(t)
    cur = m.get("current-snapshot-id")
    snap = next((s for s in m.get("snapshots", []) if s["snapshot-id"] == cur), None)
    entries = []
    if snap is not None:
        for r in sql(f"SELECT status, sequence_number, data_file.content c, data_file.file_path p, data_file.record_count n, "
                     f"data_file.referenced_data_file ref, data_file.content_offset off, data_file.content_size_in_bytes csz, "
                     f"data_file.lower_bounds lb, data_file.upper_bounds ub {', data_file.first_row_id f' if v >= 3 else ''} "
                     f"FROM c.db.{t}.entries WHERE snapshot_id = {cur}").collect():
            d = r.asDict()
            d["p"] = os.path.basename(d["p"])
            d["ref"] = os.path.basename(d["ref"]) if d["ref"] else None
            # bounds of the posdelete file_path column (2147483546) say whether it is file-scoped
            lb, ub = d.pop("lb") or {}, d.pop("ub") or {}
            if 2147483546 in lb:
                d["file_scoped"] = bytes(lb[2147483546]) == bytes(ub[2147483546])
            entries.append(d)
    cols = "id, v" + (", _row_id, _last_updated_sequence_number" if v >= 3 else "")
    rows = [r.asDict() for r in sql(f"SELECT {cols}, _file FROM c.db.{t} ORDER BY id").collect()]
    for r in rows:
        r["_file"] = os.path.basename(r["_file"])
    return {
        "snapshot_count": len(m.get("snapshots", [])),
        "current_snapshot_id": cur,
        "next_row_id": m.get("next-row-id"),
        "operation": snap["summary"].get("operation") if snap else None,
        "summary": snap["summary"] if snap else None,
        "first_row_id": snap.get("first-row-id") if snap else None,
        "added_rows": snap.get("added-rows") if snap else None,
        "entries": entries,
        "rows": rows,
    }


# Each step: the source rows (id, v) and the clauses after "MERGE INTO t USING s ON t.id = s.id". Every step changes
# a row in each file it reads, so Spark's copy-on-write (which rewrites every file with an ON match, and every file once
# a NOT MATCHED BY SOURCE clause reads them all) rewrites the same files EW does (#1108 decided EW rewrites only files
# with a changed row).
STEPS = [
    ("matches-nothing", [(99, "s99")], "WHEN MATCHED THEN UPDATE SET v = concat(t.v, '!')"),
    ("upsert-into-B", [(10, "s10"), (12, "s12")],
     "WHEN MATCHED THEN UPDATE SET v = concat(t.v, '!') WHEN NOT MATCHED THEN INSERT *"),
    ("delete-in-A-update-in-C", [(2, "d"), (21, "u")],
     "WHEN MATCHED AND s.v = 'd' THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v"),
    ("not-matched-by-source", [(1, "one"), (11, "eleven")],
     "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED BY SOURCE AND t.id >= 20 THEN DELETE "
     "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = concat(t.v, '?')"),
    ("insert-only", [(30, "s30"), (1, "dup")], "WHEN NOT MATCHED THEN INSERT *"),
    ("delete-only", [(3, "x"), (30, "y")], "WHEN MATCHED THEN DELETE"),
]


def run(v, mode):
    t = f"t_v{v}_{'cow' if mode == 'copy-on-write' else 'mor'}_merge"
    sql(f"CREATE TABLE c.db.{t} (id BIGINT, v STRING) USING iceberg TBLPROPERTIES ('format-version'='{v}', "
        f"'write.merge.mode'='{mode}', 'write.distribution-mode'='none', 'write.merge.distribution-mode'='none')")
    sc = {"table": t, "format_version": v, "mode": mode, "command": "MERGE", "steps": []}
    # Three files, one per append: A = {1,2,3}, B = {10,11}, C = {20,21,22}
    for ids in ([1, 2, 3], [10, 11], [20, 21, 22]):
        spark.createDataFrame([(i, f"v{i}") for i in ids], "id BIGINT, v STRING").coalesce(1).writeTo(f"c.db.{t}").append()
    sc["steps"].append({"step": "setup", **state(t, v)})
    for name, source, clauses in STEPS:
        spark.createDataFrame(source, "id BIGINT, v STRING").coalesce(1).createOrReplaceTempView("s")
        stmt = f"MERGE INTO c.db.{t} t USING s ON t.id = s.id {clauses}"
        try:
            sql(stmt)
            sc["steps"].append({"step": name, "sql": stmt, "source": source, **state(t, v)})
        except Exception as e:  # noqa
            sc["steps"].append({"step": name, "sql": stmt, "error": str(e)[:600]})
    doc["scenarios"].append(sc)


for v in (2, 3):
    for mode in ("copy-on-write", "merge-on-read"):
        run(v, mode)

json.dump(doc, open(OUT, "w"), indent=1, default=str)
spark.stop()
