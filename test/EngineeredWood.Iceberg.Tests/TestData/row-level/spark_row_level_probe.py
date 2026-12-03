"""#1107 probe: Spark 4.1 / Iceberg 1.12 row-level DELETE and UPDATE, both modes, v2 and v3.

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


def run(v, mode, cmd):
    t = f"t_v{v}_{'cow' if mode == 'copy-on-write' else 'mor'}_{cmd.lower()}"
    sql(f"CREATE TABLE c.db.{t} (id BIGINT, v STRING) USING iceberg TBLPROPERTIES ('format-version'='{v}', "
        f"'write.delete.mode'='{mode}','write.update.mode'='{mode}','write.merge.mode'='{mode}', "
        "'write.distribution-mode'='none','write.delete.distribution-mode'='none','write.update.distribution-mode'='none')")
    sc = {"table": t, "format_version": v, "mode": mode, "command": cmd, "steps": []}
    # Three files, one per append: A = {1,2,3}, B = {10,11}, C = {20,21,22}
    for ids in ([1, 2, 3], [10, 11], [20, 21, 22]):
        spark.createDataFrame([(i, f"v{i}") for i in ids], "id BIGINT, v STRING").coalesce(1).writeTo(f"c.db.{t}").append()
    sc["steps"].append({"step": "setup", **state(t, v)})

    def do(name, where):
        stmt = (f"DELETE FROM c.db.{t} WHERE {where}" if cmd == "DELETE"
                else f"UPDATE c.db.{t} SET v = concat(v, '!') WHERE {where}")
        try:
            sql(stmt)
            sc["steps"].append({"step": name, "sql": stmt, **state(t, v)})
        except Exception as e:  # noqa
            sc["steps"].append({"step": name, "sql": stmt, "error": str(e)[:600]})

    do("matches-nothing", "id = 99")
    do("matches-nothing-by-stats-only", "v = 'zzz'")
    do("whole-file-B", "id >= 10 AND id <= 11")
    do("whole-C-and-part-of-A", "id >= 20 OR id = 2")
    do("part-of-A-again", "id = 3")
    do("rest-of-A", "id = 1")
    doc["scenarios"].append(sc)


for v in (2, 3):
    for mode in ("copy-on-write", "merge-on-read"):
        for cmd in ("DELETE", "UPDATE"):
            run(v, mode, cmd)

# v1 + merge-on-read: does Spark refuse or fall back?
sql("CREATE TABLE c.db.t_v1_mor (id BIGINT, v STRING) USING iceberg TBLPROPERTIES ('format-version'='1', "
    "'write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read')")
spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, v STRING").coalesce(1).writeTo("c.db.t_v1_mor").append()
v1 = {}
for name, stmt in (("delete", "DELETE FROM c.db.t_v1_mor WHERE id = 1"), ("update", "UPDATE c.db.t_v1_mor SET v = 'x' WHERE id = 2")):
    try:
        sql(stmt); v1[name] = {"ok": True, **state("t_v1_mor", 1)}
    except Exception as e:  # noqa
        v1[name] = {"error": str(e)[:600]}
doc["v1_merge_on_read"] = v1

json.dump(doc, open(OUT, "w"), indent=1, default=str)
spark.stop()
