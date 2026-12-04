"""Turns spark_row_level_probe.py's output into spark-row-level-vectors.json, the vectors RowLevelSparkVectorTests reads,
and spark_merge_probe.py's into spark-merge-vectors.json, which MergeSparkVectorTests reads (with each step's source rows).

Keeps, per step, the snapshot's operation, its summary without the engine's identity and byte sizes (which differ by
engine and by build), the table's next-row-id and its rows. Usage: python make_vectors.py <probe out.json> <vectors.json>
"""
import json, sys

DROP = {"spark.app.id", "app-id", "app-name", "engine-name", "engine-version", "iceberg-version",
        "added-files-size", "removed-files-size", "total-files-size"}
src = json.load(open(sys.argv[1]))
out = {"spark": src["spark"], "iceberg": "1.12.0", "scenarios": []}
for sc in src["scenarios"]:
    steps = []
    for st in sc["steps"]:
        if "error" in st:
            raise SystemExit(f"{sc['table']} {st['step']}: {st['error']}")
        rows = [{k: r[k] for k in ("id", "v", "_row_id", "_last_updated_sequence_number") if k in r} for r in st["rows"]]
        steps.append({
            "step": st["step"],
            **({"source": st["source"]} if "source" in st else {}),
            "operation": st["operation"],
            "summary": {k: v for k, v in sorted(st["summary"].items()) if k not in DROP},
            "next_row_id": st["next_row_id"],
            "rows": rows,
        })
    out["scenarios"].append({"format_version": sc["format_version"], "mode": sc["mode"], "command": sc["command"], "steps": steps})
json.dump(out, open(sys.argv[2], "w", newline="\n"), indent=1)
