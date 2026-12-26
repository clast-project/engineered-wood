# Copyright (c) clast-project. All rights reserved.
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Generates the committed iceberg-go corpus: TestData/corpus/iceberg-go.

A second, smaller corpus beside the Spark one, from a second writer, so a Java quirk is not mistaken for
the spec. It runs the driver's scenarios (main.go: v3_dv, v3_part, v2_upgrade, v3_cow, v3_eqdel,
v3_uuid) into a neutral warehouse, C:/tmp/ew-iceberg-corpus/iceberg-go/warehouse, and records what iceberg-go itself reads
back (scan, with the lineage columns on v3 tables, and describe) in expected/<scenario>.json. For a scenario in
FILTERS it also records the data files iceberg-go plans under each filter (plan).

Unlike the Spark corpus this one carries timestamptz_ns columns: iceberg-go writes and reads them.

    python generate_corpus.py --driver <iceberg-go-driver.exe> --out <TestData/corpus/iceberg-go> [--mode full|add]

Build the driver first, from this directory: go build -o <dir>/iceberg-go-driver.exe .
--mode full (the default) replaces the output directory. --mode add writes only the scenarios that corpus.json
does not list yet, and leaves the committed tables byte for byte; it refuses an iceberg-go version, Go
version or warehouse URI other than the recorded one, since the committed tables hold absolute paths under that
warehouse. The sqlite catalog is not copied: tests open tables by metadata file.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile

WAREHOUSE = os.path.abspath("/tmp/ew-iceberg-corpus/iceberg-go/warehouse")
WAREHOUSE_URI = "file:///" + WAREHOUSE.replace("\\", "/").lstrip("/")
SCENARIOS = ["v3_dv", "v3_part", "v2_upgrade", "v3_cow", "v3_eqdel", "v3_uuid"]

# (op, column, uuid), by scenario: each boundary UUID, and ranges that unsigned and signed bounds prune differently.
FILTERS = {
    "v3_uuid": [
        ("eq", "u", "00000000-0000-0000-8000-000000000000"),
        ("eq", "u", "00000000-0000-0001-0000-000000000000"),
        ("eq", "u", "80000000-0000-0000-0000-000000000000"),
        ("eq", "u", "ffffffff-ffff-ffff-ffff-ffffffffffff"),
        ("eq", "u", "80000000-0000-4000-8000-000000000003"),
        ("lt", "u", "00000000-0000-0001-0000-000000000000"),
        ("ge", "u", "80000000-0000-0000-0000-000000000000"),
        ("gt", "u", "c0000000-0000-4000-8000-000000000006"),
    ],
}
OPS = {"eq": "=", "lt": "<", "le": "<=", "gt": ">", "ge": ">="}


def call(driver, command, args):
    with tempfile.TemporaryDirectory() as tmp:
        args_file = os.path.join(tmp, "args.json")
        result_file = os.path.join(tmp, "result.json")
        with open(args_file, "w", encoding="utf-8") as fh:
            json.dump(args, fh)
        subprocess.run([driver, command, args_file, result_file], check=True)
        with open(result_file, encoding="utf-8") as fh:
            result = json.load(fh)
    if not result.get("ok"):
        raise RuntimeError(f"{command} {args}: {result.get('error')}")
    del result["ok"]
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--driver", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--mode", choices=("full", "add"), default="full")
    args = parser.parse_args()

    out = os.path.abspath(args.out)
    corpus_json = os.path.join(out, "corpus.json")
    version = json.loads(subprocess.run([args.driver, "version"], check=True, capture_output=True, text=True).stdout)
    scenarios = SCENARIOS
    if args.mode == "add":
        with open(corpus_json, encoding="utf-8") as fh:
            recorded = json.load(fh)
        running = {"iceberg_go_version": version.get("v"), "go_version": version.get("go"), "warehouse_uri": WAREHOUSE_URI}
        mismatched = {k: (recorded.get(k), v) for k, v in running.items() if recorded.get(k) != v}
        if mismatched:
            parser.error(f"--mode add must match the corpus's recorded versions and warehouse (recorded, running): {mismatched}")
        scenarios = [s for s in SCENARIOS if s not in recorded["tables"]]

    if os.path.exists(WAREHOUSE):
        shutil.rmtree(WAREHOUSE)
    os.makedirs(WAREHOUSE)

    expected = {}
    for name in scenarios:
        print(f"== {name}", flush=True)
        made = call(args.driver, "scenario", {"warehouse": WAREHOUSE, "scenario": name})
        location = made["metadata_location"]
        described = call(args.driver, "describe", {"metadata_location": location})
        scanned = call(args.driver, "scan", {
            "metadata_location": location,
            "row_lineage": described["format_version"] >= 3,
        })
        expected[name] = {"scenario": made, "describe": described, "scan": scanned}
        if name in FILTERS:
            expected[name]["plan"] = {
                f"{column} {OPS[op]} '{value}'": call(args.driver, "plan", {
                    "metadata_location": location, "op": op, "column": column, "value": value})["files"]
                for op, column, value in FILTERS[name]}

    ignore = shutil.ignore_patterns("catalog.db*", "*.crc")
    if args.mode == "full":
        if os.path.exists(out):
            shutil.rmtree(out)
        shutil.copytree(WAREHOUSE, os.path.join(out, "wh"), ignore=ignore)
    else:
        for name in expected:
            shutil.copytree(os.path.join(WAREHOUSE, "ew.db", name), os.path.join(out, "wh", "ew.db", name), ignore=ignore)
    os.makedirs(os.path.join(out, "expected"), exist_ok=True)
    for name, data in expected.items():
        with open(os.path.join(out, "expected", f"{name}.json"), "w", encoding="utf-8", newline="\n") as fh:
            json.dump(data, fh, indent=1, ensure_ascii=False, sort_keys=True)
            fh.write("\n")
    with open(corpus_json, "w", encoding="utf-8", newline="\n") as fh:
        json.dump({
            "generator": "test/EngineeredWood.Iceberg.Tests/Interop/iceberg-go/generate_corpus.py",
            "iceberg_go_version": version.get("v"),
            "go_version": version.get("go"),
            "warehouse_uri": WAREHOUSE_URI,
            "tables": SCENARIOS,
        }, fh, indent=1)
        fh.write("\n")
    print(f"wrote {len(expected)} tables to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
