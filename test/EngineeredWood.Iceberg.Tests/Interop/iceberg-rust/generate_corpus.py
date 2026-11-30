# Copyright (c) clast-project. All rights reserved.
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Generates the committed iceberg-rust corpus: TestData/corpus/iceberg-rust.

A third writer's tables beside Spark's and iceberg-go's (#954). iceberg-rust is kept as a writer, not as a live
reader tier: its reader has promotion and default bugs (apache/iceberg-rust#3387, #3404, #3261). As a writer it
produces shapes the others do not, such as v2 and v3 manifests that declare the v3-only data_file fields 142,
144 and 145 (apache/iceberg-rust#3399).

The driver (src/main.rs) writes each scenario into a neutral warehouse, file:///C:/tmp/ew-iceberg-corpus/
iceberg-rust/warehouse, through a memory catalog, then reopens the table from its metadata file and records
iceberg-rust's own reading of it in expected/<scenario>.json:
- `describe`: the table metadata, and per snapshot its manifest list, manifests and entries, raw as written;
- `scans`: a scan of every snapshot (with `_row_id` and `_last_updated_sequence_number` on a v3 table), or the
  error iceberg-rust raised;
- `cross_check`: pyiceberg's and DuckDB's scans of every snapshot (cross_check.py), the oracle wherever
  iceberg-rust's own scan is wrong.

    cargo build --release      (in this directory)
    python generate_corpus.py --driver target/release/iceberg-rust-driver.exe \\
        --oracle-python <python with duckdb>=2.0 and pyiceberg newer than 0.12.0> --out <TestData/corpus/iceberg-rust>

The output directory is replaced. Run on Windows: the warehouse is a C: drive location.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
WAREHOUSE = "C:/tmp/ew-iceberg-corpus/iceberg-rust/warehouse"
WAREHOUSE_URI = "file:///" + WAREHOUSE
SCENARIOS = ["v2_part", "v2_time", "v2_types", "v2_evolve", "v1_v2", "v3_lineage", "v3_defaults", "v2_v3"]


def locked_version(crate):
    with open(os.path.join(HERE, "Cargo.lock"), encoding="utf-8") as fh:
        lock = fh.read()
    m = re.search(r'\[\[package\]\]\nname = "' + re.escape(crate) + r'"\nversion = "([^"]+)"', lock)
    return m.group(1)


def canonical(capture, columns):
    """A scan's rows over `columns`, sorted, for comparing readers; None for an error."""
    if "error" in capture:
        return None
    idx = [capture["columns"].index(c) for c in columns]
    return sorted(json.dumps([r[i] for i in idx], sort_keys=True, ensure_ascii=False) for r in capture["rows"])


def report(name, data):
    """Prints every snapshot where iceberg-rust's scan fails or disagrees with pyiceberg or DuckDB."""
    for sid, rust in data["scans"].items():
        others = {k: data["cross_check"][k][sid] for k in ("pyiceberg", "duckdb")}
        for reader, other in others.items():
            if "error" in rust or "error" in other:
                print(f"  {name} @{sid}: rust={rust.get('error', 'ok')!s:.120} {reader}={other.get('error', 'ok')!s:.120}")
                continue
            columns = [c for c in rust["columns"] if c in other["columns"]]
            if canonical(rust, columns) != canonical(other, columns):
                print(f"  {name} @{sid}: rust and {reader} disagree over {columns}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--driver", required=True)
    parser.add_argument("--oracle-python", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    if os.path.exists(WAREHOUSE):
        shutil.rmtree(WAREHOUSE)
    os.makedirs(WAREHOUSE)

    expected = {}
    versions = None
    with tempfile.TemporaryDirectory() as tmp:
        for name in SCENARIOS:
            print(f"== {name}", flush=True)
            out = os.path.join(tmp, name + ".json")
            subprocess.run([args.driver, WAREHOUSE_URI, name, out], check=True)
            with open(out, encoding="utf-8") as fh:
                data = json.load(fh)
            checked = os.path.join(tmp, name + ".check.json")
            subprocess.run([args.oracle_python, "-I", os.path.join(HERE, "cross_check.py"),
                            data["metadata_location"], checked], check=True)
            with open(checked, encoding="utf-8") as fh:
                cross = json.load(fh)
            versions = cross.pop("versions")
            data["cross_check"] = cross
            report(name, data)
            expected[name] = data

    out = os.path.abspath(args.out)
    if os.path.exists(out):
        shutil.rmtree(out)
    shutil.copytree(WAREHOUSE, os.path.join(out, "wh"))
    os.makedirs(os.path.join(out, "expected"))
    for name, data in expected.items():
        with open(os.path.join(out, "expected", f"{name}.json"), "w", encoding="utf-8", newline="\n") as fh:
            json.dump(data, fh, indent=1, ensure_ascii=False, sort_keys=True)
            fh.write("\n")
    rustc = subprocess.run(["rustc", "--version"], check=True, capture_output=True, text=True).stdout.strip()
    with open(os.path.join(out, "corpus.json"), "w", encoding="utf-8", newline="\n") as fh:
        json.dump({
            "generator": "test/EngineeredWood.Iceberg.Tests/Interop/iceberg-rust/generate_corpus.py",
            "iceberg_rust_version": locked_version("iceberg"),
            "rustc_version": rustc,
            "cross_check_versions": versions,
            "warehouse_uri": WAREHOUSE_URI,
            "tables": SCENARIOS,
        }, fh, indent=1)
        fh.write("\n")
    print(f"wrote {len(expected)} tables to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
