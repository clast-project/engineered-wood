#!/usr/bin/env python3
# Copyright (c) clast-project. All rights reserved.
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
"""DuckDB iceberg_scan driver for the EngineeredWood Iceberg suite.

Invoked as:  python duckdb_iceberg_driver.py <command> <json-args-file> <json-result-file>

The contract of every interop driver (test/Shared/InteropDriver.cs): arguments arrive in a file, one
JSON object goes back in a file, and a failure is reported as {"ok": false, "error": "..."} with exit
code 0, so the C# side asserts on a message rather than on a process crash.

DuckDB is a READER oracle here (doc/iceberg-v3-plan.md, #953 item 6): iceberg_scan reads v3 deletion
vectors, row lineage, nanosecond timestamps and initial defaults straight from a metadata file, with no
catalog. Its writes need a REST catalog: rest_write and rest_scan attach the REST tier's fixture. Commands
stay dumb; all judgement lives in the C# assertions.
"""
import json
import sys
import traceback


def _connect():
    import duckdb

    con = duckdb.connect()
    # No progress bar: DuckDB draws it on stdout, where it only clutters what a failure reports. A SET, since
    # DuckDB 2.0 refuses this option in connect(config=...).
    con.execute("SET enable_progress_bar=false")
    # INSTALL is a no-op once the extension is in DuckDB's extension directory.
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    return con


def _quote(text):
    return "'" + text.replace("'", "''") + "'"


def _rows(table, variants=()):
    """A pyarrow table as the iceberg-go driver reports one: columns with their types, then rows of
    JSON-native values. Timestamps and dates are integers in the column's own unit, so nanoseconds
    survive the trip. The columns named in `variants` hold a variant's JSON text."""
    import pyarrow as pa

    columns = []
    arrays = []
    for field, column in zip(table.schema, table.columns):
        columns.append({"name": field.name, "type": "variant" if field.name in variants else str(field.type)})
        if pa.types.is_timestamp(field.type) or pa.types.is_date32(field.type):
            column = column.cast(pa.int64() if pa.types.is_timestamp(field.type) else pa.int32())
        arrays.append(column.to_pylist())
    return {"columns": columns, "rows": [list(row) for row in zip(*arrays)]}


def cmd_scan(args):
    """Every row of the table whose metadata file is `metadata_location` (a file: URI), as of its
    current snapshot. With `row_lineage`, the v3 metadata columns _row_id and
    _last_updated_sequence_number come last, as they do in the iceberg-go driver's scan. With `where`, a SQL
    predicate, only the rows it keeps (DuckDB prunes by it). A top-level variant column comes as its JSON text."""
    con = _connect()
    source = f"iceberg_scan({_quote(args['metadata_location'])})"
    lineage = ", _row_id, _last_updated_sequence_number" if args.get("row_lineage") else ""
    where = f" WHERE {args['where']}" if args.get("where") else ""
    scan = con.sql(f"SELECT *{lineage} FROM {source}{where}")
    variants = [name for name, kind in zip(scan.columns, scan.types) if str(kind) == "VARIANT"]
    if variants:
        # Cast above the filter, which reads the variant itself.
        casts = ", ".join(f"{_ident(name)}::JSON::VARCHAR AS {_ident(name)}" for name in variants)
        scan = con.sql(f"SELECT * REPLACE ({casts}) FROM (SELECT *{lineage} FROM {source}{where})")
    return _rows(scan.to_arrow_table(), variants)


def _attach(con, uri):
    """The REST catalog at `uri` as `cat` (the REST tier's fixture, which checks no credentials)."""
    con.execute(f"ATTACH '' AS cat (TYPE iceberg, ENDPOINT {_quote(uri.rstrip('/'))}, AUTHORIZATION_TYPE 'none')")


def _ident(name):
    return '"' + name.replace('"', '""') + '"'


def cmd_rest_write(args):
    """Through the REST catalog at `uri`: create schema `namespace` and table `name` (id BIGINT NOT NULL, name
    VARCHAR) if they do not exist, then insert a row per `ids` (name "duck<id>")."""
    con = _connect()
    _attach(con, args["uri"])
    table = f"cat.{_ident(args['namespace'])}.{_ident(args['name'])}"
    con.execute(f"CREATE SCHEMA IF NOT EXISTS cat.{_ident(args['namespace'])}")
    con.execute(f"CREATE TABLE IF NOT EXISTS {table} (id BIGINT NOT NULL, name VARCHAR)")
    values = ", ".join(f"({int(i)}, {_quote('duck' + str(int(i)))})" for i in args["ids"])
    con.execute(f"INSERT INTO {table} VALUES {values}")
    return {}


def cmd_rest_scan(args):
    """Every row of table `namespace`.`name`, read through the REST catalog at `uri`."""
    con = _connect()
    _attach(con, args["uri"])
    return _rows(con.sql(f"SELECT * FROM cat.{_ident(args['namespace'])}.{_ident(args['name'])}").to_arrow_table())


def cmd_version(args):
    import duckdb

    con = _connect()
    ext = con.execute(
        "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'iceberg'").fetchone()
    return {"v": duckdb.__version__, "iceberg_extension": ext[0] if ext else None}


COMMANDS = {
    "rest_scan": cmd_rest_scan,
    "rest_write": cmd_rest_write,
    "scan": cmd_scan,
    "version": cmd_version,
}


def _emit(out_path, obj):
    with open(out_path, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(obj, ensure_ascii=False, default=str))


def main():
    out_path = sys.argv[3]
    if sys.argv[1] not in COMMANDS:
        _emit(out_path, {"ok": False, "error": f"unknown command; expected one of {sorted(COMMANDS)}"})
        return 0
    with open(sys.argv[2], "r", encoding="utf-8") as fh:
        args = json.load(fh)

    try:
        result = COMMANDS[sys.argv[1]](args)
        result["ok"] = True
        _emit(out_path, result)
    except Exception as exc:  # noqa: BLE001 - reported, not raised: see the module docstring
        _emit(out_path, {"ok": False, "error": f"{type(exc).__name__}: {exc}",
                         "traceback": traceback.format_exc()})
    return 0


if __name__ == "__main__":
    sys.exit(main())
