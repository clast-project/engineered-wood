# Copyright (c) clast-project. All rights reserved.
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Second readers for the iceberg-rust corpus: pyiceberg and DuckDB's iceberg_scan.

iceberg-rust is a weak reader oracle (#954), so generate_corpus.py runs this beside it and keeps what these
two read under `cross_check` in expected/<table>.json. A snapshot iceberg-rust cannot read, or reads
differently from both of them, is then checked against them instead (KnownRustReaderBugs in the tests).

    python cross_check.py <metadata-location> <out.json>

Needs pyiceberg newer than 0.12.0 (0.12.0 reads an Avro file without an `avro.codec` header as gzip and
refuses it, and iceberg-rust writes none: apache/iceberg-python#4295, fixed on main) and DuckDB 2.0 or newer.
Values are written in the driver's form: Iceberg physical values, a decimal as its unscaled integer in a
string, a float's NaN and infinities as strings, a uuid as text, fixed and binary as base64.
pyiceberg cannot select the lineage columns, so its rows hold the table's columns only.
"""

import base64
import decimal
import json
import math
import sys
import uuid

FILE_IO = "pyiceberg.io.fsspec.FsspecFileIO"


def encode_column(array, itype):
    """A pyarrow array as a list of the driver's JSON values, typed by the Iceberg type `itype`."""
    import pyarrow as pa
    from pyiceberg import types as T

    if isinstance(array, pa.ChunkedArray):
        array = array.combine_chunks()
    if isinstance(array, pa.ExtensionArray):
        array = array.storage
    if pa.types.is_dictionary(array.type):
        array = array.dictionary_decode()
    if isinstance(itype, T.StructType):
        children = {f.name: encode_column(array.field(f.name), f.field_type)
                    for f in itype.fields if array.type.get_field_index(f.name) >= 0}
        valid = array.is_valid().to_pylist()
        return [{name: values[i] for name, values in children.items()} if valid[i] else None
                for i in range(len(array))]
    if pa.types.is_timestamp(array.type) or pa.types.is_time(array.type):
        return array.cast(pa.int64()).to_pylist()
    if pa.types.is_date32(array.type):
        return array.cast(pa.int32()).to_pylist()
    return [None if v is None else encode_value(v, itype) for v in array.to_pylist()]


def encode_value(v, itype):
    from pyiceberg import types as T

    if isinstance(itype, T.DecimalType):
        # Exactly: the default context's 28 digits would round a decimal(38, s).
        return str(int(v.scaleb(itype.scale, context=decimal.Context(prec=80))))
    if isinstance(itype, (T.FloatType, T.DoubleType)):
        if math.isnan(v):
            return "NaN"
        if math.isinf(v):
            return "Infinity" if v > 0 else "-Infinity"
        return v
    if isinstance(itype, T.UUIDType):
        if isinstance(v, (bytes, bytearray)):
            return str(uuid.UUID(bytes=bytes(v)))
        return str(uuid.UUID(str(v)))
    if isinstance(itype, (T.FixedType, T.BinaryType)):
        return base64.b64encode(bytes(v)).decode("ascii")
    return v


def rows(table, iceberg_schema, columns):
    """The arrow table's `columns` as rows; the lineage columns are longs."""
    from pyiceberg import types as T

    encoded = []
    for name in columns:
        field = iceberg_schema.find_field(name) if name in iceberg_schema.column_names else None
        encoded.append(encode_column(table.column(name), field.field_type if field else T.LongType()))
    return {"columns": columns, "rows": [list(r) for r in zip(*encoded)]}


def pyiceberg_version(pyiceberg):
    """pyiceberg's version, with the commit when it was installed from git (main still says 0.12.0)."""
    import importlib.metadata

    try:
        url = json.loads(importlib.metadata.distribution("pyiceberg").read_text("direct_url.json") or "{}")
    except Exception:
        url = {}
    commit = url.get("vcs_info", {}).get("commit_id")
    return f"{pyiceberg.__version__} (git {commit[:12]})" if commit else pyiceberg.__version__


def capture(fn):
    try:
        return fn()
    except Exception as e:  # what the reader refuses is the capture
        return {"error": f"{type(e).__name__}: {e}"}


def main():
    location, out = sys.argv[1], sys.argv[2]
    import duckdb
    import pyiceberg
    from pyiceberg.table import StaticTable

    table = StaticTable.from_metadata(location, properties={"py-io-impl": FILE_IO})
    md = table.metadata
    con = duckdb.connect()
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    quoted = "'" + location.replace("'", "''") + "'"

    result = {"versions": {"pyiceberg": pyiceberg_version(pyiceberg), "duckdb": duckdb.__version__},
              "pyiceberg": {}, "duckdb": {}}
    for snapshot in md.snapshots:
        sid = snapshot.snapshot_id
        schema = md.schema_by_id(snapshot.schema_id)
        names = [f.name for f in schema.fields]
        lineage = ["_row_id", "_last_updated_sequence_number"] if md.format_version >= 3 else []

        result["pyiceberg"][str(sid)] = capture(
            lambda: rows(table.scan(snapshot_id=sid).to_arrow(), schema, names))
        select = ", ".join('"' + n + '"' for n in names + lineage)
        result["duckdb"][str(sid)] = capture(lambda: rows(
            con.sql(f"SELECT {select} FROM iceberg_scan({quoted}, snapshot_from_id => {sid})").to_arrow_table(),
            schema, names + lineage))

    with open(out, "w", encoding="utf-8") as fh:
        json.dump(result, fh, ensure_ascii=False)


if __name__ == "__main__":
    main()
