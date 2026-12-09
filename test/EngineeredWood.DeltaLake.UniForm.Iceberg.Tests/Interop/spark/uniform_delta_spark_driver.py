# Copyright (c) clast-project. All rights reserved.
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""delta-spark with UniForm Iceberg, writing to tables EW writes too (#1131).

pyspark 4.1.2 with io.delta:delta-spark_4.1_2.13:4.3.1 and io.delta:delta-iceberg_2.13:4.3.1, so delta-spark's own
converter writes Iceberg metadata before each of its commits. Spark's Iceberg reader is another process
(iceberg_spark_driver.py): this one holds no Iceberg runtime but the one delta-iceberg shades.

delta-spark converts only a catalog table, so each table is registered as an external table of the session catalog
(CREATE TABLE ... LOCATION). Without Unity Catalog it finds the Iceberg table to convert on top of in the catalog
table's STORAGE properties deltaUniformIceberg.convertedDeltaVersion and .metadataLocation, which only Unity Catalog
sets. `point` sets them through SessionCatalog.alterTable (ALTER TABLE SET TBLPROPERTIES does not reach them), so
delta-spark replays its commits on top of the metadata EW last wrote. It writes the result to a new
metadata/<nnnnn>-<uuid>.metadata.json that nothing records; `write` returns it.

The protocol is test/Shared/InteropDriver.cs's, as iceberg_spark_driver.py speaks it: `<command> <args-file>
[result-file]` once, or `serve` for a persistent session reading `command<TAB>args-file<TAB>result-file` lines.
"""

import glob
import json
import os
import sys
import tempfile
import traceback

# Spark and py4j print to stdout; the serve loop's markers must be the only thing there.
_real_stdout = sys.stdout
sys.stdout = sys.stderr

DELTA = "4.3.1"
PACKAGES = f"io.delta:delta-spark_4.1_2.13:{DELTA},io.delta:delta-iceberg_2.13:{DELTA}"
# The jars PACKAGES resolves to that pyspark does not bundle, as Ivy names them in its jars directory.
LOCAL_JARS = [f"io.delta_delta-spark_4.1_2.13-{DELTA}.jar", f"io.delta_delta-storage-{DELTA}.jar",
              f"io.delta_delta-iceberg_2.13-{DELTA}.jar"]


def _local_jars():
    """The Delta jars on this machine's Ivy cache, or None. On the driver's classpath they need no fetching: with
    spark.jars.packages the local executor fetches each of ~40 jars from the driver's file server, and on Windows that
    fetch can hang for good (NettyRpcEnv$FileDownloadChannel; MEASURED 12-09, as in #1129)."""
    for ivy in (os.environ.get("EW_IVY_JARS_DIR"), os.path.expanduser("~/.ivy2.5.2/jars"), os.path.expanduser("~/.ivy2/jars")):
        if ivy and all(os.path.isfile(os.path.join(ivy, j)) for j in LOCAL_JARS):
            return [os.path.join(ivy, j) for j in LOCAL_JARS]
    return None
DONE_MARKER = "__EW_DONE__"

_session = None
_scratch = None


def _spark():
    global _session, _scratch
    if _session is None:
        from pyspark.sql import SparkSession

        os.environ["PYSPARK_PYTHON"] = sys.executable
        _scratch = tempfile.mkdtemp(prefix="ew_uniform_delta_spark_")
        warehouse = "file:///" + os.path.join(_scratch, "spark-warehouse").replace("\\", "/").lstrip("/")
        builder = SparkSession.builder.master("local[1]").appName("ew-uniform-delta-spark")
        jars = _local_jars()
        if jars:
            builder = builder.config("spark.driver.extraClassPath", os.pathsep.join(jars))
        else:
            builder = builder.config("spark.jars.packages", PACKAGES)
        _session = (
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.warehouse.dir", warehouse)
            .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={_java_option_path(os.path.join(_scratch, 'derby'))}")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.default.parallelism", "1")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        _session.sparkContext.setLogLevel("ERROR")
    return _session


def _uri(path):
    """A local path as the file URI Spark and Iceberg take."""
    path = os.path.abspath(path).replace("\\", "/")
    return "file:///" + path.lstrip("/")


def _local(location):
    from urllib.parse import unquote, urlparse

    path = unquote(urlparse(location).path)
    if os.name == "nt" and len(path) > 2 and path[0] == "/" and path[2] == ":":
        path = path[1:]
    return os.path.normcase(os.path.abspath(path))


def _register(name, location):
    """The table at `location` as external table `name` of the session catalog, once."""
    spark = _spark()
    if not spark.catalog.tableExists(name):
        spark.sql(f"CREATE TABLE {name} USING delta LOCATION '{_uri(location)}'")


def _copy(obj, replacements):
    """A copy of a Scala case class with some fields replaced, through its copy method."""
    spark = _spark()
    jvm, gateway = spark._jvm, spark.sparkContext._gateway
    arity = obj.productArity()
    args = gateway.new_array(jvm.java.lang.Object, arity)
    for i in range(arity):
        field = obj.productElementName(i)
        args[i] = replacements[field] if field in replacements else obj.productElement(i)
    for method in obj.getClass().getMethods():
        if method.getName() == "copy" and len(method.getParameterTypes()) == arity:
            return method.invoke(obj, args)
    raise RuntimeError(f"{obj.getClass().getName()} has no copy method")


def _point(name, version, metadata_location):
    """Makes delta-spark convert `name` on top of the Iceberg metadata at `metadata_location`, converted at Delta
    `version`: the catalog storage properties Unity Catalog would hold."""
    spark = _spark()
    catalog = spark._jsparkSession.sessionState().catalog()
    ident = spark._jvm.org.apache.spark.sql.catalyst.TableIdentifier.apply(name)
    table = catalog.getTableMetadata(ident)
    storage = table.storage()
    props = (storage.properties()
             .updated("deltaUniformIceberg.convertedDeltaVersion", str(version))
             .updated("deltaUniformIceberg.metadataLocation", metadata_location))
    catalog.alterTable(_copy(table, {"storage": _copy(storage, {"properties": props})}))


def _metadata_files(location):
    return {os.path.normcase(f): os.path.getmtime(f)
            for f in glob.glob(os.path.join(location, "metadata", "*.metadata.json"))}


def _run(name, statement):
    spark = _spark()
    if statement == "OPTIMIZE":
        # The SQL form does not parse in every delta-spark session; the API always works.
        spark._jvm.io.delta.tables.DeltaTable.forName(spark._jsparkSession, name).optimize().executeCompaction()
    else:
        spark.sql(statement.replace("{table}", name))


def cmd_write(args):
    """Runs `statements` against the Delta table at `location` (registered as `name`; `{table}` in a statement is its
    name, and the statement OPTIMIZE compacts it), each as delta-spark's own commit, after pointing its conversion at
    the Iceberg metadata EW last wrote (`version`, `metadata_location`) when those are given. Stops at the first
    statement delta-spark refuses. Returns, per statement run, its error (null when it committed) and the metadata file
    delta-spark's conversion wrote for it (null when it wrote none), with that file's delta-version."""
    location = args["location"]
    name = args["name"]
    _register(name, location)
    if args.get("metadata_location"):
        _point(name, args["version"], args["metadata_location"])
    results = []
    for statement in args["statements"]:
        before = _metadata_files(location)
        error = None
        try:
            _run(name, statement)
        except Exception as exc:  # noqa: BLE001 - py4j and pyspark raise unrelated types
            error = (str(exc) or repr(exc)).strip().splitlines()[0][:2000]
        after = _metadata_files(location)
        written = sorted((f for f in after if f not in before or after[f] != before[f]), key=lambda f: after[f])
        metadata = written[-1] if written else None
        delta_version = None
        if metadata is not None:
            with open(metadata, encoding="utf-8") as fh:
                delta_version = json.load(fh).get("properties", {}).get("delta-version")
        results.append({
            "statement": statement,
            "error": error,
            "metadata": _uri(metadata) if metadata else None,
            "delta_version": int(delta_version) if delta_version is not None else None,
        })
        if error is not None:
            break
    return {"results": results}


def _java_option_path(path):
    """`path` as one value inside spark.driver.extraJavaOptions, which Spark splits as a shell would: quoted, so a
    space does not end it, with forward slashes, which the splitting does not eat as escapes."""
    return '"' + path.replace("\\", "/") + '"'


def cmd_forget(args):
    """Drops `name` from the session catalog; the table's files stay. Without a session there is no catalog entry to
    drop, and none is started for it."""
    if _session is None:
        return {}
    spark = _session
    ident = spark._jvm.org.apache.spark.sql.catalyst.TableIdentifier.apply(args["name"])
    spark._jsparkSession.sessionState().catalog().dropTable(ident, True, False)
    return {}


COMMANDS = {"write": cmd_write, "forget": cmd_forget}


def _shutdown():
    global _session
    if _session is not None:
        try:
            _session.stop()
        except Exception:  # noqa: BLE001
            pass
        _session = None


def _emit(out_path, obj):
    payload = json.dumps(obj, ensure_ascii=False, default=str)
    if not out_path:
        _real_stdout.write(payload)
        return
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(payload)
    os.replace(tmp, out_path)


def _run_command(command, args_path):
    try:
        if command not in COMMANDS:
            return {"ok": False, "error": f"unknown command; expected one of {sorted(COMMANDS)}"}
        with open(args_path, "r", encoding="utf-8") as fh:
            args = json.load(fh)
        result = COMMANDS[command](args)
        result.setdefault("ok", True)
        return result
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:4000], "traceback": traceback.format_exc()[-4000:]}


def _serve():
    try:
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            if line == "shutdown":
                break
            parts = line.split("\t")
            if len(parts) != 3:
                _real_stdout.write(f"{DONE_MARKER}<malformed>\n")
                _real_stdout.flush()
                continue
            command, args_path, result_path = parts
            _emit(result_path, _run_command(command, args_path))
            _real_stdout.write(f"{DONE_MARKER}{os.path.basename(result_path)}\n")
            _real_stdout.flush()
    finally:
        _shutdown()


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "serve":
        _serve()
        return 0
    try:
        if len(sys.argv) < 3:
            _emit(None, {"ok": False, "error": "usage: <command> <args-file> [result-file]"})
            return 0
        _emit(sys.argv[3] if len(sys.argv) > 3 else None, _run_command(sys.argv[1], sys.argv[2]))
        return 0
    finally:
        _shutdown()


if __name__ == "__main__":
    sys.exit(main())
