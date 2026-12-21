// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.InteropServices;
using System.Text.Json;

using EngineeredWood.Tests.Interop;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// <para>The Spark tier of the Iceberg suite (#953 item 6), through <c>Interop/iceberg_spark_driver.py</c>: Spark 4.1
/// with <c>iceberg-spark-runtime-4.1_2.13:1.12.0</c>, the reference implementation and the only engine that writes
/// all of v3. EW and Spark commit to the same tables in Hadoop catalogs, a layout both read and write.</para>
///
/// <para><b>Cost.</b> A SparkSession takes 15-35 seconds to start, so the driver runs in serve mode (one session for
/// the whole run), and its commands are whole steps of a scenario. This tier runs nightly
/// (<c>interop-nightly.yml</c>), not per commit.</para>
///
/// <para><b>Setup.</b> A JDK 17+ (<c>JAVA_HOME</c>) and <c>pip install pyspark==4.1.2 pyarrow==24.0.0</c> (pyarrow for
/// <see cref="ScanPath"/>, which hands rows over through <c>DataFrame.toArrow</c>), plus <c>tzdata</c> on Windows, which
/// has no zone database for pyarrow to turn a timestamp inside a struct into a Python value with (MEASURED: without it
/// pyarrow 24 reports "duplicate field names are present"). The Iceberg runtime
/// comes from Maven through Ivy unless <c>EW_ICEBERG_SPARK_JAR</c> names a local jar. On Windows, <c>HADOOP_HOME</c>
/// must hold <c>bin\winutils.exe</c> and <c>hadoop.dll</c>. <c>EW_ICEBERG_SPARK_PYTHON</c> names an interpreter to
/// use instead of the one on PATH. Without these the tests skip, unless
/// <c>EW_REQUIRE_ICEBERG_SPARK_INTEROP=1</c>.</para>
/// </summary>
internal static class IcebergSpark
{
    /// <summary>The versions these tests were established against. Recorded, not enforced.</summary>
    public const string ValidatedAgainstVersion = "pyspark 4.1.2 / iceberg-spark-runtime-4.1_2.13 1.12.0";

    private const string InterpreterOverrideEnvVar = "EW_ICEBERG_SPARK_PYTHON";

    private static readonly InteropDriver Driver = new(
        scriptName: "iceberg_spark_driver.py",
        // The runtime jar is built for one Spark minor; another one fails deep inside the first command.
        probeExpression: "import json, sys, pyspark, pyarrow; "
            + "assert sys.platform != 'win32' or __import__('importlib.util').util.find_spec('tzdata'), 'tzdata (Windows)'; "
            + "assert pyspark.__version__.startswith('4.1.'), 'pyspark 4.1.x (iceberg-spark-runtime-4.1)'; "
            + "print(json.dumps({'v': pyspark.__version__}))",
        requireEnvVar: "EW_REQUIRE_ICEBERG_SPARK_INTEROP",
        // A cold start pays JVM boot plus, without EW_ICEBERG_SPARK_JAR, Ivy resolution of the runtime jar.
        timeoutMs: 600_000,
        environment: BuildEnvironment,
        preflight: Preflight,
        persistent: true,
        interpreterOverrideEnvVar: InterpreterOverrideEnvVar);

    public static void Require() => Driver.Require();

    /// <summary>Builds <paramref name="scenario"/>'s target and stage tables in a Hadoop catalog over
    /// <paramref name="warehouse"/>, and returns what Spark reads of each.</summary>
    public static JsonElement Create(string warehouse, string scenario) =>
        Driver.Invoke("create", new { warehouse, scenario });

    /// <summary>Builds <paramref name="table"/> as <paramref name="scenario"/> builds its target, by the same
    /// statements, and returns what Spark reads of it: a twin of the target.</summary>
    public static JsonElement Build(string warehouse, string scenario, string table) =>
        Driver.Invoke("build", new { warehouse, scenario, table });

    /// <summary>Each live data file of <paramref name="table"/> (<c>files</c>: path, sort_order_id, record count,
    /// spec), and its rows with <paramref name="columns"/>, <c>_file</c> and <c>_pos</c>, by file and position
    /// (<c>rows</c>).</summary>
    public static JsonElement FilesInOrder(string warehouse, string table, IReadOnlyList<string> columns) =>
        Driver.Invoke("files_in_order", new { warehouse, table, columns });

    /// <summary>Spark's own compaction of <paramref name="table"/> (<c>CALL system.rewrite_data_files</c>) with
    /// <paramref name="strategy"/>, <paramref name="options"/> and, when given, <paramref name="sortOrder"/> (such as
    /// <c>zorder(a, b)</c>): its counts under <c>result</c>, and
    /// <see cref="FilesInOrder"/> afterwards.</summary>
    public static JsonElement RewriteDataFiles(
        string warehouse, string table, string strategy, IReadOnlyDictionary<string, string> options,
        IReadOnlyList<string> columns, string? sortOrder = null) =>
        Driver.Invoke("rewrite_data_files", new { warehouse, table, strategy, options, columns, sort_order = sortOrder });

    /// <summary>Partition statistics (#1170): runs <paramref name="statements"/> against <paramref name="table"/>
    /// (<c>{t}</c> stands for its name), then, when <paramref name="compute"/>, Spark's
    /// <c>CALL system.compute_partition_stats</c>. Returns main's <c>snapshot_id</c>, the registered <c>files</c>, and
    /// under <c>reads</c> the rows of each snapshot in <paramref name="read"/> as Iceberg's
    /// <c>PartitionStatisticsScan</c> reads them (<c>_partition_stats_rows</c> in the driver).</summary>
    public static JsonElement PartitionStats(
        string warehouse, string table, IReadOnlyList<string> statements, bool compute, IEnumerable<long> read) =>
        Driver.Invoke("partition_stats", new { warehouse, table, statements, compute, read = read.ToArray() });

    /// <summary>Table statistics (#1239): runs <paramref name="statements"/> against <paramref name="table"/>
    /// (<c>{t}</c> stands for its name), then, when <paramref name="compute"/>, Spark's
    /// <c>CALL system.compute_table_stats</c> (of <paramref name="columns"/> when given). Returns main's
    /// <c>snapshot_id</c> and the registered statistics <c>files</c> as Java reads them: each one's metadata
    /// <c>entries</c>, and its Puffin <c>blobs</c> with their codec, sketch estimate and re-serialized sketch (hex)
    /// (<c>_statistics_files</c> in the driver).</summary>
    public static JsonElement TableStats(
        string warehouse, string table, IReadOnlyList<string> statements, bool compute, IReadOnlyList<string>? columns = null) =>
        Driver.Invoke("table_stats", new { warehouse, table, statements, compute, columns });

    /// <summary>Variant writes (#1252): runs <paramref name="statements"/> against <paramref name="table"/>
    /// (<c>{t}</c> stands for its name), then returns, for each of <paramref name="filters"/>, the data files Iceberg
    /// Java's <c>InclusiveMetricsEvaluator</c> keeps for an <c>extract</c> predicate on <paramref name="column"/> and the rows
    /// <c>variant_get</c> matches (<c>plans</c>); every row as Spark reads it, id and JSON (<c>rows</c>); and the
    /// table's data files (<c>files</c>).</summary>
    public static JsonElement VariantPlan(
        string warehouse, string table, string column, IReadOnlyList<string> statements,
        IReadOnlyList<(string Path, string Type, string Op, object Value)> filters) =>
        Driver.Invoke("variant_plan", new
        {
            warehouse, table, column, statements,
            filters = filters.Select(f => new { path = f.Path, type = f.Type, op = f.Op, value = f.Value }).ToList(),
        });

    /// <summary>What Spark reads of the target table now.</summary>
    public static JsonElement Describe(string warehouse, string scenario) =>
        Driver.Invoke("describe", new { warehouse, scenario });

    /// <summary>What Spark reads of the target table now, pruning by <paramref name="predicates"/> instead of the
    /// scenario's own.</summary>
    public static JsonElement Describe(string warehouse, string scenario, IReadOnlyList<string> predicates) =>
        Driver.Invoke("describe", new { warehouse, scenario, predicates });

    /// <summary>Spark commits the scenario's next change to the target, then rewrites its manifests; returns what it
    /// reads after each.</summary>
    public static JsonElement CommitOnTop(string warehouse, string scenario) =>
        Driver.Invoke("commit_on_top", new { warehouse, scenario });

    /// <summary>Spark's turn in an alternation (#1066): it commits each of <paramref name="ops"/> to
    /// <paramref name="table"/> in order (see <c>cmd_steps</c> in the driver), and returns what it then reads, with the
    /// lineage columns when <paramref name="lineage"/>.</summary>
    public static JsonElement Steps(string warehouse, string table, bool lineage, IReadOnlyList<object> ops) =>
        Driver.Invoke("steps", new { warehouse, table, lineage, ops });

    /// <summary>A batch of Spark's steps in the DML fuzz test (#1109; <c>cmd_dml_fuzz</c> in the driver): runs
    /// <paramref name="setup"/>, reads each snapshot in <paramref name="reads"/>, then runs each step's statements and
    /// reads the snapshot it committed. A step that throws ends the batch, and the result names it.</summary>
    public static JsonElement DmlFuzz(
        string warehouse, string table, bool lineage, IReadOnlyList<string> setup, IReadOnlyList<long> reads,
        IReadOnlyList<IReadOnlyList<string>> steps) =>
        Driver.Invoke("dml_fuzz", new { warehouse, table, lineage, setup, reads, steps });

    /// <summary>What Spark reads of <paramref name="table"/> now, with the lineage columns when
    /// <paramref name="lineage"/>.</summary>
    public static JsonElement Read(string warehouse, string table, bool lineage) =>
        Driver.Invoke("read", new { warehouse, table, lineage });

    /// <summary>What Spark reads of <paramref name="table"/> at each snapshot (<c>VERSION AS OF</c>), or the error it
    /// raises, keyed by snapshot id under <c>reads</c>; and the table's <c>history</c>.</summary>
    public static JsonElement TimeTravel(string warehouse, string table, IEnumerable<long> snapshotIds) =>
        Driver.Invoke("time_travel", new { warehouse, table, snapshot_ids = snapshotIds.ToArray() });

    /// <summary>Creates a table (id long, name string) through the REST catalog at <paramref name="uri"/> if needed, with
    /// <paramref name="properties"/> when given, and inserts a row per id, authenticating with
    /// <paramref name="credential"/> (OAuth2 client credentials) when given.</summary>
    public static void RestWrite(
        Uri uri, string ns, string name, IEnumerable<long> ids, string? credential = null,
        IReadOnlyDictionary<string, string>? properties = null) =>
        Driver.Invoke("rest_write", new { uri = uri.AbsoluteUri, @namespace = ns, name, ids = ids.ToArray(), credential, properties });

    /// <summary>
    /// Every row of a table read by path (<c>spark.read.format("iceberg").load(&lt;table&gt;)</c>), as a table no
    /// catalog holds is read: through HadoopTables, which takes the current metadata file from
    /// <c>version-hint.text</c>. <paramref name="metadataLocation"/> (<c>&lt;table&gt;/metadata/vN.metadata.json</c>)
    /// names the file the caller expects that to be, and the driver fails if the hint leads elsewhere. With
    /// <paramref name="where"/>, a Spark SQL predicate, only the rows it keeps. With <paramref name="snapshotId"/>, the
    /// rows of that snapshot, with its schema (Spark's <c>versionAsOf</c> read option). Rows come in the shape of the
    /// other readers' scans (<see cref="ScanRows"/>).
    /// </summary>
    public static JsonElement ScanPath(
        string metadataLocation, string? where = null, long? snapshotId = null, bool rowLineage = false) =>
        Driver.Invoke("scan_path", new
        {
            metadata_location = metadataLocation, where, snapshot_id = snapshotId, row_lineage = rowLineage,
        });

    /// <summary>Every row of the table <paramref name="metadataLocation"/> (a metadata file) describes, read from that file
    /// whatever <c>version-hint.text</c> says (Iceberg's StaticTableOperations), in the shape of <see cref="ScanPath"/>.
    /// For a metadata file nothing records, as delta-spark's UniForm converter writes.</summary>
    public static JsonElement ScanMetadataFile(string metadataLocation, bool rowLineage = false) =>
        Driver.Invoke("scan_path", new { metadata_location = metadataLocation, row_lineage = rowLineage, @static = true });

    /// <summary>Every row of a table, read through the REST catalog at <paramref name="uri"/>.</summary>
    public static JsonElement RestScan(Uri uri, string ns, string name, string? credential = null) =>
        Driver.Invoke("rest_scan", new { uri = uri.AbsoluteUri, @namespace = ns, name, credential });

    /// <summary>The same prerequisites as the Delta suite's Spark tier, checked before a session fails deep inside
    /// the JVM with an error that does not name them.</summary>
    internal static string? Preflight()
    {
        string? javaHome = System.Environment.GetEnvironmentVariable("JAVA_HOME");
        bool javaOnPath = (System.Environment.GetEnvironmentVariable("PATH") ?? "")
            .Split(Path.PathSeparator)
            .Any(dir => !string.IsNullOrWhiteSpace(dir) && JavaExistsIn(dir));
        if (string.IsNullOrEmpty(javaHome) && !javaOnPath)
            return "no JDK found (set JAVA_HOME, or put java on PATH); Spark 4.1 needs Java 17+";
        if (!string.IsNullOrEmpty(javaHome) && !JavaExistsIn(Path.Combine(javaHome, "bin")))
            return $"JAVA_HOME is set to '{javaHome}' but no java executable is under its bin directory";

        if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
        {
            string? hadoopHome = System.Environment.GetEnvironmentVariable("HADOOP_HOME");
            if (string.IsNullOrEmpty(hadoopHome))
                return "HADOOP_HOME is not set; Spark on Windows needs winutils.exe + hadoop.dll";
            // Both: without hadoop.dll, Spark fails later with UnsatisfiedLinkError (NativeIO$Windows.access0).
            foreach (string file in new[] { "winutils.exe", "hadoop.dll" })
            {
                if (!File.Exists(Path.Combine(hadoopHome, "bin", file)))
                    return $"HADOOP_HOME is set to '{hadoopHome}' but bin\\{file} is missing";
            }
        }

        // On Windows the jar must be a file:///C:/... URI (spark.jars reads a bare C:\ path as scheme "C"), so check
        // the file a file URI names.
        if (System.Environment.GetEnvironmentVariable("EW_ICEBERG_SPARK_JAR") is { Length: > 0 } jar
            && !File.Exists(Uri.TryCreate(jar, UriKind.Absolute, out var uri) && uri.IsFile ? uri.LocalPath : jar))
            return $"EW_ICEBERG_SPARK_JAR is set to '{jar}', which does not exist";

        return null;
    }

    private static bool JavaExistsIn(string dir) =>
        File.Exists(Path.Combine(dir, "java.exe")) || File.Exists(Path.Combine(dir, "java"));

    internal static IReadOnlyDictionary<string, string> BuildEnvironment()
    {
        // PYSPARK_PYTHON is not set here: the driver sets it to its own interpreter, whichever one the probe chose.
        var env = new Dictionary<string, string>();

        // hadoop.dll must be on PATH, not only under HADOOP_HOME, or the first directory listing throws
        // UnsatisfiedLinkError (NativeIO$Windows.access0).
        if (System.Environment.GetEnvironmentVariable("HADOOP_HOME") is { Length: > 0 } hadoopHome)
            env["PATH"] = Path.Combine(hadoopHome, "bin") + Path.PathSeparator + System.Environment.GetEnvironmentVariable("PATH");

        return env;
    }
}
