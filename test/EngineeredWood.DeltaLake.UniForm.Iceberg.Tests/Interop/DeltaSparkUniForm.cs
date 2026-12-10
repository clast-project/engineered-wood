// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.Interop;

using System.Text.Json;
using EngineeredWood.Iceberg.Tests.Interop;
using EngineeredWood.Tests.Interop;

/// <summary>
/// <para>delta-spark 4.3.1 with its own UniForm converter (<c>io.delta:delta-iceberg_2.13:4.3.1</c>) on pyspark 4.1.2,
/// through <c>Interop/spark/uniform_delta_spark_driver.py</c>, writing to tables EW writes too (#1131). It runs beside
/// the Spark Iceberg reader (<see cref="IcebergSpark"/>), in a session of its own: delta-iceberg shades its own Iceberg.</para>
///
/// <para>delta-spark converts only a catalog table, and finds the Iceberg metadata to convert on top of in catalog
/// storage properties only Unity Catalog sets; the driver registers each table and sets them to EW's last metadata
/// before each write (<c>SessionCatalog.alterTable</c>). It writes its conversion to a metadata file nothing records,
/// which <see cref="Write"/> returns.</para>
///
/// <para><b>Setup.</b> The Spark Iceberg reader's (<see cref="IcebergSpark"/>): the same interpreter
/// (<c>EW_ICEBERG_SPARK_PYTHON</c>, pyspark 4.1.2), JDK and <c>HADOOP_HOME</c>, and the same gate,
/// <c>EW_REQUIRE_ICEBERG_SPARK_INTEROP</c>. The Delta jars come from Maven through Ivy. Nightly only
/// (<c>iceberg-interop-nightly.yml</c>).</para>
/// </summary>
internal static class DeltaSparkUniForm
{
    /// <summary>The versions these tests were established against. Recorded, not enforced.</summary>
    public const string ValidatedAgainstVersion = "pyspark 4.1.2 / delta-spark 4.3.1 / delta-iceberg 4.3.1";

    private static readonly InteropDriver Driver = new(
        scriptName: "uniform_delta_spark_driver.py",
        // delta-spark_4.1 4.3.1 is built for Spark 4.1.
        probeExpression: "import json, pyspark; "
            + "assert pyspark.__version__.startswith('4.1.'), 'pyspark 4.1.x (delta-spark_4.1 4.3.1)'; "
            + "print(json.dumps({'v': pyspark.__version__}))",
        requireEnvVar: "EW_REQUIRE_ICEBERG_SPARK_INTEROP",
        timeoutMs: 600_000,
        environment: IcebergSpark.BuildEnvironment,
        preflight: IcebergSpark.Preflight,
        persistent: true,
        interpreterOverrideEnvVar: "EW_ICEBERG_SPARK_PYTHON");

    public static void Require() => Driver.Require();

    /// <summary>
    /// delta-spark runs <paramref name="statements"/> against the Delta table at <paramref name="location"/> (a local
    /// directory), registered as <paramref name="name"/> (<c>{table}</c> in a statement), each as its own commit, after
    /// pointing its conversion at the Iceberg metadata EW last wrote, when <paramref name="metadataLocation"/> is given.
    /// The statement <c>OPTIMIZE</c> compacts the table. It stops at the first statement it refuses.
    /// </summary>
    public static IReadOnlyList<Step> Write(
        string location, string name, IReadOnlyList<string> statements, long? version = null, string? metadataLocation = null)
    {
        var result = Driver.Invoke("write", new
        {
            location, name, statements, version, metadata_location = metadataLocation,
        });
        return result.GetProperty("results").EnumerateArray().Select(r => new Step(
            r.GetProperty("statement").GetString()!,
            r.GetProperty("error").ValueKind == JsonValueKind.Null ? null : r.GetProperty("error").GetString(),
            r.GetProperty("metadata").ValueKind == JsonValueKind.Null ? null : r.GetProperty("metadata").GetString(),
            r.GetProperty("delta_version").ValueKind == JsonValueKind.Null ? null : r.GetProperty("delta_version").GetInt64()))
            .ToList();
    }

    /// <summary>Drops <paramref name="name"/> from delta-spark's session catalog (the table's files stay).</summary>
    public static void Forget(string name) => Driver.Invoke("forget", new { name });

    /// <summary>One statement delta-spark ran: its error (null when it committed), and the metadata file its
    /// conversion wrote with that file's <c>delta-version</c> (null when it wrote none).</summary>
    public sealed record Step(string Statement, string? Error, string? Metadata, long? DeltaVersion);
}
