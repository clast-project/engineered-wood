// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.Interop;

using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Iceberg.Tests.Interop;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;

/// <summary>
/// <para>#1131: EW and delta-spark 4.3.1 take turns writing one UniForm table (<see cref="DeltaSparkUniForm"/>), each
/// converting it to Iceberg its own way, and Spark's Iceberg reader (<see cref="IcebergSpark"/>) reads every conversion:
/// EW's (through <c>version-hint.text</c>) and delta-spark's (the metadata file it wrote, which nothing records). Each
/// read must equal EW's read of the Delta table at the version the conversion records.</para>
///
/// <para>delta-spark converts on top of EW's metadata (the driver points it there), and EW catches up on delta-spark's
/// commits by replaying them, which <see cref="IcebergConversionOptions.OnConverted"/> reports. IcebergCompatV1 and V2
/// only: delta-spark 4.3.1 does not enforce V3, and 4.4, which does, needs Spark 4.2, for which there is no Iceberg
/// Spark runtime to read with. Nightly (<c>iceberg-interop-nightly.yml</c>).</para>
///
/// <para>The converter is given the table's location as Hadoop spells it (<c>file:/C:/x</c>), so its manifests name
/// each file as delta-spark does: Iceberg removes a file by its path's text, and with EW's default spelling
/// (<c>file:///C:/x</c>) delta-spark's DELETE on top of EW's metadata removed nothing, leaving the rewritten file
/// listed twice (MEASURED 12-09: 8 rows read for 6). <c>doc/known-issues.md</c> has it.</para>
/// </summary>
public sealed class UniFormDeltaSparkInteropTests : IDisposable
{
    private static readonly TimestampType Utc = new(TimeUnit.Microsecond, "UTC");

    private static readonly Apache.Arrow.Schema Schema = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, true))
        .Field(new Field("name", StringType.Default, true))
        .Field(new Field("score", DoubleType.Default, true))
        .Field(new Field("ts", Utc, true))
        .Field(new Field("part", StringType.Default, true))
        .Build();

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"uniform-delta-spark-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly string _location;
    private readonly string _name = "t_" + Guid.NewGuid().ToString("N").Substring(0, 12);

    // Whether delta-spark's session catalog holds the table: a skipped test never starts delta-spark, and must not
    // start it to drop a table it never registered.
    private bool _registered;
    private readonly List<IcebergConversionResult> _conversions = [];
    private readonly List<PostCommitMaintenanceFailure> _failures = [];

    public UniFormDeltaSparkInteropTests()
    {
        Directory.CreateDirectory(_root);
        _fs = new LocalTableFileSystem(_root);
        _resolver = new StorageResolver().Register(_fs);
        _location = _fs.Location.ToString();
    }

    public void Dispose()
    {
        if (_registered)
        {
            try { DeltaSparkUniForm.Forget(_name); } catch (Exception) { }
        }
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    [SkippableTheory]
    [InlineData(Delta.IcebergCompat.EnableV1Key)]
    [InlineData(Delta.IcebergCompat.EnableV2Key)]
    public async Task EwAndDeltaSpark_TakeTurns_AndSparkReadsEveryConversion(string compat)
    {
        IcebergSpark.Require();
        DeltaSparkUniForm.Require();

        await using var table = await DeltaTable.CreateAsync(_fs, Schema, new DeltaTableOptions
        {
            UniversalFormatConverters =
            [
                new IcebergUniversalFormatConverter(_resolver, HadoopLocation(_root), new IcebergConversionOptions { OnConverted = _conversions.Add }),
            ],
            OnPostCommitMaintenanceFailure = _failures.Add,
            CheckpointInterval = 0,
        }, partitionColumns: ["part"], configuration: new Dictionary<string, string>
        {
            [compat] = "true",
            [Delta.UniversalFormat.EnabledFormatsKey] = "iceberg",
        });

        // EW: two appends, each converted.
        await table.WriteAsync([Rows(1, 2, 3, 4)]);
        await table.WriteAsync([Rows(5, 6)]);
        await AssertSparkReadsEwsAsync(table);

        // delta-spark, on top of EW's metadata: an append, a copy-on-write DELETE and UPDATE, each converted by its own
        // converter before it commits.
        await DeltaSparkWritesAsync(table,
            "INSERT INTO {table} VALUES (7, 'seven', 7.5, TIMESTAMP '2026-01-07 00:00:00.000007+00:00', 'b')",
            "DELETE FROM {table} WHERE id = 2",
            "UPDATE {table} SET score = score * 10 WHERE id = 3");

        // EW again: its converter replays delta-spark's three commits and its own append.
        long before = await EwsConvertedVersionAsync();
        await table.RefreshAsync();
        await table.WriteAsync([Rows(8, 9)]);
        await AssertSparkReadsEwsAsync(table);
        var catchUp = _conversions[^1];
        Assert.Equal(IcebergConversionMode.Incremental, catchUp.Mode);
        Assert.Equal(before, catchUp.FromVersion);
        Assert.Equal(table.CurrentSnapshot.Version, catchUp.ToVersion);
        Assert.Equal(4, catchUp.SnapshotsAdded);

        // delta-spark: OPTIMIZE (a replace) and a MERGE; EW: a copy-on-write delete, catching up on both.
        await DeltaSparkWritesAsync(table,
            "OPTIMIZE",
            "MERGE INTO {table} t USING (SELECT * FROM VALUES (4L, 'four'), (10L, 'ten') AS s(id, name)) s ON t.id = s.id "
            + "WHEN MATCHED THEN UPDATE SET name = s.name "
            + "WHEN NOT MATCHED THEN INSERT (id, name, score, ts, part) VALUES (s.id, s.name, NULL, NULL, 'c')");
        await table.RefreshAsync();
        await table.DeleteAsync(b => IdIn(b, 1, 8));
        await AssertSparkReadsEwsAsync(table);
        Assert.Equal(IcebergConversionMode.Incremental, _conversions[^1].Mode);

        Assert.Empty(_failures.Select(f => f.Exception.ToString()));
    }

    /// <summary>
    /// #1147: a property Delta stops giving leaves Iceberg, whichever converter sees it go. delta-spark unsets a copied
    /// <c>delta.universalformat.config.iceberg.</c> property and the log retention that set
    /// <c>history.expire.max-snapshot-age-ms</c>, converting on top of EW's metadata; EW then unsets another copied
    /// property, replaying delta-spark's commit. Both Iceberg tables lose what Delta no longer gives and keep the rest.
    /// </summary>
    [SkippableFact]
    public async Task PropertiesUnsetInDelta_LeaveIceberg_AsDeltaSparkRemovesThem()
    {
        IcebergSpark.Require();
        DeltaSparkUniForm.Require();

        const string prefix = IcebergUniversalFormatConverter.IcebergPropertyPrefix;
        const string maxAge = IcebergUniversalFormatConverter.MaxSnapshotAgeProperty;
        await using var table = await DeltaTable.CreateAsync(_fs, Schema, new DeltaTableOptions
        {
            UniversalFormatConverters =
            [
                new IcebergUniversalFormatConverter(_resolver, HadoopLocation(_root), new IcebergConversionOptions { OnConverted = _conversions.Add }),
            ],
            OnPostCommitMaintenanceFailure = _failures.Add,
            CheckpointInterval = 0,
        }, partitionColumns: ["part"], configuration: new Dictionary<string, string>
        {
            [Delta.IcebergCompat.EnableV2Key] = "true",
            [Delta.UniversalFormat.EnabledFormatsKey] = "iceberg",
            [prefix + "write.target-file-size-bytes"] = "1048576",
            [prefix + "write.parquet.row-group-size-bytes"] = "2097152",
            [prefix + "commit.retry.num-retries"] = "7",
            ["delta.logRetentionDuration"] = "interval 2 hours",
            ["delta.deletedFileRetentionDuration"] = "interval 2 hours",
        });
        await table.WriteAsync([Rows(1, 2, 3, 4)]);
        await AssertSparkReadsEwsAsync(table);
        var ews = (await new Ice.FileSystemTables(_resolver).LoadTableAsync(_location)).Metadata.Properties;
        Assert.Equal("7200000", ews[maxAge]);
        Assert.Equal("7", ews["commit.retry.num-retries"]);

        // delta-spark unsets one copied property and both retentions, on top of EW's metadata.
        var steps = await DeltaSparkWritesAsync(table,
            $"ALTER TABLE {{table}} UNSET TBLPROPERTIES ('{prefix}write.parquet.row-group-size-bytes', 'delta.logRetentionDuration', 'delta.deletedFileRetentionDuration')");
        var sparks = MetadataProperties(steps[0].Metadata!);
        Assert.False(sparks.ContainsKey("write.parquet.row-group-size-bytes"), "delta-spark kept the unset property");
        Assert.Equal("1048576", sparks["write.target-file-size-bytes"]);
        Assert.Equal("7", sparks["commit.retry.num-retries"]);
        Assert.False(sparks.ContainsKey(maxAge), $"delta-spark kept {maxAge}");

        // EW unsets another, replaying delta-spark's commit as well.
        await table.RefreshAsync();
        await table.AlterTablePropertiesAsync(null, [prefix + "commit.retry.num-retries"]);
        await table.WriteAsync([Rows(5, 6)]);
        await AssertSparkReadsEwsAsync(table);
        Assert.Equal(IcebergConversionMode.Incremental, _conversions[^1].Mode);
        ews = (await new Ice.FileSystemTables(_resolver).LoadTableAsync(_location)).Metadata.Properties;
        Assert.False(ews.ContainsKey("write.parquet.row-group-size-bytes"));
        Assert.False(ews.ContainsKey("commit.retry.num-retries"));
        Assert.False(ews.ContainsKey(maxAge));
        Assert.Equal("1048576", ews["write.target-file-size-bytes"]);

        Assert.Empty(_failures.Select(f => f.Exception.ToString()));
    }

    /// <summary>The <c>properties</c> of the Iceberg metadata file at <paramref name="metadata"/>.</summary>
    private static Dictionary<string, string> MetadataProperties(string metadata)
    {
        string path = metadata.StartsWith("file:", StringComparison.Ordinal) ? new Uri(metadata).LocalPath : metadata;
        using var document = System.Text.Json.JsonDocument.Parse(File.ReadAllText(path));
        return document.RootElement.GetProperty("properties").EnumerateObject()
            .ToDictionary(p => p.Name, p => p.Value.GetString()!, StringComparer.Ordinal);
    }

    // ── Turns ──

    /// <summary>delta-spark runs <paramref name="statements"/>, its conversion pointed at EW's last metadata, and Spark
    /// reads the metadata it wrote for each as EW reads the Delta table at that version.</summary>
    private async Task<IReadOnlyList<DeltaSparkUniForm.Step>> DeltaSparkWritesAsync(DeltaTable table, params string[] statements)
    {
        var iceberg = await new Ice.FileSystemTables(_resolver).LoadTableAsync(_location);
        long converted = await EwsConvertedVersionAsync();
        _registered = true;
        var steps = DeltaSparkUniForm.Write(_root, _name, statements, converted, iceberg.MetadataLocation);
        Assert.Equal(statements.Length, steps.Count);
        await table.RefreshAsync();
        long first = table.CurrentSnapshot.Version - statements.Length + 1;
        for (int i = 0; i < steps.Count; i++)
        {
            var step = steps[i];
            Assert.True(step.Error is null, $"delta-spark refused '{step.Statement}': {step.Error}");
            Assert.True(step.Metadata is not null, $"delta-spark's '{step.Statement}' wrote no Iceberg metadata");
            Assert.Equal(first + i, step.DeltaVersion);
            var expected = await DeltaScan.RowsAtVersionAsync(table, first + i);
            AssertSameRows($"delta-spark's conversion of '{step.Statement}'", expected,
                ScanRows.From(IcebergSpark.ScanMetadataFile(step.Metadata!)));
        }
        return steps;
    }

    /// <summary>Spark reads EW's current conversion, by path, as EW reads the Delta table.</summary>
    private async Task AssertSparkReadsEwsAsync(DeltaTable table)
    {
        Assert.Empty(_failures.Select(f => f.Exception.ToString()));
        var iceberg = await new Ice.FileSystemTables(_resolver).LoadTableAsync(_location);
        Assert.Equal(table.CurrentSnapshot.Version, await EwsConvertedVersionAsync());
        AssertSameRows("EW's conversion", await DeltaScan.RowsAsync(table),
            ScanRows.From(IcebergSpark.ScanPath(iceberg.MetadataLocation!)));
    }

    private async Task<long> EwsConvertedVersionAsync()
    {
        var iceberg = await new Ice.FileSystemTables(_resolver).LoadTableAsync(_location);
        return long.Parse(iceberg.Metadata.Properties[IcebergUniversalFormatConverter.DeltaVersionProperty], CultureInfo.InvariantCulture);
    }

    private static void AssertSameRows(string what, ScanRows expected, ScanRows actual)
    {
        Assert.Equal(expected.Schema, actual.Schema);
        var want = expected.Canonical();
        var got = actual.Canonical();
        Assert.True(want.Count == got.Count, $"{what}: Spark read {got.Count} rows, Delta {want.Count}");
        for (int i = 0; i < want.Count; i++)
            Assert.True(want[i] == got[i], $"{what} row {i}:{Environment.NewLine}  Delta: {want[i]}{Environment.NewLine}  Spark: {got[i]}");
    }

    /// <summary>A local directory as Hadoop spells it (<c>file:/C:/x</c>, <c>file:/tmp/x</c>), as delta-spark names files.</summary>
    private static string HadoopLocation(string directory) =>
        "file:" + (directory.Replace('\\', '/') is var path && path.StartsWith("/", StringComparison.Ordinal) ? path : "/" + path);

    // ── Rows ──

    private static RecordBatch Rows(params long[] ids)
    {
        var id = new Int64Array.Builder();
        var name = new StringArray.Builder();
        var score = new DoubleArray.Builder();
        var ts = new TimestampArray.Builder(Utc);
        var part = new StringArray.Builder();
        foreach (long i in ids)
        {
            id.Append(i);
            if (i % 4 == 0) name.AppendNull(); else name.Append("name-" + i.ToString(CultureInfo.InvariantCulture));
            score.Append(i * 1.25);
            ts.Append(DateTimeOffset.FromUnixTimeMilliseconds(1_767_225_600_000 + i * 1_000).AddTicks(10 * i));
            part.Append(i % 2 == 0 ? "a" : "b");
        }

        return new RecordBatch(Schema, [id.Build(), name.Build(), score.Build(), ts.Build(), part.Build()], ids.Length);
    }

    private static BooleanArray IdIn(RecordBatch batch, params long[] ids)
    {
        var array = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
        var result = new BooleanArray.Builder();
        for (int i = 0; i < array.Length; i++)
            result.Append(ids.Contains(array.GetValue(i)!.Value));
        return result.Build();
    }
}
