// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Values;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// <para>A v3 table whose rows rely on field defaults (#1067), read by pyiceberg and DuckDB (and by Spark,
/// in <see cref="IcebergSparkInteropTests"/>). EW builds it through <see cref="SchemaUpdate"/> and
/// <see cref="IcebergTable"/>:</para>
/// <list type="number">
///   <item>ids 0-9 are appended with only <c>id</c> and <c>s</c>;</item>
///   <item>six columns are added with a default (their <c>initial-default</c> and <c>write-default</c>), and
///   <c>c_late</c> without one;</item>
///   <item><c>c_int</c>'s and <c>c_string</c>'s write-defaults change to 35 and <c>w</c>, and <c>c_late</c> gets a
///   write-default of 9; the initial-defaults stay;</item>
///   <item>ids 100-104 are appended with only <c>id</c> and <c>s</c>, so the writer fills every other column with its
///   write-default;</item>
///   <item>ids 200-201 are appended with <c>c_int</c> given.</item>
/// </list>
/// <para>Every reader must read rows 0-9 with the initial-defaults (the files have none of those columns, and
/// <c>c_late</c> has no initial-default, so null), rows 100-104 with the write-defaults, and rows 200-201 with their own
/// <c>c_int</c>.</para>
/// </summary>
public sealed class IcebergDefaultsInteropTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ew_icedefaults_" + Guid.NewGuid().ToString("N").Substring(0, 8));

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    internal static readonly TableIdentifier Target = new(Namespace.Of("db"), "target");

    /// <summary>What every reader must read, per id: c_int, c_string, c_late (null when absent).</summary>
    internal static readonly IReadOnlyDictionary<long, (int CInt, string CString, long? CLate)> Expected = BuildExpected();

    private static Dictionary<long, (int, string, long?)> BuildExpected()
    {
        var expected = new Dictionary<long, (int, string, long?)>();
        for (long id = 0; id < 10; id++)
            expected[id] = (34, "café", null);
        for (long id = 100; id < 105; id++)
            expected[id] = (35, "w", 9);
        expected[200] = (1, "w", 9);
        expected[201] = (2, "w", 9);
        return expected;
    }

    private static LiteralValue Lit(IcebergType type, string json)
    {
        using var doc = JsonDocument.Parse(json);
        return SingleValueJson.Parse(type, doc.RootElement);
    }

    /// <summary>Builds the table at <c>db.target</c> under <paramref name="warehouse"/>; returns its metadata location.</summary>
    internal static async Task<string> BuildAsync(string warehouse)
    {
        Directory.CreateDirectory(warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(warehouse));
        await catalog.CreateNamespaceAsync(Target.Namespace);
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "s", IcebergType.String, false),
        ]);
        var properties = new Dictionary<string, string>
        {
            [TableMetadata.FormatVersionProperty] = "3",
            // Merge-on-read, so that Spark's DELETE on top writes a DV and keeps every other row in its file.
            ["write.delete.mode"] = "merge-on-read",
            ["write.update.mode"] = "merge-on-read",
            ["write.merge.mode"] = "merge-on-read",
        };
        var created = await catalog.CreateTableAsync(Target, schema, properties: properties);
        var table = new IcebergTable(catalog, Target, catalog.Resolver);

        await table.AppendAsync([Rows(0, 10, cInt: false)]);

        var current = await catalog.LoadTableAsync(Target);
        current = await catalog.CommitTableAsync(current, new SchemaUpdate(current.Metadata)
            .AddColumn("c_int", IcebergType.Int, defaultValue: LiteralValue.Of(34))
            .AddColumn("c_string", IcebergType.String, defaultValue: LiteralValue.Of("café"))
            .AddColumn("c_date", IcebergType.Date, defaultValue: Lit(IcebergType.Date, "\"2017-11-16\""))
            .AddColumn("c_dec", IcebergType.Decimal(9, 2), defaultValue: Lit(IcebergType.Decimal(9, 2), "\"14.20\""))
            .AddColumn("c_tstz", IcebergType.Timestamptz, defaultValue: Lit(IcebergType.Timestamptz, "\"2017-11-16T22:31:08.123456+00:00\""))
            .AddRequiredColumn("c_flag", IcebergType.Boolean, defaultValue: LiteralValue.Of(true))
            .AddColumn("c_late", IcebergType.Long)
            .Apply());
        current = await catalog.CommitTableAsync(current, new SchemaUpdate(current.Metadata)
            .UpdateColumnDefault("c_int", LiteralValue.Of(35))
            .UpdateColumnDefault("c_string", LiteralValue.Of("w"))
            .UpdateColumnDefault("c_late", LiteralValue.Of(9L))
            .Apply());
        var field = current.Metadata.Schemas.Single(s => s.SchemaId == current.Metadata.CurrentSchemaId).Fields.Single(f => f.Name == "c_int");
        Assert.Equal(("34", "35"), (field.InitialDefault!.Value.GetRawText(), field.WriteDefault!.Value.GetRawText()));

        await table.AppendAsync([Rows(100, 5, cInt: false)]);
        var last = await table.AppendAsync([Rows(200, 2, cInt: true)]);
        return last.Table.MetadataLocation!;
    }

    private static RecordBatch Rows(int start, int count, bool cInt)
    {
        var id = new Int64Array.Builder();
        var s = new StringArray.Builder();
        var c = new Int32Array.Builder();
        for (int k = start; k < start + count; k++)
        {
            id.Append(k);
            s.Append("row" + k);
            c.Append(k - start + 1);
        }

        var fields = new List<Field>
        {
            new("id", Apache.Arrow.Types.Int64Type.Default, false),
            new("s", Apache.Arrow.Types.StringType.Default, true),
        };
        var arrays = new List<IArrowArray> { id.Build(), s.Build() };
        if (cInt)
        {
            fields.Add(new Field("c_int", Apache.Arrow.Types.Int32Type.Default, true));
            arrays.Add(c.Build());
        }

        return new RecordBatch(new Apache.Arrow.Schema(fields, null), arrays, count);
    }

    public static TheoryData<string> Readers() => ["pyiceberg", "duckdb"];

    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task Reader_ReadsInitialAndWriteDefaults(string readerName)
    {
        // Each reader is held to the expected values themselves, so it runs whether or not the other is installed.
        var reader = IcebergReader.Named(readerName);
        reader.Require();
        string location = await BuildAsync(_warehouse);

        var rows = reader.Scan(location, rowLineage: false);
        Assert.Equal(Expected.Keys.OrderBy(k => k), rows.Ids);
        foreach (var row in rows.Rows)
        {
            var (cInt, cString, cLate) = Expected[row["id"].GetInt64()];
            Assert.Equal(cInt, row["c_int"].GetInt32());
            Assert.Equal(cString, row["c_string"].GetString());
            Assert.Equal(cLate, row["c_late"].ValueKind == JsonValueKind.Null ? null : row["c_late"].GetInt64());
            Assert.True(row["c_flag"].GetBoolean());
            // The drivers write a date as its days and a timestamp as its microseconds since the epoch (UTC).
            Assert.Equal(DateDays, row["c_date"].GetInt64());
            Assert.Equal(TimestamptzMicros, row["c_tstz"].GetInt64());
            var dec = row["c_dec"];
            Assert.Equal(14.20m, decimal.Parse(dec.ValueKind == JsonValueKind.String ? dec.GetString()! : dec.GetRawText(),
                System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture));
        }
    }

    /// <summary><c>c_date</c>'s default, 2017-11-16, as days since 1970-01-01.</summary>
    internal static readonly long DateDays = (long)(new DateTime(2017, 11, 16) - new DateTime(1970, 1, 1)).TotalDays;

    /// <summary><c>c_tstz</c>'s default, 2017-11-16T22:31:08.123456+00:00, as microseconds since the epoch.</summary>
    internal static readonly long TimestamptzMicros =
        (new DateTimeOffset(2017, 11, 16, 22, 31, 8, TimeSpan.Zero) - new DateTimeOffset(1970, 1, 1, 0, 0, 0, TimeSpan.Zero)).Ticks / 10
        + 123456;

    /// <summary>
    /// iceberg-go v0.8.0-rc0 cannot scan the table: it takes a date, time or timestamp default to be a JSON number
    /// (<c>numericDefault</c> in <c>table/arrow_utils.go</c>), where the spec, and Iceberg Java, write an ISO-8601
    /// string. It fails the same way on any table Java gave such a default. This pins the failure, so that a fixed
    /// iceberg-go shows up here and joins the readers above.
    /// </summary>
    [SkippableFact]
    public async Task IcebergGo_CannotReadATemporalDefault_KnownBug()
    {
        IcebergGo.Require();
        string location = await BuildAsync(_warehouse);
        var ex = Assert.ThrowsAny<Exception>(() => IcebergReader.IcebergGoReader.Scan(location, rowLineage: false));
        Assert.Contains("unsupported write-default value type string for numeric iceberg type", ex.Message);
    }
}
