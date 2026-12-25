// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Expressions;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;
using IceData = global::EngineeredWood.Iceberg.Data;
using IceExpressions = global::EngineeredWood.Iceberg.Expressions;
using IceManifest = global::EngineeredWood.Iceberg.Manifest;

/// <summary>
/// #1128: a UniForm table written through the Delta table layer, its Iceberg metadata generated after each commit,
/// and read back with this library's Iceberg reader. After every commit the Iceberg read must equal the Delta read.
/// </summary>
public sealed partial class IcebergConversionTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"uniform-iceberg-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly string _location;

    public IcebergConversionTests()
    {
        Directory.CreateDirectory(_root);
        _fs = new LocalTableFileSystem(_root);
        _resolver = new StorageResolver().Register(_fs);
        _location = _fs.Location.ToString();
    }

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            try { Directory.Delete(_root, recursive: true); } catch (IOException) { }
        }
    }

    private static readonly Apache.Arrow.Schema Events = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field("name", StringType.Default, true))
        .Field(new Field("score", DoubleType.Default, true))
        .Field(new Field("at", new TimestampType(TimeUnit.Microsecond, "UTC"), true))
        .Field(new Field("part", StringType.Default, true))
        .Build();

    private static RecordBatch Rows(params (long Id, string? Name, double? Score, long? AtMicros, string? Part)[] rows)
    {
        var ids = new Int64Array.Builder();
        var names = new StringArray.Builder();
        var scores = new DoubleArray.Builder();
        var ats = new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC"));
        var parts = new StringArray.Builder();
        foreach (var r in rows)
        {
            ids.Append(r.Id);
            if (r.Name is null) names.AppendNull(); else names.Append(r.Name);
            if (r.Score is null) scores.AppendNull(); else scores.Append(r.Score.Value);
            if (r.AtMicros is null) ats.AppendNull();
            else ats.Append(DateTimeOffset.FromUnixTimeMilliseconds(0).AddTicks(r.AtMicros.Value * 10));
            if (r.Part is null) parts.AppendNull(); else parts.Append(r.Part);
        }
        return new RecordBatch(Events, [ids.Build(), names.Build(), scores.Build(), ats.Build(), parts.Build()], rows.Length);
    }

    private static Dictionary<string, string> UniForm(string compat = Delta.IcebergCompat.EnableV2Key) => new()
    {
        [compat] = "true",
        [Delta.UniversalFormat.EnabledFormatsKey] = "iceberg",
    };

    private IcebergUniversalFormatConverter Converter() => new(_resolver, _location);

    private async Task<(DeltaTable Table, List<PostCommitMaintenanceFailure> Failures)> CreateAsync(
        IReadOnlyList<string>? partitionColumns = null,
        Dictionary<string, string>? configuration = null,
        Apache.Arrow.Schema? schema = null,
        IUniversalFormatConverter? converter = null,
        bool enableDeletionVectors = false)
    {
        var failures = new List<PostCommitMaintenanceFailure>();
        var table = await DeltaTable.CreateAsync(_fs, schema ?? Events, Options(failures, converter ?? Converter()),
            partitionColumns: partitionColumns, configuration: configuration ?? UniForm(),
            enableDeletionVectors: enableDeletionVectors);
        return (table, failures);
    }

    private static DeltaTableOptions Options(List<PostCommitMaintenanceFailure> failures, IUniversalFormatConverter converter) => new()
    {
        UniversalFormatConverters = [converter],
        OnPostCommitMaintenanceFailure = failures.Add,
        CheckpointInterval = 0,
    };

    private Task<Ice.Table> IcebergAsync() => new Ice.FileSystemTables(_resolver).LoadTableAsync(_location);

    /// <summary>Delta and Iceberg read the same rows, and Iceberg's snapshot is the Delta version's.</summary>
    private async Task AssertConvertedAsync(DeltaTable table, List<PostCommitMaintenanceFailure> failures)
    {
        Assert.Empty(failures.Select(f => f.Exception.ToString()));
        var iceberg = (await IcebergAsync()).Metadata;
        long version = table.CurrentSnapshot.Version;
        Assert.Equal(version.ToString(CultureInfo.InvariantCulture),
            iceberg.Properties[IcebergUniversalFormatConverter.DeltaVersionProperty]);
        Assert.Equal(await DeltaRowsAsync(table), await IcebergRowsAsync(iceberg));
    }

    private static async Task<List<string>> DeltaRowsAsync(DeltaTable table, Predicate? filter = null)
    {
        var rows = new List<string>();
        await foreach (var batch in table.ReadAllAsync(null, filter))
            rows.AddRange(RowText.Of(batch));
        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private async Task<List<string>> IcebergRowsAsync(Ice.TableMetadata metadata, Predicate? filter = null)
    {
        var rows = new List<string>();
        if (metadata.CurrentSnapshotId is null)
            return rows;
        var scan = new IceExpressions.TableScan(metadata, _resolver);
        if (filter is not null)
            scan = scan.Filter(filter);
        var plan = await scan.PlanFilesAsync();
        await foreach (var batch in new IceData.IcebergTableReader(metadata, _resolver).ReadAsync(plan))
            rows.AddRange(RowText.Of(batch));
        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private async Task<List<IceManifest.DataFile>> IcebergFilesAsync(Ice.TableMetadata metadata)
    {
        var plan = await new IceExpressions.TableScan(metadata, _resolver).PlanFilesAsync();
        return plan.Tasks.Select(t => t.File).ToList();
    }

    // ── The life of a table ──

    [Fact]
    public async Task EveryCommit_LeavesAnIcebergTable_ThatReadsAsTheDeltaTable()
    {
        var (table, failures) = await CreateAsync();
        await using (table)
        {
            // v0: an empty table has an Iceberg table and no snapshot.
            var created = (await IcebergAsync()).Metadata;
            Assert.Null(created.CurrentSnapshotId);
            Assert.Equal(2, created.FormatVersion);
            Assert.Equal(table.CurrentSnapshot.Metadata.Id, created.TableUuid);
            Assert.Equal(_location, created.Location);

            await table.WriteAsync([Rows((1, "a", 1.5, 1_000_000, "x"), (2, null, null, null, "y"))]); // v1: append
            await AssertConvertedAsync(table, failures);
            await table.WriteAsync([Rows((3, "c", -0.0, 2_000_000, "x"))]);                            // v2: append
            await AssertConvertedAsync(table, failures);
            await table.DeleteAsync(b => Equals(b, "id", 2));                                           // v3: rewrite
            await AssertConvertedAsync(table, failures);
            await table.WriteAsync([Rows((4, "d", 4.0, 4_000_000, "z"))], DeltaWriteMode.Overwrite);     // v4: overwrite
            await AssertConvertedAsync(table, failures);

            // One snapshot per data-changing version: sequence number = version; ids are Iceberg's random ones (#1204).
            var metadata = (await IcebergAsync()).Metadata;
            Assert.Equal(new long[] { 1, 2, 3, 4 }, metadata.Snapshots.Select(s => s.SequenceNumber));
            Assert.All(metadata.Snapshots, s => Assert.True(s.SnapshotId > 0));
            Assert.Equal(4, metadata.Snapshots.Select(s => s.SnapshotId).Distinct().Count());
            Assert.Equal(4, metadata.LastSequenceNumber);
            Assert.Equal(new[] { "append", "append", "overwrite", "overwrite" },
                metadata.Snapshots.Select(s => s.Summary["operation"]));
            // Each names the library that wrote it, as delta-spark's name Iceberg Java (#1260).
            Assert.All(metadata.Snapshots, s =>
                Assert.Equal(Ice.IcebergEnvironment.IcebergVersion, s.Summary[Ice.IcebergEnvironment.IcebergVersionKey]));
        }
    }

    [Fact]
    public async Task AMetadataOnlyCommit_AddsNoSnapshot_ButMovesDeltaVersion()
    {
        var configuration = UniForm();
        configuration["delta.universalformat.config.iceberg.write.format.default"] = "parquet";
        var (table, failures) = await CreateAsync(configuration: configuration);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await table.RenameColumnAsync("name", "label");
            await AssertConvertedAsync(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            Assert.Single(metadata.Snapshots);
            Assert.Equal("parquet", metadata.Properties["write.format.default"]);
            // A rename keeps the column's id, so the files written before it read under the new name.
            var current = metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId);
            var first = metadata.Schemas.Single(s => s.SchemaId != metadata.CurrentSchemaId);
            Assert.Equal(first.Fields.Single(f => f.Name == "name").Id, current.Fields.Single(f => f.Name == "label").Id);
        }
    }

    [Fact]
    public async Task TheTableProperties_AreDeltaSparks()
    {
        var (table, failures) = await CreateAsync();
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await AssertConvertedAsync(table, failures);

            var properties = (await IcebergAsync()).Metadata.Properties;
            Assert.Equal("1", properties["delta-version"]);
            Assert.True(long.TryParse(properties["delta-timestamp"], out long ms));
            Assert.InRange(ms, DateTimeOffset.UtcNow.AddMinutes(-10).ToUnixTimeMilliseconds(),
                DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds());
            // Each field under its logical name, as delta-spark maps it, and its physical name (see
            // AFileWithoutFieldIds_ReadsThroughThePhysicalNamesInTheNameMapping).
            string physicalId = table.CurrentSnapshot.Schema.Fields[0].Metadata!["delta.columnMapping.physicalName"];
            Assert.StartsWith($$"""[{"names":["id","{{physicalId}}"],"field-id":1}""", properties["schema.name-mapping.default"]);
        }
    }

    [Fact]
    public async Task CreatingAnIcebergCompatTable_SetsAtomicConversionSupported_UnlessTheCallerSetsIt()
    {
        var (table, _) = await CreateAsync();
        await using (table)
            Assert.Equal("true", table.CurrentSnapshot.Metadata.Configuration![Delta.IcebergCompat.AtomicConversionSupportedKey]);

        Directory.Delete(_root, recursive: true);
        Directory.CreateDirectory(_root);
        var configuration = UniForm();
        configuration[Delta.IcebergCompat.AtomicConversionSupportedKey] = "false";
        var (own, _) = await CreateAsync(configuration: configuration);
        await using (own)
            Assert.Equal("false", own.CurrentSnapshot.Metadata.Configuration![Delta.IcebergCompat.AtomicConversionSupportedKey]);
    }

    [Fact]
    public async Task AReplace_KeepsTheReplacedTablesAtomicConversionSupported_OrSetsIt()
    {
        // delta-spark 4.4.1 auto-sets this OptionalDeltaTableProperty when UniversalFormat.isCreatingOrReorgTable,
        // which is true for CreateTable, ReplaceTable and UpgradeUniformProperties: the replaced table's value when
        // it has one, else "true".
        var failures = new List<PostCommitMaintenanceFailure>();
        await using (var plain = await DeltaTable.CreateAsync(_fs, Events, new DeltaTableOptions()))
            Assert.False(plain.CurrentSnapshot.Metadata.Configuration?.ContainsKey(Delta.IcebergCompat.AtomicConversionSupportedKey) ?? false);
        await using (var replaced = await DeltaTable.CreateOrReplaceAsync(
                         _fs, Events, [], Options(failures, Converter()), configuration: UniForm()))
            Assert.Equal("true", replaced.CurrentSnapshot.Metadata.Configuration![Delta.IcebergCompat.AtomicConversionSupportedKey]);

        var off = UniForm();
        off[Delta.IcebergCompat.AtomicConversionSupportedKey] = "false";
        await using (var own = await DeltaTable.CreateOrReplaceAsync(_fs, Events, [], Options(failures, Converter()), configuration: off))
            Assert.Equal("false", own.CurrentSnapshot.Metadata.Configuration![Delta.IcebergCompat.AtomicConversionSupportedKey]);
        await using (var kept = await DeltaTable.CreateOrReplaceAsync(
                         _fs, Events, [], Options(failures, Converter()), configuration: UniForm()))
            Assert.Equal("false", kept.CurrentSnapshot.Metadata.Configuration![Delta.IcebergCompat.AtomicConversionSupportedKey]);
        Assert.Empty(failures.Select(f => f.Exception.ToString()));
    }

    // ── Partitions ──

    [Fact]
    public async Task APartitionedTable_IsIdentityPartitioned_FromFieldId1000_AndPrunes()
    {
        var (table, failures) = await CreateAsync(partitionColumns: ["part"]);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"), (2, "b", 2, 2, "y"), (3, "c", 3, 3, null))]);
            await AssertConvertedAsync(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
            var field = Assert.Single(spec.Fields);
            Assert.Equal((1000, "part"), (field.FieldId, field.Name));
            Assert.Equal(Ice.Transform.Identity, field.Transform);
            Assert.Equal(metadata.Schemas.Single().Fields.Single(f => f.Name == "part").Id, field.SourceId);

            var files = await IcebergFilesAsync(metadata);
            Assert.Equal(3, files.Count);
            Assert.Equal(new object?[] { null, "x", "y" },
                files.Select(f => f.Partition!.Values.Single().Value).OrderBy(v => (string?)v, StringComparer.Ordinal));

            var onlyX = Expressions.Equal("part", LiteralValue.Of("x"));
            var plan = await new IceExpressions.TableScan(metadata, _resolver).Filter(onlyX).PlanFilesAsync();
            Assert.Single(plan.Tasks);
            Assert.Equal(await DeltaRowsAsync(table, onlyX), await IcebergRowsAsync(metadata, onlyX));
        }
    }

    /// <summary>
    /// #1198: a decimal partition column (IcebergCompat V2 and V3; delta-spark allows it from 4.5.0) is an identity
    /// partition of the column's decimal type, its values the unscaled integers, and it prunes.
    /// </summary>
    [Theory]
    [InlineData(Delta.IcebergCompat.EnableV2Key)]
    [InlineData(Delta.IcebergCompat.EnableV3Key)]
    public async Task ADecimalPartitionColumn_IsAnIdentityPartitionOfItsDecimalType_AndPrunes(string compat)
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("d", new Decimal128Type(10, 2), true))
            .Build();
        var batch = new RecordBatch(schema,
        [
            new Int64Array.Builder().Append(1).Append(2).Append(3).Append(4).Build(),
            new Decimal128Array.Builder(new Decimal128Type(10, 2)).Append(1.50m).Append(-12345678.99m).AppendNull().Append(1.50m).Build(),
        ], 4);

        var (table, failures) = await CreateAsync(partitionColumns: ["d"], configuration: UniForm(compat), schema: schema);
        await using (table)
        {
            await table.WriteAsync([batch]);
            await AssertConvertedAsync(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            var field = Assert.Single(metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId).Fields);
            Assert.Equal(Ice.Transform.Identity, field.Transform);
            var source = metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId).Fields.Single(f => f.Id == field.SourceId);
            Assert.Equal(Ice.IcebergType.Decimal(10, 2), source.Type);

            var files = await IcebergFilesAsync(metadata);
            Assert.Equal(new object?[] { null, new System.Numerics.BigInteger(-1234567899), new System.Numerics.BigInteger(150) },
                files.Select(f => f.Partition!.Values.Single().Value).OrderBy(v => (System.Numerics.BigInteger?)v));

            // The manifest list's partition summary: a NULL among the values, and the least and greatest as
            // Appendix D decimal binary (the unscaled integer, big-endian two's complement).
            var resolved = _resolver.Resolve(metadata.Snapshots.Single(s => s.SnapshotId == metadata.CurrentSnapshotId).ManifestList);
            var manifests = await IceManifest.ManifestIO.ReadManifestListAsync(resolved.FileSystem, resolved.Path);
            var summary = Assert.Single(Assert.Single(manifests).Partitions!);
            Assert.True(summary.ContainsNull);
            Assert.True(Ice.Values.SingleValueBinary.TryDecodeBound(Ice.IcebergType.Decimal(10, 2), summary.LowerBound, out var lower));
            Assert.True(Ice.Values.SingleValueBinary.TryDecodeBound(Ice.IcebergType.Decimal(10, 2), summary.UpperBound, out var upper));
            Assert.Equal(LiteralValue.HighPrecisionDecimalOf(-1234567899, 2), lower);
            Assert.Equal(LiteralValue.HighPrecisionDecimalOf(150, 2), upper);

            var onePointFive = Expressions.Equal("d", LiteralValue.Of(1.50m));
            var plan = await new IceExpressions.TableScan(metadata, _resolver).Filter(onePointFive).PlanFilesAsync();
            Assert.Single(plan.Tasks);
            Assert.Equal(await DeltaRowsAsync(table, onePointFive), await IcebergRowsAsync(metadata, onePointFive));
            Assert.Equal(2, (await IcebergRowsAsync(metadata, onePointFive)).Count);
        }
    }

    // ── Metrics ──

    [Fact]
    public async Task TheMetrics_AreDeltasStatistics_KeyedByFieldId()
    {
        var (table, failures) = await CreateAsync();
        await using (table)
        {
            await table.WriteAsync([Rows((5, "b", 2.5, 1_234_567, "x"), (-3, null, -0.0, 9_000_000, "x"), (7, "a", null, null, "x"))]);
            await AssertConvertedAsync(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            var file = Assert.Single(await IcebergFilesAsync(metadata));
            var ids = metadata.Schemas.Single().Fields.ToDictionary(f => f.Name, f => f.Id);
            Assert.Equal(3, file.RecordCount);
            Assert.Null(file.ValueCounts);
            Assert.Null(file.ColumnSizes);
            Assert.Equal(1, file.NullValueCounts![ids["name"]]);
            Assert.Equal(1, file.NullValueCounts[ids["score"]]);
            Assert.Equal(0, file.NullValueCounts[ids["id"]]);

            // BIGINT bounds, which delta-spark leaves out.
            Assert.Equal(LiteralValue.Of(-3L), file.ColumnLowerBounds![ids["id"]]);
            Assert.Equal(LiteralValue.Of(7L), file.ColumnUpperBounds![ids["id"]]);
            Assert.Equal(LiteralValue.Of("a"), file.ColumnLowerBounds[ids["name"]]);
            Assert.Equal(LiteralValue.Of("b"), file.ColumnUpperBounds[ids["name"]]);
            // -0.0 is the minimum; a lower bound of zero is written as -0.0 so that it covers both zeros.
            Assert.Equal(BitConverter.DoubleToInt64Bits(-0d),
                BitConverter.DoubleToInt64Bits(file.ColumnLowerBounds[ids["score"]].AsDouble));

            // A timestamp maximum is at or above the true one, whatever precision the statistics keep.
            var upper = file.ColumnUpperBounds[ids["at"]].AsDateTimeOffset;
            Assert.True(upper >= DateTimeOffset.FromUnixTimeMilliseconds(9_000));
            Assert.True(upper < DateTimeOffset.FromUnixTimeMilliseconds(9_001));

            // Pruning on a bound: no file holds an id above 7.
            var none = await new IceExpressions.TableScan(metadata, _resolver)
                .Filter(Expressions.GreaterThan("id", LiteralValue.Of(7L))).PlanFilesAsync();
            Assert.Empty(none.Tasks);
        }
    }

    [Fact]
    public async Task AFileWithoutARowCount_TakesItFromItsFooter()
    {
        var (table, failures) = await CreateAsync();
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"), (2, "b", 2, 2, "x"))]);
            Assert.Empty(failures);
            var add = table.CurrentSnapshot.ActiveFiles.Values.Single() with { Stats = null };
            var schema = IcebergSchemaConversion.Convert(table.CurrentSnapshot.Schema, Delta.ColumnMappingMode.Name, formatVersion: 2);

            var file = await IcebergDataFileConversion.ConvertAsync(
                add, _fs.Location.Combine(add.Path).ToString(), schema, Ice.PartitionSpec.Unpartitioned, [], _resolver,
                CancellationToken.None);

            Assert.Equal(2, file.RecordCount);
            Assert.Null(file.LowerBounds);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnIcebergCompatTablesBooleans_AreWrittenPlain(bool icebergCompat)
    {
        // Iceberg Java's vectorized Parquet reader, Spark's default for Iceberg, refuses RLE booleans; the UniForm
        // Spark reader tier found every UniForm table with a boolean column unreadable there. A table without
        // IcebergCompat keeps the writer's default.
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("flag", BooleanType.Default, true))
            .Build();
        var batch = new RecordBatch(schema,
            [new Int64Array.Builder().Append(1).Append(2).Append(3).Build(),
             new BooleanArray.Builder().Append(true).AppendNull().Append(false).Build()], 3);

        await using (var table = icebergCompat
                         ? (await CreateAsync(schema: schema)).Table
                         : await DeltaTable.CreateAsync(_fs, schema, new DeltaTableOptions()))
        {
            await table.WriteAsync([batch]);
        }

        string file = Directory.EnumerateFiles(_root, "*.parquet", SearchOption.AllDirectories)
            .Single(f => !f.Contains(Path.DirectorySeparatorChar + "metadata" + Path.DirectorySeparatorChar));
        await using var readFile = new LocalRandomAccessFile(file);
        await using var reader = new EngineeredWood.Parquet.ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var flag = metadata.RowGroups[0].Columns[1];
        var dataPages = flag.MetaData!.EncodingStats!
            .Where(e => e.PageType is EngineeredWood.Parquet.PageType.DataPage or EngineeredWood.Parquet.PageType.DataPageV2)
            .ToList();
        Assert.NotEmpty(dataPages);
        var expected = icebergCompat ? EngineeredWood.Parquet.Encoding.Plain : EngineeredWood.Parquet.Encoding.Rle;
        Assert.All(dataPages, e => Assert.Equal(expected, e.Encoding));
    }

    // ── Schema changes ──

    [Fact]
    public async Task AnAddedColumn_IsANewSchema_AndOlderFilesReadItAsNull()
    {
        var (table, failures) = await CreateAsync();
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await table.AddColumnAsync(new Field("extra", Int32Type.Default, true));
            await AssertConvertedAsync(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            Assert.Equal(2, metadata.Schemas.Count);
            var extra = metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId).Fields.Single(f => f.Name == "extra");
            Assert.Equal(Ice.IcebergType.Int, extra.Type);
            Assert.Contains("\"extra\"", metadata.Properties["schema.name-mapping.default"]);
            Assert.Single(metadata.Snapshots);
        }
    }

    [Fact]
    public async Task NarrowIntegersAndMillisecondTimestamps_ReadAsTheirIcebergTypes()
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("b", Int8Type.Default, true))
            .Field(new Field("s", Int16Type.Default, true))
            .Field(new Field("ms", new TimestampType(TimeUnit.Millisecond, "UTC"), true))
            .Field(new Field("ms_ntz", new TimestampType(TimeUnit.Millisecond, (string?)null), true))
            .Build();
        var at = DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_123);
        var batch = new RecordBatch(schema,
        [
            new Int64Array.Builder().Append(1).Append(2).Build(),
            new Int8Array.Builder().Append(-7).AppendNull().Build(),
            new Int16Array.Builder().Append(-300).Append(12).Build(),
            new TimestampArray.Builder(new TimestampType(TimeUnit.Millisecond, "UTC")).Append(at).AppendNull().Build(),
            new TimestampArray.Builder(new TimestampType(TimeUnit.Millisecond, (string?)null)).AppendNull().Append(at).Build(),
        ], 2);

        var (table, failures) = await CreateAsync(schema: schema);
        await using (table)
        {
            await table.WriteAsync([batch]);
            await AssertConvertedAsync(table, failures);

            // The file's bounds (a millisecond maximum raised by 999us, harmlessly here) keep the file in the scan.
            var metadata = (await IcebergAsync()).Metadata;
            var rows = await IcebergRowsAsync(metadata, Expressions.Equal("ms", LiteralValue.Of(at)));
            Assert.StartsWith("b=-7;id=1;", Assert.Single(rows));
            var schemaFields = metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId).Fields;
            Assert.Equal(Ice.IcebergType.Int, schemaFields.Single(f => f.Name == "b").Type);
            Assert.Equal(Ice.IcebergType.Int, schemaFields.Single(f => f.Name == "s").Type);
        }
    }

    [Fact]
    public async Task APartitionColumnRenamed_ThenItsNameReused_IsReportedClearly()
    {
        // Iceberg checks every spec's field names against the current schema, and a spec cannot be changed once
        // written, so this sequence has no Iceberg table to convert to (Java's Iceberg refuses it too).
        var (table, failures) = await CreateAsync(partitionColumns: ["part"]);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await table.RenameColumnAsync("part", "renamed");
            await AssertConvertedAsync(table, failures);
            long converted = table.CurrentSnapshot.Version;

            await table.AddColumnAsync(new Field("part", StringType.Default, true));
            var failure = Assert.Single(failures);
            Assert.IsType<NotSupportedException>(failure.Exception);
            Assert.Contains("has the name of partition field 'part'", failure.Exception.Message);
            Assert.Equal(converted.ToString(CultureInfo.InvariantCulture),
                (await IcebergAsync()).Metadata.Properties[IcebergUniversalFormatConverter.DeltaVersionProperty]);
        }
    }

    [Fact]
    public async Task AFileWithoutFieldIds_ReadsThroughThePhysicalNamesInTheNameMapping()
    {
        var (table, failures) = await CreateAsync();
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1.5, 1, "x"), (2, null, 2.5, 2, "y"))]);
            await table.RenameColumnAsync("name", "label");
            await AssertConvertedAsync(table, failures);
            var expected = await DeltaRowsAsync(table);

            // The files as a writer that writes no Parquet field ids leaves them: the same physical column names. (The
            // Delta reader now refuses them, as their sizes changed; the Iceberg reader takes sizes from the files.)
            Assert.True(await ParquetFieldIds.StripAsync(_root) > 0);

            Assert.Equal(expected, await IcebergRowsAsync((await IcebergAsync()).Metadata));
        }
    }

    [Fact]
    public async Task NestedColumns_TakeTheirNestedIds()
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("tags", new ListType(new Field("element", StringType.Default, true)), true))
            .Field(new Field("attrs", new MapType(
                new Field("key", StringType.Default, false), new Field("value", Int64Type.Default, true)), true))
            .Field(new Field("point", new StructType([
                new Field("x", DoubleType.Default, true), new Field("y", DoubleType.Default, true)]), true))
            .Build();

        var (table, failures) = await CreateAsync(schema: schema);
        await using (table)
        {
            var tags = new ListArray.Builder(StringType.Default);
            var tagValues = (StringArray.Builder)tags.ValueBuilder;
            tags.Append(); tagValues.Append("a"); tagValues.AppendNull();
            tags.AppendNull();

            var attrs = new MapArray.Builder(new MapType(StringType.Default, Int64Type.Default));
            attrs.Append();
            ((StringArray.Builder)attrs.KeyBuilder).Append("k");
            ((Int64Array.Builder)attrs.ValueBuilder).Append(9);
            attrs.Append();

            var pointType = (StructType)schema.GetFieldByName("point").DataType;
            var point = new StructArray(pointType, 2,
                [new DoubleArray.Builder().Append(1).Append(2).Build(), new DoubleArray.Builder().Append(3).AppendNull().Build()],
                ArrowBuffer.Empty, nullCount: 0);

            await table.WriteAsync([new RecordBatch(schema,
                [new Int64Array.Builder().Append(1).Append(2).Build(), tags.Build(), attrs.Build(), point], 2)]);
            await AssertConvertedAsync(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            var fields = metadata.Schemas.Single().Fields;
            Assert.IsType<Ice.ListType>(fields.Single(f => f.Name == "tags").Type);
            Assert.IsType<Ice.MapType>(fields.Single(f => f.Name == "attrs").Type);
            var file = Assert.Single(await IcebergFilesAsync(metadata));
            int y = ((Ice.StructType)fields.Single(f => f.Name == "point").Type).Fields.Single(f => f.Name == "y").Id;
            Assert.Equal(1, file.NullValueCounts![y]);
        }
    }

    // ── Catching up, and running again ──

    [Fact]
    public async Task AConversionThatMissedCommits_CatchesUp_InOneSnapshot()
    {
        // Written without a converter (opted out), then reopened with one.
        var options = new DeltaTableOptions { AllowWritesWithoutUniversalFormatConversion = true, CheckpointInterval = 0 };
        await using (var table = await DeltaTable.CreateAsync(_fs, Events, options, configuration: UniForm()))
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);
        }
        Assert.False(Directory.Exists(Path.Combine(_root, "metadata")));

        var failures = new List<PostCommitMaintenanceFailure>();
        await using var reopened = await DeltaTable.OpenAsync(_fs, Options(failures, Converter()));
        await reopened.WriteAsync([Rows((3, "c", 3, 3, "x"))]);
        await AssertConvertedAsync(reopened, failures);

        var metadata = (await IcebergAsync()).Metadata;
        var snapshot = Assert.Single(metadata.Snapshots);
        Assert.Equal(3, snapshot.SequenceNumber);
        Assert.Equal(3, (await IcebergFilesAsync(metadata)).Count);
    }

    [Fact]
    public async Task ARunForAVersionAlreadyConverted_CommitsNothing()
    {
        var converter = Converter();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await AssertConvertedAsync(table, failures);
            string before = (await IcebergAsync()).MetadataLocation!;

            await converter.ConvertAsync(new UniversalFormatConversionContext
            {
                Log = new TransactionLog(_fs),
                CommittedVersion = table.CurrentSnapshot.Version,
                Snapshot = table.CurrentSnapshot,
            }, CancellationToken.None);

            Assert.Equal(before, (await IcebergAsync()).MetadataLocation);
        }
    }

    [Fact]
    public async Task AnIcebergTableOfAnotherTable_IsLeftAlone()
    {
        var (table, failures) = await CreateAsync();
        await using (table)
        {
            // Another table's Iceberg metadata at this location: a different table-uuid, written by no conversion.
            var tables = new Ice.FileSystemTables(_resolver);
            var other = (await tables.LoadTableAsync(_location));
            Directory.Delete(Path.Combine(_root, "metadata"), recursive: true);
            await tables.CreateTableAsync(other.Metadata with
            {
                TableUuid = Guid.NewGuid().ToString(),
                MetadataLog = [],
                Properties = new Dictionary<string, string>(),
            });
            Assert.False((await IcebergAsync()).Metadata.Properties.ContainsKey("delta-version"));

            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);

            var failure = Assert.Single(failures);
            Assert.Equal(PostCommitMaintenanceStep.UniversalFormatConversion, failure.Step);
            Assert.Contains("not written by a UniForm conversion", failure.Exception.Message);
        }
    }

    [Fact]
    public async Task Version0WithData_IsSnapshotSequenceNumber0()
    {
        var failures = new List<PostCommitMaintenanceFailure>();
        await using var table = await DeltaTable.CreateOrReplaceAsync(
            _fs, Events, [Rows((1, "a", 1, 1, "x"))], Options(failures, Converter()), configuration: UniForm());
        Assert.Equal(0, table.CurrentSnapshot.Version);
        await AssertConvertedAsync(table, failures);

        var snapshot = Assert.Single((await IcebergAsync()).Metadata.Snapshots);
        Assert.Equal(0, snapshot.SequenceNumber);
        Assert.True(snapshot.SnapshotId > 0);

        await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);
        await AssertConvertedAsync(table, failures);
        Assert.Equal(1, (await IcebergAsync()).Metadata.LastSequenceNumber);
    }

    [Fact]
    public async Task AReplace_IsConvertedLikeAnyCommit()
    {
        var (table, failures) = await CreateAsync();
        await using (table)
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);

        string firstId = (await IcebergAsync()).Metadata.TableUuid;

        // A path-based REPLACE gives the Delta table a new id, in delta-spark as here.
        await using var replaced = await DeltaTable.CreateOrReplaceAsync(
            _fs, Events, [Rows((9, "z", 9, 9, "z"))], Options(failures, Converter()), configuration: UniForm());
        Assert.NotEqual(firstId, replaced.CurrentSnapshot.Metadata.Id);
        await AssertConvertedAsync(replaced, failures);

        // The Iceberg table is replaced as Iceberg replaces one: its uuid and history stay.
        var metadata = (await IcebergAsync()).Metadata;
        Assert.Equal(firstId, metadata.TableUuid);
        Assert.Equal(2, metadata.Snapshots.Count);
        Assert.Equal(2, metadata.Snapshots[^1].SequenceNumber);
    }

    // ── Versions ──

    [Fact]
    public async Task AnIcebergCompatV1Table_IsConverted()
    {
        var (table, failures) = await CreateAsync(configuration: UniForm(Delta.IcebergCompat.EnableV1Key));
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await AssertConvertedAsync(table, failures);
        }
    }

    private static BooleanArray Equals(RecordBatch batch, string column, long value)
    {
        var array = (Int64Array)batch.Column(batch.Schema.GetFieldIndex(column));
        var result = new BooleanArray.Builder();
        for (int i = 0; i < array.Length; i++)
            result.Append(array.GetValue(i) == value);
        return result.Build();
    }
}
