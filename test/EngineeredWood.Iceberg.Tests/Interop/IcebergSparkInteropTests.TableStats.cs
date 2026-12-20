// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    /// <summary>
    /// <para>Table statistics (#1239) between EW and Spark, in both directions, on a table Spark wrote (merge-on-read
    /// deletes) with a column of every type Spark writes, nulls, NaN, empty strings and binaries, and a null struct.</para>
    /// <para>Spark runs <c>compute_table_stats</c>; EW reads its file (zstd blobs) and finds Spark's NDVs and sketches.
    /// EW then computes the same snapshot; Java reads EW's file, and every exact sketch is the very sketch Spark built
    /// (bar the four sampling-probability bytes datasketches-java 6 sets), so EW fed DataSketches the same bytes for every
    /// value. The id column, with more distinct values than a sketch keeps, is estimated by both within 3%. Nested
    /// columns, named, are sketched alike.</para>
    /// </summary>
    [SkippableTheory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task SparkReadsEwsTableStatistics_AndEwReadsSparks(int formatVersion)
    {
        IcebergSpark.Require();
        const string table = "tstats";
        var id = new TableIdentifier(Namespace.Of("db"), table);
        const int Rows = 6000;
        long live = Enumerable.Range(0, Rows).Count(i => i % 7 != 0);

        var spark = IcebergSpark.TableStats(_warehouse, table,
        [
            "CREATE TABLE {t} (id BIGINT, i INT, s STRING, d DECIMAL(10, 2), dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, " +
            "f FLOAT, db DOUBLE, b BOOLEAN, bin BINARY, st STRUCT<n: INT, x: STRING>) USING iceberg TBLPROPERTIES (" +
            $"'format-version' = '{formatVersion}', 'write.delete.mode' = 'merge-on-read')",
            "INSERT INTO {t} SELECT id, CAST(id % 17 AS INT) - 8, " +
            "CASE WHEN id % 11 = 0 THEN NULL WHEN id % 23 = 0 THEN '' ELSE concat('é', CAST(id % 23 AS STRING)) END, " +
            "CAST(id % 31 - 15 AS DECIMAL(10, 2)) / 4, date_add(DATE '2020-01-01', CAST(id % 40 AS INT)), " +
            "timestamp_micros(1767225600000000 + (id % 50) * 3600000000), " +
            "CAST(timestamp_micros(1767225600000000 - (id % 45) * 60000000) AS TIMESTAMP_NTZ), " +
            "CAST(id % 13 - 6 AS FLOAT) / 2, CASE WHEN id % 19 = 0 THEN CAST('NaN' AS DOUBLE) ELSE (id % 19) * -1.5 END, " +
            "id % 3 = 0, CASE WHEN id % 9 = 0 THEN CAST('' AS BINARY) ELSE CAST(concat('b', CAST(id % 9 AS STRING)) AS BINARY) END, " +
            $"CASE WHEN id % 13 = 0 THEN NULL ELSE named_struct('n', CAST(id % 5 AS INT), 'x', CAST(id % 7 AS STRING)) END FROM range(0, {Rows})",
            "DELETE FROM {t} WHERE id % 7 = 0",
        ], compute: true);
        long snapshot = spark.GetProperty("snapshot_id").GetInt64();
        var sparkFile = Assert.Single(spark.GetProperty("files").EnumerateArray());
        Assert.Equal(snapshot, sparkFile.GetProperty("snapshot_id").GetInt64());
        Assert.All(Blobs(sparkFile), b => Assert.Equal("zstd", b.Codec));
        var sparkSketches = Blobs(sparkFile).ToDictionary(b => b.Field);

        // EW reads Spark's file: its NDVs and sketches.
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var md = (await catalog.LoadTableAsync(id)).Metadata;
        int Field(string name) => md.Schemas.Single(s => s.SchemaId == md.CurrentSchemaId).Fields.Single(f => f.Name == name).Id;
        var read = await TableStatisticsFiles.ReadAsync(md, catalog.Resolver);
        Assert.Equal(sparkSketches.Keys, read.Select(s => s.FieldId));
        foreach (var sketch in read)
        {
            Assert.Equal(sparkSketches[sketch.FieldId].Ndv, sketch.Ndv);
            Assert.Equal(Normalized(sparkSketches[sketch.FieldId].Sketch), Normalized(sketch.Sketch.ToByteArray()));
        }

        // EW computes the same snapshot; Java reads EW's file.
        var ew = await new ComputeTableStatistics(catalog.Resolver).ExecuteAsync(catalog, id);
        var after = IcebergSpark.TableStats(_warehouse, table, [], compute: false);
        var ewFile = Assert.Single(after.GetProperty("files").EnumerateArray());
        Assert.Equal(ew.StatisticsFile!.StatisticsPath, ewFile.GetProperty("path").GetString());
        Assert.StartsWith("EngineeredWood ", ewFile.GetProperty("created_by").GetString());
        var md2 = (await catalog.LoadTableAsync(id)).Metadata;
        long sequence = md2.Snapshots.Single(s => s.SnapshotId == snapshot).SequenceNumber;
        foreach (var entry in ewFile.GetProperty("entries").EnumerateArray())
        {
            Assert.Equal("apache-datasketches-theta-v1", entry.GetProperty("type").GetString());
            Assert.Equal(snapshot, entry.GetProperty("snapshot_id").GetInt64());
            Assert.Equal(sequence, entry.GetProperty("sequence_number").GetInt64());
        }
        var ewSketches = Blobs(ewFile).ToDictionary(b => b.Field);
        Assert.Equal(sparkSketches.Keys, ewSketches.Keys);
        Assert.All(ewSketches.Values, b => Assert.Equal("zstd", b.Codec));
        foreach (var (field, theirs) in sparkSketches)
        {
            var ours = ewSketches[field];
            Assert.Equal((long)ours.Estimate, ours.Ndv);
            if (field == Field("id"))
            {
                // More distinct ids than a sketch keeps: the tasks' merge decides the bytes, so both estimate.
                Assert.InRange(ours.Ndv, live * 0.97, live * 1.03);
                Assert.InRange(theirs.Ndv, live * 0.97, live * 1.03);
            }
            else
            {
                Assert.True(Normalized(theirs.Sketch).SequenceEqual(Normalized(ours.Sketch)),
                    $"field {field}: Spark {theirs.Ndv}, EW {ours.Ndv}");
            }
        }

        // Nested columns, named: EW's sketches are Spark's.
        await new ComputeTableStatistics(catalog.Resolver).Columns("st.n", "st.x").ExecuteAsync(catalog, id);
        var ewNested = (await TableStatisticsFiles.ReadAsync((await catalog.LoadTableAsync(id)).Metadata, catalog.Resolver))
            .ToDictionary(s => s.FieldId);
        var nested = IcebergSpark.TableStats(_warehouse, table, [], compute: true, columns: ["st.n", "st.x"]);
        var sparkNested = Blobs(Assert.Single(nested.GetProperty("files").EnumerateArray())).ToList();
        Assert.Equal(ewNested.Keys, sparkNested.Select(b => b.Field));
        Assert.All(sparkNested, b =>
        {
            Assert.Equal(b.Ndv, ewNested[b.Field].Ndv);
            Assert.Equal(Normalized(b.Sketch), Normalized(ewNested[b.Field].Sketch.ToByteArray()));
        });
    }

    /// <summary>
    /// A table EW wrote with <c>uuid</c> and <c>fixed</c> columns, which Spark reads as a string and a binary: Spark's
    /// sketch of each is EW's, which feeds a UUID as its text, as Spark does.
    /// </summary>
    [SkippableFact]
    public async Task UuidAndFixedColumns_AreSketchedAsSparkSketchesThem()
    {
        IcebergSpark.Require();
        const string table = "tstats_uuid";
        var id = new TableIdentifier(Namespace.Of("db"), table);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(id.Namespace);
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "u", IcebergType.Uuid, false),
            new NestedField(3, "fx", new FixedType(4), false),
        ]);
        await catalog.CreateTableAsync(id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(2));
        const int Count = 200;
        var ids = new Int64Array.Builder();
        var uuids = new byte[Count * 16];
        var fixeds = new byte[Count * 4];
        var validity = new ArrowBuffer.BitmapBuilder();
        for (int i = 0; i < Count; i++)
        {
            ids.Append(i);
            validity.Append(i % 10 != 0);
            Guid.Parse($"{i % 12:x8}-1234-4abc-8def-0123456789ab").ToByteArray().CopyTo(uuids, i * 16);
            System.Array.Reverse(uuids, i * 16, 4);
            System.Array.Reverse(uuids, i * 16 + 4, 2);
            System.Array.Reverse(uuids, i * 16 + 6, 2);
            BitConverter.GetBytes(i % 5 * 1000).CopyTo(fixeds, i * 4);
        }
        var arrow = IcebergArrowSchema.ToArrowSchema(schema);
        var nulls = Enumerable.Range(0, Count).Count(i => i % 10 == 0);
        var bitmap = validity.Build();
        var batch = new RecordBatch(arrow,
        [
            ids.Build(),
            new FixedSizeBinaryArray(new ArrayData(new A.FixedSizeBinaryType(16), Count, nulls, 0, [bitmap, new ArrowBuffer(uuids)])),
            new FixedSizeBinaryArray(new ArrayData(new A.FixedSizeBinaryType(4), Count, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(fixeds)])),
        ], Count);
        await new IcebergTable(catalog, id, catalog.Resolver).AppendAsync([batch]);

        var ew = await new ComputeTableStatistics(catalog.Resolver).ExecuteAsync(catalog, id);
        var ours = (await TableStatisticsFiles.ReadAsync(ew.Table.Metadata, catalog.Resolver)).ToDictionary(s => s.FieldId);
        Assert.Equal([200L, 12L, 5L], ours.Values.Select(s => s.Ndv));
        var spark = IcebergSpark.TableStats(_warehouse, table, [], compute: true);

        var theirs = Blobs(Assert.Single(spark.GetProperty("files").EnumerateArray())).ToList();
        Assert.Equal(ours.Keys, theirs.Select(b => b.Field));
        Assert.All(theirs, b => Assert.Equal(Normalized(b.Sketch), Normalized(ours[b.Field].Sketch.ToByteArray())));
    }

    private sealed record JavaBlob(int Field, string? Codec, long Ndv, double Estimate, byte[] Sketch);

    /// <summary>A file's blobs as Java reads them, with the <c>ndv</c> its metadata entry records.</summary>
    private static IEnumerable<JavaBlob> Blobs(JsonElement file)
    {
        var ndv = file.GetProperty("entries").EnumerateArray().ToDictionary(
            e => Assert.Single(e.GetProperty("fields").EnumerateArray()).GetInt32(),
            e => long.Parse(e.GetProperty("properties").GetProperty("ndv").GetString()!, CultureInfo.InvariantCulture));
        return file.GetProperty("blobs").EnumerateArray().Select(b =>
        {
            int field = Assert.Single(b.GetProperty("fields").EnumerateArray()).GetInt32();
            return new JavaBlob(field, b.GetProperty("codec").GetString(), ndv[field], b.GetProperty("estimate").GetDouble(),
                Hex(b.GetProperty("sketch").GetString()!));
        });
    }

    private static byte[] Hex(string hex) =>
        Enumerable.Range(0, hex.Length / 2).Select(i => Convert.ToByte(hex.Substring(2 * i, 2), 16)).ToArray();

    /// <summary>A compact sketch image with the sampling probability (bytes 12-15, present past one preamble long)
    /// cleared: datasketches-java 6 writes 1.0 there, current DataSketches 0.0, and readers ignore it.</summary>
    private static byte[] Normalized(byte[] image)
    {
        var copy = (byte[])image.Clone();
        if ((copy[0] & 0x3F) > 1)
            copy.AsSpan(12, 4).Clear();
        return copy;
    }
}
