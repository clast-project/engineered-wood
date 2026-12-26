// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    /// <summary>
    /// Iceberg Java compares UUIDs by their signed halves, so it would skip a file whose bounds hold only as unsigned
    /// bytes (#1261). Here each row group has one value, on either side of the sign: Spark finds every row EW wrote.
    /// The second file's bounds hold in both orders, and Spark finds its rows with them.
    /// </summary>
    [SkippableFact]
    public async Task Spark_FindsEveryUuidEwWrote()
    {
        IcebergSpark.Require();
        var id = new TableIdentifier(Namespace.Of("db"), "uuids");
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(id.Namespace);
        var schema = new Schema(0,
            [new NestedField(1, "id", IcebergType.Long, false), new NestedField(2, "u", IcebergType.Uuid, false)]);
        await catalog.CreateTableAsync(id, schema, properties: new Dictionary<string, string>
        {
            ["format-version"] = "2", ["write.parquet.row-group-size-bytes"] = "1",
        });
        string[][] files =
        [
            ["10000000-0000-0000-0000-000000000000", "80000000-0000-0000-0000-000000000000"],
            ["01890000-0000-7000-8000-000000000001", "01890000-0001-7000-8000-000000000000"],
        ];
        var table = new IcebergTable(catalog, id, catalog.Resolver);
        for (int f = 0; f < files.Length; f++)
        {
            var bytes = files[f].SelectMany(u => IcebergAvroTypes.GuidToBigEndian(Guid.Parse(u))).ToArray();
            var batch = new RecordBatch(IcebergArrowSchema.ToArrowSchema(schema),
            [
                new Int64Array.Builder().Append(2 * f).Append(2 * f + 1).Build(),
                new Apache.Arrow.Arrays.FixedSizeBinaryArray(
                    new ArrayData(new A.FixedSizeBinaryType(16), 2, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)])),
            ], 2);
            var added = Assert.Single((await table.AppendAsync([batch])).AddedFiles);
            Assert.Equal(2, added.SplitOffsets!.Count);
            Assert.Equal(f == 1, added.LowerBounds!.ContainsKey(2));
        }

        string metadata = (await catalog.LoadTableAsync(id)).MetadataLocation!;
        for (int f = 0; f < files.Length; f++)
        {
            for (int i = 0; i < 2; i++)
            {
                var rows = IcebergSpark.ScanPath(metadata, $"u = '{files[f][i]}'").GetProperty("rows").EnumerateArray().ToList();
                Assert.True(rows.Count == 1, $"Spark found {rows.Count} rows for {files[f][i]}");
                Assert.Equal(2 * f + i, rows[0][0].GetInt64());
            }
        }
    }
}
