// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Writing;

/// <summary>
/// Requiredness is enforced only where a value is present, and a <c>void</c> partition field needs no source column
/// (#1071 review).
/// </summary>
public sealed class IcebergDataFileWriterReviewTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "ew-icewrite-r-" + Guid.NewGuid().ToString("N").Substring(0, 8));
    private readonly StorageResolver _resolver;
    private readonly string _location;

    public IcebergDataFileWriterReviewTests()
    {
        Directory.CreateDirectory(_root);
        _resolver = TestResolvers.For(new LocalTableFileSystem(_root));
        _location = StorageLocation.Parse(_root).Combine("t").ToString();
    }

    public void Dispose()
    {
        if (Directory.Exists(_root))
            Directory.Delete(_root, recursive: true);
    }

    private async Task<DataFile> WriteOneAsync(TableMetadata table, RecordBatch batch)
    {
        await using var writer = new IcebergDataFileWriter(table, _resolver);
        await writer.WriteAsync(batch);
        return Assert.Single(await writer.CompleteAsync());
    }

    private static RecordBatch Batch(string name, IArrowArray array) =>
        new(new Apache.Arrow.Schema.Builder().Field(new Field(name, array.Data.DataType, true)).Build(), [array], array.Length);

    private static ArrowBuffer Bits(params bool[] bits)
    {
        var builder = new ArrowBuffer.BitmapBuilder();
        foreach (bool b in bits)
            builder.Append(b);
        return builder.Build();
    }

    [Fact]
    public async Task ARequiredFieldMayBeNullUnderANullOuterStruct()
    {
        // st struct<inner struct<x int required>>: row 1's st is null, so its inner (not null) and x (null) hold no
        // value.
        var schema = new Schema(0,
        [
            new NestedField(1, "st", new StructType(
            [
                new NestedField(2, "inner", new StructType([new NestedField(3, "x", IcebergType.Int, true)]), false),
            ]), false),
        ]);
        var innerType = new A.StructType([new Field("x", A.Int32Type.Default, true)]);
        var outerType = new A.StructType([new Field("inner", innerType, true)]);
        var x = new Int32Array.Builder().Append(1).AppendNull().Build();
        var inner = new StructArray(innerType, 2, [x], Bits(true, true), 0);
        var outer = new StructArray(outerType, 2, [inner], Bits(true, false), 1);

        var file = await WriteOneAsync(TableMetadata.Create(schema, location: _location), Batch("st", outer));
        Assert.Equal(2, file.RecordCount);

        // Where the outer struct is present, the null is refused.
        var present = new StructArray(outerType, 2, [inner], Bits(true, true), 0);
        await using var writer = new IcebergDataFileWriter(TableMetadata.Create(schema, location: _location), _resolver);
        var e = await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(Batch("st", present)).AsTask());
        Assert.Contains("st.inner.x", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARequiredElementOutsideASlicedListIsNoValue()
    {
        var schema = new Schema(0, [new NestedField(1, "ls", new ListType(2, IcebergType.Int, true), false)]);
        var lists = new ListArray.Builder(A.Int32Type.Default);
        var ints = (Int32Array.Builder)lists.ValueBuilder;
        lists.Append(); ints.AppendNull(); // [null], sliced away
        lists.Append(); ints.Append(1);
        lists.Append(); ints.Append(2); ints.Append(3);
        var all = lists.Build();
        var sliced = (ListArray)all.Slice(1, 2);

        var file = await WriteOneAsync(TableMetadata.Create(schema, location: _location), Batch("ls", sliced));
        Assert.Equal(2, file.RecordCount);

        await using var writer = new IcebergDataFileWriter(TableMetadata.Create(schema, location: _location), _resolver);
        var e = await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(Batch("ls", all)).AsTask());
        Assert.Contains("ls.element", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARequiredFieldMayBeMissingUnderAStructThatIsNullInEveryRow()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "st", new StructType(
            [
                new NestedField(2, "a", IcebergType.Int, false),
                new NestedField(3, "r", IcebergType.String, true),
            ]), false),
        ]);
        var type = new A.StructType([new Field("a", A.Int32Type.Default, true)]);
        var a = new Int32Array.Builder().AppendNull().AppendNull().Build();

        var file = await WriteOneAsync(TableMetadata.Create(schema, location: _location),
            Batch("st", new StructArray(type, 2, [a], Bits(false, false), 2)));
        Assert.Equal(2, file.RecordCount);

        await using var writer = new IcebergDataFileWriter(TableMetadata.Create(schema, location: _location), _resolver);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            writer.WriteAsync(Batch("st", new StructArray(type, 2, [a], Bits(false, true), 1))).AsTask());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARequiredFieldOfASlicedStructInAListIsCheckedAtItsOwnRows(bool nullInRange)
    {
        // ls list<struct<x int required>>, its struct values sliced: their first row (x=7) is cut off, so the list's
        // offsets count from the null, at logical value 0 and physical slot 1. It is in the first list's range, or in
        // none: an off-by-the-slice mask would read the lists' values as x=7, x=null or x=null, x=1 and decide wrongly
        // both ways (#1071 review).
        var schema = new Schema(0,
        [
            new NestedField(1, "ls", new ListType(2, new StructType([new NestedField(3, "x", IcebergType.Int, true)]), false), false),
        ]);
        var structType = new A.StructType([new Field("x", A.Int32Type.Default, true)]);
        var xs = new Int32Array.Builder().Append(7).AppendNull().Append(1).Append(2).Build();
        var structs = (StructArray)new StructArray(structType, 4, [xs], Bits(true, true, true, true), 0).Slice(1, 3);
        int[] offsets = nullInRange ? [0, 1, 3] : [1, 2, 3];
        var listType = new A.ListType(new Field("element", structType, true));
        var list = (ListArray)ArrowArrayFactory.BuildArray(new ArrayData(listType, 2, 0, 0,
            [Bits(true, true), new ArrowBuffer.Builder<int>().AppendRange(offsets).Build()], [structs.Data]));

        var table = TableMetadata.Create(schema, location: _location);
        if (nullInRange)
        {
            await using var writer = new IcebergDataFileWriter(table, _resolver);
            var e = await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(Batch("ls", list)).AsTask());
            Assert.Contains("ls.element.x", e.Message, StringComparison.Ordinal);
            // Refused before anything was written (not by the Parquet writer, which would fault the writer).
            await writer.WriteAsync(Batch("ls", (ListArray)list.Slice(1, 1)));
            Assert.Equal(1, Assert.Single(await writer.CompleteAsync()).RecordCount);
        }
        else
        {
            Assert.Equal(2, (await WriteOneAsync(table, Batch("ls", list))).RecordCount);
        }
    }

    [Fact]
    public async Task InterleavedPartitionsKeepAtMostTheAllowedFilesOpen()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "p", IcebergType.Int, false),
        ]);
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "p", Transform.Identity)]);
        var table = TableMetadata.Create(schema, spec, location: _location);
        RecordBatch Rows(int start, Func<int, int> partition)
        {
            var ids = new Int64Array.Builder();
            var ps = new Int32Array.Builder();
            for (int i = start; i < start + 10; i++)
            {
                ids.Append(i);
                ps.Append(partition(i));
            }

            return new RecordBatch(new Apache.Arrow.Schema.Builder()
                .Field(new Field("id", A.Int64Type.Default, false)).Field(new Field("p", A.Int32Type.Default, true)).Build(),
                [ids.Build(), ps.Build()], 10);
        }

        // Five partitions in every batch, two files open at once: each batch reopens partitions, so more files.
        IReadOnlyList<DataFile> files;
        await using (var writer = new IcebergDataFileWriter(table, _resolver, maxOpenFiles: 2))
        {
            for (int start = 0; start < 30; start += 10)
                await writer.WriteAsync(Rows(start, i => i % 5));
            files = await writer.CompleteAsync();
        }

        Assert.Equal(30, files.Sum(f => f.RecordCount));
        Assert.True(files.Count > 5, $"{files.Count} files");
        Assert.Equal(files.Count, files.Select(f => f.FilePath).Distinct().Count());

        // Clustered by partition, one file each.
        await using (var writer = new IcebergDataFileWriter(table, _resolver, maxOpenFiles: 2))
        {
            for (int p = 0; p < 5; p++)
                await writer.WriteAsync(Rows(p * 10, _ => p));
            files = await writer.CompleteAsync();
        }

        Assert.Equal(5, files.Count);
        Assert.All(files, f => Assert.Equal(10, f.RecordCount));
    }

    [Theory]
    [InlineData(3)]
    [InlineData(7)]
    public async Task EveryFileDescribesTheRowsItHolds(int maxOpenFiles)
    {
        // Rows of seven partitions in no order, small row groups and small files. With three files open, files are
        // closed early to open others; with seven, they roll as they fill. Either way each must carry its own partition,
        // count and bounds: the footer's for the long, the values' own for the string.
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "p", IcebergType.Int, false),
            new NestedField(3, "s", IcebergType.String, false),
        ]);
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "p", Transform.Identity)]);
        var table = TableMetadata.Create(schema, spec, location: _location, properties: new Dictionary<string, string>
        {
            ["write.parquet.row-group-size-bytes"] = "1024",
            ["write.target-file-size-bytes"] = "2048",
        });

        var random = new Random(1071);
        const int Total = 4000;
        IReadOnlyList<DataFile> files;
        await using (var writer = new IcebergDataFileWriter(table, _resolver, maxOpenFiles))
        {
            for (int start = 0; start < Total; start += 37)
            {
                int count = Math.Min(37, Total - start);
                var ids = new Int64Array.Builder();
                var ps = new Int32Array.Builder();
                var ss = new StringArray.Builder();
                for (int i = start; i < start + count; i++)
                {
                    ids.Append(i);
                    ps.Append(random.Next(7));
                    ss.Append(i.ToString("D6"));
                }

                await writer.WriteAsync(new RecordBatch(new Apache.Arrow.Schema.Builder()
                    .Field(new Field("id", A.Int64Type.Default, false)).Field(new Field("p", A.Int32Type.Default, true))
                    .Field(new Field("s", A.StringType.Default, true)).Build(),
                    [ids.Build(), ps.Build(), ss.Build()], count));
            }

            files = await writer.CompleteAsync();
        }

        Assert.True(files.Count > 7 * 2, $"{files.Count} files");
        var seen = new List<long>();
        var fs = new LocationFileSystem(_resolver);
        foreach (var file in files)
        {
            int partition = (int)Assert.Single(file.Partition!.Values).Value!;
            Assert.Contains("/p=" + partition + "/", file.FilePath);

            var ids = new List<long>();
            using (var reader = new ParquetFileReader(await fs.OpenReadAsync(file.FilePath), ownsFile: true))
            {
                await foreach (var batch in reader.ReadAllAsync())
                {
                    var idColumn = (Int64Array)batch.Column(0);
                    var pColumn = (Int32Array)batch.Column(1);
                    for (int i = 0; i < batch.Length; i++)
                    {
                        Assert.Equal(partition, pColumn.GetValue(i));
                        ids.Add(idColumn.GetValue(i)!.Value);
                    }
                }
            }

            Assert.Equal(ids.Count, file.RecordCount);
            Assert.Equal(ids.Count, file.ValueCounts![1]);
            Assert.Equal(ids.Min(), BitConverter.ToInt64(file.LowerBounds![1], 0));
            Assert.Equal(ids.Max(), BitConverter.ToInt64(file.UpperBounds![1], 0));
            Assert.Equal(partition, BitConverter.ToInt32(file.LowerBounds[2], 0));
            Assert.Equal(partition, BitConverter.ToInt32(file.UpperBounds[2], 0));
            Assert.Equal(ids.Min().ToString("D6"), System.Text.Encoding.UTF8.GetString(file.LowerBounds[3]));
            Assert.Equal(ids.Max().ToString("D6"), System.Text.Encoding.UTF8.GetString(file.UpperBounds[3]));
            seen.AddRange(ids);
        }

        Assert.Equal(Enumerable.Range(0, Total).Select(i => (long)i), seen.OrderBy(i => i));
    }

    [Fact]
    public async Task OpenRowGroupsTogetherHoldAtMostOneRowGroup()
    {
        // Sixteen partitions, each of whose rows stay well under a row group's 8 KiB; together they pass it, so the
        // largest open row group is written out early and files end up with several.
        var spec = new PartitionSpec(0, [new PartitionField(1, 1000, "id_b", Transform.Bucket(16))]);
        var table = TableMetadata.Create(WriterRows.Schema(), spec, location: _location,
            properties: new Dictionary<string, string> { ["write.parquet.row-group-size-bytes"] = "8192" });

        IReadOnlyList<DataFile> files;
        await using (var writer = new IcebergDataFileWriter(table, _resolver, maxOpenFiles: 16))
        {
            for (int start = 0; start < 320; start += 32)
                await writer.WriteAsync(WriterRows.Batch(start, 32));
            files = await writer.CompleteAsync();
        }

        Assert.Equal(16, files.Count);
        Assert.Equal(320, files.Sum(f => f.RecordCount));
        int rowGroups = files.Sum(f => f.SplitOffsets!.Count);
        Assert.True(rowGroups > files.Count, $"{rowGroups} row groups in {files.Count} files");
    }

    [Fact]
    public void AtLeastOneFileMustBeOpen() =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new IcebergDataFileWriter(TableMetadata.Create(WriterRows.Schema(), location: _location), _resolver, maxOpenFiles: 0));

    [Fact]
    public async Task AVoidFieldNeedsNoSourceColumn()
    {
        // A v1 table whose partition field p went void, and whose column p was then dropped.
        var before = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "p", IcebergType.String, false),
        ]);
        var after = new Schema(1, [new NestedField(1, "id", IcebergType.Long, true)]);
        var spec = new PartitionSpec(1, [new PartitionField(2, 1000, "p", Transform.Void)]);
        var table = TableMetadata.Create(after, spec, location: _location, formatVersion: 1) with
        {
            Schemas = [before, after],
        };

        var ids = new Int64Array.Builder().Append(1).Append(2).Build();
        var file = await WriteOneAsync(table,
            new RecordBatch(new Apache.Arrow.Schema.Builder().Field(new Field("id", A.Int64Type.Default, false)).Build(), [ids], 2));

        var value = Assert.Single(file.Partition!.Values);
        Assert.Null(value.Value);
        Assert.Equal(IcebergType.String, value.Type);
        Assert.Equal(_location + "/data/" + Path.GetFileName(file.FilePath), file.FilePath);
    }

    [Fact]
    public async Task ASingleSourceIdsPartitionFieldIsEvaluated()
    {
        // v3 may spell one source as "source-ids": [2]; only a field over several sources cannot be evaluated.
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "p", IcebergType.String, false),
        ]);
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "p", Transform.Identity, SourceIds: [2])]);
        var table = TableMetadata.Create(schema, spec, location: _location, formatVersion: 3);

        var ids = new Int64Array.Builder().Append(1).Append(2).Build();
        var ps = new StringArray.Builder().Append("a").Append("a").Build();
        var file = await WriteOneAsync(table, new RecordBatch(
            new Apache.Arrow.Schema.Builder()
                .Field(new Field("id", A.Int64Type.Default, false))
                .Field(new Field("p", A.StringType.Default, true))
                .Build(),
            [ids, ps], 2));

        Assert.Equal("a", Assert.Single(file.Partition!.Values).Value);
        Assert.Equal(_location + "/data/p=a/" + Path.GetFileName(file.FilePath), file.FilePath);

        var multi = table with
        {
            PartitionSpecs = [new PartitionSpec(0, [new PartitionField(1, 1000, "p", Transform.Identity, SourceIds: [1, 2])])],
        };
        Assert.Throws<NotSupportedException>(() => new IcebergDataFileWriter(multi, _resolver));
    }
}
