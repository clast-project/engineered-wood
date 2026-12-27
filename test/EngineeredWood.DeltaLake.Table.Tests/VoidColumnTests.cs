// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Schema;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;
using Ex = EngineeredWood.Expressions.Expressions;
using ArrowStruct = Apache.Arrow.Types.StructType;
using ArrowMap = Apache.Arrow.Types.MapType;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// #1195: a <c>void</c> column reads as an all-null Arrow <see cref="NullType"/> column, at any depth and whatever a
/// data file stores under its name, and a table with one takes metadata commits and deletion-vector deletes but no
/// data files. The tables are built by adding the void columns to a table that has rows, which leaves on disk what
/// Spark writes: a schema with the column and files without it (see <c>VoidColumnInteropTests</c> for Spark's own).
/// </summary>
public class VoidColumnTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"delta_void_{Guid.NewGuid():N}");

    public VoidColumnTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        if (Directory.Exists(_dir))
            Directory.Delete(_dir, recursive: true);
    }

    private static readonly ArrowStruct SType = new([new Field("a", Int32Type.Default, true)]);

    private static readonly Apache.Arrow.Schema Base = new(
        [new Field("id", Int64Type.Default, true), new Field("s", SType, true)], null);

    /// <summary>Ids 1..count. s is null for every id divisible by 3, and {a: null} for the other even ones.</summary>
    private static RecordBatch Rows(int count)
    {
        var id = new Int64Array.Builder();
        var a = new Int32Array.Builder();
        var valid = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int i = 1; i <= count; i++)
        {
            id.Append(i);
            if (i % 3 == 0 || i % 2 == 0) a.AppendNull(); else a.Append(i * 10);
            valid.Append(i % 3 != 0);
            if (i % 3 == 0) nulls++;
        }
        return new RecordBatch(Base, [id.Build(), new StructArray(SType, count, [a.Build()], valid.Build(), nulls)], count);
    }

    private static readonly EngineeredWood.Expressions.UnboundReference SV =
        EngineeredWood.Expressions.UnboundReference.FromParts(["s", "v"]);

    private static StructField Void(string name, bool nullable = true) =>
        new() { Name = name, Type = new PrimitiveType { TypeName = "void" }, Nullable = nullable };

    private async Task<DeltaTable> CreateAsync(
        ColumnMappingMode mapping = ColumnMappingMode.None, bool vectors = false, DeltaTableOptions? options = null,
        IReadOnlyDictionary<string, string>? configuration = null)
    {
        var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_dir), Base, options, columnMappingMode: mapping, enableDeletionVectors: vectors,
            configuration: configuration);
        await table.WriteAsync([Rows(6)]);
        await table.AddColumnAsync(Void("v"));
        await table.AddFieldAsync(["s"], new Field("v", NullType.Default, true));
        return table;
    }

    private static async Task<List<RecordBatch>> ReadAsync(DeltaTable table, DeltaReadOptions? options = null)
    {
        var result = new List<RecordBatch>();
        await foreach (var batch in table.ReadAsync(options ?? new DeltaReadOptions()))
            result.Add(batch);
        return result;
    }

    private static List<long> Ids(IEnumerable<RecordBatch> batches) => batches
        .SelectMany(b => ((Int64Array)b.Column("id")).Select(v => v!.Value)).OrderBy(v => v).ToList();

    private static async Task RefusedAsync(Func<Task> write)
    {
        var e = await Assert.ThrowsAsync<DeltaFormatException>(write);
        Assert.Equal(DeltaTableErrorCodes.VoidTypeDataWriteNotSupported, e.ErrorCode);
    }

    private int DataFiles() => Directory.GetFiles(_dir, "*.parquet", SearchOption.AllDirectories)
        .Count(f => !f.Contains("_delta_log"));

    [Theory]
    [InlineData(ColumnMappingMode.None)]
    [InlineData(ColumnMappingMode.Name)]
    [InlineData(ColumnMappingMode.Id)]
    public async Task TopLevelAndNested_ReadAsNull_AndTheStructKeepsItsNulls(ColumnMappingMode mapping)
    {
        await using (await CreateAsync(mapping)) { }
        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_dir));

        Assert.IsType<NullType>(table.ArrowSchema.GetFieldByName("v").DataType);
        foreach (var columns in new IReadOnlyList<string>?[] { null, ["v", "s", "id"], ["id", "s"] })
        {
            var batch = Assert.Single(await ReadAsync(table, new DeltaReadOptions { Columns = columns }));
            Assert.Equal(6, batch.Length);
            if (columns is null || columns.Contains("v"))
                Assert.Equal(6, Assert.IsType<NullArray>(batch.Column("v")).Length);

            var s = Assert.IsType<StructArray>(batch.Column("s"));
            Assert.Equal(["a", "v"], ((ArrowStruct)s.Data.DataType).Fields.Select(f => f.Name));
            Assert.IsType<NullArray>(s.Fields[1]);
            Assert.Equal([false, false, true, false, false, true], Enumerable.Range(0, 6).Select(s.IsNull));
            Assert.Equal(10, ((Int32Array)s.Fields[0]).GetValue(0));
        }

        var only = Assert.Single(await ReadAsync(table, new DeltaReadOptions { Columns = ["v"] }));
        Assert.Equal(6, Assert.IsType<NullArray>(Assert.Single(only.Arrays)).Length);
    }

    /// <summary>The file holds a <c>v</c> with values and no nulls. Neither they nor their statistics, the add's or the
    /// row groups', may reach the read.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AStoredColumnOfTheSameName_IsNotRead(bool filterRows)
    {
        var fs = new LocalTableFileSystem(_dir);
        var stored = new Apache.Arrow.Schema(
            [new Field("id", Int64Type.Default, true), new Field("v", Int64Type.Default, true),
             new Field("s", new ArrowStruct([new Field("v", Int64Type.Default, true)]), true)], null);
        await using var table = await DeltaTable.CreateAsync(fs, stored);
        var values = new Int64Array.Builder().Append(1).Append(2).Build();
        await table.WriteAsync([new RecordBatch(stored,
            [values, values, new StructArray(stored.FieldsList[2].DataType, 2, [values], ArrowBuffer.Empty)], 2)]);
        await table.SetSchemaAsync(new Apache.Arrow.Schema(
            [new Field("id", Int64Type.Default, true), new Field("v", NullType.Default, true),
             new Field("s", new ArrowStruct([new Field("v", NullType.Default, true)]), true)], null));

        var batch = Assert.Single(await ReadAsync(table));
        Assert.IsType<NullArray>(batch.Column("v"));
        Assert.IsType<NullArray>(((StructArray)batch.Column("s")).Fields[0]);

        async Task<List<long>> Where(EngineeredWood.Expressions.Predicate filter) =>
            Ids(await ReadAsync(table, new DeltaReadOptions { Filter = filter, FilterRows = filterRows }));

        Assert.Equal([1, 2], await Where(Ex.IsNull("v")));
        Assert.Equal([1, 2], await Where(Ex.IsNull(SV)));
        if (filterRows)
        {
            Assert.Empty(await Where(Ex.IsNotNull("v")));
            Assert.Empty(await Where(Ex.Equal("v", 1L)));
            Assert.Empty(await Where(Ex.IsNotNull(SV)));
        }
    }

    [Fact]
    public async Task ListsAndMapsOfVoid_KeepTheirLengths()
    {
        var fs = new LocalTableFileSystem(_dir);
        var list = new ListArray.Builder(Int32Type.Default);
        list.Append();
        ((Int32Array.Builder)list.ValueBuilder).Append(1).Append(2);
        list.AppendNull();
        var array = list.Build();
        var stored = new Apache.Arrow.Schema([new Field("l", array.Data.DataType, true)], null);
        await using var table = await DeltaTable.CreateAsync(fs, stored);
        await table.WriteAsync([new RecordBatch(stored, [array], 2)]);
        await table.SetSchemaAsync(new Apache.Arrow.Schema(
            [new Field("l", new ListType(new Field("element", NullType.Default, true)), true)], null));

        var read = (ListArray)Assert.Single(await ReadAsync(table)).Column("l");
        Assert.Equal(2, read.GetValueLength(0));
        Assert.IsType<NullType>(read.Data.Children[0].DataType);
        Assert.True(read.IsNull(1));
    }

    [Fact]
    public async Task AMapOfVoidValues_KeepsItsKeys_AndVoidKeysAreRefused()
    {
        var fs = new LocalTableFileSystem(_dir);
        var builder = new MapArray.Builder(new ArrowMap(StringType.Default, Int32Type.Default));
        builder.Append();
        ((StringArray.Builder)builder.KeyBuilder).Append("k");
        ((Int32Array.Builder)builder.ValueBuilder).Append(1);
        var map = builder.Build();
        var stored = new Apache.Arrow.Schema([new Field("m", map.Data.DataType, true)], null);
        await using var table = await DeltaTable.CreateAsync(fs, stored);
        await table.WriteAsync([new RecordBatch(stored, [map], 1)]);

        Task SetMap(IArrowType key, IArrowType value) => table.SetSchemaAsync(new Apache.Arrow.Schema(
            [new Field("m", new ArrowMap(new Field("key", key, false), new Field("value", value, true)), true)], null))
            .AsTask();

        await SetMap(StringType.Default, NullType.Default);
        var read = (MapArray)Assert.Single(await ReadAsync(table)).Column("m");
        Assert.Equal("k", ((StringArray)read.Keys).GetString(0));
        Assert.IsType<NullArray>(read.Values);

        // The entry has no key to come back under, and dropping it would be silent.
        await SetMap(NullType.Default, Int32Type.Default);
        var e = await Assert.ThrowsAsync<DeltaFormatException>(async () => await ReadAsync(table));
        Assert.Equal(DeltaTableErrorCodes.VoidMapKeyNotSupported, e.ErrorCode);
    }

    [Fact]
    public async Task EveryDataWriteIsRefused_AndLeavesNothing()
    {
        await using var table = await CreateAsync(
            configuration: new Dictionary<string, string> { ["delta.enableChangeDataFeed"] = "true" });
        long version = table.CurrentSnapshot.Version;
        int files = DataFiles();
        var file = new WrittenDataFile("x.parquet", 1, 1, null, null);

        Assert.False(table.SupportsExternalDataFileCommit);
        await RefusedAsync(async () => await table.WriteAsync([Rows(1)]));
        await RefusedAsync(async () => await table.WriteAsync([Rows(1)], DeltaWriteMode.Overwrite));
        await RefusedAsync(async () => await table.WriteDataFilesAsync([Rows(1)]));
        await RefusedAsync(async () => await table.CommitDataFilesAsync([file]));
        await RefusedAsync(async () => await table.WriteChangeDataFileAsync(Rows(1), "insert"));
        await RefusedAsync(async () => await table.UpdateAsync(First, b => b));
        await RefusedAsync(async () => await table.DeleteAsync(First, RowDeleteMode.CopyOnWrite));
        await RefusedAsync(async () => await table.MergeAsync([Rows(7)], new MergeOptions
        {
            Keys = ["id"], WhenMatched = [], WhenNotMatched = [MergeAction.InsertColumns("id")],
        }));
        await using (var transaction = table.StartTransaction())
        {
            await RefusedAsync(async () => await transaction.WriteAsync([Rows(1)]));
            await RefusedAsync(async () => await transaction.StageDataFilesAsync([file]));
            await RefusedAsync(() => { transaction.OpenDataFileWriter(); return Task.CompletedTask; });
        }

        Assert.Equal(version, table.CurrentSnapshot.Version);
        Assert.Equal(files, DataFiles());
    }

    private static BooleanArray First(RecordBatch batch)
    {
        var mask = new BooleanArray.Builder();
        for (int i = 0; i < batch.Length; i++)
            mask.Append(((Int64Array)batch.Column("id")).GetValue(i) == 1);
        return mask.Build();
    }

    [Fact]
    public async Task Compaction_IsRefused_OnlyWhenItWouldWrite()
    {
        await using (var one = await CreateAsync())
            Assert.Null(await one.CompactAsync());

        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_dir));
        await table.SetSchemaAsync(Base);
        await table.WriteAsync([Rows(2)]);
        await table.AddColumnAsync(Void("v"));
        await RefusedAsync(async () => await table.CompactAsync());
    }

    [Fact]
    public async Task CreateWithRows_IsRefused_AndCreatesNoTable()
    {
        var schema = new Apache.Arrow.Schema(
            [new Field("id", Int64Type.Default, true), new Field("v", NullType.Default, true)], null);
        var batch = new RecordBatch(schema, [new Int64Array.Builder().Append(1).Build(), new NullArray(1)], 1);
        await RefusedAsync(async () => await DeltaTable.CreateOrReplaceAsync(new LocalTableFileSystem(_dir), schema, [batch]));
        Assert.Empty(Directory.GetFiles(_dir, "*", SearchOption.AllDirectories));
    }

    [Fact]
    public async Task AVoidPartitionColumn_IsRefused()
    {
        var schema = new Apache.Arrow.Schema(
            [new Field("id", Int64Type.Default, true), new Field("v", NullType.Default, true)], null);
        var e = await Assert.ThrowsAsync<DeltaFormatException>(async () =>
            await DeltaTable.CreateAsync(new LocalTableFileSystem(_dir), schema, partitionColumns: ["v"]));
        Assert.Equal(DeltaTableErrorCodes.InvalidPartitionColumn, e.ErrorCode);
    }

    [Fact]
    public async Task CommitsWithoutDataFiles_AreAllowed()
    {
        await using (var table = await CreateAsync(ColumnMappingMode.Name, vectors: true))
        {
            await table.AlterTablePropertiesAsync(new Dictionary<string, string> { ["k"] = "x" });
            Assert.Equal(1, (await table.DeleteAsync(First)).RowsDeleted);
            await table.CheckpointAsync();
        }

        // From the checkpoint alone, and again after more commits.
        await using var reopened = await DeltaTable.OpenAsync(new LocalTableFileSystem(_dir));
        var batch = Assert.Single(await ReadAsync(reopened));
        Assert.Equal(5, Assert.IsType<NullArray>(batch.Column("v")).Length);
        Assert.Equal([2L, 3, 4, 5, 6], Ids([batch]));

        // v IS NULL holds in every row, so the file goes without being rewritten; an overwrite with no rows adds none.
        Assert.Equal(5, (await reopened.DeleteAsync(Ex.IsNull("v"))).RowsDeleted);
        Assert.Empty(Ids(await ReadAsync(reopened)));
        await reopened.WriteAsync([], DeltaWriteMode.Overwrite);
    }

    [Fact]
    public async Task DroppingTheVoidColumns_LiftsTheRefusal()
    {
        await using var table = await CreateAsync(ColumnMappingMode.Name);
        await table.DropColumnAsync("v");
        await RefusedAsync(async () => await table.WriteAsync([Rows(1)]));
        await table.DropFieldAsync(["s", "v"]);
        await table.WriteAsync([Rows(1)]);
        Assert.Equal(7, Ids(await ReadAsync(table)).Count);
    }

    [Fact]
    public async Task ChangeFeed_CarriesTheColumnAsNull()
    {
        await using var table = await CreateAsync(
            configuration: new Dictionary<string, string> { ["delta.enableChangeDataFeed"] = "true" });
        int rows = 0;
        await foreach (var batch in table.ReadChangesAsync(
            new DeltaChangeReadOptions { StartVersion = 0, EndVersion = table.CurrentSnapshot.Version }))
        {
            Assert.IsType<NullArray>(batch.Column("v"));
            rows += batch.Length;
        }
        Assert.Equal(6, rows);
    }

    /// <summary>A host that binds columns by name. Spark's statistics give a void column a nullCount, so they cannot
    /// be taken to mean the file holds it.</summary>
    private sealed class ByNameReader(ITableFileSystem fs) : IDataFileReader
    {
        public async IAsyncEnumerable<RecordBatch> ReadAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await using var file = await fs.OpenReadAsync(relativePath, cancellationToken);
            using var reader = new ParquetFileReader(file, ownsFile: false);
            await foreach (var b in reader.ReadAllAsync(columnNames: physicalColumns, cancellationToken: cancellationToken))
                yield return b;
        }
    }

    [Fact]
    public async Task TheCodecSeam_IsNeverAskedForAVoidColumn()
    {
        await using (await CreateAsync()) { }
        // The nullCount Spark writes for v.
        string commit = Path.Combine(_dir, "_delta_log", "00000000000000000001.json");
        string text = File.ReadAllText(commit);
        string edited = text.Replace("\\\"nullCount\\\":{", "\\\"nullCount\\\":{\\\"v\\\":6,")
            .Replace("\\u0022nullCount\\u0022:{", "\\u0022nullCount\\u0022:{\\u0022v\\u0022:6,");
        Assert.NotEqual(text, edited);
        File.WriteAllText(commit, edited);
        foreach (string crc in Directory.GetFiles(Path.Combine(_dir, "_delta_log"), "*.crc"))
            File.Delete(crc);

        var fs = new LocalTableFileSystem(_dir);
        await using var table = await DeltaTable.OpenAsync(fs, new DeltaTableOptions { DataFileReader = new ByNameReader(fs) });
        foreach (var columns in new IReadOnlyList<string>?[] { null, ["id", "v"] })
        {
            var batch = Assert.Single(await ReadAsync(table, new DeltaReadOptions { Columns = columns }));
            Assert.Equal(6, Assert.IsType<NullArray>(batch.Column("v")).Length);
        }
    }

    [Fact]
    public void TheTypeRoundTrips_AndItsNameIgnoresCase()
    {
        const string Json = """{"type":"struct","fields":[{"name":"a","type":"VOID","nullable":true,"metadata":{}},{"name":"l","type":{"type":"array","elementType":"void","containsNull":true},"nullable":true,"metadata":{}}]}""";
        var schema = DeltaSchemaSerializer.Parse(Json);
        string normalized = Json.Replace("VOID", "void");
        Assert.Equal(normalized, DeltaSchemaSerializer.Serialize(schema));
        Assert.Equal(normalized, DeltaSchemaSerializer.Serialize(
            SchemaConverter.FromArrowSchema(SchemaConverter.ToArrowSchema(schema))));
    }
}
