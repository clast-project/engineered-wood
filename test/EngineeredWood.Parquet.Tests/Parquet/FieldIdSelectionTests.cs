// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// Reading by Parquet <c>field_id</c> (<see cref="ColumnSelection.ByFieldIds"/>, #954 item 9): an id resolves to the
/// schema element that carries it at any depth, so a table format reads a renamed column by its id, a struct field
/// alone, or a column whose name holds a dot, none of which a list of names can say exactly.
/// </summary>
public class FieldIdSelectionTests : IDisposable
{
    private const string Key = "PARQUET:field_id";

    private readonly string _tempDir;

    public FieldIdSelectionTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-fieldidsel-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private static Dictionary<string, string> Id(int id) => new() { [Key] = id.ToString() };

    private const int Rows = 3;

    // 1: id int32; 2: name string; 10: s struct<11: x int32, 12: y int32>; 40: "s.x" int32, a top-level column whose
    // name is the struct leaf's dotted path; 20: l list<21: int32>.
    private static RecordBatch Batch(int duplicateOf = 0)
    {
        var structType = new StructType(
        [
            new Field("x", Int32Type.Default, nullable: true, Id(11)),
            new Field("y", Int32Type.Default, nullable: true, Id(12)),
        ]);
        var listType = new ListType(new Field("element", Int32Type.Default, nullable: true, Id(21)));
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int32Type.Default, nullable: false, Id(1)))
            .Field(new Field("name", StringType.Default, nullable: true, Id(duplicateOf == 0 ? 2 : duplicateOf)))
            .Field(new Field("s", structType, nullable: true, Id(10)))
            .Field(new Field("s.x", Int32Type.Default, nullable: true, Id(40)))
            .Field(new Field("l", listType, nullable: true, Id(20)))
            .Build();

        var structArray = new StructArray(
            structType, Rows,
            [Ints(10, 20, 30), Ints(11, 21, 31)],
            ArrowBuffer.Empty);
        var listArray = new ListArray(
            listType, Rows,
            new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(3).Append(3).Build(),
            Ints(7, 8, 9),
            ArrowBuffer.Empty);

        return new RecordBatch(
            schema,
            [
                Ints(1, 2, 3),
                new StringArray.Builder().Append("a").Append("b").Append("c").Build(),
                structArray,
                Ints(100, 200, 300),
                listArray,
            ],
            Rows);
    }

    private static Int32Array Ints(params int[] values)
    {
        var builder = new Int32Array.Builder();
        foreach (int v in values)
            builder.Append(v);
        return builder.Build();
    }

    private async Task<string> WriteAsync(RecordBatch? batch = null)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var file = new LocalSequentialFile(path);
        await using var writer = new ParquetFileWriter(file, ownsFile: false);
        await writer.WriteRowGroupAsync(batch ?? Batch());
        await writer.CloseAsync();
        return path;
    }

    private static async Task<RecordBatch> ReadAsync(string path, ColumnSelection columns)
    {
        await using var input = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(input, ownsFile: false);
        RecordBatch? result = null;
        await foreach (var batch in reader.ReadAllAsync(columns))
        {
            Assert.Null(result);
            result = batch;
        }
        return result!;
    }

    private static IEnumerable<string> Names(RecordBatch batch) => batch.Schema.FieldsList.Select(f => f.Name);

    // ---- Resolving an id ----------------------------------------------------------------------------------

    [Fact]
    public async Task FindFieldId_ResolvesAtAnyDepth_ToAnUnambiguousPath()
    {
        string path = await WriteAsync();
        await using var input = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(input, ownsFile: false);
        var schema = await reader.GetSchemaAsync();

        Assert.Equal(["id"], schema.FindFieldId(1)!.Path);
        Assert.Equal(["s"], schema.FindFieldId(10)!.Path);
        Assert.Equal(["s", "x"], schema.FindFieldId(11)!.Path);
        Assert.Equal(["s.x"], schema.FindFieldId(40)!.Path);
        Assert.Equal(21, schema.FindFieldId(21)!.FieldId);
        Assert.Equal("element", schema.FindFieldId(21)!.Name);
        Assert.Null(schema.FindFieldId(99));
        Assert.Empty(schema.Root.Path);
    }

    [Fact]
    public async Task AnIdTwoElementsCarry_IsRefused_WhenSelected()
    {
        string path = await WriteAsync(Batch(duplicateOf: 1));
        await using var input = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(input, ownsFile: false);
        var schema = await reader.GetSchemaAsync();

        Assert.Throws<ParquetFormatException>(() => schema.FindFieldId(1));
        await Assert.ThrowsAsync<ParquetFormatException>(
            async () => await reader.ReadRowGroupAsync(0, ColumnSelection.ByFieldIds([1])));

        // Ids that are unique still read.
        var batch = await reader.ReadRowGroupAsync(0, ColumnSelection.ByFieldIds([40]));
        Assert.Equal(["s.x"], Names(batch));
    }

    // ---- Reading by id -------------------------------------------------------------------------------------

    [Fact]
    public async Task TopLevelIds_ReadThoseColumns_InTheOrderNamed()
    {
        string path = await WriteAsync();
        var batch = await ReadAsync(path, ColumnSelection.ByFieldIds([2, 1]));

        Assert.Equal(["name", "id"], Names(batch));
        Assert.Equal([1, 2, 3], ((Int32Array)batch.Column(1)).Values.ToArray());
        Assert.Equal("1", batch.Schema.FieldsList[1].Metadata[Key]);
    }

    [Fact]
    public async Task AStructFieldsId_ReadsThatFieldAlone()
    {
        string path = await WriteAsync();
        var batch = await ReadAsync(path, ColumnSelection.ByFieldIds([12]));

        Assert.Equal(["s"], Names(batch));
        var s = (StructArray)batch.Column(0);
        var type = (StructType)s.Data.DataType;
        Assert.Equal(["y"], type.Fields.Select(f => f.Name));
        Assert.Equal([11, 21, 31], ((Int32Array)s.Fields[0]).Values.ToArray());
    }

    [Fact]
    public async Task AStructsId_AndOneOfItsFields_ReadTheStructOnce()
    {
        string path = await WriteAsync();
        var batch = await ReadAsync(path, ColumnSelection.ByFieldIds([11, 10]));

        Assert.Equal(["s"], Names(batch));
        Assert.Equal(["x", "y"], ((StructType)batch.Column(0).Data.DataType).Fields.Select(f => f.Name));
    }

    [Fact]
    public async Task AnIdIsNotADottedName()
    {
        string path = await WriteAsync();

        // The name "s.x" is the top-level column, and nothing names the struct's leaf of the same text.
        var byName = await ReadAsync(path, ColumnSelection.ByNames(["s.x"]));
        Assert.Equal(["s.x"], Names(byName));

        // By id, both are reachable.
        var leaf = await ReadAsync(path, ColumnSelection.ByFieldIds([11]));
        Assert.Equal(["s"], Names(leaf));
        Assert.Equal([10, 20, 30], ((Int32Array)((StructArray)leaf.Column(0)).Fields[0]).Values.ToArray());

        var column = await ReadAsync(path, ColumnSelection.ByFieldIds([40]));
        Assert.Equal(["s.x"], Names(column));
        Assert.Equal([100, 200, 300], ((Int32Array)column.Column(0)).Values.ToArray());
    }

    [Fact]
    public async Task AListElementsId_ReadsTheWholeList()
    {
        string path = await WriteAsync();
        var batch = await ReadAsync(path, ColumnSelection.ByFieldIds([21]));

        Assert.Equal(["l"], Names(batch));
        var list = (ListArray)batch.Column(0);
        Assert.Equal([7, 8, 9], ((Int32Array)list.Values).Values.ToArray());
        Assert.Equal(0, list.GetValueLength(2));
    }

    [Fact]
    public async Task AnIdTheFileLacks_IsSkipped()
    {
        string path = await WriteAsync();

        var some = await ReadAsync(path, ColumnSelection.ByFieldIds([99, 1]));
        Assert.Equal(["id"], Names(some));

        // None left: the rows still come back, without columns.
        var none = await ReadAsync(path, ColumnSelection.ByFieldIds([99]));
        Assert.Empty(Names(none));
        Assert.Equal(Rows, none.Length);
    }

    [Fact]
    public async Task EveryReadMethod_TakesASelection()
    {
        string path = await WriteAsync();
        await using var input = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(input, ownsFile: false);
        var ids = ColumnSelection.ByFieldIds([12, 1]);

        Assert.Equal(["s", "id"], Names(await reader.ReadRowGroupAsync(0, ids)));

        await foreach (var batch in reader.ReadRowGroupBatchesAsync(0, ids))
            Assert.Equal(["s", "id"], Names(batch));
        await foreach (var batch in reader.ReadRowRangesAsync(0, [new RowRange(1, 3)], ids))
        {
            Assert.Equal(["s", "id"], Names(batch));
            Assert.Equal([2, 3], ((Int32Array)batch.Column(1)).Values.ToArray());
        }
        await foreach (var positioned in reader.ReadWithPositionsAsync(null, ids))
            Assert.Equal(["s", "id"], Names(positioned.Batch));
        await foreach (var positioned in reader.ReadWithPositionsAsync(null, ids, skipRows: null, default))
            Assert.Equal(["s", "id"], Names(positioned.Batch));

        // One page index per leaf, in schema order within each id.
        var indexes = await reader.ReadPageIndexAsync(0, ColumnSelection.ByFieldIds([10, 1]));
        Assert.Equal(["s.x", "s.y", "id"], indexes.Select(i => string.Join(".", i.Path)));
    }

    [Fact]
    public async Task AllAndNames_ReadAsColumnNamesDo()
    {
        string path = await WriteAsync();

        Assert.Equal(["id", "name", "s", "s.x", "l"], Names(await ReadAsync(path, ColumnSelection.All)));
        Assert.Equal(["l", "id"], Names(await ReadAsync(path, ColumnSelection.ByNames(["l", "id"]))));
        Assert.True(default(ColumnSelection).IsAll);
        Assert.False(ColumnSelection.ByFieldIds([]).IsAll);
        Assert.False(ColumnSelection.ByNames([]).IsAll);
    }

    // ---- A selected read -----------------------------------------------------------------------------------

    private static async Task<List<(int[] Ids, string[] Fields)>> ReadSelectedAsync(string path, ParquetScan scan)
    {
        await using var input = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(input, ownsFile: false);
        var result = new List<(int[], string[])>();
        await foreach (var selected in reader.ReadSelectedAsync(scan))
        {
            using (selected)
            {
                var batch = selected.Batch;
                int idIndex = batch.Schema.GetFieldIndex("id");
                var ids = idIndex < 0 ? [] : ((Int32Array)batch.Column(idIndex)).Values.ToArray();
                result.Add((ids, Names(batch).ToArray()));
            }
        }
        return result;
    }

    private static RowFilter IdAbove(int value) => new(new RowPredicate(["id"], batch =>
    {
        var ids = (Int32Array)batch.Column(0);
        var builder = new BooleanArray.Builder();
        for (int i = 0; i < ids.Length; i++)
            builder.Append(ids.GetValue(i) > value);
        return builder.Build();
    }));

    [Fact]
    public async Task ASelectedRead_ById_MatchesTheSameReadByName()
    {
        string path = await WriteAsync();

        // Flat columns, with the predicate's column read and dropped.
        var byId = await ReadSelectedAsync(path, new ParquetScan { Selection = ColumnSelection.ByFieldIds([2]), RowFilter = IdAbove(1) });
        var byName = await ReadSelectedAsync(path, new ParquetScan { Columns = ["name"], RowFilter = IdAbove(1) });
        Assert.Equal(byName.Select(b => b.Fields), byId.Select(b => b.Fields));
        Assert.Equal(["name"], byId.Single().Fields);

        // The predicate's column projected too, by id, and kept.
        var kept = await ReadSelectedAsync(path, new ParquetScan { Selection = ColumnSelection.ByFieldIds([1, 12]), RowFilter = IdAbove(1) });
        Assert.Equal(["id", "s"], kept.Single().Fields);
        Assert.Equal([2, 3], kept.Single().Ids);
    }

    [Fact]
    public async Task ASelectedRead_RefusesAPredicateOnAColumnTheIdsReadInPart()
    {
        string path = await WriteAsync();
        var filter = new RowFilter(new RowPredicate(["s"], batch =>
        {
            var builder = new BooleanArray.Builder();
            for (int i = 0; i < batch.Length; i++)
                builder.Append(true);
            return builder.Build();
        }));

        await Assert.ThrowsAsync<ArgumentException>(() =>
            ReadSelectedAsync(path, new ParquetScan { Selection = ColumnSelection.ByFieldIds([11]), RowFilter = filter }));
    }

    // A list's length is 1, 2 and 0 in the fixture: keep the rows whose list is not empty.
    private static RowFilter ListNotEmpty() => new(new RowPredicate(["l"], batch =>
    {
        var list = (ListArray)batch.Column(0);
        var builder = new BooleanArray.Builder();
        for (int i = 0; i < list.Length; i++)
            builder.Append(list.GetValueLength(i) > 0);
        return builder.Build();
    }));

    [Fact]
    public async Task ASelectedRead_TakesAPredicateOnAListItReadsWhole_ThroughAnElement()
    {
        // An element's id, or its leaf's dotted path, reads the whole list, so a predicate on the list is answered
        // from it rather than refused as a partly read column (#1049 review).
        string path = await WriteAsync();
        string elementPath;
        await using (var input = new LocalRandomAccessFile(path))
        {
            using var reader = new ParquetFileReader(input, ownsFile: false);
            elementPath = string.Join(".", (await reader.GetSchemaAsync()).FindFieldId(21)!.Path);
        }

        foreach (var selection in new[] { ColumnSelection.ByFieldIds([1, 21]), ColumnSelection.ByNames(["id", elementPath]) })
        {
            var read = await ReadSelectedAsync(path, new ParquetScan { Selection = selection, RowFilter = ListNotEmpty() });
            Assert.Equal(["id", "l"], read.Single().Fields);
            Assert.Equal([1, 2], read.Single().Ids);
        }
    }

    [Fact]
    public void ScanColumns_AndSelection_AreOneSetting()
    {
        var byName = new ParquetScan { Columns = ["a"] };
        Assert.Equal(["a"], byName.Selection.Names!);

        var byId = new ParquetScan { Selection = ColumnSelection.ByFieldIds([3]) };
        Assert.Null(byId.Columns);
        Assert.Equal([3], byId.Selection.FieldIds!);

        Assert.True(new ParquetScan().Selection.IsAll);
        Assert.True(new ParquetScan { Columns = null }.Selection.IsAll);
    }
}
