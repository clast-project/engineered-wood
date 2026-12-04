// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// A column named by field id (<see cref="IcebergExpressions.Ref(int, string)"/>, a <see cref="BoundReference"/>) in a
/// read's filter, a DELETE's filter and an UPDATE's values (#1118): each used to plan and then fail reading the rows.
/// A reference whose name is not its field's, or whose id the schema does not have, is refused before anything is
/// committed, in planning as in the reader.
/// </summary>
public sealed class BoundReferenceTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-boundref-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public BoundReferenceTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    public static TheoryData<RowDeleteMode> Modes() => new() { RowDeleteMode.CopyOnWrite, RowDeleteMode.DeletionVector };

    private static readonly Expression Id = IcebergExpressions.Ref(1, "id");

    [Fact]
    public async Task APlainReadFiltersByABoundReference()
    {
        var table = await CreateAsync([1, 2, 3]);
        var metadata = (await _catalog.LoadTableAsync(_id)).Metadata;
        var plan = await new TableScan(metadata, _catalog.Resolver).Filter(Eq(Id, 2L)).PlanFilesAsync();
        var ids = new List<long>();
        await foreach (var batch in new IcebergTableReader(metadata, _catalog.Resolver).ReadAsync(plan))
        {
            using (batch)
                ids.AddRange(Enumerable.Range(0, batch.Length).Select(i => ((Int64Array)batch.Column("id")).GetValue(i)!.Value));
        }
        Assert.Equal([2L], ids);
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task DeleteFiltersByABoundReference(RowDeleteMode mode)
    {
        var table = await CreateAsync([1, 2, 3]);
        var result = await table.DeleteAsync(Eq(Id, 2L), mode);
        Assert.Equal(1L, result.RowsAffected);
        Assert.Equal(["1:v1", "3:v3"], await RowsAsync(result.Table));
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task UpdateFiltersByAndAssignsABoundReference(RowDeleteMode mode)
    {
        var table = await CreateAsync([1, 2, 3], withP: true);
        // A bare reference (a long stored in a string column) and one inside a function (#1118 measured abs, which
        // the Spark registry does not hold; negative fails the same way without the fix).
        var result = await table.UpdateAsync(Eq(Id, 1L), [("v", Id)], mode);
        Assert.Equal(1L, result.RowsAffected);
        result = await table.UpdateAsync(
            Eq(Id, 1L), [("p", new FunctionCall("negative", [IcebergExpressions.Ref(3, "p")]))], mode);
        Assert.Equal(1L, result.RowsAffected);
        Assert.Equal(["1:1 p=1", "2:v2 p=-2", "3:v3 p=-3"], await RowsAsync(result.Table));
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task ANestedColumnTakesABoundReferenceToAStructOfItsType(RowDeleteMode mode)
    {
        NestedField Struct(int id, string name, int first, string firstName) => new(id, name,
            new StructType([new NestedField(first, firstName, IcebergType.Int, false)]), false);
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, false),
            Struct(2, "s", 10, "a"), Struct(3, "t", 20, "a"), Struct(4, "u", 30, "b"),
        ]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        StructArray StructOf(string name, params int[] values) => new(
            new Apache.Arrow.Types.StructType([new Field(name, Apache.Arrow.Types.Int32Type.Default, true)]),
            values.Length, [new Int32Array.Builder().AppendRange(values).Build()], ArrowBuffer.Empty, 0);
        var s = StructOf("a", 1, 2);
        var t = StructOf("a", 7, 8);
        var u = StructOf("b", 9, 9);
        await table.AppendAsync([new RecordBatch(new Apache.Arrow.Schema(
        [
            new Field("id", Apache.Arrow.Types.Int64Type.Default, true),
            new Field("s", s.Data.DataType, true), new Field("t", t.Data.DataType, true), new Field("u", u.Data.DataType, true),
        ], null), [new Int64Array.Builder().Append(1).Append(2).Build(), s, t, u], 2)]);

        var result = await table.UpdateAsync(Eq(Id, 1L), [("s", IcebergExpressions.Ref(3, "t"))], mode);
        Assert.Equal(1L, result.RowsAffected);
        var plan = await new TableScan(result.Table.Metadata, _catalog.Resolver).PlanFilesAsync();
        var rows = new List<string>();
        await foreach (var batch in new IcebergTableReader(result.Table.Metadata, _catalog.Resolver).ReadAsync(plan))
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column("id");
                var a = (Int32Array)((StructArray)batch.Column("s")).Fields[0];
                for (int i = 0; i < batch.Length; i++)
                    rows.Add($"{ids.GetValue(i)}:{a.GetValue(i)}");
            }
        }
        Assert.Equal(["1:7", "2:2"], rows.OrderBy(r => r, StringComparer.Ordinal));

        // A struct of another shape is refused, named as the reference names it, as a path is.
        int before = await SnapshotCountAsync();
        var e = await Assert.ThrowsAsync<ArgumentException>(
            () => table.UpdateAsync(Eq(Id, 99L), [("s", IcebergExpressions.Ref(4, "u"))], mode));
        Assert.Contains("cannot store column 'u'", e.Message, StringComparison.Ordinal);
        // An unknown id or a mismatched name is refused when the values are bound, saying so.
        e = await Assert.ThrowsAsync<ArgumentException>(
            () => table.UpdateAsync(Eq(Id, 99L), [("s", IcebergExpressions.Ref(99, "t"))], mode));
        Assert.Contains("'t#99'", e.Message, StringComparison.Ordinal);
        e = await Assert.ThrowsAsync<ArgumentException>(
            () => table.UpdateAsync(Eq(Id, 99L), [("s", IcebergExpressions.Ref(3, "u"))], mode));
        Assert.Contains("field id 3, which is 't'", e.Message, StringComparison.Ordinal);
        Assert.Equal(before, await SnapshotCountAsync());
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task ATopLevelColumnWithADotInItsNameIsReadByItsId(RowDeleteMode mode)
    {
        // The DML read projects the filter's top-level columns: "a.b" is one column, not a's field b.
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "a.b", IcebergType.Long, false),
        ]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        await table.AppendAsync([new RecordBatch(new Apache.Arrow.Schema(
        [
            new Field("id", Apache.Arrow.Types.Int64Type.Default, true),
            new Field("a.b", Apache.Arrow.Types.Int64Type.Default, true),
        ], null), [new Int64Array.Builder().Append(1).Append(2).Build(), new Int64Array.Builder().Append(10).Append(20).Build()], 2)]);

        var result = await table.DeleteAsync(Eq(IcebergExpressions.Ref(2, "a.b"), 20L), mode);
        Assert.Equal(1L, result.RowsAffected);
    }

    [Fact]
    public async Task AnUnknownFieldIdIsRefusedNamingIt()
    {
        var table = await CreateAsync([1, 2, 3]);
        int before = await SnapshotCountAsync();
        var metadata = (await _catalog.LoadTableAsync(_id)).Metadata;
        var unknown = Eq(IcebergExpressions.Ref(99, "id"), 2L);

        var plan = await Assert.ThrowsAsync<UnboundReferenceException>(
            () => new TableScan(metadata, _catalog.Resolver).Filter(unknown).PlanFilesAsync().AsTask());
        Assert.Equal("id#99", plan.Name);
        Assert.Contains("field id 99", plan.Message, StringComparison.Ordinal);
        foreach (var mode in new[] { RowDeleteMode.CopyOnWrite, RowDeleteMode.DeletionVector })
        {
            await Assert.ThrowsAsync<UnboundReferenceException>(() => table.DeleteAsync(unknown, mode));
            await Assert.ThrowsAsync<UnboundReferenceException>(() => table.UpdateAsync(unknown, [("v", Lit("x"))], mode));
            var value = await Assert.ThrowsAsync<ArgumentException>(
                () => table.UpdateAsync(Eq(Id, 2L), [("v", IcebergExpressions.Ref(99, "id"))], mode));
            Assert.Contains("'id#99'", value.Message, StringComparison.Ordinal);
        }
        Assert.Equal(before, await SnapshotCountAsync());
    }

    [Fact]
    public async Task AReferenceWhoseNameIsNotItsFieldsIsRefused()
    {
        // Planning pruned files by the name (metrics) and by the id (partitions) before #1118, so Ref(3, "id") = 1
        // kept no file at all on this table, and Ref(1, "p") = 1 kept only the file holding p = 1.
        var spec = new PartitionSpec(0, [new PartitionField(3, 1000, "p", Transform.Identity)]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP: true), spec, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        await table.AppendAsync([RowLevelRows.Batch([(1, "a", 0), (2, "b", 0)])]);
        await table.AppendAsync([RowLevelRows.Batch([(3, "c", 1), (4, "d", 1)])]);
        int before = await SnapshotCountAsync();
        var metadata = (await _catalog.LoadTableAsync(_id)).Metadata;

        foreach (var filter in new[] { Eq(IcebergExpressions.Ref(3, "id"), 1L), Eq(IcebergExpressions.Ref(1, "p"), 1L) })
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(
                () => new TableScan(metadata, _catalog.Resolver).Filter(filter).PlanFilesAsync().AsTask());
            Assert.Contains("a bound reference's name must be its field's full name", e.Message, StringComparison.Ordinal);
            await Assert.ThrowsAsync<ArgumentException>(() => table.DeleteAsync(filter, RowDeleteMode.DeletionVector));
            await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(filter, [("v", Lit("x"))]));
        }
        // Names are compared case-sensitively, as paths are.
        await Assert.ThrowsAsync<ArgumentException>(() => table.DeleteAsync(Eq(IcebergExpressions.Ref(1, "ID"), 1L)));
        var value = await Assert.ThrowsAsync<ArgumentException>(
            () => table.UpdateAsync(Eq(Id, 1L), [("v", IcebergExpressions.Ref(3, "id"))]));
        Assert.Equal("assignments", value.ParamName);
        Assert.Contains("field id 3, which is 'p'", value.Message, StringComparison.Ordinal);
        Assert.Equal(before, await SnapshotCountAsync());

        // Matching names prune by both halves, and agree.
        var plan = await new TableScan(metadata, _catalog.Resolver).Filter(Eq(IcebergExpressions.Ref(3, "p"), 1)).PlanFilesAsync();
        Assert.Single(plan.Tasks);
        var deleted = await table.DeleteAsync(Eq(IcebergExpressions.Ref(1, "id"), 1L), RowDeleteMode.DeletionVector);
        Assert.Equal(["2:b p=0", "3:c p=1", "4:d p=1"], await RowsAsync(deleted.Table));
    }

    [Fact]
    public async Task ABoundReferenceToAFieldWhoseFullNameCollidesStillPrunesByItsOwnMetrics()
    {
        // Top-level "s.x" beside struct s's field x: both full names are "s.x", so planning keys their metrics on
        // aliases (#771). A reference bound to either id still prunes by that field's metrics, and reads its values.
        var schema = new Schema(0,
        [
            new NestedField(1, "s.x", IcebergType.Long, false),
            new NestedField(2, "s", new StructType([new NestedField(3, "x", IcebergType.Long, false)]), false),
        ]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        foreach (var (top, nested) in new[] { (1L, 10L), (2L, 20L) })
        {
            var s = new StructArray(
                new Apache.Arrow.Types.StructType([new Field("x", Apache.Arrow.Types.Int64Type.Default, true)]),
                1, [new Int64Array.Builder().Append(nested).Build()], ArrowBuffer.Empty, 0);
            await table.AppendAsync([new RecordBatch(new Apache.Arrow.Schema(
            [
                new Field("s.x", Apache.Arrow.Types.Int64Type.Default, true), new Field("s", s.Data.DataType, true),
            ], null), [new Int64Array.Builder().Append(top).Build(), s], 1)]);
        }
        var metadata = (await _catalog.LoadTableAsync(_id)).Metadata;

        async Task<long[]> TopLevelValues(Predicate filter)
        {
            var plan = await new TableScan(metadata, _catalog.Resolver).Filter(filter).PlanFilesAsync();
            Assert.Single(plan.Tasks); // the other file is pruned by the referenced field's bounds
            var values = new List<long>();
            await foreach (var batch in new IcebergTableReader(metadata, _catalog.Resolver).ReadAsync(plan))
            {
                using (batch)
                    values.AddRange(Enumerable.Range(0, batch.Length).Select(i => ((Int64Array)batch.Column(0)).GetValue(i)!.Value));
            }
            return [.. values];
        }

        Assert.Equal(new[] { 2L }, await TopLevelValues(Eq(IcebergExpressions.Ref(1, "s.x"), 2L)));
        Assert.Equal(new[] { 1L }, await TopLevelValues(Eq(IcebergExpressions.Ref(3, "s.x"), 10L)));
    }

    private async Task<IcebergTable> CreateAsync(long[] ids, bool withP = false)
    {
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP), PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        await table.AppendAsync([RowLevelRows.Batch(ids.Select(i => (i, (string?)("v" + i), withP ? (int?)(-(int)i) : null)))]);
        return table;
    }

    private async Task<int> SnapshotCountAsync() => (await _catalog.LoadTableAsync(_id)).Metadata.Snapshots.Count;

    private Task<List<string>> RowsAsync(Table table) => RowLevelRows.ReadAsync(table.Metadata, _catalog.Resolver, lineage: false);

    private static Predicate Eq(Expression column, long value) =>
        new ComparisonPredicate(column, ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(value)));

    private static Predicate Eq(Expression column, int value) =>
        new ComparisonPredicate(column, ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(value)));

    private static Expression Lit(string value) => new LiteralExpression(LiteralValue.Of(value));
}
