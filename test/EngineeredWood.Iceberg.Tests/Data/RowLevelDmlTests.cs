// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <see cref="IcebergTable.DeleteAsync"/> and <see cref="IcebergTable.UpdateAsync"/> beyond the Spark vectors
/// (<see cref="RowLevelSparkVectorTests"/>): how the mode and isolation level are chosen, the cases Spark was probed
/// on separately (#1107: a filter in the files' bounds that matches nothing, a row that moves partition, copy-on-write
/// over a DV and over v2 position deletes), the delete files a filtered plan leaves off, and the assignments' rules.
/// </summary>
public sealed class RowLevelDmlTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-rowdml-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public RowLevelDmlTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    private static readonly RowDeleteMode[] Modes = [RowDeleteMode.CopyOnWrite, RowDeleteMode.DeletionVector];

    public static TheoryData<int, RowDeleteMode> VersionsAndModes()
    {
        var data = new TheoryData<int, RowDeleteMode>();
        foreach (int v in new[] { 2, 3 })
            foreach (var mode in Modes)
                data.Add(v, mode);
        return data;
    }

    // ── Choosing the mode and the isolation level ──

    [Fact]
    public async Task TheModeIsTheTablesUnlessACallAsksForOne()
    {
        var table = await CreateAsync(3, new Dictionary<string, string> { ["write.delete.mode"] = "Merge-On-Read" }, [1, 2, 3]);
        Assert.Equal(RowDeleteMode.DeletionVector, (await table.DeleteAsync(Eq("id", 1))).Mode);
        Assert.Equal(RowDeleteMode.CopyOnWrite, (await table.DeleteAsync(Eq("id", 2), RowDeleteMode.CopyOnWrite)).Mode);
        // write.update.mode is not set: an UPDATE copies on write.
        Assert.Equal(RowDeleteMode.CopyOnWrite, (await table.UpdateAsync(Eq("id", 3), [("v", Lit("x"))])).Mode);
    }

    [Theory]
    [InlineData("write.delete.mode", "rewrite")]
    [InlineData("write.delete.isolation-level", "read-committed")]
    public async Task AnUnknownPropertyValueIsRefused(string key, string value)
    {
        var table = await CreateAsync(3, new Dictionary<string, string> { [key] = value }, [1, 2, 3]);
        int before = await SnapshotCountAsync();
        var e = await Assert.ThrowsAsync<ArgumentException>(() => table.DeleteAsync(Eq("id", 1)));
        Assert.Contains(key, e.Message);
        Assert.Equal(before, await SnapshotCountAsync());
    }

    [Fact]
    public async Task MergeOnReadNeedsFormatVersion2_CopyOnWriteDoesNot()
    {
        var table = await CreateAsync(1, null, [1, 2, 3]);
        int before = await SnapshotCountAsync();
        int files = Directory.EnumerateFiles(_warehouse, "*.parquet", SearchOption.AllDirectories).Count();
        // Refused up front, with a reason, before any file is written.
        var delete = await Assert.ThrowsAsync<NotSupportedException>(() => table.DeleteAsync(Eq("id", 2), RowDeleteMode.DeletionVector));
        var update = await Assert.ThrowsAsync<NotSupportedException>(
            () => table.UpdateAsync(Eq("id", 2), [("v", Lit("x"))], RowDeleteMode.DeletionVector));
        Assert.All(new[] { delete, update }, e => Assert.Contains("format version 1, which has no delete files", e.Message));
        Assert.Equal(files, Directory.EnumerateFiles(_warehouse, "*.parquet", SearchOption.AllDirectories).Count());
        Assert.Equal(before, await SnapshotCountAsync());
        Assert.Empty(Directory.EnumerateFiles(_warehouse, "*-deletes*", SearchOption.AllDirectories));

        var deleted = await table.DeleteAsync(Eq("id", 2));
        Assert.Equal((RowDeleteMode.CopyOnWrite, 1L), (deleted.Mode, deleted.RowsAffected));
        Assert.Equal(["1:v1", "3:v3"], await RowsAsync(deleted.Table, lineage: false));
    }

    // ── Spark's edge cases ──

    [Theory]
    [MemberData(nameof(VersionsAndModes))]
    public async Task AFilterInTheFilesBoundsThatMatchesNoRow_CommitsAnEmptyOverwrite(int formatVersion, RowDeleteMode mode)
    {
        var table = await CreateAsync(formatVersion, null, [1, 3]);
        foreach (bool update in new[] { false, true })
        {
            int before = await SnapshotCountAsync();
            var result = update
                ? await table.UpdateAsync(Eq("id", 2), [("v", Lit("x"))], mode)
                : await table.DeleteAsync(Eq("id", 2), mode);
            Assert.Equal((0L, 0, 0), (result.RowsAffected, result.AddedDataFiles.Count, result.AddedDeleteFiles.Count));
            Assert.Equal(before + 1, await SnapshotCountAsync());
            var summary = Summary(result);
            Assert.Equal(("overwrite", "0", "2"), (summary["operation"], summary["changed-partition-count"], summary["total-records"]));
            Assert.Equal(["1:v1", "3:v3"], await RowsAsync(result.Table, lineage: false));
        }
    }

    [Theory]
    [MemberData(nameof(VersionsAndModes))]
    public async Task AnUpdateOfThePartitionColumnMovesTheRow(int formatVersion, RowDeleteMode mode)
    {
        var spec = new PartitionSpec(0, [new PartitionField(3, 1000, "p", Transform.Identity)]);
        var table = await CreateAsync(formatVersion, null, [], spec);
        await table.AppendAsync([RowLevelRows.Batch([(1, "a", 0), (2, "b", 0), (3, "c", 1)])]);

        var result = await table.UpdateAsync(Eq("id", 1), [("p", new LiteralExpression(LiteralValue.Of(1)))], mode);
        Assert.Equal(1L, result.RowsAffected);
        Assert.Equal("2", Summary(result)["changed-partition-count"]);
        var moved = Assert.Single(result.AddedDataFiles, f => f.Partition!.Values.Any(v => Convert.ToInt64(v.Value) == 1));
        Assert.Equal(1L, moved.RecordCount);
        var rows = await RowsAsync(result.Table, lineage: formatVersion >= 3);
        long seq = result.Table.Metadata.LastSequenceNumber;
        Assert.Equal(formatVersion >= 3
            ? ["1:a p=1 [0," + seq + "]", "2:b p=0 [1,1]", "3:c p=1 [2,1]"]
            : ["1:a p=1", "2:b p=0", "3:c p=1"], rows);
    }

    [Fact]
    public async Task CopyOnWriteOverADeletionVector_RemovesTheDv()
    {
        var table = await CreateAsync(3, null, [1, 2, 3, 4]);
        var first = await table.DeleteAsync(Eq("id", 1), RowDeleteMode.DeletionVector);
        Assert.Single(first.AddedDeleteFiles);

        var second = await table.DeleteAsync(Eq("id", 2), RowDeleteMode.CopyOnWrite);
        var summary = Summary(second);
        Assert.Equal(("overwrite", "1", "0"), (summary["operation"], summary["removed-dvs"], summary["total-delete-files"]));
        Assert.Equal(["3:v3 [2,1]", "4:v4 [3,1]"], await RowsAsync(second.Table, lineage: true));
    }

    [Fact]
    public async Task CopyOnWriteOverV2PositionDeletes_LeavesThemAndKeepsTheirRowsDeleted()
    {
        var table = await CreateAsync(2, null, [1, 2, 3, 4]);
        await table.DeleteAsync(Eq("id", 1), RowDeleteMode.DeletionVector);

        var second = await table.DeleteAsync(Eq("id", 2), RowDeleteMode.CopyOnWrite);
        var summary = Summary(second);
        Assert.Equal(("overwrite", "1", "1"), (summary["operation"], summary["deleted-data-files"], summary["total-delete-files"]));
        Assert.Equal("2", summary["total-records"]);
        Assert.Equal(["3:v3", "4:v4"], await RowsAsync(second.Table, lineage: false));
    }

    [Theory]
    [MemberData(nameof(VersionsAndModes))]
    public async Task EveryRowOfAFile_UnderMergeOnRead_IsDeletedButTheFileStays(int formatVersion, RowDeleteMode mode)
    {
        // A filter the metrics cannot prove for every row (a function of v) takes the row-level path.
        var table = await CreateAsync(formatVersion, null, [1, 2]);
        var filter = new ComparisonPredicate(
            new FunctionCall("length", [new UnboundReference("v")]), ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(2)));
        var result = await table.DeleteAsync(filter, mode);
        Assert.Equal(2L, result.RowsAffected);
        var summary = Summary(result);
        if (mode == RowDeleteMode.CopyOnWrite)
        {
            Assert.Equal(("delete", "1"), (summary["operation"], summary["deleted-data-files"]));
            Assert.Empty(result.AddedDataFiles);
        }
        else
        {
            Assert.Equal(("delete", "1", "2"), (summary["operation"], summary["total-data-files"], summary["total-position-deletes"]));
            Assert.Equal(2L, Assert.Single(result.AddedDeleteFiles).RecordCount);
        }
        Assert.Empty(await RowsAsync(result.Table, lineage: false));
    }

    [Theory]
    [MemberData(nameof(VersionsAndModes))]
    public async Task ADeleteFileTheFilteredPlanLeavesOff_StillAppliesToTheRowsRead(int formatVersion, RowDeleteMode mode)
    {
        var table = await CreateAsync(formatVersion, null, [1, 2, 3, 5]);
        var loaded = await table.LoadAsync();
        var data = Assert.Single(await DataFilesAsync(loaded));
        await new RowDelta(_catalog.Resolver).AddDeletes(await EqualityDeleteAsync(loaded, data, 5)).CommitAsync(_catalog, _id);
        loaded = await table.LoadAsync();
        // The plan for id = 2 rules the equality delete of id 5 out by its metrics.
        var planned = Assert.Single((await new TableScan(loaded.Metadata, _catalog.Resolver).Filter(Eq("id", 2)).PlanFilesAsync()).Tasks);
        Assert.Empty(planned.Deletes);

        var result = await table.UpdateAsync(Eq("id", 2), [("v", Lit("x"))], mode);
        Assert.Equal(1L, result.RowsAffected);
        Assert.Equal(["1:v1", "2:x", "3:v3"], await RowsAsync(result.Table, lineage: false));
        var deleted = await table.DeleteAsync(Eq("id", 3), mode);
        Assert.Equal(["1:v1", "2:x"], await RowsAsync(deleted.Table, lineage: false));
    }

    [Fact]
    public async Task TheMetadataOnlyPathRemovesWholeFilesWithoutReadingThem()
    {
        var table = await CreateTwoFilesAsync(3, new Dictionary<string, string> { ["write.delete.mode"] = "merge-on-read" }, [1, 2], [10, 11]);
        var loaded = await table.LoadAsync();
        // A file it would have to read is missing: the metadata-only path never opens it.
        foreach (var file in await DataFilesAsync(loaded))
            File.Delete(LocalPath(file.FilePath));

        var result = await table.DeleteAsync(IcebergExpressions.GreaterThanOrEqual("id", 10L));
        Assert.Null(result.RowsAffected);
        Assert.Equal(RowDeleteMode.DeletionVector, result.Mode);
        var summary = Summary(result);
        Assert.Equal(("delete", "1", "2"), (summary["operation"], summary["deleted-data-files"], summary["deleted-records"]));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ABranchIsReadAndChangedAndMainIsNot(bool update)
    {
        var table = await CreateAsync(3, null, [1, 2]);
        // The branch is created from main's head, with a file main does not have.
        await table.AppendAsync([RowLevelRows.Batch([(10, "v10", null), (11, "v11", null)])], branch: "b");

        var filter = Eq("id", 10);
        var result = update
            ? await table.UpdateAsync(filter, [("v", Lit("x"))], RowDeleteMode.CopyOnWrite, branch: "b")
            : await table.DeleteAsync(filter, RowDeleteMode.DeletionVector, branch: "b");
        Assert.Equal(1L, result.RowsAffected);
        var metadata = result.Table.Metadata;
        Assert.Equal(result.SnapshotId, metadata.Refs["b"].SnapshotId);
        Assert.NotEqual(result.SnapshotId, metadata.CurrentSnapshotId);
        Assert.Equal(["1:v1", "2:v2"], await RowsAsync(result.Table, lineage: false));
        var branch = metadata with { CurrentSnapshotId = metadata.Refs["b"].SnapshotId };
        Assert.Equal(update ? ["1:v1", "2:v2", "10:x", "11:v11"] : ["1:v1", "2:v2", "11:v11"],
            await RowLevelRows.ReadAsync(branch, _catalog.Resolver, lineage: false));
        if (update)
            return;

        // A DELETE of the branch's whole file takes the metadata-only path, on the branch too.
        var whole = await table.DeleteAsync(IcebergExpressions.GreaterThanOrEqual("id", 10L), branch: "b");
        Assert.Null(whole.RowsAffected);
        metadata = whole.Table.Metadata;
        Assert.Equal(whole.SnapshotId, metadata.Refs["b"].SnapshotId);
        Assert.Equal(["1:v1", "2:v2"], await RowsAsync(whole.Table, lineage: false));
        Assert.Equal(["1:v1", "2:v2"], await RowLevelRows.ReadAsync(
            metadata with { CurrentSnapshotId = metadata.Refs["b"].SnapshotId }, _catalog.Resolver, lineage: false));
    }

    [Theory]
    [InlineData(RowDeleteMode.CopyOnWrite)]
    [InlineData(RowDeleteMode.DeletionVector)]
    public async Task ClockWordsAreReadOnceForTheWholeOperation(RowDeleteMode mode)
    {
        // Three files, so the values and the filter are evaluated three times. Each operation pins its instant at
        // 2001: a word it resolved names 2001, one left to the evaluator's per-batch fold names today.
        var table = await CreateTwoFilesAsync(3, null, [1, 2], [3, 4]);
        await table.AppendAsync([RowLevelRows.Batch([(5, "v5", null)])]);
        var now = new DateTimeOffset(2001, 2, 3, 4, 5, 6, TimeSpan.Zero);
        Expression Now() => new FunctionCall("cast", [new LiteralExpression(LiteralValue.Of("now")), Lit("TIMESTAMP")]);

        RowLevelOperation.TestNow.Value = now;
        try
        {
            var updated = await table.UpdateAsync(IcebergExpressions.GreaterThanOrEqual("id", 1L),
                [("v", new FunctionCall("cast", [Now(), Lit("STRING")]))], mode);
            Assert.Equal(5L, updated.RowsAffected);
            var values = (await RowsAsync(updated.Table, lineage: false)).Select(r => r.Substring(r.IndexOf(':') + 1)).ToList();
            Assert.Single(values.Distinct());
            Assert.StartsWith("2001-02-03", values[0]);

            // The filter too: before 2010 at the pinned instant, so ids 1 and 3 go.
            var before2010 = new ComparisonPredicate(Now(), ComparisonOperator.LessThan,
                new FunctionCall("cast", [Lit("2010-01-01 00:00:00"), Lit("TIMESTAMP")]));
            var deleted = await table.DeleteAsync(IcebergExpressions.And(before2010,
                IcebergExpressions.Or(Eq("id", 1), Eq("id", 3))), mode);
            Assert.Equal(2L, deleted.RowsAffected);
        }
        finally
        {
            RowLevelOperation.TestNow.Value = null;
        }
    }

    [Theory]
    [InlineData(RowDeleteMode.CopyOnWrite)]
    [InlineData(RowDeleteMode.DeletionVector)]
    public async Task AStructColumnTakesAStructOfItsType(RowDeleteMode mode)
    {
        // s and t have one shape (field ids aside); u names its first field differently. Each holds a fixed field,
        // which the evaluator sees as binary.
        NestedField Struct(int id, string name, int first, string firstName) => new(id, name,
            new StructType([new NestedField(first, firstName, IcebergType.Int, false), new NestedField(first + 1, "f", IcebergType.Fixed(2), false)]), false);
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, false),
            Struct(2, "s", 10, "a"), Struct(3, "t", 20, "a"), Struct(4, "u", 30, "b"),
        ]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        var fixedType = new Apache.Arrow.Types.FixedSizeBinaryType(2);
        StructArray StructOf(string firstName, int[] ints, byte[][] bytes)
        {
            var type = new Apache.Arrow.Types.StructType(
                [new Field(firstName, Apache.Arrow.Types.Int32Type.Default, true), new Field("f", fixedType, true)]);
            var f = new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(
                fixedType, bytes.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes.SelectMany(b => b).ToArray())]));
            return new StructArray(type, ints.Length, [new Int32Array.Builder().AppendRange(ints).Build(), f], ArrowBuffer.Empty, 0);
        }
        var s = StructOf("a", [1, 2], [[1, 1], [2, 2]]);
        var t = StructOf("a", [7, 8], [[7, 7], [8, 8]]);
        var u = StructOf("b", [9, 9], [[9, 9], [9, 9]]);
        await table.AppendAsync([new RecordBatch(new Apache.Arrow.Schema(
        [
            new Field("id", Apache.Arrow.Types.Int64Type.Default, true),
            new Field("s", s.Data.DataType, true), new Field("t", t.Data.DataType, true), new Field("u", u.Data.DataType, true),
        ], null), [new Int64Array.Builder().Append(1).Append(2).Build(), s, t, u], 2)]);

        async Task<List<string>> SAsync(Table at)
        {
            var plan = await new TableScan(at.Metadata, _catalog.Resolver).PlanFilesAsync();
            var rows = new List<string>();
            await foreach (var batch in new IcebergTableReader(at.Metadata, _catalog.Resolver).ReadAsync(plan))
            {
                using (batch)
                {
                    var ids = (Int64Array)batch.Column("id");
                    var st = (StructArray)batch.Column("s");
                    var a = (Int32Array)st.Fields[0];
                    var f = (Apache.Arrow.Arrays.FixedSizeBinaryArray)st.Fields[1];
                    for (int i = 0; i < batch.Length; i++)
                        rows.Add(st.IsNull(i) ? $"{ids.GetValue(i)}:null" : $"{ids.GetValue(i)}:{a.GetValue(i)},{string.Join(".", f.GetBytes(i).ToArray())}");
                }
            }
            return [.. rows.OrderBy(r => r, StringComparer.Ordinal)];
        }

        var same = await table.UpdateAsync(Eq("id", 2), [("s", new UnboundReference("s"))], mode);
        Assert.Equal(["1:1,1.1", "2:2,2.2"], await SAsync(same.Table));
        var other = await table.UpdateAsync(Eq("id", 1), [("s", new UnboundReference("t"))], mode);
        Assert.Equal(["1:7,7.7", "2:2,2.2"], await SAsync(other.Table));
        var cleared = await table.UpdateAsync(Eq("id", 2), [("s", new LiteralExpression(LiteralValue.Null))], mode);
        Assert.Equal(["1:7,7.7", "2:null"], await SAsync(cleared.Table));

        // A struct of another shape, or anything but a column or NULL, is refused, even when nothing matches.
        await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(Eq("id", 99), [("s", new UnboundReference("u"))], mode));
        await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(Eq("id", 99), [("s", Lit("x"))], mode));
    }

    [Fact]
    public async Task ANestedValueIsNotStoredInAStringColumn()
    {
        // Spark refuses array<string> to string (INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST), though it casts
        // an atomic value of any type to a string.
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "v", IcebergType.String, false),
            new NestedField(3, "tags", new ListType(4, IcebergType.String, false), false),
        ]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(2));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        var error = await Assert.ThrowsAsync<ArgumentException>(
            () => table.UpdateAsync(Eq("id", 1), [("v", new UnboundReference("tags"))]));
        Assert.Contains("CANNOT_SAFELY_CAST", error.Message);
        await table.UpdateAsync(Eq("id", 1), [("v", new UnboundReference("id"))]);
    }

    [Theory]
    [InlineData(false, RowDeleteMode.CopyOnWrite)]
    [InlineData(false, RowDeleteMode.DeletionVector)]
    [InlineData(true, RowDeleteMode.CopyOnWrite)]
    [InlineData(true, RowDeleteMode.DeletionVector)]
    public async Task TheIsolationLevelIsTheTablesUnlessACallAsksForOne(bool update, RowDeleteMode mode)
    {
        // The command's own property is snapshot; the other command's is serializable, and must not be read.
        string own = update ? "write.update.isolation-level" : "write.delete.isolation-level";
        string other = update ? "write.delete.isolation-level" : "write.update.isolation-level";
        var table = await CreateAsync(3, new Dictionary<string, string> { [own] = "SNAPSHOT", [other] = "serializable" }, [1, 2, 3]);

        // A rival appends a row the filter matches: snapshot isolation does not look at new data, serializable does.
        async Task<IcebergRowLevelResult> RunAsync(IsolationLevel? level)
        {
            var racing = new Commits.SnapshotProducerTests.RacingCatalog(_catalog,
                inner => new IcebergTable(inner, _id, _catalog.Resolver).AppendAsync([RowLevelRows.Batch([(2, "new", null)])]));
            var raced = new IcebergTable(racing, _id, _catalog.Resolver);
            return update
                ? await raced.UpdateAsync(Eq("id", 2), [("v", Lit("x"))], mode, level)
                : await raced.DeleteAsync(Eq("id", 2), mode, level);
        }

        await RunAsync(null);
        await Assert.ThrowsAsync<CommitValidationException>(() => RunAsync(IsolationLevel.Serializable));
    }

    [Fact]
    public async Task AFixedColumnIsCopiedAndAssignedAsItsOwnType()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "f", IcebergType.Fixed(3), false),
            new NestedField(3, "g", IcebergType.Fixed(3), false),
        ]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        var type = new Apache.Arrow.Types.FixedSizeBinaryType(3);
        IArrowArray Fixed(params byte[][] values)
        {
            var data = values.SelectMany(v => v).ToArray();
            return new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(type, values.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(data)]));
        }
        await table.AppendAsync([new RecordBatch(new Apache.Arrow.Schema(
            [new Field("id", Apache.Arrow.Types.Int64Type.Default, true), new Field("f", type, true), new Field("g", type, true)], null),
            [new Int64Array.Builder().Append(1).Append(2).Build(), Fixed([1, 1, 1], [2, 2, 2]), Fixed([7, 7, 7], [8, 8, 8])], 2)]);

        // f takes g's value (read as binary by the evaluator, stored back as fixed); row 1 is copied as it was.
        var result = await table.UpdateAsync(Eq("id", 2), [("f", new UnboundReference("g"))], RowDeleteMode.CopyOnWrite);
        Assert.Equal(1L, result.RowsAffected);
        var plan = await new TableScan(result.Table.Metadata, _catalog.Resolver).PlanFilesAsync();
        var rows = new List<string>();
        await foreach (var batch in new IcebergTableReader(result.Table.Metadata, _catalog.Resolver).ReadAsync(plan))
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column("id");
                var f = (Apache.Arrow.Arrays.FixedSizeBinaryArray)batch.Column("f");
                for (int i = 0; i < batch.Length; i++)
                    rows.Add($"{ids.GetValue(i)}:{string.Join(",", f.GetBytes(i).ToArray())}");
            }
        }
        Assert.Equal(["1:1,1,1", "2:8,8,8"], rows.OrderBy(r => r));

        // A binary value of another width does not fit.
        await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(Eq("id", 1),
            [("f", new LiteralExpression(LiteralValue.Of(new byte[] { 1, 2 })))]));
    }

    // ── Assignments ──

    [Theory]
    [MemberData(nameof(VersionsAndModes))]
    public async Task AssignmentsReadTheRowAsItWasAndConvertAsSparkStoresThem(int formatVersion, RowDeleteMode mode)
    {
        var spec = PartitionSpec.Unpartitioned;
        var table = await CreateAsync(formatVersion, null, [], spec, withP: true);
        await table.AppendAsync([RowLevelRows.Batch([(1, "a", 10), (2, "b", 20)])]);

        // id (long) takes p (int); p (int) takes id (long); v (string) takes id (long): each reads the row as it was.
        var result = await table.UpdateAsync(Eq("id", 2),
            [("id", new UnboundReference("p")), ("p", new UnboundReference("id")), ("v", new UnboundReference("id"))], mode);
        Assert.Equal(["1:a p=10", "20:2 p=2"], await RowsAsync(result.Table, lineage: false));

        // A null goes into any nullable column.
        result = await table.UpdateAsync(Eq("id", 1), [("v", new LiteralExpression(LiteralValue.Null))], mode);
        Assert.Equal(["1:null p=10", "20:2 p=2"], await RowsAsync(result.Table, lineage: false));
    }

    [Theory]
    [InlineData(RowDeleteMode.CopyOnWrite)]
    [InlineData(RowDeleteMode.DeletionVector)]
    public async Task ANullForARequiredColumnFailsOnlyWhenARowMatches(RowDeleteMode mode)
    {
        // Measured on Spark 4.1.2 + Iceberg 1.12: UPDATE t SET v = NULL on a NOT NULL column commits an empty snapshot
        // when no row matches, and fails with NOT_NULL_ASSERT_VIOLATION, committing nothing, when one does.
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "v", IcebergType.Int, true),
        ]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        await table.AppendAsync([new RecordBatch(new Apache.Arrow.Schema(
            [new Field("id", Apache.Arrow.Types.Int64Type.Default, true), new Field("v", Apache.Arrow.Types.Int32Type.Default, false)], null),
            [new Int64Array.Builder().Append(1).Append(2).Build(), new Int32Array.Builder().Append(10).Append(20).Build()], 2)]);
        var toNull = new[] { new ColumnAssignment("v", new LiteralExpression(LiteralValue.Null)) };

        int before = await SnapshotCountAsync();
        var none = await table.UpdateAsync(Eq("id", 99), toNull, mode);
        Assert.Equal(0L, none.RowsAffected);
        Assert.Equal(before + 1, await SnapshotCountAsync());

        await Assert.ThrowsAnyAsync<Exception>(() => table.UpdateAsync(Eq("id", 1), toNull, mode));
        Assert.Equal(before + 1, await SnapshotCountAsync());
    }

    [Fact]
    public async Task AnUndefinedModeOrIsolationLevelIsRefused()
    {
        var table = await CreateAsync(3, null, [1]);
        int before = await SnapshotCountAsync();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => table.DeleteAsync(Eq("id", 1), (RowDeleteMode)123));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => table.UpdateAsync(Eq("id", 1), [("v", Lit("x"))], (RowDeleteMode)123));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => table.DeleteAsync(Eq("id", 1), isolation: (IsolationLevel)123));
        Assert.Equal(before, await SnapshotCountAsync());
    }

    [Fact]
    public async Task AMistypedAssignmentIsRefusedBeforeAnyRowIsRead_EvenWhenNothingMatches()
    {
        var table = await CreateAsync(3, null, [], PartitionSpec.Unpartitioned, withP: true);
        await table.AppendAsync([RowLevelRows.Batch([(1, "a", 10)])]);
        int before = await SnapshotCountAsync();

        // Spark: INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST for a string into an int, and a boolean into a string is fine.
        var e = await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(Eq("id", 99), [("p", Lit("42"))]));
        Assert.Contains("'p'", e.Message);
        await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(Eq("id", 99),
            [("p", new LiteralExpression(LiteralValue.Of(true)))]));
        Assert.Equal(before, await SnapshotCountAsync());

        var ok = await table.UpdateAsync(Eq("id", 1), [("v", new LiteralExpression(LiteralValue.Of(true)))]);
        Assert.Equal(["1:true p=10"], await RowsAsync(ok.Table, lineage: false));
    }

    [Fact]
    public async Task AValueTheColumnCannotHoldOverflows()
    {
        var table = await CreateAsync(3, null, [], PartitionSpec.Unpartitioned, withP: true);
        await table.AppendAsync([RowLevelRows.Batch([(1, "a", 10)])]);
        int before = await SnapshotCountAsync();
        await Assert.ThrowsAsync<OverflowException>(
            () => table.UpdateAsync(Eq("id", 1), [("p", new LiteralExpression(LiteralValue.Of(3_000_000_000L)))]));
        Assert.Equal(before, await SnapshotCountAsync());
    }

    [Fact]
    public async Task BadAssignmentsAreRefused()
    {
        var table = await CreateAsync(3, null, [1]);
        await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(Eq("id", 1), []));
        await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(Eq("id", 1), [("nope", Lit("x"))]));
        // Column names are case-sensitive, as the filter's are.
        await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(Eq("id", 1), [("V", Lit("x"))]));
        await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(Eq("id", 1), [("v", Lit("x")), ("v", Lit("y"))]));
        await Assert.ThrowsAsync<ArgumentException>(() => table.UpdateAsync(Eq("id", 1), [("v", new UnboundReference("nope"))]));
        await Assert.ThrowsAsync<ArgumentNullException>(() => table.UpdateAsync(Eq("id", 1), null!));
        await Assert.ThrowsAsync<ArgumentNullException>(() => table.DeleteAsync(null!));
    }

    // ── Helpers ──

    private async Task<IcebergTable> CreateAsync(
        int formatVersion, IReadOnlyDictionary<string, string>? properties, long[] ids, PartitionSpec? spec = null, bool withP = false) =>
        await CreateFilesAsync(formatVersion, properties, ids.Length == 0 ? [] : [ids], spec, withP || spec is { Fields.Count: > 0 });

    private Task<IcebergTable> CreateTwoFilesAsync(int formatVersion, IReadOnlyDictionary<string, string>? properties, long[] first, long[] second) =>
        CreateFilesAsync(formatVersion, properties, [first, second], null, false);

    private async Task<IcebergTable> CreateFilesAsync(
        int formatVersion, IReadOnlyDictionary<string, string>? properties, long[][] files, PartitionSpec? spec, bool withP)
    {
        var all = TestCatalogs.FormatVersion(formatVersion).ToDictionary(kv => kv.Key, kv => kv.Value);
        foreach (var (k, v) in properties ?? new Dictionary<string, string>())
            all[k] = v;
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP), spec ?? PartitionSpec.Unpartitioned, properties: all);
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        foreach (var ids in files)
            await table.AppendAsync([RowLevelRows.Batch(ids.Select(i => (i, (string?)("v" + i), (int?)null)))]);
        return table;
    }

    private async Task<int> SnapshotCountAsync() => (await _catalog.LoadTableAsync(_id)).Metadata.Snapshots.Count;

    private Task<List<string>> RowsAsync(Table table, bool lineage) =>
        RowLevelRows.ReadAsync(table.Metadata, _catalog.Resolver, lineage);

    private static IReadOnlyDictionary<string, string> Summary(IcebergRowLevelResult result) =>
        result.Table.Metadata.Snapshots.Single(s => s.SnapshotId == result.SnapshotId).Summary;

    private async Task<List<DataFile>> DataFilesAsync(Table table) =>
        (await new TableScan(table.Metadata, _catalog.Resolver).PlanFilesAsync()).Tasks.Select(t => t.File).ToList();

    /// <summary>An equality-delete file of <c>id = <paramref name="id"/></c>, with the id's bounds as its metrics.</summary>
    private async Task<DataFile> EqualityDeleteAsync(Table table, DataFile data, long id)
    {
        string location = data.FilePath.Substring(0, data.FilePath.LastIndexOf('/')) + $"/eq-{id}-deletes.parquet";
        var batch = new RecordBatch(
            new Apache.Arrow.Schema([new Field("id", Apache.Arrow.Types.Int64Type.Default, true,
                [new KeyValuePair<string, string>("PARQUET:field_id", "1")])], null),
            [new Int64Array.Builder().Append(id).Build()], 1);
        var fs = new LocationFileSystem(_catalog.Resolver);
        await using (var writer = new ParquetFileWriter(await fs.CreateAsync(location)))
        {
            await writer.WriteBatchAsync(batch);
            await writer.CloseAsync();
        }
        byte[] bound = BitConverter.GetBytes(id);
        return new DataFile
        {
            Content = FileContent.EqualityDeletes,
            FilePath = location,
            FileFormat = FileFormat.Parquet,
            RecordCount = 1,
            FileSizeInBytes = new FileInfo(LocalPath(location)).Length,
            SpecId = data.SpecId,
            Partition = data.Partition,
            EqualityIds = [1],
            LowerBounds = new Dictionary<int, byte[]> { [1] = bound },
            UpperBounds = new Dictionary<int, byte[]> { [1] = bound },
        };
    }

    private string LocalPath(string location) =>
        Path.Combine(_warehouse, location.Substring(location.IndexOf("/db/", StringComparison.Ordinal) + 1));

    private static Predicate Eq(string column, long value) => IcebergExpressions.Equal(column, value);

    private static Expression Lit(string value) => new LiteralExpression(LiteralValue.Of(value));
}
