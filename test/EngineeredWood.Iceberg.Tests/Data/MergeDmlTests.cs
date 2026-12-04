// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;
using A = Apache.Arrow.Types;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <see cref="IcebergTable.MergeAsync"/> beyond the Spark vectors (<see cref="MergeSparkVectorTests"/>) and the races
/// (<see cref="MergeConcurrencyTests"/>): how the mode and isolation level are chosen, the cardinality check, empty
/// matches, the files left alone, an insert-only MERGE, clock words, bound references, key-range pruning, typing and the
/// options' rules (#1108).
/// </summary>
public sealed class MergeDmlTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-merge-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public MergeDmlTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    public static TheoryData<int, RowDeleteMode> VersionsAndModes()
    {
        var data = new TheoryData<int, RowDeleteMode>();
        foreach (int v in new[] { 2, 3 })
            foreach (var mode in new[] { RowDeleteMode.CopyOnWrite, RowDeleteMode.DeletionVector })
                data.Add(v, mode);
        return data;
    }

    private static readonly MergeOptions Upsert = new()
    {
        Keys = ["id"],
        WhenMatched = [MergeAction.UpdateSet(("v", S("v")))],
        WhenNotMatched = [MergeAction.Insert],
    };

    // ── Choosing the mode and the isolation level ──

    [Fact]
    public async Task TheModeIsWriteMergeModeUnlessTheOptionsAskForOne()
    {
        var table = await CreateAsync(3, new Dictionary<string, string>
        {
            ["write.merge.mode"] = "Merge-On-Read",
            ["write.update.mode"] = "copy-on-write",
            ["write.delete.mode"] = "copy-on-write",
        }, [1, 2, 3]);
        Assert.Equal(RowDeleteMode.DeletionVector, (await table.MergeAsync([Source((1, "x"))], Upsert)).Mode);
        var asked = With(Upsert, RowDeleteMode.CopyOnWrite);
        Assert.Equal(RowDeleteMode.CopyOnWrite, (await table.MergeAsync([Source((2, "y"))], asked)).Mode);
        // Neither write.update.mode nor write.delete.mode applies to a MERGE.
        var plain = await CreateAsync(3, new Dictionary<string, string> { ["write.update.mode"] = "merge-on-read" }, [], name: "u");
        Assert.Equal(RowDeleteMode.CopyOnWrite, (await plain.MergeAsync([Source((1, "x"))], Upsert)).Mode);
    }

    [Theory]
    [InlineData("write.merge.mode", "rewrite")]
    [InlineData("write.merge.isolation-level", "read-committed")]
    public async Task AnUnknownPropertyValueIsRefused(string key, string value)
    {
        var table = await CreateAsync(3, new Dictionary<string, string> { [key] = value }, [1, 2, 3]);
        int before = await SnapshotCountAsync();
        var e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Source((1, "x"))], Upsert));
        Assert.Contains(key, e.Message);
        Assert.Equal(before, await SnapshotCountAsync());
    }

    [Fact]
    public async Task TheIsolationLevelIsWriteMergeIsolationLevel()
    {
        // At snapshot isolation a rival's new row with a source key is not a conflict; the table's property says so, and
        // an explicit level overrides it. (MergeConcurrencyTests covers each level against each rival.)
        foreach (var (property, asked, commits) in new (string?, IsolationLevel?, bool)[]
        {
            (null, null, false), ("snapshot", null, true), ("snapshot", IsolationLevel.Serializable, false),
            ("serializable", IsolationLevel.Snapshot, true),
        })
        {
            string name = "iso" + Guid.NewGuid().ToString("N").Substring(0, 6);
            var props = property is null ? null : new Dictionary<string, string> { ["write.merge.isolation-level"] = property };
            var setup = await CreateAsync(3, props, [1, 2, 3], name: name);
            var id = new TableIdentifier(Namespace.Of("db"), name);
            var racing = new Commits.SnapshotProducerTests.RacingCatalog(_catalog, async inner =>
                await new IcebergTable(inner, id, _catalog.Resolver).AppendAsync([RowLevelRows.Batch([(2, "rival", null)])]));
            var table = new IcebergTable(racing, id, _catalog.Resolver);
            var merge = () => table.MergeAsync([Source((2, "x"))], Upsert, asked);
            if (commits)
                await merge();
            else
                await Assert.ThrowsAsync<CommitValidationException>(merge);
        }
    }

    [Fact]
    public async Task MergeOnReadNeedsFormatVersion2_ButAnInsertOnlyMergeDoesNot()
    {
        var table = await CreateAsync(1, new Dictionary<string, string> { ["write.merge.mode"] = "merge-on-read" }, [1, 2, 3]);
        int before = await SnapshotCountAsync();
        var e = await Assert.ThrowsAsync<NotSupportedException>(() => table.MergeAsync([Source((1, "x"))], Upsert));
        Assert.Contains("format version 1, which has no delete files", e.Message);
        Assert.Equal(before, await SnapshotCountAsync());

        // An insert-only MERGE removes nothing, so the mode does not matter.
        var inserted = await table.MergeAsync(
            [Source((1, "x"), (4, "y"))], new MergeOptions { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] });
        Assert.Equal(["1:v1", "2:v2", "3:v3", "4:y"], await RowsAsync(inserted.Table, lineage: false));
        // And copy-on-write works on v1.
        var updated = await table.MergeAsync([Source((2, "z"))], With(Upsert, RowDeleteMode.CopyOnWrite));
        Assert.Equal(["1:v1", "2:z", "3:v3", "4:y"], await RowsAsync(updated.Table, lineage: false));
    }

    [Fact]
    public async Task SchemaEvolutionIsNotSupportedYet()
    {
        var table = await CreateAsync(3, null, [1]);
        int before = await SnapshotCountAsync();
        var options = new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.Update], WhenNotMatched = [MergeAction.Insert], MergeSchema = true,
        };
        var e = await Assert.ThrowsAsync<NotSupportedException>(() => table.MergeAsync([Source((1, "x"))], options));
        Assert.Contains("issues/1121", e.Message);
        Assert.Equal(before, await SnapshotCountAsync());
    }

    // ── Cardinality ──

    [Theory]
    [MemberData(nameof(VersionsAndModes))]
    public async Task TwoSourceRowsMatchingOneTargetRowAreRefused_WhateverTheConditions(int formatVersion, RowDeleteMode mode)
    {
        var table = await CreateAsync(formatVersion, null, [1, 2, 3]);
        int before = await SnapshotCountAsync();
        int files = DataFileCount();
        foreach (var options in new[]
        {
            Upsert,
            // A condition no row meets is not looked at: Spark counts the ON matches alone.
            new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Delete.When(X.Equal(S("v"), Lit("never")))] },
            new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Delete.When(X.Equal(S("v"), Lit("never"))), MergeAction.Delete] },
            new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Update] },
        })
        {
            var e = await Assert.ThrowsAsync<MergeCardinalityException>(
                () => table.MergeAsync([Source((2, "a"), (2, "b"))], With(options, mode)));
            Assert.Equal("MERGE_CARDINALITY_VIOLATION", e.ErrorClass);
            Assert.StartsWith("MERGE_CARDINALITY_VIOLATION: ", e.Message);
        }
        Assert.Equal(before, await SnapshotCountAsync());
        Assert.Equal(files, DataFileCount());
    }

    [Theory]
    [MemberData(nameof(VersionsAndModes))]
    public async Task OnlyNoMatchedClauseOrOneUnconditionalDeleteMayMatchARowTwice(int formatVersion, RowDeleteMode mode)
    {
        var table = await CreateAsync(formatVersion, null, [1, 2, 3]);
        var duplicates = Source((2, "a"), (2, "b"), (5, "c"), (5, "d"));

        // Insert-only: both unmatched source rows with key 5 are inserted, as Spark's anti-join inserts them.
        var inserted = await table.MergeAsync(
            [duplicates], With(new MergeOptions { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] }, mode));
        Assert.Equal(["1:v1", "2:v2", "3:v3", "5:c", "5:d"], await RowsAsync(inserted.Table, lineage: false));

        // Not-matched-by-source only: Spark exempts it. (Spark's copy-on-write then writes the twice-matched target row
        // twice, measured on #1108; EW keeps it once.)
        var sourceless = await table.MergeAsync(
            [Source((2, "a"), (2, "b"))],
            With(new MergeOptions { Keys = ["id"], WhenNotMatchedBySource = [MergeAction.Delete.When(IcebergExpressions.Equal("id", 5L))] }, mode));
        Assert.Equal(["1:v1", "2:v2", "3:v3"], await RowsAsync(sourceless.Table, lineage: false));

        // One unconditional delete: the row goes once.
        var deleted = await table.MergeAsync(
            [duplicates], With(new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Delete] }, mode));
        Assert.Equal(1L, deleted.Metrics.NumTargetRowsMatchedDeleted);
        Assert.Equal(["1:v1", "3:v3"], await RowsAsync(deleted.Table, lineage: false));
    }

    [Fact]
    public async Task ARowWithANullKeyMatchesNothing()
    {
        var table = await CreateAsync(3, null, []);
        await table.AppendAsync([NullableIds((1, "a"), (null, "null target"))]);
        var result = await table.MergeAsync([NullableIds((null, "null source"), (1, "x"))], Upsert);
        Assert.Equal((1L, 1L), (result.Metrics.NumTargetRowsMatchedUpdated, result.Metrics.NumTargetRowsInserted));
        var ids = await ReadAsync(result.Table, "v");
        Assert.Equal(["null source", "null target", "x"], ids.OrderBy(v => v, StringComparer.Ordinal));
    }

    // ── Empty matches, files left alone ──

    [Theory]
    [MemberData(nameof(VersionsAndModes))]
    public async Task AMergeThatChangesNothingCommitsAnEmptySnapshot(int formatVersion, RowDeleteMode mode)
    {
        var table = await CreateAsync(formatVersion, null, [1, 2, 3]);
        int before = await SnapshotCountAsync();
        var matched = await table.MergeAsync(
            [Source((9, "x"))], With(new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Delete] }, mode));
        Assert.Equal("overwrite", Summary(matched)["operation"]);
        var insertOnly = await table.MergeAsync(
            [Source((1, "x"))], With(new MergeOptions { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] }, mode));
        Assert.Equal("append", Summary(insertOnly)["operation"]);
        var noSource = await table.MergeAsync([], With(Upsert, mode));
        Assert.Equal("overwrite", Summary(noSource)["operation"]);
        foreach (var result in new[] { matched, insertOnly, noSource })
        {
            Assert.Equal((0, 0), (result.AddedDataFiles.Count, result.AddedDeleteFiles.Count));
            Assert.Equal("0", Summary(result)["changed-partition-count"]);
        }
        Assert.Equal(before + 3, await SnapshotCountAsync());
        Assert.Equal(["1:v1", "2:v2", "3:v3"], await RowsAsync(noSource.Table, lineage: false));
    }

    [Theory]
    [MemberData(nameof(VersionsAndModes))]
    public async Task AFileWithAMatchedRowNoClauseChanges_IsLeftAlone(int formatVersion, RowDeleteMode mode)
    {
        // Decided on #1108: only a file with a changed row is rewritten or given a delete file. (Spark's copy-on-write
        // rewrites every file with an ON match, to the same rows and lineage.)
        var table = await CreateTwoFilesAsync(formatVersion, [1, 2, 3], [10, 11]);
        var options = new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("v", S("v"))).When(X.Equal(S("v"), Lit("change")))],
        };
        var result = await table.MergeAsync([Source((2, "keep"), (10, "change"))], With(options, mode));
        Assert.Equal(1L, result.Metrics.NumTargetRowsMatchedUpdated);
        Assert.Equal(mode == RowDeleteMode.CopyOnWrite ? 1L : 0L, result.Metrics.NumTargetFilesRemoved);
        Assert.Equal(mode == RowDeleteMode.CopyOnWrite ? 1L : 0L, result.Metrics.NumTargetRowsCopied); // 11, not 1 or 3
        Assert.Equal(mode == RowDeleteMode.CopyOnWrite ? 0 : 1, result.AddedDeleteFiles.Count);
        Assert.Equal(["1:v1", "2:v2", "3:v3", "10:change", "11:v11"], await RowsAsync(result.Table, lineage: false));
    }

    // ── Insert-only, lineage ──

    [Fact]
    public async Task AnInsertOnlyMergeIsAnAppendWithoutLineageColumns()
    {
        var table = await CreateAsync(3, null, [1, 2]);
        var result = await table.MergeAsync(
            [Source((2, "x"), (5, "y"))], new MergeOptions { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] });
        Assert.Equal("append", Summary(result)["operation"]);
        var file = Assert.Single(result.AddedDataFiles);
        Assert.False(await HasColumnAsync(file, "_row_id"));
        Assert.False(await HasColumnAsync(file, "_last_updated_sequence_number"));
        long seq = result.Table.Metadata.LastSequenceNumber;
        Assert.Equal(["1:v1 [0,1]", "2:v2 [1,1]", $"5:y [2,{seq}]"], await RowsAsync(result.Table, lineage: true));
    }

    [Theory]
    [InlineData(RowDeleteMode.CopyOnWrite)]
    [InlineData(RowDeleteMode.DeletionVector)]
    public async Task AnUpdatedRowKeepsItsRowId_AnInsertedRowGetsANewOne(RowDeleteMode mode)
    {
        var table = await CreateAsync(3, null, [1, 2, 3]);
        var result = await table.MergeAsync([Source((2, "x"), (7, "y"))], With(Upsert, mode));
        long seq = result.Table.Metadata.LastSequenceNumber;
        var file = result.AddedDataFiles.Single();
        Assert.True(await HasColumnAsync(file, "_row_id"));
        // Copy-on-write: the new file holds 2 (updated), 1 and 3 (copied), then 7, from row id 3 on. Merge-on-read: 2, 7.
        Assert.Equal(
            ["1:v1 [0,1]", $"2:x [1,{seq}]", "3:v3 [2,1]", mode == RowDeleteMode.CopyOnWrite ? $"7:y [6,{seq}]" : $"7:y [4,{seq}]"],
            await RowsAsync(result.Table, lineage: true));
    }

    // ── Conditions and values ──

    [Fact]
    public async Task ClausesApplyInOrder_AndSeeTheirSidesColumns()
    {
        var table = await CreateAsync(3, null, [1, 2, 3, 4], withP: true);
        var options = new MergeOptions
        {
            Keys = ["id"],
            WhenMatched =
            [
                MergeAction.Delete.When(X.Equal(S("v"), Lit("delete"))),
                // A bare name: only the source has w.
                MergeAction.UpdateSet(("v", new FunctionCall("concat", [T("v"), Lit("+"), new UnboundReference("w")])))
                    .When(X.Equal(S("v"), Lit("concat"))),
                MergeAction.UpdateSet(("v", S("v")), ("p", new LiteralExpression(LiteralValue.Of(7)))),
            ],
            WhenNotMatched = [MergeAction.InsertValues(("id", S("id")), ("v", new UnboundReference("w")))],
            WhenNotMatchedBySource = [MergeAction.UpdateSet(("v", new FunctionCall("concat", [T("v"), Lit("?")])))],
        };
        var source = WithW(Source((1, "delete"), (2, "concat"), (3, "plain"), (9, "new")), "w1", "w2", "w3", "w9");
        var result = await table.MergeAsync([source], options);
        Assert.Equal(["2:v2+w2 p=0", "3:plain p=7", "4:v4? p=0", "9:w9"], await RowsAsync(result.Table, lineage: false, nullP: true));
        var m = result.Metrics;
        Assert.Equal((4L, 1L, 2L, 1L, 1L, 0L), (m.NumSourceRows, m.NumTargetRowsInserted, m.NumTargetRowsMatchedUpdated,
            m.NumTargetRowsNotMatchedBySourceUpdated, m.NumTargetRowsMatchedDeleted, m.NumTargetRowsNotMatchedBySourceDeleted));
    }

    [Fact]
    public async Task ClockWordsAreReadOnceForTheWholeMerge()
    {
        var table = await CreateAsync(3, null, [1, 2, 3]);
        var pinned = new DateTimeOffset(2001, 2, 3, 4, 5, 6, TimeSpan.Zero);
        int reads = 0;
        // The clock names the pinned instant on its first read and 2051 after: a second read would show.
        using var clock = OperationClock.Use(() =>
            Interlocked.Increment(ref reads) == 1 ? pinned : new DateTimeOffset(2051, 1, 1, 0, 0, 0, TimeSpan.Zero));
        Expression Now() => new FunctionCall("cast", [Lit("now"), Lit("TIMESTAMP")]);
        var before2010 = new ComparisonPredicate(Now(), ComparisonOperator.LessThan,
            new FunctionCall("cast", [Lit("2010-01-01 00:00:00"), Lit("TIMESTAMP")]));
        var options = new MergeOptions
        {
            Keys = ["id"],
            WhenMatched = [MergeAction.UpdateSet(("v", new FunctionCall("cast", [Now(), Lit("STRING")]))).When(before2010)],
            WhenNotMatched = [MergeAction.InsertValues(("id", S("id")), ("v", new FunctionCall("cast", [Now(), Lit("STRING")])))],
            WhenNotMatchedBySource = [MergeAction.Delete.When(before2010)],
        };
        var result = await table.MergeAsync([Source((1, "a"), (2, "b"), (8, "c"))], options);
        var values = await ReadAsync(result.Table, "v");
        Assert.Equal(3, values.Count); // 3 went: the not-matched-by-source condition was TRUE at the pinned instant
        Assert.All(values, v => Assert.StartsWith("2001-02-03", v));
        // One instant for every clause, value and row (a MERGE that read the clock again would see 2051).
        Assert.Single(values.Distinct());
    }

    [Fact]
    public async Task BoundReferencesNameTheTargetRow()
    {
        var table = await CreateAsync(3, null, [1, 2, 3], withP: true);
        var p = IcebergExpressions.Ref(3, "p");
        var options = new MergeOptions
        {
            Keys = ["id"],
            WhenMatched =
            [
                MergeAction.UpdateSet(("p", new FunctionCall("negative", [IcebergExpressions.Ref(1, "id")])))
                    .When(X.Equal(IcebergExpressions.Ref(2, "v"), Lit("v1"))),
            ],
            WhenNotMatchedBySource = [MergeAction.Delete.When(new ComparisonPredicate(p, ComparisonOperator.Equal, Int(0)))],
        };
        var result = await table.MergeAsync([Source((1, "x"), (2, "y"))], options);
        Assert.Equal(["1:v1 p=-1", "2:v2 p=0"], await RowsAsync(result.Table, lineage: false, nullP: true));

        int before = await SnapshotCountAsync();
        // A mismatched name or an unknown id is refused, as #1118 refuses it everywhere.
        var e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Source((1, "x"))], new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.Delete.When(X.Equal(IcebergExpressions.Ref(2, "w"), Lit("v1")))],
        }));
        Assert.Contains("field id 2, which is 'v'", e.Message, StringComparison.Ordinal);
        e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Source((1, "x"))], new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("v", IcebergExpressions.Ref(99, "v")))],
        }));
        Assert.Contains("'v#99'", e.Message, StringComparison.Ordinal);
        Assert.Equal(before, await SnapshotCountAsync());
    }

    // ── Typing ──

    [Fact]
    public async Task ValuesAreStoredAsSparksAnsiStoreAssignmentStoresThem()
    {
        var table = await CreateAsync(3, null, [1], withP: true);
        // double -> int truncates; a long source column inserted by * into the int column p is allowed.
        var updated = await table.MergeAsync([Source((1, "x"))], new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("p", new LiteralExpression(LiteralValue.Of(1.7))))],
        });
        Assert.Equal(["1:v1 p=1"], await RowsAsync(updated.Table, lineage: false, nullP: true));
        var longP = WithLongP(Source((2, "y")), 5L);
        var inserted = await table.MergeAsync([longP], new MergeOptions { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] });
        Assert.Equal(["1:v1 p=1", "2:y p=5"], await RowsAsync(inserted.Table, lineage: false, nullP: true));

        int before = await SnapshotCountAsync();
        // A string cannot be stored in an int column; refused before any row is read, even when no row matches.
        var e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Source((99, "x"))], new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("p", S("v")))],
        }));
        Assert.Contains("'p'", e.Message);
        // A value the column cannot hold overflows.
        await Assert.ThrowsAsync<OverflowException>(() => table.MergeAsync([WithLongP(Source((3, "z")), 3_000_000_000L)],
            new MergeOptions { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] }));
        Assert.Equal(before, await SnapshotCountAsync());
    }

    [Fact]
    public async Task AStructColumnTakesItsOwnType_RequiredFieldsIncluded()
    {
        // s: struct<x: required int>. SET s = target.s assigns it its own value; a source struct of its type is its type too.
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "s", new StructType([new NestedField(3, "x", IcebergType.Int, true)]), false),
        ]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        await table.AppendAsync([Structs((1, 1), (2, 2))]);

        var self = await table.MergeAsync([Structs((1, 100))], new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("s", T("s")))],
        });
        Assert.Equal(1L, self.Metrics.NumTargetRowsMatchedUpdated);
        Assert.Equal(["1:1", "2:2"], await StructRowsAsync(self.Table));

        var upsert = await table.MergeAsync([Structs((2, 20), (3, 30))], new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("s", S("s")))], WhenNotMatched = [MergeAction.Insert],
        });
        Assert.Equal(["1:1", "2:20", "3:30"], await StructRowsAsync(upsert.Table));

        // A source struct whose x is nullable is taken for the column's type, but a null in x is refused, by an update
        // or an insert, and nothing is committed.
        Assert.Equal(["1:1", "2:20", "3:30", "4:40"], await StructRowsAsync((await table.MergeAsync(
            [Nullable(nullableX: true, (4, 40))], new MergeOptions { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] })).Table));
        int before = await SnapshotCountAsync();
        foreach (var options in new[]
        {
            new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("s", S("s")))] },
            new MergeOptions { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] },
        })
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(() =>
                table.MergeAsync([Nullable(nullableX: true, (options.WhenMatched.Count > 0 ? 1 : 5, null))], options));
            Assert.Contains("s.x is required", e.Message, StringComparison.Ordinal);
        }
        Assert.Equal(before, await SnapshotCountAsync());

        static RecordBatch Structs(params (long Id, int X)[] rows) =>
            Nullable(nullableX: false, rows.Select(r => (r.Id, (int?)r.X)).ToArray());

        static RecordBatch Nullable(bool nullableX, params (long Id, int? X)[] rows)
        {
            var id = new Int64Array.Builder().AppendRange(rows.Select(r => r.Id)).Build();
            var xb = new Int32Array.Builder();
            foreach (var r in rows)
            {
                if (r.X is { } value) xb.Append(value); else xb.AppendNull();
            }
            var x = xb.Build();
            var type = new A.StructType([new Field("x", A.Int32Type.Default, nullableX)]);
            var s = new StructArray(type, rows.Length, [x], ArrowBuffer.Empty, 0);
            return new RecordBatch(
                new Apache.Arrow.Schema([new Field("id", A.Int64Type.Default, false), new Field("s", type, true)], null),
                [id, s], rows.Length);
        }
    }

    // ── Keys in other Arrow encodings ──

    [Fact]
    public async Task UnsignedKeysMatchTheTablesIntegers()
    {
        var table = await CreateAsync(3, null, [7, 300, 70_000]);
        foreach (var (key, value) in new (IArrowArray, string)[]
        {
            (new UInt8Array.Builder().Append(7).Build(), "u8"),
            (new UInt16Array.Builder().Append(300).Build(), "u16"),
            (new UInt32Array.Builder().Append(70_000).Build(), "u32"),
        })
        {
            var result = await table.MergeAsync([Keyed("id", key, value)], new MergeOptions
            {
                Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("v", S("v")))], WhenNotMatched = [MergeAction.Insert],
            });
            Assert.Equal((1L, 0L), (result.Metrics.NumTargetRowsMatchedUpdated, result.Metrics.NumTargetRowsInserted));
        }
        Assert.Equal(["300:u16", "70000:u32", "7:u8"], (await RowsAsync(await table.LoadAsync(), lineage: false))
            .OrderBy(r => r, StringComparer.Ordinal));

        // A UInt64 source column is refused before anything is read: the evaluator cannot read one, so an insert or a
        // condition over it would fail mid-MERGE instead.
        var e = await Assert.ThrowsAsync<NotSupportedException>(() => table.MergeAsync(
            [Keyed("id", new UInt64Array.Builder().Append(7).Build(), "u64")], new MergeOptions
            {
                Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("v", S("v")))],
            }));
        Assert.Contains("uint64", e.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task TimeKeysMatchByValueWhateverTheirUnit()
    {
        // k: time, in microseconds: 7 µs and 7 ms.
        var schema = new Schema(0, [new NestedField(1, "k", IcebergType.Time, false), new NestedField(2, "v", IcebergType.String, false)]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        var micros = new Time64Array.Builder(A.TimeUnit.Microsecond).Append(7L).Append(7_000L).Build();
        await table.AppendAsync([Keyed("k", micros, "a", "b")]);

        foreach (var (key, matches) in new (IArrowArray, bool)[]
        {
            (new Time32Array.Builder(A.TimeUnit.Millisecond).Append(7).Build(), true), // 7 ms
            (new Time64Array.Builder(A.TimeUnit.Nanosecond).Append(7_000L).Build(), true), // 7 µs
            (new Time32Array.Builder(A.TimeUnit.Second).Append(7).Build(), false), // 7 s: no row, though its raw value is 7
            (new Time64Array.Builder(A.TimeUnit.Nanosecond).Append(7L).Build(), false), // 7 ns
        })
        {
            var result = await table.MergeAsync([Keyed("k", key, "x")], new MergeOptions
            {
                Keys = ["k"], WhenMatched = [MergeAction.UpdateSet(("v", S("v")))],
            });
            Assert.Equal(matches ? 1L : 0L, result.Metrics.NumTargetRowsMatchedUpdated);
        }
    }

#if NET6_0_OR_GREATER
    [Fact]
    public async Task HalfFloatKeysMatchTheTablesFloats()
    {
        var schema = new Schema(0, [new NestedField(1, "k", IcebergType.Float, false), new NestedField(2, "v", IcebergType.String, false)]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        await table.AppendAsync([Keyed("k", new FloatArray.Builder().Append(1.5f).Append(-0.0f).Build(), "a", "b")]);
        var halves = new HalfFloatArray.Builder().Append((Half)1.5f).Append((Half)0.0f).Build();
        var result = await table.MergeAsync([Keyed("k", halves, "x", "y")], new MergeOptions
        {
            Keys = ["k"], WhenMatched = [MergeAction.UpdateSet(("v", S("v")))],
        });
        Assert.Equal(2L, result.Metrics.NumTargetRowsMatchedUpdated);
    }
#endif

    // ── Key-range pruning ──

    [Fact]
    public async Task WithoutANotMatchedBySourceClause_OnlyFilesInTheKeysRangeAreRead()
    {
        var table = await CreateFilesAsync(3, null, [[1, 2, 3], [10, 11], [20, 21, 22]], null, false);
        var result = await table.MergeAsync([Source((10, "x"), (11, "y"))], Upsert);
        Assert.Equal((1, 2), (result.Scan.ResultDataFiles, result.Scan.SkippedDataFiles));

        // A range spanning files reads only those it overlaps (2..21 skips none of the three here, 21..22 skips two).
        var wide = await table.MergeAsync([Source((21, "x"), (22, "y"))], Upsert);
        Assert.Equal(1, wide.Scan.ResultDataFiles);

        // A not-matched-by-source clause reads every file.
        var sourceless = await table.MergeAsync([Source((10, "x"))], new MergeOptions
        {
            Keys = ["id"], WhenNotMatchedBySource = [MergeAction.Delete.When(IcebergExpressions.Equal("id", 99L))],
        });
        Assert.Equal((3, 0), (sourceless.Scan.ResultDataFiles, sourceless.Scan.SkippedDataFiles));

        // No source key can match (all null): nothing is planned.
        var none = await table.MergeAsync([NullableIds((null, "n"))], Upsert);
        Assert.Equal((0, 0), (none.Scan.ResultDataFiles, none.Scan.TotalDataManifests));
        Assert.Equal(1L, none.Metrics.NumTargetRowsInserted);
    }

    [Fact]
    public async Task TheKeyRangePrunesByPartitionToo()
    {
        // Partitioned by identity(p), with p also the key: a partition outside the keys' range is never read.
        var spec = new PartitionSpec(0, [new PartitionField(3, 1000, "p", Transform.Identity)]);
        var table = await CreateAsync(3, null, [], withP: true, spec: spec);
        await table.AppendAsync([RowLevelRows.Batch([(1, "a", 1), (2, "b", 2), (3, "c", 3)])]);
        var result = await table.MergeAsync([WithIntP(Source((0, "x")), 2)], new MergeOptions
        {
            Keys = ["p"], WhenMatched = [MergeAction.UpdateSet(("v", S("v")))],
        });
        Assert.Equal((1, 2), (result.Scan.ResultDataFiles, result.Scan.SkippedDataFiles));
        Assert.Equal(["1:a p=1", "2:x p=2", "3:c p=3"], await RowsAsync(result.Table, lineage: false, nullP: true));
    }

    [Fact]
    public async Task KeysTheRangeCannotBoundReadEveryFile_AndStillMatch()
    {
        // A double key is not bounded (NaN and -0.0 match as the join compares them, not as bounds order them).
        var schema = new Schema(0, [new NestedField(1, "k", IcebergType.Double, false), new NestedField(2, "v", IcebergType.String, false)]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        await table.AppendAsync([Doubles((1.0, "a"))]);
        await table.AppendAsync([Doubles((double.NaN, "nan"), (-0.0, "negzero"))]);
        var result = await table.MergeAsync([Doubles((double.NaN, "NAN"), (0.0, "ZERO"))], new MergeOptions
        {
            Keys = ["k"], WhenMatched = [MergeAction.UpdateSet(("v", S("v")))],
        });
        Assert.Equal((2, 0), (result.Scan.ResultDataFiles, result.Scan.SkippedDataFiles));
        Assert.Equal(2L, result.Metrics.NumTargetRowsMatchedUpdated);
        Assert.Equal(["NAN", "ZERO", "a"], (await ReadAsync(result.Table, "v")).OrderBy(v => v, StringComparer.Ordinal));
    }

    [Fact]
    public async Task KeyRangeBoundsEachSupportedType()
    {
        var schema = new Schema(0, [new NestedField(1, "k", IcebergType.Long, false)]);
        Apache.Arrow.Schema Arrow(A.IArrowType t) => new([new Field("k", t, true)], null);
        var ints = new Int32Array.Builder().Append(5).Append(-2).AppendNull().Build();
        Assert.Equal("(k >= -2 AND k <= 5)", Show(MergeOperation.KeyRange(["k"], [ints], schema)));

        var intSchema = new Schema(0, [new NestedField(1, "k", IcebergType.Int, false)]);
        var outside = new Int64Array.Builder().Append(long.MaxValue).Build();
        Assert.Equal(X.False, MergeOperation.KeyRange(["k"], [outside], intSchema));

        var strings = new StringArray.Builder().Append("b").Append("a").Build();
        var stringSchema = new Schema(0, [new NestedField(1, "k", IcebergType.String, false)]);
        Assert.Equal("(k >= a AND k <= b)", Show(MergeOperation.KeyRange(["k"], [strings], stringSchema)));

        var doubles = new DoubleArray.Builder().Append(1).Build();
        var doubleSchema = new Schema(0, [new NestedField(1, "k", IcebergType.Double, false)]);
        Assert.Null(MergeOperation.KeyRange(["k"], [doubles], doubleSchema));

        var dates = new Date32Array.Builder().Append(new DateTime(2020, 1, 2)).Append(new DateTime(2019, 1, 1)).Build();
        var dateSchema = new Schema(0, [new NestedField(1, "k", IcebergType.Date, false)]);
        Assert.NotNull(MergeOperation.KeyRange(["k"], [dates], dateSchema));

        // A decimal of another scale than the column's is not bounded.
        var decimals = new Decimal128Array.Builder(new A.Decimal128Type(10, 2)).Append(1.25m).Append(-3.5m).Build();
        Assert.NotNull(MergeOperation.KeyRange(["k"], [decimals], new Schema(0, [new NestedField(1, "k", new DecimalType(10, 2), false)])));
        Assert.Null(MergeOperation.KeyRange(["k"], [decimals], new Schema(0, [new NestedField(1, "k", new DecimalType(10, 3), false)])));
        _ = Arrow(A.Int32Type.Default);
    }

    // ── The options' rules ──

    [Fact]
    public async Task BadOptionsAreRefusedBeforeAnythingIsWritten()
    {
        var table = await CreateAsync(3, null, [1, 2], withP: true);
        int before = await SnapshotCountAsync();
        int files = DataFileCount();
        var source = Source((1, "x"));
        async Task Refused<T>(MergeOptions options, string? message = null, RecordBatch? from = null) where T : Exception
        {
            var e = await Assert.ThrowsAsync<T>(() => table.MergeAsync([from ?? source], options));
            if (message is not null)
                Assert.Contains(message, e.Message, StringComparison.Ordinal);
        }

        await Refused<ArgumentException>(new MergeOptions { WhenMatched = [MergeAction.Delete] }, "at least one key");
        await Refused<ArgumentException>(new MergeOptions { Keys = ["id"] }, "at least one clause");
        await Refused<ArgumentException>(new MergeOptions { Keys = ["ID"], WhenMatched = [MergeAction.Delete] }, "key 'ID'");
        await Refused<ArgumentException>(new MergeOptions { Keys = ["p"], WhenMatched = [MergeAction.Delete] }, "no key column 'p'");
        await Refused<ArgumentException>(new MergeOptions { Keys = ["id", "id"], WhenMatched = [MergeAction.Delete] }, "named twice");
        // A string key does not compare with a long column.
        var stringId = new RecordBatch(new Apache.Arrow.Schema([new Field("id", A.StringType.Default, true)], null),
            [new StringArray.Builder().Append("1").Build()], 1);
        await Refused<ArgumentException>(new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Delete] }, "do not compare", stringId);
        await Refused<ArgumentException>(new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.Delete, MergeAction.Update],
        }, "Only the last clause of a kind may be unconditional");
        await Refused<ArgumentException>(new MergeOptions
        {
            Keys = ["id"], WhenNotMatchedBySource = [MergeAction.Update],
        }, "no source columns to copy");
        await Refused<ArgumentException>(new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Insert] }, "WhenMatched cannot be");
        await Refused<ArgumentException>(new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("V", S("v")))],
        }, "updates 'V'");
        // * takes every table column from the source, which has no p.
        await Refused<ArgumentException>(new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Update] }, "no 'p'");
        // An insert sees only the source row.
        await Refused<ArgumentException>(new MergeOptions
        {
            Keys = ["id"], WhenNotMatched = [MergeAction.InsertValues(("id", S("id")), ("v", T("v")))],
        }, "an insert sees only the source row");
        // A name both sides have must be qualified.
        await Refused<ArgumentException>(new MergeOptions
        {
            Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("v", new UnboundReference("v")))],
        }, "target.c");
        Assert.Throws<ArgumentException>(() => MergeAction.UpdateSet(("v", S("v")), ("v", S("v"))));
        await Assert.ThrowsAsync<ArgumentNullException>(() => table.MergeAsync(null!, Upsert));
        await Assert.ThrowsAsync<ArgumentNullException>(() => table.MergeAsync([source], null!));
        Assert.Equal(before, await SnapshotCountAsync());
        Assert.Equal(files, DataFileCount());
    }

    [Fact]
    public async Task AnInsertMustWriteEveryRequiredColumnWithoutADefault()
    {
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, true), new NestedField(2, "v", IcebergType.String, true)]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        var e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Source((1, "x"))], new MergeOptions
        {
            Keys = ["id"], WhenNotMatched = [MergeAction.InsertColumns("id")],
        }));
        Assert.Contains("'v', a required column", e.Message);
    }

    [Fact]
    public async Task SourceBatchesMustShareTheirColumns_AndAreMergedAsOne()
    {
        var table = await CreateAsync(3, null, [1, 2, 3]);
        var result = await table.MergeAsync([Source((1, "a")), Source((2, "b"), (4, "d"))], Upsert);
        Assert.Equal(["1:a", "2:b", "3:v3", "4:d"], await RowsAsync(result.Table, lineage: false));
        // A key in two batches is still two source rows for one target row.
        await Assert.ThrowsAsync<MergeCardinalityException>(() => table.MergeAsync([Source((1, "a")), Source((1, "b"))], Upsert));
        var other = new RecordBatch(new Apache.Arrow.Schema([new Field("id", A.Int64Type.Default, true)], null),
            [new Int64Array.Builder().Append(1).Build()], 1);
        await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync([Source((1, "a")), other], Upsert));
    }

    [Fact]
    public async Task SourceBatchesOfOneWidthButAnotherScaleOrUnit_AreNotOneSource()
    {
        // Each pair agrees on its Arrow type id and byte width, but not on what a raw value means.
        var table = await CreateAsync(3, null, [1]);
        foreach (var (first, second) in new (IArrowArray, IArrowArray)[]
        {
            (new Decimal64Array.Builder(new A.Decimal64Type(10, 2)).Append(1.25m).Build(),
                new Decimal64Array.Builder(new A.Decimal64Type(10, 3)).Append(1.25m).Build()),
            (new Decimal32Array.Builder(new A.Decimal32Type(9, 2)).Append(1.25m).Build(),
                new Decimal32Array.Builder(new A.Decimal32Type(8, 2)).Append(1.25m).Build()),
            (new Decimal256Array.Builder(new A.Decimal256Type(40, 2)).Append(1.25m).Build(),
                new Decimal256Array.Builder(new A.Decimal256Type(40, 4)).Append(1.25m).Build()),
            (new Time32Array.Builder(A.TimeUnit.Second).Append(7).Build(),
                new Time32Array.Builder(A.TimeUnit.Millisecond).Append(7).Build()),
        })
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(() => table.MergeAsync(
                [WithColumn(Source((1, "a")), new Field("w", first.Data.DataType, true), first),
                 WithColumn(Source((2, "b")), new Field("w", second.Data.DataType, true), second)],
                new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Delete] }));
            Assert.Contains("does not have the first batch's columns", e.Message, StringComparison.Ordinal);
        }
    }

    // ── Helpers ──

    private static MergeOptions With(MergeOptions options, RowDeleteMode mode) => new()
    {
        Keys = options.Keys, WhenMatched = options.WhenMatched, WhenNotMatched = options.WhenNotMatched,
        WhenNotMatchedBySource = options.WhenNotMatchedBySource, MergeSchema = options.MergeSchema, DeleteMode = mode,
    };

    private static RecordBatch Source(params (long Id, string V)[] rows) =>
        RowLevelRows.Batch(rows.Select(r => (r.Id, (string?)r.V, (int?)null)));

    private static RecordBatch NullableIds(params (long? Id, string V)[] rows)
    {
        var id = new Int64Array.Builder();
        var v = new StringArray.Builder();
        foreach (var (i, s) in rows)
        {
            if (i is null) id.AppendNull(); else id.Append(i.Value);
            v.Append(s);
        }
        return new RecordBatch(
            new Apache.Arrow.Schema([new Field("id", A.Int64Type.Default, true), new Field("v", A.StringType.Default, true)], null),
            [id.Build(), v.Build()], rows.Length);
    }

    private static RecordBatch Doubles(params (double K, string V)[] rows)
    {
        var k = new DoubleArray.Builder();
        var v = new StringArray.Builder();
        foreach (var (d, s) in rows)
        {
            k.Append(d);
            v.Append(s);
        }
        return new RecordBatch(
            new Apache.Arrow.Schema([new Field("k", A.DoubleType.Default, true), new Field("v", A.StringType.Default, true)], null),
            [k.Build(), v.Build()], rows.Length);
    }

    /// <summary>A key column of any Arrow type, and <c>v</c>.</summary>
    private static RecordBatch Keyed(string name, IArrowArray key, params string[] values)
    {
        var v = new StringArray.Builder();
        foreach (var s in values)
            v.Append(s);
        return new RecordBatch(
            new Apache.Arrow.Schema([new Field(name, key.Data.DataType, true), new Field("v", A.StringType.Default, true)], null),
            [key, v.Build()], key.Length);
    }

    /// <summary>The rows of a table <c>(id, s struct&lt;x&gt;)</c>, as <c>id:x</c>.</summary>
    private async Task<List<string>> StructRowsAsync(Table table)
    {
        var plan = await new TableScan(table.Metadata, _catalog.Resolver).PlanFilesAsync();
        var rows = new List<string>();
        await foreach (var batch in new IcebergTableReader(table.Metadata, _catalog.Resolver).ReadAsync(plan, plan.Schema))
        {
            using (batch)
            {
                var id = (Int64Array)batch.Column("id");
                var x = (Int32Array)((StructArray)batch.Column("s")).Fields[0];
                for (int i = 0; i < batch.Length; i++)
                    rows.Add($"{id.GetValue(i)}:{x.GetValue(i)}");
            }
        }
        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private static RecordBatch WithColumn(RecordBatch batch, Field field, IArrowArray column) => new(
        new Apache.Arrow.Schema([.. batch.Schema.FieldsList, field], null), [.. batch.Arrays, column], batch.Length);

    private static RecordBatch WithW(RecordBatch batch, params string[] w)
    {
        var b = new StringArray.Builder();
        foreach (var s in w)
            b.Append(s);
        return WithColumn(batch, new Field("w", A.StringType.Default, true), b.Build());
    }

    private static RecordBatch WithLongP(RecordBatch batch, long p) => WithColumn(batch,
        new Field("p", A.Int64Type.Default, true), new Int64Array.Builder().AppendRange(Enumerable.Repeat(p, batch.Length)).Build());

    private static RecordBatch WithIntP(RecordBatch batch, int p) => WithColumn(batch,
        new Field("p", A.Int32Type.Default, true), new Int32Array.Builder().AppendRange(Enumerable.Repeat(p, batch.Length)).Build());

    private async Task<IcebergTable> CreateAsync(
        int formatVersion, IReadOnlyDictionary<string, string>? properties, long[] ids, bool withP = false,
        PartitionSpec? spec = null, string name = "t")
    {
        var id = new TableIdentifier(Namespace.Of("db"), name);
        var all = TestCatalogs.FormatVersion(formatVersion).ToDictionary(kv => kv.Key, kv => kv.Value);
        foreach (var (k, v) in properties ?? new Dictionary<string, string>())
            all[k] = v;
        if (!(await _catalog.ListNamespacesAsync()).Contains(Namespace.Of("db")))
            await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(id, RowLevelRows.Schema(withP), spec ?? PartitionSpec.Unpartitioned, properties: all);
        var table = new IcebergTable(_catalog, id, _catalog.Resolver);
        if (ids.Length > 0)
            await table.AppendAsync([RowLevelRows.Batch(ids.Select(i => (i, (string?)("v" + i), withP ? (int?)0 : null)))]);
        return table;
    }

    private Task<IcebergTable> CreateTwoFilesAsync(int formatVersion, long[] first, long[] second) =>
        CreateFilesAsync(formatVersion, null, [first, second], null, false);

    private async Task<IcebergTable> CreateFilesAsync(
        int formatVersion, IReadOnlyDictionary<string, string>? properties, long[][] files, PartitionSpec? spec, bool withP)
    {
        var table = await CreateAsync(formatVersion, properties, [], withP, spec);
        foreach (var ids in files)
            await table.AppendAsync([RowLevelRows.Batch(ids.Select(i => (i, (string?)("v" + i), (int?)null)))]);
        return table;
    }

    private async Task<int> SnapshotCountAsync() => (await _catalog.LoadTableAsync(_id)).Metadata.Snapshots.Count;

    private int DataFileCount() => Directory.EnumerateFiles(_warehouse, "*.parquet", SearchOption.AllDirectories).Count();

    private Task<List<string>> RowsAsync(Table table, bool lineage, bool nullP = false) =>
        RowLevelRows.ReadAsync(table.Metadata, _catalog.Resolver, lineage);

    /// <summary>One string column's values, in no particular order.</summary>
    private async Task<List<string>> ReadAsync(Table table, string column)
    {
        var plan = await new TableScan(table.Metadata, _catalog.Resolver).PlanFilesAsync();
        var values = new List<string>();
        await foreach (var batch in new IcebergTableReader(table.Metadata, _catalog.Resolver).ReadAsync(plan, plan.Schema))
        {
            using (batch)
            {
                var array = (StringArray)batch.Column(column);
                for (int i = 0; i < batch.Length; i++)
                    values.Add(array.GetString(i));
            }
        }
        return values;
    }

    private async Task<bool> HasColumnAsync(DataFile file, string name)
    {
        string path = Path.Combine(_warehouse, file.FilePath.Substring(file.FilePath.IndexOf("/db/", StringComparison.Ordinal) + 1));
        using var reader = new ParquetFileReader(new LocalTableFileSystem(Path.GetDirectoryName(path)!)
            .OpenReadAsync(Path.GetFileName(path)).AsTask().Result, ownsFile: true);
        var footer = await reader.ReadMetadataAsync();
        return footer.Schema.Any(e => e.Name == name);
    }

    private static IReadOnlyDictionary<string, string> Summary(IcebergMergeResult result) =>
        result.Table.Metadata.Snapshots.Single(s => s.SnapshotId == result.SnapshotId).Summary;

    private static string Show(Predicate? predicate) => predicate?.ToString() ?? "null";

    private static Expression T(string column) => UnboundReference.FromParts(["target", column]);

    private static Expression S(string column) => UnboundReference.FromParts(["source", column]);

    private static Expression Lit(string value) => new LiteralExpression(LiteralValue.Of(value));

    private static Expression Int(int value) => new LiteralExpression(LiteralValue.Of(value));
}
