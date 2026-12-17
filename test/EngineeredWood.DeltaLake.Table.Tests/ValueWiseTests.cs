// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Collections.Concurrent;
using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// #502 phase 4c: the scan's filter conjuncts, DELETE's predicate and value-wise host masks marked
/// <see cref="RowPredicate.ValueWise"/>, so the reader answers them from a dictionary-encoded column's dictionary.
/// The oracle is the same scan or DELETE with <see cref="DeltaTable.AnswersFromDictionaries"/> off.
/// </summary>
public class ValueWiseTests : IDisposable
{
    private const int Files = 3;
    private const int RowsPerFile = 2_000;

    private readonly string _tempDir;

    public ValueWiseTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_valuewise_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
        {
            try { Directory.Delete(_tempDir, recursive: true); } catch { }
        }
    }

    private static readonly Apache.Arrow.Schema TableSchema = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field("cat", StringType.Default, true))
        .Field(new Field("code", StringType.Default, false))
        .Field(new Field("p", StringType.Default, false))
        .Build();

    private static Predicate P(string sql) => SparkSqlParser.ParsePredicate(sql);

    // ---- Which conjuncts are value-wise -----------------------------------------------------------------------------

    [Theory]
    [InlineData("cat = 'c3'", true)]
    [InlineData("cat IN ('c1', 'c5') OR cat IS NULL", true)]
    [InlineData("NOT (lower(cat) <> 'c2')", true)]
    [InlineData("CAST(code AS INT) > 3", true)]
    [InlineData("length(cat) + id > 4", true)]
    [InlineData("no_such_function(cat) = 1", false)]
    public void AConjunctIsValueWiseWhenEveryFunctionItCallsIsFoldable(string sql, bool expected) =>
        Assert.Equal(expected, DeltaTable.IsValueWise(P(sql)));

    // ---- Scans ------------------------------------------------------------------------------------------------------

    public static IEnumerable<object[]> Filters() =>
    [
        ["cat = 'c3'"],
        ["cat IN ('c1', 'c5')"],
        ["cat IS NULL"],
        ["lower(cat) <> 'c2'"],
        ["cat = 'c3' AND id > 2500"],
        ["p = 'q1' AND cat = 'c4'"],
        // 'x' is only on deleted rows: asking the dictionary raises, and the rows are asked instead.
        ["CAST(code AS INT) > 3"],
        // Adjacent conjuncts over one column, answered together (#502 phase 5b).
        ["cat <> 'c2' AND cat <> 'c5'"],
        ["cat >= 'c2' AND cat < 'c6' AND id > 100"],
        ["cat IS NOT NULL AND lower(cat) <> 'c3'"],
    ];

    [Theory]
    [MemberData(nameof(Filters))]
    public async Task AScanReturnsTheSameRowsAnsweredFromTheDictionary(string sql)
    {
        foreach (int concurrency in new[] { 1, 4 })
        {
            await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", concurrency);
            foreach (var projection in new[] { new[] { "id" }, new[] { "id", "cat" } })
            {
                var options = new DeltaReadOptions { Columns = projection, Filter = P(sql), FilterRows = true };
                var marked = new ConcurrentBag<bool>();
                table.RowFilterObserver = filter => { foreach (var p in filter.Predicates) marked!.Add(p.ValueWise); };
                table.AnswersFromDictionaries = false;
                var expected = await ReadAsync(table, options);
                Assert.DoesNotContain(true, marked);

                marked = new ConcurrentBag<bool>();
                table.AnswersFromDictionaries = true;
                var actual = await ReadAsync(table, options);
                Assert.Equal(expected, actual);
                Assert.NotEmpty(actual);

                // Every conjunct asked of the rows is marked (a partition conjunct is answered per file instead).
                Assert.NotEmpty(marked);
                Assert.DoesNotContain(false, marked);
            }
        }
    }

    /// <summary>The premise of the CAST case: the cast raises on a live row's 'x'.</summary>
    [Fact]
    public async Task TheCastRaisesOnALiveRow()
    {
        await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", 1, deleteBadCodes: false);
        await Assert.ThrowsAnyAsync<Exception>(() => ReadAsync(
            table, new DeltaReadOptions { Columns = ["id"], Filter = P("CAST(code AS INT) > 3"), FilterRows = true }));
    }

    // ---- DELETE -----------------------------------------------------------------------------------------------------

    [Theory]
    [InlineData("cat = 'c3'")]
    [InlineData("cat IS NULL OR cat = 'c6'")]
    [InlineData("CAST(code AS INT) > 3")]
    public async Task ADeleteMatchesTheSameRowsAnsweredFromTheDictionary(string sql)
    {
        var results = new List<(long Deleted, List<string> Left)>();
        foreach (bool dictionary in new[] { false, true })
        {
            await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", 4);
            table.AnswersFromDictionaries = dictionary;
            var marked = new ConcurrentBag<bool>();
            table.RowFilterObserver = filter => { foreach (var p in filter.Predicates) marked.Add(p.ValueWise); };
            var (deleted, _) = await table.DeleteAsync(P(sql));
            Assert.NotEmpty(marked);
            Assert.All(marked, m => Assert.Equal(dictionary, m));
            results.Add((deleted, await ReadAsync(table, new DeltaReadOptions { Columns = ["id", "cat"] })));
        }

        Assert.True(results[0].Deleted > 0);
        Assert.Equal(results[0].Deleted, results[1].Deleted);
        Assert.Equal(results[0].Left, results[1].Left);
    }

    // ---- Host masks -------------------------------------------------------------------------------------------------

    /// <summary>
    /// A value-wise mask over a column the scan does not return is asked once per row group, over the dictionary and
    /// one NULL, and keeps the same rows.
    /// </summary>
    [Fact]
    public async Task AValueWiseHostMaskIsAskedOverTheDictionary()
    {
        await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", 4);
        var rowLengths = new ConcurrentBag<int>();
        var expected = await ReadAsync(table, MaskOptions(valueWise: false, rowLengths));
        var dictionaryLengths = new ConcurrentBag<int>();
        var actual = await ReadAsync(table, MaskOptions(valueWise: true, dictionaryLengths));

        Assert.Equal(expected, actual);
        Assert.NotEmpty(actual);
        Assert.Equal(Files * RowsPerFile / 1_000, dictionaryLengths.Count);
        Assert.All(dictionaryLengths, n => Assert.Equal(8 + 1, n));
        Assert.True(rowLengths.Sum() > RowsPerFile);

        // The mask is not value-wise with the switch off, whatever the host says.
        table.AnswersFromDictionaries = false;
        var off = new ConcurrentBag<int>();
        Assert.Equal(expected, await ReadAsync(table, MaskOptions(valueWise: true, off)));
        Assert.Equal(rowLengths.Sum(), off.Sum());
    }

    /// <summary>A value-wise mask that raises over a value only deleted rows hold is asked over the rows instead.</summary>
    [Fact]
    public async Task AValueWiseHostMaskThatRaisesOverTheDictionaryIsAskedOverTheRows()
    {
        await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", 4);
        var lengths = new ConcurrentBag<int>();
        var mask = new DeltaRowMask(["code"], batch =>
        {
            lengths.Add(batch.Length);
            var codes = (StringArray)batch.Column(0);
            var answer = new BooleanArray.Builder().Reserve(codes.Length);
            for (int i = 0; i < codes.Length; i++)
            {
                string? code = codes.GetString(i);
                answer.Append(code == "x" ? throw new InvalidOperationException("x") : code == "3");
            }

            return answer.Build();
        }) { ValueWise = true };

        var rows = await ReadAsync(table, new DeltaReadOptions { Columns = ["id"], RowMasks = [mask] });

        Assert.Equal(Enumerable.Range(0, Files * RowsPerFile).Count(i => !IsDeleted(i) && Code(i) == "3"), rows.Count);
        Assert.Contains(lengths, n => n == 8); // the dictionary: '0'..'6' and 'x'
        Assert.True(lengths.Sum() > RowsPerFile);
    }

    private static DeltaReadOptions MaskOptions(bool valueWise, ConcurrentBag<int> lengths) => new()
    {
        Columns = ["id"],
        RowMasks =
        [
            new DeltaRowMask(["cat"], batch =>
            {
                lengths.Add(batch.Length);
                var cats = (StringArray)batch.Column(0);
                var answer = new BooleanArray.Builder().Reserve(cats.Length);
                for (int i = 0; i < cats.Length; i++)
                    answer.Append(cats.GetString(i) is "c2" or "c7");
                return answer.Build();
            }) { ValueWise = valueWise },
        ],
    };

    // ---- Whole-batch answers (#502 phase 5a) ------------------------------------------------------------------------

    public static IEnumerable<object[]> WholeBatchFilters() =>
    [
        ["id > 100 AND cat = 'c3'"],
        ["cat <> 'c2' AND id < 5000 AND cat IS NOT NULL"],
        ["id > 2500 OR cat IS NULL"],
        ["NOT (id < 300) AND cat <> 'c1'"],
        // An arithmetic conjunct declines and is asked about the live rows.
        ["p = 'q1' AND id % 2 = 0 AND cat = 'c4'"],
    ];

    /// <summary>
    /// With conjuncts that cannot raise asked about whole batches (the reader taking every one), a scan returns the
    /// same rows as with none offered; and they are offered. Dictionary answers are off, so every conjunct is asked
    /// about rows.
    /// </summary>
    [Theory]
    [MemberData(nameof(WholeBatchFilters))]
    public async Task AScanReturnsTheSameRowsWithWholeBatchAnswers(string sql)
    {
        foreach (int concurrency in new[] { 1, 4 })
        {
            await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", concurrency);
            table.AnswersFromDictionaries = false;
            table.WholeBatchLiveShare = 0;
            foreach (var projection in new[] { new[] { "id" }, new[] { "id", "cat", "code" } })
            {
                var options = new DeltaReadOptions { Columns = projection, Filter = P(sql), FilterRows = true };
                var offered = new ConcurrentBag<bool>();
                table.RowFilterObserver = filter =>
                {
                    foreach (var predicate in filter.Predicates)
                        offered.Add(DeltaTable.OffersWholeBatch(predicate));
                };

                table.EvaluatesWholeBatches = false;
                var expected = await ReadAsync(table, options);
                Assert.DoesNotContain(true, offered);

                offered = new ConcurrentBag<bool>();
                table.EvaluatesWholeBatches = true;
                var actual = await ReadAsync(table, options);
                Assert.Equal(expected, actual);
                Assert.NotEmpty(actual);
                Assert.Contains(true, offered);
            }
        }
    }

    /// <summary>
    /// A conjunct that can raise is never asked about a row an earlier conjunct rejected, even with whole batches
    /// taken whenever a row is live: <c>CAST(code AS INT)</c> raises on 'x', which <c>code &lt;&gt; 'x'</c> rejects
    /// first. The rows holding 'x' are live here (no deletion vector).
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task AConjunctThatCanRaiseIsNotAskedAboutRowsAnEarlierOneRejected(int concurrency)
    {
        await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", concurrency, deleteBadCodes: false);
        table.AnswersFromDictionaries = false;
        table.WholeBatchLiveShare = 0;
        var options = new DeltaReadOptions
        {
            Columns = ["id", "code"], Filter = P("code <> 'x' AND CAST(code AS INT) > 3"), FilterRows = true,
        };

        table.EvaluatesWholeBatches = false;
        var expected = await ReadAsync(table, options);
        table.EvaluatesWholeBatches = true;
        var actual = await ReadAsync(table, options);
        Assert.Equal(expected, actual);
        Assert.NotEmpty(actual);
    }

    /// <summary>
    /// An expression DELETE offers whole-batch answers when its form cannot raise (its deletion vector leaves most rows
    /// live, so the reader takes them), and matches the same rows either way.
    /// </summary>
    [Theory]
    [InlineData("cat = 'c3'", true)]
    [InlineData("id > 1000 AND cat IS NOT NULL", true)]
    [InlineData("CAST(code AS INT) > 3", false)] // a form that could raise is not offered
    public async Task ADeleteMatchesTheSameRowsWithWholeBatchAnswers(string sql, bool offers)
    {
        var results = new List<(long Deleted, List<string> Left)>();
        foreach (bool whole in new[] { false, true })
        {
            await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", 4);
            table.AnswersFromDictionaries = false;
            table.WholeBatchLiveShare = 0;
            table.EvaluatesWholeBatches = whole;
            var offered = new ConcurrentBag<bool>();
            table.RowFilterObserver = filter =>
            {
                foreach (var predicate in filter.Predicates)
                    offered.Add(DeltaTable.OffersWholeBatch(predicate));
            };
            var (deleted, _) = await table.DeleteAsync(P(sql));
            Assert.NotEmpty(offered);
            Assert.All(offered, o => Assert.Equal(whole && offers, o));
            results.Add((deleted, await ReadAsync(table, new DeltaReadOptions { Columns = ["id", "cat"] })));
        }

        Assert.True(results[0].Deleted > 0);
        Assert.Equal(results[0].Deleted, results[1].Deleted);
        Assert.Equal(results[0].Left, results[1].Left);
    }

    /// <summary>
    /// Review round 1: bringing a whole batch to the table's shape can raise on a value where a gather of the live rows
    /// does not. A DATE column widened to TIMESTAMP_NTZ overflows on a far-future day count (checked, in microseconds),
    /// so a row holding one, rejected by an earlier conjunct or deleted by the deletion vector, must not fail the read
    /// or the DELETE: the whole batch is declined and the live rows are asked instead.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWholeBatchWhoseWideningOverflowsFallsBackToTheLiveRows(bool whole)
    {
        const int rows = WidenedRows;
        const int bad = WidenedBad;
        await using var table = await CreateWidenedAsync(trustStatisticsProofs: false);
        table.EvaluatesWholeBatches = whole;
        table.WholeBatchLiveShare = 0;

        // An earlier conjunct rejects the bad row: it is never widened.
        var scanned = await ReadAsync(table, new DeltaReadOptions
        {
            Columns = ["id"],
            Filter = P($"id <> {bad} AND d > DATE'2000-02-20'"),
            FilterRows = true,
        });
        Assert.Equal(Enumerable.Range(0, rows).Where(i => i != bad && 11_000 + i > 11_007).Select(i => i.ToString(CultureInfo.InvariantCulture)).OrderBy(x => x, StringComparer.Ordinal), scanned);

        // The deletion vector deletes it: an expression DELETE over d never widens it.
        var (removed, _) = await table.DeleteAsync(P($"id = {bad}"));
        Assert.Equal(1, removed);
        var (deleted, _) = await table.DeleteAsync(P("d > DATE'2000-02-20'"));
        Assert.Equal(12, deleted); // rows 8-19 (2000-02-21 on)
    }

    // ---- Statistics proofs (#502 phase 5c) ---------------------------------------------------------------------------

    // id is BIGINT. A proof holds for a literal of the column's own type (2500L) and, since #808, for an INT literal
    // (2500, as SQL types it), which widens to BIGINT exactly: each filter is asked both ways.
    public static IEnumerable<object[]> ProofFilters() =>
    [
        ["id >= 2500L"],                         // groups 3-5 proven, group 2 partly
        ["id >= 2500"],
        ["id >= 2500L AND cat = 'c3'"],          // split: the id conjunct is proven for groups 3-5, cat never
        ["id >= 2500 AND cat = 'c3'"],
        ["id >= 100L AND id < 5900L"],
        ["id >= 100 AND id < 5900"],
        ["cat <> 'c1' AND id > 1000L"],          // the id conjunct alone is proven for groups 2-5
        ["cat <> 'c1' AND id > 1000"],
        ["id < 5000L OR cat IS NULL"],           // OR: proven by its first branch for groups 0-4
        ["id < 5000 OR cat IS NULL"],
    ];

    /// <summary>
    /// With <see cref="DeltaTableOptions.TrustStatisticsProofs"/>, a conjunct a row group's statistics prove TRUE for
    /// every row is dropped there; the scan returns the same rows as without the option, which offers no proof.
    /// </summary>
    [Theory]
    [MemberData(nameof(ProofFilters))]
    public async Task AScanReturnsTheSameRowsWithStatisticsProofs(string sql)
    {
        foreach (int concurrency in new[] { 1, 4 })
        {
            List<string>? expected = null;
            foreach (bool trust in new[] { false, true })
            {
                await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", concurrency, trustStatisticsProofs: trust);
                var offered = new ConcurrentBag<bool>();
                table.RowFilterObserver = filter =>
                {
                    foreach (var predicate in filter.Predicates)
                        offered.Add(DeltaTable.OffersProof(predicate));
                };
                var rows = await ReadAsync(table, new DeltaReadOptions
                {
                    Columns = ["id", "cat"], Filter = P(sql), FilterRows = true,
                });
                Assert.Equal(trust, offered.Contains(true));

                // Held, not only offered: some row group was read with a predicate dropped.
                Assert.Equal(trust, table.ProvenRowGroups > 0);
                if (expected is null)
                    expected = rows;
                else
                    Assert.Equal(expected, rows);
                Assert.NotEmpty(rows);
            }
        }
    }

    /// <summary>A conjunct a proof cannot stand in for (one that casts a string, which can raise) is never offered.</summary>
    [Theory]
    [InlineData("CAST(code AS INT) > 3")]
    [InlineData("code = 5")]
    public async Task AConjunctThatCanRaiseIsNotOfferedAProof(string sql)
    {
        await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", 1, trustStatisticsProofs: true);
        var offered = new ConcurrentBag<bool>();
        table.RowFilterObserver = filter =>
        {
            foreach (var predicate in filter.Predicates)
                offered.Add(DeltaTable.OffersProof(predicate));
        };
        await ReadAsync(table, new DeltaReadOptions { Columns = ["id"], Filter = P(sql), FilterRows = true });
        Assert.NotEmpty(offered);
        Assert.DoesNotContain(true, offered);
    }

    /// <summary>An expression DELETE whose row groups a proof covers deletes the same rows as without the option.</summary>
    [Theory]
    [InlineData("id >= 2500L")]               // file 2 removed on its file proof, row group 3 on its row-group proof
    [InlineData("id >= 2500L AND id < 4500L")] // row group 3
    [InlineData("id >= 2500")]                // the same with INT literals (#808)
    [InlineData("id >= 2500 AND id < 4500")]
    public async Task ADeleteMatchesTheSameRowsWithStatisticsProofs(string sql)
    {
        var results = new List<(long Deleted, List<string> Left)>();
        foreach (bool trust in new[] { false, true })
        {
            await using var table = await CreateAsync($"t_{Guid.NewGuid():N}", 4, trustStatisticsProofs: trust);
            var (deleted, _) = await table.DeleteAsync(P(sql));
            Assert.Equal(trust, table.ProvenRowGroups > 0);
            results.Add((deleted, await ReadAsync(table, new DeltaReadOptions { Columns = ["id", "cat"] })));
        }

        Assert.True(results[0].Deleted > 0);
        Assert.Equal(results[0].Deleted, results[1].Deleted);
        Assert.Equal(results[0].Left, results[1].Left);
    }

    private const int WidenedRows = 20;
    private const int WidenedBad = 7;

    /// <summary>The file system of the table <see cref="CreateWidenedAsync"/> made last.</summary>
    private LocalTableFileSystem? _widenedFs;

    /// <summary>
    /// One file of 20 rows, <c>id</c> 0-19 and a DATE <c>d</c> the table has widened to TIMESTAMP_NTZ; row 7's day count is
    /// <c>int.MaxValue</c>, which overflows when widened (checked, in microseconds).
    /// </summary>
    private async Task<DeltaTable> CreateWidenedAsync(bool trustStatisticsProofs, bool changeDataFeed = false)
    {
        string root = Path.Combine(_tempDir, $"widened_{Guid.NewGuid():N}");
        Directory.CreateDirectory(root);
        var fs = new LocalTableFileSystem(root);
        _widenedFs = fs;
        var fileSchema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("d", Date32Type.Default, true))
            .Build();
        var days = new ArrowBuffer.Builder<int>();
        for (int i = 0; i < WidenedRows; i++)
            days.Append(i == WidenedBad ? int.MaxValue : 11_000 + i); // 2000-02-13 onwards; the bad row overflows
        var ids = new Int64Array.Builder();
        for (int i = 0; i < WidenedRows; i++)
            ids.Append(i);
        await using (var file = await fs.CreateAsync("data.parquet"))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false))
        {
            await writer.WriteRowGroupAsync(new RecordBatch(fileSchema,
                [ids.Build(), new Date32Array(days.Build(), ArrowBuffer.Empty, WidenedRows, 0, 0)], WidenedRows));
            await writer.CloseAsync();
        }

        await new EngineeredWood.DeltaLake.Log.TransactionLog(fs).WriteCommitAsync(0, new List<EngineeredWood.DeltaLake.Actions.DeltaAction>
        {
            new EngineeredWood.DeltaLake.Actions.ProtocolAction
            {
                MinReaderVersion = 3,
                MinWriterVersion = 7,
                ReaderFeatures = ["typeWidening", "deletionVectors", "timestampNtz"],
                WriterFeatures = changeDataFeed
                    ? ["typeWidening", "deletionVectors", "timestampNtz", "changeDataFeed"]
                    : ["typeWidening", "deletionVectors", "timestampNtz"],
            },
            new EngineeredWood.DeltaLake.Actions.MetadataAction
            {
                Id = "widened",
                Format = EngineeredWood.DeltaLake.Actions.Format.Parquet,
                SchemaString = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":false,"metadata":{}},{"name":"d","type":"timestamp_ntz","nullable":true,"metadata":{"delta.typeChanges":"[{\"fromType\":\"date\",\"toType\":\"timestamp_ntz\"}]"}}]}""",
                PartitionColumns = [],
                Configuration = new Dictionary<string, string>
                {
                    { EngineeredWood.DeltaLake.Schema.TypeWidening.EnableKey, "true" },
                    { EngineeredWood.DeltaLake.DeletionVectors.DeletionVectorConfig.EnableKey, "true" },
                    { "delta.enableChangeDataFeed", changeDataFeed ? "true" : "false" },
                },
            },
            new EngineeredWood.DeltaLake.Actions.AddFile
            {
                Path = "data.parquet",
                PartitionValues = new Dictionary<string, string>(),
                Size = new FileInfo(Path.Combine(root, "data.parquet")).Length,
                ModificationTime = 1000,
                DataChange = true,
            },
        });

        return await DeltaTable.OpenAsync(fs, new DeltaTableOptions { TrustStatisticsProofs = trustStatisticsProofs });
    }

    /// <summary>
    /// #1209 review: a row a deletion vector removed is never widened. Row 7's date overflows when widened; deleted,
    /// the scan and the change feed of its file return the other 19 rows (most of the batch, in two runs: the case a
    /// read would shape whole and slice, were the widening not one that checks its values).
    /// </summary>
    [Fact]
    public async Task ARowADeletionVectorRemoved_IsNeverWidened()
    {
        await using var table = await CreateWidenedAsync(trustStatisticsProofs: false, changeDataFeed: true);

        // Committed directly: a DELETE asks its condition of the file's rows as the table types them, row 7 included.
        var file = Assert.Single(table.CurrentSnapshot.ActiveFiles.Values);
        var vector = await new EngineeredWood.DeltaLake.DeletionVectors.DeletionVectorWriter(_widenedFs!)
            .CreateAsync(new long[] { WidenedBad });
        var txn = table.StartTransaction();
        txn.StageActions([Remove(file), file with { DeletionVector = vector, DataChange = true }]);
        await txn.CommitAsync();

        var expected = Enumerable.Range(0, WidenedRows).Where(i => i != WidenedBad).Select(i => (long)i).ToList();
        var rows = await ReadAsync(table, new DeltaReadOptions());
        Assert.Equal(expected, rows.Select(r => long.Parse(r.Split('|')[0], CultureInfo.InvariantCulture)).OrderBy(i => i));

        // The file's live rows, as the change feed of a commit that removes the file.
        file = Assert.Single(table.CurrentSnapshot.ActiveFiles.Values);
        txn = table.StartTransaction();
        txn.StageActions([Remove(file)]);
        long version = await txn.CommitAsync();
        var changed = new List<long>();
        await foreach (var b in table.ReadChangesAsync(new DeltaChangeReadOptions { StartVersion = version, EndVersion = version }))
        {
            using (b)
            {
                var ids = (Int64Array)b.Column(b.Schema.GetFieldIndex("id"));
                for (int r = 0; r < b.Length; r++)
                    changed.Add(ids.GetValue(r)!.Value);
            }
        }

        Assert.Equal(expected, changed.OrderBy(i => i).ToList());
    }

    private static EngineeredWood.DeltaLake.Actions.RemoveFile Remove(EngineeredWood.DeltaLake.Actions.AddFile file) => new()
    {
        Path = file.Path,
        DeletionTimestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        DataChange = true,
        PartitionValues = file.PartitionValues,
        Size = file.Size,
        DeletionVector = file.DeletionVector,
    };

    /// <summary>
    /// #807 review round 1: a proof must not hide an error the rows would raise. <c>id &gt;= 0L</c> proves
    /// <c>d IS NULL OR id &gt;= 0L</c> for the row group, but asked row by row the OR widens row 7's <c>d</c>, which
    /// overflows. A column whose type has changed is never one a proof may stand in for, so the scan and the DELETE
    /// raise with <see cref="DeltaTableOptions.TrustStatisticsProofs"/> on as they do with it off.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AProofDoesNotHideAWideningThatOverflows(bool trust)
    {
        await using var table = await CreateWidenedAsync(trust);
        var offered = new ConcurrentBag<bool>();
        table.RowFilterObserver = filter =>
        {
            foreach (var predicate in filter.Predicates)
                offered.Add(DeltaTable.OffersProof(predicate));
        };

        await Assert.ThrowsAsync<OverflowException>(() => ReadAsync(table, new DeltaReadOptions
        {
            Columns = ["id"], Filter = P("d IS NULL OR id >= 0L"), FilterRows = true,
        }));
        await Assert.ThrowsAsync<OverflowException>(() => table.DeleteAsync(P("d IS NULL OR id >= 0L")).AsTask());
        Assert.NotEmpty(offered);
        Assert.DoesNotContain(true, offered);
    }

    /// <summary>
    /// #807 review round 2: a proof must not skip a partition value the predicate would decode. The file's DATE partition
    /// value is "abc"; asked row by row, <c>part IS NULL OR id &gt;= 0L</c> decodes it and raises. Proven by its
    /// <c>id</c> branch, it would not. A predicate referencing a partition column is never offered a proof, so the scan
    /// and the DELETE raise with <see cref="DeltaTableOptions.TrustStatisticsProofs"/> on as they do with it off.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AProofDoesNotSkipAMalformedPartitionValue(bool trust)
    {
        const int rows = 20;
        string root = Path.Combine(_tempDir, $"badpart_{Guid.NewGuid():N}");
        Directory.CreateDirectory(root);
        var fs = new LocalTableFileSystem(root);
        var fileSchema = new Apache.Arrow.Schema.Builder().Field(new Field("id", Int64Type.Default, false)).Build();
        var ids = new Int64Array.Builder();
        for (int i = 0; i < rows; i++)
            ids.Append(i);
        await using (var file = await fs.CreateAsync("part=abc/data.parquet"))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false))
        {
            await writer.WriteRowGroupAsync(new RecordBatch(fileSchema, [ids.Build()], rows));
            await writer.CloseAsync();
        }

        await new EngineeredWood.DeltaLake.Log.TransactionLog(fs).WriteCommitAsync(0, new List<EngineeredWood.DeltaLake.Actions.DeltaAction>
        {
            new EngineeredWood.DeltaLake.Actions.ProtocolAction
            {
                MinReaderVersion = 3,
                MinWriterVersion = 7,
                ReaderFeatures = ["deletionVectors"],
                WriterFeatures = ["deletionVectors"],
            },
            new EngineeredWood.DeltaLake.Actions.MetadataAction
            {
                Id = "badpart",
                Format = EngineeredWood.DeltaLake.Actions.Format.Parquet,
                SchemaString = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":false,"metadata":{}},{"name":"part","type":"date","nullable":true,"metadata":{}}]}""",
                PartitionColumns = ["part"],
                Configuration = new Dictionary<string, string>
                {
                    { EngineeredWood.DeltaLake.DeletionVectors.DeletionVectorConfig.EnableKey, "true" },
                },
            },
            new EngineeredWood.DeltaLake.Actions.AddFile
            {
                Path = "part=abc/data.parquet",
                PartitionValues = new Dictionary<string, string> { ["part"] = "abc" },
                Size = new FileInfo(Path.Combine(root, "part=abc", "data.parquet")).Length,
                ModificationTime = 1000,
                DataChange = true,
            },
        });

        await using var table = await DeltaTable.OpenAsync(fs, new DeltaTableOptions { TrustStatisticsProofs = trust });
        var offered = new ConcurrentBag<bool>();
        table.RowFilterObserver = filter =>
        {
            foreach (var predicate in filter.Predicates)
                offered.Add(DeltaTable.OffersProof(predicate));
        };

        // Not `part = DATE'...'`: a DATE literal is a cast, which no proof stands in for anyway. IS NULL decodes the
        // value too ("abc" is no spelling of NULL), and is a form a proof would otherwise cover.
        const string sql = "part IS NULL OR id >= 0L";
        var scanError = await Record.ExceptionAsync(() => ReadAsync(table, new DeltaReadOptions
        {
            Columns = ["id"], Filter = P(sql), FilterRows = true,
        }));
        var deleteError = await Record.ExceptionAsync(() => table.DeleteAsync(P(sql)).AsTask());
        Assert.NotNull(scanError);
        Assert.NotNull(deleteError);
        Assert.DoesNotContain(true, offered);
    }

    // ---- The table --------------------------------------------------------------------------------------------------

    private static bool IsDeleted(int id) => id % 97 == 5;

    private static string Code(int id) => IsDeleted(id) ? "x" : (id % 7).ToString(CultureInfo.InvariantCulture);

    /// <summary>
    /// Three files of 2,000 rows in row groups of 1,000: <c>cat</c> c0..c7 and NULL every 11th row, dictionary-encoded;
    /// <c>code</c> '0'..'6', and 'x' on the rows a deletion vector deletes (unless <paramref name="deleteBadCodes"/> is
    /// false); <c>p</c> a partition, q0 or q1.
    /// </summary>
    private async Task<DeltaTable> CreateAsync(
        string name, int concurrency, bool deleteBadCodes = true, bool trustStatisticsProofs = false)
    {
        var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(Path.Combine(_tempDir, name)), TableSchema,
            new DeltaTableOptions
            {
                ParquetWriteOptions = ParquetWriteOptions.Default with { RowGroupMaxRows = 1_000, DataPageRowCountLimit = 100 },
                MaxConcurrentReads = concurrency,
                TrustStatisticsProofs = trustStatisticsProofs,
            },
            partitionColumns: ["p"],
            enableDeletionVectors: true);
        for (int f = 0; f < Files; f++)
        {
            var id = new Int64Array.Builder();
            var cat = new StringArray.Builder();
            var code = new StringArray.Builder();
            var p = new StringArray.Builder();
            for (int i = f * RowsPerFile; i < (f + 1) * RowsPerFile; i++)
            {
                id.Append(i);
                if (i % 11 == 0)
                    cat.AppendNull();
                else
                    cat.Append("c" + (i % 8).ToString(CultureInfo.InvariantCulture));
                code.Append(Code(i));
                p.Append(f == 1 ? "q1" : "q0");
            }

            await table.WriteAsync([new RecordBatch(TableSchema, [id.Build(), cat.Build(), code.Build(), p.Build()], RowsPerFile)]);
        }

        if (deleteBadCodes)
        {
            var (deleted, _) = await table.DeleteAsync(batch =>
            {
                var ids = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
                var bad = new BooleanArray.Builder().Reserve(ids.Length);
                for (int i = 0; i < ids.Length; i++)
                    bad.Append(IsDeleted((int)ids.GetValue(i)!.Value));
                return bad.Build();
            });
            Assert.True(deleted > 0);
        }

        return table;
    }

    private static async Task<List<string>> ReadAsync(DeltaTable table, DeltaReadOptions options)
    {
        var rows = new List<string>();
        await foreach (var batch in table.ReadAsync(options))
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var cells = new List<string>();
                    for (int c = 0; c < batch.ColumnCount; c++)
                    {
                        var column = batch.Column(c);
                        cells.Add(column.IsNull(r) ? "null" : column switch
                        {
                            Int64Array a => a.GetValue(r)!.Value.ToString(CultureInfo.InvariantCulture),
                            StringArray a => a.GetString(r),
                            _ => column.Data.DataType.Name,
                        });
                    }

                    rows.Add(string.Join("|", cells));
                }
            }
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }
}
