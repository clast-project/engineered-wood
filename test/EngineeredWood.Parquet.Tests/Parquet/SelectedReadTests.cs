// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Collections.Concurrent;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Arrow;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;
using EngineeredWood.Scans;
using Ex = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// <see cref="ParquetFileReader.ReadSelectedAsync"/> (#502, doc/row-level-filtering.md phase 1a): exactly the
/// rows a <see cref="RowFilter"/> and <see cref="IExcludedRows"/> select, each at its file position.
/// </summary>
/// <remarks>
/// The oracle reads the whole file without any pruning, evaluates the same predicates row by row with
/// <see cref="ArrowRowEvaluator"/> as one conjunction, removes the excluded positions, and renders the
/// projected columns. A selected read must return those rows, at those positions, in that order.
/// </remarks>
public class SelectedReadTests : IDisposable
{
    private const int Rows = 30_000;
    private const int RowsPerGroup = 10_000;

    private static readonly ArrowRowEvaluator Evaluator = new();

    private readonly string _tempDir;

    public SelectedReadTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-selected-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_tempDir, recursive: true); } catch (IOException) { }
    }

    // ---- The oracle sweep --------------------------------------------------------------------------------

    private static readonly Dictionary<string, Predicate[]> Filters = new()
    {
        ["id point"] = [Ex.Equal("id", LiteralValue.Of(12_345L))],
        ["id 10% (two conjuncts)"] = [
            Ex.GreaterThanOrEqual("id", LiteralValue.Of(5_000L)),
            Ex.LessThan("id", LiteralValue.Of(8_000L))],
        ["k 1%"] = [Ex.LessThan("k", LiteralValue.Of(10))],
        ["k 90%"] = [Ex.LessThan("k", LiteralValue.Of(900))],
        ["n > 500 (nulls)"] = [Ex.GreaterThan("n", LiteralValue.Of(500))],
        ["s = cat-03"] = [Ex.Equal("s", LiteralValue.Of("cat-03"))],
        ["k < 500, n > 100"] = [
            Ex.LessThan("k", LiteralValue.Of(500)),
            Ex.GreaterThan("n", LiteralValue.Of(100))],
        ["nothing"] = [Ex.LessThan("k", LiteralValue.Of(0))],

        // A few holes in a row group (#1193): its rows come back as one slice per run.
        ["all but one id"] = [Ex.NotEqual("id", LiteralValue.Of(12_345L))],
        ["all but ids at word and group edges"] = [
            Ex.NotEqual("id", LiteralValue.Of(63L)),
            Ex.NotEqual("id", LiteralValue.Of(64L)),
            Ex.NotEqual("id", LiteralValue.Of(9_999L)),
            Ex.NotEqual("id", LiteralValue.Of(20_000L))],
    };

    private static readonly Dictionary<string, string[]?> Projections = new()
    {
        ["all"] = null,
        ["id, tags"] = ["id", "tags"],
        ["pt, id, s"] = ["pt", "id", "s"],
        ["s, k"] = ["s", "k"],

        // Flat columns only, with output columns no filter reads: the reads that can go in two passes.
        ["id, note"] = ["id", "note"],
        ["note, k, flag, id"] = ["note", "k", "flag", "id"],

        // Dotted paths into a struct (#783): one leaf, leaves out of schema order, a flat column named twice beside one.
        ["pt.x"] = ["pt.x"],
        ["pt.y, id, pt.x"] = ["pt.y", "id", "pt.x"],
        ["id, pt.x, id"] = ["id", "pt.x", "id"],
    };

    public static IEnumerable<object[]> Cases()
    {
        foreach (var filter in Filters.Keys)
        {
            foreach (var projection in Projections.Keys)
            {
                foreach (int concurrency in new[] { 1, 4 })
                {
                    // Pruning and exclusions vary together with the concurrency, to keep the sweep small:
                    // serial reads prune by nothing and exclude nothing; parallel ones prune by the filter
                    // and exclude 5% of rows. Each is read in one pass and, where it can be, in two.
                    yield return [filter, projection, concurrency, false];
                    yield return [filter, projection, concurrency, true];
                }
            }
        }
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task ReturnsExactlyTheSelectedRowsAtTheirPositions(string filterName, string projectionName, int concurrency, bool twoPass)
    {
        var filter = Filters[filterName];
        var projection = Projections[projectionName];
        bool parallel = concurrency > 1;
        var excluded = parallel ? TestExclusions.Random(Rows, 0.05, seed: 7) : null;

        string path = await WriteFileAsync();
        var expected = await OracleAsync(path, filter, projection, excluded);

        var options = new ParquetReadOptions { MaxConcurrentRowGroups = concurrency, BatchSize = parallel ? 3_000 : null };
        var scan = new ParquetScan
        {
            Columns = projection,
            Prune = parallel ? Ex.And(filter) : null,
            RowFilter = ToRowFilter(filter),
            ExcludedRows = excluded,
        };

        var actual = await ReadAsync(path, options, scan, twoPass);

        Assert.Equal(expected.Count, actual.Count);
        for (int i = 0; i < expected.Count; i++)
            Assert.Equal(expected[i], actual[i]);
    }

    // ---- Three-valued AND ----------------------------------------------------------------------------------

    [Fact]
    public async Task NullRowsReachLaterPredicatesButAreNotReturned_FalseRowsReachNothing()
    {
        string path = await WriteFileAsync();
        var first = Ex.GreaterThan("n", LiteralValue.Of(500)); // NULL where n is null
        var seen = new ConcurrentBag<long>();
        var second = new RowPredicate(["id"], batch =>
        {
            var ids = (Int64Array)batch.Column(0);
            for (int i = 0; i < ids.Length; i++)
                seen.Add(ids.GetValue(i)!.Value);
            return AllTrue(batch.Length);
        });

        var scan = new ParquetScan
        {
            Columns = ["id"],
            RowFilter = new RowFilter(ToRowPredicate(first), second),
        };
        var actual = await ReadAsync(path, new ParquetReadOptions(), scan);

        // The second predicate sees the rows the first answered TRUE or NULL for, and no others.
        var (n, _) = await ColumnAsync<Int32Array>(path, "n");
        var expectedSeen = Enumerable.Range(0, Rows).Where(r => n[r] is null || n[r] > 500).Select(r => (long)r).ToHashSet();
        Assert.Equal(expectedSeen, seen.ToHashSet());
        Assert.Equal(expectedSeen.Count, seen.Count);

        // Only TRUE rows come back.
        var expectedReturned = Enumerable.Range(0, Rows).Where(r => n[r] > 500).Select(r => (long)r).ToList();
        Assert.Equal(expectedReturned, actual.Select(PositionOf).ToList());
    }

    [Fact]
    public async Task ExcludedRowsNeverReachAPredicate()
    {
        string path = await WriteFileAsync();
        var excluded = TestExclusions.Random(Rows, 0.2, seed: 11);
        var seen = new ConcurrentBag<long>();
        var spy = new RowPredicate(["id"], batch =>
        {
            var ids = (Int64Array)batch.Column(0);
            for (int i = 0; i < ids.Length; i++)
                seen.Add(ids.GetValue(i)!.Value);
            return AllTrue(batch.Length);
        });

        var actual = await ReadAsync(path, new ParquetReadOptions { MaxConcurrentRowGroups = 4 },
            new ParquetScan { Columns = ["id"], RowFilter = new RowFilter(spy), ExcludedRows = excluded });

        Assert.DoesNotContain(seen, excluded.Contains);
        Assert.Equal(Rows - excluded.Count, seen.Count);
        Assert.Equal(Rows - excluded.Count, actual.Count);
    }

    /// <summary>
    /// A row group whose every row is excluded is skipped unread: none of its column chunks is requested (by
    /// recorded byte range, as <c>RowSkipReadTests</c> checks), and none of its rows reaches a predicate. The
    /// groups around it are read, so the check is not vacuous.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task AWhollyExcludedRowGroupIsNotRead(int concurrency)
    {
        string path = await WriteFileAsync();
        var excluded = new TestExclusions(Enumerable.Range(RowsPerGroup, RowsPerGroup).Select(i => (long)i));
        var seen = new ConcurrentBag<long>();
        var spy = new RowPredicate(["id"], batch =>
        {
            var ids = (Int64Array)batch.Column(0);
            for (int i = 0; i < ids.Length; i++)
                seen.Add(ids.GetValue(i)!.Value);
            return AllTrue(batch.Length);
        });

        var counting = new RequestCountingFile(new LocalRandomAccessFile(path));
        int rows = 0;
        FileMetaData metadata;
        await using (counting)
        using (var reader = new ParquetFileReader(counting, ownsFile: false, new ParquetReadOptions { MaxConcurrentRowGroups = concurrency }))
        {
            metadata = await reader.ReadMetadataAsync();
            var scan = new ParquetScan { Columns = ["id", "s"], RowFilter = new RowFilter(spy), ExcludedRows = excluded };
            await foreach (var selected in reader.ReadSelectedAsync(scan))
            {
                using (selected)
                    rows += selected.Batch.Length;
            }
        }

        Assert.Equal(Rows - RowsPerGroup, rows);
        Assert.DoesNotContain(seen, id => id >= RowsPerGroup && id < 2 * RowsPerGroup);

        var requested = counting.RequestRanges.SelectMany(r => r).ToList();
        foreach (var (offset, length) in ChunkRanges(metadata.RowGroups[1]))
        {
            // The one overlap allowed, as in RowSkipReadTests: the reader pads a dictionary chunk's read by up to
            // 100 bytes past its end (the PARQUET-816 workaround), which can run into the next group's first chunk.
            Assert.DoesNotContain(requested, r =>
                r.Offset < offset + length && offset < r.Offset + r.Length
                && !(r.Offset < offset && r.Offset + r.Length <= offset + 100));
        }

        foreach (int kept in new[] { 0, 2 })
        {
            var (offset, _) = ChunkRanges(metadata.RowGroups[kept]).First();
            Assert.Contains(requested, r => r.Offset <= offset && offset < r.Offset + r.Length);
        }
    }

    /// <summary>A row group's column chunks, from the first page (a dictionary page when there is one).</summary>
    private static IEnumerable<(long Offset, long Length)> ChunkRanges(EngineeredWood.Parquet.Metadata.RowGroup rowGroup)
    {
        foreach (var chunk in rowGroup.Columns)
        {
            var meta = chunk.MetaData!;
            long start = meta.DictionaryPageOffset is { } d && d > 0 && d < meta.DataPageOffset ? d : meta.DataPageOffset;
            yield return (start, meta.TotalCompressedSize);
        }
    }

    /// <summary>
    /// When an earlier predicate rejects every row of a batch, a later one is still asked, over no rows, as
    /// <c>EvalAnd</c> asks every operand over an empty selection. One that cannot be evaluated at all still
    /// raises then, as the whole conjunction does in a post-filter.
    /// </summary>
    [Fact]
    public async Task APredicateAfterOneThatRejectsEverythingIsStillAskedOverNoRows()
    {
        string path = await WriteFileAsync();
        var rejectAll = Ex.LessThan("k", LiteralValue.Of(0));
        var calls = new ConcurrentBag<int>();
        var spy = new RowPredicate(["id"], batch =>
        {
            calls.Add(batch.Length);
            return AllTrue(batch.Length);
        });

        var actual = await ReadAsync(path, new ParquetReadOptions { BatchSize = 5_000 },
            new ParquetScan { Columns = ["id"], RowFilter = new RowFilter(ToRowPredicate(rejectAll), spy) });

        Assert.Empty(actual);
        Assert.Equal(Rows / 5_000, calls.Count); // once per batch
        Assert.All(calls, length => Assert.Equal(0, length));
    }

    /// <summary>The differential form: a comparison with no common type (a struct against an integer) raises
    /// over an empty batch, so the conjunction raises in a post-filter, and the split read raises the same way.</summary>
    [Fact]
    public async Task AnUnevaluablePredicateRaisesEvenWhenNoRowReachesIt()
    {
        string path = await WriteFileAsync();
        var rejectAll = Ex.LessThan("k", LiteralValue.Of(0));
        var unevaluable = Ex.Equal("pt", LiteralValue.Of(1));

        // The oracle: the whole conjunction over a batch.
        await using (var file = new LocalRandomAccessFile(path))
        using (var reader = new ParquetFileReader(file, ownsFile: false))
        using (var batch = await reader.ReadRowGroupAsync(0, ["k", "pt"]))
        {
            var expected = Record.Exception(() => Evaluator.EvaluatePredicate(Ex.And(rejectAll, unevaluable), batch));
            Assert.NotNull(expected);

            var split = new RowFilter(ToRowPredicate(rejectAll), new RowPredicate(["pt"], b => Evaluator.EvaluatePredicate(unevaluable, b)));
            var actual = await Record.ExceptionAsync(() => ReadAsync(path, new ParquetReadOptions(),
                new ParquetScan { Columns = ["id"], RowFilter = split }));
            Assert.NotNull(actual);
            Assert.Equal(expected!.GetType(), actual!.GetType());
        }
    }

    // ---- Buffer ownership ----------------------------------------------------------------------------------

    /// <summary>
    /// With view output, a gather shares the source's data buffers (<c>ArrowCompute.TakeVarBinaryView</c>), and
    /// the reader builds those buffers in native memory. Values longer than a view holds inline live there, so
    /// they read back right only if neither the predicate's gathered input nor the decoded batch frees buffers
    /// the output still points into. The first predicate drops about half the rows, so the second is handed a
    /// gathered batch.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task OutOfLineViewValuesSurviveTheGathers(int concurrency)
    {
        string path = await WriteFileAsync();
        var first = Ex.LessThan("k", LiteralValue.Of(500));
        var second = new RowPredicate(["note", "k"], batch =>
        {
            // Reads every value it is handed, out-of-line bytes included, and keeps rows by their first character.
            var notes = (StringViewArray)batch.Column(0);
            var builder = new BooleanArray.Builder().Reserve(notes.Length);
            for (int i = 0; i < notes.Length; i++)
                builder.Append(notes.GetString(i)[0] <= '7');
            return builder.Build();
        });

        var options = new ParquetReadOptions
        {
            ByteArrayOutput = ByteArrayOutputKind.ViewType,
            MaxConcurrentRowGroups = concurrency,
            BatchSize = 2_000,
        };
        var actual = await ReadAsync(path, options,
            new ParquetScan { Columns = ["id", "note"], RowFilter = new RowFilter(ToRowPredicate(first), second) });

        // The same rows from a default (StringArray) read, rendered the same way (bytes).
        var (k, _) = await ColumnAsync<Int32Array>(path, "k");
        var notesByRow = await NotesAsync(path);
        var expected = Enumerable.Range(0, Rows)
            .Where(r => k[r] < 500 && notesByRow[r][0] <= '7')
            .Select(r => $"{r}:{notesByRow[r]}")
            .ToList();
        Assert.Equal(expected, actual.Select(a => $"{PositionOf(a)}:{NoteOf(a)}").ToList());
    }

    /// <summary>
    /// A predicate may answer with one of its own input columns: <c>WHERE flag</c> over a boolean column. The
    /// mask is then the reader's column (every row live) or the gathered copy's (some rows live), and disposing
    /// it as a mask must not free a column the read still returns.
    /// </summary>
    [Theory]
    [InlineData(false, 1)]
    [InlineData(false, 4)]
    [InlineData(true, 1)]
    [InlineData(true, 4)]
    public async Task APredicateMayAnswerWithItsOwnInputColumn(bool afterAnotherPredicate, int concurrency)
    {
        string path = await WriteFileAsync();
        var itself = new RowPredicate(["flag"], batch => (BooleanArray)batch.Column(0));
        var filter = afterAnotherPredicate
            ? new RowFilter(ToRowPredicate(Ex.LessThan("k", LiteralValue.Of(500))), itself)
            : new RowFilter(itself);
        var conjuncts = afterAnotherPredicate
            ? new Predicate[] { Ex.LessThan("k", LiteralValue.Of(500)), Ex.Equal("flag", LiteralValue.Of(true)) }
            : new Predicate[] { Ex.Equal("flag", LiteralValue.Of(true)) };

        var expected = await OracleAsync(path, conjuncts, ["id", "flag"], excluded: null);
        var actual = await ReadAsync(path, new ParquetReadOptions { MaxConcurrentRowGroups = concurrency, BatchSize = 4_000 },
            new ParquetScan { Columns = ["id", "flag"], RowFilter = filter });

        Assert.NotEmpty(expected);
        Assert.Equal(expected, actual);
    }

    /// <summary>
    /// The same in a two-pass read, where the view column is an output the predicates do not read, so the second
    /// pass decodes and gathers it: sparsely (a few blocks) and densely (the whole row group).
    /// </summary>
    [Theory]
    [InlineData(true, 1)]
    [InlineData(true, 4)]
    [InlineData(false, 1)]
    [InlineData(false, 4)]
    public async Task OutOfLineViewValuesSurviveTwoPasses(bool sparse, int concurrency)
    {
        string path = await WriteFileAsync();
        // Sparse: a run of ids in one block of each row group. Dense: k < 10, about 1% of rows, in every block.
        var filter = sparse
            ? new RowPredicate(["id"], batch =>
            {
                var ids = (Int64Array)batch.Column(0);
                var builder = new BooleanArray.Builder().Reserve(ids.Length);
                for (int i = 0; i < ids.Length; i++)
                    builder.Append(ids.GetValue(i) % RowsPerGroup < 500);
                return builder.Build();
            })
            : ToRowPredicate(Ex.LessThan("k", LiteralValue.Of(10)));

        var options = new ParquetReadOptions { ByteArrayOutput = ByteArrayOutputKind.ViewType, MaxConcurrentRowGroups = concurrency };
        var actual = await ReadAsync(path, options, new ParquetScan { Columns = ["id", "note"], RowFilter = new RowFilter(filter) });

        var (k, _) = await ColumnAsync<Int32Array>(path, "k");
        var notesByRow = await NotesAsync(path);
        var expected = Enumerable.Range(0, Rows)
            .Where(r => sparse ? r % RowsPerGroup < 500 : k[r] < 10)
            .Select(r => $"{r}:{notesByRow[r]}")
            .ToList();
        Assert.Equal(expected, actual.Select(a => $"{PositionOf(a)}:{NoteOf(a)}").ToList());
    }

    private static string NoteOf(string positionAndRow) =>
        System.Text.Encoding.UTF8.GetString(Convert.FromBase64String(positionAndRow[(positionAndRow.LastIndexOf('|') + 1)..]));

    private static async Task<string[]> NotesAsync(string path)
    {
        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false);
        var notes = new List<string>();
        await foreach (var batch in reader.ReadAllAsync(["note"]))
        {
            using (batch)
            {
                var array = (StringArray)batch.Column(0);
                for (int i = 0; i < array.Length; i++)
                    notes.Add(array.GetString(i));
            }
        }

        return notes.ToArray();
    }

    // ---- Slices of a few runs (#1193) ------------------------------------------------------------------------

    /// <summary>
    /// A row group whose selected rows lie in a few runs comes back as one batch per run, each contiguous and each but a
    /// group's last saying it shares its buffers with the next; a group with no hole comes back whole.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFewHolesComeBackAsOneBatchPerRun(bool explicitPositions)
    {
        string path = await WriteFileAsync();
        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false) { TwoPassReads = false };
        var scan = new ParquetScan
        {
            Columns = ["id", "tags", "pt", "flag"],
            ExcludedRows = new TestExclusions([0, 100, 101, 5_000, 9_999, 25_000]),
            ExplicitPositions = explicitPositions,
        };

        var seen = new List<(long First, int Length, bool SharesNext)>();
        await foreach (var selected in reader.ReadSelectedAsync(scan))
        {
            using (selected)
            {
                Assert.True(selected.Positions.IsContiguous);
                var ids = (Int64Array)selected.Batch.Column(0);
                for (int i = 0; i < ids.Length; i++)
                    Assert.Equal(selected.Positions.FirstRow + i, ids.GetValue(i));
                seen.Add((selected.Positions.FirstRow, selected.Batch.Length, selected.SharesBuffersWithNext));
            }
        }

        Assert.Equal(
            [
                (1, 99, true), (102, 4_898, true), (5_001, 4_998, false),
                (10_000, 10_000, false),
                (20_000, 5_000, true), (25_001, 4_999, false),
            ],
            seen);
    }

    /// <summary>
    /// A parallel read that stops part-way through a row group's slices hands back every byte it charged: the
    /// slices still to come carried the group's charge.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task StoppingAmongTheSlicesReturnsTheirCharge(int take)
    {
        string path = await WriteFileAsync();
        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(
            file, ownsFile: false, new ParquetReadOptions { MaxConcurrentRowGroups = 3 }) { TwoPassReads = false };
        var scan = new ParquetScan
        {
            Columns = ["id", "note"],
            ExcludedRows = new TestExclusions([10, 20, 30, 10_010, 10_020, 20_010]),
        };

        int n = 0;
        await foreach (var selected in reader.ReadSelectedAsync(scan))
        {
            selected.Dispose();
            if (++n == take)
                break;
        }

        Assert.NotNull(reader.LastScanBudget);
        Assert.True(reader.LastScanBudget!.Peak > 0);
        Assert.Equal(0, reader.LastScanBudget.Used);
        Assert.Equal(0, reader.LastScanBudget.LeftAtClose);
    }

    // ---- Positions -----------------------------------------------------------------------------------------

    [Fact]
    public async Task ContiguousSurvivorsNeedNoExplicitPositions()
    {
        string path = await WriteFileAsync();
        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false, new ParquetReadOptions { BatchSize = 1_000 });
        var scan = new ParquetScan
        {
            Columns = ["id"],
            RowFilter = ToRowFilter([Ex.GreaterThanOrEqual("id", LiteralValue.Of(2_500L)), Ex.LessThan("id", LiteralValue.Of(4_000L))]),
        };

        int batches = 0;
        await foreach (var selected in reader.ReadSelectedAsync(scan))
        {
            using (selected)
            {
                Assert.True(selected.Positions.IsContiguous);
                var ids = (Int64Array)selected.Batch.Column(0);
                for (int i = 0; i < ids.Length; i++)
                    Assert.Equal(ids.GetValue(i)!.Value, selected.Positions[i]);
                batches++;
            }
        }

        Assert.True(batches >= 2);
    }

    [Fact]
    public async Task ScatteredSurvivorsCarryEachRowsPosition()
    {
        string path = await WriteFileAsync();
        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false);
        var scan = new ParquetScan { Columns = ["id"], RowFilter = ToRowFilter([Ex.LessThan("k", LiteralValue.Of(100))]) };

        long rows = 0;
        await foreach (var selected in reader.ReadSelectedAsync(scan))
        {
            using (selected)
            {
                Assert.False(selected.Positions.IsContiguous);
                Assert.Equal(selected.Batch.Length, selected.Positions.Explicit!.Length);
                var ids = (Int64Array)selected.Batch.Column(0);
                for (int i = 0; i < ids.Length; i++)
                    Assert.Equal(ids.GetValue(i)!.Value, selected.Positions[i]);
                rows += ids.Length;
            }
        }

        Assert.InRange(rows, 1, Rows / 2);
    }

    /// <summary>
    /// <see cref="ParquetScan.ExplicitPositions"/> off (#1187): the same rows come back, a batch whose rows are
    /// contiguous still knows their positions, and one with gaps lists none (<see cref="RowPositions.Omitted"/>) and
    /// refuses to answer one, in one pass and in two, serially and in parallel.
    /// </summary>
    [Theory]
    [InlineData("k 1%", false, 1)]
    [InlineData("k 1%", true, 1)]
    [InlineData("k 1%", true, 4)]
    [InlineData("k 90%", false, 4)]
    [InlineData("k 90%", true, 1)]
    [InlineData("id 10% (two conjuncts)", false, 1)]
    [InlineData("id 10% (two conjuncts)", true, 4)]
    public async Task WithoutExplicitPositionsTheRowsAreTheSameAndGapsAreOmitted(string filterName, bool twoPass, int concurrency)
    {
        string path = await WriteFileAsync();
        var options = new ParquetReadOptions { MaxConcurrentRowGroups = concurrency, BatchSize = concurrency > 1 ? 3_000 : null };
        var scan = new ParquetScan { Columns = ["id", "note"], RowFilter = ToRowFilter(Filters[filterName]) };

        var expected = await ReadAsync(path, options, scan, twoPass);

        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false, options) { TwoPassReads = twoPass };
        var actual = new List<string>();
        int omitted = 0;
        await foreach (var selected in reader.ReadSelectedAsync(scan with { ExplicitPositions = false }))
        {
            using (selected)
            {
                var positions = selected.Positions;
                Assert.Null(positions.Explicit);
                var ids = (Int64Array)selected.Batch.Column(0); // id is the row's position
                Assert.Equal(ids.GetValue(0)!.Value, positions.FirstRow);
                if (positions.Omitted)
                {
                    omitted++;
                    Assert.False(positions.IsContiguous);
                    Assert.NotEqual(ids.GetValue(ids.Length - 1)!.Value - ids.GetValue(0)!.Value + 1, ids.Length);
                    Assert.Throws<InvalidOperationException>(() => positions[0]);
                }
                else
                {
                    Assert.True(positions.IsContiguous);
                    for (int i = 0; i < ids.Length; i++)
                        Assert.Equal(ids.GetValue(i)!.Value, positions[i]);
                }

                for (int i = 0; i < selected.Batch.Length; i++)
                    actual.Add($"{ids.GetValue(i)}:{ArrowValues.RenderRow(selected.Batch, i)}");
            }
        }

        Assert.Equal(expected, actual);
        // The scattered filters leave gaps in every batch; the range keeps its rows contiguous.
        if (filterName.StartsWith("k", StringComparison.Ordinal))
            Assert.True(omitted > 0);
        else
            Assert.Equal(0, omitted);
    }

    /// <summary>
    /// A positions-only read (no columns), as a DELETE needs: the batches have no columns, but their lengths and
    /// positions are exactly the selected rows.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task APositionsOnlyReadReturnsTheSelectedPositions(int concurrency)
    {
        string path = await WriteFileAsync();
        var excluded = TestExclusions.Random(Rows, 0.1, seed: 3);
        var filter = Ex.LessThan("k", LiteralValue.Of(100));

        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false, new ParquetReadOptions { MaxConcurrentRowGroups = concurrency });
        var positions = new List<long>();
        await foreach (var selected in reader.ReadSelectedAsync(
                           new ParquetScan { Columns = [], RowFilter = ToRowFilter([filter]), ExcludedRows = excluded }))
        {
            using (selected)
            {
                Assert.Equal(0, selected.Batch.ColumnCount);
                for (int i = 0; i < selected.Batch.Length; i++)
                    positions.Add(selected.Positions[i]);
            }
        }

        var (k, _) = await ColumnAsync<Int32Array>(path, "k");
        var expected = Enumerable.Range(0, Rows).Where(r => k[r] < 100 && !excluded.Contains(r)).Select(r => (long)r);
        Assert.Equal(expected, positions);
    }

    // ---- Errors --------------------------------------------------------------------------------------------

    private sealed class PredicateFailure() : Exception("the predicate failed");

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task APredicatesExceptionPropagates(int concurrency)
    {
        string path = await WriteFileAsync();
        var failing = new RowPredicate(["id"], batch =>
        {
            var ids = (Int64Array)batch.Column(0);
            for (int i = 0; i < ids.Length; i++)
            {
                if (ids.GetValue(i) == 25_000)
                    throw new PredicateFailure();
            }

            return AllTrue(batch.Length);
        });

        await Assert.ThrowsAsync<PredicateFailure>(() => ReadAsync(path,
            new ParquetReadOptions { MaxConcurrentRowGroups = concurrency },
            new ParquetScan { Columns = ["id"], RowFilter = new RowFilter(failing) }));
    }

    [Fact]
    public async Task AMaskOfTheWrongLengthIsRefused()
    {
        string path = await WriteFileAsync();
        var wrong = new RowPredicate(["id"], batch => AllTrue(batch.Length - 1));
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => ReadAsync(path, new ParquetReadOptions(),
            new ParquetScan { Columns = ["id"], RowFilter = new RowFilter(wrong) }));
        Assert.Contains("mask", error.Message);
    }

    [Fact]
    public async Task APredicateOnALeafPathIsRefused()
    {
        string path = await WriteFileAsync();
        var leaf = new RowPredicate(["pt.x"], batch => AllTrue(batch.Length));
        await Assert.ThrowsAsync<ArgumentException>(() => ReadAsync(path, new ParquetReadOptions(),
            new ParquetScan { Columns = ["id"], RowFilter = new RowFilter(leaf) }));
    }

    [Fact]
    public async Task APredicateOnAColumnProjectedInPartIsRefused()
    {
        string path = await WriteFileAsync();
        var whole = new RowPredicate(["pt"], batch => AllTrue(batch.Length));
        await Assert.ThrowsAsync<ArgumentException>(() => ReadAsync(path, new ParquetReadOptions(),
            new ParquetScan { Columns = ["pt.x", "id"], RowFilter = new RowFilter(whole) }));
    }

    [Fact]
    public void APredicateMustNameItsColumnsOnce()
    {
        Assert.Throws<ArgumentException>(() => new RowPredicate([], b => AllTrue(b.Length)));
        Assert.Throws<ArgumentException>(() => new RowPredicate(["id", "id"], b => AllTrue(b.Length)));
        Assert.Throws<ArgumentException>(() => new RowFilter());
    }

    // ---- Whole-batch answers (#502 phase 5a) ----------------------------------------------------------------

    public static IEnumerable<object[]> WholeBatchCases()
    {
        foreach (var filter in Filters.Keys)
        {
            foreach (int concurrency in new[] { 1, 4 })
            {
                foreach (bool twoPass in new[] { false, true })
                    yield return [filter, concurrency, twoPass];
            }
        }
    }

    /// <summary>
    /// The oracle sweep with every predicate offering whole-batch answers and the reader taking them whenever a row is
    /// live: the same rows at the same positions.
    /// </summary>
    [Theory]
    [MemberData(nameof(WholeBatchCases))]
    public async Task WholeBatchAnswersReturnTheSelectedRows(string filterName, int concurrency, bool twoPass)
    {
        var filter = Filters[filterName];
        string[] projection = ["note", "k", "flag", "id"];
        bool parallel = concurrency > 1;
        var excluded = TestExclusions.Random(Rows, 0.05, seed: 7);

        string path = await WriteFileAsync();
        var expected = await OracleAsync(path, filter, projection, excluded);

        var options = new ParquetReadOptions { MaxConcurrentRowGroups = concurrency, BatchSize = parallel ? 3_000 : null };
        var scan = new ParquetScan
        {
            Columns = projection,
            RowFilter = ToRowFilter(filter, wholeBatch: true),
            ExcludedRows = excluded,
        };

        var actual = await ReadAsync(path, options, scan, twoPass, wholeBatchLiveShare: 0);
        Assert.Equal(expected, actual);
    }

    /// <summary>
    /// A predicate offering whole-batch answers is asked about the whole batch, rows an earlier predicate or the
    /// exclusions dropped included, once the live share reaches the reader's threshold; below it, it is asked about a
    /// gather of the live rows only. Either way the result is the same.
    /// </summary>
    [Theory]
    [InlineData(0.0, true)]     // always whole
    [InlineData(0.5, true)]     // the first predicate keeps 90%, less 5% excluded
    [InlineData(0.95, false)]   // ... which is below 95%
    [InlineData(1.01, false)]   // never
    public async Task AWholeBatchIsAskedForOnlyAtTheThreshold(double share, bool whole)
    {
        string path = await WriteFileAsync();
        var excluded = TestExclusions.Random(Rows, 0.05, seed: 3);
        var first = ToRowPredicate(Ex.LessThan("k", LiteralValue.Of(900)));
        var asked = new ConcurrentBag<long>();
        var answeredWhole = new ConcurrentBag<long>();
        var second = new RowPredicate(["id"], batch =>
        {
            RecordIds(batch, asked);
            return AllTrue(batch.Length);
        })
        {
            EvaluateWholeBatch = batch =>
            {
                RecordIds(batch, answeredWhole);
                return AllTrue(batch.Length);
            },
        };

        var actual = await ReadAsync(path, new ParquetReadOptions { BatchSize = 2_500 },
            new ParquetScan { Columns = ["id"], RowFilter = new RowFilter(first, second), ExcludedRows = excluded },
            twoPass: false, wholeBatchLiveShare: share);

        var (k, _) = await ColumnAsync<Int32Array>(path, "k");
        var expected = Enumerable.Range(0, Rows).Where(r => k[r] < 900 && !excluded.Contains(r)).Select(r => (long)r).ToList();
        Assert.Equal(expected, actual.Select(PositionOf).ToList());
        if (whole)
        {
            // Every row of every batch, live or not, and the gathered path never.
            Assert.Empty(asked);
            Assert.Equal(Rows, answeredWhole.Count);
        }
        else
        {
            Assert.Empty(answeredWhole);
            Assert.Equal(expected.ToHashSet(), asked.ToHashSet());
            Assert.Equal(expected.Count, asked.Count);
        }
    }

    /// <summary>A predicate that declines a whole batch is asked about the live rows instead, as if it offered none.</summary>
    [Fact]
    public async Task ADeclinedWholeBatchFallsBackToTheLiveRows()
    {
        string path = await WriteFileAsync();
        var excluded = TestExclusions.Random(Rows, 0.05, seed: 5);
        var asked = new ConcurrentBag<long>();
        int declined = 0;
        var spy = new RowPredicate(["id"], batch =>
        {
            RecordIds(batch, asked);
            return AllTrue(batch.Length);
        })
        {
            EvaluateWholeBatch = _ =>
            {
                Interlocked.Increment(ref declined);
                return null;
            },
        };

        var actual = await ReadAsync(path, new ParquetReadOptions { MaxConcurrentRowGroups = 4 },
            new ParquetScan { Columns = ["id"], RowFilter = new RowFilter(spy), ExcludedRows = excluded },
            wholeBatchLiveShare: 0);

        Assert.True(declined > 0);
        Assert.DoesNotContain(asked, excluded.Contains);
        Assert.Equal(Rows - excluded.Count, asked.Count);
        Assert.Equal(Rows - excluded.Count, actual.Count);
    }

    [Fact]
    public async Task AWholeBatchMaskOfTheWrongLengthIsRefused()
    {
        string path = await WriteFileAsync();
        var excluded = TestExclusions.Random(Rows, 0.05, seed: 5);
        var wrong = new RowPredicate(["id"], batch => AllTrue(batch.Length))
        {
            EvaluateWholeBatch = batch => AllTrue(batch.Length - 1),
        };
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => ReadAsync(path, new ParquetReadOptions(),
            new ParquetScan { Columns = ["id"], RowFilter = new RowFilter(wrong), ExcludedRows = excluded },
            wholeBatchLiveShare: 0));
        Assert.Contains("mask", error.Message);
    }

    private static void RecordIds(RecordBatch batch, ConcurrentBag<long> into)
    {
        var ids = (Int64Array)batch.Column(0);
        for (int i = 0; i < ids.Length; i++)
            into.Add(ids.GetValue(i)!.Value);
    }

    // ---- Statistics proofs (#502 phase 5c) ----------------------------------------------------------------

    /// <summary>
    /// A predicate whose proof a row group's statistics establish is not asked about that group: <c>id</c> is sorted, so
    /// <c>id &gt;= 5000</c> holds for every row of groups 1 and 2 and only group 0 is asked. The rows are the oracle's,
    /// with or without a second predicate after it, in one pass or two, serial or parallel, with exclusions.
    /// </summary>
    [Theory]
    [InlineData(1, false, false, false)]
    [InlineData(1, true, false, false)]
    [InlineData(4, false, true, false)]
    [InlineData(4, true, true, false)]
    [InlineData(1, false, true, true)]   // the proven predicate second: the right one is dropped
    [InlineData(4, true, true, true)]
    public async Task APredicateItsRowGroupsStatisticsProveIsNotAskedThere(
        int concurrency, bool twoPass, bool second, bool provenSecond)
    {
        string path = await WriteFileAsync();
        var excluded = TestExclusions.Random(Rows, 0.05, seed: 13);
        var proven = Ex.GreaterThanOrEqual("id", LiteralValue.Of(5_000L));
        var asked = new ConcurrentBag<long>();
        var spy = new RowPredicate(["id"], batch =>
        {
            RecordIds(batch, asked);
            return Evaluator.EvaluatePredicate(proven, batch);
        }) { Proof = proven };
        var predicates = new List<RowPredicate> { spy };
        Predicate[] oracle = [proven];
        if (second)
        {
            var k = Ex.LessThan("k", LiteralValue.Of(500));
            if (provenSecond)
            {
                predicates.Insert(0, ToRowPredicate(k));
                oracle = [k, proven];
            }
            else
            {
                predicates.Add(ToRowPredicate(k));
                oracle = [proven, k];
            }
        }

        string[] projection = ["id", "note"];
        var expected = await OracleAsync(path, oracle, projection, excluded);
        var actual = await ReadAsync(path,
            new ParquetReadOptions { MaxConcurrentRowGroups = concurrency, BatchSize = concurrency > 1 ? 3_000 : null },
            new ParquetScan { Columns = projection, RowFilter = new RowFilter(predicates), ExcludedRows = excluded },
            twoPass);

        Assert.Equal(expected, actual);
        Assert.NotEmpty(asked);
        Assert.All(asked, id => Assert.True(id < RowsPerGroup, $"row {id} of a proven row group was asked"));
    }

    /// <summary>
    /// A proof that does not hold for a row group leaves its predicate asked there: a column with NULLs (a NULL row is
    /// not TRUE), and a range the statistics cannot settle.
    /// </summary>
    [Theory]
    [InlineData("n > -1")]      // n has NULLs
    [InlineData("k < 999")]     // k's maximum is 999 in every group
    public async Task AProofTheStatisticsDoNotEstablishLeavesThePredicateAsked(string which)
    {
        string path = await WriteFileAsync();
        var predicate = which == "n > -1"
            ? Ex.GreaterThan("n", LiteralValue.Of(-1))
            : Ex.LessThan("k", LiteralValue.Of(999));
        int asked = 0;
        var spy = new RowPredicate(ColumnsOf(predicate), batch =>
        {
            Interlocked.Add(ref asked, batch.Length);
            return Evaluator.EvaluatePredicate(predicate, batch);
        }) { Proof = predicate };

        var expected = await OracleAsync(path, [predicate], ["id"], null);
        var actual = await ReadAsync(path, new ParquetReadOptions(),
            new ParquetScan { Columns = ["id"], RowFilter = new RowFilter(spy) });

        Assert.Equal(expected, actual);
        Assert.Equal(Rows, asked);
    }

    /// <summary>
    /// A positions-only read (a DELETE's) whose every predicate is proven for a row group returns that group's live
    /// positions without reading a column.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task APositionsOnlyReadOfAProvenRowGroupReturnsItsLivePositions(int concurrency)
    {
        string path = await WriteFileAsync();
        var excluded = TestExclusions.Random(Rows, 0.05, seed: 17);
        var proven = Ex.GreaterThanOrEqual("id", LiteralValue.Of(5_000L));
        var positions = new List<long>();
        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false, new ParquetReadOptions { MaxConcurrentRowGroups = concurrency });
        await foreach (var selected in reader.ReadSelectedAsync(new ParquetScan
        {
            Columns = [],
            RowFilter = new RowFilter(new RowPredicate(["id"], batch => Evaluator.EvaluatePredicate(proven, batch)) { Proof = proven }),
            ExcludedRows = excluded,
        }))
        {
            using (selected)
            {
                Assert.Equal(0, selected.Batch.ColumnCount);
                for (int i = 0; i < selected.Batch.Length; i++)
                    positions.Add(selected.Positions[i]);
            }
        }

        var expected = Enumerable.Range(5_000, Rows - 5_000).Select(r => (long)r).Where(r => !excluded.Contains(r)).ToList();
        Assert.Equal(expected, positions);
    }

    // ---- Helpers -------------------------------------------------------------------------------------------

    private static RowPredicate ToRowPredicate(Predicate predicate) => ToRowPredicate(predicate, wholeBatch: false);

    private static RowPredicate ToRowPredicate(Predicate predicate, bool wholeBatch) =>
        new(ColumnsOf(predicate), batch => Evaluator.EvaluatePredicate(predicate, batch))
        {
            EvaluateWholeBatch = wholeBatch ? batch => Evaluator.TryEvaluateWithoutRaising(predicate, batch) : null,
        };

    private static RowFilter ToRowFilter(Predicate[] conjuncts, bool wholeBatch = false) =>
        new(conjuncts.Select(c => ToRowPredicate(c, wholeBatch)).ToArray());

    private static string[] ColumnsOf(Predicate predicate) => predicate switch
    {
        ComparisonPredicate { Left: UnboundReference r } => [r.Name],
        _ => throw new NotSupportedException(predicate.ToString()),
    };

    private static BooleanArray AllTrue(int length)
    {
        var builder = new BooleanArray.Builder().Reserve(length);
        for (int i = 0; i < length; i++)
            builder.Append(true);
        return builder.Build();
    }

    private static long PositionOf(string positionAndRow) =>
        long.Parse(positionAndRow[..positionAndRow.IndexOf(':')], System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>"position:rendered projected row" for every selected row, in order.</summary>
    private static async Task<List<string>> ReadAsync(
        string path, ParquetReadOptions options, ParquetScan scan, bool twoPass = true, double? wholeBatchLiveShare = null)
    {
        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false, options) { TwoPassReads = twoPass };
        if (wholeBatchLiveShare is { } share)
            reader.WholeBatchLiveShare = share;
        var rows = new List<string>();
        await foreach (var selected in reader.ReadSelectedAsync(scan))
        {
            using (selected)
            {
                for (int i = 0; i < selected.Batch.Length; i++)
                    rows.Add($"{selected.Positions[i]}:{ArrowValues.RenderRow(selected.Batch, i)}");
            }
        }

        return rows;
    }

    /// <summary>The expected rows: a full, unpruned read, filtered row by row with the conjunction.</summary>
    private static async Task<List<string>> OracleAsync(
        string path, Predicate[] conjuncts, string[]? projection, TestExclusions? excluded)
    {
        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false);
        var predicate = Ex.And(conjuncts);
        var rows = new List<string>();
        await foreach (var positioned in reader.ReadWithPositionsAsync(null, projection is null ? null : projection.Union(["id", "k", "n", "s", "flag"]).ToArray()))
        {
            using var batch = positioned.Batch;
            using var mask = Evaluator.EvaluatePredicate(predicate, batch);
            using var output = projection is null ? null : await ProjectAsync(path, positioned, projection);
            for (int i = 0; i < batch.Length; i++)
            {
                long position = positioned.FirstRow + i;
                if (mask.GetValue(i) != true || (excluded?.Contains(position) ?? false))
                    continue;
                rows.Add($"{position}:{ArrowValues.RenderRow(output ?? batch, i)}");
            }
        }

        return rows;
    }

    // The projection's own read of the same rows, so the oracle renders exactly the columns (and the shape:
    // a dotted path comes back as its struct) that a projected read returns.
    private static async Task<RecordBatch> ProjectAsync(string path, PositionedRecordBatch at, string[] projection)
    {
        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false);
        await foreach (var positioned in reader.ReadWithPositionsAsync(null, projection))
        {
            if (positioned.FirstRow == at.FirstRow && positioned.Batch.Length == at.Batch.Length)
                return positioned.Batch;
            positioned.Batch.Dispose();
        }

        throw new InvalidOperationException("The projected read has no batch at " + at.FirstRow);
    }

    private static async Task<(int?[] Values, int Count)> ColumnAsync<T>(string path, string column)
        where T : Int32Array
    {
        await using var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: false);
        var values = new List<int?>();
        await foreach (var batch in reader.ReadAllAsync([column]))
        {
            using (batch)
            {
                var array = (T)batch.Column(0);
                for (int i = 0; i < array.Length; i++)
                    values.Add(array.GetValue(i));
            }
        }

        return (values.ToArray(), values.Count);
    }

    /// <summary>
    /// 30,000 rows in three row groups, 1,000-row pages: <c>id</c> (sorted, equal to the row's position),
    /// <c>k</c> (uniform 0..999), <c>n</c> (nullable, 10% null), <c>s</c> (50 strings, dictionary-encoded),
    /// <c>tags</c> (a nullable list), <c>pt</c> (a struct), <c>note</c> (24-character strings: longer than a
    /// view entry holds inline) and <c>flag</c> (a nullable boolean).
    /// </summary>
    private async Task<string> WriteFileAsync()
    {
        string path = Path.Combine(_tempDir, "data.parquet");
        if (File.Exists(path))
            return path;

        var random = new Random(502);
        var id = new Int64Array.Builder();
        var k = new Int32Array.Builder();
        var n = new Int32Array.Builder();
        var s = new StringArray.Builder();
        var tags = new ListArray.Builder(Int32Type.Default);
        var tagValues = (Int32Array.Builder)tags.ValueBuilder;
        var note = new StringArray.Builder();
        var flag = new BooleanArray.Builder();
        var noteBytes = new byte[12];
        var x = new Int32Array.Builder();
        var y = new StringArray.Builder();
        for (int r = 0; r < Rows; r++)
        {
            id.Append(r);
            k.Append(random.Next(1_000));
            if (random.Next(10) == 0)
                n.AppendNull();
            else
                n.Append(random.Next(1_000));
            s.Append("cat-" + random.Next(50).ToString("D2", System.Globalization.CultureInfo.InvariantCulture));
            if (random.Next(8) == 0)
            {
                tags.AppendNull();
            }
            else
            {
                tags.Append();
                for (int t = random.Next(4); t > 0; t--)
                    tagValues.Append(random.Next(100));
            }

            random.NextBytes(noteBytes);
            note.Append(BitConverter.ToString(noteBytes).Replace("-", "")); // 24 characters: out of line in a view array
            if (random.Next(10) == 0)
                flag.AppendNull();
            else
                flag.Append(random.Next(3) == 0);
            x.Append(r % 97);
            y.Append("y" + (r % 13).ToString(System.Globalization.CultureInfo.InvariantCulture));
        }

        var pointType = new StructType([new Field("x", Int32Type.Default, false), new Field("y", StringType.Default, false)]);
        var point = new StructArray(pointType, Rows, [x.Build(), y.Build()], ArrowBuffer.Empty, nullCount: 0);
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("k", Int32Type.Default, false))
            .Field(new Field("n", Int32Type.Default, true))
            .Field(new Field("s", StringType.Default, false))
            .Field(new Field("tags", new ListType(Int32Type.Default), true))
            .Field(new Field("pt", pointType, false))
            .Field(new Field("note", StringType.Default, false))
            .Field(new Field("flag", BooleanType.Default, true))
            .Build();
        using var batch = new RecordBatch(schema, [id.Build(), k.Build(), n.Build(), s.Build(), tags.Build(), point, note.Build(), flag.Build()], Rows);

        await using var output = new LocalSequentialFile(path);
        await using var writer = new ParquetFileWriter(output, ownsFile: false,
            ParquetWriteOptions.Default with { RowGroupMaxRows = RowsPerGroup, DataPageRowCountLimit = 1_000 });
        await writer.WriteRowGroupAsync(batch);
        await writer.CloseAsync();
        return path;
    }

    /// <summary>Excluded positions, from a set.</summary>
    private sealed class TestExclusions(IEnumerable<long> positions) : IExcludedRows
    {
        private readonly HashSet<long> _positions = positions.ToHashSet();

        public int Count => _positions.Count;

        public bool Contains(long position) => _positions.Contains(position);

        public static TestExclusions Random(int rows, double fraction, int seed)
        {
            var random = new Random(seed);
            return new TestExclusions(Enumerable.Range(0, rows).Where(_ => random.NextDouble() < fraction).Select(i => (long)i));
        }

        public bool ExcludesAll(long firstRow, long rowCount)
        {
            for (long p = firstRow; p < firstRow + rowCount; p++)
            {
                if (!_positions.Contains(p))
                    return false;
            }

            return true;
        }

        public void ClearExcluded(long firstRow, int rowCount, Span<ulong> selection)
        {
            for (int i = 0; i < rowCount; i++)
            {
                if (_positions.Contains(firstRow + i))
                    selection[i >> 6] &= ~(1UL << (i & 63));
            }
        }
    }
}
