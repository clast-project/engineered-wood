// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Parquet;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// How <see cref="BatchSelector"/> returns a batch's selected rows (#1193): as slices when they lie in a few runs and
/// are most of the batch, copied by runs when the runs are long enough, else gathered row by row.
/// </summary>
public class BatchSelectorRunsTests
{
    [Theory]
    [InlineData(1000, 999, 2, true)]
    [InlineData(1000, 999, 32, true)]
    [InlineData(1000, 999, 33, false)] // too many runs
    [InlineData(1000, 500, 1, true)] // half the rows kept
    [InlineData(1000, 499, 1, false)] // fewer: the slices would keep more memory than they return
    [InlineData(1001, 500, 1, false)]
    public void SlicesAFewRunsOfMostOfTheRows(int rows, int kept, int runs, bool slices) =>
        Assert.Equal(slices, BatchSelector.SlicesRuns(rows, kept, runs));

    [Theory]
    [InlineData(400, 100, true)] // a mean run of 4 rows
    [InlineData(399, 100, false)]
    [InlineData(1, 1, false)]
    [InlineData(4, 1, true)]
    [InlineData(int.MaxValue, int.MaxValue / 2, false)] // no overflow
    public void CopiesRunsOfFourRowsOrMore(int kept, int runs, bool copies) =>
        Assert.Equal(copies, BatchSelector.CopiesRuns(kept, runs));

    [Theory]
    [InlineData(new int[0], 0)]
    [InlineData(new[] { 5 }, 1)]
    [InlineData(new[] { 0, 1, 2, 3 }, 1)]
    [InlineData(new[] { 0, 1, 3, 4, 9 }, 3)]
    [InlineData(new[] { 4, 3, 2 }, 3)] // descending rows are runs of one
    [InlineData(new[] { 2, 2, 3 }, 2)] // a repeated row starts a run
    public void CountsTheRunsOfAnIndexList(int[] indices, int runs) =>
        Assert.Equal(runs, BatchSelector.RunsOf(indices));

    /// <summary>
    /// <see cref="BatchSelector.Gather"/> gives the same rows whichever way it copies them: long runs (copied by runs),
    /// short ones (row by row), and the empty selection.
    /// </summary>
    [Theory]
    [InlineData("long runs")]
    [InlineData("short runs")]
    [InlineData("none")]
    [InlineData("out of order")]
    public void GatherReturnsTheIndexedRowsEitherWay(string shape)
    {
        const int rows = 300;
        var ids = new Int64Array.Builder();
        var names = new StringArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            ids.Append(i);
            if (i % 7 == 3) names.AppendNull(); else names.Append($"name {i}");
        }

        var schema = new Apache.Arrow.Schema(
            [new Field("id", Int64Type.Default, false), new Field("name", StringType.Default, true), new Field("drop", Int64Type.Default, false)],
            null);
        using var batch = new RecordBatch(schema, [ids.Build(), names.Build(), ids.Build()], rows);
        int[] indices = shape switch
        {
            "long runs" => [.. Enumerable.Range(0, rows).Where(i => i % 50 != 7)],
            "short runs" => [.. Enumerable.Range(0, rows).Where(i => i % 3 == 0)],
            "out of order" => [.. Enumerable.Range(100, 20), .. Enumerable.Range(0, 20), 299],
            _ => [],
        };

        using var gathered = BatchSelector.Gather(batch, indices, name => name != "drop");
        Assert.Equal(["id", "name"], gathered.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal(indices.Length, gathered.Length);
        var gatheredIds = (Int64Array)gathered.Column(0);
        var gatheredNames = (StringArray)gathered.Column(1);
        for (int i = 0; i < indices.Length; i++)
        {
            Assert.Equal(indices[i], gatheredIds.GetValue(i));
            Assert.Equal(indices[i] % 7 == 3 ? null : $"name {indices[i]}", gatheredNames.GetString(i));
        }
    }
}
