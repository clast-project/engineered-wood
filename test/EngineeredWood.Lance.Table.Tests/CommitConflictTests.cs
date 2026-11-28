// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics;
using Apache.Arrow;
using EngineeredWood.Expressions;
using static EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Lance.Table.Tests;

/// <summary>
/// A commit creates its version's manifest only if no writer has created it yet (#1007): the writer that loses the
/// version gets <see cref="LanceCommitConflictException"/>, and the winner's commit stands.
/// </summary>
public class CommitConflictTests : IDisposable
{
    private readonly string _path = Path.Combine(
        Path.GetTempPath(), "ew-lance-commit-conflict-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_path)) Directory.Delete(_path, recursive: true);
    }

    [Fact]
    public async Task TwoWritersAtOneVersion_TheSecondRefuses_AndTheFirstStands()
    {
        await CreateAsync(1, 2, 3);
        await using var first = await LanceDatasetWriter.AppendAsync(_path);
        await using var second = await LanceDatasetWriter.AppendAsync(_path);
        await first.FileWriter.WriteInt32ColumnAsync("x", new[] { 10 });
        await second.FileWriter.WriteInt32ColumnAsync("x", new[] { 20 });

        await first.FinishAsync();
        var ex = await Assert.ThrowsAsync<LanceCommitConflictException>(async () => await second.FinishAsync());

        Assert.Equal(2UL, ex.AttemptedVersion);
        await using var table = await LanceTable.OpenAsync(_path);
        Assert.Equal(2UL, table.Version);
        Assert.Equal(new[] { 1, 2, 3, 10 }, await ReadSortedAsync(table));
        // Both manifests and nothing else: the refused commit left no temporary file beside them.
        Assert.Equal(2, Directory.GetFiles(Path.Combine(_path, "_versions")).Length);
        Assert.All(Directory.GetFiles(Path.Combine(_path, "_versions")),
            f => Assert.EndsWith(".manifest", f, StringComparison.Ordinal));
    }

    [Fact]
    public async Task AWriterThatLosesToAnUpdate_Refuses_AndTheUpdateStands()
    {
        await CreateAsync(1, 2, 3);
        await using var writer = await LanceDatasetWriter.AppendAsync(_path);
        await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 10 });

        // Another writer's update takes version 2 while this one is open.
        await LanceDatasetWriter.DeleteRowsAsync(_path,
            new Dictionary<ulong, IReadOnlyList<int>> { [0] = new[] { 0 } });

        var ex = await Assert.ThrowsAsync<LanceCommitConflictException>(async () => await writer.FinishAsync());
        Assert.Equal(2UL, ex.AttemptedVersion);
        await using var table = await LanceTable.OpenAsync(_path);
        Assert.Equal(new[] { 2, 3 }, await ReadSortedAsync(table));
    }

    [Fact]
    public async Task ADeleteRowsThatLoses_LeavesTheWinnersDeletionFileIntact()
    {
        // Both rewrite fragment 0's mask at read version 1. The loser stages its mask after the winner committed, so
        // a shared deletion-file name would replace the mask the winner's version names.
        await CreateAsync(1, 2, 3);

        var ex = await Assert.ThrowsAsync<LanceCommitConflictException>(async () =>
            await LanceDatasetWriter.DeleteRowsCoreAsync(_path, Offsets(1), resolver: null, CancellationToken.None,
                afterRead: WinnerDeletesRowZeroAsync));

        Assert.Equal(2UL, ex.AttemptedVersion);
        await AssertWinnerStandsAsync();
    }

    [Fact]
    public async Task AnUpdateThatLoses_LeavesTheWinnersDeletionFileIntact()
    {
        await CreateAsync(1, 2, 3);

        var ex = await Assert.ThrowsAsync<LanceCommitConflictException>(async () =>
            await LanceDatasetWriter.UpdateCoreAsync(_path, Equal("x", LiteralValue.Of(2)),
                new Dictionary<string, Expression> { ["x"] = new LiteralExpression(LiteralValue.Of(20)) },
                resolver: null, CancellationToken.None, afterRead: WinnerDeletesRowZeroAsync));

        Assert.Equal(2UL, ex.AttemptedVersion);
        await AssertWinnerStandsAsync();
    }

    private async ValueTask WinnerDeletesRowZeroAsync() =>
        await LanceDatasetWriter.DeleteRowsAsync(_path, Offsets(0));

    private async Task AssertWinnerStandsAsync()
    {
        await using var table = await LanceTable.OpenAsync(_path);
        Assert.Equal(2UL, table.Version);
        Assert.Equal(new[] { 2, 3 }, await ReadSortedAsync(table));
        // The winner's mask and the loser's, under different names.
        Assert.Equal(2, Directory.GetFiles(Path.Combine(_path, "_deletions")).Length);
    }

    private static Dictionary<ulong, IReadOnlyList<int>> Offsets(int offset) =>
        new() { [0] = new[] { offset } };

    [Fact]
    public async Task APylanceCommit_MakesTheEWCommitRefuse_AndPylanceReadsItsOwnVersion()
    {
        if (!IsPylanceAvailable()) return;
        await CreateAsync(1, 2, 3);
        await using var writer = await LanceDatasetWriter.AppendAsync(_path);
        await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 10 });

        await RunPythonAsync($"""
            import lance, pyarrow as pa
            lance.write_dataset(pa.table({'{'}'x': pa.array([20], pa.int32()){'}'}), r'{_path}', mode='append')
            """);

        var ex = await Assert.ThrowsAsync<LanceCommitConflictException>(async () => await writer.FinishAsync());
        Assert.Equal(2UL, ex.AttemptedVersion);

        string stdout = await RunPythonAsync($"""
            import lance
            ds = lance.dataset(r'{_path}')
            print(ds.version, sorted(ds.to_table()['x'].to_pylist()))
            """);
        Assert.Equal("2 [1, 2, 3, 20]", stdout.Trim());
    }

    private async Task CreateAsync(params int[] values)
    {
        await using var writer = await LanceDatasetWriter.CreateAsync(_path);
        await writer.FileWriter.WriteInt32ColumnAsync("x", values);
        await writer.FinishAsync();
    }

    private static async Task<int[]> ReadSortedAsync(LanceTable table)
    {
        var values = new List<int>();
        await foreach (var batch in table.ReadAsync())
        {
            var array = (Int32Array)batch.Column(0);
            for (int i = 0; i < array.Length; i++)
                values.Add(array.GetValue(i)!.Value);
        }
        values.Sort();
        return values.ToArray();
    }

    private static bool IsPylanceAvailable()
    {
        try
        {
            var psi = new ProcessStartInfo("python", "-c \"import lance\"")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            using var proc = Process.Start(psi);
            if (proc is null) return false;
            proc.WaitForExit(5_000);
            return proc.ExitCode == 0;
        }
        catch { return false; }
    }

    private static async Task<string> RunPythonAsync(string script)
    {
        var psi = new ProcessStartInfo("python", "-c \"" + script.Replace("\\", "\\\\").Replace("\"", "\\\"") + "\"")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        using var proc = Process.Start(psi)!;
        string stdout = await proc.StandardOutput.ReadToEndAsync();
        string stderr = await proc.StandardError.ReadToEndAsync();
        proc.WaitForExit();
        Assert.True(proc.ExitCode == 0, $"pylance exited {proc.ExitCode}; stderr: {stderr}; stdout: {stdout}");
        return stdout;
    }
}
