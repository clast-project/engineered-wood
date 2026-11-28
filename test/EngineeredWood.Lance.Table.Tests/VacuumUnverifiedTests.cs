// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics;
using Apache.Arrow;

namespace EngineeredWood.Lance.Table.Tests;

/// <summary>
/// Vacuum deletes a file that a dropped version names at once, and one that NO manifest names, which may belong to a
/// write in progress, only once it is older than <see cref="LanceVacuumOptions.UnverifiedRetention"/> or with
/// <see cref="LanceVacuumOptions.DeleteUnverified"/> (#1005, lance's cleanup rule).
/// </summary>
public class VacuumUnverifiedTests : IDisposable
{
    private readonly string _path = Path.Combine(
        Path.GetTempPath(), "ew-lance-vacuum-unverified-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_path)) Directory.Delete(_path, recursive: true);
    }

    [Fact]
    public async Task FilesNoManifestNames_SurviveWhileNew()
    {
        await CreateAsync(1, 2, 3);
        var orphans = WriteOrphans();

        var result = await LanceDatasetWriter.VacuumAsync(_path);

        Assert.Empty(result.DataFilesDeleted);
        Assert.Empty(result.TransactionsDeleted);
        Assert.Empty(result.DeletionFilesDeleted);
        Assert.Empty(result.IndexDirectoriesDeleted);
        Assert.Empty(result.UnverifiedDeleted);
        Assert.All(orphans.Files, f => Assert.True(File.Exists(f), f));
        Assert.True(Directory.Exists(orphans.IndexDirectory));
    }

    [Fact]
    public async Task FilesNoManifestNames_AreDeletedOnceOld_AndReportedAsUnverified()
    {
        await CreateAsync(1, 2, 3);
        var orphans = WriteOrphans();
        Backdate(orphans, TimeSpan.FromDays(8));

        var result = await LanceDatasetWriter.VacuumAsync(_path);

        AssertOrphansDeleted(result, orphans);
    }

    [Fact]
    public async Task DeleteUnverified_DeletesNewFilesNoManifestNames()
    {
        await CreateAsync(1, 2, 3);
        var orphans = WriteOrphans();

        var result = await LanceDatasetWriter.VacuumAsync(_path, new LanceVacuumOptions { DeleteUnverified = true });

        AssertOrphansDeleted(result, orphans);
    }

    [Fact]
    public async Task UnverifiedRetention_SetsTheAge()
    {
        await CreateAsync(1, 2, 3);
        var orphans = WriteOrphans();
        Backdate(orphans, TimeSpan.FromHours(2));

        var kept = await LanceDatasetWriter.VacuumAsync(_path,
            new LanceVacuumOptions { UnverifiedRetention = TimeSpan.FromHours(3) });
        Assert.Empty(kept.UnverifiedDeleted);

        var deleted = await LanceDatasetWriter.VacuumAsync(_path,
            new LanceVacuumOptions { UnverifiedRetention = TimeSpan.FromHours(1) });
        AssertOrphansDeleted(deleted, orphans);
    }

    [Fact]
    public async Task TheLongestUnverifiedRetention_KeepsOrphansForEver_AndStillReclaimsADroppedVersion()
    {
        await CreateAsync(1, 2, 3);
        await using (var writer = await LanceDatasetWriter.OverwriteAsync(_path))
        {
            await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 100 });
            await writer.FinishAsync();
        }
        var orphans = WriteOrphans();
        Backdate(orphans, TimeSpan.FromDays(365 * 100));

        // Now minus TimeSpan.MaxValue lies before DateTime.MinValue: the cutoff stops there rather than throwing.
        var result = await LanceDatasetWriter.VacuumAsync(_path,
            new LanceVacuumOptions { UnverifiedRetention = TimeSpan.MaxValue });

        Assert.Empty(result.UnverifiedDeleted);
        Assert.All(orphans.Files, f => Assert.True(File.Exists(f), f));
        // The overwritten version's data file goes at once, as a dropped version names it.
        Assert.Single(result.DataFilesDeleted);
        Assert.DoesNotContain(Path.GetFileName(orphans.Files[0]), result.DataFilesDeleted);
    }

    [Fact]
    public async Task ANegativeUnverifiedRetention_IsRefused()
    {
        await CreateAsync(1, 2, 3);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await LanceDatasetWriter.VacuumAsync(_path,
                new LanceVacuumOptions { UnverifiedRetention = TimeSpan.FromSeconds(-1) }));
    }

    [Fact]
    public async Task FilesOfADroppedVersion_AreDeletedAtOnce_AndAreNotUnverified()
    {
        await CreateAsync(1, 2, 3);
        await LanceDatasetWriter.DeleteRowsAsync(_path,
            new Dictionary<ulong, IReadOnlyList<int>> { [0] = new[] { 0 } });
        await using (var writer = await LanceDatasetWriter.OverwriteAsync(_path))
        {
            await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 100 });
            await writer.FinishAsync();
        }

        var result = await LanceDatasetWriter.VacuumAsync(_path);

        Assert.Single(result.DataFilesDeleted);
        Assert.Equal(2, result.TransactionsDeleted.Count);
        Assert.Single(result.DeletionFilesDeleted);
        Assert.Empty(result.UnverifiedDeleted);
        await using var table = await LanceTable.OpenAsync(_path);
        Assert.Equal(new[] { 100 }, await ReadSortedAsync(table));
    }

    [Fact]
    public async Task AnIndexDirectory_WaitsUntilEveryFileInItIsOld()
    {
        await CreateAsync(1, 2, 3);
        string indexDir = Path.Combine(_path, "_indices", Guid.NewGuid().ToString("D"));
        Directory.CreateDirectory(indexDir);
        string oldFile = Path.Combine(indexDir, "old.idx");
        string newFile = Path.Combine(indexDir, "new.idx");
        File.WriteAllBytes(oldFile, [1]);
        File.WriteAllBytes(newFile, [2]);
        var past = DateTime.UtcNow.AddDays(-8);
        File.SetLastWriteTimeUtc(oldFile, past);
        Directory.SetLastWriteTimeUtc(indexDir, past);

        var result = await LanceDatasetWriter.VacuumAsync(_path);
        Assert.Empty(result.IndexDirectoriesDeleted);
        Assert.True(File.Exists(oldFile));

        File.SetLastWriteTimeUtc(newFile, past);
        Directory.SetLastWriteTimeUtc(indexDir, past);
        result = await LanceDatasetWriter.VacuumAsync(_path);
        Assert.Equal([Path.GetFileName(indexDir)], result.IndexDirectoriesDeleted);
        Assert.Equal(["_indices/" + Path.GetFileName(indexDir)], result.UnverifiedDeleted);
    }

    [Fact]
    public async Task AnEWWriteInProgress_SurvivesAVacuum_AndCommits()
    {
        await CreateAsync(1, 2, 3);
        await using var writer = await LanceDatasetWriter.AppendAsync(_path);
        await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 10 });
        // Closes the first new data file, which no manifest names until the commit.
        await writer.NewFragmentAsync();
        await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 20 });

        var result = await LanceDatasetWriter.VacuumAsync(_path);
        Assert.Empty(result.DataFilesDeleted);

        await writer.FinishAsync();
        await using var table = await LanceTable.OpenAsync(_path);
        Assert.Equal(new[] { 1, 2, 3, 10, 20 }, await ReadSortedAsync(table));
    }

    [Fact]
    public async Task APylanceFragmentNotYetCommitted_SurvivesAnEWVacuum_AndCommits()
    {
        if (!IsPylanceAvailable()) return;
        await CreateAsync(1, 2, 3);
        string fragmentJson = Path.Combine(Path.GetTempPath(), "ew-lance-fragment-" + Guid.NewGuid().ToString("N"));
        try
        {
            // pylance writes the fragment's data file, and commits nothing.
            await RunPythonAsync($"""
                import json, lance, pyarrow as pa
                frag = lance.fragment.LanceFragment.create(r'{_path}', pa.table({'{'}'x': pa.array([20], pa.int32()){'}'}))
                open(r'{fragmentJson}', 'w').write(json.dumps(frag.to_json()))
                """);

            var result = await LanceDatasetWriter.VacuumAsync(_path);
            Assert.Empty(result.DataFilesDeleted);

            string stdout = await RunPythonAsync($"""
                import lance
                from lance.fragment import FragmentMetadata
                frag = FragmentMetadata.from_json(open(r'{fragmentJson}').read())
                lance.LanceDataset.commit(r'{_path}', lance.LanceOperation.Append([frag]), read_version=1)
                ds = lance.dataset(r'{_path}')
                print(ds.version, sorted(ds.to_table()['x'].to_pylist()))
                """);
            Assert.Equal("2 [1, 2, 3, 20]", stdout.Trim());
        }
        finally
        {
            if (File.Exists(fragmentJson)) File.Delete(fragmentJson);
        }
    }

    private sealed record Orphans(string[] Files, string IndexDirectory);

    // One file of each kind that vacuum walks, none named by any manifest, as a write in progress leaves them.
    private Orphans WriteOrphans()
    {
        string data = Path.Combine(_path, "data", Guid.NewGuid().ToString("N") + ".lance");
        string txn = Path.Combine(_path, "_transactions", "1-" + Guid.NewGuid().ToString("D") + ".txn");
        Directory.CreateDirectory(Path.Combine(_path, "_deletions"));
        string deletion = Path.Combine(_path, "_deletions", "0-1-12345.arrow");
        string indexDir = Path.Combine(_path, "_indices", Guid.NewGuid().ToString("D"));
        Directory.CreateDirectory(indexDir);
        string index = Path.Combine(indexDir, "index.idx");
        foreach (string file in new[] { data, txn, deletion, index })
            File.WriteAllBytes(file, [1, 2, 3]);
        return new Orphans([data, txn, deletion, index], indexDir);
    }

    private static void Backdate(Orphans orphans, TimeSpan age)
    {
        var past = DateTime.UtcNow - age;
        foreach (string file in orphans.Files)
            File.SetLastWriteTimeUtc(file, past);
        Directory.SetLastWriteTimeUtc(orphans.IndexDirectory, past);
    }

    private static void AssertOrphansDeleted(LanceVacuumResult result, Orphans orphans)
    {
        string data = Path.GetFileName(orphans.Files[0]);
        string txn = Path.GetFileName(orphans.Files[1]);
        string deletion = Path.GetFileName(orphans.Files[2]);
        string index = Path.GetFileName(orphans.IndexDirectory);
        Assert.Equal([data], result.DataFilesDeleted);
        Assert.Equal([txn], result.TransactionsDeleted);
        Assert.Equal([deletion], result.DeletionFilesDeleted);
        Assert.Equal([index], result.IndexDirectoriesDeleted);
        Assert.Equal(
            new[] { "_deletions/" + deletion, "_indices/" + index, "_transactions/" + txn, "data/" + data },
            result.UnverifiedDeleted.OrderBy(p => p, StringComparer.Ordinal));
        Assert.All(orphans.Files, f => Assert.False(File.Exists(f), f));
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
