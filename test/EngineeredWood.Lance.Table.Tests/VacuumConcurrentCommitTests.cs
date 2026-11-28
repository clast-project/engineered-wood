// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;

namespace EngineeredWood.Lance.Table.Tests;

/// <summary>
/// Vacuum while another writer commits: vacuum deletes only the versions it listed as dropped, and keeps what a
/// version committed during it names (#1005).
/// </summary>
public class VacuumConcurrentCommitTests : IDisposable
{
    private readonly string _path = Path.Combine(
        Path.GetTempPath(), "ew-lance-vacuum-race-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_path)) Directory.Delete(_path, recursive: true);
    }

    [Fact]
    public async Task ACommitDuringVacuum_KeepsItsManifestAndFiles()
    {
        await CreateThenOverwriteAsync();
        string v1Manifest = ManifestName(1);
        string[] v1DataFiles = DataFiles();

        var result = await LanceDatasetWriter.VacuumCoreAsync(_path, new LanceVacuumOptions(), async () =>
        {
            await using (var writer = await LanceDatasetWriter.AppendAsync(_path))
            {
                await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 7 });
                await writer.FinishAsync();
            }
        }, CancellationToken.None);

        Assert.Equal([v1Manifest], result.ManifestsDeleted);
        Assert.True(File.Exists(Path.Combine(_path, "_versions", ManifestName(3))));
        Assert.Single(result.DataFilesDeleted);
        Assert.Contains(result.DataFilesDeleted.Single(), v1DataFiles.Select(Path.GetFileName));
        Assert.Single(result.TransactionsDeleted);

        await using var table = await LanceTable.OpenAsync(_path);
        Assert.Equal(3L, (long)table.Version);
        Assert.Equal(new[] { 7, 100 }, (await ReadAsync(table)).OrderBy(x => x));
    }

    [Fact]
    public async Task AManifestAnotherVacuumDeleted_IsSkipped()
    {
        await CreateThenOverwriteAsync();
        string v1Manifest = Path.Combine(_path, "_versions", ManifestName(1));

        var result = await LanceDatasetWriter.VacuumCoreAsync(_path, new LanceVacuumOptions(), () =>
        {
            File.Delete(v1Manifest);
            return default;
        }, CancellationToken.None);

        Assert.Empty(result.ManifestsDeleted);
        Assert.Single(result.DataFilesDeleted);
        await using var table = await LanceTable.OpenAsync(_path);
        Assert.Equal(new[] { 100 }, await ReadAsync(table));
    }

    [Fact]
    public async Task AnUnreadableCommitDuringVacuum_RefusesAndDeletesNothing()
    {
        await CreateThenOverwriteAsync();
        string[] before = AllFiles();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await LanceDatasetWriter.VacuumCoreAsync(_path, new LanceVacuumOptions(), () =>
            {
                // A manifest still being written.
                File.WriteAllBytes(Path.Combine(_path, "_versions", ManifestName(3)), [1, 2, 3]);
                return default;
            }, CancellationToken.None));

        Assert.Contains("Version 3", ex.Message);
        Assert.Equal(before, AllFiles().Where(f => !f.EndsWith(ManifestName(3), StringComparison.Ordinal)));
    }

    private async Task CreateThenOverwriteAsync()
    {
        await using (var writer = await LanceDatasetWriter.CreateAsync(_path))
        {
            await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 1, 2, 3 });
            await writer.FinishAsync();
        }
        await using (var writer = await LanceDatasetWriter.OverwriteAsync(_path))
        {
            await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 100 });
            await writer.FinishAsync();
        }
    }

    private static string ManifestName(ulong version) =>
        (ulong.MaxValue - version).ToString(System.Globalization.CultureInfo.InvariantCulture) + ".manifest";

    private string[] DataFiles() => Directory.GetFiles(Path.Combine(_path, "data"), "*.lance");

    private string[] AllFiles() =>
        Directory.GetFiles(_path, "*", SearchOption.AllDirectories).OrderBy(f => f, StringComparer.Ordinal).ToArray();

    private static async Task<List<int>> ReadAsync(LanceTable table)
    {
        var values = new List<int>();
        await foreach (var batch in table.ReadAsync())
        {
            var array = (Int32Array)batch.Column(0);
            for (int i = 0; i < array.Length; i++)
                values.Add(array.GetValue(i)!.Value);
        }
        return values;
    }
}
