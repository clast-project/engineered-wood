// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.InteropServices;
using Apache.Arrow;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Lance.Table.Tests;

/// <summary>
/// Vacuum reclaims the temporary files a crashed write leaves behind, EW's and lance's, as unverified files: only once
/// older than <see cref="LanceVacuumOptions.UnverifiedRetention"/> or with
/// <see cref="LanceVacuumOptions.DeleteUnverified"/>, and on Windows never while a write still holds it open (#1011).
/// </summary>
public class VacuumTemporaryFilesTests : IDisposable
{
    private const string Uuid = "e66c0b31-8a3f-45f7-810c-6e554a77a9e0";

    private readonly string _path = Path.Combine(
        Path.GetTempPath(), "ew-lance-vacuum-temps-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_path)) Directory.Delete(_path, recursive: true);
    }

    [Fact]
    public async Task Temporaries_SurviveWhileNew()
    {
        await CreateAsync(1, 2, 3);
        string[] temps = WriteTemporaries();

        var result = await LanceDatasetWriter.VacuumAsync(_path);

        Assert.Empty(result.TemporaryFilesDeleted);
        Assert.Empty(result.UnverifiedDeleted);
        Assert.All(temps, t => Assert.True(File.Exists(Full(t)), t));
    }

    [Fact]
    public async Task Temporaries_AreDeletedOnceOld_AndReportedAsTemporaryAndUnverified()
    {
        await CreateAsync(1, 2, 3);
        string[] temps = WriteTemporaries();
        Backdate(temps, TimeSpan.FromDays(8));

        var result = await LanceDatasetWriter.VacuumAsync(_path);

        AssertDeleted(result, temps);
        Assert.Equal(temps.Length * 4L, result.BytesDeleted);
        await AssertReadsAsync(1, 2, 3);
    }

    [Fact]
    public async Task DeleteUnverified_DeletesNewTemporaries()
    {
        await CreateAsync(1, 2, 3);
        string[] temps = WriteTemporaries();

        var result = await LanceDatasetWriter.VacuumAsync(_path, new LanceVacuumOptions { DeleteUnverified = true });

        AssertDeleted(result, temps);
        await AssertReadsAsync(1, 2, 3);
    }

    [Fact]
    public async Task DryRun_ReportsTemporaries_AndDeletesNothing()
    {
        await CreateAsync(1, 2, 3);
        string[] temps = WriteTemporaries();

        var result = await LanceDatasetWriter.VacuumAsync(_path,
            new LanceVacuumOptions { DeleteUnverified = true, DryRun = true });

        Assert.Equal(Sorted(temps), Sorted(result.TemporaryFilesDeleted));
        Assert.All(temps, t => Assert.True(File.Exists(Full(t)), t));
    }

    [Fact]
    public async Task NamesThatOnlyResembleATemporary_AreLeftAlone()
    {
        await CreateAsync(1, 2, 3);
        string hex31 = new string('a', 31);
        string hex32 = new string('a', 32);
        string[] lookalikes =
        [
            "data/.tmpAbC12",                     // five random characters
            "data/.tmpAbC1234",                   // seven
            "data/.tmpAb_123",                    // not a letter or digit
            "data/.foo." + hex31 + ".tmp",        // 31 hex digits
            "data/.foo." + hex32.ToUpperInvariant() + ".tmp", // upper-case hex
            "data/.foo." + hex32 + ".tmp.bak",    // another suffix
            "data/foo." + hex32 + ".tmp",         // not hidden
            "_versions/18446744073709551614.manifest-" + Uuid.ToUpperInvariant(),
            "_versions/18446744073709551614.manifest-not-a-uuid",
            "_versions/18446744073709551614.manifest-" + Uuid + "#",
            "_versions/18446744073709551614.manifest-" + Uuid + "#1a",
            "_versions/x18446744073709551614.manifest-" + Uuid,
            // A staging whose version has no manifest yet: a commit may still own it.
            "_versions/18446744073709551600.manifest-" + Uuid,
            "_versions/18446744073709551600.manifest-" + Uuid + "#1",
        ];
        foreach (string name in lookalikes)
            File.WriteAllBytes(Full(name), [1, 2, 3, 4]);
        Backdate(lookalikes, TimeSpan.FromDays(8));

        var result = await LanceDatasetWriter.VacuumAsync(_path, new LanceVacuumOptions { DeleteUnverified = true });

        Assert.Empty(result.TemporaryFilesDeleted);
        Assert.All(lookalikes, t => Assert.True(File.Exists(Full(t)), t));
    }

    [Fact]
    public async Task ADeletionsTemporary_IsNotReportedAsADeletionFile()
    {
        await CreateAsync(1, 2, 3);
        Directory.CreateDirectory(Path.Combine(_path, "_deletions"));
        File.WriteAllBytes(Full("_deletions/.tmpAbC123"), [1]);

        var result = await LanceDatasetWriter.VacuumAsync(_path, new LanceVacuumOptions { DeleteUnverified = true });

        Assert.Empty(result.DeletionFilesDeleted);
        Assert.Equal(["_deletions/.tmpAbC123"], result.TemporaryFilesDeleted);
    }

    [Fact]
    public async Task EWsCommitTemporary_IsRecognized_AndHiddenFromListings()
    {
        await CreateAsync(1, 2, 3);
        // TryWriteAllBytesAsync stages under TempPathFor; a long target name is cut short, as for a streamed write.
        // (150 characters, not more: net472 here refuses a full path past 260.)
        foreach (string name in new[] { "18446744073709551613.manifest", new string('n', 150) })
        {
            string temp = LocalSequentialFile.TempPathFor(Path.Combine(_path, "_versions", name));
            Assert.True(LanceTemporaryFiles.IsTemporary(Path.GetFileName(temp)), temp);
            File.WriteAllBytes(temp, [1]);
        }

        var fs = new LocalTableFileSystem(_path);
        var listed = new List<string>();
        await foreach (var file in fs.ListAsync("_versions/"))
            listed.Add(file.Path);
        Assert.Equal(["_versions/18446744073709551614.manifest"], listed);
    }

    [Fact]
    public async Task AnOpenEWWrite_IsNeverDeleted_AndCommits()
    {
        await CreateAsync(1, 2, 3);
        await using var writer = await LanceDatasetWriter.AppendAsync(_path);
        await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 10 });
        string temp = Assert.Single(Directory.EnumerateFiles(Path.Combine(_path, "data")),
            f => LocalSequentialFile.IsTempFileName(Path.GetFileName(f)));

        // On Linux and macOS nothing stops a delete of an open file: the write then fails to publish, which is what
        // DeleteUnverified (no write is running) accepts. Only Windows can tell the file is in use.
        if (!RuntimeInformation.IsOSPlatform(OSPlatform.Windows)) return;

        var dryRun = await LanceDatasetWriter.VacuumAsync(_path,
            new LanceVacuumOptions { DeleteUnverified = true, DryRun = true });
        Assert.Empty(dryRun.TemporaryFilesDeleted);

        var result = await LanceDatasetWriter.VacuumAsync(_path, new LanceVacuumOptions { DeleteUnverified = true });
        Assert.Empty(result.TemporaryFilesDeleted);
        Assert.Empty(result.UnverifiedDeleted);
        Assert.True(File.Exists(temp));

        await writer.FinishAsync();
        await AssertReadsAsync(1, 2, 3, 10);
    }

    [Fact]
    public async Task ATemporaryNameAKeptVersionNames_IsKept()
    {
        await CreateAsync(1, 2, 3);
        // A fragment may name any file, and a manifest any transaction file: point version 1 at files that only look
        // like temporaries.
        string dataFile = Assert.Single(Directory.GetFiles(Path.Combine(_path, "data"), "*.lance"));
        File.Move(dataFile, Full("data/.tmpAbC123"));
        string txnFile = Assert.Single(Directory.GetFiles(Path.Combine(_path, "_transactions"), "*.txn"));
        File.Move(txnFile, Full("_transactions/.tmpJhLS0H"));
        LanceBasePathsTests.RewriteManifests(_path, m =>
        {
            Assert.Equal(Path.GetFileName(dataFile), Assert.Single(Assert.Single(m.Fragments).Files).Path);
            m.Fragments[0].Files[0].Path = ".tmpAbC123";
            m.TransactionFile = ".tmpJhLS0H";
        });

        var result = await LanceDatasetWriter.VacuumAsync(_path, new LanceVacuumOptions { DeleteUnverified = true });

        Assert.Empty(result.TemporaryFilesDeleted);
        Assert.True(File.Exists(Full("data/.tmpAbC123")));
        Assert.True(File.Exists(Full("_transactions/.tmpJhLS0H")));
        await AssertReadsAsync(1, 2, 3);
    }

    [Fact]
    public async Task AHandleThatDeniesDeleting_KeepsATemporary_InADryRunToo()
    {
        if (!RuntimeInformation.IsOSPlatform(OSPlatform.Windows)) return;
        await CreateAsync(1, 2, 3);
        File.WriteAllBytes(Full("data/.tmpAbC123"), [1]);
        // Shares reading but not deleting: a read-only open succeeds, a delete does not.
        using var holder = new FileStream(Full("data/.tmpAbC123"), FileMode.Open, FileAccess.Read, FileShare.Read);

        var dryRun = await LanceDatasetWriter.VacuumAsync(_path,
            new LanceVacuumOptions { DeleteUnverified = true, DryRun = true });
        Assert.Empty(dryRun.TemporaryFilesDeleted);
        Assert.Equal(0, dryRun.BytesDeleted);

        var result = await LanceDatasetWriter.VacuumAsync(_path, new LanceVacuumOptions { DeleteUnverified = true });
        Assert.Empty(result.TemporaryFilesDeleted);
        Assert.True(File.Exists(Full("data/.tmpAbC123")));
    }

    [Fact]
    public async Task ADatasetWithNoVersion_IsVacuumedToo()
    {
        // A first write that crashed: the writer had created _versions/ and data/, published one data file and staged
        // another, and committed nothing.
        Directory.CreateDirectory(Path.Combine(_path, "_versions"));
        Directory.CreateDirectory(Path.Combine(_path, "data"));
        string published = Guid.NewGuid().ToString("N") + ".lance";
        File.WriteAllBytes(Full("data/" + published), [1, 2, 3, 4]);
        string temp = Relative(LocalSequentialFile.TempPathFor(Path.Combine(_path, "data", "x.lance")));
        File.WriteAllBytes(Full(temp), [1, 2, 3, 4]);

        var kept = await LanceDatasetWriter.VacuumAsync(_path);
        Assert.Empty(kept.UnverifiedDeleted);

        var result = await LanceDatasetWriter.VacuumAsync(_path, new LanceVacuumOptions { DeleteUnverified = true });
        Assert.Equal([published], result.DataFilesDeleted);
        Assert.Equal([temp], result.TemporaryFilesDeleted);
        Assert.Equal(Sorted(["data/" + published, temp]), Sorted(result.UnverifiedDeleted));
        Assert.Empty(Directory.EnumerateFiles(Path.Combine(_path, "data")));

        // The directory can then become a dataset.
        await using (var writer = await LanceDatasetWriter.OverwriteAsync(_path))
        {
            await writer.FileWriter.WriteInt32ColumnAsync("x", new[] { 7 });
            await writer.FinishAsync();
        }
        await AssertReadsAsync(7);
    }

#if NET7_0_OR_GREATER
    [Fact]
    public async Task OnPosix_ADryRunReportsATemporaryItCannotRead()
    {
        // An unlink needs write access to the directory, not read access to the file, and root reads everything.
        if (OperatingSystem.IsWindows() || Environment.UserName == "root") return;
        await CreateAsync(1, 2, 3);
        File.WriteAllBytes(Full("data/.tmpAbC123"), [1]);
        File.SetUnixFileMode(Full("data/.tmpAbC123"), UnixFileMode.UserWrite);

        var dryRun = await LanceDatasetWriter.VacuumAsync(_path,
            new LanceVacuumOptions { DeleteUnverified = true, DryRun = true });
        Assert.Equal(["data/.tmpAbC123"], dryRun.TemporaryFilesDeleted);

        var result = await LanceDatasetWriter.VacuumAsync(_path, new LanceVacuumOptions { DeleteUnverified = true });
        Assert.Equal(["data/.tmpAbC123"], result.TemporaryFilesDeleted);
        Assert.False(File.Exists(Full("data/.tmpAbC123")));
    }
#endif

    // One temporary of each kind vacuum reclaims, as root-relative paths, each 4 bytes long.
    private string[] WriteTemporaries()
    {
        Directory.CreateDirectory(Path.Combine(_path, "_deletions"));
        Directory.CreateDirectory(Path.Combine(_path, "_transactions"));
        string ewData = Relative(LocalSequentialFile.TempPathFor(Path.Combine(_path, "data", "x.lance")));
        string ewManifest = Relative(LocalSequentialFile.TempPathFor(
            Path.Combine(_path, "_versions", "18446744073709551613.manifest")));
        // Version 1's manifest exists, so its slot is taken.
        string staging = "_versions/18446744073709551614.manifest-" + Uuid;
        string[] temps =
        [
            ewData,
            "data/.tmpAbC123",
            ewManifest,
            "_versions/.tmp0f5MJi",
            staging,
            staging + "#1",
            "_transactions/.tmpJhLS0H",
            "_deletions/.tmpzuJEim",
        ];
        foreach (string temp in temps)
            File.WriteAllBytes(Full(temp), [1, 2, 3, 4]);
        return temps;
    }

    private static void AssertDeleted(LanceVacuumResult result, string[] temps)
    {
        Assert.Equal(Sorted(temps), Sorted(result.TemporaryFilesDeleted));
        Assert.Equal(Sorted(temps), Sorted(result.UnverifiedDeleted));
        Assert.Empty(result.DataFilesDeleted);
        Assert.Empty(result.ManifestsDeleted);
        Assert.Empty(result.TransactionsDeleted);
        Assert.Empty(result.DeletionFilesDeleted);
    }

    private static string[] Sorted(IEnumerable<string> paths) =>
        paths.OrderBy(p => p, StringComparer.Ordinal).ToArray();

    private string Full(string relative) => Path.Combine(_path, relative.Replace('/', Path.DirectorySeparatorChar));

    private string Relative(string full) =>
        full.Substring(Path.GetFullPath(_path).Length + 1).Replace(Path.DirectorySeparatorChar, '/');

    private void Backdate(IEnumerable<string> relativePaths, TimeSpan age)
    {
        var past = DateTime.UtcNow - age;
        foreach (string path in relativePaths)
            File.SetLastWriteTimeUtc(Full(path), past);
    }

    private async Task CreateAsync(params int[] values)
    {
        await using var writer = await LanceDatasetWriter.CreateAsync(_path);
        await writer.FileWriter.WriteInt32ColumnAsync("x", values);
        await writer.FinishAsync();
    }

    private async Task AssertReadsAsync(params int[] expected)
    {
        await using var table = await LanceTable.OpenAsync(_path);
        var values = new List<int>();
        await foreach (var batch in table.ReadAsync())
        {
            var array = (Int32Array)batch.Column(0);
            for (int i = 0; i < array.Length; i++)
                values.Add(array.GetValue(i)!.Value);
        }
        values.Sort();
        Assert.Equal(expected, values);
    }
}
