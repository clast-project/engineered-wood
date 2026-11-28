// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.InteropServices;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Core.Tests.IO;

/// <summary>
/// Local create-if-absent lets exactly one of many racing writers publish, and never replaces the winner (#1022).
/// On Unix, <see cref="File.Move(string, string)"/> checks for the target and then renames over it, so writers that
/// race past the check all reported success; these tests failed there before the fix.
/// </summary>
public class LocalCreateIfAbsentRaceTests : IDisposable
{
    private const int Writers = 16;
    private const int Rounds = 50;

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"ew-cia-{Guid.NewGuid():N}");

    public LocalCreateIfAbsentRaceTests() => Directory.CreateDirectory(_root);

    public void Dispose()
    {
        if (Directory.Exists(_root))
            Directory.Delete(_root, recursive: true);
    }

    [Fact]
    public async Task TryWriteAllBytes_ExactlyOneWriterWins()
    {
        var fs = new LocalTableFileSystem(_root);
        for (int round = 0; round < Rounds; round++)
        {
            string name = $"{round:D20}.json";
            using var start = new ManualResetEventSlim();
            var writers = Enumerable.Range(0, Writers).Select(w => Task.Run(async () =>
            {
                start.Wait();
                return await fs.TryWriteAllBytesAsync(name, new byte[] { (byte)w });
            })).ToArray();
            start.Set();
            bool[] won = await Task.WhenAll(writers);

            Assert.Equal(1, won.Count(w => w));
            byte[] content = await fs.ReadAllBytesAsync(name);
            Assert.Equal(Array.IndexOf(won, true), content.Single());
        }

        Assert.DoesNotContain(Directory.EnumerateFiles(_root), f => LocalSequentialFile.IsTempFileName(Path.GetFileName(f)));
    }

    /// <summary>The <c>link</c> fallback, which Linux reaches only without a working <c>renameat2</c>.</summary>
    [SkippableFact]
    public async Task TryWriteAllBytes_LinkFallback_ExactlyOneWriterWins()
    {
        Skip.If(RuntimeInformation.IsOSPlatform(OSPlatform.Windows), "Windows publishes with MoveFileEx");
        bool was = NoReplaceMove.s_renameat2Unavailable;
        NoReplaceMove.s_renameat2Unavailable = true;
        try
        {
            await TryWriteAllBytes_ExactlyOneWriterWins();
        }
        finally
        {
            NoReplaceMove.s_renameat2Unavailable = was;
        }
    }

    [Fact]
    public async Task SequentialFile_ExactlyOneWriterWins()
    {
        for (int round = 0; round < Rounds; round++)
        {
            string path = Path.Combine(_root, $"{round:D20}.json");
            var files = Enumerable.Range(0, Writers).Select(_ => new LocalSequentialFile(path, overwrite: false)).ToArray();
            for (int w = 0; w < Writers; w++)
                await files[w].WriteAsync(new byte[] { (byte)w });

            using var start = new ManualResetEventSlim();
            var completions = files.Select(f => Task.Run(async () =>
            {
                start.Wait();
                try
                {
                    await f.CompleteAsync();
                    return true;
                }
                catch (IOException)
                {
                    return false;
                }
                finally
                {
                    f.Dispose();
                }
            })).ToArray();
            start.Set();
            bool[] won = await Task.WhenAll(completions);

            Assert.Equal(1, won.Count(w => w));
            Assert.Equal(Array.IndexOf(won, true), File.ReadAllBytes(path).Single());
        }

        Assert.DoesNotContain(Directory.EnumerateFiles(_root), f => LocalSequentialFile.IsTempFileName(Path.GetFileName(f)));
    }
}
