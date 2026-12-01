// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.Tests.Parquet;

public sealed class RollingParquetWriterTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "ew-rolling-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly LocalTableFileSystem _fs;
    private readonly List<string> _paths = new();

    public RollingParquetWriterTests() => _fs = new LocalTableFileSystem(_root);

    public void Dispose()
    {
        if (Directory.Exists(_root))
            Directory.Delete(_root, recursive: true);
    }

    private string NextPath()
    {
        string path = $"part/{_paths.Count:D3}.parquet";
        _paths.Add(path);
        return path;
    }

    private static ParquetWriteOptions RowGroupsOf(int rows) => new() { RowGroupMaxRows = rows };

    private static RecordBatch Ints(int start, int count)
    {
        var builder = new Int32Array.Builder();
        for (int i = 0; i < count; i++)
            builder.Append(start + i);
        return new RecordBatch(
            new Apache.Arrow.Schema.Builder().Field(new Field("x", Apache.Arrow.Types.Int32Type.Default, false)).Build(),
            [builder.Build()], count);
    }

    private static RecordBatch Longs(long start, int count)
    {
        var builder = new Int64Array.Builder();
        for (int i = 0; i < count; i++)
            builder.Append(start + i);
        return new RecordBatch(
            new Apache.Arrow.Schema.Builder().Field(new Field("x", Apache.Arrow.Types.Int64Type.Default, false)).Build(),
            [builder.Build()], count);
    }

    private async Task<List<int>> ReadInts(string path)
    {
        await using var file = await _fs.OpenReadAsync(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var values = new List<int>();
        await foreach (var batch in reader.ReadAllAsync())
            values.AddRange(((Int32Array)batch.Column(0)).Values.ToArray());
        return values;
    }

    [Fact]
    public async Task ClosesAFileBetweenRowGroupsOnceItReachesTheTarget()
    {
        // A one-byte target closes every file after its first row group: 3500 rows in row groups of 1000 make four
        // files, whatever the input batches' sizes.
        await using var writer = new RollingParquetWriter(_fs, NextPath, RowGroupsOf(1000), targetFileSize: 1);
        for (int start = 0; start < 3500; start += 700)
            await writer.WriteAsync(Ints(start, 700));
        var files = await writer.CompleteAsync();

        Assert.Equal(new long[] { 1000, 1000, 1000, 500 }, files.Select(f => f.Rows));
        Assert.Equal(_paths, files.Select(f => f.Path));
        var all = new List<int>();
        foreach (var file in files)
        {
            Assert.Single(file.Metadata.RowGroups);
            Assert.Equal(file.Rows, file.Metadata.NumRows);
            Assert.Equal(new FileInfo(Path.Combine(_root, file.Path)).Length, file.Size);
            all.AddRange(await ReadInts(file.Path));
        }
        Assert.Equal(Enumerable.Range(0, 3500), all);
    }

    [Fact]
    public async Task KeepsRowGroupsInOneFileBelowTheTarget()
    {
        await using var writer = new RollingParquetWriter(_fs, NextPath, RowGroupsOf(1000), targetFileSize: long.MaxValue);
        for (int start = 0; start < 3500; start += 700)
            await writer.WriteAsync(Ints(start, 700));
        Assert.True(writer.HasOpenFile);
        var files = await writer.CompleteAsync();

        var file = Assert.Single(files);
        Assert.Equal(4, file.Metadata.RowGroups.Count);
        Assert.Equal(3500, file.Rows);
        Assert.Equal(Enumerable.Range(0, 3500), await ReadInts(file.Path));
        Assert.False(writer.HasOpenFile);
    }

    [Fact]
    public async Task ADifferentLayoutStartsANewFile()
    {
        await using var writer = new RollingParquetWriter(_fs, NextPath, null, targetFileSize: long.MaxValue);
        await writer.WriteAsync(Ints(0, 10));
        await writer.WriteAsync(Longs(10, 5));
        await writer.WriteAsync(Longs(15, 5));
        var files = await writer.CompleteAsync();

        Assert.Equal(new long[] { 10, 10 }, files.Select(f => f.Rows));
        Assert.IsType<Apache.Arrow.Types.Int32Type>(files[0].Schema.FieldsList[0].DataType);
        Assert.IsType<Apache.Arrow.Types.Int64Type>(files[1].Schema.FieldsList[0].DataType);
    }

    [Fact]
    public async Task ReportsEachFilesRowsBeforeClosingIt()
    {
        var events = new List<string>();
        await using var writer = new RollingParquetWriter(
            _fs, NextPath, RowGroupsOf(400), targetFileSize: 1,
            fileClosed: (file, _) =>
            {
                events.Add($"closed {file.Path} {file.Rows}");
                return default;
            });

        // One batch spanning three row groups, so three files.
        await writer.WriteAsync(Ints(0, 1000), (offset, rows) => events.Add($"rows {offset}+{rows}"), default);
        await writer.CompleteAsync();

        Assert.Equal(
            new[]
            {
                "rows 0+400", "closed part/000.parquet 400",
                "rows 400+400", "closed part/001.parquet 400",
                "rows 800+200", "closed part/002.parquet 200",
            },
            events);
    }

    [Fact]
    public async Task NamesEachFileBeforeItsFirstByte()
    {
        bool existedWhenNamed = true;
        string Named()
        {
            string path = NextPath();
            existedWhenNamed = File.Exists(Path.Combine(_root, path));
            return path;
        }

        await using var writer = new RollingParquetWriter(_fs, Named, null, targetFileSize: long.MaxValue);
        Assert.Empty(_paths);
        await writer.WriteAsync(Ints(0, 10));
        Assert.Equal(new[] { "part/000.parquet" }, _paths);
        Assert.False(existedWhenNamed);
        await writer.CompleteAsync();
        Assert.True(await _fs.ExistsAsync("part/000.parquet"));
    }

    [Fact]
    public async Task DisposingWithoutCompletingAbandonsTheOpenFile()
    {
        await using (var writer = new RollingParquetWriter(_fs, NextPath, RowGroupsOf(1000), targetFileSize: 1))
        {
            await writer.WriteAsync(Ints(0, 1500));
            // The first row group filled a file, which was closed; the rest is open.
            Assert.Single(writer.Files);
            Assert.True(writer.HasOpenFile);
        }

        Assert.Equal(2, _paths.Count);
        Assert.True(await _fs.ExistsAsync(_paths[0]));
        Assert.False(await _fs.ExistsAsync(_paths[1]));
    }

    [Fact]
    public async Task FlushingTheRowGroupClosesAFileAtTheTarget()
    {
        await using var writer = new RollingParquetWriter(_fs, NextPath, RowGroupsOf(1000), targetFileSize: 1);
        await writer.WriteAsync(Ints(0, 10));
        Assert.True(writer.OpenRowGroupBytes > 0);
        await writer.FlushRowGroupAsync();

        Assert.False(writer.HasOpenFile);
        Assert.Equal(10, Assert.Single(writer.Files).Rows);
    }

    [Fact]
    public async Task CompletingWithNothingWrittenWritesNoFile()
    {
        await using var writer = new RollingParquetWriter(_fs, NextPath, null, targetFileSize: 1);
        await writer.WriteAsync(Ints(0, 0));
        Assert.Empty(await writer.CompleteAsync());
        Assert.Empty(_paths);
    }

    [Fact]
    public async Task AFailedWriteFaultsTheWriterAndPublishesNothingMore()
    {
        // A cancelled write can discard the open row group, rows of earlier batches included: completing afterwards
        // would publish a file holding fewer rows than reported (#1070 review).
        await using (var writer = new RollingParquetWriter(_fs, NextPath, RowGroupsOf(1000), targetFileSize: long.MaxValue))
        {
            await writer.WriteAsync(Ints(0, 500));
            using var cancelled = new CancellationTokenSource();
            cancelled.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writer.WriteAsync(Ints(500, 500), cancelled.Token).AsTask());

            var fault = await Assert.ThrowsAsync<InvalidOperationException>(() => writer.CompleteAsync().AsTask());
            Assert.IsAssignableFrom<OperationCanceledException>(fault.InnerException);
            await Assert.ThrowsAsync<InvalidOperationException>(() => writer.WriteAsync(Ints(1000, 1)).AsTask());
            await Assert.ThrowsAsync<InvalidOperationException>(() => writer.FlushRowGroupAsync().AsTask());
            await Assert.ThrowsAsync<InvalidOperationException>(() => writer.CloseFileAsync().AsTask());
        }

        Assert.False(await _fs.ExistsAsync(Assert.Single(_paths)));
    }

    [Fact]
    public async Task ACallbackThatThrowsFaultsTheWriter()
    {
        await using var writer = new RollingParquetWriter(_fs, NextPath, null, targetFileSize: long.MaxValue);
        await Assert.ThrowsAsync<InvalidTimeZoneException>(() =>
            writer.WriteAsync(Ints(0, 10), (_, _) => throw new InvalidTimeZoneException(), default).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => writer.CompleteAsync().AsTask());
    }

    [Fact]
    public async Task ADisposedWriterRefusesEveryCall()
    {
        // Rows of an abandoned file must not be counted into a later one (#1070 review).
        var writer = new RollingParquetWriter(_fs, NextPath, null, targetFileSize: long.MaxValue);
        await writer.WriteAsync(Ints(0, 10));
        await writer.DisposeAsync();
        await writer.DisposeAsync();

        Assert.False(writer.HasOpenFile);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => writer.WriteAsync(Ints(10, 5)).AsTask());
        // Disposal is checked before the arguments, as the Parquet writers do (#1070 review).
        await Assert.ThrowsAsync<ObjectDisposedException>(() => writer.WriteAsync(null!).AsTask());
        await Assert.ThrowsAsync<ObjectDisposedException>(() => writer.FlushRowGroupAsync().AsTask());
        await Assert.ThrowsAsync<ObjectDisposedException>(() => writer.CloseFileAsync().AsTask());
        await Assert.ThrowsAsync<ObjectDisposedException>(() => writer.CompleteAsync().AsTask());
        Assert.Single(_paths);
    }

    [Fact]
    public async Task AWriterThatRetainsNoFilesStillReportsEachOne()
    {
        var closed = new List<RolledParquetFile>();
        await using var writer = new RollingParquetWriter(
            _fs, NextPath, RowGroupsOf(100), targetFileSize: 1,
            fileClosed: (file, _) =>
            {
                closed.Add(file);
                return default;
            },
            retainFiles: false);
        await writer.WriteAsync(Ints(0, 250));

        Assert.Empty(await writer.CompleteAsync());
        Assert.Empty(writer.Files);
        Assert.Equal(new long[] { 100, 100, 50 }, closed.Select(f => f.Rows));
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    public void RefusesANonPositiveTarget(long target) =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new RollingParquetWriter(_fs, NextPath, null, target));
}
