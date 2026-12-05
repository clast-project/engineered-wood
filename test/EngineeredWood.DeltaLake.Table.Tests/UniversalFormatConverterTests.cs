// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Schema;
using EngineeredWood.IO.Local;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// #1127: the UniForm converter seam. A registered <see cref="IUniversalFormatConverter"/> lifts the refusal for its
/// format and runs after every commit, on both commit routes (<c>LogCommitter</c> for appends and DML,
/// <c>AfterCommitAsync</c> for the overwrite family and creation). Its failure is reported, never thrown.
/// </summary>
public class UniversalFormatConverterTests : IDisposable
{
    private readonly string _tempDir;

    public UniversalFormatConverterTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_uniform_conv_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
        {
            try { Directory.Delete(_tempDir, recursive: true); } catch { }
        }
    }

    private sealed class FakeConverter(string format = "iceberg") : IUniversalFormatConverter
    {
        public string Format { get; } = format;

        public List<UniversalFormatConversionContext> Calls { get; } = [];

        public Func<UniversalFormatConversionContext, Exception?>? Fail { get; set; }

        public ValueTask ConvertAsync(UniversalFormatConversionContext context, CancellationToken cancellationToken)
        {
            Calls.Add(context);
            if (Fail?.Invoke(context) is { } ex)
                throw ex;
            return default;
        }

        public long[] Versions => Calls.Select(c => c.CommittedVersion).ToArray();
    }

    private static readonly Apache.Arrow.Schema Schema = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, true))
        .Build();

    private static RecordBatch Rows(params long[] ids) =>
        new(Schema, [new Int64Array.Builder().AppendRange(ids).Build()], ids.Length);

    private static Dictionary<string, string> UniForm(string formats = "iceberg") => new()
    {
        [IcebergCompat.EnableV2Key] = "true",
        [UniversalFormat.EnabledFormatsKey] = formats,
    };

    private static DeltaTableOptions With(
        List<PostCommitMaintenanceFailure>? reports = null, bool optOut = false,
        params IUniversalFormatConverter[] converters) => new()
    {
        UniversalFormatConverters = converters,
        AllowWritesWithoutUniversalFormatConversion = optOut,
        OnPostCommitMaintenanceFailure = reports is null ? null : reports.Add,
        CheckpointInterval = 0,
    };

    private Task<DeltaTable> CreateAsync(DeltaTableOptions options, string formats = "iceberg") =>
        DeltaTable.CreateAsync(new LocalTableFileSystem(_tempDir), Schema, options,
            columnMappingMode: ColumnMappingMode.Name, configuration: UniForm(formats)).AsTask();

    [Fact]
    public async Task WithAConverter_CreateAndWritesCommit_AndEachCommitIsConvertedOnce()
    {
        var converter = new FakeConverter();
        await using var table = await CreateAsync(With(converters: converter));

        await table.WriteAsync([Rows(1, 2)]);                                   // v1, LogCommitter
        await table.WriteAsync([Rows(3)], DeltaWriteMode.Overwrite);            // v2, AfterCommitAsync
        await table.DeleteAsync(b => new BooleanArray.Builder().AppendRange(
            Enumerable.Repeat(true, b.Length)).Build());                        // v3, LogCommitter
        await table.AddColumnAsync(new Field("extra", Int32Type.Default, true)); // v4

        Assert.Equal([0L, 1, 2, 3, 4], converter.Versions);
        foreach (var call in converter.Calls)
        {
            Assert.Equal(call.CommittedVersion, call.Snapshot.Version);
            Assert.Equal(["iceberg"], UniversalFormat.GetEnabledFormats(call.Snapshot.Metadata.Configuration));
        }
        Assert.Equal(2, converter.Calls[^1].Snapshot.Schema.Fields.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheHookFires_OnBothCommitRoutes_WithTheCommittedVersion(bool overwrite)
    {
        var converter = new FakeConverter();
        await using var table = await CreateAsync(With(converters: converter));
        converter.Calls.Clear();

        long version = overwrite
            ? await table.WriteAsync([Rows(1)], DeltaWriteMode.Overwrite)
            : await table.WriteAsync([Rows(1)]);

        var call = Assert.Single(converter.Calls);
        Assert.Equal(version, call.CommittedVersion);
        Assert.Equal(version, call.Snapshot.Version);
        Assert.Single(call.Snapshot.ActiveFiles);
    }

    [Fact]
    public async Task AConverterForAnotherFormat_DoesNotLiftTheRefusal()
    {
        var error = await Assert.ThrowsAsync<DeltaFormatException>(() =>
            CreateAsync(With(converters: new FakeConverter("hudi"))));

        Assert.Equal(DeltaTableErrorCodes.UniversalFormatNotMaintained, error.ErrorCode);
        Assert.False(Directory.Exists(Path.Combine(_tempDir, "_delta_log")));
    }

    [Fact]
    public async Task EveryEnabledFormat_NeedsAConverter_AndTheMessageNamesTheMissingOne()
    {
        var error = await Assert.ThrowsAsync<DeltaFormatException>(() =>
            CreateAsync(With(converters: new FakeConverter()), formats: "iceberg,hudi"));

        Assert.Equal(DeltaTableErrorCodes.UniversalFormatNotMaintained, error.ErrorCode);
        Assert.Contains("'hudi'", error.Message);
        Assert.DoesNotContain("'iceberg'", error.Message);
        Assert.Contains(nameof(DeltaTableOptions.UniversalFormatConverters), error.Message);
    }

    [Fact]
    public async Task OnlyTheConvertersForEnabledFormats_Run()
    {
        var iceberg = new FakeConverter();
        var hudi = new FakeConverter("hudi");
        await using var table = await CreateAsync(With(converters: [iceberg, hudi]));

        await table.WriteAsync([Rows(1)]);

        Assert.Equal([0L, 1], iceberg.Versions);
        Assert.Empty(hudi.Calls);
    }

    [Fact]
    public async Task ATableWithoutUniForm_RunsNoConverter()
    {
        var converter = new FakeConverter();
        await using var table = await DeltaTable.CreateAsync(new LocalTableFileSystem(_tempDir), Schema,
            With(converters: converter));

        await table.WriteAsync([Rows(1)]);
        await table.WriteAsync([Rows(2)], DeltaWriteMode.Overwrite);

        Assert.Empty(converter.Calls);
    }

    [Fact]
    public async Task TheOptOut_StillWritesWithoutAConverter_AndRegisteredConvertersStillRun()
    {
        await using (var table = await CreateAsync(With(optOut: true)))
            await table.WriteAsync([Rows(1)]);

        var converter = new FakeConverter();
        await using var reopened = await DeltaTable.OpenAsync(
            new LocalTableFileSystem(_tempDir), With(optOut: true, converters: converter));
        await reopened.WriteAsync([Rows(2)]);

        Assert.Equal([2L], converter.Versions);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFailingConverter_IsReported_AndTheDeltaCommitStands(bool overwrite)
    {
        var reports = new List<PostCommitMaintenanceFailure>();
        var converter = new FakeConverter();
        await using var table = await CreateAsync(With(reports, converters: converter));
        var failure = new IOException("iceberg metadata write failed");
        converter.Fail = _ => failure;

        long version = overwrite
            ? await table.WriteAsync([Rows(1)], DeltaWriteMode.Overwrite)
            : await table.WriteAsync([Rows(1)]);

        Assert.Equal(1, version);
        Assert.Equal(1, table.CurrentSnapshot.Version);
        var report = Assert.Single(reports);
        Assert.Equal(PostCommitMaintenanceStep.UniversalFormatConversion, report.Step);
        Assert.Equal("iceberg", report.Format);
        Assert.Equal(1, report.Version);
        Assert.Same(failure, report.Exception);

        // The next commit's conversion is given the table as it now is, which is how it catches up.
        converter.Fail = null;
        await table.WriteAsync([Rows(2)]);
        Assert.Equal(2, converter.Calls[^1].Snapshot.Version);
        Assert.Single(reports);

        await using var reopened = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir), With(optOut: true));
        long rows = 0;
        await foreach (var b in reopened.ReadAllAsync())
            rows += b.Length;
        Assert.Equal(2, rows);
    }

    [Fact]
    public async Task OneFailingConverter_DoesNotStopTheNext()
    {
        var reports = new List<PostCommitMaintenanceFailure>();
        var iceberg = new FakeConverter { Fail = _ => new InvalidOperationException("boom") };
        var hudi = new FakeConverter("hudi");
        await using var table = await CreateAsync(With(reports, converters: [iceberg, hudi]), "iceberg,hudi");

        Assert.Equal([0L], hudi.Versions);
        Assert.Equal("iceberg", Assert.Single(reports).Format);
    }

    [Fact]
    public async Task AFailingConverter_WithoutAListener_DoesNotFailTheWrite()
    {
        var converter = new FakeConverter { Fail = _ => new IOException("nobody hears this") };
        await using var table = await CreateAsync(With(converters: converter));

        Assert.Equal(1, await table.WriteAsync([Rows(1)]));
    }

    [Fact]
    public async Task Cancellation_DuringConversion_Throws()
    {
        using var cts = new CancellationTokenSource();
        var converter = new FakeConverter();
        await using var table = await CreateAsync(With(converters: converter));
        converter.Fail = _ =>
        {
            cts.Cancel();
            return new OperationCanceledException(cts.Token);
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await table.WriteAsync([Rows(1)], cancellationToken: cts.Token));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EnablingUniForm_InACommit_IsRefusedWithoutAConverter_AndConvertedWithOne(bool registered)
    {
        var converter = new FakeConverter();
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, Schema,
            registered ? With(converters: converter) : With(),
            columnMappingMode: ColumnMappingMode.Name,
            configuration: new Dictionary<string, string> { [IcebergCompat.EnableV2Key] = "true" });
        var current = table.CurrentSnapshot.Metadata;
        var enabling = current with
        {
            Configuration = current.Configuration!
                .Append(new KeyValuePair<string, string>(UniversalFormat.EnabledFormatsKey, "iceberg"))
                .ToDictionary(kv => kv.Key, kv => kv.Value),
        };

        async Task Enable()
        {
            await using var txn = table.StartTransaction();
            txn.StageActions([enabling]);
            await txn.CommitAsync();
        }

        if (!registered)
        {
            var error = await Assert.ThrowsAsync<DeltaFormatException>(Enable);
            Assert.Equal(DeltaTableErrorCodes.UniversalFormatNotMaintained, error.ErrorCode);
            Assert.Equal(0, table.CurrentSnapshot.Version);
            return;
        }

        await Enable();
        // Version 0 did not enable UniForm, so it was not converted; the enabling commit is.
        Assert.Equal([1L], converter.Versions);
    }

    [Fact]
    public async Task TwoConvertersForOneFormat_AreRefused()
    {
        var error = await Assert.ThrowsAsync<ArgumentException>(() =>
            CreateAsync(With(converters: [new FakeConverter(), new FakeConverter()])));
        Assert.Contains("'iceberg'", error.Message);

        await using (await DeltaTable.CreateAsync(new LocalTableFileSystem(_tempDir), Schema)) { }
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir),
                With(converters: [new FakeConverter(), new FakeConverter()])));
    }
}
