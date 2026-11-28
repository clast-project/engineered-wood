// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics;
using System.Globalization;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Expressions;
using EngineeredWood.Lance.Format;
using static EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Lance.Table.Tests;

/// <summary>
/// Writing into Lance 2.0 datasets (#1000). lance refuses a dataset whose data files don't all share the manifest's
/// version, so every file EW adds to a 2.0 dataset must be a 2.0 file. <c>nested_v20</c> is pylance 14.0.3's (two
/// fragments, see <c>generate_test_data.py</c>). Rows render as Python's <c>repr(t.to_pylist())</c>, so the same
/// expected string checks EW's read and, when pylance is installed, pylance's.
/// </summary>
public class LanceDatasetWriterV20Tests
{
    private const string FixtureRows =
        "{'id': 1, 'name': None, 's': {'x': 1, 'y': None}, 'l': [0], 'f': [1.0, None], 'b': False}, "
        + "{'id': 2, 'name': 'n2', 's': {'x': 2, 'y': 'y2'}, 'l': None, 'f': [2.0, 0.5], 'b': True}, "
        + "{'id': 3, 'name': 'n3', 's': {'x': 3, 'y': None}, 'l': [], 'f': [3.0, None], 'b': False}, "
        + "{'id': 4, 'name': None, 's': {'x': 4, 'y': 'y4'}, 'l': [0], 'f': [4.0, 0.5], 'b': True}, "
        + "{'id': 5, 'name': 'n5', 's': {'x': 5, 'y': None}, 'l': [0, 1], 'f': [5.0, None], 'b': False}";

    private const string AppendedRows =
        "{'id': 6, 'name': 'six', 's': {'x': 6, 'y': 'y6'}, 'l': [6, 7], 'f': [6.0, 6.5], 'b': True}, "
        + "{'id': 7, 'name': None, 's': {'x': None, 'y': None}, 'l': None, 'f': None, 'b': None}";

    [Fact]
    public async Task PylanceDataset_AppendUpdateDeleteCompact_Write20Files()
    {
        string path = CopyFixture("nested_v20");
        try
        {
            await AssertRowsAsync(path, "[" + FixtureRows + "]");

            await using (var writer = await LanceDatasetWriter.AppendAsync(path))
            {
                Assert.Equal(LanceVersion.V2_0, writer.FileWriter.Version);
                await WriteAppendedRowsAsync(writer.FileWriter);
                await writer.FinishAsync();
            }
            await AssertRowsAsync(path, "[" + FixtureRows + ", " + AppendedRows + "]");
            await AssertAll20Async(path);

            // Update rewrites the matching row into a new 2.0 fragment, at the end.
            var (updated, _) = await LanceDatasetWriter.UpdateAsync(path, Equal("id", LiteralValue.Of(2L)),
                new Dictionary<string, Expression> { ["name"] = new LiteralExpression(LiteralValue.Of("upd")) });
            Assert.Equal(1L, updated);
            const string updatedRow =
                "{'id': 2, 'name': 'upd', 's': {'x': 2, 'y': 'y2'}, 'l': None, 'f': [2.0, 0.5], 'b': True}";
            string withoutTwo = FixtureRows.Replace(
                "{'id': 2, 'name': 'n2', 's': {'x': 2, 'y': 'y2'}, 'l': None, 'f': [2.0, 0.5], 'b': True}, ", "");
            await AssertRowsAsync(path, "[" + withoutTwo + ", " + AppendedRows + ", " + updatedRow + "]");
            await AssertAll20Async(path);

            await LanceDatasetWriter.DeleteAsync(path, Equal("id", LiteralValue.Of(4L)));
            var compaction = await LanceDatasetWriter.CompactAsync(path);
            Assert.NotEmpty(compaction.NewFragmentIds);
            await AssertAll20Async(path);

            await using var table = await LanceTable.OpenAsync(path);
            var ids = new List<long>();
            await foreach (var batch in table.ReadAsync(new[] { "id" }))
                ids.AddRange(((Int64Array)batch.Column(0)).Values.ToArray());
            ids.Sort();
            Assert.Equal(new long[] { 1, 2, 3, 5, 6, 7 }, ids);
            await AssertPylanceRowCountAsync(path, 6);
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    [Fact]
    public async Task EwCreated20Dataset_IsA20DatasetToPylance()
    {
        string path = Path.Combine(Path.GetTempPath(), $"ew-lance-v20-{Guid.NewGuid():N}");
        try
        {
            await using (var writer = await LanceDatasetWriter.CreateAsync(path, fileVersion: LanceVersion.V2_0_Legacy))
            {
                Assert.Equal(LanceVersion.V2_0, writer.FileWriter.Version);
                await WriteAppendedRowsAsync(writer.FileWriter);
                await writer.FinishAsync();
            }
            await using (var writer = await LanceDatasetWriter.AppendAsync(path))
            {
                await WriteAppendedRowsAsync(writer.FileWriter);
                await writer.FinishAsync();
            }

            var manifest = await LanceDatasetWriterMapVersionTests.LatestManifestAsync(path);
            Assert.Equal("2.0", manifest.DataFormat.Version);
            await AssertAll20Async(path);
            await AssertRowsAsync(path, "[" + AppendedRows + ", " + AppendedRows + "]");
            Assert.Equal("2.0", await RunPylanceAsync(path, "print(ds.data_storage_version)") ?? "2.0");
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    // lance refuses a manifest that declares "0.3" (from_manifest_string accepts only canonical versions), so a
    // rewrite of a base that declares it records "2.0", both where the base's data_format is copied (Append) and
    // where it is derived (Delete, Update, Compact).
    [Fact]
    public async Task LegacyDeclared03_IsRecordedAs20()
    {
        string path = CopyFixture("nested_v20");
        try
        {
            LanceBasePathsTests.RewriteManifests(path, m => m.DataFormat.Version = "0.3");
            await using (var writer = await LanceDatasetWriter.AppendAsync(path))
            {
                Assert.Equal(LanceVersion.V2_0, writer.FileWriter.Version);
                await WriteAppendedRowsAsync(writer.FileWriter);
                await writer.FinishAsync();
            }
            await AssertAll20Async(path);
            await AssertRowsAsync(path, "[" + FixtureRows + ", " + AppendedRows + "]");

            LanceBasePathsTests.RewriteManifests(path, m => m.DataFormat.Version = "0.3");
            await LanceDatasetWriter.DeleteAsync(path, Equal("id", LiteralValue.Of(7L)));
            await AssertAll20Async(path);
            await AssertRowsAsync(path, "[" + FixtureRows + ", " + AppendedRows.Substring(0, AppendedRows.IndexOf(", {'id': 7", StringComparison.Ordinal)) + "]");
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    // LanceFileWriter writes 2.0 files uncompressed only: refused before any file is created.
    [Fact]
    public async Task CompressedAppendTo20Dataset_IsRefusedBeforeWriting()
    {
        string path = CopyFixture("nested_v20");
        try
        {
            int files = Directory.GetFiles(Path.Combine(path, "data")).Length;
            await Assert.ThrowsAsync<NotSupportedException>(async () =>
                await LanceDatasetWriter.AppendAsync(path, compression: LanceCompressionScheme.Zstd));
            Assert.Equal(files, Directory.GetFiles(Path.Combine(path, "data")).Length);

            string created = path + "-created";
            await Assert.ThrowsAsync<NotSupportedException>(async () =>
                await LanceDatasetWriter.CreateAsync(created, compression: LanceCompressionScheme.Zstd,
                    fileVersion: LanceVersion.V2_0));
            Assert.False(Directory.Exists(created));
        }
        finally
        {
            DeleteDirectory(path);
        }
    }

    /// <summary>Writes <see cref="AppendedRows"/> in the fixture's schema.</summary>
    private static async Task WriteAppendedRowsAsync(LanceFileWriter w)
    {
        await w.WriteColumnAsync("id", new Int64Array.Builder().Append(6).Append(7).Build());
        await w.WriteColumnAsync("name", new StringArray.Builder().Append("six").AppendNull().Build());
        var structType = new StructType(new[]
        {
            new Field("x", Int32Type.Default, true), new Field("y", StringType.Default, true),
        });
        await w.WriteColumnAsync("s", new StructArray(structType, 2, new IArrowArray[]
        {
            new Int32Array.Builder().Append(6).AppendNull().Build(),
            new StringArray.Builder().Append("y6").AppendNull().Build(),
        }, ArrowBuffer.Empty, 0));
        var l = new ListArray.Builder(Int64Type.Default);
        var lv = (Int64Array.Builder)l.ValueBuilder;
        l.Append(); lv.Append(6).Append(7);
        l.AppendNull();
        await w.WriteColumnAsync("l", l.Build());
        var f = new FixedSizeListArray.Builder(FloatType.Default, 2);
        var fv = (FloatArray.Builder)f.ValueBuilder;
        f.Append(); fv.Append(6f).Append(6.5f);
        f.AppendNull();
        await w.WriteColumnAsync("f", f.Build());
        await w.WriteColumnAsync("b", new BooleanArray.Builder().Append(true).AppendNull().Build());
    }

    private static async Task AssertAll20Async(string path)
    {
        var manifest = await LanceDatasetWriterMapVersionTests.LatestManifestAsync(path);
        Assert.Equal("2.0", manifest.DataFormat.Version);
        foreach (var file in manifest.Fragments.SelectMany(fr => fr.Files))
        {
            Assert.Equal((2u, 0u), (file.FileMajorVersion, file.FileMinorVersion));
            // A 2.0 file gives every field, parents included, its own column.
            Assert.Equal(manifest.Fields.Count, file.Fields.Count);
        }
    }

    /// <summary>Checks EW reads <paramref name="path"/> as <paramref name="expected"/>, and pylance too when installed.</summary>
    private static async Task AssertRowsAsync(string path, string expected)
    {
        await using (var table = await LanceTable.OpenAsync(path))
            Assert.Equal(expected, await RenderAsync(table));
        if (await RunPylanceAsync(path, "print(repr(ds.to_table().to_pylist()))") is { } pylance)
            Assert.Equal(expected, pylance);
    }

    private static async Task AssertPylanceRowCountAsync(string path, int rows)
    {
        if (await RunPylanceAsync(path, "print(ds.count_rows())") is { } count)
            Assert.Equal(rows.ToString(CultureInfo.InvariantCulture), count);
    }

    /// <summary>Runs <paramref name="body"/> with <c>ds</c> opened by pylance; null when pylance is not installed.</summary>
    private static async Task<string?> RunPylanceAsync(string path, string body)
    {
        string script = "import lance\n" + $"ds = lance.dataset(r'{path}')\n" + body + "\n";
        string scriptPath = Path.Combine(Path.GetTempPath(), $"ew-lance-v20-{Guid.NewGuid():N}.py");
        File.WriteAllText(scriptPath, script);
        try
        {
            var psi = new ProcessStartInfo("python", $"\"{scriptPath}\"")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            Process? proc;
            try { proc = Process.Start(psi); }
            catch (System.ComponentModel.Win32Exception) { return null; } // no python
            if (proc is null) return null;
            using (proc)
            {
                string stdout = await proc.StandardOutput.ReadToEndAsync();
                string stderr = await proc.StandardError.ReadToEndAsync();
                proc.WaitForExit();
                if (proc.ExitCode != 0 && stderr.Contains("No module named 'lance'")) return null;
                Assert.True(proc.ExitCode == 0, $"pylance exited {proc.ExitCode}; stderr: {stderr}");
                return stdout.Trim();
            }
        }
        finally
        {
            File.Delete(scriptPath);
        }
    }

    private static async Task<string> RenderAsync(LanceTable table)
    {
        var rows = new List<string>();
        await foreach (var batch in table.ReadAsync())
        {
            for (int row = 0; row < batch.Length; row++)
            {
                var sb = new StringBuilder("{");
                for (int c = 0; c < batch.ColumnCount; c++)
                {
                    if (c > 0) sb.Append(", ");
                    sb.Append('\'').Append(batch.Schema.FieldsList[c].Name).Append("': ");
                    Render(sb, batch.Column(c), row);
                }
                rows.Add(sb.Append('}').ToString());
            }
        }
        return "[" + string.Join(", ", rows) + "]";
    }

    private static void Render(StringBuilder sb, IArrowArray array, int index)
    {
        if (array.IsNull(index)) { sb.Append("None"); return; }
        switch (array)
        {
            case BooleanArray a: sb.Append(a.GetValue(index)!.Value ? "True" : "False"); break;
            case Int32Array a: sb.Append(a.GetValue(index)); break;
            case Int64Array a: sb.Append(a.GetValue(index)); break;
            case FloatArray a:
                double value = a.GetValue(index)!.Value;
                sb.Append(value.ToString("0.0###", CultureInfo.InvariantCulture));
                break;
            case StringArray a: sb.Append('\'').Append(a.GetString(index)).Append('\''); break;
            case StructArray a:
                var type = (StructType)a.Data.DataType;
                sb.Append('{');
                for (int f = 0; f < type.Fields.Count; f++)
                {
                    if (f > 0) sb.Append(", ");
                    sb.Append('\'').Append(type.Fields[f].Name).Append("': ");
                    Render(sb, a.Fields[f], index);
                }
                sb.Append('}');
                break;
            case ListArray a: RenderItems(sb, a.GetSlicedValues(index)); break;
            case FixedSizeListArray a: RenderItems(sb, a.GetSlicedValues(index)); break;
            default: throw new NotSupportedException($"No rendering for {array.GetType().Name}.");
        }
    }

    private static void RenderItems(StringBuilder sb, IArrowArray values)
    {
        sb.Append('[');
        for (int v = 0; v < values.Length; v++)
        {
            if (v > 0) sb.Append(", ");
            Render(sb, values, v);
        }
        sb.Append(']');
    }

    private static string CopyFixture(string fixture)
    {
        string source = TestDataPath.Resolve(fixture);
        string target = Path.Combine(Path.GetTempPath(), $"ew-lance-{fixture}-{Guid.NewGuid():N}");
        foreach (string file in Directory.GetFiles(source, "*", SearchOption.AllDirectories))
        {
            string dest = Path.Combine(target, file.Substring(source.Length + 1));
            Directory.CreateDirectory(Path.GetDirectoryName(dest)!);
            File.Copy(file, dest);
        }
        return target;
    }

    private static void DeleteDirectory(string path)
    {
        if (Directory.Exists(path)) Directory.Delete(path, recursive: true);
    }
}
