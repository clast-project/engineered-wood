// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics;
using System.Globalization;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Lance.Format;

namespace EngineeredWood.Lance.Tests;

/// <summary>
/// The Lance 2.0 write path (#1000). The layout copies what pylance 14.0.3 writes with <c>version="2.0"</c>; the
/// pylance tests check pylance reads EW's file as the same table (they do nothing without pylance, as on CI).
/// </summary>
public class LanceFileWriterV20Tests
{
    // Each column of AllShapesAsync, as pyarrow builds it. Rows: three.
    private const string ExpectedPython = """
        import pyarrow as pa
        from decimal import Decimal
        exp = {
         "i32": pa.array([1, None, 3], pa.int32()),
         "i32nn": pa.array([1, 2, 3], pa.int32()),
         "u8": pa.array([7, 8, 9], pa.uint8()),
         "f64": pa.array([0.5, None, -1.5], pa.float64()),
         "allnull": pa.array([None, None, None], pa.int64()),
         "b": pa.array([True, None, False]),
         "bsliced": pa.array([False, True, None]),
         "s": pa.array(["a", None, "ccc"]),
         "ssliced": pa.array(["bb", "", None]),
         "snull": pa.array([None, None, None], pa.string()),
         "bin": pa.array([b"x", b"", None], pa.binary()),
         "lbin": pa.array([b"x", None, b"yz"], pa.large_binary()),
         "lstr": pa.array(["p", None, "qq"], pa.large_string()),
         "fsb": pa.array([b"ab", None, b"cd"], pa.binary(2)),
         "fsl": pa.array([[1.0, 2.0], None, [3.0, None]], pa.list_(pa.float32(), 2)),
         "st": pa.array([{"x": 1, "y": "q"}, {"x": None, "y": None}, {"x": 3, "y": "r"}],
                        pa.struct([("x", pa.int32()), ("y", pa.string())])),
         "l": pa.array([[1, 2], None, []], pa.list_(pa.int64())),
         "lnullitems": pa.array([[1], None, [4]], pa.list_(pa.int64())),
         "ls": pa.array([["a"], [None, "b"], None], pa.list_(pa.string())),
         "ll": pa.array([[[1], None], [], None], pa.list_(pa.list_(pa.int8()))),
         "lst": pa.array([[{"a": 1}], None, [{"a": None}, {"a": 2}]], pa.list_(pa.struct([("a", pa.int32())]))),
         "sl": pa.array([{"q": [1]}, {"q": None}, {"q": []}], pa.struct([("q", pa.list_(pa.int32()))])),
         "ts": pa.array([10, 20, None], pa.timestamp("us", tz="UTC")),
         "d": pa.array([1, None, 3], pa.date32()),
         "dec": pa.array([Decimal("1.00"), None, Decimal("3.00")], pa.decimal128(10, 2)),
        }
        """;

    private static async Task WriteAllShapesAsync(LanceFileWriter w)
    {
        await w.WriteColumnAsync("i32", new Int32Array.Builder().Append(1).AppendNull().Append(3).Build());
        await w.WriteColumnAsync("i32nn", new Int32Array.Builder().Append(1).Append(2).Append(3).Build());
        await w.WriteUInt8ColumnAsync("u8", new byte[] { 7, 8, 9 });
        await w.WriteColumnAsync("f64", new DoubleArray.Builder().Append(0.5).AppendNull().Append(-1.5).Build());
        await w.WriteColumnAsync("allnull", new Int64Array.Builder().AppendNull().AppendNull().AppendNull().Build());
        await w.WriteColumnAsync("b", new BooleanArray.Builder().Append(true).AppendNull().Append(false).Build());
        // Sliced at an odd bit offset, so values and validity must be re-aligned.
        var bools = new BooleanArray.Builder().Append(true).Append(true).Append(true)
            .Append(false).Append(true).AppendNull().Append(true).Build();
        await w.WriteColumnAsync("bsliced", bools.Slice(3, 3));
        await w.WriteColumnAsync("s", new StringArray.Builder().Append("a").AppendNull().Append("ccc").Build());
        var strings = new StringArray.Builder().Append("zz").Append("bb").Append("").AppendNull().Build();
        await w.WriteColumnAsync("ssliced", strings.Slice(1, 3));
        await w.WriteColumnAsync("snull", new StringArray.Builder().AppendNull().AppendNull().AppendNull().Build());
        await w.WriteColumnAsync("bin", new BinaryArray.Builder()
            .Append("x"u8.ToArray().AsSpan()).Append(ReadOnlySpan<byte>.Empty).AppendNull().Build());
        await w.WriteColumnAsync("lbin", new LargeBinaryArray.Builder()
            .Append("x"u8.ToArray().AsSpan()).AppendNull().Append("yz"u8.ToArray().AsSpan()).Build());
        await w.WriteColumnAsync("lstr", new LargeStringArray.Builder().Append("p").AppendNull().Append("qq").Build());
        await w.WriteColumnAsync("fsb", new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(
            new FixedSizeBinaryType(2), 3, 1, 0,
            new[] { new ArrowBuffer(new byte[] { 0b101 }), new ArrowBuffer("ab\0\0cd"u8.ToArray()) })));

        var fsl = new FixedSizeListArray.Builder(FloatType.Default, 2);
        var fslValues = (FloatArray.Builder)fsl.ValueBuilder;
        fsl.Append(); fslValues.Append(1f).Append(2f);
        fsl.AppendNull();
        fsl.Append(); fslValues.Append(3f).AppendNull();
        await w.WriteColumnAsync("fsl", fsl.Build());

        var stType = new StructType(new[]
        {
            new Field("x", Int32Type.Default, true), new Field("y", StringType.Default, true),
        });
        await w.WriteColumnAsync("st", new StructArray(stType, 3, new IArrowArray[]
        {
            new Int32Array.Builder().Append(1).AppendNull().Append(3).Build(),
            new StringArray.Builder().Append("q").AppendNull().Append("r").Build(),
        }, ArrowBuffer.Empty, 0));

        var l = new ListArray.Builder(Int64Type.Default);
        var lv = (Int64Array.Builder)l.ValueBuilder;
        l.Append(); lv.Append(1).Append(2);
        l.AppendNull();
        l.Append();
        await w.WriteColumnAsync("l", l.Build());

        // A null row whose slot still spans items (2, 3): Lance holds none under a null row.
        await w.WriteColumnAsync("lnullitems", ListWithItemsUnderNull());

        var ls = new ListArray.Builder(StringType.Default);
        var lsv = (StringArray.Builder)ls.ValueBuilder;
        ls.Append(); lsv.Append("a");
        ls.Append(); lsv.AppendNull().Append("b");
        ls.AppendNull();
        await w.WriteColumnAsync("ls", ls.Build());

        var ll = new ListArray.Builder(new ListType(Int8Type.Default));
        var llInner = (ListArray.Builder)ll.ValueBuilder;
        var llValues = (Int8Array.Builder)llInner.ValueBuilder;
        ll.Append(); llInner.Append(); llValues.Append(1); llInner.AppendNull();
        ll.Append();
        ll.AppendNull();
        await w.WriteColumnAsync("ll", ll.Build());

        var aType = new StructType(new[] { new Field("a", Int32Type.Default, true) });
        var items = new StructArray(aType, 3, new IArrowArray[]
        {
            new Int32Array.Builder().Append(1).AppendNull().Append(2).Build(),
        }, ArrowBuffer.Empty, 0);
        await w.WriteColumnAsync("lst", new ListArray(
            new ListType(new Field("item", aType, true)), 3,
            new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(1).Append(3).Build(), items,
            new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Append(true).Build(), 1));

        var q = new ListArray.Builder(Int32Type.Default);
        var qv = (Int32Array.Builder)q.ValueBuilder;
        q.Append(); qv.Append(1);
        q.AppendNull();
        q.Append();
        var qArr = q.Build();
        await w.WriteColumnAsync("sl", new StructArray(
            new StructType(new[] { new Field("q", qArr.Data.DataType, true) }), 3,
            new IArrowArray[] { qArr }, ArrowBuffer.Empty, 0));

        var epoch = DateTimeOffset.FromUnixTimeMilliseconds(0);
        await w.WriteColumnAsync("ts", new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC"))
            .Append(epoch.AddTicks(100)).Append(epoch.AddTicks(200)).AppendNull().Build());
        await w.WriteColumnAsync("d", new Date32Array.Builder()
            .Append(new DateTime(1970, 1, 2)).AppendNull().Append(new DateTime(1970, 1, 4)).Build());
        await w.WriteColumnAsync("dec", new Decimal128Array.Builder(new Decimal128Type(10, 2))
            .Append(1m).AppendNull().Append(3m).Build());
    }

    private static ListArray ListWithItemsUnderNull() => new(
        new ListType(new Field("item", Int64Type.Default, true)), 3,
        new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(3).Append(4).Build(),
        new Int64Array.Builder().Append(1).Append(2).Append(3).Append(4).Build(),
        new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Append(true).Build(), 1);

    private const string ExpectedRows =
        "i32=[1,null,3] i32nn=[1,2,3] u8=[7,8,9] f64=[0.5,null,-1.5] allnull=[null,null,null] "
        + "b=[true,null,false] bsliced=[false,true,null] s=[a,null,ccc] ssliced=[bb,,null] snull=[null,null,null] "
        + "bin=[78,,null] lbin=[78,null,797A] lstr=[p,null,qq] fsb=[6162,null,6364] "
        + "fsl=[[1,2],null,[3,null]] st=[{1,q},{null,null},{3,r}] l=[[1,2],null,[]] lnullitems=[[1],null,[4]] "
        + "ls=[[a],[null,b],null] ll=[[[1],null],[],null] lst=[[{1}],null,[{null},{2}]] sl=[{[1]},{null},{[]}] "
        + "ts=[10,20,null] d=[1,null,3] dec=[1.00,null,3.00]";

    [Fact]
    public async Task AllShapes_RoundTripThroughOurReader()
    {
        string path = TempPath();
        try
        {
            await using (var w = await LanceFileWriter.CreateAsync(path, version: LanceVersion.V2_0))
            {
                Assert.Equal(LanceVersion.V2_0, w.Version);
                await WriteAllShapesAsync(w);
                await w.FinishAsync();
            }

            // lance writes 2.0 with the legacy footer numbers.
            byte[] bytes = File.ReadAllBytes(path);
            Assert.Equal(new byte[] { 0, 0, 3, 0 }, bytes.AsSpan(bytes.Length - 8, 4).ToArray());

            using var reader = await LanceFileReader.OpenAsync(path);
            Assert.Equal(LanceVersion.V2_0_Legacy, reader.Version);
            Assert.Equal(3, reader.NumberOfRows);
            Assert.Equal(ExpectedRows, await RenderAsync(reader));
        }
        finally
        {
            if (File.Exists(path)) File.Delete(path);
        }
    }

    [Fact]
    public async Task AllShapes_CrossValidatedAgainstPylance()
    {
        if (!IsPylanceAvailable()) return;
        string path = TempPath();
        try
        {
            await using (var w = await LanceFileWriter.CreateAsync(path, version: LanceVersion.V2_0))
            {
                await WriteAllShapesAsync(w);
                await w.FinishAsync();
            }

            string script = ExpectedPython.Replace("\r\n", "\n") + "\n"
                + "import sys\n"
                + "from lance.file import LanceFileReader\n"
                + $"t = LanceFileReader(r'{path}').read_all().to_table()\n"
                + "assert t.column_names == list(exp), t.column_names\n"
                + "bad = [f'{c}: {t[c].type} {t[c].to_pylist()} != {exp[c].type} {exp[c].to_pylist()}' "
                + "for c in exp if not t[c].combine_chunks().equals(exp[c])]\n"
                + "print('OK' if not bad else '\\n'.join(bad))\n";
            Assert.Equal("OK", await RunPythonAsync(script));
        }
        finally
        {
            if (File.Exists(path)) File.Delete(path);
        }
    }

    [Fact]
    public async Task MultiPageColumn_RoundTripsAndPylanceReadsIt()
    {
        string path = TempPath();
        try
        {
            await using (var w = await LanceFileWriter.CreateAsync(path, version: LanceVersion.V2_0_Legacy))
            {
                Assert.Equal(LanceVersion.V2_0, w.Version);
                await w.WriteColumnAsync("s", new IArrowArray[]
                {
                    new StringArray.Builder().Append("a").AppendNull().Build(),
                    new StringArray.Builder().Append("bc").Build(),
                });
                await w.WriteInt32ColumnPagedAsync("i", new[] { new[] { 1, 2 }, new[] { 3 } });
                await w.FinishAsync();
            }

            using (var reader = await LanceFileReader.OpenAsync(path))
                Assert.Equal("s=[a,null,bc] i=[1,2,3]", await RenderAsync(reader));

            if (IsPylanceAvailable())
                Assert.Equal("{'s': ['a', None, 'bc'], 'i': [1, 2, 3]}", await RunPythonAsync(
                    "from lance.file import LanceFileReader\n"
                    + $"print(LanceFileReader(r'{path}').read_all().to_table().to_pydict())\n"));
        }
        finally
        {
            if (File.Exists(path)) File.Delete(path);
        }
    }

    // pylance refuses these too ("Lance file version 2.0 does not encode struct validity"); its 2.0 encoder
    // panics on a fixed-size list of strings. A refused column leaves the writer as it was.
    [Fact]
    public async Task UnrepresentableColumns_AreRefusedWithoutWritingAnything()
    {
        string path = TempPath();
        try
        {
            await using (var w = await LanceFileWriter.CreateAsync(path, version: LanceVersion.V2_0))
            {
                await w.WriteInt32ColumnAsync("id", new[] { 1, 2 });

                var structType = new StructType(new[] { new Field("x", Int32Type.Default, true) });
                var nullStruct = new StructArray(structType, 2,
                    new IArrowArray[] { new Int32Array.Builder().Append(1).Append(2).Build() },
                    new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build(), 1);
                var ex = await Assert.ThrowsAsync<NotSupportedException>(() => w.WriteColumnAsync("s", nullStruct));
                Assert.Contains("struct validity", ex.Message);

                // Deep in a list: the plan is refused before the list's own column is written.
                var listOfNullStruct = new ListArray(new ListType(new Field("item", structType, true)), 2,
                    new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(2).Build(), nullStruct,
                    ArrowBuffer.Empty, 0);
                await Assert.ThrowsAsync<NotSupportedException>(() => w.WriteColumnAsync("ls", listOfNullStruct));

                var fslStrings = new FixedSizeListArray(new FixedSizeListType(StringType.Default, 1), 2,
                    new StringArray.Builder().Append("a").Append("b").Build(), ArrowBuffer.Empty, 0);
                ex = await Assert.ThrowsAsync<NotSupportedException>(() => w.WriteColumnAsync("f", fslStrings));
                Assert.Contains("fixed-width items", ex.Message);

                var map = new MapArray.Builder(new MapType(StringType.Default, Int32Type.Default));
                map.Append(); ((StringArray.Builder)map.KeyBuilder).Append("k"); ((Int32Array.Builder)map.ValueBuilder).Append(1);
                map.Append();
                ex = await Assert.ThrowsAsync<NotSupportedException>(() => w.WriteColumnAsync("m", map.Build()));
                Assert.Contains("Map", ex.Message);

                await w.WriteInt64ColumnAsync("v", new[] { 10L, 20L });
                await w.FinishAsync();
            }

            using var reader = await LanceFileReader.OpenAsync(path);
            Assert.Equal(new[] { "id", "v" }, reader.Schema.FieldsList.Select(f => f.Name));
            Assert.Equal("id=[1,2] v=[10,20]", await RenderAsync(reader));
        }
        finally
        {
            if (File.Exists(path)) File.Delete(path);
        }
    }

    // Decimal32/64 derive from FixedSizeBinaryType; every version's fixed-size-binary fallback would write them as
    // fixed_size_binary:4/8 and lose the decimal type. Lance has no logical type for them, so they are refused,
    // nested too, and the writer stays usable.
    [Theory]
    [InlineData(20)]
    [InlineData(21)]
    [InlineData(22)]
    public async Task Decimal32And64_AreRefusedInEveryVersion(int version)
    {
        string path = TempPath();
        try
        {
            var lanceVersion = version switch
            {
                20 => LanceVersion.V2_0, 21 => LanceVersion.V2_1, _ => LanceVersion.V2_2,
            };
            await using (var w = await LanceFileWriter.CreateAsync(path, version: lanceVersion))
            {
                var dec32 = ArrowArrayFactory.BuildArray(new ArrayData(new Decimal32Type(9, 2), 2, 0, 0,
                    new[] { ArrowBuffer.Empty, new ArrowBuffer(new byte[8]) }));
                var dec64 = ArrowArrayFactory.BuildArray(new ArrayData(new Decimal64Type(18, 2), 2, 0, 0,
                    new[] { ArrowBuffer.Empty, new ArrowBuffer(new byte[16]) }));
                var structOfDec = new StructArray(
                    new StructType(new[] { new Field("d", dec64.Data.DataType, true) }), 2,
                    new IArrowArray[] { dec64 }, ArrowBuffer.Empty, 0);
                var fslOfDec = new FixedSizeListArray(new FixedSizeListType(dec32.Data.DataType, 1), 2,
                    dec32, ArrowBuffer.Empty, 0);

                foreach (var (name, array) in new (string, IArrowArray)[]
                         { ("d32", dec32), ("d64", dec64), ("s", structOfDec), ("f", fslOfDec) })
                {
                    var ex = await Assert.ThrowsAsync<NotSupportedException>(() => w.WriteColumnAsync(name, array));
                    Assert.Contains("Decimal128", ex.Message);
                }
                await Assert.ThrowsAsync<NotSupportedException>(() =>
                    w.WriteColumnAsync("pages", new IArrowArray[] { dec32, dec32 }));

                await w.WriteInt32ColumnAsync("id", new[] { 1, 2 });
                await w.FinishAsync();
            }

            using var reader = await LanceFileReader.OpenAsync(path);
            Assert.Equal("id=[1,2]", await RenderAsync(reader));
        }
        finally
        {
            if (File.Exists(path)) File.Delete(path);
        }
    }

    [Fact]
    public async Task Compression_IsRefusedBeforeTheFileIsCreated()
    {
        string path = TempPath();
        await Assert.ThrowsAsync<NotSupportedException>(async () =>
            await LanceFileWriter.CreateAsync(path, compression: LanceCompressionScheme.Zstd, version: LanceVersion.V2_0));
        Assert.False(File.Exists(path));
    }

    private static string TempPath() =>
        Path.Combine(Path.GetTempPath(), $"ew-lance-v20-{Guid.NewGuid():N}.lance");

    private static async Task<string> RenderAsync(LanceFileReader reader)
    {
        var parts = new List<string>();
        for (int i = 0; i < reader.Schema.FieldsList.Count; i++)
        {
            var array = await reader.ReadColumnAsync(i);
            var sb = new StringBuilder(reader.Schema.FieldsList[i].Name).Append("=[");
            for (int row = 0; row < array.Length; row++)
            {
                if (row > 0) sb.Append(',');
                Render(sb, array, row);
            }
            parts.Add(sb.Append(']').ToString());
        }
        return string.Join(" ", parts);
    }

    private static void Render(StringBuilder sb, IArrowArray array, int index)
    {
        if (array.IsNull(index)) { sb.Append("null"); return; }
        switch (array)
        {
            case BooleanArray a: sb.Append(a.GetValue(index)!.Value ? "true" : "false"); break;
            case Int8Array a: sb.Append(a.GetValue(index)); break;
            case UInt8Array a: sb.Append(a.GetValue(index)); break;
            case Int32Array a: sb.Append(a.GetValue(index)); break;
            case Int64Array a: sb.Append(a.GetValue(index)); break;
            case FloatArray a: sb.Append(a.GetValue(index)!.Value.ToString(CultureInfo.InvariantCulture)); break;
            case DoubleArray a: sb.Append(a.GetValue(index)!.Value.ToString(CultureInfo.InvariantCulture)); break;
            case TimestampArray a: sb.Append(a.Values[index]); break;
            case Date32Array a: sb.Append(a.Values[index]); break;
            case Decimal128Array a: sb.Append(a.GetValue(index)!.Value.ToString("0.00", CultureInfo.InvariantCulture)); break;
            case StringArray a: sb.Append(a.GetString(index)); break;
            case LargeStringArray a: sb.Append(a.GetString(index)); break;
            case BinaryArray a: sb.Append(Hex(a.GetBytes(index))); break;
            case LargeBinaryArray a: sb.Append(Hex(a.GetBytes(index))); break;
            case Apache.Arrow.Arrays.FixedSizeBinaryArray a: sb.Append(Hex(a.GetBytes(index))); break;
            case StructArray a:
                sb.Append('{');
                for (int f = 0; f < a.Fields.Count; f++)
                {
                    if (f > 0) sb.Append(',');
                    Render(sb, a.Fields[f], index);
                }
                sb.Append('}');
                break;
            case ListArray a:
                RenderItems(sb, a.GetSlicedValues(index));
                break;
            case FixedSizeListArray a:
                RenderItems(sb, a.GetSlicedValues(index));
                break;
            default:
                throw new NotSupportedException($"No rendering for {array.GetType().Name}.");
        }
    }

    private static void RenderItems(StringBuilder sb, IArrowArray values)
    {
        sb.Append('[');
        for (int v = 0; v < values.Length; v++)
        {
            if (v > 0) sb.Append(',');
            Render(sb, values, v);
        }
        sb.Append(']');
    }

    private static string Hex(ReadOnlySpan<byte> bytes)
    {
        var sb = new StringBuilder(bytes.Length * 2);
        foreach (byte b in bytes) sb.Append(b.ToString("X2", CultureInfo.InvariantCulture));
        return sb.ToString();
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
            using var proc = Process.Start(psi)!;
            string stdout = await proc.StandardOutput.ReadToEndAsync();
            string stderr = await proc.StandardError.ReadToEndAsync();
            proc.WaitForExit();
            Assert.True(proc.ExitCode == 0, $"python exited {proc.ExitCode}; stderr: {stderr}; stdout: {stdout}");
            return stdout.Trim();
        }
        finally
        {
            File.Delete(scriptPath);
        }
    }
}
