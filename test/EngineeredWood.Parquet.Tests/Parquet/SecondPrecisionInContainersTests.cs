// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// A second-precision timestamp or time is rescaled to milliseconds before the schema is built, since Parquet has no
/// second unit. The rescaler recursed into structs, lists and maps but not into run-end encoded values or extension
/// storage, both of which the schema converter looks through, so such a column reached it unrescaled and was refused
/// with a message claiming an internal bug. Sibling-divergence audit finding #8.
/// </summary>
public class SecondPrecisionInContainersTests : IDisposable
{
    private readonly string _tempDir;

    public SecondPrecisionInContainersTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-seconds-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    public enum Writer { RowGroup, Batch, Buffered }

    private const string Zone = "America/New_York";

    private sealed class TagType(IArrowType storage, string name = "ew.test.tag") : ExtensionType(storage)
    {
        public override string Name => name;

        public override string ExtensionMetadata => "";

        public override ExtensionArray CreateArray(IArrowArray storageArray) => new TagArray(this, storageArray);
    }

    private sealed class TagArray(ExtensionType type, IArrowArray storage) : ExtensionArray(type, storage);

    // Seconds since the epoch (timestamps) or since midnight (times), with a null.
    private static readonly long?[] Seconds = [1_700_000_000, null, -86_400, 0, 1_700_000_000];
    private static readonly int?[] TimeSeconds = [0, null, 3_600, 86_399, 3_600];

    private static readonly string[] Shapes = ["bare", "ree", "ext", "ext<struct>", "ext<ree>"];

    public static TheoryData<string, bool, Writer> Matrix()
    {
        var data = new TheoryData<string, bool, Writer>();
        foreach (var shape in Shapes)
            foreach (bool time in new[] { false, true })
                foreach (var writer in (Writer[])Enum.GetValues(typeof(Writer)))
                    data.Add(shape, time, writer);
        return data;
    }

    private static IArrowArray Leaf(bool time)
    {
        if (time)
        {
            var builder = new Time32Array.Builder(new Time32Type(Apache.Arrow.Types.TimeUnit.Second));
            foreach (var value in TimeSeconds)
            {
                if (value is { } v)
                    builder.Append(v);
                else
                    builder.AppendNull();
            }
            return builder.Build();
        }

        var type = new TimestampType(Apache.Arrow.Types.TimeUnit.Second, Zone);
        var values = new long[Seconds.Length];
        var validity = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int i = 0; i < Seconds.Length; i++)
        {
            validity.Append(Seconds[i].HasValue);
            values[i] = Seconds[i] ?? 0;
            if (!Seconds[i].HasValue)
                nulls++;
        }
        return new TimestampArray(new ArrayData(type, values.Length, nulls, 0,
            [validity.Build(), new ArrowBuffer.Builder<long>().AppendRange(values).Build()]));
    }

    private static IArrowArray Column(string shape, bool time)
    {
        switch (shape)
        {
            case "bare":
                return Leaf(time);
            case "ree":
            {
                // Runs of the five values, one row each but the last, which runs for two: [v0, v1, v2, v3, v4, v4].
                var leaf = Leaf(time);
                var runEnds = new Int32Array.Builder().AppendRange([1, 2, 3, 4, 6]).Build();
                return new RunEndEncodedArray(runEnds, leaf);
            }
            case "ext":
            {
                var leaf = Leaf(time);
                return new TagType(leaf.Data.DataType).CreateArray(leaf);
            }
            case "ext<ree>":
            {
                var ree = Column("ree", time);
                return new TagType(ree.Data.DataType).CreateArray(ree);
            }
            case "ext<struct>":
            {
                var leaf = Leaf(time);
                var structType = new StructType([new Field("t", leaf.Data.DataType, nullable: true)]);
                var storage = new StructArray(structType, leaf.Length, [leaf], ArrowBuffer.Empty, nullCount: 0);
                return new TagType(structType).CreateArray(storage);
            }
            default:
                throw new ArgumentOutOfRangeException(nameof(shape), shape, null);
        }
    }

    // The values, in milliseconds, the column holds row by row.
    private static long?[] ExpectedMillis(string shape, bool time)
    {
        long?[] values = time ? [.. TimeSeconds.Select(v => (long?)v)] : Seconds;
        var millis = values.Select(v => v * 1000).ToList();
        if (shape is "ree" or "ext<ree>")
            millis.Add(millis[^1]);
        return [.. millis];
    }

    private async Task<string> WriteAsync(Writer writer, RecordBatch batch)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var file = new LocalSequentialFile(path);
        switch (writer)
        {
            case Writer.RowGroup:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false);
                await w.WriteRowGroupAsync(batch);
                await w.CloseAsync();
                break;
            }
            case Writer.Batch:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false);
                await w.WriteBatchAsync(batch);
                await w.CloseAsync();
                break;
            }
            default:
            {
                await using var w = new BufferedParquetWriter(file, ownsFile: false);
                await w.AppendAsync(batch);
                await w.CloseAsync();
                break;
            }
        }

        return path;
    }

    private static async Task<(Apache.Arrow.Schema Schema, IArrowArray Column)> ReadAsync(string path)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var schema = await reader.GetArrowSchemaAsync();
        var arrays = new List<IArrowArray>();
        await foreach (var batch in reader.ReadAllAsync())
            arrays.Add(batch.Column(0));
        return (schema, Assert.Single(arrays));
    }

    private static long? Millis(IArrowArray leaf, int row) => leaf switch
    {
        _ when leaf.IsNull(row) => null,
        TimestampArray ts => ts.GetValue(row),
        Time32Array t32 => t32.GetValue(row),
        _ => throw new InvalidOperationException(leaf.GetType().Name),
    };

    [Theory]
    [MemberData(nameof(Matrix))]
    public async Task ASecondPrecisionLeaf_InAnyContainer_IsRescaledToMilliseconds(string shape, bool time, Writer writer)
    {
        var column = Column(shape, time);
        var batch = new RecordBatch(
            new Apache.Arrow.Schema([new Field("c", column.Data.DataType, nullable: true)], null), [column], column.Length);

        string path = await WriteAsync(writer, batch);
        var (schema, read) = await ReadAsync(path);

        // An unannotated extension and a run-end encoded column both read back as what they were written as: the
        // rescaled storage, and the expanded values. The zone comes back from ARROW:schema.
        IArrowType expectedLeaf = time
            ? new Time32Type(Apache.Arrow.Types.TimeUnit.Millisecond)
            : new TimestampType(Apache.Arrow.Types.TimeUnit.Millisecond, Zone);
        IArrowType expected = shape == "ext<struct>"
            ? new StructType([new Field("t", expectedLeaf, nullable: true)])
            : expectedLeaf;
        Assert.True(EngineeredWood.Arrow.ArrowTypeEquality.SameType(expected, read.Data.DataType),
            $"read back {read.Data.DataType}, expected {expected}");
        Assert.True(EngineeredWood.Arrow.ArrowTypeEquality.SameType(expected, schema.FieldsList[0].DataType),
            $"schema says {schema.FieldsList[0].DataType}, expected {expected}");

        var leaf = read is StructArray structArray ? structArray.Fields[0] : read;
        var actual = Enumerable.Range(0, leaf.Length).Select(i => Millis(leaf, i)).ToArray();
        Assert.Equal(ExpectedMillis(shape, time), actual);
    }

    // A declared schema reaches the footer without passing any batch when no row group is written, and had the same gap.
    [Theory]
    [InlineData("ree", false, DeclaringWriterKind.File)]
    [InlineData("ext", false, DeclaringWriterKind.File)]
    [InlineData("ext<struct>", true, DeclaringWriterKind.File)]
    [InlineData("ree", false, DeclaringWriterKind.Buffered)]
    [InlineData("ext", false, DeclaringWriterKind.Buffered)]
    [InlineData("ext<struct>", true, DeclaringWriterKind.Buffered)]
    public async Task AZeroRowFile_DeclaringOne_IsWritten(string shape, bool time, DeclaringWriterKind kind)
    {
        var column = Column(shape, time);
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using (var file = new LocalSequentialFile(path))
        {
            await using var w = new DeclaringWriter(kind, file);
            w.DeclareSchema(new Apache.Arrow.Schema([new Field("c", column.Data.DataType, nullable: true)], null));
            await w.CloseAsync();
        }

        await using var input = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(input, ownsFile: false);
        var schema = await reader.GetArrowSchemaAsync();
        var leafType = schema.FieldsList[0].DataType is StructType st ? st.Fields[0].DataType : schema.FieldsList[0].DataType;
        var unit = leafType switch { TimestampType ts => ts.Unit, Time32Type t32 => t32.Unit, _ => throw new InvalidOperationException(leafType.Name) };
        Assert.Equal(Apache.Arrow.Types.TimeUnit.Millisecond, unit);
    }

    // The annotated extensions keep their Parquet annotation only over their own storage, so one rescaled is refused,
    // saying why, rather than written without it.
    [Theory]
    [InlineData(Writer.RowGroup)]
    [InlineData(Writer.Batch)]
    [InlineData(Writer.Buffered)]
    public async Task AnAnnotatedExtension_OverSeconds_IsRefusedSayingWhy(Writer writer)
    {
        var leaf = Leaf(time: false);
        var column = new TagType(leaf.Data.DataType, "arrow.uuid").CreateArray(leaf);
        var batch = new RecordBatch(
            new Apache.Arrow.Schema([new Field("c", column.Data.DataType, nullable: true)], null), [column], column.Length);

        var error = await Assert.ThrowsAsync<NotSupportedException>(() => WriteAsync(writer, batch));
        Assert.Contains("annotation", error.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("was not rescaled", error.Message, StringComparison.Ordinal);
    }

    // The zone is restored from ARROW:schema through an extension and a run-end encoding at any unit, not only one the
    // writer rescaled: the declared type is matched as the storage and values the file holds.
    [Theory]
    [InlineData(Writer.RowGroup)]
    [InlineData(Writer.Batch)]
    [InlineData(Writer.Buffered)]
    public async Task AZone_UnderAnExtensionOfARunEndEncoding_IsRestored(Writer writer)
    {
        var type = new TimestampType(Apache.Arrow.Types.TimeUnit.Millisecond, Zone);
        var values = new TimestampArray(new ArrayData(type, 2, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer.Builder<long>().Append(1_700_000_000_000).Append(0).Build()]));
        var ree = new RunEndEncodedArray(new Int32Array.Builder().Append(2).Append(3).Build(), values);
        foreach (var column in new IArrowArray[] { ree, new TagType(ree.Data.DataType).CreateArray(ree) })
        {
            var batch = new RecordBatch(
                new Apache.Arrow.Schema([new Field("c", column.Data.DataType, nullable: true)], null), [column], column.Length);
            var (schema, read) = await ReadAsync(await WriteAsync(writer, batch));
            Assert.Equal(Zone, ((TimestampType)read.Data.DataType).Timezone);
            Assert.Equal(Zone, ((TimestampType)schema.FieldsList[0].DataType).Timezone);
        }
    }
}
