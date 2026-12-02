// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using EngineeredWood.Compression;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;
using Ex = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// A top-level extension column is written as its storage by every writer. ParquetFileWriter's flat path used to hand
/// the column writer the extension array still wrapped, so every step keyed on the Arrow type of the values (narrow-int
/// widening, decimal narrowing, the statistics order) missed it, and every encoder that casts to a concrete array class
/// threw. BufferedParquetWriter and the nested path already unwrapped. Sibling-divergence audit finding #4.
/// </summary>
public class FlatExtensionColumnTests : IDisposable
{
    private readonly string _tempDir;

    public FlatExtensionColumnTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-flat-ext-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    public enum Writer { RowGroup, Batch, Buffered }

    public enum Options { Default, V1NoDictionary, PlainByteArray }

    private sealed class TagType(IArrowType storage, string name = "ew.test.tag") : ExtensionType(storage)
    {
        public override string Name => name;

        public override string ExtensionMetadata => "";

        public override ExtensionArray CreateArray(IArrowArray storageArray) => new TagArray(this, storageArray);
    }

    private sealed class TagArray(ExtensionType type, IArrowArray storage) : ExtensionArray(type, storage);

    private static readonly string[] StorageNames =
    [
        "int8", "uint16", "decimal128(9,2)", "decimal128(12,2)", "decimal128(30,2)", "uint64", "bool", "string",
        "timestamp[ms]", "date32", "fsb(4)",
        // No converted type: annotated only by the storage's logical type.
        "timestamp[ns]",
#if NET6_0_OR_GREATER
        "float16",
#endif
    ];

    public static TheoryData<string, Writer, Options> Matrix()
    {
        var data = new TheoryData<string, Writer, Options>();
        foreach (var storage in StorageNames)
            foreach (var writer in (Writer[])Enum.GetValues(typeof(Writer)))
                foreach (var options in (Options[])Enum.GetValues(typeof(Options)))
                    data.Add(storage, writer, options);
        return data;
    }

    public static TheoryData<Writer, Options> WritersAndOptions()
    {
        var data = new TheoryData<Writer, Options>();
        foreach (var writer in (Writer[])Enum.GetValues(typeof(Writer)))
            foreach (var options in (Options[])Enum.GetValues(typeof(Options)))
                data.Add(writer, options);
        return data;
    }

    private static IArrowArray Storage(string name)
    {
        switch (name)
        {
            case "int8":
                return new Int8Array.Builder().Append(-128).Append(0).AppendNull().Append(5).Append(127).Build();
            case "uint16":
                return new UInt16Array.Builder().Append(1).Append(ushort.MaxValue).AppendNull().Append(0).Append(40000).Build();
            case "decimal128(9,2)":
            case "decimal128(12,2)":
            case "decimal128(30,2)":
            {
                int precision = name switch { "decimal128(9,2)" => 9, "decimal128(12,2)" => 12, _ => 30 };
                decimal big = precision switch { 9 => 9999999.99m, 12 => 9999999999.99m, _ => 1234567890123456789012345.67m };
                return new Decimal128Array.Builder(new Decimal128Type(precision, 2))
                    .Append(-big).Append(0.01m).AppendNull().Append(big).Append(-1.5m).Build();
            }
            case "uint64":
                return new UInt64Array.Builder().Append(1).AppendNull().Append(ulong.MaxValue - 1).Append(7).Build();
            case "bool":
                return new BooleanArray.Builder().Append(true).AppendNull().Append(false).Append(true).Build();
            case "string":
                return new StringArray.Builder().Append("").Append("abc").Append("").AppendNull().Append("").Build();
            case "timestamp[ms]":
                return new TimestampArray.Builder(new TimestampType(Apache.Arrow.Types.TimeUnit.Millisecond, "UTC"))
                    .Append(new DateTimeOffset(1969, 12, 31, 23, 59, 59, TimeSpan.Zero))
                    .AppendNull()
                    .Append(new DateTimeOffset(2026, 12, 1, 12, 0, 0, 123, TimeSpan.Zero))
                    .Build();
            case "timestamp[ns]":
                return new TimestampArray.Builder(new TimestampType(Apache.Arrow.Types.TimeUnit.Nanosecond, "UTC"))
                    .Append(new DateTimeOffset(1969, 12, 31, 23, 59, 59, TimeSpan.Zero))
                    .AppendNull()
                    .Append(new DateTimeOffset(2026, 12, 1, 12, 0, 0, 123, TimeSpan.Zero))
                    .Build();
#if NET6_0_OR_GREATER
            case "float16":
                return new HalfFloatArray.Builder().Append((Half)(-2.5f)).AppendNull().Append((Half)0.5f).Append((Half)1000f).Build();
#endif
            case "date32":
                return new Date32Array.Builder()
                    .Append(new DateTime(1900, 1, 1)).AppendNull().Append(new DateTime(2026, 12, 1)).Build();
            case "fsb(4)":
                return FixedSizeBinary(4, [[1, 2, 3, 4], null, [0xFF, 0, 0x80, 7], [0, 0, 0, 0]]);
            default:
                throw new ArgumentOutOfRangeException(nameof(name), name, null);
        }
    }

    private static FixedSizeBinaryArray FixedSizeBinary(int width, byte[]?[] values)
    {
        var bytes = new byte[values.Length * width];
        var validity = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int i = 0; i < values.Length; i++)
        {
            validity.Append(values[i] is not null);
            if (values[i] is { } v)
                v.CopyTo(bytes, i * width);
            else
                nulls++;
        }

        return new FixedSizeBinaryArray(new ArrayData(
            new FixedSizeBinaryType(width), values.Length, nulls, 0,
            [validity.Build(), new ArrowBuffer(bytes)]));
    }

    private static ParquetWriteOptions WriteOptions(Options options, HashSet<string>? bloom = null) => options switch
    {
        Options.Default => new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed, BloomFilterColumns = bloom },
        Options.V1NoDictionary => new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            DataPageVersion = DataPageVersion.V1,
            DictionaryEnabled = false,
            BloomFilterColumns = bloom,
        },
        Options.PlainByteArray => new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            ByteArrayEncoding = ByteArrayEncoding.Plain,
            DictionaryEnabled = false,
            BloomFilterColumns = bloom,
        },
        _ => throw new ArgumentOutOfRangeException(nameof(options)),
    };

    private static RecordBatch Batch(IArrowArray column, IArrowType type) => new(
        new Apache.Arrow.Schema.Builder().Field(new Field("c", type, nullable: true)).Build(), [column], column.Length);

    private static RecordBatch Tagged(IArrowArray storage) =>
        Tagged(storage, new TagType(storage.Data.DataType));

    private static RecordBatch Tagged(IArrowArray storage, ExtensionType type) =>
        Batch(type.CreateArray(storage), type);

    private async Task<string> WriteAsync(Writer writer, ParquetWriteOptions options, RecordBatch batch)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var file = new LocalSequentialFile(path);
        switch (writer)
        {
            case Writer.RowGroup:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false, options);
                await w.WriteRowGroupAsync(batch);
                await w.CloseAsync();
                break;
            }
            case Writer.Batch:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false, options);
                await w.WriteBatchAsync(batch);
                await w.CloseAsync();
                break;
            }
            default:
            {
                await using var w = new BufferedParquetWriter(file, ownsFile: false, options);
                await w.AppendAsync(batch);
                await w.CloseAsync();
                break;
            }
        }

        return path;
    }

    // The reader hands a decimal back at the width its physical type implies, so decimals compare by value.
    private static List<string> Render(IArrowArray array) =>
        [.. Enumerable.Range(0, array.Length).Select(i => array switch
        {
            _ when array.IsNull(i) => "null",
            Decimal32Array d => d.GetValue(i)!.Value.ToString("G29", System.Globalization.CultureInfo.InvariantCulture),
            Decimal64Array d => d.GetValue(i)!.Value.ToString("G29", System.Globalization.CultureInfo.InvariantCulture),
            Decimal128Array d => d.GetValue(i)!.Value.ToString("G29", System.Globalization.CultureInfo.InvariantCulture),
            _ => ArrowValues.Render(array, i),
        })];

    private static async Task<List<string>> ReadAsync(string path, ParquetReadOptions? options = null)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false, options);
        var rows = new List<string>();
        await foreach (var batch in reader.ReadAllAsync())
            rows.AddRange(Render(batch.Column(0)));
        return rows;
    }

    private static async Task<(SchemaElement Leaf, Statistics? Statistics)> FooterAsync(string path)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var leaf = metadata.Schema.Last();
        return (leaf, Assert.Single(metadata.RowGroups).Columns[0].MetaData!.Statistics);
    }

    [Theory]
    [MemberData(nameof(Matrix))]
    public async Task AnUnannotatedExtension_IsWrittenAsItsStorage(string storageName, Writer writer, Options options)
    {
        var storage = Storage(storageName);
        string bare = await WriteAsync(writer, WriteOptions(options), Batch(storage, storage.Data.DataType));
        string tagged = await WriteAsync(writer, WriteOptions(options), Tagged(storage));

        // The values: the extension's read back equal to the bare storage's, and to what was written.
        var expected = Render(storage);
        Assert.Equal(expected, await ReadAsync(bare));
        Assert.Equal(expected, await ReadAsync(tagged));

        // The footer: same physical layout, same statistics bytes.
        var (bareLeaf, bareStats) = await FooterAsync(bare);
        var (taggedLeaf, taggedStats) = await FooterAsync(tagged);
        Assert.Equal(bareLeaf.Type, taggedLeaf.Type);
        Assert.Equal(bareLeaf.TypeLength, taggedLeaf.TypeLength);
        Assert.Equal(bareLeaf.ConvertedType, taggedLeaf.ConvertedType);
        Assert.Equal(bareLeaf.LogicalType, taggedLeaf.LogicalType);
        Assert.NotNull(bareStats);
        Assert.NotNull(taggedStats);
        Assert.Equal(bareStats!.NullCount, taggedStats!.NullCount);
        Assert.Equal(bareStats.MinValue, taggedStats.MinValue);
        Assert.Equal(bareStats.MaxValue, taggedStats.MaxValue);
        Assert.Equal(bareStats.Min, taggedStats.Min);
        Assert.Equal(bareStats.Max, taggedStats.Max);
    }

    // [1, 2^64-2] written with signed statistics reads as min 2^64-2, max 1, and c > 5 pruned the row group. Written
    // unsigned but annotated only UINT_64, a reader going by the logical type decoded them as signed: [2^64-4, 2^64-2]
    // read as [-4, -2], and c > 5 pruned that one (the straddling pair read as an inverted range, which nothing trusts).
    [Theory]
    [MemberData(nameof(WritersAndOptions))]
    public async Task AnUInt64Extension_KeepsTheMatchingRow(Writer writer, Options options)
    {
        foreach (ulong[] values in new[] { new ulong[] { 1, ulong.MaxValue - 1 }, new ulong[] { ulong.MaxValue - 3, ulong.MaxValue - 1 } })
        {
            var storage = new UInt64Array.Builder().AppendRange(values).Build();
            string path = await WriteAsync(writer, WriteOptions(options), Tagged(storage));

            var rows = await ReadAsync(path, new ParquetReadOptions { Filter = Ex.GreaterThan("c", 5UL) });

            Assert.Contains(ArrowValues.Render(storage, 1), rows);
        }
    }

    // The fallback arm of the Bloom filter encoder skipped empty values, so a filter for '' ruled out the row group.
    [Theory]
    [MemberData(nameof(WritersAndOptions))]
    public async Task AStringExtension_WithABloomFilter_KeepsTheEmptyString(Writer writer, Options options)
    {
        var storage = Storage("string");
        string path = await WriteAsync(writer, WriteOptions(options, ["c"]), Tagged(storage));

        var rows = await ReadAsync(path, new ParquetReadOptions
        {
            Filter = Ex.Equal("c", ""),
            FilterUseBloomFilters = true,
        });

        Assert.Equal(3, rows.Count(r => r == ArrowValues.Render(storage, 0)));
    }

    // An annotated extension keeps its annotation: the schema element comes from the field, only the values from the
    // storage.
    [Theory]
    [MemberData(nameof(WritersAndOptions))]
    public async Task AUuidColumn_KeepsItsAnnotation_AndWritesItsStorage(Writer writer, Options options)
    {
        var guids = new GuidArray.Builder()
            .Append(new Guid("00112233-4455-6677-8899-aabbccddeeff"))
            .AppendNull()
            .Append(Guid.Empty)
            .Append(new Guid("ffffffff-0000-0000-0000-000000000001"))
            .Build(allocator: null);
        var storage = guids.Storage;

        string uuid = await WriteAsync(writer, WriteOptions(options), Batch(guids, guids.Data.DataType));
        string bare = await WriteAsync(writer, WriteOptions(options), Batch(storage, storage.Data.DataType));

        var (leaf, stats) = await FooterAsync(uuid);
        Assert.IsType<LogicalType.UuidType>(leaf.LogicalType);
        Assert.Equal(PhysicalType.FixedLenByteArray, leaf.Type);
        Assert.Equal(16, leaf.TypeLength);

        Assert.Equal(Render(storage), await ReadAsync(uuid));
        var (_, bareStats) = await FooterAsync(bare);
        Assert.Equal(bareStats!.MinValue, stats!.MinValue);
        Assert.Equal(bareStats.MaxValue, stats.MaxValue);
    }

    [Theory]
    [MemberData(nameof(WritersAndOptions))]
    public async Task AVariantColumn_KeepsItsAnnotation(Writer writer, Options options)
    {
        byte[] meta = [0x01, 0x00, 0x00];
        var variants = new VariantArray.Builder()
            .Append(meta, [0x0C]) // true
            .Append(meta, [0x00]) // variant null
            .Build(allocator: null);

        string path = await WriteAsync(writer, WriteOptions(options), Batch(variants, variants.Data.DataType));

        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.IsType<LogicalType.VariantType>(metadata.Schema.First(s => s.Name == "c").LogicalType);
        Assert.Equal(Render(variants.Storage), await ReadAsync(path));
    }
}
