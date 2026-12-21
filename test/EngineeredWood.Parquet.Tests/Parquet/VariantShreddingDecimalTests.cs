// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Data.SqlTypes;
using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;
using Apache.Arrow.Scalars.Variant;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// A shredded decimal's <c>typed_value</c> type: its precision and scale are fixed for the file, from the rows the
/// layout is decided from, as Iceberg Java's <c>VariantShreddingAnalyzer</c> fixes them (#1252). Precision is the
/// most integer digits plus the largest scale seen, scale the largest scale. A value is shredded only if it has the
/// column's decimal width, its scale is at most the column's and its integer digits fit; it is then scaled up to the
/// column's scale. Any other value is kept whole in the residual <c>value</c>.
/// </summary>
public class VariantShreddingDecimalTests : IDisposable
{
    private readonly string _tempDir;

    public VariantShreddingDecimalTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-shreddec-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
        GC.SuppressFinalize(this);
    }

    private static VariantValue D4(decimal value) => VariantValue.FromDecimal4(value);

    private static VariantValue D8(decimal value) => VariantValue.FromDecimal8(value);

    private static VariantValue D16(string value) => VariantValue.FromDecimal16(SqlDecimal.Parse(value));

    private static VariantValue Obj(params (string Key, VariantValue Value)[] fields) =>
        VariantValue.FromObject(fields.ToDictionary(f => f.Key, f => f.Value));

    private static RecordBatch Batch(params VariantValue[] values)
    {
        var builder = new VariantArray.Builder();
        foreach (var v in values)
            builder.Append(v);
        var array = builder.Build(allocator: null);
        var schema = new Apache.Arrow.Schema([new Field("v", array.Data.DataType, nullable: true)], metadata: null);
        return new RecordBatch(schema, [array], values.Length);
    }

    private static ParquetWriteOptions Declared(ShredSchema schema) => ParquetWriteOptions.Default with
    {
        VariantShredSchemas = new Dictionary<string, ShredSchema> { ["v"] = schema },
    };

    private async Task<string> WriteAsync(ParquetWriteOptions options, params RecordBatch[] batches)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N")[..8] + ".parquet");
        await using var file = new LocalSequentialFile(path);
        await using var writer = new ParquetFileWriter(file, ownsFile: false, options);
        foreach (var batch in batches)
            await writer.WriteRowGroupAsync(batch);
        await writer.CloseAsync();
        return path;
    }

    private static async Task<(FileMetaData Meta, List<VariantValue> Values)> ReadAsync(string path)
    {
        var registry = new ExtensionTypeRegistry();
        registry.Register(VariantExtensionDefinition.Instance);
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false,
            new ParquetReadOptions { ExtensionRegistry = registry });

        var meta = await reader.ReadMetadataAsync();
        var values = new List<VariantValue>();
        for (int g = 0; g < meta.RowGroups.Count; g++)
        {
            var variant = Assert.IsType<VariantArray>((await reader.ReadRowGroupAsync(g)).Column(0));
            for (int i = 0; i < variant.Length; i++)
                values.Add(variant.IsNull(i) ? VariantValue.Null : variant.GetLogicalVariantValue(i));
        }
        return (meta, values);
    }

    /// <summary>The <c>typed_value</c> leaf at <paramref name="path"/> (names below the variant column).</summary>
    private static SchemaElement Leaf(FileMetaData meta, params string[] path)
    {
        var column = meta.RowGroups[0].Columns
            .Single(c => c.MetaData!.PathInSchema!.Skip(1).SequenceEqual(path)).MetaData!;
        // Schema elements are depth-first; the leaf is the one whose name ends the path, after the variant group.
        int index = 0;
        var elements = meta.Schema;
        foreach (string name in column.PathInSchema!)
            index = FindChild(elements, index, name);
        return elements[index];
    }

    private static int FindChild(IReadOnlyList<SchemaElement> elements, int parent, string name)
    {
        int child = parent + 1;
        for (int c = 0; c < (elements[parent].NumChildren ?? 0); c++)
        {
            if (elements[child].Name == name)
                return child;
            child = Skip(elements, child);
        }
        throw new InvalidOperationException($"No child {name} under {elements[parent].Name}.");
    }

    private static int Skip(IReadOnlyList<SchemaElement> elements, int index)
    {
        int next = index + 1;
        for (int c = 0; c < (elements[index].NumChildren ?? 0); c++)
            next = Skip(elements, next);
        return next;
    }

    private static long TypedNulls(FileMetaData meta, int rowGroup, params string[] path) =>
        meta.RowGroups[rowGroup].Columns
            .Single(c => c.MetaData!.PathInSchema!.Skip(1).SequenceEqual(path)).MetaData!.Statistics!.NullCount!.Value;

    /// <summary>
    /// The same decimal width and number. Not the scale: Arrow 23 reads a shredded INT32 or INT64 decimal back without
    /// its trailing zeros (12.50 as 12.5), so a value scaled up into the column cannot be told from the read. The stored
    /// unscaled values are checked through the column's statistics instead (<see cref="AssertTypedRange"/>).
    /// </summary>
    private static void AssertDecimal(VariantValue expected, VariantValue actual)
    {
        Assert.Equal(expected.PrimitiveType, actual.PrimitiveType);
        Assert.True((expected.AsSqlDecimal() == actual.AsSqlDecimal()).IsTrue, $"expected {expected.AsSqlDecimal()}, read {actual.AsSqlDecimal()}");
    }

    /// <summary>A residual decimal keeps its own scale: compared exactly.</summary>
    private static void AssertExactly(VariantValue expected, VariantValue actual)
    {
        Assert.Equal(expected.PrimitiveType, actual.PrimitiveType);
        Assert.Equal(expected.AsSqlDecimal().ToString(), actual.AsSqlDecimal().ToString());
    }

    /// <summary>The unscaled minimum and maximum an INT32 <c>typed_value</c> recorded in row group <paramref name="rowGroup"/>.</summary>
    private static void AssertTypedRange(FileMetaData meta, int rowGroup, int min, int max, params string[] path)
    {
        var stats = meta.RowGroups[rowGroup].Columns
            .Single(c => c.MetaData!.PathInSchema!.Skip(1).SequenceEqual(path)).MetaData!.Statistics!;
        Assert.Equal(min, BitConverter.ToInt32(stats.MinValue!, 0));
        Assert.Equal(max, BitConverter.ToInt32(stats.MaxValue!, 0));
    }

    private static void AssertDecimalType(SchemaElement leaf, PhysicalType physical, int precision, int scale)
    {
        Assert.Equal(physical, leaf.Type);
        Assert.Equal(new LogicalType.DecimalType(scale, precision), leaf.LogicalType);
    }

    [Fact]
    public async Task ATypedDecimal_TakesTheTightestPrecision_AndTheLargestScale()
    {
        string path = await WriteAsync(Declared(ShredSchema.Primitive(ShredType.Decimal4)), Batch(D4(1.25m), D4(12.5m)));

        var (meta, values) = await ReadAsync(path);
        AssertDecimalType(Leaf(meta, "typed_value"), PhysicalType.Int32, precision: 4, scale: 2);
        AssertDecimal(D4(1.25m), values[0]);
        // Scaled up to the column's scale, as Java's DecimalPrimitiveWriter writes it: 12.5 is stored as 1250.
        AssertDecimal(D4(12.50m), values[1]);
        AssertTypedRange(meta, 0, 125, 1250, "typed_value");
    }

    /// <summary>
    /// The layout is the first batch's, so a later batch with a larger scale used to shred into a decimal type the file
    /// did not declare, and the write was refused. Now the values that do not fit the file's type stay whole in the
    /// residual: a larger scale, or more integer digits.
    /// </summary>
    [Fact]
    public async Task ALaterBatch_KeepsTheFilesDecimalType_AndValuesThatDoNotFitStayInTheResidual()
    {
        string path = await WriteAsync(Declared(ShredSchema.Primitive(ShredType.Decimal4)),
            Batch(D4(1.5m), D4(2.5m)),
            Batch(D4(1.25m), D4(123.4m), D4(3m)));

        var (meta, values) = await ReadAsync(path);
        Assert.Equal(2, meta.RowGroups.Count);
        AssertDecimalType(Leaf(meta, "typed_value"), PhysicalType.Int32, precision: 2, scale: 1);
        Assert.Equal(0, TypedNulls(meta, 0, "typed_value"));
        Assert.Equal(2, TypedNulls(meta, 1, "typed_value"));
        AssertDecimal(D4(1.5m), values[0]);
        AssertDecimal(D4(2.5m), values[1]);
        AssertExactly(D4(1.25m), values[2]);
        AssertExactly(D4(123.4m), values[3]);
        AssertDecimal(D4(3.0m), values[4]);
        AssertTypedRange(meta, 1, 30, 30, "typed_value");
    }

    /// <summary>Arrow 23's builder cannot build a 16-byte decimal column (apache/arrow-dotnet#498); EW builds it.</summary>
    [Fact]
    public async Task ASixteenByteDecimal_IsShredded()
    {
        string path = await WriteAsync(Declared(ShredSchema.Primitive(ShredType.Decimal16)),
            Batch(D16("12345678901234567890.5"), D16("-1.25")));

        var (meta, values) = await ReadAsync(path);
        AssertDecimalType(Leaf(meta, "typed_value"), PhysicalType.FixedLenByteArray, precision: 22, scale: 2);
        Assert.Equal(0, TypedNulls(meta, 0, "typed_value"));
        AssertDecimal(D16("12345678901234567890.50"), values[0]);
        AssertDecimal(D16("-1.25"), values[1]);
    }

    /// <summary>
    /// A value of another decimal width is not shredded, as Java shreds only an exact physical type: a column whose
    /// width the layout names keeps that width's Parquet type however small the values are.
    /// </summary>
    [Fact]
    public async Task AnEightByteColumn_StaysInt64_AndAFourByteValueStaysInTheResidual()
    {
        string path = await WriteAsync(Declared(ShredSchema.Primitive(ShredType.Decimal8)), Batch(D8(1.5m), D4(2.5m)));

        var (meta, values) = await ReadAsync(path);
        AssertDecimalType(Leaf(meta, "typed_value"), PhysicalType.Int64, precision: 10, scale: 1);
        Assert.Equal(1, TypedNulls(meta, 0, "typed_value"));
        AssertDecimal(D8(1.5m), values[0]);
        AssertExactly(D4(2.5m), values[1]);
    }

    [Fact]
    public async Task DecimalsInObjectsAndArrays_EachTakeTheirOwnType()
    {
        var schema = ShredSchema.ForObject(new Dictionary<string, ShredSchema>
        {
            ["p"] = ShredSchema.Primitive(ShredType.Decimal4),
            ["q"] = ShredSchema.ForArray(ShredSchema.Primitive(ShredType.Decimal4)),
        });
        var rows = new[]
        {
            Obj(("p", D4(1.5m)), ("q", VariantValue.FromArray(D4(2.25m), D4(3.5m)))),
            Obj(("p", VariantValue.FromString("n/a")), ("q", VariantValue.FromArray(D4(10.125m)))),
            Obj(("q", VariantValue.FromArray())),
        };

        string path = await WriteAsync(Declared(schema), Batch(rows));

        var (meta, values) = await ReadAsync(path);
        AssertDecimalType(Leaf(meta, "typed_value", "p", "typed_value"), PhysicalType.Int32, precision: 2, scale: 1);
        AssertDecimalType(Leaf(meta, "typed_value", "q", "typed_value", "list", "element", "typed_value"),
            PhysicalType.Int32, precision: 5, scale: 3);

        var first = values[0].AsObject();
        AssertDecimal(D4(1.5m), first["p"]);
        AssertDecimal(D4(2.250m), first["q"].AsArray()[0]);
        AssertDecimal(D4(3.500m), first["q"].AsArray()[1]);
        var second = values[1].AsObject();
        Assert.Equal("n/a", second["p"].AsString());
        AssertDecimal(D4(10.125m), second["q"].AsArray()[0]);
        AssertTypedRange(meta, 0, 2250, 10125, "typed_value", "q", "typed_value", "list", "element", "typed_value");
        var third = values[2].AsObject();
        Assert.False(third.ContainsKey("p"));
        Assert.Empty(third["q"].AsArray());
    }

    /// <summary>
    /// One decimal node handed to two fields, and to an array's element inside a shared subtree: each path still takes
    /// its own type (#1254 review). Keyed by node, <c>q</c>'s decimal(2, 1) overwrote <c>p</c>'s decimal(4, 2).
    /// </summary>
    [Fact]
    public async Task ADecimalNodeSharedByTwoPaths_TakesEachPathsOwnType()
    {
        var dec = ShredSchema.Primitive(ShredType.Decimal4);
        var inner = ShredSchema.ForObject(new Dictionary<string, ShredSchema> { ["d"] = dec });
        var schema = ShredSchema.ForObject(new Dictionary<string, ShredSchema>
        {
            ["p"] = dec,
            ["q"] = dec,
            ["r"] = inner,
            ["s"] = ShredSchema.ForArray(inner),
        });
        var rows = new[]
        {
            Obj(("p", D4(12.34m)), ("q", D4(1.5m)), ("r", Obj(("d", D4(123.4m)))),
                ("s", VariantValue.FromArray(Obj(("d", D4(0.001m)))))),
        };

        string path = await WriteAsync(Declared(schema), Batch(rows));

        var (meta, values) = await ReadAsync(path);
        AssertDecimalType(Leaf(meta, "typed_value", "p", "typed_value"), PhysicalType.Int32, precision: 4, scale: 2);
        AssertDecimalType(Leaf(meta, "typed_value", "q", "typed_value"), PhysicalType.Int32, precision: 2, scale: 1);
        AssertDecimalType(Leaf(meta, "typed_value", "r", "typed_value", "d", "typed_value"), PhysicalType.Int32, precision: 4, scale: 1);
        AssertDecimalType(Leaf(meta, "typed_value", "s", "typed_value", "list", "element", "typed_value", "d", "typed_value"),
            PhysicalType.Int32, precision: 3, scale: 3);
        AssertTypedRange(meta, 0, 1234, 1234, "typed_value", "p", "typed_value");
        var row = values[0].AsObject();
        AssertDecimal(D4(12.34m), row["p"]);
        AssertDecimal(D4(1.5m), row["q"]);
        AssertDecimal(D4(123.4m), row["r"].AsObject()["d"]);
        AssertDecimal(D4(0.001m), row["s"].AsArray()[0].AsObject()["d"]);
    }

    /// <summary>A shredded decimal with no sample value takes its width's largest precision and scale 0.</summary>
    [Fact]
    public async Task ADecimalColumnWithNoSampledValue_TakesItsWidthsLargestPrecision()
    {
        string path = await WriteAsync(Declared(ShredSchema.Primitive(ShredType.Decimal4)),
            Batch(VariantValue.FromString("x")), Batch(D4(7m), D4(7.5m)));

        var (meta, values) = await ReadAsync(path);
        AssertDecimalType(Leaf(meta, "typed_value"), PhysicalType.Int32, precision: 9, scale: 0);
        Assert.Equal("x", values[0].AsString());
        AssertDecimal(D4(7m), values[1]);
        AssertDecimal(D4(7.5m), values[2]);
    }
}
