// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;
using Apache.Arrow.Operations.VariantJson;
using Apache.Arrow.Scalars.Variant;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Data.Writing;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Values;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;
using A = Apache.Arrow.Types;
using Ex = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Writing;

/// <summary>
/// Writing variant columns (#1252): the Parquet layout Iceberg Java writes, and shredding as Java's
/// <c>VariantShreddingAnalyzer</c> shreds under <c>write.parquet.shred-variants</c>. Spark's own files are the oracle in
/// <c>SparkWriterMetricsCorpusTests.RewrittenFilesCarrySparksMetrics</c>; these pin the rules its two tables do not
/// reach.
/// </summary>
public sealed class IcebergVariantWriteTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "ew-icevariant-" + Guid.NewGuid().ToString("N").Substring(0, 8));
    private readonly StorageResolver _resolver;
    private readonly string _location;

    public IcebergVariantWriteTests()
    {
        Directory.CreateDirectory(_root);
        _resolver = TestResolvers.For(new LocalTableFileSystem(_root));
        _location = StorageLocation.Parse(_root).Combine("t").ToString();
    }

    public void Dispose()
    {
        if (Directory.Exists(_root))
            Directory.Delete(_root, recursive: true);
    }

    private static readonly Schema VariantSchema = new(0,
    [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(2, "v", IcebergType.Variant, false),
    ]);

    private TableMetadata Table(Schema? schema = null, Dictionary<string, string>? properties = null) =>
        TableMetadata.Create(schema ?? VariantSchema, null, null, _location, properties, formatVersion: 3);

    private static Dictionary<string, string> Shredding(int? bufferSize = null)
    {
        var properties = new Dictionary<string, string> { ["write.parquet.shred-variants"] = "true" };
        if (bufferSize is int size)
            properties["write.parquet.variant-inference-buffer-size"] = size.ToString(System.Globalization.CultureInfo.InvariantCulture);
        return properties;
    }

    private static VariantValue Json(string json)
    {
        var (metadata, value) = VariantJsonReader.Parse(json);
        return new VariantReader(metadata, value).ToVariantValue();
    }

    private static string Json(VariantValue value) => VariantJsonWriter.ToJson(value, indented: false);

    private static VariantArray Variants(params string?[] json)
    {
        var builder = new VariantArray.Builder();
        foreach (string? j in json)
        {
            if (j is null)
                builder.AppendNull();
            else
                builder.Append(Json(j));
        }
        return builder.Build(allocator: null);
    }

    private static RecordBatch Batch(VariantArray variants)
    {
        var ids = new Int64Array.Builder().AppendRange(Enumerable.Range(0, variants.Length).Select(i => (long)i)).Build();
        var schema = new Apache.Arrow.Schema(
            [new Field("id", A.Int64Type.Default, false), new Field("v", variants.Data.DataType, true)], null);
        return new RecordBatch(schema, [ids, variants], variants.Length);
    }

    private async Task<IReadOnlyList<DataFile>> WriteAsync(TableMetadata table, params RecordBatch[] batches)
    {
        await using var writer = new IcebergDataFileWriter(table, _resolver);
        foreach (var batch in batches)
            await writer.WriteAsync(batch);
        return await writer.CompleteAsync();
    }

    private async Task<FileMetaData> FooterAsync(DataFile file)
    {
        var fs = new LocationFileSystem(_resolver);
        using var reader = new ParquetFileReader(await fs.OpenReadAsync(file.FilePath), ownsFile: true);
        return await reader.ReadMetadataAsync();
    }

    /// <summary>The file's variant values as JSON, read as the table reader reads them (reassembled).</summary>
    private async Task<List<string?>> ReadAsync(DataFile file)
    {
        var registry = new ExtensionTypeRegistry();
        registry.Register(VariantExtensionDefinition.Instance);
        var fs = new LocationFileSystem(_resolver);
        using var reader = new ParquetFileReader(
            await fs.OpenReadAsync(file.FilePath), ownsFile: true, new ParquetReadOptions { ExtensionRegistry = registry });
        var values = new List<string?>();
        await foreach (var batch in reader.ReadAllAsync())
        {
            var variants = (VariantArray)batch.Column(batch.Schema.GetFieldIndex("v"));
            for (int i = 0; i < variants.Length; i++)
                values.Add(variants.IsNull(i) ? null : Json(variants.GetLogicalVariantValue(i)));
        }
        return values;
    }

    /// <summary>The elements of the variant column's group, one line each: repetition, type, name, annotation, id.</summary>
    private static List<string> Layout(FileMetaData footer)
    {
        var lines = new List<string>();
        int start = footer.Schema.ToList().FindIndex(e => e.LogicalType is LogicalType.VariantType);
        Add(start, 0);
        return lines;

        int Add(int index, int depth)
        {
            var e = footer.Schema[index];
            lines.Add($"{new string(' ', depth * 2)}{e.RepetitionType} {e.Type?.ToString() ?? "group"} {e.Name}" +
                $"{(e.LogicalType is { } l && l is not LogicalType.VariantType ? " " + l : "")}{(e.FieldId is int id ? " id=" + id : "")}");
            int next = index + 1;
            for (int c = 0; c < (e.NumChildren ?? 0); c++)
                next = Add(next, depth + 1);
            return next;
        }
    }

    private static ColumnMetaData Column(FileMetaData footer, string dotted) =>
        footer.RowGroups[0].Columns.Single(c => string.Join(".", c.MetaData!.PathInSchema!) == dotted).MetaData!;

    // ── Layout ──

    /// <summary>
    /// Java's <c>TypeToMessageType.variant</c>: a group annotated VARIANT with the column's field id, holding required
    /// binary <c>metadata</c> and <c>value</c> without ids. Unshredded unless the table asks.
    /// </summary>
    [Fact]
    public async Task AVariantColumn_IsWrittenAsJavaWritesIt()
    {
        var table = Table();
        var file = Assert.Single(await WriteAsync(table, Batch(Variants("{\"a\":1}", null, "null", "\"text\""))));

        var footer = await FooterAsync(file);
        Assert.Equal(
        [
            "Optional group v id=2",
            "  Required ByteArray metadata",
            "  Required ByteArray value",
        ], Layout(footer));
        Assert.Equal(4, file.ValueCounts![2]);
        Assert.Equal(1, file.NullValueCounts![2]);
        // No bounds: nothing is shredded, and Java records none for an unshredded variant.
        Assert.False(file.LowerBounds?.ContainsKey(2) ?? false);
        Assert.Equal(["{\"a\":1}", null, "null", "\"text\""], await ReadAsync(file));
    }

    /// <summary>A variant inside a struct is written in the same layout, unshredded even when the table shreds, as
    /// Java shreds only top-level variant columns.</summary>
    [Fact]
    public async Task ANestedVariant_IsWrittenUnshredded()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "s", new StructType([new NestedField(3, "w", IcebergType.Variant, false)]), false),
        ]);
        var table = Table(schema, Shredding());
        var w = Variants("{\"a\":1}", "{\"a\":2}");
        var structType = new A.StructType([new Field("w", w.Data.DataType, true)]);
        var s = new StructArray(structType, 2, [w], ArrowBuffer.Empty, 0);
        var ids = new Int64Array.Builder().AppendRange([1L, 2L]).Build();
        var batch = new RecordBatch(
            new Apache.Arrow.Schema([new Field("id", A.Int64Type.Default, false), new Field("s", structType, true)], null),
            [ids, s], 2);

        var file = Assert.Single(await WriteAsync(table, batch));

        var footer = await FooterAsync(file);
        Assert.Equal(
        [
            "Optional group w id=3",
            "  Required ByteArray metadata",
            "  Required ByteArray value",
        ], Layout(footer));
    }

    /// <summary>A shredded input is reassembled: the file's layout is the table's to decide, not the batch's.</summary>
    [Fact]
    public async Task AShreddedInput_IsWrittenAsTheTableAsks()
    {
        var shredded = VariantShredding.Shred(Variants("{\"a\":1}", "{\"a\":2}", null), ShredSchema.ForObject(
            new Dictionary<string, ShredSchema> { ["a"] = ShredSchema.Primitive(ShredType.Int8) }));
        Assert.True(shredded.IsShredded);
        var table = Table();

        var file = Assert.Single(await WriteAsync(table, Batch(shredded)));

        Assert.DoesNotContain(Layout(await FooterAsync(file)), l => l.Contains("typed_value"));
        Assert.Equal(["{\"a\":1}", "{\"a\":2}", null], await ReadAsync(file));
    }

    /// <summary>
    /// Shredded variants at offsets: a list's and a map's values, a struct's child and a top-level column, each a slice
    /// of a shredded array, in a batch itself sliced. Each is reassembled into the values its parent indexes (#1254
    /// review: a list's offsets index its child's logical values, which reassembly keeps).
    /// </summary>
    [Fact]
    public async Task ShreddedVariantsAtOffsets_InListsMapsAndStructs_AreWrittenAsTheyRead()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "v", IcebergType.Variant, false),
            new NestedField(3, "l", new ListType(4, IcebergType.Variant, false), false),
            new NestedField(5, "m", new MapType(6, IcebergType.String, 7, IcebergType.Variant, false), false),
            new NestedField(8, "s", new StructType([new NestedField(9, "w", IcebergType.Variant, false)]), false),
        ]);
        string X(int i) => $"{{\"a\":{i}}}";
        var all = VariantShredding.Shred(Variants(Enumerable.Range(0, 6).Select(X).ToArray()), ShredSchema.ForObject(
            new Dictionary<string, ShredSchema> { ["a"] = ShredSchema.Primitive(ShredType.Int8) }));
        Assert.True(all.IsShredded);
        IArrowArray Slice(int offset, int length) => ArrowArrayFactory.Slice(all, offset, length);
        var variantType = all.Data.DataType;

        // Three rows; values x1..x5 under offsets [0, 1, 3, 5].
        var offsets = new ArrowBuffer.Builder<int>().AppendRange([0, 1, 3, 5]).Build();
        var list = new ListArray(new A.ListType(new Field("element", variantType, true)), 3, offsets, Slice(1, 5),
            ArrowBuffer.Empty, 0);
        var keys = new StringArray.Builder().AppendRange(Enumerable.Range(0, 5).Select(i => "k" + i)).Build();
        var mapType = new A.MapType(new Field("key", A.StringType.Default, false), new Field("value", variantType, true));
        var entries = new StructArray(mapType.KeyValueType, 5, [keys, Slice(1, 5)], ArrowBuffer.Empty, 0);
        var map = new MapArray(mapType, 3, offsets, entries, ArrowBuffer.Empty, 0);
        var structType = new A.StructType([new Field("w", variantType, true)]);
        var st = new StructArray(structType, 3, [Slice(2, 3)], ArrowBuffer.Empty, 0);
        var ids = new Int64Array.Builder().AppendRange([0L, 1L, 2L]).Build();
        var batch = new RecordBatch(new Apache.Arrow.Schema(
        [
            new Field("id", A.Int64Type.Default, false), new Field("v", variantType, true),
            new Field("l", list.Data.DataType, true), new Field("m", mapType, true), new Field("s", structType, true),
        ], null), [ids, Slice(3, 3), list, map, st], 3).Slice(1, 2);

        var file = Assert.Single(await WriteAsync(Table(schema), batch));

        var registry = new ExtensionTypeRegistry();
        registry.Register(VariantExtensionDefinition.Instance);
        var fs = new LocationFileSystem(_resolver);
        using var reader = new ParquetFileReader(
            await fs.OpenReadAsync(file.FilePath), ownsFile: true, new ParquetReadOptions { ExtensionRegistry = registry });
        var read = new List<RecordBatch>();
        await foreach (var b in reader.ReadAllAsync())
            read.Add(b);
        var rb = Assert.Single(read);
        string J(IArrowArray values, int i) => Json(((VariantArray)values).GetLogicalVariantValue(i));
        var top = rb.Column(rb.Schema.GetFieldIndex("v"));
        var readList = (ListArray)rb.Column(rb.Schema.GetFieldIndex("l"));
        var readMap = (MapArray)rb.Column(rb.Schema.GetFieldIndex("m"));
        var readStruct = (StructArray)rb.Column(rb.Schema.GetFieldIndex("s"));
        var rows = Enumerable.Range(0, rb.Length).Select(r =>
        {
            var l = Enumerable.Range(readList.ValueOffsets[r], readList.ValueOffsets[r + 1] - readList.ValueOffsets[r])
                .Select(j => J(readList.Values, j));
            var m = Enumerable.Range(readMap.ValueOffsets[r], readMap.ValueOffsets[r + 1] - readMap.ValueOffsets[r])
                .Select(j => ((StringArray)readMap.Keys).GetString(j) + "=" + J(readMap.Values, j));
            return $"{J(top, r)} [{string.Join(",", l)}] {{{string.Join(",", m)}}} {J(readStruct.Fields[0], r)}";
        }).ToList();

        Assert.Equal(
        [
            $"{X(4)} [{X(2)},{X(3)}] {{k1={X(2)},k2={X(3)}}} {X(3)}",
            $"{X(5)} [{X(4)},{X(5)}] {{k3={X(4)},k4={X(5)}}} {X(4)}",
        ], rows);
    }

    [Fact]
    public async Task AStructThatIsNotAVariant_IsRefused()
    {
        var storage = (StructArray)Variants("{\"a\":1}").StorageArray;
        var batch = new RecordBatch(new Apache.Arrow.Schema(
            [new Field("id", A.Int64Type.Default, false), new Field("v", storage.Data.DataType, true)], null),
            [new Int64Array.Builder().Append(1).Build(), storage], 1);
        await using var writer = new IcebergDataFileWriter(Table(), _resolver);
        var e = await Assert.ThrowsAsync<ArgumentException>(async () => await writer.WriteAsync(batch));
        Assert.Contains("Column v", e.Message);
    }

    // ── Shredding: when ──

    [Theory]
    [InlineData("true", true)]
    [InlineData("TRUE", true)]
    [InlineData("false", false)]
    // Java's Boolean.parseBoolean: anything but "true", in any case, is false.
    [InlineData("yes", false)]
    [InlineData("1", false)]
    public async Task ShredVariants_IsReadAsJavaReadsIt(string value, bool shreds)
    {
        var table = Table(properties: new() { ["write.parquet.shred-variants"] = value });
        var file = Assert.Single(await WriteAsync(table, Batch(Variants("{\"a\":1}", "{\"a\":2}"))));
        Assert.Equal(shreds, Layout(await FooterAsync(file)).Any(l => l.Contains("typed_value")));
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-1")]
    [InlineData("many")]
    public void ABadInferenceBufferSize_IsRefused_WhenShredding(string value)
    {
        var properties = Shredding();
        properties["write.parquet.variant-inference-buffer-size"] = value;
        var e = Assert.Throws<ArgumentException>(() => new IcebergDataFileWriter(Table(properties: properties), _resolver));
        Assert.Contains("write.parquet.variant-inference-buffer-size", e.Message);
        // Java reads it only when it shreds.
        var off = new Dictionary<string, string> { ["write.parquet.variant-inference-buffer-size"] = value };
        _ = new IcebergDataFileWriter(Table(properties: off), _resolver);
    }

    /// <summary>The layout is the first <c>write.parquet.variant-inference-buffer-size</c> rows'.</summary>
    [Theory]
    [InlineData(2, false)]
    [InlineData(3, true)]
    public async Task TheInferenceBufferSize_IsTheRowsTheLayoutIsDecidedFrom(int bufferSize, bool hasB)
    {
        var table = Table(properties: Shredding(bufferSize));
        var file = Assert.Single(await WriteAsync(table, Batch(Variants(
            "{\"a\":1}", "{\"a\":2}", "{\"a\":3,\"b\":\"x\"}", "{\"a\":4,\"b\":\"y\"}"))));

        var layout = Layout(await FooterAsync(file));
        Assert.Contains(layout, l => l.EndsWith(" a", StringComparison.Ordinal));
        Assert.Equal(hasB, layout.Any(l => l.EndsWith(" b", StringComparison.Ordinal)));
        Assert.Equal(["{\"a\":1}", "{\"a\":2}", "{\"a\":3,\"b\":\"x\"}", "{\"a\":4,\"b\":\"y\"}"], await ReadAsync(file));
    }

    // ── Shredding: an explicit layout ──

    private static readonly ShredSchema JustA = ShredSchema.ForObject(
        new Dictionary<string, ShredSchema> { ["a"] = ShredSchema.Primitive(ShredType.Int8) });

    private async Task<DataFile> WriteWithLayoutAsync(TableMetadata table, IReadOnlyDictionary<string, ShredSchema> layouts, VariantArray values)
    {
        await using var writer = new IcebergDataFileWriter(table, _resolver) { VariantShredSchemas = layouts };
        await writer.WriteAsync(Batch(values));
        return Assert.Single(await writer.CompleteAsync());
    }

    /// <summary>An explicit layout is used whether or not the table shreds, in place of the inferred one.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnExplicitLayout_IsUsed_InPlaceOfInference(bool tableShreds)
    {
        var table = Table(properties: tableShreds ? Shredding() : null);
        var file = await WriteWithLayoutAsync(table, new Dictionary<string, ShredSchema> { ["v"] = JustA },
            Variants("{\"a\":1,\"b\":\"x\"}", "{\"a\":2,\"b\":\"y\"}"));

        var layout = Layout(await FooterAsync(file));
        Assert.Contains(layout, l => l.EndsWith(" a", StringComparison.Ordinal));
        Assert.DoesNotContain(layout, l => l.EndsWith(" b", StringComparison.Ordinal));
        Assert.Equal(["{\"a\":1,\"b\":\"x\"}", "{\"a\":2,\"b\":\"y\"}"], await ReadAsync(file));
    }

    [Fact]
    public async Task AnExplicitNone_LeavesTheColumnUnshredded()
    {
        var file = await WriteWithLayoutAsync(Table(properties: Shredding()),
            new Dictionary<string, ShredSchema> { ["v"] = ShredSchema.Unshredded() }, Variants("{\"a\":1}", "{\"a\":2}"));
        Assert.DoesNotContain(Layout(await FooterAsync(file)), l => l.Contains("typed_value"));
    }

    [Theory]
    [InlineData("id")]
    [InlineData("missing")]
    public void AnExplicitLayout_ForAColumnThatIsNotATopLevelVariant_IsRefused(string name)
    {
        var e = Assert.Throws<ArgumentException>(() => new IcebergDataFileWriter(Table(), _resolver)
        {
            VariantShredSchemas = new Dictionary<string, ShredSchema> { [name] = JustA },
        });
        Assert.Contains($"'{name}'", e.Message);
    }

    // ── Shredding: the analyzer's rules ──

    private static ShredSchema? Analyze(params string?[] json) => VariantShreddingAnalyzer.Analyze(Variants(json));

    private static string Describe(ShredSchema? schema) => schema is null ? "none" : schema.TypedValueType switch
    {
        ShredType.Object => "{" + string.Join(",", schema.ObjectFields.Select(f => f.Key + ":" + Describe(f.Value))) + "}",
        ShredType.Array => "[" + Describe(schema.ArrayElement) + "]",
        var t => t.ToString(),
    };

    [Theory]
    // Integers widen to the widest seen.
    [InlineData("{\"n\":1}|{\"n\":300}", "{n:Int16}")]
    [InlineData("{\"n\":1}|{\"n\":3000000000}", "{n:Int64}")]
    // Two families: the field is left out; its sibling still shreds.
    [InlineData("{\"a\":1,\"b\":\"x\"}|{\"a\":\"y\",\"b\":\"z\"}", "{b:String}")]
    // Float and double are families of their own; so is a decimal against an integer.
    [InlineData("{\"a\":1,\"b\":true}|{\"a\":1.5,\"b\":false}", "{b:Boolean}")]
    // Two families at the top: nothing shreds.
    [InlineData("1|\"x\"", "none")]
    [InlineData("{\"a\":1}|[1]", "none")]
    // Variant nulls are not observed; neither are SQL nulls.
    [InlineData("null|~|5", "Int8")]
    [InlineData("null|~", "none")]
    // An object none of whose fields shred is not shredded; nor is an empty array's element.
    [InlineData("{\"a\":1}|{\"a\":\"x\"}", "none")]
    [InlineData("[]|[]", "none")]
    // Fields are laid out by ordinal name; arrays of objects, element by element.
    [InlineData("{\"b\":1,\"B\":2,\"a\":3}", "{B:Int8,a:Int8,b:Int8}")]
    [InlineData("[{\"x\":1},{\"x\":2,\"y\":\"s\"}]", "[{x:Int8,y:String}]")]
    public void TheAnalyzer_InfersAsJavaInfers(string rows, string expected)
    {
        var json = rows.Split('|').Select(r => r == "~" ? null : r).ToArray();
        Assert.Equal(expected, Describe(Analyze(json)));
    }

    /// <summary>A field seen in under 10% of the observed values is left out; at exactly 10% it is kept.</summary>
    [Theory]
    [InlineData(10, true)]
    [InlineData(11, false)]
    public void AFieldUnderTenPercent_IsLeftOut(int rows, bool kept)
    {
        var json = Enumerable.Range(0, rows).Select(i => i == 0 ? "{\"a\":1,\"rare\":1}" : "{\"a\":1}").ToArray();
        Assert.Equal(kept ? "{a:Int8,rare:Int8}" : "{a:Int8}", Describe(Analyze(json)));
    }

    /// <summary>
    /// The 10% is of the column's values at every level, as Java's analyzer prunes, not of the parent's: <c>inner</c> is
    /// in 15 of 100 rows and <c>inner.x</c> in 9 of those (60% of its parent, 9% of the column), so <c>x</c> is left
    /// out and <c>y</c>, in all 15, kept (#1254 review). Inside an array, elements count against the rows too.
    /// </summary>
    [Fact]
    public void NestedFields_ArePrunedAgainstTheColumnsCount()
    {
        var json = Enumerable.Range(0, 100).Select(i => i switch
        {
            < 9 => "{\"a\":1,\"inner\":{\"x\":1,\"y\":1},\"arr\":[{\"e\":1}]}",
            < 15 => "{\"a\":1,\"inner\":{\"y\":1},\"arr\":[{\"e\":1}]}",
            _ => "{\"a\":1}",
        }).ToArray();
        Assert.Equal("{a:Int8,arr:[{e:Int8}],inner:{y:Int8}}", Describe(Analyze(json)));

        // One row of 100 holds every element: e, in all of them, counts its elements against the 100 rows, so 10
        // elements are kept and 9 are not (against the 9 elements, e would be 100%).
        string Row(int elements) => "{\"arr\":[" + string.Join(",", Enumerable.Repeat("{\"e\":1}", elements)) + "]}";
        Assert.Equal("{arr:[{e:Int8}]}", Describe(Analyze([Row(10), .. Enumerable.Repeat("{\"arr\":[]}", 99)])));
        Assert.Equal("none", Describe(Analyze([Row(9), .. Enumerable.Repeat("{\"arr\":[]}", 99)])));
    }

    /// <summary>Past 300 fields, the most frequent are kept, the earlier name winning a tie.</summary>
    [Fact]
    public void PastThreeHundredFields_TheMostFrequentAreKept()
    {
        string Wide(int fields) => "{" + string.Join(",", Enumerable.Range(0, fields).Select(i => $"\"f{i:D3}\":1")) + "}";
        // f000..f301 once each; f301 twice, so it is kept over f299 and f300.
        var schema = Analyze(Wide(302), "{\"f301\":1}");
        Assert.Equal(300, schema!.ObjectFields.Count);
        Assert.Contains("f301", schema.ObjectFields.Keys);
        Assert.Contains("f298", schema.ObjectFields.Keys);
        Assert.DoesNotContain("f299", schema.ObjectFields.Keys);
        Assert.DoesNotContain("f300", schema.ObjectFields.Keys);
    }

    /// <summary>
    /// A decimal's width follows the most integer digits plus the largest scale, over decimals of every width: two
    /// 4-byte decimals can need an 8-byte column. Java then shreds only 8-byte values into it, so both stay in the
    /// residual, as Java writes them.
    /// </summary>
    [Fact]
    public async Task ADecimalsWidth_FollowsItsPrecision_AndOnlyThatWidthIsShredded()
    {
        var values = new VariantArray.Builder()
            .Append(Obj(VariantValue.FromDecimal4(12345678.9m)))
            .Append(Obj(VariantValue.FromDecimal4(0.123m)))
            .Build(allocator: null);
        Assert.Equal("{d:Decimal8}", Describe(VariantShreddingAnalyzer.Analyze(values)));

        var table = Table(properties: Shredding());
        var file = Assert.Single(await WriteAsync(table, Batch(values)));
        var footer = await FooterAsync(file);
        Assert.Contains("      Optional Int64 typed_value DecimalType { Scale = 3, Precision = 11 }", Layout(footer));
        Assert.Equal(2, Column(footer, "v.typed_value.d.typed_value").Statistics!.NullCount);
        Assert.Equal(["{\"d\":12345678.9}", "{\"d\":0.123}"], await ReadAsync(file));

        static VariantValue Obj(VariantValue d) => VariantValue.FromObject(new Dictionary<string, VariantValue> { ["d"] = d });
    }

    /// <summary>Integers widen for the layout, but a value is shredded only at its own width: a narrower one stays in
    /// the residual (Java's writer matches the physical type exactly).</summary>
    [Fact]
    public async Task ANarrowerInteger_StaysInTheResidual()
    {
        var table = Table(properties: Shredding());
        var file = Assert.Single(await WriteAsync(table, Batch(Variants("{\"n\":1}", "{\"n\":300}", "{\"n\":301}"))));

        var footer = await FooterAsync(file);
        Assert.Contains("      Optional Int32 typed_value IntType { BitWidth = 16, IsSigned = True }", Layout(footer));
        Assert.Equal(1, Column(footer, "v.typed_value.n.typed_value").Statistics!.NullCount);
        Assert.Equal(2, Column(footer, "v.typed_value.n.value").Statistics!.NullCount);
        Assert.Equal(["{\"n\":1}", "{\"n\":300}", "{\"n\":301}"], await ReadAsync(file));
    }

    // ── End to end ──

    /// <summary>
    /// Files EW writes carry the path-keyed bounds planning prunes by (#1240): two appends of disjoint <c>n</c>, and a
    /// filter on one plans only its file.
    /// </summary>
    [Fact]
    public async Task AppendedFiles_ArePrunedByTheirVariantBounds()
    {
        var fs = new LocalTableFileSystem(_root);
        var catalog = TestCatalogs.FileSystem(fs);
        var id = new TableIdentifier(Namespace.Of("db"), "t");
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var properties = TestCatalogs.FormatVersion(3).ToDictionary(p => p.Key, p => p.Value);
        properties["write.parquet.shred-variants"] = "true";
        await catalog.CreateTableAsync(id, VariantSchema, properties: properties);
        var table = new IcebergTable(catalog, id, catalog.Resolver);

        await table.AppendAsync([Batch(Variants("{\"n\":1}", "{\"n\":2}"))]);
        var last = await table.AppendAsync([Batch(Variants("{\"n\":100}", "{\"n\":120}"))]);

        async Task<int> Planned(int value) => (await new TableScan(last.Table.Metadata, catalog.Resolver)
            .Filter(new ComparisonPredicate(
                Ex.Apply("variant_get", Ex.Ref("v"), Ex.Lit("$.n"), Ex.Lit("int")), ComparisonOperator.Equal,
                new LiteralExpression(LiteralValue.Of(value))))
            .PlanFilesAsync()).Tasks.Count;

        Assert.Equal(1, await Planned(2));
        Assert.Equal(1, await Planned(120));
        Assert.Equal(0, await Planned(50));
    }
}
