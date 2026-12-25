// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using static EngineeredWood.Iceberg.Tests.Data.EvolutionRows;
using A = Apache.Arrow.Types;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// Writes whose table changes schema between writing their data files and committing them (#1284). A column dropped and
/// added again has a new field id, so values written under the old one would silently read as null: the commit is refused,
/// where Iceberg Java 1.12 makes it. Any other schema change, and a write that supplied no value for the column, commits.
/// </summary>
public sealed class ReAddedColumnTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-readded-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public ReAddedColumnTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    private static readonly A.IArrowType Long = A.Int64Type.Default, Str = A.StringType.Default;

    // id 1, v 2, w 3
    private static readonly NestedField[] IdVW =
        [new(1, "id", IcebergType.Long, false), new(2, "v", IcebergType.String, false), new(3, "w", IcebergType.String, false)];

    /// <summary>Every write that supplies <c>v</c>, over a table holding (1, a, x) and (2, b, y).</summary>
    public static TheoryData<string> SupplyingWrites =>
    [
        "append", "overwrite", "update-cow", "update-mor", "merge-cow", "merge-mor", "merge-insert-only", "merge-schema-cow",
        "merge-schema-mor",
    ];

    private static Task WriteAsync(IcebergTable table, string write)
    {
        var mode = write.EndsWith("-mor", StringComparison.Ordinal) ? RowDeleteMode.DeletionVector : RowDeleteMode.CopyOnWrite;
        var source = Batch([("id", Long), ("v", Str), ("w", Str)], [1L, "new", "x2"], [3L, "new", "z"]);
        return write switch
        {
            "append" => table.AppendAsync([source]),
            "overwrite" => table.OverwriteAsync(X.LessThanOrEqual("id", 2L), [source]),
            "update-cow" or "update-mor" => table.UpdateAsync(
                X.Equal("id", 1L), [new ColumnAssignment("v", Lit("new"))], mode),
            _ => table.MergeAsync([source], new MergeOptions
            {
                Keys = ["id"], WhenMatched = write == "merge-insert-only" ? [] : [MergeAction.Update],
                WhenNotMatched = [MergeAction.Insert], DeleteMode = mode,
                MergeSchema = write.StartsWith("merge-schema", StringComparison.Ordinal),
            }),
        };
    }

    // ── Refused ──

    [Theory]
    [MemberData(nameof(SupplyingWrites))]
    public async Task AWriteOfAColumnDroppedAndAddedAgainIsRefused_AndLeavesNoFile(string write)
    {
        await CreateAsync(IdVW, [1L, "a", "x"], [2L, "b", "y"]);
        var before = Files();
        int written = 0;
        var table = Racing(async () =>
        {
            written = Files().Length - before.Length;
            await ReAddAsync("v");
        });
        var e = await Assert.ThrowsAsync<CommitValidationException>(() => WriteAsync(table, write));
        Assert.Contains("'v'", e.Message);
        Assert.Contains("(field id 2)", e.Message);
        Assert.Contains("(field id 4)", e.Message);
        Assert.True(written > 0); // data files, manifests and a manifest list, all deleted
        Assert.Equal(before, Files());
        Assert.Single((await MetadataAsync()).Snapshots);

        // Run again, it writes the new column.
        await WriteAsync(new IcebergTable(_catalog, _id, _catalog.Resolver), write);
        Assert.Contains(await RowsAsync(), r => r.EndsWith("|new", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ASecondColumnRenamedIntoADroppedOnesPlaceIsRefused()
    {
        await CreateAsync(IdVW);
        var table = Racing(async () =>
        {
            await AlterAsync(u => u.DropColumn("v"));
            await AlterAsync(u => u.RenameColumn("w", "v"));
        });
        var e = await Assert.ThrowsAsync<CommitValidationException>(() => WriteAsync(table, "append"));
        Assert.Contains("(field id 3)", e.Message);
    }

    // ── Accepted: other schema changes ──

    [Theory]
    [MemberData(nameof(SupplyingWrites))]
    public async Task ARenamedColumnIsStillWritten(string write)
    {
        await CreateAsync(IdVW, [1L, "a", "x"], [2L, "b", "y"]);
        await WriteAsync(Racing(() => AlterAsync(u => u.RenameColumn("v", "vv"))), write);
        Assert.Contains(await RowsAsync(), r => r.Split('|')[1] == "new");
    }

    [Theory]
    [MemberData(nameof(SupplyingWrites))]
    public async Task AnAddedColumnIsNoConflict(string write)
    {
        if (write.StartsWith("merge-schema", StringComparison.Ordinal))
            write = write.Replace("merge-schema", "merge");
        await CreateAsync(IdVW, [1L, "a", "x"], [2L, "b", "y"]);
        await WriteAsync(Racing(() => AlterAsync(u => u.AddColumn("other", IcebergType.Long))), write);
        Assert.Contains(await RowsAsync(), r => r.Split('|')[1] == "new");
    }

    [Theory]
    [MemberData(nameof(SupplyingWrites))]
    public async Task AColumnOnlyDroppedIsNoConflict(string write)
    {
        await CreateAsync(IdVW, [1L, "a", "x"], [2L, "b", "y"]);
        await WriteAsync(Racing(() => AlterAsync(u => u.DropColumn("v"))), write);
        var rows = await RowsAsync();
        Assert.All(rows, r => Assert.Equal(2, r.Split('|').Length));
        Assert.Contains(write.StartsWith("update", StringComparison.Ordinal) ? "1|x" : "3|z", rows);
        Assert.Equal(2, (await MetadataAsync()).Snapshots.Count);
    }

    [Fact]
    public async Task AColumnRenamedAwayKeepsItsValues_ThoughAnotherTakesItsName()
    {
        await CreateAsync(IdVW);
        await WriteAsync(Racing(async () =>
        {
            await AlterAsync(u => u.RenameColumn("v", "old"));
            await AlterAsync(u => u.AddColumn("v", IcebergType.String));
        }), "append");
        Assert.Equal(["1|new|x2|null", "3|new|z|null"], await RowsAsync());
    }

    // ── Accepted: writes that supplied nothing for the column ──

    /// <summary>
    /// Copied rows hold the old column's values, which the table lost when the column was dropped, whichever of the two
    /// commits came first: the rows are what the same operation gives when it runs after the schema change.
    /// </summary>
    [Theory]
    [InlineData("append-without")]
    [InlineData("update-other-cow")]
    [InlineData("update-other-mor")]
    [InlineData("merge-other-cow")]
    [InlineData("merge-other-mor")]
    [InlineData("delete-cow")]
    [InlineData("delete-mor")]
    [InlineData("rewrite")]
    public async Task AWriteThatOnlyCopiesTheColumnCommits_AsIfItRanAfterTheChange(string write)
    {
        async Task RunAsync(IcebergTable table)
        {
            var mode = write.EndsWith("-mor", StringComparison.Ordinal) ? RowDeleteMode.DeletionVector : RowDeleteMode.CopyOnWrite;
            switch (write)
            {
                case "append-without":
                    await table.AppendAsync([Batch([("id", Long), ("w", Str)], [3L, "z"])]);
                    break;
                case "update-other-cow" or "update-other-mor":
                    await table.UpdateAsync(X.Equal("id", 1L), [new ColumnAssignment("w", Lit("new"))], mode);
                    break;
                case "merge-other-cow" or "merge-other-mor":
                    await table.MergeAsync([Batch([("id", Long), ("w", Str)], [1L, "new"], [3L, "z"])], new MergeOptions
                    {
                        Keys = ["id"], WhenMatched = [MergeAction.UpdateColumns("w")],
                        WhenNotMatched = [MergeAction.InsertColumns("id", "w")], DeleteMode = mode,
                    });
                    break;
                case "delete-cow" or "delete-mor":
                    await table.DeleteAsync(X.Equal("id", 1L), mode);
                    break;
                default:
                    await new RewriteDataFiles(_catalog.Resolver).RewriteAll().ExecuteAsync(table.Catalog, _id);
                    break;
            }
        }

        // With a default, so that a row reading null where it should read the default shows too.
        Task Change() => ReAddAsync("v", LiteralValue.Of("dflt"));

        await CreateAsync(IdVW, [1L, "a", "x"], [2L, "b", "y"]);
        await RunAsync(Racing(Change));
        var raced = await RowsAsync();

        await _catalog.DropTableAsync(_id);
        await CreateAsync(IdVW, [1L, "a", "x"], [2L, "b", "y"]);
        await Change();
        await RunAsync(new IcebergTable(_catalog, _id, _catalog.Resolver));
        Assert.Equal(await RowsAsync(), raced);
        Assert.Contains("2|y|dflt", raced);
    }

    // ── Nested fields ──

    private static StructType Struct(params NestedField[] fields) => new(fields);

    private static NestedField Text(int id, string name) => new(id, name, IcebergType.String, false);

    /// <summary>A column <c>c</c> (id 2) holding a struct (a, b) in each kind of nesting, and the ids of a and b.</summary>
    private static IcebergType Nested(string kind, NestedField a, NestedField b) => kind switch
    {
        "struct" => Struct(a, b),
        "list" => new ListType(3, Struct(a, b), false),
        _ => new MapType(3, IcebergType.String, 4, Struct(a, b), false),
    };

    private static (int A, int B) Ids(string kind) => kind switch { "struct" => (3, 4), "list" => (4, 5), _ => (5, 6) };

    private static object?[] Value(string kind, params object?[] fields) => kind switch
    {
        "struct" => fields,
        "list" => [fields],
        _ => [("k", (object?)fields)],
    };

    [Theory]
    [InlineData("struct", "re-add", true)]
    [InlineData("list", "re-add", true)]
    [InlineData("map", "re-add", true)]
    [InlineData("struct", "re-add under a renamed column", true)]
    [InlineData("struct", "rename", false)]
    [InlineData("list", "rename", false)]
    [InlineData("map", "rename", false)]
    [InlineData("struct", "drop", false)]
    [InlineData("list", "drop", false)]
    [InlineData("map", "drop", false)]
    [InlineData("struct", "add", false)]
    [InlineData("struct", "re-add whole", true)]
    [InlineData("list", "re-add whole", true)]
    [InlineData("map", "re-add whole", true)]
    [InlineData("list", "replace element", true)]
    [InlineData("map", "replace value", true)]
    public async Task ANestedFieldIsCheckedInItsParent(string kind, string change, bool refused)
    {
        var (a, b) = Ids(kind);
        var id = new NestedField(1, "id", IcebergType.Long, false);
        await CreateAsync([id, new NestedField(2, "c", Nested(kind, Text(a, "a"), Text(b, "b")), false)]);
        int next = b + 1;
        NestedField Column(int columnId, string name, IcebergType type) => new(columnId, name, type, false);
        var changed = change switch
        {
            "re-add" => Column(2, "c", Nested(kind, Text(b, "b"), Text(next, "a"))),
            "re-add under a renamed column" => Column(2, "cc", Nested(kind, Text(b, "b"), Text(next, "a"))),
            "rename" => Column(2, "c", Nested(kind, Text(a, "aa"), Text(b, "b"))),
            "drop" => Column(2, "c", OnlyB()),
            "add" => Column(2, "c", Struct(Text(a, "a"), Text(b, "b"), Text(next, "n"))),
            "re-add whole" => Column(next, "c", IcebergType.String),
            "replace element" => Column(2, "c", new ListType(next, IcebergType.String, false)),
            _ => Column(2, "c", new MapType(3, IcebergType.String, next, IcebergType.String, false)),
        };
        IcebergType OnlyB() => kind switch
        {
            "struct" => Struct(Text(b, "b")),
            "list" => new ListType(3, Struct(Text(b, "b")), false),
            _ => new MapType(3, IcebergType.String, 4, Struct(Text(b, "b")), false),
        };

        var table = Racing(() => SetSchemaAsync(change is "rename" or "drop" ? b : next, [id, changed]));
        var type = IcebergArrowSchema.ToArrowType(Nested(kind, Text(a, "a"), Text(b, "b")));
        var append = table.AppendAsync([Batch([("id", Long), ("c", type)], [1L, Value(kind, "p", "q")])]);
        if (refused)
        {
            string named = change switch
            {
                "re-add" when kind == "list" => "'c.element.a'",
                "re-add" when kind == "map" => "'c.value.a'",
                "re-add whole" => "'c'",
                "replace element" => "'c.element'",
                "replace value" => "'c.value'",
                _ => "'c.a'",
            };
            Assert.Contains(named, (await Assert.ThrowsAsync<CommitValidationException>(() => append)).Message);
            return;
        }
        await append;
        Assert.Contains("q", Assert.Single(await RowsAsync()));
    }

    [Fact]
    public async Task ANestedFieldTheBatchLeftOutIsNoConflict()
    {
        var id = new NestedField(1, "id", IcebergType.Long, false);
        await CreateAsync([id, new NestedField(2, "c", Struct(Text(3, "a"), Text(4, "b")), false)]);
        var table = Racing(() => SetSchemaAsync(5, [id, new NestedField(2, "c", Struct(Text(4, "b"), Text(5, "a")), false)]));
        var type = new A.StructType([new Field("b", Str, true)]);
        await table.AppendAsync([Batch([("id", Long), ("c", type)], [1L, new object?[] { "q" }])]);
        Assert.Equal(["1|{q,null}"], await RowsAsync());
    }

    // ── Files committed directly ──

    [Theory]
    [InlineData("append", true)]
    [InlineData("overwrite", true)]
    [InlineData("rowdelta", true)]
    [InlineData("rewrite", false)]
    public async Task FilesOfTheWriterAreCheckedWhereverTheyAreAdded(string change, bool refused)
    {
        await CreateAsync(IdVW, [1L, "a", "x"]);
        var before = await MetadataAsync();
        var old = Assert.Single((await new TableScan(before, _catalog.Resolver).PlanFilesAsync()).Tasks).File;
        var file = await WriteFileAsync(before, Batch([("id", Long), ("v", Str), ("w", Str)], [1L, "a", "x"]));
        await ReAddAsync("v");

        SnapshotProducer producer = change switch
        {
            "append" => new AppendFiles(_catalog.Resolver).AppendFile(file),
            "overwrite" => new OverwriteFiles(_catalog.Resolver).DeleteFile(old).AddFile(file),
            "rowdelta" => new RowDelta(_catalog.Resolver).AddRows(file),
            _ => new RewriteFiles(_catalog.Resolver).DeleteFile(old).AddFile(file),
        };
        if (!refused)
        {
            await producer.CommitAsync(_catalog, _id);
            return;
        }
        await Assert.ThrowsAsync<CommitValidationException>(() => producer.CommitAsync(_catalog, _id));
        // And by a caller's own loop, or without a catalog.
        await Assert.ThrowsAsync<CommitValidationException>(
            () => _catalog.CommitWithRetryAsync(_id, producer.ApplyAsync));
    }

    /// <summary>One writer's files can be committed apart, so each is checked for its own rows' columns only: a batch with
    /// no <c>v</c> that went to another partition's file, or to the next file, does not answer for one that had it.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EachFileIsCheckedForTheColumnsOfItsOwnRows(bool partitioned)
    {
        var spec = partitioned
            ? new PartitionSpec(0, [new PartitionField(1, 1000, "id", Transform.Identity)])
            : PartitionSpec.Unpartitioned;
        await CreateAsync(spec, IdVW);
        // Unpartitioned, every batch fills a row group and a file.
        var metadata = await MetadataAsync();
        metadata = metadata with
        {
            Properties = new Dictionary<string, string>(metadata.Properties.ToDictionary(kv => kv.Key, kv => kv.Value))
            {
                ["write.parquet.row-group-size-bytes"] = "1", ["write.target-file-size-bytes"] = "1",
            },
        };
        IReadOnlyList<DataFile> files;
        await using (var writer = new IcebergDataFileWriter(metadata, _catalog.Resolver))
        {
            await writer.WriteAsync(Batch([("id", Long), ("w", Str)], [1L, "x"]));
            await writer.WriteAsync(Batch([("id", Long), ("v", Str)], [2L, "b"]));
            await writer.WriteAsync(Batch([("id", Long), ("w", Str)], [3L, "z"]));
            files = await writer.CompleteAsync();
        }
        Assert.Equal(3, files.Count);
        await ReAddAsync("v");

        var refused = new List<int>();
        for (int i = 0; i < files.Count; i++)
        {
            try
            {
                await new AppendFiles(_catalog.Resolver).AppendFile(files[i]).CommitAsync(_catalog, _id);
            }
            catch (CommitValidationException)
            {
                refused.Add(i);
            }
        }
        Assert.Equal("b", Assert.Single(refused.Select(i => files[i])) is { } f && f.LowerBounds!.TryGetValue(2, out var v)
            ? System.Text.Encoding.UTF8.GetString(v)
            : null);
        Assert.Equal(["1|x|null", "3|z|null"], await RowsAsync());
    }

    /// <summary>A record made by hand does not say what its file holds, so it is committed unchecked, as in Java.</summary>
    [Fact]
    public async Task AFileOfUnknownSchemaIsNotChecked()
    {
        await CreateAsync(IdVW);
        var before = await MetadataAsync();
        var written = await WriteFileAsync(before, Batch([("id", Long), ("v", Str)], [1L, "a"]));
        await ReAddAsync("v");
        await new AppendFiles(_catalog.Resolver).AppendFile(new DataFile
        {
            FilePath = written.FilePath, RecordCount = written.RecordCount, FileSizeInBytes = written.FileSizeInBytes,
        }).CommitAsync(_catalog, _id);
        Assert.Equal(["1|null|null"], await RowsAsync());
    }

    // ── What a REST server is asked to check ──

    /// <summary>
    /// A server that applies a commit's updates to the table as it stands would let a schema change through between the
    /// last load and the commit, so a commit that was checked against a schema names it.
    /// </summary>
    [Theory]
    [InlineData("append", true)]
    [InlineData("update-cow", true)]
    [InlineData("merge-mor", true)]
    [InlineData("delete", false)]
    [InlineData("rewrite", false)]
    public async Task ACheckedCommitNamesTheSchemaItWasCheckedAgainst(string write, bool named)
    {
        await CreateAsync(IdVW, [1L, "a", "x"], [2L, "b", "y"]);
        int first = (await MetadataAsync()).CurrentSchemaId;
        var catalog = new RecordingCatalog(_catalog, () => AlterAsync(u => u.AddColumn("other", IcebergType.Long)));
        var table = new IcebergTable(catalog, _id, _catalog.Resolver);
        if (write == "delete")
            await table.DeleteAsync(X.Equal("id", 1L), RowDeleteMode.CopyOnWrite);
        else if (write == "rewrite")
            await new RewriteDataFiles(_catalog.Resolver).RewriteAll().ExecuteAsync(catalog, _id);
        else
            await WriteAsync(table, write);
        int second = (await MetadataAsync()).CurrentSchemaId;
        Assert.NotEqual(first, second);
        Assert.Equal(2, catalog.Requirements.Count);
        if (named)
            Assert.Equal([first, second], catalog.Requirements.Select(
                r => Assert.IsType<TableRequirement.AssertCurrentSchemaId>(Assert.Single(r)).CurrentSchemaId));
        else
            Assert.All(catalog.Requirements, Assert.Empty);
    }

    // ── Helpers ──

    private static LiteralExpression Lit(string value) => new(LiteralValue.Of(value));

    /// <summary>Records the requirements of each commit, and lets a rival commit before the first.</summary>
    private sealed class RecordingCatalog(ICatalog inner, Func<Task> rival) : ValidatingCatalog(inner, null)
    {
        public List<TableRequirement[]> Requirements { get; } = [];

        public override Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default) =>
            CommitTableAsync(baseTable, newMetadata, [], ct);

        public override async Task<Table> CommitTableAsync(
            Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default)
        {
            Requirements.Add([.. requirements]);
            if (Requirements.Count == 1)
                await rival();
            return await Inner.CommitTableAsync(baseTable, newMetadata, requirements, ct);
        }
    }

    private IcebergTable Racing(Func<Task> rival) => new(
        new Commits.SnapshotProducerTests.RacingCatalog(_catalog, _ => rival()), _id, _catalog.Resolver);

    private async Task AlterAsync(Action<SchemaUpdate> alter)
    {
        var table = await _catalog.LoadTableAsync(_id);
        var update = new SchemaUpdate(table.Metadata);
        alter(update);
        await _catalog.CommitTableAsync(table, update.Apply());
    }

    private async Task ReAddAsync(string name, LiteralValue? defaultValue = null)
    {
        await AlterAsync(u => u.DropColumn(name));
        await AlterAsync(u => u.AddColumn(name, IcebergType.String, defaultValue: defaultValue));
    }

    /// <summary>Makes a schema of <paramref name="fields"/> current: <see cref="SchemaUpdate"/> changes no nested field by
    /// name, as another engine can.</summary>
    private async Task SetSchemaAsync(int lastColumnId, NestedField[] fields)
    {
        var table = await _catalog.LoadTableAsync(_id);
        int schemaId = table.Metadata.Schemas.Max(s => s.SchemaId) + 1;
        await _catalog.CommitTableAsync(table, table.Metadata with
        {
            Schemas = [.. table.Metadata.Schemas, new Schema(schemaId, fields)],
            CurrentSchemaId = schemaId,
            LastColumnId = Math.Max(table.Metadata.LastColumnId, lastColumnId),
        });
    }

    private async Task<DataFile> WriteFileAsync(TableMetadata metadata, RecordBatch rows)
    {
        await using var writer = new IcebergDataFileWriter(metadata, _catalog.Resolver);
        await writer.WriteAsync(rows);
        return Assert.Single(await writer.CompleteAsync());
    }

    private string[] Files() => Directory.GetFiles(_warehouse, "*", SearchOption.AllDirectories)
        .Where(f => !f.EndsWith(".json", StringComparison.Ordinal) && !f.EndsWith(".txt", StringComparison.Ordinal))
        .OrderBy(f => f, StringComparer.Ordinal).ToArray();

    private async Task<TableMetadata> MetadataAsync() => (await _catalog.LoadTableAsync(_id)).Metadata;

    private async Task<List<string>> RowsAsync() => await ReadAsync(await MetadataAsync(), _catalog.Resolver);

    private Task CreateAsync(NestedField[] fields, params object?[][] rows) =>
        CreateAsync(PartitionSpec.Unpartitioned, fields, rows);

    private async Task CreateAsync(PartitionSpec spec, NestedField[] fields, params object?[][] rows)
    {
        if (!await _catalog.NamespaceExistsAsync(Namespace.Of("db")))
            await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(
            _id, new Schema(0, fields), spec, properties: TestCatalogs.FormatVersion(3));
        if (rows.Length > 0)
            await new IcebergTable(_catalog, _id, _catalog.Resolver).AppendAsync(
                [Batch(fields.Select(f => (f.Name, IcebergArrowSchema.ToArrowType(f.Type))).ToArray(), rows)]);
    }
}
