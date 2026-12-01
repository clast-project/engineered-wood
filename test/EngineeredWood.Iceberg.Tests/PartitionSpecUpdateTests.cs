// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests;

public class PartitionSpecUpdateTests : IDisposable
{
    private readonly string _tempDir;
    private readonly LocalTableFileSystem _fs;
    private readonly TestTableOps _ops;

    private readonly Schema _schema = new(0, [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(2, "timestamp", IcebergType.Timestamp, true),
        new NestedField(3, "region", IcebergType.String, true),
        new NestedField(4, "amount", IcebergType.Double, false),
    ]);

    public PartitionSpecUpdateTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"iceberg-psu-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
        _fs = new LocalTableFileSystem(_tempDir);
        _ops = new TestTableOps(TestResolvers.For(_fs));
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private TableMetadata CreateTable(PartitionSpec? spec = null) =>
        TableMetadata.Create(_schema, partitionSpec: spec, location: Path.Combine(_tempDir, "table"));

    // --- Basic add ---

    [Fact]
    public void AddField_CreatesNewSpec()
    {
        var metadata = CreateTable();

        var updated = new PartitionSpecUpdate(metadata)
            .AddField("timestamp", Transform.Day)
            .Apply();

        Assert.Equal(2, updated.PartitionSpecs.Count);
        Assert.Equal(1, updated.DefaultSpecId);

        var spec = updated.PartitionSpecs.First(s => s.SpecId == updated.DefaultSpecId);
        Assert.Single(spec.Fields);
        Assert.Equal(2, spec.Fields[0].SourceId); // timestamp field ID
        Assert.IsType<DayTransform>(spec.Fields[0].Transform);
        Assert.Equal("timestamp_day", spec.Fields[0].Name);
    }

    [Fact]
    public void AddField_WithExplicitName()
    {
        var metadata = CreateTable();

        var updated = new PartitionSpecUpdate(metadata)
            .AddField("id", Transform.Bucket(16), "id_bucket")
            .Apply();

        var spec = updated.PartitionSpecs.First(s => s.SpecId == updated.DefaultSpecId);
        Assert.Equal("id_bucket", spec.Fields[0].Name);
    }

    // The Java rules (names, removal, field-id recycling, spec reuse, refusals) are checked case by case against
    // Iceberg Java in PartitionEvolutionTests; these are worked examples.

    [Fact]
    public void AddField_AssignsNewFieldId_FromJavas1000()
    {
        var metadata = CreateTable();
        Assert.Equal(999, metadata.LastPartitionId);

        var updated = new PartitionSpecUpdate(metadata)
            .AddField("id", Transform.Bucket(16))
            .Apply();

        var spec = updated.PartitionSpecs.First(s => s.SpecId == updated.DefaultSpecId);
        Assert.Equal((1000, "id_bucket_16"), (spec.Fields[0].FieldId, spec.Fields[0].Name));
        Assert.Equal(1000, updated.LastPartitionId);
    }

    [Fact]
    public void AddMultipleFields_AssignsSequentialIds()
    {
        var metadata = CreateTable();

        var updated = new PartitionSpecUpdate(metadata)
            .AddField("timestamp", Transform.Day)
            .AddField("region", Transform.Identity)
            .Apply();

        var spec = updated.PartitionSpecs.First(s => s.SpecId == updated.DefaultSpecId);
        Assert.Equal([(1000, "timestamp_day"), (1001, "region")], spec.Fields.Select(f => (f.FieldId, f.Name)));
        Assert.Equal(1001, updated.LastPartitionId);
    }

    [Fact]
    public void AddField_UnknownColumn_Throws()
    {
        var metadata = CreateTable();

        Assert.Throws<ArgumentException>(() =>
            new PartitionSpecUpdate(metadata)
                .AddField("nonexistent", Transform.Identity)
                .Apply());
    }

    // --- Remove ---

    [Fact]
    public void RemoveField_DropsTheField_FromV2()
    {
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "ts_day", Transform.Day)]);
        var metadata = CreateTable(spec);

        var updated = new PartitionSpecUpdate(metadata).RemoveField("ts_day").Apply();

        Assert.Empty(updated.PartitionSpecs.First(s => s.SpecId == updated.DefaultSpecId).Fields);
        Assert.Equal(1000, updated.LastPartitionId);
    }

    [Fact]
    public void RemoveField_ReplacesTransformWithVoid_InV1()
    {
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "ts_day", Transform.Day)]);
        var metadata = TableMetadata.Create(_schema, spec, location: Path.Combine(_tempDir, "table"), formatVersion: 1);

        var updated = new PartitionSpecUpdate(metadata).RemoveField("ts_day").Apply();

        var field = Assert.Single(updated.PartitionSpecs.First(s => s.SpecId == updated.DefaultSpecId).Fields);
        Assert.IsType<VoidTransform>(field.Transform);
        Assert.Equal((1000, "ts_day"), (field.FieldId, field.Name));
    }

    [Fact]
    public void RemoveField_Missing_Throws()
    {
        var metadata = CreateTable(new PartitionSpec(0, [new PartitionField(2, 1000, "ts_day", Transform.Day)]));

        var ex = Assert.Throws<ArgumentException>(() => new PartitionSpecUpdate(metadata).RemoveField("nope"));
        Assert.StartsWith("Cannot find partition field to remove: nope", ex.Message);
    }

    // --- Combined add + remove ---

    [Fact]
    public void AddAndRemove_InOneEvolution()
    {
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "ts_day", Transform.Day)]);
        var metadata = CreateTable(spec);

        // Switch from daily to hourly partitioning: the day field leaves the spec (v2), the hour field is new.
        var updated = new PartitionSpecUpdate(metadata)
            .RemoveField("ts_day")
            .AddField("timestamp", Transform.Hour)
            .Apply();

        var field = Assert.Single(updated.PartitionSpecs.First(s => s.SpecId == updated.DefaultSpecId).Fields);
        Assert.Equal((1001, "timestamp_hour"), (field.FieldId, field.Name));
        Assert.IsType<HourTransform>(field.Transform);
    }

    // --- Preserves history ---

    [Fact]
    public void Apply_PreservesOriginalSpec()
    {
        var metadata = CreateTable();

        var updated = new PartitionSpecUpdate(metadata)
            .AddField("id", Transform.Bucket(16))
            .Apply();

        Assert.Equal(2, updated.PartitionSpecs.Count);
        var original = updated.PartitionSpecs.First(s => s.SpecId == 0);
        Assert.Empty(original.Fields); // unpartitioned
    }

    [Fact]
    public void NoOp_ReturnsSameMetadata()
    {
        var spec = new PartitionSpec(0, [
            new PartitionField(1, 1000, "id_bucket", Transform.Bucket(16)),
        ]);
        var metadata = CreateTable(spec);

        var result = new PartitionSpecUpdate(metadata).Apply();

        Assert.Same(metadata, result);
    }

    // --- Multi-step evolution ---

    [Fact]
    public void MultipleEvolutions_ChainCorrectly()
    {
        var metadata = CreateTable();

        var v1 = new PartitionSpecUpdate(metadata).AddField("timestamp", Transform.Day).Apply();
        var v2 = new PartitionSpecUpdate(v1).AddField("region", Transform.Identity).Apply();
        var v3 = new PartitionSpecUpdate(v2)
            .RemoveField("timestamp_day")
            .RemoveField("region")
            .AddField("timestamp", Transform.Hour)
            .Apply();

        Assert.Equal(4, v3.PartitionSpecs.Count); // original + 3 evolutions
        Assert.Equal(3, v3.DefaultSpecId);
        var finalField = Assert.Single(v3.PartitionSpecs.First(s => s.SpecId == v3.DefaultSpecId).Fields);
        Assert.Equal((1002, "timestamp_hour"), (finalField.FieldId, finalField.Name));
        Assert.Equal(1002, v3.LastPartitionId);

        // Removing hour leaves no field: that is spec 0 again. Adding day back recycles its field id and name, and
        // the spec it then equals (1) is reused. No spec is added either time.
        var unpartitioned = new PartitionSpecUpdate(v3).RemoveField("timestamp_hour").Apply();
        Assert.Equal(0, unpartitioned.DefaultSpecId);
        var v4 = new PartitionSpecUpdate(unpartitioned).AddField("timestamp", Transform.Day).Apply();
        Assert.Equal(1, v4.DefaultSpecId);
        Assert.Equal(4, v4.PartitionSpecs.Count);
        Assert.Equal(1002, v4.LastPartitionId);
    }

    // --- A spec the schema no longer fits (only metadata can give one) ---

    [Fact]
    public void Apply_RefusesASpecWhoseSourceIsGone_OrWhoseTransformNoLongerFits()
    {
        // Java refuses to update (and to load) a table whose default spec partitions by a column the schema lacks,
        // or by a transform its source type does not take: its spec builder checks every field.
        var missing = CreateTable(new PartitionSpec(0, [new PartitionField(99, 1000, "gone", Transform.Identity)]));
        var ex = Assert.Throws<ArgumentException>(() => new PartitionSpecUpdate(missing).AddField("id", Transform.Bucket(2)).Apply());
        Assert.Equal("Cannot find source column for partition field: 1000: gone: identity(99)", ex.Message);

        var misfit = CreateTable(new PartitionSpec(0, [new PartitionField(4, 1000, "amount_bucket", Transform.Bucket(4))]));
        ex = Assert.Throws<ArgumentException>(() => new PartitionSpecUpdate(misfit).AddField("id", Transform.Bucket(2)).Apply());
        Assert.Equal("Invalid source type double for transform: bucket[4]", ex.Message);

        // A void field may outlive its source, as a v1 table's removed field does.
        var voided = CreateTable(new PartitionSpec(0, [new PartitionField(99, 1000, "gone", Transform.Void)]));
        Assert.NotSame(voided, new PartitionSpecUpdate(voided).AddField("id", Transform.Bucket(2)).Apply());
    }

    // --- JSON round-trip ---

    [Fact]
    public void EvolvedMetadata_JsonRoundTrips()
    {
        var metadata = CreateTable();

        var updated = new PartitionSpecUpdate(metadata)
            .AddField("timestamp", Transform.Day)
            .AddField("region", Transform.Identity)
            .Apply();

        var json = EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Serialize(updated);
        var deserialized = EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Deserialize<TableMetadata>(json);

        Assert.Equal(updated.DefaultSpecId, deserialized.DefaultSpecId);
        Assert.Equal(updated.PartitionSpecs.Count, deserialized.PartitionSpecs.Count);

        var spec = deserialized.PartitionSpecs.First(s => s.SpecId == deserialized.DefaultSpecId);
        Assert.Equal(2, spec.Fields.Count);
        Assert.IsType<DayTransform>(spec.Fields[0].Transform);
        Assert.IsType<IdentityTransform>(spec.Fields[1].Transform);
    }

    // --- End-to-end with table operations ---

    [Fact]
    public async Task EndToEnd_FilesTrackPartitionSpecId()
    {
        var metadata = CreateTable();

        // Append files with unpartitioned spec (spec 0)
        var v1 = await _ops.AppendFilesAsync(metadata, [
            new DataFile { FilePath = "s3://bucket/t/data/old.parquet", RecordCount = 100, FileSizeInBytes = 5000 },
        ]);

        // Evolve partitioning
        var v2 = new PartitionSpecUpdate(v1)
            .AddField("timestamp", Transform.Day)
            .Apply();

        // Append files with new spec (spec 1), which must carry the new spec's partition value
        var dayField = v2.PartitionSpecs.Single(s => s.SpecId == v2.DefaultSpecId).Fields.Single();
        var partition = new PartitionData([new PartitionValue(dayField.FieldId, dayField.Name, IcebergType.Date, 19_000)]);
        var v3 = await _ops.AppendFilesAsync(v2, [
            new DataFile { FilePath = "s3://bucket/t/data/new.parquet", RecordCount = 200, FileSizeInBytes = 10000, Partition = partition },
        ]);

        // Both files should be visible, each with its own spec's tuple
        var allFiles = await _ops.ListDataFilesAsync(v3);
        Assert.Equal(2, allFiles.Count);
        Assert.Null(allFiles.Single(f => f.FilePath == "s3://bucket/t/data/old.parquet").Partition);
        Assert.Equal(partition, allFiles.Single(f => f.FilePath == "s3://bucket/t/data/new.parquet").Partition);

        // Check manifest list entries have correct spec IDs
        var snapshot = v3.Snapshots.Last();
        var manifestList = await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), snapshot.ManifestList);

        // The new manifest comes first, as Iceberg Java lists it, under the new spec
        var newestManifest = manifestList.First();
        Assert.Equal(v2.DefaultSpecId, newestManifest.PartitionSpecId);

        // The carried-forward manifest should have the old spec
        var oldManifest = manifestList.Last();
        Assert.Equal(0, oldManifest.PartitionSpecId);
    }

    [Fact]
    public async Task EndToEnd_WithFileSystemCatalog()
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        var ns = Namespace.Of("db");
        await catalog.CreateNamespaceAsync(ns);

        var id = new TableIdentifier(ns, "events");
        var table = await catalog.CreateTableAsync(id, _schema);

        // Evolve: add day partitioning
        var evolved = new PartitionSpecUpdate(table.Metadata)
            .AddField("timestamp", Transform.Day)
            .Apply();
        await catalog.CommitTableAsync(table, evolved);

        // Reload and verify
        var reloaded = await catalog.LoadTableAsync(id);
        Assert.Equal(2, reloaded.Metadata.PartitionSpecs.Count);
        Assert.Equal(1, reloaded.Metadata.DefaultSpecId);

        var spec = reloaded.CurrentSpec;
        Assert.Single(spec.Fields);
        Assert.IsType<DayTransform>(spec.Fields[0].Transform);
    }
}
