// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;

namespace EngineeredWood.Iceberg.Tests.Expressions;

/// <summary>
/// The delete index's matching rules, each on its own. They are Iceberg Java 1.12's <c>DeleteFileIndex</c>; the
/// corpus checks the whole against Java's plans (<c>SparkPlannerCorpusTests</c>).
/// </summary>
public class DeleteIndexTests
{
    private static readonly PartitionSpec Unpartitioned = new(0, []);
    private static readonly PartitionSpec ByPart = new(1, [new PartitionField(1, 1000, "p", Transform.Identity)]);
    private static readonly PartitionSpec VoidOnly = new(2, [new PartitionField(1, 1001, "p_void", Transform.Void)]);
    private static readonly PartitionSpec TwoFields = new(3, [
        new PartitionField(1, 1002, "a", Transform.Identity),
        new PartitionField(2, 1003, "b", Transform.Identity),
    ]);

    private static DeleteIndex NewIndex() =>
        new(id => new[] { Unpartitioned, ByPart, VoidOnly, TwoFields }.FirstOrDefault(s => s.SpecId == id));

    private static PartitionData Part(int value) =>
        new([new PartitionValue(1000, "p", IcebergType.Int, value)]);

    private static TrackedFile Data(string path, long seq, int specId = 1, PartitionData? partition = null) => new(
        new DataFile { FilePath = path, RecordCount = 10, FileSizeInBytes = 100, Partition = partition ?? (specId == 1 ? Part(0) : null) },
        specId, seq);

    private static TrackedFile Delete(
        FileContent content, string path, long seq, int specId = 1, PartitionData? partition = null,
        string? referenced = null, FileFormat format = FileFormat.Parquet, string? pathBounds = null, long? offset = null) => new(
        new DataFile
        {
            Content = content, FilePath = path, FileFormat = format, RecordCount = 1, FileSizeInBytes = 50,
            Partition = partition ?? (specId == 1 ? Part(0) : null), ReferencedDataFile = referenced,
            ContentOffset = offset, ContentSizeInBytes = offset is null ? null : 20,
            EqualityIds = content == FileContent.EqualityDeletes ? [1] : null,
            LowerBounds = pathBounds is null ? null : new Dictionary<int, byte[]> { [DeleteIndex.DeleteFilePathFieldId] = System.Text.Encoding.UTF8.GetBytes(pathBounds) },
            UpperBounds = pathBounds is null ? null : new Dictionary<int, byte[]> { [DeleteIndex.DeleteFilePathFieldId] = System.Text.Encoding.UTF8.GetBytes(pathBounds) },
        },
        specId, seq);

    private static List<string> Paths(IEnumerable<TrackedFile> files) => files.Select(f => f.File.FilePath).ToList();

    [Fact]
    public void EqualityDeletes_ApplyOnlyToOlderData()
    {
        var index = NewIndex();
        index.Add(Delete(FileContent.EqualityDeletes, "eq.parquet", seq: 5));

        Assert.Equal(["eq.parquet"], Paths(index.For(Data("old.parquet", seq: 4))));
        Assert.Empty(index.For(Data("same.parquet", seq: 5)));
    }

    [Fact]
    public void PositionDeletes_ApplyToOlderAndSameSequenceData()
    {
        var index = NewIndex();
        index.Add(Delete(FileContent.PositionDeletes, "pos.parquet", seq: 5));

        Assert.Equal(["pos.parquet"], Paths(index.For(Data("same.parquet", seq: 5))));
        Assert.Empty(index.For(Data("new.parquet", seq: 6)));
    }

    [Fact]
    public void PartitionedDeletes_ApplyToTheirOwnSpecAndPartition()
    {
        var index = NewIndex();
        index.Add(Delete(FileContent.EqualityDeletes, "eq-p0.parquet", seq: 5));
        index.Add(Delete(FileContent.PositionDeletes, "pos-p1.parquet", seq: 5, partition: Part(1)));

        Assert.Equal(["eq-p0.parquet"], Paths(index.For(Data("p0.parquet", seq: 1))));
        Assert.Equal(["pos-p1.parquet"], Paths(index.For(Data("p1.parquet", seq: 1, partition: Part(1)))));
        Assert.Empty(index.For(Data("unpartitioned.parquet", seq: 1, specId: 0)));
    }

    // Java's PartitionSpec.isUnpartitioned: no field other than void ones.
    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public void EqualityDeletes_UnderAnUnpartitionedSpec_AreGlobal(int specId)
    {
        var index = NewIndex();
        var partition = specId == 2 ? new PartitionData([new PartitionValue(1001, "p_void", IcebergType.Int, null)]) : null;
        index.Add(Delete(FileContent.EqualityDeletes, "global.parquet", seq: 5, specId: specId, partition: partition));

        Assert.Equal(["global.parquet"], Paths(index.For(Data("p0.parquet", seq: 1))));
        Assert.Equal(["global.parquet"], Paths(index.For(Data("u.parquet", seq: 1, specId: 0))));
    }

    [Fact]
    public void PositionDeletes_UnderAnUnpartitionedSpec_StayInThatSpec()
    {
        var index = NewIndex();
        index.Add(Delete(FileContent.PositionDeletes, "pos.parquet", seq: 5, specId: 0));

        Assert.Equal(["pos.parquet"], Paths(index.For(Data("u.parquet", seq: 1, specId: 0))));
        Assert.Empty(index.For(Data("p0.parquet", seq: 1)));
    }

    [Fact]
    public void FileScopedPositionDeletes_ApplyOnlyToTheirFile()
    {
        var index = NewIndex();
        index.Add(Delete(FileContent.PositionDeletes, "ref.parquet", seq: 5, referenced: "a.parquet"));
        // No referenced_data_file, but file_path's lower and upper bounds are one path: Java scopes it to that file.
        index.Add(Delete(FileContent.PositionDeletes, "bounds.parquet", seq: 5, pathBounds: "b.parquet"));

        Assert.Equal(["ref.parquet"], Paths(index.For(Data("a.parquet", seq: 1))));
        Assert.Equal(["bounds.parquet"], Paths(index.For(Data("b.parquet", seq: 1))));
        Assert.Empty(index.For(Data("c.parquet", seq: 1)));
    }

    [Fact]
    public void ADeletionVector_ReplacesPositionDeletes_ButNotEqualityDeletes()
    {
        var index = NewIndex();
        index.Add(Delete(FileContent.PositionDeletes, "pos.parquet", seq: 5));
        index.Add(Delete(FileContent.PositionDeletes, "ref.parquet", seq: 5, referenced: "a.parquet"));
        index.Add(Delete(FileContent.EqualityDeletes, "eq.parquet", seq: 5));
        index.Add(Delete(FileContent.PositionDeletes, "dvs.puffin", seq: 5, referenced: "a.parquet", format: FileFormat.Puffin, offset: 4));

        Assert.Equal(["eq.parquet", "dvs.puffin"], Paths(index.For(Data("a.parquet", seq: 1))));
        Assert.Equal(["eq.parquet", "pos.parquet"], Paths(index.For(Data("b.parquet", seq: 1))));
        Assert.Equal(1, index.DeletionVectors);
        Assert.Equal(2, index.PositionDeleteFiles);
        Assert.Equal(1, index.EqualityDeleteFiles);
    }

    // A manifest whose spec has a transform this library cannot type is decoded in its writer's field order, names
    // and Avro types. Two manifests of one spec that lay the tuple out differently, with an int in one and a long
    // in the other, still hold the same partition.
    [Fact]
    public void PartitionTuples_MatchByFieldId_NotByLayout()
    {
        var specOrder = new PartitionData([
            new PartitionValue(1002, "a", IcebergType.Int, 1), new PartitionValue(1003, "b", IcebergType.String, "x")]);
        var writerOrder = new PartitionData([
            new PartitionValue(1003, "b_renamed", IcebergType.String, "x"), new PartitionValue(1002, "a", IcebergType.Long, 1L)]);

        var index = NewIndex();
        index.Add(Delete(FileContent.EqualityDeletes, "eq.parquet", seq: 5, specId: 3, partition: writerOrder));
        index.Add(Delete(FileContent.PositionDeletes, "ref.parquet", seq: 5, specId: 3, partition: writerOrder, referenced: "a.parquet"));

        Assert.Equal(["eq.parquet", "ref.parquet"], Paths(index.For(Data("a.parquet", seq: 1, specId: 3, partition: specOrder))));
    }

    [Fact]
    public void APartitionTupleMissingASpecField_IsRefused()
    {
        var partial = new PartitionData([new PartitionValue(1002, "a", IcebergType.Int, 1)]);
        Assert.Throws<InvalidDataException>(() =>
            NewIndex().Add(Delete(FileContent.EqualityDeletes, "eq.parquet", seq: 5, specId: 3, partition: partial)));
    }

    [Fact]
    public void TwoDeletionVectorsForOneFile_AreRefused()
    {
        var index = NewIndex();
        index.Add(Delete(FileContent.PositionDeletes, "dvs.puffin", seq: 5, referenced: "a.parquet", format: FileFormat.Puffin, offset: 4));
        Assert.Throws<InvalidDataException>(() =>
            index.Add(Delete(FileContent.PositionDeletes, "dvs.puffin", seq: 6, referenced: "a.parquet", format: FileFormat.Puffin, offset: 40)));
    }

    [Fact]
    public void ADeletionVectorOlderThanItsDataFile_IsRefused()
    {
        var index = NewIndex();
        index.Add(Delete(FileContent.PositionDeletes, "dvs.puffin", seq: 3, referenced: "a.parquet", format: FileFormat.Puffin, offset: 4));
        Assert.Throws<InvalidDataException>(() => index.For(Data("a.parquet", seq: 4)));
    }

    [Fact]
    public void AFileScopedDeleteOfAnotherPartition_IsRefused()
    {
        var index = NewIndex();
        index.Add(Delete(FileContent.PositionDeletes, "ref.parquet", seq: 5, partition: Part(1), referenced: "a.parquet"));
        Assert.Throws<InvalidDataException>(() => index.For(Data("a.parquet", seq: 1)));
    }
}
