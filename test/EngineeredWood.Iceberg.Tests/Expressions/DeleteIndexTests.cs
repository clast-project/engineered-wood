// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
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

    // The key columns of the equality-delete range tests.
    private const int IdKey = 1, DoubleKey = 2, StringKey = 3, RequiredKey = 4, StructKey = 5;

    private static readonly NestedField[] Fields =
    [
        new(IdKey, "id", IcebergType.Int, false),
        new(DoubleKey, "f", IcebergType.Double, false),
        new(StringKey, "s", IcebergType.String, false),
        new(RequiredKey, "r", IcebergType.Int, true),
        new(StructKey, "st", new StructType([new NestedField(6, "a", IcebergType.Int, false)]), false),
    ];

    private static DeleteIndex NewIndex() =>
        new(id => new[] { Unpartitioned, ByPart, VoidOnly, TwoFields }.FirstOrDefault(s => s.SpecId == id),
            id => Fields.FirstOrDefault(f => f.Id == id));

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
    // ── Equality-delete key ranges (Java's canContainEqDeletesForFile) ──

    /// <summary>
    /// A file whose only metrics are column <paramref name="key"/>'s: its bounds (as planning decodes them), and its
    /// null, value and NaN counts, each left out when null.
    /// </summary>
    private static DataFile Metrics(
        FileContent content, int key, object? lower, object? upper, long? nulls, long? values, long? nans) => new()
    {
        Content = content, FilePath = content == FileContent.Data ? "data.parquet" : "eq.parquet",
        RecordCount = 10, FileSizeInBytes = 100,
        EqualityIds = content == FileContent.EqualityDeletes ? [key] : null,
        ColumnLowerBounds = lower is null ? null : new Dictionary<int, LiteralValue> { [key] = Literal(lower) },
        ColumnUpperBounds = upper is null ? null : new Dictionary<int, LiteralValue> { [key] = Literal(upper) },
        NullValueCounts = nulls is { } n ? new Dictionary<int, long> { [key] = n } : null,
        ValueCounts = values is { } v ? new Dictionary<int, long> { [key] = v } : null,
        NanValueCounts = nans is { } nn ? new Dictionary<int, long> { [key] = nn } : null,
    };

    private static LiteralValue Literal(object value) => value switch
    {
        int i => LiteralValue.Of(i),
        double d => LiteralValue.Of(d),
        string s => LiteralValue.Of(s),
        _ => throw new ArgumentException(value.GetType().Name),
    };

    private static DataFile Data(int key, object? lower, object? upper, long? nulls = 0, long? values = 10, long? nans = 0) =>
        Metrics(FileContent.Data, key, lower, upper, nulls, values, nans);

    private static DataFile EqDelete(int key, object? lower, object? upper, long? nulls = 0, long? values = 10, long? nans = 0) =>
        Metrics(FileContent.EqualityDeletes, key, lower, upper, nulls, values, nans);

    [Theory]
    [InlineData(0, 9, 100, 105, false)]   // the deleted keys lie above the data
    [InlineData(100, 109, 0, 9, false)]   // and below it
    [InlineData(0, 100, 100, 105, true)]  // ranges that touch overlap
    [InlineData(0, 200, 100, 105, true)]
    public void AnEqualityDelete_AppliesOnlyWhereTheKeyRangesOverlap(int dataLow, int dataHigh, int delLow, int delHigh, bool applies) =>
        Assert.Equal(applies, NewIndex().CanContainEqualityDeletes(Data(IdKey, dataLow, dataHigh), EqDelete(IdKey, delLow, delHigh)));

    [Fact]
    public void TheIndex_LeavesOffAnEqualityDeleteWhoseKeysCannotOverlap()
    {
        var index = NewIndex();
        index.Add(new TrackedFile(EqDelete(IdKey, 100, 105), 0, 5));

        Assert.Empty(index.For(new TrackedFile(Data(IdKey, 0, 9), 0, 1)));
        Assert.Equal(["eq.parquet"], Paths(index.For(new TrackedFile(Data(IdKey, 0, 200), 0, 1))));
    }

    [Fact]
    public void AMissingBound_ProvesNothing()
    {
        var index = NewIndex();
        Assert.True(index.CanContainEqualityDeletes(Data(IdKey, null, null), EqDelete(IdKey, 100, 105)));
        Assert.True(index.CanContainEqualityDeletes(Data(IdKey, 0, 9), EqDelete(IdKey, 100, null)));
    }

    [Fact]
    public void Nulls_DecideWhereTheBoundsCannot()
    {
        var index = NewIndex();
        // All-null data, deletes with no null: nothing to delete. With a null among the deletes, a null deletes a null.
        Assert.False(index.CanContainEqualityDeletes(Data(IdKey, null, null, nulls: 10), EqDelete(IdKey, 100, 105)));
        Assert.True(index.CanContainEqualityDeletes(Data(IdKey, null, null, nulls: 10), EqDelete(IdKey, 100, 105, nulls: 1)));
        // Only null keys deleted, no null in the data.
        Assert.False(index.CanContainEqualityDeletes(Data(IdKey, 0, 9), EqDelete(IdKey, null, null, nulls: 10)));
        // Both hold nulls: the ranges are not consulted.
        Assert.True(index.CanContainEqualityDeletes(Data(IdKey, 0, 9, nulls: 1), EqDelete(IdKey, 100, 105, nulls: 1)));
        // A missing null count may hide a null on both sides.
        Assert.True(index.CanContainEqualityDeletes(Data(IdKey, 0, 9, nulls: null), EqDelete(IdKey, 100, 105, nulls: null)));
    }

    [Fact]
    public void ARequiredKey_HoldsNoNull_WhateverTheCountsSay()
    {
        var index = NewIndex();
        Assert.False(index.CanContainEqualityDeletes(
            Data(RequiredKey, 0, 9, nulls: null), EqDelete(RequiredKey, 100, 105, nulls: null)));
    }

    [Fact]
    public void ADoubleKey_ThatMayBeNaNOnBothSides_IsNotRuledOutByItsRange()
    {
        // Bounds leave NaN out, and a NaN key deletes a NaN row. Java rules this pair out; that is unsound.
        var index = NewIndex();
        Assert.True(index.CanContainEqualityDeletes(Data(DoubleKey, 0.0, 9.0, nans: 1), EqDelete(DoubleKey, 100.0, 105.0, nans: 1)));
        Assert.True(index.CanContainEqualityDeletes(Data(DoubleKey, 0.0, 9.0, nans: null), EqDelete(DoubleKey, 100.0, 105.0, nans: null)));
        // NaN on one side only cannot meet a NaN on the other.
        Assert.False(index.CanContainEqualityDeletes(Data(DoubleKey, 0.0, 9.0, nans: 1), EqDelete(DoubleKey, 100.0, 105.0, nans: 0)));
        Assert.False(index.CanContainEqualityDeletes(Data(DoubleKey, 0.0, 9.0, nans: 0), EqDelete(DoubleKey, 100.0, 105.0, nans: null)));
    }

    [Fact]
    public void TruncatedStringBounds_StillBoundTheirValues()
    {
        // truncate(16): "prefix-long-string-3" has lower bound "prefix-long-stri" and upper bound "prefix-long-strj".
        var index = NewIndex();
        var data = Data(StringKey, "prefix-long-stri", "prefix-long-strj");
        Assert.True(index.CanContainEqualityDeletes(data, EqDelete(StringKey, "prefix-long-stri", "prefix-long-strj")));
        Assert.False(index.CanContainEqualityDeletes(data, EqDelete(StringKey, "row100", "row109")));
        Assert.False(index.CanContainEqualityDeletes(data, EqDelete(StringKey, "prefix-long-strk", "prefix-long-strz")));
    }

    [Fact]
    public void AStringKey_ComparesByCodePoint()
    {
        // U+FF5E sorts below U+1F600 by code point (and UTF-8 byte), above it by UTF-16 code unit.
        var index = NewIndex();
        Assert.False(index.CanContainEqualityDeletes(Data(StringKey, "\uFF5E", "\uFF5E"), EqDelete(StringKey, "\U0001F600", "\U0001F600")));
        Assert.True(index.CanContainEqualityDeletes(Data(StringKey, "\uFF5E", "\U0001F600"), EqDelete(StringKey, "\U0001F600", "\U0001F600")));
    }

    [Fact]
    public void ANestedOrUnknownKey_ProvesNothing()
    {
        var index = NewIndex();
        Assert.True(index.CanContainEqualityDeletes(Data(StructKey, 0, 9), EqDelete(StructKey, 100, 105)));
        Assert.True(index.CanContainEqualityDeletes(Data(99, 0, 9), EqDelete(99, 100, 105)));
    }

    [Fact]
    public void BoundsThatCannotBeComparedExactly_ProveNothing()
    {
        var index = NewIndex();
        Assert.True(index.CanContainEqualityDeletes(Data(IdKey, "a", "b"), EqDelete(IdKey, 100, 105)));
    }

    [Fact]
    public void ARequiredKeyInsideAnOptionalStruct_MayBeNull()
    {
        // st is optional and st.a required: a row whose st is null has a null key. Data keys [null, 1] and delete
        // keys [null, 100] have disjoint non-null bounds, but the null deletes the null.
        var schema = new Schema(0, [
            new NestedField(1, "st", new StructType([new NestedField(2, "a", IcebergType.Int, true)]), false),
            new NestedField(3, "rs", new StructType([new NestedField(4, "b", IcebergType.Int, true)]), true),
        ]);
        var fields = EngineeredWood.Iceberg.Expressions.TableScan.FieldLookup([schema]);
        Assert.False(fields(2)!.IsRequired);
        Assert.True(fields(4)!.IsRequired);

        var index = new DeleteIndex(_ => Unpartitioned, fields);
        Assert.True(index.CanContainEqualityDeletes(
            Data(2, 1, 1, nulls: 1, values: 2), EqDelete(2, 100, 100, nulls: 1, values: 2)));
        // Under required parents a required key holds no null, so the ranges decide.
        Assert.False(index.CanContainEqualityDeletes(
            Data(4, 1, 1, nulls: null), EqDelete(4, 100, 100, nulls: null)));
    }
}
