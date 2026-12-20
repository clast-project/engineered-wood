// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// A data file in a format read row by row from its start (Avro, ORC). Its batches are read as the format's reader
/// decodes them, and <see cref="Conform"/> then gives them the types of <see cref="Schema"/>, whose fields carry the
/// Iceberg field ids the file gives them under <see cref="IcebergArrowSchema.FieldIdKey"/>. The two steps are apart so
/// that a reader can drop deleted rows in between: a deleted row's value is then never converted or checked.
/// </summary>
internal interface IRowDataFile : IAsyncDisposable
{
    /// <summary>The file's top-level columns, with their ids, as <see cref="Conform"/> types them.</summary>
    Apache.Arrow.Schema Schema { get; }

    /// <summary>
    /// Every row of the file, in order, as batches of the top-level <paramref name="columns"/> (names of
    /// <see cref="Schema"/>'s fields) as the format's reader decodes them, in an order of its own. With no columns,
    /// batches of no columns, which say only how many rows there are.
    /// </summary>
    IAsyncEnumerable<RecordBatch> ReadAsync(IReadOnlyList<string> columns, CancellationToken cancellationToken);

    /// <summary>
    /// A batch <see cref="ReadAsync"/> gave (or some of its rows) as <see cref="Schema"/>'s fields, columns matched by
    /// name. Takes over <paramref name="batch"/>.
    /// </summary>
    /// <exception cref="InvalidDataException">A value is not one of its Iceberg type.</exception>
    RecordBatch Conform(RecordBatch batch);
}

/// <summary>Helpers the row-wise formats share.</summary>
internal static class RowDataFiles
{
    /// <summary>
    /// Opens <paramref name="file"/>, an Avro or ORC file at <paramref name="path"/> (a data or a delete file), which
    /// the result takes over.
    /// </summary>
    public static async Task<IRowDataFile> OpenAsync(
        IRandomAccessFile file, FileFormat format, string path, CancellationToken cancellationToken) =>
        format switch
        {
            FileFormat.Avro => await AvroDataFile.OpenAsync(file, path, cancellationToken).ConfigureAwait(false),
            FileFormat.Orc => await OrcDataFile.OpenAsync(file, path, cancellationToken).ConfigureAwait(false),
            _ => throw new ArgumentOutOfRangeException(nameof(format), format, "Only Avro and ORC files are read row by row."),
        };

    /// <summary><paramref name="field"/> with <paramref name="id"/> as its field id, when there is one.</summary>
    public static Field WithId(Field field, int? id) =>
        id is { } value
            ? new Field(
                field.Name, field.DataType, field.IsNullable,
                [new KeyValuePair<string, string>(
                    IcebergArrowSchema.FieldIdKey, value.ToString(System.Globalization.CultureInfo.InvariantCulture))])
            : field;

    /// <summary>
    /// <paramref name="batch"/>'s columns, matched by name, as <paramref name="schema"/>'s fields, each by
    /// <paramref name="conform"/> (given the column's data, its field and its name). Takes over <paramref name="batch"/>:
    /// a column's buffers move to the result, or are disposed by <paramref name="conform"/> when it replaces them.
    /// </summary>
    /// <remarks>
    /// <paramref name="batch"/> is not disposed after: once every column's buffers have moved or been disposed, it
    /// owns nothing more (the Avro and ORC readers attach no memory owner to a batch), and disposing it would dispose
    /// the result's buffers a second time.
    /// </remarks>
    public static RecordBatch Conform(
        RecordBatch batch, Apache.Arrow.Schema schema, Func<ArrayData, Field, string, ArrayData> conform)
    {
        var fields = new Field[batch.ColumnCount];
        var columns = new IArrowArray[batch.ColumnCount];
        try
        {
            for (int i = 0; i < columns.Length; i++)
            {
                string name = batch.Schema.FieldsList[i].Name;
                int at = schema.GetFieldIndex(name);
                fields[i] = schema.FieldsList[at];
                columns[i] = ArrowArrayFactory.BuildArray(conform(batch.Column(i).Data, fields[i], name));
            }
        }
        catch
        {
            // The columns already conformed hold their buffers now; the rest are still the batch's.
            for (int i = 0; i < columns.Length; i++)
            {
                if (columns[i] is { } done)
                    done.Dispose();
                else
                    batch.Column(i).Dispose();
            }
            throw;
        }
        return new RecordBatch(new Apache.Arrow.Schema(fields, metadata: null), columns, batch.Length);
    }

    /// <summary>
    /// <paramref name="data"/> as values of <paramref name="type"/>, which has the same layout at every level: only the
    /// types (their fields' names, ids and nullability, a list of key-value structs as a map, a struct of a variant's
    /// <c>metadata</c> and <c>value</c> as a variant) differ. The buffers move to the result.
    /// </summary>
    public static ArrayData Retype(ArrayData data, A.IArrowType type, string path)
    {
        ArrayData[] children = type switch
        {
            Apache.Arrow.VariantType => VariantChildren(data, path),
            A.StructType s => data.Children.Select((c, i) => Retype(c, s.Fields[i].DataType, path + "." + s.Fields[i].Name)).ToArray(),
            // Before the list: Arrow's MapType is a ListType.
            A.MapType m => [Retype(data.Children[0], m.KeyValueType, path)],
            A.ListType l => [Retype(data.Children[0], l.ValueDataType, path + ".element")],
            _ => data.Children,
        };
        return new ArrayData(type, data.Length, data.NullCount, data.Offset, data.Buffers, children, data.Dictionary);
    }

    /// <summary>
    /// A variant's children, as <see cref="Apache.Arrow.VariantType.Default"/>'s storage orders them, from the file's
    /// struct of a binary <c>metadata</c> and <c>value</c>, taken by name (the spec gives them no field ids). The
    /// buffers move to the result.
    /// </summary>
    public static ArrayData[] VariantChildren(ArrayData data, string path)
    {
        var storage = (A.StructType)Apache.Arrow.VariantType.Default.StorageType;
        if (data.DataType is not A.StructType file || file.Fields.Count != storage.Fields.Count)
            throw new InvalidDataException(
                $"Field '{path}' is a variant, but the data file's variant is not a struct of binary metadata and value.");
        var children = new ArrayData[storage.Fields.Count];
        for (int i = 0; i < children.Length; i++)
        {
            int index = file.GetFieldIndex(storage.Fields[i].Name);
            if (index < 0 || file.Fields[index].DataType is not A.BinaryType)
                throw new InvalidDataException(
                    $"Field '{path}' is a variant, but the data file's variant is not a struct of binary metadata and value.");
            var child = data.Children[index];
            children[i] = new ArrayData(
                storage.Fields[i].DataType, child.Length, child.NullCount, child.Offset, child.Buffers, [], null);
        }
        return children;
    }
}
