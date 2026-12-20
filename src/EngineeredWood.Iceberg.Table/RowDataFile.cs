// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// A data file in a format read row by row from its start (Avro, ORC), as Arrow batches whose fields carry the
/// Iceberg field ids the file gives them, under <see cref="IcebergArrowSchema.FieldIdKey"/>.
/// </summary>
internal interface IRowDataFile : IAsyncDisposable
{
    /// <summary>The file's top-level columns, with their ids, as <see cref="ReadAsync"/> types them.</summary>
    Apache.Arrow.Schema Schema { get; }

    /// <summary>
    /// Every row of the file, in order, as batches of the top-level <paramref name="columns"/> (names of
    /// <see cref="Schema"/>'s fields, in its order). With no columns, batches of no columns, which say only how many rows
    /// there are.
    /// </summary>
    IAsyncEnumerable<RecordBatch> ReadAsync(IReadOnlyList<string> columns, CancellationToken cancellationToken);
}

/// <summary>Helpers the row-wise formats share.</summary>
internal static class RowDataFiles
{
    /// <summary><paramref name="field"/> with <paramref name="id"/> as its field id, when there is one.</summary>
    public static Field WithId(Field field, int? id) =>
        id is { } value
            ? new Field(
                field.Name, field.DataType, field.IsNullable,
                [new KeyValuePair<string, string>(
                    IcebergArrowSchema.FieldIdKey, value.ToString(System.Globalization.CultureInfo.InvariantCulture))])
            : field;

    /// <summary>
    /// <paramref name="data"/> as values of <paramref name="type"/>, which has the same layout at every level: only the
    /// types (their fields' names, ids and nullability, or a list of key-value structs as a map) differ. The buffers
    /// move to the result; <paramref name="data"/> must not be disposed after.
    /// </summary>
    public static ArrayData Retype(ArrayData data, A.IArrowType type)
    {
        ArrayData[] children = type switch
        {
            A.StructType s => data.Children.Select((c, i) => Retype(c, s.Fields[i].DataType)).ToArray(),
            A.MapType m => [Retype(data.Children[0], m.KeyValueType)],
            A.ListType l => [Retype(data.Children[0], l.ValueDataType)],
            _ => data.Children,
        };
        return new ArrayData(type, data.Length, data.NullCount, data.Offset, data.Buffers, children, data.Dictionary);
    }

    /// <summary>
    /// <paramref name="batch"/>'s columns as <paramref name="schema"/>'s fields (see <see cref="Retype(ArrayData, A.IArrowType)"/>). Takes over
    /// <paramref name="batch"/>.
    /// </summary>
    public static RecordBatch Retype(RecordBatch batch, Apache.Arrow.Schema schema)
    {
        var columns = new IArrowArray[batch.ColumnCount];
        for (int i = 0; i < columns.Length; i++)
            columns[i] = ArrowArrayFactory.BuildArray(Retype(batch.Column(i).Data, schema.FieldsList[i].DataType));
        return new RecordBatch(schema, columns, batch.Length);
    }
}
