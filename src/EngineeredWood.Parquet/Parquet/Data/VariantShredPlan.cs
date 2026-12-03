// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;

namespace EngineeredWood.Parquet.Data;

/// <summary>
/// The writers' variant shredding: which top-level variant columns <see cref="ParquetWriteOptions.ShredVariants"/> and
/// <see cref="ParquetWriteOptions.VariantShredSchemas"/> shred, and into what layout. Shared by
/// <see cref="ParquetFileWriter"/> and <see cref="BufferedParquetWriter"/>, which once honoured the options in one and
/// ignored them in the other (sibling-divergence audit finding #10).
/// </summary>
internal static class VariantShredPlan
{
    /// <summary>
    /// Decides which top-level variant columns of <paramref name="batch"/> are shredded and into what layout, or
    /// returns null when the options enable no shredding. A null entry records a column deliberately left unshredded,
    /// so a writer decides once, from its first batch, and reuses the decision for the rest of the file.
    /// </summary>
    internal static Dictionary<string, ShredSchema?>? Decide(RecordBatch batch, ParquetWriteOptions options)
    {
        if (options.ShredVariants is null && options.VariantShredSchemas is null)
            return null; // shredding disabled

        var decisions = new Dictionary<string, ShredSchema?>(StringComparer.Ordinal);
        for (int i = 0; i < batch.ColumnCount; i++)
        {
            if (batch.Column(i) is not VariantArray variant)
                continue;

            string name = batch.Schema.FieldsList[i].Name;
            if (options.VariantShredSchemas is not null
                && options.VariantShredSchemas.TryGetValue(name, out var declared))
            {
                decisions[name] = declared; // an explicit layout shreds even where inference would decline
                continue;
            }

            decisions[name] = options.ShredVariants is null
                ? null
                : VariantShredding.InferSchema(variant, options.ShredVariants);
        }

        return decisions;
    }

    /// <summary>
    /// Replaces each variant column that has a shred layout in <paramref name="decisions"/> with its shredded form,
    /// rebuilding the batch's schema to match — the storage struct gains a <c>typed_value</c> child, so the Arrow
    /// field type changes with it. Returns the same batch when nothing is shredded.
    /// </summary>
    internal static RecordBatch Apply(RecordBatch batch, Dictionary<string, ShredSchema?>? decisions)
    {
        if (decisions is null || decisions.Count == 0)
            return batch;

        IArrowArray[]? columns = null;
        Field[]? fields = null;
        for (int i = 0; i < batch.ColumnCount; i++)
        {
            if (batch.Column(i) is not VariantArray variant)
                continue;

            var field = batch.Schema.FieldsList[i];
            if (!decisions.TryGetValue(field.Name, out var schema) || schema is null)
                continue;

            if (columns is null)
            {
                columns = new IArrowArray[batch.ColumnCount];
                fields = new Field[batch.ColumnCount];
                for (int j = 0; j < batch.ColumnCount; j++)
                {
                    columns[j] = batch.Column(j);
                    fields[j] = batch.Schema.FieldsList[j];
                }
            }

            var shredded = VariantShredding.Shred(variant, schema);
            columns[i] = shredded;
            fields![i] = new Field(field.Name, shredded.Data.DataType, field.IsNullable, field.Metadata);
        }

        return columns is null
            ? batch
            : new RecordBatch(
                new Apache.Arrow.Schema(fields!, batch.Schema.Metadata), columns, batch.Length);
    }
}
