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
    /// returns null when the options enable no shredding. A null entry records a column inference left unshredded, kept
    /// in whatever form it arrives; an explicit <see cref="ShredSchema.Unshredded"/> (from the options or the inference
    /// hook) is a layout, which reassembles an already-shredded input. A writer decides once, from its first batch, and
    /// reuses the decision for the rest of the file. The decision
    /// reads the batch's first <see cref="ParquetWriteOptions.VariantShredSampleRows"/> rows, or all of them.
    /// </summary>
    internal static Dictionary<string, VariantShredLayout?>? Decide(RecordBatch batch, ParquetWriteOptions options)
    {
        if (!options.MayShredVariants)
            return null; // shredding disabled

        int sampleRows = Math.Min(batch.Length, options.VariantShredSampleRows ?? batch.Length);
        var decisions = new Dictionary<string, VariantShredLayout?>(StringComparer.Ordinal);
        for (int i = 0; i < batch.ColumnCount; i++)
        {
            if (batch.Column(i) is not VariantArray variant)
                continue;

            string name = batch.Schema.FieldsList[i].Name;
            var sample = sampleRows == variant.Length
                ? variant
                : new VariantArray(variant.VariantType, Apache.Arrow.ArrowArrayFactory.Slice(variant.StorageArray, 0, sampleRows));
            ShredSchema? schema;
            if (options.VariantShredSchemas is not null
                && options.VariantShredSchemas.TryGetValue(name, out var declared))
                schema = declared; // an explicit layout shreds even where inference would decline
            else if (options.VariantShredSchemaInference is not null)
                schema = options.VariantShredSchemaInference(name, sample);
            else if (options.ShredVariants is not null)
                schema = VariantShredding.InferSchema(sample, options.ShredVariants);
            else
                schema = null;

            if (schema is null)
            {
                decisions[name] = null;
                continue;
            }

            // Only a decimal's precision and scale are read off the sample: decode it only for a layout that has one.
            if (VariantShredLayout.NeedsSample(schema))
            {
                var (values, isNull, anyNull) = VariantShredding.Decode(sample);
                decisions[name] = VariantShredLayout.For(schema, values, anyNull ? isNull : default);
            }
            else
            {
                decisions[name] = VariantShredLayout.For(schema, [], default);
            }
        }

        return decisions;
    }

    /// <summary>
    /// Replaces each variant column that has a shred layout in <paramref name="decisions"/> with its shredded form,
    /// rebuilding the batch's schema to match — the storage struct gains a <c>typed_value</c> child, so the Arrow
    /// field type changes with it. Returns the same batch when nothing is shredded.
    /// </summary>
    internal static RecordBatch Apply(RecordBatch batch, Dictionary<string, VariantShredLayout?>? decisions)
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
            if (!decisions.TryGetValue(field.Name, out var layout) || layout is null)
                continue;
            // An explicit unshredded layout: an already-shredded input is reassembled, an unshredded one kept as is.
            bool unshredded = layout.Schema.TypedValueType == ShredType.None;
            if (unshredded && !variant.IsShredded)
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

            VariantArray shredded;
            if (unshredded)
            {
                shredded = VariantShredding.Reassemble(variant);
            }
            else
            {
                var (values, isNull, anyNull) = VariantShredding.Decode(variant);
                shredded = VariantShredding.Shred(values, anyNull ? isNull : default, layout);
            }
            columns[i] = shredded;
            fields![i] = new Field(field.Name, shredded.Data.DataType, field.IsNullable, field.Metadata);
        }

        return columns is null
            ? batch
            : new RecordBatch(
                new Apache.Arrow.Schema(fields!, batch.Schema.Metadata), columns, batch.Length);
    }
}
