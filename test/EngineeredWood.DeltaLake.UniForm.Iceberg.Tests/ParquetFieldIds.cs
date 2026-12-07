// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

using Apache.Arrow;
using EngineeredWood.IO.Local;

/// <summary>Rewrites a table's data files as a writer that writes no Parquet field ids would have left them.</summary>
internal static class ParquetFieldIds
{
    /// <summary>Every data file of the table under <paramref name="root"/> (not the Iceberg metadata), rewritten with
    /// the same physical column names and rows but no field ids. Returns how many were rewritten. The Delta reader
    /// refuses them afterwards, as their sizes changed; Iceberg readers take sizes from the files.</summary>
    public static async Task<int> StripAsync(string root)
    {
        int rewritten = 0;
        foreach (string file in Directory.EnumerateFiles(root, "*.parquet", SearchOption.AllDirectories)
                     .Where(f => !f.Contains(Path.DirectorySeparatorChar + "metadata" + Path.DirectorySeparatorChar)))
        {
            await StripFileAsync(file);
            rewritten++;
        }

        return rewritten;
    }

    private static async Task StripFileAsync(string path)
    {
        var batches = new List<RecordBatch>();
        var local = new LocalTableFileSystem(Path.GetDirectoryName(path)!);
        string name = Path.GetFileName(path);
        using (var reader = new EngineeredWood.Parquet.ParquetFileReader(await local.OpenReadAsync(name), ownsFile: true))
        {
            await foreach (var batch in reader.ReadAllAsync())
                batches.Add(batch);
        }
        var schema = new Apache.Arrow.Schema(
            batches[0].Schema.FieldsList.Select(f => new Field(f.Name, f.DataType, f.IsNullable)).ToList(), null);
        Assert.DoesNotContain(schema.FieldsList, f => f.HasMetadata);
        Assert.Contains(batches[0].Schema.FieldsList, f => f.HasMetadata && f.Metadata.ContainsKey("PARQUET:field_id"));
        File.Delete(path);
        // Nor an ARROW:schema: the batches carry the narrow decimal types EW's reader produces (Decimal64 for an
        // INT64 decimal), which pyarrow would then read the file as, and pyiceberg 0.12 refuses decimal64. Booleans
        // PLAIN, as the table writer writes an IcebergCompat table's (Iceberg Java's vectorized reader refuses RLE).
        await using var writer = new EngineeredWood.Parquet.ParquetFileWriter(
            await local.CreateAsync(name),
            options: new EngineeredWood.Parquet.ParquetWriteOptions
            {
                WriteArrowSchema = false,
                BooleanEncoding = EngineeredWood.Parquet.BooleanEncoding.Plain,
            });
        foreach (var batch in batches)
            await writer.WriteBatchAsync(new RecordBatch(schema, Enumerable.Range(0, batch.ColumnCount).Select(batch.Column), batch.Length));
        await writer.CloseAsync();
    }
}
