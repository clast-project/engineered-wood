// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.IO;
using EngineeredWood.Parquet;

namespace EngineeredWood.Tests.Parquet;

/// <summary>The two writers that take a <c>DeclareSchema</c>, which share its contract (#1110).</summary>
public enum DeclaringWriterKind { File, Buffered }

/// <summary>
/// <see cref="ParquetFileWriter"/> or <see cref="BufferedParquetWriter"/> behind one surface, so that a test of
/// <c>DeclareSchema</c> runs as a theory over both rather than as two copies.
/// </summary>
internal sealed class DeclaringWriter : IAsyncDisposable
{
    private readonly ParquetFileWriter? _file;
    private readonly BufferedParquetWriter? _buffered;

    public DeclaringWriter(DeclaringWriterKind kind, ISequentialFile file, ParquetWriteOptions? options = null)
    {
        if (kind == DeclaringWriterKind.File)
            _file = new ParquetFileWriter(file, ownsFile: false, options);
        else
            _buffered = new BufferedParquetWriter(file, ownsFile: false, options);
    }

    public static TheoryData<DeclaringWriterKind> Kinds() =>
        new() { DeclaringWriterKind.File, DeclaringWriterKind.Buffered };

    public void DeclareSchema(Apache.Arrow.Schema schema)
    {
        if (_file is not null)
            _file.DeclareSchema(schema);
        else
            _buffered!.DeclareSchema(schema);
    }

    /// <summary>A row group of <see cref="ParquetFileWriter"/>, an append to <see cref="BufferedParquetWriter"/>.</summary>
    public ValueTask WriteAsync(RecordBatch batch) =>
        _file is not null ? _file.WriteRowGroupAsync(batch) : _buffered!.AppendAsync(batch);

    public ValueTask CloseAsync() => _file is not null ? _file.CloseAsync() : _buffered!.CloseAsync();

    public ValueTask DisposeAsync() => _file is not null ? _file.DisposeAsync() : _buffered!.DisposeAsync();
}
