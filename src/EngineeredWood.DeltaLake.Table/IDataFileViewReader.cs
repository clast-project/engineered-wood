// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using Apache.Arrow;

namespace EngineeredWood.DeltaLake.Table;

/// <summary>
/// One raw batch of a data file read through <see cref="IDataFileViewReader"/>, and whether the batch after it shares
/// its buffers (#1213).
/// </summary>
/// <param name="Batch">The rows, handed over as <see cref="IDataFileReader.ReadAsync"/>'s batches are.</param>
/// <param name="SharesBuffersWithNext">
/// Whether the next batch of the same read holds buffers this one holds: for example, both are views (slices taking
/// their own reference) of one row group decoded whole. A scan's memory budget then charges the run of such batches
/// once: the buffers the run's first batch holds are charged with it until the run's last batch is taken, and each
/// later batch is charged what it holds beyond them, compared by buffer.
/// <para>If unsure, say <c>false</c>. A wrong <c>false</c> costs concurrency, not safety: a shared buffer is charged
/// once per batch, as for a plain <see cref="IDataFileReader"/>. A wrong <c>true</c> costs safety: no batch is charged
/// less than it holds once it is measured, but the next batch is reserved, before it is read, as only what it adds to
/// this one. If it is in fact a new decode, the scan's memory can exceed its budget by up to that decode until it is
/// measured.</para>
/// <para>The last batch of a read ends its run, whatever it says.</para>
/// </param>
[Experimental("EWDELTA0001")]
public readonly record struct DataFileBatch(RecordBatch Batch, bool SharesBuffersWithNext = false);

/// <summary>
/// An <see cref="IDataFileReader"/> that says which of its batches share buffers (#1213), so that a parallel scan's
/// memory budget charges memory several batches share once, as it does for the built-in reader's views of a nested row
/// group. Set it on <see cref="DeltaTableOptions.DataFileReader"/> like any <see cref="IDataFileReader"/>: the table
/// reads through <see cref="ReadBatchesAsync"/> wherever it would read a scan's or a compaction's batches, and through
/// <see cref="IDataFileReader.ReadAsync"/> where it only counts rows. A reader whose batches share nothing needs only
/// <see cref="IDataFileReader"/>.
/// <para><b>Experimental</b> (<c>EWDELTA0001</c>), as <see cref="IDataFileReader"/> is.</para>
/// </summary>
[Experimental("EWDELTA0001")]
public interface IDataFileViewReader : IDataFileReader
{
    /// <summary>
    /// <see cref="IDataFileReader.ReadAsync"/>, each batch with whether the next shares its buffers. The same contract
    /// applies: raw batches in file order, deletion-vector rows included, each handed over as it is yielded. A batch
    /// that shares buffers with the next must hold its own reference to them, so that disposing either leaves the
    /// other's intact.
    /// </summary>
    IAsyncEnumerable<DataFileBatch> ReadBatchesAsync(string relativePath, IReadOnlyList<string>? physicalColumns,
                                                     CancellationToken cancellationToken);
}
