// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.DeltaLake.Schema;

namespace EngineeredWood.DeltaLake.Table;

public sealed partial class DeltaTable
{
    /// <summary>
    /// Starts an append streamed batch by batch into data files (<see cref="DeltaDataFileWriter"/>), against
    /// <paramref name="snapshot"/>: refuses a table it cannot write, and fixes what every batch is checked against
    /// and written under.
    /// </summary>
    internal StreamedAppend StartStreamedAppend(Snapshot.Snapshot snapshot, bool identityValuesPreGenerated)
    {
        ThrowIfDisposed();
        // The batches are checked here, constraints and generated columns included, so the gate need not refuse a
        // table declaring them.
        ValidateWritable(snapshot, isAppend: true, handling: WriteTimeExpressionHandling.ValidatedHere);
        if (snapshot.Metadata.PartitionColumns.Count > 0)
        {
            throw new NotSupportedException(
                "OpenDataFileWriter: the table is partitioned, and a streamed write supports only an unpartitioned "
                + "table. Use WriteAsync.");
        }
        if (Schema.IcebergCompat.GetVersion(snapshot.Metadata.Configuration) != Schema.IcebergCompatVersion.None)
        {
            throw new NotSupportedException(
                "OpenDataFileWriter: IcebergCompat tables require the committing write path (WriteAsync).");
        }
        if (!identityValuesPreGenerated && snapshot.Schema.Fields.Any(f => IdentityColumn.GetConfig(f) is not null))
        {
            throw new NotSupportedException(
                "OpenDataFileWriter: table has identity columns — generate their values first "
                + "(GenerateIdentityValues) and pass identityValuesPreGenerated, or use WriteAsync.");
        }
        return new StreamedAppend(this, snapshot, identityValuesPreGenerated);
    }

    /// <summary>
    /// One streamed append's fixed terms: the table schema its batches are checked against, and how each becomes the
    /// batch a data file holds. Each batch is checked and converted as <see cref="WriteDataFilesAsync"/> does a whole
    /// list, and also against the table's CHECK constraints and invariants, with generated columns computed, as the
    /// committing write does.
    /// </summary>
    internal sealed class StreamedAppend
    {
        private const string EntryPoint = "OpenDataFileWriter";

        private readonly DeltaTable _table;
        private readonly Snapshot.Snapshot _snapshot;
        private readonly ColumnMappingMode _mappingMode;
        private readonly IReadOnlyList<Field> _physicalTableFields;
        private readonly DeltaGeneratedColumns? _generated;
        private readonly DeltaConstraintEnforcer? _enforcer;

        internal StreamedAppend(DeltaTable table, Snapshot.Snapshot snapshot, bool identityValuesPreGenerated)
        {
            _table = table;
            _snapshot = snapshot;
            IdentityValuesPreGenerated = identityValuesPreGenerated;
            _mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
            _physicalTableFields = PhysicalArrowFields(snapshot.Schema, _mappingMode);
            // One instant for both, read when each is created and kept for every batch: read apart, a generated
            // g = CAST('now' AS TIMESTAMP) could fail CHECK (g = CAST('now' AS TIMESTAMP)) (#828 review).
            using (OperationClock.Begin())
            {
                _generated = DeltaGeneratedColumns.Create(snapshot);
                // Create parses, so a rule this writer cannot evaluate refuses the writer before any batch.
                _enforcer = DeltaConstraintEnforcer.Create(snapshot);
            }
        }

        /// <summary>Whether the caller supplies identity-column values, so the adds are staged as such.</summary>
        public bool IdentityValuesPreGenerated { get; }

        /// <summary>Whether the table has identity columns, whose marks the values written must advance.</summary>
        public bool HasIdentityColumns => _snapshot.Schema.Fields.Any(f => IdentityColumn.GetConfig(f) is not null);

        /// <summary>Refuses a name that is not one of the table's identity columns.</summary>
        public void ThrowIfNotIdentityColumns(IEnumerable<string> names, string paramName)
        {
            foreach (string name in names)
            {
                if (!_snapshot.Schema.Fields.Any(f =>
                        string.Equals(f.Name, name, StringComparison.Ordinal) && IdentityColumn.GetConfig(f) is not null))
                {
                    throw new ArgumentException($"'{name}' is not an identity column of the table.", paramName);
                }
            }
        }

        /// <summary>
        /// The <c>metaData</c> action that records <paramref name="highWaterMarks"/>, on the metadata this append was
        /// started against: which carries what the transaction staged before it (a merged schema, earlier marks), so
        /// it supersedes that action rather than dropping it.
        /// </summary>
        public Actions.MetadataAction IdentityMetadata(IReadOnlyDictionary<string, long> highWaterMarks) =>
            _table.BuildIdentityMetadataAction(highWaterMarks, _snapshot.Metadata);

        /// <summary>A writer of this append's data files, recording each into <paramref name="written"/> before its first
        /// byte.</summary>
        public RollingDataFileWriter NewFileWriter(WrittenFileLedger written)
        {
            var snapshot = _snapshot;
            return new RollingDataFileWriter(
                _table._fs, _table._options.DataFileWriter,
                _table.DataFileWriteOptions(snapshot.Schema, _mappingMode, snapshot), _table._options.TargetFileSize,
                partitionDirectory: string.Empty, written, _table._options.CollectStats,
                _table.StatsSelection(snapshot.Schema, snapshot.Metadata),
                VariantShreddingConfig.AllowsShreddedWrites(snapshot.Protocol, snapshot.Metadata.Configuration));
        }

        /// <summary>
        /// Checks <paramref name="batch"/> and converts it to the rows a data file holds (<c>Write</c>) and the same rows
        /// as their statistics describe them (<c>Stats</c>). Null for an empty batch, which is still checked.
        /// </summary>
        public (RecordBatch Write, RecordBatch Stats)? Prepare(RecordBatch batch)
        {
            var schema = _snapshot.Schema;
            // Names and types against the batch as the caller built it, then conversion: the order of the committing
            // write path, so a type error describes what the caller supplied.
            ThrowIfDuplicateColumns(batch.Schema, schema, EntryPoint);
            ThrowIfUndeclaredColumns([batch], schema, EntryPoint);
            if (!_table.HostOwnsBytes)
                ThrowIfMistypedColumns([batch], schema, EntryPoint);
            batch = _table.NormalizeUnlessHostOwnsBytes(batch);
            SchemaConverter.ThrowIfUnwritableType(batch.Schema, convertibleTypesAllowed: _table.HostOwnsBytes);

            if (batch.Length == 0)
            {
                // As the committing write asks of an empty batch: still refuses a rule that cannot be evaluated.
                _enforcer?.Validate(batch);
                return null;
            }

            // Generated columns first, because a CHECK constraint may reference one.
            if (_generated is not null)
                batch = _generated.Apply(batch);
            _enforcer?.Validate(batch);
            DeltaNotNullEnforcer.Validate(batch, schema);

            // Physical names and field ids at every level, and the table's nullability, so batches that differ only in
            // their flags share a file (#651). The stats are collected over this batch, keyed physical.
            var physicalBatch = TableNullability.Apply(
                ColumnMappingRecursive.ToPhysical(batch, schema, _mappingMode), _physicalTableFields);
            var writeBatch = _table._options.EmitVariantLogicalType
                ? physicalBatch
                : VariantColumnCoercion.StripAnnotation(physicalBatch);
            return (writeBatch, physicalBatch);
        }

        /// <summary>Deletes the files <paramref name="written"/> names, best-effort, and forgets them.</summary>
        public ValueTask DeleteWrittenFilesAsync(WrittenFileLedger written) =>
            _table.DeleteWrittenFilesAsync(written, CancellationToken.None);
    }
}
