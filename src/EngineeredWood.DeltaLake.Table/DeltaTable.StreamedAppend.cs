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
        // The identity columns, with their marks as the append started; and each one's mark after the values written,
        // which is past every one of them, as a committing write's would be (IdentityColumnWriter.ProcessBatch).
        private readonly Dictionary<string, IdentityColumnConfig> _identity = new(StringComparer.Ordinal);
        private readonly Dictionary<string, long> _marks = new(StringComparer.Ordinal);
        // Each identity column's logical name, by the physical name the written batch carries it under.
        private readonly Dictionary<string, string> _identityByPhysical = new(StringComparer.Ordinal);

        internal StreamedAppend(DeltaTable table, Snapshot.Snapshot snapshot, bool identityValuesPreGenerated)
        {
            CommitSchemaValidation.EnsureNoVoidForDataWrite(snapshot.Schema);
            _table = table;
            _snapshot = snapshot;
            IdentityValuesPreGenerated = identityValuesPreGenerated;
            _mappingMode = ColumnMapping.GetMode(snapshot.Metadata.Configuration);
            foreach (var field in snapshot.Schema.Fields)
            {
                if (IdentityColumn.GetConfig(field) is { } config)
                {
                    _identity[field.Name] = config;
                    _identityByPhysical[ColumnMapping.GetPhysicalName(field, _mappingMode)] = field.Name;
                    if (config.HighWaterMark is { } mark)
                        _marks[field.Name] = mark;
                }
            }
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

        /// <summary>The snapshot this append was started against: the transaction's base with what it staged before.</summary>
        public Snapshot.Snapshot Snapshot => _snapshot;

        /// <summary>Whether the caller supplies identity-column values, so the adds are staged as such.</summary>
        public bool IdentityValuesPreGenerated { get; }

        /// <summary>
        /// Advances the identity marks past the values of a batch now written: <see cref="Prepare"/>'s
        /// <c>IdentityExtremes</c> for it.
        /// </summary>
        public void AdvanceIdentityMarks(IReadOnlyDictionary<string, long>? extremes)
        {
            if (extremes is null)
                return;
            foreach (var kv in extremes)
            {
                var config = _identity[kv.Key];
                _marks[kv.Key] = _marks.TryGetValue(kv.Key, out long mark)
                    ? (config.Step > 0 ? Math.Max(mark, kv.Value) : Math.Min(mark, kv.Value))
                    : kv.Value;
            }
        }

        /// <summary>
        /// The <c>metaData</c> action recording the identity marks the values written leave, or null when they leave
        /// every mark where it was. Built on the metadata this append was started against, which carries what the
        /// transaction staged before it (a merged schema, earlier marks), so it supersedes that action rather than
        /// dropping it.
        /// </summary>
        public Actions.MetadataAction? IdentityMetadata()
        {
            var advanced = new Dictionary<string, long>(StringComparer.Ordinal);
            foreach (var kv in _marks)
            {
                if (_identity[kv.Key].HighWaterMark != kv.Value)
                    advanced[kv.Key] = kv.Value;
            }
            return advanced.Count == 0 ? null : _table.BuildIdentityMetadataAction(advanced, _snapshot.Metadata);
        }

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
        /// as their statistics describe them (<c>Stats</c>), with the furthest value along its step each identity
        /// column holds (<c>IdentityExtremes</c>, null when none). Null for an empty batch, which is still checked.
        /// </summary>
        public (RecordBatch Write, RecordBatch Stats, IReadOnlyDictionary<string, long>? IdentityExtremes)? Prepare(
            RecordBatch batch)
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
            return (writeBatch, physicalBatch, IdentityExtremes(physicalBatch));
        }

        // Per identity column the batch holds, its furthest non-null value along the column's step, by logical name. Read
        // from the batch as written, whose columns the physical rename has bound (logical name first, then physical), so
        // the values counted are the ones the file holds whichever name the caller supplied a column under (#1234 review).
        private Dictionary<string, long>? IdentityExtremes(RecordBatch physicalBatch)
        {
            if (_identity.Count == 0)
                return null;
            Dictionary<string, long>? extremes = null;
            var fields = physicalBatch.Schema.FieldsList;
            for (int i = 0; i < fields.Count; i++)
            {
                if (_identityByPhysical.TryGetValue(fields[i].Name, out string? name)
                    && physicalBatch.Column(i) is Int64Array values
                    && IdentityColumn.FindExplicitHighWaterMark(values, _identity[name].Step) is { } extreme)
                {
                    (extremes ??= new Dictionary<string, long>(StringComparer.Ordinal))[name] = extreme;
                }
            }
            return extremes;
        }

        /// <summary>Deletes the files <paramref name="written"/> names, best-effort, and forgets them.</summary>
        public ValueTask DeleteWrittenFilesAsync(WrittenFileLedger written) =>
            _table.DeleteWrittenFilesAsync(written, CancellationToken.None);
    }
}
