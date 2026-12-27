// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.TableFormat;

namespace EngineeredWood.DeltaLake.Table;

/// <summary>
/// The <see cref="DeltaFormatException.ErrorCode"/> values raised by the table layer.
/// </summary>
/// <remarks>
/// <para>The companion to <see cref="DeltaErrorCodes"/> in the log layer. They share one flat
/// namespace of string values on purpose: a consumer switches on <c>ErrorCode</c> once, without
/// caring which assembly raised it, and the log layer does not have to know that this one exists.
/// That is the property an enum could not have given — it would have forced these conditions into
/// the log layer's type or handed callers two unrelated enums to switch on.</para>
///
/// <para>Names follow the same rules: delta-spark's verbatim where the condition genuinely
/// corresponds (verified against <c>error/delta-error-classes.json</c> in delta-spark 4.0.0), ours
/// otherwise, and semantically equivalent throw sites share a code. Nine codes cover seventeen
/// sites; the eighteenth is <see cref="DeltaTableNotFoundException"/>, which the log layer already
/// defines.</para>
///
/// <para>A caveat worth knowing when catching these. Several are really CALLER errors — asking to
/// repartition without a full overwrite, naming a column that is not in the table — and in a
/// green-field API would be <see cref="ArgumentException"/> rather than
/// <see cref="DeltaFormatException"/>. They are left as-is because changing the exception type is
/// breaking; the code at least lets a caller tell "you asked for something impossible" from "this
/// table is unreadable", which the type alone did not.</para>
/// </remarks>
public static class DeltaTableErrorCodes
{
    // ── Table configuration conflicts ──

    /// <summary>
    /// A table declares both clustering columns and partition columns, which are mutually exclusive.
    /// </summary>
    /// <remarks>
    /// No delta-spark equivalent. Its <c>DELTA_CLUSTERING_WITH_PARTITION_PREDICATE</c> and
    /// <c>DELTA_CLUSTERING_REPLACE_TABLE_WITH_PARTITIONED_TABLE</c> are different situations —
    /// OPTIMIZE predicates and REPLACE TABLE respectively — so neither name is honest here.
    /// </remarks>
    public const string ClusteringWithPartitioning = "DELTA_CLUSTERING_WITH_PARTITIONING";

    /// <summary>
    /// A <c>delta.feature.clustering</c> table property: the clustering feature is declared by creating the table
    /// with clustering columns, which also records which columns those are.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CREATE_TABLE_SET_CLUSTERING_TABLE_FEATURE_NOT_ALLOWED</c>, measured on
    /// 4.0.0.</remarks>
    public const string ClusteringFeatureViaProperty = "DELTA_CREATE_TABLE_SET_CLUSTERING_TABLE_FEATURE_NOT_ALLOWED";

    /// <summary>
    /// A <c>delta.feature.&lt;name&gt;</c> table property whose value is not <c>supported</c> (or <c>enabled</c>,
    /// which Spark also accepts).
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_UNSUPPORTED_FEATURE_STATUS</c>, measured on 4.0.0.</remarks>
    public const string UnsupportedFeatureStatus = "DELTA_UNSUPPORTED_FEATURE_STATUS";

    /// <summary>
    /// A <c>delta.feature.&lt;name&gt;</c> table property naming no feature this implementation can write, or a
    /// <c>delta.feature.*</c> key in a caller-supplied <c>metaData</c> action, where it would be stored as a plain
    /// property and declare nothing.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_UNSUPPORTED_FEATURES_IN_CONFIG</c>, measured on 4.0.0 for an unknown name.
    /// Spark never stores such a key, so a <c>metaData</c> carrying one has no Spark counterpart; a host declares
    /// a feature with a <c>protocol</c> action instead.</remarks>
    public const string UnsupportedFeaturesInConfig = "DELTA_UNSUPPORTED_FEATURES_IN_CONFIG";

    /// <summary>
    /// A <c>delta.minReaderVersion</c> / <c>delta.minWriterVersion</c> table property that is not one of 1-3 / 1-7.
    /// </summary>
    /// <remarks>No delta-spark error class: Spark 4.0.0 refuses it with a bare <c>IllegalArgumentException</c>
    /// ("delta.minWriterVersion needs to be one of 1, 2, 3, 4, 5, 6, 7."), measured.</remarks>
    public const string InvalidProtocolVersionProperty = "DELTA_INVALID_PROTOCOL_VERSION_PROPERTY";

    /// <summary>
    /// A commit's <c>protocol</c> action supports fewer features than the table's protocol: it drops a feature
    /// the table supports, explicitly or as one its legacy version implies.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_INVALID_PROTOCOL_DOWNGRADE</c> / <c>ProtocolDowngradeException</c> (4.4.1
    /// bytecode), raised when <c>Protocol.canTransitionTo</c> fails for any protocol in a commit. Spark lets only
    /// DROP FEATURE remove a feature, and this library has no such operation.</remarks>
    public const string InvalidProtocolDowngrade = "DELTA_INVALID_PROTOCOL_DOWNGRADE";

    /// <summary>
    /// A caller-supplied <c>preAssignedSchema</c> cannot be used: it carries no column-mapping field
    /// ids for a table being created with column mapping, or it reuses ids the existing table has
    /// already spent.
    /// </summary>
    /// <remarks>
    /// No delta-spark equivalent — <c>preAssignedSchema</c> is an EngineeredWood affordance for hosts
    /// that write their own data files, and Spark has no corresponding entry point.
    /// </remarks>
    public const string InvalidPreAssignedSchema = "DELTA_INVALID_PREASSIGNED_SCHEMA";

    // ── Columns ──

    /// <summary>A named column is not in the table's schema.</summary>
    /// <remarks>delta-spark: <c>DELTA_COLUMN_NOT_FOUND</c> — "Unable to find the column
    /// &lt;columnName&gt; given [&lt;columnList&gt;]".</remarks>
    public const string ColumnNotFound = "DELTA_COLUMN_NOT_FOUND";

    /// <summary>
    /// A named column exists but is not one of the table's partition columns, in a position where
    /// only a partition column is meaningful.
    /// </summary>
    /// <remarks>
    /// delta-spark: <c>DELTA_INVALID_PARTITION_COLUMN</c> — "&lt;columnName&gt; is not a valid
    /// partition column in table &lt;tableName&gt;". Distinct from
    /// <see cref="ColumnNotFound"/> because the fix differs: the column is there, it is the wrong
    /// KIND of column.
    /// </remarks>
    public const string InvalidPartitionColumn = "DELTA_INVALID_PARTITION_COLUMN";

    /// <summary>
    /// A file's <c>partitionValues</c> hold NULL (JSON null, a missing key, an empty string, or the Hive
    /// sentinel for a column that is not a string) for a partition column the schema declares non-nullable.
    /// The read refuses the file rather than return a row the schema says cannot exist.
    /// </summary>
    /// <remarks>
    /// delta-spark: <c>DELTA_NOT_NULL_CONSTRAINT_VIOLATED</c> — "NOT NULL constraint violated for column:
    /// &lt;columnName&gt;". delta-spark raises it on write; the condition is the same one, found on read.
    /// </remarks>
    public const string NotNullConstraintViolated = "DELTA_NOT_NULL_CONSTRAINT_VIOLATED";

    // ── Time travel ──

    /// <summary>
    /// No commit could be resolved at or before the requested timestamp.
    /// </summary>
    /// <remarks>
    /// No delta-spark equivalent that fits. <c>DELTA_TIMESTAMP_GREATER_THAN_COMMIT</c> covers only
    /// the after-the-latest-version side, and <c>DELTA_NO_COMMITS_FOUND</c> means the log is empty.
    /// This fires on the earlier side, and also when in-commit timestamps are disabled so no
    /// timestamp can be resolved at all.
    /// </remarks>
    public const string NoCommitAtTimestamp = "DELTA_NO_COMMIT_AT_TIMESTAMP";

    // ── Writer enforcement ──

    /// <summary>
    /// The table sets <c>delta.appendOnly=true</c> and the operation would remove or change existing
    /// data.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CANNOT_MODIFY_APPEND_ONLY</c>.</remarks>
    public const string CannotModifyAppendOnly = "DELTA_CANNOT_MODIFY_APPEND_ONLY";

    /// <summary>
    /// The table declares a CHECK constraint, an invariant, or a generation expression that this
    /// writer cannot evaluate, so the write is refused rather than committing data that might
    /// violate it.
    /// </summary>
    /// <remarks>
    /// <para>No delta-spark equivalent, and the reason is instructive: Spark CAN evaluate these, so
    /// the condition does not arise there. Its <c>DELTA_GENERATED_COLUMNS_*</c> errors are about
    /// defining such expressions, not about a writer declining to honour one.</para>
    /// <para>This is a capability answer. The remedy is to write through an engine that evaluates
    /// the expression, not to change the table.</para>
    /// </remarks>
    public const string UnevaluableTableExpression = "DELTA_UNEVALUABLE_TABLE_EXPRESSION";

    /// <summary>
    /// A row being written does not satisfy a CHECK constraint or a column invariant the table
    /// declares. The whole write is refused; nothing is committed.
    /// </summary>
    /// <remarks>
    /// <para>Distinct from <see cref="UnevaluableTableExpression"/>, and the difference is the one
    /// a caller acts on: that code says we could not evaluate the rule, this one says we did and
    /// the data failed it.</para>
    /// <para>A null result violates, matching the protocol's requirement that evaluating a CHECK
    /// constraint "must return <c>true</c> for each row" — and delta-spark, whose
    /// <c>CheckConstraintsSuite</c> asserts a violation for a null-valued expression across three
    /// separate null origins.</para>
    /// <para>delta-spark's equivalent is <c>DELTA_VIOLATE_CONSTRAINT_WITH_VALUES</c>.</para>
    /// </remarks>
    public const string ConstraintViolated = "DELTA_VIOLATE_CONSTRAINT";

    /// <summary>
    /// A CHECK constraint being added is violated by rows the table already holds. Nothing is committed; the
    /// message carries the number of violating rows, a row whose expression evaluates to null among them.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_NEW_CHECK_CONSTRAINT_VIOLATION</c> — "&lt;numRows&gt; rows in
    /// &lt;tableName&gt; violate the new CHECK constraint (&lt;checkConstraint&gt;)".</remarks>
    public const string NewCheckConstraintViolation = "DELTA_NEW_CHECK_CONSTRAINT_VIOLATION";

    /// <summary>
    /// A CHECK constraint being added has the name of one the table already declares. Names compare without
    /// regard to case, as Spark stores them lower-cased.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CONSTRAINT_ALREADY_EXISTS</c>.</remarks>
    public const string ConstraintAlreadyExists = "DELTA_CONSTRAINT_ALREADY_EXISTS";

    /// <summary>
    /// A CHECK constraint being dropped is not declared by the table, and the drop did not say
    /// <c>ifExists</c>.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CONSTRAINT_DOES_NOT_EXIST</c>.</remarks>
    public const string ConstraintDoesNotExist = "DELTA_CONSTRAINT_DOES_NOT_EXIST";

    /// <summary>
    /// A CHECK constraint being added is an expression whose value is not a boolean, such as <c>id + 1</c>.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_NON_BOOLEAN_CHECK_CONSTRAINT</c>.</remarks>
    public const string NonBooleanCheckConstraint = "DELTA_NON_BOOLEAN_CHECK_CONSTRAINT";

    /// <summary>
    /// A CHECK constraint being added names a column the table does not have.
    /// </summary>
    /// <remarks>Spark's error class is the general <c>UNRESOLVED_COLUMN</c> (its <c>WITH_SUGGESTION</c> form names
    /// the columns it has); the prefix keeps it in this library's <c>DELTA_</c> namespace.</remarks>
    public const string UnresolvedColumn = "DELTA_UNRESOLVED_COLUMN";

    /// <summary>
    /// A DELETE, UPDATE, MERGE or replaceWhere condition names a column that matches more than one field once case
    /// is ignored (<c>a</c> and <c>A</c>), at the top level or inside a struct. Refused before anything is read.
    /// </summary>
    /// <remarks>Spark's error class is the general <c>AMBIGUOUS_REFERENCE</c>; the prefix keeps it in this library's
    /// <c>DELTA_</c> namespace, as for <see cref="UnresolvedColumn"/>. This library never commits such a schema
    /// (<see cref="DuplicateColumnsFound"/>), but it opens a table another engine wrote with one (#656).</remarks>
    public const string AmbiguousReference = "DELTA_AMBIGUOUS_REFERENCE";

    /// <summary>
    /// A row supplies a value for a generated column that its expression does not produce.
    /// </summary>
    /// <remarks>
    /// <para>Kept apart from <see cref="ConstraintViolated"/> because the remedy differs: a
    /// constraint violation means the data is wrong, while this usually means the caller supplied
    /// a column it should have let the table compute.</para>
    /// <para>The comparison is the protocol's — <c>(&lt;value&gt; &lt;=&gt; &lt;generation
    /// expression&gt;) IS TRUE</c>, null-safe, so two nulls agree.</para>
    /// </remarks>
    public const string GeneratedColumnMismatch = "DELTA_GENERATED_COLUMN_MISMATCH";

    // ── Schema changes ──

    /// <summary>
    /// A schema being committed has two fields in one struct whose names differ only in case.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_DUPLICATE_COLUMNS_FOUND</c>. Delta column names are
    /// case-insensitive, and Spark cannot read a table whose schema has such a pair.</remarks>
    public const string DuplicateColumnsFound = "DELTA_DUPLICATE_COLUMNS_FOUND";

    /// <summary>
    /// A <c>mergeSchema</c> write found a column whose type in the batch is wider than the table's, and the
    /// widening cannot be applied: the table does not enable <c>delta.enableTypeWidening</c>, or the column is a
    /// partition column. Nothing is written.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_MERGE_INCOMPATIBLE_DATATYPE</c> — "Failed to merge incompatible data types
    /// &lt;currentDataType&gt; and &lt;updateDataType&gt;", which Spark's schema merge raises for the same
    /// condition.</remarks>
    public const string MergeIncompatibleDataType = "DELTA_MERGE_INCOMPATIBLE_DATATYPE";

    /// <summary>
    /// A MERGE without <see cref="MergeOptions.MergeSchema"/> writes a struct whose field names differ from its
    /// column's (a field missing, extra or renamed), at any depth: a struct field, an array element, a map key or
    /// value. Refused before anything is written, even when no row reaches the clause. Fields that only come in
    /// another order are matched by name.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_UPDATE_SCHEMA_MISMATCH_EXPRESSION</c> — "Cannot cast &lt;fromType&gt; to
    /// &lt;toType&gt;. All nested columns must match.", measured on Spark 4.0 / Delta 4.0 for every such MERGE
    /// clause.</remarks>
    public const string UpdateSchemaMismatchExpression = "DELTA_UPDATE_SCHEMA_MISMATCH_EXPRESSION";

    /// <summary>
    /// A RENAME or DROP would change a column that a CHECK constraint reads, or a schema replacement
    /// would remove one.
    /// </summary>
    /// <remarks>
    /// <para>delta-spark: <c>DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE</c>. Constraints bind by NAME,
    /// so letting the change through either leaves the table unwritable (the name is gone) or, after
    /// a rename and a re-add, moves the constraint onto a different column.</para>
    /// <para>Drop the constraint first, then change the column.</para>
    /// </remarks>
    public const string ConstraintDependentColumnChange = "DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE";

    /// <summary>
    /// A <c>mergeSchema</c> write or MERGE would widen a column that a CHECK constraint reads. Nothing is written.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CONSTRAINT_DATA_TYPE_MISMATCH</c>, as Spark's schema evolution refuses it.
    /// For a value inside an array or map, a constraint reading the collection's column (<c>xs[0] &gt; 0</c>) reads
    /// it. Drop the constraint first, or cast the batch's column to the table's type.</remarks>
    public const string ConstraintDataTypeMismatch = "DELTA_CONSTRAINT_DATA_TYPE_MISMATCH";

    /// <summary>
    /// A <c>mergeSchema</c> write or MERGE would widen a column that a generated column's expression reads.
    /// Nothing is written.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH</c>. Same reach as
    /// <see cref="ConstraintDataTypeMismatch"/>.</remarks>
    public const string GeneratedColumnsDataTypeMismatch = "DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH";

    /// <summary>A generated column's expression extracts from a variant (<c>variant_get</c>, <c>v:a</c>).</summary>
    /// <remarks>delta-spark: <c>DELTA_UNSUPPORTED_EXPRESSION_GENERATED_COLUMN</c>, raised when the column is
    /// declared; here, when a write meets a table that declares one.</remarks>
    public const string UnsupportedExpressionGeneratedColumn = "DELTA_UNSUPPORTED_EXPRESSION_GENERATED_COLUMN";

    /// <summary>A generated column is of a type Delta does not generate, such as VARIANT.</summary>
    /// <remarks>delta-spark: <c>DELTA_UNSUPPORTED_DATA_TYPE_IN_GENERATED_COLUMN</c>.</remarks>
    public const string UnsupportedDataTypeInGeneratedColumn = "DELTA_UNSUPPORTED_DATA_TYPE_IN_GENERATED_COLUMN";

    /// <summary>
    /// A RENAME or DROP would change a column that a generated column's expression reads.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_GENERATED_COLUMNS_DEPENDENT_COLUMN_CHANGE</c>. Same reasoning as
    /// <see cref="ConstraintDependentColumnChange"/>: the expression binds by name.</remarks>
    public const string GeneratedColumnsDependentColumnChange =
        "DELTA_GENERATED_COLUMNS_DEPENDENT_COLUMN_CHANGE";

    /// <summary>A DROP would remove one of the table's clustering columns.</summary>
    /// <remarks>delta-spark: <c>DELTA_UNSUPPORTED_DROP_CLUSTERING_COLUMN</c>. The
    /// <c>delta.clustering</c> domain would go on naming the dropped physical column, which Spark's
    /// <c>ClusteringColumnInfo</c> crashes on. Change the clustering columns first.</remarks>
    public const string UnsupportedDropClusteringColumn = "DELTA_UNSUPPORTED_DROP_CLUSTERING_COLUMN";

    // ── Data-skipping properties ──

    /// <summary>A <c>delta.dataSkippingStatsColumns</c> value is not a list of column names.</summary>
    /// <remarks>No delta-spark error class: Spark refuses such a value with a bare
    /// <c>IllegalArgumentException</c> ("requirement failed") when the property is set. Entries are separated by
    /// commas; a part that is not a plain identifier goes in backquotes.</remarks>
    public const string InvalidDataSkippingStatsColumns = "DELTA_INVALID_DATA_SKIPPING_STATS_COLUMNS";

    /// <summary><c>delta.dataSkippingStatsColumns</c> names a partition column.</summary>
    /// <remarks>delta-spark: <c>DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_PARTITIONED_COLUMN</c>. A partition value
    /// is constant per file, so it has no statistics to skip on.</remarks>
    public const string DataSkippingPartitionColumn =
        "DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_PARTITIONED_COLUMN";

    /// <summary><c>delta.dataSkippingStatsColumns</c> names a top-level column of a type with no statistics
    /// (boolean, binary, array, map).</summary>
    /// <remarks>delta-spark: <c>DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_TYPE</c>. Spark only warns for a nested
    /// column of such a type, and so does this, by accepting it.</remarks>
    public const string DataSkippingUnsupportedType = "DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_TYPE";

    /// <summary><c>delta.dataSkippingStatsColumns</c> names one column twice, directly or through a struct that
    /// contains it.</summary>
    /// <remarks>delta-spark: <c>DELTA_DUPLICATE_DATA_SKIPPING_COLUMNS</c>.</remarks>
    public const string DuplicateDataSkippingColumns = "DELTA_DUPLICATE_DATA_SKIPPING_COLUMNS";

    /// <summary><c>delta.dataSkippingNumIndexedCols</c> is not an integer of at least -1, or
    /// <c>delta.dataSkippingStringPrefixLength</c> is not an integer of at least 0.</summary>
    /// <remarks>No delta-spark error class: Spark refuses either with a bare <c>IllegalArgumentException</c>
    /// ("requirement failed") when the property is set.</remarks>
    public const string InvalidDataSkippingProperty = "DELTA_INVALID_DATA_SKIPPING_PROPERTY";

    /// <summary>
    /// A value in a batch being written cannot be stored in its column's Delta type without guessing —
    /// a Date64 that is not a whole number of days, which the Arrow format forbids.
    /// </summary>
    /// <remarks>No delta-spark equivalent: Spark never receives Arrow data in this form. Nothing is
    /// written; fix the data or cast the column.</remarks>
    public const string UnwritableValue = "DELTA_UNWRITABLE_VALUE";

    // ── Write modes ──

    /// <summary>
    /// The requested combination of write mode and options is not valid for this table — a
    /// repartition outside a full overwrite, or a dynamic partition overwrite on an unpartitioned
    /// table or in an append-shaped call.
    /// </summary>
    /// <remarks>
    /// No delta-spark equivalent: its overwrite-mode errors (<c>DELTA_REPLACE_WHERE_IN_OVERWRITE</c>,
    /// <c>DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE</c>, …) are all phrased in terms of
    /// DataFrame writer options that EngineeredWood does not have, so borrowing one would point a
    /// reader at documentation for an API that is not this one.
    /// </remarks>
    public const string InvalidWriteMode = "DELTA_INVALID_WRITE_MODE";

    /// <summary>
    /// The data handed to a partition overwrite contains rows outside the partitions being replaced,
    /// which would silently write into partitions the caller did not name.
    /// </summary>
    /// <remarks>
    /// Not <see cref="ReplaceWhereMismatch"/>, though the condition is close: this one is about partition values
    /// named by key, not a predicate, and the code predates that one.
    /// </remarks>
    public const string DataOutsideTargetPartitions = "DELTA_DATA_OUTSIDE_TARGET_PARTITIONS";

    /// <summary>
    /// A row handed to <see cref="DeltaTable.OverwriteWhereAsync"/> does not satisfy the predicate whose rows it
    /// replaces: the predicate is false or null for it. Committing it would put a row outside the window being
    /// replaced, where the next overwrite of the same window would not remove it.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_REPLACE_WHERE_MISMATCH</c> — "Written data does not conform to partial
    /// table overwrite condition or constraint '&lt;replaceWhere&gt;'". Measured against Spark 4.0 / Delta 4.0.0
    /// for a partition-only predicate, a data-column one and a mixed one, and for a row the predicate is NULL
    /// for.</remarks>
    public const string ReplaceWhereMismatch = "DELTA_REPLACE_WHERE_MISMATCH";

    /// <summary>
    /// A write carries a column declared <c>GENERATED ALWAYS AS IDENTITY</c> (<c>allowExplicitInsert = false</c>),
    /// whose values only the table may assign. Leave the column out of the batch and the table generates it.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_IDENTITY_COLUMNS_EXPLICIT_INSERT_NOT_SUPPORTED</c> — "Providing values for
    /// GENERATED ALWAYS AS IDENTITY column &lt;colName&gt; is not supported." Measured against Spark 4.0.3 /
    /// Delta 4.0.0 (#595): the refusal is by SCHEMA, not by value — an append whose column is all NULL, an empty
    /// append, an int column, an overwrite, a replaceWhere, a MERGE <c>INSERT *</c> and a MERGE insert naming the
    /// column are all refused; only leaving the column out writes. EW used to replace the supplied value silently.
    /// </remarks>
    public const string IdentityColumnExplicitInsertNotSupported = "DELTA_IDENTITY_COLUMNS_EXPLICIT_INSERT_NOT_SUPPORTED";

    /// <summary>
    /// An UPDATE or MERGE would change the value of an identity column, of either kind (<c>GENERATED ALWAYS</c> or
    /// <c>GENERATED BY DEFAULT</c>). The table's high-water mark does not follow the new value, so a later insert
    /// would issue it again and the column would hold duplicates. Nothing is written.
    /// </summary>
    /// <remarks>
    /// <para>delta-spark: <c>DELTA_IDENTITY_COLUMNS_UPDATE_NOT_SUPPORTED</c> — "UPDATE on IDENTITY column &lt;colName&gt;
    /// is not supported." Measured against Spark 4.0.3 / Delta 4.0.0 (#654): <c>UPDATE t SET id = 5</c>, MERGE
    /// <c>UPDATE SET *</c> and MERGE <c>UPDATE SET t.id = s.id</c> are refused for both kinds.</para>
    /// <para>MERGE refuses by the columns it would set, as Spark does. <c>DeltaTable.UpdateAsync</c>'s updater returns whole rows, so it refuses by value instead: a matched row whose identity value differs from
    /// its pre-image. An updater that returns the value unchanged writes, where Spark refuses <c>SET id = id</c>.
    /// The host seams (<c>UpdateRowsAsync</c>) are not checked: the host owns the statement's semantics.</para>
    /// </remarks>
    public const string IdentityColumnUpdateNotSupported = "DELTA_IDENTITY_COLUMNS_UPDATE_NOT_SUPPORTED";

    // ── Concurrency conditions only the table layer can raise ──
    //
    // Carried by DeltaConflictException, in the same flat namespace as DeltaErrorCodes' concurrency
    // codes — a caller switches on ErrorCode once and does not care which layer named the condition.
    // These two have no delta-spark equivalent because they are about mechanisms Spark does not have.

    /// <summary>
    /// Row-level reconciliation could not absorb a concurrent commit: the same ROW was concurrently
    /// deleted or updated, or a row's file was rewritten away and its stable id could not be resolved
    /// onto the replacement.
    /// </summary>
    /// <remarks>
    /// <para>Distinct from <see cref="DeltaErrorCodes.ConcurrentDeleteDelete"/>, and the distinction is
    /// the point: delete/delete is a FILE-granularity verdict, raised because two transactions touched
    /// the same file. This is raised only after row-granularity reconciliation was attempted and
    /// failed, which means the two transactions genuinely touched the same rows. A host that treats the
    /// two as one condition loses the ability to tell "we collided on a file" from "we collided on
    /// data".</para>
    /// <para>No delta-spark equivalent: deletion-vector union and stable-id remapping across a
    /// concurrent rewrite are this library's own reconciliation, so Spark has no error class for
    /// their failure.</para>
    /// </remarks>
    public const string RowLevelConflict = "DELTA_ROW_LEVEL_CONFLICT";

    /// <summary>
    /// A snapshot-coupled commit found the table had moved off the version it was pinned to. Its
    /// actions were computed against that exact version — deletion-vector ordinals and row positions
    /// resolve against a specific active-file set — so there is no other version at which they are
    /// correct, and the commit aborts rather than rebasing.
    /// </summary>
    /// <remarks>
    /// Raised by <see cref="DeltaTable.CommitDataFilesAsync"/> when <c>expectedVersion</c> is set. The
    /// condition resembles delta-spark's <c>DELTA_CONCURRENT_WRITE</c>, which is deliberately not
    /// reused: that one leaves the staged actions valid (<see cref="ConflictRecovery.Replay"/>) and
    /// this one does not, so sharing a code would erase exactly the difference a caller needs.
    /// </remarks>
    public const string StaleTransactionSnapshot = "DELTA_STALE_TRANSACTION_SNAPSHOT";

    // ── MERGE ──

    /// <summary>
    /// A MERGE matched one target row with more than one source row, and more than one of them would act on it, so
    /// which action applies is undefined. Nothing is committed.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE</c>. As there, an unconditional
    /// matched DELETE is exempt: every candidate deletes the same row.</remarks>
    public const string MultipleSourceRowsMatchingTargetRow = "DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE";

    /// <summary>
    /// A MERGE assignment reads a column its clause cannot see: an insert reading the target row, a
    /// not-matched-by-source update reading the source row, or a column neither row has.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_MERGE_UNRESOLVED_EXPRESSION</c>, raised at analysis.</remarks>
    public const string MergeUnresolvedExpression = "DELTA_MERGE_UNRESOLVED_EXPRESSION";

    /// <summary>
    /// A value written into a column does not fit its type: a MERGE assignment of 3000000000 to an <c>int</c>
    /// column, or of 123456789012.5 to a <c>decimal(10,2)</c> one. Nothing is committed.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CAST_OVERFLOW_IN_TABLE_WRITE</c>, where a bare cast says
    /// <c>CAST_OVERFLOW</c>.</remarks>
    public const string CastOverflowInTableWrite = "DELTA_CAST_OVERFLOW_IN_TABLE_WRITE";

    // ── RESTORE ──

    /// <summary>
    /// A RESTORE named a version the table cannot be read at: newer than its latest, negative, or older than the
    /// oldest version its log can still reconstruct. Nothing is committed.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CANNOT_RESTORE_TABLE_VERSION</c>, with the same message.</remarks>
    public const string CannotRestoreTableVersion = "DELTA_CANNOT_RESTORE_TABLE_VERSION";

    /// <summary>A RESTORE named a timestamp before the table's oldest readable version. Nothing is committed.</summary>
    /// <remarks>delta-spark: <c>DELTA_CANNOT_RESTORE_TIMESTAMP_EARLIER</c>.</remarks>
    public const string CannotRestoreTimestampEarlier = "DELTA_CANNOT_RESTORE_TIMESTAMP_EARLIER";

    /// <summary>A RESTORE named a timestamp after the table's latest commit. Nothing is committed.</summary>
    /// <remarks>delta-spark: <c>DELTA_CANNOT_RESTORE_TIMESTAMP_GREATER</c>.</remarks>
    public const string CannotRestoreTimestampGreater = "DELTA_CANNOT_RESTORE_TIMESTAMP_GREATER";

    /// <summary>
    /// A file the RESTORE would re-add no longer exists, usually because VACUUM deleted it. Nothing is
    /// committed. <see cref="RestoreOptions.IgnoreMissingFiles"/> skips the check.
    /// </summary>
    /// <remarks>delta-spark raises this condition without an error class (the message is the same:
    /// "Not all files from version N are available in file system"), so the code is this library's. Spark checks
    /// only data files; this library checks deletion-vector files too, since a missing one makes the restored
    /// table just as unreadable.</remarks>
    public const string RestoreMissingFiles = "DELTA_RESTORE_MISSING_FILES";

    // ── UniForm ──

    /// <summary>
    /// The table enables a UniForm format (<c>delta.universalFormat.enabledFormats</c>) for which no converter is
    /// registered in <see cref="DeltaTableOptions.UniversalFormatConverters"/>. A commit would leave that format's
    /// metadata describing an older version, so its readers would see stale data with nothing to tell them.
    /// Nothing is written.
    /// </summary>
    /// <remarks>
    /// Register a converter for the format, or opt out with
    /// <see cref="DeltaTableOptions.AllowWritesWithoutUniversalFormatConversion"/> when the host runs the conversion
    /// itself, or accepts the lag. delta-spark's nearest codes are not reused:
    /// <c>DELTA_UNIVERSAL_FORMAT_CONVERSION_FAILED</c> reports a conversion that ran and failed, and
    /// <c>DELTA_UNIVERSAL_FORMAT_VIOLATION</c> a table whose settings break UniForm's own rules. Neither is the
    /// case here: the table is valid, and no conversion runs at all.
    /// </remarks>
    public const string UniversalFormatNotMaintained = "DELTA_UNIVERSAL_FORMAT_NOT_MAINTAINED";

    // ── Variant shredding ──

    /// <summary>
    /// A write would shred a variant column (<see cref="EngineeredWood.Parquet.ParquetWriteOptions.ShredVariants"/> or
    /// <see cref="EngineeredWood.Parquet.ParquetWriteOptions.VariantShredSchemas"/> on
    /// <see cref="DeltaTableOptions.ParquetWriteOptions"/>), and the table does not enable
    /// <c>delta.enableVariantShredding</c> with the <c>variantShredding</c> feature. The protocol requires an
    /// unshredded variant there. Nothing is written.
    /// </summary>
    /// <remarks>delta-spark's own code for the same refusal (<c>DeltaErrors.variantShreddingUnsupported</c>, checked in
    /// delta-spark 4.3.1's <c>error/delta-error-classes.json</c>).</remarks>
    public const string ShreddingTablePropertyDisabled = "DELTA_SHREDDING_TABLE_PROPERTY_DISABLED";

    /// <summary>
    /// A write would shred a variant column on a table that allows it, but <see cref="DeltaTableOptions.EmitVariantLogicalType"/>
    /// is false. The unannotated layout is written as the bare storage struct, which is never shredded, so the
    /// shredding options would be ignored without a word. Nothing is written.
    /// </summary>
    /// <remarks>This library's own code: delta-spark has no such option, so no refusal to borrow one from.</remarks>
    public const string ShreddingWithoutVariantAnnotation = "DELTA_SHREDDING_WITHOUT_VARIANT_ANNOTATION";

    // ── Table properties (AlterTablePropertiesAsync) ──

    /// <summary>
    /// A property being unset is not one the table has, and the call did not pass <c>ifExists</c>. Nothing is
    /// committed.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_UNSET_NON_EXISTENT_PROPERTY</c>. Spark's SQL always passes <c>IF EXISTS</c>, so
    /// only a programmatic caller sees it there.</remarks>
    public const string UnsetNonExistentProperty = "DELTA_UNSET_NON_EXISTENT_PROPERTY";

    /// <summary>
    /// A property being set or unset is one the table manages itself: the column-mapping high-water mark, the
    /// in-commit-timestamp enablement pair, the row-tracking materialized column names, or a key that is not a table
    /// property at all (<c>location</c>, <c>provider</c>, <c>clusteringColumns</c>). Nothing is committed.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CANNOT_MODIFY_TABLE_PROPERTY</c>. Spark refuses <c>location</c> and
    /// <c>provider</c> with codes of their own (<c>DELTA_CANNOT_CHANGE_LOCATION</c>,
    /// <c>DELTA_CANNOT_CHANGE_PROVIDER</c>).</remarks>
    public const string CannotModifyTableProperty = "DELTA_CANNOT_MODIFY_TABLE_PROPERTY";

    /// <summary>
    /// A <c>delta.constraints.*</c> property is being set. A CHECK constraint is added with
    /// <see cref="DeltaTable.AddConstraintAsync"/>, which checks the rows the table already holds. Nothing is
    /// committed.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_ADD_CONSTRAINTS</c> ("Please use ALTER TABLE ADD CONSTRAINT").</remarks>
    public const string UseAddConstraints = "DELTA_ADD_CONSTRAINTS";

    /// <summary>
    /// <c>delta.feature.clustering</c> is being set on an existing table. Clustering is declared with
    /// <see cref="DeltaTable.SetClusteringColumnsAsync"/>. Nothing is committed.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_ALTER_TABLE_SET_CLUSTERING_TABLE_FEATURE_NOT_ALLOWED</c>.</remarks>
    public const string AlterClusteringFeatureViaProperty = "DELTA_ALTER_TABLE_SET_CLUSTERING_TABLE_FEATURE_NOT_ALLOWED";

    /// <summary>
    /// <c>delta.columnMapping.mode</c> is being changed in a way delta-spark never allows on an existing table:
    /// from <c>none</c> to <c>id</c>, or between <c>name</c> and <c>id</c>. Nothing is committed.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_UNSUPPORTED_COLUMN_MAPPING_MODE_CHANGE</c>.</remarks>
    public const string UnsupportedColumnMappingModeChange = "DELTA_UNSUPPORTED_COLUMN_MAPPING_MODE_CHANGE";

    /// <summary>
    /// Column mapping is being turned off (<c>delta.columnMapping.mode</c> unset, or set to <c>none</c>) on a table
    /// that has it. delta-spark does this by rewriting every data file under its logical column names; this library
    /// cannot. Nothing is committed.
    /// </summary>
    /// <remarks>This library's own code: Spark allows the change (<c>RemoveColumnMappingCommand</c>).</remarks>
    public const string ColumnMappingRemovalNotSupported = "DELTA_COLUMN_MAPPING_REMOVAL_NOT_SUPPORTED";

    /// <summary>
    /// Row tracking is being enabled, or its table feature declared, on a table with data files that carry no row
    /// ids (<c>baseRowId</c>). delta-spark gives them ids first, by re-committing each file
    /// (<c>RowTrackingBackfillCommand</c>); this library cannot. A table that supported row tracking from its
    /// creation has ids on every file and can turn it on. Nothing is committed.
    /// </summary>
    /// <remarks>This library's own code: Spark backfills instead.</remarks>
    public const string RowTrackingBackfillNotSupported = "DELTA_ROW_TRACKING_BACKFILL_NOT_SUPPORTED";

    /// <summary>
    /// <c>delta.universalFormat.enabledFormats</c> names <c>iceberg</c> on a table that enables no IcebergCompat
    /// version, which UniForm Iceberg requires. Nothing is committed.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_UNIVERSAL_FORMAT_VIOLATION</c>.</remarks>
    public const string UniversalFormatViolation = "DELTA_UNIVERSAL_FORMAT_VIOLATION";

    /// <summary>
    /// A property change leaves <c>delta.logRetentionDuration</c> shorter than
    /// <c>delta.deletedFileRetentionDuration</c> (defaults 30 days and 7). A checkpoint older than the log
    /// retention could then name files VACUUM has already deleted. Nothing is committed.
    /// </summary>
    /// <remarks>This library's own code. delta-spark refuses the same change with a bare requirement failure, which
    /// its catalog reports as <c>UNSUPPORTED_TABLE_CHANGE</c>.</remarks>
    public const string LogRetentionBelowDeletedFileRetention = "DELTA_LOG_RETENTION_BELOW_DELETED_FILE_RETENTION";

    // ── Data files ──

    /// <summary>
    /// A data or change file would be written to a table whose schema has a <c>void</c> column, at any depth. Such a
    /// table can be read, have its metadata changed and have rows deleted by deletion vector, but takes no new rows.
    /// Nothing is committed. Dropping the column, or giving it another type, lifts the refusal.
    /// </summary>
    /// <remarks>This library's own code. Delta Kernel 4.5 refuses the same writes with a message and no error class;
    /// delta-spark writes them, leaving the column out of the file.</remarks>
    public const string VoidTypeDataWriteNotSupported = "DELTA_VOID_TYPE_DATA_WRITE_NOT_SUPPORTED";

    /// <summary>
    /// A data file stores entries for a map whose keys the schema declares <c>void</c>. A map key cannot be null, so
    /// the entries cannot be read, and reading the map as empty would drop them silently.
    /// </summary>
    /// <remarks>This library's own code. Delta Kernel 4.5 refuses to read any map with void keys.</remarks>
    public const string VoidMapKeyNotSupported = "DELTA_VOID_MAP_KEY_NOT_SUPPORTED";

    /// <summary>
    /// A data file could not be read, and its size in the store differs from the <c>size</c> its <c>add</c>
    /// (or <c>cdc</c>) action records. The message names both sizes.
    /// </summary>
    /// <remarks>No delta-spark error class. A data file is opened with the size its action records, so that
    /// nothing asks the store for it, and a wrong size points the footer read at the wrong bytes. The store is
    /// asked only after that read fails, and this code replaces the Parquet error only when the sizes differ;
    /// a file whose size matches keeps its own error. delta-rs also reads with the recorded size; Spark's file
    /// index takes a file's length from it, though its Parquet footer reader asks the store.</remarks>
    public const string DataFileSizeMismatch = "DELTA_DATA_FILE_SIZE_MISMATCH";
}
