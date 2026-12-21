// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake;

/// <summary>
/// The stable identifiers carried by <see cref="DeltaFormatException.ErrorCode"/>.
/// </summary>
/// <remarks>
/// <para>These exist because the exception MESSAGE is not an identity. A caller that needs to tell
/// "there is no table here" from "this table needs a feature we lack" from "this log is corrupt" was
/// previously left matching on message substrings — which this repository's own tests already do in a
/// dozen places, so the prose is frozen API by accident. A code gives the condition a name and frees
/// the wording to change.</para>
///
/// <para>Strings rather than an enum, deliberately: the set grows, a string is self-describing in a
/// log or a telemetry field without a lookup table, there is no numbering to keep stable, and
/// <c>EngineeredWood.DeltaLake.Table</c> can publish its own codes into the same flat namespace
/// without the log layer having to know that it exists.</para>
///
/// <para>Several names are taken VERBATIM from delta-spark's error classes, verified against
/// <c>error/delta-error-classes.json</c> in delta-spark 4.0.0, so a host bridging engines can treat
/// them as the same condition. Each one is marked below. Where our condition merely resembles one of
/// Spark's, it gets our own name instead — an identical name would assert an equivalence we have not
/// checked.</para>
///
/// <para>Semantically equivalent throw sites SHARE a code. Thirteen of these cover forty-one sites:
/// the stack trace says which line, and a caller that needs the line rather than the condition is
/// not being served by an error code anyway.</para>
/// </remarks>
public static class DeltaErrorCodes
{
    // ── Table existence and log integrity ──

    /// <summary>
    /// The path holds no Delta table: the log names no version at all, by commit or checkpoint.
    /// Carried by <see cref="DeltaTableNotFoundException"/>.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_PATH_DOES_NOT_EXIST</c> — "&lt;path&gt; doesn't exist, or is
    /// not a Delta table". EW is path-addressed, so this is the match rather than the catalog-oriented
    /// <c>DELTA_TABLE_NOT_FOUND</c>.</remarks>
    public const string PathDoesNotExist = "DELTA_PATH_DOES_NOT_EXIST";

    /// <summary>
    /// Replay cannot cover its whole range: a version between the starting point and the target is
    /// missing or unreadable, and no checkpoint covers it.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_TRUNCATED_TRANSACTION_LOG</c> — "Unable to reconstruct state at
    /// version &lt;version&gt; as the transaction log has been truncated".</remarks>
    public const string TruncatedTransactionLog = "DELTA_TRUNCATED_TRANSACTION_LOG";

    /// <summary>
    /// The log under a snapshot is no longer the one it was built from: the file that names the snapshot's
    /// version is a different object now, or the log no longer reaches that version. A table dropped and
    /// re-created at the same path does this, and replaying the new log's commits onto the old snapshot
    /// would mix the two tables (#740).
    /// </summary>
    /// <remarks>
    /// <para>Raised only by the strict incremental update a committer uses
    /// (<see cref="Snapshot.SnapshotBuilder.UpdateAsync"/>). A reader's refresh
    /// (<see cref="Snapshot.SnapshotBuilder.UpdateOrRebuildAsync"/>) rebuilds from the new log instead, which
    /// is what opening the table afresh would see.</para>
    /// <para>No delta-spark equivalent: Spark does not check for it.</para>
    /// </remarks>
    public const string TransactionLogReplaced = "DELTA_TRANSACTION_LOG_REPLACED";

    /// <summary>
    /// A checkpoint the table depends on is in a form this implementation recognises but cannot
    /// decode, and no other route to the requested version exists.
    /// </summary>
    /// <remarks>
    /// <para>Distinct from <see cref="TruncatedTransactionLog"/>, which it would otherwise be
    /// mistaken for: nothing is missing from the log, and no amount of retention tuning will help.
    /// The remedy is a newer version of this library, or a writer that emits a form it reads.</para>
    /// <para>No delta-spark equivalent, and for the usual instructive reason: Spark decodes every
    /// checkpoint form the spec defines, so the condition does not arise there.</para>
    /// </remarks>
    public const string UnsupportedCheckpointFormat = "DELTA_UNSUPPORTED_CHECKPOINT_FORMAT";

    /// <summary>
    /// The log replayed to its end without yielding a protocol or a metadata action, so there is no
    /// table state to describe.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_STATE_RECOVER_ERROR</c> — "The &lt;operation&gt; of your Delta
    /// table could not be recovered while Reconstructing version", where the operation is exactly
    /// Protocol or Metadata.</remarks>
    public const string StateRecoverError = "DELTA_STATE_RECOVER_ERROR";

    // ── Protocol and table features ──

    /// <summary>
    /// The table declares a reader or writer protocol version above what this implementation supports.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_INVALID_PROTOCOL_VERSION</c>, which likewise covers the reader
    /// and writer cases with one code and distinguishes them in the message.</remarks>
    public const string InvalidProtocolVersion = "DELTA_INVALID_PROTOCOL_VERSION";

    /// <summary>The table requires named reader features this implementation does not support.</summary>
    /// <remarks>delta-spark: <c>DELTA_UNSUPPORTED_FEATURES_FOR_READ</c>.</remarks>
    public const string UnsupportedFeaturesForRead = "DELTA_UNSUPPORTED_FEATURES_FOR_READ";

    /// <summary>The table requires named writer features this implementation does not support.</summary>
    /// <remarks>delta-spark: <c>DELTA_UNSUPPORTED_FEATURES_FOR_WRITE</c>.</remarks>
    public const string UnsupportedFeaturesForWrite = "DELTA_UNSUPPORTED_FEATURES_FOR_WRITE";

    /// <summary>
    /// The operation requires a table feature the table has not enabled. Not a limitation of this
    /// implementation — the inverse of <see cref="UnsupportedFeaturesForWrite"/>, which is.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_FEATURE_REQUIRES_MANUAL_ENABLEMENT</c>, raised for the same
    /// shape of condition — the writer can do the thing, the table has not been told to allow it.
    /// </remarks>
    public const string FeatureNotEnabled = "DELTA_FEATURE_REQUIRES_MANUAL_ENABLEMENT";

    // ── Table configuration ──

    /// <summary>The table's schema or configuration violates the IcebergCompat rules it declares.</summary>
    /// <remarks>delta-spark: <c>DELTA_ICEBERG_COMPAT_VIOLATION</c>, also a single code for every
    /// validation rule, parameterised by version.</remarks>
    public const string IcebergCompatViolation = "DELTA_ICEBERG_COMPAT_VIOLATION";

    /// <summary>
    /// A write attempted to create or modify a domainMetadata entry in the system-reserved namespace.
    /// </summary>
    /// <remarks>No delta-spark equivalent: its <c>DELTA_DOMAIN_METADATA_NOT_SUPPORTED</c> is the
    /// different condition of the table feature being absent.</remarks>
    public const string SystemDomainModification = "DELTA_SYSTEM_DOMAIN_MODIFICATION";

    // ── Log decoding ──

    /// <summary>A commit or checkpoint line is not the JSON shape an action must have.</summary>
    /// <remarks>No delta-spark equivalent — Spark decodes the log through Spark SQL and fails
    /// differently.</remarks>
    public const string InvalidLogJson = "DELTA_INVALID_LOG_JSON";

    /// <summary>An action is missing a field the protocol marks required.</summary>
    /// <remarks>No delta-spark equivalent. The message names the field.</remarks>
    public const string MissingRequiredField = "DELTA_MISSING_REQUIRED_FIELD";

    /// <summary>Serialization was handed an action type this writer cannot emit.</summary>
    /// <remarks>
    /// No delta-spark equivalent. This one is arguably a caller error rather than a format error —
    /// see the note on the throw site.
    /// </remarks>
    public const string UnsupportedActionType = "DELTA_UNSUPPORTED_ACTION_TYPE";

    /// <summary>
    /// An action's file path (<c>add</c>, <c>remove</c> or <c>cdc</c>) names no file EW will read: an absolute path
    /// that is not a valid URI, a location <see cref="EngineeredWood.IO.StorageLocation"/> refuses, or a rooted path
    /// with no scheme, which engines resolve differently.
    /// </summary>
    /// <remarks>No delta-spark equivalent: Spark fails such a path with a <c>URISyntaxException</c> or reads it on its
    /// default file system.</remarks>
    public const string InvalidFilePath = "DELTA_INVALID_FILE_PATH";

    // ── Deletion vectors ──

    /// <summary>
    /// A deletion vector's stored bytes could not be decoded: bad Z85, a bad magic number, a
    /// truncated buffer, an impossible count, or an extent past the end of the file.
    /// </summary>
    /// <remarks>
    /// No delta-spark equivalent. Spark's <c>DELTA_DELETION_VECTOR_*</c> codes are write-time
    /// integrity checks (cardinality, checksum, size mismatch) rather than decode failures, so
    /// borrowing one of those names would claim a correspondence that does not hold.
    /// </remarks>
    public const string InvalidDeletionVector = "DELTA_INVALID_DELETION_VECTOR";

    /// <summary>
    /// A deletion vector names a storage type this implementation does not read. Distinct from
    /// <see cref="InvalidDeletionVector"/>: the bytes may be perfectly good, and the answer is a
    /// capability one rather than a corruption one.
    /// </summary>
    public const string UnsupportedDeletionVectorStorageType =
        "DELTA_UNSUPPORTED_DELETION_VECTOR_STORAGE_TYPE";

    // ── Optimistic concurrency ──
    //
    // Carried by DeltaConflictException rather than DeltaFormatException. Six of the seven are
    // delta-spark's own names, checked against error/delta-error-classes.json in delta-spark 4.0.0
    // (the version test/EngineeredWood.DeltaLake.Table.Tests/Interop pins) — not from memory, and not
    // by resemblance. Each names the Spark exception class it corresponds to.

    /// <summary>
    /// Another writer created this version first. The commit never got as far as being validated —
    /// the put-if-absent that reserves a version failed — so the staged actions are untouched and
    /// <see cref="ConflictRecovery.Replay"/> applies.
    /// </summary>
    /// <remarks>
    /// delta-spark: <c>DELTA_CONCURRENT_WRITE</c> / <c>ConcurrentWriteException</c> — "A concurrent
    /// transaction has written new data since the current transaction read the table". Spark raises it
    /// as a verdict where we raise it from the storage primitive, but the condition a caller sees is
    /// the same one: somebody committed underneath us.
    /// </remarks>
    public const string ConcurrentWrite = "DELTA_CONCURRENT_WRITE";

    /// <summary>
    /// A commit's write may or may not have landed: the create-if-absent request failed in a way that does not say,
    /// and reading the version back could not settle it (#1178). Carried by
    /// <see cref="DeltaCommitStateUnknownException"/>, which is NOT a conflict: re-read the table before retrying.
    /// </summary>
    /// <remarks>Our own name. delta-spark has no error class for it (it rethrows the storage error), so none is
    /// claimed; the name follows Iceberg's <c>CommitStateUnknownException</c>.</remarks>
    public const string CommitStateUnknown = "DELTA_COMMIT_STATE_UNKNOWN";

    /// <summary>
    /// A concurrent commit changed the table metadata — schema, partitioning, or configuration.
    /// Raised for ANY concurrent <c>metaData</c> action, including a benign one, so it does not mean
    /// the table is now unusable; it means the plan was built against a description that has moved.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_METADATA_CHANGED</c> / <c>MetadataChangedException</c>.</remarks>
    public const string MetadataChanged = "DELTA_METADATA_CHANGED";

    /// <summary>
    /// A concurrent commit changed the protocol. Whether the new protocol is one this library can
    /// still write is NOT decided here — the protocol gate answers that on the next attempt, with a
    /// <see cref="DeltaFormatException"/> carrying <see cref="UnsupportedFeaturesForWrite"/>.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_PROTOCOL_CHANGED</c> / <c>ProtocolChangedException</c>.</remarks>
    public const string ProtocolChanged = "DELTA_PROTOCOL_CHANGED";

    /// <summary>
    /// A concurrent commit removed a file this transaction had read, with <c>dataChange=true</c>. The
    /// decision this transaction made was based on data that is now gone.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CONCURRENT_DELETE_READ</c> /
    /// <c>ConcurrentDeleteReadException</c> — "This transaction attempted to read one or more files
    /// that were deleted".</remarks>
    public const string ConcurrentDeleteRead = "DELTA_CONCURRENT_DELETE_READ";

    /// <summary>
    /// A concurrent commit removed a file this transaction also plans to remove.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CONCURRENT_DELETE_DELETE</c> /
    /// <c>ConcurrentDeleteDeleteException</c> — "This transaction attempted to delete one or more
    /// files that were deleted".</remarks>
    public const string ConcurrentDeleteDelete = "DELTA_CONCURRENT_DELETE_DELETE";

    /// <summary>
    /// A concurrent commit added a file matching this transaction's read predicates — under a strict
    /// serial order this transaction might have been required to read it.
    /// </summary>
    /// <remarks>delta-spark: <c>DELTA_CONCURRENT_APPEND</c> / <c>ConcurrentAppendException</c> —
    /// "Files were added to &lt;partition&gt; by a concurrent update".</remarks>
    public const string ConcurrentAppend = "DELTA_CONCURRENT_APPEND";

    /// <summary>
    /// A concurrent commit wrote a <c>domainMetadata</c> action for a domain this transaction also
    /// writes. The two are edits of the same named piece of table state, so the later one cannot simply
    /// be layered on top: whichever landed second would silently overwrite the first.
    /// </summary>
    /// <remarks>
    /// <para>delta-spark raises <c>ConcurrentTransactionException("A conflicting metadata domain
    /// &lt;domain&gt; is added.")</c> from <c>ConflictChecker.checkIfDomainMetadataConflict</c>
    /// (source-verified against the <c>delta-spark_4.2_2.13-4.4.0</c> bytecode). Its error class is
    /// <c>DELTA_CONCURRENT_TRANSACTION</c>, whose catalogued message is entirely about two streaming
    /// queries sharing a checkpoint — so reusing that code here would hand a caller a diagnosis of a
    /// condition that did not occur. The verdict is Delta's; the name is ours.</para>
    /// <para>The row-tracking high-water-mark domain is EXEMPT, in Delta and here: it is re-derived on
    /// rebase rather than overwritten, so a concurrent advance of it is reconciled, not a conflict.</para>
    /// </remarks>
    public const string DomainMetadataConflict = "DELTA_DOMAIN_METADATA_CONFLICT";

    /// <summary>
    /// A commit carries a <c>domainMetadata</c> action while the protocol it is committing does not
    /// declare the <c>domainMetadata</c> writer feature. The table that commit would produce is malformed.
    /// </summary>
    /// <remarks>
    /// <para>The code is delta-spark's own, reused deliberately and unusually: unlike
    /// <see cref="DomainMetadataConflict"/> — where Delta's verdict was right but its catalogued message
    /// described an unrelated condition — this is the SAME condition delta-spark raises it for, from
    /// <c>DomainMetadataUtilsBase.validateDomainMetadataSupportedAndNoDuplicate</c>, with the same
    /// catalogued message ("Detected DomainMetadata action(s) for domains &lt;domainNames&gt;, but
    /// DomainMetadataTableFeature is not enabled."). A caller who looks the code up finds the right
    /// diagnosis.</para>
    /// <para>Reachable only through the host's staged-action escape hatch. Every path this library owns
    /// declares the feature in the commit that needs it, so it cannot reach this from the inside.</para>
    /// </remarks>
    public const string DomainMetadataNotSupported = "DELTA_DOMAIN_METADATA_NOT_SUPPORTED";

    /// <summary>
    /// Nothing this commit read or removed was invalidated, but its actions cannot move to another
    /// version: their CONTENT encodes the version they were planned for — row tracking's
    /// <c>baseRowId</c> / <c>defaultRowCommitVersion</c>, or a deletion vector computed against a
    /// specific file state — and no rebase handler re-derived them. Committing them where they landed
    /// would be quietly wrong, so the commit aborts instead.
    /// </summary>
    /// <remarks>
    /// No delta-spark equivalent, and the reason is structural: Spark's optimistic transaction always
    /// owns the whole write, so it can always re-derive. This surfaces because
    /// <see cref="Log.LogCommitter"/> accepts actions a caller built, and
    /// <see cref="Log.LogCommitRequest.RebaseSafe"/> is how a caller says they are not portable.
    /// </remarks>
    public const string RebaseUnsafe = "DELTA_REBASE_UNSAFE";

    /// <summary>
    /// The table's <c>delta.isolationLevel</c> names no isolation level, so the level a data-changing commit
    /// must run at is unknown. Nothing is written.
    /// </summary>
    /// <remarks>delta-spark raises this code, with the same meaning, from <c>IsolationLevel.fromString</c> on
    /// every commit to such a table. Here only data-changing commits are refused; the metadata-only ones and
    /// OPTIMIZE, which never consult the level, still land.
    /// </remarks>
    public const string InvalidIsolationLevel = "DELTA_INVALID_ISOLATION_LEVEL";

    /// <summary>
    /// A commit's <c>add</c> and <c>remove</c> actions do not all carry the same <c>dataChange</c> value: some
    /// change data and some only rewrite it. PROTOCOL.md forbids that (delta-io/delta#8395); nothing is written.
    /// <c>cdc</c> actions are outside the rule. A mixed commit another writer made is still read (#1201).
    /// </summary>
    /// <remarks>Our own name. delta-spark's nearest, <c>DELTA_COMMIT_UNEXPECTED_DATA_CHANGE</c>, compares each
    /// action against the value its OPERATION expects, which is a different check.</remarks>
    public const string MixedDataChange = "DELTA_MIXED_DATA_CHANGE";
}
