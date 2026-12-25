// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.IO;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.TableFormat;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// <para>An Iceberg table in a catalog, for writing rows to: <see cref="AppendAsync(IAsyncEnumerable{RecordBatch}, string?, CommitRetryOptions?, CancellationToken)"/>
/// writes them as data files with <see cref="IcebergDataFileWriter"/> and commits those with <see cref="AppendFiles"/>,
/// retrying after a concurrent commit.</para>
/// <para>The rows are written for the table as it is loaded when the append starts: its current schema and default
/// partition spec. A retry commits the same files to the newer table, unless a column the write gave values for was
/// dropped and another of the same name added meanwhile: the values would read as null, so the write is refused with
/// <see cref="CommitValidationException"/> (see <see cref="SnapshotProducer"/>). In a v3 table the new rows take row ids from the
/// table's <c>next-row-id</c> as of the attempt that commits.</para>
/// <para><b>Failed writes.</b> Every write here deletes the data and delete files it wrote when it fails before its commit
/// (an error writing, a refused batch, a cancellation) or when its commit is known not to have been written: a conflict
/// that outlasted the retries, a failed conflict check (<see cref="CommitValidationException"/>), a table that no longer
/// exists, or another <see cref="ICleanableFailure"/>, as Spark's Iceberg writes delete theirs. When the commit's outcome
/// is unknown (<see cref="CommitStateUnknownException"/>, or a cancellation or I/O error while the commit request was
/// out) nothing is deleted, since the table may now reference the files: reload the table to find out. The table's
/// existing files, including the delete files a new deletion vector replaces, are never deleted. Deleting is best effort:
/// a delete that fails is ignored, never replacing the exception being thrown, and leaves the file for orphan-file
/// removal (<see cref="DeleteOrphanFiles"/>). The manifests and manifest lists a commit's attempts wrote follow the same
/// rule, and after a commit the ones the table does not use are deleted too (see <see cref="SnapshotProducer.CommitAsync(ICatalog, TableIdentifier, CommitRetryOptions?, System.Threading.CancellationToken)"/>, #1176).</para>
/// </summary>
public sealed class IcebergTable
{
    private readonly StorageResolver _resolver;

    /// <summary>Creates a writer's view of <paramref name="identifier"/> in <paramref name="catalog"/>.</summary>
    /// <param name="catalog">The catalog holding the table.</param>
    /// <param name="identifier">The table.</param>
    /// <param name="resolver">Resolves the table's locations, for data files, manifests and manifest lists.</param>
    public IcebergTable(ICatalog catalog, TableIdentifier identifier, StorageResolver resolver)
    {
        Catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
        Identifier = identifier ?? throw new ArgumentNullException(nameof(identifier));
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
    }

    /// <summary>The catalog holding the table.</summary>
    public ICatalog Catalog { get; }

    /// <summary>The table.</summary>
    public TableIdentifier Identifier { get; }

    /// <summary>Loads the table as it is now.</summary>
    public Task<Table> LoadAsync(CancellationToken cancellationToken = default) =>
        Catalog.LoadTableAsync(Identifier, cancellationToken);

    /// <summary>
    /// Computes, writes and registers the partition statistics of the current snapshot, or of
    /// <paramref name="snapshotId"/> (see <see cref="ComputePartitionStatistics"/>).
    /// </summary>
    /// <param name="snapshotId">The snapshot; the current one when null.</param>
    /// <param name="fullCompute">Compute from all the snapshot's manifests, never from an ancestor's file.</param>
    /// <param name="retry">Retry limits for the registration; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task<ComputePartitionStatisticsResult> ComputePartitionStatisticsAsync(
        long? snapshotId = null, bool fullCompute = false, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        var action = new ComputePartitionStatistics(_resolver).FullCompute(fullCompute);
        if (snapshotId is { } id)
            action.Snapshot(id);
        return action.ExecuteAsync(Catalog, Identifier, retry, cancellationToken);
    }

    /// <summary>
    /// The partition statistics registered for the current snapshot, or for <paramref name="snapshotId"/>: none when
    /// it has no file (see <see cref="PartitionStatisticsFiles"/>).
    /// </summary>
    public async Task<IReadOnlyList<PartitionStatistics>> ReadPartitionStatisticsAsync(
        long? snapshotId = null, CancellationToken cancellationToken = default)
    {
        var table = await LoadAsync(cancellationToken).ConfigureAwait(false);
        return await PartitionStatisticsFiles.ReadAsync(table.Metadata, _resolver, snapshotId, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Computes the NDV theta sketches of the current snapshot's columns, or of <paramref name="snapshotId"/>'s, and
    /// writes and registers them as a statistics file (see <see cref="ComputeTableStatistics"/>).
    /// </summary>
    /// <param name="columns">The columns to sketch; every top-level primitive column when null.</param>
    /// <param name="snapshotId">The snapshot; the current one when null.</param>
    /// <param name="retry">Retry limits for the registration; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task<ComputeTableStatisticsResult> ComputeTableStatisticsAsync(
        IReadOnlyList<string>? columns = null, long? snapshotId = null, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        var action = new ComputeTableStatistics(_resolver);
        if (columns is not null)
            action.Columns([.. columns]);
        if (snapshotId is { } id)
            action.Snapshot(id);
        return action.ExecuteAsync(Catalog, Identifier, retry, cancellationToken);
    }

    /// <summary>
    /// The column NDV sketches registered for the current snapshot, or for <paramref name="snapshotId"/>: none when it
    /// has no statistics file (see <see cref="TableStatisticsFiles"/>).
    /// </summary>
    public async Task<IReadOnlyList<ColumnThetaSketch>> ReadTableStatisticsAsync(
        long? snapshotId = null, CancellationToken cancellationToken = default)
    {
        var table = await LoadAsync(cancellationToken).ConfigureAwait(false);
        return await TableStatisticsFiles.ReadAsync(table.Metadata, _resolver, snapshotId, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>Appends <paramref name="batches"/>' rows as one new <c>append</c> snapshot.</summary>
    /// <param name="batches">The rows, as batches of the table's schema (see <see cref="IcebergDataFileWriter"/>).</param>
    /// <param name="branch">The branch to commit to; <c>main</c> when null. A branch that does not exist is created
    /// from the current snapshot.</param>
    /// <param name="retry">Retry limits; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed table, the new snapshot's id, and the data files it added.</returns>
    /// <exception cref="ArgumentException">The batches hold no rows: there is nothing to commit.</exception>
    public async Task<IcebergCommitResult> AppendAsync(
        IAsyncEnumerable<RecordBatch> batches, string? branch = null, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        if (batches is null) throw new ArgumentNullException(nameof(batches));

        var table = await LoadAsync(cancellationToken).ConfigureAwait(false);
        var uncommitted = new UncommittedFiles(_resolver);
        AppendFiles? append = null;
        try
        {
            var files = await WriteAsync(table.Metadata, batches, cancellationToken).ConfigureAwait(false);
            uncommitted.Add(files);
            if (files.Count == 0)
                throw new ArgumentException("The batches hold no rows: there is nothing to append.", nameof(batches));

            // Bound to the table the files were written for: their spec, even if another writer has changed the default
            // since, and no commit if the table was dropped and re-created while the rows were written.
            append = new AppendFiles(_resolver).BasedOn(table.Metadata);
            foreach (var file in files)
                append.AppendFile(file);
            if (branch is not null)
                append.ToBranch(branch);

            var committed = await append.CommitAsync(Catalog, Identifier, retry, cancellationToken).ConfigureAwait(false);
            uncommitted.Committed();
            return new IcebergCommitResult(committed, append.SnapshotId, files);
        }
        catch (Exception e)
        {
            await uncommitted.AbandonAsync(e, append).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>Appends <paramref name="batches"/>' rows as one new <c>append</c> snapshot.</summary>
    /// <inheritdoc cref="AppendAsync(IAsyncEnumerable{RecordBatch}, string?, CommitRetryOptions?, CancellationToken)"/>
    public Task<IcebergCommitResult> AppendAsync(
        IEnumerable<RecordBatch> batches, string? branch = null, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        if (batches is null) throw new ArgumentNullException(nameof(batches));
        return AppendAsync(ToAsync(batches), branch, retry, cancellationToken);
    }

    /// <summary>
    /// <para>Replaces the rows that match <paramref name="filter"/> with <paramref name="batches"/>' rows, in one snapshot:
    /// <see cref="OverwriteFiles.OverwriteByRowFilter"/> removes every data file whose rows all match, and the new rows
    /// are added as data files. Spark's <c>INSERT OVERWRITE</c> and <c>DataFrameWriterV2.overwrite</c> commit the same
    /// way. A data file the filter matches only in part fails the commit with <see cref="CommitValidationException"/>;
    /// overwrite by a filter its files' partitions decide, such as an identity partition's value.</para>
    /// <para>With no <paramref name="isolation"/>, as Spark by default, nothing is checked against other writers: a retry
    /// overwrites what the filter matches at that point, including rows another writer appended meanwhile. With one,
    /// the commit is checked against every snapshot since the one loaded when the overwrite started
    /// (<see cref="OverwriteFiles.ValidateFromSnapshot"/>), as Spark's <c>isolation-level</c> write option asks.</para>
    /// </summary>
    /// <param name="filter">The rows to replace, naming columns of the table's current schema.</param>
    /// <param name="batches">The new rows; none makes the overwrite a delete.</param>
    /// <param name="isolation">The conflict checks, or null for none.</param>
    /// <param name="branch">The branch to commit to; <c>main</c> when null.</param>
    /// <param name="retry">Retry limits; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed table, the new snapshot's id, and the data files it added.</returns>
    /// <exception cref="CommitValidationException">A file matches only in part, or a conflict check failed.</exception>
    public async Task<IcebergCommitResult> OverwriteAsync(
        Predicate filter, IAsyncEnumerable<RecordBatch> batches, IsolationLevel? isolation = null, string? branch = null,
        CommitRetryOptions? retry = null, CancellationToken cancellationToken = default)
    {
        if (filter is null) throw new ArgumentNullException(nameof(filter));
        if (batches is null) throw new ArgumentNullException(nameof(batches));

        var table = await LoadAsync(cancellationToken).ConfigureAwait(false);
        var uncommitted = new UncommittedFiles(_resolver);
        OverwriteFiles? overwrite = null;
        try
        {
            var files = await WriteAsync(table.Metadata, batches, cancellationToken).ConfigureAwait(false);
            uncommitted.Add(files);

            overwrite = new OverwriteFiles(_resolver).BasedOn(table.Metadata).OverwriteByRowFilter(filter);
            foreach (var file in files)
                overwrite.AddFile(file);
            if (branch is not null)
                overwrite.ToBranch(branch);
            if (isolation is { } level)
            {
                if (Head(table.Metadata, branch) is { } read)
                    overwrite.ValidateFromSnapshot(read);
                overwrite.WithIsolation(level);
            }

            var committed = await overwrite.CommitAsync(Catalog, Identifier, retry, cancellationToken).ConfigureAwait(false);
            uncommitted.Committed();
            return new IcebergCommitResult(committed, overwrite.SnapshotId, files);
        }
        catch (Exception e)
        {
            await uncommitted.AbandonAsync(e, overwrite).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc cref="OverwriteAsync(Predicate, IAsyncEnumerable{RecordBatch}, IsolationLevel?, string?, CommitRetryOptions?, CancellationToken)"/>
    public Task<IcebergCommitResult> OverwriteAsync(
        Predicate filter, IEnumerable<RecordBatch> batches, IsolationLevel? isolation = null, string? branch = null,
        CommitRetryOptions? retry = null, CancellationToken cancellationToken = default)
    {
        if (batches is null) throw new ArgumentNullException(nameof(batches));
        return OverwriteAsync(filter, ToAsync(batches), isolation, branch, retry, cancellationToken);
    }

    /// <summary>
    /// <para>Deletes the rows for which <paramref name="filter"/> is true, in one snapshot, as Spark 4.1's <c>DELETE
    /// FROM</c> deletes them from an Iceberg 1.12 table. A row for which the filter is null is kept.</para>
    /// <para>When the filter provably matches every row of every data file it may match (by the file's partition, or
    /// else its column metrics), the files are removed whole in a <c>delete</c> snapshot, with no conflict checks and
    /// without reading a row, as Spark does whatever the mode. Otherwise the matching rows are found by reading the
    /// files, and removed as <paramref name="mode"/> says:</para>
    /// <list type="bullet">
    /// <item><see cref="RowDeleteMode.CopyOnWrite"/>: each file holding a matching row is rewritten without it (in an
    /// <c>overwrite</c> snapshot); a file every row of which matches is removed with no replacement. Copied rows keep
    /// their row lineage. The deletion vector of a rewritten file goes with it; a v2 position-delete file stays, as in
    /// Java.</item>
    /// <item><see cref="RowDeleteMode.DeletionVector"/> (merge-on-read): a deletion vector (v3) or a position-delete
    /// file scoped to the data file (v2) records the deleted rows, merged with those the file already has deleted
    /// (<see cref="IcebergDeletionVectorWriter"/>, <see cref="IcebergPositionDeleteWriter"/>). No data file is removed,
    /// even one every row of which is deleted. Needs format version 2 or later.</item>
    /// </list>
    /// <para>A filter that matches no row still commits a snapshot, as Spark does: an empty <c>delete</c> when no file
    /// may match, and otherwise an empty <c>overwrite</c>.</para>
    /// <para>The commit is checked against every snapshot committed since the one the rows were read from, at
    /// <paramref name="isolation"/>, as Spark checks a row-level DELETE (<see cref="OverwriteFiles.WithIsolation"/>,
    /// <see cref="RowDelta.WithIsolation"/>), with the filter as the rows read. A failed check throws
    /// <see cref="CommitValidationException"/>; another commit that does not conflict is retried over. A failed DELETE
    /// deletes the files it wrote unless its commit's outcome is unknown (see <see cref="IcebergTable"/>).</para>
    /// </summary>
    /// <param name="filter">The rows to delete, naming columns of the table's current schema, case-sensitively, by path
    /// or by field id (<see cref="Expressions.Expressions.Ref(int, string)"/>, whose name must be the field's).</param>
    /// <param name="mode">How to delete them; null for the table's <c>write.delete.mode</c> (<c>copy-on-write</c> or
    /// <c>merge-on-read</c>), copy-on-write if it has none.</param>
    /// <param name="isolation">The conflict checks; null for the table's <c>write.delete.isolation-level</c>
    /// (<c>serializable</c> or <c>snapshot</c>), serializable if it has none. Unlike
    /// <see cref="OverwriteAsync(Predicate, IAsyncEnumerable{RecordBatch}, IsolationLevel?, string?, CommitRetryOptions?, CancellationToken)"/>,
    /// null does not turn the checks off: Spark always checks a row-level DELETE.</param>
    /// <param name="branch">The branch to delete from; <c>main</c> when null.</param>
    /// <param name="retry">Retry limits; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed table, the new snapshot's id, the mode used, how many rows were deleted (null when whole
    /// files were removed without reading them) and the files added.</returns>
    /// <exception cref="NotSupportedException">Merge-on-read on a format-version 1 table, or a file or filter this
    /// library cannot read or evaluate.</exception>
    /// <exception cref="ArgumentException">The table's <c>write.delete.mode</c> or <c>write.delete.isolation-level</c>
    /// is not a known value.</exception>
    /// <exception cref="CommitValidationException">A conflict check failed.</exception>
    public Task<IcebergRowLevelResult> DeleteAsync(
        Predicate filter, RowDeleteMode? mode = null, IsolationLevel? isolation = null, string? branch = null,
        CommitRetryOptions? retry = null, CancellationToken cancellationToken = default)
    {
        if (filter is null) throw new ArgumentNullException(nameof(filter));
        return RowLevelOperation.RunAsync(
            Catalog, Identifier, _resolver, RowLevelCommand.Delete, filter, [], mode, isolation, branch, retry,
            cancellationToken);
    }

    /// <summary>
    /// <para>Changes the rows for which <paramref name="filter"/> is true, in one snapshot, as Spark 4.1's
    /// <c>UPDATE ... SET ... WHERE</c> changes them in an Iceberg 1.12 table: each column an assignment names takes
    /// the assignment's value, computed from the row as it was before the change (so <c>SET a = b, b = a</c> swaps
    /// them). A row for which the filter is null is not changed.</para>
    /// <para>An assignment names a top-level column of the table's current schema, case-sensitively, at most once. Its
    /// value names columns as the filter does, and is evaluated with Spark's functions and rules. A value of another
    /// type than its column's is converted as Spark's ANSI store assignment converts it: a number to any numeric
    /// column (a value the column cannot hold throws <see cref="OverflowException"/>), any primitive value to a string
    /// column, and a date or timestamp to a date or timestamptz column. Anything else is refused, before any row is
    /// read.</para>
    /// <para>The changed rows are written to new data files, under the table's default spec (so a row whose partition
    /// column changes moves partition), and the old rows removed as <paramref name="mode"/> says: by rewriting each file
    /// that holds one (<see cref="RowDeleteMode.CopyOnWrite"/>), or by deletion vectors or position deletes
    /// (<see cref="RowDeleteMode.DeletionVector"/>, merge-on-read). In a v3 table a changed row keeps its
    /// <c>_row_id</c>, and takes the commit's sequence number as its <c>_last_updated_sequence_number</c>; a copied
    /// row keeps both. The snapshot is an <c>overwrite</c>, also when no row matches.</para>
    /// <para>Conflicts are checked as <see cref="DeleteAsync"/> checks them, at <paramref name="isolation"/>.</para>
    /// </summary>
    /// <param name="filter">The rows to change, naming columns of the table's current schema, case-sensitively, by path
    /// or by field id (<see cref="Expressions.Expressions.Ref(int, string)"/>, whose name must be the field's).</param>
    /// <param name="assignments">The columns to change and their new values.</param>
    /// <param name="mode">How to remove the old rows; null for the table's <c>write.update.mode</c>, copy-on-write if it
    /// has none.</param>
    /// <param name="isolation">The conflict checks; null for the table's <c>write.update.isolation-level</c>,
    /// serializable if it has none.</param>
    /// <param name="branch">The branch to change; <c>main</c> when null.</param>
    /// <param name="retry">Retry limits; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed table, the new snapshot's id, the mode used, how many rows were changed, and the files
    /// added.</returns>
    /// <exception cref="ArgumentException">No assignment, an assignment of a column the table does not have or of one
    /// column twice, a value of a type its column cannot take, or a table property that is not a known value.</exception>
    /// <exception cref="NotSupportedException">Merge-on-read on a format-version 1 table, or a file, filter or value
    /// this library cannot read, evaluate or convert.</exception>
    /// <exception cref="OverflowException">A value does not fit its column.</exception>
    /// <exception cref="CommitValidationException">A conflict check failed.</exception>
    public Task<IcebergRowLevelResult> UpdateAsync(
        Predicate filter, IEnumerable<ColumnAssignment> assignments, RowDeleteMode? mode = null,
        IsolationLevel? isolation = null, string? branch = null, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        if (filter is null) throw new ArgumentNullException(nameof(filter));
        if (assignments is null) throw new ArgumentNullException(nameof(assignments));
        return RowLevelOperation.RunAsync(
            Catalog, Identifier, _resolver, RowLevelCommand.Update, filter, assignments.ToList(), mode, isolation,
            branch, retry, cancellationToken);
    }

    /// <summary>
    /// <para>Merges <paramref name="source"/> into the table by key, in one snapshot, as Spark 4.1's
    /// <c>MERGE INTO t USING s ON t.k = s.k ...</c> merges into an Iceberg 1.12 table. A target row and a source row
    /// match when every key is equal and not NULL. Each matched pair takes the first <c>WhenMatched</c> clause whose
    /// condition is TRUE, each unmatched source row the first <c>WhenNotMatched</c> clause, and each unmatched target
    /// row the first <c>WhenNotMatchedBySource</c> clause; a row no clause takes is left as it is.</para>
    /// <para>Conditions and values name the target row's columns as <c>target.c</c> and the source row's as
    /// <c>source.c</c>; a column only one side has may also be named bare. A table field may also be named by id
    /// (<see cref="Expressions.Expressions.Ref(int, string)"/>, whose name must be the field's), which names the target
    /// row's. Spark's clock words (<c>current_timestamp()</c> and its kin) name one instant for the whole MERGE. A value
    /// of another type than its column's is converted as Spark's ANSI store assignment converts it, as
    /// <see cref="UpdateAsync"/> converts it.</para>
    /// <para>A target row that two source rows match is refused with <see cref="MergeCardinalityException"/> (error
    /// class <c>MERGE_CARDINALITY_VIOLATION</c>) whatever the conditions say, unless the MERGE has no matched clause or
    /// its only one is an unconditional delete, as Spark refuses it.</para>
    /// <para>Changed rows are removed as <see cref="MergeOptions.DeleteMode"/> says (null for the table's
    /// <c>write.merge.mode</c>, copy-on-write if it has none), from only the files holding a row the MERGE changed. In a
    /// v3 table an updated row keeps its <c>_row_id</c> and takes the commit's sequence number; an inserted row gets new
    /// ones. Without a not-matched-by-source clause only the files that may hold a source key are read: the source
    /// keys' range prunes by partition and column bounds (see <see cref="IcebergMergeResult.Scan"/>). An insert-only
    /// MERGE commits an <c>append</c> with no conflict checks; any other an <c>overwrite</c> (or <c>delete</c> or
    /// <c>append</c> when it only removes or only adds), checked as <see cref="UpdateAsync"/> is, at
    /// <paramref name="isolation"/>, over the rows the source keys can match. A MERGE that changes nothing still commits
    /// an empty snapshot.</para>
    /// <para><b>Schema evolution</b> (<see cref="MergeOptions.MergeSchema"/>, Spark's <c>MERGE WITH SCHEMA EVOLUTION</c>).
    /// The source columns an update or insert writes under their own name evolve the schema: every one for
    /// <see cref="MergeAction.Update"/> and <see cref="MergeAction.Insert"/>, those of a column list, and an assignment
    /// <c>c = source.c</c>.</para>
    /// <list type="bullet">
    /// <item>One the table lacks is added at the end, optional, and so is a new field of a struct, also inside a list or a
    /// map's value. Rows the MERGE does not write read NULL for it.</item>
    /// <item>An <c>int</c>, <c>float</c> or <c>decimal</c> column or field is widened to the source's <c>long</c>,
    /// <c>double</c> or more precise <c>decimal</c> of the same scale. Any other difference in type leaves the column's type
    /// alone, and the value is converted as without evolution (Spark refuses such a MERGE).</item>
    /// <item>A column the source lacks is kept by an update of every column and left to its <c>write-default</c>, else
    /// NULL, by such an insert. A struct is matched by field name and must have every field of its column's.</item>
    /// <item>A name that differs from the table's only in case is refused.</item>
    /// <item>The schema evolves even when no row reaches the clause. It is committed with the rows, in one commit, so a
    /// MERGE that fails leaves it alone. If another writer changes the schema first, the MERGE is refused, unless it
    /// made the same change.</item>
    /// <item>A table whose <c>write.spark.auto-schema-evolution.enabled</c> is <c>false</c> does not evolve: the MERGE runs
    /// as if <see cref="MergeOptions.MergeSchema"/> were off, as Spark runs it.</item>
    /// </list>
    /// </summary>
    /// <param name="source">The source rows: batches with the same columns. A key column must compare with its table
    /// column (an integer key with an integer column, a decimal with a decimal, and so on).</param>
    /// <param name="options">The keys and the clauses, and whether the schema may evolve.</param>
    /// <param name="isolation">The conflict checks; null for the table's <c>write.merge.isolation-level</c>,
    /// serializable if it has none.</param>
    /// <param name="branch">The branch to change; <c>main</c> when null.</param>
    /// <param name="retry">Retry limits; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed table, the new snapshot's id, the mode used, the MERGE's row and file counts, the files
    /// added, and what the scan pruned.</returns>
    /// <exception cref="ArgumentException">A key or clause the table or source cannot take, or a condition or value
    /// that names a column its rows do not have or of a type its column cannot store.</exception>
    /// <exception cref="NotSupportedException">Merge-on-read on a format-version 1 table, or a file, condition, value or
    /// source column type this library cannot read, evaluate or convert.</exception>
    /// <exception cref="InvalidOperationException">Schema evolution would add a column of a type the table's format version
    /// does not have.</exception>
    /// <exception cref="MergeCardinalityException">A target row matched more than one source row.</exception>
    /// <exception cref="OverflowException">A value does not fit its column.</exception>
    /// <exception cref="CommitValidationException">A conflict check failed, or another writer changed the schema a MERGE
    /// evolves.</exception>
    public Task<IcebergMergeResult> MergeAsync(
        IReadOnlyList<RecordBatch> source, MergeOptions options, IsolationLevel? isolation = null,
        string? branch = null, CommitRetryOptions? retry = null, CancellationToken cancellationToken = default)
    {
        if (source is null) throw new ArgumentNullException(nameof(source));
        if (options is null) throw new ArgumentNullException(nameof(options));
        return MergeOperation.RunAsync(
            Catalog, Identifier, _resolver, source, options, isolation, branch, retry, cancellationToken);
    }

    /// <summary>Writes <paramref name="batches"/>' rows as data files of the table. A failure deletes the files written
    /// (<see cref="IcebergDataFileWriter.DisposeAsync"/>).</summary>
    private async Task<IReadOnlyList<DataFile>> WriteAsync(
        TableMetadata metadata, IAsyncEnumerable<RecordBatch> batches, CancellationToken cancellationToken)
    {
        await using var writer = new IcebergDataFileWriter(metadata, _resolver);
        await foreach (var batch in batches.WithCancellation(cancellationToken).ConfigureAwait(false))
            await writer.WriteAsync(batch, cancellationToken).ConfigureAwait(false);
        return await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The snapshot a change to <paramref name="branch"/> reads: its head, or the current snapshot for
    /// <c>main</c> or a branch that does not exist yet.</summary>
    private static long? Head(TableMetadata metadata, string? branch) =>
        branch is not null && branch != SnapshotRefs.MainBranch && metadata.Refs.TryGetValue(branch, out var r)
            ? r.SnapshotId
            : metadata.CurrentSnapshotId;

    private static async IAsyncEnumerable<RecordBatch> ToAsync(
        IEnumerable<RecordBatch> batches, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        foreach (var batch in batches)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return batch;
        }
        await Task.CompletedTask.ConfigureAwait(false);
    }
}

/// <summary>What a commit through <see cref="IcebergTable"/> did.</summary>
/// <param name="Table">The table as committed, which a further commit can build on.</param>
/// <param name="SnapshotId">The id of the snapshot the commit added.</param>
/// <param name="AddedFiles">The data files the commit added.</param>
public sealed record IcebergCommitResult(Table Table, long SnapshotId, IReadOnlyList<DataFile> AddedFiles);

/// <summary>What a row-level DELETE or UPDATE through <see cref="IcebergTable"/> did.</summary>
/// <param name="Table">The table as committed, which a further commit can build on.</param>
/// <param name="SnapshotId">The id of the snapshot the commit added.</param>
/// <param name="Mode">How the rows were removed: the mode asked for, or the table's.</param>
/// <param name="RowsAffected">How many rows were deleted or changed; null when a DELETE removed whole files without
/// reading them.</param>
/// <param name="AddedDataFiles">The data files the commit added: the rewritten files and the changed rows.</param>
/// <param name="AddedDeleteFiles">The delete files the commit added: deletion vectors or position-delete files.</param>
public sealed record IcebergRowLevelResult(
    Table Table,
    long SnapshotId,
    RowDeleteMode Mode,
    long? RowsAffected,
    IReadOnlyList<DataFile> AddedDataFiles,
    IReadOnlyList<DataFile> AddedDeleteFiles);

/// <summary>What a MERGE through <see cref="IcebergTable.MergeAsync"/> did.</summary>
/// <param name="Table">The table as committed, which a further commit can build on.</param>
/// <param name="SnapshotId">The id of the snapshot the commit added.</param>
/// <param name="Mode">How changed rows were removed: the mode asked for, or the table's.</param>
/// <param name="Metrics">The rows inserted, updated, deleted and copied, and the files added and removed.
/// <see cref="MergeMetrics.NumTargetRowsCopied"/> is 0 under merge-on-read.</param>
/// <param name="AddedDataFiles">The data files the commit added: the rewritten files, the updated rows and the inserted
/// ones.</param>
/// <param name="AddedDeleteFiles">The delete files the commit added: deletion vectors or position-delete files.</param>
/// <param name="Scan">What planning the target scan did: the files it considered and those the source keys' range
/// pruned. Empty when no file needed reading.</param>
public sealed record IcebergMergeResult(
    Table Table,
    long SnapshotId,
    RowDeleteMode Mode,
    MergeMetrics Metrics,
    IReadOnlyList<DataFile> AddedDataFiles,
    IReadOnlyList<DataFile> AddedDeleteFiles,
    Iceberg.Expressions.ScanMetrics Scan);
