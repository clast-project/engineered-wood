// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>A row-level change in one snapshot, as Iceberg Java's <c>RowDelta</c>: adds data files (<see cref="AddRows"/>)
/// and delete files (<see cref="AddDeletes"/>: position deletes, deletion vectors or equality deletes), and removes
/// data files (<see cref="RemoveRows"/>) and delete files (<see cref="RemoveDeletes"/>), such as a deletion vector
/// that a new one replaces. The operation is <c>append</c> when it only adds data files, <c>delete</c> when it adds
/// delete files and no data files, and <c>overwrite</c> otherwise.</para>
///
/// <para>Every file to remove must still be in the table, or the commit fails with
/// <see cref="CommitValidationException"/>. As in Java, the commit also drops the deletion vectors of the data files it
/// removes, and delete files older than every data file it keeps. Iceberg Java's row-delta conflict checks (new
/// deletes against the data files this change relies on, and a DV replaced by a concurrent writer) come with
/// row-level DML (#956), on the model <see cref="OverwriteFiles"/> uses.</para>
/// </summary>
public sealed class RowDelta : SnapshotProducer
{
    private readonly List<DataFile> _addedRows = [];
    private readonly List<DataFile> _addedDeletes = [];
    private readonly List<DataFile> _removed = [];
    private bool _removesRows;

    /// <summary>Creates a row delta that reads and writes manifests through <paramref name="resolver"/>.</summary>
    public RowDelta(StorageResolver resolver) : base(resolver) { }

    private protected override string Operation =>
        _addedRows.Count > 0 && _addedDeletes.Count == 0 && !_removesRows ? "append"
        : _addedDeletes.Count > 0 && _addedRows.Count == 0 ? "delete"
        : "overwrite";

    private protected override bool IsMerging => true;
    private protected override IReadOnlyList<DataFile> AddedDataFiles => _addedRows;
    private protected override IReadOnlyList<DataFile> AddedDeleteFiles => _addedDeletes;
    private protected override IReadOnlyList<DataFile> RemovedFiles => _removed;

    /// <summary>Adds a data file. It goes under its own spec (<see cref="DataFile.SpecId"/>), or, with none, under the spec
    /// the change is bound to (see <c>BasedOn</c>).</summary>
    public RowDelta AddRows(DataFile file)
    {
        ThrowIfApplied();
        ValidateNewFile(file, nameof(file));
        if (file.Content != FileContent.Data)
            throw new ArgumentException($"Cannot add '{file.FilePath}' as rows: it is a {file.Content} file.", nameof(file));
        _addedRows.Add(file);
        return this;
    }

    /// <summary>
    /// Adds a delete file. It goes under its own spec (<see cref="DataFile.SpecId"/>): for a position delete or deletion
    /// vector, the spec of the data file it applies to, as Iceberg Java lists it. With none, it goes under the spec the
    /// change is bound to (see <c>BasedOn</c>).
    /// </summary>
    public RowDelta AddDeletes(DataFile file)
    {
        ThrowIfApplied();
        ValidateNewFile(file, nameof(file));
        if (file.Content == FileContent.Data)
            throw new ArgumentException($"Expected a delete file but got data content: {file.FilePath}", nameof(file));
        _addedDeletes.Add(file);
        return this;
    }

    /// <summary>Removes a data file the table holds, matched by its location.</summary>
    public RowDelta RemoveRows(DataFile file)
    {
        ThrowIfApplied();
        if (file is null) throw new ArgumentNullException(nameof(file));
        if (file.Content != FileContent.Data)
            throw new ArgumentException($"Cannot remove '{file.FilePath}' as rows: it is a {file.Content} file.", nameof(file));
        _removed.Add(file);
        _removesRows = true;
        return this;
    }

    /// <summary>Removes a delete file the table holds, matched by its location (and, for a deletion vector, its
    /// offset in the Puffin file).</summary>
    public RowDelta RemoveDeletes(DataFile file)
    {
        ThrowIfApplied();
        if (file is null) throw new ArgumentNullException(nameof(file));
        if (file.Content == FileContent.Data)
            throw new ArgumentException($"Expected a delete file but got data content: {file.FilePath}", nameof(file));
        _removed.Add(file);
        return this;
    }

    /// <summary>
    /// Binds the change to <paramref name="table"/>, as loaded before the change's files were written for it. New
    /// files with no <see cref="DataFile.SpecId"/> take its default partition spec, even if another writer changes the
    /// default before the commit, and the change is refused if the table is dropped and re-created meanwhile. Without
    /// it, both come from the table as the first attempt finds it. Once bound, each file's partition is checked against
    /// its spec in <paramref name="table"/> as the file is added, and those added before are checked now.
    /// </summary>
    /// <exception cref="ArgumentException">A file's spec is not in <paramref name="table"/>, or its partition does not
    /// fit that spec.</exception>
    public RowDelta BasedOn(TableMetadata table)
    {
        SetBase(table);
        return this;
    }

    /// <summary>Commits to <paramref name="branch"/> instead of <c>main</c>. A branch that does not exist is created
    /// from the current snapshot.</summary>
    public RowDelta ToBranch(string branch)
    {
        SetTargetBranch(branch);
        return this;
    }

    /// <summary>Sets a property in the snapshot's summary.</summary>
    public RowDelta Set(string property, string value)
    {
        SetProperty(property, value);
        return this;
    }

    private protected override void ValidateInputs()
    {
        if (_addedRows.Count == 0 && _addedDeletes.Count == 0 && _removed.Count == 0)
            throw new InvalidOperationException("Nothing to commit: add or remove at least one file.");
    }
}
