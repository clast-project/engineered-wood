// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Replaces data files in one snapshot (a copy-on-write rewrite): the files given to <see cref="DeleteFile"/>
/// are removed and those given to <see cref="AddFile"/> are added. As in Iceberg Java, the snapshot's operation is
/// <c>delete</c> when nothing is added, <c>append</c> when nothing is removed, and <c>overwrite</c> otherwise.</para>
///
/// <para>A manifest that holds a removed file is rewritten without it, and base manifests left with no live files
/// are dropped. Every file to remove must still be in the table, or the commit fails with
/// <see cref="CommitValidationException"/>. Checking for files that concurrent commits added or deleted
/// (Iceberg Java's <c>validateFromSnapshot</c> and conflict filters) is not done yet (#1065).</para>
/// </summary>
public sealed class OverwriteFiles : SnapshotProducer
{
    private readonly List<DataFile> _added = [];
    private readonly List<DataFile> _removed = [];

    /// <summary>Creates an overwrite that reads and writes manifests through <paramref name="resolver"/>.</summary>
    public OverwriteFiles(StorageResolver resolver) : base(resolver) { }

    private protected override string Operation =>
        _added.Count == 0 ? "delete" : _removed.Count == 0 ? "append" : "overwrite";

    private protected override bool IsMerging => true;
    private protected override IReadOnlyList<DataFile> AddedDataFiles => _added;
    private protected override IReadOnlyList<DataFile> AddedDeleteFiles => [];
    private protected override IReadOnlyList<DataFile> RemovedFiles => _removed;

    /// <summary>Adds a data file. It goes under its own spec (<see cref="DataFile.SpecId"/>), or, with none, under the spec
    /// the change is bound to (see <c>BasedOn</c>).</summary>
    public OverwriteFiles AddFile(DataFile file)
    {
        ThrowIfApplied();
        ValidateNewFile(file, nameof(file));
        if (file.Content != FileContent.Data)
            throw new ArgumentException(
                $"Cannot add '{file.FilePath}': it is a {file.Content} file; add delete files with {nameof(RowDelta)}.",
                nameof(file));
        _added.Add(file);
        return this;
    }

    /// <summary>Removes a data file the table holds, matched by its location.</summary>
    public OverwriteFiles DeleteFile(DataFile file)
    {
        ThrowIfApplied();
        if (file is null) throw new ArgumentNullException(nameof(file));
        if (file.Content != FileContent.Data)
            throw new ArgumentException(
                $"Cannot delete '{file.FilePath}' in an overwrite: it is a {file.Content} file; remove delete files " +
                $"with {nameof(RowDelta)}.", nameof(file));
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
    public OverwriteFiles BasedOn(TableMetadata table)
    {
        SetBase(table);
        return this;
    }

    /// <summary>Commits to <paramref name="branch"/> instead of <c>main</c>. A branch that does not exist is created
    /// from the current snapshot.</summary>
    public OverwriteFiles ToBranch(string branch)
    {
        SetTargetBranch(branch);
        return this;
    }

    /// <summary>Sets a property in the snapshot's summary.</summary>
    public OverwriteFiles Set(string property, string value)
    {
        SetProperty(property, value);
        return this;
    }

    private protected override void ValidateInputs()
    {
        if (_added.Count == 0 && _removed.Count == 0)
            throw new InvalidOperationException("Nothing to overwrite: add or delete at least one file.");
    }
}
