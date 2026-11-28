// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Arrow;
using EngineeredWood.IO;
using EngineeredWood.Lance.Format;
using EngineeredWood.Lance.Table.Deletions;
using EngineeredWood.Lance.Table.Indices;
using EngineeredWood.Lance.Table.Manifest;
using EngineeredWood.Lance.Table.Proto;
using Google.Protobuf;
using PbTimestamp = Google.Protobuf.WellKnownTypes.Timestamp;
using LanceField = EngineeredWood.Lance.Proto.Field;
using LanceManifest = EngineeredWood.Lance.Table.Proto.Manifest;

namespace EngineeredWood.Lance.Table;

/// <summary>
/// Wraps one or more <see cref="LanceFileWriter"/> instances in a Lance
/// dataset directory layout — <c>data/&lt;uuid&gt;.lance</c> per fragment,
/// <c>_versions/&lt;encoded&gt;.manifest</c> for the version manifest, and
/// <c>_transactions/{readVersion}-&lt;uuid&gt;.txn</c> for the originating
/// transaction. Output opens cleanly via
/// <see cref="LanceTable.OpenAsync(string, ulong, CancellationToken)"/>.
///
/// <para><b>Modes</b>:</para>
/// <list type="bullet">
///   <item><see cref="CreateAsync"/> — fresh dataset; refuses to clobber
///   an existing one.</item>
///   <item><see cref="AppendAsync"/> — opens an existing dataset, adds
///   new fragments alongside the existing ones, bumps the version. The
///   appended fragments must share the existing dataset's schema (same
///   field names, types, and ids).</item>
///   <item><see cref="OverwriteAsync"/> — replaces an existing dataset's
///   contents. The new manifest references only the new fragments; old
///   data files remain on disk for vacuum to clean up. Schema can change.</item>
/// </list>
///
/// <para><b>Datasets with <c>base_paths</c></b> (a shallow clone, imported files, a multi-base write; #990): every
/// operation carries the bases into the manifest it commits and writes its own files under the dataset root, as lance
/// does when a writer names no target base. Delete, delete-rows, update and compact read existing files where their
/// bases put them;
/// pass a <see cref="LanceWriteOptions"/> overload a <see cref="LanceWriteOptions.StorageResolver"/> to reach a base
/// outside the dataset. Vacuum deletes only under the root.</para>
///
/// <para><b>Multi-fragment</b>: call <see cref="NewFragmentAsync"/>
/// between batches of column writes to close the current data file and
/// start a new fragment in the same transaction. All fragments produced
/// in one session land in the same manifest version with monotonically
/// increasing fragment ids. Each fragment must have the same schema as
/// the first.</para>
///
/// <para>Typical usage:</para>
/// <code>
/// await using var ds = await LanceDatasetWriter.CreateAsync(path);
/// await ds.FileWriter.WriteInt32ColumnAsync("x", batch1);
/// await ds.NewFragmentAsync();
/// await ds.FileWriter.WriteInt32ColumnAsync("x", batch2);
/// await ds.FinishAsync();
/// </code>
/// </summary>
public sealed class LanceDatasetWriter : IAsyncDisposable
{
    // Manifest footer trailer: u16 major + u16 minor identifying the
    // manifest *file* format (not the data files). pylance/lance-rs
    // currently writes (0, 2). The on-disk reader doesn't validate
    // these, but matching upstream avoids surprises with other tools.
    private const ushort ManifestMajorVersion = 0;
    private const ushort ManifestMinorVersion = 2;

    // lance-table 14.0.3 feature_flags.rs.
    private const ulong FlagDeletionFiles = 1;
    private const ulong FlagV2DeprecatedMarker = 4;
    private const ulong FlagBasePaths = 16;
    // The writer flags this writer honours: it reads and writes deletion files and carries base_paths. It does not
    // assign stable row ids (2) or carry table config (8), so a manifest needing either would lose it on commit.
    private const ulong WritableFlags = FlagDeletionFiles | FlagV2DeprecatedMarker | FlagBasePaths;

    private readonly string _datasetPath;
    private readonly LanceWriteMode _mode;
    private readonly LanceCompressionScheme _compression;
    // For Append: the existing manifest (its fields are preserved, its
    // fragments are carried forward). For Create/Overwrite: null.
    private readonly LanceManifest? _baseManifest;
    // For Overwrite: the latest version we read (so the new manifest
    // bumps to readVersion+1 instead of always 1). 0 if no prior dataset.
    private readonly ulong _readVersion;
    // The base_paths of the manifest this session builds on (Append: the base manifest; Overwrite: the latest
    // version), carried into the new manifest as lance carries them (#990). Empty for Create.
    private readonly IReadOnlyList<BasePath> _basePaths;
    // The manifest this session commits on top of (Append: the base manifest; Overwrite: the latest version, or null
    // when there is none; Create: null), whose fragment id high-water mark the new manifest keeps.
    private readonly LanceManifest? _previousManifest;
    // For Append: the base manifest's index section, carried into the new manifest (#1002). Null otherwise.
    private readonly IndexSection? _baseIndices;

    private LanceFileWriter _currentFileWriter;
    private string _currentDataFileName;
    private readonly List<CompletedFragment> _completedFragments = new();
    // Canonical schema (taken from the first finished fragment in this
    // session). New fragments must match exactly.
    private IReadOnlyList<LanceField>? _sessionFields;
    private bool _finished;
    private bool _disposed;

    /// <summary>
    /// The underlying writer for the CURRENT fragment. Use it to add
    /// columns. Switching to a new fragment via <see cref="NewFragmentAsync"/>
    /// returns a fresh writer here. Call <see cref="FinishAsync"/> on the
    /// dataset writer (NOT on the inner writer) when done — finishing the
    /// dataset closes the active file and emits the manifest.
    /// </summary>
    public LanceFileWriter FileWriter => _currentFileWriter;

    private LanceDatasetWriter(
        string datasetPath, LanceWriteMode mode, LanceCompressionScheme compression,
        LanceManifest? baseManifest, ulong readVersion, IReadOnlyList<BasePath> basePaths,
        LanceManifest? previousManifest, IndexSection? baseIndices,
        LanceFileWriter fileWriter, string dataFileName)
    {
        _datasetPath = datasetPath;
        _mode = mode;
        _compression = compression;
        _baseManifest = baseManifest;
        _readVersion = readVersion;
        _basePaths = basePaths;
        _previousManifest = previousManifest;
        _baseIndices = baseIndices;
        _currentFileWriter = fileWriter;
        _currentDataFileName = dataFileName;
    }

    /// <summary>
    /// Creates an empty Lance dataset at <paramref name="datasetPath"/>.
    /// Throws <see cref="InvalidOperationException"/> if the path already
    /// contains a Lance dataset. Use <see cref="AppendAsync"/> or
    /// <see cref="OverwriteAsync"/> for those cases. <paramref name="fileVersion"/>
    /// is the data files' Lance version (default <see cref="LanceVersion.V2_2"/>);
    /// pass <see cref="LanceVersion.V2_1"/> for readers older than pylance
    /// 2.0.0. A v2.1 dataset can't hold a Map column. <see cref="LanceVersion.V2_0"/>
    /// makes a 2.0 dataset: uncompressed, with no Map column and no struct nulls.
    /// </summary>
    public static ValueTask<LanceDatasetWriter> CreateAsync(
        string datasetPath, CancellationToken cancellationToken = default,
        LanceCompressionScheme compression = LanceCompressionScheme.None,
        LanceVersion? fileVersion = null)
        => OpenInternalAsync(datasetPath, LanceWriteMode.Create, compression, fileVersion, cancellationToken);

    /// <summary>
    /// Opens an existing Lance dataset for appending new fragments. The
    /// new fragments' schema must match the existing dataset's schema
    /// (same field names, types, and ids). Throws if no manifest exists
    /// at <paramref name="datasetPath"/>. The new files take the dataset's own
    /// data-storage version (v2.2 when its schema has a Map column);
    /// <paramref name="fileVersion"/>, if given, must be that version.
    /// </summary>
    public static ValueTask<LanceDatasetWriter> AppendAsync(
        string datasetPath, CancellationToken cancellationToken = default,
        LanceCompressionScheme compression = LanceCompressionScheme.None,
        LanceVersion? fileVersion = null)
        => OpenInternalAsync(datasetPath, LanceWriteMode.Append, compression, fileVersion, cancellationToken);

    /// <summary>
    /// Opens an existing Lance dataset (or creates a new one) and prepares
    /// to overwrite its contents. The new manifest's version is one more
    /// than the latest existing version (or 1 if no prior version) and
    /// references only the new fragments. Old data files remain on disk
    /// for a future vacuum step to clean up. <paramref name="fileVersion"/> is
    /// as for <see cref="CreateAsync"/>.
    /// </summary>
    public static ValueTask<LanceDatasetWriter> OverwriteAsync(
        string datasetPath, CancellationToken cancellationToken = default,
        LanceCompressionScheme compression = LanceCompressionScheme.None,
        LanceVersion? fileVersion = null)
        => OpenInternalAsync(datasetPath, LanceWriteMode.Overwrite, compression, fileVersion, cancellationToken);

    private static async ValueTask<LanceDatasetWriter> OpenInternalAsync(
        string datasetPath, LanceWriteMode mode,
        LanceCompressionScheme compression,
        LanceVersion? fileVersion,
        CancellationToken cancellationToken)
    {
        if (datasetPath is null) throw new ArgumentNullException(nameof(datasetPath));
        // Before anything is created: a refused Create must leave nothing behind
        // that would make a retry see "already contains a Lance dataset".
        if (fileVersion is { } requestedVersion && !requestedVersion.IsSupported)
            throw new ArgumentOutOfRangeException(
                nameof(fileVersion), requestedVersion, "LanceDatasetWriter writes Lance v2.0, v2.1 and v2.2 files only.");
        // A 2.0 writer takes no compression (LanceFileWriter refuses it); refused here, before any directory exists.
        if (fileVersion is { IsV2_0: true } && compression != LanceCompressionScheme.None)
            throw new NotSupportedException(
                $"LanceDatasetWriter writes Lance 2.0 files uncompressed only; got compression {compression}.");
        // The two spellings of 2.0 name the same version; the writer records it as (2, 0).
        if (fileVersion is { IsV2_0: true }) fileVersion = LanceVersion.V2_0;

        LanceManifest? baseManifest = null;
        LanceManifest? previousManifest = null;
        IndexSection? baseIndices = null;
        bool createdRoot = false;
        ulong readVersion = 0;
        IReadOnlyList<BasePath> basePaths = System.Array.Empty<BasePath>();

        if (mode == LanceWriteMode.Create)
        {
            if (Directory.Exists(datasetPath))
            {
                if (Directory.Exists(Path.Combine(datasetPath, "_versions"))
                    || Directory.Exists(Path.Combine(datasetPath, "data")))
                    throw new InvalidOperationException(
                        $"Path '{datasetPath}' already contains a Lance dataset. " +
                        "Use AppendAsync or OverwriteAsync to modify it.");
            }
            else
            {
                Directory.CreateDirectory(datasetPath);
                createdRoot = true;
            }
        }
        else if (mode == LanceWriteMode.Append)
        {
            if (!Directory.Exists(datasetPath)
                || !Directory.Exists(Path.Combine(datasetPath, "_versions")))
                throw new InvalidOperationException(
                    $"Path '{datasetPath}' does not contain a Lance dataset; " +
                    "cannot append. Use CreateAsync to make a new one.");

            var fs = new EngineeredWood.IO.Local.LocalTableFileSystem(datasetPath);
            var entry = await ManifestPathResolver.ResolveLatestAsync(fs, cancellationToken)
                .ConfigureAwait(false);
            (baseManifest, baseIndices) = await ManifestReader.ReadWithIndicesAsync(fs, entry.Path, cancellationToken)
                .ConfigureAwait(false);
            ThrowIfUnwritable(baseManifest, datasetPath);
            ThrowIfIndicesUnreadable(baseManifest, baseIndices, new LanceFileLocator(fs, baseManifest, resolver: null));
            readVersion = baseManifest.Version;
            basePaths = baseManifest.BasePaths;
            previousManifest = baseManifest;
        }
        else // Overwrite
        {
            if (Directory.Exists(datasetPath)
                && Directory.Exists(Path.Combine(datasetPath, "_versions")))
            {
                var fs = new EngineeredWood.IO.Local.LocalTableFileSystem(datasetPath);
                var entries = await ManifestPathResolver.ListAllAsync(fs, cancellationToken)
                    .ConfigureAwait(false);
                if (entries.Count > 0)
                {
                    var latest = await ManifestReader.ReadAsync(fs, entries[0].Path, cancellationToken)
                        .ConfigureAwait(false);
                    ThrowIfUnwritable(latest, datasetPath);
                    readVersion = latest.Version;
                    // lance keeps the bases on an overwrite (measured, pylance 14.0.3, overwrite of a shallow
                    // clone): older versions still name them, and so may an index.
                    basePaths = latest.BasePaths;
                    // Its indices are not: lance drops every index on an overwrite, whose schema may change.
                    previousManifest = latest;
                }
            }
            else if (!Directory.Exists(datasetPath))
            {
                Directory.CreateDirectory(datasetPath);
            }
        }

        // The first fragment's id must fit max_fragment_id, checked before any file is created.
        ThrowIfNoFragmentIdLeft(previousManifest, fragmentsAdded: 1, datasetPath);

        // Append keeps the dataset's version (and v2.2 for a Map schema), so its
        // columns can be written in schema order. lance refuses a dataset whose
        // data files don't all share the manifest's version, so an explicit
        // different one is refused rather than written.
        LanceVersion version;
        if (mode == LanceWriteMode.Append)
        {
            version = FileVersionFor(baseManifest!, schema: null, datasetPath);
            if (version.IsV2_0 && compression != LanceCompressionScheme.None)
                throw new NotSupportedException(
                    $"Cannot append compressed files to the Lance 2.0 dataset at '{datasetPath}': "
                    + "LanceDatasetWriter writes Lance 2.0 files uncompressed only.");
            if (fileVersion is { } requested && requested != version)
                throw new ArgumentException(
                    $"Cannot append Lance v{requested} files to the dataset at '{datasetPath}', whose data "
                    + $"files are v{version}: lance requires every data file to share the dataset's version.",
                    nameof(fileVersion));
        }
        else
        {
            version = fileVersion ?? LanceVersion.V2_2;
        }
        string[] subdirectories =
        {
            Path.Combine(datasetPath, "data"),
            Path.Combine(datasetPath, "_versions"),
            Path.Combine(datasetPath, "_transactions"),
        };
        string dataFileName = Guid.NewGuid().ToString("N") + ".lance";
        var created = new List<string>();
        if (createdRoot) created.Add(datasetPath);
        LanceFileWriter fileWriter;
        try
        {
            foreach (string dir in subdirectories)
            {
                if (Directory.Exists(dir)) continue;
                Directory.CreateDirectory(dir);
                created.Add(dir);
            }

            fileWriter = await LanceFileWriter.CreateAsync(
                Path.Combine(datasetPath, "data", dataFileName), cancellationToken, compression,
                version).ConfigureAwait(false);
        }
        catch
        {
            // Remove what this call created (only while still empty), so a
            // failed Create can be retried.
            for (int i = created.Count - 1; i >= 0; i--)
            {
                try
                {
                    if (Directory.Exists(created[i])
                        && !Directory.EnumerateFileSystemEntries(created[i]).Any())
                        Directory.Delete(created[i]);
                }
                catch (IOException) { }
                catch (UnauthorizedAccessException) { }
            }
            throw;
        }

        return new LanceDatasetWriter(
            datasetPath, mode, compression, baseManifest, readVersion, basePaths,
            previousManifest, baseIndices, fileWriter, dataFileName);
    }

    /// <summary>
    /// Closes the current fragment's data file and starts a new one. Both
    /// fragments end up in the same manifest version when
    /// <see cref="FinishAsync"/> is called. Each subsequent fragment must
    /// have the same schema (field names, types, and ids) as the first.
    /// Throws if the current fragment has no rows yet — empty fragments
    /// aren't representable in the manifest.
    /// </summary>
    public async Task NewFragmentAsync(CancellationToken cancellationToken = default)
    {
        if (_disposed) throw new ObjectDisposedException(nameof(LanceDatasetWriter));
        if (_finished)
            throw new InvalidOperationException(
                "Dataset writer has already been finalised; cannot start a new fragment.");

        if (_currentFileWriter.TotalRows == 0)
            throw new InvalidOperationException(
                "Current fragment has no rows yet; write at least one column before starting a new fragment.");

        // The next fragment uses this one's version, so the fragments agree.
        // Before closing the current fragment, so a refusal leaves this writer able to finish without the new one.
        ThrowIfNoFragmentIdLeft(_previousManifest, _completedFragments.Count + 2, _datasetPath);
        LanceVersion version = _currentFileWriter.Version;
        await CloseCurrentFragmentAsync(cancellationToken).ConfigureAwait(false);

        // Open the next fragment's writer.
        string newName = Guid.NewGuid().ToString("N") + ".lance";
        string newPath = Path.Combine(_datasetPath, "data", newName);
        _currentFileWriter = await LanceFileWriter.CreateAsync(
            newPath, cancellationToken, _compression, version).ConfigureAwait(false);
        _currentDataFileName = newName;
    }

    /// <summary>
    /// Closes the current data file (if it has rows) and writes the
    /// transaction + manifest files. For Append: the new manifest
    /// preserves the base dataset's fields and fragments and appends the
    /// new ones with bumped fragment ids. For Overwrite: only the new
    /// fragments are referenced. Idempotent on success.
    /// </summary>
    public async Task FinishAsync(CancellationToken cancellationToken = default)
    {
        if (_disposed) throw new ObjectDisposedException(nameof(LanceDatasetWriter));
        if (_finished) return;

        if (_currentFileWriter.TotalRows > 0)
        {
            await CloseCurrentFragmentAsync(cancellationToken).ConfigureAwait(false);
        }
        else
        {
            // No rows in current writer; just dispose it. An unfinished
            // writer's file is never completed, so nothing is left on disk.
            await _currentFileWriter.DisposeAsync().ConfigureAwait(false);
        }

        if (_completedFragments.Count == 0)
            throw new InvalidOperationException(
                "Cannot finalise a Lance dataset with no fragments.");

        // For Append, validate our session schema against the base manifest.
        IReadOnlyList<LanceField> sessionFields = _sessionFields!;
        if (_mode == LanceWriteMode.Append)
        {
            // Not the encoding: lance's own append compares Arrow schemas, which carry none, and pylance gives a
            // struct NONE where this writer gives it PLAIN (#1016).
            ValidateSchemaMatches(
                _baseManifest!.Fields, sessionFields,
                "the appended fragments", compareEncoding: false);
        }

        // --- Build the transaction proto ---
        string txnUuid = Guid.NewGuid().ToString();
        // Transaction filename convention: {read_version}-{uuid}.txn —
        // the read_version prefix lets concurrent appenders detect
        // version conflicts at the filename level.
        string txnFileName = $"{_readVersion}-{txnUuid}.txn";
        var transaction = new Transaction
        {
            ReadVersion = _readVersion,
            Uuid = txnUuid,
        };
        byte[] transactionBytes = transaction.ToByteArray();
        await WriteAllBytesAsyncCompat(
            Path.Combine(_datasetPath, "_transactions", txnFileName),
            transactionBytes, cancellationToken).ConfigureAwait(false);

        // --- Build the manifest proto ---
        LanceManifest manifest = BuildManifest(sessionFields, txnFileName);
        // Append keeps the base's indices: the new fragments are in no segment's bitmap, so readers scan them.
        // Create and Overwrite have none.
        IndexSection? indices = _mode == LanceWriteMode.Append ? CarryIndices(_baseIndices, manifest) : null;
        await WriteManifestFileAsync(_datasetPath, manifest, _previousManifest, indices, transactionBytes,
                cancellationToken)
            .ConfigureAwait(false);
        _finished = true;
    }

    /// <summary>
    /// Carries <paramref name="basePaths"/> (the manifest's the operation read) into <paramref name="manifest"/>, as
    /// lance does on every commit (#990). The fragments it carries keep their <c>base_id</c>s, so their files stay
    /// where they are; every file this writer creates goes under the dataset root, with no <c>base_id</c>. The
    /// feature flags the bases need are set at commit (<see cref="ApplyFeatureFlags"/>).
    /// </summary>
    private static void CarryBasePaths(IReadOnlyList<BasePath> basePaths, LanceManifest manifest)
    {
        if (basePaths.Count == 0)
            return;
        foreach (var basePath in basePaths)
            manifest.BasePaths.Add(basePath.Clone());
    }

    /// <summary>
    /// Sets the reader and writer feature flags <paramref name="manifest"/>'s contents need, recomputed from scratch
    /// as lance-table 14.0.3 <c>apply_feature_flags</c> does: <c>FLAG_DELETION_FILES</c> when any fragment has a
    /// deletion file, carried or new, and <c>FLAG_BASE_PATHS</c> when it lists bases, so that a reader without either
    /// feature refuses the dataset rather than read it wrong. The flags this writer cannot maintain (stable row ids,
    /// table config) are refused before it writes anything (<see cref="ThrowIfUnwritable"/>), so none is lost here.
    /// </summary>
    private static void ApplyFeatureFlags(LanceManifest manifest)
    {
        ulong flags = 0;
        if (manifest.Fragments.Any(f => f.DeletionFile is not null))
            flags |= FlagDeletionFiles;
        if (manifest.BasePaths.Count > 0)
            flags |= FlagBasePaths;
        manifest.ReaderFeatureFlags = flags;
        manifest.WriterFeatureFlags = flags;
    }

    // lance-table 14.0.3 system_index: indices lance maintains itself, whose bitmaps are lineage rather than coverage.
    private const string FragReuseIndexName = "__lance_frag_reuse";
    private const string MemWalIndexName = "__lance_mem_wal";

    /// <summary>
    /// The index segments of <paramref name="baseIndices"/> that stay valid in <paramref name="manifest"/>, the
    /// manifest an Append, Delete, Update or Compact commits on top of the one they came from (#1002); null for
    /// none. Each segment answers only for the fragments in its <c>fragment_bitmap</c>, and none of those operations
    /// rewrites a fragment in place: new rows go to new fragments, which no bitmap names (their ids are above the
    /// high-water mark, <see cref="NextFragmentId"/>), deletion files only hide rows, and a fragment that is dropped
    /// leaves an id no fragment takes again. So a carried segment never answers wrongly, as lance-table 14.0.3
    /// <c>build_manifest</c> also carries them through these operations (it rewrites bitmaps only when it remaps the
    /// index files themselves, or rewrites a column in place, which EW never does).
    ///
    /// <para>A segment on a field the schema no longer has is dropped (lance's <c>retain_relevant_indices</c>).
    /// When the section holds a system index (fragment reuse, MemWAL), whose state follows the fragments lance
    /// rewrites, nothing is carried: dropping every index loses pruning but never answers wrongly, and is what EW's
    /// writer did before. Datasets whose indices need a feature flag (tagged fragment reuse, covering columns) are
    /// already refused (<see cref="ThrowIfUnwritable"/>).</para>
    /// </summary>
    private static IndexSection? CarryIndices(IndexSection? baseIndices, LanceManifest manifest)
    {
        if (baseIndices is null || baseIndices.Indices.Count == 0)
            return null;
        if (baseIndices.Indices.Any(i => i.Name is FragReuseIndexName or MemWalIndexName))
            return null;
        var fieldIds = new HashSet<int>(manifest.Fields.Select(f => f.Id));
        var carried = new IndexSection();
        foreach (var index in baseIndices.Indices)
            if (index.Fields.All(fieldIds.Contains))
                carried.Indices.Add(index.Clone());
        return carried.Indices.Count == 0 ? null : carried;
    }

    /// <summary>
    /// The highest fragment id <paramref name="manifest"/> has ever used: its <c>max_fragment_id</c> or its largest
    /// fragment id, whichever is larger, or null when it has neither (lance-table 14.0.3
    /// <c>Manifest::max_fragment_id</c>, which a stored value decides alone; a manifest from an EW writer that did
    /// not keep it may have a larger fragment).
    /// </summary>
    private static ulong? FragmentHighWater(LanceManifest? manifest)
    {
        if (manifest is null)
            return null;
        ulong? high = manifest.HasMaxFragmentId ? manifest.MaxFragmentId : null;
        foreach (var fragment in manifest.Fragments)
            if (high is not { } h || fragment.Id > h)
                high = fragment.Id;
        return high;
    }

    /// <summary>
    /// The id of the first fragment a commit on top of <paramref name="previous"/> adds: above every id the dataset
    /// has used, so an id never names two sets of rows. An index segment's bitmap, a deletion file's name, and
    /// lance's caches all key on it; a reused id would let a carried segment claim rows it never saw (#1002).
    /// </summary>
    private static ulong NextFragmentId(LanceManifest? previous)
        => FragmentHighWater(previous) is { } high ? high + 1 : 0;

    /// <summary>
    /// Sets <paramref name="manifest"/>'s <c>max_fragment_id</c> to the highest fragment id it or
    /// <paramref name="previous"/> has used, as lance-table 14.0.3 carries it forward and raises it
    /// (<c>update_max_fragment_id</c>), so a fragment dropped from the end keeps its id from being taken again. It
    /// stays unset only when nothing has used an id. A high-water mark that does not fit the field's u32 refuses the
    /// commit before the manifest is written: left unset, it would let a later commit take ids again from the
    /// fragments that remain, or from 0, and a carried index would claim those fragments' rows.
    /// </summary>
    private static void ApplyMaxFragmentId(LanceManifest manifest, LanceManifest? previous)
    {
        ulong? high = FragmentHighWater(manifest);
        if (FragmentHighWater(previous) is { } before && (high is not { } h || before > h))
            high = before;
        if (high is not { } value)
        {
            manifest.ClearMaxFragmentId();
            return;
        }
        if (value > uint.MaxValue)
            throw new NotSupportedException(
                $"Cannot commit version {manifest.Version}: its fragment ids reach {value}, beyond the u32 "
                + "max_fragment_id lance records, so later commits could not avoid reusing an id.");
        manifest.MaxFragmentId = (uint)value;
    }

    /// <summary>
    /// Pack a manifest proto, its transaction proto and, when there are indices, its index section into the on-disk
    /// manifest file format (index-section-len + index section, when present, + transaction-len + transaction +
    /// manifest-len + manifest + 16-byte trailer with the manifest-len position, file version, and "LANC" magic) and
    /// write it to <c>_versions/{u64::MAX - version}.manifest</c>. The index section goes first, at position 0, where
    /// lance-table 14.0.3 <c>do_write_manifest</c> puts it. Used by both the
    /// regular write path and out-of-band ops like
    /// <see cref="DeleteRowsAsync(string, IReadOnlyDictionary{ulong, IReadOnlyList{int}}, CancellationToken)"/>.
    /// <paramref name="previous"/> is the manifest the commit builds on (null for a new dataset), whose fragment id
    /// high-water mark the new one keeps.
    /// <para>This write IS the commit, so it creates the file only if no writer has created that version yet, in one
    /// atomic step (<see cref="ITableFileSystem.TryWriteAllBytesAsync"/>), as lance commits with put-if-not-exists.
    /// A version another writer took first throws <see cref="LanceCommitConflictException"/> and leaves that
    /// writer's manifest as it was; the file never appears half-written, because it is moved into place whole.</para>
    /// </summary>
    private static async Task WriteManifestFileAsync(
        string datasetPath, LanceManifest manifest, LanceManifest? previous, IndexSection? indices,
        byte[] transactionBytes, CancellationToken cancellationToken)
    {
        ApplyFeatureFlags(manifest);
        ApplyMaxFragmentId(manifest, previous);
        // The index section's position is this file's, never one carried from another manifest, whose offset would
        // point at unrelated bytes of this one (lance-table 14.0.3 do_write_manifest sets it the same way). A manifest
        // without one has no indices, for lance and for EW's reader (#991).
        byte[]? indexBytes = indices is { Indices.Count: > 0 } ? indices.ToByteArray() : null;
        if (indexBytes is null)
            manifest.ClearIndexSection();
        else
            manifest.IndexSection = 0;
        // Stamp every manifest with its commit timestamp (UTC). Lance
        // readers — including ours — use this for time-based time-travel
        // (`OpenAsync(path, asOf: ...)`). Don't overwrite an existing
        // timestamp; the manifest builder may already have set one (e.g.
        // when copying a manifest forward without a real new commit).
        if (manifest.Timestamp is null)
            manifest.Timestamp = PbTimestamp.FromDateTime(DateTime.UtcNow);
        byte[] manifestBytes = manifest.ToByteArray();
        long indexSize = indexBytes is null ? 0 : sizeof(uint) + indexBytes.Length;
        long bodySize = indexSize
                      + sizeof(uint) + transactionBytes.Length
                      + sizeof(uint) + manifestBytes.Length;
        long manifestLenPos = indexSize + sizeof(uint) + transactionBytes.Length;
        long totalSize = bodySize + 16;

        byte[] buf = new byte[checked((int)totalSize)];
        int cursor = 0;
        if (indexBytes is not null)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(
                buf.AsSpan(cursor, sizeof(uint)), checked((uint)indexBytes.Length));
            cursor += sizeof(uint);
            indexBytes.CopyTo(buf, cursor);
            cursor += indexBytes.Length;
        }
        BinaryPrimitives.WriteUInt32LittleEndian(
            buf.AsSpan(cursor, sizeof(uint)), checked((uint)transactionBytes.Length));
        cursor += sizeof(uint);
        transactionBytes.CopyTo(buf, cursor);
        cursor += transactionBytes.Length;

        BinaryPrimitives.WriteUInt32LittleEndian(
            buf.AsSpan(cursor, sizeof(uint)), checked((uint)manifestBytes.Length));
        cursor += sizeof(uint);
        manifestBytes.CopyTo(buf, cursor);
        cursor += manifestBytes.Length;

        BinaryPrimitives.WriteUInt64LittleEndian(
            buf.AsSpan(cursor, sizeof(ulong)), (ulong)manifestLenPos);
        cursor += sizeof(ulong);
        BinaryPrimitives.WriteUInt16LittleEndian(
            buf.AsSpan(cursor, sizeof(ushort)), ManifestMajorVersion);
        cursor += sizeof(ushort);
        BinaryPrimitives.WriteUInt16LittleEndian(
            buf.AsSpan(cursor, sizeof(ushort)), ManifestMinorVersion);
        cursor += sizeof(ushort);
        buf[cursor++] = (byte)'L';
        buf[cursor++] = (byte)'A';
        buf[cursor++] = (byte)'N';
        buf[cursor++] = (byte)'C';

        ulong encodedName = ulong.MaxValue - manifest.Version;
        string manifestFileName = encodedName.ToString(System.Globalization.CultureInfo.InvariantCulture)
                                + ".manifest";
        var fs = new EngineeredWood.IO.Local.LocalTableFileSystem(datasetPath);
        if (!await fs.TryWriteAllBytesAsync(ManifestPathResolver.VersionsDirectory + manifestFileName, buf,
                cancellationToken).ConfigureAwait(false))
            throw new LanceCommitConflictException(manifest.Version);
    }

    /// <summary>
    /// Build the manifest combining base (Append) or fresh schema
    /// (Create/Overwrite) with the new fragments produced this session.
    /// </summary>
    private LanceManifest BuildManifest(
        IReadOnlyList<LanceField> sessionFields, string transactionFileName)
    {
        var newFragments = new List<DataFragment>(_completedFragments.Count);
        // Above every id the dataset has used, for Overwrite too, as lance numbers an overwrite's fragments.
        ulong nextFragmentId = NextFragmentId(_previousManifest);
        ulong nextVersion = _readVersion + 1;
        IEnumerable<LanceField> manifestFields;

        if (_mode == LanceWriteMode.Append)
        {
            // Use existing fields and field ids (already validated they
            // match our session fields).
            manifestFields = _baseManifest!.Fields;
            // Carry forward existing fragments; the new ones are numbered after them.
            foreach (var frag in _baseManifest.Fragments)
                newFragments.Add(frag.Clone());
        }
        else
        {
            manifestFields = sessionFields;
        }

        foreach (var fragment in _completedFragments)
        {
            var dataFile = new DataFile
            {
                Path = fragment.FileName,
                FileMajorVersion = (uint)fragment.Version.Major,
                FileMinorVersion = (uint)fragment.Version.Minor,
                FileSizeBytes = (ulong)fragment.FileSizeBytes,
            };
            DataFileColumns.AddFields(dataFile, fragment.Fields, fragment.Version);
            var fragProto = new DataFragment
            {
                Id = nextFragmentId++,
                PhysicalRows = (ulong)fragment.TotalRows,
            };
            fragProto.Files.Add(dataFile);
            newFragments.Add(fragProto);
        }

        // lance refuses a dataset whose data files don't all share one version,
        // so check before committing: the new fragments against each other, and
        // for Append against the dataset's version (which the manifest keeps).
        LanceVersion newVersion = _completedFragments[0].Version;
        foreach (var fragment in _completedFragments)
            if (fragment.Version != newVersion)
                throw new InvalidOperationException(
                    $"The new fragments mix Lance v{newVersion} and v{fragment.Version} data files.");
        if (_mode == LanceWriteMode.Append
            && DatasetVersion(_baseManifest!, _datasetPath) is { } datasetVersion
            && NormalizeManifestVersion(datasetVersion) != $"{newVersion.Major}.{newVersion.Minor}")
            throw new InvalidOperationException(
                $"The appended fragments are Lance v{newVersion} files, but the dataset's are v{datasetVersion}.");

        var manifest = new LanceManifest
        {
            Version = nextVersion,
            TransactionFile = transactionFileName,
            DataFormat = _mode == LanceWriteMode.Append && _baseManifest!.DataFormat is { } baseFormat
                ? NormalizedClone(baseFormat)
                : new LanceManifest.Types.DataStorageFormat
                {
                    FileFormat = "lance",
                    Version = $"{newVersion.Major}.{newVersion.Minor}",
                },
        };
        foreach (var f in manifestFields)
            manifest.Fields.Add(f);
        manifest.Fragments.AddRange(newFragments);
        CarryBasePaths(_basePaths, manifest);
        return manifest;
    }

    private async Task CloseCurrentFragmentAsync(CancellationToken cancellationToken)
    {
        // An appended file carries the dataset's field ids, which drop_columns leaves with gaps (#1016), as Update and
        // Compact's files do (#995). A file whose fields don't match the manifest's shape keeps its own ids, and
        // FinishAsync refuses it (ValidateSchemaMatches) before anything is committed.
        if (_mode == LanceWriteMode.Append
            && DataFileColumns.TryManifestIdsFor(_baseManifest!.Fields, _currentFileWriter.SchemaFields, out _) is { } ids)
            _currentFileWriter.RenumberFields(ids);
        await _currentFileWriter.FinishAsync(cancellationToken).ConfigureAwait(false);
        // Capture metadata BEFORE disposing the writer (FinalSizeBytes is
        // valid only after FinishAsync).
        long size = _currentFileWriter.FinalSizeBytes;
        long rows = _currentFileWriter.TotalRows;
        // Snapshot the schema fields by deep-cloning each LanceField so
        // later writers' state can't mutate our view.
        var fields = _currentFileWriter.SchemaFields
            .Select(f => f.Clone())
            .ToList();
        var version = _currentFileWriter.Version;

        await _currentFileWriter.DisposeAsync().ConfigureAwait(false);

        if (_sessionFields is null)
        {
            _sessionFields = fields;
        }
        else
        {
            ValidateSchemaMatches(_sessionFields, fields,
                $"fragment {_completedFragments.Count + 1}");
        }

        _completedFragments.Add(new CompletedFragment(
            _currentDataFileName, size, rows, fields, version));
    }

    /// <summary>
    /// Validate that <paramref name="actual"/>'s field list matches
    /// <paramref name="expected"/> exactly (same length, same id, name,
    /// parent_id, logical_type, and unless <paramref name="compareEncoding"/>
    /// is false, encoding per field).
    /// </summary>
    private static void ValidateSchemaMatches(
        IReadOnlyList<LanceField> expected,
        IReadOnlyList<LanceField> actual,
        string subject,
        bool compareEncoding = true)
    {
        if (expected.Count != actual.Count)
            throw new InvalidOperationException(
                $"Schema mismatch in {subject}: expected {expected.Count} fields, got {actual.Count}.");
        for (int i = 0; i < expected.Count; i++)
        {
            var e = expected[i]; var a = actual[i];
            if (e.Id != a.Id || e.ParentId != a.ParentId
                || !string.Equals(e.Name, a.Name, StringComparison.Ordinal)
                || !string.Equals(e.LogicalType, a.LogicalType, StringComparison.Ordinal)
                || (compareEncoding && e.Encoding != a.Encoding))
            {
                throw new InvalidOperationException(
                    $"Schema mismatch in {subject} at field {i}: " +
                    $"expected (id={e.Id} parent={e.ParentId} name='{e.Name}' " +
                    $"logical='{e.LogicalType}' encoding={e.Encoding}), got " +
                    $"(id={a.Id} parent={a.ParentId} name='{a.Name}' " +
                    $"logical='{a.LogicalType}' encoding={a.Encoding}).");
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        // Dispose the current file writer (if not already finished).
        await _currentFileWriter.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Marks a set of rows as deleted in the dataset at
    /// <paramref name="datasetPath"/>. Writes a per-fragment deletion
    /// file under <c>_deletions/</c> for each affected fragment, then
    /// publishes a new manifest version where those fragments carry a
    /// <c>deletion_file</c> reference. Returns the new version number.
    ///
    /// <para><paramref name="deletedOffsetsByFragment"/> maps a fragment
    /// id to the per-fragment row offsets that should be deleted (0 ≤
    /// offset &lt; fragment.PhysicalRows). Fragments not present in the
    /// map are unchanged. If a fragment already has a deletion file from
    /// a prior version, the new offsets are merged with the existing
    /// ones.</para>
    ///
    /// <para>Returns the current version (no-op) when the map is empty.
    /// All deletion files use the Arrow IPC format
    /// (<c>DeletionFileType.ARROW_ARRAY</c>) — a single Int32 column of
    /// row offsets — which is the simplest and most broadly compatible
    /// shape; switching to Roaring bitmaps for dense deletes is a
    /// follow-up.</para>
    /// </summary>
    public static ValueTask<long> DeleteRowsAsync(
        string datasetPath,
        IReadOnlyDictionary<ulong, IReadOnlyList<int>> deletedOffsetsByFragment,
        CancellationToken cancellationToken = default)
        => DeleteRowsCoreAsync(datasetPath, deletedOffsetsByFragment, resolver: null, cancellationToken);

    /// <inheritdoc cref="DeleteRowsAsync(string, IReadOnlyDictionary{ulong, IReadOnlyList{int}}, CancellationToken)"/>
    /// <param name="datasetPath">The dataset.</param>
    /// <param name="deletedOffsetsByFragment">The row offsets to delete, by fragment id.</param>
    /// <param name="options">Reaches an existing deletion file under another base
    /// (<see cref="LanceWriteOptions.StorageResolver"/>).</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    public static ValueTask<long> DeleteRowsAsync(
        string datasetPath,
        IReadOnlyDictionary<ulong, IReadOnlyList<int>> deletedOffsetsByFragment,
        LanceWriteOptions options,
        CancellationToken cancellationToken = default)
    {
        if (options is null) throw new ArgumentNullException(nameof(options));
        return DeleteRowsCoreAsync(datasetPath, deletedOffsetsByFragment, options.StorageResolver, cancellationToken);
    }

    /// <param name="afterRead">Test seam: runs once the base version is read and before any file is written, so a
    /// test can commit a competing operation at the same read version.</param>
    internal static async ValueTask<long> DeleteRowsCoreAsync(
        string datasetPath,
        IReadOnlyDictionary<ulong, IReadOnlyList<int>> deletedOffsetsByFragment,
        StorageResolver? resolver,
        CancellationToken cancellationToken,
        Func<ValueTask>? afterRead = null)
    {
        if (datasetPath is null) throw new ArgumentNullException(nameof(datasetPath));
        if (deletedOffsetsByFragment is null)
            throw new ArgumentNullException(nameof(deletedOffsetsByFragment));
        if (!Directory.Exists(datasetPath)
            || !Directory.Exists(Path.Combine(datasetPath, "_versions")))
            throw new InvalidOperationException(
                $"Path '{datasetPath}' does not contain a Lance dataset.");

        // Read the current manifest to figure out what version we're
        // building on top of and what fragments exist.
        var (_, baseManifest, locator, baseIndices) = await OpenLatestAsync(datasetPath, resolver, cancellationToken)
            .ConfigureAwait(false);
        ulong readVersion = baseManifest.Version;
        if (afterRead is not null)
            await afterRead().ConfigureAwait(false);

        // Filter out empty work and validate fragment ids upfront.
        var work = deletedOffsetsByFragment
            .Where(kv => kv.Value is not null && kv.Value.Count > 0)
            .ToDictionary(kv => kv.Key, kv => kv.Value);
        if (work.Count == 0)
            return (long)readVersion;

        var fragById = baseManifest.Fragments.ToDictionary(f => f.Id);
        foreach (var fragId in work.Keys)
        {
            if (!fragById.ContainsKey(fragId))
                throw new ArgumentException(
                    $"Fragment id {fragId} is not in the dataset (have ids: " +
                    $"[{string.Join(", ", fragById.Keys)}]).",
                    nameof(deletedOffsetsByFragment));
        }

        ulong newVersion = readVersion + 1;
        ulong newDeletionId = NewDeletionFileId();

        // Merge each affected fragment's offsets with its existing deletion
        // mask. Every existing mask is read before any file is written, so a
        // mask that cannot be read (one under a base the resolver does not
        // reach, say) refuses the operation with the dataset unchanged.
        var mergedByFragment = new Dictionary<ulong, HashSet<int>>(work.Count);
        foreach (var oldFrag in baseManifest.Fragments)
        {
            if (!work.TryGetValue(oldFrag.Id, out var newOffsetsList))
                continue;

            var merged = new HashSet<int>();
            if (oldFrag.DeletionFile is not null && oldFrag.DeletionFile.NumDeletedRows > 0)
            {
                var existing = await ReadDeletionMaskAsync(locator, oldFrag, cancellationToken)
                    .ConfigureAwait(false);
                foreach (int off in existing.DeletedOffsets)
                    merged.Add(off);
            }
            ulong physicalRows = oldFrag.PhysicalRows;
            foreach (int off in newOffsetsList)
            {
                if (off < 0 || (ulong)off >= physicalRows)
                    throw new ArgumentOutOfRangeException(
                        nameof(deletedOffsetsByFragment),
                        $"Row offset {off} out of range for fragment {oldFrag.Id} " +
                        $"(physical_rows={physicalRows}).");
                merged.Add(off);
            }
            mergedByFragment[oldFrag.Id] = merged;
        }

        Directory.CreateDirectory(Path.Combine(datasetPath, "_deletions"));

        // Build the new fragments list — unaffected fragments cloned
        // verbatim, affected ones get a fresh deletion_file reference.
        var newFragments = new List<DataFragment>(baseManifest.Fragments.Count);
        foreach (var oldFrag in baseManifest.Fragments)
        {
            if (!mergedByFragment.TryGetValue(oldFrag.Id, out var merged))
            {
                newFragments.Add(oldFrag.Clone());
                continue;
            }

            // Write the deletion file under the dataset root (no base_id),
            // wherever the fragment's previous one was. Path format matches
            // the reader's expectation:
            // _deletions/{fragmentId}-{readVersion}-{id}.arrow.
            string deletionFileName =
                $"{oldFrag.Id}-{readVersion}-{newDeletionId}.arrow";
            string deletionFilePath = Path.Combine(
                datasetPath, "_deletions", deletionFileName);
            await WriteDeletionFileArrowAsync(
                deletionFilePath, merged, cancellationToken).ConfigureAwait(false);

            // Clone the fragment but replace the deletion_file ref.
            var newFrag = oldFrag.Clone();
            newFrag.DeletionFile = new DeletionFile
            {
                FileType = DeletionFile.Types.DeletionFileType.ArrowArray,
                ReadVersion = readVersion,
                Id = newDeletionId,
                NumDeletedRows = (ulong)merged.Count,
            };
            newFragments.Add(newFrag);
        }

        // --- Build the new manifest ---
        string txnUuid = Guid.NewGuid().ToString();
        string txnFileName = $"{readVersion}-{txnUuid}.txn";
        var transaction = new Transaction
        {
            ReadVersion = readVersion,
            Uuid = txnUuid,
        };
        byte[] transactionBytes = transaction.ToByteArray();
        await WriteAllBytesAsyncCompat(
            Path.Combine(datasetPath, "_transactions", txnFileName),
            transactionBytes, cancellationToken).ConfigureAwait(false);

        var newManifest = new LanceManifest
        {
            Version = newVersion,
            TransactionFile = txnFileName,
            DataFormat = DataFormatFor(baseManifest, written: null, datasetPath),
        };
        newManifest.Fields.AddRange(baseManifest.Fields);
        newManifest.Fragments.AddRange(newFragments);
        CarryBasePaths(baseManifest.BasePaths, newManifest);

        await WriteManifestFileAsync(datasetPath, newManifest, baseManifest,
                CarryIndices(baseIndices, newManifest), transactionBytes, cancellationToken)
            .ConfigureAwait(false);

        return (long)newVersion;
    }

    /// <summary>
    /// Deletes rows matching <paramref name="predicate"/> from the dataset
    /// at <paramref name="datasetPath"/>. For each fragment, reads the
    /// columns the predicate references, evaluates it, and collects the
    /// row offsets where it returns true; those offsets are then written
    /// out via <see cref="DeleteRowsAsync(string, IReadOnlyDictionary{ulong, IReadOnlyList{int}}, CancellationToken)"/>. Returns the new version
    /// number, or the current version when no rows match (no-op).
    ///
    /// <para>Rows already covered by an existing deletion file are
    /// skipped (no point re-marking them). Predicate-evaluation
    /// semantics match <see cref="LanceTable.ReadAsync(IReadOnlyList{string},
    /// Predicate, CancellationToken)"/>: a null result counts as
    /// not-true and the row stays.</para>
    /// </summary>
    public static ValueTask<long> DeleteAsync(
        string datasetPath, Predicate predicate,
        CancellationToken cancellationToken = default)
        => DeleteCoreAsync(datasetPath, predicate, resolver: null, cancellationToken);

    /// <inheritdoc cref="DeleteAsync(string, Predicate, CancellationToken)"/>
    /// <param name="datasetPath">The dataset.</param>
    /// <param name="predicate">The rows to delete.</param>
    /// <param name="options">Reaches existing data and deletion files under other bases
    /// (<see cref="LanceWriteOptions.StorageResolver"/>).</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    public static ValueTask<long> DeleteAsync(
        string datasetPath, Predicate predicate, LanceWriteOptions options,
        CancellationToken cancellationToken = default)
    {
        if (options is null) throw new ArgumentNullException(nameof(options));
        return DeleteCoreAsync(datasetPath, predicate, options.StorageResolver, cancellationToken);
    }

    private static async ValueTask<long> DeleteCoreAsync(
        string datasetPath, Predicate predicate, StorageResolver? resolver,
        CancellationToken cancellationToken)
    {
        if (datasetPath is null) throw new ArgumentNullException(nameof(datasetPath));
        if (predicate is null) throw new ArgumentNullException(nameof(predicate));
        if (!Directory.Exists(datasetPath)
            || !Directory.Exists(Path.Combine(datasetPath, "_versions")))
            throw new InvalidOperationException(
                $"Path '{datasetPath}' does not contain a Lance dataset.");

        // Read the latest manifest + Arrow schema.
        var (_, manifest, locator, _) = await OpenLatestAsync(datasetPath, resolver, cancellationToken)
            .ConfigureAwait(false);

        var lanceSchema = new EngineeredWood.Lance.Proto.Schema();
        lanceSchema.Fields.AddRange(manifest.Fields);
        var arrowSchema = EngineeredWood.Lance.Schema.LanceSchemaConverter.ToArrowSchema(lanceSchema);

        // Resolve which top-level columns the predicate touches.
        var refs = new HashSet<string>(StringComparer.Ordinal);
        CollectColumnReferences(predicate, refs);
        var readIndices = new List<int>(refs.Count);
        var readFields = new List<Apache.Arrow.Field>(refs.Count);
        foreach (string name in refs)
        {
            int idx = arrowSchema.GetFieldIndex(name);
            if (idx < 0)
                throw new ArgumentException(
                    $"Filter references unknown column '{name}'. " +
                    $"Available: [{string.Join(", ", arrowSchema.FieldsList.Select(f => f.Name))}].",
                    nameof(predicate));
            readIndices.Add(idx);
            readFields.Add(arrowSchema.FieldsList[idx]);
        }
        var readSchema = new Apache.Arrow.Schema(readFields, metadata: null);
        var evaluator = new ArrowRowEvaluator();

        var perFragmentDeletes = new Dictionary<ulong, IReadOnlyList<int>>();

        foreach (var fragment in manifest.Fragments)
        {
            DataFile file = fragment.Files[0];
            var dataFile = locator.ResolveDataFile(fragment, file);
            await using IRandomAccessFile raf = await dataFile.FileSystem
                .OpenReadAsync(dataFile.Path, cancellationToken)
                .ConfigureAwait(false);
            await using var reader = await EngineeredWood.Lance.LanceFileReader
                .OpenAsync(raf, ownsReader: false, cancellationToken)
                .ConfigureAwait(false);

            int rowCount = checked((int)reader.NumberOfRows);

            // Skip rows already deleted — no point re-marking them, and it
            // keeps the new deletion file minimal.
            DeletionMask? existing = null;
            if (fragment.DeletionFile is not null && fragment.DeletionFile.NumDeletedRows > 0)
            {
                existing = await ReadDeletionMaskAsync(locator, fragment, cancellationToken)
                    .ConfigureAwait(false);
            }

            // Read just the columns the predicate references and evaluate.
            var fileColumns = DataFileColumns.Create(manifest.Fields, fragment.Id, file, reader);
            var readArrays = new IArrowArray[readIndices.Count];
            for (int i = 0; i < readIndices.Count; i++)
                readArrays[i] = await fileColumns
                    .ReadAsync(readIndices[i], readFields[i], cancellationToken)
                    .ConfigureAwait(false);
            var readBatch = new RecordBatch(readSchema, readArrays, rowCount);

            BooleanArray mask = evaluator.EvaluatePredicate(predicate, readBatch);
            var toDelete = new List<int>();
            for (int i = 0; i < rowCount; i++)
            {
                if (existing is not null && existing.IsDeleted(i)) continue;
                bool? v = mask.IsNull(i) ? (bool?)null : mask.GetValue(i);
                if (v == true) toDelete.Add(i);
            }
            if (toDelete.Count > 0)
                perFragmentDeletes[fragment.Id] = toDelete;
        }

        if (perFragmentDeletes.Count == 0)
            return (long)manifest.Version;

        return await DeleteRowsCoreAsync(datasetPath, perFragmentDeletes, resolver, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Walk a predicate tree collecting the names of every column it
    /// references. Mirrors <see cref="LanceTable"/>'s private
    /// <c>CollectColumnReferences</c>.
    /// </summary>
    private static void CollectColumnReferences(Predicate predicate, HashSet<string> sink)
    {
        switch (predicate)
        {
            case TruePredicate or FalsePredicate:
                break;
            case AndPredicate and:
                foreach (var c in and.Children) CollectColumnReferences(c, sink);
                break;
            case OrPredicate or:
                foreach (var c in or.Children) CollectColumnReferences(c, sink);
                break;
            case NotPredicate not:
                CollectColumnReferences(not.Child, sink);
                break;
            case ComparisonPredicate cmp:
                CollectColumnReferences(cmp.Left, sink);
                CollectColumnReferences(cmp.Right, sink);
                break;
            case UnaryPredicate u:
                CollectColumnReferences(u.Operand, sink);
                break;
            case SetPredicate s:
                CollectColumnReferences(s.Operand, sink);
                // The list holds expressions, so `x IN (a, b)` names `a` and `b` too.
                foreach (var value in s.Values) CollectColumnReferences(value, sink);
                break;
        }
    }

    private static void CollectColumnReferences(Expression expression, HashSet<string> sink)
    {
        switch (expression)
        {
            case UnboundReference u: sink.Add(u.Name); break;
            case BoundReference b: sink.Add(b.Name); break;
            case LiteralExpression: break;
            case FunctionCall fc:
                foreach (var arg in fc.Arguments) CollectColumnReferences(arg, sink);
                break;
            case Predicate p: CollectColumnReferences(p, sink); break;
        }
    }

    /// <summary>
    /// Updates rows matching <paramref name="predicate"/> by replacing the
    /// columns named in <paramref name="assignments"/> with the result of
    /// each assignment expression. Implementation is delete-and-rewrite:
    /// for each fragment, evaluate the predicate, mark matching rows
    /// deleted via a deletion file, then append a single new fragment
    /// holding all updated rows (each row carries the assigned columns'
    /// fresh values plus the original values for unassigned columns). All
    /// of this lands in one new manifest version.
    ///
    /// <para>Returns <c>(rowsUpdated, version)</c>. <c>rowsUpdated == 0</c>
    /// means no rows matched and the dataset is unchanged (current
    /// version returned).</para>
    ///
    /// <para><b>Scope</b>: the rewrite gathers matching rows with
    /// <see cref="ArrowCompute.Take(IArrowArray, ReadOnlySpan{int})"/>, so the shapes it can carry are that
    /// kernel's — leaves, nested (struct / list / FSL / map), and extension types
    /// alike. A column type neither it nor <see cref="LanceFileWriter"/> handles
    /// raises <see cref="NotSupportedException"/> rather than being written
    /// through unfiltered.</para>
    /// </summary>
    public static ValueTask<(long RowsUpdated, long Version)> UpdateAsync(
        string datasetPath, Predicate predicate,
        IReadOnlyDictionary<string, Expression> assignments,
        CancellationToken cancellationToken = default)
        => UpdateCoreAsync(datasetPath, predicate, assignments, resolver: null, cancellationToken);

    /// <inheritdoc cref="UpdateAsync(string, Predicate, IReadOnlyDictionary{string, Expression}, CancellationToken)"/>
    /// <param name="datasetPath">The dataset.</param>
    /// <param name="predicate">The rows to update.</param>
    /// <param name="assignments">The new value of each assigned column.</param>
    /// <param name="options">Reaches existing data and deletion files under other bases
    /// (<see cref="LanceWriteOptions.StorageResolver"/>).</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    public static ValueTask<(long RowsUpdated, long Version)> UpdateAsync(
        string datasetPath, Predicate predicate,
        IReadOnlyDictionary<string, Expression> assignments,
        LanceWriteOptions options,
        CancellationToken cancellationToken = default)
    {
        if (options is null) throw new ArgumentNullException(nameof(options));
        return UpdateCoreAsync(datasetPath, predicate, assignments, options.StorageResolver, cancellationToken);
    }

    /// <param name="afterRead">Test seam: runs once the base version is read and before any file is written, so a
    /// test can commit a competing operation at the same read version.</param>
    internal static async ValueTask<(long RowsUpdated, long Version)> UpdateCoreAsync(
        string datasetPath, Predicate predicate,
        IReadOnlyDictionary<string, Expression> assignments,
        StorageResolver? resolver,
        CancellationToken cancellationToken,
        Func<ValueTask>? afterRead = null)
    {
        if (datasetPath is null) throw new ArgumentNullException(nameof(datasetPath));
        if (predicate is null) throw new ArgumentNullException(nameof(predicate));
        if (assignments is null) throw new ArgumentNullException(nameof(assignments));
        if (assignments.Count == 0)
            throw new ArgumentException(
                "At least one assignment is required.", nameof(assignments));
        if (!Directory.Exists(datasetPath)
            || !Directory.Exists(Path.Combine(datasetPath, "_versions")))
            throw new InvalidOperationException(
                $"Path '{datasetPath}' does not contain a Lance dataset.");

        var (_, manifest, locator, baseIndices) = await OpenLatestAsync(datasetPath, resolver, cancellationToken)
            .ConfigureAwait(false);
        if (afterRead is not null)
            await afterRead().ConfigureAwait(false);

        var lanceSchema = new EngineeredWood.Lance.Proto.Schema();
        lanceSchema.Fields.AddRange(manifest.Fields);
        var arrowSchema = EngineeredWood.Lance.Schema.LanceSchemaConverter.ToArrowSchema(lanceSchema);
        // Before anything is written: refuses a dataset version EW can't write.
        LanceVersion rewriteVersion = FileVersionFor(manifest, arrowSchema, datasetPath);

        // Validate that every assignment column exists in the schema.
        var nameToIdx = new Dictionary<string, int>(arrowSchema.FieldsList.Count, StringComparer.Ordinal);
        for (int i = 0; i < arrowSchema.FieldsList.Count; i++)
            nameToIdx[arrowSchema.FieldsList[i].Name] = i;
        foreach (string col in assignments.Keys)
        {
            if (!nameToIdx.ContainsKey(col))
                throw new ArgumentException(
                    $"Assignment references unknown column '{col}'. " +
                    $"Available: [{string.Join(", ", nameToIdx.Keys)}].",
                    nameof(assignments));
        }

        var evaluator = new ArrowRowEvaluator();
        var perFragmentDeletes = new Dictionary<ulong, List<int>>();
        // The existing deletion masks of the fragments the update touches, read
        // in the first pass so that nothing is written before every read has
        // succeeded.
        var existingMasks = new Dictionary<ulong, DeletionMask>();
        var perColumnSlices = new List<IArrowArray>[arrowSchema.FieldsList.Count];
        for (int i = 0; i < perColumnSlices.Length; i++)
            perColumnSlices[i] = new List<IArrowArray>();

        long totalUpdated = 0;
        foreach (var fragment in manifest.Fragments)
        {
            DataFile file = fragment.Files[0];
            var dataFile = locator.ResolveDataFile(fragment, file);
            await using IRandomAccessFile raf = await dataFile.FileSystem
                .OpenReadAsync(dataFile.Path, cancellationToken)
                .ConfigureAwait(false);
            await using var reader = await EngineeredWood.Lance.LanceFileReader
                .OpenAsync(raf, ownsReader: false, cancellationToken)
                .ConfigureAwait(false);

            int rowCount = checked((int)reader.NumberOfRows);
            var fileColumns = DataFileColumns.Create(manifest.Fields, fragment.Id, file, reader);
            var arrays = new IArrowArray[arrowSchema.FieldsList.Count];
            for (int i = 0; i < arrays.Length; i++)
                arrays[i] = await fileColumns.ReadAsync(i, arrowSchema.FieldsList[i], cancellationToken)
                    .ConfigureAwait(false);
            var batch = new RecordBatch(arrowSchema, arrays, rowCount);

            DeletionMask? existing = null;
            if (fragment.DeletionFile is not null && fragment.DeletionFile.NumDeletedRows > 0)
            {
                existing = await ReadDeletionMaskAsync(locator, fragment, cancellationToken)
                    .ConfigureAwait(false);
            }

            BooleanArray mask = evaluator.EvaluatePredicate(predicate, batch);
            var matching = new List<int>();
            for (int i = 0; i < rowCount; i++)
            {
                if (existing is not null && existing.IsDeleted(i)) continue;
                bool? v = mask.IsNull(i) ? (bool?)null : mask.GetValue(i);
                if (v == true) matching.Add(i);
            }
            if (matching.Count == 0) continue;
            if (existing is not null)
                existingMasks[fragment.Id] = existing;

            // Evaluate each assigned expression once over the full batch;
            // we'll take its values at matching indices below.
            var assignedArrays = new Dictionary<int, IArrowArray>(assignments.Count);
            foreach (var kv in assignments)
            {
                int colIdx = nameToIdx[kv.Key];
                // Supply the target column's Arrow type so a decimal / date / timestamp assignment
                // materializes with the right precision-scale / unit-timezone (a bare value cannot carry it).
                assignedArrays[colIdx] = evaluator.EvaluateExpression(
                    kv.Value, batch, arrowSchema.FieldsList[colIdx].DataType);
            }

            // For each schema column, take the values at matching indices —
            // assigned columns from the evaluated expression, the rest from
            // the original column array.
            for (int colIdx = 0; colIdx < arrays.Length; colIdx++)
            {
                IArrowArray source = assignedArrays.TryGetValue(colIdx, out var assigned)
                    ? assigned
                    : arrays[colIdx];
                perColumnSlices[colIdx].Add(ArrowCompute.Take(source, matching));
            }

            perFragmentDeletes[fragment.Id] = matching;
            totalUpdated += matching.Count;
        }

        if (totalUpdated == 0)
            return (0, (long)manifest.Version);

        // ── Concatenate per-column slices and write the new fragment ──
        var newFragArrays = new IArrowArray[perColumnSlices.Length];
        for (int i = 0; i < perColumnSlices.Length; i++)
            newFragArrays[i] = perColumnSlices[i].Count == 1
                ? perColumnSlices[i][0]
                : ArrowCompute.Concatenate(perColumnSlices[i]);

        ThrowIfNoFragmentIdLeft(manifest, fragmentsAdded: 1, datasetPath);
        Directory.CreateDirectory(Path.Combine(datasetPath, "data"));
        Directory.CreateDirectory(Path.Combine(datasetPath, "_deletions"));
        Directory.CreateDirectory(Path.Combine(datasetPath, "_transactions"));
        string newDataFileName = Guid.NewGuid().ToString("N") + ".lance";
        string newDataFilePath = Path.Combine(datasetPath, "data", newDataFileName);
        LanceVersion newFileVersion;
        IReadOnlyList<LanceField> newFileFields;
        await using (var w = await EngineeredWood.Lance.LanceFileWriter
            .CreateAsync(newDataFilePath, cancellationToken,
                version: rewriteVersion).ConfigureAwait(false))
        {
            for (int i = 0; i < arrowSchema.FieldsList.Count; i++)
            {
                await w.WriteColumnAsync(
                    arrowSchema.FieldsList[i].Name, newFragArrays[i], cancellationToken)
                    .ConfigureAwait(false);
            }
            // Carry the manifest's field ids, which drop_columns leaves with gaps (#995).
            w.RenumberFields(DataFileColumns.ManifestIdsFor(manifest.Fields, w.SchemaFields));
            await w.FinishAsync(cancellationToken).ConfigureAwait(false);
            newFileVersion = w.Version;
            newFileFields = w.SchemaFields.Select(f => f.Clone()).ToList();
        }
        long newDataFileSize = new FileInfo(newDataFilePath).Length;

        // ── Write deletion files for affected fragments ──
        ulong newVersion = manifest.Version + 1;
        ulong newDeletionId = NewDeletionFileId();

        var newFragmentsList = new List<DataFragment>(manifest.Fragments.Count + 1);
        foreach (var oldFrag in manifest.Fragments)
        {

            DataFragment newFrag;
            if (perFragmentDeletes.TryGetValue(oldFrag.Id, out var matched))
            {
                var merged = new HashSet<int>();
                if (existingMasks.TryGetValue(oldFrag.Id, out var existingMask))
                {
                    foreach (int off in existingMask.DeletedOffsets) merged.Add(off);
                }
                foreach (int off in matched) merged.Add(off);

                string deletionFileName = $"{oldFrag.Id}-{manifest.Version}-{newDeletionId}.arrow";
                string deletionFilePath = Path.Combine(
                    datasetPath, "_deletions", deletionFileName);
                await WriteDeletionFileArrowAsync(deletionFilePath, merged, cancellationToken)
                    .ConfigureAwait(false);

                newFrag = oldFrag.Clone();
                newFrag.DeletionFile = new DeletionFile
                {
                    FileType = DeletionFile.Types.DeletionFileType.ArrowArray,
                    ReadVersion = manifest.Version,
                    Id = newDeletionId,
                    NumDeletedRows = (ulong)merged.Count,
                };
            }
            else
            {
                newFrag = oldFrag.Clone();
            }
            newFragmentsList.Add(newFrag);
        }

        // ── Append the new fragment with the updated rows ──
        var newDataFileProto = new DataFile
        {
            Path = newDataFileName,
            FileMajorVersion = (uint)newFileVersion.Major,
            FileMinorVersion = (uint)newFileVersion.Minor,
            FileSizeBytes = (ulong)newDataFileSize,
        };
        DataFileColumns.AddFields(newDataFileProto, newFileFields, newFileVersion);
        var newFragmentForUpdates = new DataFragment
        {
            Id = NextFragmentId(manifest),
            PhysicalRows = (ulong)totalUpdated,
        };
        newFragmentForUpdates.Files.Add(newDataFileProto);
        newFragmentsList.Add(newFragmentForUpdates);

        // ── Build the new manifest ──
        string txnUuid = Guid.NewGuid().ToString();
        string txnFileName = $"{manifest.Version}-{txnUuid}.txn";
        var transaction = new Transaction
        {
            ReadVersion = manifest.Version,
            Uuid = txnUuid,
        };
        byte[] transactionBytes = transaction.ToByteArray();
        await WriteAllBytesAsyncCompat(
            Path.Combine(datasetPath, "_transactions", txnFileName),
            transactionBytes, cancellationToken).ConfigureAwait(false);

        var newManifest = new LanceManifest
        {
            Version = newVersion,
            TransactionFile = txnFileName,
            DataFormat = DataFormatFor(manifest, newFileVersion, datasetPath),
        };
        newManifest.Fields.AddRange(manifest.Fields);
        newManifest.Fragments.AddRange(newFragmentsList);
        CarryBasePaths(manifest.BasePaths, newManifest);

        await WriteManifestFileAsync(datasetPath, newManifest, manifest,
                CarryIndices(baseIndices, newManifest), transactionBytes, cancellationToken)
            .ConfigureAwait(false);

        return (totalUpdated, (long)newVersion);
    }

    /// <summary>
    /// Compacts fragments that carry a deletion file: reads the surviving
    /// rows from each, writes them into a single fresh fragment, and
    /// publishes a new manifest version that drops the source fragments
    /// and adds the compacted one. Fragments without deletion files (and
    /// therefore no tombstoned rows) are left untouched.
    ///
    /// <para>Returns a <see cref="LanceCompactionResult"/> describing the
    /// fragment ids consumed and produced and the surviving row count;
    /// when no fragments had deletion files the result reports an empty
    /// source set and the unchanged version.</para>
    ///
    /// <para>Old data and deletion files remain on disk so prior
    /// versions stay readable; <see cref="VacuumAsync"/> with
    /// <see cref="LanceVacuumOptions.RetainVersions"/> = 1 reclaims them.
    /// Survivors are gathered with <see cref="ArrowCompute.Take(IArrowArray, ReadOnlySpan{int})"/>, so the
    /// same column-type scope as <see cref="UpdateAsync(string, Predicate, IReadOnlyDictionary{string, Expression}, CancellationToken)"/> applies.</para>
    /// </summary>
    public static ValueTask<LanceCompactionResult> CompactAsync(
        string datasetPath, CancellationToken cancellationToken = default)
        => CompactCoreAsync(datasetPath, resolver: null, cancellationToken);

    /// <inheritdoc cref="CompactAsync(string, CancellationToken)"/>
    /// <param name="datasetPath">The dataset.</param>
    /// <param name="options">Reaches existing data and deletion files under other bases
    /// (<see cref="LanceWriteOptions.StorageResolver"/>).</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    public static ValueTask<LanceCompactionResult> CompactAsync(
        string datasetPath, LanceWriteOptions options, CancellationToken cancellationToken = default)
    {
        if (options is null) throw new ArgumentNullException(nameof(options));
        return CompactCoreAsync(datasetPath, options.StorageResolver, cancellationToken);
    }

    private static async ValueTask<LanceCompactionResult> CompactCoreAsync(
        string datasetPath, StorageResolver? resolver, CancellationToken cancellationToken)
    {
        if (datasetPath is null) throw new ArgumentNullException(nameof(datasetPath));
        if (!Directory.Exists(datasetPath)
            || !Directory.Exists(Path.Combine(datasetPath, "_versions")))
            throw new InvalidOperationException(
                $"Path '{datasetPath}' does not contain a Lance dataset.");

        var (_, manifest, locator, baseIndices) = await OpenLatestAsync(datasetPath, resolver, cancellationToken)
            .ConfigureAwait(false);

        // Identify fragments with at least one tombstoned row. Fragments
        // without deletion files are well-packed already and aren't
        // worth rewriting in this pass.
        var compactable = manifest.Fragments
            .Where(f => f.DeletionFile is not null && f.DeletionFile.NumDeletedRows > 0)
            .ToList();
        if (compactable.Count == 0)
        {
            return new LanceCompactionResult
            {
                SourceFragmentIds = System.Array.Empty<ulong>(),
                NewFragmentIds = System.Array.Empty<ulong>(),
                RowsRetained = 0,
                Version = (long)manifest.Version,
            };
        }

        var lanceSchema = new EngineeredWood.Lance.Proto.Schema();
        lanceSchema.Fields.AddRange(manifest.Fields);
        var arrowSchema = EngineeredWood.Lance.Schema.LanceSchemaConverter.ToArrowSchema(lanceSchema);
        // Before anything is written: refuses a dataset version EW can't write.
        LanceVersion rewriteVersion = FileVersionFor(manifest, arrowSchema, datasetPath);

        // Per-column slices accumulated across all source fragments; we
        // write them as a single new fragment at the end.
        var perColumnSlices = new List<IArrowArray>[arrowSchema.FieldsList.Count];
        for (int i = 0; i < perColumnSlices.Length; i++)
            perColumnSlices[i] = new List<IArrowArray>();

        long totalRetained = 0;
        var sourceFragmentIds = new List<ulong>(compactable.Count);

        foreach (var fragment in compactable)
        {
            DataFile file = fragment.Files[0];
            var dataFile = locator.ResolveDataFile(fragment, file);
            await using IRandomAccessFile raf = await dataFile.FileSystem
                .OpenReadAsync(dataFile.Path, cancellationToken)
                .ConfigureAwait(false);
            await using var reader = await EngineeredWood.Lance.LanceFileReader
                .OpenAsync(raf, ownsReader: false, cancellationToken)
                .ConfigureAwait(false);

            int rowCount = checked((int)reader.NumberOfRows);
            var fileColumns = DataFileColumns.Create(manifest.Fields, fragment.Id, file, reader);
            var arrays = new IArrowArray[arrowSchema.FieldsList.Count];
            for (int i = 0; i < arrays.Length; i++)
                arrays[i] = await fileColumns.ReadAsync(i, arrowSchema.FieldsList[i], cancellationToken)
                    .ConfigureAwait(false);

            var existingMask = await ReadDeletionMaskAsync(locator, fragment, cancellationToken)
                .ConfigureAwait(false);

            var survivors = new List<int>();
            for (int i = 0; i < rowCount; i++)
                if (!existingMask.IsDeleted(i)) survivors.Add(i);

            sourceFragmentIds.Add(fragment.Id);
            if (survivors.Count == 0) continue;  // entire fragment tombstoned

            for (int colIdx = 0; colIdx < arrays.Length; colIdx++)
            {
                perColumnSlices[colIdx].Add(ArrowCompute.Take(arrays[colIdx], survivors));
            }
            totalRetained += survivors.Count;
        }

        // Build the new fragments list: keep fragments without deletion
        // files, drop the compacted source fragments, append the new
        // compacted fragment (when there are surviving rows).
        var newFragments = new List<DataFragment>(manifest.Fragments.Count);
        var sourceSet = new HashSet<ulong>(sourceFragmentIds);
        foreach (var oldFrag in manifest.Fragments)
        {
            if (sourceSet.Contains(oldFrag.Id)) continue;
            newFragments.Add(oldFrag.Clone());
        }

        var newFragmentIds = new List<ulong>();
        if (totalRetained > 0)
        {
            // Concatenate per-column slices and write a single new fragment.
            var newFragArrays = new IArrowArray[perColumnSlices.Length];
            for (int i = 0; i < perColumnSlices.Length; i++)
                newFragArrays[i] = perColumnSlices[i].Count == 1
                    ? perColumnSlices[i][0]
                    : ArrowCompute.Concatenate(perColumnSlices[i]);

            ThrowIfNoFragmentIdLeft(manifest, fragmentsAdded: 1, datasetPath);
            string newDataFileName = Guid.NewGuid().ToString("N") + ".lance";
            string newDataFilePath = Path.Combine(datasetPath, "data", newDataFileName);
            LanceVersion newFileVersion;
            IReadOnlyList<LanceField> newFileFields;
            await using (var w = await EngineeredWood.Lance.LanceFileWriter
                .CreateAsync(newDataFilePath, cancellationToken,
                    version: rewriteVersion).ConfigureAwait(false))
            {
                for (int i = 0; i < arrowSchema.FieldsList.Count; i++)
                    await w.WriteColumnAsync(
                        arrowSchema.FieldsList[i].Name, newFragArrays[i], cancellationToken)
                        .ConfigureAwait(false);
                // Carry the manifest's field ids, which drop_columns leaves with gaps (#995).
                w.RenumberFields(DataFileColumns.ManifestIdsFor(manifest.Fields, w.SchemaFields));
                await w.FinishAsync(cancellationToken).ConfigureAwait(false);
                newFileVersion = w.Version;
                newFileFields = w.SchemaFields.Select(f => f.Clone()).ToList();
            }
            long newDataFileSize = new FileInfo(newDataFilePath).Length;

            var newDataFileProto = new DataFile
            {
                Path = newDataFileName,
                FileMajorVersion = (uint)newFileVersion.Major,
                FileMinorVersion = (uint)newFileVersion.Minor,
                FileSizeBytes = (ulong)newDataFileSize,
            };
            DataFileColumns.AddFields(newDataFileProto, newFileFields, newFileVersion);
            ulong newFragId = NextFragmentId(manifest);
            var compactedFragment = new DataFragment
            {
                Id = newFragId,
                PhysicalRows = (ulong)totalRetained,
            };
            compactedFragment.Files.Add(newDataFileProto);
            newFragments.Add(compactedFragment);
            newFragmentIds.Add(newFragId);
        }

        // Publish the new manifest.
        ulong newVersion = manifest.Version + 1;
        string txnUuid = Guid.NewGuid().ToString();
        string txnFileName = $"{manifest.Version}-{txnUuid}.txn";
        var transaction = new Transaction
        {
            ReadVersion = manifest.Version,
            Uuid = txnUuid,
        };
        byte[] transactionBytes = transaction.ToByteArray();
        await WriteAllBytesAsyncCompat(
            Path.Combine(datasetPath, "_transactions", txnFileName),
            transactionBytes, cancellationToken).ConfigureAwait(false);

        var newManifest = new LanceManifest
        {
            Version = newVersion,
            TransactionFile = txnFileName,
            DataFormat = DataFormatFor(manifest, rewriteVersion, datasetPath),
        };
        newManifest.Fields.AddRange(manifest.Fields);
        newManifest.Fragments.AddRange(newFragments);
        CarryBasePaths(manifest.BasePaths, newManifest);

        await WriteManifestFileAsync(datasetPath, newManifest, manifest,
                CarryIndices(baseIndices, newManifest), transactionBytes, cancellationToken)
            .ConfigureAwait(false);

        return new LanceCompactionResult
        {
            SourceFragmentIds = sourceFragmentIds,
            NewFragmentIds = newFragmentIds,
            RowsRetained = totalRetained,
            Version = (long)newVersion,
        };
    }

    /// <summary>
    /// Reads the latest manifest of the dataset at <paramref name="datasetPath"/> and a locator for the files it
    /// names, checking every base its fragments refer to (#990). Files under a base outside the dataset are reached
    /// through <paramref name="resolver"/> when they are read.
    /// </summary>
    private static async ValueTask<(EngineeredWood.IO.Local.LocalTableFileSystem FileSystem, LanceManifest Manifest,
        LanceFileLocator Locator, IndexSection? Indices)> OpenLatestAsync(
        string datasetPath, StorageResolver? resolver, CancellationToken cancellationToken)
    {
        var fs = new EngineeredWood.IO.Local.LocalTableFileSystem(datasetPath);
        var entry = await ManifestPathResolver.ResolveLatestAsync(fs, cancellationToken)
            .ConfigureAwait(false);
        var (manifest, indices) = await ManifestReader.ReadWithIndicesAsync(fs, entry.Path, cancellationToken)
            .ConfigureAwait(false);
        ThrowIfUnwritable(manifest, datasetPath);
        ThrowIfUnreadableLayout(manifest, datasetPath);
        var locator = new LanceFileLocator(fs, manifest, resolver);
        locator.Validate(manifest);
        ThrowIfIndicesUnreadable(manifest, indices, locator);
        return (fs, manifest, locator, indices);
    }

    /// <summary>
    /// Refuses a manifest whose writer feature flags this writer does not honour: stable row ids (2), which it would
    /// commit without the flag, <c>next_row_id</c> or the new fragments' row id sequences, table config (8), which
    /// it would drop, and any flag it does not know; and a fragment id beyond u32, which <c>max_fragment_id</c> cannot
    /// record (<see cref="ApplyMaxFragmentId"/>). Checked before anything is written.
    /// </summary>
    private static void ThrowIfUnwritable(LanceManifest manifest, string datasetPath)
    {
        ulong unsupported = manifest.WriterFeatureFlags & ~WritableFlags;
        if (unsupported != 0)
            throw new NotSupportedException(
                $"Cannot write the Lance dataset at '{datasetPath}': its manifest (version {manifest.Version}) needs "
                + $"writer feature flags 0x{unsupported:X} (2 = stable row ids, 8 = table config), which "
                + "LanceDatasetWriter does not maintain; committing would silently drop them.");
        // Every commit would be refused at the manifest (ApplyMaxFragmentId); refuse before writing any file.
        if (FragmentHighWater(manifest) is { } high && high > uint.MaxValue)
            throw new NotSupportedException(
                $"Cannot write the Lance dataset at '{datasetPath}': its manifest (version {manifest.Version}) has "
                + $"fragment id {high}, beyond the u32 max_fragment_id lance records, so a commit could not avoid "
                + "reusing a fragment id.");
    }

    /// <summary>
    /// Refuses a commit that would add <paramref name="fragmentsAdded"/> fragments on top of
    /// <paramref name="previous"/> when the last one's id would not fit <c>max_fragment_id</c>'s u32, before the
    /// commit writes any file. <see cref="ApplyMaxFragmentId"/> refuses the same at the manifest; checking first
    /// keeps a refused commit from leaving data, deletion or transaction files behind.
    /// </summary>
    private static void ThrowIfNoFragmentIdLeft(LanceManifest? previous, int fragmentsAdded, string datasetPath)
    {
        ulong last = NextFragmentId(previous) + (ulong)(fragmentsAdded - 1);
        if (last > uint.MaxValue)
            throw new NotSupportedException(
                $"Cannot write the Lance dataset at '{datasetPath}': a new fragment would need id {last}, beyond "
                + "the u32 max_fragment_id lance records, so a later commit could not avoid reusing an id.");
    }

    /// <summary>
    /// Refuses a commit that would carry <paramref name="indices"/> (<see cref="CarryIndices"/>) when EW's reader
    /// would refuse them: an entry without a 16-byte uuid, or naming a base the manifest does not list. Carrying it
    /// would publish a version EW cannot open. Before #1002 the writer dropped every index, which hid the defect.
    /// Checked with <see cref="IndexCatalog.FromManifest"/>, the reader's own check, before anything is written.
    /// A section with a system index is not carried, so it is not checked; overwrite carries none and never checks.
    /// </summary>
    private static void ThrowIfIndicesUnreadable(
        LanceManifest manifest, IndexSection? indices, LanceFileLocator locator)
    {
        if (indices is null || indices.Indices.Count == 0)
            return;
        if (indices.Indices.Any(i => i.Name is FragReuseIndexName or MemWalIndexName))
            return;
        IndexCatalog.FromManifest(manifest, indices, locator);
    }

    /// <summary>
    /// Refuses a column-split fragment (more than one data file), which delete, update and compact do not read.
    /// A single data file is read through its <c>fields</c>/<c>column_indices</c> (<see cref="DataFileColumns"/>,
    /// #995), so its columns need not be the manifest's fields in order.
    /// </summary>
    private static void ThrowIfUnreadableLayout(LanceManifest manifest, string datasetPath)
    {
        foreach (var fragment in manifest.Fragments)
        {
            if (fragment.Files.Count != 1)
                throw new NotSupportedException(
                    $"Cannot rewrite the Lance dataset at '{datasetPath}': fragment {fragment.Id} has "
                    + $"{fragment.Files.Count} data files (a column-split layout), which LanceDatasetWriter does not read.");
        }
    }

    /// <summary>
    /// The version for a data file written into an existing dataset. lance refuses
    /// a dataset whose data files don't all share the manifest's
    /// <c>data_format.version</c>, so that version is the file version, and a
    /// version this writer can't produce is refused before anything is written:
    /// a Map column in a 2.0 or 2.1 dataset (Map needs 2.2), and anything newer
    /// than 2.2. A 2.0 dataset (data format "2.0", or the legacy "0.3" footer
    /// numbering) gets 2.0 files (#1000). A manifest without a data format or
    /// data files gets v2.2, and the rewrite's manifest then records that version.
    /// </summary>
    private static LanceVersion FileVersionFor(
        LanceManifest manifest, Apache.Arrow.Schema? schema, string datasetPath)
    {
        if (schema is null)
        {
            var lanceSchema = new EngineeredWood.Lance.Proto.Schema();
            lanceSchema.Fields.AddRange(manifest.Fields);
            schema = EngineeredWood.Lance.Schema.LanceSchemaConverter.ToArrowSchema(lanceSchema);
        }
        bool hasMap = schema.FieldsList.Any(f => HasMap(f.DataType));

        string? declared = DatasetVersion(manifest, datasetPath);
        switch (declared)
        {
            case null or "2.2":
                return LanceVersion.V2_2;
            case "2.1" when !hasMap:
                return LanceVersion.V2_1;
            case "2.1":
                throw new NotSupportedException(
                    $"Cannot write to the Lance dataset at '{datasetPath}': it is a 2.1 dataset with a Map "
                    + "column, and Map columns need 2.2 data files, which lance refuses in a 2.1 dataset.");
            case "2.0" or "0.3" when !hasMap:
                return LanceVersion.V2_0;
            case "2.0" or "0.3":
                throw new NotSupportedException(
                    $"Cannot write to the Lance dataset at '{datasetPath}': it is a 2.0 dataset with a Map "
                    + "column, and Map columns need 2.2 data files, which lance refuses in a 2.0 dataset.");
            default:
                throw new NotSupportedException(
                    $"Cannot write data files to the Lance dataset at '{datasetPath}': its data storage version "
                    + $"is {declared}, and LanceDatasetWriter writes only 2.0, 2.1 and 2.2 files.");
        }

        static bool HasMap(IArrowType type) => type switch
        {
            MapType => true,
            NestedType nested => nested.Fields.Any(f => HasMap(f.DataType)),
            _ => false,
        };
    }

    /// <summary>
    /// The dataset's data-file version as lance resolves it: the manifest's
    /// <c>data_format.version</c>, or, when that is absent, the version every
    /// data file records (lance-table <c>Fragment::try_infer_version</c>), or
    /// null for a dataset with neither. Files that disagree are refused, as
    /// lance refuses them ("All data files must have the same version").
    /// </summary>
    private static string? DatasetVersion(LanceManifest manifest, string datasetPath)
    {
        if (manifest.DataFormat is { Version.Length: > 0 } format) return format.Version;
        string? inferred = null;
        foreach (var fragment in manifest.Fragments)
            foreach (var file in fragment.Files)
            {
                string version = ManifestVersionOf(file.FileMajorVersion, file.FileMinorVersion);
                if (inferred is null) inferred = version;
                else if (inferred != version)
                    throw new NotSupportedException(
                        $"Cannot write to the Lance dataset at '{datasetPath}': it declares no data storage version "
                        + $"and its data files mix versions {inferred} and {version}.");
            }
        return inferred;
    }

    /// <summary>
    /// A data file's major/minor pair as the manifest spells the version
    /// (lance-file <c>ConcreteFileVersion::from_data_file_numbers</c> and
    /// <c>to_manifest_string</c>): (0,3) and (2,0) are both 2.0, and (0,0)
    /// through (0,2) are all the legacy "0.1". lance 14 refuses a manifest
    /// <c>data_format</c> of "0.3", so a 2.0 file must never be recorded that way.
    /// </summary>
    /// <summary>A manifest version with the legacy "0.3" spelling of 2.0 read as "2.0".</summary>
    private static string NormalizeManifestVersion(string version) => version == "0.3" ? "2.0" : version;

    /// <summary>
    /// A copy of a base manifest's <c>data_format</c> for a new manifest, with "0.3" recorded as "2.0": lance refuses
    /// a manifest that declares "0.3" (lance-file <c>LanceFileVersion::from_manifest_string</c> accepts only canonical versions), so a new version must not carry
    /// it forward.
    /// </summary>
    private static LanceManifest.Types.DataStorageFormat NormalizedClone(LanceManifest.Types.DataStorageFormat format)
    {
        var clone = format.Clone();
        clone.Version = NormalizeManifestVersion(clone.Version);
        return clone;
    }

    private static string ManifestVersionOf(uint major, uint minor) => (major, minor) switch
    {
        (0, <= 2) => "0.1",
        (0, 3) or (2, 0) => "2.0",
        _ => $"{major}.{minor}",
    };

    /// <summary>
    /// The <c>data_format</c> for a manifest that keeps <paramref name="manifest"/>'s
    /// fragments: the base's own when it has one; otherwise the version the
    /// operation <paramref name="written"/> (which <see cref="FileVersionFor"/>
    /// matched to the existing files), or the one inferred from them; or none,
    /// as in the base, when there is neither. Never a guess, since lance refuses
    /// a manifest whose version differs from its data files'.
    /// </summary>
    private static LanceManifest.Types.DataStorageFormat? DataFormatFor(
        LanceManifest manifest, LanceVersion? written, string datasetPath)
    {
        if (manifest.DataFormat is { Version.Length: > 0 } format) return NormalizedClone(format);
        string? version = written is { } w ? $"{w.Major}.{w.Minor}" : DatasetVersion(manifest, datasetPath);
        return version is null
            ? null
            : new LanceManifest.Types.DataStorageFormat { FileFormat = "lance", Version = version };
    }

    /// <summary>Reads <paramref name="fragment"/>'s deletion file, wherever its base puts it.</summary>
    private static ValueTask<DeletionMask> ReadDeletionMaskAsync(
        LanceFileLocator locator, DataFragment fragment, CancellationToken cancellationToken)
    {
        var deletion = fragment.DeletionFile;
        var file = locator.ResolveDeletionFile(fragment, DeletionFileReader.FileName(fragment.Id, deletion));
        return DeletionFileReader.ReadAsync(file.FileSystem, file.Path, fragment.Id, deletion, cancellationToken);
    }

    /// <summary>
    /// A deletion file's id, random as lance's (lance-table 14.0.3 <c>io/deletion.rs</c> draws a random u64), so two
    /// operations that rewrite the same fragment's mask at the same read version write different files
    /// (<c>{fragment}-{read_version}-{id}</c>). An id derived from the version, as before, gave both the same name,
    /// and the one that lost the commit overwrote the mask the winner had already committed.
    /// </summary>
    private static ulong NewDeletionFileId() => BitConverter.ToUInt64(Guid.NewGuid().ToByteArray(), 0);

    /// <summary>
    /// Write a Lance Arrow-IPC deletion file: a single record batch with
    /// one column of deleted row offsets in ascending order. The proto
    /// comment says "Int32Array" but pylance / lance-rs require a strict
    /// schema of <c>{ row_id: uint32 }</c> and reject anything else as a
    /// "corrupt file". Match pylance.
    /// </summary>
    private static async Task WriteDeletionFileArrowAsync(
        string path, IReadOnlyCollection<int> deletedOffsets,
        CancellationToken cancellationToken)
    {
        // Sort for determinism; the reader doesn't require it but it
        // makes the file byte-identical for a given input set.
        var sorted = deletedOffsets.ToArray();
        System.Array.Sort(sorted);

        var builder = new UInt32Array.Builder().Reserve(sorted.Length);
        foreach (int off in sorted) builder.Append(checked((uint)off));
        var arr = builder.Build();
        var schema = new Apache.Arrow.Schema(new[]
        {
            new Field("row_id", UInt32Type.Default, nullable: false),
        }, metadata: null);
        var batch = new RecordBatch(schema, new[] { (IArrowArray)arr }, sorted.Length);

        // FileStream became IAsyncDisposable in net5+, so `await using` won't
        // compile on netstandard2.0. The IPC writer flushes synchronously on
        // disposal anyway, so plain `using` is equivalent here.
        // CreateNew: a deletion file another writer may already have committed is never replaced.
        using FileStream fs = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None);
        using (var writer = new ArrowFileWriter(fs, schema))
        {
            await writer.WriteRecordBatchAsync(batch, cancellationToken)
                .ConfigureAwait(false);
            await writer.WriteEndAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Removes data files, manifest files, transaction files, deletion files
    /// and index directories no longer
    /// referenced by any retained version of the dataset at
    /// <paramref name="datasetPath"/>. Use to free disk space after
    /// overwrite operations or once historical versions are no longer
    /// needed.
    ///
    /// <para><b>Retention</b>: <see cref="LanceVacuumOptions.RetainVersions"/>
    /// (default 1) keeps the N most recent manifest versions and every
    /// data / transaction file they reference. Older versions and any
    /// files referenced only by them become candidates for deletion.
    /// Setting <see cref="LanceVacuumOptions.DryRun"/> = true reports
    /// what would be deleted without actually deleting anything.</para>
    ///
    /// <para><b>Concurrent writes</b>: vacuum deletes only the manifests of the versions it listed as dropped,
    /// never one committed since. Once it has read the listed versions it lists the manifests a second time, and
    /// keeps every file that a version in that second listing names. Of the files no kept version names, it deletes
    /// at once only those a dropped version names: they belong to a committed version, not to a write in progress.
    /// A file NO manifest names may be a write still in progress (its commit not yet landed, or landing after the
    /// second listing), so vacuum deletes it only once it was last written at least
    /// <see cref="LanceVacuumOptions.UnverifiedRetention"/> ago (7 days by default), unless
    /// <see cref="LanceVacuumOptions.DeleteUnverified"/> says no write is running. This is lance's cleanup rule
    /// (<c>UNVERIFIED_THRESHOLD_DAYS</c>, <c>delete_unverified</c>; #1005).
    /// <see cref="LanceVacuumResult.UnverifiedDeleted"/> lists the files deleted on age alone.</para>
    ///
    /// <para><b>Temporary files</b>: a temporary file a write staged and never published (a crash leaves one) is
    /// unverified in the same way. On Windows one a write still holds open is never deleted, as the delete fails; on
    /// other platforms nothing stops the delete, and that write then fails to publish, so set
    /// <see cref="LanceVacuumOptions.DeleteUnverified"/> only when no write is running.
    /// <see cref="LanceVacuumResult.TemporaryFilesDeleted"/> lists the names vacuum recognizes (#1011). A dataset with
    /// no version yet, as a first write that crashed leaves one, is vacuumed as well: every file in it is
    /// unverified.</para>
    /// </summary>
    public static ValueTask<LanceVacuumResult> VacuumAsync(
        string datasetPath, LanceVacuumOptions? options = null,
        CancellationToken cancellationToken = default)
        => VacuumCoreAsync(datasetPath, options, afterListing: null, cancellationToken);

    /// <param name="afterListing">Test seam: runs once the retained versions are read and before vacuum looks
    /// for versions committed since, so a test can commit while vacuum runs.</param>
    internal static async ValueTask<LanceVacuumResult> VacuumCoreAsync(
        string datasetPath, LanceVacuumOptions? options, Func<ValueTask>? afterListing,
        CancellationToken cancellationToken)
    {
        if (datasetPath is null) throw new ArgumentNullException(nameof(datasetPath));
        options ??= new LanceVacuumOptions();
        if (options.RetainVersions < 1)
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "RetainVersions must be at least 1; vacuum always keeps the latest version.");
        if (options.UnverifiedRetention < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(
                nameof(options), "UnverifiedRetention must not be negative.");
        // A file no manifest names is deleted only if it was last written at or before this moment. A retention
        // longer than all of time (TimeSpan.MaxValue, say: keep such files for ever) would subtract past
        // DateTime.MinValue and throw, so the cutoff stops there.
        DateTime nowUtc = DateTime.UtcNow;
        DateTime unverifiedCutoffUtc = options.DeleteUnverified
            ? DateTime.MaxValue
            : options.UnverifiedRetention >= nowUtc - DateTime.MinValue
                ? DateTime.MinValue
                : nowUtc - options.UnverifiedRetention;

        string versionsDir = Path.Combine(datasetPath, "_versions");
        string dataDir = Path.Combine(datasetPath, "data");
        string txnDir = Path.Combine(datasetPath, "_transactions");
        string deletionsDir = Path.Combine(datasetPath, "_deletions");
        string indicesDir = Path.Combine(datasetPath, "_indices");

        if (!Directory.Exists(datasetPath) || !Directory.Exists(versionsDir))
            throw new InvalidOperationException(
                $"Path '{datasetPath}' does not contain a Lance dataset; nothing to vacuum.");

        // List manifests newest-first via the resolver. Anything beyond the
        // first RetainVersions entries is a candidate for deletion.
        var fs = new EngineeredWood.IO.Local.LocalTableFileSystem(datasetPath);
        // A dataset with no version yet (its first write crashed, say, after creating _versions/ and data/) is
        // vacuumed too: nothing is retained or dropped, so every file in it is unverified.
        var allEntries = await ManifestPathResolver.ListAllAsync(fs, cancellationToken)
            .ConfigureAwait(false);

        int retainCount = Math.Min(options.RetainVersions, allEntries.Count);
        var retainedEntries = allEntries.Take(retainCount).ToArray();
        var droppedEntries = allEntries.Skip(retainCount).ToArray();

        // Read each retained manifest and collect the live data file
        // names + the transaction filenames + deletion-file names it
        // references.
        // The live data and deletion files, by location. A fragment's files may
        // lie under a base (a shallow clone's source, an imported directory),
        // and such a base may even lie under this dataset's own root, so the
        // keep-set compares where each file IS, not its bare name or its
        // (base_id, path): a file under the root is live when any retained
        // version names it through any base (#990). Bases are only parsed,
        // never reached, and vacuum deletes only under the root, as lance's
        // cleanup does; a base EW cannot place (a relative path, say) refuses
        // the vacuum rather than guess.
        var tableLocation = fs.Location;
        var liveFiles = new HashSet<StorageLocation>();
        // The names of live files reached through a LOCAL base, inside the root
        // or outside it. Such a base may reach this dataset's own files through
        // a link (a symlink or junction to {root}/data, say: {root}/alias is
        // lexically under the root yet names the same files), so its locations
        // can differ from the listed ones for the same file. A listed file with
        // such a name is kept: data file names are UUIDs, so this only keeps an
        // occasional dead deletion file, never deletes a live one.
        var liveAliasNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var liveTxnFiles = new HashSet<string>(StringComparer.Ordinal);
        // The indices a retained version lists, by uuid, whatever base holds them: an index directory is named by
        // its uuid, so one a retained version names through any base is kept (#1002). A retained index with no
        // valid uuid leaves every index directory in place, rather than guess which is its.
        var liveIndexUuids = new HashSet<Guid>();
        bool indexDirectoriesKnown = true;
        // What the dropped versions name: proof that a file belongs to a committed version, so it is deleted at once
        // when no kept version names it. Anything else no manifest names waits for the unverified cutoff.
        var verifiedFiles = new HashSet<StorageLocation>();
        var verifiedTxnFiles = new HashSet<string>(StringComparer.Ordinal);
        // By where each dropped index's directory IS, as for data and deletion files: a dropped index under another
        // base proves nothing about a directory of the same uuid under this root. (The live set stays keyed by uuid,
        // which only ever keeps more.)
        var verifiedIndexDirectories = new HashSet<StorageLocation>();
        foreach (var entry in retainedEntries)
            await AddVersionAsync(entry, live: true).ConfigureAwait(false);
        foreach (var entry in droppedEntries)
        {
            // A dropped manifest that is gone (another vacuum removed it) or that cannot be read proves nothing:
            // its files are then unverified, and wait for the cutoff, rather than refusing the vacuum.
            try
            {
                await AddVersionAsync(entry, live: false).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
            }
        }
        if (afterListing is not null)
            await afterListing().ConfigureAwait(false);

        // A version committed since the listing is retained as well: list again, and keep everything a version in
        // this second listing names. One that commits after it, while its versions are read or files deleted, is
        // not seen (#1005). Only the versions listed above as dropped are ever deleted.
        ulong? listedLatest = allEntries.Count == 0 ? null : allEntries[0].Version;
        var committedSince = (await ManifestPathResolver.ListAllAsync(fs, cancellationToken).ConfigureAwait(false))
            .Where(e => listedLatest is null || e.Version > listedLatest.Value)
            .ToArray();
        foreach (var entry in committedSince)
        {
            try
            {
                await AddVersionAsync(entry, live: true).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new InvalidOperationException(
                    $"Version {entry.Version} was committed while vacuum ran and could not be read; vacuum deleted "
                    + "nothing. Retry once the commit completes.", ex);
            }
        }

        // Collects what one version names: into the live sets for a kept version, or the verified sets for a
        // dropped one. A version is read in full before anything is added, so one that fails part way adds nothing.
        async Task AddVersionAsync(ManifestFileEntry entry, bool live)
        {
            var (manifest, indices) = await ManifestReader.ReadWithIndicesAsync(fs, entry.Path, cancellationToken)
                .ConfigureAwait(false);
            var locator = new LanceFileLocator(fs, manifest, resolver: null);
            locator.Validate(manifest);
            var files = new List<(StorageLocation Location, string Path, bool ThroughBase)>();
            foreach (var fragment in manifest.Fragments)
            {
                foreach (var file in fragment.Files)
                    files.Add((locator.LocateDataFile(fragment, file), file.Path, file.HasBaseId));
                if (fragment.DeletionFile is not null)
                {
                    string deletionName = DeletionFileReader.FileName(fragment.Id, fragment.DeletionFile);
                    files.Add((locator.LocateDeletionFile(fragment, deletionName), deletionName,
                        fragment.DeletionFile.HasBaseId));
                }
            }
            var uuids = new List<Guid>();
            var indexDirectories = new List<StorageLocation>();
            bool uuidsKnown = true;
            if (indices is not null)
            {
                foreach (var index in indices.Indices)
                {
                    if (EngineeredWood.Lance.Table.Indices.IndexCatalog.TryGetUuid(index, out var uuid))
                    {
                        uuids.Add(uuid);
                        // An index whose directory cannot be placed (an unregistered base, say) verifies no
                        // directory, and leaves the rest of its version's files verified.
                        try
                        {
                            indexDirectories.Add(locator.LocateIndexDirectory(index, uuid));
                        }
                        catch (Exception ex) when (ex is LanceTableFormatException or ArgumentException
                                                       or NotSupportedException or FormatException)
                        {
                        }
                    }
                    else
                        uuidsKnown = false;
                }
            }
            string? txnName = string.IsNullOrEmpty(manifest.TransactionFile)
                ? null
                : Path.GetFileName(manifest.TransactionFile);

            if (live)
            {
                foreach (var (location, path, throughBase) in files)
                {
                    liveFiles.Add(location);
                    if (throughBase && location.IsFile)
                        liveAliasNames.Add(Path.GetFileName(path));
                }
                liveIndexUuids.UnionWith(uuids);
                if (!uuidsKnown)
                    indexDirectoriesKnown = false;
                if (txnName is not null)
                    liveTxnFiles.Add(txnName);
            }
            else
            {
                foreach (var (location, _, _) in files)
                    verifiedFiles.Add(location);
                verifiedIndexDirectories.UnionWith(indexDirectories);
                if (txnName is not null)
                    verifiedTxnFiles.Add(txnName);
            }
        }

        // A listed file is kept unless its location is known and no retained
        // version names it; a name StorageLocation will not take is kept.
        bool IsLive(StorageLocation directory, string name)
        {
            if (liveAliasNames.Contains(name))
                return true;
            try
            {
                return liveFiles.Contains(directory.Combine(name));
            }
            catch (Exception ex) when (ex is ArgumentException or NotSupportedException or FormatException)
            {
                return true;
            }
        }

        bool IsVerified(StorageLocation directory, string name)
        {
            try
            {
                return verifiedFiles.Contains(directory.Combine(name));
            }
            catch (Exception ex) when (ex is ArgumentException or NotSupportedException or FormatException)
            {
                return false;
            }
        }

        bool IsVerifiedIndex(string name)
        {
            try
            {
                return verifiedIndexDirectories.Contains(tableLocation.Combine("_indices").Combine(name));
            }
            catch (Exception ex) when (ex is ArgumentException or NotSupportedException or FormatException)
            {
                return false;
            }
        }

        bool OldEnough(string file) => File.GetLastWriteTimeUtc(file) <= unverifiedCutoffUtc;

        // Whether to delete a file no kept version names: at once when a dropped version names it (verified),
        // otherwise only once it is old enough, and then it is reported as unverified.
        var unverifiedDeleted = new List<string>();
        bool ShouldDelete(string file, bool verified, string relativePath)
        {
            if (verified) return true;
            if (!OldEnough(file)) return false;
            unverifiedDeleted.Add(relativePath);
            return true;
        }

        // A temporary file a write stages before it publishes (#1011) is never named by a manifest, so it is always
        // unverified: deleted only once old enough, and on Windows never while in use. A write in progress there holds
        // its temp open without delete sharing, so the delete fails, and that file is left as the live one it is.
        // (Elsewhere the delete succeeds and that write then fails to publish: with DeleteUnverified the caller has
        // said no write is running.)
        var temporaryDeleted = new List<string>();
        long bytesDeleted = 0;
        // A name a kept version names is live whatever its shape: a fragment may name any file (an imported one,
        // say), and the keep-set always wins.
        void SweepTemporaries(string directory, string relativeDirectory, Func<string, bool> isTemporary,
            Func<string, bool> isLive)
        {
            if (!Directory.Exists(directory)) return;
            foreach (string file in Directory.EnumerateFiles(directory))
            {
                string baseName = Path.GetFileName(file);
                if (!isTemporary(baseName) || isLive(baseName)) continue;
                // One that is gone was published (or cleaned up) since the listing; it has no times of its own left.
                var info = new FileInfo(file);
                if (!info.Exists || info.LastWriteTimeUtc > unverifiedCutoffUtc) continue;
                long size = info.Length;
                if (!TryDeleteTemporary(file)) continue;
                string relativePath = relativeDirectory + "/" + baseName;
                temporaryDeleted.Add(relativePath);
                unverifiedDeleted.Add(relativePath);
                bytesDeleted += size;
            }
        }

        // A dry run deletes nothing, so it asks whether the delete would succeed. On Windows that is whether the file
        // opens for DELETE access, which fails exactly when another handle denies delete sharing (a read-only open
        // would succeed against a handle that shares reading but not deleting). Elsewhere neither an open handle nor
        // the file's own permissions block an unlink (the directory's do), so the file existing is the answer: any
        // probe that opens it would refuse an unreadable file the delete removes.
        bool TryDeleteTemporary(string file)
        {
            try
            {
                if (!options.DryRun)
                    File.Delete(file);
                else if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                    return WindowsFileProbe.CanOpenForDelete(file);
                return true;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                return false;
            }
        }

        var deletedDataFiles = new List<string>();
        var deletedManifests = new List<string>();
        var deletedTxnFiles = new List<string>();
        var deletedDeletionFiles = new List<string>();
        var deletedIndexDirectories = new List<string>();

        // Walk data/ — anything not referenced by a retained manifest is
        // orphaned. Skip non-.lance files (the dir might also hold deletion
        // files in a future version of this writer).
        if (Directory.Exists(dataDir))
        {
            foreach (string file in Directory.EnumerateFiles(dataDir, "*.lance"))
            {
                string baseName = Path.GetFileName(file);
                if (IsLive(tableLocation.Combine("data"), baseName)) continue;
                if (!ShouldDelete(file, IsVerified(tableLocation.Combine("data"), baseName), "data/" + baseName))
                    continue;
                long size = new FileInfo(file).Length;
                if (!options.DryRun) File.Delete(file);
                deletedDataFiles.Add(baseName);
                bytesDeleted += size;
            }
        }
        SweepTemporaries(dataDir, "data", LanceTemporaryFiles.IsTemporary,
            name => IsLive(tableLocation.Combine("data"), name));

        // Drop the manifests of the versions listed as dropped, and no others: a manifest that is not in the
        // listing was committed since, and deleting it would lose that commit.
        foreach (var entry in droppedEntries)
        {
            string baseName = Path.GetFileName(entry.Path);
            var info = new FileInfo(Path.Combine(versionsDir, baseName));
            if (!info.Exists) continue;
            long size = info.Length;
            if (!options.DryRun) info.Delete();
            deletedManifests.Add(baseName);
            bytesDeleted += size;
        }

        // lance's manifest staging is reclaimed only once its version's slot is taken (a {stem}.manifest was listed
        // or exists): the staging then either won and was renamed, or lost. Until then a commit may still own it, and
        // lance's external-manifest-store commit even reads a staged manifest as the version itself.
        var listedManifests = new HashSet<string>(
            allEntries.Concat(committedSince).Select(e => Path.GetFileName(e.Path)), StringComparer.Ordinal);
        SweepTemporaries(versionsDir, "_versions", name =>
            LanceTemporaryFiles.IsTemporary(name)
            || (LanceTemporaryFiles.TryParseManifestStaging(name, out string manifestName)
                && (listedManifests.Contains(manifestName) || File.Exists(Path.Combine(versionsDir, manifestName)))),
            // No manifest names a file in _versions/.
            isLive: _ => false);

        // Walk _transactions/ — drop transactions not referenced by any
        // retained manifest.
        if (Directory.Exists(txnDir))
        {
            foreach (string file in Directory.EnumerateFiles(txnDir, "*.txn"))
            {
                string baseName = Path.GetFileName(file);
                if (liveTxnFiles.Contains(baseName)) continue;
                if (!ShouldDelete(file, verifiedTxnFiles.Contains(baseName), "_transactions/" + baseName))
                    continue;
                long size = new FileInfo(file).Length;
                if (!options.DryRun) File.Delete(file);
                deletedTxnFiles.Add(baseName);
                bytesDeleted += size;
            }
        }
        SweepTemporaries(txnDir, "_transactions", LanceTemporaryFiles.IsTemporary, liveTxnFiles.Contains);

        // Walk _deletions/ — drop deletion files not referenced by any
        // retained manifest's fragment.
        if (Directory.Exists(deletionsDir))
        {
            foreach (string file in Directory.EnumerateFiles(deletionsDir))
            {
                string baseName = Path.GetFileName(file);
                // A temporary is not a deletion file yet: it is swept below, as one.
                if (LanceTemporaryFiles.IsTemporary(baseName)) continue;
                if (IsLive(tableLocation.Combine("_deletions"), baseName)) continue;
                if (!ShouldDelete(file, IsVerified(tableLocation.Combine("_deletions"), baseName),
                        "_deletions/" + baseName))
                    continue;
                long size = new FileInfo(file).Length;
                if (!options.DryRun) File.Delete(file);
                deletedDeletionFiles.Add(baseName);
                bytesDeleted += size;
            }
        }
        SweepTemporaries(deletionsDir, "_deletions", LanceTemporaryFiles.IsTemporary,
            name => IsLive(tableLocation.Combine("_deletions"), name));

        // Walk _indices/ — drop the directory of every index no retained
        // version lists. A directory whose name is not a uuid is not an
        // index's, and is left alone.
        if (indexDirectoriesKnown && Directory.Exists(indicesDir))
        {
            foreach (string directory in Directory.EnumerateDirectories(indicesDir))
            {
                string baseName = Path.GetFileName(directory);
                if (!Guid.TryParseExact(baseName, "D", out var uuid)
                    || !string.Equals(baseName, uuid.ToString("D"), StringComparison.Ordinal)
                    || liveIndexUuids.Contains(uuid))
                    continue;
                long size = 0;
                // A directory is deleted whole, so an unverified one waits until it and every file in it are old
                // enough (lance decides file by file).
                bool oldEnough = Directory.GetLastWriteTimeUtc(directory) <= unverifiedCutoffUtc;
                foreach (string file in Directory.EnumerateFiles(directory, "*", SearchOption.AllDirectories))
                {
                    size += new FileInfo(file).Length;
                    oldEnough &= OldEnough(file);
                }
                bool verified = IsVerifiedIndex(baseName);
                if (!verified && !oldEnough) continue;
                if (!verified) unverifiedDeleted.Add("_indices/" + baseName);
                if (!options.DryRun) Directory.Delete(directory, recursive: true);
                deletedIndexDirectories.Add(baseName);
                bytesDeleted += size;
            }
        }

        return new LanceVacuumResult
        {
            DataFilesDeleted = deletedDataFiles,
            ManifestsDeleted = deletedManifests,
            TransactionsDeleted = deletedTxnFiles,
            DeletionFilesDeleted = deletedDeletionFiles,
            IndexDirectoriesDeleted = deletedIndexDirectories,
            UnverifiedDeleted = unverifiedDeleted,
            TemporaryFilesDeleted = temporaryDeleted,
            BytesDeleted = bytesDeleted,
            DryRun = options.DryRun,
        };
    }

    private sealed record CompletedFragment(
        string FileName,
        long FileSizeBytes,
        long TotalRows,
        IReadOnlyList<LanceField> Fields,
        LanceVersion Version);

    // File.WriteAllBytesAsync was added in net5.0 and isn't on netstandard2.0.
    // Use the BCL implementation where available; otherwise open a FileStream
    // and write asynchronously ourselves.
    private static
#if NET6_0_OR_GREATER
        Task WriteAllBytesAsyncCompat(string path, byte[] bytes, CancellationToken cancellationToken)
        => File.WriteAllBytesAsync(path, bytes, cancellationToken);
#else
        async Task WriteAllBytesAsyncCompat(string path, byte[] bytes, CancellationToken cancellationToken)
    {
        using var fs = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None,
            bufferSize: 4096, useAsync: true);
        await fs.WriteAsync(bytes, 0, bytes.Length, cancellationToken).ConfigureAwait(false);
    }
#endif
}

/// <summary>
/// How <see cref="LanceDatasetWriter"/> should treat an existing dataset
/// at the target path.
/// </summary>
public enum LanceWriteMode
{
    /// <summary>Refuse if the path already contains a dataset.</summary>
    Create,
    /// <summary>Add new fragments alongside the existing ones; schema
    /// must match.</summary>
    Append,
    /// <summary>Replace the dataset's contents with a fresh manifest;
    /// schema can change.</summary>
    Overwrite,
}

/// <summary>
/// Options for <see cref="LanceDatasetWriter.VacuumAsync"/>.
/// </summary>
public sealed record LanceVacuumOptions
{
    /// <summary>
    /// Number of most-recent manifest versions to retain. Older versions
    /// (and any data / transaction files only referenced by them) become
    /// candidates for deletion. Default 1 = keep only the latest version.
    /// Must be at least 1.
    /// </summary>
    public int RetainVersions { get; init; } = 1;

    /// <summary>
    /// When true, identify what would be deleted but don't actually delete
    /// anything. Useful for previewing the effect.
    /// </summary>
    public bool DryRun { get; init; } = false;

    /// <summary>
    /// How long a file no manifest names must go unwritten before vacuum deletes it. Such a file may belong to a
    /// write still in progress, whose commit has not landed. Default 7 days, lance's
    /// <c>UNVERIFIED_THRESHOLD_DAYS</c>. Must not be negative. Files that a dropped version names are deleted
    /// whatever their age.
    /// </summary>
    public TimeSpan UnverifiedRetention { get; init; } = TimeSpan.FromDays(7);

    /// <summary>
    /// When true, the caller guarantees that no write is running, and vacuum deletes every file no kept version
    /// names, whatever its age (lance's <c>delete_unverified</c>). Default false.
    /// </summary>
    public bool DeleteUnverified { get; init; } = false;
}

/// <summary>
/// Outcome of <see cref="LanceDatasetWriter.CompactAsync(string, CancellationToken)"/>: which
/// fragment ids were rewritten, what new fragment id replaces them, and
/// the surviving row count. <see cref="Version"/> is the manifest
/// version after the compaction (= read version when no compaction was
/// needed).
/// </summary>
public sealed record LanceCompactionResult
{
    /// <summary>Fragment ids that were read for surviving rows and dropped from the manifest.</summary>
    public IReadOnlyList<ulong> SourceFragmentIds { get; init; } = System.Array.Empty<ulong>();
    /// <summary>Fragment ids added to the manifest (typically a single id; empty when every source fragment had all its rows deleted).</summary>
    public IReadOnlyList<ulong> NewFragmentIds { get; init; } = System.Array.Empty<ulong>();
    /// <summary>Total surviving rows packed into the new fragment(s).</summary>
    public long RowsRetained { get; init; }
    /// <summary>Manifest version after compaction.</summary>
    public long Version { get; init; }
}

/// <summary>
/// Outcome of <see cref="LanceDatasetWriter.VacuumAsync"/> — lists the
/// files removed (or that would be removed in dry-run mode) and the
/// total bytes reclaimed.
/// </summary>
public sealed record LanceVacuumResult
{
    /// <summary>
    /// Filenames in <c>data/</c> that were deleted, relative to the
    /// dataset root. Each entry corresponds to one fragment data file
    /// from a vacuumed version that's no longer referenced by any
    /// retained manifest.
    /// </summary>
    public IReadOnlyList<string> DataFilesDeleted { get; init; }
        = System.Array.Empty<string>();
    /// <summary>
    /// Manifest filenames in <c>_versions/</c> that were deleted.
    /// </summary>
    public IReadOnlyList<string> ManifestsDeleted { get; init; }
        = System.Array.Empty<string>();
    /// <summary>
    /// Transaction filenames in <c>_transactions/</c> that were deleted.
    /// </summary>
    public IReadOnlyList<string> TransactionsDeleted { get; init; }
        = System.Array.Empty<string>();
    /// <summary>
    /// Deletion filenames in <c>_deletions/</c> that were deleted.
    /// </summary>
    public IReadOnlyList<string> DeletionFilesDeleted { get; init; }
        = System.Array.Empty<string>();
    /// <summary>
    /// Index directories in <c>_indices/</c> (each named by its index's uuid) that were deleted, with everything in
    /// them: those of indices no retained version lists, such as one an overwrite dropped.
    /// </summary>
    public IReadOnlyList<string> IndexDirectoriesDeleted { get; init; }
        = System.Array.Empty<string>();
    /// <summary>
    /// The entries of the lists above that no dropped version named, so were deleted because they were older than
    /// <see cref="LanceVacuumOptions.UnverifiedRetention"/> or because
    /// <see cref="LanceVacuumOptions.DeleteUnverified"/> was set, as root-relative paths (<c>data/{name}</c>,
    /// <c>_transactions/{name}</c>, <c>_deletions/{name}</c>, <c>_indices/{uuid}</c>), together with every entry of
    /// <see cref="TemporaryFilesDeleted"/>. Lance's <c>CleanupFile.unverified</c>.
    /// </summary>
    public IReadOnlyList<string> UnverifiedDeleted { get; init; }
        = System.Array.Empty<string>();
    /// <summary>
    /// Temporary files a write staged and never published, as a crash leaves them, that were deleted, as
    /// root-relative paths (<c>data/{name}</c>, <c>_versions/{name}</c>, <c>_transactions/{name}</c>,
    /// <c>_deletions/{name}</c>). These are EW's <c>.{name}.{32 hex}.tmp</c>, lance's <c>.tmp</c> followed by six
    /// letters or digits, and lance's manifest staging <c>{stem}.manifest-{uuid}</c> (and <c>...#{n}</c>) once that
    /// version's manifest exists. No manifest names one, so each is unverified: deleted only once older than
    /// <see cref="LanceVacuumOptions.UnverifiedRetention"/> or with <see cref="LanceVacuumOptions.DeleteUnverified"/>,
    /// on Windows never while a write holds it open (elsewhere that write then fails to publish: see
    /// <see cref="LanceVacuumOptions.DeleteUnverified"/>), and listed in <see cref="UnverifiedDeleted"/> as well
    /// (#1011). lance's own cleanup reclaims only its <c>data/</c> and <c>_versions/</c> temporaries, and counts them
    /// as data files.
    /// </summary>
    public IReadOnlyList<string> TemporaryFilesDeleted { get; init; }
        = System.Array.Empty<string>();
    /// <summary>Total bytes reclaimed across all six buckets.</summary>
    public long BytesDeleted { get; init; }
    /// <summary>
    /// True if vacuum ran in dry-run mode — the file lists describe what
    /// would have been deleted; nothing was actually removed.
    /// </summary>
    public bool DryRun { get; init; }
}
