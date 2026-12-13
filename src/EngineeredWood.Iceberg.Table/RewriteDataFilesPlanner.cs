// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// The options of a bin-pack rewrite, resolved against the table and checked as Iceberg Java 1.12's
/// <c>SizeBasedFileRewritePlanner.init</c> and <c>BinPackRewriteFilePlanner.init</c> check them, with their messages.
/// </summary>
internal sealed record RewriteOptions(
    long TargetFileSize,
    long MinFileSize,
    long MaxFileSize,
    int MinInputFiles,
    bool RewriteAll,
    long MaxGroupSize,
    long MaxGroupCount,
    int OutputSpecId,
    int DeleteFileThreshold,
    double DeleteRatioThreshold,
    int? MaxFilesToRewrite,
    RewriteJobOrder JobOrder,
    double? CompressionFactor = null)
{
    internal const string TargetFileSizeBytes = "target-file-size-bytes";
    internal const string MinFileSizeBytes = "min-file-size-bytes";
    internal const string MaxFileSizeBytes = "max-file-size-bytes";
    internal const string MinInputFilesName = "min-input-files";
    internal const string MaxFileGroupSizeBytes = "max-file-group-size-bytes";
    internal const string MaxFileGroupInputFiles = "max-file-group-input-files";
    internal const string DeleteFileThresholdName = "delete-file-threshold";
    internal const string DeleteRatioThresholdName = "delete-ratio-threshold";
    internal const string MaxFilesToRewriteName = "max-files-to-rewrite";
    internal const string CompressionFactorName = "compression-factor";
    internal const string VarLengthContributionName = "var-length-contribution";
    internal const string MaxOutputSizeName = "max-output-size";

    /// <summary>The descriptions of Java's rewriters, as its messages name them.</summary>
    internal const string BinPack = "BIN-PACK", Sort = "SORT", ZOrder = "Z-ORDER";

    /// <summary>Java's <c>MIN_FILE_SIZE_DEFAULT_RATIO</c>.</summary>
    internal const double MinFileSizeDefaultRatio = 0.75;

    /// <summary>Java's <c>MAX_FILE_SIZE_DEFAULT_RATIO</c>.</summary>
    internal const double MaxFileSizeDefaultRatio = 1.8;

    /// <summary>Java's <c>MAX_FILE_GROUP_SIZE_BYTES_DEFAULT</c>: 100 GiB.</summary>
    internal const long DefaultMaxGroupSize = 100L * 1024 * 1024 * 1024;

    internal const int DefaultMinInputFiles = 5;
    internal const double DefaultDeleteRatioThreshold = 0.3;

    public static RewriteOptions Resolve(
        TableMetadata metadata, long? target, long? min, long? max, int? minInputFiles, bool rewriteAll,
        long? maxGroupSize, long? maxGroupCount, int? outputSpecId, int? deleteFileThreshold,
        double? deleteRatioThreshold, int? maxFilesToRewrite, RewriteJobOrder jobOrder, string rewriter = BinPack,
        double? compressionFactor = null, int? varLengthContribution = null, int? maxOutputSize = null)
    {
        // As Java's validateAndInitOptions, before the planner's and the runner's own checks: an option neither the
        // action nor the rewriter supports is refused. The sort and z-order runners add compression-factor (through
        // their planner); only z-order adds its two.
        bool shuffling = rewriter != BinPack;
        var unsupported = new List<string>();
        if (!shuffling && compressionFactor is not null)
            unsupported.Add(CompressionFactorName);
        if (rewriter != ZOrder && maxOutputSize is not null)
            unsupported.Add(MaxOutputSizeName);
        if (rewriter != ZOrder && varLengthContribution is not null)
            unsupported.Add(VarLengthContributionName);
        if (unsupported.Count > 0)
            throw new ArgumentException(
                $"Cannot use options [{string.Join(", ", unsupported)}], they are not supported by the action or the rewriter {rewriter}");

        // sizeThresholds: the ratios apply to the resolved target, so an explicit target moves both.
        long t = target ?? TableTarget(metadata);
        long lo = min ?? (long)(t * MinFileSizeDefaultRatio);
        long hi = max ?? (long)(t * MaxFileSizeDefaultRatio);
        Check(t > 0, $"'{TargetFileSizeBytes}' is set to {t} but must be > 0");
        Check(lo >= 0, $"'{MinFileSizeBytes}' is set to {lo} but must be >= 0");
        Check(t > lo,
            $"'{TargetFileSizeBytes}' ({t}) must be > '{MinFileSizeBytes}' ({lo}), all new files will be smaller than the min threshold");
        Check(t < hi,
            $"'{TargetFileSizeBytes}' ({t}) must be < '{MaxFileSizeBytes}' ({hi}), all new files will be larger than the max threshold");

        int inputs = minInputFiles ?? DefaultMinInputFiles;
        Check(inputs > 0, $"'{MinInputFilesName}' is set to {inputs} but must be > 0");
        long groupSize = maxGroupSize ?? DefaultMaxGroupSize;
        Check(groupSize > 0, $"'{MaxFileGroupSizeBytes}' is set to {groupSize} but must be > 0");
        long groupCount = maxGroupCount ?? long.MaxValue;
        Check(groupCount > 0, $"'{MaxFileGroupInputFiles}' is set to {groupCount} but must be > 0");
        int spec = outputSpecId ?? metadata.DefaultSpecId;
        Check(metadata.PartitionSpecs.Any(s => s.SpecId == spec),
            $"Cannot use output spec id {spec} because the table does not contain a reference to this spec-id.");

        int deletes = deleteFileThreshold ?? int.MaxValue;
        Check(deletes >= 0, $"'{DeleteFileThresholdName}' is set to {deletes} but must be >= 0");
        double ratio = deleteRatioThreshold ?? DefaultDeleteRatioThreshold;
        Check(ratio > 0, $"'{DeleteRatioThresholdName}' is set to {JavaDouble(ratio)} but must be > 0");
        Check(ratio <= 1, $"'{DeleteRatioThresholdName}' is set to {JavaDouble(ratio)} but must be <= 1");
        if (jobOrder is < RewriteJobOrder.None or > RewriteJobOrder.FilesDescending)
            throw new ArgumentOutOfRangeException(nameof(jobOrder), jobOrder, "Unknown rewrite job order.");
        Check(maxFilesToRewrite is null or > 0,
            $"Cannot set {MaxFilesToRewriteName} to {maxFilesToRewrite}, the value must be positive integer.");

        // SparkShufflingDataRewritePlanner (sort and z-order) adds compression-factor.
        double? factor = null;
        if (shuffling)
        {
            factor = compressionFactor ?? 1.0;
            Check(factor > 0, $"'{CompressionFactorName}' is set to {JavaDouble(factor.Value)} but must be > 0");
        }

        // The z-order runner's init, after the planner's: max-output-size, then var-length-contribution.
        int outputSize = maxOutputSize ?? Writing.ZOrder.DefaultMaxOutputSize;
        Check(outputSize > 0,
            $"Cannot have the interleaved ZOrder value use less than 1 byte, '{MaxOutputSizeName}' was set to {outputSize}");
        int varLength = varLengthContribution ?? Writing.ZOrder.DefaultVarLengthContribution;
        Check(varLength > 0,
            $"Cannot use less than 1 byte for variable length types with ZOrder, '{VarLengthContributionName}' was set to {varLength}");

        return new RewriteOptions(
            t, lo, hi, inputs, rewriteAll, groupSize, groupCount, spec, deletes, ratio, maxFilesToRewrite, jobOrder,
            factor);
    }

    /// <summary>Java's <c>writeMaxFileSize</c>: halfway from the target to the maximum.</summary>
    public long WriteMaxFileSize => (long)(TargetFileSize + (MaxFileSize - TargetFileSize) * 0.5);

    /// <summary>The table's <c>write.target-file-size-bytes</c>, as Java's <c>PropertyUtil.propertyAsLong</c> reads it.</summary>
    private static long TableTarget(TableMetadata metadata)
    {
        if (!metadata.Properties.TryGetValue("write.target-file-size-bytes", out var text))
            return IcebergDataFileWriter.DefaultTargetFileSize;
        return long.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long value)
            ? value
            : throw new ArgumentException(
                $"The table's write.target-file-size-bytes is '{text}', which is not a number.");
    }

    private static void Check(bool condition, string message)
    {
        if (!condition)
            throw new ArgumentException(message);
    }

    /// <summary>A double as Java's <c>String.valueOf</c> writes one in the usual range: <c>1.0</c>, not <c>1</c>.</summary>
    internal static string JavaDouble(double value)
    {
        string text = value.ToString("R", CultureInfo.InvariantCulture);
        return text.IndexOfAny(['.', 'E', 'N', 'I']) < 0 ? text + ".0" : text;
    }
}

/// <summary>
/// Iceberg Java 1.12's <c>BinPackRewriteFilePlanner</c>: which data files a compaction rewrites, and how it groups
/// them. Facts are from the 1.12.0 bytecode; see issue #1163.
/// </summary>
internal static class RewriteDataFilesPlanner
{
    /// <summary>Java's <c>SPLIT_OVERHEAD</c>.</summary>
    internal const long SplitOverhead = 5 * 1024;

    /// <summary>
    /// Plans <paramref name="tasks"/> (in scan order, each with every delete file that applies to it): selects files,
    /// groups them by partition and packs each partition's files into groups, keeps the groups worth rewriting, caps the
    /// files rewritten, then orders the groups.
    /// </summary>
    /// <param name="tasks">The files to consider.</param>
    /// <param name="currentSpec">The table's current (default) spec: files written under any other share one group key.</param>
    /// <param name="options">The resolved options.</param>
    public static IReadOnlyList<RewriteFileGroup> Plan(
        IReadOnlyList<FileScanTask> tasks, PartitionSpec currentSpec, RewriteOptions options)
    {
        // groupByPartition, keyed by value as Java's StructLikeMap compares tuples. Partitions are kept in the order
        // the scan first meets them (Java's order is a hash map's).
        var allNull = new PartitionData(currentSpec.Fields
            .Select(f => new PartitionValue(f.FieldId, f.Name, IcebergType.Unknown, null)).ToList());
        var partitions = new List<(PartitionData Partition, List<FileScanTask> Tasks)>();
        var byKey = new Dictionary<PartitionData, int>();
        foreach (var task in tasks)
        {
            var partition = task.SpecId == currentSpec.SpecId ? task.File.Partition ?? PartitionData.Empty : allNull;
            var key = ValueKey(partition);
            if (!byKey.TryGetValue(key, out int at))
            {
                byKey[key] = at = partitions.Count;
                partitions.Add((partition, []));
            }
            partitions[at].Tasks.Add(task);
        }

        // plan(): ids are assigned as groups are made, partition by partition, before sorting.
        var groups = new List<RewriteFileGroup>();
        int global = 1;
        int rewritten = 0;
        foreach (var (partition, partitionTasks) in partitions)
        {
            int inPartition = 1;
            foreach (var bin in FilterGroups(Pack(FilterFiles(partitionTasks, options), options), options))
            {
                var files = bin;
                if (options.MaxFilesToRewrite is { } cap)
                {
                    if (rewritten >= cap)
                        continue;
                    files = bin.GetRange(0, Math.Min(cap - rewritten, bin.Count));
                    rewritten += files.Count;
                }

                long size = InputSize(files);
                groups.Add(new RewriteFileGroup(
                    new FileGroupInfo(global++, inPartition++, partition),
                    files,
                    options.OutputSpecId,
                    size,
                    ExpectedOutputFiles(size, options),
                    options.WriteMaxFileSize,
                    InputSplitSize(size, options)));
            }
        }

        // RewriteFileGroup.comparator: a stable sort, so equal groups (and every group under None) keep plan order.
        return options.JobOrder switch
        {
            RewriteJobOrder.BytesAscending => groups.OrderBy(g => g.InputFilesSizeInBytes).ToList(),
            RewriteJobOrder.BytesDescending => groups.OrderByDescending(g => g.InputFilesSizeInBytes).ToList(),
            RewriteJobOrder.FilesAscending => groups.OrderBy(g => g.Tasks.Count).ToList(),
            RewriteJobOrder.FilesDescending => groups.OrderByDescending(g => g.Tasks.Count).ToList(),
            _ => groups,
        };
    }

    /// <summary>A tuple keyed by its values alone, as Java's <c>StructLikeMap</c> compares partitions.</summary>
    private static PartitionData ValueKey(PartitionData partition) =>
        new(partition.Values.Select(v => new PartitionValue(0, "", IcebergType.Unknown, v.Value)).ToList());

    /// <summary>Java's <c>filterFiles</c>: every file under <c>rewrite-all</c>, else those outside the size range or
    /// with too many deletes or too high a delete ratio.</summary>
    internal static List<FileScanTask> FilterFiles(List<FileScanTask> tasks, RewriteOptions options) =>
        options.RewriteAll
            ? tasks
            : tasks.Where(t => OutsideDesiredFileSizeRange(t, options) || TooManyDeletes(t, options)
                || TooHighDeleteRatio(t, options)).ToList();

    /// <summary>Java's <c>planFileGroups(Iterable)</c>: <c>ListPacker(maxGroupSize, lookback 1, largestBinFirst
    /// false, maxGroupCount)</c> over the files in order, by length. With a lookback of one this is greedy and
    /// sequential: a file that does not fit closes the open group and opens the next.</summary>
    internal static List<List<FileScanTask>> Pack(List<FileScanTask> tasks, RewriteOptions options)
    {
        var bins = new List<List<FileScanTask>>();
        List<FileScanTask>? open = null;
        long weight = 0;
        foreach (var task in tasks)
        {
            long length = Length(task);
            // Bin.canAdd: binWeight + weight <= target && binSize < maxSize.
            if (open is not null && weight + length <= options.MaxGroupSize && open.Count < options.MaxGroupCount)
            {
                open.Add(task);
                weight += length;
                continue;
            }
            open = [task];
            weight = length;
            bins.Add(open);
        }
        return bins;
    }

    /// <summary>Java's <c>filterFileGroups</c>: every group under <c>rewrite-all</c>, else those with enough files,
    /// enough or too much content, or a file with too many deletes or too high a delete ratio.</summary>
    internal static IEnumerable<List<FileScanTask>> FilterGroups(List<List<FileScanTask>> groups, RewriteOptions options) =>
        options.RewriteAll
            ? groups
            : groups.Where(g => EnoughInputFiles(g, options) || EnoughContent(g, options) || TooMuchContent(g, options)
                || g.Any(t => TooManyDeletes(t, options)) || g.Any(t => TooHighDeleteRatio(t, options)));

    private static bool EnoughInputFiles(List<FileScanTask> group, RewriteOptions options) =>
        group.Count > 1 && group.Count >= options.MinInputFiles;

    private static bool EnoughContent(List<FileScanTask> group, RewriteOptions options) =>
        group.Count > 1 && InputSize(group) > options.TargetFileSize;

    private static bool TooMuchContent(List<FileScanTask> group, RewriteOptions options) =>
        InputSize(group) > options.MaxFileSize;

    private static bool OutsideDesiredFileSizeRange(FileScanTask task, RewriteOptions options) =>
        Length(task) < options.MinFileSize || Length(task) > options.MaxFileSize;

    /// <summary>Every kind of delete file counts, deletion vectors included.</summary>
    private static bool TooManyDeletes(FileScanTask task, RewriteOptions options) =>
        task.Deletes.Count >= options.DeleteFileThreshold;

    /// <summary>
    /// The rows the file-scoped deletes (deletion vectors, and position deletes that name one data file) remove, over
    /// the file's rows, capped at one. Equality deletes never count. A file of no rows has no ratio (Java's NaN).
    /// </summary>
    private static bool TooHighDeleteRatio(FileScanTask task, RewriteOptions options)
    {
        if (task.Deletes.Count == 0)
            return false;
        long deleted = task.Deletes
            .Where(d => d.File.Content == FileContent.PositionDeletes && DeleteIndex.ReferencedDataFile(d.File) is not null)
            .Sum(d => d.File.RecordCount);
        double ratio = (double)Math.Min(deleted, task.File.RecordCount) / task.File.RecordCount;
        return ratio >= options.DeleteRatioThreshold;
    }

    /// <summary>A whole file's task length: its size.</summary>
    internal static long Length(FileScanTask task) => task.File.FileSizeInBytes;

    private static long InputSize(List<FileScanTask> group) => group.Sum(Length);

    /// <summary>
    /// Java's <c>SizeBasedFileRewritePlanner.expectedOutputFiles</c>; for a sort, Java's
    /// <c>SparkShufflingDataRewritePlanner</c> override, which applies it to the input scaled by the compression factor
    /// and expects at least one file.
    /// </summary>
    internal static int ExpectedOutputFiles(long inputSize, RewriteOptions options)
    {
        if (options.CompressionFactor is { } factor)
            return Math.Max(1, SizeBasedExpectedOutputFiles(JavaDoubleToLong(inputSize * factor), options));
        return SizeBasedExpectedOutputFiles(inputSize, options);
    }

    /// <summary>Java's <c>d2l</c>: NaN is 0, and values past the range saturate.</summary>
    private static long JavaDoubleToLong(double value) =>
        double.IsNaN(value) ? 0
        : value >= 9223372036854775807.0 ? long.MaxValue
        : value <= -9223372036854775808.0 ? long.MinValue
        : (long)value;

    private static int SizeBasedExpectedOutputFiles(long inputSize, RewriteOptions options)
    {
        long target = options.TargetFileSize;
        if (inputSize < target)
            return 1;
        long floor = inputSize / target;
        long remainder = inputSize % target;
        long ceiling = remainder == 0 ? floor : floor + 1;
        if (remainder > options.MinFileSize)
            return checked((int)ceiling);
        long average = inputSize / floor;
        return average < Math.Min(1.1 * target, options.WriteMaxFileSize) ? checked((int)floor) : checked((int)ceiling);
    }

    /// <summary>Java's <c>inputSplitSize</c>: the input over the expected outputs, plus the split overhead, kept
    /// between the target size and the largest file written.</summary>
    internal static long InputSplitSize(long inputSize, RewriteOptions options)
    {
        long estimated = inputSize / ExpectedOutputFiles(inputSize, options) + SplitOverhead;
        return estimated < options.TargetFileSize ? options.TargetFileSize : Math.Min(estimated, options.WriteMaxFileSize);
    }
}
