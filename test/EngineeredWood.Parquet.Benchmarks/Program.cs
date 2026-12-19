// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using BenchmarkDotNet.Running;
using EngineeredWood.Benchmarks;

if (args.Length > 0 && args[0].Equals("cloud", StringComparison.OrdinalIgnoreCase))
{
    await CloudBenchmark.RunAsync();
    return;
}

#if NET8_0_OR_GREATER
if (args.Length > 0 && args[0] is "pageindex-overhead" or "pageindex-child" or "pageindex-ab")
{
    Environment.ExitCode = await PageIndexOverhead.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "pagemap-ab")
{
    Environment.ExitCode = await PageMapReadAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "pageindex-worth")
{
    Environment.ExitCode = await PageIndexWorth.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "pageindex-read-ab")
{
    Environment.ExitCode = await PageIndexReadAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "batchwindow-ab")
{
    Environment.ExitCode = await BatchWindowAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "rowcap-ab")
{
    Environment.ExitCode = await RowCountLimitAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "rowgroup-parallel-ab")
{
    Environment.ExitCode = await RowGroupParallelAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "allfalse-ab")
{
    Environment.ExitCode = await AllFalsePruneAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "fallback-ab")
{
    Environment.ExitCode = await FallbackAnswerAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "dictanswer-ab")
{
    Environment.ExitCode = await DictionaryAnswerAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "twopass-index-ab")
{
    Environment.ExitCode = await TwoPassIndexReadAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "nullable-kernels")
{
    Environment.ExitCode = NullableKernelProfile.Run(args);
    return;
}

if (args.Length > 0 && args[0] == "dict-profile")
{
    Environment.ExitCode = await DictionaryWriteProfile.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "dict-backoff-ab")
{
    Environment.ExitCode = await DictionaryBackoffAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "buffered-ab")
{
    Environment.ExitCode = await BufferedWriteAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "stats-profile")
{
    Environment.ExitCode = await StatisticsProfile.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "delta-profile")
{
    Environment.ExitCode = await DeltaBinaryPackedProfile.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "batched-write")
{
    Environment.ExitCode = await BatchedRunsWriteProfile.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] is "nullable-profile" or "nullable-loop")
{
    Environment.ExitCode = await NullableColumnProfile.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "rowfilter-ab")
{
    Environment.ExitCode = await RowFilterAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "dictpruning-ab")
{
    Environment.ExitCode = await DictionaryPruningAb.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "write-memory")
{
    Environment.ExitCode = await WriteMemoryProfile.RunAsync(args);
    return;
}

if (args.Length > 0 && args[0] == "write-memory-grid")
{
    Environment.ExitCode = await WriteMemoryProfile.RunGridAsync(args);
    return;
}
#endif

BenchmarkSwitcher.FromTypes([
    typeof(MetadataReadBenchmarks),
    typeof(RowGroupReadBenchmarks),
    typeof(RowGroupWriteBenchmarks),
    typeof(PageIndexWriteBenchmarks),
    typeof(DefaultWriteBenchmarks),
    typeof(DeltaBinaryPackedBenchmarks),
    typeof(DeltaByteArrayBenchmarks),
    typeof(ByteStreamSplitBenchmarks),
    typeof(ByteStreamSplitEncodeBenchmarks),
    typeof(AlpBenchmarks),
    typeof(EncodingReadBenchmarks),
    typeof(PrimitivesBenchmarks),
    typeof(FixedListReadBenchmarks),
    typeof(FixedListFallbackBenchmarks),
    typeof(FixedListDetectorBenchmarks),
    typeof(BatchedRunsReadBenchmarks),
    typeof(DecimalLayoutBenchmarks),
    typeof(SparseSelectBenchmarks),
]).Run(args);
