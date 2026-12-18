# Arrow buffer spans and object lifetime

A `Span<byte>` taken off an Apache Arrow buffer can outlive the memory it points at. This note
records why, which code is exposed, and the rule the codebase follows.

## The hazard

`MemoryAllocator.Default` is a `NativeMemoryAllocator`, so a buffer built by any Arrow builder
(`StringArray.Builder`, `ArrowBuffer.Builder<T>`, `ArrowBuffer.BitmapBuilder`, …) lives in
`Marshal.AllocHGlobal` memory owned by a `NativeMemoryManager`. That class has a **finalizer** that
frees the allocation:

```csharp
~NativeMemoryManager() => Dispose(false);        // -> _owner.Release(ptr, …) -> Marshal.FreeHGlobal
```

A span over that memory is a raw pointer. Unlike a span over a managed `byte[]` — where the interior
pointer is reported to the GC and roots the array — it keeps **nothing** alive. So:

```csharp
var data = array.Data;
ReadOnlySpan<byte> values = data.Buffers[2].Span;   // `array` and `data` are now dead
for (int i = 0; i < rowCount; i++) { … }            // allocates -> may trigger a GC
```

is a use-after-free. The GC collects `array`, the finalizer frees the buffer, and the loop keeps
reading freed memory.

It fails intermittently rather than always, which is what makes it dangerous. Freed `HGlobal` pages
usually stay mapped, so the span normally returns *correct data* and nothing is noticed; it faults
only when the page is actually returned to the OS. Silent corruption is the common case and
`AccessViolationException` is the rare one.

This was observed as a CI failure: `DictionaryEncoder.TryEncodeByteArray` took an
`AccessViolationException` and killed the net10.0 Parquet test host mid-run. It reproduced on a
docs-only commit, having passed on the three commits before it.

It was seen again in #834: `ContainerResolutionTests.FloatItems_PromoteToDouble` read
`[1.11E+253, 6.94E+228]` for `[1.5, -2.25]`, on net472 only, in one CI run. The test took a span off
an array the Avro reader had built, and nothing used the array after that.

## What is and is not exposed

The distinction is **who allocated the buffer**, not which code reads it.

| Provenance | Backing | Span safe? |
| --- | --- | --- |
| `new ArrowBuffer(byte[])`, as `ArrowCompute` builds its results | managed array | **Yes.** The span's interior pointer roots the array. |
| Arrow builders (`StringArray.Builder`, `ArrowBuffer.BitmapBuilder`, …) | native, finalizable | **No.** Needs an explicit root. |
| EngineeredWood's `NativeBuffer<T>`, handed to Arrow by `Build()` | native, finalizable | **No.** Needs an explicit root. |

Both native kinds are common, **including the arrays EngineeredWood decodes**. This note first
claimed that every array EngineeredWood constructs was managed-backed, and so that read paths were not
exposed. That stopped being true when the decoders moved to native buffers, and #834 is what it cost:
- **Readers:** the Parquet reader (`ColumnBuildState`), the ORC column readers, the Avro
  `RecordBatchAssembler` and the Delta checkpoint builders build their output in `NativeBuffer<T>`.
- **Builders inside `src/`:** Arrow builders are used throughout, for instance for the expression
  evaluator's results, in the Delta table layer, and in the Parquet and Vortex libraries.
- **`ArrowCompute.Concatenate`** joins strings, binaries and structs itself, into managed buffers, but
  hands every other type to Arrow's concatenator, whose result is native.

The Vortex and Lance decoders are the exception: they build their output from `byte[]`. In Vortex that
is a rule the decoders rely on, since they read their children through spans without rooting them. The
reader (everything outside `Writer/`) therefore uses no Arrow builder. Validity and boolean bitmaps
(the decoders' and the zone map's) and chunk joins go through `Vortex.Encodings.ManagedArrays` instead
(#837). A join that `ArrowCompute.Concatenate` makes for a nested type is copied wherever it is native.

So **every consumer of a decoded array is exposed**: tests, a host, and the library's own code
downstream of a reader. A write path is exposed too, since it receives arrays the caller built.

## The rule

> A method that reads spans off an Arrow array must keep that array reachable until after the last
> read, unless it knows the array is managed-backed: `GC.KeepAlive(array)`.

This covers an array the method was given and one it decoded itself. A span over an array that stays
in use afterwards needs nothing: the later use keeps it alive. The hazard is the **last** use. Typical
shapes are `array.Values.ToArray()`, `array.GetBytes(i).ToArray()` and a span stored in a local
(`var raw = MemoryMarshal.Cast<byte, int>(array.Data.Buffers[1].Span)`), when nothing mentions the
array afterwards. A `using var batch` also works, since disposing the batch at the end of the scope is
a use.

`GC.KeepAlive` is a no-op the JIT treats as a use, so it costs nothing at run time and extends the
array's liveness over everything above it — including spans taken by callees, since the buffers stay
reachable through the array. The root therefore goes at the **outermost method that receives the
caller's array**, not at each of the ~325 places a span is taken; one root covers the whole call
tree beneath it.

An `async` entry point roots its parameters already: the compiler copies every parameter into the state
machine, which stays reachable until the method completes. A local of an `async` method is different. It is
hoisted only if it is used across an `await`, and otherwise dies at its last use like any other.

The arrays most often left unrooted are **intermediates**: an array a method builds, hands to a callee that
reads spans off it, and holds nowhere else. Nothing upstream can root it, because nothing upstream has
it. The expression evaluator is the main example. A nested call's answer is the outer function's
argument, and a materialized operand is the input to a coercing cast. So `ArrowRowEvaluator` roots these
where it hands them on: `InvokeFunction` (the arguments, for every registered function, a host's
included), `CastForComparison` and `ArrowToLiteralValues`.

Where a call tree has more than one way in — `DictionaryEncoder.TryEncode` is reachable both from
`ColumnChunkWriter.WriteColumn` and directly from tests — each entry point roots for itself rather
than relying on its callers, since an unstated "you must keep this alive" contract is exactly what
this class of bug is made of.

## Demonstrating it

The finalizer only runs when the JIT's liveness is precise, so a demonstration needs
`DOTNET_TieredCompilation=0` (tier-0 keeps locals alive to the end of the method, which masks it):

```csharp
static bool Unfixed()
{
    var array = Build(200_000);                                  // StringArray.Builder -> native
    var w = Owner(array);                                        // WeakReference to its NativeMemoryManager
    ReadOnlySpan<byte> values = array.Data.Buffers[2].Span;
    GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();   // what the encoder's own allocations do
    _ = values.Length;
    return w.IsAlive;                                            // False -> buffer freed under the span
}
```

Adding `GC.KeepAlive(array)` before the return makes it `True`.

For #834 the same demonstration was run in Release, the configuration CI tests in, against the Avro
reader's output. The array's owner was finalized once nothing referenced it (a `WeakReference` to it
read dead every time). A span taken before that read freed memory on net472: one run in three returned
`4.24E-314` for `1.5`. On net10.0 the freed pages kept their contents, so the same code returned the
right values, which is why the failure shows up rarely and in one runtime.

## Finding the pattern

`build/span-lifetime-scan` is a Roslyn scan for the pattern. It compiles a project's sources against
its built assemblies, and finds every `Span`/`ReadOnlySpan` an Apache.Arrow member returns. It then
walks the receiver to its root: a local, a parameter or a temporary. It reports a site when nothing
mentions that root later in the enclosing method, lambda or local function. Its `README.md` says how
to run it, and how its fix mode inserts `GC.KeepAlive` after the last read of the span, following the
span into locals (`Cast`, `Slice`).

Its limits, so that a clean run is not read as proof:
- **Liveness is lexical.** A mention counts only after the span's last read, and not in a branch
  exclusive with the site's (the other side of an `if`/`else`, `?:` or `switch`). Beyond that, an owner
  mentioned later on another path (in a `throw` after a `return`, say) counts as alive.
- **A captured variable is reported.** A lambda's captured local lives in a closure the running
  delegate references, so it is alive. Such reports are false positives.
- **A span indexed or measured where it is taken** (`array.ValueOffsets[i]`, `.Length`) is reported,
  but left alone. No call runs between taking it and reading it, so a collection would have to land
  in that instant.

**Checked in CI.** Each sweep found sites added since the last, because nothing ran the scan. CI now fails a pull
request on any site in `src/` that is not on `build/span-lifetime-scan/allowlist.txt`. Its baseline is every
site the scan reported at the #1212 sweep. A new site is either rooted, or allowlisted with a line saying what
keeps its array alive. The scanner's README says how to run the check and update the allowlist.

**Swept so far (#834):** every test project. Spans read off an array that nothing used afterwards now
end with `GC.KeepAlive(owner)`. The shared renderers (`ArrowValues.Render` in the Parquet and Vortex
tests, and the helpers like them) root their array once, at the entry point.

**Swept (#837):** the library, `src/`. The scan reports 369 sites there, counting both symbol sets and
leaving out indexed and measured spans. Each was resolved by following the array to its owner:
- **Writer entry points.** Each keeps the caller's batch reachable until its encoders have read it:
  - Parquet's `WriteRowGroupAsync` roots the batch. `BufferedParquetWriter.AppendAsync` is `async`.
  - ORC's `WriteBatchAsync` and Avro's `Encode` use the batch after their loops.
  - Vortex's `WriteBatch` uses the batch after its loop, and `LanceFileWriter` roots its columns.
- **Long-lived owners.** The checkpoint statistics arrays are held by `CheckpointStatsView`, and each
  `AddFile` in the snapshot holds the view.
- **Intermediates.** The rooted sites are in the expression evaluator. Vortex now builds its validity
  bitmaps and chunk joins in managed memory instead, as described above.
- **Scanner false positives.** These include `foreach` over a list, a captured local, and an owner used
  later under another name.

Those sites still appear in the scan, because it does not follow ownership into callers.

**Swept (#1212):** the sites added since #837. `EqualityDeleteSetTests` took an
`AccessViolationException` on net472, in `LongDeleteSet.Add`: the test handed the set a column it held
nowhere else. The scan reported 76 new sites in `src/`, and each was followed to its owner:
- **`EqualityDeleteSet`'s `Add` and `ClearDeleted`** root their columns. They are entry points: a
  host's columns reach `ClearDeleted` through `EqualityDeletes.Keeps`. The root is in the base class, so
  each kind of set (long, bytes, key) is covered.
- **`StatsBounds`' `TryInt32`, `TryInt64`, `FindString` and `FindDecimal128`** root their array. The Delta
  stats collector holds the batch, but tests call these directly.
- **`ColumnChunkWriter.WriteColumn`** roots its array until `Finish`, and `EmitValuePage` roots the page's
  array. That array can be held nowhere else: `FlushTail` lets go of the open page before emitting it, and a
  join of an open page's parts may be native.
- **The rest are rooted upstream.** This covers the Iceberg sort, z-order and partition-statistics paths,
  and the Parquet buffered writer, held rows, dictionary and statistics paths.

`EqualityDeleteSetTests.ASetKeepsTheColumnsItReadsAlive` shows the hazard deterministically on net472. It
does this in three ways, and each was needed:
- **A poisoning allocator.** The buffers are managed and overwritten when released, so a read after release
  returns wrong values. Freed native memory usually still holds the right ones.
- **A thread that collects young generations in a loop.** It runs back to back, so a collection lands
  during the read.
- **Each column built in the call that hands it over, in a method of its own.** In a method with a
  `try`/`finally`, the JIT may report a temporary live to the method's end, and that roots the column.
