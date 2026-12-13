// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates the vectors EngineeredWood's compaction (RewriteDataFiles, #1163) is checked against, from Iceberg Java
// 1.12's core classes behind Spark's RewriteDataFiles action:
//
//   plan    BinPackRewriteFilePlanner: which files a compaction rewrites and how it groups them, for each scenario's
//           table and options (or the option check's refusal, with its message)   -> plan-vectors.json
//           With "strategy": "sort" or "zorder" among the options, the planner is SparkShufflingDataRewritePlanner, the
//           sort and z-order strategies' bin-pack subclass with compression-factor (package-private: built by
//           reflection). The z-order runner's own vectors come from ZOrderOracle.java.
//   sortorder  SortOrderUtil.buildSortOrder (the partition fields a sorted rewrite prepends) and findTableSortOrder
//           (the sort order id its files record)                                -> sort-order-vectors.json
//   commit  RewriteDataFilesCommitManager.commitFileGroups: a compaction of the table's files, planned, then a rival
//           commit, then the rewrite's commit: whether it commits (or Java's refusal), and the table it leaves
//                                                                                -> commit-vectors.json
//   dangling  RemoveDanglingDeleteFilesAction (#1164), the core action behind Spark's RemoveDanglingDeletesSparkAction
//           and RewriteDataFiles' remove-dangling-deletes: which delete files it removes, with the rival steps run
//           between its scan and its commit, and the snapshot and table it leaves (or Java's refusal)
//                                                                                -> dangling-vectors.json
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" RewriteDataFilesOracle.java plan > plan-vectors.json
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" RewriteDataFilesOracle.java commit > commit-vectors.json
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" RewriteDataFilesOracle.java sortorder > sort-order-vectors.json
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" RewriteDataFilesOracle.java dangling > dangling-vectors.json
//
// (slf4j-api from the same Ivy cache; use ':' in place of ';' outside Windows.)
//
// Every table is (id int, p int), partitioned by identity(p) unless a scenario says otherwise. Files are synthetic: no
// bytes exist, only manifest entries, which is all planning and committing read. A file is written "name:p:size:rows"
// (a data file of that many bytes and rows in partition p); "name:p:size:rows:lo-hi" also gives it metrics, with id
// running from lo to hi and no nulls. Deletes are written:
//   dv>f:rows        a deletion vector of data file f (v3), in a Puffin file of its own
//   pos>f:rows       a position-delete file naming only data file f (v2): file-scoped
//   ppos@p:rows      a position-delete file of partition p naming no single file (v2): partition-scoped
//   eq@p:rows        an equality delete on id, in partition p ("eq@*:rows" in an unpartitioned table); with ":lo-hi"
//                    after the rows, its deleted ids run from lo to hi
// A partitioned delete is under the current spec, its id field (after evolveSpec) 0.

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.BinPackRewriteFilePlanner;
import org.apache.iceberg.actions.RewriteDataFilesCommitManager;
import org.apache.iceberg.actions.RewriteFileGroup;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

public class RewriteDataFilesOracle {
  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.required(2, "p", Types.IntegerType.get()));
  static final String DATA = "file:/warehouse/db/data/";

  static InMemoryCatalog catalog;
  static int tableCount;

  // ── Steps that build a table ──

  record Step(String op, List<String> items) {
    String json() {
      List<String> parts = new ArrayList<>();
      for (String i : items) parts.add(q(i));
      return "{\"op\": " + q(op) + ", \"items\": [" + String.join(", ", parts) + "]}";
    }
  }

  /** One fast append of data files "name:p:size:rows". */
  static Step append(String... files) { return new Step("append", List.of(files)); }
  /** One row delta adding delete files. */
  static Step deletes(String... deletes) { return new Step("deletes", List.of(deletes)); }
  /** Adds identity(id) to the spec: files appended after it are written under spec 1. */
  static Step evolveSpec() { return new Step("evolveSpec", List.of()); }
  /** Sets a table property "key=value". */
  static Step property(String kv) { return new Step("property", List.of(kv)); }
  /** Removes data files and adds one, "f1,f2>name:p:size:rows", validated from the current snapshot. */
  static Step replace(String change) { return new Step("replace", List.of(change)); }
  /** Upgrades the table to format version 3. */
  static Step upgrade() { return new Step("upgrade", List.of()); }
  /** Removes data files by name. */
  static Step deleteData(String... files) { return new Step("deleteData", List.of(files)); }

  // ── plan scenarios ──

  record PlanScenario(String name, int minVersion, int maxVersion, boolean partitioned, List<Step> steps,
      Map<String, String> options, Integer filterP) { }

  static Map<String, String> opts(String... kv) {
    var m = new LinkedHashMap<String, String>();
    for (int i = 0; i < kv.length; i += 2) m.put(kv[i], kv[i + 1]);
    return m;
  }

  // Sizes are in bytes against a 1000-byte target unless a scenario says otherwise: min 750, max 1800, and files are
  // closed at 1400.
  static final String T = "target-file-size-bytes";

  static List<PlanScenario> planScenarios() {
    var all = new ArrayList<PlanScenario>();
    all.add(plan("small-files", false, opts(T, "1000"),
        append("a:0:100:10", "b:0:100:10", "c:0:100:10"), append("d:0:100:10", "e:0:100:10", "f:0:100:10")));
    all.add(plan("too-few-small-files", false, opts(T, "1000"), append("a:0:100:10", "b:0:100:10", "c:0:100:10", "d:0:100:10")));
    all.add(plan("min-input-files", false, opts(T, "1000", "min-input-files", "3"),
        append("a:0:100:10", "b:0:100:10", "c:0:100:10", "d:0:100:10")));
    all.add(plan("enough-content", false, opts(T, "1000"), append("a:0:600:10", "b:0:600:10")));
    all.add(plan("size-boundaries", false, opts(T, "1000", "min-input-files", "2"),
        append("at-min:0:750:10", "at-max:0:1800:10", "under-min:0:749:10", "over-max:0:1801:10")));
    all.add(plan("single-oversized", false, opts(T, "1000"), append("big:0:5000:10", "ok:0:1000:10")));
    all.add(plan("expected-outputs", false, opts(T, "1000", "rewrite-all", "true", "max-file-group-size-bytes", "3000"),
        append("x2800:0:2800:10", "x2700:0:2700:10", "x2150:0:2150:10", "x999:0:999:10", "x1000:0:1000:10")));
    all.add(plan("pack-by-group-size", false, opts(T, "1000", "rewrite-all", "true", "max-file-group-size-bytes", "1000"),
        append("a:0:400:10", "b:0:400:10", "c:0:400:10", "d:0:300:10", "e:0:1200:10", "f:0:100:10")));
    all.add(plan("pack-by-group-files", false, opts(T, "1000", "min-input-files", "2", "max-file-group-input-files", "2"),
        append("a:0:100:10", "b:0:100:10", "c:0:100:10", "d:0:100:10", "e:0:100:10")));
    all.add(plan("partitions", true, opts(T, "1000"),
        append("a1:1:100:10", "b1:1:100:10", "c1:1:100:10", "d1:1:100:10", "e1:1:100:10"),
        append("a2:2:100:10", "b2:2:100:10", "c2:2:100:10"),
        append("a3:3:100:10", "b3:3:100:10", "c3:3:100:10", "d3:3:100:10", "e3:3:100:10", "f3:3:100:10")));
    all.add(plan("filter", true, opts(T, "1000"), 1,
        append("a1:1:100:10", "b1:1:100:10", "c1:1:100:10", "d1:1:100:10", "e1:1:100:10"),
        append("a3:3:100:10", "b3:3:100:10", "c3:3:100:10", "d3:3:100:10", "e3:3:100:10")));
    all.add(plan("older-spec-shares-a-group", true, opts(T, "1000"),
        append("o1:1:100:10", "o2:2:100:10", "o3:3:100:10"), append("o4:4:100:10", "o5:1:100:10"), evolveSpec(),
        append("n1:1:100:10", "n2:1:100:10", "n3:2:100:10")));
    all.add(plan("max-files-to-rewrite", false,
        opts(T, "1000", "min-input-files", "2", "max-file-group-input-files", "2", "max-files-to-rewrite", "3"),
        append("a:0:100:10", "b:0:100:10", "c:0:100:10", "d:0:100:10", "e:0:100:10", "f:0:100:10", "g:0:100:10")));
    for (String order : List.of("none", "bytes-asc", "bytes-desc", "files-asc", "files-desc"))
      all.add(plan("job-order-" + order, false,
          opts(T, "1000", "max-file-group-size-bytes", "1000", "rewrite-all", "true", "rewrite-job-order", order),
          append("a:0:900:10", "b:0:300:10", "c:0:300:10", "d:0:300:10", "e:0:600:10", "f:0:200:10")));
    all.add(plan("table-target-property", false, opts(),
        property("write.target-file-size-bytes=2000"),
        append("a:0:1400:10", "b:0:1600:10", "c:0:3700:10")));
    all.add(plan("explicit-min-and-max", false, opts(T, "1000", "min-file-size-bytes", "100", "max-file-size-bytes", "1100"),
        append("a:0:99:10", "b:0:100:10", "c:0:1100:10", "d:0:1101:10")));
    all.add(plan("output-spec", true, opts(T, "1000", "output-spec-id", "0"),
        evolveSpec(), append("a:1:100:10", "b:1:100:10", "c:1:100:10", "d:1:100:10", "e:1:100:10")));
    // Deletes. Every file is in range (1000 bytes) and 10 rows, so only deletes select one.
    all.add(new PlanScenario("delete-file-threshold", 2, 2, true,
        List.of(append("f1:1:1000:10", "f2:1:1000:10", "f3:1:1000:10"),
            deletes("pos>f1:1"), deletes("pos>f1:1", "pos>f2:1"), deletes("eq@1:1")),
        opts(T, "1000", "delete-file-threshold", "3"), null));
    all.add(new PlanScenario("delete-file-threshold-zero", 2, 3, true,
        List.of(append("f1:1:1000:10", "f2:2:1000:10")), opts(T, "1000", "delete-file-threshold", "0"), null));
    all.add(new PlanScenario("delete-ratio-dv", 3, 3, true,
        List.of(append("f1:1:1000:10", "f2:1:1000:10", "f3:1:1000:10", "f4:1:1000:0"),
            deletes("dv>f1:3", "dv>f2:2", "dv>f3:12")),
        opts(T, "1000"), null));
    all.add(new PlanScenario("delete-ratio-v2", 2, 2, true,
        List.of(append("f1:1:1000:10", "f2:1:1000:10", "f3:2:1000:10", "f4:3:1000:10"),
            deletes("pos>f1:2", "pos>f1:1", "ppos@2:5", "eq@3:9"), deletes("pos>f2:2")),
        opts(T, "1000", "delete-ratio-threshold", "0.25"), null));
    all.add(new PlanScenario("delete-ratio-explicit-1", 3, 3, true,
        List.of(append("f1:1:1000:10", "f2:1:1000:10"), deletes("dv>f1:10", "dv>f2:9")),
        opts(T, "1000", "delete-ratio-threshold", "1"), null));
    // Refusals, in Java's check order.
    all.add(plan("bad-target", false, opts(T, "0"), append("a:0:100:10")));
    all.add(plan("bad-min", false, opts(T, "1000", "min-file-size-bytes", "-1"), append("a:0:100:10")));
    all.add(plan("min-not-below-target", false, opts(T, "1000", "min-file-size-bytes", "1000"), append("a:0:100:10")));
    all.add(plan("max-not-above-target", false, opts(T, "1000", "max-file-size-bytes", "1000"), append("a:0:100:10")));
    all.add(plan("bad-min-input-files", false, opts(T, "1000", "min-input-files", "0"), append("a:0:100:10")));
    all.add(plan("bad-group-size", false, opts(T, "1000", "max-file-group-size-bytes", "0"), append("a:0:100:10")));
    all.add(plan("bad-group-files", false, opts(T, "1000", "max-file-group-input-files", "0"), append("a:0:100:10")));
    all.add(plan("bad-output-spec", false, opts(T, "1000", "output-spec-id", "7"), append("a:0:100:10")));
    all.add(plan("bad-delete-threshold", false, opts(T, "1000", "delete-file-threshold", "-1"), append("a:0:100:10")));
    all.add(plan("bad-delete-ratio-zero", false, opts(T, "1000", "delete-ratio-threshold", "0"), append("a:0:100:10")));
    all.add(plan("bad-delete-ratio-over-one", false, opts(T, "1000", "delete-ratio-threshold", "1.5"), append("a:0:100:10")));
    all.add(plan("bad-max-files", false, opts(T, "1000", "max-files-to-rewrite", "0"), append("a:0:100:10")));
    all.add(plan("empty-table", false, opts(T, "1000")));
    // The sort strategy's planner: the same selection, with expectedOutputFiles scaled by compression-factor.
    all.add(plan("sort-small-files", false, opts("strategy", "sort", T, "1000"),
        append("a:0:100:10", "b:0:100:10", "c:0:100:10", "d:0:100:10", "e:0:100:10", "f:0:100:10")));
    for (String factor : List.of("1.0", "2.0", "0.5", "1.3", "0.01"))
      all.add(plan("sort-compression-factor-" + factor, false,
          opts("strategy", "sort", T, "1000", "rewrite-all", "true", "max-file-group-size-bytes", "3000",
              "compression-factor", factor),
          append("x2800:0:2800:10", "x2700:0:2700:10", "x2150:0:2150:10", "x999:0:999:10", "x1000:0:1000:10")));
    all.add(plan("sort-partitions", true, opts("strategy", "sort", T, "1000", "compression-factor", "3"),
        append("a1:1:300:10", "b1:1:300:10", "c1:1:300:10", "d1:1:300:10", "e1:1:300:10"),
        append("a2:2:100:10", "b2:2:100:10", "c2:2:100:10")));
    all.add(plan("sort-bad-compression-factor-zero", false, opts("strategy", "sort", T, "1000", "compression-factor", "0"),
        append("a:0:100:10")));
    all.add(plan("sort-bad-compression-factor-negative", false,
        opts("strategy", "sort", T, "1000", "compression-factor", "-0.5"), append("a:0:100:10")));
    all.add(plan("sort-bad-target-before-factor", false, opts("strategy", "sort", T, "0", "compression-factor", "0"),
        append("a:0:100:10")));
    // The z-order strategy plans with the same planner.
    all.add(plan("zorder-small-files", false, opts("strategy", "zorder", T, "1000"),
        append("a:0:100:10", "b:0:100:10", "c:0:100:10", "d:0:100:10", "e:0:100:10", "f:0:100:10")));
    all.add(plan("zorder-compression-factor", false,
        opts("strategy", "zorder", T, "1000", "rewrite-all", "true", "max-file-group-size-bytes", "3000",
            "compression-factor", "0.4"),
        append("x2800:0:2800:10", "x2700:0:2700:10", "x2150:0:2150:10", "x999:0:999:10", "x1000:0:1000:10")));
    all.add(plan("zorder-partitions", true, opts("strategy", "zorder", T, "1000", "compression-factor", "3"),
        append("a1:1:300:10", "b1:1:300:10", "c1:1:300:10", "d1:1:300:10", "e1:1:300:10"),
        append("a2:2:100:10", "b2:2:100:10", "c2:2:100:10")));
    all.add(plan("zorder-bad-compression-factor", false, opts("strategy", "zorder", T, "1000", "compression-factor", "0"),
        append("a:0:100:10")));
    return all;
  }

  /** SparkShufflingDataRewritePlanner, which is package-private: its constructor is the action's. */
  static BinPackRewriteFilePlanner shufflingPlanner(Table table, Expression filter) {
    try {
      var type = Class.forName("org.apache.iceberg.spark.actions.SparkShufflingDataRewritePlanner");
      var ctor = type.getDeclaredConstructor(Table.class, Expression.class, Long.class, boolean.class);
      ctor.setAccessible(true);
      Long snapshotId = table.currentSnapshot() == null ? null : table.currentSnapshot().snapshotId();
      return (BinPackRewriteFilePlanner) ctor.newInstance(table, filter, snapshotId, true);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  static PlanScenario plan(String name, boolean partitioned, Map<String, String> options, Step... steps) {
    return new PlanScenario(name, 2, 3, partitioned, List.of(steps), options, null);
  }

  static PlanScenario plan(String name, boolean partitioned, Map<String, String> options, int filterP, Step... steps) {
    return new PlanScenario(name, 2, 3, partitioned, List.of(steps), options, filterP);
  }

  static String runPlan(int version, PlanScenario s) {
    Table table = createTable(version, s.partitioned());
    for (Step step : s.steps()) apply(table, version, step);
    table.refresh();

    var sb = new StringBuilder("{");
    sb.append("\"formatVersion\": ").append(version);
    sb.append(", \"scenario\": ").append(q(s.name()));
    sb.append(", \"partitioned\": ").append(s.partitioned());
    sb.append(", \"steps\": ").append(steps(s.steps()));
    sb.append(", \"options\": ").append(options(s.options()));
    sb.append(", \"filterP\": ").append(s.filterP());
    try {
      Expression filter = s.filterP() == null ? Expressions.alwaysTrue() : Expressions.equal("p", s.filterP());
      var options = new LinkedHashMap<>(s.options());
      String strategy = options.remove("strategy");
      boolean sort = "sort".equals(strategy) || "zorder".equals(strategy);
      var planner = sort ? shufflingPlanner(table, filter) : new BinPackRewriteFilePlanner(table, filter);
      planner.init(options);
      var plan = planner.plan();
      List<String> groups = new ArrayList<>();
      boolean lengthsAreSizes = true;
      try (CloseableIterable<RewriteFileGroup> it = plan.groups()) {
        for (RewriteFileGroup g : it) {
          List<String> files = new ArrayList<>();
          for (FileScanTask t : g.fileScanTasks()) {
            files.add(q(name(t.file().location())));
            lengthsAreSizes &= t.length() == t.file().fileSizeInBytes();
          }
          groups.add("{\"globalIndex\": " + g.info().globalIndex()
              + ", \"partitionIndex\": " + g.info().partitionIndex()
              + ", \"partition\": " + q(partition(g.info().partition()))
              + ", \"files\": [" + String.join(", ", files) + "]"
              + ", \"inputSize\": " + g.inputFilesSizeInBytes()
              + ", \"expectedOutputFiles\": " + g.expectedOutputFiles()
              + ", \"maxOutputFileSize\": " + g.maxOutputFileSize()
              + ", \"inputSplitSize\": " + g.inputSplitSize()
              + ", \"outputSpecId\": " + g.outputSpecId()
              + ", \"danglingDVs\": " + g.danglingDVs().size() + "}");
        }
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      sb.append(", \"error\": null");
      sb.append(", \"totalGroupCount\": ").append(plan.totalGroupCount());
      sb.append(", \"lengthsAreSizes\": ").append(lengthsAreSizes);
      sb.append(", \"groups\": [").append(String.join(", ", groups)).append("]");
    } catch (RuntimeException e) {
      sb.append(", \"error\": ").append(q(e.getMessage()));
    }
    return sb.append("}").toString();
  }

  static String partition(StructLike partition) {
    List<String> values = new ArrayList<>();
    for (int i = 0; i < partition.size(); i++) values.add(String.valueOf(partition.get(i, Object.class)));
    return "(" + String.join(",", values) + ")";
  }

  // ── commit scenarios ──

  /**
   * A compaction of every data file the table holds into one file "c1" holding their live rows, planned with
   * rewrite-all, then the rival steps, then the commit.
   */
  record CommitScenario(String name, int minVersion, int maxVersion, List<Step> setup, List<Step> rival,
      boolean useStartingSequenceNumber, long extraRows) { }

  static List<CommitScenario> commitScenarios() {
    var base = List.of(append("f1:1:100:10", "f2:1:100:10"), append("g1:2:100:10"));
    var all = new ArrayList<CommitScenario>();
    all.add(commit("no-rival", base, List.of()));
    all.add(commit("rival-appends", base, List.of(append("h1:1:100:10"))));
    all.add(commit("rival-deletes-a-rewritten-file-rows", 3, 3, base, List.of(deletes("dv>f1:2"))));
    all.add(commit("rival-deletes-a-rewritten-file-rows", 2, 2, base, List.of(deletes("pos>f1:2"))));
    all.add(commit("rival-partition-position-delete", 2, 2, base, List.of(deletes("ppos@1:2"))));
    all.add(commit("rival-position-delete-elsewhere", 2, 2, base, List.of(append("h2:3:100:10"), deletes("pos>h2:2"))));
    all.add(commit("rival-dv-elsewhere", 3, 3, base, List.of(append("h2:3:100:10"), deletes("dv>h2:2"))));
    all.add(commit("rival-equality-delete", 2, 3, base, List.of(deletes("eq@1:1")), true, 0));
    all.add(commit("rival-equality-delete-new-sequence-number", 2, 3, base, List.of(deletes("eq@1:1")), false, 0));
    all.add(commit("rival-removes-a-rewritten-file", 2, 3, base, List.of(new Step("deleteData", List.of("f1")))));
    all.add(commit("existing-dv-is-removed", 3, 3,
        List.of(append("f1:1:100:10", "f2:1:100:10"), deletes("dv>f1:3")), List.of()));
    all.add(commit("existing-position-delete-stays", 2, 2,
        List.of(append("f1:1:100:10", "f2:1:100:10"), deletes("pos>f1:3", "ppos@1:1")), List.of()));
    all.add(commit("existing-equality-delete-stays", 2, 3,
        List.of(append("f1:1:100:10", "f2:1:100:10"), deletes("eq@1:2")), List.of()));
    all.add(commit("more-rows-than-replaced", 2, 3, base, List.of(), true, 1));
    return all;
  }

  static CommitScenario commit(String name, List<Step> setup, List<Step> rival) {
    return new CommitScenario(name, 2, 3, setup, rival, true, 0);
  }

  static CommitScenario commit(String name, int min, int max, List<Step> setup, List<Step> rival) {
    return new CommitScenario(name, min, max, setup, rival, true, 0);
  }

  static CommitScenario commit(String name, int min, int max, List<Step> setup, List<Step> rival, boolean useStart, long extra) {
    return new CommitScenario(name, min, max, setup, rival, useStart, extra);
  }

  static String runCommit(int version, CommitScenario s) {
    Table table = createTable(version, true);
    for (Step step : s.setup()) apply(table, version, step);
    table.refresh();
    long start = table.currentSnapshot().snapshotId();

    var planner = new BinPackRewriteFilePlanner(table);
    planner.init(Map.of("rewrite-all", "true"));
    List<RewriteFileGroup> groups = new ArrayList<>();
    try (CloseableIterable<RewriteFileGroup> it = planner.plan().groups()) {
      for (RewriteFileGroup g : it) groups.add(g);
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    // One output file per group, "c<global index>", holding its live rows (and extraRows more).
    for (RewriteFileGroup g : groups) {
      long rows = 0;
      for (FileScanTask t : g.fileScanTasks()) {
        long deleted = 0;
        for (DeleteFile d : t.deletes()) if (d.referencedDataFile() != null) deleted += d.recordCount();
        rows += t.file().recordCount() - deleted;
      }
      String p = partition(g.info().partition());
      int pv = Integer.parseInt(p.substring(1, p.length() - 1));
      g.setOutputFiles(Set.of(data(table, "c" + g.info().globalIndex() + ":" + pv + ":100:" + (rows + s.extraRows()))));
    }

    for (Step step : s.rival()) apply(table, version, step);
    table.refresh();

    var sb = new StringBuilder("{");
    sb.append("\"formatVersion\": ").append(version);
    sb.append(", \"scenario\": ").append(q(s.name()));
    sb.append(", \"setup\": ").append(steps(s.setup()));
    sb.append(", \"rival\": ").append(steps(s.rival()));
    sb.append(", \"useStartingSequenceNumber\": ").append(s.useStartingSequenceNumber());
    sb.append(", \"extraRows\": ").append(s.extraRows());
    List<String> planned = new ArrayList<>();
    for (RewriteFileGroup g : groups) {
      List<String> files = new ArrayList<>();
      for (FileScanTask t : g.fileScanTasks()) files.add(q(name(t.file().location())));
      List<String> added = new ArrayList<>();
      for (DataFile f : g.addedFiles()) added.add(q(name(f.location()) + ":" + f.recordCount()));
      planned.add("{\"partition\": " + q(partition(g.info().partition())) + ", \"files\": [" + String.join(", ", files)
          + "], \"added\": [" + String.join(", ", added) + "], \"danglingDVs\": " + g.danglingDVs().size() + "}");
    }
    sb.append(", \"groups\": [").append(String.join(", ", planned)).append("]");

    String error = null;
    try {
      new RewriteDataFilesCommitManager(table, start, s.useStartingSequenceNumber(), Map.of(), "main")
          .commitFileGroups(Set.copyOf(groups));
    } catch (RuntimeException e) {
      error = e.getMessage();
    }
    table.refresh();
    sb.append(", \"error\": ").append(q(error));
    if (error == null) {
      Snapshot snap = table.currentSnapshot();
      sb.append(", \"operation\": ").append(q(snap.operation()));
      var summary = new TreeMap<>(snap.summary());
      summary.remove("iceberg-version");
      List<String> kv = new ArrayList<>();
      for (var e : summary.entrySet()) kv.add(q(e.getKey()) + ": " + q(e.getValue()));
      sb.append(", \"summary\": {").append(String.join(", ", kv)).append("}");
      sb.append(", \"sequenceNumber\": ").append(snap.sequenceNumber());
      sb.append(", \"firstRowId\": ").append(snap.firstRowId());
      sb.append(", \"addedRows\": ").append(snap.addedRows());
      sb.append(", \"nextRowId\": ").append(version >= 3 ? Long.toString(((org.apache.iceberg.HasTableOperations) table).operations().current().nextRowId()) : "null");
      sb.append(", \"live\": ").append(live(table));
    }
    return sb.append("}").toString();
  }

  /** The live data and delete files, as "name@dataSequenceNumber" (and "#firstRowId" for a data file in v3), sorted. */
  static String live(Table table) {
    List<String> files = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      var deletes = new java.util.TreeSet<String>();
      for (FileScanTask t : tasks) {
        files.add(q("data " + name(t.file().location()) + "@" + t.file().dataSequenceNumber()
            + (t.file().firstRowId() != null ? "#" + t.file().firstRowId() : "")));
        for (DeleteFile d : t.deletes()) deletes.add(q("delete " + name(d.location()) + "@" + d.dataSequenceNumber()));
      }
      files.addAll(deletes);
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    // Delete files no live data file reads are live too: list every delete manifest's live entries.
    var all = new java.util.TreeSet<String>();
    for (var m : table.currentSnapshot().deleteManifests(table.io())) {
      try (var reader = org.apache.iceberg.ManifestFiles.readDeleteManifest(m, table.io(), table.specs())) {
        for (DeleteFile d : reader) all.add(q("delete " + name(d.location()) + "@" + d.dataSequenceNumber()));
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
    }
    for (String d : all) if (!files.contains(d)) files.add(d);
    Collections.sort(files);
    return "[" + String.join(", ", files) + "]";
  }

  // ── dangling scenarios ──

  record DanglingScenario(String name, int minVersion, int maxVersion, boolean partitioned, List<Step> setup,
      List<Step> rival, String branch, Map<String, String> properties) { }

  static DanglingScenario dangling(String name, int min, int max, Step... setup) {
    return new DanglingScenario(name, min, max, true, List.of(setup), List.of(), null, Map.of());
  }

  static List<DanglingScenario> danglingScenarios() {
    var all = new ArrayList<DanglingScenario>();
    all.add(dangling("empty-table", 2, 3));
    all.add(dangling("no-deletes", 2, 3, append("f1:1:100:10")));
    all.add(dangling("nothing-dangles", 2, 3, append("f1:1:100:10", "f2:1:100:10"), deletes("eq@1:1")));
    all.add(dangling("file-position-delete-of-removed-file", 2, 2,
        append("f1:1:100:10", "f2:1:100:10"), deletes("pos>f1:2"), deleteData("f1")));
    all.add(dangling("dv-of-removed-file", 3, 3,
        append("f1:1:100:10", "f2:1:100:10"), deletes("dv>f1:2"), deleteData("f1")));
    all.add(dangling("partition-position-delete-of-empty-partition", 2, 2,
        append("f1:1:100:10", "g1:2:100:10"), deletes("ppos@1:1", "ppos@2:1"), deleteData("f1")));
    all.add(dangling("partition-position-delete-older-than-data", 2, 2,
        append("f1:1:100:10", "g1:2:100:10"), deletes("ppos@1:1"), replace("f1>c1:1:100:9")));
    all.add(dangling("file-position-delete-of-replaced-file", 2, 2,
        append("f1:1:100:10", "g1:2:100:10"), deletes("pos>f1:1"), replace("f1>c1:1:100:9")));
    all.add(dangling("equality-delete-older-than-data", 2, 3,
        append("f1:1:100:10", "g1:2:100:10"), deletes("eq@1:1", "eq@2:1"), replace("f1>c1:1:100:9")));
    all.add(dangling("equality-delete-outside-bounds", 2, 3,
        append("f1:1:100:10:0-9", "f2:1:100:10:20-29"), deletes("eq@1:1:15-15", "eq@1:1:5-5", "eq@1:2:30-40")));
    all.add(dangling("equality-delete-without-data-bounds", 2, 3,
        append("f1:1:100:10", "f2:1:100:10:0-9"), deletes("eq@1:1:50-50")));
    all.add(new DanglingScenario("global-equality-delete-outside-bounds", 2, 3, false,
        List.of(append("f1:0:100:10:0-9"), deletes("eq@*:1:50-50", "eq@*:1:3-3")), List.of(), null, Map.of()));
    all.add(dangling("equality-delete-of-another-spec", 2, 3,
        append("f1:1:100:10"), evolveSpec(), deletes("eq@1:1")));
    all.add(dangling("equality-delete-of-another-spec-with-data", 2, 3,
        append("f1:1:100:10"), evolveSpec(), append("h1:1:100:10"), deletes("eq@1:1")));
    all.add(dangling("position-deletes-hidden-by-a-dv", 2, 2,
        append("f1:1:100:10", "f2:1:100:10"), deletes("pos>f1:1", "ppos@1:1"), upgrade(), deletes("dv>f1:2")));
    all.add(new DanglingScenario("rival-commit", 2, 3, true,
        List.of(append("f1:1:100:10", "g1:2:100:10"), deletes("eq@1:1"), replace("f1>c1:1:100:9")),
        List.of(append("h1:3:100:10")), null, Map.of()));
    all.add(new DanglingScenario("missing-branch", 2, 2, true,
        List.of(append("f1:1:100:10")), List.of(), "nope", Map.of()));
    all.add(new DanglingScenario("snapshot-property", 2, 2, true,
        List.of(append("f1:1:100:10", "g1:2:100:10"), deletes("eq@1:1"), replace("f1>c1:1:100:9")),
        List.of(), null, Map.of("k", "v")));
    return all;
  }

  @SuppressWarnings("unchecked")
  static String runDangling(int version, DanglingScenario s) {
    Table table = createTable(version, s.partitioned());
    for (Step step : s.setup()) apply(table, version, step);
    table.refresh();
    Long before = table.currentSnapshot() == null ? null : table.currentSnapshot().snapshotId();

    // The action's own scan (its private findDanglingDeletes, on a second instance), then the rival steps, which land
    // between its scan and its commit.
    var finder = new org.apache.iceberg.actions.RemoveDanglingDeleteFilesAction(table);
    var action = new org.apache.iceberg.actions.RemoveDanglingDeleteFilesAction(table, (snapshotId, manifests) -> {
      try {
        var find = org.apache.iceberg.actions.RemoveDanglingDeleteFilesAction.class
            .getDeclaredMethod("findDanglingDeletes", long.class, List.class);
        find.setAccessible(true);
        var found = (java.util.Collection<DeleteFile>) find.invoke(finder, snapshotId, manifests);
        for (Step r : s.rival()) apply(table, version, r);
        return found;
      } catch (ReflectiveOperationException e) {
        throw new RuntimeException(e);
      }
    });
    if (s.branch() != null) action.toBranch(s.branch());
    for (var e : s.properties().entrySet()) action.set(e.getKey(), e.getValue());

    var sb = new StringBuilder("{");
    sb.append("\"formatVersion\": ").append(version);
    sb.append(", \"scenario\": ").append(q(s.name()));
    sb.append(", \"partitioned\": ").append(s.partitioned());
    sb.append(", \"setup\": ").append(steps(s.setup()));
    sb.append(", \"rival\": ").append(steps(s.rival()));
    sb.append(", \"branch\": ").append(q(s.branch()));
    sb.append(", \"properties\": ").append(options(s.properties()));
    String error = null;
    List<String> removed = new ArrayList<>();
    try {
      for (DeleteFile d : action.execute().removedDeleteFiles()) removed.add(q(name(d.location())));
    } catch (RuntimeException e) {
      error = e.getMessage();
    }
    Collections.sort(removed);
    table.refresh();
    sb.append(", \"error\": ").append(q(error));
    sb.append(", \"removed\": [").append(String.join(", ", removed)).append("]");
    Long after = table.currentSnapshot() == null ? null : table.currentSnapshot().snapshotId();
    boolean committed = error == null && !java.util.Objects.equals(before, after);
    sb.append(", \"committed\": ").append(committed);
    if (committed) {
      Snapshot snap = table.currentSnapshot();
      sb.append(", \"operation\": ").append(q(snap.operation()));
      var summary = new TreeMap<>(snap.summary());
      summary.remove("iceberg-version");
      List<String> kv = new ArrayList<>();
      for (var e : summary.entrySet()) kv.add(q(e.getKey()) + ": " + q(e.getValue()));
      sb.append(", \"summary\": {").append(String.join(", ", kv)).append("}");
      sb.append(", \"sequenceNumber\": ").append(snap.sequenceNumber());
    }
    if (error == null && after != null) sb.append(", \"live\": ").append(live(table));
    return sb.append("}").toString();
  }

  // ── Main ──

  public static void main(String[] args) {
    catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    catalog.createNamespace(Namespace.of("db"));

    List<String> vectors = new ArrayList<>();
    for (int version = 2; version <= 3; version++) {
      if (args[0].equals("sortorder")) {
        if (version == 2) vectors.addAll(SortOrderVectors.run());
      } else if (args[0].equals("dangling")) {
        for (DanglingScenario s : danglingScenarios())
          if (version >= s.minVersion() && version <= s.maxVersion()) vectors.add(runDangling(version, s));
      } else if (args[0].equals("plan")) {
        for (PlanScenario s : planScenarios())
          if (version >= s.minVersion() && version <= s.maxVersion()) vectors.add(runPlan(version, s));
      } else {
        for (CommitScenario s : commitScenarios())
          if (version >= s.minVersion() && version <= s.maxVersion()) vectors.add(runCommit(version, s));
      }
    }
    System.out.println("[\n  " + String.join(",\n  ", vectors) + "\n]");
  }

  static Table createTable(int version, boolean partitioned) {
    deleteCount = 0;
    var spec = partitioned ? PartitionSpec.builderFor(SCHEMA).identity("p").build() : PartitionSpec.unpartitioned();
    return catalog.createTable(TableIdentifier.of("db", "t" + (tableCount++)), SCHEMA, spec,
        Map.of("format-version", Integer.toString(version)));
  }

  static void apply(Table table, int version, Step step) {
    switch (step.op()) {
      case "append" -> {
        var append = table.newFastAppend();
        for (String f : step.items()) append.appendFile(data(table, f));
        append.commit();
      }
      case "deletes" -> {
        var delta = table.newRowDelta();
        for (String d : step.items()) delta.addDeletes(delete(table, version, d));
        delta.commit();
      }
      case "deleteData" -> {
        var delete = table.newDelete();
        for (String f : step.items()) delete.deleteFile(DATA + f + ".parquet");
        delete.commit();
      }
      case "evolveSpec" -> table.updateSpec().addField("id").commit();
      case "upgrade" -> table.updateProperties().set("format-version", "3").commit();
      case "replace" -> {
        String change = step.items().get(0);
        var rewrite = table.newRewrite().validateFromSnapshot(table.currentSnapshot().snapshotId());
        for (String f : change.substring(0, change.indexOf('>')).split(",")) rewrite.deleteFile(liveData(table, f));
        rewrite.addFile(data(table, change.substring(change.indexOf('>') + 1)));
        rewrite.commit();
      }
      case "property" -> {
        String kv = step.items().get(0);
        table.updateProperties().set(kv.substring(0, kv.indexOf('=')), kv.substring(kv.indexOf('=') + 1)).commit();
      }
      default -> throw new IllegalArgumentException(step.op());
    }
    table.refresh();
  }

  /** "name:p:size:rows[:lo-hi]" under the table's current spec (an id field, if any, is 0). */
  static DataFile data(Table table, String spec) {
    String[] parts = spec.split(":");
    var builder = DataFiles.builder(table.spec())
        .withPath(DATA + parts[0] + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(Long.parseLong(parts[2]))
        .withRecordCount(Long.parseLong(parts[3]));
    String path = partitionPath(table, parts[1]);
    if (!path.isEmpty()) builder.withPartitionPath(path);
    if (parts.length > 4) builder.withMetrics(idMetrics(Long.parseLong(parts[3]), parts[4]));
    return builder.build();
  }

  /** The current spec's partition path for p (an id field, if any, is 0); empty when unpartitioned. */
  static String partitionPath(Table table, String p) {
    List<String> path = new ArrayList<>();
    for (var field : table.spec().fields()) path.add(field.name() + "=" + (field.name().equals("p") ? p : "0"));
    return String.join("/", path);
  }

  /** Metrics of id running from lo to hi ("lo-hi") over rows values, none null. */
  static org.apache.iceberg.Metrics idMetrics(long rows, String range) {
    int lo = Integer.parseInt(range.substring(0, range.indexOf('-')));
    int hi = Integer.parseInt(range.substring(range.indexOf('-') + 1));
    var type = Types.IntegerType.get();
    return new org.apache.iceberg.Metrics(rows, null, Map.of(1, rows), Map.of(1, 0L), null,
        Map.of(1, org.apache.iceberg.types.Conversions.toByteBuffer(type, lo)),
        Map.of(1, org.apache.iceberg.types.Conversions.toByteBuffer(type, hi)));
  }

  /** The live data file named name (without ".parquet"). */
  static DataFile liveData(Table table, String name) {
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask t : tasks) if (name(t.file().location()).equals(name + ".parquet")) return t.file();
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    throw new IllegalArgumentException("no data file " + name);
  }

  static int deleteCount;

  static DeleteFile delete(Table table, int version, String spec) {
    String kind;
    String target;
    if (spec.contains(">")) {
      kind = spec.substring(0, spec.indexOf('>'));
      target = spec.substring(spec.indexOf('>') + 1, spec.indexOf(':'));
    } else {
      kind = spec.substring(0, spec.indexOf('@'));
      target = spec.substring(spec.indexOf('@') + 1, spec.indexOf(':'));
    }
    String[] fields = spec.split(":");
    long rows = Long.parseLong(fields[1]);
    // Numbered from 0 in each table, so the replay names its files the same.
    String name = kind + "-" + (target.equals("*") ? "all" : target) + "-" + (deleteCount++);
    // A file-scoped delete takes its data file's partition; the data file is found by name in the current snapshot.
    String partitionPath;
    if (kind.equals("dv") || kind.equals("pos")) {
      DataFile of = null;
      try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
        for (FileScanTask t : tasks) if (name(t.file().location()).equals(target + ".parquet")) of = t.file();
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      if (of == null) throw new IllegalArgumentException("no data file " + target);
      partitionPath = table.specs().get(of.specId()).partitionToPath(of.partition());
      var builder = FileMetadata.deleteFileBuilder(table.specs().get(of.specId())).ofPositionDeletes()
          .withRecordCount(rows).withReferencedDataFile(of.location());
      if (!partitionPath.isEmpty()) builder.withPartitionPath(partitionPath);
      if (kind.equals("dv"))
        return builder.withPath(DATA + name + ".puffin").withFormat(FileFormat.PUFFIN).withFileSizeInBytes(500)
            .withContentOffset(4).withContentSizeInBytes(40).build();
      return builder.withPath(DATA + name + ".parquet").withFormat(FileFormat.PARQUET).withFileSizeInBytes(600).build();
    }
    var builder = FileMetadata.deleteFileBuilder(table.spec()).withRecordCount(rows)
        .withPath(DATA + name + ".parquet").withFormat(FileFormat.PARQUET).withFileSizeInBytes(700);
    if (!target.equals("*")) builder.withPartitionPath(partitionPath(table, target));
    if (fields.length > 2) builder.withMetrics(idMetrics(rows, fields[2]));
    if (kind.equals("ppos")) return builder.ofPositionDeletes().build();
    if (kind.equals("eq")) return builder.ofEqualityDeletes(1).build();
    throw new IllegalArgumentException(spec);
  }

  static String name(String location) {
    return location.substring(location.lastIndexOf('/') + 1);
  }

  static String steps(List<Step> steps) {
    List<String> parts = new ArrayList<>();
    for (Step s : steps) parts.add(s.json());
    return "[" + String.join(", ", parts) + "]";
  }

  static String options(Map<String, String> options) {
    List<String> parts = new ArrayList<>();
    for (var e : options.entrySet()) parts.add(q(e.getKey()) + ": " + q(e.getValue()));
    return "{" + String.join(", ", parts) + "}";
  }

  static String q(String s) {
    if (s == null) return "null";
    var sb = new StringBuilder("\"");
    for (char c : s.toCharArray()) {
      switch (c) {
        case '"' -> sb.append("\\\"");
        case '\\' -> sb.append("\\\\");
        case '\n' -> sb.append("\\n");
        default -> sb.append(c);
      }
    }
    return sb.append('"').toString();
  }

  // ── sort-order scenarios ──

  /** SortOrderUtil.buildSortOrder and findTableSortOrder over a schema of several types. */
  static final class SortOrderVectors {
    static final Schema S = new Schema(
        Types.NestedField.optional(1, "id", Types.LongType.get()),
        Types.NestedField.optional(2, "s", Types.StringType.get()),
        Types.NestedField.optional(3, "ts", Types.TimestampType.withoutZone()),
        Types.NestedField.optional(4, "d", Types.DateType.get()),
        Types.NestedField.optional(5, "c", Types.IntegerType.get()));

    interface SpecBuild { PartitionSpec.Builder apply(PartitionSpec.Builder b); }
    interface OrderBuild { org.apache.iceberg.SortOrder.Builder apply(org.apache.iceberg.SortOrder.Builder b); }

    static final org.apache.iceberg.NullOrder NF = org.apache.iceberg.NullOrder.NULLS_FIRST;
    static final org.apache.iceberg.NullOrder NL = org.apache.iceberg.NullOrder.NULLS_LAST;

    static List<String> run() {
      var out = new ArrayList<String>();
      build(out, "unpartitioned-unsorted", b -> b, o -> o);
      build(out, "unpartitioned-sorted", b -> b, o -> o.asc("id"));
      build(out, "identity-prefixed", b -> b.identity("c"), o -> o.asc("id"));
      build(out, "identity-unsorted", b -> b.identity("c"), o -> o);
      build(out, "identity-already-leading", b -> b.identity("c"), o -> o.desc("c", NL).asc("id"));
      build(out, "identity-second", b -> b.identity("c"), o -> o.asc("id").asc("c"));
      build(out, "hour-satisfies-day", b -> b.day("ts"), o -> o.asc(Expressions.hour("ts")));
      build(out, "day-does-not-satisfy-hour", b -> b.hour("ts"), o -> o.asc(Expressions.day("ts")));
      build(out, "identity-satisfies-day", b -> b.day("ts"), o -> o.asc("ts", NL));
      build(out, "identity-satisfies-month-of-date", b -> b.month("d"), o -> o.desc("d"));
      build(out, "month-satisfies-year", b -> b.year("ts"), o -> o.asc(Expressions.month("ts")));
      build(out, "year-does-not-satisfy-month", b -> b.month("ts"), o -> o.asc(Expressions.year("ts")));
      build(out, "identity-does-not-satisfy-bucket", b -> b.bucket("id", 16), o -> o.asc("id"));
      build(out, "bucket-exact", b -> b.bucket("id", 16), o -> o.desc(Expressions.bucket("id", 16)));
      build(out, "bucket-other-count", b -> b.bucket("id", 16), o -> o.asc(Expressions.bucket("id", 8)));
      build(out, "wider-truncate-satisfies", b -> b.truncate("s", 4), o -> o.asc(Expressions.truncate("s", 8)));
      build(out, "narrower-truncate-does-not", b -> b.truncate("s", 8), o -> o.asc(Expressions.truncate("s", 4)));
      build(out, "identity-satisfies-truncate", b -> b.truncate("s", 4), o -> o.asc("s"));
      build(out, "two-fields-first-exact", b -> b.identity("c").day("ts"), o -> o.asc("c").asc("id"));
      build(out, "two-fields-walk-stops", b -> b.identity("c").day("ts"), o -> o.asc("id").asc("c"));
      build(out, "two-fields-both-satisfied", b -> b.identity("c").day("ts"), o -> o.asc("c").desc(Expressions.hour("ts")));
      build(out, "two-fields-second-before-first", b -> b.identity("c").day("ts"), o -> o.asc("ts").asc("c"));
      build(out, "void-field", b -> b.alwaysNull("c"), o -> o.asc("id"));
      build(out, "void-and-identity", b -> b.alwaysNull("c").identity("d"), o -> o.asc("id"));

      find(out, "match-first", List.of(o -> o.asc("id"), o -> o.desc("s", NL).asc("id")), o -> o.asc("id"));
      find(out, "match-second", List.of(o -> o.asc("id"), o -> o.desc("s", NL).asc("id")), o -> o.desc("s", NL).asc("id"));
      find(out, "null-order-differs", List.of(o -> o.asc("id"), o -> o.desc("s", NL).asc("id")), o -> o.asc("id", NL));
      find(out, "prefix-only", List.of(o -> o.asc("id"), o -> o.desc("s", NL).asc("id")), o -> o.desc("s", NL));
      find(out, "transform-differs", List.of(o -> o.asc(Expressions.bucket("id", 16))), o -> o.asc(Expressions.bucket("id", 8)));
      find(out, "transform-matches", List.of(o -> o.asc(Expressions.bucket("id", 16))), o -> o.asc(Expressions.bucket("id", 16)));
      find(out, "unsorted-table", List.of(), o -> o.asc("id"));
      return out;
    }

    static void build(List<String> out, String name, SpecBuild spec, OrderBuild order) {
      var p = spec.apply(PartitionSpec.builderFor(S)).build();
      var o = order.apply(org.apache.iceberg.SortOrder.builderFor(S)).build();
      var result = org.apache.iceberg.util.SortOrderUtil.buildSortOrder(S, p, o);
      var fields = new ArrayList<String>();
      for (var f : p.fields()) fields.add(q(f.transform() + "(" + f.sourceId() + ")"));
      out.add("{\"kind\": \"build\", \"scenario\": " + q(name)
          + ", \"spec\": [" + String.join(", ", fields) + "]"
          + ", \"order\": " + fields(o) + ", \"result\": " + fields(result) + "}");
    }

    static void find(List<String> out, String name, List<OrderBuild> orders, OrderBuild requested) {
      Table table = catalog.createTable(TableIdentifier.of("db", "o" + (tableCount++)), S, PartitionSpec.unpartitioned(),
          Map.of("format-version", "2"));
      for (var order : orders) {
        var replace = table.replaceSortOrder();
        var built = order.apply(org.apache.iceberg.SortOrder.builderFor(S)).build();
        for (var f : built.fields()) {
          var term = Expressions.transform(S.findColumnName(f.sourceId()), f.transform());
          if (f.direction() == org.apache.iceberg.SortDirection.ASC) replace.asc(term, f.nullOrder());
          else replace.desc(term, f.nullOrder());
        }
        replace.commit();
      }
      table.refresh();
      var r = requested.apply(org.apache.iceberg.SortOrder.builderFor(S)).build();
      var found = org.apache.iceberg.util.SortOrderUtil.findTableSortOrder(table, r);
      var tableOrders = new ArrayList<String>();
      for (var o : table.sortOrders().values())
        tableOrders.add("{\"id\": " + o.orderId() + ", \"fields\": " + fields(o) + "}");
      out.add("{\"kind\": \"find\", \"scenario\": " + q(name)
          + ", \"tableOrders\": [" + String.join(", ", tableOrders) + "]"
          + ", \"requested\": " + fields(r) + ", \"orderId\": " + found.orderId() + "}");
    }

    /** Each field as "transform(source) DIRECTION NULL_ORDER". */
    static String fields(org.apache.iceberg.SortOrder order) {
      var parts = new ArrayList<String>();
      for (var f : order.fields())
        parts.add(q(f.transform() + "(" + f.sourceId() + ") " + f.direction() + " " + f.nullOrder()));
      return "[" + String.join(", ", parts) + "]";
    }
  }
}
