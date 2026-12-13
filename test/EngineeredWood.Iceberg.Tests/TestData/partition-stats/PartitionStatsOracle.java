// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates the vectors EngineeredWood's partition statistics (#1170) are checked against, from Iceberg Java 1.12's
// core classes behind Spark's compute_partition_stats procedure: PartitionStatsHandler computes and writes a
// snapshot's file, UpdatePartitionStatistics registers it (as ComputePartitionStatsSparkAction does), and
// PartitionStatisticsScan reads it back. No Spark.
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with (Parquet needs Hadoop's client jars):
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar;hadoop-client-api-3.4.2.jar;hadoop-client-runtime-3.4.2.jar" PartitionStatsOracle.java > partition-stats-vectors.json
//
// (All from the same Ivy cache; use ':' in place of ';' outside Windows.)
//
// Every table is (id int, p int), partitioned by identity(p) unless a scenario says otherwise. Files are synthetic: no
// bytes exist, only manifest entries, which is all the statistics read. A file is written "name:p:size:rows" (a data
// file of that many bytes and rows in partition p). Deletes are written:
//   dv>f:rows        a deletion vector of data file f (v3), in a Puffin file of its own
//   pos>f:rows       a position-delete file naming only data file f (v2)
//   ppos@p:rows      a position-delete file of partition p naming no single file (v2)
//   eq@p:rows        an equality delete on id, in partition p
// A partitioned file is under the current spec, its id field (after evolveSpec) 0, or the fifth part of
// "name:p:size:rows:id" when there is one ("null" for a null id).
//
// Snapshots are labelled s0, s1, ... in the order the steps create them. Steps:
//   append, deletes, deleteData, replace ("f1,f2>name:p:size:rows"), evolveSpec, upgrade, property ("k=v") as in
//   TestData/rewrite-data-files; and
//   stats            compute, write and register the current snapshot's statistics ("stats" with item "sN": that
//                    snapshot's); its result is one entry of "results"
//   unregister       remove every registered partition-statistics file, so the next stats computes in full
//   corrupt          overwrite every registered partition-statistics file with bytes that are no Parquet file
//   expire           expire snapshot item "sN", keeping its files
//   rollback         roll main back to snapshot item "sN"
//   replaceDv        "f:rows": replace data file f's deletion vector with a new one of that many rows (v3)
//
// A result is the computation ("none", "existing", "incremental" or "full"; "full" when the base file cannot be
// read), the written file's format, and its rows as PartitionStatisticsScan reads them back, in order; or Java's
// refusal. A row is "spec|partition|dataRecords|dataFiles|dataBytes|posRecords|posFiles|eqRecords|eqFiles|total|
// updated|at|dv": updated is the label of last_updated_snapshot_id, at is "ok" when last_updated_at is that snapshot's
// timestamp, dv is "-" below format version 3.

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatistics;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.PartitionStatsHandler;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

public class PartitionStatsOracle {
  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.required(2, "p", Types.IntegerType.get()));
  static final String DATA = "file:/data/";

  static InMemoryCatalog catalog;
  static int tableCount;
  static int deleteCount;
  static List<Long> labels = new ArrayList<>();
  static Map<Long, Long> timestamps = new HashMap<>();

  record Step(String op, List<String> items) {}

  record Scenario(String name, int version, boolean partitioned, Map<String, String> properties, List<Step> steps) {}

  static Step step(String op, String... items) { return new Step(op, List.of(items)); }

  static Step append(String... files) { return step("append", files); }

  static Step deletes(String... deletes) { return step("deletes", deletes); }

  static Step deleteData(String... files) { return step("deleteData", files); }

  static Step stats(String... at) { return step("stats", at); }

  static Scenario both(List<Scenario> out, String name, Step... steps) {
    for (int v : new int[] {2, 3}) out.add(new Scenario(name, v, true, Map.of(), List.of(steps)));
    return null;
  }

  static void v(List<Scenario> out, int version, String name, Step... steps) {
    out.add(new Scenario(name, version, true, Map.of(), List.of(steps)));
  }

  static List<Scenario> scenarios() {
    List<Scenario> out = new ArrayList<>();
    both(out, "appends", append("a:1:100:10", "b:2:200:20"), append("c:1:50:5"), stats());
    both(out, "equality and partition-scoped deletes",
        append("a:1:100:10", "b:2:200:20"), deletes("eq@1:3", "eq@2:4"), stats());
    v(out, 2, "position deletes", append("a:1:100:10", "b:2:200:20"), deletes("pos>a:2", "ppos@2:1"), stats());
    v(out, 3, "deletion vectors", append("a:1:100:10", "b:2:200:20"), deletes("dv>a:2", "dv>b:3", "eq@1:1"), stats());
    both(out, "a deleted file leaves a zero row", append("a:1:100:10", "b:2:200:20"), deleteData("b"), stats());
    both(out, "incremental after appends", append("a:1:100:10"), stats(), append("b:2:200:20"), append("c:1:50:5"), stats());
    both(out, "incremental after a delete", append("a:1:100:10", "b:2:200:20"), stats(), deleteData("b"), stats(),
        append("c:2:50:5"), stats());
    both(out, "incremental keeps a zero row a full compute drops",
        append("a:1:100:10", "b:2:200:20"), stats(), deleteData("b"), stats(), deleteData("a"), append("c:1:50:5"),
        stats(), step("unregister"), stats());
    both(out, "incremental after a compaction",
        append("a:1:100:10"), append("b:1:100:10"), stats(), step("replace", "a,b>c:1:180:20"), stats());
    v(out, 3, "incremental after deletion vectors",
        append("a:1:100:10", "b:2:200:20"), stats(), deletes("dv>a:2"), stats(), step("replaceDv", "a:5"), stats());
    v(out, 2, "incremental after position deletes",
        append("a:1:100:10", "b:2:200:20"), stats(), deletes("pos>a:2", "eq@2:1"), stats());
    both(out, "the same snapshot returns its file", append("a:1:100:10"), stats(), stats());
    both(out, "an older snapshot's statistics", append("a:1:100:10"), append("b:2:200:20"), stats("s0"), stats());
    both(out, "a rolled-back snapshot's file is not a base",
        append("a:1:100:10"), stats(), append("b:2:200:20"), stats(), step("rollback", "s0"), append("c:3:30:3"), stats());
    both(out, "an expired snapshot dates nothing",
        append("a:1:100:10"), append("b:1:100:10"), step("expire", "s0"), stats());
    both(out, "an expired base snapshot's file", append("a:1:100:10"), stats(), append("b:2:200:20"),
        step("expire", "s0"), stats());
    both(out, "a corrupt base file means a full compute",
        append("a:1:100:10", "b:2:200:20"), stats(), step("corrupt"), deleteData("b"), stats());
    both(out, "partition evolution", append("a:1:100:10"), step("evolveSpec"), append("b:2:200:20", "c:1:300:30"), stats());
    both(out, "incremental across partition evolution",
        append("a:1:100:10"), stats(), step("evolveSpec"), append("b:1:200:20"), stats());
    // Equal tuples under two specs: Java sorts stably from its PartitionMap, whose HashMap keeps spec ids ascending.
    both(out, "equal partitions under two specs",
        append("a:1:100:10"), step("evolveSpec"), append("b:1:200:20:null", "c:2:5:1:null", "d:1:300:30"), stats());
    both(out, "incremental with equal partitions under two specs",
        append("a:1:100:10"), stats(), step("evolveSpec"), append("b:1:200:20:null", "d:1:300:30"), stats());
    v(out, 2, "incremental across an upgrade to v3",
        append("a:1:100:10", "b:2:200:20"), stats(), step("upgrade"), deletes("dv>a:2"), stats());
    both(out, "an empty table", stats());
    both(out, "an unknown snapshot", append("a:1:100:10"), stats("s9"));
    for (int version : new int[] {2, 3}) {
      out.add(new Scenario("unpartitioned", version, false, Map.of(), List.of(append("a:*:100:10"), stats())));
      out.add(new Scenario("avro", version, true, Map.of("write.format.default", "avro"),
          List.of(append("a:1:100:10", "b:2:200:20"), stats(), deleteData("b"), stats())));
      out.add(new Scenario("orc", version, true, Map.of("write.format.default", "orc"),
          List.of(append("a:1:100:10"), stats())));
      out.add(new Scenario("puffin", version, true, Map.of("write.format.default", "Puffin"),
          List.of(append("a:1:100:10"), stats())));
    }
    out.add(new Scenario("v1", 1, true, Map.of(), List.of(append("a:1:100:10"), stats(), append("b:2:200:20"), stats())));
    return out;
  }

  public static void main(String[] args) throws Exception {
    catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    catalog.createNamespace(Namespace.of("db"));

    List<String> vectors = new ArrayList<>();
    for (Scenario s : scenarios()) vectors.add(run(s));
    System.out.println("[\n" + String.join(",\n", vectors) + "\n]");
  }

  static String run(Scenario s) throws Exception {
    labels.clear();
    timestamps.clear();
    deleteCount = 0;
    var spec = s.partitioned() ? PartitionSpec.builderFor(SCHEMA).identity("p").build() : PartitionSpec.unpartitioned();
    var properties = new HashMap<>(s.properties());
    properties.put("format-version", Integer.toString(s.version()));
    Table table = catalog.createTable(TableIdentifier.of("db", "t" + (tableCount++)), SCHEMA, spec, properties);

    List<String> results = new ArrayList<>();
    for (Step step : s.steps()) {
      if (step.op().equals("stats")) results.add(stats(table, step.items().isEmpty() ? null : step.items().get(0)));
      else apply(table, s.version(), step);
      table.refresh();
      if (table.currentSnapshot() != null && !labels.contains(table.currentSnapshot().snapshotId())) {
        labels.add(table.currentSnapshot().snapshotId());
        timestamps.put(table.currentSnapshot().snapshotId(), table.currentSnapshot().timestampMillis());
      }
    }

    StringBuilder sb = new StringBuilder();
    sb.append("  {\"scenario\": ").append(q(s.name())).append(", \"formatVersion\": ").append(s.version())
        .append(", \"partitioned\": ").append(s.partitioned()).append(", \"properties\": {");
    List<String> props = new ArrayList<>();
    for (var e : new java.util.TreeMap<>(s.properties()).entrySet()) props.add(q(e.getKey()) + ": " + q(e.getValue()));
    sb.append(String.join(", ", props)).append("},\n   \"steps\": [");
    List<String> steps = new ArrayList<>();
    for (Step step : s.steps()) {
      List<String> items = new ArrayList<>();
      for (String i : step.items()) items.add(q(i));
      steps.add("{\"op\": " + q(step.op()) + ", \"items\": [" + String.join(", ", items) + "]}");
    }
    sb.append(String.join(", ", steps)).append("],\n   \"results\": [\n").append(String.join(",\n", results)).append("]}");
    return sb.toString();
  }

  static String stats(Table table, String at) {
    String mode;
    PartitionStatisticsFile file;
    try {
      if (at == null && table.currentSnapshot() == null) {
        // As ComputePartitionStatsSparkAction: no snapshot, nothing computed.
        return "    {\"computation\": \"none\", \"error\": null, \"format\": null, \"rows\": []}";
      }
      long id = at == null ? table.currentSnapshot().snapshotId() : snapshotOf(at);
      mode = mode(table, id);
      file = PartitionStatsHandler.computeAndWriteStatsFile(table, id);
    } catch (Exception e) {
      return "    {\"computation\": null, \"error\": " + q(e.getMessage()) + ", \"format\": null, \"rows\": []}";
    }
    if (file == null) return "    {\"computation\": " + q(mode) + ", \"error\": null, \"format\": null, \"rows\": []}";

    table.updatePartitionStatistics().setPartitionStatistics(file).commit();
    table.refresh();
    List<String> rows = new ArrayList<>();
    try (CloseableIterable<PartitionStatistics> scan = table.newPartitionStatisticsScan().useSnapshot(file.snapshotId()).scan()) {
      for (PartitionStatistics r : scan) rows.add(q(row(table, r)));
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    String path = file.path();
    return "    {\"computation\": " + q(mode) + ", \"error\": null, \"format\": " + q(path.substring(path.lastIndexOf('.') + 1))
        + ", \"rows\": [" + String.join(", ", rows) + "]}";
  }

  /** How computeAndWriteStatsFile computes: from the file of the nearest ancestor with one, unless it cannot be read. */
  static String mode(Table table, long id) throws Exception {
    var latest = PartitionStatsHandler.class.getDeclaredMethod("latestStatsFile", Table.class, long.class);
    latest.setAccessible(true);
    var base = (PartitionStatisticsFile) latest.invoke(null, table, id);
    if (base == null) return "full";
    if (base.snapshotId() == id) return "existing";
    try (CloseableIterable<PartitionStatistics> scan = table.newPartitionStatisticsScan().useSnapshot(base.snapshotId()).scan()) {
      for (PartitionStatistics ignored : scan) { }
      return "incremental";
    } catch (Exception e) {
      return "full";
    }
  }

  static String row(Table table, PartitionStatistics r) {
    Long updated = r.lastUpdatedSnapshotId();
    String at = r.lastUpdatedAt() == null ? "null"
        : updated != null && r.lastUpdatedAt().equals(timestamps.get(updated)) ? "ok" : Long.toString(r.lastUpdatedAt());
    boolean v3 = org.apache.iceberg.TableUtil.formatVersion(table) >= 3;
    return r.specId() + "|" + partition(r.partition()) + "|" + r.dataRecordCount() + "|" + r.dataFileCount() + "|"
        + r.totalDataFileSizeInBytes() + "|" + r.positionDeleteRecordCount() + "|" + r.positionDeleteFileCount() + "|"
        + r.equalityDeleteRecordCount() + "|" + r.equalityDeleteFileCount() + "|" + r.totalRecords() + "|"
        + (updated == null ? "null" : label(updated)) + "|" + at + "|" + (v3 ? String.valueOf(r.dvCount()) : "-");
  }

  static String partition(StructLike p) {
    List<String> values = new ArrayList<>();
    for (int i = 0; i < p.size(); i++) values.add(String.valueOf(p.get(i, Object.class)));
    return "(" + String.join(",", values) + ")";
  }

  static String label(long id) {
    int i = labels.indexOf(id);
    return i < 0 ? "?" : "s" + i;
  }

  static long snapshotOf(String label) {
    int i = Integer.parseInt(label.substring(1));
    // An unknown label stands for an id no snapshot has.
    return i < labels.size() ? labels.get(i) : 123456789L;
  }

  static void apply(Table table, int version, Step step) throws Exception {
    switch (step.op()) {
      case "append" -> {
        var append = table.newFastAppend();
        for (String f : step.items()) append.appendFile(data(table, f));
        append.commit();
      }
      case "deletes" -> {
        var delta = table.newRowDelta();
        for (String d : step.items()) delta.addDeletes(delete(table, d));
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
        for (String f : change.substring(0, change.indexOf('>')).split(",")) rewrite.deleteFile(task(table, f).file());
        rewrite.addFile(data(table, change.substring(change.indexOf('>') + 1)));
        rewrite.commit();
      }
      case "property" -> {
        String kv = step.items().get(0);
        table.updateProperties().set(kv.substring(0, kv.indexOf('=')), kv.substring(kv.indexOf('=') + 1)).commit();
      }
      case "unregister" -> {
        var update = table.updatePartitionStatistics();
        for (var f : table.partitionStatisticsFiles()) update.removePartitionStatistics(f.snapshotId());
        update.commit();
      }
      case "corrupt" -> {
        for (var f : table.partitionStatisticsFiles()) {
          try (var out = table.io().newOutputFile(f.path()).createOrOverwrite()) {
            out.write("not a partition statistics file".getBytes(java.nio.charset.StandardCharsets.UTF_8));
          }
        }
      }
      case "expire" -> table.expireSnapshots().expireSnapshotId(snapshotOf(step.items().get(0))).cleanExpiredFiles(false).commit();
      case "rollback" -> table.manageSnapshots().rollbackTo(snapshotOf(step.items().get(0))).commit();
      case "replaceDv" -> {
        String[] parts = step.items().get(0).split(":");
        var task = task(table, parts[0]);
        DeleteFile old = task.deletes().stream().filter(d -> d.format() == FileFormat.PUFFIN).findFirst().orElseThrow();
        table.newRowDelta().removeDeletes(old).addDeletes(delete(table, "dv>" + parts[0] + ":" + parts[1]))
            .validateFromSnapshot(table.currentSnapshot().snapshotId()).commit();
      }
      default -> throw new IllegalArgumentException(step.op());
    }
  }

  /** "name:p:size:rows[:id]" under the table's current spec (an id field, if any, is 0 or id; p is "*" when
   * unpartitioned). */
  static DataFile data(Table table, String spec) {
    String[] parts = spec.split(":");
    var builder = DataFiles.builder(table.spec())
        .withPath(DATA + parts[0] + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(Long.parseLong(parts[2]))
        .withRecordCount(Long.parseLong(parts[3]));
    if (parts.length > 4) {
      // A path cannot spell a null, so the tuple is built.
      var partition = new PartitionData(table.spec().partitionType());
      var fields = table.spec().fields();
      for (int i = 0; i < fields.size(); i++) {
        String value = fields.get(i).name().equals("p") ? parts[1] : parts[4];
        partition.set(i, value.equals("null") ? null : Integer.valueOf(value));
      }
      return builder.withPartition(partition).build();
    }
    String path = partitionPath(table, parts[1]);
    if (!path.isEmpty()) builder.withPartitionPath(path);
    return builder.build();
  }

  static String partitionPath(Table table, String p) {
    List<String> path = new ArrayList<>();
    for (var field : table.spec().fields()) path.add(field.name() + "=" + (field.name().equals("p") ? p : "0"));
    return String.join("/", path);
  }

  static FileScanTask task(Table table, String name) {
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask t : tasks) if (name(t.file().location()).equals(name + ".parquet")) return t;
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    throw new IllegalArgumentException("no data file " + name);
  }

  static DeleteFile delete(Table table, String spec) {
    boolean scoped = spec.contains(">");
    String kind = spec.substring(0, spec.indexOf(scoped ? '>' : '@'));
    String target = spec.substring(spec.indexOf(scoped ? '>' : '@') + 1, spec.indexOf(':'));
    long rows = Long.parseLong(spec.split(":")[1]);
    // Numbered from 0 in each table, so the replay names its files the same.
    String name = kind + "-" + target + "-" + (deleteCount++);
    if (scoped) {
      DataFile of = task(table, target).file();
      var builder = FileMetadata.deleteFileBuilder(table.specs().get(of.specId())).ofPositionDeletes()
          .withRecordCount(rows).withReferencedDataFile(of.location());
      String partitionPath = table.specs().get(of.specId()).partitionToPath(of.partition());
      if (!partitionPath.isEmpty()) builder.withPartitionPath(partitionPath);
      if (kind.equals("dv"))
        return builder.withPath(DATA + name + ".puffin").withFormat(FileFormat.PUFFIN).withFileSizeInBytes(500)
            .withContentOffset(4).withContentSizeInBytes(40).build();
      return builder.withPath(DATA + name + ".parquet").withFormat(FileFormat.PARQUET).withFileSizeInBytes(600).build();
    }
    var builder = FileMetadata.deleteFileBuilder(table.spec()).withRecordCount(rows)
        .withPath(DATA + name + ".parquet").withFormat(FileFormat.PARQUET).withFileSizeInBytes(700)
        .withPartitionPath(partitionPath(table, target));
    if (kind.equals("ppos")) return builder.ofPositionDeletes().build();
    if (kind.equals("eq")) return builder.ofEqualityDeletes(1).build();
    throw new IllegalArgumentException(spec);
  }

  static String name(String location) {
    return location.substring(location.lastIndexOf('/') + 1);
  }

  static String q(String s) {
    if (s == null) return "null";
    StringBuilder sb = new StringBuilder("\"");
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
}
