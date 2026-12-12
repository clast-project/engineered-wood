// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates merge-manifests-vectors.json: what Iceberg Java's merging commits (MergingSnapshotProducer, through its
// ManifestMergeManager) commit for each scenario below, in each format version. EngineeredWood replays the same
// scenarios (Commits/MergeManifestsOracleTests) and must commit the same snapshot summary, the same manifests in the
// same order, each with the same entries in the same order, and the same row lineage.
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" MergeManifestsOracle.java > merge-manifests-vectors.json
//   java -cp "..." MergeManifestsOracle.java pack > pack-end-vectors.json
//
// (slf4j-api from the same Ivy cache; use ':' in place of ';' outside Windows.) The second writes how Java's
// BinPacking.ListPacker(target, 1, false).packEnd, which ManifestMergeManager packs a spec's manifests with, packs
// the weights in PACK_CASES.
//
// Every scenario starts from a table (id int, p int), partitioned by identity(p), and sets up its base with fast
// appends of one file each, so one data manifest per file:
//   f1: p=1, 10 rows    f2: p=1, 5 rows    f3: p=2, 7 rows    f5: p=2, 4 rows    f6: p=1, 6 rows
// Then the commit under test, which adds f4 (p=1, 3 rows) unless it says otherwise:
//   fast-append       min-count 2, a fast append: never merges
//   append-below-min  f1-f3, a merging append with the defaults: the one bin holds the new manifest and has fewer than
//                     100, so nothing merges
//   append-min-count  f1-f3, min-count 4, a merging append: the bin holds 4, so all merge into one
//   bin-boundary      f1, f2, f3, f5, f6, target = 2.5 x the largest manifest, a merging append. Packed from the end:
//                     [new, f6] [f5, f3] [f2, f1]. The first bin holds the new manifest and fewer than 100, so it is
//                     kept; the other two merge, whatever the min count
//   bin-boundary-min  as bin-boundary, with min-count 2: all three bins merge
//   other-spec        f1-f3, then the spec gains identity(id); a merging append of f4 under the new spec. Its group
//                     holds only the new manifest; the old spec's group does not hold it, so it merges at once
//   overwrite         f1-f3, min-count 2, an overwrite deleting f2 and adding f4: one merged manifest, with f2 DELETED
//   old-deleted       f1+f2 in one append, a delete of f2, then f3; min-count 2, a merging append: the earlier
//                     snapshot's DELETED entry for f2 is not carried into the merged manifest
//   delete-manifests  (v2, v3) f1-f3, a row delta adding a delete of f1, another of f2; min-count 2, a row delta adding
//                     a delete of f3. The delete manifests merge, and so do the data manifests: the commit adds none,
//                     so the first base data manifest is the one the min count waits on
//   disabled          f1-f3, min-count 2, commit.manifest-merge.enabled=false, a merging append: nothing merges, and
//                     the list keeps its order
//   upgraded          (v2 only) f1-f3, then an upgrade to v3, so the manifests and files have no row ids; min-count 2,
//                     a merging append: the merged manifest's range gives every row an id

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;

public class MergeManifestsOracle {
  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.required(2, "p", Types.IntegerType.get()));
  static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("p").build();
  static final String DATA = "file:/warehouse/db/t/data/";

  static final String[] SCENARIOS = {
    "fast-append", "append-below-min", "append-min-count", "bin-boundary", "bin-boundary-min", "other-spec",
    "overwrite", "old-deleted", "delete-manifests", "disabled", "upgraded",
  };

  static InMemoryCatalog catalog;
  static int tableCount;

  // Weights (manifest lengths), then the target.
  static final long[][][] PACK_CASES = {
    {{}, {10}},
    {{5}, {10}},
    {{5, 5}, {10}},
    {{5, 6}, {10}},
    {{4, 4, 4, 4, 4}, {10}},
    {{3, 3, 3, 3, 3, 3, 3}, {9}},
    {{20, 1, 1}, {10}},
    {{1, 1, 20}, {10}},
    {{1, 20, 1}, {10}},
    {{9, 2, 9, 2, 9}, {11}},
    {{1, 2, 3, 4, 5, 6, 7, 8, 9}, {15}},
    {{5, 5, 5}, {0}},
    {{5, 5, 5}, {-1}},
    {{0, 0, 0}, {0}},
    {{8388608, 1, 8388607, 2}, {8388608}},
  };

  public static void main(String[] args) throws Exception {
    if (args.length > 0 && args[0].equals("pack")) {
      List<String> cases = new ArrayList<>();
      for (long[][] c : PACK_CASES) {
        List<Long> weights = new ArrayList<>();
        for (long w : c[0]) weights.add(w);
        List<Integer> indexes = new ArrayList<>();
        for (int i = 0; i < weights.size(); i++) indexes.add(i);
        var bins = new org.apache.iceberg.util.BinPacking.ListPacker<Integer>(c[1][0], 1, false)
            .packEnd(indexes, i -> weights.get(i));
        cases.add("{\"weights\": " + weights + ", \"target\": " + c[1][0] + ", \"bins\": " + bins + "}");
      }
      System.out.println("[\n  " + String.join(",\n  ", cases) + "\n]");
      return;
    }
    catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    catalog.createNamespace(Namespace.of("db"));

    List<String> vectors = new ArrayList<>();
    for (int version = 1; version <= 3; version++) {
      for (String scenario : SCENARIOS) {
        if (scenario.equals("delete-manifests") && version < 2) continue;
        if (scenario.equals("upgraded") && version != 2) continue;
        vectors.add(run(version, scenario));
      }
    }
    System.out.println("[\n  " + String.join(",\n  ", vectors) + "\n]");
  }

  static String run(int version, String scenario) {
    Table table = catalog.createTable(
        TableIdentifier.of("db", "t" + (tableCount++)), SCHEMA, SPEC, Map.of("format-version", Integer.toString(version)));

    // The base.
    if (scenario.equals("old-deleted")) {
      table.newFastAppend().appendFile(data("f1", 1, 10)).appendFile(data("f2", 1, 5)).commit();
      table.newDelete().deleteFile(DATA + "f2.parquet").commit();
      table.newFastAppend().appendFile(data("f3", 2, 7)).commit();
    } else {
      table.newFastAppend().appendFile(data("f1", 1, 10)).commit();
      table.newFastAppend().appendFile(data("f2", 1, 5)).commit();
      table.newFastAppend().appendFile(data("f3", 2, 7)).commit();
      if (scenario.startsWith("bin-boundary")) {
        table.newFastAppend().appendFile(data("f5", 2, 4)).commit();
        table.newFastAppend().appendFile(data("f6", 1, 6)).commit();
      }
    }
    switch (scenario) {
      case "delete-manifests" -> {
        table.newRowDelta().addDeletes(positionDelete(version, "f1", 1)).commit();
        table.newRowDelta().addDeletes(positionDelete(version, "f2", 1)).commit();
      }
      case "other-spec" -> table.updateSpec().addField("id").commit();
      case "upgraded" -> table.updateProperties().set("format-version", "3").commit();
      default -> { }
    }

    // The properties of the commit under test.
    table.refresh();
    var props = table.updateProperties();
    switch (scenario) {
      case "append-below-min", "other-spec" -> { }
      case "append-min-count" -> props.set("commit.manifest.min-count-to-merge", "4");
      case "bin-boundary", "bin-boundary-min" -> {
        long largest = 0;
        for (ManifestFile m : table.currentSnapshot().dataManifests(table.io())) largest = Math.max(largest, m.length());
        props.set("commit.manifest.target-size-bytes", Long.toString(2 * largest + largest / 2));
        if (scenario.equals("bin-boundary-min")) props.set("commit.manifest.min-count-to-merge", "2");
      }
      case "disabled" -> {
        props.set("commit.manifest.min-count-to-merge", "2");
        props.set("commit.manifest-merge.enabled", "false");
      }
      default -> props.set("commit.manifest.min-count-to-merge", "2");
    }
    props.commit();
    table.refresh();
    int snapshotsBefore = countSnapshots(table);

    // The commit under test.
    switch (scenario) {
      case "fast-append" -> table.newFastAppend().appendFile(data("f4", 1, 3)).commit();
      case "other-spec" -> table.newAppend().appendFile(
          DataFiles.builder(table.spec()).withPath(DATA + "f4.parquet").withFormat(FileFormat.PARQUET)
              .withFileSizeInBytes(1003).withPartitionPath("p=1/id=3")
              .withMetrics(metrics(1, 3)).build()).commit();
      case "overwrite" -> table.newOverwrite().deleteFile(data("f2", 1, 5)).addFile(data("f4", 1, 3)).commit();
      case "delete-manifests" -> table.newRowDelta().addDeletes(positionDelete(version, "f3", 2)).commit();
      default -> table.newAppend().appendFile(data("f4", 1, 3)).commit();
    }
    table.refresh();
    if (countSnapshots(table) != snapshotsBefore + 1) throw new IllegalStateException("expected one new snapshot");

    Map<Long, Integer> ordinals = new HashMap<>();
    int n = 0;
    for (Snapshot s : table.snapshots()) ordinals.put(s.snapshotId(), n++);

    Snapshot current = table.currentSnapshot();
    var sb = new StringBuilder("{");
    sb.append("\"formatVersion\": ").append(version);
    sb.append(", \"scenario\": ").append(q(scenario));
    sb.append(", \"operation\": ").append(q(current.operation()));
    sb.append(", \"summary\": ").append(map(new TreeMap<>(current.summary())));
    sb.append(", \"nextRowId\": ").append(version >= 3 || scenario.equals("upgraded") ? ((org.apache.iceberg.HasTableOperations) table).operations().current().nextRowId() : "null");
    sb.append(", \"firstRowId\": ").append(current.firstRowId());
    sb.append(", \"addedRows\": ").append(current.addedRows());

    List<String> manifests = new ArrayList<>();
    for (ManifestFile m : current.allManifests(table.io())) {
      boolean written = m.snapshotId() != null && m.snapshotId() == current.snapshotId();
      List<String> entries = new ArrayList<>();
      try {
        if (m.content() == org.apache.iceberg.ManifestContent.DATA) {
          try (ManifestReader<DataFile> reader = ManifestFiles.read(m, table.io(), table.specs())) {
            for (Object e : entriesOf(reader)) entries.add(entry(e, ordinals));
          }
        } else {
          try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(m, table.io(), table.specs())) {
            for (Object e : entriesOf(reader)) entries.add(entry(e, ordinals));
          }
        }
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
      manifests.add("{\"content\": " + q(m.content().name().toLowerCase())
          + ", \"written\": " + written
          + ", \"specId\": " + m.partitionSpecId()
          + ", \"added\": " + m.addedFilesCount() + ", \"existing\": " + m.existingFilesCount()
          + ", \"deleted\": " + m.deletedFilesCount()
          + ", \"addedRows\": " + m.addedRowsCount() + ", \"existingRows\": " + m.existingRowsCount()
          + ", \"deletedRows\": " + m.deletedRowsCount()
          + ", \"minSequenceNumber\": " + m.minSequenceNumber()
          + ", \"firstRowId\": " + m.firstRowId()
          + ", \"entries\": [" + String.join(", ", entries) + "]}");
    }
    sb.append(", \"manifests\": [\n    ").append(String.join(",\n    ", manifests)).append("]");
    return sb.append("}").toString();
  }

  // ManifestReader.entries() and ManifestEntry are package-private: reach them by reflection. Each entry is copied,
  // as the reader reuses its objects.
  static List<Object> entriesOf(ManifestReader<?> reader) throws Exception {
    var method = ManifestReader.class.getDeclaredMethod("entries");
    method.setAccessible(true);
    List<Object> result = new ArrayList<>();
    for (Object e : (Iterable<?>) method.invoke(reader)) result.add(call(e, "copy"));
    return result;
  }

  static Object call(Object target, String method) {
    try {
      var m = Class.forName("org.apache.iceberg.ManifestEntry").getMethod(method);
      m.setAccessible(true);
      return m.invoke(target);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  static String entry(Object e, Map<Long, Integer> ordinals) {
    ContentFile<?> f = (ContentFile<?>) call(e, "file");
    Long firstRowId = f instanceof DataFile d ? d.firstRowId() : null;
    return "{\"file\": " + q(name(f.location()))
        + ", \"status\": " + q(call(e, "status").toString().toLowerCase())
        + ", \"snapshot\": " + ordinals.get((Long) call(e, "snapshotId"))
        + ", \"sequenceNumber\": " + call(e, "dataSequenceNumber")
        + ", \"fileSequenceNumber\": " + call(e, "fileSequenceNumber")
        + ", \"firstRowId\": " + firstRowId + "}";
  }

  static int countSnapshots(Table table) {
    int n = 0;
    for (Snapshot ignored : table.snapshots()) n++;
    return n;
  }

  /** A data file in partition p, ids from 1. Its size is 1000 + its row count. */
  static DataFile data(String name, int p, long rows) {
    return DataFiles.builder(SPEC)
        .withPath(DATA + name + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(1000 + rows)
        .withPartitionPath("p=" + p)
        .withMetrics(metrics(p, rows))
        .build();
  }

  static Metrics metrics(int p, long rows) {
    return new Metrics(rows, null,
        Map.of(1, rows, 2, rows), Map.of(1, 0L, 2, 0L), null,
        Map.of(1, bound(1), 2, bound(p)), Map.of(1, bound((int) rows), 2, bound(p)));
  }

  /** Two deleted positions of the named data file: a deletion vector in v3, a Parquet position delete in v2. */
  static DeleteFile positionDelete(int version, String dataFile, int p) {
    var builder = FileMetadata.deleteFileBuilder(SPEC).ofPositionDeletes()
        .withPartitionPath("p=" + p)
        .withRecordCount(2)
        .withReferencedDataFile(DATA + dataFile + ".parquet");
    if (version >= 3) {
      return builder.withPath(DATA + "dv-" + dataFile + ".puffin").withFormat(FileFormat.PUFFIN)
          .withFileSizeInBytes(500).withContentOffset(4).withContentSizeInBytes(44).build();
    }
    return builder.withPath(DATA + "pos-" + dataFile + ".parquet").withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(600).build();
  }

  static ByteBuffer bound(int value) {
    return Conversions.toByteBuffer(Types.IntegerType.get(), value);
  }

  static String name(String location) {
    return location.substring(location.lastIndexOf('/') + 1);
  }

  // ── JSON ──

  static String q(String s) {
    if (s == null) return "null";
    var sb = new StringBuilder("\"");
    for (char c : s.toCharArray()) {
      switch (c) {
        case '"' -> sb.append("\\\"");
        case '\\' -> sb.append("\\\\");
        case '\n' -> sb.append("\\n");
        case '\r' -> sb.append("\\r");
        case '\t' -> sb.append("\\t");
        default -> {
          if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
          else sb.append(c);
        }
      }
    }
    return sb.append('"').toString();
  }

  static String map(Map<String, String> m) {
    List<String> parts = new ArrayList<>();
    for (var e : new LinkedHashMap<>(m).entrySet()) parts.add(q(e.getKey()) + ": " + q(e.getValue()));
    return "{" + String.join(", ", parts) + "}";
  }
}
