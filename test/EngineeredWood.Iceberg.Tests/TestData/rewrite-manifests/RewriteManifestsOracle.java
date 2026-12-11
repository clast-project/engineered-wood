// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates rewrite-manifests-vectors.json: what Iceberg Java's RewriteManifests (BaseRewriteManifests) commits for
// each scenario below, in each format version. EngineeredWood's RewriteManifests replays the same scenarios
// (Commits/RewriteManifestsOracleTests) and must commit or refuse as Java does, with the same snapshot summary, the
// same manifests (in any order: Java writes its groups from a hash map, on a worker pool), the same live entries,
// and the same row lineage.
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" RewriteManifestsOracle.java > rewrite-manifests-vectors.json
//
// (slf4j-api from the same Ivy cache; use ':' in place of ';' outside Windows.)
//
// Every scenario starts from a table (id int, p int), partitioned by identity(p), with three fast appends, one file
// each, so three data manifests:
//   f1: p=1, 10 rows    f2: p=1, 5 rows    f3: p=2, 7 rows
// Then the scenario's setup, if any, and the rewrite:
//   cluster-partition  clusterBy(partition)
//   cluster-all        clusterBy(a constant): one group
//   rewrite-if         clusterBy(a constant), rewriteIf(not the manifest of the third append)
//   rolling            clusterBy(a constant) with commit.manifest.target-size-bytes = 1: one manifest per file
//   after-delete       an append of f4 (p=1, 3 rows) and a delete of f2 first, so a manifest holds a DELETED entry
//   with-deletes       (v2, v3) a position delete (v2) or deletion vector (v3) of f1 first; delete manifests are kept
//   upgraded           (v2 only) the table is upgraded to v3 first, so its manifests and files have no row ids
//   no-cluster         no clusterBy: nothing is rewritten, and an empty replace snapshot is committed
//   delete-only        deleteManifest(the first manifest), with nothing added back: refused

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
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
import org.apache.iceberg.RewriteManifests;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;

public class RewriteManifestsOracle {
  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.required(2, "p", Types.IntegerType.get()));
  static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("p").build();
  static final String DATA = "file:/warehouse/db/t/data/";

  static final String[] SCENARIOS = {
    "cluster-partition", "cluster-all", "rewrite-if", "rolling", "after-delete", "with-deletes", "upgraded",
    "no-cluster", "delete-only",
  };

  static InMemoryCatalog catalog;
  static int tableCount;

  public static void main(String[] args) throws Exception {
    catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    catalog.createNamespace(Namespace.of("db"));

    List<String> vectors = new ArrayList<>();
    for (int version = 1; version <= 3; version++) {
      for (String scenario : SCENARIOS) {
        if (scenario.equals("with-deletes") && version < 2) continue;
        if (scenario.equals("upgraded") && version != 2) continue;
        vectors.add(run(version, scenario));
      }
    }
    System.out.println("[\n  " + String.join(",\n  ", vectors) + "\n]");
  }

  static String run(int version, String scenario) {
    Map<String, String> props = new HashMap<>();
    props.put("format-version", Integer.toString(version));
    if (scenario.equals("rolling")) props.put("commit.manifest.target-size-bytes", "1");
    Table table = catalog.createTable(TableIdentifier.of("db", "t" + (tableCount++)), SCHEMA, SPEC, props);
    table.newFastAppend().appendFile(f1()).commit();
    table.newFastAppend().appendFile(f2()).commit();
    table.newFastAppend().appendFile(f3()).commit();
    long third = table.currentSnapshot().snapshotId();

    switch (scenario) {
      case "after-delete" -> {
        table.newFastAppend().appendFile(data("f4", 1, 3)).commit();
        table.newDelete().deleteFile(DATA + "f2.parquet").commit();
      }
      case "with-deletes" -> table.newRowDelta().addDeletes(positionDelete(version, "f1", 1)).commit();
      case "upgraded" -> table.updateProperties().set("format-version", "3").commit();
      default -> { }
    }
    table.refresh();
    int snapshotsBefore = countSnapshots(table);

    RewriteManifests rewrite = table.rewriteManifests();
    switch (scenario) {
      case "cluster-partition" -> rewrite.clusterBy(f -> f.partition().get(0, Integer.class));
      case "rewrite-if" -> rewrite.clusterBy(f -> "all").rewriteIf(m -> m.snapshotId() != third);
      case "no-cluster" -> { }
      case "delete-only" -> rewrite.deleteManifest(table.currentSnapshot().allManifests(table.io()).get(0));
      default -> rewrite.clusterBy(f -> "all");
    }

    String outcome = "committed";
    String exception = null;
    try {
      rewrite.commit();
    } catch (RuntimeException e) {
      outcome = "refused";
      exception = e.getClass().getSimpleName() + ": " + e.getMessage();
    }
    table.refresh();

    var sb = new StringBuilder("{");
    sb.append("\"formatVersion\": ").append(version);
    sb.append(", \"scenario\": ").append(q(scenario));
    sb.append(", \"outcome\": ").append(q(outcome));
    if (exception != null) {
      sb.append(", \"exception\": ").append(q(exception));
      sb.append(", \"snapshots\": ").append(countSnapshots(table));
      return sb.append("}").toString();
    }
    if (countSnapshots(table) != snapshotsBefore + 1) throw new IllegalStateException("expected one new snapshot");

    Map<Long, Integer> ordinals = new HashMap<>();
    int n = 0;
    for (Snapshot s : table.snapshots()) ordinals.put(s.snapshotId(), n++);

    Snapshot current = table.currentSnapshot();
    sb.append(", \"summary\": ").append(map(new TreeMap<>(current.summary())));
    sb.append(", \"nextRowId\": ").append(version >= 3 || scenario.equals("upgraded") ? ((org.apache.iceberg.HasTableOperations) table).operations().current().nextRowId() : "null");
    sb.append(", \"firstRowId\": ").append(current.firstRowId());
    sb.append(", \"addedRows\": ").append(current.addedRows());

    List<String> manifests = new ArrayList<>();
    List<String> entries = new ArrayList<>();
    List<String> order = new ArrayList<>();
    for (ManifestFile m : current.allManifests(table.io())) {
      boolean written = m.snapshotId() != null && m.snapshotId() == current.snapshotId();
      order.add(m.content().name().toLowerCase() + (written ? "-written" : "-kept"));
      manifests.add("{\"content\": " + q(m.content().name().toLowerCase())
          + ", \"written\": " + written
          + ", \"specId\": " + m.partitionSpecId()
          + ", \"added\": " + m.addedFilesCount() + ", \"existing\": " + m.existingFilesCount()
          + ", \"deleted\": " + m.deletedFilesCount()
          + ", \"addedRows\": " + m.addedRowsCount() + ", \"existingRows\": " + m.existingRowsCount()
          + ", \"deletedRows\": " + m.deletedRowsCount()
          + ", \"minSequenceNumber\": " + m.minSequenceNumber() + "}");
      if (m.content() == org.apache.iceberg.ManifestContent.DATA) {
        try (ManifestReader<DataFile> reader = ManifestFiles.read(m, table.io(), table.specs())) {
          for (Object e : entriesOf(reader)) entries.add(entry(e, ordinals));
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      } else {
        try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(m, table.io(), table.specs())) {
          for (Object e : entriesOf(reader)) entries.add(entry(e, ordinals));
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      }
    }
    manifests.sort(Comparator.naturalOrder());
    entries.sort(Comparator.naturalOrder());
    sb.append(", \"manifestOrder\": ").append(list(order));
    sb.append(", \"manifests\": [").append(String.join(", ", manifests)).append("]");
    sb.append(", \"entries\": [").append(String.join(", ", entries)).append("]");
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

  static DataFile f1() { return data("f1", 1, 10); }
  static DataFile f2() { return data("f2", 1, 5); }
  static DataFile f3() { return data("f3", 2, 7); }

  /** A data file in partition p, ids from 1. Its size is 1000 + its row count. */
  static DataFile data(String name, int p, long rows) {
    return DataFiles.builder(SPEC)
        .withPath(DATA + name + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(1000 + rows)
        .withPartitionPath("p=" + p)
        .withMetrics(new Metrics(rows, null,
            Map.of(1, rows, 2, rows), Map.of(1, 0L, 2, 0L), null,
            Map.of(1, bound(1), 2, bound(p)), Map.of(1, bound((int) rows), 2, bound(p))))
        .build();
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

  static String list(List<String> items) {
    List<String> quoted = new ArrayList<>();
    for (String s : items) quoted.add(q(s));
    return "[" + String.join(", ", quoted) + "]";
  }

  static String map(Map<String, String> m) {
    List<String> parts = new ArrayList<>();
    for (var e : new LinkedHashMap<>(m).entrySet()) parts.add(q(e.getKey()) + ": " + q(e.getValue()));
    return "{" + String.join(", ", parts) + "}";
  }
}
