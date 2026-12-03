// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates conflict-vectors.json: what Iceberg Java's OverwriteFiles and DeleteFiles do when another writer commits
// between the snapshot a change was planned against and its commit, under each isolation level. EngineeredWood's
// producers replay the same scenarios (Commits/ConflictMatrixTests) and must commit or refuse exactly as Java does,
// with the same snapshot summary and the same live files. With the argument "rowdelta" it generates
// rowdelta-vectors.json instead: the same for Java's RowDelta (see rowDeltaMain).
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" ConflictOracle.java > conflict-vectors.json
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" ConflictOracle.java rowdelta > rowdelta-vectors.json
//
// (slf4j-api from the same Ivy cache; use ':' in place of ';' outside Windows.)
//
// Every scenario starts from a table with three data files committed by one fast append (snapshot S0):
//   f1: p=1, id 1..10 (10 rows)    f2: p=1, id 11..15 (5 rows)    f3: p=2, id 21..27 (7 rows)
// The table is (id int, p int), partitioned by identity(p). Then:
//   1. "concurrent": what another writer commits after S0 (see concurrent());
//   2. "operation": the change under test, planned against S0 and committed last, with "isolation":
//      - none:         no validation;
//      - snapshot:     validateFromSnapshot(S0) + validateNoConflictingDeletes()  (Spark's snapshot isolation);
//      - serializable: snapshot + validateNoConflictingData()                    (Spark's serializable isolation);
//      - files-exist:  DeleteFiles.validateFilesExist() (DeleteFiles has no other validation).
//    A delete validated at snapshot or serializable isolation is run as Java's OverwriteFiles with nothing added, as
//    Spark's copy-on-write DELETE commits one: EngineeredWood's DeleteFiles offers that validation as an option.
// The "special" scenarios cover a starting snapshot that was expired, one that is not an ancestor, validation with no
// starting snapshot, a filter that matches only some rows of a file, and delete files left behind by a removal.

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;

public class ConflictOracle {
  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.required(2, "p", Types.IntegerType.get()));
  static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("p").build();
  static final String DATA = "file:/warehouse/db/t/data/";

  static InMemoryCatalog catalog;
  static int tableCount;

  static final String[] CONCURRENT = {
    "none", "append-p1", "append-p2", "delete-f1", "delete-f2", "delete-f3",
    "posdel-f1", "posdel-f2", "posdel-f3", "eqdel-p1", "eqdel-p2", "overwrite-f1",
  };
  static final String[] OPERATIONS = {
    "overwrite-files", "overwrite-files-filtered", "overwrite-filter", "delete-files", "delete-filter",
  };

  public static void main(String[] args) throws Exception {
    catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    catalog.createNamespace(Namespace.of("db"));
    if (args.length > 0 && args[0].equals("rowdelta")) {
      rowDeltaMain();
      return;
    }

    List<String> out = new ArrayList<>();
    for (int version : new int[] {2, 3}) {
      for (String concurrent : CONCURRENT) {
        for (String operation : OPERATIONS) {
          String[] levels = operation.startsWith("delete")
              ? new String[] {"none", "files-exist", "snapshot", "serializable"}
              : new String[] {"none", "snapshot", "serializable"};
          for (String isolation : levels) {
            out.add(run(version, concurrent, operation, isolation, null));
          }
        }
      }
      for (String special : new String[] {
          "start-expired", "intermediate-expired", "start-not-ancestor", "no-start-snapshot",
          "overwrite-partial-match", "delete-partial-match", "delete-by-metrics", "overwrite-by-metrics",
          "dangling-delete", "aged-out-deletes", "concurrent-replace", "rewritten-delete-manifest",
          "eqdel-outside-filter", "append-mixed-partitions", "overwrite-filter-and-file",
          "named-file-outside-conflict-filter", "overwrite-filter-always-false"}) {
        for (String isolation : new String[] {"none", "snapshot", "serializable"}) {
          out.add(run(version, "special", special, isolation, special));
        }
      }
    }
    System.out.println("[\n" + String.join(",\n", out) + "\n]");
  }

  static String run(int version, String concurrent, String operation, String isolation, String special) {
    Table table = catalog.createTable(
        TableIdentifier.of("db", "t" + (tableCount++)), SCHEMA, SPEC, Map.of("format-version", Integer.toString(version)));
    table.newFastAppend().appendFile(f1()).appendFile(f2()).appendFile(f3()).commit();
    long s0 = table.currentSnapshot().snapshotId();
    Long start = s0;
    String outcome;
    String exception = null;
    String message = null;
    try {
      if (special == null) {
        concurrent(table, concurrent, version);
      } else {
        start = special(table, special, version, s0);
      }
      table.refresh();
      long before = table.currentSnapshot().snapshotId();
      operation(table, special == null ? operation : specialOperation(special), isolation, start, version);
      table.refresh();
      outcome = table.currentSnapshot().snapshotId() == before ? "unchanged" : "committed";
    } catch (Exception e) {
      outcome = "refused";
      exception = e.getClass().getSimpleName();
      message = e.getMessage();
    }

    table.refresh();
    var sb = new StringBuilder();
    sb.append("  {\"formatVersion\": ").append(version)
        .append(", \"concurrent\": ").append(q(concurrent))
        .append(", \"operation\": ").append(q(operation))
        .append(", \"isolation\": ").append(q(isolation))
        .append(", \"outcome\": ").append(q(outcome));
    if (exception != null) {
      sb.append(", \"exception\": ").append(q(exception)).append(", \"message\": ").append(q(message));
    } else {
      Snapshot snap = table.currentSnapshot();
      var summary = new TreeMap<>(snap.summary());
      summary.put("operation", snap.operation());
      sb.append(", \"summary\": ").append(map(summary));
      sb.append(", \"liveDataFiles\": ").append(list(liveData(table)));
      sb.append(", \"liveDeleteFiles\": ").append(list(liveDeletes(table)));
    }
    return sb.append("}").toString();
  }

  // ── RowDelta (#1105) ──
  //
  // The change under test is a RowDelta planned against S0, with the validation Spark's merge-on-read write
  // (SparkPositionDeltaWrite.PositionDeltaBatchWrite.commit) asks for. Its "isolation" is the Spark command and level:
  //   - none:                  no validation asked for (validateAddedDVs and the removed-vs-referenced check still run);
  //   - delete-snapshot:       validateFromSnapshot(S0) + conflictDetectionFilter + validateDataFilesExist(referenced);
  //   - delete-serializable:   delete-snapshot + validateNoConflictingDataFiles();
  //   - update-snapshot:       delete-snapshot + validateDeletedFiles() + validateNoConflictingDeleteFiles()
  //                            (Spark's UPDATE and MERGE);
  //   - update-serializable:   update-snapshot + validateNoConflictingDataFiles().
  // The change's own delete files are named x-* (dvx-f1.puffin in v3, posx-f1.parquet in v2), so they differ from the
  // concurrent writer's.

  static final String[] ROW_DELTA_OPERATIONS = {
    "rowdelta-dv-f1", "rowdelta-dv-f1-cdf-p1", "rowdelta-dv-f3-cdf-p1", "rowdelta-update-f1", "rowdelta-remove-f1",
    "rowdelta-eqdel-p1",
  };
  static final String[] ROW_DELTA_LEVELS = {
    "none", "delete-snapshot", "delete-serializable", "update-snapshot", "update-serializable",
  };
  static final String[] ROW_DELTA_SPECIALS = {
    "rd-replace-dv", "rd-replace-dv-concurrent", "rd-start-expired", "rd-intermediate-expired", "rd-start-not-ancestor",
    "rd-no-start-snapshot", "rd-concurrent-replace", "rd-remove-referenced", "rd-two-dvs-narrow-filter",
    "rd-dv-then-delete",
  };

  static void rowDeltaMain() {
    List<String> out = new ArrayList<>();
    for (int version : new int[] {2, 3}) {
      for (String concurrent : CONCURRENT) {
        for (String operation : ROW_DELTA_OPERATIONS) {
          for (String level : ROW_DELTA_LEVELS) {
            out.add(run(version, concurrent, operation, level, null));
          }
        }
      }
      for (String special : ROW_DELTA_SPECIALS) {
        for (String level : ROW_DELTA_LEVELS) {
          out.add(run(version, "special", special, level, special));
        }
      }
    }
    System.out.println("[\n" + String.join(",\n", out) + "\n]");
  }

  static void rowDelta(Table table, String name, String level, Long start, int version) {
    RowDelta op = table.newRowDelta();
    Expression cdf = null;
    List<String> referenced = new ArrayList<>();
    switch (name) {
      case "rowdelta-dv-f1" -> {
        op.addDeletes(positionDelete(version, "x", "f1", 1));
        referenced.add(path("f1"));
      }
      case "rowdelta-dv-f1-cdf-p1" -> {
        op.addDeletes(positionDelete(version, "x", "f1", 1));
        referenced.add(path("f1"));
        cdf = Expressions.equal("p", 1);
      }
      case "rowdelta-dv-f3-cdf-p1" -> {
        // The filter (p = 1) does not cover the partition the delete is for (p = 2): apache/iceberg#15966.
        op.addDeletes(positionDelete(version, "x", "f3", 2));
        referenced.add(path("f3"));
        cdf = Expressions.equal("p", 1);
      }
      case "rowdelta-update-f1" -> {
        // A merge-on-read UPDATE: deletes rows of f1 and writes their new versions.
        op.addDeletes(positionDelete(version, "x", "f1", 1)).addRows(data("u1", 1, 2, 3, 4));
        referenced.add(path("f1"));
        cdf = Expressions.equal("p", 1);
      }
      case "rowdelta-remove-f1" -> {
        // A row delta that replaces a whole data file (not something Spark's merge-on-read writes, but RowDelta allows it).
        op.removeRows(f1()).addRows(r1());
        cdf = Expressions.equal("p", 1);
      }
      case "rowdelta-eqdel-p1" -> {
        op.addDeletes(equalityDelete("eqx", 1));
        cdf = Expressions.equal("p", 1);
      }
      case "rowdelta-replace-dv-f1" -> {
        // Replaces f1's delete file (committed at the start) with one that holds its positions and more, as a
        // DV writer does.
        op.addDeletes(positionDelete(version, "y", "f1", 1)).removeDeletes(positionDelete(version, "f1", 1));
        referenced.add(path("f1"));
        cdf = Expressions.equal("p", 1);
      }
      case "rowdelta-remove-referenced" -> {
        op.removeRows(f1()).addRows(r1()).addDeletes(positionDelete(version, "x", "f1", 1));
        referenced.add(path("f1"));
        cdf = Expressions.equal("p", 1);
      }
      case "rowdelta-dv-f1-f3-cdf-p1" -> {
        op.addDeletes(positionDelete(version, "x", "f1", 1)).addDeletes(positionDelete(version, "x", "f3", 2));
        referenced.add(path("f1"));
        referenced.add(path("f3"));
        cdf = Expressions.equal("p", 1);
      }
      default -> throw new IllegalArgumentException(name);
    }
    if (!level.equals("none")) {
      if (start != null) op.validateFromSnapshot(start);
      if (cdf != null) op.conflictDetectionFilter(cdf);
      op.validateDataFilesExist(referenced);
      if (level.startsWith("update")) op.validateDeletedFiles().validateNoConflictingDeleteFiles();
      if (level.endsWith("serializable")) op.validateNoConflictingDataFiles();
    }
    op.commit();
  }

  static String path(String dataFile) {
    return DATA + dataFile + ".parquet";
  }

  // ── What the other writer commits after S0 ──

  static void concurrent(Table table, String name, int version) {
    switch (name) {
      case "none" -> { }
      case "append-p1" -> table.newFastAppend().appendFile(data("n1", 1, 3, 100, 102)).commit();
      case "append-p2" -> table.newFastAppend().appendFile(data("n2", 2, 3, 200, 202)).commit();
      case "delete-f1" -> table.newDelete().deleteFile(f1()).commit();
      case "delete-f2" -> table.newDelete().deleteFile(f2()).commit();
      case "delete-f3" -> table.newDelete().deleteFile(f3()).commit();
      case "posdel-f1" -> table.newRowDelta().addDeletes(positionDelete(version, "f1", 1)).commit();
      case "posdel-f2" -> table.newRowDelta().addDeletes(positionDelete(version, "f2", 1)).commit();
      case "posdel-f3" -> table.newRowDelta().addDeletes(positionDelete(version, "f3", 2)).commit();
      case "eqdel-p1" -> table.newRowDelta().addDeletes(equalityDelete("eq1", 1)).commit();
      case "eqdel-p2" -> table.newRowDelta().addDeletes(equalityDelete("eq2", 2)).commit();
      case "overwrite-f1" -> table.newOverwrite().deleteFile(f1()).addFile(data("f1b", 1, 10, 1, 10)).commit();
      default -> throw new IllegalArgumentException(name);
    }
  }

  // ── The change under test, planned against S0 ──

  static void operation(Table table, String name, String isolation, Long start, int version) {
    if (name.startsWith("rowdelta")) {
      rowDelta(table, name, isolation, start, version);
      return;
    }
    switch (name) {
      case "overwrite-files" -> overwrite(table.newOverwrite().deleteFile(f1()).addFile(r1()), isolation, start, null);
      case "overwrite-files-filtered" ->
          overwrite(table.newOverwrite().deleteFile(f1()).addFile(r1()), isolation, start, Expressions.equal("p", 1));
      case "overwrite-filter" ->
          overwrite(table.newOverwrite().overwriteByRowFilter(Expressions.equal("p", 1)).addFile(r1()), isolation, start, null);
      case "overwrite-filter-id-lt-5" ->
          overwrite(table.newOverwrite().overwriteByRowFilter(Expressions.lessThan("id", 5)).addFile(r1()), isolation, start, null);
      case "overwrite-filter-id-ge-21" -> overwrite(
          table.newOverwrite().overwriteByRowFilter(Expressions.greaterThanOrEqual("id", 21)).addFile(data("r3", 2, 4, 21, 24)),
          isolation, start, null);
      case "delete-files" -> {
        if (validates(isolation)) overwrite(table.newOverwrite().deleteFile(f1()), isolation, start, null);
        else delete(table.newDelete().deleteFile(f1()), isolation);
      }
      case "delete-filter" -> {
        if (validates(isolation)) overwrite(table.newOverwrite().overwriteByRowFilter(Expressions.equal("p", 1)), isolation, start, null);
        else delete(table.newDelete().deleteFromRowFilter(Expressions.equal("p", 1)), isolation);
      }
      case "delete-filter-id-lt-5" -> delete(table.newDelete().deleteFromRowFilter(Expressions.lessThan("id", 5)), isolation);
      case "delete-filter-id-le-15" -> delete(table.newDelete().deleteFromRowFilter(Expressions.lessThanOrEqual("id", 15)), isolation);
      case "overwrite-filter-p2-and-f1" -> overwrite(
          table.newOverwrite().deleteFile(f1()).overwriteByRowFilter(Expressions.equal("p", 2)).addFile(r1()), isolation, start, null);
      case "overwrite-filter-false" ->
          overwrite(table.newOverwrite().overwriteByRowFilter(Expressions.alwaysFalse()).addFile(r1()), isolation, start, null);
      case "overwrite-files-cdf-p2" ->
          overwrite(table.newOverwrite().deleteFile(f1()).addFile(r1()), isolation, start, Expressions.equal("p", 2));
      case "delete-f1-f2-f3" -> delete(table.newDelete().deleteFile(f1()).deleteFile(f2()).deleteFile(f3()), isolation);
      default -> throw new IllegalArgumentException(name);
    }
  }

  static boolean validates(String isolation) {
    return isolation.equals("snapshot") || isolation.equals("serializable");
  }

  static void overwrite(OverwriteFiles op, String isolation, Long start, Expression conflictFilter) {
    if (conflictFilter != null) op.conflictDetectionFilter(conflictFilter);
    if (!isolation.equals("none")) {
      if (start != null) op.validateFromSnapshot(start);
      op.validateNoConflictingDeletes();
      if (isolation.equals("serializable")) op.validateNoConflictingData();
    }
    op.commit();
  }

  static void delete(DeleteFiles op, String isolation) {
    if (!isolation.equals("none")) op.validateFilesExist();
    op.commit();
  }

  // ── Special scenarios: the history between S0 and the head, and files that only partly match ──

  /** Sets up a special scenario's history; returns the snapshot the change validates from. */
  static Long special(Table table, String name, int version, long s0) {
    switch (name) {
      case "start-expired", "rd-start-expired" -> {
        // The starting snapshot is gone, but its child (the first snapshot after it) is kept.
        table.newFastAppend().appendFile(data("n2", 2, 3, 200, 202)).commit();
        table.expireSnapshots().expireSnapshotId(s0).cleanExpiredFiles(false).commit();
        return s0;
      }
      case "intermediate-expired", "rd-intermediate-expired" -> {
        table.newFastAppend().appendFile(data("n2", 2, 3, 200, 202)).commit();
        long middle = table.currentSnapshot().snapshotId();
        table.newFastAppend().appendFile(data("n3", 2, 3, 300, 302)).commit();
        table.expireSnapshots().expireSnapshotId(middle).cleanExpiredFiles(false).commit();
        return s0;
      }
      case "start-not-ancestor", "rd-start-not-ancestor" -> {
        // The change was planned against S1, which was rolled back; the head descends from S0 instead.
        table.newFastAppend().appendFile(data("n2", 2, 3, 200, 202)).commit();
        long s1 = table.currentSnapshot().snapshotId();
        table.manageSnapshots().rollbackTo(s0).commit();
        table.newFastAppend().appendFile(data("n3", 2, 3, 300, 302)).commit();
        return s1;
      }
      case "no-start-snapshot", "rd-no-start-snapshot" -> {
        // Validation with no starting snapshot checks the whole history, back to the table's first snapshot.
        return null;
      }
      case "rd-replace-dv" -> {
        // f1 has a delete file (a DV in v3) at the start.
        table.newRowDelta().addDeletes(positionDelete(version, "f1", 1)).commit();
        table.refresh();
        return table.currentSnapshot().snapshotId();
      }
      case "rd-replace-dv-concurrent" -> {
        // f1 has a delete file at the start; another writer then replaces it, as the change under test also does.
        table.newRowDelta().addDeletes(positionDelete(version, "f1", 1)).commit();
        table.refresh();
        long start = table.currentSnapshot().snapshotId();
        // Java refuses to replace a DV without a starting snapshot (it finds the old one in the whole history).
        table.newRowDelta().addDeletes(positionDelete(version, "c", "f1", 1)).removeDeletes(positionDelete(version, "f1", 1))
            .validateFromSnapshot(start).commit();
        return start;
      }
      case "rd-concurrent-replace" -> {
        // A compaction (operation "replace") rewrites f1, which the change adds a delete for.
        table.newRewrite().deleteFile(f1()).addFile(data("f1c", 1, 10, 1, 10)).commit();
        return s0;
      }
      case "rd-dv-then-delete" -> {
        // Another writer adds a delete for f1, then a third deletes f1 (and with it, in v3, the DV): the change's
        // delete for f1 conflicts with a DV the table no longer holds.
        table.newRowDelta().addDeletes(positionDelete(version, "f1", 1)).commit();
        table.newDelete().deleteFile(f1()).commit();
        return s0;
      }
      case "rd-two-dvs-narrow-filter" -> {
        // Another writer adds a delete for f3 (p = 2); the change adds deletes for f1 and f3 with the filter p = 1.
        table.newRowDelta().addDeletes(positionDelete(version, "f3", 2)).commit();
        return s0;
      }
      case "dangling-delete" -> {
        // f1 has a delete file (a DV in v3) when the change removes f1.
        table.newRowDelta().addDeletes(positionDelete(version, "f1", 1)).commit();
        table.refresh();
        return table.currentSnapshot().snapshotId();
      }
      case "aged-out-deletes" -> {
        // Delete files older than every data file left in the table no longer apply to anything: once f1-f3 are
        // removed, only n3 is left, and it was added after both delete files.
        table.newRowDelta().addDeletes(positionDelete(version, "f3", 2)).addDeletes(equalityDelete("eq1", 1)).commit();
        table.newFastAppend().appendFile(data("n3", 3, 3, 300, 302)).commit();
        table.refresh();
        return table.currentSnapshot().snapshotId();
      }
      case "concurrent-replace" -> {
        // A compaction (operation "replace") of f2: it adds a data file, but no conflicting data.
        table.newRewrite().deleteFile(f2()).addFile(data("f2c", 1, 5, 11, 15)).commit();
        return s0;
      }
      case "rewritten-delete-manifest" -> {
        // Delete files of f1 and f2 share a manifest; another writer removes f2's, rewriting the manifest. f1's delete
        // is then an EXISTING entry of a manifest added after the start, but it is older than the start.
        table.newRowDelta().addDeletes(positionDelete(version, "f1", 1)).addDeletes(positionDelete(version, "f2", 1)).commit();
        table.refresh();
        long start = table.currentSnapshot().snapshotId();
        table.newRowDelta().removeDeletes(positionDelete(version, "f2", 1)).commit();
        return start;
      }
      case "eqdel-outside-filter" -> {
        // An equality delete in p=2 whose key bounds (id 5) the filter id >= 21 cannot match.
        table.newRowDelta().addDeletes(equalityDelete("eq2x", 2, 5)).commit();
        return s0;
      }
      case "append-mixed-partitions" -> {
        // Files in p=0 and p=2 with no column metrics: the manifest's partition range covers p=1, the files do not.
        table.newFastAppend().appendFile(noMetrics("m0", 0)).appendFile(noMetrics("m2", 2)).commit();
        return s0;
      }
      case "overwrite-filter-and-file" -> {
        table.newFastAppend().appendFile(data("n1", 1, 3, 100, 102)).commit();
        return s0;
      }
      case "named-file-outside-conflict-filter" -> {
        table.newRowDelta().addDeletes(positionDelete(version, "f1", 1)).commit();
        return s0;
      }
      case "overwrite-filter-always-false" -> {
        // An always-false row filter deletes nothing and counts as no filter: the change is an append, and its
        // serializable check reads every row (BaseOverwriteFiles compares rowFilter() with alwaysFalse()).
        table.newFastAppend().appendFile(data("n2", 2, 3, 200, 202)).commit();
        return s0;
      }
      default -> {
        return s0;
      }
    }
  }

  static String specialOperation(String name) {
    return switch (name) {
      case "start-expired", "intermediate-expired", "start-not-ancestor", "no-start-snapshot" -> "overwrite-filter";
      case "overwrite-partial-match" -> "overwrite-filter-id-lt-5";
      case "delete-partial-match" -> "delete-filter-id-lt-5";
      case "delete-by-metrics" -> "delete-filter-id-le-15";
      case "overwrite-by-metrics" -> "overwrite-filter-id-ge-21";
      case "dangling-delete" -> "overwrite-files";
      case "aged-out-deletes" -> "delete-f1-f2-f3";
      case "concurrent-replace", "rewritten-delete-manifest" -> "overwrite-files";
      case "eqdel-outside-filter" -> "overwrite-filter-id-ge-21";
      case "append-mixed-partitions" -> "overwrite-filter";
      case "overwrite-filter-and-file" -> "overwrite-filter-p2-and-f1";
      case "named-file-outside-conflict-filter" -> "overwrite-files-cdf-p2";
      case "overwrite-filter-always-false" -> "overwrite-filter-false";
      case "rd-replace-dv", "rd-replace-dv-concurrent" -> "rowdelta-replace-dv-f1";
      case "rd-start-expired", "rd-intermediate-expired", "rd-start-not-ancestor", "rd-no-start-snapshot",
          "rd-concurrent-replace", "rd-dv-then-delete" -> "rowdelta-dv-f1";
      case "rd-remove-referenced" -> "rowdelta-remove-referenced";
      case "rd-two-dvs-narrow-filter" -> "rowdelta-dv-f1-f3-cdf-p1";
      default -> throw new IllegalArgumentException(name);
    };
  }

  // ── Files ──

  static DataFile f1() { return data("f1", 1, 10, 1, 10); }
  static DataFile f2() { return data("f2", 1, 5, 11, 15); }
  static DataFile f3() { return data("f3", 2, 7, 21, 27); }
  static DataFile r1() { return data("r1", 1, 9, 2, 10); }

  /** A data file with exact id bounds, in partition p. Its size is 1000 + its row count. */
  static DataFile data(String name, int p, long rows, int minId, int maxId) {
    return DataFiles.builder(SPEC)
        .withPath(DATA + name + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(1000 + rows)
        .withPartitionPath("p=" + p)
        .withMetrics(new Metrics(rows, null,
            Map.of(1, rows, 2, rows), Map.of(1, 0L, 2, 0L), null,
            Map.of(1, bound(minId), 2, bound(p)), Map.of(1, bound(maxId), 2, bound(p))))
        .build();
  }

  /** Two deleted positions of the named data file: a deletion vector in v3, a Parquet position delete in v2. */
  static DeleteFile positionDelete(int version, String dataFile, int p) {
    return positionDelete(version, "", dataFile, p);
  }

  /** As above, named dv{prefix}-{dataFile}.puffin or pos{prefix}-{dataFile}.parquet. */
  static DeleteFile positionDelete(int version, String prefix, String dataFile, int p) {
    var builder = FileMetadata.deleteFileBuilder(SPEC).ofPositionDeletes()
        .withPartitionPath("p=" + p)
        .withRecordCount(2)
        .withReferencedDataFile(DATA + dataFile + ".parquet");
    if (version >= 3) {
      return builder.withPath(DATA + "dv" + prefix + "-" + dataFile + ".puffin").withFormat(FileFormat.PUFFIN)
          .withFileSizeInBytes(500).withContentOffset(4).withContentSizeInBytes(44).build();
    }
    return builder.withPath(DATA + "pos" + prefix + "-" + dataFile + ".parquet").withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(600).build();
  }

  /** An equality delete on id, in partition p, of one row. */
  /** A data file in partition p with no column metrics. */
  static DataFile noMetrics(String name, int p) {
    return DataFiles.builder(SPEC).withPath(DATA + name + ".parquet").withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(1003).withPartitionPath("p=" + p).withRecordCount(3).build();
  }

  /** An equality delete on id, in partition p, of one row whose id is keyId (key-column metrics). */
  static DeleteFile equalityDelete(String name, int p, int keyId) {
    return FileMetadata.deleteFileBuilder(SPEC).ofEqualityDeletes(1)
        .withPath(DATA + name + ".parquet").withFormat(FileFormat.PARQUET)
        .withPartitionPath("p=" + p).withFileSizeInBytes(700)
        .withMetrics(new Metrics(1L, null, Map.of(1, 1L), Map.of(1, 0L), null,
            Map.of(1, bound(keyId)), Map.of(1, bound(keyId))))
        .build();
  }

  static DeleteFile equalityDelete(String name, int p) {
    return FileMetadata.deleteFileBuilder(SPEC).ofEqualityDeletes(1)
        .withPath(DATA + name + ".parquet").withFormat(FileFormat.PARQUET)
        .withPartitionPath("p=" + p).withRecordCount(1).withFileSizeInBytes(700)
        .build();
  }

  static ByteBuffer bound(int value) {
    return Conversions.toByteBuffer(Types.IntegerType.get(), value);
  }

  // ── The table after the change ──

  static List<String> liveData(Table table) {
    List<String> files = new ArrayList<>();
    for (ManifestFile m : table.currentSnapshot().dataManifests(table.io())) {
      try (ManifestReader<DataFile> reader = ManifestFiles.read(m, table.io(), table.specs())) {
        for (DataFile f : reader) files.add(name(f.location()));
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
    files.sort(Comparator.naturalOrder());
    return files;
  }

  static List<String> liveDeletes(Table table) {
    List<String> files = new ArrayList<>();
    for (ManifestFile m : table.currentSnapshot().deleteManifests(table.io())) {
      try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(m, table.io(), table.specs())) {
        for (DeleteFile f : reader) files.add(name(f.location()));
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
    files.sort(Comparator.naturalOrder());
    return files;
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
