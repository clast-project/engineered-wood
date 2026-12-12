// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates expire-snapshots-vectors.json: what Iceberg Java's RemoveSnapshots (table.expireSnapshots()) keeps and
// deletes for each scenario below, in format versions 2 and 3. EngineeredWood replays the same steps
// (ExpireSnapshotsOracleTests) and must keep the same snapshots, refs, schemas and partition specs, delete the same
// files, and refuse what Java refuses, with the same message.
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" ExpireSnapshotsOracle.java > expire-snapshots-vectors.json
//
// (slf4j-api from the same Ivy cache; use ':' in place of ';' outside Windows.)
//
// Commits stamp snapshots with the wall clock, so after its steps each scenario rewrites the snapshots' timestamps to
// the ages it gives (in days before "now"), through TableMetadataParser, and commits that metadata. The snapshot log
// is given ascending timestamps a second apart, as Java requires; expiry does not read it. The vector records the
// rewritten timestamps and the instant just before the expiration was built, which EW pins as its clock.
//
// Every table is (id int, p int), partitioned by identity(p). Files are named; data files have 10 rows and every
// partition field of the current spec 1.
// A deleted file is described by what it is, not its path, since the two writers name manifests differently:
//   file:<name>                    a data, delete or Puffin file
//   manifest-list:<n>              the manifest list of the n-th snapshot (in commit order)
//   manifest:<content>:<files>     a manifest, by its content and the sorted names of every file it lists, each
//                                  with its entry's status (/A, /E or /D)
//   stats:<name>                   a statistics or partition statistics file

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;

public class ExpireSnapshotsOracle {
  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.required(2, "p", Types.IntegerType.get()));
  static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("p").build();
  static final String DATA = "file:/warehouse/db/data/";
  static final long DAY = 86_400_000L;

  static InMemoryCatalog catalog;
  static int tableCount;

  // ── Scenarios: steps (each serialized for EW to replay), snapshot ages, then the expiration ──

  record Step(String op, Map<String, Object> args) {
    String json() {
      var parts = new ArrayList<String>();
      parts.add("\"op\": " + q(op));
      for (var e : new TreeMap<>(args).entrySet()) parts.add(q(e.getKey()) + ": " + value(e.getValue()));
      return "{" + String.join(", ", parts) + "}";
    }
  }

  static Step step(String op, Object... kv) {
    var args = new HashMap<String, Object>();
    for (int i = 0; i < kv.length; i += 2) args.put((String) kv[i], kv[i + 1]);
    return new Step(op, args);
  }

  /** A fast append of data files, to main or a branch. */
  static Step appendTo(String branch, String... files) { return step("append", "branch", branch, "files", List.of(files)); }
  static Step append(String... files) { return appendTo("main", files); }
  static Step overwrite(List<String> delete, List<String> add) { return step("overwrite", "delete", delete, "add", add); }
  static Step delete(String... files) { return step("delete", "files", List.of(files)); }
  /** A row delta adding and removing position deletes: "name>data@puffin:offset" (a DV in v3, Parquet in v2). */
  static Step rowDelta(List<String> add, List<String> remove) { return step("rowDelta", "add", add, "remove", remove); }
  static Step branch(String name, int at) { return step("branch", "name", name, "at", at); }
  static Step tag(String name, int at) { return step("tag", "name", name, "at", at); }
  static Step rollback(int to) { return step("rollback", "to", to); }
  static Step retention(String ref, String setting, long value) { return step("retention", "ref", ref, "setting", setting, "value", value); }
  static Step property(String key, String value) { return step("property", "key", key, "value", value); }
  static Step stats(int snapshot, String name) { return step("stats", "snapshot", snapshot, "name", name); }
  static Step partitionStats(int snapshot, String name) { return step("partitionStats", "snapshot", snapshot, "name", name); }
  static Step addColumn(String name) { return step("addColumn", "name", name); }
  static Step addPartitionField(String name) { return step("addPartitionField", "name", name); }

  record Expire(Double olderThanDays, Integer retainLast, List<Integer> ids, String cleanupLevel, boolean cleanMetadata) {
    String json() {
      return "{\"olderThanDays\": " + olderThanDays + ", \"retainLast\": " + retainLast + ", \"ids\": " + ids
          + ", \"cleanupLevel\": " + q(cleanupLevel) + ", \"cleanExpiredMetadata\": " + cleanMetadata + "}";
    }
  }

  static Expire defaults() { return new Expire(null, null, List.of(), null, false); }

  record Scenario(String name, int minVersion, int maxVersion, List<Step> steps, double[] ages, Expire expire) { }

  static List<Scenario> scenarios() {
    var all = new ArrayList<Scenario>();
    // No calls: the defaults (5 days, keep 1) apply.
    all.add(new Scenario("defaults", 2, 3,
        List.of(append("f1"), append("f2"), append("f3"), append("f4")),
        new double[] {10, 6, 4, 1}, defaults()));
    // The table's properties replace Java's defaults.
    all.add(new Scenario("table-properties", 2, 3,
        List.of(append("f1"), append("f2"), append("f3"), append("f4"),
            property("history.expire.max-snapshot-age-ms", Long.toString(2 * DAY)),
            property("history.expire.min-snapshots-to-keep", "3")),
        new double[] {10, 6, 4, 1}, defaults()));
    // retainLast counts along each branch: main s0 <- s1 <- s2 <- s4, b s0 <- s1 <- s3.
    all.add(new Scenario("retain-last-branches", 2, 3,
        List.of(append("f1"), append("f2"), branch("b", 1), append("f3"), appendTo("b", "f4"), append("f5")),
        new double[] {20, 19, 18, 17, 16}, new Expire(0.0, 2, List.of(), null, false)));
    // A branch's own settings win over the builder's.
    all.add(new Scenario("branch-own-retention", 2, 3,
        List.of(append("f1"), append("f2"), append("f3"), branch("b", 0), appendTo("b", "f4"), appendTo("b", "f5"),
            retention("b", "min-snapshots-to-keep", 3), retention("main", "max-snapshot-age-ms", 21 * DAY)),
        new double[] {30, 20, 10, 25, 15}, new Expire(0.0, 1, List.of(), null, false)));
    // Refs past their age go (main never does), by their own setting or the table's.
    all.add(new Scenario("ref-ageing", 2, 3,
        List.of(append("f1"), append("f2"), append("f3"), tag("old-tag", 0), tag("young-tag", 1), tag("plain-tag", 1),
            retention("old-tag", "max-ref-age-ms", 5 * DAY), retention("young-tag", "max-ref-age-ms", 50 * DAY),
            retention("main", "max-ref-age-ms", 1),
            property("history.expire.max-ref-age-ms", Long.toString(3 * DAY))),
        new double[] {10, 9, 8}, defaults()));
    // After a rollback, s2 is on no branch: the default cutoff alone decides it. s3 (old, rolled back too) goes.
    all.add(new Scenario("unreferenced", 2, 3,
        List.of(append("f1"), append("f2"), append("f3"), append("f4"), rollback(1), append("f5")),
        new double[] {10, 9, 1, 7, 0.5}, new Expire(null, 10, List.of(), null, false)));
    // An explicit id expires inside the retention window.
    all.add(new Scenario("explicit-id", 2, 3,
        List.of(append("f1"), append("f2"), append("f3")),
        new double[] {1, 1, 0}, new Expire(null, null, List.of(1), null, false)));
    // An aged-out tag does not protect its snapshot from an explicit id.
    all.add(new Scenario("explicit-id-aged-tag", 2, 3,
        List.of(append("f1"), append("f2"), append("f3"), tag("kept", 1), tag("aged", 0),
            retention("aged", "max-ref-age-ms", DAY)),
        new double[] {10, 9, 0}, new Expire(null, null, List.of(0), null, false)));
    // A kept tag does.
    all.add(new Scenario("explicit-id-refused", 2, 3,
        List.of(append("f1"), append("f2"), append("f3"), tag("kept", 1)),
        new double[] {10, 9, 0}, new Expire(null, null, List.of(1), null, false)));
    // Statistics and partition statistics files of expired snapshots are deleted; kept snapshots' stay.
    all.add(new Scenario("statistics", 2, 3,
        List.of(append("f1"), append("f2"), append("f3"), stats(0, "stats-0.puffin"), stats(2, "stats-2.puffin"),
            partitionStats(1, "pstats-1.parquet"), partitionStats(2, "pstats-2.parquet")),
        new double[] {10, 9, 0}, defaults()));
    // Data files only expired snapshots list as live are deleted.
    all.add(new Scenario("overwrite-and-delete", 2, 3,
        List.of(append("f1", "f2"), overwrite(List.of("f1"), List.of("f3")), delete("f2"), append("f4")),
        new double[] {10, 9, 8, 0}, defaults()));
    // The same, by explicit ids, which Java cleans up by reachability rather than incrementally.
    all.add(new Scenario("overwrite-and-delete-ids", 2, 3,
        List.of(append("f1", "f2"), overwrite(List.of("f1"), List.of("f3")), delete("f2"), append("f4")),
        new double[] {10, 9, 8, 0}, new Expire(null, null, List.of(0, 1, 2), null, false)));
    // At METADATA_ONLY the data files stay.
    all.add(new Scenario("metadata-only", 2, 3,
        List.of(append("f1", "f2"), overwrite(List.of("f1"), List.of("f3")), delete("f2"), append("f4")),
        new double[] {10, 9, 8, 0}, new Expire(null, null, List.of(), "METADATA_ONLY", false)));
    // A replaced position delete (a DV in v3) is deleted with the snapshot that last listed it.
    all.add(new Scenario("position-deletes", 2, 3,
        List.of(append("f1", "f2"), rowDelta(List.of("d1>f1@d1:4"), List.of()),
            rowDelta(List.of("d2>f1@d2:4"), List.of("d1>f1@d1:4")), append("f3")),
        new double[] {10, 9, 8, 0}, defaults()));
    // Two DVs in one Puffin file: one replaced, so expired; the other still live, so the file stays.
    all.add(new Scenario("shared-puffin-kept", 3, 3,
        List.of(append("f1", "f2"), rowDelta(List.of("a>f1@shared:4", "b>f2@shared:48"), List.of()),
            rowDelta(List.of("c>f1@other:4"), List.of("a>f1@shared:4")), append("f3")),
        new double[] {10, 9, 8, 0}, defaults()));
    // As shared-puffin-kept, by explicit ids: Java's reachable cleanup keeps the file.
    all.add(new Scenario("shared-puffin-kept-ids", 3, 3,
        List.of(append("f1", "f2"), rowDelta(List.of("a>f1@shared:4", "b>f2@shared:48"), List.of()),
            rowDelta(List.of("c>f1@other:4"), List.of("a>f1@shared:4")), append("f3")),
        new double[] {10, 9, 8, 0}, new Expire(null, null, List.of(0, 1, 2), null, false)));
    // Both replaced: the shared file goes, once.
    all.add(new Scenario("shared-puffin-expired", 3, 3,
        List.of(append("f1", "f2"), rowDelta(List.of("a>f1@shared:4", "b>f2@shared:48"), List.of()),
            rowDelta(List.of("c>f1@other:4", "d>f2@other:48"), List.of("a>f1@shared:4", "b>f2@shared:48")),
            append("f3")),
        new double[] {10, 9, 8, 0}, defaults()));
    // cleanExpiredMetadata drops the schema and spec only expired snapshots used. The last commit merges, so it drops
    // the spec-0 manifest that holds f1 only as deleted.
    all.add(new Scenario("clean-expired-metadata", 2, 3,
        List.of(append("f1"), addColumn("x"), addPartitionField("id"), append("f2"), delete("f1"),
            overwrite(List.of(), List.of("f3"))),
        new double[] {10, 9, 8, 0}, new Expire(null, null, List.of(), null, true)));
    // A branch's walk stops at its first snapshot past both limits, whatever comes before it.
    all.add(new Scenario("walk-stops", 2, 3,
        List.of(append("f1"), branch("b", 0), appendTo("b", "f2"), appendTo("b", "f3"), appendTo("b", "f4"), append("f5")),
        new double[] {10, 1, 9, 0, 0.5}, defaults()));
    // gc.enabled=false refuses.
    all.add(new Scenario("gc-disabled", 2, 3,
        List.of(append("f1"), append("f2"), property("gc.enabled", "false")),
        new double[] {10, 0}, defaults()));
    return all;
  }

  public static void main(String[] args) throws Exception {
    catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    catalog.createNamespace(Namespace.of("db"));

    List<String> vectors = new ArrayList<>();
    for (int version = 2; version <= 3; version++) {
      for (Scenario s : scenarios()) {
        if (version < s.minVersion() || version > s.maxVersion()) continue;
        vectors.add(run(version, s));
      }
    }
    System.out.println("[\n  " + String.join(",\n  ", vectors) + "\n]");
  }

  static String run(int version, Scenario scenario) throws Exception {
    Table table = catalog.createTable(
        TableIdentifier.of("db", "t" + (tableCount++)), SCHEMA, SPEC, Map.of("format-version", Integer.toString(version)));
    List<Long> ids = new ArrayList<>();
    for (Step step : scenario.steps()) {
      apply(table, version, step, ids);
      table.refresh();
      for (Snapshot s : table.snapshots()) if (!ids.contains(s.snapshotId())) ids.add(s.snapshotId());
    }
    if (ids.size() != scenario.ages().length) throw new IllegalStateException(scenario.name() + ": " + ids.size() + " snapshots");

    // Give each snapshot its age.
    long anchor = System.currentTimeMillis();
    TableOperations ops = ((HasTableOperations) table).operations();
    TableMetadata base = ops.current();
    var mapper = new ObjectMapper();
    var node = (ObjectNode) mapper.readTree(TableMetadataParser.toJson(base));
    long[] timestamps = new long[ids.size()];
    for (var s : (ArrayNode) node.get("snapshots")) {
      int ordinal = ids.indexOf(s.get("snapshot-id").asLong());
      timestamps[ordinal] = anchor - (long) (scenario.ages()[ordinal] * DAY);
      ((ObjectNode) s).put("timestamp-ms", timestamps[ordinal]);
    }
    var log = (ArrayNode) node.get("snapshot-log");
    for (int i = 0; i < log.size(); i++) ((ObjectNode) log.get(i)).put("timestamp-ms", anchor - (log.size() - i) * 1000L);
    ops.commit(base, TableMetadataParser.fromJson(base.metadataFileLocation(), node));
    table.refresh();

    // What each file is, before anything is deleted.
    Map<String, String> describe = new HashMap<>();
    for (int i = 0; i < ids.size(); i++) {
      Snapshot s = table.snapshot(ids.get(i));
      describe.put(s.manifestListLocation(), "manifest-list:" + i);
      for (ManifestFile m : s.allManifests(table.io())) describe.put(m.path(), describeManifest(table, m));
    }
    for (var f : table.statisticsFiles()) describe.put(f.path(), "stats:" + name(f.path()));
    for (var f : table.partitionStatisticsFiles()) describe.put(f.path(), "stats:" + name(f.path()));

    var sb = new StringBuilder("{");
    sb.append("\"formatVersion\": ").append(version);
    sb.append(", \"scenario\": ").append(q(scenario.name()));
    List<String> steps = new ArrayList<>();
    for (Step step : scenario.steps()) steps.add(step.json());
    sb.append(", \"steps\": [").append(String.join(", ", steps)).append("]");
    List<String> ts = new ArrayList<>();
    for (long t : timestamps) ts.add(Long.toString(t));
    sb.append(", \"timestamps\": [").append(String.join(", ", ts)).append("]");
    sb.append(", \"refsBefore\": ").append(refs(table, ids));
    // Each snapshot's manifests, with their specs: the replay must build the same table.
    List<String> lists = new ArrayList<>();
    for (long id : ids) {
      List<String> manifests = new ArrayList<>();
      for (ManifestFile m : table.snapshot(id).allManifests(table.io()))
        manifests.add(q(m.partitionSpecId() + "|" + describe.get(m.path())));
      Collections.sort(manifests);
      lists.add("[" + String.join(", ", manifests) + "]");
    }
    sb.append(", \"manifests\": [").append(String.join(", ", lists)).append("]");
    sb.append(", \"expire\": ").append(scenario.expire().json());

    // The expiration.
    List<String> deleted = Collections.synchronizedList(new ArrayList<>());
    long now = System.currentTimeMillis();
    String error = null;
    try {
      ExpireSnapshots expire = table.expireSnapshots().deleteWith(deleted::add);
      Expire e = scenario.expire();
      if (e.olderThanDays() != null) expire.expireOlderThan(now - (long) (e.olderThanDays() * DAY));
      if (e.retainLast() != null) expire.retainLast(e.retainLast());
      for (int id : e.ids()) expire.expireSnapshotId(ids.get(id));
      if (e.cleanupLevel() != null) expire.cleanupLevel(ExpireSnapshots.CleanupLevel.valueOf(e.cleanupLevel()));
      if (e.cleanMetadata()) expire.cleanExpiredMetadata(true);
      expire.commit();
    } catch (RuntimeException ex) {
      error = ex.getMessage();
    }
    table.refresh();
    sb.append(", \"now\": ").append(now);
    sb.append(", \"error\": ").append(q(error));

    List<Integer> kept = new ArrayList<>();
    for (Snapshot s : table.snapshots()) kept.add(ids.indexOf(s.snapshotId()));
    Collections.sort(kept);
    sb.append(", \"kept\": ").append(kept);
    sb.append(", \"refs\": ").append(refs(table, ids));
    List<Integer> schemas = new ArrayList<>(table.schemas().keySet());
    Collections.sort(schemas);
    List<Integer> specs = new ArrayList<>(table.specs().keySet());
    Collections.sort(specs);
    sb.append(", \"schemas\": ").append(schemas).append(", \"specs\": ").append(specs);
    List<String> files = new ArrayList<>();
    for (String path : deleted) files.add(q(describe.getOrDefault(path, "file:" + name(path))));
    Collections.sort(files);
    sb.append(", \"deleted\": [").append(String.join(", ", files)).append("]");

    // Deleted files a kept snapshot still lists as live: a table Java's cleanup broke.
    var live = new java.util.HashSet<String>();
    for (Snapshot s : table.snapshots()) {
      for (ManifestFile m : s.allManifests(table.io())) {
        try {
          if (m.content() == org.apache.iceberg.ManifestContent.DATA) {
            try (ManifestReader<DataFile> reader = ManifestFiles.read(m, table.io(), table.specs())) {
              for (DataFile f : reader) live.add(f.location());
            }
          } else {
            try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(m, table.io(), table.specs())) {
              for (DeleteFile f : reader) live.add(f.location());
            }
          }
        } catch (java.io.IOException e) {
          throw new java.io.UncheckedIOException(e);
        }
      }
    }
    List<String> broken = new ArrayList<>();
    for (String path : deleted) if (live.contains(path)) broken.add(q(name(path)));
    Collections.sort(broken);
    sb.append(", \"deletedButLive\": [").append(String.join(", ", broken)).append("]");
    return sb.append("}").toString();
  }

  static void apply(Table table, int version, Step step, List<Long> ids) {
    var a = step.args();
    switch (step.op()) {
      case "append" -> {
        var append = table.newFastAppend();
        for (Object f : (List<?>) a.get("files")) append.appendFile(data(table, (String) f));
        String branch = (String) a.get("branch");
        if (!branch.equals("main")) append.toBranch(branch);
        append.commit();
      }
      case "overwrite" -> {
        var overwrite = table.newOverwrite();
        for (Object f : (List<?>) a.get("delete")) overwrite.deleteFile(data(table, (String) f));
        for (Object f : (List<?>) a.get("add")) overwrite.addFile(data(table, (String) f));
        overwrite.commit();
      }
      case "delete" -> {
        var delete = table.newDelete();
        // By path: a file written under an earlier spec is not the current spec's.
        for (Object f : (List<?>) a.get("files")) delete.deleteFile(DATA + f + ".parquet");
        delete.commit();
      }
      case "rowDelta" -> {
        // From the current snapshot, so the DV being replaced is not taken for a concurrent one.
        var delta = table.newRowDelta().validateFromSnapshot(table.currentSnapshot().snapshotId());
        for (Object d : (List<?>) a.get("add")) delta.addDeletes(positionDelete(version, (String) d));
        for (Object d : (List<?>) a.get("remove")) delta.removeDeletes(positionDelete(version, (String) d));
        delta.commit();
      }
      case "branch" -> table.manageSnapshots().createBranch((String) a.get("name"), ids.get((Integer) a.get("at"))).commit();
      case "tag" -> table.manageSnapshots().createTag((String) a.get("name"), ids.get((Integer) a.get("at"))).commit();
      case "rollback" -> table.manageSnapshots().rollbackTo(ids.get((Integer) a.get("to"))).commit();
      case "retention" -> {
        String ref = (String) a.get("ref");
        long value = ((Number) a.get("value")).longValue();
        switch ((String) a.get("setting")) {
          case "min-snapshots-to-keep" -> table.manageSnapshots().setMinSnapshotsToKeep(ref, (int) value).commit();
          case "max-snapshot-age-ms" -> table.manageSnapshots().setMaxSnapshotAgeMs(ref, value).commit();
          case "max-ref-age-ms" -> table.manageSnapshots().setMaxRefAgeMs(ref, value).commit();
          default -> throw new IllegalArgumentException((String) a.get("setting"));
        }
      }
      case "property" -> table.updateProperties().set((String) a.get("key"), (String) a.get("value")).commit();
      case "stats" -> table.updateStatistics().setStatistics(new GenericStatisticsFile(
          ids.get((Integer) a.get("snapshot")), DATA.replace("data/", "metadata/") + a.get("name"), 100, 20, List.of())).commit();
      case "partitionStats" -> table.updatePartitionStatistics().setPartitionStatistics(
          ImmutableGenericPartitionStatisticsFile.builder().snapshotId(ids.get((Integer) a.get("snapshot")))
              .path(DATA.replace("data/", "metadata/") + a.get("name")).fileSizeInBytes(50).build()).commit();
      case "addColumn" -> table.updateSchema().addColumn((String) a.get("name"), Types.IntegerType.get()).commit();
      case "addPartitionField" -> table.updateSpec().addField((String) a.get("name")).commit();
      default -> throw new IllegalArgumentException(step.op());
    }
  }

  static String refs(Table table, List<Long> ids) {
    List<String> parts = new ArrayList<>();
    for (var e : new TreeMap<>(table.refs()).entrySet()) {
      SnapshotRef r = e.getValue();
      parts.add(q(e.getKey()) + ": {\"snapshot\": " + ids.indexOf(r.snapshotId())
          + ", \"type\": " + q(r.isBranch() ? "branch" : "tag")
          + ", \"minSnapshotsToKeep\": " + r.minSnapshotsToKeep()
          + ", \"maxSnapshotAgeMs\": " + r.maxSnapshotAgeMs()
          + ", \"maxRefAgeMs\": " + r.maxRefAgeMs() + "}");
    }
    return "{" + String.join(", ", parts) + "}";
  }

  static String describeManifest(Table table, ManifestFile m) {
    List<String> names = new ArrayList<>();
    try {
      if (m.content() == org.apache.iceberg.ManifestContent.DATA) {
        try (ManifestReader<DataFile> reader = ManifestFiles.read(m, table.io(), table.specs())) {
          for (Object e : entriesOf(reader)) names.add(name(((ContentFile<?>) call(e, "file")).location()) + status(e));
        }
      } else {
        try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(m, table.io(), table.specs())) {
          for (Object e : entriesOf(reader)) {
            var f = (DeleteFile) call(e, "file");
            names.add(name(f.location()) + (f.contentOffset() != null ? "#" + f.contentOffset() : "") + status(e));
          }
        }
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    Collections.sort(names);
    return "manifest:" + m.content().name().toLowerCase() + ":" + String.join(",", names);
  }

  /** "/A", "/E" or "/D": the entry's status. */
  static String status(Object entry) {
    return "/" + call(entry, "status").toString().charAt(0);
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

  /** A data file with 10 rows, every partition field 1, in the table's current spec. */
  static DataFile data(Table table, String name) {
    List<String> path = new ArrayList<>();
    for (var field : table.spec().fields()) path.add(field.name() + "=1");
    return DataFiles.builder(table.spec())
        .withPath(DATA + name + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(1010)
        .withPartitionPath(String.join("/", path))
        .withMetrics(new Metrics(10L, null, Map.of(1, 10L, 2, 10L), Map.of(1, 0L, 2, 0L), null,
            Map.of(1, bound(1), 2, bound(1)), Map.of(1, bound(10), 2, bound(1))))
        .build();
  }

  /**
   * "name>data@file:offset": two deleted positions of the data file. In v3 a deletion vector at that offset of
   * file.puffin (44 bytes); in v2 a Parquet position delete file named after the delete.
   */
  static DeleteFile positionDelete(int version, String spec) {
    String name = spec.substring(0, spec.indexOf('>'));
    String dataFile = spec.substring(spec.indexOf('>') + 1, spec.indexOf('@'));
    String file = spec.substring(spec.indexOf('@') + 1, spec.indexOf(':'));
    long offset = Long.parseLong(spec.substring(spec.indexOf(':') + 1));
    var builder = FileMetadata.deleteFileBuilder(SPEC).ofPositionDeletes()
        .withPartitionPath("p=1")
        .withRecordCount(2)
        .withReferencedDataFile(DATA + dataFile + ".parquet");
    if (version >= 3) {
      return builder.withPath(DATA + file + ".puffin").withFormat(FileFormat.PUFFIN)
          .withFileSizeInBytes(500).withContentOffset(offset).withContentSizeInBytes(44).build();
    }
    return builder.withPath(DATA + "pos-" + name + ".parquet").withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(600).build();
  }

  static ByteBuffer bound(int value) {
    return Conversions.toByteBuffer(Types.IntegerType.get(), value);
  }

  static String name(String location) {
    return location.substring(location.lastIndexOf('/') + 1);
  }

  // ── JSON ──

  static String value(Object v) {
    if (v instanceof String s) return q(s);
    if (v instanceof List<?> l) {
      List<String> parts = new ArrayList<>();
      for (Object o : l) parts.add(value(o));
      return "[" + String.join(", ", parts) + "]";
    }
    return String.valueOf(v);
  }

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
}
