// Records what Iceberg Java 1.12 sends to a REST catalog for each kind of commit: the metadata before and after, the
// updates (TableMetadata.changes(), or RESTSessionCatalog.createChanges for a create) and the requirements its client
// derives from them (UpdateRequirements). TableCommitDiffOracleTests checks that TableCommit.Diff(before, after)
// gives the same lists.
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" DiffOracle.java > rest-diff-vectors.json
//
// Snapshot ids come from a counter, so they are stable; uuids and timestamps are whatever the run makes.

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.MetadataUpdateParser;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.Transactions;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.UpdateRequirementParser;
import org.apache.iceberg.UpdateRequirements;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;

public class DiffOracle {
  static final FileIO IO = new InMemoryFileIO();
  static final ArrayNode CASES = JsonUtil.mapper().createArrayNode();

  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField.optional(2, "cat", Types.StringType.get()),
      Types.NestedField.optional(3, "ts", Types.TimestampType.withZone()));
  static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("cat").build();
  static final SortOrder ORDER = SortOrder.builderFor(SCHEMA).asc("id").build();

  /** A metastore that writes each commit to a file and reads it back, as BaseMetastoreTableOperations does. */
  static class Ops implements TableOperations {
    final String location;
    TableMetadata current;
    int version;
    long nextSnapshotId = 1000;
    final List<TableMetadata[]> commits = new ArrayList<>();

    Ops(String location) { this.location = location; }

    public TableMetadata current() { return current; }
    public TableMetadata refresh() { return current; }
    public void commit(TableMetadata base, TableMetadata metadata) {
      if (base != current) throw new CommitFailedException("stale base");
      commits.add(new TableMetadata[] {base, metadata});
      String file = location + "/metadata/" + String.format("%05d", ++version) + ".metadata.json";
      TableMetadataParser.overwrite(metadata, IO.newOutputFile(file));
      current = TableMetadataParser.read(IO, file);
    }
    public FileIO io() { return IO; }
    public String metadataFileLocation(String fileName) { return location + "/metadata/" + fileName; }
    public LocationProvider locationProvider() { return LocationProviders.locationsFor(location, current.properties()); }
    public long newSnapshotId() { return nextSnapshotId++; }
  }

  interface Step { void run() throws Exception; }

  static void record(String name, TableMetadata base, TableMetadata updated, List<MetadataUpdate> changes) throws Exception {
    ObjectNode c = CASES.addObject();
    c.put("name", name);
    if (base == null) c.putNull("base");
    else c.set("base", JsonUtil.mapper().readTree(TableMetadataParser.toJson(base)));
    c.set("updated", JsonUtil.mapper().readTree(TableMetadataParser.toJson(updated)));
    ArrayNode u = c.putArray("updates");
    for (MetadataUpdate m : changes) u.add(JsonUtil.mapper().readTree(MetadataUpdateParser.toJson(m)));
    List<UpdateRequirement> reqs = base == null ? UpdateRequirements.forCreateTable(changes)
        : UpdateRequirements.forUpdateTable(base, changes);
    ArrayNode r = c.putArray("requirements");
    for (UpdateRequirement q : reqs) r.add(JsonUtil.mapper().readTree(UpdateRequirementParser.toJson(q)));
  }

  /** Runs a step and records each commit it makes, as read back from the metastore. */
  static void step(String name, Ops ops, Step s) throws Exception {
    int before = ops.commits.size();
    TableMetadata base = ops.current();
    s.run();
    if (ops.commits.size() != before + 1) throw new IllegalStateException(name + ": expected one commit");
    TableMetadata updated = ops.commits.get(before)[1];
    record(name, base, ops.current(), updated.changes());
  }

  static DataFile file(Table t, String name, long rows, String partition) {
    DataFiles.Builder b = DataFiles.builder(t.spec()).withPath(t.location() + "/data/" + name + ".parquet")
        .withFileSizeInBytes(100).withRecordCount(rows).withFormat("PARQUET");
    if (partition != null) b.withPartitionPath(partition);
    return b.build();
  }

  @SuppressWarnings("unchecked")
  static List<MetadataUpdate> createChanges(TableMetadata staged) throws Exception {
    Method m = Class.forName("org.apache.iceberg.rest.RESTSessionCatalog").getDeclaredMethod("createChanges", TableMetadata.class);
    m.setAccessible(true);
    return (List<MetadataUpdate>) m.invoke(null, staged);
  }

  /** A create as Java's REST client sends it: the staged table's createChanges, then the transaction's own. */
  static void create(String name, Ops ops, TableMetadata staged, Step txnSteps, Transaction txn) throws Exception {
    if (txnSteps != null) txnSteps.run();
    txn.commitTransaction();
    TableMetadata committed = ops.commits.get(ops.commits.size() - 1)[1];
    List<MetadataUpdate> changes = new ArrayList<>(createChanges(staged));
    changes.addAll(committed.changes().subList(staged.changes().size(), committed.changes().size()));
    record(name, null, ops.current(), changes);
  }

  public static void main(String[] args) throws Exception {
    // ---- Creates ----
    for (int v : new int[] {1, 2, 3}) {
      Ops ops = new Ops("file:/w/create_v" + v);
      TableMetadata staged = TableMetadata.newTableMetadata(SCHEMA, SPEC, ORDER, ops.location,
          Map.of("format-version", String.valueOf(v), "owner", "probe"));
      create("create v" + v + " partitioned and sorted", ops, staged, null,
          Transactions.createTableTransaction("t", ops, staged));
    }
    {
      Ops ops = new Ops("file:/w/create_plain");
      TableMetadata staged = TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(),
          ops.location, Map.of());
      create("create unpartitioned and unsorted", ops, staged, null, Transactions.createTableTransaction("t", ops, staged));
    }
    for (int v : new int[] {2, 3}) {
      Ops ops = new Ops("file:/w/create_txn_v" + v);
      TableMetadata staged = TableMetadata.newTableMetadata(SCHEMA, SPEC, ORDER, ops.location, Map.of("format-version", String.valueOf(v)));
      Transaction txn = Transactions.createTableTransaction("t", ops, staged);
      create("create v" + v + " with an append", ops, staged,
          () -> txn.newFastAppend().appendFile(file(txn.table(), "a", 5, "cat=a")).commit(), txn);
    }

    // ---- A v1 table ----
    {
      Ops ops = new Ops("file:/w/v1");
      ops.commit(null, TableMetadata.newTableMetadata(SCHEMA, SPEC, ORDER, ops.location, Map.of("format-version", "1")));
      Table t = new BaseTable(ops, "v1");
      step("v1 append", ops, () -> t.newFastAppend().appendFile(file(t, "a", 5, "cat=a")).commit());
      step("v1 second append", ops, () -> t.newAppend().appendFile(file(t, "b", 3, "cat=b")).commit());
      step("v1 add column", ops, () -> t.updateSchema().addColumn("note", Types.StringType.get()).commit());
      step("v1 upgrade to v2", ops, () -> t.updateProperties().set("format-version", "2").commit());
    }

    // ---- The v2 sequence, upgraded to v3 along the way ----
    Ops ops = new Ops("file:/w/t");
    ops.commit(null, TableMetadata.newTableMetadata(SCHEMA, SPEC, ORDER, ops.location, Map.of("format-version", "2")));
    Table t = new BaseTable(ops, "t");

    step("first append", ops, () -> t.newFastAppend().appendFile(file(t, "a", 5, "cat=a")).commit());
    long s1 = t.currentSnapshot().snapshotId();
    step("merge append", ops, () -> t.newAppend().appendFile(file(t, "b", 3, "cat=b")).commit());
    long s2 = t.currentSnapshot().snapshotId();
    step("overwrite", ops, () -> t.newOverwrite().deleteFile(file(t, "a", 5, "cat=a")).addFile(file(t, "c", 4, "cat=a")).commit());
    step("delete by filter", ops, () -> t.newDelete().deleteFromRowFilter(Expressions.equal("cat", "b")).commit());
    step("add a column", ops, () -> t.updateSchema().addColumn("note", Types.StringType.get()).commit());
    step("drop that column again", ops, () -> t.updateSchema().deleteColumn("note").commit());
    step("add a column and an identifier field", ops,
        () -> t.updateSchema().addColumn("note2", Types.StringType.get()).setIdentifierFields("id").commit());
    step("add a partition field", ops, () -> t.updateSpec().addField(Expressions.bucket("id", 4)).commit());
    step("remove that partition field again", ops, () -> t.updateSpec().removeField(Expressions.bucket("id", 4)).commit());
    step("new sort order", ops, () -> t.replaceSortOrder().desc("ts").commit());
    step("back to an earlier sort order", ops, () -> t.replaceSortOrder().asc("id").commit());
    step("set properties", ops, () -> t.updateProperties().set("k1", "v1").set("k2", "v2").commit());
    step("set and remove properties", ops, () -> t.updateProperties().set("k3", "v3").remove("k1").commit());
    step("remove a property", ops, () -> t.updateProperties().remove("k2").commit());
    step("create a branch", ops, () -> t.manageSnapshots().createBranch("b1", s2)
        .setMinSnapshotsToKeep("b1", 2).setMaxSnapshotAgeMs("b1", 3600000L).commit());
    step("create a tag", ops, () -> t.manageSnapshots().createTag("t1", s1).setMaxRefAgeMs("t1", 86400000L).commit());
    step("append to a branch", ops, () -> t.newAppend().appendFile(file(t, "d", 2, "cat=d")).toBranch("b1").commit());
    long cur = t.currentSnapshot().snapshotId();
    step("set statistics", ops, () -> t.updateStatistics().setStatistics(
        new GenericStatisticsFile(cur, t.location() + "/metadata/stats.puffin", 100, 20,
            List.of(new GenericBlobMetadata("apache-datasketches-theta-v1", cur, 1, List.of(1), Map.of("ndv", "5"))))).commit());
    step("set partition statistics", ops, () -> t.updatePartitionStatistics().setPartitionStatistics(
        ImmutableGenericPartitionStatisticsFile.builder().snapshotId(cur).path(t.location() + "/metadata/p.parquet")
            .fileSizeInBytes(10).build()).commit());
    step("remove statistics", ops, () -> t.updateStatistics().removeStatistics(cur).commit());
    step("roll back main", ops, () -> t.manageSnapshots().rollbackTo(s2).commit());
    step("remove a tag", ops, () -> t.manageSnapshots().removeTag("t1").commit());
    step("expire one snapshot", ops, () -> t.expireSnapshots().expireSnapshotId(s1).cleanExpiredFiles(false).commit());
    step("expire with metadata cleanup", ops,
        () -> t.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1000).retainLast(1)
            .cleanExpiredMetadata(true).cleanExpiredFiles(false).commit());
    step("remove a branch", ops, () -> t.manageSnapshots().removeBranch("b1").commit());
    step("append and set a property in one transaction", ops, () -> {
      Transaction txn = t.newTransaction();
      txn.newFastAppend().appendFile(file(txn.table(), "e", 1, "cat=e")).commit();
      txn.updateProperties().set("k4", "v4").commit();
      txn.commitTransaction();
    });
    step("upgrade to v3", ops, () -> t.updateProperties().set("format-version", "3").commit());
    step("v3 append", ops, () -> t.newFastAppend().appendFile(file(t, "f", 7, "cat=f")).commit());
    step("second v3 append", ops, () -> t.newFastAppend().appendFile(file(t, "g", 2, "cat=g")).commit());
    step("set location", ops, () -> t.updateLocation().setLocation("file:/w/t2").commit());
    step("two appends in one transaction", ops, () -> {
      Transaction txn = t.newTransaction();
      txn.newFastAppend().appendFile(file(txn.table(), "h", 1, "cat=h")).commit();
      txn.newFastAppend().appendFile(file(txn.table(), "i", 1, "cat=i")).commit();
      txn.commitTransaction();
    });
    long parent = t.currentSnapshot().parentId();
    step("create a short-lived tag", ops, () -> t.manageSnapshots().createTag("old", parent).setMaxRefAgeMs("old", 1L).commit());
    Thread.sleep(20);
    step("expire an aged-out tag and its snapshot", ops,
        () -> t.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1000).retainLast(1).cleanExpiredFiles(false).commit());

    ObjectNode root = JsonUtil.mapper().createObjectNode();
    root.put("generator", "DiffOracle.java");
    root.put("iceberg_version", org.apache.iceberg.IcebergBuild.version());
    root.set("cases", CASES);
    System.out.print(JsonUtil.mapper().writerWithDefaultPrettyPrinter().writeValueAsString(root));
  }
}
