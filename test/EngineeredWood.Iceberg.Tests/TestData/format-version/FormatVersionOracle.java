// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates format-version-vectors.json: what Iceberg Java does with a table's format version and its reserved
// properties when a table is created, when its properties are updated, and when it is upgraded.
// EngineeredWood's catalogs, PropertiesUpdate and TableMetadata.UpgradeFormatVersion replay the same cases
// (Catalog/FormatVersionTests).
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" FormatVersionOracle.java > format-version-vectors.json
//
// (slf4j-api from the same Ivy cache; use ':' in place of ';' outside Windows.)
//
// Cases:
//   - "create": InMemoryCatalog.createTable with "properties"; records the table's format version and stored
//     properties, or the exception.
//   - "update": a table created at "from", then UpdateProperties with "set" and "remove"; records the same.
//   - "upgrade": TableMetadata.buildFrom(v"from").upgradeFormatVersion("to").
//   - "upgrade_loaded": metadata JSON of a v"from" table that carries a "next-row-id" (meaningless below v3), read with
//     TableMetadataParser and upgraded to "to"; records the version and next-row-id Java gives it.
//   - "load_v1": metadata JSON with v1's singular schema / partition-spec (as older writers wrote it) read with
//     TableMetadataParser; records the schemas, specs, default ids and last-partition-id Java reads, or the exception.
//   - "lineage": a table created at "from" gets an append of 5 rows, is upgraded by setting format-version to "to",
//     then gets an append of 3 rows; records each snapshot's first-row-id and added-rows, and next-row-id.

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;

public class FormatVersionOracle {
  static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
  static final List<String> out = new ArrayList<>();
  static InMemoryCatalog catalog;
  static int tableCount;

  interface Run { TableMetadata run() throws Exception; }

  public static void main(String[] args) throws Exception {
    catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    catalog.createNamespace(Namespace.of("db"));

    // -- Create --
    create(Map.of());
    // "3\u0000": .NET's int.TryParse ignores trailing NULs; Java's parseInt does not.
    for (String v : new String[] {"1", "2", "3", "4", "0", "-1", "+3", "03", "x", " 3", "3 ", "3.0", "", "99999999999",
        "3\u0000", "3\u0000\u0000", "\u00003", "-", "+"})
      create(Map.of("format-version", v, "k", "v"));
    for (String reserved : new TreeMap<String, String>(toMap(TableProperties.RESERVED_PROPERTIES)).keySet())
      if (!reserved.equals("format-version")) create(Map.of(reserved, "7", "k", "v"));
    create(Map.of("write.parquet.compression-codec", "snappy"));
    create(Map.of("format-version", "3", "uuid", "u", "current-snapshot-id", "5", "write.parquet.compression-codec", "gzip"));

    // -- Update --
    for (String from : new String[] {"1", "2", "3"}) {
      for (String to : new String[] {"1", "2", "3", "4", "0", "x", "", "3\u0000"}) update(from, Map.of("format-version", to, "a", "b"), List.of());
      update(from, Map.of("uuid", "u", "snapshot-count", "9", "a", "b"), List.of());
      update(from, Map.of(), List.of("format-version"));
      update(from, Map.of(), List.of("write.parquet.compression-codec", "absent"));
      update(from, Map.of("a", "b"), List.of("a"));
    }

    // -- Upgrade --
    for (int from = 1; from <= 3; from++)
      for (int to = 0; to <= 4; to++) upgrade(from, to);
    for (int from = 1; from <= 2; from++)
      for (int to = from; to <= 3; to++) upgradeLoaded(from, to);

    // -- v1 metadata with only the singular schema / partition-spec --
    String schema = "{\"type\":\"struct\",\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"int\"},{\"id\":2,\"name\":\"p\",\"required\":false,\"type\":\"int\"}]}";
    String head = "\"table-uuid\":\"f2421770-dd06-4eff-b004-b1a4f73a0468\",\"location\":\"file:/t\",\"last-updated-ms\":1,";
    loadV1("{\"format-version\":1," + head + "\"last-column-id\":2,\"schema\":" + schema + ",\"partition-spec\":[{\"name\":\"p\",\"transform\":\"identity\",\"source-id\":2,\"field-id\":1000}],\"properties\":{},\"snapshots\":[]}");
    loadV1("{\"format-version\":1," + head + "\"last-column-id\":2,\"schema\":" + schema + ",\"partition-spec\":[{\"name\":\"p\",\"transform\":\"identity\",\"source-id\":2},{\"name\":\"b\",\"transform\":\"bucket[2]\",\"source-id\":1}]}");
    loadV1("{\"format-version\":1," + head + "\"last-column-id\":2,\"schema\":" + schema + ",\"partition-spec\":[]}");
    loadV1("{\"format-version\":1," + head + "\"last-column-id\":2,\"schema\":" + schema.replace("{\"type\":\"struct\",", "{\"type\":\"struct\",\"schema-id\":5,") + ",\"partition-spec\":[]}");
    loadV1("{\"format-version\":1," + head + "\"schema\":" + schema + ",\"partition-spec\":[]}");
    loadV1("{\"format-version\":1," + head + "\"last-column-id\":2,\"schema\":" + schema + ",\"schemas\":[" + schema.replace("{\"type\":\"struct\",", "{\"type\":\"struct\",\"schema-id\":0,") + "],\"partition-spec\":[]}");
    loadV1("{\"format-version\":1," + head + "\"last-column-id\":2,\"schema\":" + schema + ",\"partition-spec\":[],\"partition-specs\":[{\"spec-id\":3,\"fields\":[]}]}");
    loadV1("{\"format-version\":2," + head + "\"last-sequence-number\":0,\"last-column-id\":2,\"schema\":" + schema + ",\"partition-spec\":[]}");
    loadV1("{\"format-version\":1,\"location\":\"file:/t\",\"last-updated-ms\":1,\"last-column-id\":2,\"schema\":" + schema + ",\"partition-spec\":[]}");

    // -- Lineage across an upgrade --
    lineage("1", "3");
    lineage("2", "3");
    lineage("1", "2");

    System.out.println("{\n  \"generator\": \"FormatVersionOracle.java\",\n  \"iceberg_version\": \""
        + org.apache.iceberg.IcebergBuild.version() + "\",\n  \"java_version\": \"" + System.getProperty("java.version")
        + "\",\n  \"reserved_properties\": " + strings(new ArrayList<>(new TreeMap<String, String>(toMap(TableProperties.RESERVED_PROPERTIES)).keySet()))
        + ",\n  \"cases\": [\n    " + String.join(",\n    ", out) + "\n  ]\n}");
  }

  static Map<String, String> toMap(java.util.Set<String> keys) {
    Map<String, String> m = new LinkedHashMap<>();
    for (String k : keys) m.put(k, k);
    return m;
  }

  static Table newTable(Map<String, String> properties) {
    return catalog.createTable(TableIdentifier.of("db", "t" + (tableCount++)), SCHEMA, PartitionSpec.unpartitioned(), properties);
  }

  static TableMetadata current(Table t) {
    return ((HasTableOperations) t).operations().refresh();
  }

  static void create(Map<String, String> properties) {
    record("{\"op\": \"create\", \"properties\": " + map(properties), () -> current(newTable(properties)));
  }

  static void update(String from, Map<String, String> set, List<String> remove) {
    record("{\"op\": \"update\", \"from\": " + from + ", \"set\": " + map(set) + ", \"remove\": " + strings(remove), () -> {
      Table t = newTable(Map.of("format-version", from));
      UpdateProperties update = t.updateProperties();
      for (Map.Entry<String, String> e : new TreeMap<>(set).entrySet()) update.set(e.getKey(), e.getValue());
      for (String k : remove) update.remove(k);
      update.commit();
      return current(t);
    });
  }

  static void upgrade(int from, int to) {
    record("{\"op\": \"upgrade\", \"from\": " + from + ", \"to\": " + to, () -> {
      TableMetadata base = TableMetadata.newTableMetadata(
          SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), "file:/t", Map.of("format-version", "" + from));
      return TableMetadata.buildFrom(base).upgradeFormatVersion(to).build();
    });
  }

  static final String STALE_METADATA = "{\"format-version\":%d,\"table-uuid\":\"f2421770-dd06-4eff-b004-b1a4f73a0468\","
      + "\"location\":\"file:/t\",\"last-sequence-number\":0,\"last-updated-ms\":1,\"last-column-id\":1,\"current-schema-id\":0,"
      + "\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"int\"}]}],"
      + "\"default-spec-id\":0,\"partition-specs\":[{\"spec-id\":0,\"fields\":[]}],\"last-partition-id\":999,"
      + "\"default-sort-order-id\":0,\"sort-orders\":[{\"order-id\":0,\"fields\":[]}],\"properties\":{},"
      + "\"current-snapshot-id\":null,\"next-row-id\":7,\"refs\":{},\"snapshots\":[],\"snapshot-log\":[],\"metadata-log\":[]}";

  static void loadV1(String json) {
    String head = "{\"op\": \"load_v1\", \"metadata\": " + quote(json);
    try {
      TableMetadata m = TableMetadataParser.fromJson(json);
      List<String> schemaIds = new ArrayList<>();
      for (org.apache.iceberg.Schema s : m.schemas()) schemaIds.add("" + s.schemaId());
      List<String> specs = new ArrayList<>();
      for (PartitionSpec spec : m.specs()) {
        List<String> fields = new ArrayList<>();
        for (org.apache.iceberg.PartitionField f : spec.fields())
          fields.add("{\"field-id\": " + f.fieldId() + ", \"name\": " + quote(f.name()) + ", \"source-id\": " + f.sourceId()
              + ", \"transform\": \"" + f.transform() + "\"}");
        specs.add("{\"spec-id\": " + spec.specId() + ", \"fields\": [" + String.join(", ", fields) + "]}");
      }
      out.add(head + ", \"uuid\": " + (m.uuid() == null ? "null" : quote(m.uuid())) + ", \"schema_ids\": [" + String.join(", ", schemaIds)
          + "], \"current_schema_id\": " + m.currentSchemaId() + ", \"specs\": [" + String.join(", ", specs) + "], \"default_spec_id\": "
          + m.defaultSpecId() + ", \"last_partition_id\": " + m.lastAssignedPartitionId() + ", \"sort_orders\": " + m.sortOrders().size()
          + ", \"default_sort_order_id\": " + m.defaultSortOrderId() + "}");
    } catch (Exception e) {
      out.add(head + ", \"error\": " + quote(e.getClass().getSimpleName() + ": " + e.getMessage()) + "}");
    }
  }

  static void upgradeLoaded(int from, int to) {
    String json = String.format(STALE_METADATA, from);
    out.add("{\"op\": \"upgrade_loaded\", \"from\": " + from + ", \"to\": " + to + ", \"metadata\": " + quote(json)
        + ", \"format_version\": " + TableMetadata.buildFrom(TableMetadataParser.fromJson(json)).upgradeFormatVersion(to).build().formatVersion()
        + ", \"next_row_id\": " + (to >= 3 ? TableMetadata.buildFrom(TableMetadataParser.fromJson(json)).upgradeFormatVersion(to).build().nextRowId() : null) + "}");
  }

  static void lineage(String from, String to) {
    Table t = newTable(Map.of("format-version", from));
    t.newFastAppend().appendFile(file("a", 5)).commit();
    t.updateProperties().set("format-version", to).commit();
    t.newFastAppend().appendFile(file("b", 3)).commit();
    TableMetadata m = current(t);
    List<String> snaps = new ArrayList<>();
    for (Snapshot s : m.snapshots())
      snaps.add("{\"first_row_id\": " + s.firstRowId() + ", \"added_rows\": " + s.addedRows() + "}");
    out.add("{\"op\": \"lineage\", \"from\": " + from + ", \"to\": " + to + ", \"format_version\": " + m.formatVersion()
        + ", \"next_row_id\": " + (m.formatVersion() >= 3 ? m.nextRowId() : null) + ", \"snapshots\": [" + String.join(", ", snaps) + "]}");
  }

  static org.apache.iceberg.DataFile file(String name, long rows) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath("file:/warehouse/db/data/" + name + ".parquet").withFileSizeInBytes(100).withRecordCount(rows).build();
  }

  static void record(String head, Run run) {
    try {
      TableMetadata m = run.run();
      out.add(head + ", \"format_version\": " + m.formatVersion() + ", \"stored\": " + map(m.properties())
          + ", \"next_row_id\": " + (m.formatVersion() >= 3 ? m.nextRowId() : null) + "}");
    } catch (Exception e) {
      out.add(head + ", \"error\": " + quote(e.getClass().getSimpleName() + ": " + e.getMessage()) + "}");
    }
  }

  static String map(Map<String, String> m) {
    List<String> parts = new ArrayList<>();
    for (Map.Entry<String, String> e : new TreeMap<>(m).entrySet()) parts.add(quote(e.getKey()) + ": " + quote(e.getValue()));
    return "{" + String.join(", ", parts) + "}";
  }

  static String strings(List<String> values) {
    List<String> parts = new ArrayList<>();
    for (String v : values) parts.add(quote(v));
    return "[" + String.join(", ", parts) + "]";
  }

  static String quote(String s) {
    StringBuilder out = new StringBuilder("\"");
    for (char c : s.toCharArray()) {
      if (c == '"' || c == '\\') out.append('\\').append(c);
      else if (c < 0x20) out.append(String.format("\\u%04x", (int) c));
      else out.append(c);
    }
    return out.append('"').toString();
  }
}
