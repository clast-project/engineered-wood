// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates partition-evolution-vectors.json: what Iceberg Java's UpdatePartitionSpec does to a table's partition specs.
// EngineeredWood's PartitionSpecUpdate replays the same cases (PartitionEvolutionTests).
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" PartitionEvolutionOracle.java > partition-evolution-vectors.json
//
// (slf4j-api from the same Ivy cache; use ':' in place of ';' outside Windows.)
//
// Every case creates a table of "format_version" with the schema SCHEMA and the spec named "initial" (built with
// PartitionSpec.Builder, whose default names are col, col_bucket, col_trunc, col_year, ...), records the spec the
// catalog gave it, then commits each of "commits": a list of operations applied in one UpdatePartitionSpec. It records
// the table's specs, default spec id and last-partition-id, or the exception.
//
// Operations: {"op": "add", "source", "transform", "name"?} (addField(name, term)), {"op": "remove", "name"}
// (removeField(name)), {"op": "remove_term", "source", "transform"} (removeField(term)), {"op": "rename", "from",
// "to"}, {"op": "non_default"} (addNonDefaultSpec). A commit of {"op": "schema_delete", "name"} or {"op": "schema_add",
// "name", "type"} operations is an UpdateSchema commit instead (deleteColumn, addColumn). A transform is Java's string form: identity, bucket[N],
// truncate[W], year, month, day, hour.

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.UpdatePartitionSpec;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Term;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.types.Types;

public class PartitionEvolutionOracle {
  static final ObjectMapper JSON = new ObjectMapper();
  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.optional(2, "p", Types.IntegerType.get()),
      Types.NestedField.optional(3, "ts", Types.TimestampType.withoutZone()),
      Types.NestedField.optional(4, "s", Types.StringType.get()),
      Types.NestedField.optional(5, "f", Types.FloatType.get()),
      Types.NestedField.optional(6, "st", Types.StructType.of(Types.NestedField.optional(7, "a", Types.IntegerType.get()))),
      Types.NestedField.optional(8, "d", Types.DateType.get()));
  static final Map<String, PartitionSpec> INITIAL = new LinkedHashMap<>();
  static {
    INITIAL.put("none", PartitionSpec.unpartitioned());
    INITIAL.put("p", PartitionSpec.builderFor(SCHEMA).identity("p").build());
    INITIAL.put("p_b4", PartitionSpec.builderFor(SCHEMA).identity("p").bucket("id", 4).build());
    INITIAL.put("hour", PartitionSpec.builderFor(SCHEMA).hour("ts").build());
    INITIAL.put("mixed", PartitionSpec.builderFor(SCHEMA).truncate("s", 3).day("d").bucket("p", 2).build());
  }
  static final List<String> out = new ArrayList<>();
  static InMemoryCatalog catalog;
  static int tableCount;
  static String createdSchema; // the schema as the catalog created it: it assigns fresh field ids

  public static void main(String[] args) throws Exception {
    catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    catalog.createNamespace(Namespace.of("db"));

    for (int fv : new int[] {1, 2, 3}) {
      // Default names, nested and identity sources.
      run(fv, "none", c(add("p", "identity", null), add("id", "bucket[4]", null), add("s", "truncate[3]", null), add("ts", "day", null)));
      run(fv, "none", c(add("ts", "year", null)), c(removeTerm("ts", "year"), add("ts", "month", null)),
          c(removeTerm("ts", "month"), add("ts", "hour", null)));
      run(fv, "none", c(add("p", "identity", "pp")));
      run(fv, "none", c(add("st.a", "identity", null)));
      run(fv, "none", c(add("st.a", "bucket[2]", null)));
      // Removal: by name, by term, all of them.
      run(fv, "p_b4", c(remove("p")));
      run(fv, "p_b4", c(removeTerm("id", "bucket[4]")));
      run(fv, "p_b4", c(remove("p"), remove("id_bucket")));
      run(fv, "p_b4", c(remove("p")), c(remove("p")));
      run(fv, "p", c(remove("nope")));
      run(fv, "p", c(removeTerm("id", "bucket[4]")));
      // Re-adding what was removed: field ids, names and spec ids.
      run(fv, "p_b4", c(remove("p")), c(add("p", "identity", null)));
      run(fv, "p_b4", c(remove("id_bucket")), c(add("id", "bucket[4]", null)));
      run(fv, "p_b4", c(remove("id_bucket")), c(add("id", "bucket[4]", "idb")));
      run(fv, "p_b4", c(remove("id_bucket")), c(add("id", "bucket[8]", null)));
      run(fv, "p_b4", c(remove("id_bucket")), c(add("s", "truncate[2]", null)), c(add("id", "bucket[4]", null)));
      run(fv, "p_b4", c(remove("p")), c(add("p", "bucket[2]", "p")));
      run(fv, "p_b4", c(remove("p"), add("p", "identity", null)));
      run(fv, "p_b4", c(remove("p"), add("p", "bucket[2]", "p")));
      run(fv, "p", c(add("id", "bucket[4]", null)), c(remove("id_bucket_4")));
      run(fv, "p", c(add("id", "bucket[4]", null), removeTerm("id", "bucket[4]")));
      run(fv, "p", c(add("id", "bucket[4]", null), remove("id_bucket_4")));
      // Renames.
      run(fv, "p_b4", c(rename("id_bucket", "b")));
      run(fv, "p_b4", c(rename("id_bucket", "b"), remove("id_bucket")));
      run(fv, "p_b4", c(remove("id_bucket"), rename("id_bucket", "b")));
      run(fv, "p_b4", c(rename("id_bucket", "p")));
      run(fv, "p_b4", c(rename("id_bucket", "s")));
      run(fv, "p_b4", c(rename("id_bucket", "id")));
      run(fv, "p_b4", c(rename("nope", "x")));
      run(fv, "p_b4", c(add("s", "truncate[2]", null), rename("s_trunc_2", "x")));
      run(fv, "p_b4", c(remove("p")), c(rename("id_bucket", "p")));
      run(fv, "p_b4", c(rename("p", "q"), rename("id_bucket", "p")));
      // Duplicates and conflicts.
      run(fv, "p_b4", c(add("p", "identity", null)));
      run(fv, "p_b4", c(add("p", "identity", "p2")));
      run(fv, "none", c(add("p", "identity", null), add("p", "identity", null)));
      run(fv, "none", c(add("p", "identity", null), add("p", "identity", "p2")));
      run(fv, "none", c(add("id", "bucket[4]", "x"), add("p", "identity", "x")));
      run(fv, "none", c(add("ts", "hour", null)), c(add("ts", "day", null)));
      run(fv, "none", c(add("ts", "hour", null), add("ts", "day", null)));
      run(fv, "none", c(add("d", "day", null), add("ts", "day", null)));
      run(fv, "none", c(add("id", "bucket[4]", null), add("id", "bucket[8]", null)));
      run(fv, "none", c(add("id", "bucket[4]", "s")));
      run(fv, "none", c(add("p", "identity", "s")));
      run(fv, "none", c(add("id", "bucket[4]", "id")));
      run(fv, "none", c(add("id", "bucket[4]", "")));
      run(fv, "p", c(add("id", "bucket[4]", "p")));
      // Sources and transforms that cannot be used.
      run(fv, "none", c(add("nope", "identity", null)));
      run(fv, "none", c(add("st", "identity", null)));
      run(fv, "none", c(add("f", "bucket[4]", null)));
      run(fv, "none", c(add("p", "day", null)));
      run(fv, "none", c(add("s", "year", null)));
      // Spec reuse and no-ops.
      run(fv, "p", c());
      run(fv, "p", c(add("id", "bucket[4]", null)), c(remove("id_bucket_4")));
      run(fv, "p", c(add("id", "bucket[4]", null)), c(remove("id_bucket_4")), c(add("id", "bucket[4]", null)));
      run(fv, "p", c(add("id", "bucket[4]", null), nonDefault()));
      run(fv, "hour", c(removeTerm("ts", "hour"), add("ts", "day", null)));
      run(fv, "mixed", c(remove("d_day"), add("d", "month", null), rename("s_trunc", "st3")));
      run(fv, "mixed", c(removeTerm("p", "bucket[2]")), c(removeTerm("s", "truncate[3]")), c(add("p", "bucket[2]", null)));
      // A field whose source column was dropped, and a new column taking its name: Java checks a partition name
      // against the schema only while the field's own source is still there.
      String dropP = "{\"op\":\"schema_delete\",\"name\":\"p\"}";
      String addP = "{\"op\":\"schema_add\",\"name\":\"p\",\"type\":\"string\"}";
      run(fv, "p", c(remove("p")), c(dropP), c(addP), c());
      run(fv, "p", c(remove("p")), c(dropP), c(addP), c(add("id", "bucket[2]", null)));
      run(fv, "p", c(remove("p")), c(dropP), c(addP), c(add("p", "identity", null)));
      run(fv, "p", c(remove("p")), c(dropP), c(addP), c(add("id", "bucket[2]", "p")));
      // A column the current spec partitions by cannot be dropped: Java checks the default spec against the schema.
      run(fv, "p", c(dropP));
      run(fv, "p_b4", c(remove("id_bucket")), c(dropP));
    }

    // A spec is reused when its fields match by source, transform and name, whatever their field ids: v1 does not
    // recycle ids, so re-adding p to this table (spec 0 [1000 p], current spec 1 empty) makes a field 1001 that
    // matches spec 0. A table in this state can only be had from its metadata, so it is registered from JSON.
    runLoaded("{\"format-version\":1,\"table-uuid\":\"f2421770-dd06-4eff-b004-b1a4f73a0468\",\"location\":\"file:/warehouse/db/loaded\","
        + "\"last-updated-ms\":1,\"last-column-id\":2,\"schema\":{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"int\"},{\"id\":2,\"name\":\"p\",\"required\":false,\"type\":\"int\"}]},"
        + "\"current-schema-id\":0,\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"int\"},{\"id\":2,\"name\":\"p\",\"required\":false,\"type\":\"int\"}]}],"
        + "\"partition-spec\":[],\"default-spec-id\":1,\"partition-specs\":[{\"spec-id\":0,\"fields\":[{\"name\":\"p\",\"transform\":\"identity\",\"source-id\":2,\"field-id\":1000}]},{\"spec-id\":1,\"fields\":[]}],"
        + "\"last-partition-id\":1000,\"default-sort-order-id\":0,\"sort-orders\":[{\"order-id\":0,\"fields\":[]}],\"properties\":{},\"current-snapshot-id\":-1,\"refs\":{},\"snapshots\":[],\"snapshot-log\":[],\"metadata-log\":[]}",
        c(add("p", "identity", null)));

    System.out.println("{\n  \"generator\": \"PartitionEvolutionOracle.java\",\n  \"iceberg_version\": \""
        + org.apache.iceberg.IcebergBuild.version() + "\",\n  \"java_version\": \"" + System.getProperty("java.version")
        + "\",\n  \"schema\": " + createdSchema + ",\n  \"cases\": [\n    " + String.join(",\n    ", out) + "\n  ]\n}");
  }

  @SafeVarargs
  static List<String> c(String... ops) {
    return List.of(ops);
  }

  static String add(String source, String transform, String name) {
    return "{\"op\":\"add\",\"source\":\"" + source + "\",\"transform\":\"" + transform + "\""
        + (name == null ? "" : ",\"name\":" + quote(name)) + "}";
  }

  static String remove(String name) {
    return "{\"op\":\"remove\",\"name\":\"" + name + "\"}";
  }

  static String removeTerm(String source, String transform) {
    return "{\"op\":\"remove_term\",\"source\":\"" + source + "\",\"transform\":\"" + transform + "\"}";
  }

  static String rename(String from, String to) {
    return "{\"op\":\"rename\",\"from\":\"" + from + "\",\"to\":\"" + to + "\"}";
  }

  static String nonDefault() {
    return "{\"op\":\"non_default\"}";
  }

  @SafeVarargs
  static void run(int fv, String initial, List<String>... commits) throws Exception {
    List<String> commitJson = new ArrayList<>();
    for (List<String> commit : commits) commitJson.add("[" + String.join(", ", commit) + "]");
    String head = "{\"format_version\": " + fv + ", \"initial\": \"" + initial + "\", \"commits\": [" + String.join(", ", commitJson) + "]";
    Table t = catalog.createTable(TableIdentifier.of("db", "t" + (tableCount++)), SCHEMA, INITIAL.get(initial), Map.of("format-version", "" + fv));
    if (createdSchema == null) createdSchema = SchemaParser.toJson(t.schema());
    String created = specsJson(current(t));
    try {
      for (List<String> commit : commits) {
        if (!commit.isEmpty() && JSON.readTree(commit.get(0)).get("op").asText().startsWith("schema_")) {
          org.apache.iceberg.UpdateSchema schemaUpdate = t.updateSchema();
          for (String op : commit) {
            JsonNode o = JSON.readTree(op);
            if (o.get("op").asText().equals("schema_delete")) schemaUpdate.deleteColumn(o.get("name").asText());
            else schemaUpdate.addColumn(o.get("name").asText(), Types.fromPrimitiveString(o.get("type").asText()));
          }
          schemaUpdate.commit();
          continue;
        }
        UpdatePartitionSpec update = t.updateSpec();
        for (String op : commit) apply(update, JSON.readTree(op));
        update.commit();
      }
      TableMetadata m = current(t);
      out.add(head + ", \"created\": " + created + ", \"specs\": " + specsJson(m) + ", \"default_spec_id\": " + m.defaultSpecId()
          + ", \"last_partition_id\": " + m.lastAssignedPartitionId() + "}");
    } catch (Exception e) {
      out.add(head + ", \"created\": " + created + ", \"error\": " + quote(e.getClass().getSimpleName() + ": " + e.getMessage()) + "}");
    }
  }

  @SafeVarargs
  static void runLoaded(String metadataJson, List<String>... commits) throws Exception {
    List<String> commitJson = new ArrayList<>();
    for (List<String> commit : commits) commitJson.add("[" + String.join(", ", commit) + "]");
    String path = "file:/warehouse/db/loaded" + tableCount + "/metadata/v1.metadata.json";
    try (org.apache.iceberg.io.PositionOutputStream o = new org.apache.iceberg.inmemory.InMemoryFileIO().newOutputFile(path).create()) {
      o.write(metadataJson.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
    Table t = catalog.registerTable(TableIdentifier.of("db", "loaded" + (tableCount++)), path);
    for (List<String> commit : commits) {
      UpdatePartitionSpec update = t.updateSpec();
      for (String op : commit) apply(update, JSON.readTree(op));
      update.commit();
    }
    TableMetadata m = current(t);
    out.add("{\"format_version\": " + m.formatVersion() + ", \"initial\": \"loaded\", \"metadata\": " + quote(metadataJson)
        + ", \"commits\": [" + String.join(", ", commitJson) + "], \"specs\": " + specsJson(m) + ", \"default_spec_id\": "
        + m.defaultSpecId() + ", \"last_partition_id\": " + m.lastAssignedPartitionId() + "}");
  }

  static TableMetadata current(Table t) {
    return ((HasTableOperations) t).operations().refresh();
  }

  static String specsJson(TableMetadata m) {
    List<String> specs = new ArrayList<>();
    for (PartitionSpec spec : m.specs()) {
      List<String> fields = new ArrayList<>();
      for (PartitionField f : spec.fields())
        fields.add("{\"field-id\": " + f.fieldId() + ", \"name\": " + quote(f.name()) + ", \"source-id\": " + f.sourceId()
            + ", \"transform\": \"" + f.transform() + "\"}");
      specs.add("{\"spec-id\": " + spec.specId() + ", \"fields\": [" + String.join(", ", fields) + "]}");
    }
    return "[" + String.join(", ", specs) + "]";
  }

  static void apply(UpdatePartitionSpec update, JsonNode op) {
    switch (op.get("op").asText()) {
      case "add":
        update.addField(op.has("name") ? op.get("name").asText() : null, term(op));
        break;
      case "remove":
        update.removeField(op.get("name").asText());
        break;
      case "remove_term":
        update.removeField(term(op));
        break;
      case "rename":
        update.renameField(op.get("from").asText(), op.get("to").asText());
        break;
      case "non_default":
        update.addNonDefaultSpec();
        break;
      default:
        throw new IllegalStateException("unknown op " + op);
    }
  }

  static Term term(JsonNode op) {
    String source = op.get("source").asText();
    String transform = op.get("transform").asText();
    if (transform.equals("identity")) return Expressions.ref(source);
    if (transform.equals("year")) return Expressions.year(source);
    if (transform.equals("month")) return Expressions.month(source);
    if (transform.equals("day")) return Expressions.day(source);
    if (transform.equals("hour")) return Expressions.hour(source);
    int n = Integer.parseInt(transform.substring(transform.indexOf('[') + 1, transform.indexOf(']')));
    if (transform.startsWith("bucket")) return Expressions.bucket(source, n);
    return Expressions.truncate(source, n);
  }

  static String quote(String s) {
    StringBuilder b = new StringBuilder("\"");
    for (char ch : s.toCharArray()) {
      if (ch == '"' || ch == '\\') b.append('\\').append(ch);
      else if (ch < 0x20) b.append(String.format("\\u%04x", (int) ch));
      else b.append(ch);
    }
    return b.append('"').toString();
  }
}
