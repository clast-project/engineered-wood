// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates defaults-vectors.json: what Iceberg Java does with a field's initial-default and write-default, when table
// metadata is loaded and when a schema is changed through UpdateSchema, and which type promotions UpdateSchema allows.
// EngineeredWood's metadata parser and SchemaUpdate replay the same cases (Schema/DefaultsTests).
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" DefaultsOracle.java > defaults-vectors.json
//
// (slf4j-api from the same Ivy cache; use ':' in place of ';' outside Windows.)
//
// Cases:
//   - "load": table metadata of "format_version" whose only field is "field" (JSON), read with TableMetadataParser;
//     records the field as Java reads it back, or the exception.
//   - "update": a table of "format_version" with the schema BASE below gets "commits": each a list of operations
//     applied in one UpdateSchema and committed. Records the final schema's fields, or the exception. A default is
//     given as its JSON single value and handed to Java as a Literal of the type's natural Java value.
//
// Operations: {"op": "add", "name", "type", "required", "default"?}, {"op": "update_default", "name", "default"}
// (null clears it), {"op": "promote", "name", "type"}, {"op": "rename", "name", "to"}, {"op": "optional", "name"},
// {"op": "delete", "name"}, {"op": "allow_incompatible"}. An "update_default" may name "as", the type its literal is
// a value of; without it the literal is of the column's type in the pending schema.

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

public class DefaultsOracle {
  static final ObjectMapper JSON = new ObjectMapper();
  static final Schema BASE = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.optional(2, "x", Types.IntegerType.get()),
      Types.NestedField.optional(3, "st", Types.StructType.of(Types.NestedField.optional(4, "a", Types.IntegerType.get()))));
  static final List<String> out = new ArrayList<>();
  static InMemoryCatalog catalog;
  static int tableCount;

  // One valid default of each primitive type, as its JSON single value, and one JSON value that is not one.
  static final String[][] TYPES = {
    {"boolean", "true", "1"},
    {"int", "34", "34.0"},
    {"long", "-9007199254740993", "\"1\""},
    {"float", "1.5", "1"},
    {"double", "-0.1", "\"x\""},
    {"decimal(9, 2)", "\"14.20\"", "\"14.2\""},
    {"date", "\"2017-11-16\"", "\"2017-11-16T00:00:00\""},
    {"time", "\"22:31:08.123456\"", "\"25:00:00\""},
    {"timestamp", "\"2017-11-16T22:31:08.123456\"", "\"2017-11-16T22:31:08.123456+00:00\""},
    {"timestamptz", "\"2017-11-16T22:31:08.123456+00:00\"", "\"2017-11-16T22:31:08.123456\""},
    {"timestamp_ns", "\"2017-11-16T22:31:08.123456789\"", "\"2017-11-16T22:31:08.123456789Z\""},
    {"timestamptz_ns", "\"2017-11-16T22:31:08.123456789+00:00\"", "17"},
    {"string", "\"café\"", "5"},
    {"uuid", "\"f79c3e09-677c-4bbd-a479-3f349cb785e7\"", "\"f79c3e09\""},
    {"fixed[3]", "\"0001ff\"", "\"0001\""},
    {"binary", "\"cafe\"", "\"xyz\""},
  };

  public static void main(String[] args) throws Exception {
    catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    catalog.createNamespace(Namespace.of("db"));

    // -- Loading metadata --
    for (String[] t : TYPES) {
      for (int fv : new int[] {2, 3}) {
        load(fv, field(t[0], false, "initial-default", t[1]));
        load(fv, field(t[0], false, "write-default", t[1]));
      }
      load(3, field(t[0], false, "initial-default", t[2]));
      load(3, field(t[0], false, "write-default", t[2]));
    }
    String struct = "{\"type\":\"struct\",\"fields\":[{\"id\":2,\"name\":\"a\",\"required\":false,\"type\":\"int\"}]}";
    String list = "{\"type\":\"list\",\"element-id\":2,\"element\":\"int\",\"element-required\":false}";
    String map = "{\"type\":\"map\",\"key-id\":2,\"key\":\"string\",\"value-id\":3,\"value\":\"int\",\"value-required\":false}";
    load(3, field(struct, true, "initial-default", "{}"));
    load(3, field(struct, true, "write-default", "{}"));
    load(3, field("{\"type\":\"struct\",\"fields\":[]}", true, "initial-default", "{}"));
    load(3, field(struct, true, "initial-default", "{\"2\":1}"));
    load(3, field(list, true, "initial-default", "[]"));
    load(3, field(map, true, "initial-default", "{\"keys\":[],\"values\":[]}"));
    load(3, "{\"id\":1,\"name\":\"s\",\"required\":false,\"type\":{\"type\":\"struct\",\"fields\":"
        + "[{\"id\":2,\"name\":\"a\",\"required\":false,\"type\":\"int\",\"initial-default\":3,\"write-default\":4}]}}");
    load(3, field("int", false, "initial-default", "null"));
    load(3, "{\"id\":1,\"name\":\"x\",\"required\":true,\"type\":\"int\",\"initial-default\":5,\"write-default\":6}");
    for (String type : new String[] {"unknown", "variant", "geometry"}) {
      load(3, field(type, false, "initial-default", "\"00\""));
      load(3, field(type, false, "write-default", "\"00\""));
    }
    // Dates and timestamps outside the years 1 to 9999 (.NET's DateTime range) are still values.
    load(3, field("date", false, "write-default", "\"+10000-01-01\""));
    load(3, field("date", false, "initial-default", "\"-0001-01-01\""));
    load(3, field("timestamp", false, "write-default", "\"+10000-01-01T00:00:00\""));
    load(3, field("timestamptz", false, "write-default", "\"+10000-01-01T00:00:00+00:00\""));
    load(3, field("timestamp_ns", false, "write-default", "\"+10000-01-01T00:00:00\""));

    // -- UpdateSchema: one default of each type --
    for (String[] t : TYPES) {
      String add = add("y", t[0], false, t[1]);
      update(3, List.of(List.of(add)));
      update(2, List.of(List.of(add)));
      update(3, List.of(List.of(add("y", t[0], true, t[1]))));
      update(3, List.of(List.of(add("y", t[0], false, null)), List.of(updateDefault("y", t[1]))));
      update(2, List.of(List.of(add("y", t[0], false, null)), List.of(updateDefault("y", t[1]))));
    }

    // -- UpdateSchema: the rules around defaults --
    String y5 = add("y", "int", false, "5");
    update(3, List.of(List.of(add("y", "int", true, null))));
    update(3, List.of(List.of("{\"op\":\"allow_incompatible\"}", add("y", "int", true, null))));
    update(3, List.of(List.of(add("y", "int", true, "5"))));
    update(2, List.of(List.of(add("y", "int", true, "5"))));
    update(3, List.of(List.of(y5), List.of(updateDefault("y", "9"))));
    update(3, List.of(List.of(y5, updateDefault("y", "9"))));
    update(3, List.of(List.of(y5), List.of(updateDefault("y", null))));
    update(3, List.of(List.of(updateDefault("x", "9"))));
    update(2, List.of(List.of(updateDefault("x", "9"))));
    update(1, List.of(List.of(updateDefault("x", "9"))));
    update(3, List.of(List.of(updateDefault("id", "9"))));
    update(3, List.of(List.of(updateDefault("nope", "9"))));
    update(3, List.of(List.of(updateDefault("st", "1"))));
    update(3, List.of(List.of(y5), List.of("{\"op\":\"rename\",\"name\":\"y\",\"to\":\"z\"}")));
    update(3, List.of(List.of(add("y", "int", true, "5")), List.of("{\"op\":\"optional\",\"name\":\"y\"}")));
    update(3, List.of(List.of(y5), List.of("{\"op\":\"delete\",\"name\":\"y\"}"), List.of(add("y", "int", false, "6"))));
    update(2, List.of(List.of(add("y", "timestamp_ns", false, null))));
    update(2, List.of(List.of(add("y", "unknown", false, null))));

    // -- UpdateSchema: a column dropped and changed in one update is refused, in either order --
    String dropX = "{\"op\":\"delete\",\"name\":\"x\"}";
    String renameX = "{\"op\":\"rename\",\"name\":\"x\",\"to\":\"y\"}";
    String optionalX = "{\"op\":\"optional\",\"name\":\"x\"}";
    update(3, List.of(List.of(dropX, updateDefault("x", "5"))));
    update(3, List.of(List.of(updateDefault("x", "5"), dropX)));
    update(3, List.of(List.of(dropX, promote("x", "long"))));
    update(3, List.of(List.of(promote("x", "long"), dropX)));
    update(3, List.of(List.of(dropX, renameX)));
    update(3, List.of(List.of(renameX, dropX)));
    update(3, List.of(List.of(dropX, optionalX)));
    update(3, List.of(List.of(optionalX, dropX)));

    // -- UpdateSchema: a column added in the same update, and names that resolve to no column of the table --
    String renameY = "{\"op\":\"rename\",\"name\":\"y\",\"to\":\"z\"}";
    String dropY = "{\"op\":\"delete\",\"name\":\"y\"}";
    String optionalY = "{\"op\":\"optional\",\"name\":\"y\"}";
    update(3, List.of(List.of(add("y", "int", false, null), promote("y", "long"))));
    update(3, List.of(List.of(add("y", "int", false, "5"), promote("y", "long"))));
    update(3, List.of(List.of(add("y", "float", false, "0.1"), promote("y", "double"))));
    update(3, List.of(List.of(add("y", "int", false, null), promote("y", "string"))));
    update(3, List.of(List.of(add("y", "int", false, null), renameY)));
    update(3, List.of(List.of(add("y", "int", false, null), dropY)));
    update(3, List.of(List.of(add("y", "int", true, "5"), optionalY)));
    update(3, List.of(List.of(promote("nope", "long"))));
    update(3, List.of(List.of("{\"op\":\"optional\",\"name\":\"nope\"}")));
    update(3, List.of(List.of("{\"op\":\"rename\",\"name\":\"nope\",\"to\":\"z\"}")));
    update(3, List.of(List.of("{\"op\":\"delete\",\"name\":\"nope\"}")));
    update(3, List.of(List.of("{\"op\":\"rename\",\"name\":\"x\",\"to\":\"z\"}", "{\"op\":\"optional\",\"name\":\"z\"}")));
    update(3, List.of(List.of("{\"op\":\"rename\",\"name\":\"x\",\"to\":\"z\"}", "{\"op\":\"optional\",\"name\":\"x\"}")));

    // -- UpdateSchema: a nested column gets fresh ids; the caller's (which collide here) are ignored --
    update(3, List.of(List.of(addNested("s", "S1", false), add("after", "long", false, null))));
    update(3, List.of(List.of(add("first", "long", false, null)), List.of(addNested("l2", "L1", false))));
    update(2, List.of(List.of(addNested("s", "S1", false))));
    update(3, List.of(List.of(addNested("s", "S1", true))));

    // -- UpdateSchema: a promotion and a default in one update; the default is cast to the type at its call --
    update(3, List.of(List.of(promote("x", "long"), updateDefaultAs("x", "3000000000", "long"))));
    update(3, List.of(List.of(updateDefaultAs("x", "3000000000", "long"), promote("x", "long"))));
    update(3, List.of(List.of(updateDefaultAs("x", "5", "int"), promote("x", "long"))));
    update(3, List.of(List.of(promote("x", "long"), updateDefaultAs("x", "5", "int"))));
    update(3, List.of(List.of(add("d", "decimal(9, 2)", false, null)),
        List.of(promote("d", "decimal(18, 2)"), updateDefaultAs("d", "\"12345678901.25\"", "decimal(18, 2)"))));
    update(3, List.of(List.of(add("f", "float", false, null)), List.of(promote("f", "double"), updateDefaultAs("f", "0.1", "double"))));
    update(3, List.of(List.of(add("f", "float", false, null)), List.of(updateDefaultAs("f", "0.1", "float"), promote("f", "double"))));

    // -- UpdateSchema: promotions, with and without a default --
    String[][] promotions = {
      {"int", "long", "34"}, {"float", "double", "0.1"}, {"decimal(9, 2)", "decimal(18, 2)", "\"14.20\""},
      {"decimal(9, 2)", "decimal(10, 3)", "\"14.20\""}, {"decimal(9, 2)", "decimal(9, 2)", "\"14.20\""},
      {"int", "int", "34"}, {"long", "int", "34"}, {"double", "float", "0.1"},
      {"date", "timestamp", "\"2017-11-16\""}, {"date", "timestamp_ns", "\"2017-11-16\""}, {"date", "timestamptz", "\"2017-11-16\""},
      {"unknown", "int", null}, {"unknown", "string", null}, {"int", "string", "34"},
    };
    for (String[] p : promotions) {
      for (int fv : new int[] {2, 3}) {
        String deflt = fv == 3 ? p[2] : null;
        update(fv, List.of(List.of(add("y", p[0], false, deflt)), List.of(promote("y", p[1]))));
      }
    }

    System.out.println("{\n  \"generator\": \"DefaultsOracle.java\",\n  \"iceberg_version\": \""
        + org.apache.iceberg.IcebergBuild.version() + "\",\n  \"java_version\": \"" + System.getProperty("java.version")
        + "\",\n  \"base_schema\": " + SchemaParser.toJson(BASE) + ",\n  \"cases\": [\n    " + String.join(",\n    ", out) + "\n  ]\n}");
  }

  static String field(String type, boolean typeIsJson, String which, String value) {
    String t = typeIsJson ? type : "\"" + type + "\"";
    return "{\"id\":1,\"name\":\"y\",\"required\":false,\"type\":" + t + ",\"" + which + "\":" + value + "}";
  }

  static String add(String name, String type, boolean required, String deflt) {
    return "{\"op\":\"add\",\"name\":\"" + name + "\",\"type\":\"" + type + "\",\"required\":" + required
        + (deflt == null ? "" : ",\"default\":" + deflt) + "}";
  }

  static String updateDefault(String name, String deflt) {
    return "{\"op\":\"update_default\",\"name\":\"" + name + "\",\"default\":" + (deflt == null ? "null" : deflt) + "}";
  }

  static String updateDefaultAs(String name, String deflt, String as) {
    return "{\"op\":\"update_default\",\"name\":\"" + name + "\",\"default\":" + deflt + ",\"as\":\"" + as + "\"}";
  }

  static String promote(String name, String type) {
    return "{\"op\":\"promote\",\"name\":\"" + name + "\",\"type\":\"" + type + "\"}";
  }

  static String metadata(int fv, String fieldJson) {
    return "{\"format-version\":" + fv + ",\"table-uuid\":\"f2421770-dd06-4eff-b004-b1a4f73a0468\",\"location\":\"file:/t\","
        + "\"last-sequence-number\":0,\"last-updated-ms\":1,\"last-column-id\":9,\"current-schema-id\":0,"
        + "\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,\"fields\":[" + fieldJson + "]}],\"default-spec-id\":0,"
        + "\"partition-specs\":[{\"spec-id\":0,\"fields\":[]}],\"last-partition-id\":999,\"default-sort-order-id\":0,"
        + "\"sort-orders\":[{\"order-id\":0,\"fields\":[]}],\"properties\":{},\"current-snapshot-id\":null"
        + (fv >= 3 ? ",\"next-row-id\":0" : "") + ",\"refs\":{},\"snapshots\":[],\"snapshot-log\":[],\"metadata-log\":[]}";
  }

  static void load(int fv, String fieldJson) {
    String head = "{\"op\": \"load\", \"format_version\": " + fv + ", \"field\": " + fieldJson;
    try {
      Schema schema = TableMetadataParser.fromJson(metadata(fv, fieldJson)).schema();
      out.add(head + ", \"fields\": " + JSON.readTree(SchemaParser.toJson(schema)).get("fields") + "}");
    } catch (Exception e) {
      out.add(head + ", \"error\": " + quote(e.getClass().getSimpleName() + ": " + e.getMessage()) + "}");
    }
  }

  static void update(int fv, List<List<String>> commits) {
    String head = "{\"op\": \"update\", \"format_version\": " + fv + ", \"commits\": " + commits;
    try {
      Table t = catalog.createTable(TableIdentifier.of("db", "t" + (tableCount++)), BASE, PartitionSpec.unpartitioned(),
          Map.of("format-version", "" + fv));
      for (List<String> commit : commits) {
        UpdateSchema update = t.updateSchema();
        for (String text : commit) apply(update, JSON.readTree(text));
        update.commit();
      }
      t.refresh();
      out.add(head + ", \"last_column_id\": " + ((org.apache.iceberg.HasTableOperations) t).operations().current().lastColumnId()
          + ", \"fields\": " + JSON.readTree(SchemaParser.toJson(t.schema())).get("fields") + "}");
    } catch (Exception e) {
      out.add(head + ", \"error\": " + quote(e.getClass().getSimpleName() + ": " + e.getMessage()) + "}");
    }
  }

  static void apply(UpdateSchema update, JsonNode op) {
    String name = op.has("name") ? op.get("name").asText() : null;
    switch (op.get("op").asText()) {
      case "add": {
        Type type = op.has("type_ref") ? NESTED.get(op.get("type_ref").asText()) : Types.fromPrimitiveString(op.get("type").asText());
        Literal<?> deflt = op.has("default") ? literal(type, op.get("default")) : null;
        if (op.get("required").asBoolean()) update.addRequiredColumn(name, type, deflt);
        else update.addColumn(name, type, deflt);
        break;
      }
      case "update_default": {
        Type type = op.has("as") ? Types.fromPrimitiveString(op.get("as").asText()) : typeOf(update, name);
        update.updateColumnDefault(name, op.get("default").isNull() ? null : literal(type, op.get("default")));
        break;
      }
      case "promote":
        update.updateColumn(name, Types.fromPrimitiveString(op.get("type").asText()));
        break;
      case "rename":
        update.renameColumn(name, op.get("to").asText());
        break;
      case "optional":
        update.makeColumnOptional(name);
        break;
      case "delete":
        update.deleteColumn(name);
        break;
      case "allow_incompatible":
        update.allowIncompatibleChanges();
        break;
      default:
        throw new IllegalStateException("unknown op " + op);
    }
  }

  // The type a default for `name` is parsed as: the column's, from the pending schema (it may be added in the same
  // update), or int for one that does not exist (UpdateSchema then refuses the name).
  static Type typeOf(UpdateSchema update, String name) {
    Types.NestedField f = update.apply().findField(name);
    return f == null ? Types.IntegerType.get() : f.type();
  }

  // The default as a Literal of its natural Java value: what a caller of UpdateSchema hands it.
  static Literal<?> literal(Type type, JsonNode json) {
    if (type.isNestedType()) return Literal.of(json.asInt());
    Object value = SingleValueParser.fromJson(type, json);
    switch (type.typeId()) {
      case BOOLEAN: return Literal.of((Boolean) value);
      case INTEGER: return Literal.of((Integer) value);
      case LONG: return Literal.of((Long) value);
      case FLOAT: return Literal.of((Float) value);
      case DOUBLE: return Literal.of((Double) value);
      case DECIMAL: return Literal.of((BigDecimal) value);
      case STRING: return Literal.of((CharSequence) value);
      case UUID: return Literal.of((UUID) value);
      case FIXED:
      case BINARY: return Literal.of((ByteBuffer) value);
      default: return Literal.of(json.asText()).to(type); // date, time and timestamps from their ISO text
    }
  }

  static String quote(String s) {
    return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"";
  }

  // Nested types for "add", built here (SchemaParser's type parsing is not public) and written into the case as JSON
  // by typeJson. Their ids collide with the table's and with each other on purpose: UpdateSchema replaces them all.
  static final Map<String, Type> NESTED = new java.util.LinkedHashMap<>();
  static {
    NESTED.put("S1", Types.StructType.of(
        Types.NestedField.optional("a").withId(2).ofType(Types.IntegerType.get()).withDoc("doc a")
            .withInitialDefault(Literal.of(7)).withWriteDefault(Literal.of(8)).build(),
        Types.NestedField.required(1, "b", Types.StructType.of(Types.NestedField.optional(1, "c", Types.IntegerType.get()))),
        Types.NestedField.optional(5, "l", Types.ListType.ofRequired(1, Types.IntegerType.get())),
        Types.NestedField.optional(6, "m", Types.MapType.ofOptional(1, 2, Types.StringType.get(), Types.LongType.get()))));
    NESTED.put("L1", Types.ListType.ofOptional(99, Types.StructType.of(Types.NestedField.optional(98, "z", Types.IntegerType.get()))));
  }

  static String addNested(String name, String ref, boolean required) {
    return "{\"op\":\"add\",\"name\":\"" + name + "\",\"type_ref\":\"" + ref + "\",\"type\":" + typeJson(NESTED.get(ref))
        + ",\"required\":" + required + "}";
  }

  static String typeJson(Type t) {
    if (t.isPrimitiveType()) return quote(t.toString());
    if (t.isStructType()) {
      List<String> fields = new ArrayList<>();
      for (Types.NestedField f : t.asStructType().fields()) {
        fields.add("{\"id\":" + f.fieldId() + ",\"name\":" + quote(f.name()) + ",\"required\":" + f.isRequired()
            + ",\"type\":" + typeJson(f.type()) + (f.doc() == null ? "" : ",\"doc\":" + quote(f.doc()))
            + (f.initialDefault() == null ? "" : ",\"initial-default\":" + SingleValueParser.toJson(f.type(), f.initialDefault()))
            + (f.writeDefault() == null ? "" : ",\"write-default\":" + SingleValueParser.toJson(f.type(), f.writeDefault())) + "}");
      }
      return "{\"type\":\"struct\",\"fields\":[" + String.join(",", fields) + "]}";
    }
    if (t.isListType()) {
      Types.ListType l = t.asListType();
      return "{\"type\":\"list\",\"element-id\":" + l.elementId() + ",\"element\":" + typeJson(l.elementType())
          + ",\"element-required\":" + l.isElementRequired() + "}";
    }
    Types.MapType m = t.asMapType();
    return "{\"type\":\"map\",\"key-id\":" + m.keyId() + ",\"key\":" + typeJson(m.keyType()) + ",\"value-id\":" + m.valueId()
        + ",\"value\":" + typeJson(m.valueType()) + ",\"value-required\":" + m.isValueRequired() + "}";
  }
}
