// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates identifier-fields-vectors.json: what Iceberg Java's UpdateSchema does with a table's identifier fields
// (#1086). EngineeredWood's SchemaUpdate replays the same cases (IdentifierFieldsOracleTests).
//
// Run with JDK 17+ and the Iceberg core jars (the REST fixture's jars directory has them all):
//
//   java -cp "<jars>/*" IdentifierFieldsOracle.java > identifier-fields-vectors.json
//
// Each case creates an InMemoryCatalog table of format version 3 from one of the BASES below, then applies "commits":
// each a list of operations applied in one UpdateSchema and committed. Records the final schema (its fields and
// identifier-field-ids), or the exception.
//
// Operations: {"op": "add", "name", "type", "required", "default"?} (an int or long default), {"op": "rename", "name",
// "to"}, {"op": "promote", "name", "type"}, {"op": "optional", "name"}, {"op": "delete", "name"},
// {"op": "identifiers", "names": [...]} (setIdentifierFields), {"op": "allow_incompatible"}.

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

public class IdentifierFieldsOracle {
  static final ObjectMapper JSON = new ObjectMapper();

  // Ids are given in the order Java's createTable assigns fresh ones (breadth first), so they come back unchanged.
  static List<Types.NestedField> fields() {
    return List.of(
        Types.NestedField.required(1, "id", Types.LongType.get()),
        Types.NestedField.optional(2, "x", Types.IntegerType.get()),
        Types.NestedField.required(3, "s", Types.StructType.of(
            Types.NestedField.required(5, "k", Types.IntegerType.get()),
            Types.NestedField.optional(6, "v", Types.StringType.get()))),
        Types.NestedField.required(4, "i", Types.IntegerType.get()));
  }

  static final Map<String, Schema> BASES = new LinkedHashMap<>();
  static {
    BASES.put("none", new Schema(fields()));
    BASES.put("id", new Schema(fields(), Set.of(1)));
    BASES.put("id_i", new Schema(fields(), Set.of(1, 4)));
    BASES.put("nested", new Schema(fields(), Set.of(5)));
  }

  static final List<String> out = new ArrayList<>();
  static InMemoryCatalog catalog;
  static int tableCount;

  public static void main(String[] args) throws Exception {
    catalog = new InMemoryCatalog();
    catalog.initialize("oracle", Map.of());
    catalog.createNamespace(Namespace.of("db"));

    String addY = add("y", "int", false, null);
    String noIds = identifiers();

    // -- Carried forward by a change that does not call setIdentifierFields --
    update("id", List.of(List.of(addY)));
    update("id", List.of(List.of(add("y", "long", true, "7"))));
    update("id", List.of(List.of(rename("id", "key"))));
    update("id", List.of(List.of(rename("x", "y"))));
    update("id", List.of(List.of(promote("x", "long"))));
    update("id_i", List.of(List.of(promote("i", "long"))));
    update("id_i", List.of(List.of(addY)));
    update("id", List.of(List.of(delete("x"))));
    update("id", List.of(List.of(addY), List.of(rename("id", "key")), List.of(promote("i", "long"))));
    update("id", List.of(List.of(rename("id", "key")), List.of(rename("key", "id2"))));
    update("id", List.of(List.of(rename("id", "key"), rename("i", "id"))));
    update("nested", List.of(List.of(addY)));
    update("nested", List.of(List.of(delete("x"))));
    update("nested", List.of(List.of(rename("s", "t"))));
    update("nested", List.of(List.of(rename("s.k", "key"))));
    update("none", List.of(List.of(addY)));

    // -- Deleting an identifier field --
    update("id", List.of(List.of(delete("id"))));
    update("id_i", List.of(List.of(delete("i"))));
    update("id", List.of(List.of(delete("id"), noIds)));
    update("id", List.of(List.of(noIds, delete("id"))));
    update("id", List.of(List.of(identifiers("i"), delete("id"))));
    update("id", List.of(List.of(delete("id"), identifiers("id"))));
    update("id", List.of(List.of(delete("id"), add("id", "long", false, null))));
    update("id", List.of(List.of(delete("id"), add("id", "long", true, "7"), identifiers("id"))));
    update("id", List.of(List.of(delete("id"), add("id", "long", false, null), noIds)));
    update("id", List.of(List.of(rename("id", "key"), delete("key"))));
    update("nested", List.of(List.of(delete("s"))));
    update("nested", List.of(List.of(delete("s"), noIds)));
    update("nested", List.of(List.of(delete("s.k"))));
    update("id", List.of(List.of(noIds), List.of(delete("id"))));

    // -- setIdentifierFields --
    update("none", List.of(List.of(identifiers("id"))));
    update("none", List.of(List.of(identifiers("s.k"))));
    update("none", List.of(List.of(identifiers("id", "s.k"))));
    update("id", List.of(List.of(identifiers("i"))));
    update("id", List.of(List.of(noIds)));
    update("id", List.of(List.of(identifiers("nope"))));
    update("id", List.of(List.of(identifiers("x"))));
    update("id", List.of(List.of(identifiers("s"))));
    update("id", List.of(List.of(rename("id", "key"), identifiers("key"))));
    update("id", List.of(List.of(rename("id", "key"), identifiers("id"))));
    update("id", List.of(List.of(identifiers("i"), rename("i", "j"))));
    update("id", List.of(List.of(add("y", "long", true, "7"), identifiers("id", "y"))));
    update("id", List.of(List.of(addY, identifiers("id", "y"))));
    update("id", List.of(List.of(add("y", "long", true, "7"), identifiers("y"), rename("y", "z"))));
    update("id", List.of(List.of(add("y", "long", true, "7"), rename("y", "z"), identifiers("z"))));

    // -- Changes the identifier rules refuse --
    update("id", List.of(List.of(optional("id"))));
    update("nested", List.of(List.of(optional("s"))));
    update("id", List.of(List.of(promote("id", "string"))));

    System.out.println("{\n  \"generator\": \"IdentifierFieldsOracle.java\",\n  \"iceberg_version\": \""
        + org.apache.iceberg.IcebergBuild.version() + "\",\n  \"java_version\": \"" + System.getProperty("java.version")
        + "\",\n  \"bases\": {" + String.join(",", BASES.entrySet().stream()
            .map(e -> "\n    \"" + e.getKey() + "\": " + SchemaParser.toJson(e.getValue())).toList())
        + "\n  },\n  \"cases\": [\n    " + String.join(",\n    ", out) + "\n  ]\n}");
  }

  static String add(String name, String type, boolean required, String deflt) {
    return "{\"op\":\"add\",\"name\":\"" + name + "\",\"type\":\"" + type + "\",\"required\":" + required
        + (deflt == null ? "" : ",\"default\":" + deflt) + "}";
  }

  static String rename(String name, String to) {
    return "{\"op\":\"rename\",\"name\":\"" + name + "\",\"to\":\"" + to + "\"}";
  }

  static String promote(String name, String type) {
    return "{\"op\":\"promote\",\"name\":\"" + name + "\",\"type\":\"" + type + "\"}";
  }

  static String optional(String name) {
    return "{\"op\":\"optional\",\"name\":\"" + name + "\"}";
  }

  static String delete(String name) {
    return "{\"op\":\"delete\",\"name\":\"" + name + "\"}";
  }

  static String identifiers(String... names) {
    List<String> quoted = new ArrayList<>();
    for (String n : names) quoted.add("\"" + n + "\"");
    return "{\"op\":\"identifiers\",\"names\":[" + String.join(",", quoted) + "]}";
  }

  static void update(String base, List<List<String>> commits) {
    String head = "{\"base\": \"" + base + "\", \"commits\": " + commits;
    try {
      Table t = catalog.createTable(TableIdentifier.of("db", "t" + (tableCount++)), BASES.get(base),
          PartitionSpec.unpartitioned(), Map.of("format-version", "3"));
      if (!t.schema().sameSchema(BASES.get(base))) throw new IllegalStateException("ids reassigned: " + t.schema());
      for (List<String> commit : commits) {
        UpdateSchema update = t.updateSchema();
        for (String text : commit) apply(update, JSON.readTree(text));
        update.commit();
      }
      t.refresh();
      JsonNode schema = JSON.readTree(SchemaParser.toJson(t.schema()));
      out.add(head + ", \"fields\": " + schema.get("fields") + ", \"identifier_field_ids\": "
          + (schema.has("identifier-field-ids") ? schema.get("identifier-field-ids") : "[]") + "}");
    } catch (Exception e) {
      out.add(head + ", \"error\": " + quote(e.getClass().getSimpleName() + ": " + e.getMessage()) + "}");
    }
  }

  static void apply(UpdateSchema update, JsonNode op) {
    String name = op.has("name") ? op.get("name").asText() : null;
    switch (op.get("op").asText()) {
      case "add": {
        Type type = Types.fromPrimitiveString(op.get("type").asText());
        Literal<?> deflt = op.has("default") ? Literal.of(op.get("default").asLong()).to(type) : null;
        if (op.get("required").asBoolean()) update.addRequiredColumn(name, type, deflt);
        else update.addColumn(name, type, deflt);
        break;
      }
      case "rename":
        update.renameColumn(name, op.get("to").asText());
        break;
      case "promote":
        update.updateColumn(name, Types.fromPrimitiveString(op.get("type").asText()).asPrimitiveType());
        break;
      case "optional":
        update.makeColumnOptional(name);
        break;
      case "delete":
        update.deleteColumn(name);
        break;
      case "identifiers": {
        List<String> names = new ArrayList<>();
        op.get("names").forEach(n -> names.add(n.asText()));
        update.setIdentifierFields(names);
        break;
      }
      case "allow_incompatible":
        update.allowIncompatibleChanges();
        break;
      default:
        throw new IllegalStateException("unknown op " + op);
    }
  }

  static String quote(String s) {
    return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"";
  }
}
