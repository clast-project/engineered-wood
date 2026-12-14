// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates the vectors EngineeredWood's write.metadata.path rule (#1172) is checked against, from Iceberg Java 1.12's
// core classes. No Spark.
//
//   metastore  Each case creates a table in core's InMemoryCatalog (a BaseMetastoreCatalog, whose table operations
//              place metadata files as Hive's, JDBC's and REST's do), with the case's location and write.metadata.path,
//              appends one file (a fast append, then a merging one that rewrites both manifests into one), and computes
//              partition statistics. It records where each file went, or what Java refused.
//   hadoop     Each case creates a table with HadoopTables (HadoopTableOperations, as Java's Hadoop catalog) with the
//              case's write.metadata.path, then sets it on a table created without it, and records what Java refused.
//
// Run with JDK 17+ and the runtime jar the corpus is generated with (HadoopTables and Parquet need Hadoop's client
// jars; on Windows HADOOP_HOME must hold winutils.exe and hadoop.dll):
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar;hadoop-client-api-3.4.2.jar;hadoop-client-runtime-3.4.2.jar" MetadataPathOracle.java > metadata-path-vectors.json
//
// (All from the same Ivy cache; use ':' in place of ';' outside Windows.)

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.PartitionStatsHandler;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;

public class MetadataPathOracle {
  static final Schema SCHEMA = new Schema(
      Types.NestedField.optional(1, "id", Types.IntegerType.get()),
      Types.NestedField.optional(2, "p", Types.IntegerType.get()));
  static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("p").build();
  static final String UNSET = "<unset>";

  // name, table location, write.metadata.path (UNSET for none).
  static final String[][] METASTORE = {
    {"unset", "s3://bucket/db/t", UNSET},
    {"unset-location-slash", "s3://bucket/db/t/", UNSET},
    {"set", "s3://bucket/db/t", "s3://bucket/meta"},
    {"set-slash", "s3://bucket/db/t", "s3://bucket/meta/"},
    {"set-slashes", "s3://bucket/db/t", "s3://bucket/meta///"},
    {"set-other-bucket", "s3://bucket/db/t", "gs://other/a/b"},
    {"set-under-table", "s3://bucket/db/t", "s3://bucket/db/t/meta"},
    {"empty", "s3://bucket/db/t", ""},
    {"scheme-only", "s3://bucket/db/t", "s3://"},
    {"root", "s3://bucket/db/t", "/"},
    {"relative", "s3://bucket/db/t", "relative/meta"},
  };

  static final String[][] HADOOP = {
    {"unset", UNSET},
    {"set", "s3://bucket/meta"},
    {"empty", ""},
  };

  public static void main(String[] args) throws Exception {
    var out = new LinkedHashMap<String, Object>();
    out.put("metastore", metastore());
    out.put("hadoop", hadoop());
    System.out.println(json(out));
  }

  static List<Object> metastore() {
    var catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "s3://bucket/wh"));
    catalog.createNamespace(Namespace.of("db"));
    var results = new ArrayList<Object>();
    int n = 0;
    for (String[] c : METASTORE) {
      var r = new LinkedHashMap<String, Object>();
      r.put("name", c[0]);
      r.put("location", c[1]);
      r.put("property", c[2].equals(UNSET) ? null : c[2]);
      Map<String, String> props = new LinkedHashMap<>();
      props.put("format-version", "2");
      props.put("commit.manifest.min-count-to-merge", "2");
      if (!c[2].equals(UNSET)) props.put("write.metadata.path", c[2]);
      try {
        Table table = catalog.createTable(TableIdentifier.of("db", "t" + (n++)), SCHEMA, SPEC, c[1], props);
        r.put("metadataJson", ((HasTableOperations) table).operations().current().metadataFileLocation());
        table.newFastAppend().appendFile(file(table, "f1", 1)).commit();
        table.newAppend().appendFile(file(table, "f2", 2)).commit();
        var snapshot = table.currentSnapshot();
        r.put("manifestList", snapshot.manifestListLocation());
        var manifests = new ArrayList<Object>();
        for (ManifestFile m : snapshot.allManifests(table.io())) manifests.add(m.path());
        r.put("manifests", manifests);
        PartitionStatisticsFile stats = PartitionStatsHandler.computeAndWriteStatsFile(table);
        r.put("partitionStats", stats.path());
      } catch (RuntimeException | java.io.IOException e) {
        r.put("error", e.getClass().getSimpleName() + ": " + e.getMessage());
      }
      results.add(r);
    }
    return results;
  }

  static List<Object> hadoop() throws Exception {
    var tables = new HadoopTables(new Configuration());
    Path root = Files.createTempDirectory("metadata-path-oracle");
    var results = new ArrayList<Object>();
    int n = 0;
    for (String[] c : HADOOP) {
      var r = new LinkedHashMap<String, Object>();
      r.put("name", c[0]);
      r.put("property", c[1].equals(UNSET) ? null : c[1]);
      Map<String, String> props = new LinkedHashMap<>();
      if (!c[1].equals(UNSET)) props.put("write.metadata.path", c[1]);
      String location = root.resolve("t" + (n++)).toUri().toString();
      try {
        tables.create(SCHEMA, SPEC, props, location);
        r.put("create", "ok");
      } catch (RuntimeException e) {
        r.put("create", e.getClass().getSimpleName() + ": " + e.getMessage());
      }
      if (!c[1].equals(UNSET)) {
        String plain = root.resolve("t" + (n++)).toUri().toString();
        Table table = tables.create(SCHEMA, SPEC, Map.of(), plain);
        try {
          table.updateProperties().set("write.metadata.path", c[1]).commit();
          r.put("set", "ok");
        } catch (RuntimeException e) {
          r.put("set", e.getClass().getSimpleName() + ": " + e.getMessage());
        }
      }
      results.add(r);
    }
    return results;
  }

  static DataFile file(Table table, String name, int p) {
    return DataFiles.builder(table.spec())
        .withPath("s3://bucket/data/" + name + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(100)
        .withRecordCount(1)
        .withPartitionPath("p=" + p)
        .build();
  }

  static String json(Object o) {
    if (o == null) return "null";
    if (o instanceof String s) {
      var b = new StringBuilder("\"");
      for (char ch : s.toCharArray()) {
        switch (ch) {
          case '"' -> b.append("\\\"");
          case '\\' -> b.append("\\\\");
          case '\n' -> b.append("\\n");
          case '\r' -> b.append("\\r");
          case '\t' -> b.append("\\t");
          default -> {
            if (ch < 0x20) b.append(String.format("\\u%04x", (int) ch)); else b.append(ch);
          }
        }
      }
      return b.append('"').toString();
    }
    if (o instanceof Map<?, ?> m) {
      var parts = new ArrayList<String>();
      for (var e : m.entrySet()) parts.add(json(e.getKey().toString()) + ": " + json(e.getValue()));
      return "{" + String.join(", ", parts) + "}";
    }
    if (o instanceof List<?> l) {
      var parts = new ArrayList<String>();
      for (var e : l) parts.add(json(e));
      return "[\n  " + String.join(",\n  ", parts) + "\n]";
    }
    return o.toString();
  }
}
