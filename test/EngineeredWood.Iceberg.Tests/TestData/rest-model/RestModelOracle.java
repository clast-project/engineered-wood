// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates rest-model-vectors.json: what Iceberg Java does with the REST catalog's table requirements and metadata
// updates (MetadataUpdate / UpdateRequirement). EngineeredWood's TableRequirement, TableUpdate and TableCommit replay
// the same cases (Commits/TableCommitOracleTests).
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" RestModelOracle.java > rest-model-vectors.json
//
// (slf4j-api from the same Ivy cache; use ':' in place of ';' outside Windows.)
//
// Sections:
//   - "bases": the table metadata each "apply" case starts from, as JSON, and the metadata file it was read from.
//   - "parse": an update or requirement as JSON, read with MetadataUpdateParser / UpdateRequirementParser and written
//     back; records Java's JSON for it, or the exception.
//   - "apply": a request (requirements and updates, as JSON) applied to a base the way a REST server does it:
//     UpdateTableRequestParser, then CatalogHandlers.commit (or CatalogHandlers.create when a requirement is
//     assert-create), which is what Iceberg's REST server and its test fixture run. Records the metadata Java builds
//     (TableMetadataParser JSON), "unchanged" when the request changes nothing, or the exception. The build's wall-clock
//     time is written as "<now>" (last-updated-ms, and a snapshot-log entry stamped with it), and a uuid Java generated
//     as "<random>".

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.MetadataUpdateParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.UpdateRequirementParser;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequestParser;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.node.TextNode;

public class RestModelOracle {
  static final ObjectMapper M = new ObjectMapper();
  static final FileIO IO = new InMemoryFileIO();
  static final ObjectNode bases = M.createObjectNode();
  static final ArrayNode parse = M.createArrayNode();
  static final ArrayNode apply = M.createArrayNode();
  static final Map<String, String> baseFiles = new java.util.HashMap<>();

  /** JSON written with ' for " so that it can sit in a Java string. */
  static String q(String s) { return s.replace('\'', '"'); }

  /** Holds one table's metadata, as a metastore would. */
  static class Ops implements TableOperations {
    TableMetadata current;
    Ops(TableMetadata current) { this.current = current; }
    public TableMetadata current() { return current; }
    public TableMetadata refresh() { return current; }
    public void commit(TableMetadata base, TableMetadata metadata) {
      if (base != current) throw new CommitFailedException("stale base");
      current = metadata;
    }
    public FileIO io() { return IO; }
    public String metadataFileLocation(String fileName) { return "file:/wh/db/t/metadata/" + fileName; }
    public LocationProvider locationProvider() { return LocationProviders.locationsFor("file:/wh/db/t", Map.of()); }
  }

  // ---- bases ------------------------------------------------------------------------------------------------------

  static final String SCHEMA0 = "{'type':'struct','schema-id':0,'fields':["
      + "{'id':1,'name':'id','required':true,'type':'long'},{'id':2,'name':'cat','required':false,'type':'string'}]}";
  static final String SCHEMA1 = "{'type':'struct','schema-id':1,'fields':["
      + "{'id':1,'name':'id','required':true,'type':'long'},{'id':2,'name':'cat','required':false,'type':'string'},"
      + "{'id':3,'name':'ts','required':false,'type':'timestamptz'}]}";
  static final String SPECS = "'default-spec-id':1,'partition-specs':[{'spec-id':0,'fields':[]},"
      + "{'spec-id':1,'fields':[{'name':'cat','transform':'identity','source-id':2,'field-id':1000}]}],'last-partition-id':1000,";
  static final String ORDERS = "'default-sort-order-id':1,'sort-orders':[{'order-id':0,'fields':[]},"
      + "{'order-id':1,'fields':[{'transform':'identity','source-id':1,'direction':'asc','null-order':'nulls-first'}]}],";
  static final String REFS = "'current-snapshot-id':1001,'refs':{'main':{'snapshot-id':1001,'type':'branch'},"
      + "'b1':{'snapshot-id':1000,'type':'branch'},'t1':{'snapshot-id':1000,'type':'tag','max-ref-age-ms':86400000}},";
  static final String STATS = "'statistics':[{'snapshot-id':1000,'statistics-path':'file:/wh/db/t/metadata/stats-1000.puffin',"
      + "'file-size-in-bytes':100,'file-footer-size-in-bytes':20,'blob-metadata':[{'type':'apache-datasketches-theta-v1',"
      + "'snapshot-id':1000,'sequence-number':1,'fields':[1]}]}],"
      + "'partition-statistics':[{'snapshot-id':1000,'statistics-path':'file:/wh/db/t/metadata/pstats-1000.parquet','file-size-in-bytes':50}],";
  static final String LOGS = "'snapshot-log':[{'timestamp-ms':1700000001000,'snapshot-id':1000},{'timestamp-ms':1700000002000,'snapshot-id':1001}],"
      + "'metadata-log':[{'timestamp-ms':1700000000000,'metadata-file':'file:/wh/db/t/metadata/v1.metadata.json'}]";

  static String snapshot(long id, Long parent, Long seq, long ts, Long firstRowId, Long addedRows) {
    return "{" + (seq == null ? "" : "'sequence-number':" + seq + ",") + "'snapshot-id':" + id
        + (parent == null ? "" : ",'parent-snapshot-id':" + parent) + ",'timestamp-ms':" + ts
        + ",'summary':{'operation':'append'},'manifest-list':'file:/wh/db/t/metadata/snap-" + id + ".avro','schema-id':1"
        + (firstRowId == null ? "" : ",'first-row-id':" + firstRowId) + (addedRows == null ? "" : ",'added-rows':" + addedRows) + "}";
  }

  static void base(String name, String json) {
    String file = "file:/wh/db/t/metadata/" + name + ".metadata.json";
    TableMetadata md = TableMetadataParser.fromJson(file, q(json)); // Java must accept every base
    baseFiles.put(name, file);
    ObjectNode b = bases.putObject(name);
    b.put("metadata-file", file);
    b.set("metadata", read(q(json)));
  }

  static void bases() {
    String common = "'table-uuid':'9c12d441-03fe-4693-9a96-a0705ddf69c1','location':'file:/wh/db/t','last-updated-ms':1700000002000,"
        + "'last-column-id':3,'current-schema-id':1,'schemas':[" + SCHEMA0 + "," + SCHEMA1 + "]," + SPECS + ORDERS
        + "'properties':{'write.parquet.compression-codec':'zstd','owner':'ew'},";
    base("v2", "{'format-version':2," + common + "'last-sequence-number':2," + REFS
        + "'snapshots':[" + snapshot(1000, null, 1L, 1700000001000L, null, null) + ","
        + snapshot(1001, 1000L, 2L, 1700000002000L, null, null) + "]," + STATS + LOGS + "}");
    base("v3", "{'format-version':3," + common + "'last-sequence-number':2,'next-row-id':8," + REFS
        + "'snapshots':[" + snapshot(1000, null, 1L, 1700000001000L, 0L, 5L) + ","
        + snapshot(1001, 1000L, 2L, 1700000002000L, 5L, 3L) + "]," + STATS + LOGS + "}");
    base("v1", "{'format-version':1,'table-uuid':'9c12d441-03fe-4693-9a96-a0705ddf69c1','location':'file:/wh/db/t',"
        + "'last-updated-ms':1700000002000,'last-column-id':3,'schema':" + SCHEMA1 + ",'current-schema-id':1,'schemas':["
        + SCHEMA0 + "," + SCHEMA1 + "],'partition-spec':[{'name':'cat','transform':'identity','source-id':2,'field-id':1000}],"
        + SPECS + ORDERS + "'properties':{'owner':'ew'},'current-snapshot-id':1001,"
        + "'refs':{'main':{'snapshot-id':1001,'type':'branch'}},'snapshots':["
        + snapshot(1000, null, null, 1700000001000L, null, null) + "," + snapshot(1001, 1000L, null, 1700000002000L, null, null)
        + "]," + LOGS + "}");
    base("empty", "{'format-version':2,'table-uuid':'9c12d441-03fe-4693-9a96-a0705ddf69c1','location':'file:/wh/db/t',"
        + "'last-updated-ms':1700000002000,'last-column-id':3,'current-schema-id':1,'schemas':[" + SCHEMA1 + "],"
        + SPECS + ORDERS + "'properties':{},'last-sequence-number':0,'snapshots':[],"
        + "'metadata-log':[{'timestamp-ms':1700000000000,'metadata-file':'file:/wh/db/t/metadata/v1.metadata.json'}]}");
    // v1 may leave sort orders out; Java's parser gives the table the unsorted order.
    base("v1-no-sort", "{'format-version':1,'table-uuid':'9c12d441-03fe-4693-9a96-a0705ddf69c1','location':'file:/wh/db/t',"
        + "'last-updated-ms':1700000002000,'last-column-id':3,'schema':" + SCHEMA1 + ",'current-schema-id':1,'schemas':["
        + SCHEMA1 + "],'partition-spec':[],'default-spec-id':0,'partition-specs':[{'spec-id':0,'fields':[]}],"
        + "'last-partition-id':999,'properties':{},'snapshots':[]}");
    // Two statistics files for one snapshot, which Java's parser keeps.
    base("v2-dup-stats", "{'format-version':2," + common + "'last-sequence-number':2," + REFS
        + "'snapshots':[" + snapshot(1000, null, 1L, 1700000001000L, null, null) + ","
        + snapshot(1001, 1000L, 2L, 1700000002000L, null, null) + "],"
        + "'statistics':[{'snapshot-id':1000,'statistics-path':'file:/wh/db/t/metadata/stats-1000a.puffin','file-size-in-bytes':100,"
        + "'file-footer-size-in-bytes':20,'blob-metadata':[]},{'snapshot-id':1000,'statistics-path':'file:/wh/db/t/metadata/stats-1000b.puffin',"
        + "'file-size-in-bytes':101,'file-footer-size-in-bytes':21,'blob-metadata':[]}],"
        + "'partition-statistics':[{'snapshot-id':1000,'statistics-path':'file:/wh/db/t/metadata/pstats-1000a.parquet','file-size-in-bytes':50},"
        + "{'snapshot-id':1000,'statistics-path':'file:/wh/db/t/metadata/pstats-1000b.parquet','file-size-in-bytes':51}]," + LOGS + "}");
    // Write defaults, for comparing a schema whose defaults are spelled differently.
    base("v3-defaults", "{'format-version':3,'table-uuid':'9c12d441-03fe-4693-9a96-a0705ddf69c1','location':'file:/wh/db/t',"
        + "'last-updated-ms':1700000002000,'last-column-id':3,'current-schema-id':0,'schemas':[" + SCHEMA_DEFAULTS + "],"
        + "'default-spec-id':0,'partition-specs':[{'spec-id':0,'fields':[]}],'last-partition-id':999,"
        + "'default-sort-order-id':0,'sort-orders':[{'order-id':0,'fields':[]}],'properties':{},'last-sequence-number':0,"
        + "'next-row-id':0,'snapshots':[]}");
  }

  // A struct, a list and a map whose own ids are above their contents'.
  static final String SCHEMA_NESTED = "{'type':'struct','schema-id':2,'fields':["
      + "{'id':1,'name':'id','required':true,'type':'long'},{'id':2,'name':'cat','required':false,'type':'string'},"
      + "{'id':3,'name':'ts','required':false,'type':'timestamptz'},"
      + "{'id':10,'name':'s','required':false,'type':{'type':'struct','fields':[{'id':4,'name':'x','required':false,'type':'int'}]}},"
      + "{'id':12,'name':'l','required':false,'type':{'type':'list','element-id':5,'element-required':false,'element':'int'}},"
      + "{'id':14,'name':'m','required':false,'type':{'type':'map','key-id':6,'key':'int','value-id':7,'value-required':false,'value':'int'}}]}";

  static final String SCHEMA_DEFAULTS ="{'type':'struct','schema-id':0,'fields':["
      + "{'id':1,'name':'id','required':true,'type':'long'},"
      + "{'id':2,'name':'cat','required':false,'type':'string','write-default':'a'},"
      + "{'id':3,'name':'f','required':false,'type':'float','write-default':1.0}]}";

  // ---- parse ------------------------------------------------------------------------------------------------------

  static void parseUpdate(String name, String json) {
    ObjectNode c = parse.addObject();
    c.put("name", name);
    c.put("kind", "update");
    c.set("json", read(q(json)));
    try {
      c.set("written", read(MetadataUpdateParser.toJson(MetadataUpdateParser.fromJson(q(json)))));
    } catch (RuntimeException e) {
      error(c, e);
    }
  }

  static void parseRequirement(String name, String json) {
    ObjectNode c = parse.addObject();
    c.put("name", name);
    c.put("kind", "requirement");
    c.set("json", read(q(json)));
    try {
      c.set("written", read(UpdateRequirementParser.toJson(UpdateRequirementParser.fromJson(q(json)))));
    } catch (RuntimeException e) {
      error(c, e);
    }
  }

  static final String S1002 = snapshot(1002, 1001L, 3L, 1700000003000L, null, null);
  static final String SCHEMA_NEW = "{'type':'struct','schema-id':7,'fields':[{'id':1,'name':'id','required':true,'type':'long'},"
      + "{'id':2,'name':'cat','required':false,'type':'string'},{'id':3,'name':'ts','required':false,'type':'timestamptz'},"
      + "{'id':4,'name':'note','required':false,'type':'string','doc':'free text'}]}";
  static final String SPEC_NEW = "{'spec-id':9,'fields':[{'name':'id_bucket','transform':'bucket[4]','source-id':1,'field-id':1001}]}";
  static final String ORDER_NEW = "{'order-id':9,'fields':[{'transform':'day','source-id':3,'direction':'desc','null-order':'nulls-last'}]}";
  static final String STATS_1001 = "{'snapshot-id':1001,'statistics-path':'file:/wh/db/t/metadata/stats-1001.puffin',"
      + "'file-size-in-bytes':200,'file-footer-size-in-bytes':30,'blob-metadata':[{'type':'apache-datasketches-theta-v1',"
      + "'snapshot-id':1001,'sequence-number':2,'fields':[1,2],'properties':{'ndv':'3'}}]}";
  static final String PSTATS_1001 = "{'snapshot-id':1001,'statistics-path':'file:/wh/db/t/metadata/pstats-1001.parquet','file-size-in-bytes':60}";
  static final String KEY = "{'key-id':'k1','encrypted-key-metadata':'AAEC','encrypted-by-id':'kek','properties':{'p':'v'}}";

  static void parses() {
    parseUpdate("assign-uuid", "{'action':'assign-uuid','uuid':'2cc52516-5e73-41f2-b139-545d41a4e151'}");
    parseUpdate("upgrade-format-version", "{'action':'upgrade-format-version','format-version':3}");
    parseUpdate("add-schema", "{'action':'add-schema','schema':" + SCHEMA_NEW + ",'last-column-id':4}");
    parseUpdate("add-schema without last-column-id", "{'action':'add-schema','schema':" + SCHEMA_NEW + "}");
    parseUpdate("add-schema with identifier fields", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,"
        + "'identifier-field-ids':[1],'fields':[{'id':1,'name':'id','required':true,'type':'long'}]}}");
    parseUpdate("add-schema without schema-id", "{'action':'add-schema','schema':{'type':'struct','fields':["
        + "{'id':1,'name':'id','required':true,'type':'long'}]}}");
    parseUpdate("add-schema with a nested schema", "{'action':'add-schema','schema':" + SCHEMA_NESTED + "}");
    parseUpdate("identifier field optional", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,"
        + "'identifier-field-ids':[2],'fields':[{'id':1,'name':'id','required':true,'type':'long'},{'id':2,'name':'cat','required':false,'type':'string'}]}}");
    parseUpdate("identifier field missing", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,"
        + "'identifier-field-ids':[9],'fields':[{'id':1,'name':'id','required':true,'type':'long'}]}}");
    parseUpdate("identifier field float", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,"
        + "'identifier-field-ids':[1],'fields':[{'id':1,'name':'x','required':true,'type':'float'}]}}");
    parseUpdate("identifier field double", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,"
        + "'identifier-field-ids':[1],'fields':[{'id':1,'name':'x','required':true,'type':'double'}]}}");
    parseUpdate("identifier field a struct", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,"
        + "'identifier-field-ids':[1],'fields':[{'id':1,'name':'s','required':true,'type':{'type':'struct','fields':["
        + "{'id':2,'name':'x','required':true,'type':'int'}]}}]}}");
    parseUpdate("identifier field in a required struct", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,"
        + "'identifier-field-ids':[2],'fields':[{'id':1,'name':'s','required':true,'type':{'type':'struct','fields':["
        + "{'id':2,'name':'x','required':true,'type':'int'}]}}]}}");
    parseUpdate("identifier field in an optional struct", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,"
        + "'identifier-field-ids':[2],'fields':[{'id':1,'name':'s','required':false,'type':{'type':'struct','fields':["
        + "{'id':2,'name':'x','required':true,'type':'int'}]}}]}}");
    parseUpdate("identifier field in a list", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,"
        + "'identifier-field-ids':[3],'fields':[{'id':1,'name':'l','required':true,'type':{'type':'list','element-id':2,"
        + "'element-required':true,'element':{'type':'struct','fields':[{'id':3,'name':'x','required':true,'type':'int'}]}}}]}}");
    parseUpdate("identifier field in a map", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,"
        + "'identifier-field-ids':[2],'fields':[{'id':1,'name':'m','required':true,'type':{'type':'map','key-id':2,"
        + "'key':'int','value-id':3,'value-required':true,'value':'int'}}]}}");
    parseUpdate("add-schema with two fields sharing an id", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':[{'id':1,'name':'a','required':true,'type':'long'},{'id':1,'name':'b','required':true,'type':'long'}]}}");
    parseUpdate("add-schema with a nested field reusing its parent's id", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':[{'id':1,'name':'s','required':true,'type':{'type':'struct','fields':[{'id':1,'name':'x','required':true,'type':'long'}]}}]}}");
    parseUpdate("add-schema with a nested field reusing a sibling's id", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':[{'id':1,'name':'a','required':true,'type':'long'},{'id':2,'name':'s','required':true,'type':{'type':'struct','fields':[{'id':1,'name':'x','required':true,'type':'long'}]}}]}}");
    parseUpdate("add-schema with a list element reusing the list's id", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':[{'id':1,'name':'l','required':true,'type':{'type':'list','element-id':1,'element-required':true,'element':'long'}}]}}");
    parseUpdate("add-schema with a struct in a list sharing an id", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':[{'id':1,'name':'l','required':true,'type':{'type':'list','element-id':2,'element-required':true,'element':{'type':'struct','fields':[{'id':3,'name':'x','required':true,'type':'long'},{'id':3,'name':'z','required':true,'type':'long'}]}}}]}}");
    parseUpdate("add-schema with a map value reusing the key's id", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':[{'id':1,'name':'m','required':true,'type':{'type':'map','key-id':2,'key':'int','value-id':3,'value-required':true,'value':{'type':'struct','fields':[{'id':2,'name':'y','required':true,'type':'long'}]}}}]}}");
    parseUpdate("identifier field sharing its parent's id", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'identifier-field-ids':[1],'fields':[{'id':1,'name':'s','required':true,'type':{'type':'struct','fields':[{'id':1,'name':'x','required':true,'type':'long'}]}}]}}");
    parseUpdate("identifier field sharing an id with another field", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'identifier-field-ids':[1],'fields':[{'id':1,'name':'a','required':true,'type':'long'},{'id':1,'name':'b','required':true,'type':'long'}]}}");
    parseUpdate("identifier field a variant", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'identifier-field-ids':[1],'fields':[{'id':1,'name':'v','required':true,'type':'variant'}]}}");
    parseUpdate("identifier field a geometry", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'identifier-field-ids':[1],'fields':[{'id':1,'name':'g','required':true,'type':'geometry'}]}}");
    parseUpdate("add-snapshot without snapshot-id", "{'action':'add-snapshot','snapshot':{'sequence-number':3,"
        + "'parent-snapshot-id':1001,'timestamp-ms':1700000003000,'summary':{'operation':'append'},'manifest-list':'file:/m.avro','schema-id':1}}");
    parseUpdate("add-snapshot without timestamp-ms", "{'action':'add-snapshot','snapshot':{'sequence-number':3,'snapshot-id':1002,"
        + "'parent-snapshot-id':1001,'summary':{'operation':'append'},'manifest-list':'file:/m.avro','schema-id':1}}");
    parseUpdate("add-snapshot without manifest-list", "{'action':'add-snapshot','snapshot':{'sequence-number':3,'snapshot-id':1002,"
        + "'parent-snapshot-id':1001,'timestamp-ms':1700000003000,'summary':{'operation':'append'},'schema-id':1}}");
    parseUpdate("add-snapshot with a null manifest-list", "{'action':'add-snapshot','snapshot':{'sequence-number':3,'snapshot-id':1002,"
        + "'parent-snapshot-id':1001,'timestamp-ms':1700000003000,'summary':{'operation':'append'},'manifest-list':null,'schema-id':1}}");
    parseUpdate("add-snapshot with a numeric manifest-list", "{'action':'add-snapshot','snapshot':{'sequence-number':3,'snapshot-id':1002,"
        + "'parent-snapshot-id':1001,'timestamp-ms':1700000003000,'summary':{'operation':'append'},'manifest-list':5,'schema-id':1}}");
    parseUpdate("add-snapshot with a null snapshot-id", "{'action':'add-snapshot','snapshot':{'sequence-number':3,'snapshot-id':null,"
        + "'parent-snapshot-id':1001,'timestamp-ms':1700000003000,'summary':{'operation':'append'},'manifest-list':'file:/m.avro','schema-id':1}}");
    parseUpdate("add-snapshot with a null timestamp-ms", "{'action':'add-snapshot','snapshot':{'sequence-number':3,'snapshot-id':1002,"
        + "'parent-snapshot-id':1001,'timestamp-ms':null,'summary':{'operation':'append'},'manifest-list':'file:/m.avro','schema-id':1}}");
    parseUpdate("add-snapshot without summary","{'action':'add-snapshot','snapshot':{'sequence-number':3,'snapshot-id':1002,"
        + "'parent-snapshot-id':1001,'timestamp-ms':1700000003000,'manifest-list':'file:/m.avro','schema-id':1}}");
    parseUpdate("set-current-schema", "{'action':'set-current-schema','schema-id':-1}");
    parseUpdate("add-spec", "{'action':'add-spec','spec':" + SPEC_NEW + "}");
    parseUpdate("add-spec without spec-id", "{'action':'add-spec','spec':{'fields':[]}}");
    parseUpdate("add-spec field without field-id", "{'action':'add-spec','spec':{'spec-id':2,'fields':[{'name':'id_bucket','transform':'bucket[4]','source-id':1}]}}");
    parseUpdate("set-default-spec", "{'action':'set-default-spec','spec-id':-1}");
    parseUpdate("add-sort-order", "{'action':'add-sort-order','sort-order':" + ORDER_NEW + "}");
    parseUpdate("set-default-sort-order", "{'action':'set-default-sort-order','sort-order-id':-1}");
    parseUpdate("add-snapshot", "{'action':'add-snapshot','snapshot':" + S1002 + "}");
    parseUpdate("add-snapshot v3", "{'action':'add-snapshot','snapshot':" + snapshot(1002, 1001L, 3L, 1700000003000L, 8L, 4L) + "}");
    parseUpdate("add-snapshot without sequence number", "{'action':'add-snapshot','snapshot':" + snapshot(1002, 1001L, null, 1700000003000L, null, null) + "}");
    parseUpdate("add-snapshot first-row-id without added-rows", "{'action':'add-snapshot','snapshot':" + snapshot(1002, 1001L, 3L, 1700000003000L, 8L, null) + "}");
    parseUpdate("set-snapshot-ref branch", "{'action':'set-snapshot-ref','ref-name':'b2','snapshot-id':1001,'type':'branch',"
        + "'min-snapshots-to-keep':3,'max-snapshot-age-ms':1000,'max-ref-age-ms':2000}");
    parseUpdate("set-snapshot-ref tag", "{'action':'set-snapshot-ref','ref-name':'t2','snapshot-id':1001,'type':'tag','max-ref-age-ms':2000}");
    parseUpdate("set-snapshot-ref type in upper case", "{'action':'set-snapshot-ref','ref-name':'main','snapshot-id':1001,'type':'BRANCH'}");
    parseUpdate("set-snapshot-ref tag with min-snapshots-to-keep", "{'action':'set-snapshot-ref','ref-name':'t2','snapshot-id':1001,'type':'tag','min-snapshots-to-keep':1}");
    parseUpdate("set-snapshot-ref without type", "{'action':'set-snapshot-ref','ref-name':'main','snapshot-id':1001}");
    parseUpdate("set-snapshot-ref unknown type", "{'action':'set-snapshot-ref','ref-name':'main','snapshot-id':1001,'type':'twig'}");
    parseUpdate("remove-snapshot-ref", "{'action':'remove-snapshot-ref','ref-name':'b1'}");
    parseUpdate("remove-snapshots", "{'action':'remove-snapshots','snapshot-ids':[1000,1001]}");
    parseUpdate("remove-snapshots without ids", "{'action':'remove-snapshots'}");
    parseUpdate("set-location", "{'action':'set-location','location':'file:/wh/db/t2'}");
    parseUpdate("set-location without location", "{'action':'set-location'}");
    parseUpdate("set-properties", "{'action':'set-properties','updates':{'a':'1','b':'2'}}");
    parseUpdate("set-properties legacy key", "{'action':'set-properties','updated':{'a':'1'}}");
    parseUpdate("set-properties both keys", "{'action':'set-properties','updates':{'a':'1'},'updated':{'b':'2'}}");
    parseUpdate("set-properties non-string value", "{'action':'set-properties','updates':{'a':1}}");
    parseUpdate("remove-properties", "{'action':'remove-properties','removals':['a','b']}");
    parseUpdate("remove-properties legacy key", "{'action':'remove-properties','removed':['a']}");
    parseUpdate("set-statistics", "{'action':'set-statistics','snapshot-id':1001,'statistics':" + STATS_1001 + "}");
    parseUpdate("set-statistics top-level id disagrees", "{'action':'set-statistics','snapshot-id':5,'statistics':" + STATS_1001 + "}");
    parseUpdate("set-statistics without top-level id", "{'action':'set-statistics','statistics':" + STATS_1001 + "}");
    parseUpdate("remove-statistics", "{'action':'remove-statistics','snapshot-id':1000}");
    parseUpdate("set-partition-statistics", "{'action':'set-partition-statistics','partition-statistics':" + PSTATS_1001 + "}");
    parseUpdate("remove-partition-statistics", "{'action':'remove-partition-statistics','snapshot-id':1000}");
    parseUpdate("remove-partition-specs", "{'action':'remove-partition-specs','spec-ids':[0]}");
    parseUpdate("remove-schemas", "{'action':'remove-schemas','schema-ids':[0]}");
    parseUpdate("add-encryption-key", "{'action':'add-encryption-key','encryption-key':" + KEY + "}");
    parseUpdate("remove-encryption-key", "{'action':'remove-encryption-key','key-id':'k1'}");
    parseUpdate("action in upper case", "{'action':'SET-LOCATION','location':'file:/wh/db/t2'}");
    parseUpdate("unknown field ignored", "{'action':'set-location','location':'file:/wh/db/t2','extra':true}");
    parseUpdate("missing action", "{'location':'file:/wh/db/t2'}");
    parseUpdate("unknown action", "{'action':'frobnicate'}");
    parseUpdate("format version as a string", "{'action':'upgrade-format-version','format-version':'3'}");
    parseUpdate("schema id as a string", "{'action':'set-current-schema','schema-id':'1'}");

    parseRequirement("assert-create", "{'type':'assert-create'}");
    parseRequirement("assert-table-uuid", "{'type':'assert-table-uuid','uuid':'9c12d441-03fe-4693-9a96-a0705ddf69c1'}");
    parseRequirement("assert-ref-snapshot-id", "{'type':'assert-ref-snapshot-id','ref':'main','snapshot-id':1001}");
    parseRequirement("assert-ref-snapshot-id null", "{'type':'assert-ref-snapshot-id','ref':'main','snapshot-id':null}");
    parseRequirement("assert-ref-snapshot-id without snapshot-id", "{'type':'assert-ref-snapshot-id','ref':'main'}");
    parseRequirement("assert-last-assigned-field-id", "{'type':'assert-last-assigned-field-id','last-assigned-field-id':3}");
    parseRequirement("assert-current-schema-id", "{'type':'assert-current-schema-id','current-schema-id':1}");
    parseRequirement("assert-last-assigned-partition-id", "{'type':'assert-last-assigned-partition-id','last-assigned-partition-id':1000}");
    parseRequirement("assert-default-spec-id", "{'type':'assert-default-spec-id','default-spec-id':1}");
    parseRequirement("assert-default-sort-order-id", "{'type':'assert-default-sort-order-id','default-sort-order-id':1}");
    parseRequirement("type in upper case", "{'type':'ASSERT-CREATE'}");
    parseRequirement("missing type", "{'uuid':'x'}");
    parseRequirement("unknown type", "{'type':'assert-sunny'}");
    parseRequirement("missing field", "{'type':'assert-current-schema-id'}");
    parseRequirement("id as a string", "{'type':'assert-current-schema-id','current-schema-id':'1'}");
  }

  // ---- apply ------------------------------------------------------------------------------------------------------

  static Method CatalogHandlers_isCreate;
  static Method create;
  static Method commit;

  static void apply(String name, String base, String requirements, String updates) {
    ObjectNode c = apply.addObject();
    c.put("name", name);
    c.put("base", base);
    String request = q("{'requirements':[" + requirements + "],'updates':[" + updates + "]}");
    c.set("request", read(request));
    try {
      UpdateTableRequest req = UpdateTableRequestParser.fromJson(request);
      TableMetadata before = base == null ? null : TableMetadataParser.fromJson(baseFiles.get(base), read(q(
          bases.get(base).get("metadata").toString())));
      Ops ops = new Ops(before);
      TableMetadata after;
      boolean isCreate;
      try {
        // CatalogHandlers.updateTable: isCreate (which refuses assert-create mixed with other requirements), then
        // create or commit.
        isCreate = (Boolean) CatalogHandlers_isCreate.invoke(null, req);
        after = (TableMetadata) (isCreate ? create : commit).invoke(null, ops, req);
      } catch (InvocationTargetException e) {
        throw (RuntimeException) e.getCause();
      } catch (IllegalAccessException e) {
        throw new IllegalStateException(e);
      }
      if (after == before) {
        c.put("unchanged", true);
        return;
      }
      ObjectNode json = (ObjectNode) read(TableMetadataParser.toJson(after));
      long now = after.lastUpdatedMillis();
      json.put("last-updated-ms", "<now>");
      if (json.get("snapshot-log") instanceof ArrayNode log)
        for (JsonNode entry : log)
          if (entry.get("timestamp-ms").asLong() == now)
            ((ObjectNode) entry).put("timestamp-ms", "<now>");
      boolean assigned = req.updates().stream().anyMatch(u -> u instanceof org.apache.iceberg.MetadataUpdate.AssignUUID);
      if (isCreate && !assigned)
        json.put("table-uuid", "<random>");
      c.set("result", json);
    } catch (RuntimeException e) {
      error(c, e);
    }
  }

  static final String UUID = "'9c12d441-03fe-4693-9a96-a0705ddf69c1'";
  static final String PROP = "{'action':'set-properties','updates':{'k':'v'}}";

  static String ref(String name, long id, String type) {
    return "{'action':'set-snapshot-ref','ref-name':'" + name + "','snapshot-id':" + id + ",'type':'" + type + "'}";
  }

  static String addSnapshot(String snapshot) { return "{'action':'add-snapshot','snapshot':" + snapshot + "}"; }

  static void applies() {
    // Requirements, each with an update that changes something, so a pass shows as a new version.
    apply("assert-table-uuid passes", "v2", "{'type':'assert-table-uuid','uuid':" + UUID + "}", PROP);
    apply("assert-table-uuid ignores case", "v2", "{'type':'assert-table-uuid','uuid':'9C12D441-03FE-4693-9A96-A0705DDF69C1'}", PROP);
    apply("assert-table-uuid fails", "v2", "{'type':'assert-table-uuid','uuid':'2cc52516-5e73-41f2-b139-545d41a4e151'}", PROP);
    apply("assert-ref-snapshot-id passes", "v2", "{'type':'assert-ref-snapshot-id','ref':'main','snapshot-id':1001}", PROP);
    apply("assert-ref-snapshot-id changed", "v2", "{'type':'assert-ref-snapshot-id','ref':'main','snapshot-id':1000}", PROP);
    apply("assert-ref-snapshot-id tag changed", "v2", "{'type':'assert-ref-snapshot-id','ref':'t1','snapshot-id':1001}", PROP);
    apply("assert-ref-snapshot-id created concurrently", "v2", "{'type':'assert-ref-snapshot-id','ref':'b1','snapshot-id':null}", PROP);
    apply("assert-ref-snapshot-id missing", "v2", "{'type':'assert-ref-snapshot-id','ref':'nope','snapshot-id':1000}", PROP);
    apply("assert-ref-snapshot-id absent as expected", "v2", "{'type':'assert-ref-snapshot-id','ref':'nope','snapshot-id':null}", PROP);
    apply("assert-ref-snapshot-id on an empty table", "empty", "{'type':'assert-ref-snapshot-id','ref':'main','snapshot-id':null}", PROP);
    apply("assert-last-assigned-field-id passes", "v2", "{'type':'assert-last-assigned-field-id','last-assigned-field-id':3}", PROP);
    apply("assert-last-assigned-field-id fails", "v2", "{'type':'assert-last-assigned-field-id','last-assigned-field-id':4}", PROP);
    apply("assert-current-schema-id passes", "v2", "{'type':'assert-current-schema-id','current-schema-id':1}", PROP);
    apply("assert-current-schema-id fails", "v2", "{'type':'assert-current-schema-id','current-schema-id':0}", PROP);
    apply("assert-last-assigned-partition-id passes", "v2", "{'type':'assert-last-assigned-partition-id','last-assigned-partition-id':1000}", PROP);
    apply("assert-last-assigned-partition-id fails", "v2", "{'type':'assert-last-assigned-partition-id','last-assigned-partition-id':999}", PROP);
    apply("assert-default-spec-id passes", "v2", "{'type':'assert-default-spec-id','default-spec-id':1}", PROP);
    apply("assert-default-spec-id fails", "v2", "{'type':'assert-default-spec-id','default-spec-id':0}", PROP);
    apply("assert-default-sort-order-id passes", "v2", "{'type':'assert-default-sort-order-id','default-sort-order-id':1}", PROP);
    apply("assert-default-sort-order-id fails", "v2", "{'type':'assert-default-sort-order-id','default-sort-order-id':0}", PROP);
    apply("requirements checked in order", "v2", "{'type':'assert-current-schema-id','current-schema-id':0},"
        + "{'type':'assert-table-uuid','uuid':'2cc52516-5e73-41f2-b139-545d41a4e151'}", PROP);
    apply("a failed requirement with no updates", "v2", "{'type':'assert-current-schema-id','current-schema-id':0}", "");
    apply("no requirements and no updates", "v2", "", "");
    apply("assert-create on an existing table", "v2", "{'type':'assert-create'}", PROP);
    apply("assert-create with another requirement", null, "{'type':'assert-create'},{'type':'assert-table-uuid','uuid':" + UUID + "}", PROP);

    // Create (CatalogHandlers.create), with the updates RESTSessionCatalog sends for a create transaction.
    String createUpdates = "{'action':'assign-uuid','uuid':'2cc52516-5e73-41f2-b139-545d41a4e151'},"
        + "{'action':'upgrade-format-version','format-version':3},"
        + "{'action':'add-schema','schema':" + SCHEMA1.replace("'schema-id':1", "'schema-id':0") + ",'last-column-id':3},"
        + "{'action':'set-current-schema','schema-id':-1},"
        + "{'action':'add-spec','spec':{'spec-id':0,'fields':[{'name':'cat','transform':'identity','source-id':2,'field-id':1000}]}},"
        + "{'action':'set-default-spec','spec-id':-1},"
        + "{'action':'add-sort-order','sort-order':{'order-id':1,'fields':[{'transform':'identity','source-id':1,'direction':'asc','null-order':'nulls-first'}]}},"
        + "{'action':'set-default-sort-order','sort-order-id':-1},"
        + "{'action':'set-location','location':'file:/wh/db/t'},"
        + "{'action':'set-properties','updates':{'write.parquet.compression-codec':'zstd'}}";
    apply("create", null, "{'type':'assert-create'}", createUpdates);
    apply("create and append", null, "{'type':'assert-create'}", createUpdates + ","
        + addSnapshot(snapshot(1, null, 1L, 1700000003000L, 0L, 4L)) + "," + ref("main", 1, "branch"));
    apply("create at the default version", null, "{'type':'assert-create'}", createUpdates
        .replace("{'action':'assign-uuid','uuid':'2cc52516-5e73-41f2-b139-545d41a4e151'},", "")
        .replace("{'action':'upgrade-format-version','format-version':3},", ""));
    apply("create v1", null, "{'type':'assert-create'}", createUpdates.replace("'format-version':3", "'format-version':1"));
    apply("create unpartitioned", null, "{'type':'assert-create'}", createUpdates.replace(
        "'fields':[{'name':'cat','transform':'identity','source-id':2,'field-id':1000}]", "'fields':[]"));
    apply("create without a location", null, "{'type':'assert-create'}", createUpdates.replace(
        "{'action':'set-location','location':'file:/wh/db/t'},", ""));
    apply("create without a schema", null, "{'type':'assert-create'}", "{'action':'set-location','location':'file:/wh/db/t'}");
    apply("create with no updates", null, "{'type':'assert-create'}", "");
    apply("create with only no-op updates", null, "{'type':'assert-create'}", "{'action':'upgrade-format-version','format-version':2}");

    // Schemas whose ids or defaults need care
    apply("add-schema with a nested schema", "v2", "", "{'action':'add-schema','schema':" + SCHEMA_NESTED + "},"
        + "{'action':'set-current-schema','schema-id':-1}");
    apply("add-schema identical but for a string default's escapes", "v3-defaults", "", "{'action':'add-schema','schema':"
        + SCHEMA_DEFAULTS.replace("'write-default':'a'", "'write-default':'\\u0061'") + "},{'action':'set-current-schema','schema-id':-1}");
    apply("add-schema identical but for a float default's spelling", "v3-defaults", "", "{'action':'add-schema','schema':"
        + SCHEMA_DEFAULTS.replace("'write-default':1.0", "'write-default':1") + "},{'action':'set-current-schema','schema-id':-1}");
    apply("add-schema identical but for a float default's sign", "v3-defaults", "", "{'action':'add-schema','schema':"
        + SCHEMA_DEFAULTS.replace("'write-default':1.0", "'write-default':0.0") + "},{'action':'add-schema','schema':" + SCHEMA_DEFAULTS.replace("'write-default':1.0", "'write-default':-0.0")
        + "},{'action':'set-current-schema','schema-id':-1}");
    apply("add-schema with a different default", "v3-defaults", "", "{'action':'add-schema','schema':"
        + SCHEMA_DEFAULTS.replace("'write-default':'a'", "'write-default':'b'") + "},{'action':'set-current-schema','schema-id':-1}");

    // Making a schema current re-binds every spec and sort order to it
    apply("set-current-schema whose names conflict with a spec", "v2", "", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':["
        + "{'id':1,'name':'id','required':true,'type':'long'},{'id':2,'name':'category','required':false,'type':'string'},"
        + "{'id':3,'name':'ts','required':false,'type':'timestamptz'},{'id':5,'name':'cat','required':false,'type':'string'}]}},"
        + "{'action':'set-current-schema','schema-id':-1}");
    apply("set-current-schema dropping a non-default spec's source", "v2", "", "{'action':'set-default-spec','spec-id':0},"
        + "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':["
        + "{'id':1,'name':'id','required':true,'type':'long'},{'id':3,'name':'ts','required':false,'type':'timestamptz'}]}},"
        + "{'action':'set-current-schema','schema-id':-1}");
    apply("set-current-schema dropping a non-default sort order's source", "v2", "", "{'action':'set-default-sort-order','sort-order-id':0},"
        + "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':["
        + "{'id':2,'name':'cat','required':false,'type':'string'},{'id':3,'name':'ts','required':false,'type':'timestamptz'}]}},"
        + "{'action':'set-current-schema','schema-id':-1}");

    // Bases Java's parser fills in or keeps as they are
    apply("set-properties on v1 without sort orders", "v1-no-sort", "", PROP);
    apply("append on v1 without sort orders", "v1-no-sort", "", addSnapshot(snapshot(1, null, null, 1700000003000L, null, null))
        + "," + ref("main", 1, "branch"));
    apply("set-statistics replaces every file of the snapshot", "v2-dup-stats", "", "{'action':'set-statistics','statistics':"
        + STATS_1001.replace("'snapshot-id':1001", "'snapshot-id':1000").replace("stats-1001", "stats-1000c") + "}");
    apply("remove-statistics removes every file of the snapshot", "v2-dup-stats", "", "{'action':'remove-statistics','snapshot-id':1000}");
    apply("set-partition-statistics replaces every file of the snapshot", "v2-dup-stats", "", "{'action':'set-partition-statistics','partition-statistics':"
        + PSTATS_1001.replace("'snapshot-id':1001", "'snapshot-id':1000").replace("pstats-1001", "pstats-1000c") + "}");
    apply("remove-partition-statistics removes every file of the snapshot", "v2-dup-stats", "", "{'action':'remove-partition-statistics','snapshot-id':1000}");

    // assign-uuid and upgrade-format-version
    apply("assign-uuid same", "v2", "", "{'action':'assign-uuid','uuid':" + UUID + "}");
    apply("assign-uuid different", "v2", "", "{'action':'assign-uuid','uuid':'2cc52516-5e73-41f2-b139-545d41a4e151'}");
    apply("assign-uuid upper case", "v2", "", "{'action':'assign-uuid','uuid':'9C12D441-03FE-4693-9A96-A0705DDF69C1'}");
    apply("upgrade 2 to 3", "v2", "", "{'action':'upgrade-format-version','format-version':3}");
    apply("upgrade 2 to 2", "v2", "", "{'action':'upgrade-format-version','format-version':2}");
    apply("upgrade 3 to 2", "v3", "", "{'action':'upgrade-format-version','format-version':2}");
    apply("upgrade 2 to 4", "v2", "", "{'action':'upgrade-format-version','format-version':4}");
    apply("upgrade 2 to 5", "v2", "", "{'action':'upgrade-format-version','format-version':5}");
    apply("upgrade 1 to 2", "v1", "", "{'action':'upgrade-format-version','format-version':2}");
    apply("upgrade 1 to 3", "v1", "", "{'action':'upgrade-format-version','format-version':3}");
    apply("upgrade then append v3", "v2", "", "{'action':'upgrade-format-version','format-version':3},"
        + addSnapshot(snapshot(1002, 1001L, 3L, 1700000003000L, 0L, 4L)) + "," + ref("main", 1002, "branch"));

    // Schemas
    apply("add-schema and make it current", "v2", "", "{'action':'add-schema','schema':" + SCHEMA_NEW + ",'last-column-id':99},"
        + "{'action':'set-current-schema','schema-id':-1}");
    apply("add-schema only", "v2", "", "{'action':'add-schema','schema':" + SCHEMA_NEW + "}");
    apply("add-schema identical to the current one, then last added", "v2", "",
        "{'action':'add-schema','schema':" + SCHEMA1 + "},{'action':'set-current-schema','schema-id':-1}");
    apply("add-schema identical to an older one, then last added", "v2", "",
        "{'action':'add-schema','schema':" + SCHEMA0.replace("'schema-id':0", "'schema-id':5") + "},{'action':'set-current-schema','schema-id':-1}");
    apply("add-schema identical to an older one, then by id", "v2", "",
        "{'action':'add-schema','schema':" + SCHEMA0.replace("'schema-id':0", "'schema-id':5") + "},{'action':'set-current-schema','schema-id':0}");
    apply("add-schema twice, then last added", "v2", "", "{'action':'add-schema','schema':" + SCHEMA_NEW + "},"
        + "{'action':'add-schema','schema':" + SCHEMA_NEW.replace("'free text'", "'other'") + "},{'action':'set-current-schema','schema-id':-1}");
    apply("add-schema with a v3 type on v2", "v2", "", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':["
        + "{'id':1,'name':'id','required':true,'type':'long'},{'id':2,'name':'cat','required':false,'type':'string'},"
        + "{'id':4,'name':'v','required':false,'type':'variant'}]}}");
    apply("add-schema with a v3 type on v3", "v3", "", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':["
        + "{'id':1,'name':'id','required':true,'type':'long'},{'id':2,'name':'cat','required':false,'type':'string'},"
        + "{'id':4,'name':'v','required':false,'type':'variant'}]}},{'action':'set-current-schema','schema-id':-1}");
    apply("add-schema dropping the partition source", "v2", "", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':["
        + "{'id':1,'name':'id','required':true,'type':'long'},{'id':3,'name':'ts','required':false,'type':'timestamptz'}]}},"
        + "{'action':'set-current-schema','schema-id':-1}");
    apply("add-schema dropping the sort source", "v2", "", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':["
        + "{'id':2,'name':'cat','required':false,'type':'string'},{'id':3,'name':'ts','required':false,'type':'timestamptz'}]}},"
        + "{'action':'set-current-schema','schema-id':-1}");
    apply("set-current-schema to an older one", "v2", "", "{'action':'set-current-schema','schema-id':0}");
    apply("set-current-schema to the current one", "v2", "", "{'action':'set-current-schema','schema-id':1}");
    apply("set-current-schema unknown", "v2", "", "{'action':'set-current-schema','schema-id':9}");
    apply("set-current-schema last added without an add", "v2", "", "{'action':'set-current-schema','schema-id':-1}");
    apply("remove-schemas", "v2", "", "{'action':'remove-schemas','schema-ids':[0]}");
    apply("remove-schemas current", "v2", "", "{'action':'remove-schemas','schema-ids':[1]}");
    apply("remove-schemas unknown", "v2", "", "{'action':'remove-schemas','schema-ids':[9]}");
    apply("remove-schemas none", "v2", "", "{'action':'remove-schemas','schema-ids':[]}");

    // Partition specs
    apply("add-spec and make it default", "v2", "", "{'action':'add-spec','spec':" + SPEC_NEW + "},{'action':'set-default-spec','spec-id':-1}");
    apply("add-spec only", "v2", "", "{'action':'add-spec','spec':" + SPEC_NEW + "}");
    apply("add-spec compatible with the default, then last added", "v2", "",
        "{'action':'add-spec','spec':{'spec-id':4,'fields':[{'name':'cat','transform':'identity','source-id':2,'field-id':1003}]}},"
        + "{'action':'set-default-spec','spec-id':-1}");
    apply("add-spec compatible with an older one, then by id", "v2", "",
        "{'action':'add-spec','spec':{'spec-id':4,'fields':[]}},{'action':'set-default-spec','spec-id':0}");
    apply("add-spec with a renamed field", "v2", "",
        "{'action':'add-spec','spec':{'spec-id':4,'fields':[{'name':'category','transform':'identity','source-id':2,'field-id':1000}]}},"
        + "{'action':'set-default-spec','spec-id':-1}");
    apply("add-spec without field ids", "v2", "", "{'action':'add-spec','spec':{'spec-id':2,'fields':["
        + "{'name':'id_bucket','transform':'bucket[4]','source-id':1},{'name':'ts_day','transform':'day','source-id':3}]}},"
        + "{'action':'set-default-spec','spec-id':-1}");
    apply("add-spec duplicate names", "v2", "", "{'action':'add-spec','spec':{'spec-id':2,'fields':["
        + "{'name':'p','transform':'bucket[4]','source-id':1,'field-id':1001},{'name':'p','transform':'day','source-id':3,'field-id':1002}]}}");
    apply("add-spec named like another column", "v2", "", "{'action':'add-spec','spec':{'spec-id':2,'fields':["
        + "{'name':'ts','transform':'bucket[4]','source-id':1,'field-id':1001}]}}");
    apply("add-spec identity named like another column", "v2", "", "{'action':'add-spec','spec':{'spec-id':2,'fields':["
        + "{'name':'ts','transform':'identity','source-id':1,'field-id':1001}]}}");
    apply("add-spec non-primitive source", "v2", "", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':["
        + "{'id':1,'name':'id','required':true,'type':'long'},{'id':2,'name':'cat','required':false,'type':'string'},"
        + "{'id':4,'name':'s','required':false,'type':{'type':'struct','fields':[{'id':5,'name':'x','required':false,'type':'int'}]}}]}},"
        + "{'action':'set-current-schema','schema-id':-1},"
        + "{'action':'add-spec','spec':{'spec-id':2,'fields':[{'name':'s','transform':'identity','source-id':4,'field-id':1001}]}}");
    apply("add-spec unknown source", "v2", "", "{'action':'add-spec','spec':{'spec-id':2,'fields':[{'name':'x','transform':'identity','source-id':42,'field-id':1001}]}}");
    apply("add-spec bad transform for type", "v2", "", "{'action':'add-spec','spec':{'spec-id':2,'fields':[{'name':'x','transform':'year','source-id':2,'field-id':1001}]}}");
    apply("add-spec non-sequential ids in v1", "v1", "", "{'action':'add-spec','spec':{'spec-id':2,'fields':[{'name':'id_bucket','transform':'bucket[4]','source-id':1,'field-id':1005}]}}");
    apply("add-spec sequential ids in v1", "v1", "", "{'action':'add-spec','spec':{'spec-id':2,'fields':[{'name':'cat','transform':'identity','source-id':2,'field-id':1000},"
        + "{'name':'id_bucket','transform':'bucket[4]','source-id':1,'field-id':1001}]}},{'action':'set-default-spec','spec-id':-1}");
    apply("add-spec binds to the schema made current before it", "v2", "", "{'action':'add-schema','schema':" + SCHEMA_NEW + "},"
        + "{'action':'set-current-schema','schema-id':-1},"
        + "{'action':'add-spec','spec':{'spec-id':0,'fields':[{'name':'note','transform':'identity','source-id':4,'field-id':1001}]}},"
        + "{'action':'set-default-spec','spec-id':-1}");
    apply("add-spec before the schema it needs", "v2", "",
        "{'action':'add-spec','spec':{'spec-id':0,'fields':[{'name':'note','transform':'identity','source-id':4,'field-id':1001}]}},"
        + "{'action':'add-schema','schema':" + SCHEMA_NEW + "},{'action':'set-current-schema','schema-id':-1}");
    apply("set-default-spec to an older one", "v2", "", "{'action':'set-default-spec','spec-id':0}");
    apply("set-default-spec unknown", "v2", "", "{'action':'set-default-spec','spec-id':9}");
    apply("set-default-spec last added without an add", "v2", "", "{'action':'set-default-spec','spec-id':-1}");
    apply("remove-partition-specs", "v2", "", "{'action':'remove-partition-specs','spec-ids':[0]}");
    apply("remove-partition-specs default", "v2", "", "{'action':'remove-partition-specs','spec-ids':[1]}");
    apply("remove-partition-specs unknown", "v2", "", "{'action':'remove-partition-specs','spec-ids':[9]}");

    // Sort orders
    apply("add-sort-order and make it default", "v2", "", "{'action':'add-sort-order','sort-order':" + ORDER_NEW + "},"
        + "{'action':'set-default-sort-order','sort-order-id':-1}");
    apply("add-sort-order unsorted, then last added", "v2", "", "{'action':'add-sort-order','sort-order':{'order-id':3,'fields':[]}},"
        + "{'action':'set-default-sort-order','sort-order-id':-1}");
    apply("add-sort-order same as the default, then last added", "v2", "", "{'action':'add-sort-order','sort-order':{'order-id':5,"
        + "'fields':[{'transform':'identity','source-id':1,'direction':'asc','null-order':'nulls-first'}]}},"
        + "{'action':'set-default-sort-order','sort-order-id':-1}");
    apply("add-sort-order with order id 0", "v2", "", "{'action':'add-sort-order','sort-order':{'order-id':0,'fields':["
        + "{'transform':'identity','source-id':3,'direction':'asc','null-order':'nulls-first'}]}}");
    apply("add-sort-order non-primitive source", "v2", "", "{'action':'add-schema','schema':{'type':'struct','schema-id':2,'fields':["
        + "{'id':1,'name':'id','required':true,'type':'long'},{'id':2,'name':'cat','required':false,'type':'string'},"
        + "{'id':4,'name':'s','required':false,'type':{'type':'struct','fields':[{'id':5,'name':'x','required':false,'type':'int'}]}}]}},"
        + "{'action':'set-current-schema','schema-id':-1},"
        + "{'action':'add-sort-order','sort-order':{'order-id':2,'fields':[{'transform':'identity','source-id':4,'direction':'asc','null-order':'nulls-first'}]}}");
    apply("add-sort-order unknown source", "v2", "", "{'action':'add-sort-order','sort-order':{'order-id':2,'fields':["
        + "{'transform':'identity','source-id':42,'direction':'asc','null-order':'nulls-first'}]}}");
    apply("set-default-sort-order unsorted", "v2", "", "{'action':'set-default-sort-order','sort-order-id':0}");
    apply("set-default-sort-order unknown", "v2", "", "{'action':'set-default-sort-order','sort-order-id':7}");
    apply("set-default-sort-order last added without an add", "v2", "", "{'action':'set-default-sort-order','sort-order-id':-1}");

    // Snapshots and refs
    apply("append", "v2", "", addSnapshot(S1002) + "," + ref("main", 1002, "branch"));
    apply("add-snapshot only", "v2", "", addSnapshot(S1002));
    apply("add-snapshot with an old sequence number", "v2", "", addSnapshot(snapshot(1002, 1001L, 2L, 1700000003000L, null, null)));
    apply("add-snapshot without a parent and an old sequence number", "v2", "", addSnapshot(snapshot(1002, null, 1L, 1700000003000L, null, null)));
    apply("add-snapshot skipping sequence numbers", "v2", "", addSnapshot(snapshot(1002, 1001L, 9L, 1700000003000L, null, null)));
    apply("add-snapshot duplicate", "v2", "", addSnapshot(snapshot(1001, 1000L, 3L, 1700000003000L, null, null)));
    apply("add-snapshot to an empty table", "empty", "", addSnapshot(snapshot(1, null, 1L, 1700000003000L, null, null)) + "," + ref("main", 1, "branch"));
    apply("append v1", "v1", "", addSnapshot(snapshot(1002, 1001L, null, 1700000003000L, null, null)) + "," + ref("main", 1002, "branch"));
    apply("append v3", "v3", "", addSnapshot(snapshot(1002, 1001L, 3L, 1700000003000L, 8L, 4L)) + "," + ref("main", 1002, "branch"));
    apply("append v3 with a row-id gap", "v3", "", addSnapshot(snapshot(1002, 1001L, 3L, 1700000003000L, 100L, 3L)));
    apply("append v3 behind next-row-id", "v3", "", addSnapshot(snapshot(1002, 1001L, 3L, 1700000003000L, 5L, 3L)));
    apply("append v3 without first-row-id", "v3", "", addSnapshot(snapshot(1002, 1001L, 3L, 1700000003000L, null, null)));
    apply("append v2 snapshot carrying row ids", "v2", "", addSnapshot(snapshot(1002, 1001L, 3L, 1700000003000L, 0L, 4L)));
    apply("two appends in one request", "v2", "", addSnapshot(S1002) + "," + ref("main", 1002, "branch") + ","
        + addSnapshot(snapshot(1003, 1002L, 4L, 1700000004000L, null, null)) + "," + ref("main", 1003, "branch"));
    apply("set-snapshot-ref before its add-snapshot", "v2", "", ref("main", 1002, "branch") + "," + addSnapshot(S1002));
    apply("append to a branch", "v2", "", addSnapshot(snapshot(1002, 1000L, 3L, 1700000003000L, null, null)) + "," + ref("b1", 1002, "branch"));
    apply("append to a new branch", "v2", "", addSnapshot(S1002) + "," + ref("b2", 1002, "branch"));
    apply("set-snapshot-ref unknown snapshot", "v2", "", ref("main", 77, "branch"));
    apply("set-snapshot-ref main as a tag", "v2", "", ref("main", 1001, "tag"));
    apply("set-snapshot-ref unchanged", "v2", "", ref("main", 1001, "branch"));
    apply("rollback", "v2", "", ref("main", 1000, "branch"));
    apply("set-snapshot-ref new tag with retention", "v2", "",
        "{'action':'set-snapshot-ref','ref-name':'t2','snapshot-id':1001,'type':'tag','max-ref-age-ms':2000}");
    apply("set-snapshot-ref new branch with retention", "v2", "", "{'action':'set-snapshot-ref','ref-name':'b2','snapshot-id':1001,"
        + "'type':'branch','min-snapshots-to-keep':3,'max-snapshot-age-ms':1000,'max-ref-age-ms':2000}");
    apply("set-snapshot-ref retention change only", "v2", "",
        "{'action':'set-snapshot-ref','ref-name':'t1','snapshot-id':1000,'type':'tag','max-ref-age-ms':5}");
    apply("set-snapshot-ref turns a branch into a tag", "v2", "", ref("b1", 1000, "tag"));
    apply("set-snapshot-ref tag with min-snapshots-to-keep", "v2", "",
        "{'action':'set-snapshot-ref','ref-name':'t2','snapshot-id':1001,'type':'tag','min-snapshots-to-keep':1}");
    apply("set-snapshot-ref tag with max-snapshot-age-ms", "v2", "",
        "{'action':'set-snapshot-ref','ref-name':'t2','snapshot-id':1001,'type':'tag','max-snapshot-age-ms':1}");
    apply("set-snapshot-ref min-snapshots-to-keep zero", "v2", "",
        "{'action':'set-snapshot-ref','ref-name':'b2','snapshot-id':1001,'type':'branch','min-snapshots-to-keep':0}");
    apply("set-snapshot-ref max-snapshot-age-ms zero", "v2", "",
        "{'action':'set-snapshot-ref','ref-name':'b2','snapshot-id':1001,'type':'branch','max-snapshot-age-ms':0}");
    apply("set-snapshot-ref max-ref-age-ms zero", "v2", "",
        "{'action':'set-snapshot-ref','ref-name':'t2','snapshot-id':1001,'type':'tag','max-ref-age-ms':0}");
    apply("remove-snapshot-ref main", "v2", "", "{'action':'remove-snapshot-ref','ref-name':'main'}");
    apply("remove-snapshot-ref branch", "v2", "", "{'action':'remove-snapshot-ref','ref-name':'b1'}");
    apply("remove-snapshot-ref unknown", "v2", "", "{'action':'remove-snapshot-ref','ref-name':'nope'}");
    apply("remove-snapshots", "v2", "", "{'action':'remove-snapshots','snapshot-ids':[1000]}");
    apply("remove-snapshots current", "v2", "", "{'action':'remove-snapshots','snapshot-ids':[1001]}");
    apply("remove-snapshots unknown", "v2", "", "{'action':'remove-snapshots','snapshot-ids':[999]}");
    apply("remove-snapshots then append", "v2", "", "{'action':'remove-snapshots','snapshot-ids':[1000]},"
        + addSnapshot(S1002) + "," + ref("main", 1002, "branch"));

    // Location and properties
    apply("set-location", "v2", "", "{'action':'set-location','location':'file:/wh/db/t2'}");
    apply("set-location with a trailing slash", "v2", "", "{'action':'set-location','location':'file:/wh/db/t2/'}");
    apply("set-location unchanged", "v2", "", "{'action':'set-location','location':'file:/wh/db/t'}");
    apply("set-location relative", "v2", "", "{'action':'set-location','location':'wh/db/t2'}");
    apply("set-properties", "v2", "", "{'action':'set-properties','updates':{'a':'1','owner':'someone'}}");
    apply("set-properties format-version", "v2", "", "{'action':'set-properties','updates':{'format-version':'3'}}");
    apply("set-properties empty", "v2", "", "{'action':'set-properties','updates':{}}");
    apply("set-properties unchanged value", "v2", "", "{'action':'set-properties','updates':{'owner':'ew'}}");
    apply("remove-properties", "v2", "", "{'action':'remove-properties','removals':['owner']}");
    apply("remove-properties absent", "v2", "", "{'action':'remove-properties','removals':['absent']}");
    apply("remove-properties empty", "v2", "", "{'action':'remove-properties','removals':[]}");
    apply("set then remove a property", "v2", "", "{'action':'set-properties','updates':{'a':'1'}},{'action':'remove-properties','removals':['a']}");
    apply("previous-versions-max trims the metadata log", "v2", "",
        "{'action':'set-properties','updates':{'write.metadata.previous-versions-max':'1'}}");
    apply("previous-versions-max below one", "v2", "",
        "{'action':'set-properties','updates':{'write.metadata.previous-versions-max':'0'}}");
    apply("previous-versions-max not a number", "v2", "",
        "{'action':'set-properties','updates':{'write.metadata.previous-versions-max':'x'}}");

    // Statistics
    apply("set-statistics", "v2", "", "{'action':'set-statistics','statistics':" + STATS_1001 + "}");
    apply("set-statistics replaces", "v2", "", "{'action':'set-statistics','statistics':" + STATS_1001
        .replace("'snapshot-id':1001", "'snapshot-id':1000").replace("stats-1001", "stats-1000b") + "}");
    apply("set-statistics unknown snapshot", "v2", "", "{'action':'set-statistics','statistics':" + STATS_1001.replace("'snapshot-id':1001", "'snapshot-id':77") + "}");
    apply("remove-statistics", "v2", "", "{'action':'remove-statistics','snapshot-id':1000}");
    apply("remove-statistics unknown", "v2", "", "{'action':'remove-statistics','snapshot-id':77}");
    apply("set-partition-statistics", "v2", "", "{'action':'set-partition-statistics','partition-statistics':" + PSTATS_1001 + "}");
    apply("remove-partition-statistics", "v2", "", "{'action':'remove-partition-statistics','snapshot-id':1000}");
    apply("remove-partition-statistics unknown", "v2", "", "{'action':'remove-partition-statistics','snapshot-id':77}");

    // Encryption keys (passed through; this library does not encrypt)
    apply("add-encryption-key", "v3", "", "{'action':'add-encryption-key','encryption-key':" + KEY + "}");
    apply("add-encryption-key twice", "v3", "", "{'action':'add-encryption-key','encryption-key':" + KEY + "},"
        + "{'action':'add-encryption-key','encryption-key':" + KEY.replace("'kek'", "'kek2'") + "}");
    apply("remove-encryption-key unknown", "v3", "", "{'action':'remove-encryption-key','key-id':'k1'}");
    apply("add then remove an encryption key", "v3", "", "{'action':'add-encryption-key','encryption-key':" + KEY + "},"
        + "{'action':'remove-encryption-key','key-id':'k1'}");
  }

  // ---- output -----------------------------------------------------------------------------------------------------

  static JsonNode read(String json) {
    try {
      return M.readTree(json);
    } catch (Exception e) {
      throw new IllegalArgumentException("bad JSON in the oracle: " + json, e);
    }
  }

  static void error(ObjectNode c, Throwable e) {
    ObjectNode err = c.putObject("error");
    err.put("exception", e.getClass().getSimpleName());
    // Java's default toString of an object carries its identity hash, which changes from run to run.
    err.put("message", e.getMessage() == null ? null : e.getMessage().replaceAll("@[0-9a-f]+", "@<hash>"));
  }

  public static void main(String[] args) throws Exception {
    CatalogHandlers_isCreate = CatalogHandlers.class.getDeclaredMethod("isCreate", UpdateTableRequest.class);
    CatalogHandlers_isCreate.setAccessible(true);
    create = CatalogHandlers.class.getDeclaredMethod("create", TableOperations.class, UpdateTableRequest.class);
    create.setAccessible(true);
    commit = CatalogHandlers.class.getDeclaredMethod("commit", TableOperations.class, UpdateTableRequest.class);
    commit.setAccessible(true);

    bases();
    parses();
    applies();

    ObjectNode out = M.createObjectNode();
    out.put("generator", "RestModelOracle.java, iceberg-spark-runtime-4.1_2.13-1.12.0");
    out.set("bases", bases);
    out.set("parse", parse);
    out.set("apply", apply);
    // One case per line: compact, but still reviewable in a diff.
    String nl = "\n";
    StringBuilder text = new StringBuilder("{" + nl);
    Iterator<Map.Entry<String, JsonNode>> sections = out.fields();
    while (sections.hasNext()) {
      Map.Entry<String, JsonNode> section = sections.next();
      text.append("\"").append(section.getKey()).append("\": ");
      if (section.getValue() instanceof ArrayNode cases) {
        text.append("[" + nl);
        for (int i = 0; i < cases.size(); i++)
          text.append("  ").append(M.writeValueAsString(cases.get(i))).append(i + 1 < cases.size() ? "," + nl : nl);
        text.append("]");
      } else {
        text.append(M.writeValueAsString(section.getValue()));
      }
      text.append(sections.hasNext() ? "," + nl : nl);
    }
    System.out.print(text.append("}" + nl));
  }
}
