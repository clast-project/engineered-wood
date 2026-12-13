// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates the vectors EngineeredWood's z-order compaction (RewriteDataFiles.ZOrder, #1163) is checked against, from
// Iceberg Java 1.12's Spark z-order classes running in a local Spark session:
//
//   encode     SparkZOrderUDF.sortedLexicographically: each supported type's ordered bytes, through Spark itself (its
//              casts for dates and timestamps, its string and uuid conversions), for edge values and several
//              var-length-contribution sizes
//   interleave ZOrderByteUtils.interleaveBits over columns of unequal widths and output sizes
//   zvalue     SparkZOrderUDF.interleaveBytes of whole rows of several columns, with and without max-output-size
//   columns    SparkZOrderFileRewriteRunner's column checks (validZOrderColNames), case-sensitive or not: the columns
//              kept, or the refusal's message
//   options    RewriteDataFilesSparkAction.execute on a table with one small file (which plans nothing): the option
//              checks of the action, the planner and the z-order runner, and the rewrite-mode refusals
//
//   -> zorder-vectors.json
//
// Run with JDK 17+, the Iceberg runtime jar and Spark's jars (pyspark's, for Spark 4.1) on the classpath:
//
//   java -XX:+IgnoreUnrecognizedVMOptions --add-opens=java.base/java.lang=ALL-UNNAMED \
//        --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED \
//        --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
//        --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
//        -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;<pyspark>/jars/*" ZOrderOracle.java > zorder-vectors.json
//
// (On Windows, HADOOP_HOME must hold winutils; use ':' in place of ';' outside Windows.)

import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ZOrderByteUtils;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

public class ZOrderOracle {
  static SparkSession spark;
  static InMemoryCatalog catalog;
  static int tableCount;

  public static void main(String[] args) throws Exception {
    spark = SparkSession.builder().master("local[1]").appName("zorder-oracle")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.datetime.java8API.enabled", "true")
        // As in a rewrite, where rows come from a scan, the UDFs run in tasks, deserialized (SparkZOrderUDF sets up its
        // buffers in readObject); projected over a local relation on the driver instead, they fail.
        .config("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation")
        .getOrCreate();
    spark.sparkContext().setLogLevel("ERROR");
    catalog = new InMemoryCatalog();
    catalog.initialize("mem", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    catalog.createNamespace(Namespace.of("db"));

    var out = new ArrayList<String>();
    encodeVectors(out);
    interleaveVectors(out);
    zValueVectors(out);
    columnVectors(out);
    optionVectors(out);
    System.out.println("[\n  " + String.join(",\n  ", out) + "\n]");
    spark.stop();
  }

  // ── encode ──

  /** A value the oracle writes and Spark reads: its JSON form, and the object a Spark row holds. */
  record Value(String json, Object spark) { }

  static Value v(String json, Object spark) { return new Value(json, spark); }

  static Value nul() { return v("null", null); }

  static Value integer(long value, Object spark) { return v(Long.toString(value), spark); }

  static Value floatBits(int bits) { return v(q(String.format("%08x", bits)), Float.intBitsToFloat(bits)); }

  static Value doubleBits(long bits) { return v(q(String.format("%016x", bits)), Double.longBitsToDouble(bits)); }

  static Value micros(long micros, boolean zoned) {
    Instant instant = Instant.EPOCH.plus(micros, ChronoUnit.MICROS);
    return v(Long.toString(micros), zoned ? instant : LocalDateTime.ofInstant(instant, ZoneOffset.UTC));
  }

  static Value text(String s) { return v(q(s), s); }

  static Value bytes(String hex) { return v(q(hex), unhex(hex)); }

  static void encodeVectors(List<String> out) throws Exception {
    var ints = List.of(nul(), integer(Integer.MIN_VALUE, Integer.MIN_VALUE), integer(-1, -1), integer(0, 0),
        integer(1, 1), integer(Integer.MAX_VALUE, Integer.MAX_VALUE));
    encode(out, "int", DataTypes.IntegerType, 8, ints);
    var longs = List.of(nul(), integer(Long.MIN_VALUE, Long.MIN_VALUE), integer(-1, -1L), integer(0, 0L),
        integer(1, 1L), integer(Long.MAX_VALUE, Long.MAX_VALUE));
    encode(out, "long", DataTypes.LongType, 8, longs);
    var floats = new ArrayList<Value>();
    floats.add(nul());
    for (int bits : new int[] {0x7fc00000, 0x7fc00001, 0xffc00000, 0x7f800001, 0xff800000, 0xff7fffff, 0xbf800000,
        0x80000001, 0x80000000, 0x00000000, 0x00000001, 0x3f800000, 0x7f7fffff, 0x7f800000})
      floats.add(floatBits(bits));
    encode(out, "float", DataTypes.FloatType, 8, floats);
    var doubles = new ArrayList<Value>();
    doubles.add(nul());
    for (long bits : new long[] {0x7ff8000000000000L, 0x7ff8000000000001L, 0xfff8000000000000L, 0x7ff0000000000001L,
        0xfff0000000000000L, 0xffefffffffffffffL, 0xbff0000000000000L, 0x8000000000000001L, 0x8000000000000000L, 0L,
        1L, 0x3ff0000000000000L, 0x3fb999999999999aL, 0x7fefffffffffffffL, 0x7ff0000000000000L})
      doubles.add(doubleBits(bits));
    encode(out, "double", DataTypes.DoubleType, 8, doubles);
    encode(out, "boolean", DataTypes.BooleanType, 8, List.of(nul(), v("false", false), v("true", true)));
    var dates = new ArrayList<Value>();
    dates.add(nul());
    for (long d : new long[] {-719162, -1, 0, 1, 19000, 2932896})
      dates.add(integer(d, LocalDate.ofEpochDay(d)));
    encode(out, "date", DataTypes.DateType, 8, dates);
    long[] micros = {-62135596800000000L, -1500000, -1000001, -1000000, -999999, -1, 0, 1, 999999, 1000000,
        1700000000123456L, 253402300799999999L};
    var ntz = new ArrayList<Value>();
    ntz.add(nul());
    for (long m : micros) ntz.add(micros(m, false));
    encode(out, "timestamp", DataTypes.TimestampNTZType, 8, ntz);
    var tz = new ArrayList<Value>();
    tz.add(nul());
    for (long m : micros) tz.add(micros(m, true));
    encode(out, "timestamptz", DataTypes.TimestampType, 8, tz);

    var strings = List.of(nul(), text(""), text("a"), text("abc"), text("abcdefgh"), text("abcdefghi"),
        text("abcdefghijklmnopqrstuvwxyz0123456789"), text("abcde\u20ac"), text("abcdef\u20ac"), text("abcdefg\u20ac"),
        text("\u00e9\u00e9\u00e9\u00e9\u00e9"), text("abcde\ud83d\ude00"), text("abcd\ud83d\ude00"), text("\u0000\u0001"),
        text("\uffff"));
    for (int size : new int[] {1, 3, 8, 20}) encode(out, "string", DataTypes.StringType, size, strings);
    var uuids = List.of(nul(), text("00000000-0000-0000-0000-000000000000"),
        text("f79c3e09-677c-4bbd-a479-3f349cb785e7"), text("ffffffff-ffff-ffff-ffff-ffffffffffff"));
    for (int size : new int[] {8, 40}) encode(out, "uuid", DataTypes.StringType, size, uuids);
    var binaries = List.of(nul(), bytes(""), bytes("01"), bytes("00ff"), bytes("0102030405060708"),
        bytes("010203040506070809"), bytes("ffffffffffffffffffff"));
    for (int size : new int[] {2, 8, 12}) encode(out, "binary", DataTypes.BinaryType, size, binaries);
    var fixed4 = List.of(nul(), bytes("00000000"), bytes("7f00ff01"), bytes("ffffffff"));
    for (int size : new int[] {2, 8}) encode(out, "fixed[4]", DataTypes.BinaryType, size, fixed4);
  }

  /** Each value's ordered bytes, as the z-order runner computes them: one UDF per column, run by Spark. */
  static void encode(List<String> out, String type, DataType sparkType, int varLength, List<Value> values)
      throws Exception {
    var rows = new ArrayList<Row>();
    for (Value value : values) rows.add(RowFactory.create(value.spark()));
    var schema = new StructType(new StructField[] {DataTypes.createStructField("c", sparkType, true)});
    var df = spark.createDataFrame(rows, schema);
    Object udf = newUdf(1, varLength, Integer.MAX_VALUE);
    Column bytes = sortedLexicographically(udf, df.col("c"), sparkType);
    var results = df.select(bytes).collectAsList();
    for (int i = 0; i < values.size(); i++) {
      byte[] result = (byte[]) results.get(i).get(0);
      out.add("{\"kind\": \"encode\", \"type\": " + q(type) + ", \"varLength\": " + varLength
          + ", \"value\": " + values.get(i).json() + ", \"bytes\": " + q(hex(result)) + "}");
    }
  }

  // ── interleave ──

  static void interleaveVectors(List<String> out) {
    interleave(out, 16, "ffffffffffffffff", "0000000000000000");
    interleave(out, 16, "0000000000000000", "ffffffffffffffff");
    interleave(out, 16, "8000000000000001", "0123456789abcdef");
    interleave(out, 19, "0123456789abcdef", "a5b6c7", "fedcba9876543210");
    interleave(out, 9, "ff", "0102030405060708");
    interleave(out, 9, "0102030405060708", "ff");
    interleave(out, 3, "0123456789abcdef", "fedcba9876543210");
    interleave(out, 1, "ff", "00", "ff", "00", "ff", "00", "ff", "00", "ff");
    interleave(out, 8, "0123456789abcdef");
    interleave(out, 5, "0123456789abcdef");
    interleave(out, 24, "00112233445566778899aabbccddeeff", "deadbeef", "0102030405060708");
    var random = new java.util.Random(1163);
    for (int i = 0; i < 6; i++) {
      int columns = 1 + random.nextInt(4);
      String[] cols = new String[columns];
      int total = 0;
      for (int c = 0; c < columns; c++) {
        byte[] b = new byte[1 + random.nextInt(10)];
        random.nextBytes(b);
        cols[c] = hex(b);
        total += b.length;
      }
      interleave(out, 1 + random.nextInt(total), cols);
    }
  }

  static void interleave(List<String> out, int size, String... columns) {
    byte[][] bytes = new byte[columns.length][];
    for (int i = 0; i < columns.length; i++) bytes[i] = unhex(columns[i]);
    byte[] result = ZOrderByteUtils.interleaveBits(bytes, size, ByteBuffer.allocate(size));
    var cols = new ArrayList<String>();
    for (String c : columns) cols.add(q(c));
    out.add("{\"kind\": \"interleave\", \"size\": " + size + ", \"columns\": [" + String.join(", ", cols)
        + "], \"bytes\": " + q(hex(result)) + "}");
  }

  // ── zvalue ──

  static void zValueVectors(List<String> out) throws Exception {
    // Columns: i int, s string, d double, b boolean, ts timestamptz.
    String[] types = {"int", "string", "double", "boolean", "timestamptz"};
    DataType[] sparkTypes = {DataTypes.IntegerType, DataTypes.StringType, DataTypes.DoubleType, DataTypes.BooleanType,
        DataTypes.TimestampType};
    List<Value[]> rows = List.of(
        new Value[] {integer(1, 1), text("apple"), doubleBits(0x3ff0000000000000L), v("true", true), micros(0, true)},
        new Value[] {integer(-7, -7), text("banana split"), doubleBits(0xbff8000000000000L), v("false", false),
            micros(1700000000123456L, true)},
        new Value[] {nul(), nul(), nul(), nul(), nul()},
        new Value[] {integer(Integer.MAX_VALUE, Integer.MAX_VALUE), text(""), doubleBits(0x7ff8000000000000L),
            v("true", true), micros(-1500000, true)},
        new Value[] {integer(0, 0), text("\u20ac\u20ac"), doubleBits(0x8000000000000000L), nul(), micros(999999, true)});
    for (int[] shape : new int[][] {{3, Integer.MAX_VALUE}, {8, Integer.MAX_VALUE}, {3, 7}, {2, 1}, {12, 30}}) {
      int varLength = shape[0], maxOutput = shape[1];
      var fields = new StructField[types.length];
      for (int c = 0; c < types.length; c++) fields[c] = DataTypes.createStructField("c" + c, sparkTypes[c], true);
      var sparkRows = new ArrayList<Row>();
      for (Value[] row : rows) {
        Object[] values = new Object[row.length];
        for (int c = 0; c < row.length; c++) values[c] = row[c].spark();
        sparkRows.add(RowFactory.create(values));
      }
      var df = spark.createDataFrame(sparkRows, new StructType(fields));
      Object udf = newUdf(types.length, varLength, maxOutput);
      Column[] cols = new Column[types.length];
      for (int c = 0; c < types.length; c++) cols[c] = sortedLexicographically(udf, df.col("c" + c), sparkTypes[c]);
      var method = udf.getClass().getDeclaredMethod("interleaveBytes", Column.class);
      method.setAccessible(true);
      Column z = (Column) method.invoke(udf, functions.array(cols));
      var results = df.select(z).collectAsList();
      var typeList = new ArrayList<String>();
      for (String t : types) typeList.add(q(t));
      var rowList = new ArrayList<String>();
      for (int r = 0; r < rows.size(); r++) {
        var values = new ArrayList<String>();
        for (Value value : rows.get(r)) values.add(value.json());
        rowList.add("{\"values\": [" + String.join(", ", values) + "], \"bytes\": "
            + q(hex((byte[]) results.get(r).get(0))) + "}");
      }
      out.add("{\"kind\": \"zvalue\", \"types\": [" + String.join(", ", typeList) + "], \"varLength\": " + varLength
          + ", \"maxOutputSize\": " + maxOutput + ", \"rows\": [" + String.join(", ", rowList) + "]}");
    }
  }

  // ── columns ──

  static final Schema COLUMNS_SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.required(2, "p", Types.IntegerType.get()),
      Types.NestedField.optional(3, "Name", Types.StringType.get()),
      Types.NestedField.optional(4, "st", Types.StructType.of(Types.NestedField.optional(5, "a", Types.IntegerType.get()))),
      Types.NestedField.optional(6, "dec", Types.DecimalType.of(10, 2)),
      Types.NestedField.optional(7, "l", Types.ListType.ofOptional(8, Types.IntegerType.get())),
      Types.NestedField.optional(9, "t", Types.TimeType.get()));

  static void columnVectors(List<String> out) throws Exception {
    var spec = PartitionSpec.builderFor(COLUMNS_SCHEMA).identity("p").bucket("id", 4).build();
    for (boolean cs : new boolean[] {false, true}) {
      columns(out, "no-columns", COLUMNS_SCHEMA, spec, cs);
      columns(out, "two", COLUMNS_SCHEMA, spec, cs, "id", "Name");
      columns(out, "other-case", COLUMNS_SCHEMA, spec, cs, "ID", "name");
      columns(out, "unknown", COLUMNS_SCHEMA, spec, cs, "id", "missing");
      columns(out, "identity-only", COLUMNS_SCHEMA, spec, cs, "p");
      columns(out, "identity-skipped", COLUMNS_SCHEMA, spec, cs, "p", "id");
      columns(out, "bucket-source-kept", COLUMNS_SCHEMA, spec, cs, "id");
      columns(out, "duplicates", COLUMNS_SCHEMA, spec, cs, "id", "Name", "id");
      columns(out, "nested", COLUMNS_SCHEMA, spec, cs, "st.a");
      columns(out, "struct", COLUMNS_SCHEMA, spec, cs, "st");
      columns(out, "decimal", COLUMNS_SCHEMA, spec, cs, "dec");
      columns(out, "list", COLUMNS_SCHEMA, spec, cs, "l");
      columns(out, "list-element", COLUMNS_SCHEMA, spec, cs, "l.element");
      columns(out, "time", COLUMNS_SCHEMA, spec, cs, "t");
      var conflict = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "icezvalue", Types.BinaryType.get()));
      columns(out, "conflict", conflict, PartitionSpec.unpartitioned(), cs, "id");
      var exact = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "ICEZVALUE", Types.BinaryType.get()));
      columns(out, "conflict-exact", exact, PartitionSpec.unpartitioned(), cs, "id");
      // Field names that differ only in case: Java's lower-case index refuses them, whichever column is named.
      var collide = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "a", Types.IntegerType.get()),
          Types.NestedField.optional(3, "A", Types.IntegerType.get()));
      columns(out, "case-collision", collide, PartitionSpec.unpartitioned(), cs, "A");
      columns(out, "case-collision-other-column", collide, PartitionSpec.unpartitioned(), cs, "id");
      var nestedCollide = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "st", Types.StructType.of(
              Types.NestedField.optional(3, "x", Types.IntegerType.get()),
              Types.NestedField.optional(4, "X", Types.IntegerType.get()))));
      columns(out, "nested-case-collision", nestedCollide, PartitionSpec.unpartitioned(), cs, "id");
    }

    // The identity source is the table's current spec's: once identity(p) is dropped from the spec, p is kept.
    Table evolved = catalog.createTable(TableIdentifier.of("db", "c" + (tableCount++)), COLUMNS_SCHEMA, spec,
        Map.of("format-version", "2"));
    evolved.updateSpec().removeField("p").commit();
    evolved.refresh();
    columns(out, "identity-dropped-from-current-spec", evolved, false, "p", "id");
  }

  static void columns(List<String> out, String name, Schema schema, PartitionSpec spec, boolean caseSensitive,
      String... names) throws Exception {
    Table table = catalog.createTable(TableIdentifier.of("db", "c" + (tableCount++)), schema, spec,
        Map.of("format-version", "2"));
    columns(out, name, table, caseSensitive, names);
  }

  static void columns(List<String> out, String name, Table table, boolean caseSensitive, String... names)
      throws Exception {
    spark.conf().set("spark.sql.caseSensitive", Boolean.toString(caseSensitive));
    var nameList = new ArrayList<String>();
    for (String n : names) nameList.add(q(n));
    String result;
    try {
      var type = Class.forName("org.apache.iceberg.spark.actions.SparkZOrderFileRewriteRunner");
      var ctor = type.getDeclaredConstructor(SparkSession.class, Table.class, List.class);
      ctor.setAccessible(true);
      Object runner = ctor.newInstance(spark, table, Arrays.asList(names));
      var field = type.getDeclaredField("zOrderColNames");
      field.setAccessible(true);
      @SuppressWarnings("unchecked")
      var kept = (List<String>) field.get(runner);
      var keptList = new ArrayList<String>();
      for (String k : kept) keptList.add(q(k));
      result = "\"columns\": [" + String.join(", ", keptList) + "]";
    } catch (java.lang.reflect.InvocationTargetException e) {
      result = "\"error\": " + q(e.getCause().getMessage());
    }
    out.add("{\"kind\": \"columns\", \"scenario\": " + q(name) + ", \"caseSensitive\": " + caseSensitive
        + ", \"schema\": " + SchemaParser.toJson(table.schema())
        + ", \"spec\": " + PartitionSpecParser.toJson(table.spec())
        + ", \"names\": [" + String.join(", ", nameList) + "], " + result + "}");
  }

  // ── options ──

  static final Schema OPTIONS_SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.required(2, "p", Types.IntegerType.get()));

  static void optionVectors(List<String> out) {
    spark.conf().set("spark.sql.caseSensitive", "false");
    options(out, "zorder-defaults", "zorder");
    options(out, "zorder-max-output-size-zero", "zorder", "max-output-size", "0");
    options(out, "zorder-max-output-size-negative", "zorder", "max-output-size", "-5");
    options(out, "zorder-max-output-size-one", "zorder", "max-output-size", "1");
    options(out, "zorder-var-length-zero", "zorder", "var-length-contribution", "0");
    options(out, "zorder-var-length-one", "zorder", "var-length-contribution", "1");
    options(out, "zorder-both-bad", "zorder", "var-length-contribution", "0", "max-output-size", "0");
    options(out, "zorder-planner-before-runner", "zorder", "compression-factor", "0", "max-output-size", "0");
    options(out, "zorder-target-before-runner", "zorder", "target-file-size-bytes", "0", "var-length-contribution", "0");
    options(out, "zorder-compression-factor", "zorder", "compression-factor", "2.5");
    options(out, "sort-var-length", "sort", "var-length-contribution", "4");
    options(out, "sort-max-output-size", "sort", "max-output-size", "4");
    options(out, "sort-both-z-options", "sort", "var-length-contribution", "4", "max-output-size", "4");
    options(out, "binpack-max-output-size", "binpack", "max-output-size", "4");
    options(out, "binpack-compression-and-z", "binpack", "compression-factor", "2", "var-length-contribution", "4");
    options(out, "unknown-before-size-checks", "sort", "target-file-size-bytes", "0", "var-length-contribution", "4");
    mode(out, "sort-then-zorder", "sort", "zorder");
    mode(out, "zorder-then-sort", "zorder", "sort");
    mode(out, "zorder-then-zorder", "zorder", "zorder");
  }

  static Table optionsTable() {
    Table table = catalog.createTable(TableIdentifier.of("db", "o" + (tableCount++)), OPTIONS_SCHEMA,
        PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
    table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath("file:/warehouse/db/data/a.parquet")
        .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100).withRecordCount(10).build()).commit();
    return table;
  }

  static org.apache.iceberg.spark.actions.RewriteDataFilesSparkAction withStrategy(
      org.apache.iceberg.spark.actions.RewriteDataFilesSparkAction action, Table table, String strategy) {
    return switch (strategy) {
      case "zorder" -> action.zOrder("id");
      case "sort" -> action.sort(SortOrder.builderFor(table.schema()).asc("id").build());
      default -> action.binPack();
    };
  }

  static void options(List<String> out, String name, String strategy, String... kv) {
    Table table = optionsTable();
    var opts = new ArrayList<String>();
    String result;
    try {
      var action = withStrategy(SparkActions.get(spark).rewriteDataFiles(table), table, strategy);
      for (int i = 0; i < kv.length; i += 2) {
        action = action.option(kv[i], kv[i + 1]);
      }
      var r = action.execute();
      result = "\"ok\": true, \"groups\": " + r.rewriteResults().size();
    } catch (RuntimeException e) {
      result = "\"error\": " + q(e.getMessage());
    }
    for (int i = 0; i < kv.length; i += 2) opts.add(q(kv[i]) + ": " + q(kv[i + 1]));
    out.add("{\"kind\": \"options\", \"scenario\": " + q(name) + ", \"strategy\": " + q(strategy)
        + ", \"options\": {" + String.join(", ", opts) + "}, " + result + "}");
  }

  static void mode(List<String> out, String name, String first, String second) {
    Table table = optionsTable();
    String result;
    try {
      var action = withStrategy(SparkActions.get(spark).rewriteDataFiles(table), table, first);
      withStrategy(action, table, second);
      result = "\"ok\": true";
    } catch (RuntimeException e) {
      result = "\"error\": " + q(e.getMessage());
    }
    out.add("{\"kind\": \"mode\", \"scenario\": " + q(name) + ", \"first\": " + q(first) + ", \"second\": "
        + q(second) + ", " + result + "}");
  }

  // ── Reflection into the package-private UDF ──

  static Object newUdf(int columns, int varLength, int maxOutput) throws Exception {
    var type = Class.forName("org.apache.iceberg.spark.actions.SparkZOrderUDF");
    var ctor = type.getDeclaredConstructor(int.class, int.class, int.class);
    ctor.setAccessible(true);
    return ctor.newInstance(columns, varLength, maxOutput);
  }

  static Column sortedLexicographically(Object udf, Column column, DataType type) throws Exception {
    var method = udf.getClass().getDeclaredMethod("sortedLexicographically", Column.class, DataType.class);
    method.setAccessible(true);
    return (Column) method.invoke(udf, column, type);
  }

  // ── JSON ──

  static String hex(byte[] bytes) {
    var sb = new StringBuilder();
    for (byte b : bytes) sb.append(String.format("%02x", b & 0xff));
    return sb.toString();
  }

  static byte[] unhex(String hex) {
    byte[] bytes = new byte[hex.length() / 2];
    for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) Integer.parseInt(hex.substring(2 * i, 2 * i + 2), 16);
    return bytes;
  }

  /** A JSON string, every character outside printable ASCII escaped. */
  static String q(String s) {
    if (s == null) return "null";
    var sb = new StringBuilder("\"");
    for (char c : s.toCharArray()) {
      if (c == '"' || c == '\\') sb.append('\\').append(c);
      else if (c < 0x20 || c > 0x7e) sb.append(String.format("\\u%04x", (int) c));
      else sb.append(c);
    }
    return sb.append('"').toString();
  }
}
