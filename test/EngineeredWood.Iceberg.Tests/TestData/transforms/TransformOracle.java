// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates transform-vectors.json: what Iceberg Java's partition transforms produce, so EngineeredWood's
// transforms are tested against Java itself rather than against a reading of the spec.
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp iceberg-spark-runtime-4.1_2.13-1.12.0.jar TransformOracle.java > transform-vectors.json
//
// Two sections:
// - "types": for every type and transform, whether Java's canTransform accepts the pair and, when it does,
//   the result type (Transform.getResultType).
// - "cases": for every value and every transform the type accepts, the input and output in Iceberg's JSON
//   single-value form (SingleValueParser.toJson, which EngineeredWood's SingleValueJson reads), or the error
//   Java raised applying it.

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

public class TransformOracle {
  private static final String[] TRANSFORMS = {
    "identity", "void", "year", "month", "day", "hour",
    "bucket[1]", "bucket[2]", "bucket[16]", "bucket[100]", "bucket[2147483647]",
    "truncate[1]", "truncate[2]", "truncate[3]", "truncate[4]", "truncate[10]", "truncate[2147483647]",
  };

  private static final String[] TYPES = {
    "boolean", "int", "long", "float", "double", "decimal(9, 2)", "decimal(38, 10)", "decimal(9, 0)", "date", "time",
    "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns", "string", "uuid", "fixed[4]", "binary",
    "variant", "unknown", "geometry", "geography",
  };

  private static final List<String> types = new ArrayList<>();
  private static final List<String> cases = new ArrayList<>();

  public static void main(String[] args) {
    for (String typeName : TYPES) {
      Type t;
      try {
        // Variant is not a primitive in Java's type parser, so it is built directly.
        t = typeName.equals("variant") ? Types.VariantType.get() : Types.fromPrimitiveString(typeName);
      } catch (RuntimeException e) {
        types.add("{\"type\": " + q(typeName) + ", \"error\": " + q(e.getClass().getSimpleName() + ": " + e.getMessage()) + "}");
        continue;
      }
      for (String name : TRANSFORMS) {
        Transform<?, ?> transform = Transforms.fromString(name);
        boolean can = transform.canTransform(t);
        StringBuilder sb = new StringBuilder();
        sb.append("{\"type\": ").append(q(typeName)).append(", \"transform\": ").append(q(name));
        sb.append(", \"can_transform\": ").append(can);
        if (can) sb.append(", \"result_type\": ").append(q(transform.getResultType(t).toString()));
        sb.append("}");
        types.add(sb.toString());
      }
    }

    for (int v : new int[] {0, 1, -1, 2, -2, 3, -3, 7, -7, 9, -9, 10, -10, 34, 100, -100,
        Integer.MAX_VALUE, Integer.MIN_VALUE, Integer.MAX_VALUE - 1, Integer.MIN_VALUE + 1})
      apply("int", v);
    for (long v : new long[] {0L, 1L, -1L, 3L, -3L, 7L, -7L, 10L, -10L, 34L,
        Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1, 1L << 40, -(1L << 40)})
      apply("long", v);
    for (String v : new String[] {"14.20", "-14.20", "0.00", "0.01", "-0.01", "0.09", "-0.09", "1.00", "-1.00",
        "12.34", "-12.34", "9999999.99", "-9999999.99"})
      apply("decimal(9, 2)", new BigDecimal(v));
    for (String v : new String[] {"9999999999999999999999999999.9999999999", "-9999999999999999999999999999.9999999999",
        "0.0000000001", "-0.0000000001", "1.0000000000"})
      apply("decimal(38, 10)", new BigDecimal(v));
    for (String v : new String[] {"255", "-256", "0", "-1", "999999999", "-999999999"})
      apply("decimal(9, 0)", new BigDecimal(v));
    // 2017-11-16, the epoch and its neighbours, the first days of 1969 and of its months, 0001-01-01, 9999-12-31.
    for (int v : new int[] {17486, 0, 1, -1, 30, 31, -31, -32, 58, 59, -306, -334, -335, -365, -366, -367,
        -719162, 2932896, 11016, 10957, -25202})
      apply("date", v);
    for (long v : new long[] {0L, 1L, 81068000000L, 81068123456L, 86399999999L, 3599999999L, 3600000000L})
      apply("time", v);
    long[] micros = {0L, 1L, -1L, 1510871468000000L, 1510871468123456L, 3599999999L, 3600000000L, -3600000000L,
        -3600000001L, 86399999999L, 86400000000L, -86400000000L, -86400000001L, -2678400000000L, -2678400000001L,
        -31536000000000L, -31536000000001L, -15897600000000L, -62135596800000000L, 253402300799999999L,
        951782400000000L, 951868800000000L};
    for (long v : micros) apply("timestamp", v);
    for (long v : micros) apply("timestamptz", v);
    long[] nanos = {0L, 1L, -1L, 999L, 1000L, 1001L, -999L, -1000L, -1001L, 1510871468000001001L,
        1510871468000000000L, 1510871468123456789L, -3600000000000L, -3600000000001L, -86400000000001L,
        -31536000000000001L, Long.MAX_VALUE, Long.MIN_VALUE};
    for (long v : nanos) apply("timestamp_ns", v);
    for (long v : nanos) apply("timestamptz_ns", v);
    for (String v : new String[] {"", "a", "iceberg", "abcdefghij",
        new String(new int[] {0x63, 0x61, 0x66, 0xe9, 0x20, 0x6c34, 0x20, 0x1f9ca}, 0, 8),
        new String(new int[] {0x1f9ca, 0x1f9ca, 0x1f9ca}, 0, 3), "éééé"})
      apply("string", v);
    for (String v : new String[] {"f79c3e09-677c-4bbd-a479-3f349cb785e7", "00000000-0000-0000-0000-000000000000",
        "ffffffff-ffff-ffff-ffff-ffffffffffff", "80000000-0000-0000-0000-000000000001"})
      apply("uuid", UUID.fromString(v));
    for (String v : new String[] {"00010203", "ffffffff", "00000000", "7f800001"})
      apply("fixed[4]", bytes(v));
    for (String v : new String[] {"00010203", "", "ff", "0102030405060708090a", "00000000000000000000"})
      apply("binary", bytes(v));

    System.out.println("{");
    System.out.println("  \"generator\": \"TransformOracle.java\",");
    System.out.println("  \"iceberg_version\": \"" + org.apache.iceberg.IcebergBuild.version() + "\",");
    System.out.println("  \"java_version\": \"" + System.getProperty("java.version") + "\",");
    printList("types", types, true);
    printList("cases", cases, false);
    System.out.println("}");
  }

  private static void printList(String name, List<String> items, boolean more) {
    System.out.println("  \"" + name + "\": [");
    for (int i = 0; i < items.size(); i++)
      System.out.println("    " + items.get(i) + (i + 1 < items.size() ? "," : ""));
    System.out.println("  ]" + (more ? "," : ""));
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static void apply(String typeName, Object value) {
    Type t = Types.fromPrimitiveString(typeName);
    String input = SingleValueParser.toJson(t, value);
    for (String name : TRANSFORMS) {
      Transform transform = Transforms.fromString(name);
      if (!transform.canTransform(t)) continue;
      StringBuilder sb = new StringBuilder();
      sb.append("{\"type\": ").append(q(typeName)).append(", \"transform\": ").append(q(name));
      sb.append(", \"input\": ").append(q(input));
      try {
        Function<Object, Object> f = (Function<Object, Object>) transform.bind(t);
        Object result = f.apply(value);
        Type resultType = transform.getResultType(t);
        sb.append(", \"output\": ").append(result == null ? "null" : q(SingleValueParser.toJson(resultType, result)));
      } catch (RuntimeException e) {
        sb.append(", \"error\": ").append(q(e.getClass().getSimpleName() + ": " + e.getMessage()));
      }
      sb.append("}");
      cases.add(sb.toString());
    }
  }

  private static ByteBuffer bytes(String hex) {
    byte[] b = new byte[hex.length() / 2];
    for (int i = 0; i < b.length; i++) b[i] = (byte) Integer.parseInt(hex.substring(2 * i, 2 * i + 2), 16);
    return ByteBuffer.wrap(b);
  }

  private static String q(String s) {
    StringBuilder sb = new StringBuilder("\"");
    for (char c : s.toCharArray()) {
      if (c == '"' || c == '\\') sb.append('\\').append(c);
      else if (c < 0x20 || c > 0x7e) sb.append(String.format("\\u%04x", (int) c));
      else sb.append(c);
    }
    return sb.append('"').toString();
  }
}
