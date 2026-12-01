// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates writer-vectors.json: what Iceberg Java does where a data-file writer must agree with it, so
// EngineeredWood's IcebergDataFileWriter is tested against Java itself rather than against a reading of the spec.
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp "iceberg-spark-runtime-4.1_2.13-1.12.0.jar;slf4j-api-2.0.13.jar" WriterOracle.java > writer-vectors.json
//
// (slf4j-api from the same Ivy cache; use ':' in place of ';' outside Windows.)
//
// Three sections:
// - "truncation": metrics bound truncation (UnicodeUtil.truncateStringMin/Max, BinaryUtil.truncateBinaryMin/Max).
//   Strings are recorded as their code points and as the bytes Conversions.toByteBuffer stores; a max that cannot
//   be truncated is null.
// - "paths": a partition value's human string (Transform.toHumanString) and the data path PartitionSpec.partitionToPath
//   builds for a one-field spec, for every type and transform.
// - "names": partitionToPath for specs whose field names or values need escaping, and for several fields.

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.BinaryUtil;
import org.apache.iceberg.util.UnicodeUtil;

public class WriterOracle {
  private static final String[] TRANSFORMS = {
    "identity", "void", "year", "month", "day", "hour", "bucket[16]", "truncate[3]",
  };

  private static final List<String> truncation = new ArrayList<>();
  private static final List<String> paths = new ArrayList<>();
  private static final List<String> names = new ArrayList<>();

  public static void main(String[] args) {
    String[] strings = {
      "", "a", "abc", "abcdefghijklmnop", "abcdefghijklmnopq", "caf\u00e9 au lait, s'il vous pla\u00eet",
      cps(0x61, 0x1f9ca, 0x62, 0x1f9ca), cps(0x1f9ca, 0x1f9ca, 0x1f9ca, 0x1f9ca), cps(0x61, 0xffff, 0xffff),
      cps(0x61, 0x10ffff, 0x10ffff), cps(0x10ffff, 0x10ffff, 0x10ffff), cps(0x61, 0xd7ff, 0x62),
      cps(0x61, 0x7f, 0x62), cps(0x61, 0x10fffe, 0x62),
    };
    for (String s : strings)
      for (int width : new int[] {1, 2, 3, 16})
        truncateString(s, width);
    String[] binaries = {
      "", "00", "ff", "0001", "00ff", "ffff", "01ffff", "ff01ff", "000102030405060708090a0b0c0d0e0f10",
      "ffffffffffffffffffffffffffffffffff", "fffffffffffffffffffffffffffffffe01",
    };
    for (String b : binaries)
      for (int width : new int[] {1, 2, 16})
        truncateBinary(b, width);

    path("boolean", true);
    path("boolean", false);
    path("int", 34);
    path("int", -7);
    path("long", -10L);
    path("long", 1L << 40);
    path("float", 1.5f);
    path("float", -0.0f);
    path("float", Float.NaN);
    path("double", -2.25);
    path("double", 1e300);
    path("double", Double.POSITIVE_INFINITY);
    path("decimal(9, 2)", new BigDecimal("-14.20"));
    path("decimal(9, 2)", new BigDecimal("0.01"));
    path("decimal(9, 0)", new BigDecimal("255"));
    for (String v : new String[] {"0.0000000001", "-0.0000001000", "0.0000010000", "1.0000000000", "0E-10"})
      path("decimal(38, 10)", new BigDecimal(v));
    path("date", 17486);
    path("date", -1);
    path("date", -719162);
    path("time", 81068123456L);
    for (long v : new long[] {0L, 1L, 1000L, 100000L, 81060000000L, 81068000000L, 81068100000L, 81068120000L, 86399999999L})
      path("time", v);
    for (long v : new long[] {0L, -1L, 1510871468123456L, 1510871468000000L, 1510871468100000L, -62135596800000000L})
      path("timestamp", v);
    for (long v : new long[] {0L, -1L, 1510871468123456L, 1510871468000000L})
      path("timestamptz", v);
    for (long v : new long[] {0L, -1L, 1510871468123456789L, 1510871468000001000L})
      path("timestamp_ns", v);
    for (long v : new long[] {0L, 1510871468123456789L})
      path("timestamptz_ns", v);
    for (String v : new String[] {"", "iceberg", "a b", "a/b", "a=b", "a%b", "a+b", "a?b&c", "caf\u00e9",
        cps(0x1f9ca), "~*'()!", "a\tb"})
      path("string", v);
    path("uuid", UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7"));
    path("fixed[4]", bytes("7f000001"));
    path("binary", bytes("00010203"));
    path("binary", bytes(""));
    path("binary", bytes("fbff"));
    for (String typeName : new String[] {"int", "string", "date", "timestamp", "binary"})
      path(typeName, null);

    name(new String[] {"x"}, new Object[] {"v"});
    name(new String[] {"a b"}, new Object[] {"v"});
    name(new String[] {"a/b"}, new Object[] {"v"});
    name(new String[] {"a=b"}, new Object[] {"v"});
    name(new String[] {"caf\u00e9"}, new Object[] {"v"});
    name(new String[] {"p", "q"}, new Object[] {"x y", null});
    name(new String[] {"p", "q", "r"}, new Object[] {"1", "2", "3"});

    System.out.println("{");
    System.out.println("  \"generator\": \"WriterOracle.java\",");
    System.out.println("  \"iceberg_version\": \"" + org.apache.iceberg.IcebergBuild.version() + "\",");
    System.out.println("  \"java_version\": \"" + System.getProperty("java.version") + "\",");
    printList("truncation", truncation, true);
    printList("paths", paths, true);
    printList("names", names, false);
    System.out.println("}");
  }

  private static void truncateString(String s, int width) {
    StringBuilder sb = new StringBuilder();
    sb.append("{\"type\": \"string\", \"width\": ").append(width);
    sb.append(", \"input\": ").append(codePoints(s));
    Literal<CharSequence> min = UnicodeUtil.truncateStringMin(Literal.of(s), width);
    sb.append(", \"min\": ").append(stringResult(min));
    Literal<CharSequence> max;
    try {
      max = UnicodeUtil.truncateStringMax(Literal.of(s), width);
      sb.append(", \"max\": ").append(stringResult(max));
    } catch (RuntimeException e) {
      sb.append(", \"max_error\": ").append(q(e.getClass().getSimpleName() + ": " + e.getMessage()));
    }
    truncation.add(sb.append("}").toString());
  }

  private static String stringResult(Literal<CharSequence> literal) {
    if (literal == null) return "null";
    CharSequence value = literal.value();
    String bytes;
    try {
      bytes = q(hex(Conversions.toByteBuffer(Types.StringType.get(), value)));
    } catch (RuntimeException e) {
      bytes = q("error: " + e.getClass().getSimpleName() + ": " + e.getMessage());
    }
    return "{\"code_points\": " + codePoints(value.toString()) + ", \"bytes\": " + bytes + "}";
  }

  private static void truncateBinary(String hexValue, int width) {
    StringBuilder sb = new StringBuilder();
    sb.append("{\"type\": \"binary\", \"width\": ").append(width);
    sb.append(", \"input\": ").append(q(hexValue));
    Literal<ByteBuffer> min = BinaryUtil.truncateBinaryMin(Literal.of(bytes(hexValue)), width);
    sb.append(", \"min\": ").append(min == null ? "null" : q(hex(min.value())));
    try {
      Literal<ByteBuffer> max = BinaryUtil.truncateBinaryMax(Literal.of(bytes(hexValue)), width);
      sb.append(", \"max\": ").append(max == null ? "null" : q(hex(max.value())));
    } catch (RuntimeException e) {
      sb.append(", \"max_error\": ").append(q(e.getClass().getSimpleName() + ": " + e.getMessage()));
    }
    truncation.add(sb.append("}").toString());
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static void path(String typeName, Object value) {
    Type t = Types.fromPrimitiveString(typeName);
    String input = value == null ? null : SingleValueParser.toJson(t, value);
    Schema schema = new Schema(Types.NestedField.optional(1, "x", t));
    for (String name : TRANSFORMS) {
      Transform transform = Transforms.fromString(name);
      if (!transform.canTransform(t)) continue;
      StringBuilder sb = new StringBuilder();
      sb.append("{\"type\": ").append(q(typeName)).append(", \"transform\": ").append(q(name));
      sb.append(", \"input\": ").append(input == null ? "null" : q(input));
      try {
        Object result = ((Function<Object, Object>) transform.bind(t)).apply(value);
        Type resultType = transform.getResultType(t);
        sb.append(", \"output\": ").append(result == null ? "null" : q(SingleValueParser.toJson(resultType, result)));
        sb.append(", \"human\": ").append(q(transform.toHumanString(resultType, result)));
        PartitionSpec spec = spec(schema, name);
        sb.append(", \"path\": ").append(q(spec.partitionToPath(new Row(new Object[] {result}))));
      } catch (RuntimeException e) {
        sb.append(", \"error\": ").append(q(e.getClass().getSimpleName() + ": " + e.getMessage()));
      }
      paths.add(sb.append("}").toString());
    }
  }

  private static PartitionSpec spec(Schema schema, String transform) {
    PartitionSpec.Builder b = PartitionSpec.builderFor(schema);
    switch (transform) {
      case "identity": return b.identity("x", "x_p").build();
      case "void": return b.alwaysNull("x", "x_p").build();
      case "year": return b.year("x", "x_p").build();
      case "month": return b.month("x", "x_p").build();
      case "day": return b.day("x", "x_p").build();
      case "hour": return b.hour("x", "x_p").build();
      case "bucket[16]": return b.bucket("x", 16, "x_p").build();
      case "truncate[3]": return b.truncate("x", 3, "x_p").build();
      default: throw new IllegalArgumentException(transform);
    }
  }

  private static void name(String[] fieldNames, Object[] values) {
    List<Types.NestedField> fields = new ArrayList<>();
    for (int i = 0; i < fieldNames.length; i++)
      fields.add(Types.NestedField.optional(i + 1, "c" + i, Types.StringType.get()));
    Schema schema = new Schema(fields);
    PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);
    for (int i = 0; i < fieldNames.length; i++) builder.identity("c" + i, fieldNames[i]);
    PartitionSpec spec = builder.build();
    StringBuilder sb = new StringBuilder("{\"names\": [");
    for (int i = 0; i < fieldNames.length; i++) sb.append(i > 0 ? ", " : "").append(q(fieldNames[i]));
    sb.append("], \"values\": [");
    for (int i = 0; i < values.length; i++) sb.append(i > 0 ? ", " : "").append(values[i] == null ? "null" : q((String) values[i]));
    sb.append("], \"path\": ").append(q(spec.partitionToPath(new Row(values)))).append("}");
    names.add(sb.toString());
  }

  private static final class Row implements StructLike {
    private final Object[] values;

    Row(Object[] values) {
      this.values = values;
    }

    @Override
    public int size() {
      return values.length;
    }

    @Override
    public <T> T get(int pos, Class<T> javaClass) {
      return javaClass.cast(values[pos]);
    }

    @Override
    public <T> void set(int pos, T value) {
      values[pos] = value;
    }
  }

  private static String cps(int... codePoints) {
    return new String(codePoints, 0, codePoints.length);
  }

  private static String codePoints(String s) {
    StringBuilder sb = new StringBuilder("[");
    int[] cps = s.codePoints().toArray();
    for (int i = 0; i < cps.length; i++) sb.append(i > 0 ? ", " : "").append(cps[i]);
    return sb.append("]").toString();
  }

  private static void printList(String name, List<String> items, boolean more) {
    System.out.println("  \"" + name + "\": [");
    for (int i = 0; i < items.size(); i++)
      System.out.println("    " + items.get(i) + (i + 1 < items.size() ? "," : ""));
    System.out.println("  ]" + (more ? "," : ""));
  }

  private static ByteBuffer bytes(String hex) {
    byte[] b = new byte[hex.length() / 2];
    for (int i = 0; i < b.length; i++) b[i] = (byte) Integer.parseInt(hex.substring(2 * i, 2 * i + 2), 16);
    return ByteBuffer.wrap(b);
  }

  private static String hex(ByteBuffer buffer) {
    ByteBuffer b = buffer.duplicate();
    StringBuilder sb = new StringBuilder();
    while (b.hasRemaining()) sb.append(String.format("%02x", b.get() & 0xff));
    return sb.toString();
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
