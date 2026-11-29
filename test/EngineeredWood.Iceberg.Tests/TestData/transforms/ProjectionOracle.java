// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Generates projection-vectors.json: Iceberg Java's inclusive and strict projections of row filters onto
// partition specs (Projections.inclusive / Projections.strict), so EngineeredWood's projection is tested
// against Java itself.
//
// Run with JDK 17+ and the Iceberg runtime jar the corpus is generated with:
//
//   java -cp iceberg-spark-runtime-4.1_2.13-1.12.0.jar ProjectionOracle.java > projection-vectors.json
//
// Every case is a one-column table (field id 1, "x", optional), a spec over it, and a filter. The filter is
// recorded as a tree whose literals are JSON single values of x's type (SingleValueParser.toJson). The two
// projections are recorded in a canonical text both sides can print:
//   true | false | and(a, b, ...) | or(a, b, ...) | not(a) | op(field) | op(field, v) | op(field, [v, ...])
// where and/or are flattened and their children sorted, a literal is the lowercase hex of its binary
// single value (Conversions.toByteBuffer) for the partition field's type, and IN lists are sorted.

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.Not;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

public class ProjectionOracle {
  private static final List<String> cases = new ArrayList<>();

  public static void main(String[] args) {
    // Each source type, its specs (one or two fields over x), and literals that exercise boundaries.
    run("int", new String[][] {{"identity"}, {"bucket[16]"}, {"truncate[10]"}, {"void"}, {"bucket[16]", "truncate[10]"}},
        new Object[] {0, 1, -1, 9, 10, 11, -9, -10, -11, 34, 100});
    run("long", new String[][] {{"bucket[16]"}, {"truncate[10]"}},
        new Object[] {0L, -1L, 10L, -10L, -11L, 1234567890123L});
    run("decimal(9, 2)", new String[][] {{"bucket[16]"}, {"truncate[10]"}},
        new Object[] {new BigDecimal("14.20"), new BigDecimal("-14.20"), new BigDecimal("0.10"),
            new BigDecimal("0.09"), new BigDecimal("-0.10"), new BigDecimal("-0.11")});
    run("string", new String[][] {{"identity"}, {"bucket[16]"}, {"truncate[3]"}},
        new Object[] {"", "a", "ab", "abc", "abcd", "abd", "café", "🧊🧊🧊🧊"});
    run("binary", new String[][] {{"bucket[16]"}, {"truncate[2]"}},
        new Object[] {bytes(""), bytes("01"), bytes("0102"), bytes("010203"), bytes("ff00ff")});
    run("date", new String[][] {{"identity"}, {"year"}, {"month"}, {"day"}, {"bucket[16]"}},
        new Object[] {0, 1, -1, 17486, -365, -366, 30, 31, -31, -32, 365});
    long[] micros = {0L, 1L, -1L, 1510871468000000L, 1510871468123456L, 3600000000L, -3600000000L,
        -3600000001L, 86400000000L, -86400000000L, -86400000001L, -31536000000000L};
    Object[] microValues = new Object[micros.length];
    for (int i = 0; i < micros.length; i++) microValues[i] = micros[i];
    run("timestamp", new String[][] {{"year"}, {"month"}, {"day"}, {"hour"}, {"bucket[16]"}, {"identity"}}, microValues);
    run("timestamptz", new String[][] {{"day"}, {"hour"}}, microValues);
    long[] nanos = {0L, 1L, -1L, -1000L, -1001L, 1510871468000001001L, -3600000000000L, -3600000000001L,
        -86400000000001L};
    Object[] nanoValues = new Object[nanos.length];
    for (int i = 0; i < nanos.length; i++) nanoValues[i] = nanos[i];
    run("timestamp_ns", new String[][] {{"year"}, {"day"}, {"hour"}, {"bucket[16]"}}, nanoValues);
    run("timestamptz_ns", new String[][] {{"month"}}, nanoValues);
    run("uuid", new String[][] {{"identity"}, {"bucket[16]"}},
        new Object[] {UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7"), UUID.fromString("00000000-0000-0000-0000-000000000000")});
    run("fixed[4]", new String[][] {{"identity"}, {"bucket[16]"}}, new Object[] {bytes("00010203"), bytes("ffffffff")});
    run("float", new String[][] {{"identity"}}, new Object[] {1.5f, -0.0f});

    System.out.println("{");
    System.out.println("  \"generator\": \"ProjectionOracle.java\",");
    System.out.println("  \"iceberg_version\": \"" + org.apache.iceberg.IcebergBuild.version() + "\",");
    System.out.println("  \"java_version\": \"" + System.getProperty("java.version") + "\",");
    System.out.println("  \"cases\": [");
    for (int i = 0; i < cases.size(); i++)
      System.out.println("    " + cases.get(i) + (i + 1 < cases.size() ? "," : ""));
    System.out.println("  ]");
    System.out.println("}");
  }

  private static void run(String typeName, String[][] specs, Object[] values) {
    Type type = Types.fromPrimitiveString(typeName);
    Schema schema = new Schema(Types.NestedField.optional(1, "x", type));
    for (String[] transforms : specs) {
      PartitionSpec spec = spec(schema, transforms);
      List<Object[]> filters = new ArrayList<>();
      for (Object v : values) {
        for (String op : new String[] {"lt", "lt_eq", "gt", "gt_eq", "eq", "not_eq"}) filters.add(new Object[] {op, v});
        if (typeName.equals("string")) {
          filters.add(new Object[] {"starts_with", v});
          filters.add(new Object[] {"not_starts_with", v});
        }
      }
      for (String op : new String[] {"is_null", "not_null"}) filters.add(new Object[] {op});
      if (typeName.equals("float")) for (String op : new String[] {"is_nan", "not_nan"}) filters.add(new Object[] {op});
      if (values.length >= 3) {
        filters.add(new Object[] {"in", values[0], values[1], values[2]});
        filters.add(new Object[] {"not_in", values[0], values[1], values[2]});
      }
      for (Object[] f : filters) record(typeName, type, spec, transforms, leaf(literals(type, f)), leafJson(type, f));
      // Connectives over the first two values: and, or, and a not that Java rewrites away.
      if (values.length >= 2) {
        Object a = values[0], b = values[values.length - 1];
        Object la = literal(type, a), lb = literal(type, b);
        record(typeName, type, spec, transforms,
            Expressions.and(Expressions.greaterThan("x", la), Expressions.lessThanOrEqual("x", lb)),
            "{\"op\": \"and\", \"children\": [" + leafJson(type, new Object[] {"gt", a}) + ", " + leafJson(type, new Object[] {"lt_eq", b}) + "]}");
        record(typeName, type, spec, transforms,
            Expressions.or(Expressions.equal("x", la), Expressions.equal("x", lb)),
            "{\"op\": \"or\", \"children\": [" + leafJson(type, new Object[] {"eq", a}) + ", " + leafJson(type, new Object[] {"eq", b}) + "]}");
        record(typeName, type, spec, transforms,
            Expressions.not(Expressions.lessThan("x", la)),
            "{\"op\": \"not\", \"children\": [" + leafJson(type, new Object[] {"lt", a}) + "]}");
        record(typeName, type, spec, transforms,
            Expressions.not(Expressions.and(Expressions.lessThan("x", la), Expressions.isNull("x"))),
            "{\"op\": \"not\", \"children\": [{\"op\": \"and\", \"children\": [" + leafJson(type, new Object[] {"lt", a})
                + ", {\"op\": \"is_null\"}]}]}");
      }
    }
  }

  /**
   * The value as a filter literal. Java binds a Long against a nanosecond timestamp as microseconds (and
   * multiplies by 1000), so a nanosecond value goes in as its ISO text, which Java parses at full precision.
   */
  private static Object literal(Type type, Object v) {
    if (type.typeId() == Type.TypeID.TIMESTAMP_NANO) {
      String json = SingleValueParser.toJson(type, v);
      return json.substring(1, json.length() - 1);
    }
    return v;
  }

  private static Object[] literals(Type type, Object[] f) {
    Object[] out = f.clone();
    for (int i = 1; i < out.length; i++) out[i] = literal(type, out[i]);
    return out;
  }

  private static PartitionSpec spec(Schema schema, String[] transforms) {
    PartitionSpec.Builder b = PartitionSpec.builderFor(schema);
    for (String t : transforms) {
      if (t.equals("identity")) b.identity("x");
      else if (t.equals("void")) b.alwaysNull("x");
      else if (t.equals("year")) b.year("x");
      else if (t.equals("month")) b.month("x");
      else if (t.equals("day")) b.day("x");
      else if (t.equals("hour")) b.hour("x");
      else if (t.startsWith("bucket[")) b.bucket("x", Integer.parseInt(t.substring(7, t.length() - 1)));
      else if (t.startsWith("truncate[")) b.truncate("x", Integer.parseInt(t.substring(9, t.length() - 1)));
      else throw new IllegalArgumentException(t);
    }
    return b.build();
  }

  private static Expression leaf(Object[] f) {
    String op = (String) f[0];
    switch (op) {
      case "lt": return Expressions.lessThan("x", f[1]);
      case "lt_eq": return Expressions.lessThanOrEqual("x", f[1]);
      case "gt": return Expressions.greaterThan("x", f[1]);
      case "gt_eq": return Expressions.greaterThanOrEqual("x", f[1]);
      case "eq": return Expressions.equal("x", f[1]);
      case "not_eq": return Expressions.notEqual("x", f[1]);
      case "starts_with": return Expressions.startsWith("x", (String) f[1]);
      case "not_starts_with": return Expressions.notStartsWith("x", (String) f[1]);
      case "is_null": return Expressions.isNull("x");
      case "not_null": return Expressions.notNull("x");
      case "is_nan": return Expressions.isNaN("x");
      case "not_nan": return Expressions.notNaN("x");
      case "in": return Expressions.in("x", f[1], f[2], f[3]);
      case "not_in": return Expressions.notIn("x", f[1], f[2], f[3]);
      default: throw new IllegalArgumentException(op);
    }
  }

  private static String leafJson(Type type, Object[] f) {
    StringBuilder sb = new StringBuilder("{\"op\": ").append(q((String) f[0]));
    if (f.length > 1) {
      sb.append(", \"values\": [");
      for (int i = 1; i < f.length; i++) {
        if (i > 1) sb.append(", ");
        sb.append(q(SingleValueParser.toJson(type, f[i])));
      }
      sb.append("]");
    }
    return sb.append("}").toString();
  }

  private static void record(String typeName, Type type, PartitionSpec spec, String[] transforms, Expression filter, String filterJson) {
    StringBuilder sb = new StringBuilder();
    sb.append("{\"type\": ").append(q(typeName));
    sb.append(", \"spec\": [");
    for (int i = 0; i < spec.fields().size(); i++) {
      if (i > 0) sb.append(", ");
      sb.append("[").append(q(spec.fields().get(i).name())).append(", ").append(q(transforms[i])).append("]");
    }
    sb.append("], \"filter\": ").append(filterJson);
    sb.append(", \"inclusive\": ").append(project(spec, filter, true));
    sb.append(", \"strict\": ").append(project(spec, filter, false));
    sb.append("}");
    cases.add(sb.toString());
  }

  private static String project(PartitionSpec spec, Expression filter, boolean inclusive) {
    try {
      Expression projected = inclusive ? Projections.inclusive(spec).project(filter) : Projections.strict(spec).project(filter);
      return q(canon(spec, projected));
    } catch (RuntimeException e) {
      return "{\"error\": " + q(e.getClass().getSimpleName() + ": " + e.getMessage()) + "}";
    }
  }

  private static String canon(PartitionSpec spec, Expression e) {
    switch (e.op()) {
      case TRUE: return "true";
      case FALSE: return "false";
      case AND: {
        List<String> parts = new ArrayList<>();
        flatten(spec, e, Expression.Operation.AND, parts);
        Collections.sort(parts);
        return "and(" + String.join(", ", parts) + ")";
      }
      case OR: {
        List<String> parts = new ArrayList<>();
        flatten(spec, e, Expression.Operation.OR, parts);
        Collections.sort(parts);
        return "or(" + String.join(", ", parts) + ")";
      }
      case NOT: return "not(" + canon(spec, ((Not) e).child()) + ")";
      default: break;
    }
    UnboundPredicate<?> p = (UnboundPredicate<?>) e;
    String field = p.ref().name();
    Type type = spec.partitionType().field(field).type();
    String op = p.op().name().toLowerCase();
    switch (p.op()) {
      case IS_NULL: case NOT_NULL: case IS_NAN: case NOT_NAN:
        return op + "(" + field + ")";
      case IN: case NOT_IN: {
        List<String> vs = p.literals().stream().map(l -> hex(type, l)).sorted().collect(Collectors.toList());
        return op + "(" + field + ", [" + String.join(", ", vs) + "])";
      }
      default:
        return op + "(" + field + ", " + hex(type, p.literal()) + ")";
    }
  }

  private static void flatten(PartitionSpec spec, Expression e, Expression.Operation kind, List<String> out) {
    if (e.op() == kind) {
      Expression left = kind == Expression.Operation.AND ? ((And) e).left() : ((Or) e).left();
      Expression right = kind == Expression.Operation.AND ? ((And) e).right() : ((Or) e).right();
      flatten(spec, left, kind, out);
      flatten(spec, right, kind, out);
    } else {
      out.add(canon(spec, e));
    }
  }

  private static String hex(Type type, Literal<?> literal) {
    Object v = literal.value();
    if (v instanceof CharSequence) v = v.toString();
    ByteBuffer b = Conversions.toByteBuffer(type, v).duplicate();
    StringBuilder sb = new StringBuilder();
    while (b.hasRemaining()) sb.append(String.format("%02x", b.get() & 0xff));
    return sb.toString();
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
