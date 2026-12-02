package org.apache.iceberg.rest;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import org.apache.iceberg.*;
import org.apache.iceberg.catalog.*;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.rest.requests.*;
import org.apache.iceberg.rest.responses.*;
import org.apache.iceberg.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.types.Types;

/** Fake REST catalog server that records every request Iceberg Java's RESTCatalog makes. */
public class Probe {
  static final ObjectMapper M = RESTObjectMapper.mapper();

  static class Fault {
    String method;
    String pathContains;
    int status;
    String body;
    Map<String, String> headers = new LinkedHashMap<>();
    int times; // -1 = always
    boolean applyThenFail; // perform the real op, then return the failure status

    Fault(String method, String pathContains, int status, String body, int times) {
      this.method = method;
      this.pathContains = pathContains;
      this.status = status;
      this.body = body;
      this.times = times;
    }
  }

  static class Server {
    HttpServer http;
    InMemoryCatalog cat;
    String prefix; // path prefix segment or null
    String configJson;
    List<String> log = new CopyOnWriteArrayList<>();
    List<Fault> faults = new CopyOnWriteArrayList<>();
    int tokenCounter = 0;
    int tokenExpiresIn = 3600;
    Map<String, String> extraTableConfig = new LinkedHashMap<>();
    String storageCredentialsJson = null;
    String etag = null;
    boolean notModifiedOnIfNoneMatch = false;
    long t0 = System.currentTimeMillis();

    Server(String prefix, String configJson) throws Exception {
      this.prefix = prefix;
      this.configJson = configJson;
      cat = new InMemoryCatalog();
      cat.initialize("srv", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "mem://wh"));
      http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      http.createContext("/", this::handle);
      http.start();
    }

    String uri() {
      return "http://127.0.0.1:" + http.getAddress().getPort();
    }

    void stop() {
      http.stop(0);
    }

    void handle(HttpExchange ex) {
      try {
        String method = ex.getRequestMethod();
        String rawPath = ex.getRequestURI().getRawPath();
        String rawQuery = ex.getRequestURI().getRawQuery();
        byte[] bodyBytes = readAll(ex.getRequestBody());
        String body = new String(bodyBytes, StandardCharsets.UTF_8);
        StringBuilder sb = new StringBuilder();
        sb.append(String.format("[+%5dms] >>> %s %s%s%n", System.currentTimeMillis() - t0, method, rawPath,
            rawQuery == null ? "" : "?" + rawQuery));
        TreeMap<String, List<String>> hs = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        hs.putAll(ex.getRequestHeaders());
        for (Map.Entry<String, List<String>> e : hs.entrySet()) {
          if (e.getKey().equalsIgnoreCase("Host") || e.getKey().equalsIgnoreCase("Connection")
              || e.getKey().equalsIgnoreCase("Content-length")) continue;
          sb.append("      ").append(e.getKey()).append(": ").append(String.join(",", e.getValue())).append('\n');
        }
        if (!body.isEmpty()) sb.append("      BODY: ").append(body).append('\n');

        Resp r = null;
        for (Fault f : faults) {
          if (f.times != 0 && f.method.equals(method) && rawPath.contains(f.pathContains)) {
            if (f.times > 0) f.times--;
            if (f.applyThenFail) {
              route(method, rawPath, rawQuery, body, ex);
            }
            r = new Resp(f.status, f.body);
            r.headers.putAll(f.headers);
            break;
          }
        }
        if (r == null) r = route(method, rawPath, rawQuery, body, ex);
        sb.append(String.format("      <<< %d %s%n", r.status, r.body == null ? "" : r.body));
        for (Map.Entry<String, String> h : r.headers.entrySet())
          sb.append("      <<< header ").append(h.getKey()).append(": ").append(h.getValue()).append('\n');
        log.add(sb.toString());
        for (Map.Entry<String, String> h : r.headers.entrySet()) ex.getResponseHeaders().add(h.getKey(), h.getValue());
        if (r.body == null) {
          ex.sendResponseHeaders(r.status, -1);
        } else {
          byte[] out = r.body.getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "application/json");
          ex.sendResponseHeaders(r.status, out.length);
          try (OutputStream os = ex.getResponseBody()) {
            os.write(out);
          }
        }
        ex.close();
      } catch (Throwable t) {
        log.add("      !!! server-side exception: " + t + System.lineSeparator());
        t.printStackTrace();
        try {
          ex.sendResponseHeaders(599, -1);
        } catch (Exception ignored) {
        }
      }
    }

    static String err(int code, String type, String msg) {
      return "{\"error\":{\"message\":\"" + msg + "\",\"type\":\"" + type + "\",\"code\":" + code + "}}";
    }

    Resp route(String method, String rawPath, String rawQuery, String body, HttpExchange ex) throws Exception {
      Map<String, String> q = new LinkedHashMap<>();
      if (rawQuery != null)
        for (String kv : rawQuery.split("&")) {
          int i = kv.indexOf('=');
          q.put(RESTUtil.decodeString(kv.substring(0, i)), RESTUtil.decodeString(kv.substring(i + 1)));
        }
      if (rawPath.equals("/v1/config")) return new Resp(200, configJson);
      if (rawPath.equals("/v1/oauth/tokens") || rawPath.endsWith("/custom/token")) {
        tokenCounter++;
        String tok = "tok-" + tokenCounter;
        return new Resp(200, "{\"access_token\":\"" + tok
            + "\",\"token_type\":\"bearer\",\"issued_token_type\":\"urn:ietf:params:oauth:token-type:access_token\",\"expires_in\":"
            + tokenExpiresIn + "}");
      }
      String p = rawPath.substring("/v1/".length());
      if (prefix != null) {
        if (!p.startsWith(prefix + "/")) return new Resp(400, err(400, "BadRequestException", "missing prefix"));
        p = p.substring(prefix.length() + 1);
      }
      String[] seg = p.split("/");
      try {
        if (seg[0].equals("namespaces")) {
          if (seg.length == 1) {
            if (method.equals("GET")) {
              Namespace parent = q.containsKey("parent")
                  ? RESTUtil.namespaceFromQueryParam(q.get("parent"), "\u001f") : Namespace.empty();
              ListNamespacesResponse lr = q.get("pageSize") == null ? CatalogHandlers.listNamespaces(cat, parent) : CatalogHandlers.listNamespaces(cat, parent, q.get("pageToken"), q.get("pageSize"));
              return json(200, lr);
            }
            CreateNamespaceRequest req = M.readValue(body, CreateNamespaceRequest.class);
            return json(200, CatalogHandlers.createNamespace(cat, req));
          }
          Namespace ns = RESTUtil.decodeNamespaceAsPathSegment(seg[1], "%1F");
          if (seg.length == 2) {
            switch (method) {
              case "HEAD": CatalogHandlers.namespaceExists(cat, ns); return new Resp(204, null);
              case "GET": return json(200, CatalogHandlers.loadNamespace(cat, ns));
              case "DELETE": CatalogHandlers.dropNamespace(cat, ns); return new Resp(204, null);
            }
          }
          if (seg[2].equals("properties")) {
            UpdateNamespacePropertiesRequest req = M.readValue(body, UpdateNamespacePropertiesRequest.class);
            return json(200, CatalogHandlers.updateNamespaceProperties(cat, ns, req));
          }
          if (seg[2].equals("register")) {
            RegisterTableRequest req = M.readValue(body, RegisterTableRequest.class);
            return loadResp(CatalogHandlers.registerTable(cat, ns, req), null);
          }
          if (seg[2].equals("tables")) {
            if (seg.length == 3) {
              if (method.equals("GET"))
                return json(200, q.get("pageSize") == null ? CatalogHandlers.listTables(cat, ns) : CatalogHandlers.listTables(cat, ns, q.get("pageToken"), q.get("pageSize")));
              CreateTableRequest req = M.readValue(body, CreateTableRequest.class);
              if (req.stageCreate()) return loadResp(CatalogHandlers.stageTableCreate(cat, ns, req), null);
              return loadResp(CatalogHandlers.createTable(cat, ns, req), null);
            }
            TableIdentifier id = TableIdentifier.of(ns, RESTUtil.decodePathSegment(seg[3]));
            if (seg.length == 5 && seg[4].equals("metrics")) return new Resp(204, null);
            if (seg.length == 5 && seg[4].equals("credentials"))
              return new Resp(200, "{\"storage-credentials\":[]}");
            switch (method) {
              case "HEAD": CatalogHandlers.tableExists(cat, id); return new Resp(204, null);
              case "GET": {
                String inm = ex.getRequestHeaders().getFirst("If-None-Match");
                if (inm != null && notModifiedOnIfNoneMatch) {
                  Resp r = new Resp(304, null);
                  r.headers.put("ETag", inm);
                  return r;
                }
                RESTCatalogProperties.SnapshotMode mode = RESTCatalogProperties.SnapshotMode.ALL;
                if ("refs".equals(q.get("snapshots"))) mode = RESTCatalogProperties.SnapshotMode.REFS;
                return loadResp(CatalogHandlers.loadTable(cat, id, mode), etag);
              }
              case "DELETE":
                if ("true".equals(q.get("purgeRequested"))) CatalogHandlers.purgeTable(cat, id);
                else CatalogHandlers.dropTable(cat, id);
                return new Resp(204, null);
              case "POST": {
                UpdateTableRequest req = M.readValue(body, UpdateTableRequest.class);
                return loadResp(CatalogHandlers.updateTable(cat, id, req), null);
              }
            }
          }
        }
        if (seg[0].equals("tables") && seg[1].equals("rename")) {
          CatalogHandlers.renameTable(cat, M.readValue(body, RenameTableRequest.class));
          return new Resp(204, null);
        }
        if (seg[0].equals("transactions")) {
          CommitTransactionRequest req = M.readValue(body, CommitTransactionRequest.class);
          for (UpdateTableRequest u : req.tableChanges())
            CatalogHandlers.updateTable(cat, u.identifier(), u);
          return new Resp(204, null);
        }
      } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
        return new Resp(404, err(404, "NoSuchTableException", e.getMessage()));
      } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException e) {
        return new Resp(404, err(404, "NoSuchNamespaceException", e.getMessage()));
      } catch (org.apache.iceberg.exceptions.AlreadyExistsException e) {
        return new Resp(409, err(409, "AlreadyExistsException", e.getMessage()));
      } catch (org.apache.iceberg.exceptions.CommitFailedException e) {
        return new Resp(409, err(409, "CommitFailedException", e.getMessage()));
      }
      return new Resp(400, err(400, "BadRequestException", "unrouted " + method + " " + rawPath));
    }

    Resp loadResp(LoadTableResponse r, String etagValue) throws Exception {
      String s = M.writeValueAsString(r);
      if (!extraTableConfig.isEmpty() || storageCredentialsJson != null) {
        @SuppressWarnings("unchecked")
        Map<String, Object> m = M.readValue(s, LinkedHashMap.class);
        @SuppressWarnings("unchecked")
        Map<String, Object> c = (Map<String, Object>) m.computeIfAbsent("config", k -> new LinkedHashMap<>());
        c.putAll(extraTableConfig);
        if (storageCredentialsJson != null) m.put("storage-credentials", M.readValue(storageCredentialsJson, List.class));
        s = M.writeValueAsString(m);
      }
      Resp resp = new Resp(200, s);
      if (etagValue != null) resp.headers.put("ETag", etagValue);
      return resp;
    }

    Resp json(int code, Object o) throws Exception {
      return new Resp(code, M.writeValueAsString(o));
    }

    void dump(String title) {
      System.out.println("\n================ " + title + " (" + log.size() + " requests)");
      for (String l : log) System.out.print(l);
      log.clear();
    }
  }

  static class Resp {
    int status;
    String body;
    Map<String, String> headers = new LinkedHashMap<>();

    Resp(int s, String b) {
      status = s;
      body = b;
    }
  }

  static byte[] readAll(InputStream in) throws Exception {
    ByteArrayOutputStream bo = new ByteArrayOutputStream();
    in.transferTo(bo);
    return bo.toByteArray();
  }

  static String trunc(String s, int n) {
    return s.length() <= n ? s : s.substring(0, n) + "...(" + s.length() + " chars)";
  }

  static final Schema SCHEMA = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField.optional(2, "data", Types.StringType.get()));

  static Map<String, String> base(Server s) {
    Map<String, String> p = new LinkedHashMap<>();
    p.put("uri", s.uri());
    p.put("io-impl", "org.apache.iceberg.inmemory.InMemoryFileIO");
    p.put("rest-metrics-reporting-enabled", "false");
    return p;
  }

  static RESTCatalog open(Map<String, String> props) {
    RESTCatalog c = new RESTCatalog();
    c.initialize("probe", props);
    return c;
  }

  static void attempt(String label, Runnable r) {
    try {
      r.run();
      System.out.println("  RESULT " + label + ": OK");
    } catch (Throwable t) {
      System.out.println("  RESULT " + label + ": " + t.getClass().getName() + ": " + trunc(String.valueOf(t.getMessage()), 300));
      if (System.getenv("TRACE") != null) t.printStackTrace(System.out);
      for (Throwable s : t.getSuppressed()) System.out.println("     suppressed: " + s.getClass().getName() + ": " + s.getMessage());
    }
  }

  static DataFile dataFile(String name) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath("mem://wh/data/" + name + ".parquet")
        .withFileSizeInBytes(100)
        .withRecordCount(1)
        .withFormat(FileFormat.PARQUET)
        .build();
  }

  public static void main(String[] args) throws Exception {
    String which = args.length > 0 ? args[0] : "all";
    if (which.equals("all") || which.equals("crud")) crud();
    if (which.equals("all") || which.equals("errors")) errors();
    if (which.equals("all") || which.equals("auth")) auth();
    if (which.equals("all") || which.equals("refresh")) refresh();
    if (which.equals("all") || which.equals("misc")) misc();
    if (which.equals("misc2")) misc2();
    System.exit(0);
  }

  // ---------------------------------------------------------------- scenario 1
  static void crud() throws Exception {
    Server s = new Server("pfx",
        "{\"defaults\":{\"d1\":\"server-default\",\"clientwins\":\"server-default\",\"rest-page-size\":\"2\"},"
            + "\"overrides\":{\"prefix\":\"pfx\",\"o1\":\"server-override\",\"clientloses\":\"server-override\"},"
            + "\"idempotency-key-lifetime\":\"PT30M\"}");
    Map<String, String> p = base(s);
    p.put("credential", "client1:test-secret");
    p.put("warehouse", "wh 1/x");
    p.put("header.X-Custom", "foo");
    p.put("header.X-Iceberg-Access-Delegation", "vended-credentials");
    p.put("clientwins", "client");
    p.put("clientloses", "client");
    RESTCatalog c = open(p);
    s.dump("CRUD: initialize (credential + warehouse + header.*)");
    System.out.println("  merged props: d1=" + c.properties().get("d1") + " clientwins=" + c.properties().get("clientwins")
        + " clientloses=" + c.properties().get("clientloses") + " o1=" + c.properties().get("o1") + " prefix="
        + c.properties().get("prefix"));

    Namespace ns = Namespace.of("db", "sp ace/x%+é");
    attempt("createNamespace", () -> c.createNamespace(Namespace.of("db"), new HashMap<>(Map.of("owner", "me"))));
    attempt("createNamespace nested", () -> c.createNamespace(ns, new HashMap<>()));
    attempt("createNamespace dup", () -> c.createNamespace(Namespace.of("db"), new HashMap<>()));
    for (int i = 0; i < 3; i++) {
      int j = i;
      attempt("createNamespace extra" + j, () -> c.createNamespace(Namespace.of("n" + j)));
    }
    s.dump("CRUD: createNamespace");
    attempt("listNamespaces", () -> System.out.println("  -> " + c.listNamespaces()));
    attempt("listNamespaces(db)", () -> System.out.println("  -> " + c.listNamespaces(Namespace.of("db"))));
    s.dump("CRUD: listNamespaces (rest-page-size=2 from config defaults)");
    attempt("namespaceExists", () -> System.out.println("  -> " + c.namespaceExists(ns)));
    attempt("namespaceExists missing", () -> System.out.println("  -> " + c.namespaceExists(Namespace.of("nope"))));
    attempt("loadNamespaceMetadata", () -> System.out.println("  -> " + c.loadNamespaceMetadata(Namespace.of("db"))));
    attempt("setProperties", () -> c.setProperties(Namespace.of("db"), new HashMap<>(Map.of("k", "v"))));
    attempt("removeProperties", () -> c.removeProperties(Namespace.of("db"), new HashSet<>(Set.of("k"))));
    s.dump("CRUD: namespace exists/load/properties");

    TableIdentifier t1 = TableIdentifier.of(ns, "t 1/%");
    attempt("createTable", () -> c.buildTable(t1, SCHEMA).withProperty("p1", "v1").create());
    attempt("createTable2", () -> c.createTable(TableIdentifier.of(ns, "t2"), SCHEMA));
    attempt("createTable3", () -> c.createTable(TableIdentifier.of(ns, "t3"), SCHEMA));
    attempt("createTable dup", () -> c.createTable(t1, SCHEMA));
    s.dump("CRUD: createTable");
    attempt("listTables", () -> System.out.println("  -> " + c.listTables(ns)));
    s.dump("CRUD: listTables");
    attempt("tableExists", () -> System.out.println("  -> " + c.tableExists(t1)));
    attempt("tableExists missing", () -> System.out.println("  -> " + c.tableExists(TableIdentifier.of(ns, "nope"))));
    s.dump("CRUD: tableExists");
    Table[] tbl = new Table[1];
    attempt("loadTable", () -> tbl[0] = c.loadTable(t1));
    attempt("loadTable again", () -> tbl[0] = c.loadTable(t1));
    attempt("loadTable missing", () -> c.loadTable(TableIdentifier.of(ns, "nope")));
    s.dump("CRUD: loadTable");
    attempt("updateProperties", () -> tbl[0].updateProperties().set("k2", "v2").commit());
    s.dump("CRUD: commit updateProperties");
    attempt("append", () -> tbl[0].newAppend().appendFile(dataFile("a")).commit());
    s.dump("CRUD: commit append");
    attempt("schema change", () -> tbl[0].updateSchema().addColumn("extra", Types.IntegerType.get()).commit());
    s.dump("CRUD: commit schema change");
    attempt("tx create (stage)", () -> {
      Transaction tx = c.newCreateTableTransaction(TableIdentifier.of(ns, "staged"), SCHEMA, PartitionSpec.unpartitioned(),
          Map.of("sp", "1"));
      tx.newAppend().appendFile(dataFile("s")).commit();
      tx.commitTransaction();
    });
    s.dump("CRUD: createTransaction (stage-create)");
    attempt("tx replace", () -> {
      Transaction tx = c.newReplaceTableTransaction(TableIdentifier.of(ns, "t2"), SCHEMA, false);
      tx.commitTransaction();
    });
    s.dump("CRUD: replaceTransaction");
    attempt("multi-table commit", () -> {
      Table a = c.loadTable(TableIdentifier.of(ns, "t2"));
      Table b = c.loadTable(TableIdentifier.of(ns, "t3"));
      TableMetadata ma = ((HasTableOperations) a).operations().current();
      TableMetadata mb = ((HasTableOperations) b).operations().current();
      TableMetadata na = TableMetadata.buildFrom(ma).setProperties(Map.of("x", "1")).build();
      TableMetadata nb = TableMetadata.buildFrom(mb).setProperties(Map.of("y", "2")).build();
      c.commitTransaction(TableCommit.create(TableIdentifier.of(ns, "t2"), ma, na),
          TableCommit.create(TableIdentifier.of(ns, "t3"), mb, nb));
    });
    s.dump("CRUD: multi-table commitTransaction");
    attempt("rename", () -> c.renameTable(TableIdentifier.of(ns, "t3"), TableIdentifier.of(Namespace.of("db"), "t3r")));
    s.dump("CRUD: rename");
    String[] loc = new String[1];
    attempt("drop no purge", () -> {
      loc[0] = ((HasTableOperations) c.loadTable(TableIdentifier.of(ns, "t2"))).operations().current().metadataFileLocation();
      System.out.println("  -> " + c.dropTable(TableIdentifier.of(ns, "t2"), false));
    });
    attempt("drop purge", () -> System.out.println("  -> " + c.dropTable(TableIdentifier.of(Namespace.of("db"), "t3r"), true)));
    attempt("drop missing", () -> System.out.println("  -> " + c.dropTable(TableIdentifier.of(ns, "nope"))));
    s.dump("CRUD: drop");
    attempt("register", () -> c.registerTable(TableIdentifier.of(ns, "reg"), loc[0]));
    s.dump("CRUD: register");
    attempt("dropNamespace non-empty", () -> System.out.println("  -> " + c.dropNamespace(ns)));
    attempt("dropNamespace", () -> System.out.println("  -> " + c.dropNamespace(Namespace.of("n0"))));
    attempt("dropNamespace missing", () -> System.out.println("  -> " + c.dropNamespace(Namespace.of("nope"))));
    s.dump("CRUD: dropNamespace");
    c.close();
    s.stop();
  }

  // ---------------------------------------------------------------- scenario 2
  static void errors() throws Exception {
    for (boolean withKey : new boolean[] {true, false}) {
      String cfg = withKey ? "{\"defaults\":{},\"overrides\":{},\"idempotency-key-lifetime\":\"PT30M\"}"
          : "{\"defaults\":{},\"overrides\":{}}";
      Server s = new Server(null, cfg);
      Map<String, String> p = base(s);
      p.put("token", "static-token");
      p.put("rest.client.max-retries", "2");
      RESTCatalog c = open(p);
      Namespace ns = Namespace.of("e");
      c.createNamespace(ns);
      TableIdentifier id = TableIdentifier.of(ns, "t");
      c.buildTable(id, SCHEMA).withProperty("commit.retry.num-retries", "1")
          .withProperty("commit.retry.min-wait-ms", "10").withProperty("commit.retry.max-wait-ms", "20").create();
      s.log.clear();
      int[] codes = withKey ? new int[] {409, 500, 502, 503, 504, 429, 408, 400, 401, 403, 404, 406, 419, 422}
          : new int[] {500, 503, 429};
      for (int code : codes) {
        Table t = c.loadTable(id);
        s.log.clear();
        Fault f = new Fault("POST", "/tables/t", code,
            Server.err(code, code == 409 ? "CommitFailedException" : "SomeException", "injected " + code), -1);
        s.faults.add(f);
        attempt("updateProperties under " + code, () -> t.updateProperties().set("k", "v" + code).commit());
        s.faults.clear();
        s.dump("ERRORS(idempotency-key=" + withKey + "): commit POST always returns " + code);
      }
      // 503 with Retry-After, once
      {
        Table t = c.loadTable(id);
        s.log.clear();
        Fault f = new Fault("POST", "/tables/t", 503, Server.err(503, "ServiceUnavailableException", "busy"), 1);
        f.headers.put("Retry-After", "1");
        s.faults.add(f);
        attempt("updateProperties under 503+Retry-After once", () -> t.updateProperties().set("k", "ra").commit());
        s.faults.clear();
        s.dump("ERRORS(idempotency-key=" + withKey + "): commit POST 503 + Retry-After once");
      }
      // 500 on GET load, once
      {
        s.faults.add(new Fault("GET", "/tables/t", 500, Server.err(500, "X", "boom"), 1));
        attempt("loadTable under 500 once", () -> c.loadTable(id));
        s.faults.clear();
        s.dump("ERRORS(idempotency-key=" + withKey + "): GET load 500 once");
      }
      // append whose commit is applied but answered 500 (always) -> reconcile path
      if (withKey) {
        Table t = c.loadTable(id);
        s.log.clear();
        Fault f = new Fault("POST", "/tables/t", 500, Server.err(500, "X", "applied-then-500"), 1);
        f.applyThenFail = true;
        s.faults.add(f);
        // max-retries=2 would retry; to see reconcile, make it non-retried by a code not in the list but mapped to CSUE: 502 once w/o key...
        attempt("append applied then 500", () -> t.newAppend().appendFile(dataFile("r")).commit());
        s.faults.clear();
        s.dump("ERRORS: append, server applies commit then answers 500 once (retry hits 409?)");
      } else {
        Table t = c.loadTable(id);
        s.log.clear();
        Fault f = new Fault("POST", "/tables/t", 502, Server.err(502, "X", "applied-then-502"), 1);
        f.applyThenFail = true;
        s.faults.add(f);
        attempt("append applied then 502 (no key -> not retried)", () -> t.newAppend().appendFile(dataFile("r2")).commit());
        s.faults.clear();
        s.dump("ERRORS: append, server applies commit then answers 502 once, no idempotency key -> reconcile");
        Table t2 = c.loadTable(id);
        s.log.clear();
        Fault g = new Fault("POST", "/tables/t", 502, Server.err(502, "X", "not-applied-502"), 1);
        s.faults.add(g);
        attempt("append NOT applied, 502 once (no key)", () -> t2.newAppend().appendFile(dataFile("r3")).commit());
        s.faults.clear();
        s.dump("ERRORS: append, server does NOT apply, answers 502 once, no idempotency key");
      }
      // namespace/table error mapping on non-commit endpoints
      if (withKey) {
        int[] c2 = {400, 401, 403, 404, 405, 409, 419, 422, 500, 501, 503};
        for (int code : c2) {
          s.faults.add(new Fault("GET", "/tables/t", code, Server.err(code, "SomeType", "inj"), -1));
          attempt("loadTable " + code, () -> c.loadTable(id));
          s.faults.clear();
          s.faults.add(new Fault("GET", "/namespaces/e", code, Server.err(code, "SomeType", "inj"), -1));
          attempt("loadNamespace " + code, () -> c.loadNamespaceMetadata(ns));
          s.faults.clear();
          s.faults.add(new Fault("POST", "/namespaces/e/tables", code, Server.err(code, "SomeType", "inj"), -1));
          attempt("createTable " + code, () -> c.createTable(TableIdentifier.of(ns, "zz"), SCHEMA));
          s.faults.clear();
          s.faults.add(new Fault("DELETE", "/namespaces/e", code, Server.err(code, "SomeType", "inj"), -1));
          attempt("dropNamespace " + code, () -> c.dropNamespace(ns));
          s.faults.clear();
        }
        s.log.clear();
        s.faults.add(new Fault("GET", "/tables/t", 404, Server.err(404, "NoSuchNamespaceException", "nsx"), 1));
        attempt("loadTable 404 type=NoSuchNamespaceException", () -> c.loadTable(id));
        s.faults.add(new Fault("GET", "/tables/t", 400, Server.err(400, "IllegalArgumentException", "iae"), 1));
        attempt("loadTable 400 type=IllegalArgumentException", () -> c.loadTable(id));
        s.faults.add(new Fault("GET", "/tables/t", 500, "not json at all", 1));
        attempt("loadTable 500 non-json body", () -> c.loadTable(id));
        s.faults.add(new Fault("GET", "/tables/t", 418, "{\"error\":{\"message\":\"m\",\"type\":\"T\",\"code\":418}}", 1));
        attempt("loadTable 418", () -> c.loadTable(id));
        s.faults.add(new Fault("DELETE", "/tables/t", 404, Server.err(404, "NoSuchTableException", "x"), 1));
        attempt("dropTable 404", () -> System.out.println("  -> " + c.dropTable(id)));
        s.faults.add(new Fault("DELETE", "/namespaces/e", 400, Server.err(400, "NamespaceNotEmptyException", "x"), 1));
        attempt("dropNamespace 400 NamespaceNotEmptyException", () -> c.dropNamespace(ns));
        s.faults.add(new Fault("POST", "/transactions/commit", 409, Server.err(409, "CommitFailedException", "x"), 1));
        attempt("multi commit 409", () -> {
          Table a = c.loadTable(id);
          TableMetadata ma = ((HasTableOperations) a).operations().current();
          c.commitTransaction(TableCommit.create(id, ma, TableMetadata.buildFrom(ma).setProperties(Map.of("q", "1")).build()));
        });
        s.faults.clear();
        s.dump("ERRORS: misc mapping on non-commit endpoints (transcript only for the last block)");
      }
      c.close();
      s.stop();
    }
  }

  // ---------------------------------------------------------------- scenario 3
  static void auth() throws Exception {
    String cfg = "{\"defaults\":{},\"overrides\":{}}";
    {
      Server s = new Server(null, cfg);
      Map<String, String> p = base(s);
      p.put("credential", "test-secret");
      p.put("scope", "catalog sql");
      p.put("audience", "aud1");
      p.put("resource", "res1");
      p.put("oauth2-server-uri", s.uri() + "/custom/token");
      RESTCatalog c = open(p);
      attempt("listNamespaces", () -> c.listNamespaces());
      c.close();
      s.dump("AUTH: credential=secret-only, scope, audience, resource, absolute oauth2-server-uri");
      s.stop();
    }
    {
      Server s = new Server(null, cfg);
      Map<String, String> p = base(s);
      p.put("credential", "client1:test-secret");
      p.put("oauth2-server-uri", "custom/token");
      RESTCatalog c = open(p);
      attempt("listNamespaces", () -> c.listNamespaces());
      c.close();
      s.dump("AUTH: relative oauth2-server-uri=custom/token");
      s.stop();
    }
    {
      Server s = new Server(null, cfg);
      Map<String, String> p = base(s);
      p.put("token", "static-tok");
      RESTCatalog c = open(p);
      attempt("listNamespaces", () -> c.listNamespaces());
      c.close();
      s.dump("AUTH: token=static-tok (no credential)");
      s.stop();
    }
    {
      Server s = new Server(null, "{\"defaults\":{},\"overrides\":{\"token\":\"override-tok\"}}");
      Map<String, String> p = base(s);
      p.put("credential", "client1:test-secret");
      RESTCatalog c = open(p);
      attempt("listNamespaces", () -> c.listNamespaces());
      c.close();
      s.dump("AUTH: credential + config overrides.token=override-tok");
      s.stop();
    }
    {
      Server s = new Server(null, cfg);
      Map<String, String> p = base(s);
      p.put("rest.auth.type", "basic");
      p.put("rest.auth.basic.username", "user1");
      p.put("rest.auth.basic.password", "test-secret");
      RESTCatalog c = open(p);
      attempt("listNamespaces", () -> c.listNamespaces());
      c.close();
      s.dump("AUTH: rest.auth.type=basic");
      s.stop();
    }
    {
      Server s = new Server(null, cfg);
      Map<String, String> p = base(s);
      RESTCatalog c = open(p);
      attempt("listNamespaces", () -> c.listNamespaces());
      c.close();
      s.dump("AUTH: no auth properties (none)");
      s.stop();
    }
    {
      Server s = new Server(null, cfg);
      Map<String, String> p = base(s);
      p.put("credential", "client1:test-secret");
      p.put("rest.client.user-agent", "my-agent/1");
      RESTCatalog c = open(p);
      attempt("401 on GET namespaces once", () -> {
        s.faults.add(new Fault("GET", "/v1/namespaces", 401, Server.err(401, "NotAuthorizedException", "expired"), 1));
        c.listNamespaces();
      });
      attempt("after 401", () -> c.listNamespaces());
      s.faults.clear();
      // context (session) credential
      SessionCatalog.SessionContext ctx = new SessionCatalog.SessionContext("sess-1", "user-a",
          Map.of("credential", "userA:test-secret"), Map.of());
      org.apache.iceberg.catalog.BaseSessionCatalog sc = (org.apache.iceberg.catalog.BaseSessionCatalog) c.sessionCatalog();
      attempt("session ctx with credential", () -> ((SupportsNamespaces) sc.asCatalog(ctx)).listNamespaces());
      SessionCatalog.SessionContext ctx2 = new SessionCatalog.SessionContext("sess-2", "user-b",
          Map.of("urn:ietf:params:oauth:token-type:id_token", "id-tok-b"), Map.of());
      attempt("session ctx with id_token", () -> ((SupportsNamespaces) sc.asCatalog(ctx2)).listNamespaces());
      SessionCatalog.SessionContext ctx3 = new SessionCatalog.SessionContext("sess-3", "user-c",
          Map.of("token", "ctx-token-c"), Map.of());
      attempt("session ctx with token", () -> ((SupportsNamespaces) sc.asCatalog(ctx3)).listNamespaces());
      c.close();
      s.dump("AUTH: 401 handling, user-agent, contextual sessions");
      s.stop();
    }
    {
      Server s = new Server(null, cfg);
      s.faults.add(new Fault("POST", "/v1/oauth/tokens", 401,
          "{\"error\":\"invalid_client\",\"error_description\":\"bad secret\"}", -1));
      Map<String, String> p = base(s);
      p.put("credential", "client1:wrong-secret");
      attempt("init with bad credential", () -> open(p));
      s.faults.clear();
      s.faults.add(new Fault("POST", "/v1/oauth/tokens", 400,
          "{\"error\":\"invalid_scope\",\"error_description\":\"nope\"}", -1));
      attempt("init with bad scope", () -> open(p));
      s.faults.clear();
      s.faults.add(new Fault("GET", "/v1/config", 404, Server.err(404, "NoSuchWarehouseException", "no wh"), -1));
      Map<String, String> p2 = base(s);
      p2.put("token", "x");
      attempt("config 404", () -> open(p2));
      s.faults.clear();
      s.dump("AUTH: token endpoint errors + config 404");
      s.stop();
    }
  }

  // ---------------------------------------------------------------- scenario 4
  static void refresh() throws Exception {
    Server s = new Server(null, "{\"defaults\":{},\"overrides\":{}}");
    s.tokenExpiresIn = 3;
    Map<String, String> p = base(s);
    p.put("credential", "client1:test-secret");
    RESTCatalog c = open(p);
    attempt("list", () -> c.listNamespaces());
    Thread.sleep(6500);
    attempt("list after ~6.5s", () -> c.listNamespaces());
    c.close();
    s.dump("REFRESH: expires_in=3, token-exchange enabled (default)");
    s.stop();

    Server s2 = new Server(null, "{\"defaults\":{},\"overrides\":{}}");
    s2.tokenExpiresIn = 3;
    Map<String, String> p2 = base(s2);
    p2.put("credential", "client1:test-secret");
    p2.put("token-exchange-enabled", "false");
    RESTCatalog c2 = open(p2);
    Thread.sleep(4000);
    attempt("list after 4s", () -> c2.listNamespaces());
    c2.close();
    s2.dump("REFRESH: expires_in=3, token-exchange-enabled=false");
    s2.stop();

    Server s3 = new Server(null, "{\"defaults\":{},\"overrides\":{}}");
    s3.tokenExpiresIn = 3;
    Map<String, String> p3 = base(s3);
    p3.put("credential", "client1:test-secret");
    s3.faults.add(new Fault("POST", "/v1/oauth/tokens", 500, Server.err(500, "X", "token server down"), -1));
    s3.faults.get(0).times = 0; // armed later
    RESTCatalog c3 = open(p3);
    s3.faults.get(0).times = 2;
    Thread.sleep(4500);
    attempt("list after failing refresh", () -> c3.listNamespaces());
    c3.close();
    s3.dump("REFRESH: token endpoint fails (500) twice during refresh");
    s3.stop();

    Server s4 = new Server(null, "{\"defaults\":{},\"overrides\":{}}");
    Map<String, String> p4 = base(s4);
    // JWT with exp 3s in the future
    long exp = System.currentTimeMillis() / 1000 + 3;
    String jwt = b64("{\"alg\":\"none\"}") + "." + b64("{\"exp\":" + exp + ",\"sub\":\"x\"}") + ".sig";
    p4.put("token", jwt);
    RESTCatalog c4 = open(p4);
    Thread.sleep(4000);
    attempt("list after 4s (static JWT token, exp=+3s)", () -> c4.listNamespaces());
    c4.close();
    s4.dump("REFRESH: static token is a JWT with exp=+3s (no credential)");
    s4.stop();

    Server s5 = new Server(null, "{\"defaults\":{},\"overrides\":{}}");
    Map<String, String> p5 = base(s5);
    p5.put("token", "opaque-static");
    p5.put("token-expires-in-ms", "2000");
    RESTCatalog c5 = open(p5);
    Thread.sleep(3500);
    attempt("list after 3.5s (opaque token, token-expires-in-ms=2000)", () -> c5.listNamespaces());
    c5.close();
    s5.dump("REFRESH: static opaque token + token-expires-in-ms=2000");
    s5.stop();
  }

  static String b64(String s) {
    return Base64.getUrlEncoder().withoutPadding().encodeToString(s.getBytes(StandardCharsets.UTF_8));
  }

  // ---------------------------------------------------------------- scenario 5
  static void misc() throws Exception {
    // explicit endpoints list without HEAD endpoints
    Server s = new Server(null, "{\"defaults\":{},\"overrides\":{},\"endpoints\":["
        + "\"GET /v1/{prefix}/namespaces\",\"POST /v1/{prefix}/namespaces\",\"GET /v1/{prefix}/namespaces/{namespace}\","
        + "\"POST /v1/{prefix}/namespaces/{namespace}/tables\",\"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}\","
        + "\"POST /v1/{prefix}/namespaces/{namespace}/tables/{table}\"]}");
    Map<String, String> p = base(s);
    p.put("token", "t");
    p.put("snapshot-loading-mode", "refs");
    RESTCatalog c = open(p);
    Namespace ns = Namespace.of("m");
    attempt("createNamespace", () -> c.createNamespace(ns));
    attempt("namespaceExists (no HEAD endpoint)", () -> System.out.println("  -> " + c.namespaceExists(ns)));
    attempt("createTable", () -> c.createTable(TableIdentifier.of(ns, "t"), SCHEMA));
    attempt("tableExists (no HEAD endpoint)", () -> System.out.println("  -> " + c.tableExists(TableIdentifier.of(ns, "t"))));
    attempt("loadTable snapshot-loading-mode=refs", () -> c.loadTable(TableIdentifier.of(ns, "t")));
    attempt("dropTable (endpoint not advertised)", () -> c.dropTable(TableIdentifier.of(ns, "t")));
    attempt("listTables (endpoint not advertised)", () -> c.listTables(ns));
    c.close();
    s.dump("MISC: explicit endpoints (no HEAD/DELETE/list-tables), snapshot-loading-mode=refs");
    s.stop();

    // table-level config token + storage credentials + ETag
    Server s2 = new Server(null, "{\"defaults\":{},\"overrides\":{}}");
    s2.extraTableConfig.put("token", "table-scoped-token");
    s2.extraTableConfig.put("s3.access-key-id", "AKIAFAKE");
    s2.extraTableConfig.put("s3.secret-access-key", "test-secret");
    s2.storageCredentialsJson = "[{\"prefix\":\"mem://wh/\",\"config\":{\"s3.access-key-id\":\"AKIAVENDED\",\"s3.secret-access-key\":\"test-secret\",\"s3.session-token\":\"st\"}}]";
    s2.etag = "\"etag-v1\"";
    s2.notModifiedOnIfNoneMatch = true;
    Map<String, String> p2 = base(s2);
    p2.put("credential", "client1:test-secret");
    RESTCatalog c2 = open(p2);
    Namespace ns2 = Namespace.of("m");
    c2.createNamespace(ns2);
    c2.createTable(TableIdentifier.of(ns2, "t"), SCHEMA);
    s2.log.clear();
    Table[] t = new Table[1];
    attempt("loadTable (ETag + table token)", () -> t[0] = c2.loadTable(TableIdentifier.of(ns2, "t")));
    attempt("loadTable again (If-None-Match?)", () -> t[0] = c2.loadTable(TableIdentifier.of(ns2, "t")));
    attempt("refresh", () -> t[0].refresh());
    attempt("commit with table token", () -> t[0].updateProperties().set("a", "b").commit());
    attempt("io props", () -> System.out.println("  -> io.properties s3.access-key-id=" + t[0].io().properties().get("s3.access-key-id")));
    c2.close();
    s2.dump("MISC: LoadTableResponse.config token + storage-credentials + ETag/304");
    s2.stop();

    // uri override from config + namespace-separator override
    Server s3 = new Server(null, "{\"defaults\":{},\"overrides\":{}}");
    Server s4 = new Server(null, "{\"defaults\":{},\"overrides\":{}}");
    s3.configJson = "{\"defaults\":{},\"overrides\":{\"uri\":\"" + s4.uri() + "\",\"namespace-separator\":\".\"}}";
    Map<String, String> p3 = base(s3);
    p3.put("token", "t");
    RESTCatalog c3 = open(p3);
    attempt("createNamespace a.b on overridden uri", () -> c3.createNamespace(Namespace.of("a", "b")));
    attempt("listNamespaces parent a", () -> c3.listNamespaces(Namespace.of("a")));
    c3.close();
    s3.dump("MISC: config server (overrides uri + namespace-separator=.)");
    s4.dump("MISC: second server (target of uri override)");
    s3.stop();
    s4.stop();
  }

  static void misc2() throws Exception {
    Server s = new Server(null, "{\"defaults\":{},\"overrides\":{\"token\":\"override-tok\",\"namespace-separator\":\".\"},\"endpoints\":["
        + "\"GET /v1/{prefix}/namespaces\",\"POST /v1/{prefix}/namespaces\",\"HEAD /v1/{prefix}/namespaces/{namespace}\","
        + "\"POST /v1/{prefix}/namespaces/{namespace}/tables\",\"HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}\"]}");
    Map<String, String> p = base(s);
    p.put("token", "client-tok");
    RESTCatalog c = open(p);
    attempt("createNamespace a", () -> c.createNamespace(Namespace.of("a")));
    attempt("createNamespace a.b", () -> c.createNamespace(Namespace.of("a", "b")));
    attempt("listNamespaces(a.b)", () -> c.listNamespaces(Namespace.of("a", "b")));
    attempt("namespaceExists HEAD", () -> System.out.println("  -> " + c.namespaceExists(Namespace.of("a"))));
    attempt("tableExists HEAD", () -> System.out.println("  -> " + c.tableExists(TableIdentifier.of("a", "zz"))));
    attempt("loadTable not advertised", () -> c.loadTable(TableIdentifier.of("a", "zz")));
    c.close();
    s.dump("MISC2: static client token + overrides.token, namespace-separator=., HEAD endpoints advertised");
    s.stop();
  }
}
