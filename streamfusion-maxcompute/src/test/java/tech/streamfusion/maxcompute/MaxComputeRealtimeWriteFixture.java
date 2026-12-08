package tech.streamfusion.maxcompute;

import com.sun.net.httpserver.HttpExchange;
import flink.connector.odps.com.google.gson.JsonObject;
import flink.connector.odps.com.google.gson.JsonParser;
import flink.connector.odps.org.apache.arrow.compression.CommonsCompressionFactory;
import flink.connector.odps.org.apache.arrow.memory.RootAllocator;
import flink.connector.odps.org.apache.arrow.vector.BigIntVector;
import flink.connector.odps.org.apache.arrow.vector.TinyIntVector;
import flink.connector.odps.org.apache.arrow.vector.VarCharVector;
import flink.connector.odps.org.apache.arrow.vector.ipc.ArrowStreamReader;
import flink.connector.odps.org.apache.arrow.vector.types.pojo.ArrowType;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/** Captures table-wide realtime Arrow writes while the pinned emulator handles metadata and streams. */
final class MaxComputeRealtimeWriteFixture implements AutoCloseable {
  static final class Mutation {
    final String partition;
    final long id;
    final char operation;
    final String value;
    final int writer;

    Mutation(String partition, long id, char operation, String value, int writer) {
      this.partition = partition;
      this.id = id;
      this.operation = operation;
      this.value = value;
      this.writer = writer;
    }

    String key() {
      return partition + "/" + id;
    }
  }

  private final MaxComputeWireFixture wire;
  private final String target;
  private final boolean primaryKey;
  private final ArrowType partitionType;
  private final Map<String, Long> offsets = new HashMap<>();
  final ConcurrentLinkedQueue<Mutation> mutations = new ConcurrentLinkedQueue<>();

  MaxComputeRealtimeWriteFixture(String emulator, String table) throws IOException {
    this(emulator, table, "STRING", true);
  }

  MaxComputeRealtimeWriteFixture(String emulator, String table, String type, boolean primaryKey)
      throws IOException {
    target = "projects.test_project.schemas.default.tables." + table;
    this.primaryKey = primaryKey;
    int width;
    int code;
    switch (type) {
      case "TINYINT":
        width = 8;
        code = 6;
        break;
      case "SMALLINT":
        width = 16;
        code = 7;
        break;
      case "INT":
        width = 32;
        code = 8;
        break;
      case "BIGINT":
        width = 64;
        code = 0;
        break;
      case "STRING":
        partitionType = ArrowType.Utf8.INSTANCE;
        wire = new MaxComputeWireFixture(emulator, this::write, UnaryOperator.identity());
        return;
      default: throw new IllegalArgumentException("Unexpected fixture partition type " + type);
    }
    partitionType = new ArrowType.Int(width, true);
    var catalog = MaxComputeWireFixture.typedPartitionCatalog(table, "ds", type);
    wire = new MaxComputeWireFixture(emulator, this::write, UnaryOperator.identity(),
        (uri, body) -> matches(uri, "TableCreateWriteStream")
            ? typedWriteSchema(body, code)
            : catalog.apply(uri, body));
  }

  String endpoint() {
    return wire.endpoint();
  }

  @Override
  public void close() {
    wire.close();
  }

  private boolean write(HttpExchange exchange) throws IOException {
    var uri = exchange.getRequestURI();
    if (!exchange.getRequestMethod().equals("POST") || !matches(uri, "TableWrite")) {
      return false;
    }
    var query = query(uri);
    try {
      if (!"StreamingRealtime".equals(query.get("WriteMode"))
          || !"default".equals(query.get("SessionId"))) {
        throw new IOException("Unexpected Storage session: " + uri);
      }
      String stream = query.get("StreamId");
      int writer = Integer.parseInt(stream.split("-", 3)[1], 36);
      var records = readMutations(exchange, writer);
      if (records.size() != Long.parseLong(query.get("Count"))) {
        throw new IOException("Arrow request count differs from its payload: " + uri);
      }
      mutations.addAll(records);
      long offset = offsets.merge(stream, (long) records.size(), Long::sum);
      String response = "{\"ExactlyOnceRowOffset\":" + offset + ",\"StagingId\":\"" + offset + "\"}";
      MaxComputeWireFixture.respond(exchange, "application/json", response.getBytes(StandardCharsets.UTF_8));
    } catch (RuntimeException | IOException failure) {
      var error = new JsonObject();
      error.addProperty("Code", "InvalidData");
      error.addProperty("Message", failure.toString());
      byte[] body = error.toString().getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set("Content-Type", "application/json");
      exchange.sendResponseHeaders(400, body.length);
      exchange.getResponseBody().write(body);
    }
    return true;
  }

  private boolean matches(URI uri, String action) {
    String path = uri.getPath();
    if ((!path.equals("/api/storage/v2") && !path.equals("/api/storage/v3"))
        || uri.getQuery() == null) return false;
    var values = query(uri);
    return action.equals(values.get("Action")) && target.equals(values.get("Target"));
  }

  private static Map<String, String> query(URI uri) {
    var query = new HashMap<String, String>();
    for (var param : uri.getQuery().split("&")) {
      var parts = param.split("=", 2);
      if (parts.length == 2) query.put(parts[0], parts[1]);
    }
    return query;
  }

  private static byte[] typedWriteSchema(byte[] body, int code) {
    var response = JsonParser.parseString(new String(body, StandardCharsets.UTF_8)).getAsJsonObject();
    for (var element : response.getAsJsonObject("TableSchema").getAsJsonArray("DataColumns")) {
      var column = element.getAsJsonObject().getAsJsonObject("columnType");
      if (column.get("MemberName").getAsString().equals("ds")) {
        column.addProperty("Type", code);
        return response.toString().getBytes(StandardCharsets.UTF_8);
      }
    }
    throw new IllegalStateException("Missing Storage partition column");
  }

  private List<Mutation> readMutations(HttpExchange exchange, int writer) throws IOException {
    String encoding = exchange.getRequestHeaders().getFirst("Content-Encoding");
    if (encoding != null && !encoding.equals("identity")) {
      throw new IOException("Unexpected Storage payload compression: " + encoding);
    }
    var mutations = new ArrayList<Mutation>();
    try (var allocator = new RootAllocator();
        var reader = new ArrowStreamReader(
            exchange.getRequestBody(), allocator, CommonsCompressionFactory.INSTANCE)) {
      var root = reader.getVectorSchemaRoot();
      var fields = root.getSchema().getFields().stream().map(field -> field.getName())
          .collect(Collectors.toList());
      var expectedFields = primaryKey ? List.of("id", "v", "ds", "__operation")
          : List.of("id", "v", "ds");
      if (!fields.equals(expectedFields)) {
        throw new IOException("Unexpected table-wide Arrow schema: " + fields);
      }
      var ids = (BigIntVector) root.getVector("id");
      var values = (VarCharVector) root.getVector("v");
      var partitions = root.getVector("ds");
      if (!partitions.getField().getType().equals(partitionType)) {
        throw new IOException("Unexpected Storage partition type: " + partitions.getField());
      }
      var operations = (TinyIntVector) root.getVector("__operation");
      while (reader.loadNextBatch()) {
        for (int row = 0; row < root.getRowCount(); row++) {
          String value = values.isNull(row) ? null : values.getObject(row).toString();
          mutations.add(new Mutation(partitions.getObject(row).toString(), ids.get(row),
              operations == null ? '\0' : (char) operations.get(row), value, writer));
        }
      }
    }
    return mutations;
  }
}
