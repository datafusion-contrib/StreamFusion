package tech.streamfusion.odps;

import com.sun.net.httpserver.HttpExchange;
import flink.connector.odps.com.google.gson.JsonObject;
import flink.connector.odps.org.apache.arrow.compression.CommonsCompressionFactory;
import flink.connector.odps.org.apache.arrow.memory.RootAllocator;
import flink.connector.odps.org.apache.arrow.vector.BigIntVector;
import flink.connector.odps.org.apache.arrow.vector.TinyIntVector;
import flink.connector.odps.org.apache.arrow.vector.VarCharVector;
import flink.connector.odps.org.apache.arrow.vector.ipc.ArrowStreamReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/** Captures table-wide realtime Arrow writes while the pinned emulator handles metadata and streams. */
final class OdpsRealtimeWriteFixture implements AutoCloseable {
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

  private final OdpsWireFixture wire;
  private final String target;
  private final Map<String, Long> offsets = new HashMap<>();
  final ConcurrentLinkedQueue<Mutation> mutations = new ConcurrentLinkedQueue<>();

  OdpsRealtimeWriteFixture(String emulator, String table) throws IOException {
    target = "projects.test_project.schemas.default.tables." + table;
    wire = new OdpsWireFixture(emulator, this::write, UnaryOperator.identity());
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
    String path = uri.getPath();
    if ((!path.equals("/api/storage/v2") && !path.equals("/api/storage/v3"))
        || !exchange.getRequestMethod().equals("POST") || uri.getQuery() == null) {
      return false;
    }
    var query = new HashMap<String, String>();
    for (var param : uri.getQuery().split("&")) {
      var parts = param.split("=", 2);
      if (parts.length == 2) query.put(parts[0], parts[1]);
    }
    if (!"TableWrite".equals(query.get("Action")) || !target.equals(query.get("Target"))) {
      return false;
    }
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
      OdpsWireFixture.respond(exchange, "application/json", response.getBytes(StandardCharsets.UTF_8));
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

  private static List<Mutation> readMutations(HttpExchange exchange, int writer) throws IOException {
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
      if (!fields.equals(List.of("id", "v", "ds", "__operation"))) {
        throw new IOException("Unexpected table-wide Arrow schema: " + fields);
      }
      var ids = (BigIntVector) root.getVector("id");
      var values = (VarCharVector) root.getVector("v");
      var partitions = (VarCharVector) root.getVector("ds");
      var operations = (TinyIntVector) root.getVector("__operation");
      while (reader.loadNextBatch()) {
        for (int row = 0; row < root.getRowCount(); row++) {
          String value = values.isNull(row) ? null : values.getObject(row).toString();
          mutations.add(new Mutation(partitions.getObject(row).toString(), ids.get(row),
              (char) operations.get(row), value, writer));
        }
      }
    }
    return mutations;
  }
}
