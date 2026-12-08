package tech.streamfusion.maxcompute;

import com.sun.net.httpserver.HttpExchange;
import flink.connector.odps.com.google.gson.JsonObject;
import flink.connector.odps.com.google.gson.JsonParser;
import flink.connector.odps.org.apache.arrow.memory.RootAllocator;
import flink.connector.odps.org.apache.arrow.vector.BigIntVector;
import flink.connector.odps.org.apache.arrow.vector.FieldVector;
import flink.connector.odps.org.apache.arrow.vector.TinyIntVector;
import flink.connector.odps.org.apache.arrow.vector.VarCharVector;
import flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot;
import flink.connector.odps.org.apache.arrow.vector.ipc.ArrowStreamWriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/** Simulates two committed versions while the released connector runs discovery and split IO. */
final class MaxComputeContinuousReadFixture implements AutoCloseable {
  static final class Session {
    final String type;
    final JsonObject request;

    Session(String type, JsonObject request) {
      this.type = type;
      this.request = request;
    }
  }

  private final MaxComputeWireFixture wire;
  private final AtomicInteger latestVersion = new AtomicInteger(11);
  private final boolean startWithSnapshot;
  private final boolean advanceOnRead;
  private final byte[] first;
  private final byte[] second;
  final ConcurrentLinkedQueue<Session> sessions = new ConcurrentLinkedQueue<>();
  final ConcurrentLinkedQueue<URI> dataRequests = new ConcurrentLinkedQueue<>();
  final AtomicInteger versionQueries = new AtomicInteger();

  MaxComputeContinuousReadFixture(String emulator, String table, boolean startWithSnapshot)
      throws IOException {
    this(emulator, table, startWithSnapshot, true);
  }

  static MaxComputeContinuousReadFixture manualDiscovery(String emulator, String table)
      throws IOException {
    return new MaxComputeContinuousReadFixture(emulator, table, false, false);
  }

  static MaxComputeContinuousReadFixture manualAppendDiscovery(String emulator, String table)
      throws IOException {
    return new MaxComputeContinuousReadFixture(emulator, table, false, false,
        encode(new long[] {10}, new byte[] {2}), encode(new long[] {20}, new byte[] {2}));
  }

  private MaxComputeContinuousReadFixture(
      String emulator, String table, boolean startWithSnapshot, boolean advanceOnRead)
      throws IOException {
    this(emulator, table, startWithSnapshot, advanceOnRead,
        startWithSnapshot ? encode(new long[] {10}, new byte[0])
            : encode(new long[] {10, 10, 20}, new byte[] {2, 16, 8}),
        startWithSnapshot ? encode(new long[] {10, 20, 20}, new byte[] {16, 8, 4})
            : encode(new long[] {20}, new byte[] {4}));
  }

  private MaxComputeContinuousReadFixture(
      String emulator, String table, boolean startWithSnapshot, boolean advanceOnRead,
      byte[] first, byte[] second) throws IOException {
    this.startWithSnapshot = startWithSnapshot;
    this.advanceOnRead = advanceOnRead;
    this.first = first;
    this.second = second;
    wire = MaxComputeWireFixture.reads(emulator, table, this::storage,
        MaxComputeWireFixture.latestVersionQuery(table, () -> {
          versionQueries.incrementAndGet();
          return latestVersion.get();
        }));
  }

  String endpoint() {
    return wire.endpoint();
  }

  void publishNextVersion() {
    latestVersion.set(12);
  }

  @Override
  public void close() {
    wire.close();
  }

  private void storage(HttpExchange exchange) throws IOException {
    try {
      var uri = exchange.getRequestURI();
      var params = uri.getQuery() == null ? List.<String>of() : List.of(uri.getQuery().split("&"));
      if (exchange.getRequestMethod().equals("POST") && uri.getPath().endsWith("/sessions")) {
        var request = JsonParser.parseString(
            new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8))
            .getAsJsonObject();
        boolean snapshot = params.contains("session_type=batch_read");
        String type = snapshot ? "batch_read" : "incremental_read";
        var incremental = request.getAsJsonObject("IncrementalReadOptions");
        // A timestamp startup resolves to the first fixture window. Later requests must use versions.
        int start = snapshot ? -1 : incremental.has("StartTimeStamp") ? 10
            : incremental.get("StartVersion").getAsInt();
        int version = snapshot ? 11 : start + 1;
        if ((version == 11 && snapshot == startWithSnapshot) || (version == 12 && !snapshot)) {
          sessions.add(new Session(type, request));
          String json = "{\"SessionId\":\"window-" + version + "\",\"SessionStatus\":\"Normal\","
              + "\"SessionType\":\"" + type + "\",\"SplitsCount\":1,\"SplitMode\":\"Bucket\","
              + "\"SplitBucketId\":[3],\"LatestVersion\":" + version
              + (snapshot ? "" : ",\"IncrementalReadOptions\":{\"StartVersion\":" + start
                  + ",\"EndVersion\":" + version + ",\"Mode\":" + incremental.get("Mode") + "}") + "}";
          MaxComputeWireFixture.respond(
              exchange, "application/json", json.getBytes(StandardCharsets.UTF_8));
          return;
        }
      }
      if (exchange.getRequestMethod().equals("GET") && uri.getPath().endsWith("/data")
          && params.contains("split_index=0")) {
        dataRequests.add(uri);
        if (params.contains("session_id=window-11")) {
          if (advanceOnRead) publishNextVersion();
          MaxComputeWireFixture.respond(exchange, "application/vnd.apache.arrow.stream", first);
          return;
        }
        if (params.contains("session_id=window-12")) {
          MaxComputeWireFixture.respond(exchange, "application/vnd.apache.arrow.stream", second);
          return;
        }
      }
      exchange.sendResponseHeaders(404, -1);
    } finally {
      exchange.close();
    }
  }

  static byte[] encode(long[] quantities, byte[] kinds) throws IOException {
    return encode(quantities, kinds, null);
  }

  static byte[] encode(long[] quantities, byte[] kinds, String[] partitions) throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var allocator = new RootAllocator()) {
      var ids = new BigIntVector("id", allocator);
      var values = new BigIntVector("quantity", allocator);
      var operations = kinds.length == 0 ? null : new TinyIntVector("__meta_op_type", allocator);
      var partition = partitions == null ? null : new VarCharVector("ds", allocator);
      var vectors = new ArrayList<FieldVector>(List.of(ids, values));
      if (partition != null) vectors.add(partition);
      if (operations != null) vectors.add(operations);
      try (var root = new VectorSchemaRoot(vectors);
          var writer = new ArrowStreamWriter(root, null, bytes)) {
        for (var vector : root.getFieldVectors()) vector.setInitialCapacity(quantities.length);
        root.allocateNew();
        for (int row = 0; row < quantities.length; row++) {
          ids.set(row, 17L);
          values.set(row, quantities[row]);
          if (partition != null) {
            partition.setSafe(row, partitions[row].getBytes(StandardCharsets.UTF_8));
          }
          if (operations != null) operations.set(row, kinds[row]);
        }
        root.setRowCount(quantities.length);
        writer.start();
        writer.writeBatch();
        writer.end();
      }
    }
    return bytes.toByteArray();
  }
}
