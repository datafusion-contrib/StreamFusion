package tech.streamfusion.maxcompute;

import com.sun.net.httpserver.HttpExchange;
import flink.connector.odps.com.google.gson.JsonObject;
import flink.connector.odps.com.google.gson.JsonParser;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.UnaryOperator;

/** Supplies two SDK bucket splits and delegates catalog requests to the release emulator. */
final class MaxComputeBucketReadFixture implements AutoCloseable {
  private static final String SESSION =
      "{\"SessionId\":\"bucket-snapshot\",\"SessionStatus\":\"Normal\","
          + "\"SessionType\":\"batch_read\",\"SplitsCount\":2,\"SplitMode\":\"Bucket\","
          + "\"SplitBucketId\":[3,2],\"RecordCount\":4}";
  final ConcurrentLinkedQueue<JsonObject> sessions = new ConcurrentLinkedQueue<>();
  final ConcurrentLinkedQueue<URI> dataRequests = new ConcurrentLinkedQueue<>();
  private final MaxComputeWireFixture wire;
  private final byte[][] batches;
  private final byte[][] singleRowBatches;

  MaxComputeBucketReadFixture(String emulator, String table, String field) throws IOException {
    this.batches = new byte[][] {arrow(field, 2, 10, 20), arrow(field, 2, 30, 40)};
    this.singleRowBatches = new byte[][] {arrow(field, 1, 10, 20), arrow(field, 1, 30, 40)};
    wire = MaxComputeWireFixture.reads(emulator, table, this::storage, UnaryOperator.identity());
  }

  String endpoint() {
    return wire.endpoint();
  }

  @Override
  public void close() {
    wire.close();
  }

  private void storage(HttpExchange exchange) throws IOException {
    try {
      var uri = exchange.getRequestURI();
      if (exchange.getRequestMethod().equals("POST") && uri.getPath().endsWith("/sessions")) {
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        sessions.add(JsonParser.parseString(body).getAsJsonObject());
        MaxComputeWireFixture.respond(
            exchange, "application/json", SESSION.getBytes(StandardCharsets.UTF_8));
        return;
      }
      if (exchange.getRequestMethod().equals("GET") && uri.getPath().endsWith("/data")) {
        dataRequests.add(uri);
        var params = List.of(uri.getQuery().split("&"));
        var response = params.contains("max_batch_rows=1") ? singleRowBatches : batches;
        for (int index = 0; index < response.length; index++) {
          if (params.contains("split_index=" + index)) {
            MaxComputeWireFixture.respond(
                exchange, "application/vnd.apache.arrow.stream", response[index]);
            return;
          }
        }
      }
      exchange.sendResponseHeaders(404, -1);
    } finally {
      exchange.close();
    }
  }

  private static byte[] arrow(String field, int batchRows, long... input) throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var allocator = new flink.connector.odps.org.apache.arrow.memory.RootAllocator();
        var root = new flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot(List.of(
            new flink.connector.odps.org.apache.arrow.vector.BigIntVector(field, allocator)));
        var writer = new flink.connector.odps.org.apache.arrow.vector.ipc.ArrowStreamWriter(
            root, null, bytes)) {
      var values = (flink.connector.odps.org.apache.arrow.vector.BigIntVector) root.getVector(0);
      writer.start();
      for (int offset = 0; offset < input.length; offset += batchRows) {
        values.allocateNew(batchRows);
        for (int index = 0; index < batchRows; index++) values.set(index, input[offset + index]);
        root.setRowCount(batchRows);
        writer.writeBatch();
      }
      writer.end();
    }
    return bytes.toByteArray();
  }
}
