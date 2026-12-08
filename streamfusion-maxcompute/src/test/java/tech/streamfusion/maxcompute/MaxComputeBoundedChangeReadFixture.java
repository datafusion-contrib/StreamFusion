package tech.streamfusion.maxcompute;

import com.sun.net.httpserver.HttpExchange;
import flink.connector.odps.com.google.gson.JsonObject;
import flink.connector.odps.com.google.gson.JsonParser;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.UnaryOperator;

/** Provides a fixed change window as Arrow while forwarding catalog calls to the emulator. */
final class MaxComputeBoundedChangeReadFixture implements AutoCloseable {
  final ConcurrentLinkedQueue<JsonObject> sessions = new ConcurrentLinkedQueue<>();
  final ConcurrentLinkedQueue<URI> dataRequests = new ConcurrentLinkedQueue<>();
  private final MaxComputeWireFixture wire;
  private final byte[] changes;

  MaxComputeBoundedChangeReadFixture(String emulator, String table, String mode) throws IOException {
    this(emulator, table, mode.equals("cdc")
        ? MaxComputeContinuousReadFixture.encode(new long[] {10, 10, 20, 20}, new byte[] {2, 16, 8, 4})
        : MaxComputeContinuousReadFixture.encode(new long[] {10, 20}, new byte[] {2, 2}));
  }

  MaxComputeBoundedChangeReadFixture(String emulator, String table, byte[] changes) throws IOException {
    this.changes = changes;
    wire = MaxComputeWireFixture.reads(emulator, table, this::read, UnaryOperator.identity());
  }

  String endpoint() {
    return wire.endpoint();
  }

  @Override
  public void close() {
    wire.close();
  }

  private void read(HttpExchange exchange) throws IOException {
    try {
      var uri = exchange.getRequestURI();
      var params = uri.getQuery() == null ? List.<String>of() : List.of(uri.getQuery().split("&"));
      if (exchange.getRequestMethod().equals("POST") && uri.getPath().endsWith("/sessions")
          && params.contains("session_type=incremental_read")) {
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        var request = JsonParser.parseString(body).getAsJsonObject();
        sessions.add(request);
        var options = request.getAsJsonObject("IncrementalReadOptions");
        String response = "{\"SessionId\":\"bounded-changes\",\"SessionStatus\":\"Normal\","
            + "\"SessionType\":\"incremental_read\",\"SplitsCount\":1,\"SplitMode\":\"Bucket\","
            + "\"SplitBucketId\":[3],\"LatestVersion\":11,\"IncrementalReadOptions\":"
            + options + "}";
        MaxComputeWireFixture.respond(
            exchange, "application/json", response.getBytes(StandardCharsets.UTF_8));
        return;
      }
      if (exchange.getRequestMethod().equals("GET") && uri.getPath().endsWith("/data")
          && params.containsAll(List.of("session_id=bounded-changes", "split_index=0"))) {
        dataRequests.add(uri);
        MaxComputeWireFixture.respond(exchange, "application/vnd.apache.arrow.stream", changes);
        return;
      }
      exchange.sendResponseHeaders(404, -1);
    } finally {
      exchange.close();
    }
  }
}
