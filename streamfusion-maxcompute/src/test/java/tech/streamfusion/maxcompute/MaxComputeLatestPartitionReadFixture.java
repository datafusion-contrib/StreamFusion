package tech.streamfusion.maxcompute;

import com.sun.net.httpserver.HttpExchange;
import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.google.gson.JsonObject;
import flink.connector.odps.com.google.gson.JsonParser;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/** Serves partition-scoped CDC while the real enumerator reads the emulator's catalog. */
final class MaxComputeLatestPartitionReadFixture implements AutoCloseable {
  final ConcurrentLinkedQueue<JsonObject> windows = new ConcurrentLinkedQueue<>();
  final ConcurrentLinkedQueue<URI> dataRequests = new ConcurrentLinkedQueue<>();
  final AtomicInteger probes = new AtomicInteger();
  private final AtomicInteger latestVersion = new AtomicInteger(11);
  private final MaxComputeWireFixture wire;
  private final byte[] first;
  private final byte[] retired;
  private final byte[] second;
  private final byte[] third;

  MaxComputeLatestPartitionReadFixture(String emulator, String table) throws IOException {
    first = MaxComputeContinuousReadFixture.encode(new long[] {10}, new byte[] {2});
    retired = MaxComputeContinuousReadFixture.encode(new long[] {99}, new byte[] {2});
    second = MaxComputeContinuousReadFixture.encode(
        new long[] {100, 100, 200, 200}, new byte[] {2, 16, 8, 4});
    third = MaxComputeContinuousReadFixture.encode(new long[] {300}, new byte[] {2});
    wire = MaxComputeWireFixture.reads(emulator, table, this::storage,
        MaxComputeWireFixture.latestVersionQuery(table, latestVersion::get));
  }

  String endpoint() {
    return wire.endpoint();
  }

  void advanceToSecondVersion() {
    latestVersion.set(12);
  }

  void advanceToThirdVersion() {
    latestVersion.set(13);
  }

  @Override
  public void close() {
    wire.close();
  }

  private void storage(HttpExchange exchange) throws IOException {
    try {
      var uri = exchange.getRequestURI();
      var params = uri.getQuery() == null ? List.<String>of() : List.of(uri.getQuery().split("&"));
      if (exchange.getRequestMethod().equals("POST") && uri.getPath().endsWith("/sessions")
          && params.contains("session_type=incremental_read")) {
        var request = JsonParser.parseString(
            new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8))
            .getAsJsonObject();
        var partitions = request.getAsJsonArray("RequiredPartitions");
        var options = request.getAsJsonObject("IncrementalReadOptions");
        int version;
        int splits;
        String id;
        if (partitions.size() == 0) {
          probes.incrementAndGet();
          version = options.get("StartVersion").getAsInt();
          splits = 0;
          id = "probe-" + version;
        } else {
          windows.add(request);
          version = options.get("EndVersion").getAsInt();
          splits = 1;
          id = new PartitionSpec(partitions.get(0).getAsString()).get("ds") + "-" + version;
        }
        String response = "{\"SessionId\":\"" + id + "\",\"SessionStatus\":\"Normal\","
            + "\"SessionType\":\"incremental_read\",\"SplitsCount\":" + splits
            + ",\"SplitMode\":\"Bucket\",\"SplitBucketId\":" + (splits == 0 ? "[]" : "[0]")
            + ",\"LatestVersion\":" + version + ",\"IncrementalReadOptions\":" + options + "}";
        MaxComputeWireFixture.respond(
            exchange, "application/json", response.getBytes(StandardCharsets.UTF_8));
        return;
      }
      if (exchange.getRequestMethod().equals("GET") && uri.getPath().endsWith("/data")
          && params.contains("split_index=0")) {
        dataRequests.add(uri);
        if (params.contains("session_id=a-11")) {
          MaxComputeWireFixture.respond(exchange, "application/vnd.apache.arrow.stream", first);
          return;
        }
        if (params.contains("session_id=a-12")) {
          MaxComputeWireFixture.respond(exchange, "application/vnd.apache.arrow.stream", retired);
          return;
        }
        if (params.contains("session_id=b-12")) {
          MaxComputeWireFixture.respond(exchange, "application/vnd.apache.arrow.stream", second);
          return;
        }
        if (params.contains("session_id=b-13")) {
          MaxComputeWireFixture.respond(exchange, "application/vnd.apache.arrow.stream", third);
          return;
        }
      }
      exchange.sendResponseHeaders(404, -1);
    } finally {
      exchange.close();
    }
  }
}
