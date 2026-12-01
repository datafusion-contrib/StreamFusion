package tech.streamfusion.odps;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import flink.connector.odps.com.google.gson.JsonObject;
import flink.connector.odps.com.google.gson.JsonParser;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

/** Supplies two SDK bucket splits and delegates catalog requests to the release emulator. */
final class OdpsBucketReadFixture implements AutoCloseable {
  private static final Set<String> TRANSPORT_HEADERS =
      Set.of("connection", "content-length", "expect", "host", "transfer-encoding", "upgrade");
  private static final String SESSION =
      "{\"SessionId\":\"bucket-snapshot\",\"SessionStatus\":\"Normal\","
          + "\"SessionType\":\"batch_read\",\"SplitsCount\":2,\"SplitMode\":\"Bucket\","
          + "\"SplitBucketId\":[3,2],\"RecordCount\":4}";
  private static final HttpClient HTTP = HttpClient.newHttpClient();
  final ConcurrentLinkedQueue<JsonObject> sessions = new ConcurrentLinkedQueue<>();
  final ConcurrentLinkedQueue<URI> dataRequests = new ConcurrentLinkedQueue<>();
  private final HttpServer server;
  private final URI emulator;
  private final byte[][] batches;
  private final byte[][] singleRowBatches;

  OdpsBucketReadFixture(String emulator, String table, String field) throws IOException {
    this.emulator = URI.create(emulator);
    this.batches = new byte[][] {arrow(field, 2, 10, 20), arrow(field, 2, 30, 40)};
    this.singleRowBatches = new byte[][] {arrow(field, 1, 10, 20), arrow(field, 1, 30, 40)};
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/api/storage/v1/projects/test_project/schemas/default/tables/" + table,
        this::storage);
    server.createContext("/", this::catalog);
    server.start();
  }

  String endpoint() {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @Override
  public void close() {
    server.stop(0);
  }

  private void storage(HttpExchange exchange) throws IOException {
    try {
      var uri = exchange.getRequestURI();
      if (exchange.getRequestMethod().equals("POST") && uri.getPath().endsWith("/sessions")) {
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        sessions.add(JsonParser.parseString(body).getAsJsonObject());
        respond(exchange, "application/json", SESSION.getBytes(StandardCharsets.UTF_8));
        return;
      }
      if (exchange.getRequestMethod().equals("GET") && uri.getPath().endsWith("/data")) {
        dataRequests.add(uri);
        var params = List.of(uri.getQuery().split("&"));
        var response = params.contains("max_batch_rows=1") ? singleRowBatches : batches;
        for (int index = 0; index < response.length; index++) {
          if (params.contains("split_index=" + index)) {
            respond(exchange, "application/vnd.apache.arrow.stream", response[index]);
            return;
          }
        }
      }
      exchange.sendResponseHeaders(404, -1);
    } finally {
      exchange.close();
    }
  }

  private void catalog(HttpExchange exchange) throws IOException {
    try {
      var request =
          HttpRequest.newBuilder(emulator.resolve(exchange.getRequestURI()))
              .timeout(Duration.ofSeconds(10))
              .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.noBody());
      exchange.getRequestHeaders().forEach(
          (name, values) -> {
            if (!TRANSPORT_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
              values.forEach(value -> request.header(name, value));
            }
          });
      var response = HTTP.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
      response.headers().map().forEach(
          (name, values) -> {
            if (!TRANSPORT_HEADERS.contains(name)) exchange.getResponseHeaders().put(name, values);
          });
      byte[] bytes = response.body();
      exchange.sendResponseHeaders(response.statusCode(), bytes.length == 0 ? -1 : bytes.length);
      exchange.getResponseBody().write(bytes);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException(interrupted);
    } finally {
      exchange.close();
    }
  }

  private static void respond(HttpExchange exchange, String contentType, byte[] bytes)
      throws IOException {
    exchange.getResponseHeaders().set("Content-Type", contentType);
    exchange.sendResponseHeaders(200, bytes.length);
    exchange.getResponseBody().write(bytes);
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
