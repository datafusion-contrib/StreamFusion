package tech.streamfusion.maxcompute;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import flink.connector.odps.com.google.gson.JsonParser;
import java.io.IOException;
import java.io.StringReader;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.IntSupplier;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;

/** Proxies requests to the pinned emulator and lets a fixture intercept Storage API operations. */
final class MaxComputeWireFixture implements AutoCloseable {
  private static final Set<String> TRANSPORT_HEADERS =
      Set.of("connection", "content-length", "expect", "host", "transfer-encoding", "upgrade");
  private static final HttpClient HTTP = HttpClient.newHttpClient();

  private final HttpServer server;
  private final URI emulator;
  private final UnaryOperator<byte[]> catalogBody;
  private final BiFunction<URI, byte[], byte[]> responseBody;

  static MaxComputeWireFixture reads(
      String emulator, String table, HttpHandler storage, UnaryOperator<byte[]> catalogBody)
      throws IOException {
    String path = "/api/storage/v1/projects/test_project/schemas/default/tables/" + table;
    return new MaxComputeWireFixture(emulator, exchange -> {
      if (!exchange.getRequestURI().getPath().startsWith(path + "/")) return false;
      storage.handle(exchange);
      return true;
    }, catalogBody);
  }

  @FunctionalInterface
  interface Interceptor {
    boolean handle(HttpExchange exchange) throws IOException;
  }

  MaxComputeWireFixture(String emulator, Interceptor storage, UnaryOperator<byte[]> catalogBody)
      throws IOException {
    this(emulator, storage, catalogBody, (uri, body) -> body);
  }

  MaxComputeWireFixture(
      String emulator, Interceptor storage, UnaryOperator<byte[]> catalogBody,
      BiFunction<URI, byte[], byte[]> responseBody) throws IOException {
    this.emulator = URI.create(emulator);
    this.catalogBody = catalogBody;
    this.responseBody = responseBody;
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", exchange -> {
      try {
        if (!storage.handle(exchange)) forward(exchange);
      } finally {
        exchange.close();
      }
    });
    server.start();
  }

  String endpoint() {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  @Override
  public void close() {
    server.stop(0);
  }

  private void forward(HttpExchange exchange) throws IOException {
    try {
      byte[] body = catalogBody.apply(exchange.getRequestBody().readAllBytes());
      var request =
          HttpRequest.newBuilder(emulator.resolve(exchange.getRequestURI()))
              .timeout(Duration.ofSeconds(10))
              .method(
                  exchange.getRequestMethod(),
                  body.length == 0 ? HttpRequest.BodyPublishers.noBody()
                      : HttpRequest.BodyPublishers.ofByteArray(body));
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
      byte[] bytes = response.statusCode() == 200
          ? responseBody.apply(exchange.getRequestURI(), response.body())
          : response.body();
      exchange.sendResponseHeaders(response.statusCode(), bytes.length == 0 ? -1 : bytes.length);
      exchange.getResponseBody().write(bytes);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException(interrupted);
    }
  }

  static void respond(HttpExchange exchange, String contentType, byte[] bytes) throws IOException {
    exchange.getResponseHeaders().set("Content-Type", contentType);
    exchange.sendResponseHeaders(200, bytes.length);
    exchange.getResponseBody().write(bytes);
  }

  static UnaryOperator<byte[]> latestVersionQuery(String table, IntSupplier version) {
    var query = Pattern.compile(
        "(?i)\\bselect\\s+get_latest_version\\s*\\(\\s*(?:'|&apos;)"
            + Pattern.quote("test_project.default." + table) + "(?:'|&apos;)\\s*\\)\\s*;?");
    return body -> {
      var match = query.matcher(new String(body, StandardCharsets.UTF_8));
      if (!match.find()) return body;
      return match.replaceFirst("SELECT " + version.getAsInt() + " AS version;")
          .getBytes(StandardCharsets.UTF_8);
    };
  }

  // Emulator 1.2.0 stores only STRING partitions. Supply typed catalog metadata while
  // leaving all write sessions, uploads and commits on the actual emulator.
  static MaxComputeWireFixture typedPartition(String emulator, String table, String column, String type)
      throws IOException {
    return new MaxComputeWireFixture(emulator, exchange -> false, UnaryOperator.identity(),
        typedPartitionCatalog(table, column, type));
  }

  static BiFunction<URI, byte[], byte[]> typedPartitionCatalog(
      String table, String column, String type) {
    return (uri, body) -> uri.getPath().endsWith("/tables/" + table)
        ? replacePartitionType(body, column, type)
        : body;
  }

  private static byte[] replacePartitionType(byte[] body, String column, String type) {
    String xml = new String(body, StandardCharsets.UTF_8);
    int schemaStart = xml.indexOf("<Schema>");
    int schemaEnd = xml.indexOf("</Schema>");
    if (!xml.startsWith("<Table>") || schemaStart < 0 || schemaEnd < 0) return body;
    try {
      var factory = XMLInputFactory.newFactory();
      factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
      var reader = factory.createXMLStreamReader(new StringReader(xml));
      try {
        while (reader.hasNext()) {
          if (reader.next() != XMLStreamConstants.START_ELEMENT
              || !reader.getLocalName().equals("Schema")) continue;
          var schema = JsonParser.parseString(reader.getElementText()).getAsJsonObject();
          for (var element : schema.getAsJsonArray("partitionKeys")) {
            var partition = element.getAsJsonObject();
            if (partition.get("name").getAsString().equals(column)) {
              partition.addProperty("type", type);
              String escaped = schema.toString().replace("&", "&amp;")
                  .replace("<", "&lt;").replace(">", "&gt;");
              return (xml.substring(0, schemaStart + "<Schema>".length())
                      + escaped + xml.substring(schemaEnd))
                  .getBytes(StandardCharsets.UTF_8);
            }
          }
        }
      } finally {
        reader.close();
      }
    } catch (XMLStreamException invalid) {
      throw new IllegalStateException("Invalid emulator table metadata", invalid);
    }
    throw new IllegalStateException("Missing emulator partition column " + column);
  }
}
