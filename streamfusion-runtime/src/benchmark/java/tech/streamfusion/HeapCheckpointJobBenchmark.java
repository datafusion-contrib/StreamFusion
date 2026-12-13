package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.runtime.typeutils.ExternalTypeInfo;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import tech.streamfusion.configuration.NativeRuntimeOptions;
import tech.streamfusion.operator.TaskOffHeapMemory;
import tech.streamfusion.planner.NativePlanner;

@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class HeapCheckpointJobBenchmark {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final HttpClient REST = HttpClient.newHttpClient();

  @TempDir Path storage;

  private enum Mode {
    FLINK,
    NATIVE_SYNC,
    NATIVE_ASYNC,
    FLINK_WITHOUT_CHECKPOINTS,
    NATIVE_WITHOUT_CHECKPOINTS
  }

  @Test
  void changingGroupsWhileCheckpointing() throws Exception {
    int warmups = Integer.getInteger("heap.warmups", 2);
    int trials = Integer.getInteger("heap.trials", 5);
    int rows = Integer.getInteger("heap.rows", 350_000);
    for (int keys : new int[] {1024, 16384}) {
      try (var metrics = new RecoveryExecutionMetrics()) {
        for (int trial = -warmups; trial < trials; trial++) {
          for (int offset = 0; offset < Mode.values().length; offset++) {
            Mode mode = Mode.values()[Math.floorMod(trial + offset, Mode.values().length)];
            measure(metrics, mode, keys, rows, trial);
          }
        }
      }
    }
  }

  private void measure(RecoveryExecutionMetrics metrics, Mode mode, int keys, int rows, int trial)
      throws Exception {
    boolean nativeRun = mode != Mode.FLINK && mode != Mode.FLINK_WITHOUT_CHECKPOINTS;
    boolean checkpoint = mode != Mode.FLINK_WITHOUT_CHECKPOINTS
        && mode != Mode.NATIVE_WITHOUT_CHECKPOINTS;
    var config = new Configuration();
    config.set(JobManagerOptions.JOB_STORE_MAX_CAPACITY, 4);
    config.setString("execution.checkpointing.dir", storage.toUri().toString());
    config.set(NativeRuntimeOptions.ASYNC_MEMORY_SNAPSHOTS, mode == Mode.NATIVE_ASYNC);
    var env = metrics.environment(config, 1, 1L << 30);
    if (checkpoint) env.enableCheckpointing(200);
    var table = StreamTableEnvironment.create(env);
    table.getConfig().set(NativeRuntimeOptions.ASYNC_MEMORY_SNAPSHOTS.key(),
        Boolean.toString(mode == Mode.NATIVE_ASYNC));
    table.getConfig().set("table.optimizer.agg-phase-strategy", "ONE_PHASE");
    var type = ROW(FIELD("k", BIGINT()), FIELD("amount", DECIMAL(18, 3)),
        FIELD("user_id", STRING()), FIELD("sent", BIGINT()));
    var source = env.fromSequence(0, rows - 1L).map(index -> {
      if (index % 256 == 0) LockSupport.parkNanos(1_000_000);
      long key = index % keys;
      return Row.of(key, BigDecimal.valueOf(index % 99991, 3),
          "user-" + index / keys + "-" + key + "-012345678901234567890123456789",
          System.nanoTime());
    }).returns(ExternalTypeInfo.<Row>of(type));
    table.createTemporaryView("src", table.fromDataStream(source,
        Schema.newBuilder().fromRowDataType(type).build()));
    if (nativeRun) NativePlanner.install(table);
    String sql = "SELECT k,COUNT(*),SUM(amount),COUNT(DISTINCT user_id),MAX(sent) FROM src GROUP BY k";

    long rssBefore = rss();
    AtomicLong peakRss = new AtomicLong(rssBefore);
    AtomicLong peakReservation = new AtomicLong();
    var sampler = Executors.newSingleThreadScheduledExecutor();
    sampler.scheduleWithFixedDelay(() -> {
      peakReservation.accumulateAndGet(TaskOffHeapMemory.reservedBytes(), Math::max);
      peakRss.accumulateAndGet(rss(), Math::max);
    }, 0, 100, TimeUnit.MILLISECONDS);
    var lag = new ArrayList<Long>();
    var counts = new long[keys];
    var distinctCounts = new long[keys];
    var sums = new BigDecimal[keys];
    double seconds;
    String jobId;
    try {
      long start = System.nanoTime();
      var result = table.executeSql(sql);
      jobId = result.getJobClient().orElseThrow().getJobID().toString();
      try (var output = result.collect()) {
        while (output.hasNext()) {
          Row row = output.next();
          if (row.getKind() != RowKind.INSERT && row.getKind() != RowKind.UPDATE_AFTER) continue;
          int key = ((Long) row.getField(0)).intValue();
          counts[key] = (Long) row.getField(1);
          sums[key] = (BigDecimal) row.getField(2);
          distinctCounts[key] = (Long) row.getField(3);
          if (key % 16 == 0) lag.add(System.nanoTime() - (Long) row.getField(4));
        }
      }
      seconds = (System.nanoTime() - start) / 1e9;
    } finally {
      sampler.shutdownNow();
      sampler.awaitTermination(10, TimeUnit.SECONDS);
    }
    long[] expected = new long[keys];
    for (long i = 0; i < rows; i++) expected[(int) (i % keys)] += i % 99991;
    for (int key = 0; key < keys; key++) {
      long count = 1 + (rows - 1L - key) / keys;
      org.junit.jupiter.api.Assertions.assertEquals(count, counts[key]);
      org.junit.jupiter.api.Assertions.assertEquals(count, distinctCounts[key]);
      org.junit.jupiter.api.Assertions.assertEquals(expected[key], sums[key].unscaledValue().longValueExact());
    }
    if (nativeRun) {
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators().stream()
          .filter(record -> jobId.equals(record.get("jobId")))
          .collect(tech.streamfusion.compat.ListCollectors.toList()), "NativeColumnarGroupAggregate");
    }

    List<Long> pauses = checkpoint ? checkpointPauses(metrics.restAddress(), jobId, nativeRun) : List.of();
    if (checkpoint && pauses.isEmpty()) throw new IllegalStateException("No completed checkpoints for " + jobId);
    Collections.sort(lag);
    System.out.printf(Locale.ROOT,
        "[heap-checkpoint] mode=%s keys=%d rows=%d trial=%d seconds=%.4f rowsPerSecond=%.0f "
            + "collectP95Millis=%.3f rssBeforeBytes=%d peakRssBytes=%d peakReservationBytes=%d syncMillis=%s%n",
        mode, keys, rows, trial, seconds, rows / seconds,
        lag.get((lag.size() - 1) * 95 / 100) / 1.0e6,
        rssBefore, peakRss.get(), peakReservation.get(), pauses);
  }

  private static List<Long> checkpointPauses(URI base, String jobId, boolean nativeRun)
      throws Exception {
    String job = "/jobs/" + jobId;
    String vertexId = null;
    var vertices = get(base, job).path("vertices");
    for (JsonNode vertex : vertices) {
      String name = vertex.path("name").asText();
      boolean matches = name.contains(nativeRun ? "NativeColumnarGroupAggExecNode" : "GroupAggregate");
      if (matches) {
        if (vertexId != null) throw new IllegalStateException("Multiple aggregate vertices: " + vertices);
        vertexId = vertex.path("id").asText();
      }
    }
    if (vertexId == null) {
      throw new IllegalStateException("Aggregate vertex missing for " + jobId + ", vertices=" + vertices);
    }
    var result = new ArrayList<Long>();
    for (JsonNode entry : get(base, job + "/checkpoints").path("history")) {
      if (!entry.path("status").asText().equals("COMPLETED")) continue;
      String checkpoint = job + "/checkpoints/details/" + entry.path("id").asText();
      for (JsonNode subtask : get(base, checkpoint + "/subtasks/" + vertexId).path("subtasks")) {
        JsonNode value = subtask.path("checkpoint").path("sync");
        if (value.isIntegralNumber()) result.add(value.asLong());
      }
    }
    return result;
  }

  private static JsonNode get(URI base, String path) throws Exception {
    var response = REST.send(HttpRequest.newBuilder(base.resolve(path)).GET().build(),
        HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() != 200) {
      throw new IllegalStateException("Flink REST " + path + " returned " + response.body());
    }
    return JSON.readTree(response.body());
  }

  private static long rss() {
    try {
      var process = new ProcessBuilder("ps", "-o", "rss=", "-p",
          Long.toString(ProcessHandle.current().pid())).start();
      String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
      return process.waitFor() == 0 ? Long.parseLong(output) * 1024L : 0;
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      return 0;
    } catch (java.io.IOException | NumberFormatException unavailable) {
      return 0;
    }
  }
}
