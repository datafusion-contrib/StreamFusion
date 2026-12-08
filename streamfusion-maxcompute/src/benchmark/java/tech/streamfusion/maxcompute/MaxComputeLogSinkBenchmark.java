package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import flink.connector.odps.com.aliyun.odps.Odps;
import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.aliyun.odps.account.AliyunAccount;
import flink.connector.odps.com.aliyun.odps.data.Record;
import flink.connector.odps.com.aliyun.odps.task.SQLTask;
import flink.connector.odps.com.aliyun.odps.tunnel.TableTunnel;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.BitSet;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import jdk.jfr.Configuration;
import jdk.jfr.Recording;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import tech.streamfusion.planner.NativePlanner;

/** Streaming SLS-style log projection and a partitioned, coordinated MaxCompute append. */
@EnabledIfSystemProperty(named = "sf.maxcompute.log.benchmark", matches = "true")
class MaxComputeLogSinkBenchmark {
  private static final int ROWS = Integer.getInteger("sf.maxcompute.log.rows", 48_000);
  private static final int PARALLELISM = Integer.getInteger("sf.maxcompute.log.parallelism", 1);
  private static final int PARTITIONS = Integer.getInteger("sf.maxcompute.log.partitions", 12);
  private static final int PAYLOAD_BYTES = 256;
  private static final int CHECKPOINT_MS = Integer.getInteger("sf.maxcompute.log.checkpointMs", 0);
  private static final int WARMUPS = Integer.getInteger("sf.maxcompute.log.warmups", 1);
  private static final int RUNS = Integer.getInteger("sf.maxcompute.log.runs", 3);
  private static final long BASE = Instant.parse("2026-11-29T23:30:00Z").getEpochSecond();
  private static final DateTimeFormatter PARTITION_FORMAT =
      DateTimeFormatter.ofPattern("uuuuMMddHHmm", Locale.ROOT).withZone(ZoneOffset.UTC);
  private static final String[] PAYLOADS = payloads();
  private static final String PROJECT = "test_project";
  private static final String INSERT =
      "INSERT INTO dst SELECT CASE WHEN hostname IS NULL OR "
          + "CHAR_LENGTH(TRIM(BOTH ' ' FROM hostname)) = 0 OR path IS NULL OR "
          + "CHAR_LENGTH(TRIM(BOTH ' ' FROM path)) = 0 THEN content "
          + "ELSE CONCAT(hostname, ',', path, ',', content) END, "
          + "SUBSTR(timestampvar, 0, 8), SUBSTR(timestampvar, 9, 2), "
          + "LPAD(CAST(CAST(SUBSTR(timestampvar, 11, 2) AS INTEGER) / 15 * 15 AS VARCHAR), "
          + "2, '0') FROM log_source";

  private enum Mode {
    STOCK_BLACKHOLE(false, false),
    NATIVE_BLACKHOLE(true, false),
    STOCK_TUNNEL(false, true),
    NATIVE_TUNNEL(true, true),
    STOCK_RECORD(false, true);

    final boolean nativePlan;
    final boolean tunnel;

    Mode(boolean nativePlan, boolean tunnel) {
      this.nativePlan = nativePlan;
      this.tunnel = tunnel;
    }
  }

  @Test
  void comparePartitionedAppendThroughput() throws Exception {
    assertEquals("release", Path.of(System.getProperty("java.library.path")).getFileName().toString());
    assertTrue(ROWS >= PARTITIONS && PARTITIONS > 0 && PARALLELISM > 0 && CHECKPOINT_MS >= 0);
    assertTrue(WARMUPS >= 0 && RUNS > 0);
    String endpoint = System.getProperty("emulator.endpoint");
    var odps = new Odps(new AliyunAccount("test-ak", "test-sk"));
    odps.setEndpoint(endpoint);
    odps.setTunnelEndpoint(endpoint);
    odps.setDefaultProject(PROJECT);
    odps.setCurrentSchema("default");
    var tunnel = new TableTunnel(odps);
    tunnel.setEndpoint(endpoint);
    String selected = System.getProperty("sf.maxcompute.log.mode");
    var modes = selected == null
        ? List.of(Mode.STOCK_BLACKHOLE, Mode.NATIVE_BLACKHOLE, Mode.STOCK_TUNNEL, Mode.NATIVE_TUNNEL)
        : List.of(Mode.valueOf(selected));
    for (int trial = -WARMUPS; trial < RUNS; trial++) {
      for (int i = 0; i < modes.size(); i++) {
        var mode = modes.get(Math.floorMod(trial + i, modes.size()));
        trial(endpoint, odps, tunnel, mode, trial, null);
      }
    }
    String profiles = System.getProperty("sf.maxcompute.log.profiles");
    if (profiles != null) {
      for (var mode : modes) {
        if (mode.tunnel) {
          trial(endpoint, odps, tunnel, mode, RUNS, Path.of(profiles, mode.name() + ".jfr"));
        }
      }
    }
  }

  private static void trial(
      String endpoint, Odps odps, TableTunnel tunnel, Mode mode, int trial, Path profile)
      throws Exception {
    String target = "log_" + UUID.randomUUID().toString().replace("-", "");
    if (mode.tunnel) {
      sql(odps, "CREATE TABLE " + target + "(content STRING) "
          + "PARTITIONED BY(ds STRING,hh STRING,mm STRING)");
    }
    try {
      double seconds = execute(endpoint, target, mode, trial, profile);
      if (mode.tunnel) verifyOutput(tunnel, target);
      if (profile == null) {
        System.out.printf(
            Locale.ROOT,
            "MAXCOMPUTE_LOG_RESULT mode=%s trial=%d rows=%d partitions=%d parallelism=%d"
                + " payload_bytes=%d checkpoint_ms=%d seconds=%.6f rows_per_second=%.0f%n",
            mode, trial, ROWS, PARTITIONS, PARALLELISM, PAYLOAD_BYTES, CHECKPOINT_MS,
            seconds, ROWS / seconds);
      }
    } finally {
      if (mode.tunnel) sql(odps, "DROP TABLE IF EXISTS " + target);
    }
  }

  private static double execute(String endpoint, String target, Mode mode, int trial, Path profile)
      throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
    env.setParallelism(PARALLELISM);
    if (CHECKPOINT_MS > 0) env.enableCheckpointing(CHECKPOINT_MS);
    var table = StreamTableEnvironment.create(env);
    table.getConfig().setLocalTimeZone(ZoneOffset.UTC);
    table.createTemporaryView(
        "log_rows",
        env.fromSequence(0, ROWS - 1)
            .map(id -> Row.of(hostname(id), path(id), timestamp(id), payload(id)))
            .returns(Types.ROW_NAMED(
                new String[] {"hostname", "path", "log_timestamp", "content"},
                Types.STRING, Types.STRING, Types.LONG, Types.STRING)));
    table.executeSql(
        "CREATE TEMPORARY VIEW log_source AS SELECT *, "
            + "FROM_UNIXTIME(log_timestamp, 'yyyyMMddHHmm') AS timestampvar FROM log_rows");
    String ddl = "CREATE TABLE dst(content STRING, ds STRING, hh STRING, mm STRING) ";
    if (mode.tunnel) {
      table.executeSql(
          ddl + "PARTITIONED BY(ds,hh,mm) WITH ('connector'='maxcompute',"
              + "'table.name'='" + PROJECT + "." + target + "','odps.project.name'='" + PROJECT
              + "','odps.end.point'='" + endpoint + "','odps.tunnel.end.point'='" + endpoint
              + "','odps.access.id'='test-ak','odps.access.key'='test-sk',"
              + "'sink.coordinator.enable'='true','insert.arrow-writer.enable'='"
              + (mode != Mode.STOCK_RECORD) + "',"
              + "'sink.parallelism'='" + PARALLELISM + "')");
    } else {
      table.executeSql(ddl + "WITH ('connector'='blackhole')");
    }
    var planner = mode.nativePlan ? NativePlanner.install(table) : null;
    table.createStatementSet().addInsertSql(INSERT).attachAsDataStream();
    var graph = env.getStreamGraph();
    var operators = graph.getStreamNodes().stream()
        .map(node -> node.getOperatorName()).collect(Collectors.toList());
    assertEquals(
        mode.nativePlan,
        operators.stream().anyMatch(name -> name.contains("NativeCalc")),
        () -> operators + (planner == null ? "" : "\n" + planner.explainSummary()));
    assertEquals(
        mode.nativePlan && mode.tunnel,
        operators.stream().anyMatch(name -> name.contains("NativeMaxComputeSink")),
        () -> operators + (planner == null ? "" : "\n" + planner.explainSummary()));
    if (trial == -WARMUPS) {
      System.out.printf("MAXCOMPUTE_LOG_PLAN mode=%s operators=%s%n", mode, operators);
    }
    try (var recording =
        profile == null ? null : new Recording(Configuration.getConfiguration("profile"))) {
      if (recording != null) {
        recording.enable("jdk.ExecutionSample").withPeriod(Duration.ofMillis(5));
        recording.enable("jdk.ObjectAllocationSample");
        recording.enable("jdk.SocketRead").withThreshold(Duration.ofMillis(1));
        recording.enable("jdk.SocketWrite").withThreshold(Duration.ofMillis(1));
        recording.start();
      }
      long start = System.nanoTime();
      var job = env.executeAsync(graph);
      try {
        job.getJobExecutionResult().get(3, TimeUnit.MINUTES);
      } catch (TimeoutException timeout) {
        try {
          job.cancel().get(30, TimeUnit.SECONDS);
        } catch (Exception cancellation) {
          timeout.addSuppressed(cancellation);
        }
        throw timeout;
      }
      double seconds = (System.nanoTime() - start) / 1e9;
      if (recording != null) {
        recording.stop();
        recording.dump(profile);
      }
      return seconds;
    }
  }

  private static void verifyOutput(TableTunnel tunnel, String table) throws Exception {
    var seen = new BitSet(ROWS);
    for (int partition = 0; partition < PARTITIONS; partition++) {
      String key = PARTITION_FORMAT.format(Instant.ofEpochSecond(BASE + partition * 900L));
      var spec = new PartitionSpec(
          "ds='" + key.substring(0, 8) + "',hh='" + key.substring(8, 10)
              + "',mm='" + key.substring(10, 12) + "'");
      var read = tunnel.createDownloadSession(PROJECT, "default", table, spec, false);
      long count = (ROWS - 1L - partition) / PARTITIONS + 1;
      assertEquals(count, read.getRecordCount(), key);
      try (var reader = read.openRecordReader(0, count)) {
        Record row;
        while ((row = reader.read()) != null) {
          String content = row.getString(0);
          int idStart = content.lastIndexOf(',') + 1;
          int id = Integer.parseInt(content.substring(idStart, content.indexOf(':', idStart)));
          assertTrue(id >= 0 && id < ROWS && !seen.get(id), "Unexpected or duplicate ID " + id);
          seen.set(id);
          assertEquals(partition, id % PARTITIONS);
          String hostname = hostname(id);
          String path = path(id);
          assertEquals(
              hostname == null || hostname.isBlank() || path == null || path.isBlank()
                  ? payload(id) : hostname + "," + path + "," + payload(id),
              content);
        }
      }
    }
    assertEquals(ROWS, seen.cardinality(), () -> "First missing ID " + seen.nextClearBit(0));
  }

  private static String hostname(long id) {
    return id % 13 == 0 ? null : id % 11 == 0 ? "  " : "host-" + (id % 16);
  }

  private static String path(long id) {
    return id % 17 == 0 ? null : id % 19 == 0 ? "" : "/var/log/应用/" + (id % 8);
  }

  private static long timestamp(long id) {
    return BASE + id % PARTITIONS * 900 + id / PARTITIONS % 900;
  }

  private static String payload(long id) {
    String prefix = id + ":";
    return prefix
        + PAYLOADS[(int) (id % PAYLOADS.length)].substring(0, PAYLOAD_BYTES - prefix.length());
  }

  private static String[] payloads() {
    var random = new Random(42);
    var payloads = new String[65_536];
    byte[] bytes = new byte[PAYLOAD_BYTES];
    for (int i = 0; i < payloads.length; i++) {
      random.nextBytes(bytes);
      payloads[i] = Base64.getEncoder().encodeToString(bytes);
    }
    return payloads;
  }

  private static void sql(Odps odps, String statement) throws Exception {
    SQLTask.run(odps, statement).waitForSuccess();
  }
}
