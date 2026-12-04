package tech.streamfusion.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.BitSet;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.paimon.format.parquet.ParquetUtil;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.shade.org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.paimon.table.FileStoreTableFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import tech.streamfusion.compat.ListCollectors;
import tech.streamfusion.planner.NativePlanner;

/** Streaming SQL log projection into Paimon or a blackhole throughput control. */
@EnabledIfSystemProperty(named = "sf.paimon.log.benchmark", matches = "true")
class PaimonLogSinkBenchmark {
  private static final int ROWS = Integer.getInteger("sf.paimon.log.rows", 2_000_000);
  private static final int PARALLELISM = Integer.getInteger("sf.paimon.log.parallelism", 4);
  private static final int WRITERS = Integer.getInteger("sf.paimon.log.writers", PARALLELISM);
  private static final int PARTITIONS = Integer.getInteger("sf.paimon.log.partitions", 4);
  private static final int PAYLOAD_BYTES = Integer.getInteger("sf.paimon.log.payloadBytes", 256);
  private static final int PAYLOAD_VARIANTS =
      Integer.getInteger("sf.paimon.log.payloadVariants", 65_536);
  private static final int CHECKPOINT_MS = Integer.getInteger("sf.paimon.log.checkpointMs", 1000);
  private static final int WARMUP = Integer.getInteger("sf.paimon.log.warmup", 1);
  private static final int RUNS = Integer.getInteger("sf.paimon.log.runs", 3);
  private static final Sink SINK =
      Sink.valueOf(System.getProperty("sf.paimon.log.sink", Sink.PAIMON.name()));
  private static final CompressionCodecName COMPRESSION =
      CompressionCodecName.valueOf(
          System.getProperty("sf.paimon.log.compression", "ZSTD").toUpperCase(Locale.ROOT));
  private static final ZoneId ZONE = ZoneId.of("UTC");
  private static final long BASE = Instant.parse("2026-11-29T23:30:00Z").getEpochSecond();
  private static final DateTimeFormatter PARTITION_FORMAT =
      DateTimeFormatter.ofPattern("uuuuMMddHHmm", Locale.ROOT).withZone(ZoneOffset.UTC);
  private static final String[] PAYLOADS = payloads();
  private static final String INSERT =
      "INSERT INTO %s SELECT CASE WHEN hostname IS NULL OR "
          + "CHAR_LENGTH(TRIM(BOTH ' ' FROM hostname)) = 0 OR path IS NULL OR "
          + "CHAR_LENGTH(TRIM(BOTH ' ' FROM path)) = 0 THEN content "
          + "ELSE CONCAT(hostname, ',', path, ',', content) END, "
          + "SUBSTR(timestampvar, 0, 8), SUBSTR(timestampvar, 9, 2), "
          + "LPAD(CAST(CAST(SUBSTR(timestampvar, 11, 2) AS INTEGER) / 15 * 15 AS VARCHAR), "
          + "2, '0') FROM log_source";

  private enum Engine {
    STOCK,
    NATIVE
  }

  private enum Sink {
    PAIMON("p.`default`.logs"),
    BLACKHOLE("logs");

    private final String table;

    Sink(String table) {
      this.table = table;
    }
  }

  @Test
  void writeAndVerifyCommittedLogs() throws Exception {
    assertEquals(
        "false",
        System.getProperty("streamfusion.exchange.zeroCopyLocal"),
        "run with -Pbench to include production Arrow IPC");
    assertTrue(ROWS > 0 && PARTITIONS > 0 && PARALLELISM > 0 && WRITERS > 0 && PAYLOAD_BYTES >= 10);
    assertTrue(PAYLOAD_VARIANTS > 0 && CHECKPOINT_MS > 0 && RUNS > 0 && WARMUP >= 0);
    String selected = System.getProperty("sf.paimon.log.engine");
    List<Engine> engines =
        selected == null ? List.of(Engine.values()) : List.of(Engine.valueOf(selected));
    String option = "streamfusion.native.enabled";
    String former = System.getProperty(option);
    Path scratch = Files.createTempDirectory("paimon-log-sink-");
    try {
      for (int trial = -WARMUP; trial < RUNS; trial++) {
        for (int i = 0; i < engines.size(); i++) {
          int position = Math.floorMod(trial, 2) == 0 ? i : engines.size() - 1 - i;
          var engine = engines.get(position);
          System.setProperty(option, Boolean.toString(engine == Engine.NATIVE));
          Path output = scratch.resolve(trial + "-" + engine);
          try {
            run(output, engine, trial);
          } finally {
            deleteTree(output);
          }
        }
      }
    } finally {
      if (former == null) System.clearProperty(option);
      else System.setProperty(option, former);
      deleteTree(scratch);
    }
  }

  private static void run(Path output, Engine engine, int trial) throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
    env.setParallelism(PARALLELISM);
    env.enableCheckpointing(CHECKPOINT_MS);
    var sql = StreamTableEnvironment.create(env);
    sql.getConfig().setLocalTimeZone(ZONE);
    sql.createTemporaryView(
        "log_rows",
        env.fromSequence(0, ROWS - 1)
            .map(id -> Row.of(hostname(id), path(id), timestamp(id), payload(id)))
            .returns(
                Types.ROW_NAMED(
                    new String[] {"hostname", "path", "log_timestamp", "content"},
                    Types.STRING,
                    Types.STRING,
                    Types.LONG,
                    Types.STRING)));
    sql.executeSql(
        "CREATE TEMPORARY VIEW log_source AS SELECT *, "
            + "FROM_UNIXTIME(log_timestamp, 'yyyyMMddHHmm') AS timestampvar FROM log_rows");
    String createTable =
        "CREATE TABLE " + SINK.table + " (content VARCHAR, ds VARCHAR, hh VARCHAR, mm VARCHAR) ";
    if (SINK == Sink.PAIMON) {
      sql.executeSql("CREATE CATALOG p WITH ('type'='paimon', 'warehouse'='" + output.toUri() + "')");
      sql.executeSql(
          createTable
              + "PARTITIONED BY (ds, hh, mm) WITH ('bucket'='-1', 'file.format'='parquet', "
              + "'sink.parallelism'='"
              + WRITERS
              + "', 'changelog-producer'='none', "
              + "'file.compression'='"
              + COMPRESSION
              + "', "
              + "'partition.expiration-strategy'='update-time', 'partition.expiration-time'='6h', "
              + "'write-only'='true')");
    } else {
      sql.executeSql(createTable + "WITH ('connector'='blackhole')");
    }
    boolean accelerated = engine == Engine.NATIVE;
    var scan = accelerated ? NativePlanner.install(sql) : null;
    sql.createStatementSet()
        .addInsertSql(String.format(Locale.ROOT, INSERT, SINK.table))
        .attachAsDataStream();
    var graph = env.getStreamGraph();
    var operators =
        graph.getStreamNodes().stream()
            .map(node -> node.getOperatorName())
            .collect(ListCollectors.toList());
    assertEquals(
        accelerated && SINK == Sink.PAIMON,
        operators.stream().anyMatch(name -> name.startsWith("NativeSink(")),
        () -> operators + (scan == null ? "" : "\n" + scan.explainSummary()));
    boolean nativeCalc = operators.stream().anyMatch(name -> name.startsWith("NativeCalc("));
    assertEquals(accelerated, nativeCalc, operators.toString());
    boolean roundRobin = operators.contains("native-paimon-round-robin-route");
    if (trial == -WARMUP) {
      System.out.printf("PAIMON_LOG_PLAN engine=%s sink=%s operators=%s%n", engine, SINK, operators);
      if (scan != null) System.out.println(scan.explainSummary());
    }
    System.out.printf("PAIMON_LOG_START engine=%s trial=%d%n", engine, trial);
    long start = System.nanoTime();
    var job = env.executeAsync(graph);
    try {
      job.getJobExecutionResult().get(5, TimeUnit.MINUTES);
    } catch (TimeoutException timeout) {
      try {
        job.cancel().get(30, TimeUnit.SECONDS);
      } catch (Exception cancellation) {
        timeout.addSuppressed(cancellation);
      }
      throw timeout;
    }
    double seconds = (System.nanoTime() - start) / 1e9;
    System.out.printf(
        Locale.ROOT,
        "PAIMON_LOG_COMMITTED engine=%s trial=%d seconds=%.6f%n",
        engine,
        trial,
        seconds);

    if (SINK == Sink.BLACKHOLE) {
      report(engine, trial, seconds, 0, 0, 0, nativeCalc, roundRobin);
      return;
    }

    output = output.resolve("default.db").resolve("logs");
    var io = LocalFileIO.create();
    var table = FileStoreTableFactory.create(io, new org.apache.paimon.fs.Path(output.toUri()));
    var read = table.newReadBuilder();
    var splits = read.newScan().plan().splits();
    var seen = new BitSet(ROWS);
    String[] partitions = new String[PARTITIONS];
    for (int i = 0; i < PARTITIONS; i++) {
      partitions[i] = PARTITION_FORMAT.format(Instant.ofEpochSecond(BASE + i * 900L));
    }
    for (var split : splits) {
      try (var rows = new RecordReaderIterator<>(read.newRead().createReader(split))) {
        while (rows.hasNext()) {
          var row = rows.next();
          String content = row.getString(0).toString();
          int idStart = content.lastIndexOf(',') + 1;
          int idEnd = content.indexOf(':', idStart);
          int id = Integer.parseInt(content.substring(idStart, idEnd));
          assertTrue(id >= 0 && id < ROWS && !seen.get(id), "unexpected or duplicate id " + id);
          seen.set(id);
          String host = hostname(id);
          String path = path(id);
          assertEquals(
              host == null || host.isBlank() || path == null || path.isBlank()
                  ? payload(id)
                  : host + "," + path + "," + payload(id),
              content);
          String partition = partitions[id % PARTITIONS];
          assertEquals(partition.substring(0, 8), row.getString(1).toString());
          assertEquals(partition.substring(8, 10), row.getString(2).toString());
          assertEquals(partition.substring(10, 12), row.getString(3).toString());
        }
      }
    }
    assertEquals(ROWS, seen.cardinality(), () -> "first missing input ID " + seen.nextClearBit(0));
    long files = 0;
    long fileBytes = 0;
    try (var paths = Files.walk(output)) {
      for (Path file :
          paths.filter(p -> p.toString().endsWith(".parquet")).collect(ListCollectors.toList())) {
        long bytes = Files.size(file);
        try (var reader =
            ParquetUtil.getParquetReader(
                io, new org.apache.paimon.fs.Path(file.toUri()), bytes, new Options())) {
          String writer = reader.getFooter().getFileMetaData().getCreatedBy();
          assertEquals(accelerated, writer.contains("parquet-rs"), writer);
          for (var block : reader.getFooter().getBlocks()) {
            for (var column : block.getColumns()) {
              assertEquals(COMPRESSION, column.getCodec());
            }
          }
        }
        files++;
        fileBytes += bytes;
      }
    }
    assertTrue(files > 0);
    report(
        engine,
        trial,
        seconds,
        table.snapshotManager().latestSnapshotId(),
        files,
        fileBytes,
        nativeCalc,
        roundRobin);
  }

  private static void report(
      Engine engine,
      int trial,
      double seconds,
      long snapshots,
      long files,
      long fileBytes,
      boolean nativeCalc,
      boolean roundRobin) {
    System.out.printf(
        Locale.ROOT,
        "PAIMON_LOG_RESULT engine=%s trial=%d rows=%d parallelism=%d writers=%d partitions=%d"
            + " payload_bytes=%d payload_variants=%d checkpoint_ms=%d seconds=%.6f"
            + " rows_per_second=%.0f snapshots=%d files=%d bytes=%d native_calc=%s"
            + " round_robin=%s sink=%s compression=%s%n",
        engine,
        trial,
        ROWS,
        PARALLELISM,
        SINK == Sink.PAIMON ? WRITERS : PARALLELISM,
        PARTITIONS,
        PAYLOAD_BYTES,
        PAYLOAD_VARIANTS,
        CHECKPOINT_MS,
        seconds,
        ROWS / seconds,
        snapshots,
        files,
        fileBytes,
        nativeCalc,
        roundRobin,
        SINK,
        SINK == Sink.PAIMON ? COMPRESSION : "-");
  }

  private static String hostname(long id) {
    return id % 13 == 0 ? null : id % 11 == 0 ? "  " : "host-" + (id % 16);
  }

  private static String path(long id) {
    return id % 17 == 0 ? null : id % 19 == 0 ? "" : "/var/log/应用/" + (id % 8);
  }

  private static long timestamp(long id) {
    return BASE + id % PARTITIONS * 900 + (id / PARTITIONS % 900);
  }

  private static String payload(long id) {
    String prefix = id + ":";
    return prefix
        + PAYLOADS[(int) (id % PAYLOADS.length)].substring(0, PAYLOAD_BYTES - prefix.length());
  }

  private static String[] payloads() {
    var random = new Random(42);
    var payloads = new String[PAYLOAD_VARIANTS];
    byte[] bytes = new byte[PAYLOAD_BYTES];
    for (int i = 0; i < payloads.length; i++) {
      random.nextBytes(bytes);
      payloads[i] = Base64.getEncoder().encodeToString(bytes);
    }
    return payloads;
  }

  private static void deleteTree(Path root) throws Exception {
    if (Files.notExists(root)) return;
    try (var paths = Files.walk(root)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).collect(ListCollectors.toList())) {
        Files.delete(path);
      }
    }
  }
}
