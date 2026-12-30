package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfEnvironmentVariable;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tech.streamfusion.compat.FlinkTestContexts;
import tech.streamfusion.planner.NativePlanner;

/** The shared Nexmark queries and event corpus, with a four-partition Hudi sink. */
@EnabledIfEnvironmentVariable(named = "SF_HUDI_BENCH", matches = "true")
class NexmarkHudiBenchmark {
  private static final int PARALLELISM = 4;
  private static final boolean KAFKA_SOURCE =
      "kafka".equals(System.getenv().getOrDefault("SF_HUDI_SOURCE", "hudi"));
  private RecoveryExecutionMetrics metrics;
  private String brokers;
  private int taskManagers;
  private static final long ROWS =
      Long.parseLong(System.getenv().getOrDefault("SF_ROWS", "2000000"));
  private static final int WARMUPS =
      Integer.parseInt(System.getenv().getOrDefault("SF_WARMUP", "1"));
  private static final int RUNS = Integer.parseInt(System.getenv().getOrDefault("SF_RUNS", "3"));
  private static final ObjectMapper JSON = new ObjectMapper();
  @TempDir Path temporary;
  private int sequence;
  private long inputBids;
  private String status = "running";
  private final List<Map<String, Object>> observations = new ArrayList<>();
  private final List<Map<String, Object>> stateChecks = new ArrayList<>();
  private final List<Map<String, Object>> failureDiagnostics = new ArrayList<>();

  @AfterEach
  void releasesNativeResources() throws Exception {
    try {
      assertTrue(
          tech.streamfusion.Native.liveNativeHandles().isBlank(),
          tech.streamfusion.Native.liveNativeHandles());
      assertTrue(
          tech.streamfusion.parquet.NativeParquet.liveNativeHandles().isBlank(),
          tech.streamfusion.parquet.NativeParquet.liveNativeHandles());
      assertEquals(0, tech.streamfusion.operator.TaskOffHeapMemory.reservedBytes());
    } catch (AssertionError failure) {
      status = "failed";
      throw failure;
    } finally {
      report();
    }
  }

  @Test
  @DisabledIfEnvironmentVariable(named = "SF_HUDI_PROFILE", matches = "true")
  void fourPartitionSourceAndSinkMatrix() throws Exception {
    assertTrue(
        System.getProperty("java.library.path").contains("release"),
        "Use release native libraries and -Pbench");
    report();
    try (var kafka =
            KAFKA_SOURCE
                ? new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
                : null;
        var retained = KAFKA_SOURCE ? RecoveryExecutionMetrics.countersOnly() : null) {
      if (kafka == null) {
        seed();
      } else {
        metrics = retained;
        kafka.start();
        brokers = kafka.getBootstrapServers();
        NexmarkKafkaBenchmark.produce(brokers, "nexmark", "json", ROWS, PARALLELISM);
        verifyKafkaFixture();
        var resources = new Configuration();
        resources.setString("restart-strategy.type", "none");
        resources.set(TaskManagerOptions.MANAGED_MEMORY_SIZE, MemorySize.ofMebiBytes(256));
        metrics.setAsContext(resources, PARALLELISM, 1024L * 1024 * 1024, PARALLELISM, 1);
        long registrationDeadline =
            System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(30);
        do {
          taskManagers = metrics.registeredTaskManagers();
          if (taskManagers == PARALLELISM) break;
          Thread.sleep(50);
        } while (System.nanoTime() < registrationDeadline);
        assertEquals(PARALLELISM, taskManagers);
        report();
      }
      for (String backend :
          System.getenv().getOrDefault("SF_HUDI_BACKENDS", "memory,rocksdb").split(",")) {
        assertTrue(List.of("memory", "rocksdb").contains(backend));
        for (String setting :
            System.getenv().getOrDefault("SF_HUDI_MINIBATCHES", "false,true").split(",")) {
          boolean miniBatch = Boolean.parseBoolean(setting);
          for (var query : NexmarkMatrixBenchmark.selectQueries()) {
            for (int trial = -WARMUPS; trial < RUNS; trial++) {
              List<String> engines =
                  new ArrayList<>(
                      KAFKA_SOURCE
                          ? List.of("stock", "native")
                          : List.of("stock", "previous", "native"));
              if (!query.label.equals("q7"))
                java.util.Collections.rotate(engines, Math.floorMod(trial, engines.size()));
              var results = new LinkedHashMap<String, Result>();
              try {
                boolean baselineRejected = false;
                for (String engine : engines) {
                  try {
                    System.out.printf(
                        "[hudi-nexmark] start %s %s miniBatch=%s trial=%d engine=%s%n",
                        query.label, backend, miniBatch, trial, engine);
                    results.put(
                        engine,
                        run(
                            query,
                            engine,
                            backend,
                            miniBatch,
                            query.label.equals("q4")
                                && backend.equals("rocksdb")
                                && trial == -WARMUPS,
                            trial < 0 ? null : query.label + "-" + engine + "-" + trial));
                  } catch (org.apache.flink.table.planner.codegen.CodeGenException failure) {
                    if (!engine.equals("stock")
                        || !query.label.equals("q7")
                        || !failure
                            .getMessage()
                            .equals(
                                "Incomparable types: TIMESTAMP_LTZ(3) and TIMESTAMP(3) NOT NULL"))
                      throw failure;
                    observations.add(
                        Map.of(
                            "query",
                            query.label,
                            "backend",
                            backend,
                            "mini_batch",
                            miniBatch,
                            "status",
                            "stock-planner-rejected",
                            "reason",
                            failure.getMessage()));
                    report();
                    System.out.println(
                        "[hudi-nexmark] q7 stock planner rejected unchanged SQL: "
                            + failure.getMessage());
                    baselineRejected = true;
                    break;
                  }
                }
                if (baselineRejected) break;
                for (String engine : engines) {
                  if (!engine.equals("stock") && !query.label.equals("q12"))
                    results
                        .get("stock")
                        .rows
                        .assertSame(results.get(engine).rows, query.label + "/" + engine);
                }
                if (trial >= 0) {
                  for (var entry : results.entrySet()) {
                    var result = entry.getValue();
                    var observation = new LinkedHashMap<String, Object>();
                    observation.put("query", query.label);
                    observation.put("engine", entry.getKey());
                    observation.put("backend", backend);
                    observation.put("mini_batch", miniBatch);
                    observation.put("trial", trial);
                    observation.put("milliseconds", result.milliseconds);
                    observation.put(
                        "input_records_per_second", ROWS * 1000.0 / result.milliseconds);
                    observation.put("native_kafka_batches", result.nativeKafkaBatches);
                    observation.put("native_hudi_writer", result.nativeSink);
                    observation.put("wall_milliseconds", result.wallMilliseconds);
                    observation.put("started_at_utc", result.startedAt);
                    observation.put("output_rows", result.outputRows);
                    observation.put("sink_partitions", result.partitions);
                    observation.put(
                        "validation",
                        query.label.equals("q12")
                            ? "processing-time bounded counts"
                            : "full-value multiset");
                    observations.add(observation);
                  }
                  report();
                  System.out.println(
                      "[hudi-nexmark] "
                          + query.label
                          + " "
                          + backend
                          + " miniBatch="
                          + miniBatch
                          + " "
                          + results.entrySet().stream()
                              .map(e -> e.getKey() + "=" + e.getValue().milliseconds)
                              .collect(Collectors.joining(" ")));
                }
              } catch (Exception | AssertionError failure) {
                for (var entry : results.entrySet()) {
                  var result = entry.getValue();
                  var details = new LinkedHashMap<String, Object>();
                  failureDiagnostics.add(details);
                  try {
                    details.put("query", query.label);
                    details.put("engine", entry.getKey());
                    details.put("backend", backend);
                    details.put("mini_batch", miniBatch);
                    details.put("trial", trial);
                    details.put("readback_rows", result.outputRows);
                    details.put("parquet", parquetRows(result.target));
                    var conf = new Configuration();
                    conf.setString("path", result.target.toUri().toString());
                    var timeline =
                        org.apache.hudi.util.StreamerUtil.createMetaClient(conf)
                            .reloadActiveTimeline();
                    details.put(
                        "timeline",
                        timeline
                            .getInstantsAsStream()
                            .map(Object::toString)
                            .collect(Collectors.toList()));
                    var commits = new LinkedHashMap<String, Long>();
                    details.put("committed_rows_by_instant", commits);
                    for (var instant :
                        timeline
                            .getCommitsTimeline()
                            .filterCompletedInstants()
                            .getInstantsAsStream()
                            .collect(Collectors.toList())) {
                      commits.put(
                          instant.requestedTime(),
                          timeline.readCommitMetadata(instant).fetchTotalRecordsWritten());
                    }
                    System.out.println(
                        "[hudi-nexmark] failure diagnostics " + JSON.writeValueAsString(details));
                  } catch (Exception diagnosticFailure) {
                    details.put("diagnostic_error", diagnosticFailure.toString());
                    failure.addSuppressed(diagnosticFailure);
                  }
                }
                throw failure;
              } finally {
                for (var result : results.values()) result.close();
              }
            }
          }
        }
      }
      status = "passed";
    } catch (Exception | AssertionError failure) {
      status = "failed";
      throw failure;
    } finally {
      if (KAFKA_SOURCE) FlinkTestContexts.clearForRemoteSubmission();
      report();
    }
  }

  @Test
  @EnabledIfEnvironmentVariable(named = "SF_HUDI_PROFILE", matches = "true")
  void profileNativePipeline() throws Exception {
    assertFalse(KAFKA_SOURCE, "The native pipeline profile uses Hudi input");
    assertTrue(
        System.getProperty("java.library.path").contains("release"), "Use release libraries");
    var queries = NexmarkMatrixBenchmark.selectQueries();
    assertEquals(1, queries.length, "Select one query with SF_MATRIX_QUERIES");
    var query = queries[0];
    assertFalse(
        List.of("q7", "q12").contains(query.label),
        "Select a deterministic stock-compatible query");
    String backend = System.getenv().getOrDefault("SF_HUDI_BACKENDS", "memory");
    String setting = System.getenv().getOrDefault("SF_HUDI_MINIBATCHES", "false");
    assertTrue(List.of("memory", "rocksdb").contains(backend));
    assertTrue(List.of("false", "true").contains(setting));
    boolean miniBatch = Boolean.parseBoolean(setting);
    try {
      seed();
      try (var expected = run(query, "stock", backend, miniBatch, false)) {
        for (int iteration = 0; iteration < WARMUPS + RUNS; iteration++) {
          System.out.printf("[hudi-profile] start %s iteration=%d%n", query.label, iteration);
          try (var actual = run(query, "native", backend, miniBatch, false)) {
            expected.rows.assertSame(actual.rows, "profile/" + query.label);
          }
        }
      }
      status = "profiled";
    } catch (Exception | Error failure) {
      status = "failed";
      throw failure;
    } finally {
      report();
    }
  }

  private StreamTableEnvironment environment(String engine, String backend, boolean miniBatch) {
    return environment(engine, backend, miniBatch, PARALLELISM, true);
  }

  private StreamTableEnvironment environment(
      String engine, String backend, boolean miniBatch, int parallelism, boolean checkpoints) {
    var memory = new Configuration();
    memory.set(TaskManagerOptions.TASK_OFF_HEAP_MEMORY, MemorySize.ofMebiBytes(1024));
    var env = StreamExecutionEnvironment.getExecutionEnvironment(memory);
    env.setParallelism(parallelism);
    if (checkpoints) env.enableCheckpointing(1000);
    if (!"false".equals(System.getenv("SF_OBJECT_REUSE"))) env.getConfig().enableObjectReuse();
    var tables = StreamTableEnvironment.create(env);
    tables.getConfig().setLocalTimeZone(ZoneId.of("UTC"));
    var config = tables.getConfig().getConfiguration();
    config.setString("table.exec.mini-batch.enabled", Boolean.toString(miniBatch));
    if (miniBatch) {
      config.setString("table.exec.mini-batch.allow-latency", "2 s");
      config.setString("table.exec.mini-batch.size", "50000");
    }
    if (backend.equals("rocksdb")) {
      config.setString(
          "state.backend.type",
          engine.equals("stock")
              ? "rocksdb"
              : "tech.streamfusion.state.RocksDBNativeStateBackendFactory");
      config.setString(
          "state.backend.rocksdb.localdir", temporary.resolve("rocks-" + sequence++).toString());
      config.setString("state.backend.rocksdb.memory.fixed-per-slot", "128 mb");
    }
    if (engine.equals("previous")) {
      config.setString("streamfusion.operator.hudiSource.enabled", "false");
      config.setString("streamfusion.operator.hudiSink.enabled", "false");
    }
    return tables;
  }

  private String options(Path path, boolean updating, boolean metadata) {
    return "'connector'='hudi','path'='"
        + path.toUri()
        + "','table.type'='"
        + (updating ? "MERGE_ON_READ" : "COPY_ON_WRITE")
        + "','write.operation'='"
        + (updating ? "upsert" : "insert")
        + "','write.tasks'='4','read.tasks'='4','read.source-v2.enabled'='true','metadata.enabled'='false',"
        + "'cdc.enabled'='false','hoodie.allow.empty.commit'='true','hoodie.populate.meta.fields'='"
        + metadata
        + "','hoodie.parquet.block.size'='8388608',"
        + "'hoodie.parquet.page.size'='1048576','hoodie.parquet.compression.codec'='snappy'"
        + (updating
            ? ",'index.type'='BUCKET','hoodie.bucket.index.num.buckets'='4','write.precombine'='true',"
                  + "'hoodie.write.record.merge.mode'='COMMIT_TIME_ORDERING',"
                  + "'hoodie.logfile.data.block.format'='parquet','compaction.async.enabled'='false','compaction.schedule.enabled'='false'"
            : "");
  }

  private String sourceDdl() {
    return "CREATE TABLE events ("
        + NexmarkKafkaBenchmark.SCHEMA
        + ",sf_partition INT,rowtime AS TO_TIMESTAMP_LTZ(`dateTime`,3),WATERMARK FOR rowtime AS"
        + " rowtime - INTERVAL '4' SECOND) PARTITIONED BY(sf_partition) WITH ("
        + options(temporary.resolve("events"), false, true)
        + ",'hoodie.datasource.write.recordkey.field'='dateTime','hoodie.parquet.max.file.size'='1073741824',"
        + "'write.insert.partitioner.class.name'='org.apache.hudi.sink.partitioner.GroupedInsertPartitioner',"
        + "'write.insert.partitioner.default_parallelism_per_partition'='1')";
  }

  private void verifyKafkaFixture() throws Exception {
    try (var admin =
        org.apache.kafka.clients.admin.Admin.create(
            Map.of(
                org.apache.kafka.clients.admin.AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                brokers))) {
      var topic = admin.describeTopics(List.of("nexmark")).allTopicNames().get().get("nexmark");
      assertEquals(PARALLELISM, topic.partitions().size());
      var requested =
          new LinkedHashMap<
              org.apache.kafka.common.TopicPartition, org.apache.kafka.clients.admin.OffsetSpec>();
      for (var partition : topic.partitions()) {
        requested.put(
            new org.apache.kafka.common.TopicPartition("nexmark", partition.partition()),
            org.apache.kafka.clients.admin.OffsetSpec.latest());
      }
      var offsets = admin.listOffsets(requested).all().get();
      assertEquals(ROWS, offsets.values().stream().mapToLong(v -> v.offset()).sum());
    }
    inputBids = NexmarkKafkaBenchmark.bidCount(ROWS);
  }

  private void seed() throws Exception {
    Path corpus = temporary.resolve("corpus");
    Files.createDirectories(corpus);
    try (var out = Files.newBufferedWriter(corpus.resolve("events.json"))) {
      for (long row = 0; row < ROWS; row++) {
        String event = NexmarkKafkaBenchmark.event(row);
        if (event.startsWith("{\"event_type\":2,")) inputBids++;
        out.write(event.substring(0, event.length() - 1) + ",\"sf_partition\":" + row % 4 + "}\n");
      }
    }
    var tables = environment("stock", "memory", false, 1, false);
    tables.executeSql(
        "CREATE TABLE corpus ("
            + NexmarkKafkaBenchmark.SCHEMA
            + ",sf_partition INT) WITH ('connector'='filesystem','path'='"
            + corpus.toUri()
            + "','format'='json')");
    tables.executeSql(sourceDdl());
    tables.executeSql("INSERT INTO events SELECT * FROM corpus").await();
    awaitCommits(temporary.resolve("events"));
    try (var files = payloadFiles(temporary.resolve("events"))) {
      var baseFiles =
          files.filter(path -> path.toString().endsWith(".parquet")).collect(Collectors.toList());
      assertEquals(4, baseFiles.size(), "Expected one immutable source file per partition");
      assertEquals(4, baseFiles.stream().map(Path::getParent).distinct().count());
    }
    remove(corpus);
  }

  private Result run(
      NexmarkMatrixBenchmark.Query query,
      String engine,
      String backend,
      boolean miniBatch,
      boolean verifyBackend)
      throws Exception {
    return run(query, engine, backend, miniBatch, verifyBackend, null);
  }

  private Result run(
      NexmarkMatrixBenchmark.Query query,
      String engine,
      String backend,
      boolean miniBatch,
      boolean verifyBackend,
      String profile)
      throws Exception {
    var tables = environment(engine, backend, miniBatch);
    if (KAFKA_SOURCE) {
      tables.executeSql(
          "CREATE TABLE src ("
              + NexmarkKafkaBenchmark.SCHEMA
              + ", rowtime AS TO_TIMESTAMP_LTZ(`dateTime`,3), WATERMARK FOR rowtime AS"
              + " rowtime - INTERVAL '4' SECOND) WITH ('connector'='kafka','topic'='nexmark',"
              + "'properties.bootstrap.servers'='"
              + brokers
              + "','properties.group.id'='nexmark-hudi',"
              + "'properties.max.poll.records'='8192','scan.startup.mode'='earliest-offset',"
              + "'scan.bounded.mode'='latest-offset','format'='json')");
    } else {
      tables.executeSql(sourceDdl());
      tables.executeSql("CREATE TEMPORARY VIEW src AS SELECT * FROM events");
    }
    NexmarkMatrixBenchmark.registerEventViews(tables);
    NexmarkMatrixBenchmark.runSetup(tables, query);
    String original =
        query.sinkDdl.replace("%TS%", "TIMESTAMP_LTZ(3)").replace("%WTS%", "TIMESTAMP(3)");
    tables.executeSql(original);
    var schema = tables.from("sink").getResolvedSchema();
    var columns = schema.getColumnNames();
    String key = NexmarkMatrixBenchmark.UPSERT_KEYS.get(query.label);
    String partitionKey = key == null ? quote(columns.get(0)) : key.split(",")[0].trim();
    Path target = temporary.resolve("result-" + sequence++);
    try {
      tables.executeSql("DROP TABLE sink");
      String fields =
          original.substring("CREATE TABLE sink (".length(), original.lastIndexOf(") WITH"));
      String ddl =
          "CREATE TABLE sink ("
              + fields
              + ",sf_partition INT"
              + (key == null ? "" : ",PRIMARY KEY(" + key + ",sf_partition) NOT ENFORCED")
              + ") PARTITIONED BY(sf_partition) WITH ("
              + options(target, key != null, true)
              + (key == null
                  ? ",'hoodie.datasource.write.recordkey.field'='" + columns.get(0) + "'"
                  : "")
              + ")";
      tables.executeSql(ddl);
      String select = query.insertSql.substring("INSERT INTO sink ".length());
      String insert =
          "INSERT INTO sink SELECT results.*,CAST(MOD(LOCATE(SUBSTRING(MD5(CAST("
              + partitionKey
              + " AS STRING)),1,1),'0123456789abcdef')-1,4) AS INT) AS sf_partition FROM ("
              + select
              + ") AS results("
              + columns.stream().map(NexmarkHudiBenchmark::quote).collect(Collectors.joining(","))
              + ")";
      var scan = engine.equals("stock") ? null : NativePlanner.install(tables);
      String plan = tables.explainSql(insert);
      boolean nativeSink = plan.contains("NativeHudiSink");
      if (engine.equals("native")) {
        String expectedSource = KAFKA_SOURCE ? "NativeKafkaDecode" : "NativeHudiSource";
        assertTrue(plan.contains(expectedSource), plan + "\n" + scan.explainSummary());
        assertTrue(nativeSink, plan + "\n" + scan.explainSummary());
        if (nativeSink) {
          assertFalse(plan.contains("RowDataToArrow"), plan);
          assertFalse(plan.contains("ArrowToRow"), plan);
        }
        if (!KAFKA_SOURCE
            && List.of("q3", "q4", "q9", "q18", "q19", "q20", "q23").contains(query.label))
          assertTrue(plan.contains("watermarkGranularity=[batch]"), plan);
      }
      var opened = new java.util.concurrent.atomic.AtomicBoolean();
      Path stateDirectory =
          backend.equals("rocksdb")
              ? Path.of(
                  tables
                      .getConfig()
                      .getConfiguration()
                      .getString("state.backend.rocksdb.localdir", ""))
              : null;
      Thread watcher =
          verifyBackend
              ? NexmarkMatrixBenchmark.engagementWatcher(
                  opened, () -> databaseOpened(stateDirectory))
              : null;
      if ("true".equals(System.getenv("SF_HUDI_PROFILE")))
        System.out.printf("[hudi-profile] execute %s engine=%s%n", query.label, engine);
      double milliseconds;
      double wallMilliseconds;
      long nativeKafkaBatches = 0;
      var startedAt = java.time.Instant.now();
      long start = System.nanoTime();
      try {
        org.apache.flink.table.api.TableResult submitted;
        try (var sampling = BenchmarkJobProfile.open(profile)) {
          start = System.nanoTime();
          startedAt = java.time.Instant.now();
          submitted = tables.executeSql(insert);
          submitted.await();
          awaitCommits(target);
          milliseconds = (System.nanoTime() - start) / 1e6;
          wallMilliseconds =
              java.time.Duration.between(startedAt, java.time.Instant.now()).toNanos() / 1e6;
        }
        if (KAFKA_SOURCE) {
          String job = submitted.getJobClient().orElseThrow().getJobID().toString();
          nativeKafkaBatches = metrics.counterValue(job, "numRecordsOut", "Source: NativeSource");
          if (engine.equals("native"))
            assertTrue(nativeKafkaBatches > 0, "Native Kafka did no work");
          else assertEquals(0, nativeKafkaBatches);
        }
        assertTrue(
            Math.abs(wallMilliseconds - milliseconds) < 1000,
            "Host clock gap: prevent system sleep before measuring; wall="
                + wallMilliseconds
                + " ms, monotonic="
                + milliseconds
                + " ms");
      } finally {
        if (watcher != null) {
          watcher.interrupt();
          watcher.join();
        }
      }
      System.out.printf(
          "[hudi-nexmark] finished %s engine=%s %.3f ms; validating output%n",
          query.label, engine, milliseconds);
      if (verifyBackend) {
        assertTrue(opened.get(), "q4 did not open RocksDB for " + engine);
        stateChecks.add(
            Map.of(
                "query",
                query.label,
                "engine",
                engine,
                "mini_batch",
                miniBatch,
                "rocksdb_opened",
                true));
      }
      var output = new SortedOutput();
      boolean success = false;
      try {
        var reader = environment("stock", "memory", false);
        reader.executeSql(ddl);
        long processingTimeCounts = 0;
        long outputRows = 0;
        var channelIds = new java.util.HashSet<String>();
        var partitions = new java.util.HashSet<Integer>();
        try (var rows =
            reader
                .executeSql(
                    "SELECT "
                        + columns.stream()
                            .map(NexmarkHudiBenchmark::quote)
                            .collect(Collectors.joining(","))
                        + ",sf_partition FROM sink")
                .collect()) {
          while (rows.hasNext()) {
            var row = rows.next();
            output.add(row.toString());
            outputRows++;
            int partition = ((Number) row.getField(columns.size())).intValue();
            assertTrue(partition >= 0 && partition < 4);
            partitions.add(partition);
            if (query.label.equals("q21")) channelIds.add((String) row.getField(4));
            if (query.label.equals("q12")) {
              long count = ((Number) row.getField(1)).longValue();
              assertTrue(count > 0 && count <= inputBids);
              processingTimeCounts += count;
            }
          }
        }
        if (query.label.equals("q12")) assertTrue(processingTimeCounts <= inputBids);
        if (query.label.equals("q0")) {
          assertEquals(
              inputBids,
              outputRows,
              () -> query.label + "/" + engine + " physical output: " + parquetRows(target));
          if (ROWS >= 1000)
            assertEquals(4, partitions.size(), "q0 must populate all four sink partitions");
        }
        if (query.label.equals("q21")) {
          assertEquals(NexmarkKafkaBenchmark.q21BidCount(ROWS), outputRows, "Q21 matched bids");
          if (ROWS >= 12) {
            assertEquals(java.util.Set.of("0", "1", "2", "3", "104", "105"), channelIds);
          }
        }
        verifyEncoding(target, nativeSink, outputRows);
        success = true;
        return new Result(
            milliseconds,
            wallMilliseconds,
            startedAt.toString(),
            output,
            target,
            outputRows,
            partitions,
            nativeKafkaBatches, nativeSink);
      } finally {
        if (!success) {
          output.close();
          remove(target);
        }
      }
    } catch (Throwable failure) {
      try {
        remove(target);
      } catch (Exception cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private static boolean databaseOpened(Path directory) {
    if (!Files.exists(directory)) return false;
    try (var paths = Files.walk(directory)) {
      return paths.anyMatch(path -> path.getFileName().toString().equals("CURRENT"));
    } catch (java.io.IOException | java.io.UncheckedIOException unavailable) {
      return false;
    }
  }

  private static Map<String, Long> parquetRows(Path target) {
    var counts = new java.util.TreeMap<String, Long>();
    try (var files = payloadFiles(target)) {
      for (Path file :
          files.filter(p -> p.toString().endsWith(".parquet")).collect(Collectors.toList())) {
        try (var reader =
            org.apache.parquet.hadoop.ParquetFileReader.open(
                org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
                    new org.apache.hadoop.fs.Path(file.toUri()),
                    new org.apache.hadoop.conf.Configuration()))) {
          counts.merge("physical_rows", reader.getRecordCount(), Long::sum);
          counts.merge("physical_files", 1L, Long::sum);
          counts.put("file_" + target.relativize(file), reader.getRecordCount());
          counts.merge(
              "instant_"
                  + org.apache.hudi.common.fs.FSUtils.getCommitTime(file.getFileName().toString()),
              reader.getRecordCount(),
              Long::sum);
        }
      }
    } catch (Exception failure) {
      throw new IllegalStateException("Cannot inspect Hudi output", failure);
    }
    return counts;
  }

  private static void awaitCommits(Path target) {
    var conf = new Configuration();
    conf.setString("path", target.toUri().toString());
    var meta = org.apache.hudi.util.StreamerUtil.createMetaClient(conf);
    var wait =
        org.apache.hudi.sink.utils.TimeWait.builder()
            .timeout(60000)
            .interval(20)
            .action("Hudi output commits after bounded job completion")
            .build();
    while (!meta.reloadActiveTimeline().getCommitsTimeline().filterInflightsAndRequested().empty())
      wait.waitFor();
  }

  private static java.util.stream.Stream<Path> payloadFiles(Path target)
      throws java.io.IOException {
    return Files.walk(target)
        .filter(Files::isRegularFile)
        .filter(
            file ->
                !file.startsWith(
                    target.resolve(
                        org.apache.hudi.common.table.HoodieTableMetaClient.METAFOLDER_NAME)))
        .filter(
            file ->
                !file.getFileName()
                    .toString()
                    .startsWith(
                        org.apache.hudi.common.model.HoodiePartitionMetadata
                            .HOODIE_PARTITION_METAFILE_PREFIX));
  }

  private static void verifyEncoding(Path target, boolean nativeEncoder, long outputRows)
      throws Exception {
    var conf = new org.apache.flink.configuration.Configuration();
    conf.setString("path", target.toUri().toString());
    var meta = org.apache.hudi.util.StreamerUtil.createMetaClient(conf);
    var storage = meta.getStorage();
    boolean found = false;
    try (var files = payloadFiles(target)) {
      for (var file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
        if (file.toString().endsWith(".parquet")) {
          found = true;
          var footer =
              org.apache.hudi.common.util.ParquetUtils.readMetadata(
                  storage, new org.apache.hudi.storage.StoragePath(file.toUri()));
          assertEquals(
              nativeEncoder,
              footer.getFileMetaData().getCreatedBy().contains("parquet-rs"),
              file + ": " + footer.getFileMetaData().getCreatedBy());
        } else if (file.getFileName().toString().contains(".log.")
            && !file.getFileName().toString().endsWith(".crc")) {
          try (var blocks =
              org.apache.hudi.common.table.log.HoodieLogFormat.newReader(
                  storage,
                  new org.apache.hudi.common.model.HoodieLogFile(
                      new org.apache.hudi.storage.StoragePath(file.toUri())),
                  new org.apache.hudi.common.table.TableSchemaResolver(meta).getTableSchema())) {
            while (blocks.hasNext()) {
              var block = blocks.next();
              if (block.getBlockType()
                  != org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockType
                      .PARQUET_DATA_BLOCK) continue;
              found = true;
              var location = block.getBlockContentLocation().get();
              byte[] bytes = new byte[Math.toIntExact(location.getBlockSize())];
              try (var input =
                  storage.openSeekable(
                      new org.apache.hudi.storage.StoragePath(file.toUri()), true)) {
                input.seek(location.getContentPositionInLogFile());
                input.readFully(bytes);
              }
              try (var parquet =
                  org.apache.parquet.hadoop.ParquetFileReader.open(
                      new org.apache.hudi.parquet.io.ByteBufferBackedInputFile(
                          bytes, 0, bytes.length))) {
                assertEquals(
                    nativeEncoder,
                    parquet.getFooter().getFileMetaData().getCreatedBy().contains("parquet-rs"));
              }
            }
          }
        }
      }
    }
    if (outputRows > 0) assertTrue(found, "Nonempty Hudi output has no verified Parquet payload");
  }

  private void report() throws Exception {
    Path report =
        Path.of(System.getProperty("sf.hudi.benchmark.output", "target/hudi-nexmark.json"));
    Files.createDirectories(report.toAbsolutePath().getParent());
    var data = new LinkedHashMap<String, Object>();
    data.put("status", status);
    data.put("failure_diagnostics", failureDiagnostics);
    data.put("rows", ROWS);
    data.put("input_bids", inputBids);
    data.put("parallelism", PARALLELISM);
    data.put("source", KAFKA_SOURCE ? "kafka-json" : "hudi-cow");
    if (KAFKA_SOURCE) {
      data.put("task_managers", taskManagers);
      data.put("slots_per_task_manager", 1);
    }
    data.put("source_partitions", 4);
    data.put("sink_partition_modulus", 4);
    data.put("checkpoint_ms", 1000);
    data.put("warmups", WARMUPS);
    data.put("runs", RUNS);
    data.put("object_reuse", !"false".equals(System.getenv("SF_OBJECT_REUSE")));
    data.put("jdk", System.getProperty("java.runtime.version"));
    data.put("architecture", System.getProperty("os.arch"));
    data.put("available_processors", Runtime.getRuntime().availableProcessors());
    data.put("heap_max_bytes", Runtime.getRuntime().maxMemory());
    data.put(
        "native_task_off_heap_capacity_bytes",
        tech.streamfusion.operator.TaskOffHeapMemory.capacityBytes());
    data.put("state_backend_checks", stateChecks);
    data.put("observations", observations);
    JSON.writerWithDefaultPrettyPrinter().writeValue(report.toFile(), data);
  }

  private static String quote(String name) {
    return "`" + name.replace("`", "``") + "`";
  }

  private static void remove(Path root) throws Exception {
    if (!Files.exists(root)) return;
    try (var paths = Files.walk(root)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList()))
        Files.delete(path);
    }
  }

  private static final class Result implements AutoCloseable {
    final double milliseconds;
    final double wallMilliseconds;
    final String startedAt;
    final SortedOutput rows;
    final Path target;
    final long outputRows;
    final List<Integer> partitions;
    final long nativeKafkaBatches;
    final boolean nativeSink;

    Result(
        double milliseconds,
        double wallMilliseconds,
        String startedAt,
        SortedOutput rows,
        Path target,
        long outputRows,
        java.util.Set<Integer> partitions,
        long nativeKafkaBatches,
        boolean nativeSink) {
      this.milliseconds = milliseconds;
      this.wallMilliseconds = wallMilliseconds;
      this.startedAt = startedAt;
      this.rows = rows;
      this.target = target;
      this.outputRows = outputRows;
      this.partitions = partitions.stream().sorted().collect(Collectors.toList());
      this.nativeKafkaBatches = nativeKafkaBatches;
      this.nativeSink = nativeSink;
    }

    public void close() throws Exception {
      try (var owned = rows) {
        remove(target);
      }
    }
  }
}
