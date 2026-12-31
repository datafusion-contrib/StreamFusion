package tech.streamfusion.hudi;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.util.StreamerUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MinIOContainer;
import tech.streamfusion.NativePlannerTestEnvironment;

class HudiFamilyCoverageTest {
  @TempDir Path temporary;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void boundedIncrementalUsesTheStockCompletionWindow(boolean mor) throws Exception {
    String mode = mor ? "MERGE_ON_READ" : "COPY_ON_WRITE";
    var path = temporary.resolve("incremental");
    var stock = environment(true, false);
    stock.executeSql(ddl("target", path, mode, Map.of("write.operation", "upsert")));
    await(
        stock,
        "INSERT INTO target /*+ OPTIONS('write.operation'='insert') */ VALUES"
            + " (1,'a',10),(2,'b',20)");
    await(stock, "INSERT INTO target VALUES (1,'new',30),(3,'added',40)");
    String last = lastCompletion(path);
    await(stock, "INSERT INTO target VALUES (1,'outside',50)");
    var window =
        Map.of(
            "hoodie.datasource.query.type",
            "incremental",
            "read.start-commit",
            last,
            "read.end-commit",
            last);
    stock.executeSql(ddl("bounded", path, mode, window));
    var query = "SELECT id+10,payload,ts FROM bounded";
    var expected = List.of("+I[11, new, 30]", "+I[13, added, 40]");
    assertEquals(expected, query(stock, query));
    for (boolean batch : new boolean[] {true, false}) {
      var nativeSql = environment(batch, true);
      nativeSql.executeSql(ddl("bounded", path, mode, window));
      assertPlan(nativeSql, query, batch ? "NativeConnectorSource" : "NativeHudiSource");
      assertEquals(expected, query(nativeSql, query));
      nativeSql.executeSql(ddl("snapshot", path, mode, Map.of()));
      String snapshot = "SELECT id+10,payload,ts FROM snapshot";
      assertPlan(nativeSql, snapshot, batch ? "NativeConnectorSource" : "NativeHudiSource");
      assertEquals(
          List.of("+I[11, outside, 50]", "+I[12, b, 20]", "+I[13, added, 40]"),
          query(nativeSql, snapshot));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"OP_KEY_ONLY", "DATA_BEFORE", "DATA_BEFORE_AFTER", "MOR_INFERRED"})
  void fullCdcCarriesBeforeAndAfterRowsInBoundedAndContinuousReads(String mode) throws Exception {
    var path = temporary.resolve("cdc");
    boolean inferred = "MOR_INFERRED".equals(mode);
    var stockWriter = environment(inferred, false);
    String tableType = inferred ? "MERGE_ON_READ" : "COPY_ON_WRITE";
    var writeOptions = new java.util.HashMap<String, String>();
    writeOptions.put("write.operation", "upsert");
    writeOptions.put("cdc.enabled", "true");
    if (inferred) {
      writeOptions.put("index.type", "BUCKET");
      writeOptions.put("hoodie.bucket.index.num.buckets", "4");
    } else {
      writeOptions.put("cdc.supplemental.logging.mode", mode);
    }
    stockWriter.executeSql(ddl("target", path, tableType, writeOptions));
    await(stockWriter, "INSERT INTO target VALUES (1,'old',10)");
    await(stockWriter, "INSERT INTO target VALUES (1,'new',20)");
    var latest = lastCompletion(path);
    var expected = List.of("+U[11, new, 20]", "-U[11, old, 10]");
    for (boolean streaming : new boolean[] {false, true}) {
      var options = new java.util.HashMap<>(writeOptions);
      options.put("cdc.enabled", "true");
      if (inferred) options.put("read.cdc.from.changelog", "false");
      options.put("read.start-commit", latest);
      if (streaming) {
        options.put("read.streaming.enabled", "true");
        options.put("read.streaming.check-interval", "1");
      } else {
        options.put("hoodie.datasource.query.type", "incremental");
        options.put("read.end-commit", latest);
      }
      for (boolean nativeExecution : new boolean[] {false, true}) {
        var sql = environment(false, nativeExecution);
        sql.executeSql(ddl("changes", path, tableType, options));
        String statement = "SELECT id+10,payload,ts FROM changes";
        if (nativeExecution) assertPlan(sql, statement, "NativeHudiSource");
        assertEquals(
            expected,
            streaming ? takeRows(sql, statement, expected.size()) : query(sql, statement),
            () -> mode + ", continuous=" + streaming + ", native=" + nativeExecution);
      }
    }
  }

  @Test
  @EnabledIfEnvironmentVariable(named = "SF_HUDI_S3_TEST", matches = "true")
  void javaS3StorageFeedsNativeReadsAndWrites() throws Exception {
    try (var minio =
        new MinIOContainer(
            System.getProperty("sf.hudi.s3.image", "minio/minio:RELEASE.2024-05-10T01-41-38Z"))) {
      minio.start();
      var credentials =
          new AWSStaticCredentialsProvider(
              new BasicAWSCredentials(minio.getUserName(), minio.getPassword()));
      var s3 =
          AmazonS3ClientBuilder.standard()
              .withCredentials(credentials)
              .withEndpointConfiguration(
                  new AwsClientBuilder.EndpointConfiguration(minio.getS3URL(), "us-east-1"))
              .withPathStyleAccessEnabled(true)
              .build();
      try {
        s3.createBucket("streamfusion-hudi");
      } finally {
        s3.shutdown();
      }
      var options =
          Map.of(
              "hadoop.fs.s3a.endpoint", minio.getS3URL(),
              "hadoop.fs.s3a.access.key", minio.getUserName(),
              "hadoop.fs.s3a.secret.key", minio.getPassword(),
              "hadoop.fs.s3a.path.style.access", "true",
              "hadoop.fs.s3a.connection.ssl.enabled", "false",
              "hadoop.fs.s3a.impl.disable.cache", "true",
              "hadoop.fs.s3a.aws.credentials.provider",
                  "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
              "write.operation", "upsert",
              "cdc.enabled", "true",
              "cdc.supplemental.logging.mode", "DATA_BEFORE_AFTER");
      var path = "s3a://streamfusion-hudi/tables/changes";
      var writer = environment(false, false);
      writer.executeSql(ddl("target", path, "COPY_ON_WRITE", options));
      await(writer, "INSERT INTO target VALUES (1,'old',10),(2,'two',30)");
      await(writer, "INSERT INTO target VALUES (1,'new',20)");
      var latest = lastCompletion(path, options);
      var cdc = new java.util.HashMap<>(options);
      cdc.put("hoodie.datasource.query.type", "incremental");
      cdc.put("read.start-commit", latest);
      cdc.put("read.end-commit", latest);
      var nativeSql = environment(false, true);
      nativeSql.executeSql(ddl("changes", path, "COPY_ON_WRITE", cdc));
      var changelog = "SELECT id+10,payload,ts FROM changes";
      assertPlan(nativeSql, changelog, "NativeHudiSource");
      assertEquals(List.of("+U[11, new, 20]", "-U[11, old, 10]"), query(nativeSql, changelog));

      var dimension = new java.util.HashMap<>(options);
      dimension.remove("cdc.enabled");
      dimension.remove("cdc.supplemental.logging.mode");
      var dimensionPath = "s3a://streamfusion-hudi/tables/dimension";
      writer.executeSql(ddl("dimension", dimensionPath, "COPY_ON_WRITE", dimension));
      await(writer, "INSERT INTO dimension VALUES (1,'new',20),(2,'two',30)");
      nativeSql.executeSql(ddl("dimension", dimensionPath, "COPY_ON_WRITE", dimension));
      nativeSql.executeSql(
          "CREATE TEMPORARY VIEW probe AS SELECT CAST(k AS BIGINT) AS id,"
              + " PROCTIME() AS pt FROM (VALUES (1),(3)) AS probes(k)");
      String lookup =
          "SELECT p.id,d.payload FROM probe p LEFT JOIN dimension"
              + " FOR SYSTEM_TIME AS OF p.pt AS d ON p.id = d.id";
      assertPlan(nativeSql, lookup, "Hudi Arrow lookup");
      assertEquals(List.of("+I[1, new]", "+I[3, null]"), query(nativeSql, lookup));

      for (String mode : List.of("COPY_ON_WRITE", "MERGE_ON_READ")) {
        var writeOptions = new java.util.HashMap<>(dimension);
        writeOptions.put("write.operation", mode.equals("COPY_ON_WRITE") ? "insert" : "upsert");
        if (mode.equals("MERGE_ON_READ")) {
          writeOptions.put("index.type", "BUCKET");
          writeOptions.put("hoodie.bucket.index.num.buckets", "2");
        }
        var target = "s3a://streamfusion-hudi/tables/native-" + mode;
        String table = "native_" + mode.toLowerCase(java.util.Locale.ROOT);
        nativeSql.executeSql(ddl(table, target, mode, writeOptions));
        String insert = "INSERT INTO " + table + " VALUES (1,'old',10),(2,'two',30)";
        assertPlan(nativeSql, insert, "NativeHudiSink");
        await(nativeSql, insert);
        String next = "INSERT INTO " + table + " VALUES (1,'new',20)";
        assertPlan(nativeSql, next, "NativeHudiSink");
        await(nativeSql, next);
        org.junit.jupiter.api.Assertions.assertNotNull(lastCompletion(target, writeOptions));
        writer.executeSql(ddl(table, target, mode, writeOptions));
        var select = "SELECT id+10,payload,ts FROM " + table;
        assertPlan(nativeSql, select, "NativeHudiSource");
        var expected =
            mode.equals("COPY_ON_WRITE")
                ? List.of("+I[11, new, 20]", "+I[11, old, 10]", "+I[12, two, 30]")
                : List.of("+I[11, new, 20]", "+I[12, two, 30]");
        assertEquals(expected, query(writer, select));
        assertEquals(expected, query(nativeSql, select));
      }
    }
  }

  @Test
  @EnabledIfSystemProperty(named = "sf.hudi.benchmark", matches = "true")
  void benchmarkBoundedCdc() throws Exception {
    assertTrue(System.getProperty("java.library.path").contains("/release"), "Use -Pbench");
    int count = Integer.getInteger("sf.hudi.benchmark.rows", 100000);
    var path = temporary.resolve("cdc-benchmark");
    var writer = environment(false, false);
    var tableOptions =
        Map.of(
            "write.operation", "upsert",
            "cdc.enabled", "true",
            "cdc.supplemental.logging.mode", "DATA_BEFORE_AFTER");
    writer.executeSql(ddl("target", path, "COPY_ON_WRITE", tableOptions));
    writer.executeSql(
        "CREATE TABLE seed (id BIGINT) WITH ('connector'='datagen',"
            + "'fields.id.kind'='sequence','fields.id.start'='0','fields.id.end'='"
            + (count - 1)
            + "','rows-per-second'='10000000')");
    for (int ts : new int[] {10, 20}) {
      await(
          writer,
          "INSERT INTO target SELECT id, CONCAT(REPEAT('x',80),CAST(id AS STRING)), CAST("
              + ts
              + " AS BIGINT) FROM seed");
    }

    var options = new java.util.HashMap<>(tableOptions);
    options.put("hoodie.datasource.query.type", "incremental");
    var latest = lastCompletion(path);
    options.put("read.start-commit", latest);
    options.put("read.end-commit", latest);
    var sql = environment(false, true);
    sql.executeSql(ddl("changes", path, "COPY_ON_WRITE", options));
    var config = sql.getConfig().getConfiguration();
    var trials = List.of(new ArrayList<Double>(), new ArrayList<Double>());
    String statement = "SELECT id+ts,CONCAT(payload,'-cdc'),ts FROM changes";
    long[] expected = new long[2];
    for (int id = 0; id < count; id++) {
      int payload = ("x".repeat(80) + id + "-cdc").hashCode();
      expected[0] += (id + 10L) * 31 + payload;
      expected[1] += (id + 20L) * 31 + payload;
    }
    for (int iteration = -2; iteration < 5; iteration++) {
      for (int side = 0; side < 2; side++) {
        int route = Math.floorMod(iteration + side, 2);
        config.setString("streamfusion.native.enabled", Boolean.toString(route == 1));
        assertEquals(route == 1, sql.explainSql(statement).contains("NativeHudiSource"));
        long start = System.nanoTime();
        long[] counts = new long[2];
        long[] checksums = new long[2];
        try (var records = sql.executeSql(statement).collect()) {
          while (records.hasNext()) {
            var row = records.next();
            int image;
            switch (row.getKind()) {
              case UPDATE_BEFORE:
                image = 0;
                break;
              case UPDATE_AFTER:
                image = 1;
                break;
              default:
                throw new AssertionError("Unexpected CDC row " + row);
            }
            assertEquals(image == 0 ? 10L : 20L, row.getField(2));
            counts[image]++;
            checksums[image] += (long) row.getField(0) * 31 + row.getField(1).hashCode();
          }
        }
        double millis = (System.nanoTime() - start) / 1_000_000.0;
        assertArrayEquals(new long[] {count, count}, counts);
        assertArrayEquals(expected, checksums);
        if (iteration >= 0) trials.get(route).add(millis);
      }
    }
    System.out.println(
        "HUDI_CDC_BENCH rows="
            + count * 2
            + " stock_ms="
            + trials.get(0)
            + " native_ms="
            + trials.get(1));
  }

  private static List<String> takeRows(TableEnvironment sql, String statement, int count)
      throws Exception {
    var result = sql.executeSql(statement);
    try (var rows = result.collect()) {
      var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
      try {
        return executor
            .submit(
                () -> {
                  var selected = new ArrayList<String>();
                  for (int i = 0; i < count; i++) selected.add(rows.next().toString());
                  Collections.sort(selected);
                  return selected;
                })
            .get(45, TimeUnit.SECONDS);
      } finally {
        executor.shutdownNow();
      }
    } finally {
      NativeHudiSourceTest.awaitStopped(result);
    }
  }

  @Test
  void readOptimizedSkipsMorLogsInBothPlanners() throws Exception {
    var path = temporary.resolve("base-only");
    var stock = environment(true, false);
    stock.executeSql(ddl("target", path, "MERGE_ON_READ", Map.of("write.operation", "upsert")));
    await(
        stock,
        "INSERT INTO target /*+ OPTIONS('write.operation'='insert') */ VALUES"
            + " (1,'base',10),(2,'untouched',20)");
    await(stock, "INSERT INTO target VALUES (1,'log',30),(3,'log-only',40)");
    var options = Map.of("hoodie.datasource.query.type", "read_optimized");
    stock.executeSql(ddl("base_only", path, "MERGE_ON_READ", options));
    var query = "SELECT id+10,payload,ts FROM base_only";
    var expected = List.of("+I[11, base, 10]", "+I[12, untouched, 20]");
    assertEquals(expected, query(stock, query));
    for (boolean batch : new boolean[] {true, false}) {
      var nativeSql = environment(batch, true);
      nativeSql.executeSql(ddl("base_only", path, "MERGE_ON_READ", options));
      assertPlan(nativeSql, query, batch ? "NativeConnectorSource" : "NativeHudiSource");
      assertEquals(expected, query(nativeSql, query));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"COPY_ON_WRITE", "MERGE_ON_READ"})
  void boundedBulkInsertStagesBaseFilesWithoutDeduplicatingKeys(String mode) throws Exception {
    var path = temporary.resolve("bulk");
    var nativeSql = environment(true, true);
    var options = Map.of("write.operation", "bulk_insert");
    nativeSql.executeSql(ddl("target", path, mode, options));
    String insert = "INSERT INTO target VALUES (1,'a',10),(1,'b',20),(2,'c',30)";
    assertPlan(nativeSql, insert, "NativeConnectorSink");
    await(nativeSql, insert);
    var stock = environment(true, false);
    stock.executeSql(ddl("target", path, mode, options));
    assertEquals(
        List.of("+I[1, a, 10]", "+I[1, b, 20]", "+I[2, c, 30]"),
        query(stock, "SELECT id,payload,ts FROM target"));
    try (var files = Files.list(path)) {
      assertTrue(files.anyMatch(file -> file.toString().endsWith(".parquet")));
    }
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
    "COPY_ON_WRITE,false",
    "COPY_ON_WRITE,true",
    "MERGE_ON_READ,false",
    "MERGE_ON_READ,true"
  })
  void insertUsesTheUnbufferedNativeAppendGraph(String mode, boolean batch) throws Exception {
    var path = temporary.resolve("append");
    var nativeSql = environment(batch, true);
    var options =
        Map.of(
            "write.operation",
            "insert",
            "write.buffer.type",
            "NONE",
            "hoodie.populate.meta.fields",
            "true");
    nativeSql.executeSql(ddl("target", path, mode, options));
    String insert = "INSERT INTO target VALUES (1,'append',10),(2,'more',20)";
    assertPlan(nativeSql, insert, batch ? "NativeConnectorSink" : "NativeHudiSink");
    await(nativeSql, insert);
    var stock = environment(true, false);
    stock.executeSql(ddl("target", path, mode, options));
    assertEquals(
        List.of("+I[1, append, 10]", "+I[2, more, 20]"),
        query(stock, "SELECT id,payload,ts FROM target"));
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
    "false,false",
    "false,true",
    "true,false",
    "true,true"
  })
  void lookupPopulatesTheStockCacheFromNativeBaseFiles(boolean batch, boolean async)
      throws Exception {
    var path = temporary.resolve("dimension");
    var writer = environment(true, false);
    writer.executeSql(ddl("dimension", path, "COPY_ON_WRITE", Map.of()));
    await(writer, "INSERT INTO dimension VALUES (1,'one',10),(2,'two',20)");
    String probe =
        "CREATE TEMPORARY VIEW probe AS SELECT CAST(k AS BIGINT) AS id,"
            + " PROCTIME() AS pt FROM (VALUES (1),(3)) AS probes(k)";
    String statement =
        "SELECT p.id,d.payload FROM probe p LEFT JOIN dimension"
            + " FOR SYSTEM_TIME AS OF p.pt AS d ON p.id = d.id";
    var lookup = Map.of("lookup.async", Boolean.toString(async));
    var stock = environment(batch, false);
    stock.executeSql(ddl("dimension", path, "COPY_ON_WRITE", lookup));
    stock.executeSql(probe);
    var nativeSql = environment(batch, true);
    nativeSql.executeSql(ddl("dimension", path, "COPY_ON_WRITE", lookup));
    nativeSql.executeSql(probe);
    assertPlan(nativeSql, statement, "Hudi Arrow lookup");
    assertEquals(List.of("+I[1, one]", "+I[3, null]"), query(stock, statement));
    assertEquals(List.of("+I[1, one]", "+I[3, null]"), query(nativeSql, statement));
  }

  @Test
  void batchMorUpdateAndDeleteStageLogMutations() throws Exception {
    var path = temporary.resolve("mor-dml");
    var nativeSql = environment(true, true);
    var options =
        Map.of(
            "write.operation",
            "upsert",
            "index.type",
            "BUCKET",
            "hoodie.bucket.index.num.buckets",
            "4");
    nativeSql.executeSql(ddl("target", path, "MERGE_ON_READ", options));
    var insert = "INSERT INTO target VALUES (1,'first',10),(2,'second',20)";
    assertPlan(nativeSql, insert, "NativeConnectorSink");
    await(nativeSql, insert);
    var update = "UPDATE target SET payload='updated',ts=25 WHERE id=1";
    assertPlan(nativeSql, update, "NativeConnectorSink");
    await(nativeSql, update);
    var delete = "DELETE FROM target WHERE id=2";
    assertPlan(nativeSql, delete, "NativeConnectorSink");
    await(nativeSql, delete);
    var stock = environment(true, false);
    stock.executeSql(ddl("target", path, "MERGE_ON_READ", options));
    assertEquals(List.of("+I[1, updated, 25]"), query(stock, "SELECT * FROM target"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cowAndMorUpsertsRunInBothPlanners(boolean batch) throws Exception {
    var nativeSql = environment(batch, true);
    for (String mode : List.of("COPY_ON_WRITE", "MERGE_ON_READ")) {
      String name = mode.equals("COPY_ON_WRITE") ? "cow" : "mor";
      var path = temporary.resolve(name);
      var options =
          Map.of(
              "write.operation",
              "upsert",
              "index.type",
              "BUCKET",
              "hoodie.bucket.index.num.buckets",
              "4");
      nativeSql.executeSql(ddl(name, path, mode, options));
      String first = "INSERT INTO " + name + " VALUES (1,'initial',10),(2,'untouched',20)";
      String second = "INSERT INTO " + name + " VALUES (1,'updated',30),(3,'new',40)";
      String witness = batch ? "NativeConnectorSink" : "NativeHudiSink";
      assertPlan(nativeSql, first, witness);
      await(nativeSql, first);
      assertPlan(nativeSql, second, witness);
      await(nativeSql, second);
      var stock = environment(true, false);
      stock.executeSql(ddl(name, path, mode, options));
      assertEquals(
          List.of("+I[1, updated, 30]", "+I[2, untouched, 20]", "+I[3, new, 40]"),
          query(stock, "SELECT * FROM " + name));
    }
  }

  @Test
  void streamingPlannerUsesStagedOverwritesForFiniteInputs() throws Exception {
    var path = temporary.resolve("overwrite");
    var nativeSql = environment(false, true);
    var options =
        Map.of(
            "write.operation",
            "upsert",
            "index.type",
            "BUCKET",
            "hoodie.bucket.index.num.buckets",
            "4",
            "write.partition.overwrite.mode",
            "STATIC");
    String table =
        ddl("target", path, "COPY_ON_WRITE", options)
            .replace(" WITH (", " PARTITIONED BY (payload) WITH (");
    nativeSql.executeSql(table);
    await(nativeSql, "INSERT INTO target VALUES (1,'a',10),(2,'b',20)");
    String partition =
        "INSERT OVERWRITE target PARTITION (payload='a') SELECT CAST(3 AS BIGINT), CAST(30 AS"
            + " BIGINT)";
    assertPlan(nativeSql, partition, "NativeHudiSink");
    await(nativeSql, partition);
    var stock = environment(true, false);
    stock.executeSql(table);
    assertEquals(List.of("+I[2, b, 20]", "+I[3, a, 30]"), query(stock, "SELECT * FROM target"));
    String all = "INSERT OVERWRITE target VALUES (4,'c',40)";
    assertPlan(nativeSql, all, "NativeHudiSink");
    await(nativeSql, all);
    assertEquals(List.of("+I[4, c, 40]"), query(stock, "SELECT * FROM target"));
  }

  private static TableEnvironment environment(boolean batch, boolean nativeExecution)
      throws Exception {
    var conf = new Configuration();
    conf.set(TaskManagerOptions.TASK_OFF_HEAP_MEMORY, MemorySize.ofMebiBytes(1024));
    conf.setString("parallelism.default", "1");
    conf.setString("streamfusion.native.enabled", Boolean.toString(nativeExecution));
    return batch
        ? NativePlannerTestEnvironment.createBatch(conf)
        : NativePlannerTestEnvironment.create(conf);
  }

  private static String ddl(String name, Path path, String mode, Map<String, String> extra) {
    return ddl(name, path.toUri().toString(), mode, extra);
  }

  private static String ddl(String name, String path, String mode, Map<String, String> extra) {
    var options =
        new java.util.TreeMap<>(
            Map.ofEntries(
                Map.entry("connector", "hudi"),
                Map.entry("path", path),
                Map.entry("table.type", mode),
                Map.entry("read.source-v2.enabled", "true"),
                Map.entry("metadata.enabled", "false"),
                Map.entry("index.bootstrap.enabled", "true"),
                Map.entry("write.tasks", "1"),
                Map.entry("precombine.field", "ts"),
                Map.entry("hoodie.logfile.data.block.format", "parquet"),
                Map.entry("compaction.schedule.enabled", "false"),
                Map.entry("compaction.async.enabled", "false")));
    options.putAll(extra);
    return "CREATE TABLE "
        + name
        + " (id BIGINT,payload STRING,ts BIGINT NOT NULL,"
        + "PRIMARY KEY(id) NOT ENFORCED) WITH ("
        + options.entrySet().stream()
            .map(e -> "'" + e.getKey() + "'='" + e.getValue() + "'")
            .collect(Collectors.joining(","))
        + ")";
  }

  private static String lastCompletion(Path path) {
    return lastCompletion(path.toUri().toString(), Map.of());
  }

  private static String lastCompletion(String path, Map<String, String> options) {
    var conf = Configuration.fromMap(options);
    conf.setString("path", path);
    var meta = StreamerUtil.metaClientForReader(conf, HadoopConfigurations.getHadoopConf(conf));
    return meta.getCommitsTimeline()
        .filterCompletedInstants()
        .lastInstant()
        .get()
        .getCompletionTime();
  }

  private static void assertPlan(TableEnvironment sql, String statement, String expected) {
    var plan = sql.explainSql(statement);
    assertTrue(plan.contains(expected), plan);
  }

  private static void await(TableEnvironment sql, String statement) throws Exception {
    sql.executeSql(statement).await(45, TimeUnit.SECONDS);
  }

  private static List<String> query(TableEnvironment sql, String statement) throws Exception {
    try (var records = sql.executeSql(statement).collect()) {
      var rows = new ArrayList<String>();
      while (records.hasNext()) rows.add(records.next().toString());
      Collections.sort(rows);
      return rows;
    }
  }
}
