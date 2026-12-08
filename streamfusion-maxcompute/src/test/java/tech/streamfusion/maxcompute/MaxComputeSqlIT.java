package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import flink.connector.odps.com.aliyun.odps.Odps;
import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.aliyun.odps.account.AliyunAccount;
import flink.connector.odps.com.aliyun.odps.task.SQLTask;
import flink.connector.odps.com.aliyun.odps.tunnel.TableTunnel;
import flink.connector.odps.com.google.gson.JsonParser;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.jobgraph.SavepointConfigOptions;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.ExceptionUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.planner.NativePlanner;

@Timeout(120)
class MaxComputeSqlIT {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void projectedArrowSourceFeedsNativeComputeAndStorageArrowSink(boolean spill) throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String name = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = name + "_input";
    String stock = name + "_stock";
    String accelerated = name + "_arrow";
    try {
      sql(odps, "CREATE TABLE " + source + "(payload STRING,id BIGINT,unused BIGINT)");
      sql(odps, "INSERT INTO " + source + " VALUES ('ignored',1,9),('wide',3,8),('null',NULL,7)");
      sql(odps, "CREATE TABLE " + stock + "(id BIGINT)");
      sql(odps, "CREATE TABLE " + accelerated + "(id BIGINT)");
      String scanOptions =
          spill ? ",'scan.disk-spill.enabled'='true','scan.disk-spill.memory-capacity'='0'" : "";
      execute(endpoint, source, stock, false, scanOptions);
      execute(endpoint, source, accelerated, true, scanOptions);
      assertEquals(List.of(2L, 4L), readback(odps, endpoint, stock));
      assertEquals(readback(odps, endpoint, stock), readback(odps, endpoint, accelerated));
    } finally {
      for (String table : List.of(accelerated, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"storage", "coordinated", "grouped", "cached", "standalone"})
  void batchAppendRemovesOnlyTheSinkPartitionSort(String mode, @TempDir Path spill)
      throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    String stock = base + "_stock";
    String accelerated = base + "_arrow";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,ds STRING)");
      sql(odps, "INSERT INTO " + source
          + " VALUES (1,'a'),(2,'b'),(3,NULL),(4,''),(5,'a'),(8,'b'),(9,'a')");
      for (String target : List.of(stock, accelerated)) {
        boolean nativeRun = target.equals(accelerated);
        sql(odps, "CREATE TABLE " + target + "(id BIGINT) PARTITIONED BY(ds STRING)");
        var tables = createSqlTables(false, nativeRun);
        tables.getConfig().set("table.exec.resource.default-parallelism", "2");
        tables.executeSql(
            "CREATE TABLE src(id BIGINT,ds STRING) WITH (" + options(endpoint, source)
                + ",'scan.mode'='bounded')");
        tables.executeSql(
            "CREATE TABLE dst(id BIGINT,ds STRING) PARTITIONED BY(ds) WITH ("
                + options(endpoint, target)
                + ",'sink.partition.default-value'='missing','sink.coordinator.enable'='"
                + !mode.equals("storage") + "','insert.arrow-writer.enable'='true'"
                + ",'sink.group-partition.enable'='" + mode.equals("grouped") + "'"
                + ",'sink.standalone.enable'='" + mode.equals("standalone") + "'"
                + (mode.equals("cached")
                    ? ",'sink.file-cached.enable'='true','sink.file-cached.writer.num'='1',"
                        + "'sink.file-cached.tmp.dirs'='" + spill + "'"
                    : "")
                + ")");
        String write = "INSERT INTO dst SELECT id,ds FROM src";
        String physical = physicalPlan(tables.explainSql(write));
        assertEquals(!nativeRun, physical.contains("Sort("), physical);
        assertOdpsOperators(tables, write, nativeRun);
        tables.executeSql(write).await(45, TimeUnit.SECONDS);
        assertEquals(List.of(1L, 5L, 9L), readback(odps, endpoint, target, "a"));
        assertEquals(List.of(2L, 8L), readback(odps, endpoint, target, "b"));
        assertEquals(List.of(3L, 4L), readback(odps, endpoint, target, "missing"));
        String ordered = physicalPlan(tables.explainSql(write + " ORDER BY ds"));
        assertTrue(ordered.contains("Sort("), ordered);
        if (mode.equals("coordinated")) {
          String top = write + " ORDER BY ds DESC NULLS LAST,id DESC NULLS LAST LIMIT 2";
          if (nativeRun) {
            String topPlan = NativePlanner.explain(tables, top);
            assertTrue(physicalPlan(topPlan).contains("NativeSort"), topPlan);
          }
          assertOdpsOperators(tables, top, nativeRun);
          tables.executeSql(top).await(45, TimeUnit.SECONDS);
          assertEquals(List.of(1L, 5L, 9L), readback(odps, endpoint, target, "a"));
          assertEquals(List.of(2L, 2L, 8L, 8L), readback(odps, endpoint, target, "b"));
          assertEquals(List.of(3L, 4L), readback(odps, endpoint, target, "missing"));
        }
      }
    } finally {
      for (String table : List.of(accelerated, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  private static String physicalPlan(String explain) {
    return explain.substring(
        explain.indexOf("== Optimized Physical Plan =="),
        explain.indexOf("== Optimized Execution Plan =="));
  }

  @ParameterizedTest
  @CsvSource({"false,false,false", "true,false,false", "false,true,false",
      "true,true,false", "true,true,true"})
  void batchLocalUpsertPreservesPartitionedChangesWithoutGroupingSort(
      boolean grouped, boolean cached, boolean idleWriter, @TempDir Path spill) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    String stock = base + "_stock";
    String accelerated = base + "_arrow";
    // Partition d reaches the other writer. Partition c keeps that writer idle.
    String thirdPartition = idleWriter ? "c" : "d";
    String schema = "(id BIGINT NOT NULL,quantity BIGINT,PRIMARY KEY(id)) PARTITIONED BY(ds STRING)"
        + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')";
    byte[] changes = MaxComputeContinuousReadFixture.encode(
        new long[] {1, 15, 5, 22, 9, 15}, new byte[] {16, 2, 8, 2, 8, 4},
        new String[] {"a", "b", "a", thirdPartition, "a", "b"});
    try {
      sql(odps, "CREATE TABLE " + source + schema);
      sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='a') PARTITION(ds='b') "
          + "PARTITION(ds='" + thirdPartition + "')");
      // The released grouped cache can stall at end of input even with both writers populated.
      for (String target : grouped && cached ? List.of(accelerated) : List.of(stock, accelerated)) {
        boolean nativeRun = target.equals(accelerated);
        sql(odps, "CREATE TABLE " + target + schema);
        sql(odps, "INSERT INTO " + target + " PARTITION(ds='a') VALUES (17,1),(99,10)");
        sql(odps, "INSERT INTO " + target + " PARTITION(ds='b') VALUES (99,20)");
        sql(odps, "INSERT INTO " + target + " PARTITION(ds='" + thirdPartition + "') VALUES (99,30)");
        try (var fixture = new MaxComputeBoundedChangeReadFixture(endpoint, source, changes)) {
          var tables = createSqlTables(false, nativeRun);
          tables.getConfig().set("table.exec.resource.default-parallelism", "2");
          String tableSchema =
              "(id BIGINT NOT NULL,quantity BIGINT,ds STRING,PRIMARY KEY(id) NOT ENFORCED)"
                  + " PARTITIONED BY(ds) WITH (";
          tables.executeSql("CREATE TABLE src" + tableSchema + options(fixture.endpoint(), source)
              + ",'scan.mode'='incremental','scan.incremental.mode'='cdc',"
              + "'scan.incremental-between'='10,11')");
          tables.executeSql("CREATE TABLE dst" + tableSchema + options(endpoint, target)
              + ",'sink.coordinator.enable'='true','sink.operation'='upsert',"
              + "'sink.group-partition.enable'='" + grouped + "',"
              + "'sink.parallelism'='" + (grouped ? 2 : 1) + "'"
              + (cached ? upsertSpillOptions(spill.resolve(target), 1) : "") + ")");
          String write = "INSERT INTO dst SELECT id,quantity,ds FROM src";
          String plan = physicalPlan(tables.explainSql(write));
          assertEquals(!nativeRun, plan.contains("Sort("), plan);
          assertOdpsOperators(tables, write, nativeRun);
          tables.executeSql(write).await(45, TimeUnit.SECONDS);
          assertEquals(List.of("17:9", "99:10"), readKeyValues(odps, endpoint, target, "a"));
          assertEquals(List.of("99:20"), readKeyValues(odps, endpoint, target, "b"));
          assertEquals(List.of("17:22", "99:30"),
              readKeyValues(odps, endpoint, target, thirdPartition));
          assertEquals(1, fixture.sessions.size());
          assertEquals("[\"ds\"]", fixture.sessions.element()
              .getAsJsonArray("RequiredPartitionColumns").toString());
          if (cached && nativeRun) assertSpillClean(spill.resolve(target));
        }
      }
    } finally {
      for (String table : List.of(accelerated, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({
    "TINYINT,-128,127,0,false",
    "SMALLINT,-32768,32767,0,false",
    "INT,-2147483648,2147483647,0,false",
    "BIGINT,-4294967296,4294967296,0,false",
    "CHAR(4),left,east,zero,false",
    "VARCHAR(8),west,east,zero,false",
    "BIGINT,-4294967296,4294967296,0,true"
  })
  void coordinatedArrowWritesTypedPartitions(
      String type, String first, String second, String fallback, boolean upsert) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    String stock = base + "_stock";
    String accelerated = base + "_arrow";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT NOT NULL,ds " + type + ")");
      String quote = type.contains("CHAR") ? "'" : "";
      String a = quote + first + quote;
      String b = quote + second + quote;
      String defaultValue = quote + fallback + quote;
      sql(odps, "INSERT INTO " + source + " VALUES "
          + "(1," + a + "),(2," + b + "),(3," + a + "),(4,NULL),(5,"
          + defaultValue + "),(6," + a + ")");
      for (String target : List.of(stock, accelerated)) {
        boolean nativeRun = target.equals(accelerated);
        sql(odps, "CREATE TABLE " + target
            + (upsert ? "(id BIGINT NOT NULL,PRIMARY KEY(id))" : "(id BIGINT)")
            + " PARTITIONED BY(ds STRING)"
            + (upsert ? " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')" : ""));
        try (var fixture = MaxComputeWireFixture.typedPartition(endpoint, target, "ds", type)) {
          var schema = client(fixture.endpoint()).tables().get(target).getSchema();
          assertEquals(type, schema.getPartitionColumns().get(0).getTypeInfo().getTypeName());
          var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
          runtime.setParallelism(upsert ? 1 : 2);
          if (upsert) runtime.enableCheckpointing(500);
          var tables = StreamTableEnvironment.create(runtime);
          var planner = nativeRun ? NativePlanner.install(tables) : null;
          tables.executeSql(
              "CREATE TABLE src(id BIGINT NOT NULL,ds " + type + ") WITH ("
                  + options(endpoint, source) + ",'scan.mode'='bounded')");
          tables.executeSql(
              "CREATE TABLE dst(id BIGINT NOT NULL,ds " + type
                  + (upsert ? ",PRIMARY KEY(id) NOT ENFORCED" : "")
                  + ") PARTITIONED BY(ds) WITH (" + options(fixture.endpoint(), endpoint, target)
                  + ",'sink.coordinator.enable'='true','sink.partition.default-value'='" + fallback + "',"
                  + (upsert
                      ? "'sink.operation'='upsert','sink.parallelism'='1'"
                      : "'insert.arrow-writer.enable'='true','sink.group-partition.enable'='true'")
                  + ")");
          String insert = "INSERT INTO dst SELECT id,ds FROM src";
          String plan = tables.explainSql(insert);
          if (nativeRun) {
            assertArrowPlan(plan, planner.explainSummary());
            assertTrue(plan.contains(upsert ? "transport=[Checkpointed Storage]"
                : "transport=[Tunnel]"), plan);
          } else {
            assertFalse(plan.contains("NativeMaxCompute"), plan);
          }
          tables.executeSql(insert).await(45, TimeUnit.SECONDS);
          assertEquals(List.of(1L, 3L, 6L), readback(odps, endpoint, target, first));
          assertEquals(List.of(2L), readback(odps, endpoint, target, second));
          assertEquals(List.of(4L, 5L), readback(odps, endpoint, target, fallback));
        }
      }
    } finally {
      for (String table : List.of(accelerated, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"true,ROW_OFFSET", "false,BYTE_SIZE"})
  void readsProjectedPrimaryKeySnapshots(boolean streaming, String strategy) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    String stock = base + "_stock";
    String nativeTarget = base + "_native";
    String setting = "streamfusion.maxcompute.enabled";
    String previous = System.getProperty(setting);
    try {
      sql(
          odps,
          "CREATE TABLE " + source
              + "(id BIGINT NOT NULL,payload STRING,quantity BIGINT,PRIMARY KEY(id))"
              + " PARTITIONED BY(ds STRING)"
              + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      sql(
          odps,
          "INSERT INTO " + source + " PARTITION(ds='west') VALUES "
              + "(1,'old',2),(2,'keep',20),(3,'removed',30)");
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='east') VALUES (1,'other partition',100)");
      var tunnel = new TableTunnel(odps);
      tunnel.setEndpoint(endpoint);
      try (var update = tunnel.buildUpsertSession("test_project", source)
          .setPartitionSpec(new PartitionSpec("ds='west'"))
          .build()) {
        try (var stream = update.buildUpsertStream().build()) {
          var replacement = update.newRecord();
          replacement.setBigint(0, 1L);
          replacement.setString(1, "new");
          replacement.setBigint(2, 10L);
          stream.upsert(replacement);
          var deleted = update.newRecord();
          deleted.setBigint(0, 3L);
          stream.delete(deleted);
          stream.flush();
        }
        update.commit(false);
      }
      for (String target : List.of(stock, nativeTarget)) {
        boolean nativeRun = target.equals(nativeTarget);
        System.setProperty(setting, Boolean.toString(nativeRun));
        sql(odps, "CREATE TABLE " + target + "(quantity BIGINT)");
        var tables = createSqlTables(streaming, nativeRun);
        tables.getConfig().set("parallelism.default", "2");
        if (nativeRun && streaming) NativePlanner.install(tables);
        tables.executeSql(
            "CREATE TABLE src(id BIGINT NOT NULL,payload STRING,quantity BIGINT,ds STRING,"
                + "PRIMARY KEY(id) NOT ENFORCED) PARTITIONED BY(ds) WITH ("
                + options(endpoint, source)
                + ",'scan.mode'='bounded','splitstrategy'='" + strategy + "')");
        tables.executeSql(
            "CREATE TABLE dst(quantity BIGINT) WITH (" + options(endpoint, target)
                + ",'sink.coordinator.enable'='false')");
        String insert = "INSERT INTO dst SELECT quantity + 1 FROM src WHERE ds='west'";
        assertOdpsOperators(tables, insert, nativeRun);
        tables.executeSql(insert).await(45, TimeUnit.SECONDS);
        assertEquals(List.of(11L, 21L), readback(odps, endpoint, target));
      }
    } finally {
      if (previous == null) System.clearProperty(setting);
      else System.setProperty(setting, previous);
      for (String table : List.of(nativeTarget, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void continuousProjectionKeepsRowKindsAcrossDiscovery(boolean startWithSnapshot) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String source = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      sql(odps, "CREATE TABLE " + source
          + "(id BIGINT NOT NULL,payload STRING,quantity BIGINT,PRIMARY KEY(id))"
          + " PARTITIONED BY(ds STRING)"
          + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='west') PARTITION(ds='east')");
      for (boolean nativeRun : List.of(false, true)) {
        try (var storage = new MaxComputeContinuousReadFixture(endpoint, source, startWithSnapshot)) {
          var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
          runtime.setParallelism(1);
          var tables = StreamTableEnvironment.create(runtime);
          if (nativeRun) NativePlanner.install(tables);
          String startup = startWithSnapshot ? "'scan.mode'='latest-full'"
              : "'scan.mode'='from-snapshot','scan.snapshot-version'='10'";
          tables.executeSql(
              "CREATE TABLE src(id BIGINT NOT NULL,payload STRING,quantity BIGINT,ds STRING,"
                  + "PRIMARY KEY(id) NOT ENFORCED) PARTITIONED BY(ds) WITH ("
                  + options(storage.endpoint(), source)
                  + "," + startup + ",'scan.incremental.mode'='cdc','continuousDiscoveryInterval'='30 s')");
          String query = "SELECT id,quantity+1 FROM src WHERE ds='west'";
          String plan = tables.explainSql(query);
          assertEquals(nativeRun, plan.contains("NativeMaxComputeSource"), plan);
          var expected = List.of("+I17:11", "-U17:11", "+U17:21", "-D17:21");
          var observed = new ArrayList<String>();
          var result = tables.executeSql(query);
          try (var rows = result.collect()) {
            for (int index = 0; index < expected.size(); index++) {
              assertTrue(rows.hasNext());
              observed.add(changeRecord(rows.next()));
            }
          }
          assertEquals(expected, observed);
          assertTrue(storage.versionQueries.get() >= 2);
          var sessions = List.copyOf(storage.sessions);
          assertEquals(
              List.of(startWithSnapshot ? "batch_read" : "incremental_read", "incremental_read"),
              sessions.stream().map(session -> session.type).collect(java.util.stream.Collectors.toList()));
          for (var session : sessions) {
            assertEquals("[\"id\",\"quantity\"]",
                session.request.getAsJsonArray("RequiredDataColumns").toString());
            var partitions = session.request.getAsJsonArray("RequiredPartitions");
            assertEquals(1, partitions.size());
            assertEquals("west", new PartitionSpec(partitions.get(0).getAsString()).get("ds"));
          }
          if (!startWithSnapshot) {
            assertEquals(10, sessions.get(0).request
                .getAsJsonObject("IncrementalReadOptions").get("StartVersion").getAsInt());
          }
          assertEquals(11, sessions.get(1).request
              .getAsJsonObject("IncrementalReadOptions").get("StartVersion").getAsInt());
          assertEquals(2, storage.dataRequests.size());
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  void continuousChangeWindowsResumeAfterTaskFailure(boolean nativeRun, boolean fromTimestamp)
      throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String table = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      sql(odps, "CREATE TABLE " + table
          + "(id BIGINT NOT NULL,payload STRING,quantity BIGINT,PRIMARY KEY(id))"
          + " PARTITIONED BY(ds STRING)"
          + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      sql(odps, "ALTER TABLE " + table + " ADD PARTITION(ds='west') PARTITION(ds='east')");
      try (var storage = MaxComputeContinuousReadFixture.manualDiscovery(endpoint, table)) {
        var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
        runtime.setParallelism(1);
        runtime.enableCheckpointing(200);
        runtime.setRestartStrategy(RestartStrategies.fixedDelayRestart(1, Time.milliseconds(100)));
        var tables = StreamTableEnvironment.create(runtime);
        if (nativeRun) NativePlanner.install(tables);
        String timestamp = "2026-01-01 00:00:00.123";
        String startup = fromTimestamp
            ? "'scan.mode'='from-timestamp','scan.timestamp'='" + timestamp + "'"
            : "'scan.mode'='from-snapshot','scan.snapshot-version'='10'";
        tables.executeSql(
            "CREATE TABLE src(id BIGINT NOT NULL,payload STRING,quantity BIGINT,ds STRING,"
                + "PRIMARY KEY(id) NOT ENFORCED) PARTITIONED BY(ds) WITH ("
                + options(storage.endpoint(), table)
                + "," + startup + ","
                + "'scan.incremental.mode'='cdc','continuousDiscoveryInterval'='30 s')");
        var changes = tables.toChangelogStream(
            tables.sqlQuery("SELECT id,quantity+1 FROM src WHERE ds='west'"));
        var names = changes.getTransformation().getTransitivePredecessors().stream()
            .map(org.apache.flink.api.dag.Transformation::getName)
            .collect(java.util.stream.Collectors.toList());
        assertEquals(nativeRun, names.contains("NativeMaxComputeSource"), names.toString());
        if (nativeRun) {
          assertFalse(names.stream().anyMatch(name -> name.contains("RowDataToArrow")),
              names.toString());
        }
        var probe = new ChangeRecoveryProbe(3, "-D17:21");
        ChangeRecoverySink.probes.put(table, probe);
        JobClient job = null;
        try {
          changes.addSink(new ChangeRecoverySink(table)).name("Observe MaxCompute changes");
          job = runtime.executeAsync("Recover MaxCompute continuous Arrow read");
          for (String expected : List.of("+I17:11", "-U17:11", "+U17:21")) {
            assertEquals(expected, probe.rows.poll(20, TimeUnit.SECONDS));
          }
          probe.checkpoint.get(15, TimeUnit.SECONDS);
          storage.publishNextVersion();
          assertEquals("-D17:21", probe.rows.poll(50, TimeUnit.SECONDS));
          assertNull(probe.rows.poll(250, TimeUnit.MILLISECONDS));
          assertTrue(probe.failed.get());
          assertEquals(2, storage.dataRequests.stream()
              .filter(uri -> uri.getQuery().contains("session_id=window-12")).count());
          var sessions = List.copyOf(storage.sessions);
          assertTrue(sessions.size() >= 2);
          for (var session : sessions) {
            var request = session.request;
            assertEquals("[\"id\",\"quantity\"]",
                request.getAsJsonArray("RequiredDataColumns").toString());
            var partitions = request.getAsJsonArray("RequiredPartitions");
            assertEquals(1, partitions.size());
            assertEquals("west", new PartitionSpec(partitions.get(0).getAsString()).get("ds"));
          }
          var first = sessions.get(0).request.getAsJsonObject("IncrementalReadOptions");
          if (fromTimestamp) {
            assertEquals(timestamp, first.get("StartTimeStamp").getAsString());
            assertFalse(first.has("StartVersion"), first::toString);
          } else {
            assertEquals(10, first.get("StartVersion").getAsInt());
            assertFalse(first.has("StartTimeStamp"), first::toString);
          }
          for (var session : sessions.subList(1, sessions.size())) {
            var window = session.request.getAsJsonObject("IncrementalReadOptions");
            assertEquals(11, window.get("StartVersion").getAsInt(), window::toString);
            assertFalse(window.has("StartTimeStamp"), window::toString);
          }
        } finally {
          try {
            if (job != null) cancelRunning(job);
          } finally {
            ChangeRecoverySink.probes.remove(table);
          }
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void continuousAppendReadKeepsOnlyInsertsAndProjectsInStorage(boolean nativeRun) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String source = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      sql(odps, "CREATE TABLE " + source
          + "(id BIGINT NOT NULL,payload STRING,quantity BIGINT,PRIMARY KEY(id))"
          + " PARTITIONED BY(ds STRING)"
          + " TBLPROPERTIES('transactional'='true')");
      sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='west') PARTITION(ds='east')");
      try (var storage = MaxComputeContinuousReadFixture.manualAppendDiscovery(endpoint, source)) {
        var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
        runtime.setParallelism(1);
        var tables = StreamTableEnvironment.create(runtime);
        if (nativeRun) NativePlanner.install(tables);
        tables.executeSql(
            "CREATE TABLE src(id BIGINT NOT NULL,payload STRING,quantity BIGINT,ds STRING,"
                + "PRIMARY KEY(id) NOT ENFORCED)"
                + " PARTITIONED BY(ds) WITH (" + options(storage.endpoint(), source)
                + ",'scan.mode'='from-snapshot','scan.snapshot-version'='10',"
                + "'scan.incremental.mode'='append','continuousDiscoveryInterval'='30 s')");
        String query = "SELECT id,quantity+1 FROM src WHERE ds='west'";
        String plan = tables.explainSql(query);
        assertEquals(nativeRun, plan.contains("NativeMaxComputeSource"), plan);
        try (var rows = tables.executeSql(query).collect()) {
          assertTrue(rows.hasNext());
          assertEquals("+I17:11", changeRecord(rows.next()));
          storage.publishNextVersion();
          assertTrue(rows.hasNext());
          assertEquals("+I17:21", changeRecord(rows.next()));
        }
        var sessions = List.copyOf(storage.sessions);
        assertEquals(2, sessions.size());
        for (int index = 0; index < sessions.size(); index++) {
          var request = sessions.get(index).request;
          assertEquals("[\"id\",\"quantity\"]", request.getAsJsonArray("RequiredDataColumns").toString());
          var partitions = request.getAsJsonArray("RequiredPartitions");
          assertEquals(1, partitions.size());
          assertEquals("west", new PartitionSpec(partitions.get(0).getAsString()).get("ds"));
          var window = request.getAsJsonObject("IncrementalReadOptions");
          assertEquals(10 + index, window.get("StartVersion").getAsInt());
          assertTrue("append".equalsIgnoreCase(window.get("Mode").getAsString()), window::toString);
        }
        assertEquals(2, storage.dataRequests.size());
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void unkeyedAppendTableKeepsTheReleasedBoundedScan(boolean nativeRun) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String source = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,quantity BIGINT)"
          + " TBLPROPERTIES('transactional'='true')");
      sql(odps, "INSERT INTO " + source + " VALUES (17,10)");
      var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
      runtime.setParallelism(1);
      var tables = StreamTableEnvironment.create(runtime);
      if (nativeRun) NativePlanner.install(tables);
      tables.executeSql("CREATE TABLE src(id BIGINT,quantity BIGINT) WITH (" + options(endpoint, source)
          + ",'scan.mode'='from-snapshot','scan.snapshot-version'='10','scan.incremental.mode'='append')");
      String query = "SELECT id,quantity+1 FROM src";
      String plan = tables.explainSql(query);
      assertEquals(nativeRun, plan.contains("NativeMaxComputeSource"), plan);
      assertEquals(List.of("+I17:11"), batchChanges(tables, query));
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @ParameterizedTest
  @CsvSource({"false,timer", "true,timer", "false,checkpoint", "true,checkpoint",
    "false,tunnel", "true,tunnel", "false,streaming-tunnel", "true,streaming-tunnel"})
  void continuousAppendPublishesWhileInputIsIdle(boolean nativeRun, String mode) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String target = "sf_" + UUID.randomUUID().toString().replace("-", "");
    boolean timer = mode.equals("timer");
    boolean legacy = mode.equals("streaming-tunnel");
    boolean coordinated = mode.equals("tunnel") || legacy;
    var input = new LinkedBlockingQueue<Long>();
    ContinuousAppendInput.inputs.put(target, input);
    JobClient job = null;
    try {
      sql(odps, "CREATE TABLE " + target + "(id BIGINT)");
      var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
      runtime.setParallelism(1);
      runtime.setRestartStrategy(RestartStrategies.noRestart());
      if (!timer) runtime.enableCheckpointing(400);
      var tables = StreamTableEnvironment.create(runtime);
      if (nativeRun) NativePlanner.install(tables);
      var records = runtime.addSource(new ContinuousAppendInput(target), Types.ROW_NAMED(
          new String[] {"id"}, Types.LONG));
      tables.createTemporaryView("src", tables.fromDataStream(records));
      tables.executeSql("CREATE TABLE dst(id BIGINT) WITH (" + options(endpoint, target)
          + ",'sink.coordinator.enable'='" + coordinated + "','sink.flush.timeout'='"
          + (timer ? "250 ms" : "0 ms") + "'"
          + (legacy ? ",'insert.streaming-tunnel.enable'='true'" : "") + ")");
      String query = "INSERT INTO dst SELECT id+1 FROM src";
      String plan = tables.explainSql(query);
      assertEquals(nativeRun && !legacy, plan.contains("NativeMaxComputeSink"), plan);
      if (nativeRun && !legacy) {
        assertEquals(coordinated, plan.contains("transport=[Tunnel]"), plan);
        assertTrue(plan.contains("RowDataToArrow"), plan);
        assertFalse(plan.contains("ArrowToRowData"), plan);
      }
      job = tables.executeSql(query).getJobClient().orElseThrow();
      input.add(10L);
      awaitAppendReadback(odps, endpoint, target, job, List.of(11L));
      input.add(20L);
      awaitAppendReadback(odps, endpoint, target, job, List.of(11L, 21L));
    } finally {
      try {
        if (job != null) cancelRunning(job);
      } finally {
        ContinuousAppendInput.inputs.remove(target);
        sql(odps, "DROP TABLE IF EXISTS " + target);
      }
    }
  }

  private static void awaitAppendReadback(
      Odps odps, String endpoint, String target, JobClient job, List<Long> expected) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    List<Long> persisted = List.of();
    while (System.nanoTime() < deadline) {
      var status = job.getJobStatus().get(5, TimeUnit.SECONDS);
      if (status.isGloballyTerminalState()) {
        job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
        throw new IllegalStateException("Continuous append job ended with " + status);
      }
      persisted = readback(odps, endpoint, target);
      if (persisted.equals(expected)) {
        assertEquals(JobStatus.RUNNING, status);
        return;
      }
      assertEquals(expected.subList(0, Math.min(expected.size(), persisted.size())), persisted);
      Thread.sleep(150);
    }
    assertEquals(expected, persisted, "Rows must be visible while the unbounded source stays idle");
  }

  private static final class ContinuousAppendInput implements SourceFunction<Row> {
    static final Map<String, LinkedBlockingQueue<Long>> inputs = new ConcurrentHashMap<>();
    private final String target;
    private volatile boolean running = true;

    ContinuousAppendInput(String target) {
      this.target = target;
    }

    @Override
    public void run(SourceContext<Row> context) throws InterruptedException {
      var input = inputs.get(target);
      while (running) {
        Long value = input.poll(100, TimeUnit.MILLISECONDS);
        if (value != null) {
          synchronized (context.getCheckpointLock()) {
            context.collect(Row.of(value));
          }
        }
      }
    }

    @Override
    public void cancel() {
      running = false;
    }
  }

  private static final class ChangeRecoveryProbe {
    final int checkpointRows;
    final String failOn;
    final LinkedBlockingQueue<String> rows = new LinkedBlockingQueue<>();
    final CompletableFuture<Long> checkpoint = new CompletableFuture<>();
    final AtomicBoolean failed = new AtomicBoolean();

    ChangeRecoveryProbe(int checkpointRows, String failOn) {
      this.checkpointRows = checkpointRows;
      this.failOn = failOn;
    }
  }

  private static final class ChangeRecoverySink
      implements SinkFunction<Row>, CheckpointedFunction, CheckpointListener {
    static final Map<String, ChangeRecoveryProbe> probes = new ConcurrentHashMap<>();
    private final String id;
    private int rows;
    private long checkpoint = -1;

    ChangeRecoverySink(String id) {
      this.id = id;
    }

    @Override
    public void invoke(Row row, Context context) throws Exception {
      var probe = probes.get(id);
      String change = changeRecord(row);
      if (change.equals(probe.failOn) && probe.failed.compareAndSet(false, true)) {
        throw new IOException("Injected failure on MaxCompute change " + change);
      }
      rows++;
      probe.rows.add(change);
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) {
      if (rows >= probes.get(id).checkpointRows && checkpoint < 0) {
        checkpoint = context.getCheckpointId();
      }
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {}

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
      if (checkpoint >= 0 && checkpointId >= checkpoint) {
        probes.get(id).checkpoint.complete(checkpointId);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"false,cdc", "true,cdc", "false,append", "true,append"})
  void boundedChangeWindowPreservesBatchSqlSemantics(boolean timestamps, String mode)
      throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String source = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      sql(odps, "CREATE TABLE " + source
          + "(id BIGINT NOT NULL,payload STRING,quantity BIGINT,PRIMARY KEY(id))"
          + " PARTITIONED BY(ds STRING)"
          + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='west') PARTITION(ds='east')");
      for (boolean nativeRun : List.of(false, true)) {
        try (var storage = new MaxComputeBoundedChangeReadFixture(endpoint, source, mode)) {
          var tables = createSqlTables(false, nativeRun);
          tables.getConfig().set("parallelism.default", "1");
          String startTimestamp = "2026-01-01 00:00:00.123";
          String endTimestamp = "2026-01-02 00:00:00.456";
          String window = timestamps
              ? "'scan.incremental-between-timestamp'='" + startTimestamp + "," + endTimestamp + "'"
              : "'scan.incremental-between'='10,11'";
          tables.executeSql(
              "CREATE TABLE src(id BIGINT NOT NULL,payload STRING,quantity BIGINT,ds STRING,"
                  + "PRIMARY KEY(id) NOT ENFORCED) PARTITIONED BY(ds) WITH ("
                  + options(storage.endpoint(), source) + ",'scan.mode'='incremental',"
                  + "'scan.incremental.mode'='" + mode + "'," + window + ")");
          String raw = "SELECT id,quantity FROM src WHERE ds='west'";
          String filter = raw + " AND quantity>=10";
          String projected = "SELECT id,quantity+1 FROM src WHERE ds='west'";
          String aggregate = "SELECT SUM(id),SUM(quantity) FROM src WHERE ds='west'";
          for (String query : List.of(raw, filter, projected, aggregate)) {
            String plan = tables.explainSql(query);
            assertEquals(nativeRun, plan.contains("NativeConnectorSource"), plan);
          }
          var rawExpected = mode.equals("cdc")
              ? List.of("+I17:10", "-U17:10", "+U17:20", "-D17:20")
              : List.of("+I17:10", "+I17:20");
          var projectedExpected = mode.equals("cdc")
              ? List.of("+I17:11", "+I17:11", "+I17:21", "+I17:21")
              : List.of("+I17:11", "+I17:21");
          assertEquals(rawExpected, batchChanges(tables, raw));
          assertEquals(rawExpected, batchChanges(tables, filter));
          assertEquals(projectedExpected, batchChanges(tables, projected));
          assertEquals(List.of(mode.equals("cdc") ? "+I68:60" : "+I34:30"),
              batchChanges(tables, aggregate));
          assertEquals(4, storage.sessions.size());
          assertEquals(4, storage.dataRequests.size());
          for (var session : storage.sessions) {
            assertEquals("[\"id\",\"quantity\"]", session.getAsJsonArray("RequiredDataColumns").toString());
            var partitions = session.getAsJsonArray("RequiredPartitions");
            assertEquals(1, partitions.size());
            assertEquals("west", new PartitionSpec(partitions.get(0).getAsString()).get("ds"));
            var request = session.getAsJsonObject("IncrementalReadOptions");
            assertTrue(request.get("Mode").getAsString().equalsIgnoreCase(mode), request::toString);
            if (timestamps) {
              assertEquals(startTimestamp, request.get("StartTimeStamp").getAsString());
              assertEquals(endTimestamp, request.get("EndTimeStamp").getAsString());
              assertFalse(request.has("StartVersion") || request.has("EndVersion"), request::toString);
            } else {
              assertEquals(10, request.get("StartVersion").getAsInt());
              assertEquals(11, request.get("EndVersion").getAsInt());
            }
          }
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  private static List<String> batchChanges(TableEnvironment tables, String query) throws Exception {
    var observed = new ArrayList<String>();
    try (var rows = tables.executeSql(query).collect()) {
      while (rows.hasNext()) {
        observed.add(changeRecord(rows.next()));
      }
    }
    return observed;
  }

  @Test
  void uncachedTunnelAppendPreservesTheReleasedRowKindCheck() throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    var targets = new ArrayList<String>();
    try {
      sql(odps, "CREATE TABLE " + source
          + "(id BIGINT NOT NULL,quantity BIGINT,PRIMARY KEY(id))"
          + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      for (boolean nativeRun : List.of(false, true)) {
        try (var storage = new MaxComputeBoundedChangeReadFixture(endpoint, source, "cdc")) {
          var tables = createSqlTables(false, nativeRun);
          tables.getConfig().set("parallelism.default", "1");
          tables.executeSql(
              "CREATE TABLE src(id BIGINT NOT NULL,quantity BIGINT,PRIMARY KEY(id) NOT ENFORCED)"
                  + " WITH (" + options(storage.endpoint(), source) + ",'scan.mode'='incremental',"
                  + "'scan.incremental.mode'='cdc','scan.incremental-between'='10,11')");
          for (String alias : List.of("raw_changes", "projected_changes")) {
            String target = base + "_" + nativeRun + "_" + alias;
            sql(odps, "CREATE TABLE " + target + "(id BIGINT NOT NULL,quantity BIGINT)");
            targets.add(target);
            tables.executeSql(
                "CREATE TABLE " + alias + "(id BIGINT NOT NULL,quantity BIGINT) WITH ("
                    + options(endpoint, target)
                    + ",'sink.coordinator.enable'='true','sink.standalone.enable'='true',"
                    + "'insert.arrow-writer.enable'='true')");
          }
          String raw = "INSERT INTO raw_changes SELECT id,quantity FROM src";
          assertOdpsOperators(tables, raw, nativeRun);
          var failure =
              assertThrows(Exception.class, () -> tables.executeSql(raw).await(30, TimeUnit.SECONDS));
          assertTrue(ExceptionUtils.findThrowable(failure, UnsupportedOperationException.class)
              .isPresent(), failure.toString());
          assertEquals(List.of(), readback(odps, endpoint, base + "_" + nativeRun + "_raw_changes"));

          String projected = "INSERT INTO projected_changes SELECT id,quantity+1 FROM src";
          assertOdpsOperators(tables, projected, nativeRun);
          tables.executeSql(projected).await(30, TimeUnit.SECONDS);
          var tunnel = new TableTunnel(odps);
          tunnel.setEndpoint(endpoint);
          var download = tunnel.createDownloadSession(
              "test_project", base + "_" + nativeRun + "_projected_changes");
          var quantities = new ArrayList<Long>();
          try (var reader = download.openRecordReader(0, download.getRecordCount())) {
            for (var row = reader.read(); row != null; row = reader.read()) {
              assertEquals(17L, row.getBigint(0));
              quantities.add(row.getBigint(1));
            }
          }
          quantities.sort(Long::compare);
          assertEquals(List.of(11L, 11L, 21L, 21L), quantities);
        }
      }
    } finally {
      targets.add(source);
      for (String table : targets) sql(odps, "DROP TABLE IF EXISTS " + table);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void latestPartitionSqlRestoresTheNewPartitionWithoutReplayingRetiredRows(boolean nativeRun)
      throws Exception {
    long discoverySeconds = 30;
    String endpoint = endpoint();
    var odps = client(endpoint);
    String source = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      sql(odps, "CREATE TABLE " + source
          + "(id BIGINT NOT NULL,payload STRING,quantity BIGINT,PRIMARY KEY(id))"
          + " PARTITIONED BY(ds STRING)"
          + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='a')");
      try (var storage = new MaxComputeLatestPartitionReadFixture(endpoint, source)) {
        var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
        runtime.setParallelism(1);
        runtime.enableCheckpointing(200);
        runtime.setRestartStrategy(RestartStrategies.fixedDelayRestart(1, Time.milliseconds(100)));
        var tables = StreamTableEnvironment.create(runtime);
        if (nativeRun) NativePlanner.install(tables);
        tables.executeSql(
            "CREATE TABLE src(id BIGINT NOT NULL,payload STRING,quantity BIGINT,ds STRING,"
                + "PRIMARY KEY(id) NOT ENFORCED) PARTITIONED BY(ds) WITH ("
                + options(storage.endpoint(), source) + ",'scan.mode'='from-snapshot',"
                + "'scan.snapshot-version'='10','scan.incremental.mode'='cdc',"
                + "'scan.partition.latest'='true','scan.partition.ready-mode'='partition-visible',"
                + "'continuousDiscoveryInterval'='" + discoverySeconds + " s')");
        String query = "SELECT id,quantity+1 FROM src";
        String plan = tables.explainSql(query);
        assertEquals(nativeRun, plan.contains("NativeMaxComputeSource"), plan);
        if (nativeRun) {
          assertTrue(plan.contains("NativeCalc"), plan);
          assertFalse(plan.contains("RowDataToArrow"), plan);
        }
        var probe = new ChangeRecoveryProbe(5, "+I17:301");
        ChangeRecoverySink.probes.put(source, probe);
        JobClient job = null;
        try {
          tables.toChangelogStream(tables.sqlQuery(query))
              .addSink(new ChangeRecoverySink(source)).name("Observe latest MaxCompute partition");
          job = runtime.executeAsync("Recover latest MaxCompute partition");
          // The startup scan can finish after the reader becomes ready. The next discovery
          // tick then plans the first partition window.
          assertEquals(
              "+I17:11", probe.rows.poll(discoverySeconds + 15, TimeUnit.SECONDS),
              () -> "Storage probes=" + storage.probes.get() + ", windows=" + storage.windows
                  + ", reads=" + storage.dataRequests);
          sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='b')");
          sql(odps, "INSERT INTO " + source + " PARTITION(ds='a') VALUES (17,'late',99)");
          storage.advanceToSecondVersion();
          for (var expected : List.of("+I17:101", "-U17:101", "+U17:201", "-D17:201")) {
            assertEquals(expected, probe.rows.poll(40, TimeUnit.SECONDS));
          }
          probe.checkpoint.get(10, TimeUnit.SECONDS);
          storage.advanceToThirdVersion();
          assertEquals("+I17:301", probe.rows.poll(45, TimeUnit.SECONDS));
          assertTrue(probe.failed.get());
          assertNull(probe.rows.poll(250, TimeUnit.MILLISECONDS));
        } finally {
          try {
            if (job != null) cancelRunning(job);
          } finally {
            ChangeRecoverySink.probes.remove(source);
          }
        }
        assertTrue(storage.probes.get() >= 3);
        var windows = List.copyOf(storage.windows);
        assertTrue(windows.size() >= 3);
        for (int index = 0; index < windows.size(); index++) {
          var window = windows.get(index);
          assertEquals("[\"id\",\"quantity\"]", window.getAsJsonArray("RequiredDataColumns").toString());
          var partition = window.getAsJsonArray("RequiredPartitions");
          assertEquals(1, partition.size());
          assertEquals(index == 0 ? "a" : "b", new PartitionSpec(partition.get(0).getAsString()).get("ds"));
          var options = window.getAsJsonObject("IncrementalReadOptions");
          assertEquals(index < 2 ? 10 : 12, options.get("StartVersion").getAsInt());
          assertEquals(Math.min(11 + index, 13), options.get("EndVersion").getAsInt());
        }
        assertEquals(List.of("session_id=a-11", "session_id=b-12",
                "session_id=b-13", "session_id=b-13"),
            storage.dataRequests.stream().map(uri -> Arrays.stream(uri.getQuery().split("&"))
                .filter(param -> param.startsWith("session_id=")).findFirst().orElseThrow())
                .collect(java.util.stream.Collectors.toList()));
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  private static String changeRecord(Row row) {
    return row.getKind().shortString() + row.getField(0) + ":" + row.getField(1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void projectedBucketSnapshotFeedsAnArrowAppendSink(boolean streaming) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    String stock = base + "_stock";
    String accelerated = base + "_arrow";
    try {
      sql(odps, "CREATE TABLE " + source
          + "(id BIGINT NOT NULL,payload STRING,quantity BIGINT,PRIMARY KEY(id))"
          + " PARTITIONED BY(ds STRING)"
          + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='west') PARTITION(ds='east')");
      try (var storage = new MaxComputeBucketReadFixture(endpoint, source, "quantity")) {
        for (String target : List.of(stock, accelerated)) {
          boolean nativeRun = target.equals(accelerated);
          sql(odps, "CREATE TABLE " + target + "(val BIGINT)");
          var tables = createSqlTables(streaming, nativeRun);
          tables.getConfig().set("parallelism.default", "2");
          if (nativeRun && streaming) NativePlanner.install(tables);
          tables.executeSql(
              "CREATE TABLE src(id BIGINT NOT NULL,payload STRING,quantity BIGINT,ds STRING,"
                  + "bid INT METADATA FROM 'bucket_id' VIRTUAL,PRIMARY KEY(id) NOT ENFORCED)"
                  + " PARTITIONED BY(ds) WITH (" + options(storage.endpoint(), source)
                  + ",'scan.mode'='bounded','splitstrategy'='BUCKET')");
          tables.executeSql(
              "CREATE TABLE dst(val BIGINT) WITH (" + options(endpoint, target)
                  + ",'sink.coordinator.enable'='false')");
          String insert = "INSERT INTO dst SELECT quantity * 10 + bid FROM src WHERE ds='west'";
          assertOdpsOperators(tables, insert, nativeRun);
          tables.executeSql(insert).await(45, TimeUnit.SECONDS);
          assertEquals(List.of(103L, 203L, 302L, 402L), readback(odps, endpoint, target));
        }
        assertEquals(2, storage.sessions.size());
        for (var session : storage.sessions) {
          assertEquals("[\"quantity\"]", session.getAsJsonArray("RequiredDataColumns").toString());
          assertEquals("Bucket", session.getAsJsonObject("SplitOptions").get("SplitMode").getAsString());
          var partitions = session.getAsJsonArray("RequiredPartitions");
          assertEquals(1, partitions.size());
          assertEquals("west", new PartitionSpec(partitions.get(0).getAsString()).get("ds"));
        }
        assertEquals(4, storage.dataRequests.size());
        for (int index : List.of(0, 1)) {
          assertEquals(2, storage.dataRequests.stream()
              .filter(uri -> List.of(uri.getQuery().split("&")).contains("split_index=" + index))
              .count());
        }
      }
    } finally {
      for (String table : List.of(accelerated, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"true", "false"})
  void catalogTablesApplySqlOptionsAndKeepProjectionColumnar(boolean streaming, @TempDir Path conf)
      throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String stock = base + "_stock";
    String accelerated = base + "_arrow";
    Files.writeString(
        conf.resolve("odps.conf"),
        "odps.access.id=test-ak\nodps.access.key=test-sk\nodps.project.name=test_project\n"
            + "odps.end.point=" + endpoint + "\nodps.tunnel.end.point=" + endpoint + "\n");
    String enabledSetting = "streamfusion.maxcompute.enabled";
    String previousSetting = System.getProperty(enabledSetting);
    try {
      sql(odps, "CREATE TABLE " + source + "(payload STRING,id BIGINT) PARTITIONED BY (ds STRING)");
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='west') VALUES ('ignored',1),('wide',3)");
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='east') VALUES ('excluded',100)");
      for (String target : List.of(stock, accelerated)) {
        boolean nativeRun = target.equals(accelerated);
        System.setProperty(enabledSetting, Boolean.toString(nativeRun));
        sql(odps, "CREATE TABLE " + target + "(id BIGINT) PARTITIONED BY (ds STRING)");
        var tables = createSqlTables(streaming, nativeRun);
        tables.getConfig().set("parallelism.default", "2");
        tables.getConfig().set("table.dynamic-table-options.enabled", "true");
        if (nativeRun && streaming) NativePlanner.install(tables);
        tables.executeSql(
            "CREATE CATALOG warehouse WITH ('type'='maxcompute','default-database'='test_project',"
                + "'odps-conf-dir'='" + conf.toString().replace("'", "''") + "')");
        String write =
            "INSERT INTO warehouse.test_project." + target
                + " /*+ OPTIONS('sink.coordinator.enable'='false') */ "
                + "SELECT id+1,ds FROM warehouse.test_project." + source
                + " /*+ OPTIONS('scan.mode'='bounded','splitstrategy'='ROW_OFFSET') */ ";
        String insert = write + "WHERE ds='west'";
        assertOdpsOperators(tables, insert, nativeRun);
        tables.executeSql(insert).await(45, TimeUnit.SECONDS);
        assertEquals(List.of(2L, 4L), readback(odps, endpoint, target, "west"));
        if (!streaming) {
          tables.executeSql(write + "ORDER BY ds LIMIT 1").await(45, TimeUnit.SECONDS);
          assertEquals(List.of(101L), readback(odps, endpoint, target, "east"));
        }
      }
    } finally {
      if (previousSetting == null) System.clearProperty(enabledSetting);
      else System.setProperty(enabledSetting, previousSetting);
      for (String table : List.of(accelerated, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  private static TableEnvironment createSqlTables(boolean streaming, boolean nativeRun)
      throws IOException {
    if (nativeRun && !streaming) {
      return NativePlannerTestEnvironment.createBatch(new Configuration());
    }
    return TableEnvironment.create(
        streaming ? EnvironmentSettings.inStreamingMode() : EnvironmentSettings.inBatchMode());
  }

  private static void assertOdpsOperators(
      TableEnvironment tables, String insert, boolean nativeRun) {
    var planner = ((TableEnvironmentImpl) tables).getPlanner();
    var operation = (ModifyOperation) planner.getParser().parse(insert).get(0);
    var operators =
        planner.translate(List.of(operation)).stream()
            .flatMap(transform -> transform.getTransitivePredecessors().stream())
            .map(org.apache.flink.api.dag.Transformation::getName)
            .collect(java.util.stream.Collectors.toList());
    assertEquals(nativeRun, operators.contains("NativeMaxComputeSource"), operators.toString());
    assertEquals(
        nativeRun,
        operators.stream().anyMatch(name -> name.contains("NativeMaxComputeSink")),
        operators.toString());
    if (nativeRun) {
      assertFalse(
          operators.stream()
              .anyMatch(name -> name.contains("RowDataToArrow") || name.contains("ArrowToRowData")),
          operators.toString());
    }
  }

  @ParameterizedTest
  @CsvSource({
    "false,false,false", "true,false,false", "true,true,false",
    "false,false,true", "true,true,true"
  })
  void eventTimeWindowKeepsArrowFromProjectedSourceThroughSink(
      boolean onEvent, boolean fromHint, boolean aligned) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    String stock = base + "_stock";
    String accelerated = base + "_native";
    try {
      sql(odps, "CREATE TABLE " + source + "(k BIGINT,epoch_ms BIGINT,v BIGINT,payload STRING)");
      sql(odps, "INSERT INTO " + source + " VALUES "
          + "(1,100,10,'x'),(2,2200,300,'x'),(1,500,20,'x'),(1,1500,40,'x'),"
          + "(2,100,100,'x'),(2,2900,NULL,'x')");
      String query = "INSERT INTO dst SELECT k,MIN(epoch_ms),SUM(v),COUNT(*) "
          + "FROM TABLE(TUMBLE(TABLE " + (fromHint ? "timed" : "src")
          + ",DESCRIPTOR(rt),INTERVAL '1' SECOND)) "
          + "GROUP BY k,window_start,window_end";
      String alignmentOptions = !aligned ? "" :
          ",'scan.watermark.alignment.group'='" + base + "'"
              + ",'scan.watermark.alignment.max-drift'='5 s'"
              + ",'scan.watermark.alignment.update-interval'='20 ms'";
      var expected = onEvent
          ? List.of(List.of(1L, 100L, 10L, 1L), List.of(1L, 1500L, 40L, 1L),
              List.of(2L, 2200L, 300L, 2L))
          : List.of(List.of(1L, 100L, 30L, 2L), List.of(1L, 1500L, 40L, 1L),
              List.of(2L, 100L, 100L, 1L), List.of(2L, 2200L, 300L, 2L));
      for (String target : List.of(stock, accelerated)) {
        sql(odps, "CREATE TABLE " + target + "(k BIGINT,lo BIGINT,total BIGINT,n BIGINT)");
        var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
        runtime.setParallelism(onEvent ? 1 : 2);
        var tables = StreamTableEnvironment.create(runtime);
        tables.getConfig().set("table.optimizer.agg-phase-strategy", "TWO_PHASE");
        tables.getConfig().set("table.local-time-zone", "UTC");
        var planner = target.equals(accelerated) ? NativePlanner.install(tables) : null;
        tables.executeSql(
            "CREATE TABLE src(k BIGINT,epoch_ms BIGINT,v BIGINT,payload STRING,"
                + "rt AS TO_TIMESTAMP_LTZ(epoch_ms,3),"
                + "WATERMARK FOR rt AS rt - INTERVAL '" + (onEvent ? 1 : 10) + "' SECOND) WITH ("
                + options(endpoint, source)
                + ",'scan.mode'='bounded','splitstrategy'='ROW_OFFSET','splitbatchreadsize'='"
                + (onEvent ? 6 : 2) + "'"
                + (onEvent && !fromHint ? ",'scan.watermark.emit.strategy'='on-event'" : "")
                + (fromHint ? "" : alignmentOptions)
                + ")");
        if (fromHint) {
          tables.getConfig().set("table.dynamic-table-options.enabled", "true");
          tables.executeSql(
              "CREATE TEMPORARY VIEW timed AS SELECT * FROM src "
                  + "/*+ OPTIONS('scan.watermark.emit.strategy'='on-event'" + alignmentOptions
                  + ") */");
        }
        tables.executeSql(
            "CREATE TABLE dst(k BIGINT,lo BIGINT,total BIGINT,n BIGINT) WITH ("
                + options(endpoint, target)
                + ",'sink.coordinator.enable'='false')");
        if (planner != null) {
          String plan = tables.explainSql(query);
          assertArrowPlan(plan, planner.explainSummary());
          if (aligned) assertAlignment(tables, query, base);
          if (!onEvent) {
            assertTrue(plan.contains("NativeColumnarGlobalWindowAggregate"), plan);
            assertTrue(plan.contains("NativeColumnarExchange"), plan);
          }
        }
        tables.executeSql(query).await(45, TimeUnit.SECONDS);
        var tunnel = new TableTunnel(odps);
        tunnel.setEndpoint(endpoint);
        var session = tunnel.createDownloadSession("test_project", target);
        var actual = new ArrayList<List<Long>>();
        try (var reader = session.openRecordReader(0, session.getRecordCount())) {
          flink.connector.odps.com.aliyun.odps.data.Record row;
          while ((row = reader.read()) != null) {
            actual.add(List.of(row.getBigint(0), row.getBigint(1), row.getBigint(2), row.getBigint(3)));
          }
        }
        actual.sort(
            Comparator.comparing((List<Long> row) -> row.get(0)).thenComparing(row -> row.get(1)));
        assertEquals(expected, actual);
      }
    } finally {
      for (String table : List.of(accelerated, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  private static void assertAlignment(StreamTableEnvironment tables, String query, String group) {
    var planner = ((TableEnvironmentImpl) tables).getPlanner();
    var insert = (ModifyOperation) planner.getParser().parse(query).get(0);
    var source =
        (SourceTransformation<?, ?, ?>) planner.translate(List.of(insert)).stream()
            .flatMap(sink -> sink.getTransitivePredecessors().stream())
            .filter(node -> node.getName().equals("NativeMaxComputeSource"))
            .findFirst()
            .orElseThrow();
    var alignment = source.getWatermarkStrategy().getAlignmentParameters();
    assertTrue(alignment.isEnabled());
    assertEquals(group, alignment.getWatermarkGroup());
    assertEquals(5_000, alignment.getMaxAllowedWatermarkDrift());
    assertEquals(20, alignment.getUpdateInterval());
  }

  @Test
  void pushedUnorderedLimitKeepsTheGlobalLimitAcrossProjectedSplits() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String source = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,payload STRING) PARTITIONED BY(ds STRING)");
      sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='a') PARTITION(ds='b')");
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='a') VALUES "
          + "(1,'wide'),(2,'wide'),(3,'wide'),(4,'wide'),(5,'wide'),(6,'wide')");
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='b') VALUES "
          + "(7,'wide'),(8,'wide'),(9,'wide'),(10,'wide'),(11,'wide'),(12,'wide')");
      String ddl = "CREATE TABLE src(id BIGINT,payload STRING,ds STRING) PARTITIONED BY(ds) WITH ("
          + options(endpoint, source) + ",'scan.mode'='bounded','splitstrategy'='ROW_OFFSET')";
      String unordered = "SELECT id FROM src LIMIT 2";
      String ordered = "SELECT id FROM src ORDER BY id DESC LIMIT 2 OFFSET 1";
      for (boolean accelerated : List.of(false, true)) {
        var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
        runtime.setParallelism(2);
        var stream = StreamTableEnvironment.create(runtime);
        if (accelerated) NativePlanner.install(stream);
        stream.executeSql(ddl);
        if (accelerated) {
          String plan = stream.explainSql(unordered);
          assertTrue(plan.contains("NativeMaxComputeSource"), plan);
          assertTrue(plan.contains("splitRowLimit=[2]"), plan);
        }
        var selected = new java.util.HashSet<Long>();
        try (var rows = stream.executeSql(unordered).collect()) {
          while (rows.hasNext()) assertTrue(selected.add((Long) rows.next().getField(0)));
        }
        assertEquals(2, selected.size());
        assertTrue(selected.stream().allMatch(id -> id >= 1 && id <= 12));

        var config = new Configuration();
        config.setString("table.exec.resource.default-parallelism", "2");
        var batch = accelerated
            ? NativePlannerTestEnvironment.createBatch(config)
            : org.apache.flink.table.api.TableEnvironment.create(
                org.apache.flink.table.api.EnvironmentSettings.inBatchMode());
        batch.executeSql(ddl);
        var result = new ArrayList<Long>();
        try (var rows = batch.executeSql(ordered).collect()) {
          while (rows.hasNext()) result.add((Long) rows.next().getField(0));
        }
        assertEquals(List.of(11L, 10L), result);
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"BYTE_SIZE", "ROW_OFFSET"})
  void partitionAndMetadataOnlyProjectionsMatchStock(String splitStrategy) throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String source = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      sql(odps, "CREATE TABLE " + source + "(payload STRING,id BIGINT) PARTITIONED BY(ds STRING)");
      sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='a') PARTITION(ds='b')");
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='a') VALUES ('ignored',1)");
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='b') VALUES ('ignored',2)");
      var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
      runtime.setParallelism(1);
      var tables = StreamTableEnvironment.create(runtime);
      NativePlanner.install(tables);
      tables.executeSql(
          "CREATE TABLE src(payload STRING,id BIGINT,ds STRING) PARTITIONED BY(ds) WITH ("
              + options(endpoint, source)
              + ",'scan.mode'='bounded','splitstrategy'='" + splitStrategy + "')");
      String query = "SELECT ds FROM src";
      String plan = tables.explainSql(query);
      assertTrue(plan.contains("NativeMaxComputeSource"), plan);
      var actual = new ArrayList<String>();
      try (var rows = tables.executeSql(query).collect()) {
        while (rows.hasNext()) actual.add((String) rows.next().getField(0));
      }
      actual.sort(String::compareTo);
      assertEquals(List.of("a", "b"), actual);
      var metadata = new ArrayList<List<String>>();
      for (boolean accelerated : List.of(false, true)) {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var sql = StreamTableEnvironment.create(env);
        if (accelerated) NativePlanner.install(sql);
        sql.executeSql(
            "CREATE TABLE src(payload STRING,id BIGINT,ds STRING,"
                + "bid INT METADATA FROM 'bucket_id' VIRTUAL,"
                + "btime TIMESTAMP_LTZ(3) METADATA FROM 'bucket_time' VIRTUAL)"
                + " PARTITIONED BY(ds) WITH ("
                + options(endpoint, source)
                + ",'scan.mode'='bounded','splitstrategy'='" + splitStrategy + "')");
        String metadataQuery = "SELECT bid,btime FROM src";
        if (accelerated) {
          String metadataPlan = sql.explainSql(metadataQuery);
          assertTrue(metadataPlan.contains("NativeMaxComputeSource"), metadataPlan);
        }
        var values = new ArrayList<String>();
        try (var rows = sql.executeSql(metadataQuery).collect()) {
          while (rows.hasNext()) values.add(rows.next().toString());
        }
        values.sort(String::compareTo);
        metadata.add(values);
      }
      assertEquals(2, metadata.get(0).size());
      assertEquals(metadata.get(0), metadata.get(1));
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void partitionOnlySqlDeclarationProjectsOneWarehouseDataColumn() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String source = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      sql(odps, "CREATE TABLE " + source + "(payload STRING,id BIGINT) PARTITIONED BY(ds STRING)");
      sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='a') PARTITION(ds='b')");
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='a') VALUES ('first',1),('second',2)");
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='b') VALUES ('third',3)");
      String query = "SELECT ds FROM src";
      for (boolean accelerated : List.of(false, true)) {
        var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
        runtime.setParallelism(2);
        var tables = StreamTableEnvironment.create(runtime);
        if (accelerated) NativePlanner.install(tables);
        tables.executeSql(
            "CREATE TABLE src(ds STRING) PARTITIONED BY(ds) WITH ("
                + options(endpoint, source)
                + ",'scan.mode'='bounded','splitstrategy'='ROW_OFFSET')");
        if (accelerated) {
          String plan = tables.explainSql(query);
          assertTrue(plan.contains("NativeMaxComputeSource"), plan);
        }
        var actual = new ArrayList<String>();
        try (var rows = tables.executeSql(query).collect()) {
          while (rows.hasNext()) actual.add((String) rows.next().getField(0));
        }
        actual.sort(String::compareTo);
        assertEquals(List.of("a", "a", "b"), actual);
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  void overwriteIsRejectedBeforeChangingRows(boolean nativeRun, boolean partitioned)
      throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String target = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String warehousePartition = partitioned ? " PARTITIONED BY (ds STRING)" : "";
    String flinkPartition = partitioned ? " PARTITIONED BY (ds)" : "";
    String staticPartition = partitioned ? " PARTITION (ds='west')" : "";
    try {
      sql(odps, "CREATE TABLE " + target + "(id BIGINT)" + warehousePartition);
      sql(odps, "INSERT INTO " + target + staticPartition + " VALUES (7)");
      var tables = createSqlTables(false, nativeRun);
      tables.executeSql(
          "CREATE TABLE dst(id BIGINT" + (partitioned ? ",ds STRING" : "") + ")"
              + flinkPartition + " WITH (" + options(endpoint, target)
              + ",'sink.coordinator.enable'='true','insert.arrow-writer.enable'='true')");
      var failure =
          assertThrows(
              org.apache.flink.table.api.ValidationException.class,
              () -> tables.executeSql("INSERT OVERWRITE dst" + staticPartition + " VALUES (9)"));
      assertTrue(failure.getMessage().contains("SupportsOverwrite"), failure::toString);
      assertEquals(
          List.of(7L), readback(odps, endpoint, target, partitioned ? "west" : null));
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
    }
  }

  @Test
  void coordinatedArrowPlanningPreservesReleasedSinkValidation() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String target = "sf_" + UUID.randomUUID().toString().replace("-", "");
    try {
      sql(odps, "CREATE TABLE " + target + "(id BIGINT)");
      for (boolean nativeRun : List.of(false, true)) {
        var tables = StreamTableEnvironment.create(StreamExecutionEnvironment.getExecutionEnvironment());
        if (nativeRun) NativePlanner.install(tables);
        String coordinated =
            options(endpoint, target)
                + ",'sink.coordinator.enable'='true','insert.arrow-writer.enable'='true'";
        tables.executeSql(
            "CREATE TABLE grouped_dst(id BIGINT) WITH ("
                + coordinated
                + ",'sink.group-partition.enable'='true')");
        tables.executeSql("CREATE TABLE mismatched_dst(id STRING) WITH (" + coordinated + ")");
        assertAll(
            "native planner installed = " + nativeRun,
            () ->
                assertThrows(
                    org.apache.flink.odps.FlinkOdpsException.class,
                    () -> tables.explainSql("INSERT INTO grouped_dst VALUES (1)")),
            () -> {
              var mismatch =
                  assertThrows(
                      IllegalArgumentException.class,
                      () -> tables.explainSql("INSERT INTO mismatched_dst VALUES ('1')"));
              assertTrue(mismatch.getMessage().contains("Field types mismatch"), mismatch::toString);
            });
      }
      assertEquals(List.of(), readback(odps, endpoint, target));
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
    }
  }

  @Test
  void coordinatedStorageWritersKeepTheirReleasedOptions() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String keyed = base + "_keyed";
    try {
      sql(
          odps,
          "CREATE TABLE "
              + keyed
              + "(id BIGINT NOT NULL,v STRING, PRIMARY KEY(id)) PARTITIONED BY(ds STRING)"
              + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
      runtime.enableCheckpointing(500);
      var tables = StreamTableEnvironment.create(runtime);
      tables.getConfig().set("table.dynamic-table-options.enabled", "true");
      NativePlanner.install(tables);
      String keyedDdl = "(id BIGINT NOT NULL,v STRING,ds STRING,PRIMARY KEY(id) NOT ENFORCED)"
          + " PARTITIONED BY(ds) WITH (" + options(endpoint, keyed) + ",'sink.operation'='upsert'";
      tables.executeSql(
          "CREATE TABLE staged" + keyedDdl + ",'sink.coordinator.enable'='true','sink.parallelism'='1')");
      String staged = "INSERT INTO staged";
      String values = " PARTITION(ds='a') VALUES (1,'value')";
      String arrow = tables.explainSql(staged + values);
      assertTrue(arrow.contains("transport=[Checkpointed Storage]"), arrow);
      String deadline =
          tables.explainSql(staged + " /*+ OPTIONS('upsert.writer.max-retries'='1') */" + values);
      assertFalse(deadline.contains("NativeMaxComputeSink"), deadline);
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + keyed);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "TINYINT,-128,127,false",
    "SMALLINT,-32768,32767,false",
    "INT,-2147483648,2147483647,false",
    "BIGINT,-4294967296,4294967296,false",
    "BIGINT,-4294967296,4294967296,true"
  })
  void realtimeArrowWritesIntegerPartitionKeys(String type, long first, long second, boolean keyed)
      throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    String target = base + "_target";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT NOT NULL,v STRING,ds " + type + ")");
      sql(odps, "INSERT INTO " + source
          + " VALUES (1,'left'," + first + "),(2,'right'," + second + "),(3,'invalid',NULL)");
      sql(odps, "CREATE TABLE " + target + "(id BIGINT NOT NULL,v STRING"
          + (keyed ? ",PRIMARY KEY(id)" : "") + ") PARTITIONED BY(ds STRING)"
          + (keyed ? " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')" : ""));
      var stockWriters = new HashMap<String, Integer>();
      for (boolean nativeRun : List.of(false, true)) {
        try (var storage = new MaxComputeRealtimeWriteFixture(endpoint, target, type, keyed)) {
          var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
          // Keep the stock partition normalizer chained to its single reader.
          runtime.setParallelism(1);
          runtime.setRestartStrategy(RestartStrategies.noRestart());
          var tables = StreamTableEnvironment.create(runtime);
          var planner = nativeRun ? NativePlanner.install(tables) : null;
          tables.executeSql("CREATE TABLE src(id BIGINT NOT NULL,v STRING,ds " + type + ") WITH ("
              + options(endpoint, source) + ",'scan.mode'='bounded')");
          tables.executeSql("CREATE TABLE dst(id BIGINT NOT NULL,v STRING,ds " + type
              + (keyed ? ",PRIMARY KEY(id) NOT ENFORCED" : "") + ") PARTITIONED BY(ds) WITH ("
              + options(storage.endpoint(), target)
              + ",'sink.coordinator.enable'='false','sink.partition.default-value'='0'"
              + (keyed ? ",'sink.operation'='upsert','sink.parallelism'='2'" : "") + ")");
          String write = "INSERT INTO dst SELECT id,v,ds FROM src WHERE ds IS NOT NULL";
          String plan = tables.explainSql(write);
          if (nativeRun) assertArrowPlan(plan, planner.explainSummary());
          else assertFalse(plan.contains("NativeMaxCompute"), plan);
          tables.executeSql(write).await(45, TimeUnit.SECONDS);
          assertEquals(2, storage.mutations.size());
          assertEquals(Set.of(first + "/1:left", second + "/2:right"),
              storage.mutations.stream().map(row -> row.key() + ":" + row.value)
                  .collect(java.util.stream.Collectors.toSet()));
          for (var row : storage.mutations) {
            assertEquals(keyed ? 'U' : '\0', row.operation);
            if (nativeRun) assertEquals(stockWriters.get(row.key()), row.writer);
            else stockWriters.put(row.key(), row.writer);
          }
          if (type.equals("BIGINT") && !keyed) {
            storage.mutations.clear();
            String nullKey = "INSERT INTO dst SELECT id,v,ds FROM src WHERE ds IS NULL";
            var failure = assertThrows(Exception.class,
                () -> tables.executeSql(nullKey).await(45, TimeUnit.SECONDS));
            assertTrue(nativeRun
                ? ExceptionUtils.findThrowableWithMessage(failure, "string default to integer partition ds")
                    .isPresent()
                : ExceptionUtils.findThrowable(failure, ClassCastException.class).isPresent(),
                failure.toString());
            assertTrue(storage.mutations.isEmpty(), "A NULL integer partition reached Storage");
          }
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"CHAR(4)", "VARCHAR(4)"})
  void realtimeAppendClipsStringPartitionDefaultsToTheDeclaredWidth(String type) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    String stock = base + "_stock";
    String nativeTarget = base + "_arrow";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,ds " + type + ")");
      sql(odps, "INSERT INTO " + source + " VALUES (1,NULL),(2,''),(3,'defa'),(4,'keep')");
      for (String target : List.of(stock, nativeTarget)) {
        boolean nativeRun = target.equals(nativeTarget);
        sql(odps, "CREATE TABLE " + target + "(id BIGINT) PARTITIONED BY(ds STRING)");
        var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
        runtime.setParallelism(1);
        var tables = StreamTableEnvironment.create(runtime);
        var planner = nativeRun ? NativePlanner.install(tables) : null;
        tables.executeSql("CREATE TABLE src(id BIGINT,ds " + type + ") WITH ("
            + options(endpoint, source) + ",'scan.mode'='bounded')");
        tables.executeSql("CREATE TABLE dst(id BIGINT,ds " + type + ") PARTITIONED BY(ds) WITH ("
            + options(endpoint, target)
            + ",'sink.coordinator.enable'='false','sink.partition.default-value'='default-long')");
        String write = "INSERT INTO dst SELECT id,ds FROM src";
        String plan = tables.explainSql(write);
        if (nativeRun) assertArrowPlan(plan, planner.explainSummary());
        else assertFalse(plan.contains("NativeMaxCompute"), plan);
        tables.executeSql(write).await(45, TimeUnit.SECONDS);
        assertEquals(List.of(1L, 2L, 3L), readback(odps, endpoint, target, "defa"));
        assertEquals(List.of(4L), readback(odps, endpoint, target, "keep"));
        assertEquals(Set.of("defa", "keep"), odps.tables().get(target).getPartitions().stream()
            .map(partition -> partition.getPartitionSpec().get("ds"))
            .collect(java.util.stream.Collectors.toSet()));
      }
    } finally {
      for (String table : List.of(nativeTarget, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"static", "dynamic", "dynamic-shuffle"})
  void partitionedRealtimeArrowWritesMatchOnTheWire(String mode) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String target = "sf_" + UUID.randomUUID().toString().replace("-", "");
    boolean staticPartition = mode.equals("static");
    var inputs = new ArrayList<>(List.of(
        Row.ofKind(RowKind.INSERT, 1L, "first", "a"),
        Row.ofKind(RowKind.INSERT, 2L, "removed", "a"),
        Row.ofKind(RowKind.UPDATE_BEFORE, 1L, "first", "a"),
        Row.ofKind(RowKind.UPDATE_AFTER, 1L, "replacement", "a"),
        Row.ofKind(RowKind.DELETE, 2L, null, "a")));
    var expected = new HashMap<>(Map.of(
        "a/1", List.of("U:first", "U:replacement"), "a/2", List.of("U:removed", "D:null")));
    if (staticPartition) {
      expected.put("a/1", List.of("U:first", "D:first", "U:replacement"));
    } else {
      inputs.add(1, Row.ofKind(RowKind.INSERT, 1L, "other partition", "b"));
      inputs.add(Row.ofKind(RowKind.INSERT, 3L, "normalized", ""));
      inputs.add(Row.ofKind(RowKind.UPDATE_AFTER, 1L, null, "b"));
      inputs.add(Row.ofKind(RowKind.DELETE, 3L, null, ""));
      expected.put("b/1", List.of("U:other partition", "U:null"));
      expected.put("fallback/3", List.of("U:normalized", "D:null"));
    }
    try {
      sql(odps, "CREATE TABLE " + target
          + "(id BIGINT NOT NULL,v STRING,PRIMARY KEY(id)) PARTITIONED BY(ds STRING)"
          + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      sql(odps, "ALTER TABLE " + target + " ADD PARTITION(ds='a') PARTITION(ds='b')"
          + " PARTITION(ds='fallback')");
      var stockWriters = new HashMap<String, Integer>();
      for (boolean nativeRun : List.of(false, true)) {
        try (var storage = new MaxComputeRealtimeWriteFixture(endpoint, target)) {
          var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
          // The published stock normalizer can rebalance input before its PK shuffle.
          runtime.setParallelism(nativeRun ? 2 : 1);
          var tables = StreamTableEnvironment.create(runtime);
          if (nativeRun) NativePlanner.install(tables);
          var type = new RowTypeInfo(
              new org.apache.flink.api.common.typeinfo.TypeInformation<?>[] {
                Types.LONG, Types.STRING, Types.STRING}, new String[] {"id", "v", "ds"});
          var schema = Schema.newBuilder().column("id", DataTypes.BIGINT().notNull())
              .column("v", DataTypes.STRING()).column("ds", DataTypes.STRING().notNull());
          if (staticPartition) schema.primaryKey("id");
          else schema.primaryKey("id", "ds");
          tables.createTemporaryView("src", tables.fromChangelogStream(
              runtime.fromCollection(inputs, type).setParallelism(1), schema.build()));
          tables.executeSql(
              "CREATE TABLE dst(id BIGINT NOT NULL,v STRING,ds STRING,"
                  + "PRIMARY KEY(id,ds) NOT ENFORCED) PARTITIONED BY(ds) WITH ("
                  + options(storage.endpoint(), target)
                  + ",'sink.operation'='upsert','sink.coordinator.enable'='false',"
                  + "'sink.parallelism'='2','insert.arrow-writer.batch-size'='2',"
                  + "'sink.partition.default-value'='fallback','sink.dynamic-shuffle.enable'='"
                  + mode.equals("dynamic-shuffle") + "')");
          String write = staticPartition
              ? "INSERT INTO dst PARTITION(ds='a') SELECT id,v FROM src"
              : "INSERT INTO dst SELECT id,v,ds FROM src";
          String plan = tables.explainSql(write);
          assertEquals(nativeRun, plan.contains("NativeMaxComputeSink"), plan);
          tables.executeSql(write).await(45, TimeUnit.SECONDS);

          var actual = new HashMap<String, List<String>>();
          var writers = new HashMap<String, Integer>();
          for (var mutation : storage.mutations) {
            actual.computeIfAbsent(mutation.key(), ignored -> new ArrayList<>())
                .add(mutation.operation + ":" + mutation.value);
            assertEquals(mutation.writer, writers.computeIfAbsent(
                mutation.key(), ignored -> mutation.writer), mutation.key());
          }
          assertEquals(expected, actual);
          if (nativeRun) assertEquals(stockWriters, writers);
          else stockWriters.putAll(writers);
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
    }
  }

  @Test
  void partitionedRealtimeSinkKeepsArrowFromABoundedScan() throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    String target = base + "_target";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT NOT NULL,v STRING,ds STRING)");
      sql(odps, "INSERT INTO " + source + " VALUES (1,'west','a'),(1,'east','b'),(2,NULL,'b')");
      sql(odps, "CREATE TABLE " + target
          + "(id BIGINT NOT NULL,v STRING,PRIMARY KEY(id)) PARTITIONED BY(ds STRING)"
          + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      for (boolean streaming : List.of(false, true)) {
        try (var storage = new MaxComputeRealtimeWriteFixture(endpoint, target)) {
          var tables = createSqlTables(streaming, true);
          tables.getConfig().set("parallelism.default", "2");
          if (streaming) NativePlanner.install(tables);
          tables.executeSql("CREATE TABLE src(id BIGINT NOT NULL,v STRING,ds STRING) WITH ("
              + options(endpoint, source) + ",'scan.mode'='bounded')");
          tables.executeSql("CREATE TABLE dst(id BIGINT NOT NULL,v STRING,ds STRING,"
              + "PRIMARY KEY(id,ds) NOT ENFORCED) PARTITIONED BY(ds) WITH ("
              + options(storage.endpoint(), target)
              + ",'sink.coordinator.enable'='false','sink.operation'='upsert','sink.parallelism'='2')");
          String write = "INSERT INTO dst SELECT id,v,ds FROM src";
          assertOdpsOperators(tables, write, true);
          tables.executeSql(write).await(45, TimeUnit.SECONDS);
          assertEquals(3, storage.mutations.size());
          assertEquals(Set.of("a/1:U:west", "b/1:U:east", "b/2:U:null"),
              storage.mutations.stream().map(row -> row.key() + ":" + row.operation + ":" + row.value)
                  .collect(java.util.stream.Collectors.toSet()));
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void coordinatedUpsertKeepsItsWriterWithInsertAndDataStreamSettings(@TempDir Path directory)
      throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,v STRING,unused BIGINT)");
      sql(odps, "INSERT INTO " + source + " VALUES (1,'updated',9),(2,'new',8)");
      for (boolean cached : List.of(false, true)) {
        for (boolean nativeRun : List.of(false, true)) {
          String target = base + (cached ? "_cached" : "_memory") + (nativeRun ? "_arrow" : "_stock");
          try {
            sql(
                odps,
                "CREATE TABLE " + target + "(id BIGINT NOT NULL,v STRING,PRIMARY KEY(id))"
                    + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
            sql(odps, "INSERT INTO " + target + " VALUES (1,'old'),(3,'keep')");
            var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
            runtime.setParallelism(1);
            runtime.enableCheckpointing(60_000);
            var tables = StreamTableEnvironment.create(runtime);
            var planner = nativeRun ? NativePlanner.install(tables) : null;
            tables.executeSql(
                "CREATE TABLE src(id BIGINT,v STRING,unused BIGINT) WITH ("
                    + options(endpoint, source)
                    + ",'scan.mode'='bounded')");
            tables.executeSql(
                "CREATE TABLE dst(id BIGINT NOT NULL,v STRING,PRIMARY KEY(id) NOT ENFORCED) WITH ("
                    + options(endpoint, target)
                    + ",'sink.coordinator.enable'='true','sink.operation'='upsert',"
                    + "'sink.parallelism'='1','sink.standalone.enable'='true',"
                    + "'insert.streaming-tunnel.enable'='true','sink.commit.async.enable'='true',"
                    + "'sink.partition.assigner.class'='example.UnavailablePartitionAssigner',"
                    + "'upsert.write.bucket.num'='1'"
                    + (cached ? upsertSpillOptions(directory.resolve(target), 1)
                        + ",'sink.file-cached.writer.num'='1'" : "")
                    + ")");
            String insert = "INSERT INTO dst SELECT id,v FROM src";
            if (planner != null) {
              String plan = tables.explainSql(insert);
              assertArrowPlan(plan, planner.explainSummary());
              assertTrue(plan.contains("transport=[Checkpointed Storage]"), plan);
              assertEquals(cached, plan.contains("fileCached=[true]"), plan);
            }
            tables.executeSql(insert).await(40, TimeUnit.SECONDS);
            assertEquals(List.of("1:updated", "2:new", "3:keep"), readKeyValues(odps, endpoint, target));
            if (cached && nativeRun) assertSpillClean(directory.resolve(target));
          } finally {
            sql(odps, "DROP TABLE IF EXISTS " + target);
          }
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @ParameterizedTest
  @CsvSource({"false,1,false", "false,2,false", "true,1,true"})
  void coordinatedUpsertReplacesOmittedColumns(
      boolean streaming, int writers, boolean cached, @TempDir Path spill) throws Exception {
    String endpoint = endpoint();
    var odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_src";
    String stock = base + "_stock";
    String arrow = base + "_arrow";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,qty BIGINT)");
      sql(odps, "INSERT INTO " + source + " VALUES (1,70),(2,80)");
      var tunnel = new TableTunnel(odps);
      tunnel.setEndpoint(endpoint);
      for (String target : List.of(stock, arrow)) {
        boolean nativeRun = target.equals(arrow);
        sql(odps, "CREATE TABLE " + target
            + "(id BIGINT NOT NULL,note STRING,qty BIGINT,tags ARRAY<BIGINT>,PRIMARY KEY(id))"
            + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
        sql(odps, "INSERT INTO " + target
            + " VALUES (1,'old',7,ARRAY(19)),(3,'keep',4,ARRAY(31))");
        TableEnvironment tables;
        if (streaming) {
          var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
          runtime.setParallelism(writers);
          runtime.enableCheckpointing(60_000);
          var stream = StreamTableEnvironment.create(runtime);
          if (nativeRun) NativePlanner.install(stream);
          tables = stream;
        } else {
          tables = createSqlTables(false, nativeRun);
          tables.getConfig().set("parallelism.default", Integer.toString(writers));
        }
        tables.executeSql("CREATE TABLE src(id BIGINT NOT NULL,qty BIGINT) WITH ("
            + options(endpoint, source) + ",'scan.mode'='bounded')");
        tables.executeSql("CREATE TABLE dst(id BIGINT NOT NULL,qty BIGINT,"
            + "PRIMARY KEY(id) NOT ENFORCED) WITH (" + options(endpoint, target)
            + ",'sink.operation'='upsert','sink.parallelism'='" + writers + "'"
            + (cached ? upsertSpillOptions(spill.resolve(target), 1)
                + ",'sink.file-cached.writer.num'='1'" : "")
            + ")");
        String query = "INSERT INTO dst SELECT id,qty FROM src";
        assertOdpsOperators(tables, query, nativeRun);
        tables.executeSql(query).await(45, TimeUnit.SECONDS);

        var actual = new HashMap<Long, Row>();
        var session = tunnel.createDownloadSession("test_project", target);
        try (var reader = session.openRecordReader(0, session.getRecordCount())) {
          flink.connector.odps.com.aliyun.odps.data.Record row;
          while ((row = reader.read()) != null) {
            var previous = actual.put(
                row.getBigint(0), Row.of(row.getString(1), row.getBigint(2), row.get(3)));
            assertNull(previous);
          }
        }
        assertEquals(Map.of(
            1L, Row.of(null, 70L, null),
            2L, Row.of(null, 80L, null),
            3L, Row.of("keep", 4L, List.of(31L))), actual);
        if (cached && nativeRun) assertSpillClean(spill.resolve(target));
      }
    } finally {
      for (String table : List.of(arrow, stock, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
    }
  }

  @Test
  void checkpointedArrowUpsertCommitsStaticAndGroupedPartitions() throws Exception {
    checkLocalUpsert(null);
  }

  @Test
  void fileCachedUpsertCommitsStaticAndGroupedPartitions(@TempDir Path spill) throws Exception {
    checkLocalUpsert(spill);
    assertSpillClean(spill);
  }

  private static void checkLocalUpsert(Path spill) throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,v STRING,ds STRING)");
      sql(odps, "INSERT INTO " + source + " VALUES (1,'replace','a'),(2,'new','b')");
      for (boolean grouped : List.of(false, true)) {
        String target = base + (grouped ? "_grouped" : "_static");
        String fault = "/__test/faults/" + target;
        try {
          sql(
              odps,
              "CREATE TABLE " + target + "(id BIGINT NOT NULL,v STRING, PRIMARY KEY(id))"
                  + " PARTITIONED BY(ds STRING)"
                  + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
          sql(odps, "ALTER TABLE " + target + " ADD PARTITION(ds='a')");
          sql(odps, "INSERT INTO " + target + " PARTITION(ds='a') VALUES (1,'old'),(3,'keep')");
          control(
              endpoint,
              fault,
              "PUT",
              "{\"match\":{\"plane\":\"storage\",\"object\":\"write\",\"action\":\"commit\","
                  + "\"project\":\"test_project\",\"table\":\"" + target + "\"},"
                  + "\"effect\":{\"type\":\"lost_ack\"},\"times\":1,\"ttl_seconds\":60}");
          var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
          runtime.setParallelism(grouped ? 2 : 1);
          runtime.enableCheckpointing(150);
          var tables = StreamTableEnvironment.create(runtime);
          var planner = NativePlanner.install(tables);
          tables.executeSql(
              "CREATE TABLE src(id BIGINT,v STRING,ds STRING) WITH ("
                  + options(endpoint, source)
                  + ",'scan.mode'='bounded','splitbatchreadsize'='1')");
          tables.executeSql(
              "CREATE TABLE dst(id BIGINT NOT NULL,v STRING,ds STRING,PRIMARY KEY(id) NOT ENFORCED)"
                  + " PARTITIONED BY(ds) WITH ("
                  + options(endpoint, target)
                  + ",'sink.coordinator.enable'='true','sink.operation'='upsert',"
                  + (grouped
                      ? "'sink.group-partition.enable'='true','sink.parallelism'='2',"
                          + "'sink.dynamic-partition.limit'='1'"
                      : "'sink.parallelism'='1'")
                  + (spill == null ? "" : upsertSpillOptions(spill, 1))
                  + ")");
          String query = grouped
              ? "INSERT INTO dst SELECT id,v,ds FROM src"
              : "INSERT INTO dst PARTITION(ds='a') SELECT id,v FROM src WHERE ds='a'";
          String plan = tables.explainSql(query);
          assertArrowPlan(plan, planner.explainSummary());
          assertTrue(plan.contains("transport=[Checkpointed Storage]"), plan);
          if (spill != null) assertTrue(plan.contains("fileCached=[true]"), plan);
          tables.executeSql(query).await(60, TimeUnit.SECONDS);
          assertEquals(List.of("1:replace", "3:keep"), readKeyValues(odps, endpoint, target, "a"));
          if (grouped) {
            assertEquals(List.of("2:new"), readKeyValues(odps, endpoint, target, "b"));
          }
          assertEquals(
              1,
              JsonParser.parseString(control(endpoint, fault, "GET", null))
                  .getAsJsonObject().get("hits").getAsInt());
        } finally {
          control(endpoint, fault, "DELETE", null);
          sql(odps, "DROP TABLE IF EXISTS " + target);
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void coordinatedUpsertRejectsDynamicPartitionsBeyondTheConfiguredLimit() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,v STRING,ds STRING)");
      sql(odps, "INSERT INTO " + source + " VALUES (1,'left','a'),(2,'right','b')");
      for (String mode : List.of("stock", "local", "batch", "streaming")) {
        String target = base + "_" + mode;
        try {
          sql(
              odps,
              "CREATE TABLE " + target + "(id BIGINT NOT NULL,v STRING,PRIMARY KEY(id))"
                  + " PARTITIONED BY(ds STRING)"
                  + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
          sql(odps, "ALTER TABLE " + target + " ADD PARTITION(ds='a') PARTITION(ds='b')");
          boolean shared = mode.equals("batch") || mode.equals("streaming");
          int writers = shared ? 2 : 1;
          org.apache.flink.table.api.TableEnvironment tables;
          if (mode.equals("batch")) {
            var config = new Configuration();
            config.setString("table.exec.resource.default-parallelism", "2");
            tables = NativePlannerTestEnvironment.createBatch(config);
          } else {
            var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
            runtime.setParallelism(writers);
            runtime.setRestartStrategy(RestartStrategies.noRestart());
            if (shared) runtime.enableCheckpointing(60_000);
            var streamTables = StreamTableEnvironment.create(runtime);
            if (!mode.equals("stock")) NativePlanner.install(streamTables);
            tables = streamTables;
          }
          tables.executeSql(
              "CREATE TABLE src(id BIGINT,v STRING,ds STRING) WITH ("
                  + options(endpoint, source)
                  + ",'scan.mode'='bounded')");
          tables.executeSql(
              "CREATE TABLE dst(id BIGINT NOT NULL,v STRING,ds STRING,PRIMARY KEY(id) NOT ENFORCED)"
                  + " PARTITIONED BY(ds) WITH ("
                  + options(endpoint, target)
                  + ",'sink.coordinator.enable'='true','sink.operation'='upsert',"
                  + "'sink.dynamic-partition.limit'='1','sink.parallelism'='" + writers + "')");
          String insert = "INSERT INTO dst SELECT id,v,ds FROM src";
          String plan = tables.explainSql(insert);
          if (mode.equals("batch")) {
            assertTrue(plan.contains("NativeConnectorSink"), plan);
          } else if (!mode.equals("stock")) {
            assertTrue(plan.contains("NativeMaxComputeSink"), plan);
            assertEquals(shared, plan.contains("sharedSessions=[true]"), plan);
          }
          var failure =
              assertThrows(Exception.class, () -> tables.executeSql(insert).await(20, TimeUnit.SECONDS));
          assertTrue(
              ExceptionUtils.findThrowableWithMessage(failure, "Dynamic partition limit: 1")
                  .isPresent(),
              () -> mode + " did not reject the extra partition: "
                  + ExceptionUtils.stringifyException(failure));
          assertEquals(List.of(), readKeyValues(odps, endpoint, target, "a"));
          assertEquals(List.of(), readKeyValues(odps, endpoint, target, "b"));
        } finally {
          sql(odps, "DROP TABLE IF EXISTS " + target);
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void batchUpsertSharesOneCommitAcrossBucketWriters() throws Exception {
    checkSharedUpsert(false, false, false, List.of(false, true));
  }

  @Test
  void batchUpsertRecoversOneFailedWriterAttempt() throws Exception {
    checkSharedUpsert(true, false, false, List.of(false));
  }

  @Test
  void streamingUpsertSharesSessionAcrossStaticPartitionWriters() throws Exception {
    checkSharedUpsert(false, true, false, List.of(false));
  }

  @Test
  void streamingUpsertSharesSessionAcrossDynamicPartitionWriters() throws Exception {
    checkSharedUpsert(false, true, false, List.of(true));
  }

  @Test
  void streamingUpsertMovesArrowBetweenOdpsAndUnalignedWriters() throws Exception {
    checkSharedUpsert(false, true, true, List.of(false, true));
  }

  @Test
  void atLeastOnceUpsertSharesStorageSessions() throws Exception {
    checkSharedUpsert(false, true, false, List.of(false, true), null, CheckpointingMode.AT_LEAST_ONCE);
    checkSharedUpsert(false, true, false, List.of(true), null, CheckpointingMode.AT_LEAST_ONCE, 2);
  }

  @Test
  void atLeastOnceUpsertRestoresWithLateDynamicPartitions() throws Exception {
    checkStreamingUpsertRecovery(true, null, CheckpointingMode.AT_LEAST_ONCE);
  }

  @Test
  void streamingUpsertRestoresAfterPublishingEarlierCheckpoints() throws Exception {
    checkStreamingUpsertRecovery(false, null, CheckpointingMode.EXACTLY_ONCE);
  }

  @Test
  void streamingUpsertRestoresWithLateDynamicPartitions() throws Exception {
    checkStreamingUpsertRecovery(true, null, CheckpointingMode.EXACTLY_ONCE);
  }

  @Test
  void fileCachedUpsertRestoresFailedCheckpoint(@TempDir Path spill) throws Exception {
    checkStreamingUpsertRecovery(true, spill, CheckpointingMode.EXACTLY_ONCE);
    assertSpillClean(spill);
  }

  private static void checkStreamingUpsertRecovery(
      boolean dynamic, Path spill, CheckpointingMode checkpointMode) throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String target = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String commitFault = "/__test/faults/" + target + "_commit";
    String writeFault = "/__test/faults/" + target + "_write";
    String sessionFault = "/__test/faults/" + target + "_session";
    JobClient job = null;
    boolean completed = false;
    try {
      sql(
          odps,
          "CREATE TABLE " + target + "(id BIGINT NOT NULL,v STRING,PRIMARY KEY(id))"
              + (dynamic ? " PARTITIONED BY(ds STRING)" : "")
              + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      String match = "\"plane\":\"storage\",\"object\":\"write\",\"project\":\"test_project\",\"table\":\"" + target + "\"";
      control(
          endpoint,
          commitFault,
          "PUT",
          "{\"match\":{" + match + ",\"action\":\"commit\"},"
              + "\"effect\":{\"type\":\"delay\",\"delay_ms\":1},\"times\":100,\"ttl_seconds\":60}");
      if (dynamic) {
        control(
            endpoint,
            sessionFault,
            "PUT",
            "{\"match\":{" + match + ",\"action\":\"create_session\"},"
                + "\"effect\":{\"type\":\"delay\",\"delay_ms\":550},\"times\":2,\"ttl_seconds\":60}");
      }
      var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
      runtime.setParallelism(2);
      runtime.enableCheckpointing(250, checkpointMode);
      if (checkpointMode == CheckpointingMode.AT_LEAST_ONCE) {
        runtime.getCheckpointConfig().setMaxConcurrentCheckpoints(2);
      }
      runtime.setRestartStrategy(RestartStrategies.fixedDelayRestart(1, Time.milliseconds(25)));
      var tables = StreamTableEnvironment.create(runtime);
      NativePlanner.install(tables);
      int rows = 56;
      var input = runtime.fromSequence(1, rows)
          .map(id -> {
            Thread.sleep(170);
            return Row.of(id, Long.toString(id), latePartition(id) ? "late" : "early");
          })
          .returns(Types.ROW_NAMED(
              new String[] {"id", "v", "ds"}, Types.LONG, Types.STRING, Types.STRING));
      tables.createTemporaryView("src", tables.fromDataStream(input));
      tables.executeSql(
          "CREATE TABLE dst(id BIGINT NOT NULL,v STRING,"
              + (dynamic ? "ds STRING," : "")
              + "PRIMARY KEY(id) NOT ENFORCED)"
              + (dynamic ? " PARTITIONED BY(ds)" : "")
              + " WITH (" + options(endpoint, target)
              + ",'sink.coordinator.enable'='true','sink.operation'='upsert','sink.parallelism'='2'"
              + (spill == null ? "" : upsertSpillOptions(spill, 0)) + ")");
      String query = "INSERT INTO dst SELECT id,v" + (dynamic ? ",ds" : "") + " FROM src";
      String plan = tables.explainSql(query);
      assertTrue(plan.contains("sharedSessions=[true]"), plan);
      if (spill != null) assertTrue(plan.contains("fileCached=[true]"), plan);
      var result = tables.executeSql(query);
      job = result.getJobClient().orElseThrow();
      long stop = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      boolean spilled = false;
      while (faultHits(endpoint, commitFault) < 2 && System.nanoTime() < stop) {
        if (spill != null && !spilled) spilled = hasSpillFiles(spill);
        Thread.sleep(50);
      }
      if (spill != null) assertTrue(spilled, "Expected Arrow spill before checkpoint publication");
      assertTrue(faultHits(endpoint, commitFault) >= 2, "Streaming checkpoint commits did not start");
      var published = readKeyValues(odps, endpoint, target, dynamic ? "early" : null);
      assertTrue(!published.isEmpty() && published.size() < rows,
          "The first checkpoints must publish rows during input");
      control(
          endpoint,
          writeFault,
          "PUT",
          "{\"match\":{" + match + ",\"action\":\"write\"},"
              + "\"effect\":{\"type\":\"http_error\",\"status\":400,"
              + "\"code\":\"InvalidData\"},\"times\":1,\"ttl_seconds\":60}");
      result.await(45, TimeUnit.SECONDS);
      completed = true;
      assertEquals(1, faultHits(endpoint, writeFault));
      var expected = new ArrayList<String>();
      var late = new ArrayList<String>();
      for (int i = 1; i <= rows; i++) {
        (dynamic && latePartition(i) ? late : expected).add(i + ":" + i);
      }
      expected.sort(String::compareTo);
      assertEquals(expected, readKeyValues(odps, endpoint, target, dynamic ? "early" : null));
      if (dynamic) {
        assertEquals(2, faultHits(endpoint, sessionFault));
        late.sort(String::compareTo);
        assertEquals(late, readKeyValues(odps, endpoint, target, "late"));
      }
    } finally {
      if (job != null && !completed) cancelRunning(job);
      if (dynamic) control(endpoint, sessionFault, "DELETE", null);
      control(endpoint, commitFault, "DELETE", null);
      control(endpoint, writeFault, "DELETE", null);
      sql(odps, "DROP TABLE IF EXISTS " + target);
    }
  }

  @Test
  void streamingUpsertRestoresArrowChannelState(@TempDir Path checkpoints) throws Exception {
    checkUnalignedUpsertRecovery(checkpoints, null);
  }

  @Test
  void fileCachedUpsertRestoresArrowChannelState(@TempDir Path checkpoints) throws Exception {
    var spill = checkpoints.resolve("spill");
    checkUnalignedUpsertRecovery(checkpoints, spill);
    assertSpillClean(spill);
  }

  private void checkUnalignedUpsertRecovery(Path checkpoints, Path spill) throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String target = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String delay = "/__test/faults/" + target + "_session";
    JobClient original = null;
    JobClient restored = null;
    try {
      sql(odps, "CREATE TABLE " + target
          + "(id BIGINT NOT NULL,v STRING,PRIMARY KEY(id)) PARTITIONED BY(ds STRING)"
          + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      control(endpoint, delay, "PUT",
          "{\"match\":{\"plane\":\"storage\",\"object\":\"write\",\"action\":\"create_session\","
              + "\"project\":\"test_project\",\"table\":\"" + target + "\"},"
              + "\"effect\":{\"type\":\"delay\",\"delay_ms\":900},\"times\":1,\"ttl_seconds\":60}");
      int rows = 640;
      var result = submitUnalignedUpsert(endpoint, target, checkpoints, null, rows, spill);
      original = result.getJobClient().orElseThrow();
      Path jobCheckpoints = checkpoints.resolve(original.getJobID().toHexString());
      long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      Path checkpoint = null;
      while (checkpoint == null && System.nanoTime() < limit) {
        if (faultHits(endpoint, delay) == 1) checkpoint = checkpointWithChannelState(jobCheckpoints);
        if (checkpoint == null) Thread.sleep(50);
      }
      assertEquals(1, faultHits(endpoint, delay), "Expected a Storage session delay");
      assertNotNull(checkpoint, "Expected a completed checkpoint with in-flight batches");
      original.cancel().get(15, TimeUnit.SECONDS);
      original = null;
      assertTrue(Files.isRegularFile(checkpoint), "The selected checkpoint must survive cancellation");
      var resumed = submitUnalignedUpsert(endpoint, target, checkpoints, checkpoint, rows, spill);
      restored = resumed.getJobClient().orElseThrow();
      resumed.await(45, TimeUnit.SECONDS);
      long sourceRows = (Long) restored.getAccumulators().get(10, TimeUnit.SECONDS)
          .get(CheckpointInput.ROWS_ACCUMULATOR);
      restored = null;
      assertTrue(sourceRows > 0 && sourceRows < rows,
          "Expected the source to resume at its checkpointed offset, but generated " + sourceRows);
      for (String partition : List.of("early", "late")) {
        var expected = new ArrayList<String>();
        for (long id = 1; id <= rows; id++) {
          if (partition.equals(checkpointPartition(id, rows))) expected.add(id + ":" + checkpointValue(id));
        }
        expected.sort(String::compareTo);
        assertEquals(expected, readKeyValues(odps, endpoint, target, partition));
      }
    } finally {
      if (original != null) cancelRunning(original);
      if (restored != null) cancelRunning(restored);
      control(endpoint, delay, "DELETE", null);
      sql(odps, "DROP TABLE IF EXISTS " + target);
    }
  }

  private static Path checkpointWithChannelState(Path jobCheckpoints) throws IOException {
    if (!Files.isDirectory(jobCheckpoints)) return null;
    try (var files = Files.list(jobCheckpoints)) {
      var retained =
          files.filter(path -> path.getFileName().toString().startsWith("chk-"))
              .sorted(
                  Comparator.comparingLong(
                          (Path path) -> Long.parseLong(path.getFileName().toString().substring(4)))
                      .reversed())
              .collect(java.util.stream.Collectors.toList());
      for (Path directory : retained) {
        Path file = directory.resolve("_metadata");
        try (var input = new DataInputStream(Files.newInputStream(file))) {
          var metadata = Checkpoints.loadCheckpointMetadata(
              input, MaxComputeSqlIT.class.getClassLoader(), file.toUri().toString());
          if (metadata.getOperatorStates().stream()
              .flatMap(state -> state.getSubtaskStates().values().stream())
              .anyMatch(state -> state.getInputChannelState().getStateSize() > 0
                  || state.getResultSubpartitionState().getStateSize() > 0)) {
            return file;
          }
        } catch (NoSuchFileException ignored) {
          // A newer checkpoint can still be finalizing or can subsume an older one.
        }
      }
      return null;
    }
  }

  private static void cancelRunning(JobClient job) throws Exception {
    try {
      if (!job.getJobStatus().get(10, TimeUnit.SECONDS).isGloballyTerminalState()) {
        job.cancel().get(10, TimeUnit.SECONDS);
      }
    } catch (IllegalStateException miniClusterClosed) {
      // The job client closes its local MiniCluster when the job terminates.
    }
  }

  private static TableResult submitUnalignedUpsert(
      String endpoint, String target, Path storage, Path checkpoint, int rows, Path spill) {
    var configuration = new Configuration();
    configuration.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 4);
    if (checkpoint != null) {
      configuration.set(SavepointConfigOptions.SAVEPOINT_PATH, checkpoint.toUri().toString());
    }
    var runtime = StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    runtime.setParallelism(2);
    runtime.enableCheckpointing(200);
    runtime.getCheckpointConfig().enableUnalignedCheckpoints();
    runtime.getCheckpointConfig().setMinPauseBetweenCheckpoints(200);
    runtime.getCheckpointConfig().setCheckpointStorage(storage.toUri());
    runtime.getCheckpointConfig().enableExternalizedCheckpoints(
        CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
    var tables = StreamTableEnvironment.create(runtime);
    NativePlanner.install(tables);
    var input = runtime.fromSequence(1, rows)
        .map(new CheckpointInput(rows))
        .returns(Types.ROW_NAMED(
            new String[] {"id", "v", "ds"}, Types.LONG, Types.STRING, Types.STRING));
    tables.createTemporaryView("src", tables.fromDataStream(input));
    tables.executeSql(
        "CREATE TABLE dst(id BIGINT NOT NULL,v STRING,ds STRING,PRIMARY KEY(id) NOT ENFORCED)"
            + " PARTITIONED BY(ds) WITH (" + options(endpoint, target)
            + ",'sink.coordinator.enable'='true','sink.operation'='upsert','sink.parallelism'='2'"
            + (spill == null ? "" : upsertSpillOptions(spill, 1)
                + ",'sink.file-cached.rolling.max-size'='128b'") + ")");
    String query = "INSERT INTO dst SELECT id,v,ds FROM src";
    String plan = tables.explainSql(query);
    assertTrue(plan.contains("sharedSessions=[true]"), plan);
    if (spill != null) assertTrue(plan.contains("fileCached=[true]"), plan);
    assertFalse(plan.contains("ArrowToRowData"), plan);
    return tables.executeSql(query);
  }

  private static final class CheckpointInput extends RichMapFunction<Long, Row> {
    private static final String ROWS_ACCUMULATOR = "odpsCheckpointInputRows";
    private final int rows;
    private transient LongCounter generated;

    CheckpointInput(int rows) {
      this.rows = rows;
    }

    @Override
    public void open(Configuration parameters) {
      generated = getRuntimeContext().getLongCounter(ROWS_ACCUMULATOR);
    }

    @Override
    public Row map(Long id) throws InterruptedException {
      Thread.sleep(20);
      generated.add(1);
      return Row.of(id, checkpointValue(id), checkpointPartition(id, rows));
    }
  }

  private static String checkpointValue(long id) {
    return "arrow".repeat(400) + id;
  }

  private static String checkpointPartition(long id, int rows) {
    return (id - 1) % (rows / 2) < rows / 4 ? "early" : "late";
  }

  private static String upsertSpillOptions(Path spill, int retries) {
    return ",'sink.file-cached.enable'='true','sink.file-cached.tmp.dirs'='"
        + spill.toString().replace("'", "''")
        + "','sink.file-cached.write.max-retries'='" + retries + "'";
  }

  private static boolean hasSpillFiles(Path spill) throws IOException {
    try (var files = Files.list(spill)) {
      return files.anyMatch(path -> path.getFileName().toString().endsWith(".arrow"));
    }
  }

  private static void assertSpillClean(Path spill) throws IOException {
    assertFalse(hasSpillFiles(spill), "Expected task-local Arrow files to be deleted");
  }

  private static boolean latePartition(long id) {
    return (id - 1) % 28 >= 14;
  }

  private static int faultHits(String endpoint, String path) throws Exception {
    return JsonParser.parseString(control(endpoint, path, "GET", null))
        .getAsJsonObject().get("hits").getAsInt();
  }

  @Test
  void fileCachedUpsertSharesBatchSessions(@TempDir Path spill) throws Exception {
    checkSharedUpsert(false, false, false, List.of(false, true), spill, CheckpointingMode.EXACTLY_ONCE);
    assertSpillClean(spill);
  }

  private static void checkSharedUpsert(
      boolean recover, boolean streaming, boolean unaligned, List<Boolean> partitions)
      throws Exception {
    checkSharedUpsert(recover, streaming, unaligned, partitions, null, CheckpointingMode.EXACTLY_ONCE);
  }

  private static void checkSharedUpsert(
      boolean recover,
      boolean streaming,
      boolean unaligned,
      List<Boolean> partitions,
      Path spill,
      CheckpointingMode checkpointMode) throws Exception {
    checkSharedUpsert(recover, streaming, unaligned, partitions, spill, checkpointMode, 1);
  }

  private static void checkSharedUpsert(
      boolean recover,
      boolean streaming,
      boolean unaligned,
      List<Boolean> partitions,
      Path spill,
      CheckpointingMode checkpointMode,
      int concurrentCheckpoints) throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_source";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,v STRING) PARTITIONED BY(ds STRING)");
      sql(odps, "ALTER TABLE " + source + " ADD PARTITION(ds='a') PARTITION(ds='b')");
      var inputA = new ArrayList<String>();
      var inputB = new ArrayList<String>();
      var expected = new ArrayList<String>();
      for (int i = 1; i <= 24; i++) {
        inputA.add("(" + i + ",'a')");
        inputB.add("(" + i + ",'b')");
        expected.add(i + ":a");
      }
      expected.sort(String::compareTo);
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='a') VALUES " + String.join(",", inputA));
      sql(odps, "INSERT INTO " + source + " PARTITION(ds='b') VALUES " + String.join(",", inputB));
      for (boolean dynamic : partitions) {
        String target = base + (dynamic ? "_dynamic" : "_static");
        String fault = "/__test/faults/" + target;
        try {
          sql(
              odps,
              "CREATE TABLE " + target + "(id BIGINT NOT NULL,v STRING, PRIMARY KEY(id))"
                  + " PARTITIONED BY(ds STRING)"
                  + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
          sql(odps, "ALTER TABLE " + target + " ADD PARTITION(ds='a')");
          sql(odps, "INSERT INTO " + target + " PARTITION(ds='a') VALUES (1,'old')");
          control(
              endpoint,
              fault,
              "PUT",
              "{\"match\":{\"plane\":\"storage\",\"object\":\"write\",\"action\":\"create_stream\","
                  + "\"project\":\"test_project\",\"table\":\"" + target + "\"},"
                  + "\"effect\":{\"type\":\"delay\",\"delay_ms\":1},\"times\":16,\"ttl_seconds\":60}");
          control(
              endpoint,
              fault + "_commit",
              "PUT",
              "{\"match\":{\"plane\":\"storage\",\"object\":\"write\",\"action\":\"commit\","
                  + "\"project\":\"test_project\",\"table\":\"" + target + "\"},"
                  + "\"effect\":{\"type\":\"lost_ack\"},\"times\":1,\"ttl_seconds\":60}");
          var options = new Configuration();
          if (recover) {
            control(
                endpoint,
                fault + "_write",
                "PUT",
                "{\"match\":{\"plane\":\"storage\",\"object\":\"write\",\"action\":\"write\","
                    + "\"project\":\"test_project\",\"table\":\"" + target + "\"},"
                    + "\"effect\":{\"type\":\"http_error\",\"status\":400,"
                    + "\"code\":\"InvalidData\"},\"times\":1,\"ttl_seconds\":60}");
            options.setString("restart-strategy.type", "fixed-delay");
            options.setString("restart-strategy.fixed-delay.attempts", "1");
            options.setString("restart-strategy.fixed-delay.delay", "1 ms");
          }
          options.setString("table.exec.resource.default-parallelism", "2");
          org.apache.flink.table.api.TableEnvironment tables;
          if (streaming) {
            var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
            runtime.setParallelism(2);
            runtime.enableCheckpointing(250, checkpointMode);
            runtime.getCheckpointConfig().setMaxConcurrentCheckpoints(concurrentCheckpoints);
            if (unaligned) runtime.getCheckpointConfig().enableUnalignedCheckpoints();
            tables = StreamTableEnvironment.create(runtime);
            NativePlanner.install(tables);
          } else {
            tables = NativePlannerTestEnvironment.createBatch(options);
          }
          tables.executeSql(
              "CREATE TABLE src(id BIGINT,v STRING,ds STRING) PARTITIONED BY(ds) WITH ("
                  + options(endpoint, source)
                  + ",'scan.mode'='bounded','splitbatchreadsize'='8'"
                  + (dynamic ? "" : ",'scan.partition'='ds=a'") + ")");
          tables.executeSql(
              "CREATE TABLE dst(id BIGINT NOT NULL,v STRING,ds STRING,PRIMARY KEY(id) NOT ENFORCED)"
                  + " PARTITIONED BY(ds) WITH ("
                  + options(endpoint, target)
                  + ",'sink.coordinator.enable'='true','sink.operation'='upsert','sink.parallelism'='2'"
                  + (dynamic ? ",'sink.dynamic-partition.limit'='2'" : ",'sink.partition'='ds=a'")
                  + (spill == null ? "" : upsertSpillOptions(spill, 1)) + ")");
          String query = "INSERT INTO dst SELECT id,v,ds FROM src";
          String plan = tables.explainSql(query);
          if (streaming) {
            assertTrue(plan.contains("NativeMaxComputeSource"), plan);
            assertTrue(plan.contains("sharedSessions=[true]"), plan);
          } else {
            assertTrue(plan.contains("NativeConnectorSink"), plan);
          }
          assertFalse(plan.contains("RowDataToArrow"), plan);
          assertFalse(plan.contains("ArrowToRowData"), plan);
          tables.executeSql(query).await(45, TimeUnit.SECONDS);
          assertEquals(expected, readKeyValues(odps, endpoint, target, "a"));
          if (dynamic) {
            var expectedB = new ArrayList<String>();
            for (String value : expected) expectedB.add(value.replace(":a", ":b"));
            assertEquals(expectedB, readKeyValues(odps, endpoint, target, "b"));
          }
          int openedWriters = JsonParser.parseString(control(endpoint, fault, "GET", null))
              .getAsJsonObject().get("hits").getAsInt();
          if (recover) {
            assertTrue(openedWriters >= 3, "The failed writer did not reopen a stream");
            assertEquals(
                1,
                JsonParser.parseString(control(endpoint, fault + "_write", "GET", null))
                    .getAsJsonObject().get("hits").getAsInt());
          } else {
            int expectedWriters = dynamic ? 4 : 2;
            if (streaming) assertTrue(openedWriters >= expectedWriters);
            else assertEquals(expectedWriters, openedWriters);
          }
          assertEquals(
              1,
              JsonParser.parseString(control(endpoint, fault + "_commit", "GET", null))
                  .getAsJsonObject().get("hits").getAsInt());
        } finally {
          control(endpoint, fault, "DELETE", null);
          control(endpoint, fault + "_commit", "DELETE", null);
          if (recover) control(endpoint, fault + "_write", "DELETE", null);
          sql(odps, "DROP TABLE IF EXISTS " + target);
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void primaryKeyUpsertRoutesArrowBatchesAcrossWriterSubtasks() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String target = base + "_keyed";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT, v STRING)");
      sql(
          odps,
          "CREATE TABLE "
              + target
              + "(id BIGINT NOT NULL, v STRING, PRIMARY KEY(id))"
              + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
      sql(odps, "INSERT INTO " + target + " VALUES (1,'old'),(3,'keep')");
      sql(odps, "INSERT INTO " + source + " VALUES (1,'replace'),(2,'new')");
      var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
      runtime.setParallelism(2);
      var tables = StreamTableEnvironment.create(runtime);
      var planner = NativePlanner.install(tables);
      tables.executeSql(
          "CREATE TABLE src(id BIGINT NOT NULL,v STRING) WITH ("
              + options(endpoint, source)
              + ",'scan.mode'='bounded')");
      tables.executeSql(
          "CREATE TABLE dst(id BIGINT NOT NULL,v STRING,PRIMARY KEY(id) NOT ENFORCED)"
              + " WITH ("
              + options(endpoint, target)
              + ",'sink.coordinator.enable'='false','sink.operation'='upsert','sink.parallelism'='2')");
      var insert = "INSERT INTO dst SELECT id,v FROM src";
      var plan = tables.explainSql(insert);
      assertArrowPlan(plan, planner.explainSummary());
      tables.executeSql(insert).await(60, TimeUnit.SECONDS);
      assertEquals(List.of("1:replace", "2:new", "3:keep"), readKeyValues(odps, endpoint, target));
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void primaryKeyUpdatesStayColumnarThroughFlinkMaterialization() throws Exception {
    comparePrimaryKeyChanges("", List.of("1:11", "2:5"), false, null, null);
  }

  @Test
  void primaryKeyDeletesStayColumnarThroughFlinkMaterialization() throws Exception {
    comparePrimaryKeyChanges(" HAVING SUM(quantity) < 11", List.of("2:5"), false, null, null);
  }

  @Test
  void checkpointedUpsertKeepsDeletesInArrow() throws Exception {
    comparePrimaryKeyChanges(" HAVING SUM(quantity) < 11", List.of("2:5"), true, null, null);
  }

  @Test
  void fileCachedUpsertRetriesUploadAndKeepsDeletesInArrow(@TempDir Path spill) throws Exception {
    for (String fault : List.of(
        "{\"type\":\"http_error\",\"status\":400,\"code\":\"InvalidData\"}",
        "{\"type\":\"lost_ack\"}")) {
      comparePrimaryKeyChanges(" HAVING SUM(quantity) < 11", List.of("2:5"), true, spill, fault);
      assertSpillClean(spill);
    }
  }

  private static void comparePrimaryKeyChanges(
      String having, List<String> expected, boolean checkpointed, Path spill, String uploadFault)
      throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String stock = base + "_stock";
    String accelerated = base + "_arrow";
    String writeFault = "/__test/faults/" + accelerated;
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT,quantity BIGINT)");
      sql(odps, "INSERT INTO " + source + " VALUES (1,7),(2,3),(1,5),(2,2),(1,-1)");
      for (String target : List.of(stock, accelerated)) {
        sql(
            odps,
            "CREATE TABLE "
                + target
                + "(id BIGINT NOT NULL, total BIGINT, PRIMARY KEY(id))"
                + " TBLPROPERTIES('transactional'='true','write.bucket.num'='4')");
        boolean nativeRun = target.equals(accelerated);
        var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
        runtime.setParallelism(1);
        if (nativeRun && checkpointed) runtime.enableCheckpointing(150);
        if (nativeRun && spill != null) {
          runtime.setRestartStrategy(RestartStrategies.noRestart());
          control(endpoint, writeFault, "PUT",
              "{\"match\":{\"plane\":\"storage\",\"object\":\"write\",\"action\":\"write\","
                  + "\"project\":\"test_project\",\"table\":\"" + accelerated + "\"},"
                  + "\"effect\":" + uploadFault + ",\"times\":1,\"ttl_seconds\":60}");
        }
        var tables = StreamTableEnvironment.create(runtime);
        tables
            .getConfig()
            .getConfiguration()
            .setString("table.exec.sink.upsert-materialize", "FORCE");
        var planner = nativeRun ? NativePlanner.install(tables) : null;
        tables.executeSql(
            "CREATE TABLE src(id BIGINT NOT NULL,quantity BIGINT) WITH ("
                + options(endpoint, source)
                + ",'scan.mode'='bounded','splitbatchreadsize'='1')");
        tables.executeSql(
            "CREATE TABLE dst(id BIGINT NOT NULL,total BIGINT,PRIMARY KEY(id) NOT ENFORCED) WITH ("
                + options(endpoint, target)
                + ",'sink.coordinator.enable'='"
                + (nativeRun && checkpointed)
                + "','sink.parallelism'='1','sink.operation'='upsert'"
                + (nativeRun && spill != null
                    ? upsertSpillOptions(spill, 1)
                        + ",'sink.file-cached.flush.always'='false','sink.file-cached.rolling.max-size'='128b'"
                    : "")
                + ")");
        String insert = "INSERT INTO dst SELECT id,SUM(quantity) FROM src GROUP BY id" + having;
        if (nativeRun) {
          String plan = tables.explainSql(insert);
          assertArrowPlan(plan, planner.explainSummary());
          assertTrue(plan.contains("upsertMaterialize=[true]"), plan);
          if (checkpointed) assertTrue(plan.contains("transport=[Checkpointed Storage]"), plan);
          if (spill != null) assertTrue(plan.contains("fileCached=[true]"), plan);
        }
        tables.executeSql(insert).await(60, TimeUnit.SECONDS);
        assertEquals(expected, readKeyValues(odps, endpoint, target));
        if (nativeRun && spill != null) assertEquals(1, faultHits(endpoint, writeFault));
      }
    } finally {
      if (spill != null) control(endpoint, writeFault, "DELETE", null);
      for (String name : List.of(stock, accelerated, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + name);
      }
    }
  }

  @Test
  void writesGeneratedArrayStructAndMapVectors() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String target = base + "_output";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT)");
      sql(odps, "INSERT INTO " + source + " VALUES (2),(5)");
      sql(
          odps,
          "CREATE TABLE "
              + target
              + "(a ARRAY<BIGINT>,m MAP<STRING,BIGINT>,r STRUCT<k:BIGINT,label:STRING>)");
      var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
      runtime.setParallelism(1);
      var tables = StreamTableEnvironment.create(runtime);
      var planner = NativePlanner.install(tables);
      tables.executeSql(
          "CREATE TABLE src(id BIGINT) WITH ("
              + options(endpoint, source)
              + ",'scan.mode'='bounded')");
      tables.executeSql(
          "CREATE TABLE dst(a ARRAY<BIGINT>,m MAP<STRING,BIGINT>,"
              + "r ROW<k BIGINT,label STRING>) WITH ("
              + options(endpoint, target)
              + ",'sink.coordinator.enable'='false','scan.mode'='bounded')");
      String write = "INSERT INTO dst SELECT ARRAY[id,id+1],MAP['x',id],ROW(id,'r') FROM src";
      assertArrowPlan(tables.explainSql(write), planner.explainSummary());
      tables.executeSql(write).await(60, TimeUnit.SECONDS);
      var actual = new ArrayList<String>();
      try (var rows = tables.executeSql("SELECT a[1],a[2],m['x'],r.k,r.label FROM dst").collect()) {
        while (rows.hasNext()) actual.add(rows.next().toString());
      }
      actual.sort(String::compareTo);
      assertEquals(List.of("+I[2, 3, 2, 2, r]", "+I[5, 6, 5, 5, r]"), actual);
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void dropsNullsBeforeTheNativeWriterWithoutMaterializingRows() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String target = base + "_output";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT)");
      sql(odps, "INSERT INTO " + source + " VALUES (1),(NULL),(2)");
      sql(odps, "CREATE TABLE " + target + "(id BIGINT)");
      var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
      runtime.setParallelism(1);
      var tables = StreamTableEnvironment.create(runtime);
      tables.getConfig().getConfiguration().setString("table.exec.sink.not-null-enforcer", "DROP");
      var planner = NativePlanner.install(tables);
      tables.executeSql(
          "CREATE TABLE src(id BIGINT) WITH ("
              + options(endpoint, source)
              + ",'scan.mode'='bounded')");
      tables.executeSql(
          "CREATE TABLE dst(id BIGINT NOT NULL) WITH ("
              + options(endpoint, target)
              + ",'sink.coordinator.enable'='false')");
      String insert = "INSERT INTO dst SELECT id FROM src";
      assertArrowPlan(tables.explainSql(insert), planner.explainSummary());
      tables.executeSql(insert).await(60, TimeUnit.SECONDS);
      assertEquals(List.of(1L, 2L), readback(odps, endpoint, target));
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + target);
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void lengthEnforcementMatchesStockFlinkWithArrowReadAndWrite() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String stock = base + "_stock";
    String target = base + "_arrow";
    try {
      for (String name : List.of(source, stock, target)) {
        sql(odps, "CREATE TABLE " + name + "(id BIGINT,v CHAR(3))");
      }
      sql(odps, "INSERT INTO " + source + " VALUES (1,'字a'),(2,'abc')");
      for (String name : List.of(stock, target)) {
        var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
        runtime.setParallelism(1);
        var tables = StreamTableEnvironment.create(runtime);
        tables
            .getConfig()
            .getConfiguration()
            .setString("table.exec.sink.type-length-enforcer", "TRIM_PAD");
        var planner = name.equals(target) ? NativePlanner.install(tables) : null;
        tables.executeSql(
            "CREATE TABLE src(id BIGINT,v CHAR(3)) WITH ("
                + options(endpoint, source)
                + ",'scan.mode'='bounded')");
        tables.executeSql(
            "CREATE TABLE dst(id BIGINT,v CHAR(3)) WITH ("
                + options(endpoint, name)
                + ",'sink.coordinator.enable'='false')");
        String write = "INSERT INTO dst SELECT id,v FROM src";
        if (planner != null) {
          String plan = tables.explainSql(write);
          assertArrowPlan(plan, planner.explainSummary());
          assertTrue(plan.contains("enforceLength=[TRIM_PAD]"), plan);
        }
        tables.executeSql(write).await(60, TimeUnit.SECONDS);
      }
      assertEquals(List.of("1:字a", "2:abc"), readKeyValues(odps, endpoint, target));
      assertEquals(readKeyValues(odps, endpoint, stock), readKeyValues(odps, endpoint, target));
    } finally {
      for (String name : List.of(stock, target, source)) {
        sql(odps, "DROP TABLE IF EXISTS " + name);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({
    "false,false,false", "true,false,false",
    "false,true,false", "true,true,false", "false,true,true", "true,true,true"
  })
  void coordinatedTunnelUsesArrowByDefaultAndHonorsTheRecordOption(
      boolean streaming, boolean partialSchema, boolean cached, @TempDir Path spill)
      throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String stock = base + "_stock";
    String arrow = base + "_arrow";
    String record = base + "_record";
    String buffered = base + "_buffered";
    String stockShared = base + "_stock_shared";
    String arrowShared = base + "_arrow_shared";
    List<String> targets = List.of(stock, arrow, record, buffered, stockShared, arrowShared);
    try {
      sql(odps, "CREATE TABLE " + source + "(payload STRING,id BIGINT,unused BIGINT)");
      sql(odps, "INSERT INTO " + source + " VALUES ('ignored',1,9),('wide',3,8),('null',NULL,7)");
      String omittedFields = partialSchema
          ? ",s STRING,a ARRAY<BIGINT>,m MAP<STRING,BIGINT>,r STRUCT<k:BIGINT>" : "";
      String cacheOptions = cached
          ? ",'sink.file-cached.enable'='true','sink.file-cached.writer.num'='1',"
              + "'sink.file-cached.tmp.dirs'='" + spill + "'" : "";
      var tunnel = new TableTunnel(odps);
      tunnel.setEndpoint(endpoint);
      for (String target : targets) {
        sql(odps, "CREATE TABLE " + target + "(id BIGINT" + omittedFields + ")");
        boolean nativeRun = !target.equals(stock) && !target.equals(stockShared);
        String sharedOptions = target.equals(stockShared) || target.equals(arrowShared)
            ? ",'sink.operation'='insert','upsert.partial-column.enable'='true',"
                + "'upsert.partial-column.name'='unused_upsert_column'"
            : "";
        var tables = createSqlTables(streaming, nativeRun);
        if (streaming && nativeRun) NativePlanner.install(tables);
        tables.getConfig().set("parallelism.default", "1");
        tables.executeSql(
            "CREATE TABLE src(payload STRING,id BIGINT,unused BIGINT) WITH ("
                + options(endpoint, source) + ",'scan.mode'='bounded')");
        tables.executeSql(
            "CREATE TABLE dst(id BIGINT) WITH (" + options(endpoint, target)
                + cacheOptions
                + sharedOptions
                + (target.equals(record) ? ",'insert.arrow-writer.enable'='false'" : "")
                + (target.equals(buffered) ? ",'insert.writer.buffer-size'='1 mb'" : "") + ")");
        String insert = "INSERT INTO dst SELECT id + 1 FROM src WHERE id IS NOT NULL";
        if (target.equals(arrow) || target.equals(arrowShared)) {
          assertOdpsOperators(tables, insert, true);
        } else {
          String plan = tables.explainSql(insert);
          assertFalse(plan.contains("NativeMaxComputeSink"), plan);
        }
        tables.executeSql(insert).await(45, TimeUnit.SECONDS);
        var session = tunnel.createDownloadSession("test_project", target);
        var ids = new ArrayList<Long>();
        try (var reader = session.openRecordReader(0, session.getRecordCount())) {
          flink.connector.odps.com.aliyun.odps.data.Record row;
          while ((row = reader.read()) != null) {
            ids.add(row.getBigint(0));
            for (int column = 1; column < row.getColumnCount(); column++) {
              assertNull(row.get(column), row.getColumns()[column].getName());
            }
          }
        }
        ids.sort(Long::compareTo);
        assertEquals(List.of(2L, 4L), ids);
      }
    } finally {
      for (String table : targets) {
        sql(odps, "DROP TABLE IF EXISTS " + table);
      }
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void coordinatedTunnelArrowDrainsAnInputBurstAfterADelayedSessionReply() throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    String target = base + "_arrow";
    String fault = "/__test/faults/" + base + "_delayed_session";
    int count = 10032;
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT)");
      var tunnel = new TableTunnel(odps);
      tunnel.setEndpoint(endpoint);
      var upload = tunnel.createUploadSession("test_project", source);
      var expected = new ArrayList<Long>(count);
      try (var writer = upload.openRecordWriter(0)) {
        var row = upload.newRecord();
        for (long id = 0; id < count; id++) {
          row.setBigint(0, id);
          writer.write(row);
          expected.add(id);
        }
      }
      upload.commit(new Long[] {0L});
      sql(odps, "CREATE TABLE " + target + "(id BIGINT) PARTITIONED BY(ds STRING)");
      sql(odps, "ALTER TABLE " + target + " ADD PARTITION(ds='p0')");
      control(
          endpoint,
          fault,
          "PUT",
          "{\"match\":{\"plane\":\"tunnel\",\"object\":\"upload\",\"action\":\"create\","
              + "\"project\":\"test_project\",\"table\":\"" + target + "\"},"
              + "\"effect\":{\"type\":\"delay\",\"delay_ms\":1000},\"times\":1,\"ttl_seconds\":120}");
      var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
      runtime.setParallelism(1);
      var tables = StreamTableEnvironment.create(runtime);
      var planner = NativePlanner.install(tables);
      tables.executeSql(
          "CREATE TABLE src(id BIGINT) WITH ("
              + options(endpoint, source)
              + ",'scan.mode'='bounded','splitbatchreadsize'='1024','splitstrategy'='ROW_OFFSET')");
      tables.executeSql(
          "CREATE TABLE dst(id BIGINT,ds STRING) PARTITIONED BY(ds) WITH ("
              + options(endpoint, target)
              + ",'sink.coordinator.enable'='true','insert.arrow-writer.enable'='true')");
      String insert = "INSERT INTO dst SELECT id, 'p0' FROM src";
      assertArrowPlan(tables.explainSql(insert), planner.explainSummary());
      tables.executeSql(insert).await(45, TimeUnit.SECONDS);
      assertEquals(1, faultHits(endpoint, fault));
      assertEquals(expected, readback(odps, endpoint, target, "p0"));
    } finally {
      control(endpoint, fault, "DELETE", null);
      sql(odps, "DROP TABLE IF EXISTS " + target);
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  @Test
  void tunnelPartitionsKeepBatchesColumnarThroughRoutingAndWrites(@TempDir Path directory)
      throws Exception {
    String endpoint = endpoint();
    Odps odps = client(endpoint);
    String base = "sf_" + UUID.randomUUID().toString().replace("-", "");
    String source = base + "_input";
    try {
      sql(odps, "CREATE TABLE " + source + "(id BIGINT, ds STRING)");
      sql(odps, "INSERT INTO " + source
          + " VALUES (1,'a'),(5,'a'),(2,'b'),(3,NULL),(4,''),(6,'a'),(7,'missing'),(8,'b'),(9,'a')");
      for (String mode :
          List.of("coordinated", "standalone", "grouped", "cached", "grouped_cached")) {
        boolean standalone = mode.equals("standalone");
        boolean group = mode.startsWith("grouped");
        boolean cached = mode.endsWith("cached");
        String target = base + "_" + mode;
        String fault = "/__test/faults/" + target;
        try {
          sql(odps, "CREATE TABLE " + target + "(id BIGINT) PARTITIONED BY(ds STRING)");
          if (cached) {
            control(
                endpoint,
                fault,
                "PUT",
                "{\"match\":{\"plane\":\"tunnel\",\"object\":\"upload\",\"action\":\"write\","
                    + "\"project\":\"test_project\",\"table\":\""
                    + target
                    + "\"},"
                    + "\"effect\":{\"type\":\"http_error\",\"status\":503,"
                    + "\"code\":\"ServiceUnavailable\"},\"times\":1,\"ttl_seconds\":60}");
          }
          var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
          runtime.setParallelism(group ? 2 : 1);
          var tables = StreamTableEnvironment.create(runtime);
          var planner = NativePlanner.install(tables);
          tables.executeSql(
              "CREATE TABLE src(id BIGINT,ds STRING) WITH ("
                  + options(endpoint, source)
                  + ",'scan.mode'='bounded')");
          tables.executeSql(
              "CREATE TABLE dst(id BIGINT,ds STRING) PARTITIONED BY(ds) WITH ("
                  + options(endpoint, target)
                  + ",'sink.coordinator.enable'='true',"
                  + "'insert.arrow-writer.enable'='true','insert.arrow-writer.batch-size'='1',"
                  + "'sink.partition.default-value'='missing',"
                  + "'sink.standalone.enable'='"
                  + standalone
                  + "','sink.group-partition.enable'='"
                  + group
                  + "','sink.file-cached.enable'='"
                  + cached
                  + "','sink.file-cached.writer.num'='1','sink.retry.delay'='10',"
                  + "'sink.file-cached.tmp.dirs'='"
                  + directory
                  + "')");
          String insert = "INSERT INTO dst SELECT id,ds FROM src";
          String plan = tables.explainSql(insert);
          assertArrowPlan(plan, planner.explainSummary());
          assertTrue(plan.contains("transport=[Tunnel]"), plan);
          if (cached) assertTrue(plan.contains("fileCached=[true]"), plan);
          tables.executeSql(insert).await(60, TimeUnit.SECONDS);
          assertEquals(List.of(1L, 5L, 6L, 9L), readback(odps, endpoint, target, "a"));
          assertEquals(List.of(2L, 8L), readback(odps, endpoint, target, "b"));
          assertEquals(List.of(3L, 4L, 7L), readback(odps, endpoint, target, "missing"));
          if (cached) {
            assertEquals(
                1,
                JsonParser.parseString(control(endpoint, fault, "GET", null))
                    .getAsJsonObject()
                    .get("hits")
                    .getAsInt());
            try (var files = Files.walk(directory)) {
              assertFalse(
                  files.anyMatch(path -> path.getFileName().toString().endsWith(".channel")));
            }
          }
        } finally {
          if (cached) control(endpoint, fault, "DELETE", null);
          sql(odps, "DROP TABLE IF EXISTS " + target);
        }
      }
    } finally {
      sql(odps, "DROP TABLE IF EXISTS " + source);
    }
  }

  private static String control(String endpoint, String path, String method, String body)
      throws Exception {
    var target = URI.create(endpoint + path);
    assertEquals("127.0.0.1", target.getHost());
    var request =
        HttpRequest.newBuilder(target)
            .header("Content-Type", "application/json")
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body))
            .build();
    var reply = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    assertTrue(reply.statusCode() >= 200 && reply.statusCode() < 300, reply.body());
    return reply.body();
  }

  private static void execute(
      String endpoint, String source, String target, boolean nativeRun, String scanOptions)
      throws Exception {
    String setting = "streamfusion.maxcompute.enabled";
    String previous = System.getProperty(setting);
    try {
      System.setProperty(setting, Boolean.toString(nativeRun));
      executeProjectedAppend(endpoint, source, target, nativeRun, scanOptions);
    } finally {
      if (previous == null) System.clearProperty(setting);
      else System.setProperty(setting, previous);
    }
  }

  private static void executeProjectedAppend(
      String endpoint, String source, String target, boolean nativeRun, String scanOptions)
      throws Exception {
    var runtime = StreamExecutionEnvironment.getExecutionEnvironment();
    runtime.setParallelism(1);
    var tables = StreamTableEnvironment.create(runtime);
    var nativePlan = nativeRun ? NativePlanner.install(tables) : null;
    tables.executeSql(
        "CREATE TABLE src(payload STRING,id BIGINT,unused BIGINT) WITH ("
            + options(endpoint, source)
            + ",'scan.mode'='bounded'" + scanOptions + ")");
    tables.executeSql(
        "CREATE TABLE dst(id BIGINT) WITH ("
            + options(endpoint, target)
            + ",'insert.arrow-writer.batch-size'='1','sink.coordinator.enable'='false')");
    String insert = "INSERT INTO dst SELECT id + 1 FROM src WHERE id IS NOT NULL";
    if (nativeRun) {
      String plan = tables.explainSql(insert);
      assertArrowPlan(plan, nativePlan.explainSummary());
    }
    tables.executeSql(insert).await(60, TimeUnit.SECONDS);
  }

  private static void assertArrowPlan(String plan, String summary) {
    String diagnostics = plan + "\n" + summary;
    assertTrue(plan.contains("NativeMaxComputeSource"), diagnostics);
    assertTrue(plan.contains("NativeMaxComputeSink"), diagnostics);
    assertFalse(plan.contains("ArrowToRowData"), diagnostics);
    assertFalse(plan.contains("RowDataToArrow"), diagnostics);
  }

  static String endpoint() {
    String endpoint = System.getProperty("emulator.endpoint");
    if (endpoint == null) throw new IllegalArgumentException("Missing emulator.endpoint");
    return endpoint;
  }

  static Odps client(String endpoint) {
    Odps odps = new Odps(new AliyunAccount("test-ak", "test-sk"));
    odps.setEndpoint(endpoint);
    odps.setTunnelEndpoint(endpoint);
    odps.setDefaultProject("test_project");
    odps.setCurrentSchema("default");
    return odps;
  }

  private static String options(String endpoint, String table) {
    return options(endpoint, endpoint, table);
  }

  private static String options(String endpoint, String tunnelEndpoint, String table) {
    return "'connector'='maxcompute','table.name'='test_project."
        + table
        + "',"
        + "'odps.project.name'='test_project','odps.end.point'='"
        + endpoint
        + "',"
        + "'odps.tunnel.end.point'='"
        + tunnelEndpoint
        + "',"
        + "'odps.access.id'='test-ak','odps.access.key'='test-sk'";
  }

  static void sql(Odps odps, String statement) throws Exception {
    SQLTask.run(odps, statement).waitForSuccess();
  }

  private static List<String> readKeyValues(Odps odps, String endpoint, String table)
      throws Exception {
    return readKeyValues(odps, endpoint, table, null);
  }

  private static List<String> readKeyValues(
      Odps odps, String endpoint, String table, String partition) throws Exception {
    var tunnel = new TableTunnel(odps);
    tunnel.setEndpoint(endpoint);
    var session =
        partition == null
            ? tunnel.createDownloadSession("test_project", table)
            : tunnel.createDownloadSession(
                "test_project", table, new PartitionSpec("ds='" + partition + "'"));
    var result = new ArrayList<String>();
    try (var reader = session.openRecordReader(0, session.getRecordCount())) {
      flink.connector.odps.com.aliyun.odps.data.Record row;
      while ((row = reader.read()) != null) {
        Object value = row.get(1);
        if (value instanceof byte[]) value = new String((byte[]) value, StandardCharsets.UTF_8);
        result.add(row.getBigint(0) + ":" + value);
      }
    }
    result.sort(String::compareTo);
    return result;
  }

  private static List<Long> readback(Odps odps, String endpoint, String table) throws Exception {
    return readback(odps, endpoint, table, null);
  }

  private static List<Long> readback(Odps odps, String endpoint, String table, String partition)
      throws Exception {
    var tunnel = new TableTunnel(odps);
    tunnel.setEndpoint(endpoint);
    var session =
        partition == null
            ? tunnel.createDownloadSession("test_project", table)
            : tunnel.createDownloadSession(
                "test_project", table, new PartitionSpec("ds='" + partition + "'"));
    var result = new ArrayList<Long>();
    try (var reader = session.openRecordReader(0, session.getRecordCount())) {
      flink.connector.odps.com.aliyun.odps.data.Record row;
      while ((row = reader.read()) != null) {
        result.add(row.getBigint(0));
      }
    }
    result.sort(Long::compare);
    return result;
  }
}
