package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.compat.FlinkTestContexts;
import tech.streamfusion.planner.NativePlanner;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkStatefulStringIngressSqlTest {
  @TempDir Path files;

  @ParameterizedTest
  @CsvSource(
      value = {
        "NativeColumnarUpdatingJoin|SELECT a.k, a.s FROM src a JOIN src b ON a.k=b.k",
        "NativeColumnarTopN|SELECT k,s FROM (SELECT k,s, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC)"
            + " AS rn FROM src) WHERE rn<=2",
        "NativeColumnarWindowAggregate|SELECT CAST(COUNT(*) AS INT),s FROM src"
            + " GROUP BY TUMBLE(ts, INTERVAL '1' MINUTE),s",
        "NativeColumnarWindowAggregate|SELECT CAST(SUM(v) AS INT),s FROM src"
            + " GROUP BY TUMBLE(ts, INTERVAL '1' MINUTE),s"
      },
      delimiter = '|')
  void jsonSourceFeedsStatefulOperators(String operator, String sql) throws Exception {
    Files.writeString(
        files.resolve("input.json"),
        "{\"k\":1,\"s\":\"😀\",\"v\":10,\"ts\":\"1969-12-31 23:59:59.001\"}\n"
            + "{\"k\":1,\"s\":\"\\uD800\",\"v\":20,\"ts\":\"1970-01-01 00:00:00.001\"}\n"
            + "{\"k\":1,\"s\":null,\"v\":30,\"ts\":\"1970-01-01 00:00:00.002\"}\n"
            + "{\"k\":null,\"s\":\"z\",\"v\":40,\"ts\":\"1970-01-01 00:00:00.003\"}\n");
    List<String> expected = null;
    try (var metrics = new RecoveryExecutionMetrics()) {
      var config = new Configuration();
      config.setString("parallelism.default", "2");
      config.setString("table.exec.resource.default-parallelism", "2");
      config.setString("table.optimizer.agg-phase-strategy", "ONE_PHASE");
      for (boolean enabled : new boolean[] {false, true}) {
        var env = metrics.environment(config, 2, 128L << 20);
        env.setParallelism(2);
        var table = NativePlannerTestEnvironment.create(env);
        table.getConfig().set("streamfusion.native.enabled", Boolean.toString(enabled));
        table.getConfig().set("streamfusion.transpose.batchRows", "2");
        table.getConfig().set("table.optimizer.agg-phase-strategy", "ONE_PHASE");
        table.executeSql(
            "CREATE TABLE src(k INT, s STRING, v BIGINT, ts TIMESTAMP(3),"
                + " WATERMARK FOR ts AS ts-INTERVAL '1' SECOND) WITH"
                + " ('connector'='filesystem','format'='json','path'='"
                + files.toUri()
                + "')");
        table.executeSql(
            "CREATE TABLE out_rows(k INT,s STRING) WITH"
                + " ('connector'='json-utf16-results','raw-bytes'='true')");
        String insertion = "INSERT INTO out_rows " + sql;
        var scan = NativePlanner.install(table);
        String plan = table.explainSql(insertion) + "\n" + scan.explainSummary();
        if (enabled) assertTrue(plan.contains(operator), plan);
        var job = table.executeSql(insertion).getJobClient().orElseThrow();
        List<String> rows =
            job.getJobExecutionResult().get().getAccumulatorResult(Utf16ResultTableFactory.RESULTS);
        assertTrue(rows != null && !rows.isEmpty(), plan);
        if (enabled) {
          assertEquals(collapse(expected), collapse(rows), sql);
          String metricsOperator = operator.replace("Aggregate", "Agg") + "ExecNode";
          assertTrue(
              metrics.recordsIn(job.getJobID().toString(), metricsOperator) > 0,
              () -> scan.explainSummary() + "\n" + metrics.taskNames(""));
        } else {
          expected = rows;
        }
      }
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @ParameterizedTest(name = "{0}, {1}")
  @CsvSource({
    "join,hashmap", "rank,hashmap", "window,hashmap",
    "join,rocksdb", "rank,rocksdb", "window,rocksdb",
    "window-sum,hashmap", "window-sum,rocksdb"
  })
  void bytePayloadsSurviveTwoCheckpointRestores(String kind, String backend) {
    var input = new ArrayList<Row>();
    for (int i = 0; i < 48; i++) {
      Integer key = i % 7 == 0 ? null : i % 4;
      String text = i % 6 == 0 ? null : i % 6 == 1 ? "😀" : "s" + i % 9;
      input.add(Row.of(key, text, (long) i));
    }
    var inputType =
        Types.ROW_NAMED(new String[] {"k", "s", "v"}, Types.INT, Types.STRING, Types.LONG);
    var rowType =
        (RowType)
            DataTypes.ROW(
                    DataTypes.FIELD("k", DataTypes.INT()), DataTypes.FIELD("s", DataTypes.STRING()),
                    DataTypes.FIELD("v", DataTypes.BIGINT()),
                        DataTypes.FIELD("ts", DataTypes.TIMESTAMP(3)))
                .getLogicalType();
    var schema =
        Schema.newBuilder()
            .column("k", DataTypes.INT())
            .column("s", DataTypes.STRING())
            .column("v", DataTypes.BIGINT())
            .column("ts", DataTypes.TIMESTAMP(3))
            .watermark("ts", "SOURCE_WATERMARK()")
            .build();
    String operator;
    String sql;
    switch (kind) {
      case "join":
        operator = "NativeColumnarUpdatingJoin";
        sql =
            "SELECT a.k,a.s,b.s FROM recovery_input a JOIN recovery_input b"
                + " ON a.s IS NOT DISTINCT FROM b.s";
        break;
      case "rank":
        operator = "NativeColumnarTopN";
        sql =
            "SELECT k,s,v FROM (SELECT k,s,v,ROW_NUMBER() OVER"
                + "(PARTITION BY k ORDER BY s DESC NULLS LAST, v DESC) AS rn FROM recovery_input) WHERE rn<=2";
        break;
      case "window":
      case "window-sum":
        operator = "NativeColumnarWindowAggregate";
        sql =
            "SELECT s, " + (kind.equals("window") ? "COUNT(*)" : "SUM(v)") + " FROM recovery_input"
                + " GROUP BY TUMBLE(ts, INTERVAL '1' SECOND),s";
        break;
      default:
        throw new AssertionError(kind);
    }
    String factory =
        backend.equals("rocksdb")
            ? "tech.streamfusion.state.RocksDBNativeStateBackendFactory"
            : backend;
    try (var recovery =
        new PortableSqlRecovery(factory, input, inputType, schema, false, 11, 33)
            .withInternalRows(
                rowType,
                row -> {
                  long sequence = (Long) row.getField(2);
                  String value = (String) row.getField(1);
                  var text =
                      value == null
                          ? null
                          : sequence % 7 == 2
                              ? BinaryStringData.fromBytes(
                                  new byte[] {(byte) 0xff, (byte) (sequence % 5)})
                              : BinaryStringData.fromString(value);
                  return GenericRowData.of(
                      row.getField(0),
                      text,
                      sequence,
                      TimestampData.fromEpochMillis(50L * sequence));
                })
            .withWatermarks(Map.of(24, 999L, 44, 1999L, 48, 2999L))
            .withRescaleDeployment(2, null, null)
            .withExecutionMetrics()) {
      var runs = NativeFailureParity.runRecovery(recovery::uninterrupted, recovery::get, sql);
      if (kind.equals("rank")) {
        // Batch arrival can change transient insert/delete pairs, even with unique sort keys.
        assertNull(runs.host().failure(), runs::toString);
        assertNull(runs.nativeRun().failure(), runs::toString);
        assertEquals(NativeFailureParity.Route.NATIVE, runs.nativeRun().route(), runs::toString);
        assertEquals(
            NativeParity.collapsedChangelog(runs.host().rows()),
            NativeParity.collapsedChangelog(runs.nativeRun().rows()));
      } else {
        runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      }
      assertTrue(runs.nativeRun().plan().contains("byteStrings"), runs.nativeRun().plan());
      RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), operator);
      recovery.verifyRepeatedRecovery();
    }
  }

  @ParameterizedTest
  @CsvSource({"ONE_PHASE,false,2", "TWO_PHASE,true,1", "TWO_PHASE,true,2"})
  void jsonSourcesKeepRawStringsAndNestedNullsAtTheRowSink(String phase, boolean miniBatch, int bundleRows)
      throws Exception {
    Files.writeString(files.resolve("nested.json"),
        "{\"k\":1,\"s\":\"😀\",\"p\":{\"s\":\"\\uD800\"}}\n"
            + "{\"k\":1,\"s\":\"\",\"p\":null}\n"
            + "{\"k\":2,\"s\":\"\\uDC00\",\"p\":{\"s\":null}}\n"
            + "{\"k\":null,\"s\":null,\"p\":{\"s\":\"😀\"}}\n");
    try (var metrics = new RecoveryExecutionMetrics()) {
      var config = new Configuration();
      config.setString("parallelism.default", "1");
      config.setString("table.exec.resource.default-parallelism", "1");
      config.setString("table.optimizer.agg-phase-strategy", phase);
      config.setString("table.exec.mini-batch.enabled", Boolean.toString(miniBatch));
      config.setString("table.exec.mini-batch.size", Integer.toString(bundleRows));
      // Keep this representation control size-triggered; timed flushes can change stock cache order.
      config.setString("table.exec.mini-batch.allow-latency", "1000000 d");
      Map<String, Map<List<Object>, Long>> expected = new java.util.HashMap<>();
      for (boolean enabled : List.of(false, true)) {
        var env = metrics.environment(config, 1, 128L << 20);
        var table = NativePlannerTestEnvironment.create(env);
        table.getConfig().set("streamfusion.native.enabled", Boolean.toString(enabled));
        table.getConfig().set("streamfusion.transpose.batchRows", Integer.toString(bundleRows));
        table.executeSql("CREATE TABLE src(k INT,s STRING,p ROW<s STRING>) WITH"
            + " ('connector'='filesystem','format'='json','path'='" + files.toUri() + "')");
        table.executeSql("CREATE TABLE text_results(k INT,s STRING) WITH"
            + " ('connector'='json-utf16-results','raw-bytes'='true')");
        table.executeSql("CREATE TABLE extrema_results(k INT,lo STRING,hi STRING) WITH"
            + " ('connector'='json-utf16-results','raw-bytes'='true')");
        for (String sql : List.of(
            "INSERT INTO text_results SELECT k,p.s FROM src",
            "INSERT INTO extrema_results SELECT k,MIN(s),MAX(s) FROM src GROUP BY k",
            "INSERT INTO extrema_results SELECT CAST(0 AS INT),MIN(s),MAX(s) FROM src")) {
          var scan = NativePlanner.install(table);
          String plan = table.explainSql(sql) + "\n" + scan.explainSummary();
          boolean projection = sql.contains("text_results");
          String operator = projection ? "NativeCalc" : "NativeColumnarGroupAggregate";
          if (enabled && (!miniBatch || projection)) assertTrue(plan.contains(operator), plan);
          var job = table.executeSql(sql).getJobClient().orElseThrow();
          List<String> rows = job.getJobExecutionResult().get()
              .getAccumulatorResult(Utf16ResultTableFactory.RESULTS);
          assertTrue(rows != null && !rows.isEmpty(), plan);
          if (enabled) {
            assertEquals(expected.get(sql), collapse(rows), sql);
            assertTrue(metrics.recordsIn(job.getJobID().toString(),
                projection ? "NativeCalc" : "NativeColumnarGroupAggExecNode") > 0,
                () -> plan + "\n" + metrics.taskNames(""));
            if (miniBatch && sql.contains("GROUP BY"))
              assertTrue(metrics.recordsIn(job.getJobID().toString(),
                  "NativeColumnarLocalGroupAggExecNode") > 0, metrics.taskNames("").toString());
          } else {
            var result = collapse(rows);
            if (miniBatch && sql.contains("GROUP BY")) {
              String unicodeOrder = bundleRows == 1 ? "1:7oCA:8J+YgA==" : "1:8J+YgA==:7oCA";
              assertEquals(1L, result.get(List.of(unicodeOrder)),
                  "The two controlled bundle sizes must cover binary and Java-cache extrema order");
            }
            expected.put(sql, result);
          }
        }
      }
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void nestedUnverifiedStringsStillKeepTheStatefulConsumerOnFlink() throws Exception {
    var config = new Configuration();
    var table = NativePlannerTestEnvironment.create(config);
    table.executeSql(
        "CREATE TABLE nested_text(k INT, v BIGINT, s ARRAY<STRING>) WITH"
            + " ('connector'='filesystem','format'='json','path'='"
            + files.toUri()
            + "')");
    String plan =
        NativePlanner.explain(
            table, "SELECT a.k,a.s,b.s FROM nested_text a JOIN nested_text b ON a.k=b.k");
    assertFalse(plan.contains("NativeColumnarUpdatingJoin"), plan);
    assertTrue(plan.contains("no verified UTF-8 or byte representation"), plan);
  }

  private static java.util.Map<List<Object>, Long> collapse(List<String> rows) {
    List<List<Object>> normalized = new ArrayList<>();
    for (String row : rows) {
      var parts = row.split(":", 2);
      normalized.add(List.of(parts[0], parts[1]));
    }
    return NativeParity.collapsedChangelog(normalized);
  }
}
