package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import tech.streamfusion.compat.FlinkTestContexts;

/** Local complete-job admission measurements; source decoding and both transposes stay timed. */
@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class JsonConsumerPipelineBenchmark {
  @TempDir Path directory;

  @Test
  void compareStockAndNativeConsumers() throws Exception {
    int count = Integer.getInteger("json.consumers.rows", 1_000_000);
    int keys = Integer.getInteger("json.consumers.keys", 1024);
    int warmups = Integer.getInteger("json.consumers.warmups", 2);
    int trials = Integer.getInteger("json.consumers.trials", 3);
    assertEquals("false", System.getProperty("streamfusion.exchange.zeroCopyLocal"), "Use -Pbench");
    try (var writer = Files.newBufferedWriter(directory.resolve("rows.json"))) {
      for (int i = 0; i < count; i++) {
        writer.write(
            "{\"k\":"
                + i % keys
                + ",\"v\":"
                + i
                + ",\"s\":\"value-"
                + (i / keys) % 64
                + "\",\"event_type\":2,\"p\":null,\"b\":{\"k\":"
                + i % keys
                + ",\"s\":\"unused\",\"ts\":\"2024-01-01 00:00:01\",\"extra\":{\"v\":"
                + i
                + "}}}\n");
      }
    }
    for (String scenario :
        System.getProperty("json.consumers.scenarios", "rank-aggregate,nested-time-window")
            .split(",")) {
      List<Long> stock = new ArrayList<>();
      List<Long> nativeTimes = new ArrayList<>();
      for (int trial = 0; trial < warmups + trials; trial++) {
        for (int turn = 0; turn < 2; turn++) {
          boolean enabled = (trial + turn) % 2 == 1;
          try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
            var config = new Configuration();
            config.setString("table.optimizer.agg-phase-strategy", "ONE_PHASE");
            metrics.setAsContext(config, 1, 128L << 20);
            var table = NativePlannerTestEnvironment.create(config);
            table.getConfig().set("streamfusion.native.enabled", Boolean.toString(enabled));
            String columns =
                scenario.equals("rank-aggregate")
                    ? "k INT,v BIGINT,s STRING"
                    : "event_type INT,p ROW<k INT,s STRING,ts TIMESTAMP(3)>,"
                        + "b ROW<k INT,s STRING,ts TIMESTAMP(3),extra ROW<v BIGINT>>,"
                        + "t AS CASE WHEN event_type=0 THEN p.ts ELSE b.ts END,"
                        + "WATERMARK FOR t AS t-INTERVAL '4' SECOND";
            table.executeSql(
                "CREATE TABLE src("
                    + columns
                    + ") WITH"
                    + " ('connector'='filesystem','format'='json','path'='"
                    + directory.toUri()
                    + "')");
            String query;
            String operator;
            if (scenario.equals("rank-aggregate")) {
              table.executeSql(
                  "CREATE TABLE out_rows(k INT,mn STRING,mx STRING,n BIGINT)"
                      + " WITH ('connector'='blackhole')");
              query =
                  "SELECT k,MIN(s),MAX(s),COUNT(DISTINCT s) FROM (SELECT k,v,s FROM (SELECT"
                      + " k,v,s,ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC) AS rn FROM src)"
                      + " WHERE rn<=2) GROUP BY k";
              operator = "NativeColumnarGroupAgg";
            } else {
              table.executeSql(
                  "CREATE TABLE out_rows(k INT,n BIGINT) WITH ('connector'='blackhole')");
              query =
                  "SELECT b.k,SUM(b.extra.v) FROM src WHERE event_type=2"
                      + " GROUP BY b.k,TUMBLE(t,INTERVAL '1' MINUTE)";
              operator = "NativeColumnarWindowAgg";
            }
            String sql = "INSERT INTO out_rows " + query;
            var scan = tech.streamfusion.planner.NativePlanner.install(table);
            String plan = table.explainSql(sql);
            var client = table.executeSql(sql).getJobClient().orElseThrow();
            long millis = client.getJobExecutionResult().get().getNetRuntime();
            if (enabled && !Boolean.getBoolean("json.consumers.previousRoute")) {
              assertTrue(plan.contains("RowDataToArrow") && plan.contains("ArrowToRowData"), plan);
              assertTrue(
                  metrics.recordsIn(client.getJobID().toString(), operator) > 0,
                  () ->
                      plan
                          + "\n"
                          + scan.explainSummary()
                          + "\n"
                          + metrics.nativeOperators()
                          + "\n"
                          + metrics.taskNames(""));
              if (scenario.equals("rank-aggregate"))
                assertTrue(
                    metrics.recordsIn(client.getJobID().toString(), "NativeColumnarTopN") > 0);
            } else if (enabled) {
              assertEquals(0, metrics.recordsIn(client.getJobID().toString(), "NativeCalc"), plan);
              assertEquals(
                  0,
                  metrics.recordsIn(client.getJobID().toString(), "NativeWatermarkAssigner"),
                  plan);
              if (scenario.equals("rank-aggregate"))
                assertEquals(
                    0,
                    metrics.recordsIn(client.getJobID().toString(), "NativeColumnarGroupAgg"),
                    plan);
              else assertTrue(metrics.recordsIn(client.getJobID().toString(), operator) > 0, plan);
            }
            if (trial >= warmups) (enabled ? nativeTimes : stock).add(millis);
          } finally {
            FlinkTestContexts.clearForRemoteSubmission();
          }
        }
      }
      System.out.printf(
          Locale.ROOT,
          "[json-consumers] scenario=%s rows=%d keys=%d stockNetMillis=%s nativeNetMillis=%s%n",
          scenario,
          count,
          keys,
          stock,
          nativeTimes);
    }
  }
}
