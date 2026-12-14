package tech.streamfusion.runtime.batch.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.RecoveryExecutionMetrics;
import tech.streamfusion.compat.FlinkTestContexts;
import tech.streamfusion.planner.NativePlanner;

class BatchCoverageSqlTest {
  @TempDir Path files;

  @Test
  void temporalKeysAndExtremaKeepPrecisionAcrossTheExchange() throws Exception {
    var config = new Configuration();
    config.setString("table.optimizer.agg-phase-strategy", "TWO_PHASE");
    config.setString("execution.batch.adaptive.auto-parallelism.enabled", "false");
    config.setString("table.exec.resource.default-parallelism", "2");
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      metrics.setAsContext(config, 2, 128L << 20);
      var stock = BatchSqlTestSupport.environment(false, 259, config);
      var nativeEnv = BatchSqlTestSupport.environment(true, 259, config);
      for (var table : List.of(stock, nativeEnv)) {
        table.getConfig().setLocalTimeZone(ZoneId.of("America/New_York"));
        table.executeSql(
            "CREATE VIEW times AS SELECT id, MOD(id,3) AS k,"
                + " CASE MOD(id,5) WHEN 0 THEN TIMESTAMP '1969-12-31 23:59:59.999998'"
                + " WHEN 1 THEN TIMESTAMP '1969-12-31 23:59:59.999999'"
                + " WHEN 2 THEN TIMESTAMP '2000-02-29 00:00:00.123456' END AS ts,"
                + " CASE WHEN MOD(id,5) <> 4 THEN TO_TIMESTAMP_LTZ((MOD(id,5)-2)*86400001,3)"
                + " END AS ltz,"
                + " CASE MOD(id,3) WHEN 0 THEN TIME '00:00:00' WHEN 1 THEN TIME '23:59:59'"
                + " END AS tm FROM input");
      }
      for (String field : List.of("ts", "ltz", "tm")) {
        parity(
            stock,
            nativeEnv,
            metrics,
            "SELECT " + field + ", COUNT(*) FROM times GROUP BY " + field,
            true,
            "NativeAggregate");
      }
      for (String field : List.of("ts", "ltz")) {
        parity(
            stock,
            nativeEnv,
            metrics,
            "SELECT id, ROW_NUMBER() OVER"
                + "(PARTITION BY k ORDER BY "
                + field
                + " DESC NULLS FIRST,id)"
                + " FROM times",
            true,
            "NativeWindow");
      }
      parity(
          stock,
          nativeEnv,
          metrics,
          "SELECT k, MIN(ts) FILTER(WHERE MOD(id,2)=0), MAX(ltz), COUNT(*) FROM times GROUP BY k",
          true,
          "NativeAggregate");
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @ParameterizedTest
  @CsvSource({"ONE_PHASE, false", "TWO_PHASE, false", "ONE_PHASE, true", "TWO_PHASE, true"})
  void auxiliaryPayloadsStayInTheirOwnPartialFields(String phase, boolean sortAgg)
      throws Exception {
    var config = new Configuration();
    config.setString("table.optimizer.agg-phase-strategy", phase);
    if (sortAgg) config.setString("table.exec.disabled-operators", "HashAgg");
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      metrics.setAsContext(config, 2, 128L << 20);
      var stock = BatchSqlTestSupport.environment(false, 187, config);
      var nativeEnv = BatchSqlTestSupport.environment(true, 187, config);
      for (var table : List.of(stock, nativeEnv)) {
        table.executeSql(
            "CREATE TABLE keyed_input(k INT, v BIGINT, s STRING,"
                + " PRIMARY KEY(k) NOT ENFORCED) WITH ('connector'='datagen','number-of-rows'='16',"
                + " 'fields.k.kind'='sequence','fields.k.start'='1','fields.k.end'='16',"
                + " 'fields.v.kind'='sequence','fields.v.start'='37','fields.v.end'='52')");
      }
      String sql = "SELECT k,v,COUNT(*) FROM keyed_input GROUP BY k,v";
      String stockPlan = stock.explainSql(sql);
      assertTrue(stockPlan.contains("auxGrouping"), stockPlan);
      parity(stock, nativeEnv, metrics, sql, true, "NativeAggregate");
      parity(
          stock,
          nativeEnv,
          metrics,
          "SELECT k,payload,COUNT(*) FROM (SELECT k,CASE WHEN MOD(v,2)=0"
              + " THEN CAST(v AS STRING) END AS payload FROM keyed_input) GROUP BY k,payload",
          true,
          "NativeAggregate");
      parity(
          stock,
          nativeEnv,
          metrics,
          "SELECT k, MIN(s), MAX(s) FROM (SELECT MOD(k,3) AS k,"
              + " CASE MOD(v,5) WHEN 0 THEN '😀' WHEN 1 THEN '' WHEN 2 THEN 'a' END AS s"
              + " FROM keyed_input) GROUP BY k",
          true,
          "NativeAggregate");
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void unorderedFirstAndLastSkipNullsAndKeepTheTaskInputSequence() throws Exception {
    var config = new Configuration();
    config.setString("table.optimizer.agg-phase-strategy", "TWO_PHASE");
    config.setString("table.exec.resource.default-parallelism", "1");
    config.setString("streamfusion.transpose.batchRows", "23");
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      metrics.setAsContext(config, 1, 128L << 20);
      var stock = BatchSqlTest.environment(false, 259, config);
      var nativeEnv = BatchSqlTest.environment(true, 259, config);
      for (String filter : List.of("", " WHERE id < 0")) {
        parity(
            stock,
            nativeEnv,
            metrics,
            "SELECT FIRST_VALUE(v),LAST_VALUE(v) FILTER(WHERE MOD(id,2)=0)"
                + " FROM (SELECT id, CASE WHEN id>2 AND id<257 THEN id END AS v FROM input)"
                + filter,
            filter.isEmpty(),
            "NativeAggregate");
      }
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void windowTableFunctionsKeepBoundsMultiplicityAndTypes() throws Exception {
    var config = new Configuration();
    config.setString("table.optimizer.agg-phase-strategy", "TWO_PHASE");
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      metrics.setAsContext(config, 2, 128L << 20);
      var stock = BatchSqlTestSupport.environment(false, 37, config);
      var nativeEnv = BatchSqlTestSupport.environment(true, 37, config);
      for (var table : List.of(stock, nativeEnv)) {
        table.getConfig().setLocalTimeZone(ZoneId.of("America/New_York"));
        table.executeSql(
            "CREATE VIEW events AS SELECT id, CASE WHEN MOD(id,7) <> 0"
                + " THEN TO_TIMESTAMP_LTZ((id-17)*1000,3) END AS ts FROM input");
      }
      for (String assignment :
          List.of(
              "TUMBLE(TABLE events,DESCRIPTOR(ts),INTERVAL '10' SECOND,INTERVAL '2' SECOND)",
              "HOP(TABLE events,DESCRIPTOR(ts),INTERVAL '5' SECOND,INTERVAL '10' SECOND)",
              "CUMULATE(TABLE events,DESCRIPTOR(ts),INTERVAL '5' SECOND,INTERVAL '15' SECOND)")) {
        String from = " FROM TABLE(" + assignment + ")";
        parity(
            stock,
            nativeEnv,
            metrics,
            "SELECT id,window_start,window_end,window_time" + from,
            true,
            "NativeWindowTableFunction");
        parity(
            stock,
            nativeEnv,
            metrics,
            "SELECT window_start,window_end,COUNT(*)" + from + " GROUP BY window_start,window_end",
            true,
            "NativeWindowTableFunction",
            "NativeAggregate");
      }
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void textIngressAdmitsCaseConversionAndCountsWithoutReadingStrings() throws Exception {
    Files.writeString(
        files.resolve("input.json"),
        "{\"id\":1,\"s\":\"İß😀\"}\n{\"id\":2,\"s\":\"\\uD800\"}\n{\"id\":3,\"s\":null}\n");
    Path json = files.resolve("input.json");
    Path csv = files.resolve("input.csv");
    Files.writeString(csv, "1,İß😀\n2,café\n3,\n");
    var config = new Configuration();
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      metrics.setAsContext(config, 1, 128L << 20);
      var stock = BatchSqlTest.environment(false, 15, config);
      var nativeEnv = BatchSqlTest.environment(true, 15, config);
      for (var table : List.of(stock, nativeEnv)) {
        table.executeSql(
            "CREATE TABLE docs(id INT, s STRING) WITH"
                + " ('connector'='filesystem','format'='json','path'='"
                + json.toUri()
                + "')");
        table.executeSql(
            "CREATE TABLE csv_docs(id INT, s STRING) WITH"
                + " ('connector'='filesystem','format'='csv','path'='"
                + csv.toUri()
                + "')");
      }
      parity(stock, nativeEnv, metrics, "SELECT UPPER(s),LOWER(s) FROM docs", true, "NativeCalc");
      parity(stock, nativeEnv, metrics, "SELECT COUNT(*) FROM docs", true, "NativeAggregate");
      parity(
          stock, nativeEnv, metrics, "SELECT UPPER(s),LOWER(s) FROM csv_docs", true, "NativeCalc");
      nativeEnv.executeSql(
          "CREATE TABLE generated_text(s STRING) WITH"
              + " ('connector'='datagen','number-of-rows'='17')");
      String generated = "SELECT UPPER(s),LOWER(s) FROM generated_text";
      String plan = NativePlanner.explain(nativeEnv, generated);
      assertTrue(plan.contains("NativeCalc"), plan);
      var generatedResult = nativeEnv.executeSql(generated);
      String job = generatedResult.getJobClient().orElseThrow().getJobID().toString();
      try (var rows = generatedResult.collect()) {
        int count = 0;
        while (rows.hasNext()) {
          var row = rows.next();
          assertEquals(
              row.getField(0), row.getField(1).toString().toUpperCase(java.util.Locale.ROOT));
          count++;
        }
        assertEquals(17, count);
      }
      assertTrue(metrics.recordsIn(job, "NativeCalc") > 0, plan);
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  private static void parity(
      TableEnvironment stock,
      TableEnvironment accelerated,
      RecoveryExecutionMetrics metrics,
      String sql,
      boolean consumesInput,
      String... operators)
      throws Exception {
    String plan = NativePlanner.explain(accelerated, sql);
    for (String operator : operators) assertTrue(plan.contains(operator), () -> sql + "\n" + plan);
    assertEquals(
        stock.sqlQuery(sql).getResolvedSchema().getColumnDataTypes(),
        accelerated.sqlQuery(sql).getResolvedSchema().getColumnDataTypes());
    var result = accelerated.executeSql(sql);
    String job = result.getJobClient().orElseThrow().getJobID().toString();
    var actual = new ArrayList<>(BatchSqlTestSupport.collect(result));
    var expected = new ArrayList<>(BatchSqlTestSupport.collect(stock.executeSql(sql)));
    actual.sort(String::compareTo);
    expected.sort(String::compareTo);
    assertEquals(expected, actual, sql);
    if (consumesInput) {
      for (String operator : operators)
        assertTrue(metrics.recordsIn(job, operator) > 0, operator + " did not consume " + sql);
    }
  }
}
