package tech.streamfusion.runtime.batch.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Test;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.RecoveryExecutionMetrics;

class BatchSqlTest {
  @Test
  void bareJoinAndUnionSubstituteWithoutAProjection() throws Exception {
    var config = new Configuration();
    config.setString("execution.batch.adaptive.auto-parallelism.enabled", "false");
    config.setString("table.exec.resource.default-parallelism", "2");
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      metrics.setAsContext(config, 2, 128L << 20);
      var stock = BatchSqlTestSupport.environment(false, 19, config);
      var nativeEnv = BatchSqlTestSupport.environment(true, 19, config);
      for (var env : List.of(stock, nativeEnv)) {
        env.executeSql(
            "CREATE TABLE a(k INT, v BIGINT) WITH "
                + "('connector'='datagen','number-of-rows'='16','fields.k.kind'='sequence',"
                + "'fields.k.start'='1','fields.k.end'='16','fields.v.kind'='sequence','fields.v.start'='1','fields.v.end'='16')");
        env.executeSql(
            "CREATE TABLE b(j INT, w BIGINT) WITH "
                + "('connector'='datagen','number-of-rows'='16','fields.j.kind'='sequence',"
                + "'fields.j.start'='1','fields.j.end'='16','fields.w.kind'='sequence','fields.w.start'='17','fields.w.end'='32')");
      }
      for (String operator : List.of("NativeJoin", "NativeUnion")) {
        String sql =
            operator.equals("NativeJoin")
                ? "SELECT * FROM a JOIN b ON a.k=b.j"
                : "SELECT * FROM a UNION ALL SELECT * FROM b";
        String plan = nativeEnv.explainSql(sql);
        assertTrue(plan.contains(operator), plan);
        var result = nativeEnv.executeSql(sql);
        var job = result.getJobClient().orElseThrow().getJobID().toString();
        var actual = BatchSqlTestSupport.collect(result);
        var expected = BatchSqlTestSupport.collect(stock.executeSql(sql));
        actual.sort(String::compareTo);
        expected.sort(String::compareTo);
        assertEquals(expected, actual, sql);
        String metricsOperator =
            operator.equals("NativeUnion") ? "NativeBatchUnionSchema" : operator;
        assertTrue(metrics.recordsIn(job, metricsOperator) > 0, metricsOperator);
      }
      nativeEnv.executeSql(
          "CREATE TABLE union_sink(k INT,v BIGINT) WITH ('connector'='blackhole')");
      nativeEnv.executeSql(
          "CREATE TABLE join_sink(k INT,v BIGINT,j INT,w BIGINT) WITH"
              + " ('connector'='blackhole')");
      var statements = nativeEnv.createStatementSet();
      statements.addInsertSql("INSERT INTO union_sink SELECT * FROM a UNION ALL SELECT * FROM b");
      statements.addInsertSql("INSERT INTO join_sink SELECT * FROM a JOIN b ON a.k=b.j");
      String plan = statements.explain();
      assertTrue(plan.contains("NativeUnion") && plan.contains("NativeJoin"), plan);
      var shared = statements.execute();
      var job = shared.getJobClient().orElseThrow().getJobID().toString();
      shared.await();
      assertTrue(metrics.recordsIn(job, "NativeBatchUnionSchema") > 0, plan);
      assertTrue(metrics.recordsIn(job, "NativeJoin") > 0, plan);
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void sharedTransformationsKeepSimplifiedNamesAndOnlyPerimeterTransposes() throws Exception {
    Configuration config = new Configuration();
    config.setString("pipeline.operator-chaining.enabled", "false");
    config.setString("table.exec.simplify-operator-name-enabled", "true");
    try (var metrics = new RecoveryExecutionMetrics()) {
      metrics.setAsContext(config, 1, 0);
      var nativeEnv = environment(true, 13, config);
      String sql =
          "SELECT SHA2(CAST(id AS STRING), 256) FROM input WHERE id < 5 UNION ALL "
              + "SELECT SHA2(CAST(id AS STRING), 256) FROM input WHERE id >= 5";
      nativeEnv.executeSql("CREATE TABLE output(v STRING) WITH ('connector'='blackhole')");
      String plan = nativeEnv.explainSql("INSERT INTO output " + sql);
      String physical =
          plan.substring(
              plan.indexOf("== Optimized Physical Plan =="),
              plan.indexOf("== Optimized Execution Plan =="));
      assertEquals(2, physical.split("RowDataToArrow", -1).length - 1, physical);
      assertEquals(1, physical.split("ArrowToRowData", -1).length - 1, physical);
      assertEquals(collect(environment(false, 13, config), sql), collect(nativeEnv, sql));
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
      for (String operator : List.of("RowDataToArrow", "ArrowToRowData")) {
        var names = metrics.taskNames(operator);
        assertFalse(names.isEmpty(), operator);
        assertTrue(
            names.stream().allMatch(name -> name.startsWith(operator + "ExecNode[")),
            names.toString());
      }
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void parallelBoundedInputsPreserveResults() throws Exception {
    try (var metrics = new RecoveryExecutionMetrics()) {
      metrics.setAsContext(new Configuration(), 2, 0);
      var nativeEnv = environment(true, 2051);
      var stock = environment(false, 2051);
      nativeEnv.getConfig().set("parallelism.default", "2");
      stock.getConfig().set("parallelism.default", "2");
      String sql = "SELECT SHA2(CAST(id * 3 AS STRING), 256) FROM input WHERE MOD(id, 2) = 0";
      String plan = nativeEnv.explainSql(sql);
      assertTrue(plan.contains("NativeCalc"), plan);
      assertEquals(collect(stock, sql), collect(nativeEnv, sql));
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void batchCompilationRetainsTheStockHostContract() throws Exception {
    var stock = environment(false, 3);
    var nativeEnv = environment(true, 3);
    for (var env : List.of(stock, nativeEnv))
      env.executeSql("CREATE TABLE output (value_string STRING) WITH ('connector'='blackhole')");
    String sql = "INSERT INTO output SELECT SHA2(CAST(id AS STRING), 256) FROM input";
    try {
      stock.compilePlanSql(sql);
    } catch (UnsupportedOperationException unsupported) {
      org.junit.jupiter.api.Assertions.assertThrows(
          UnsupportedOperationException.class, () -> nativeEnv.compilePlanSql(sql));
      return;
    }
    String plan = nativeEnv.compilePlanSql(sql).asJsonString();
    assertFalse(plan.contains("batch-exec-native"), plan);
  }

  @Test
  void unchainedBatchStagesExchangeArrowIpc() throws Exception {
    Configuration config = new Configuration();
    config.setString("pipeline.operator-chaining.enabled", "false");
    try (var metrics = new RecoveryExecutionMetrics()) {
      metrics.setAsContext(config, 1, 0);
      String sql = "SELECT id * 2 FROM input WHERE MOD(id, 3) = 0";
      assertEquals(
          collect(environment(false, 3107, config), sql),
          collect(environment(true, 3107, config), sql));
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
      assertTrue(
          metrics.taskNames("NativeCalc").stream().allMatch(name -> name.startsWith("NativeCalc")),
          metrics.taskNames("NativeCalc").toString());
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void calcFlushesShortAndEmptyInputsAndMatchesStock() throws Exception {
    for (int count : new int[] {0, 3, 2051}) {
      try (var metrics = new RecoveryExecutionMetrics()) {
        metrics.setAsContext(new Configuration(), 1, 0);
        TableEnvironment nativeEnv = environment(true, count);
        String sql =
            "SELECT id, id * 3 + 7 AS calculated "
                + "FROM input WHERE MOD(id, 2) = 0 AND id < "
                + count;
        String plan = nativeEnv.explainSql(sql);
        if (count > 0) assertTrue(plan.contains("NativeCalc"), plan);
        List<String> actual = collect(nativeEnv, sql);
        List<String> expected = collect(environment(false, count), sql);
        assertEquals(expected, actual, "count=" + count);
        if (count > 0)
          RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
      } finally {
        tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
      }
    }
  }

  @Test
  void unionCarriesArrowBetweenCalcs() throws Exception {
    try (var metrics = new RecoveryExecutionMetrics()) {
      metrics.setAsContext(new Configuration(), 1, 0);
      String sql =
          "SELECT SHA2(CAST(id * 2 AS STRING), 256) FROM input WHERE id < 5 UNION ALL "
              + "SELECT CAST(id * 3 AS STRING) FROM input WHERE id >= 5";
      var nativeEnv = environment(true, 13);
      String plan = nativeEnv.explainSql(sql);
      assertTrue(plan.contains("NativeUnion"), plan);
      assertEquals(collect(environment(false, 13), sql), collect(nativeEnv, sql));
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void unsupportedInteriorRetainsWholeQueryOnStock() throws Exception {
    var env = environment(true, 10);
    String plan = env.explainSql("SELECT LISTAGG(CAST(id * 2 AS STRING)) FROM input");
    assertFalse(plan.contains("NativeCalc") || plan.contains("NativeAggregate"), plan);
    String scalar = tech.streamfusion.planner.NativePlanner.explain(env, "SELECT id + 1 FROM input");
    assertTrue(scalar.contains("NativeCalc("), scalar);
    assertTrue(scalar.contains("fallback reasons=[]"), scalar);
    for (String operator : List.of("calc", "filter", "union")) {
      var disabled = environment(true, 10);
      disabled.getConfig().set("streamfusion.operator." + operator + ".enabled", "false");
      String disabledPlan =
          disabled.explainSql(
              "SELECT id + 1 FROM input WHERE id < 5 UNION ALL SELECT id + 2 FROM input");
      assertFalse(
          disabledPlan.contains("NativeCalc") || disabledPlan.contains("NativeUnion"),
          disabledPlan);
    }
    env.getConfig().set("streamfusion.native.enabled", "false");
    assertFalse(env.explainSql("SELECT id + 1 FROM input").contains("NativeCalc"));
  }

  static TableEnvironment environment(boolean nativeRun, int count) throws Exception {
    return environment(nativeRun, count, new Configuration());
  }

  static TableEnvironment environment(boolean nativeRun, int count, Configuration options)
      throws Exception {
    Configuration config = new Configuration(options);
    config.setString("streamfusion.native.enabled", Boolean.toString(nativeRun));
    config.setString("parallelism.default", "1");
    var env = NativePlannerTestEnvironment.createBatch(config);
    env.executeSql(
        "CREATE TABLE input (id BIGINT) WITH ('connector'='datagen', "
            + "'rows-per-second'='100000000', "
            + "'number-of-rows'='"
            + Math.max(1, count)
            + "', 'fields.id.kind'='sequence', "
            + "'fields.id.start'='0', 'fields.id.end'='"
            + Math.max(0, count - 1)
            + "')");
    return env;
  }

  static List<String> collect(TableEnvironment env, String sql) throws Exception {
    List<String> result = new ArrayList<>();
    try (var rows = env.executeSql(sql).collect()) {
      while (rows.hasNext()) result.add(rows.next().toString());
    }
    result.sort(Comparator.naturalOrder());
    return result;
  }
}
