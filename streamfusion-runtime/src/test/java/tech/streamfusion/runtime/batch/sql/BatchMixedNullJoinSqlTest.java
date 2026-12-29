package tech.streamfusion.runtime.batch.sql;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.RecoveryExecutionMetrics;

class BatchMixedNullJoinSqlTest {
  private static final String RESIDUAL_QUERY = "SELECT l.id,r.id FROM l FULL JOIN r ON "
      + "l.a IS NOT DISTINCT FROM r.a AND l.b=r.b "
      + "AND CAST(100 AS BIGINT) / (COALESCE(l.b,0)+COALESCE(r.b,0)) > l.id-r.id";

  @ParameterizedTest
  @CsvSource({"hash,INNER", "hash,LEFT", "hash,FULL", "merge,INNER", "merge,LEFT", "merge,FULL",
      "nested,INNER", "nested,LEFT", "nested,FULL"})
  void mixedKeysPreserveDuplicatesAndUnmatchedNullRows(String algorithm, String kind)
      throws Exception {
    verify(algorithm, "SELECT l.id,r.id FROM l " + kind + " JOIN r ON "
        + "l.a IS NOT DISTINCT FROM r.a AND l.b=r.b");
  }

  @ParameterizedTest
  @ValueSource(strings = {"hash", "merge", "nested"})
  void optimizerSimplificationOfNotNullKeysKeepsTheNativeJoin(String algorithm) throws Exception {
    verify(algorithm, "SELECT l.id,r.id FROM l FULL JOIN r ON "
        + "l.a IS NOT DISTINCT FROM r.a AND l.required_key IS NOT DISTINCT FROM r.required_key");
  }

  @ParameterizedTest
  @ValueSource(strings = {"hash", "merge"})
  void nullRejectedCandidatesDoNotEvaluateTheResidual(String algorithm) throws Exception {
    verify(algorithm, RESIDUAL_QUERY);
  }

  @Test
  void unverifiedNestedLoopResidualRetainsExplicitFallback() throws Exception {
    var config = new Configuration();
    config.setString("streamfusion.native.enabled", "true");
    config.setString("table.exec.disabled-operators", "HashJoin,SortMergeJoin");
    var env = NativePlannerTestEnvironment.createBatch(config);
    fixtures(env);
    String plan = tech.streamfusion.planner.NativePlanner.explain(env, RESIDUAL_QUERY);
    assertFalse(plan.contains("NativeJoin"), plan);
    assertTrue(plan.contains("batch join: predicate expression is unsupported"), plan);
  }

  @ParameterizedTest
  @ValueSource(strings = {"EXISTS", "NOT EXISTS"})
  void semiAndAntiJoinsRetainThePerKeyNullRules(String existence) throws Exception {
    verify("hash", "SELECT l.id FROM l WHERE " + existence
        + " (SELECT * FROM r WHERE l.a IS NOT DISTINCT FROM r.a AND l.b=r.b)");
  }

  @ParameterizedTest
  @ValueSource(strings = {"l", "r"})
  void eitherBroadcastBuildSideKeepsTheKeyRules(String build) throws Exception {
    verify("hash", "SELECT /*+ BROADCAST(" + build + ") */ l.id,r.id FROM l INNER JOIN r ON "
        + "l.a IS NOT DISTINCT FROM r.a AND l.b=r.b");
  }

  private static void verify(String algorithm, String sql) throws Exception {
    var config = new Configuration();
    config.setString("parallelism.default", "2");
    config.setString("table.exec.resource.default-parallelism", "2");
    config.setString("execution.batch.adaptive.auto-parallelism.enabled", "false");
    config.setString("table.optimizer.join.broadcast-threshold", "-1");
    config.setString("table.exec.disabled-operators", algorithm.equals("hash")
        ? "NestedLoopJoin,SortMergeJoin" : algorithm.equals("merge")
            ? "HashJoin,NestedLoopJoin" : "HashJoin,SortMergeJoin");
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      metrics.setAsContext(config, 2, 128L << 20);
      config.setString("streamfusion.native.enabled", "false");
      var stock = NativePlannerTestEnvironment.createBatch(config);
      config.setString("streamfusion.native.enabled", "true");
      var nativeEnv = NativePlannerTestEnvironment.createBatch(config);
      for (var env : List.of(stock, nativeEnv)) fixtures(env);
      String plan = nativeEnv.explainSql(sql);
      assertTrue(plan.contains("NativeJoin"), plan);
      var expected = sorted(stock.executeSql(sql));
      var result = nativeEnv.executeSql(sql);
      String job = result.getJobClient().orElseThrow().getJobID().toString();
      assertEquals(expected, sorted(result), sql);
      assertTrue(metrics.recordsIn(job, "NativeJoin") > 0, sql);
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  private static void fixtures(TableEnvironment env) {
    env.executeSql("CREATE TABLE seq(id BIGINT NOT NULL) WITH ('connector'='datagen',"
        + "'number-of-rows'='18','fields.id.kind'='sequence','fields.id.start'='0','fields.id.end'='17')");
    for (String name : List.of("l", "r")) {
      env.executeSql("CREATE VIEW " + name + " AS SELECT id,"
          + " CASE WHEN MOD(id,6)<2 THEN CAST(NULL AS BIGINT) "
          + "WHEN MOD(id,6)<4 THEN CAST(1 AS BIGINT) ELSE MOD(id,6) END a,"
          + " CASE WHEN MOD(id,6) IN (0,2) THEN CAST(NULL AS INT) ELSE 7 END b,"
          + " id required_key FROM seq WHERE " + (name.equals("l") ? "id<12" : "id>=6"));
    }
  }

  private static List<String> sorted(org.apache.flink.table.api.TableResult result) throws Exception {
    var rows = new ArrayList<>(BatchSqlTestSupport.collect(result));
    rows.sort(String::compareTo);
    return rows;
  }
}
