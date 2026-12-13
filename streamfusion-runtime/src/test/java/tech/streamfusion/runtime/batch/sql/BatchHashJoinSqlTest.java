package tech.streamfusion.runtime.batch.sql;

import tech.streamfusion.RecoveryExecutionMetrics;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BatchHashJoinSqlTest {
  @ParameterizedTest
  @ValueSource(strings = {"NestedLoopJoin,SortMergeJoin", "HashJoin,NestedLoopJoin"})
  void generatedSqlJsonResidualUsesSerializedJoinCandidates(String disabled) throws Exception {
    try (var metrics = new RecoveryExecutionMetrics()) {
      metrics.setAsContext(new Configuration(), 2, 128L << 20);
      var config = new Configuration();
      config.setString("execution.batch.adaptive.auto-parallelism.enabled", "false");
      config.setString("table.exec.resource.default-parallelism", "2");
      config.setString("table.optimizer.join.broadcast-threshold", "-1");
      config.setString("table.exec.disabled-operators", disabled);
      var stock = BatchSqlTestSupport.environment(false, 31, config);
      var nativeEnv = BatchSqlTestSupport.environment(true, 31, config);
      for (var env : List.of(stock, nativeEnv)) {
        env.executeSql("CREATE VIEW docs AS SELECT id,MOD(id,3) k, CASE MOD(id,4) "
            + "WHEN 0 THEN '{\"a\":7}' WHEN 1 THEN '{\"b\":8}' WHEN 2 THEN 'broken' "
            + "ELSE CAST(NULL AS STRING) END AS j FROM input WHERE id<12");
        env.executeSql("CREATE VIEW paths AS SELECT id,MOD(id,3) k, CASE MOD(id,4) "
            + "WHEN 0 THEN '$.a' WHEN 1 THEN '$.b' WHEN 2 THEN '$[' ELSE 'lax $.missing' "
            + "END AS p, CASE MOD(id,4) WHEN 0 THEN 7 WHEN 1 THEN 8 WHEN 2 THEN -2 "
            + "ELSE -1 END AS expected FROM input WHERE id BETWEEN 12 AND 23");
      }
      String sql = "SELECT d.id,p.id FROM docs d LEFT JOIN paths p ON d.k=p.k "
          + "AND JSON_VALUE(d.j,p.p RETURNING INT DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR) "
          + "=p.expected ORDER BY d.id,p.id";
      String plan = tech.streamfusion.planner.NativePlanner.explain(nativeEnv, sql);
      assertTrue(plan.contains("NativeJoin"), plan);
      var result = nativeEnv.executeSql(sql);
      var job = result.getJobClient().orElseThrow().getJobID().toString();
      assertEquals(BatchSqlTestSupport.collect(stock.executeSql(sql)), BatchSqlTestSupport.collect(result));
      assertTrue(metrics.recordsIn(job, "NativeJoin") > 0);
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void boundedHashAndBroadcastJoinsKeepNullsDuplicatesAndOuterRows() throws Exception {
    try (var metrics = new RecoveryExecutionMetrics()) {
      metrics.setAsContext(new Configuration(), 2, 128L << 20);
      Configuration config = new Configuration();
      config.setString("execution.batch.adaptive.auto-parallelism.enabled", "false");
      config.setString("table.exec.resource.default-parallelism", "2");
      config.setString("pipeline.operator-chaining.enabled", "false");
      var stock = BatchSqlTestSupport.environment(false, 1037, config);
      var nativeEnv = BatchSqlTestSupport.environment(true, 1037, config);
      for (var env : List.of(stock, nativeEnv)) {
        env.executeSql(
            "CREATE VIEW l AS SELECT CASE WHEN MOD(id,17)=0 THEN CAST(NULL AS INT)"
                + " ELSE CAST(MOD(id,31) AS INT) END AS k,id AS v FROM input WHERE id<521");
        env.executeSql(
            "CREATE VIEW r AS SELECT CASE WHEN MOD(id,13)=0 THEN CAST(NULL AS INT)"
                + " ELSE CAST(MOD(id,37) AS INT) END AS k,id AS v FROM input WHERE id<307");
      }
      for (String mode : List.of("hash", "broadcast")) {
        for (var env : List.of(stock, nativeEnv))
          env.getConfig()
              .set(
                  "table.optimizer.join.broadcast-threshold",
                  mode.equals("hash") ? "-1" : "10485760");
        for (String kind : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
          String sql =
              "SELECT "
                  + (mode.equals("broadcast") && !kind.equals("FULL") ? "/*+ BROADCAST(r) */ " : "")
                  + "l.k,l.v,r.k,r.v FROM l "
                  + kind
                  + " JOIN r ON l.k=r.k ORDER BY l.v,r.v";
          System.out.println("[batch-join-check] " + mode + kind);
          String plan = nativeEnv.explainSql(sql);
          assertTrue(
              plan.contains("NativeJoin"),
              tech.streamfusion.planner.NativePlanner.explain(nativeEnv, sql));
          var result = nativeEnv.executeSql(sql);
          String job = result.getJobClient().orElseThrow().getJobID().toString();
          var actual = BatchSqlTestSupport.collect(result);
          assertEquals(BatchSqlTestSupport.collect(stock.executeSql(sql)), actual, mode + kind);
          assertTrue(metrics.recordsIn(job, "NativeJoin") > 0);
        }
      }
      for (String sql :
          List.of(
              "SELECT l.k,l.v,r.k,r.v FROM l FULL JOIN r ON l.k IS NOT DISTINCT FROM r.k ORDER BY"
                  + " l.v,r.v",
              "SELECT l.k,l.v,r.k,r.v FROM l LEFT JOIN (SELECT * FROM r WHERE v<0) r ON l.k=r.k"
                  + " ORDER BY l.v,r.v",
              "SELECT l.k,l.v FROM l WHERE EXISTS (SELECT * FROM r WHERE l.k=r.k) ORDER BY l.v",
              "SELECT l.k,l.v FROM l WHERE NOT EXISTS (SELECT * FROM r WHERE l.k=r.k) ORDER BY l.v",
              "SELECT l.k,l.v FROM l WHERE NOT EXISTS (SELECT * FROM r WHERE v<0 AND l.k=r.k) ORDER"
                  + " BY l.v")) {
        String plan = nativeEnv.explainSql(sql);
        assertTrue(
            plan.contains("NativeJoin"),
            tech.streamfusion.planner.NativePlanner.explain(nativeEnv, sql));
        var result = nativeEnv.executeSql(sql);
        String job = result.getJobClient().orElseThrow().getJobID().toString();
        var actual = BatchSqlTestSupport.collect(result);
        assertEquals(BatchSqlTestSupport.collect(stock.executeSql(sql)), actual, sql);
        assertTrue(metrics.recordsIn(job, "NativeJoin") > 0);
      }

      for (String algorithm : List.of("hash", "nested", "merge")) {
        for (var env : List.of(stock, nativeEnv))
          env.getConfig()
              .set(
                  "table.exec.disabled-operators",
                  algorithm.equals("nested")
                      ? "HashJoin,SortMergeJoin"
                      : algorithm.equals("merge")
                          ? "HashJoin,NestedLoopJoin"
                          : "NestedLoopJoin,SortMergeJoin");
        for (String kind : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
          String sql =
              "SELECT l.k,l.v,r.k,r.v FROM l "
                  + kind
                  + " JOIN r ON l.k=r.k AND l.v<r.v ORDER BY l.v,r.v";
          String plan = nativeEnv.explainSql(sql);
          assertTrue(
              plan.contains("NativeJoin"),
              tech.streamfusion.planner.NativePlanner.explain(nativeEnv, sql));
          var result = nativeEnv.executeSql(sql);
          String job = result.getJobClient().orElseThrow().getJobID().toString();
          var actual = BatchSqlTestSupport.collect(result);
          assertEquals(BatchSqlTestSupport.collect(stock.executeSql(sql)), actual, algorithm + kind);
          assertTrue(metrics.recordsIn(job, "NativeJoin") > 0);
        }
      }

    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }
}
