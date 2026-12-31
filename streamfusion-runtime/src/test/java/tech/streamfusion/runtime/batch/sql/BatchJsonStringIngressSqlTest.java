package tech.streamfusion.runtime.batch.sql;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.RecoveryExecutionMetrics;
import tech.streamfusion.compat.FlinkTestContexts;

class BatchJsonStringIngressSqlTest {
  @TempDir Path files;

  @ParameterizedTest
  @ValueSource(strings = {"sort", "limit", "inner", "left", "full", "nullSafe", "mixedNull", "merge", "broadcast",
    "group", "distinct", "sortGroup", "over"})
  void jsonStringsReachVerifiedConsumersWithNativeWork(String shape) throws Exception {
    Files.writeString(files.resolve("input.json"),
        "{\"a\":1,\"b\":11,\"c\":\"beta\"}\n"
        + "{\"a\":1,\"b\":12,\"c\":\"alpha\"}\n"
        + "{\"a\":3,\"b\":13,\"c\":null}\n"
        + "{\"a\":4,\"b\":14,\"c\":\"\"}\n"
        + "{\"a\":5,\"b\":15,\"c\":\"\\uE000\"}\n"
        + "{\"a\":6,\"b\":16,\"c\":\"\\uD83D\\uDE00\"}\n"
        + "{\"a\":7,\"b\":17,\"c\":\"\\uD800\"}\n"
        + "{\"a\":7,\"b\":20,\"c\":\"beta\"}\n"
        + "{\"a\":null,\"b\":18,\"c\":\"?\"}\n"
        + "{\"a\":null,\"b\":19,\"c\":\"\\uFFFD\"}\n");
    String query;
    boolean ordered = shape.equals("sort") || shape.equals("limit");
    String operator;
    if (shape.equals("group") || shape.equals("sortGroup")) {
      query = "SELECT c,COUNT(*),SUM(b) FROM src GROUP BY c";
      operator = "NativeAggregate";
    } else if (shape.equals("distinct")) {
      query = "SELECT DISTINCT c FROM src";
      operator = "NativeAggregate";
    } else if (shape.equals("over")) {
      query = "SELECT a,c,ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) FROM src";
      operator = "NativeWindow";
    } else if (ordered) {
      query = "SELECT a,b,c FROM src ORDER BY c NULLS FIRST,b DESC"
          + (shape.equals("limit") ? " LIMIT 20" : "");
      operator = "NativeSort";
    } else {
      String join = shape.equals("left") ? "LEFT JOIN"
          : shape.equals("full") ? "FULL JOIN" : "JOIN";
      query = "SELECT l.a,l.c,r.c FROM src l " + join + " src r ON l.a"
          + (shape.equals("nullSafe") ? " IS NOT DISTINCT FROM " : "=") + "r.a"
          + (shape.equals("mixedNull") ? " AND l.b IS NOT DISTINCT FROM r.b" : "");
      operator = "NativeJoin";
    }
    try (var metrics = new RecoveryExecutionMetrics()) {
      var config = new Configuration();
      config.setString("parallelism.default", "2");
      config.setString("streamfusion.transpose.batchRows", "2");
      config.setString("table.optimizer.range-sort.enabled", "false");
      config.setString("table.optimizer.join.broadcast-threshold", "-1");
      if (shape.equals("merge"))
        config.setString("table.exec.disabled-operators", "HashJoin,NestedLoopJoin");
      if (shape.equals("sortGroup")) config.setString("table.exec.disabled-operators", "HashAgg");
      if (shape.equals("broadcast"))
        config.setString("table.optimizer.join.broadcast-threshold", "10485760");
      metrics.setAsContext(config, 2, 128L << 20);
      var stock = environment(config, false);
      var nativeTable = environment(config, true);
      var expected = collect(stock.executeSql(query), ordered);
      String plan = nativeTable.explainSql(query);
      assertTrue(plan.contains(operator), plan);
      var result = nativeTable.executeSql(query);
      String job = result.getJobClient().orElseThrow().getJobID().toString();
      assertEquals(expected, collect(result, ordered), plan);
      assertTrue(metrics.recordsIn(job, operator) > 0,
          () -> plan + "\n" + metrics.taskNames(job));
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void unverifiedStringJoinKeysRetainTheirAdmissionGuard() throws Exception {
    Files.writeString(files.resolve("input.json"), "{\"a\":1,\"b\":2,\"c\":\"text\"}\n");
    var table = environment(new Configuration(), true);
    String plan = table.explainSql("SELECT l.a,l.c,r.c FROM src l JOIN src r ON l.c=r.c");
    assertFalse(plan.contains("NativeJoin"), plan);
  }

  private TableEnvironment environment(Configuration config, boolean nativeEnabled) throws Exception {
    var table = NativePlannerTestEnvironment.createBatch(config);
    table.getConfig().set("streamfusion.native.enabled", Boolean.toString(nativeEnabled));
    table.executeSql("CREATE TABLE src(a INT,b BIGINT,c STRING) WITH "
        + "('connector'='filesystem','format'='json','path'='" + files.toUri() + "')");
    return table;
  }

  private static List<String> collect(TableResult result, boolean ordered) throws Exception {
    var rows = new ArrayList<String>();
    try (var iterator = result.collect()) {
      while (iterator.hasNext()) rows.add(iterator.next().toString());
    }
    if (!ordered) rows.sort(String::compareTo);
    return rows;
  }
}
