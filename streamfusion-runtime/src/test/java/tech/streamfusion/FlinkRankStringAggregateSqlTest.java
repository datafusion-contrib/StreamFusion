package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.compat.FlinkTestContexts;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkRankStringAggregateSqlTest {
  @TempDir Path files;

  private static final String QUERY =
      "SELECT k,MIN(s),MAX(s),COUNT(DISTINCT s) FROM (SELECT k,v,s FROM ("
          + "SELECT k,v,s,ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC) AS rn"
          + " FROM src) WHERE rn<=2) GROUP BY k";

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void jsonRankAndRetractingAggregateBothConsumeNativeInput(int bound) throws Exception {
    Files.writeString(files.resolve("rows.json"),
        "{\"k\":1,\"v\":10,\"s\":\"alpha\"}\n"
            + "{\"k\":1,\"v\":20,\"s\":\"beta\"}\n"
            + "{\"k\":1,\"v\":30,\"s\":\"\\uD800\"}\n"
            + "{\"k\":2,\"v\":40,\"s\":null}\n"
            + "{\"k\":2,\"v\":50,\"s\":\"\"}\n"
            + "{\"k\":2,\"v\":60,\"s\":\"\"}\n"
            + "{\"k\":3,\"v\":70,\"s\":\"\\uE000\"}\n"
            + "{\"k\":3,\"v\":80,\"s\":\"\\uD83D\\uDE00\"}\n");
    try (var metrics = new RecoveryExecutionMetrics()) {
      var config = new Configuration();
      config.setString("parallelism.default", "2");
      config.setString("streamfusion.transpose.batchRows", "2");
      config.setString("table.optimizer.agg-phase-strategy", "ONE_PHASE");
      metrics.setAsContext(config, 2, 128L << 20);
      java.util.Map<List<Object>, Long> expected = null;
      for (boolean enabled : List.of(false, true)) {
        var table = NativePlannerTestEnvironment.create(config);
        table.getConfig().set("streamfusion.native.enabled", Boolean.toString(enabled));
        table.executeSql("CREATE TABLE src(k INT,v BIGINT,s STRING) WITH"
            + " ('connector'='filesystem','format'='json','path'='" + files.toUri() + "')");
        String query = QUERY.replace("rn<=2", "rn<=" + bound);
        String plan = table.explainSql(query);
        var result = table.executeSql(query);
        var rows = new ArrayList<List<Object>>();
        try (var iterator = result.collect()) {
          while (iterator.hasNext()) {
            Row row = iterator.next();
            var value = new ArrayList<Object>();
            value.add(row.getKind().shortString());
            for (int i = 0; i < row.getArity(); i++) value.add(row.getField(i));
            rows.add(value);
          }
        }
        assertFalse(rows.isEmpty());
        if (enabled) {
          assertEquals(expected, NativeParity.collapsedChangelog(rows), plan);
          String job = result.getJobClient().orElseThrow().getJobID().toString();
          for (String operator : List.of("NativeColumnarTopNExecNode", "NativeColumnarGroupAggExecNode"))
            assertTrue(metrics.recordsIn(job, operator) > 0, () -> plan + "\n" + metrics.taskNames(job));
        } else expected = NativeParity.collapsedChangelog(rows);
      }
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @ParameterizedTest
  @CsvSource({"false,1", "true,1", "false,2", "true,2"})
  void ordinaryAndReloadedInsertsConsumeRankAndAggregate(boolean compiled, int bound) throws Exception {
    Files.writeString(files.resolve("rows.json"),
        "{\"k\":1,\"v\":10,\"s\":\"alpha\"}\n{\"k\":1,\"v\":20,\"s\":\"beta\"}\n"
            + "{\"k\":1,\"v\":30,\"s\":\"\\uD800\"}\n{\"k\":2,\"v\":40,\"s\":null}\n"
            + "{\"k\":2,\"v\":50,\"s\":\"\"}\n{\"k\":3,\"v\":60,\"s\":\"\\uD83D\\uDE00\"}\n");
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      var config = new Configuration();
      config.setString("streamfusion.transpose.batchRows", "2");
      config.setString("table.optimizer.agg-phase-strategy", "ONE_PHASE");
      metrics.setAsContext(config, 1, 128L << 20);
      var table = NativePlannerTestEnvironment.create(config);
      table.executeSql("CREATE TABLE src(k INT,v BIGINT,s STRING) WITH"
          + " ('connector'='filesystem','format'='json','path'='" + files.toUri() + "')");
      table.executeSql("CREATE TABLE out_rows(k INT,mn STRING,mx STRING,n BIGINT)"
          + " WITH ('connector'='blackhole')");
      String sql = "INSERT INTO out_rows " + QUERY.replace("rn<=2", "rn<=" + bound);
      var result = compiled ? table.loadPlan(PlanReference.fromJsonString(
          table.compilePlanSql(sql).asJsonString())).execute() : table.executeSql(sql);
      result.await();
      String job = result.getJobClient().orElseThrow().getJobID().toString();
      for (String operator : List.of("NativeColumnarTopN", "NativeColumnarGroupAgg"))
        assertTrue(metrics.recordsIn(job, operator) > 0, () -> metrics.taskNames(job).toString());
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"hashmap", "rocksdb"})
  void rankAggregateStateSurvivesRepeatedRecovery(String backend) {
    var input = new ArrayList<Row>();
    for (int i = 0; i < 48; i++) {
      String text = i % 7 == 0 ? null : i % 7 == 1 ? "" : i % 7 == 2 ? "\uE000"
          : i % 7 == 3 ? "\uD83D\uDE00" : "s" + i % 5;
      input.add(Row.of(i % 4, (long) i, text));
    }
    var type = Types.ROW_NAMED(new String[] {"k", "v", "s"}, Types.INT, Types.LONG, Types.STRING);
    var schema = Schema.newBuilder().column("k", DataTypes.INT())
        .column("v", DataTypes.BIGINT()).column("s", DataTypes.STRING()).build();
    String factory = backend.equals("rocksdb")
        ? "tech.streamfusion.state.RocksDBNativeStateBackendFactory" : backend;
    try (var recovery = new PortableSqlRecovery(factory, input, type, schema, false, 11, 33)
        .withExecutionMetrics()) {
      var runs = NativeFailureParity.runRecovery(recovery::uninterrupted, recovery::get,
          QUERY.replace("FROM src", "FROM recovery_input"));
      assertNull(runs.host().failure(), runs::toString);
      assertNull(runs.nativeRun().failure(), runs::toString);
      assertEquals(NativeFailureParity.Route.NATIVE, runs.nativeRun().route(), runs::toString);
      assertEquals(runs.host().resultTypes(), runs.nativeRun().resultTypes());
      assertEquals(NativeParity.collapsedChangelog(runs.host().rows()),
          NativeParity.collapsedChangelog(runs.nativeRun().rows()));
      for (String operator : List.of("NativeColumnarTopN", "NativeColumnarGroupAgg"))
        RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), operator);
      recovery.verifyRepeatedRecovery();
    }
  }
}
