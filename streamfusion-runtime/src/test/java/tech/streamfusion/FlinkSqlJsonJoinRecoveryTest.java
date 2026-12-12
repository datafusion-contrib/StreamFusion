package tech.streamfusion;

import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.types.Row;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class FlinkSqlJsonJoinRecoveryTest {
  @org.junit.jupiter.api.Test
  void loadedStockPlanEvaluatesTheDynamicPredicate(
      @org.junit.jupiter.api.io.TempDir java.nio.file.Path output) throws Exception {
    var expected = java.util.stream.IntStream.range(0, 16)
        .mapToObj(k -> k + "," + (k + 16)).sorted().collect(java.util.stream.Collectors.toList());
    try (var metrics = new RecoveryExecutionMetrics()) {
      var config = new org.apache.flink.configuration.Configuration();
      metrics.setAsContext(config, 2, 128L << 20);
      config.setString("parallelism.default", "2");
      config.setString("table.exec.uid.generation", "DISABLED");
      for (boolean nativeRun : new boolean[] {false, true}) {
        config.setString("streamfusion.native.enabled", Boolean.toString(nativeRun));
        var table = NativePlannerTestEnvironment.create(config);
        String source = " WITH ('connector'='datagen',"
            + "'fields.k.kind'='sequence','fields.k.start'='0','fields.k.end'='15',"
            + "'fields.v.kind'='sequence','fields.v.start'='16','fields.v.end'='31')";
        table.executeSql("CREATE TABLE docs(k INT,v INT, d AS CONCAT('[',CAST(v AS STRING),']'))"
            + source);
        table.executeSql("CREATE TABLE paths(k INT,v INT,"
            + "p AS CASE WHEN MOD(v,3)=0 THEN 'lax $[1]' ELSE '$[0]' END,"
            + "expected AS CASE WHEN MOD(v,3)=0 THEN -1 ELSE v END)" + source);
        var sink = output.resolve(nativeRun ? "native" : "stock");
        table.executeSql("CREATE TABLE out_rows(k INT,v INT) WITH ('connector'='filesystem',"
            + "'path'='" + sink.toUri() + "','format'='csv')");
        String sql = "INSERT INTO out_rows SELECT d.k,p.v FROM docs d JOIN paths p ON d.k=p.k "
            + "AND JSON_VALUE(d.d,p.p RETURNING INT DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR)=p.expected";
        String json = table.compilePlanSql(sql).asJsonString();
        var plan = table.loadPlan(org.apache.flink.table.api.PlanReference.fromJsonString(json));
        var result = plan.execute();
        result.await();
        if (nativeRun) {
          var job = result.getJobClient().orElseThrow().getJobID().toString();
          org.junit.jupiter.api.Assertions.assertTrue(
              metrics.recordsIn(job, "NativeColumnarUpdatingJoin") > 0);
        }
        var rows = new java.util.ArrayList<String>();
        try (var files = java.nio.file.Files.walk(sink)) {
          for (var file : files.filter(java.nio.file.Files::isRegularFile)
              .collect(java.util.stream.Collectors.toList())) {
            rows.addAll(java.nio.file.Files.readAllLines(file));
          }
        }
        java.util.Collections.sort(rows);
        org.junit.jupiter.api.Assertions.assertEquals(expected, rows);
      }
    } finally {
      tech.streamfusion.compat.FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"hashmap", "tech.streamfusion.state.RocksDBNativeStateBackendFactory"})
  void serializedDocumentsAndPathsSurviveRepeatedJoinRecovery(String backend) throws Exception {
    var input = List.of(
        Row.of(0, 1, "{\"a\":7}", null, null),
        Row.of(1, 1, null, "$.a", 7),
        Row.of(2, 1, "broken", null, null),
        Row.of(3, 1, null, "$.missing", -1),
        Row.of(4, 1, "{\"a\":8}", null, null),
        Row.of(5, 1, null, "$[", -2),
        Row.of(6, 1, null, null, null),
        Row.of(7, 1, null, "$.a", 8),
        Row.of(8, 1, "{\"a\":7}", null, null),
        Row.of(9, 1, null, "$.a", 7),
        Row.of(10, 2, "{}", null, null),
        Row.of(11, 2, null, "lax $.missing", -1));
    var type = Types.ROW_NAMED(new String[] {"id", "k", "doc", "path", "expected"},
        Types.INT, Types.INT, Types.STRING, Types.STRING, Types.INT);
    var schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("k", DataTypes.INT())
        .column("doc", DataTypes.STRING())
        .column("path", DataTypes.STRING())
        .column("expected", DataTypes.INT())
        .build();
    String sql = "SELECT d.id,p.id FROM "
        + "(SELECT id,k,doc FROM recovery_input WHERE MOD(id,2)=0) d JOIN "
        + "(SELECT id,k,path,expected FROM recovery_input WHERE MOD(id,2)=1) p ON d.k=p.k "
        + "AND JSON_VALUE(d.doc,p.path RETURNING INT "
        + "DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR)=p.expected";
    try (var recovery = new PortableSqlRecovery(backend, input, type, schema, false, 4, 8)
        .withExecutionMetrics()) {
      NativeFailureParity.runRecovery(recovery::uninterrupted, recovery, sql)
          .assertSuccess(NativeFailureParity.Route.NATIVE);
      recovery.verifyRepeatedRecovery();
      RecoveryExecutionMetrics.assertConsumed(
          recovery.nativeExecution(), "NativeColumnarUpdatingJoin");
    }
  }
}
