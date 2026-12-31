package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.compat.FlinkTestContexts;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkNestedTimeProjectionSqlTest {
  @TempDir Path files;

  @ParameterizedTest
  @ValueSource(strings = {"original", "projection", "window"})
  void nestedTimeReadsDoNotObserveUnusedText(String shape) throws Exception {
    String input =
        "{\"event_type\":2,\"p\":null,\"b\":{\"k\":1,\"s\":\"alpha\",\"ts\":\"2024-01-01 00:00:01\",\"extra\":{\"v\":10}}}\n"
            + "{\"event_type\":0,\"p\":{\"k\":2,\"s\":\"\\uD800\",\"ts\":\"2024-01-01 00:00:03\"},\"b\":null}\n"
            + "{\"event_type\":2,\"p\":null,\"b\":{\"k\":3,\"s\":\"\\uD83D\\uDE00\",\"ts\":\"2024-01-01 00:01:02\",\"extra\":{\"v\":20}}}\n";
    if (!shape.equals("original")) input += "{\"event_type\":2,\"p\":null,\"b\":null}\n"
            + "{\"event_type\":2,\"b\":{\"k\":4,\"s\":\"\\uDC00\",\"ts\":null}}\n"
            + "{\"event_type\":1,\"b\":{\"k\":99,\"ts\":\"2024-01-01 00:02:01\"}}\n";
    Files.writeString(files.resolve("rows.json"), input);
    try (var metrics = new RecoveryExecutionMetrics()) {
      var config = new Configuration();
      config.setString("streamfusion.transpose.batchRows", "2");
      config.setString("table.optimizer.agg-phase-strategy", "ONE_PHASE");
      metrics.setAsContext(config, 1, 128L << 20);
      List<String> expected = null;
      for (boolean enabled : List.of(false, true)) {
        var table = NativePlannerTestEnvironment.create(config);
        table.getConfig().set("streamfusion.native.enabled", Boolean.toString(enabled));
        table.executeSql(sourceDdl(!shape.equals("original")));
        table.executeSql("CREATE VIEW projected AS SELECT CASE WHEN event_type=0 THEN p.k ELSE b.k END AS k,"
            + "t,b.extra.v AS v FROM src WHERE event_type IN (0,2)");
        String sql = !shape.equals("window") ? "SELECT * FROM projected"
            : "SELECT k,TUMBLE_START(t,INTERVAL '1' MINUTE),SUM(v),COUNT(*) FROM projected"
                + " GROUP BY k,TUMBLE(t,INTERVAL '1' MINUTE)";
        String plan = table.explainSql(sql);
        var result = table.executeSql(sql);
        var rows = new ArrayList<String>();
        try (var iterator = result.collect()) {
          while (iterator.hasNext()) rows.add(iterator.next().toString());
        }
        rows.sort(String::compareTo);
        assertFalse(rows.isEmpty());
        if (enabled) {
          assertEquals(expected, rows, plan);
          String job = result.getJobClient().orElseThrow().getJobID().toString();
          for (String operator : List.of("NativeCalc", "NativeWatermarkAssignerExecNode"))
            assertTrue(metrics.recordsIn(job, operator) > 0, () -> plan + "\n" + metrics.taskNames(job));
          if (shape.equals("window"))
            assertTrue(metrics.recordsIn(job, "NativeColumnarWindowAggExecNode") > 0, plan);
        } else expected = rows;
      }
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @Test
  void nullComputedRowtimeStillFailsInBothEngines() throws Exception {
    Files.writeString(files.resolve("rows.json"), "{\"event_type\":2,\"b\":null}\n");
    NativeFailureParity.run(() -> {
      try {
        var table = NativePlannerTestEnvironment.create(new Configuration());
        table.executeSql(sourceDdl(false));
        return table;
      } catch (Exception failure) {
        throw new RuntimeException(failure);
      }
    }, "SELECT b.k,t,b.extra.v FROM src WHERE event_type=2")
        .assertFailure(RuntimeException.class, "RowTime field should not be null",
            NativeFailureParity.Phase.ROW_EVALUATION, NativeFailureParity.Route.NATIVE);
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  void ordinaryAndReloadedInsertsKeepTheTimePipeline(boolean compiled, boolean window)
      throws Exception {
    Path input = Files.createDirectory(files.resolve("input"));
    Files.writeString(input.resolve("rows.json"),
        "{\"event_type\":2,\"b\":{\"k\":1,\"s\":\"\\uD800\",\"ts\":\"2024-01-01 00:00:01\",\"extra\":{\"v\":10}}}\n"
            + "{\"event_type\":0,\"p\":{\"k\":2,\"s\":\"\\uDC00\",\"ts\":\"2024-01-01 00:00:03\"}}\n"
            + "{\"event_type\":2,\"b\":{\"k\":1,\"s\":\"unused\",\"ts\":\"2024-01-01 00:01:02\",\"extra\":{\"v\":20}}}\n");
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      var config = new Configuration();
      config.setString("streamfusion.transpose.batchRows", "2");
      config.setString("table.optimizer.agg-phase-strategy", "ONE_PHASE");
      metrics.setAsContext(config, 1, 128L << 20);
      List<String> expected = null;
      for (boolean enabled : List.of(false, true)) {
        var table = NativePlannerTestEnvironment.create(config);
        table.getConfig().set("streamfusion.native.enabled", Boolean.toString(enabled));
        table.executeSql(sourceDdl(false).replace(files.toUri().toString(), input.toUri().toString()));
        Path output = files.resolve(enabled ? "native-output" : "stock-output");
        table.executeSql("CREATE TABLE out_rows(k INT," + (window ? "v BIGINT" : "t TIMESTAMP(3),v BIGINT")
            + ") WITH ('connector'='filesystem','format'='json','path'='" + output.toUri() + "')");
        String query = window ? "SELECT b.k,SUM(b.extra.v) FROM src WHERE event_type=2"
            + " GROUP BY b.k,TUMBLE(t,INTERVAL '1' MINUTE)"
            : "SELECT b.k,t,b.extra.v FROM src WHERE event_type=2";
        String sql = "INSERT INTO out_rows " + query;
        var result = compiled ? table.loadPlan(PlanReference.fromJsonString(
            table.compilePlanSql(sql).asJsonString())).execute() : table.executeSql(sql);
        result.await();
        var rows = new ArrayList<String>();
        try (var paths = Files.walk(output)) {
          for (Path path : (Iterable<Path>) paths.filter(Files::isRegularFile)
              .filter(path -> !path.getFileName().toString().startsWith("."))::iterator)
            rows.addAll(Files.readAllLines(path));
        }
        rows.sort(String::compareTo);
        assertFalse(rows.isEmpty());
        if (enabled) {
          assertEquals(expected, rows);
          String job = result.getJobClient().orElseThrow().getJobID().toString();
          for (String operator : List.of("NativeCalc", "NativeWatermarkAssigner"))
            assertTrue(metrics.recordsIn(job, operator) > 0, () -> metrics.taskNames(job).toString());
          assertEquals(6, metrics.recordsIn(job, "NativeCalc"),
              () -> "Both pre-watermark and post-watermark Calcs must consume all three source rows: "
                  + metrics.taskNames(job));
          if (window) assertTrue(metrics.recordsIn(job, "NativeColumnarWindowAgg") > 0);
        } else expected = rows;
      }
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"hashmap", "rocksdb"})
  void unusedMalformedNestedTextSurvivesWindowRecovery(String backend) {
    var child = DataTypes.ROW(DataTypes.FIELD("k", DataTypes.INT()),
        DataTypes.FIELD("s", DataTypes.STRING()), DataTypes.FIELD("ts", DataTypes.TIMESTAMP(3)));
    var physical = DataTypes.ROW(DataTypes.FIELD("event_type", DataTypes.INT()),
        DataTypes.FIELD("p", child), DataTypes.FIELD("b", child));
    var schema = Schema.newBuilder().fromRowDataType(physical)
        .columnByExpression("t", "CASE WHEN event_type=0 THEN p.ts ELSE b.ts END")
        .watermark("t", "t-INTERVAL '0.001' SECOND").build();
    var rows = new ArrayList<Row>();
    for (int i = 0; i < 48; i++) rows.add(Row.of(i));
    String factory = backend.equals("rocksdb")
        ? "tech.streamfusion.state.RocksDBNativeStateBackendFactory" : backend;
    try (var recovery = new PortableSqlRecovery(factory, rows,
        Types.ROW_NAMED(new String[] {"sequence"}, Types.INT), schema, false, 11, 33)
        .withInternalRows((RowType) physical.getLogicalType(), row -> {
          int i = (Integer) row.getField(0);
          var text = i % 2 == 0 ? BinaryStringData.fromBytes(new byte[] {(byte) 0xff, (byte) 0xfe})
              : BinaryStringData.fromString("\uD800");
          var value = GenericRowData.of(i % 4, text, TimestampData.fromEpochMillis(i * 100L));
          return i % 2 == 0 ? GenericRowData.of(0, value, null) : GenericRowData.of(2, null, value);
        }).withExecutionMetrics()) {
      String sql = "SELECT k,TUMBLE_START(t,INTERVAL '1' SECOND),COUNT(*) FROM ("
          + "SELECT CASE WHEN event_type=0 THEN p.k ELSE b.k END AS k,t FROM recovery_input)"
          + " GROUP BY k,TUMBLE(t,INTERVAL '1' SECOND)";
      var runs = NativeFailureParity.runRecovery(recovery::uninterrupted, recovery::get, sql);
      assertNull(runs.host().failure(), runs::toString);
      assertNull(runs.nativeRun().failure(), runs::toString);
      assertEquals(NativeFailureParity.Route.NATIVE, runs.nativeRun().route(), runs::toString);
      assertEquals(runs.host().resultTypes(), runs.nativeRun().resultTypes());
      assertEquals(NativeParity.collapsedChangelog(runs.host().rows()),
          NativeParity.collapsedChangelog(runs.nativeRun().rows()));
      for (String operator : List.of("NativeCalc", "NativeWatermarkAssigner", "NativeColumnarWindowAgg"))
        RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), operator);
      recovery.verifyRepeatedRecovery();
    }
  }

  private String sourceDdl(boolean defaultTime) {
    String time = "CASE WHEN event_type=0 THEN p.ts ELSE b.ts END";
    if (defaultTime) time = "COALESCE(" + time + ",TIMESTAMP '2024-01-01 00:01:03')";
    return "CREATE TABLE src(event_type INT,p ROW<k INT,s STRING,ts TIMESTAMP(3)>,"
        + "b ROW<k INT,s STRING,ts TIMESTAMP(3),extra ROW<v BIGINT>>,t AS " + time + ","
        + "WATERMARK FOR t AS t-INTERVAL '4' SECOND) WITH"
        + " ('connector'='filesystem','format'='json','path'='" + files.toUri() + "')";
  }
}
