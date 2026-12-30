package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.runtime.typeutils.ExternalTypeInfo;
import org.apache.flink.types.Row;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.compat.FlinkTestContexts;
import tech.streamfusion.planner.NativePlanner;

class FlinkProjectedStringWindowSqlTest {
  @ParameterizedTest
  @CsvSource({"ONE_PHASE,true", "ONE_PHASE,false", "TWO_PHASE,true", "TWO_PHASE,false"})
  void projectedKeysMatchStockWithNativeWindowWork(String phase, boolean prune) throws Exception {
    var fields = new ArrayList<org.apache.flink.table.api.DataTypes.Field>();
    fields.add(DataTypes.FIELD("k", DataTypes.STRING()));
    fields.add(DataTypes.FIELD("v", DataTypes.BIGINT()));
    if (prune) fields.add(DataTypes.FIELD("unused", DataTypes.INT()));
    fields.add(DataTypes.FIELD("ts", DataTypes.TIMESTAMP(3)));
    var type = DataTypes.ROW(fields.toArray(new DataTypes.Field[0]));
    var input = new ArrayList<Row>();
    String[] keys = {"key", "key", "\ud83d\ude00", "\ue000", null, "", "key", null};
    for (int i = 0; i < keys.length; i++) {
      var ts = LocalDateTime.of(2024, 1, 1, 0, i / 6, i % 6);
      input.add(prune ? Row.of(keys[i], (long) (i % 3), 42, ts)
          : Row.of(keys[i], (long) (i % 3), ts));
    }
    String sql = "INSERT INTO out_rows SELECT CAST(COUNT(DISTINCT v) AS INT), k, "
        + "CAST(window_start AS STRING), CAST(window_end AS STRING), "
        + "CAST(SUM(v) AS STRING), CAST(COUNT(*) AS STRING) "
        + "FROM TABLE(TUMBLE(TABLE src, DESCRIPTOR(ts), INTERVAL '1' MINUTE)) "
        + "GROUP BY k, window_start, window_end";
    List<String> expected = null;
    try (var metrics = new RecoveryExecutionMetrics()) {
      for (boolean enabled : new boolean[] {false, true}) {
        var config = new Configuration();
        config.setString("parallelism.default", "2");
        var env = metrics.environment(config, 2, 128L << 20);
        env.setParallelism(2);
        var table = NativePlannerTestEnvironment.create(env);
        table.getConfig().set("streamfusion.native.enabled", Boolean.toString(enabled));
        table.getConfig().set("streamfusion.transpose.batchRows", "2");
        table.getConfig().set("table.optimizer.agg-phase-strategy", phase);
        table.getConfig().set("table.exec.mini-batch.enabled", "true");
        table.getConfig().set("table.exec.mini-batch.allow-latency", "1 s");
        table.getConfig().set("table.exec.mini-batch.size", "2");
        table.createTemporaryView("src", table.fromDataStream(
            env.fromCollection(input, ExternalTypeInfo.<Row>of(type)),
            Schema.newBuilder().fromRowDataType(type)
                .watermark("ts", "ts - INTERVAL '1' SECOND").build()));
        table.executeSql("CREATE TABLE out_rows(n INT,k STRING,ws STRING,we STRING,s STRING,c STRING) "
            + "WITH ('connector'='json-utf16-results','raw-bytes'='true')");
        var scan = NativePlanner.install(table);
        String plan = table.explainSql(sql) + "\n" + scan.explainSummary();
        var job = table.executeSql(sql).getJobClient().orElseThrow();
        List<String> rows = job.getJobExecutionResult().get()
            .getAccumulatorResult(Utf16ResultTableFactory.RESULTS);
        assertTrue(rows != null && !rows.isEmpty(), plan);
        rows = new ArrayList<>(rows);
        rows.sort(String::compareTo);
        if (enabled) {
          assertEquals(expected, rows, plan);
          String operator = phase.equals("ONE_PHASE")
              ? "NativeColumnarWindowAggExecNode" : "NativeColumnarGlobalWindowAggExecNode";
          assertTrue(metrics.recordsIn(job.getJobID().toString(), operator) > 0,
              () -> plan + "\n" + metrics.taskNames(job.getJobID().toString()));
        } else expected = rows;
      }
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }
}
