package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.runtime.typeutils.ExternalTypeInfo;
import org.apache.flink.types.Row;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.compat.FlinkTestSources;
import tech.streamfusion.planner.NativePlanner;

class FlinkRepresentedStringEditsSqlHarnessTest {
  @ParameterizedTest
  @ValueSource(
      strings = {
        "LPAD(s, n, p) = target",
        "LPAD(s, n, p) = s",
        "s <> RPAD(s, n, p)",
        "RPAD(s, n, p) <= target",
        "OVERLAY(s PLACING p FROM n FOR 1) = s",
        "REPLACE(RPAD(s, n, p), target, p)"
      })
  void runtimeOperandsKeepFlinkUtf16Semantics(String expression) throws Exception {
    String sql = "SELECT " + expression + " FROM src";
    try (var metrics = new RecoveryExecutionMetrics()) {
      NativeFailureParity.run(() -> source(metrics), sql)
          .assertSuccess(NativeFailureParity.Route.NATIVE);
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
      var table = source(metrics);
      var scan = NativePlanner.install(table);
      table.explainSql(sql);
      assertTrue(
          scan.functionExecutions().stream().anyMatch(route -> route.contains("jvm=[]")),
          scan.explainSummary());
    }
  }

  private static TableEnvironment source(RecoveryExecutionMetrics metrics) {
    var type =
        ROW(
            FIELD("s", STRING()),
            FIELD("n", INT()),
            FIELD("p", STRING()),
            FIELD("target", STRING()));
    var rows =
        List.of(
            Row.of("😀漢", 1, "X", "?"),
            Row.of("😀", 2, "ö", "\ue000"),
            Row.of("漢", 5, "😀", "漢"),
            Row.of("漢a漢", 5, "ß", "漢"),
            Row.of("😀", 4, "x", ""),
            Row.of("abc", 0, "x", ""),
            Row.of("", 0, "x", ""),
            Row.of("abc", 4, "", "abc"),
            Row.of(null, 2, "x", "a"),
            Row.of("abc", null, "x", "a"),
            Row.of("abc", 2, null, null));
    var env = metrics.environment(new Configuration(), 1, 0);
    var table = StreamTableEnvironment.create(env);
    table.createTemporaryView(
        "src",
        table.fromDataStream(
            FlinkTestSources.fromData(env, rows, ExternalTypeInfo.<Row>of(type)),
            Schema.newBuilder().fromRowDataType(type).build()));
    return table;
  }
}
