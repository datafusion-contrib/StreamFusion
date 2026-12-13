package tech.streamfusion.runtime.stream.sql;

import static tech.streamfusion.compat.FlinkTestSources.fromData;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkFloatingCastSqlHarnessTest {
  @Test
  void approximateWidthAndTryCastPreserveJavaNarrowing() throws Exception {
    String sql = "SELECT CAST(d AS FLOAT), TRY_CAST(d AS FLOAT), TRY_CAST(f AS DOUBLE), "
        + "TRY_CAST(d AS BIGINT), TRY_CAST(f AS TINYINT), TRY_CAST(d AS INT) FROM n";
    NativeParity.assertParity(FlinkFloatingCastSqlHarnessTest::input, sql);
    var table = input();
    var scan = tech.streamfusion.planner.NativePlanner.install(table);
    org.junit.jupiter.api.Assertions.assertTrue(table.explainSql(sql).contains("NativeCalc"),
        scan.explainSummary());
    org.junit.jupiter.api.Assertions.assertTrue(
        scan.functionExecutions().stream().allMatch(route -> route.contains("jvm=[]")),
        scan.explainSummary());
  }

  @ParameterizedTest
  @ValueSource(strings = {"TINYINT", "SMALLINT", "INT", "BIGINT"})
  void floatingNarrowingMatchesJava(String target) throws Exception {
    NativeParity.assertParity(
        FlinkFloatingCastSqlHarnessTest::input,
        "SELECT CAST(d AS " + target + "), CAST(f AS " + target + ") FROM n");
  }

  private static TableEnvironment input() {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    Double[] values = {
      0.0, -0.0, 127.75, 128.75, -128.75, -129.75, 32767.75, 32768.75,
      -32768.75, -32769.75, 2147483648.0, -2147483649.0, Double.MAX_VALUE,
      -Double.MAX_VALUE, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.NaN, null
    };
    Row[] rows = new Row[values.length];
    for (int i = 0; i < values.length; i++) {
      Double value = values[i];
      rows[i] = Row.of(value, value == null ? null : value.floatValue());
    }
    table.createTemporaryView(
        "n",
        fromData(env, Types.ROW_NAMED(new String[] {"d", "f"}, Types.DOUBLE, Types.FLOAT), rows));
    return table;
  }
}
