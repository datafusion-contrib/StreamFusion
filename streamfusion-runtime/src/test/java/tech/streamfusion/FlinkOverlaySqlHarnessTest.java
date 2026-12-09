package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static tech.streamfusion.compat.FlinkTestSources.fromData;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkOverlaySqlHarnessTest {
  @Test
  void overlayRetainsUtf16AndLongPositionSemantics() throws Exception {
    parity(
        "SELECT id, OVERLAY(s PLACING t FROM p), OVERLAY(s PLACING t FROM p FOR n),"
            + " OVERLAY(s PLACING 'x' FROM 2 FOR 1) FROM texts");
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void overlayRetainsTheFailureFromAWrappedSuffixIndex(int start) {
    int suffix = start - 1 + Integer.MAX_VALUE;
    String message =
        assertThrows(StringIndexOutOfBoundsException.class, () -> "abc".substring(suffix))
            .getMessage();
    NativeFailureParity.run(
            () -> TextTimeFunctionTestInputs.textRows("abc"),
            "SELECT OVERLAY(s PLACING 'x' FROM id + " + start + " FOR 2147483647) FROM inputs")
        .assertFailure(
            StringIndexOutOfBoundsException.class,
            message,
            NativeFailureParity.Phase.ROW_EVALUATION,
            NativeFailureParity.Route.NATIVE);
  }

  @Test
  void overlayMatchesFlinkAtEverySurrogateBoundary() throws Exception {
    NativeParity.assertParity(
        () -> {
          List<Row> rows = new ArrayList<>();
          String[] sources = {
            "",
            "abc",
            "\u4e2da\u00e9",
            "a\ud83d\ude00b",
            "\ud83d\ude00\ud83d\ude42",
            "a\ud83d\ude00\u4e2db",
            "a\u0000b",
            null
          };
          for (String source : sources) {
            for (String replacement : new String[] {"", "X", "\u4e2d", "\ud83d\ude00", null}) {
              for (int start = -1; start <= 8; start++) {
                for (long length : new long[] {-1, 0, 1, 2, 3, 6, 4294967296L, 4294967297L}) {
                  rows.add(Row.of(rows.size(), source, replacement, start, length));
                }
              }
            }
          }
          StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
          env.setParallelism(1);
          StreamTableEnvironment tables = StreamTableEnvironment.create(env);
          tables.createTemporaryView(
              "overlays",
              fromData(
                  env,
                  rows,
                  Types.ROW_NAMED(
                      new String[] {"id", "s", "t", "p", "n"},
                      Types.INT,
                      Types.STRING,
                      Types.STRING,
                      Types.INT,
                      Types.LONG)),
              Schema.newBuilder()
                  .column("id", DataTypes.INT())
                  .column("s", DataTypes.STRING())
                  .column("t", DataTypes.STRING())
                  .column("p", DataTypes.INT())
                  .column("n", DataTypes.BIGINT())
                  .build());
          return tables;
        },
        "SELECT id, OVERLAY(s PLACING t FROM p FOR n), OVERLAY(s PLACING t FROM p) FROM overlays");
  }

  @ParameterizedTest
  @ValueSource(strings = {"LPAD('abc', p, '?')", "RPAD('abc', p, '?')",
      "OVERLAY('abc' PLACING '?' FROM p FOR 1)"})
  void asciiEditsCanBeNativeGroupingKeys(String expression) throws Exception {
    String sql = "SELECT v, COUNT(*) FROM (SELECT " + expression + " AS v FROM src) GROUP BY v";
    try (var metrics = new RecoveryExecutionMetrics()) {
      var runs = NativeFailureParity.run(() -> {
        var env = metrics.environment(new org.apache.flink.configuration.Configuration(), 1, 0);
        var table = StreamTableEnvironment.create(env);
        table.getConfig().set("table.optimizer.agg-phase-strategy", "ONE_PHASE");
        table.getConfig().set("streamfusion.transpose.batchRows", "3");
        var rows = java.util.Arrays.asList(Row.of(1), Row.of(0), Row.of(2), Row.of(5),
            Row.of(5), Row.of(-1), Row.of((Object) null), Row.of(2));
        table.createTemporaryView("src", fromData(env, rows,
            Types.ROW_NAMED(new String[] {"p"}, Types.INT)));
        return table;
      }, sql);
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(runs.host().resultTypes(), runs.nativeRun().resultTypes());
      assertTrue(runs.nativeRun().plan().contains("NativeColumnarGroupAggregate"),
          runs.nativeRun().plan());
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeColumnarGroupAggregate");
    }
  }

  @Test
  void asciiEditsCompareWithRuntimeStringsAndFeedRuntimeReplacement() throws Exception {
    String sql = "SELECT id, LPAD('x', n, '?') = target, "
        + "target <> OVERLAY('ab' PLACING '?' FROM n FOR 1),"
        + " REPLACE(RPAD('x', n, '?'), needle, replacement) FROM src";
    var type = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT()), DataTypes.FIELD("n", DataTypes.INT()),
        DataTypes.FIELD("target", DataTypes.STRING()), DataTypes.FIELD("needle", DataTypes.STRING()),
        DataTypes.FIELD("replacement", DataTypes.STRING()));
    var rows = List.of(
        Row.of(0, 2, "?x", "?", ""),
        Row.of(1, 3, "😀", "", "中"),
        Row.of(2, 1, "x", "x", "😀"),
        Row.of(3, null, "", "", ""),
        Row.of(4, 1, null, null, ""),
        Row.of(5, 2, "a?", "x?", null),
        Row.of(6, 2, "?x", "x?", "你好"));
    BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, rows), sql);
  }

  @ParameterizedTest
  @ValueSource(strings = {"LPAD(s, 1, 'x')", "RPAD(s, 1, 'x')",
      "OVERLAY(s PLACING 'X' FROM 1 FOR 1)"})
  void terminalCountsGroupStringsAtTheSerializedKeyBoundary(String edit) throws Exception {
    String sql = "SELECT " + edit + " AS v, COUNT(*) FROM src GROUP BY " + edit;
    try (var metrics = new RecoveryExecutionMetrics()) {
      var runs = NativeFailureParity.run(() -> {
        var env = metrics.environment(new org.apache.flink.configuration.Configuration(), 1, 0);
        var table = StreamTableEnvironment.create(env);
        table.getConfig().set("streamfusion.transpose.batchRows", "3");
        var rows = List.of(Row.of("😀"), Row.of("?"), Row.of("X?"), Row.of(""),
            Row.of((Object) null), Row.of("😀"), Row.of("中"));
        table.createTemporaryView("src", fromData(env, rows, Types.ROW_NAMED(
            new String[] {"s"}, Types.STRING)));
        return table;
      }, sql);
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeColumnarGroupAggregate");
    }
  }

  private static void parity(String sql) throws Exception {
    NativeParity.assertParity(StringFunctionTestInputs::text, sql);
  }
}
