package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Comparator;
import java.util.stream.Collectors;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.ArgumentTrait;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

class FlinkProcessTableFunctionSqlHarnessTest {
  @Test
  void evaluatesRowCallbacksOnArrowInput() throws Exception {
    try (var metrics = new RecoveryExecutionMetrics()) {
      var result =
          NativeFailureParity.run(
              () -> {
                var table =
                    StreamTableEnvironment.create(metrics.environment(new Configuration(), 1, 0));
                table.executeSql("CREATE VIEW scores (id, val) AS VALUES (1, 8), (2, 42)");
                table.createTemporarySystemFunction("RowEval", RowEval.class);
                return table;
              },
              "SELECT * FROM RowEval(TABLE scores)");
      result.assertSuccess(NativeFailureParity.Route.NATIVE);
      RecoveryExecutionMetrics.assertConsumed(
          metrics.nativeOperators(), "NativeProcessTableFunction");
      assertEquals(result.host().rows(), result.nativeRun().rows());
    }
  }

  @Test
  void evaluatesBothInputsWithIndependentPerKeyState() throws Exception {
    try (var metrics = new RecoveryExecutionMetrics()) {
      var result =
          NativeFailureParity.run(
              () -> {
                var table =
                    StreamTableEnvironment.create(metrics.environment(new Configuration(), 3, 0));
                table.executeSql(
                    "CREATE VIEW left_scores (id, val) AS VALUES (1, 8), (2, 42), (3, 2)");
                table.executeSql(
                    "CREATE VIEW right_scores (id, val) AS VALUES (1, 16), (2, 31), (4, 9)");
                table.createTemporarySystemFunction("PairEval", PairEval.class);
                return table;
              },
              "SELECT * FROM PairEval(TABLE left_scores PARTITION BY id, TABLE right_scores"
                  + " PARTITION BY id)");
      result.assertSuccess(NativeFailureParity.Route.NATIVE);
      RecoveryExecutionMetrics.assertConsumed(
          metrics.nativeOperators(), "NativeProcessTableFunction");
      assertEquals(
          result.host().rows().stream()
              .sorted(Comparator.comparing(Object::toString))
              .collect(Collectors.toList()),
          result.nativeRun().rows().stream()
              .sorted(Comparator.comparing(Object::toString))
              .collect(Collectors.toList()));
    }
  }

  public static class RowEval extends ProcessTableFunction<Integer> {
    public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row input) {
      collect(input.<Integer>getFieldAs(1) * 2);
    }
  }

  public static class PairEval extends ProcessTableFunction<Integer> {
    public static class Pending {
      public Integer left;
      public Integer right;
    }

    public void eval(
        @StateHint Pending state,
        @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row left,
        @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row right) {
      if (left != null) state.left = left.getFieldAs(1);
      if (right != null) state.right = right.getFieldAs(1);
      if (state.left != null && state.right != null) {
        collect(state.left + state.right);
      }
    }
  }
}
