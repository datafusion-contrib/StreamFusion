package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.functions.ScalarFunction;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.udf.ArrowScalarFunction;

class ArrowScalarFunctionSqlTest {
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void selectsBatchCallbackForOptedInDirectScalarCalls(boolean enabled) throws Exception {
    DoubleValue.batchRows.set(0);
    try (var metrics = new RecoveryExecutionMetrics()) {
      var comparison =
          NativeFailureParity.run(
              () -> {
                var table =
                    StreamTableEnvironment.create(metrics.environment(new Configuration(), 1, 0));
                table.getConfig().set("streamfusion.udf.batch.enabled", Boolean.toString(enabled));
                table.executeSql(
                    "CREATE VIEW numbers (v) AS VALUES (7), (CAST(NULL AS INT)), (-3)");
                table.createTemporarySystemFunction("double_value", DoubleValue.class);
                return table;
              },
              "SELECT double_value(v) FROM numbers");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(comparison.host().rows(), comparison.nativeRun().rows());
      assertEquals(enabled ? 3 : 0, DoubleValue.batchRows.get());
    }
  }

  public static class DoubleValue extends ScalarFunction implements ArrowScalarFunction {
    static final AtomicInteger batchRows = new AtomicInteger();

    public Integer eval(Integer value) {
      return value == null ? null : value * 2;
    }

    @Override
    public void evalBatch(List<FieldVector> arguments, int rows, FieldVector output) {
      batchRows.addAndGet(rows);
      var input = (IntVector) arguments.get(0);
      var result = (IntVector) output;
      for (int row = 0; row < rows; row++) {
        if (input.isNull(row)) result.setNull(row);
        else result.setSafe(row, input.get(row) * 2);
      }
    }
  }
}
