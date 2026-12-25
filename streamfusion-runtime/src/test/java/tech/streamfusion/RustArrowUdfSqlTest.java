package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.functions.AggregateFunction;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.functions.TableFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.udf.RustUdf;

class RustArrowUdfSqlTest {
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void scalarSelectsRustOnlyWhenRegistered(boolean registered) throws Exception {
    Toggle.calls.set(0);
    try (var metrics = new RecoveryExecutionMetrics()) {
      var comparison =
          NativeFailureParity.run(
              () -> {
                var table =
                    StreamTableEnvironment.create(metrics.environment(new Configuration(), 1, 0));
                table.executeSql("CREATE VIEW vals (v) AS VALUES (7), (-3), (CAST(NULL AS INT))");
                table.createTemporarySystemFunction(
                    "toggle_value", registered ? Toggle.class : Missing.class);
                return table;
              },
              "SELECT toggle_value(v) FROM vals");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(registered ? 3 : 6, Toggle.calls.get(), comparison.nativeRun().plan());
    }
  }

  @Test
  void scalarSupportsTwoNullableIntegerArguments() throws Exception {
    Add.calls.set(0);
    try (var metrics = new RecoveryExecutionMetrics()) {
      var comparison =
          NativeFailureParity.run(
              () -> {
                var table =
                    StreamTableEnvironment.create(metrics.environment(new Configuration(), 1, 0));
                table.executeSql(
                    "CREATE VIEW vals (a, b) AS VALUES (7, 2), (-3, 5), (CAST(NULL AS INT), 9),"
                        + " (2147483647, 1)");
                table.createTemporarySystemFunction("rust_add", Add.class);
                return table;
              },
              "SELECT rust_add(a, b) FROM vals");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(4, Add.calls.get(), comparison.nativeRun().plan());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void tableHandlesUnmatchedParents(boolean left) throws Exception {
    Fanout.calls.set(0);
    try (var metrics = new RecoveryExecutionMetrics()) {
      var comparison =
          NativeFailureParity.run(
              () -> {
                var table =
                    StreamTableEnvironment.create(metrics.environment(new Configuration(), 1, 0));
                table.executeSql("CREATE VIEW vals (v) AS VALUES (7), (-3), (CAST(NULL AS INT))");
                table.createTemporarySystemFunction("rust_fanout", Fanout.class);
                return table;
              },
              left
                  ? "SELECT v, r.x FROM vals LEFT JOIN LATERAL TABLE(rust_fanout(v)) AS r(x) ON"
                        + " TRUE"
                  : "SELECT v, r.x FROM vals, LATERAL TABLE(rust_fanout(v)) AS r(x)");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(3, Fanout.calls.get(), comparison.nativeRun().plan());
    }
  }

  @Test
  void aggregateUsesKeyedRustAccumulator() throws Exception {
    Sum.calls.set(0);
    try (var metrics = new RecoveryExecutionMetrics()) {
      var comparison =
          NativeFailureParity.run(
              () -> {
                var table =
                    StreamTableEnvironment.create(metrics.environment(new Configuration(), 1, 0));
                table.executeSql(
                    "CREATE VIEW vals (k, v) AS VALUES (1, 7), (2, 3), (1, 2), (2, 4)");
                table.createTemporarySystemFunction("rust_sum", Sum.class);
                return table;
              },
              "SELECT k, rust_sum(v) FROM vals GROUP BY k");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(4, Sum.calls.get(), comparison.nativeRun().plan());
    }
  }

  public static class Toggle extends ScalarFunction implements RustUdf {
    static final AtomicInteger calls = new AtomicInteger();

    public Integer eval(Integer value) {
      calls.incrementAndGet();
      return value == null ? null : value ^ 1;
    }

    @Override
    public String rustFunctionId() {
      return "streamfusion.examples.toggle-int.v1";
    }
  }

  public static class Add extends ScalarFunction implements RustUdf {
    static final AtomicInteger calls = new AtomicInteger();

    public Integer eval(Integer left, Integer right) {
      calls.incrementAndGet();
      return left == null || right == null ? null : left + right;
    }

    @Override
    public String rustFunctionId() {
      return "streamfusion.examples.add-int.v1";
    }
  }

  public static class Missing extends Toggle {
    @Override
    public String rustFunctionId() {
      return "streamfusion.tests.missing";
    }
  }

  public static class Fanout extends TableFunction<Integer> implements RustUdf {
    static final AtomicInteger calls = new AtomicInteger();

    public void eval(Integer value) {
      calls.incrementAndGet();
      if (value != null && value > 0) {
        collect(value);
        collect(value * 2);
      }
    }

    @Override
    public String rustFunctionId() {
      return "streamfusion.examples.fanout-int.v1";
    }
  }

  public static class Sum extends AggregateFunction<Long, Sum.Total> implements RustUdf {
    static final AtomicInteger calls = new AtomicInteger();

    public static class Total {
      public Long value;
    }

    @Override
    public Total createAccumulator() {
      return new Total();
    }

    @Override
    public Long getValue(Total total) {
      return total.value;
    }

    public void accumulate(Total total, Integer value) {
      calls.incrementAndGet();
      if (value != null) total.value = (total.value == null ? 0 : total.value) + value;
    }

    @Override
    public String rustFunctionId() {
      return "streamfusion.examples.sum-int.v1";
    }
  }
}
