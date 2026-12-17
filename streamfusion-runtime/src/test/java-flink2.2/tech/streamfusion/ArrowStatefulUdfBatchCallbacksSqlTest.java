package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.ArgumentTrait;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.functions.AggregateFunction;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.udf.ArrowAggregateFunction;
import tech.streamfusion.udf.ArrowProcessTableFunction;
import tech.streamfusion.udf.ArrowRowEvaluator;
import tech.streamfusion.udf.ArrowTableFunction;

class ArrowStatefulUdfBatchCallbacksSqlTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void batchTableFunctionKeepsFanoutAndMissingParents(boolean left) throws Exception {
    assertArrowParity(
        table -> {
          table.executeSql("CREATE VIEW vals (v) AS VALUES (7), (-1), (CAST(NULL AS INT))");
          table.createTemporarySystemFunction("fanout", Fanout.class);
        },
        left
            ? "SELECT v, r.x FROM vals LEFT JOIN LATERAL TABLE(fanout(v)) AS r(x) ON TRUE"
            : "SELECT v, r.x FROM vals, LATERAL TABLE(fanout(v)) AS r(x)",
        Fanout.seen,
        3);
  }

  @Test
  void batchAggregateRetainsItsOrdinaryKeyedAccumulator() throws Exception {
    ArrowSum.preparedRows.set(0);
    assertArrowParity(
        table -> {
          table.executeSql("CREATE VIEW vals (k, v) AS VALUES (1, 7), (2, 3), (1, 2), (2, 4)");
          table.createTemporarySystemFunction("arrow_sum", ArrowSum.class);
        },
        "SELECT k, arrow_sum(v) FROM vals GROUP BY k",
        ArrowSum.seen,
        4);
    assertEquals(4, ArrowSum.preparedRows.getAndSet(0));
  }

  @Test
  void batchProcessTableFunctionUsesTheSameFunctionInstanceForBothInputs() throws Exception {
    BatchPair.preparedRows.set(0);
    assertArrowParity(
        table -> {
          table.executeSql("CREATE VIEW scores_left (k, v) AS VALUES (1, 7), (2, 3)");
          table.executeSql("CREATE VIEW scores_right (k, v) AS VALUES (1, 8), (2, 5)");
          table.createTemporarySystemFunction("batch_pair", BatchPair.class);
        },
        "SELECT * FROM batch_pair(TABLE scores_left PARTITION BY k, TABLE scores_right PARTITION BY"
            + " k)",
        BatchPair.seen,
        4);
    assertEquals(4, BatchPair.preparedRows.getAndSet(0));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void batchCallbacksKeepStateThroughRepeatedRecovery(boolean processTable) throws Exception {
    List<Row> values = new ArrayList<>();
    for (int value = 1; value <= 24; value++) values.add(Row.of(value % 3, value));
    var schema =
        Schema.newBuilder().column("k", DataTypes.INT()).column("v", DataTypes.INT()).build();
    try (var recovery =
        new PortableSqlRecovery(
                "hashmap",
                values,
                Types.ROW_NAMED(new String[] {"k", "v"}, Types.INT, Types.INT),
                schema,
                false,
                8,
                16)
            .withExecutionMetrics()) {
      String sql =
          processTable
              ? "SELECT * FROM batch_total(TABLE recovery_input PARTITION BY k)"
              : "SELECT k, arrow_sum(v) FROM recovery_input GROUP BY k";
      var seen = processTable ? BatchTotal.seen : ArrowSum.seen;
      seen.set(0);
      var preparedRows = processTable ? BatchTotal.preparedRows : ArrowSum.preparedRows;
      preparedRows.set(0);
      var comparison =
          NativeFailureParity.runRecovery(
              () -> registerRecoveryFunctions(recovery.uninterrupted()),
              () -> registerRecoveryFunctions(recovery.get()),
              sql);
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      var order = Comparator.comparing(Object::toString);
      assertEquals(
          comparison.host().rows().stream().sorted(order).collect(Collectors.toList()),
          comparison.nativeRun().rows().stream().sorted(order).collect(Collectors.toList()));
      recovery.verifyRepeatedRecovery();
      RecoveryExecutionMetrics.assertConsumed(
          recovery.nativeExecution(),
          processTable ? "NativeProcessTableFunction" : "NativeJvmGroup");
      assertTrue(seen.get() >= values.size());
      assertTrue(preparedRows.get() >= values.size());
    }
  }

  private static org.apache.flink.table.api.TableEnvironment registerRecoveryFunctions(
      org.apache.flink.table.api.TableEnvironment table) {
    table.createTemporarySystemFunction("arrow_sum", ArrowSum.class);
    table.createTemporarySystemFunction("batch_total", BatchTotal.class);
    return table;
  }

  private static void assertArrowParity(
      Consumer<StreamTableEnvironment> setup, String sql, AtomicInteger seen, int rows)
      throws Exception {
    seen.set(0);
    try (var metrics = new RecoveryExecutionMetrics()) {
      var comparison =
          NativeFailureParity.run(
              () -> {
                var table =
                    StreamTableEnvironment.create(metrics.environment(new Configuration(), 1, 0));
                setup.accept(table);
                return table;
              },
              sql);
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      var order = Comparator.comparing(Object::toString);
      assertEquals(
          comparison.host().rows().stream().sorted(order).collect(Collectors.toList()),
          comparison.nativeRun().rows().stream().sorted(order).collect(Collectors.toList()));
      assertEquals(rows, seen.get(), comparison.nativeRun().plan());
    }
  }

  public static class Fanout extends TableFunction<Integer> implements ArrowTableFunction {
    static final AtomicInteger seen = new AtomicInteger();

    public void eval(Integer value) {
      if (value != null && value > 0) {
        collect(value);
        collect(value * 2);
      }
    }

    @Override
    public int evalBatch(
        List<FieldVector> arguments, int rows, List<FieldVector> output, IntVector parents) {
      int count = 0;
      seen.addAndGet(rows);
      var input = (IntVector) arguments.get(0);
      var values = (IntVector) output.get(0);
      for (int row = 0; row < rows; row++) {
        if (!input.isNull(row) && input.get(row) > 0) {
          values.setSafe(count, input.get(row));
          parents.setSafe(count++, row);
          values.setSafe(count, input.get(row) * 2);
          parents.setSafe(count++, row);
        }
      }
      return count;
    }
  }

  public static class ArrowSum extends AggregateFunction<Integer, ArrowSum.Total>
      implements ArrowAggregateFunction {
    static final AtomicInteger seen = new AtomicInteger();
    static final AtomicInteger preparedRows = new AtomicInteger();
    private transient Integer prepared;

    public static class Total {
      public int result;
    }

    @Override
    public Total createAccumulator() {
      return new Total();
    }

    @Override
    public Integer getValue(Total total) {
      return total.result;
    }

    public void accumulate(Total total, Integer value) {
      if (prepared != null) preparedRows.incrementAndGet();
      total.result += prepared == null ? value : prepared;
    }

    @Override
    public void evalBatch(List<FieldVector> arguments, int rows, ArrowRowEvaluator evaluator)
        throws Exception {
      seen.addAndGet(rows);
      var values = (IntVector) arguments.get(0);
      try {
        for (int row = 0; row < rows; row++) {
          prepared = values.get(row);
          evaluator.evalRow(row);
        }
      } finally {
        prepared = null;
      }
    }
  }

  public static class BatchPair extends ProcessTableFunction<Integer>
      implements ArrowProcessTableFunction {
    static final AtomicInteger seen = new AtomicInteger();
    static final AtomicInteger preparedRows = new AtomicInteger();
    private transient Integer prepared;

    public static class Pending {
      public Integer left;
      public Integer right;
    }

    public void eval(
        @StateHint(name = "pending") Pending state,
        @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row left,
        @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row right) {
      if (prepared != null) preparedRows.incrementAndGet();
      if (left != null) state.left = prepared == null ? left.getFieldAs(1) : prepared;
      if (right != null) state.right = prepared == null ? right.getFieldAs(1) : prepared;
      if (state.left != null && state.right != null) collect(state.left + state.right);
    }

    @Override
    public void evalBatch(
        int input, List<FieldVector> columns, int rows, ArrowRowEvaluator evaluator)
        throws Exception {
      seen.addAndGet(rows);
      var values = (IntVector) columns.get(1);
      try {
        for (int row = 0; row < rows; row++) {
          prepared = values.get(row);
          evaluator.evalRow(row);
        }
      } finally {
        prepared = null;
      }
    }
  }

  public static class BatchTotal extends ProcessTableFunction<Integer>
      implements ArrowProcessTableFunction {
    static final AtomicInteger seen = new AtomicInteger();
    static final AtomicInteger preparedRows = new AtomicInteger();
    private transient Integer prepared;

    public static class Total {
      public int result;
    }

    public void eval(
        @StateHint(name = "total") Total total,
        @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row input) {
      if (prepared != null) preparedRows.incrementAndGet();
      total.result += prepared == null ? input.<Integer>getFieldAs(1) : prepared;
      collect(total.result);
    }

    @Override
    public void evalBatch(
        int input, List<FieldVector> columns, int rows, ArrowRowEvaluator evaluator)
        throws Exception {
      seen.addAndGet(rows);
      var values = (IntVector) columns.get(1);
      try {
        for (int row = 0; row < rows; row++) {
          prepared = values.get(row);
          evaluator.evalRow(row);
        }
      } finally {
        prepared = null;
      }
    }
  }
}
