package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Locale;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.ArgumentTrait;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import tech.streamfusion.planner.NativePlanner;

@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class ProcessTableFunctionBenchmark {
  @Test
  void comparesRowCallbacksAndKeyedStateWithRowwiseSourceAndSink() throws Exception {
    int rows = Integer.getInteger("process.table.rows", 250_000);
    int warmups = Integer.getInteger("process.table.warmups", 2);
    int trials = Integer.getInteger("process.table.trials", 3);
    for (boolean keyed : new boolean[] {false, true}) {
      double[][] elapsed = new double[2][trials];
      for (int round = 0; round < warmups + trials; round++) {
        try (var metrics = new RecoveryExecutionMetrics()) {
          for (int order = 0; order < 2; order++) {
            int engine = (round + order) & 1;
            var table =
                StreamTableEnvironment.create(metrics.environment(new Configuration(), 1, 0));
            table.executeSql(
                "CREATE TABLE src (id BIGINT) WITH ('connector'='datagen',"
                    + " 'rows-per-second'='1000000000', 'number-of-rows'='"
                    + rows
                    + "', 'fields.id.kind'='sequence',"
                    + " 'fields.id.start'='1', 'fields.id.end'='"
                    + rows
                    + "')");
            table.executeSql(
                "CREATE VIEW scores AS SELECT CAST(MOD(id, 1024) AS INT) AS k, id FROM src");
            table.createTemporarySystemFunction("row_eval", RowEval.class);
            table.createTemporarySystemFunction("keyed_eval", KeyedEval.class);
            String select =
                keyed
                    ? "SELECT * FROM keyed_eval(TABLE scores PARTITION BY k)"
                    : "SELECT * FROM row_eval(TABLE scores)";
            table.createTemporaryTable(
                "sink",
                TableDescriptor.forConnector("blackhole")
                    .schema(
                        Schema.newBuilder()
                            .fromResolvedSchema(table.sqlQuery(select).getResolvedSchema())
                            .build())
                    .build());
            String insert = "INSERT INTO sink " + select;
            if (engine == 1) {
              NativePlanner.install(table);
              String plan = table.explainSql(insert);
              assertTrue(
                  plan.contains("NativeProcessTableFunction")
                      && plan.contains("RowDataToArrow")
                      && plan.contains("ArrowToRowData"),
                  plan);
            }
            long start = System.nanoTime();
            table.executeSql(insert).await();
            if (round >= warmups)
              elapsed[engine][round - warmups] = (System.nanoTime() - start) / 1e9;
          }
          RecoveryExecutionMetrics.assertConsumed(
              metrics.nativeOperators(), "NativeProcessTableFunction");
        }
      }
      System.out.printf(
          Locale.ROOT,
          "PTF keyed=%s rows=%d stock=%s s arrow=%s s%n",
          keyed,
          rows,
          Arrays.toString(elapsed[0]),
          Arrays.toString(elapsed[1]));
    }
  }

  public static class RowEval extends ProcessTableFunction<Long> {
    public void eval(@ArgumentHint(ArgumentTrait.ROW_SEMANTIC_TABLE) Row input) {
      collect(input.<Long>getFieldAs(1) * 2);
    }
  }

  public static class KeyedEval extends ProcessTableFunction<Long> {
    public static class Sum {
      public long value;
    }

    public void eval(
        @StateHint Sum state, @ArgumentHint(ArgumentTrait.SET_SEMANTIC_TABLE) Row input) {
      state.value += input.<Long>getFieldAs(1);
      collect(state.value);
    }
  }
}
