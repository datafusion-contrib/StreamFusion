package tech.streamfusion;

import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class BuiltinTableFunctionBenchmark {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void completeJobsRetainJvmFanoutAndBothTransposes(boolean prior) throws Exception {
    UdfTypeBoundaryBenchmark.run(
        prior ? "BUILTIN_SPLIT_PRIOR_FALLBACK" : "BUILTIN_SPLIT_ARROW",
        (rows, metrics) -> {
          var table = FlinkBuiltinTableFunctionSqlHarnessTest.environment(metrics, rows, false);
          if (prior) table.getConfig().set("streamfusion.operator.tableFunction.enabled", "false");
          return table;
        },
        FlinkBuiltinTableFunctionSqlHarnessTest.query("BUILTIN_SPLIT", "s.delimiter_text", false),
        "NativeTableFunction",
        !prior);
  }
  @ParameterizedTest
  @CsvSource({"false, false", "true, false", "false, true", "true, true"})
  void composedJobsRetainBothTransposes(boolean grouped, boolean prior) throws Exception {
    String query =
        "SELECT t.token" + (grouped ? ", COUNT(*)" : "") + " FROM "
            + "(SELECT payload, delimiter_text FROM src WHERE CHAR_LENGTH(payload) > 1) s, "
            + "LATERAL TABLE(BUILTIN_SPLIT(s.payload, s.delimiter_text)) t(token)"
            + (grouped ? " GROUP BY t.token" : "");
    UdfTypeBoundaryBenchmark.run(
        (grouped ? "BUILTIN_SPLIT_FILTER_COUNT" : "BUILTIN_SPLIT_FILTER")
            + (prior ? "_PRIOR_FALLBACK" : ""),
        (rows, metrics) -> {
          var table = FlinkBuiltinTableFunctionSqlHarnessTest.environment(metrics, rows, false);
          table.getConfig().set("table.optimizer.agg-phase-strategy", "ONE_PHASE");
          if (prior) table.getConfig().set("streamfusion.operator.tableFunction.enabled", "false");
          return table;
        },
        query,
        grouped ? "NativeColumnarGroupAggregate" : "NativeTableFunction",
        !prior);
  }

}
