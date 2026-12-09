package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import tech.streamfusion.compat.FlinkTestSources;
import tech.streamfusion.planner.NativePlanner;

@ResourceLock(Resources.SYSTEM_OUT)
class FlinkPrintSqlHarnessTest {
  @Test
  void preservesWorkerOutputAndRowOrderForSelectedExpressions() throws Exception {
    String sql =
        "SELECT PRINT('sf-print-first:', i), "
            + "CASE WHEN id <> 2 THEN PRINT('sf-print-second:', i + 10) ELSE 0 END "
            + "FROM src WHERE id < 4";
    var stock = run(sql, false, true);
    var candidate = run(sql, true, true);
    assertMatchesStock(stock, candidate);
    assertEquals(List.of(Row.of(1, 11), Row.of(2, 0), Row.of(null, null)), candidate.rows);
    assertEquals(
        List.of("sf-print-first:1", "sf-print-second:11", "sf-print-first:2",
            "sf-print-first:null", "sf-print-second:null"),
        candidate.printed);
  }

  @Test
  void printsNeitherRowsRemovedByTheFilterNorUnevaluatedBranches() throws Exception {
    String sql = "SELECT PRINT('sf-print-empty:', i) FROM src WHERE id < 0";
    var stock = run(sql, false, false);
    var candidate = run(sql, true, false);
    assertMatchesStock(stock, candidate);
    assertTrue(candidate.rows.isEmpty());
    assertTrue(candidate.printed.isEmpty());
  }

  @Test
  void preservesLabelsAndCharacterValuesFromRuntimeInput() throws Exception {
    String sql = "SELECT PRINT(label, value_text) FROM src WHERE id < 4";
    var stock = run(sql, false, true);
    var candidate = run(sql, true, true);
    assertMatchesStock(stock, candidate);
    assertEquals(List.of(Row.of("A😀"), Row.of((Object) null), Row.of("終")), candidate.rows);
    assertEquals(List.of("sf-print-label:A😀", "sf-print-label:null", "null終"), candidate.printed);
  }

  @Test
  void evaluatesPrintInTheFilter() throws Exception {
    String sql = "SELECT id FROM src WHERE PRINT('sf-print-filter:', id) < 3";
    var stock = run(sql, false, true);
    var candidate = run(sql, true, true);
    assertMatchesStock(stock, candidate);
    assertEquals(List.of(Row.of(1), Row.of(2)), candidate.rows);
    assertEquals(
        List.of("sf-print-filter:1", "sf-print-filter:2", "sf-print-filter:3", "sf-print-filter:4"),
        candidate.printed);
  }

  private static Result run(String sql, boolean nativeRun, boolean consumesRows) throws Exception {
    try (var metrics = new RecoveryExecutionMetrics()) {
      var env = metrics.environment(new Configuration(), 1, 0);
      var table = StreamTableEnvironment.create(env);
      table.getConfig().set("streamfusion.transpose.batchRows", "2");
      table.createTemporaryView(
          "src",
          FlinkTestSources.fromData(
              env,
              List.of(
                  Row.of(1, 1, "sf-print-label:", "A😀"),
                  Row.of(2, 2, "sf-print-label:", null),
                  Row.of(3, null, null, "終"),
                  Row.of(4, 4, "sf-print-filtered:", "X")),
              Types.ROW_NAMED(
                  new String[] {"id", "i", "label", "value_text"},
                  Types.INT, Types.INT, Types.STRING, Types.STRING)));
      var scan = nativeRun ? NativePlanner.install(table) : null;
      if (nativeRun) {
        String plan = table.explainSql(sql);
        assertTrue(plan.contains("NativeCalc"), plan);
        assertTrue(scan.functionExecutions().stream().anyMatch(route -> route.contains("PRINT")),
            scan.functionExecutions().toString());
      }
      var outputBytes = new ByteArrayOutputStream();
      var rows = new ArrayList<Row>();
      List<String> types;
      PrintStream previous = System.out;
      try (var output = new PrintStream(outputBytes, true, StandardCharsets.UTF_8)) {
        System.setOut(output);
        var result = table.executeSql(sql);
        types = result.getResolvedSchema().getColumnDataTypes().stream()
            .map(Object::toString).collect(Collectors.toList());
        try (var collected = result.collect()) {
          collected.forEachRemaining(rows::add);
        }
      } finally {
        System.setOut(previous);
      }
      if (nativeRun && consumesRows) {
        RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
      }
      var printed = outputBytes.toString(StandardCharsets.UTF_8).lines()
          .filter(line -> line.startsWith("sf-print-") || line.equals("null終"))
          .collect(Collectors.toList());
      return new Result(rows, types, printed);
    }
  }

  private static void assertMatchesStock(Result stock, Result candidate) {
    assertEquals(stock.rows, candidate.rows);
    assertEquals(stock.types, candidate.types);
    assertEquals(stock.printed, candidate.printed);
  }

  private static final class Result {
    private final List<Row> rows;
    private final List<String> types;
    private final List<String> printed;

    private Result(List<Row> rows, List<String> types, List<String> printed) {
      this.rows = rows;
      this.types = types;
      this.printed = printed;
    }
  }
}
