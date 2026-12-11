package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.runtime.typeutils.ExternalTypeInfo;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import tech.streamfusion.compat.FlinkTestSources;
import tech.streamfusion.planner.NativePlanner;

class FlinkVariantJsonSqlHarnessTest {
  @Test
  void parsesRuntimeVariantsWithoutFlatteningNumbersOrNulls() throws Exception {
    var documents =
        Arrays.asList(
            null,
            "null",
            "true",
            "false",
            "\"a\\uD800b\"",
            "\"\"",
            "127",
            "128",
            "-32769",
            "-9223372036854775808",
            "9223372036854775808",
            "0.0000000000000000001",
            "1.2300",
            "1e-12",
            "-0.0e0",
            "3.2e308",
            "[0,null,\"漢字\",{},[]]",
            "{\"z\":3,\"a\":2,\"😀\":0,\"\ue000\":1}",
            "{\"a\":{\"old\":1},\"b\":2,\"a\":{\"new\":3}}",
            "[1,2] next",
            " 1 2",
            "null true",
            "[",
            "01",
            "{\"a\":}");
    var rows = new ArrayList<Row>();
    for (int i = 0; i < 2053; i++) {
      rows.add(Row.of(i, documents.get(i % documents.size()), i % 2 == 0));
    }
    String sql = "SELECT id, TRY_PARSE_JSON(doc), TRY_PARSE_JSON(doc, duplicates) FROM src";
    try (var metrics = new RecoveryExecutionMetrics()) {
      var comparison = NativeFailureParity.run(() -> source(rows, metrics), sql);
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(2053, comparison.nativeRun().rows().size());
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
    }
    var table = source(rows);
    var scan = NativePlanner.install(table);
    table.explainSql(sql);
    assertTrue(
        scan.functionExecutions().stream()
            .anyMatch(route -> route.contains("TRY_PARSE_JSON") && route.contains("jvm=[]")),
        scan.explainSummary());
  }

  @Test
  void nullDuplicateFlagRetainsFlinksPrimitiveBooleanFailure() {
    var rows = List.of(Row.of(1, null, null));
    NativeFailureParity.run(() -> source(rows), "SELECT TRY_PARSE_JSON(doc, duplicates) FROM src")
        .assertFailure(
            NullPointerException.class,
            NativeFailureParity.Phase.ROW_EVALUATION,
            NativeFailureParity.Route.NATIVE);
  }

  @Test
  void strictParseHonorsFilteringAndReportsMalformedDocuments() throws Exception {
    var rows = List.of(Row.of(0, "{\"n\":1e30}", false), Row.of(1, "{\"n\":}", false));
    NativeFailureParity.run(() -> source(rows), "SELECT PARSE_JSON(doc) FROM src WHERE id=0")
        .assertSuccess(NativeFailureParity.Route.NATIVE);
    NativeFailureParity.run(() -> source(rows), "SELECT PARSE_JSON(doc) FROM src WHERE id<0")
        .assertSuccess(NativeFailureParity.Route.NATIVE);
    NativeFailureParity.run(
            () -> source(rows),
            "SELECT CASE WHEN id=0 THEN PARSE_JSON(doc) ELSE CAST(NULL AS VARIANT) END FROM src")
        .assertSuccess(NativeFailureParity.Route.NATIVE);
    var comparison = NativeFailureParity.run(() -> source(rows), "SELECT PARSE_JSON(doc) FROM src");
    assertEquals(NativeFailureParity.Route.NATIVE, comparison.nativeRun().route());
    for (var outcome : List.of(comparison.host(), comparison.nativeRun())) {
      Throwable current = outcome.failure();
      while (current != null
          && !(current instanceof org.apache.flink.table.api.TableRuntimeException
              && current.getMessage().contains("Failed to parse json string: {\"n\":}"))) {
        current = current.getCause();
      }
      assertNotNull(current, outcome.toString());
    }
  }

  private static TableEnvironment source(List<Row> rows) {
    return source(rows, null);
  }

  private static TableEnvironment source(List<Row> rows, RecoveryExecutionMetrics metrics) {
    var type = ROW(FIELD("id", INT()), FIELD("doc", STRING()), FIELD("duplicates", BOOLEAN()));
    if (metrics == null) return BuiltinFunctionParity.environment(type, rows);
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
