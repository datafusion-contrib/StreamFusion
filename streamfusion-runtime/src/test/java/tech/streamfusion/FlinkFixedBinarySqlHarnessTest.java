package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkFixedBinarySqlHarnessTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void nestedFixedBinaryResultsFollowTheConfiguredBoundary(boolean legacy) throws Exception {
    String sql = "SELECT ARRAY[TRY_CAST(s AS BINARY(4))], JSON_OBJECT('id' VALUE id) FROM src";
    if (tech.streamfusion.arrow.ArrowConversion.nestedScalarUdfsEnabled())
      BuiltinFunctionParity.assertParity(() -> strings(legacy), sql);
    else
      NativeParity.assertFallbackReasonContains(
          () -> strings(legacy), sql, "row-fused UDF output type");
  }

  @Test
  void groupingKeysPreserveTheActualBinaryWidths() throws Exception {
    String sql =
        "SELECT TRY_CAST(s AS BINARY(4)), COUNT(*) FROM src GROUP BY TRY_CAST(s AS BINARY(4))";
    for (boolean legacy : new boolean[] {false, true}) {
      var runs = NativeFailureParity.run(() -> strings(legacy), sql);
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      org.junit.jupiter.api.Assertions.assertTrue(
          runs.nativeRun().plan().contains("NativeColumnarGroupAggregate"), runs.nativeRun().plan());
    }
    for (String projection : List.of("b", "TO_BASE64(b)")) {
      var grouped = NativeFailureParity.run(() -> strings(true),
          "SELECT " + projection + ", total FROM (SELECT TRY_CAST(s AS BINARY(4)) AS b,"
              + " SUM(id) AS total FROM src GROUP BY TRY_CAST(s AS BINARY(4)))");
      grouped.assertSuccess(NativeFailureParity.Route.NATIVE);
      org.junit.jupiter.api.Assertions.assertTrue(
          grouped.nativeRun().plan().contains("NativeColumnarGroupAggregate"),
          grouped.nativeRun().plan());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void finalUnionForwardsVariableAndFixedBinaryBatches(boolean legacy) throws Exception {
    String sql = "SELECT id, CAST(s AS BINARY(4)) AS b FROM src WHERE id < 3"
        + " UNION ALL SELECT id, TRY_CAST(s AS BINARY(4)) FROM src WHERE id >= 3";
    var runs = NativeFailureParity.run(() -> strings(legacy), sql);
    runs.assertSuccess(NativeFailureParity.Route.NATIVE);
    org.junit.jupiter.api.Assertions.assertTrue(
        runs.nativeRun().plan().contains("NativeUnion"), runs.nativeRun().plan());
  }

  @Test
  void adjacentCalcsForwardLegacyBinaryAndCanEncodeTheActualBytes() throws Exception {
    var runs = NativeFailureParity.run(() -> strings(true),
        "SELECT id, b, TO_BASE64(b), r >= 0 AND r < 1 FROM ("
            + "SELECT id, CAST(s AS BINARY(4)) AS b, RAND() AS r FROM src)");
    runs.assertSuccess(NativeFailureParity.Route.NATIVE);
  }

  @ParameterizedTest
  @ValueSource(strings = {"hashmap", "tech.streamfusion.state.RocksDBNativeStateBackendFactory"})
  void legacyBinaryGroupKeysKeepTheirOriginalBytesAfterRecovery(String backend) throws Exception {
    var values = new String[] {"", "a", "a\u0000", "1234", "123456789", "中😀", null};
    var rows = new ArrayList<Row>();
    for (int id = 0; id < 35; id++) rows.add(Row.of(id, values[id % values.length]));
    var schema = org.apache.flink.table.api.Schema.newBuilder()
        .column("id", INT()).column("s", STRING()).build();
    var types = org.apache.flink.api.common.typeinfo.Types.ROW_NAMED(
        new String[] {"id", "s"}, org.apache.flink.api.common.typeinfo.Types.INT,
        org.apache.flink.api.common.typeinfo.Types.STRING);
    String sql = "SELECT CAST(s AS BINARY(4)), COUNT(*) FROM recovery_input "
        + "GROUP BY CAST(s AS BINARY(4))";
    try (var recovery = new PortableSqlRecovery(backend, rows, types, schema, false, 8, 16)
        .withExecutionMetrics()) {
      var runs = NativeFailureParity.runRecovery(
          () -> configured(recovery.uninterrupted(), true),
          () -> configured(recovery.get(), true), sql);
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      recovery.verifyRepeatedRecovery();
      RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), "NativeColumnarGroupAggregate");
    }
  }

  @Test
  void singleResultAndLiteralKeepTheirDeclaredWidth() throws Exception {
    BuiltinFunctionParity.assertParity(
        () -> strings(false), "SELECT TRY_CAST(s AS BINARY(4)) FROM src");
    BuiltinFunctionParity.assertParity(
        this::binary, "SELECT X'00FF', CAST(NULL AS BINARY(2)) FROM src WHERE n = 2");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void stringCastsRetainWidthsUtf8BytesAndLegacyBehavior(boolean legacy) throws Exception {
    BuiltinFunctionParity.assertParity(
        () -> strings(legacy),
        "SELECT id, TRY_CAST('123' AS BINARY(4)), CAST(NULL AS BINARY(4)), "
            + "TRY_CAST('é中' AS BINARY(1)) FROM src WHERE id >= 0");
    for (String cast : List.of("CAST", "TRY_CAST")) {
      BuiltinFunctionParity.assertParity(
          () -> strings(legacy),
          "SELECT id, "
              + cast
              + "(s AS BINARY(1)), "
              + cast
              + "(s AS BINARY(4)), "
              + cast
              + "(s AS BINARY(16)), "
              + cast
              + "(s AS VARBINARY(4)) FROM src");
      BuiltinFunctionParity.assertParity(
          () -> strings(legacy),
          "SELECT TO_BASE64("
              + cast
              + "(s AS BINARY(4))), "
              + cast
              + "(s AS BINARY(4)) IS NULL FROM src WHERE id >= 0");
    }
  }

  @Test
  void fixedBinaryArgumentsResultsAndTypedLiteralsRetainRawBytes() throws Exception {
    tech.streamfusion.compat.FlinkTestCapabilities.requireSqlFunction("ELT");
    FlinkEltSqlHarnessTest.assertBinaryParity(
        this::binary,
        "SELECT ELT(n,b,p), ELT(1,p,b), ELT(n,b,X'00FF'), "
            + "TO_BASE64(ELT(n,b,p)), STARTSWITH(b,p), ENDSWITH(b,X'00FF') FROM src");
    FlinkEltSqlHarnessTest.assertBinaryParity(
        this::binary, "SELECT ELT(n,b,p), ELT(n,b,CAST(NULL AS BINARY(2))) FROM src WHERE n = 2");
    FlinkEltSqlHarnessTest.assertBinaryParity(
        this::binary,
        "SELECT ELT(n,b,CAST(X'00' AS BINARY(2))), "
            + "ELT(n,b,CAST(X'FF0080' AS BINARY(2))), "
            + "ELT(n,b,TRY_CAST('é中' AS BINARY(2))), "
            + "ELT(n,b,CAST(NULL AS BINARY(1))) FROM src");
    FlinkEltSqlHarnessTest.assertBinaryParity(
        this::binary, "SELECT ELT(n,b,p) FROM src WHERE n = 99");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void binaryWidthCastsPreserveBytesAndNulls(boolean legacy) throws Exception {
    BuiltinFunctionParity.assertParity(
        () -> configured(binary(), legacy),
        "SELECT CAST(b AS BINARY(1)), CAST(b AS BINARY(4)), "
            + "TRY_CAST(b AS BINARY(4)), CAST(b AS VARBINARY(1)), "
            + "TRY_CAST(b AS VARBINARY(4)), TO_BASE64(b), TO_BASE64(X'00FF') FROM src");
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 16, 256})
  void unboundedBinaryCastsPreservePayloadAcrossBatches(int width) throws Exception {
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 5003; i++) {
      byte[] value = new byte[width];
      for (int j = 0; j < width; j++) value[j] = (byte) (i + j * 128);
      rows.add(Row.of(i % 7 == 0 ? null : value));
    }
    java.util.function.Supplier<TableEnvironment> source =
        () -> BuiltinFunctionParity.environment(ROW(FIELD("b", BINARY(width))), rows);
    String sql =
        "SELECT CAST(b AS BYTES), TRY_CAST(b AS BYTES), " + "TO_BASE64(CAST(b AS BYTES)) FROM src";
    TableEnvironment table = source.get();
    table.executeSql(
        "CREATE TABLE sink (a BYTES, b BYTES, c STRING) " + "WITH ('connector' = 'blackhole')");
    String plan = tech.streamfusion.planner.NativePlanner.explain(table, "INSERT INTO sink " + sql);
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("NativeCalc"), plan);
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("RowDataToArrow"), plan);
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("ArrowToRowData"), plan);
    BuiltinFunctionParity.assertParity(source, sql);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 16, 256})
  void runtimeBinarySelectionRetainsLiteralWidthsAcrossBatches(int width) throws Exception {
    tech.streamfusion.compat.FlinkTestCapabilities.requireSqlFunction("ELT");
    byte[] source = new byte[width];
    java.util.Arrays.fill(source, (byte) 0x80);
    source[width - 1] = (byte) 0xff;
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 1033; i++) {
      byte[] value = source.clone();
      value[0] = (byte) i;
      if (width > 1) value[width - 1] = (byte) (i >>> 8);
      rows.add(Row.of(i % 7 == 0 ? null : value, i % 4));
    }
    String literal = TextTimeBenchmarkInputs.fixedBinaryLiteral(width);
    FlinkEltSqlHarnessTest.assertBinaryParity(
        () ->
            BuiltinFunctionParity.environment(
                ROW(FIELD("b", BINARY(width)), FIELD("n", INT())), rows),
        "SELECT ELT(n,b,"
            + literal
            + "), ELT(n,b,CAST(NULL AS BINARY("
            + width
            + "))), "
            + "ELT(1,b,"
            + literal
            + "), ELT(2,"
            + literal
            + ",b), "
            + "ELT(1,b,CAST(NULL AS BINARY("
            + width
            + "))) FROM src");
  }

  @Test
  void binarySelectionPreservesFailingIndexEvaluation() {
    tech.streamfusion.compat.FlinkTestCapabilities.requireSqlFunction("ELT");
    NativeFailureParity.run(this::binary, "SELECT ELT(1 / (n - n), b, p) FROM src")
        .assertFailure(
            ArithmeticException.class,
            "zero",
            NativeFailureParity.Phase.ROW_EVALUATION,
            tech.streamfusion.arrow.ArrowConversion.binaryEltEnabled()
                ? NativeFailureParity.Route.NATIVE
                : NativeFailureParity.Route.FALLBACK);
  }

  @Test
  void conversionDoesNotCatchInputFailures() {
    NativeFailureParity.run(
            () -> strings(false),
            "SELECT TRY_CAST(CAST(1 / (id - id) AS STRING) AS BINARY(4)) FROM src")
        .assertFailure(
            ArithmeticException.class,
            "zero",
            NativeFailureParity.Phase.ROW_EVALUATION,
            NativeFailureParity.Route.NATIVE);
  }

  @Test
  void unselectedInputFailuresAreSkipped() throws Exception {
    String failing = "TRY_CAST(CAST(1 / (id - id) AS STRING) AS BINARY(4))";
    BuiltinFunctionParity.assertParity(
        () -> strings(false),
        "SELECT CASE WHEN id >= 0 THEN TRY_CAST(s AS BINARY(4)) ELSE " + failing + " END FROM src");
    BuiltinFunctionParity.assertParity(
        () -> strings(false), "SELECT " + failing + " FROM src WHERE id < 0");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void fixedBinaryExpressionsComposeWithGroupedCounts(boolean selection) throws Exception {
    if (selection) tech.streamfusion.compat.FlinkTestCapabilities.requireSqlFunction("ELT");
    java.util.function.Supplier<TableEnvironment> source =
        () -> {
          var table = selection ? binary() : strings(false);
          table.getConfig().set("table.exec.mini-batch.enabled", "true");
          table.getConfig().set("table.exec.mini-batch.allow-latency", "1 h");
          table.getConfig().set("table.exec.mini-batch.size", "32");
          return table;
        };
    String key = selection ? "ELT(n,b,p)" : "TRY_CAST(s AS BINARY(4))";
    String sql = "SELECT " + key + ", COUNT(*) FROM src GROUP BY " + key;
    if (selection && !tech.streamfusion.arrow.ArrowConversion.binaryEltEnabled()) {
      FlinkEltSqlHarnessTest.assertBinaryParity(source, sql);
      return;
    }
    NativeParity.assertParity(source, sql);
    String plan = tech.streamfusion.planner.NativePlanner.explain(source.get(), sql);
    org.junit.jupiter.api.Assertions.assertTrue(
        plan.contains("NativeColumnarGroupAggregate"), plan);
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("NativeCalc"), plan);
  }

  private TableEnvironment binary() {
    List<Row> samples =
        List.of(
            Row.of(new byte[] {0, (byte) 255}, new byte[] {(byte) 128, 0}, 1),
            Row.of(new byte[] {0, (byte) 255}, new byte[] {0, (byte) 255}, 2),
            Row.of(null, new byte[] {0, 0}, 0),
            Row.of(new byte[] {1, 2}, null, -1),
            Row.of(new byte[] {1, 2}, null, 2),
            Row.of(null, null, null),
            Row.of(new byte[] {(byte) 255, (byte) 128}, new byte[] {1, 2}, 3));
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 5003; i++) rows.add(Row.copy(samples.get(i % samples.size())));
    return BuiltinFunctionParity.environment(
        ROW(FIELD("b", BINARY(2)), FIELD("p", BINARY(2)), FIELD("n", INT())), rows);
  }

  private static TableEnvironment strings(boolean legacy) {
    String[] values = {"", "1", "123", "1234", "12345678901234567", "é中😀", "a\u0000b", null};
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < values.length; i++) rows.add(Row.of(i, values[i]));
    return configured(
        BuiltinFunctionParity.environment(ROW(FIELD("id", INT()), FIELD("s", STRING())), rows),
        legacy);
  }

  private static TableEnvironment configured(TableEnvironment table, boolean legacy) {
    table
        .getConfig()
        .getConfiguration()
        .setString("table.exec.legacy-cast-behaviour", legacy ? "ENABLED" : "DISABLED");
    return table;
  }
}
