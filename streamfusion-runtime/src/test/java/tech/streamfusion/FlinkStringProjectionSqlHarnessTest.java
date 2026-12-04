package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Locale;
import java.util.regex.Pattern;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class FlinkStringProjectionSqlHarnessTest {
  private static final String PROJECTION =
      "SELECT id, CASE WHEN host IS NULL OR CHAR_LENGTH(TRIM(host)) = 0"
          + " OR path IS NULL OR CHAR_LENGTH(TRIM(path)) = 0 THEN message"
          + " ELSE CONCAT(host, ',', path, ',', message) END, "
          + "SUBSTR(event_text, 0, 8) AS ds, SUBSTR(event_text, 9, 2) AS hh, "
          + "LPAD(CAST(CAST(SUBSTR(event_text, 11, 2) AS INT) / 15 * 15 AS VARCHAR), 2, '0')"
          + " AS mm FROM src";
  private static final String LENGTH_PROJECTION = PROJECTION.replace("CHAR_LENGTH(", "LENGTH(");
  private static final Pattern NATIVE_LENGTH =
      Pattern.compile("nativeFunctions=\\[[^\\]]*\\bLENGTH\\b");

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void logProjectionMatchesFlinkAcrossMinuteBucketsAndStringBranches(boolean nullableTimestamp) {
    var comparison = NativeFailureParity.run(() -> inputs(nullableTimestamp), PROJECTION);
    comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
    var nativeRun = comparison.nativeRun();
    assertTrue(nativeRun.fallbackReasons().isEmpty(), nativeRun.toString());
    assertTrue(nativeRun.plan().contains("NativeCalc"), nativeRun.plan());
    assertTrue(nativeRun.plan().contains("jvmFunctions=[]"), nativeRun.plan());
  }

  @Test
  void releasedHiveLengthMatchesTheWorkerCharset() {
    assumeTrue(
        getClass()
                .getClassLoader()
                .getResource("org/apache/flink/table/module/hive/HiveModule.class")
            != null,
        "released Hive connector is optional");
    var comparison =
        NativeFailureParity.run(
            () -> {
              var table = inputs(true);
              table.executeSql("LOAD MODULE hive WITH ('hive-version' = '3.1.3')");
              table.executeSql("USE MODULES core, hive");
              return table;
            },
            LENGTH_PROJECTION);
    comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
    var nativeRun = comparison.nativeRun();
    assertTrue(nativeRun.fallbackReasons().isEmpty(), nativeRun.toString());
    assertTrue(NATIVE_LENGTH.matcher(nativeRun.plan()).find(), nativeRun.plan());
    var charset = Charset.defaultCharset();
    if (charset.equals(StandardCharsets.UTF_8) || charset.equals(StandardCharsets.ISO_8859_1)) {
      var value =
          nativeRun.rows().stream()
              .filter(row -> Integer.valueOf(3075).equals(row.get(1)))
              .findFirst()
              .orElseThrow()
              .get(2);
      assertEquals(charset.equals(StandardCharsets.UTF_8) ? "\u0080,/p,content" : "content", value);
    }
  }

  @Test
  void aUserLengthFunctionKeepsItsOwnResult() {
    var comparison =
        NativeFailureParity.run(
            () -> {
              var table = inputs(false);
              table.createTemporarySystemFunction("length", ZeroLength.class);
              return table;
            },
            LENGTH_PROJECTION);
    comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
    assertFalse(
        NATIVE_LENGTH.matcher(comparison.nativeRun().plan()).find(), comparison.nativeRun().plan());
  }

  @ParameterizedTest
  @ValueSource(strings = {"(v / 15) * 15", "CAST(v / 15 AS TINYINT) * 15", "(v / 15) * 5"})
  void integerBucketsKeepPrimitiveWidthsAndNulls(String expression) {
    var comparison =
        NativeFailureParity.run(
            () ->
                BuiltinFunctionParity.environment(
                    DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.INT()),
                        DataTypes.FIELD("v", DataTypes.INT())),
                    java.util.List.of(
                        Row.of(0, null),
                        Row.of(1, Integer.MIN_VALUE),
                        Row.of(2, Integer.MAX_VALUE),
                        Row.of(3, -3000),
                        Row.of(4, -31),
                        Row.of(5, -1),
                        Row.of(6, 0),
                        Row.of(7, 31),
                        Row.of(8, 3000))),
            "SELECT id, " + expression + " FROM src");
    comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
    assertTrue(
        comparison.nativeRun().fallbackReasons().isEmpty(), comparison.nativeRun().toString());
    assertTrue(
        comparison.nativeRun().plan().contains("jvmFunctions=[]"), comparison.nativeRun().plan());
  }

  public static final class ZeroLength extends ScalarFunction {
    public Integer eval(String value) {
      return value == null ? null : 0;
    }
  }

  private static TableEnvironment inputs(boolean nullableTimestamp) {
    String[] hosts = {null, "", " ".repeat(65), " h ", "主機", "\t"};
    String[] paths = {"/索引", null, " ", "", "/test", "\u00a0"};
    var rows = new ArrayList<Row>();
    for (int id = 0; id < 3075; id++) {
      rows.add(
          Row.of(
              id,
              hosts[id % hosts.length],
              paths[id / hosts.length % paths.length],
              id % 7 == 0 ? null : "content 😀",
              nullableTimestamp && id % 61 == 0
                  ? null
                  : String.format(Locale.ROOT, "2026113020%02d00", id % 60)));
    }
    rows.add(Row.of(3075, "\u0080", "/p", "content", "20261130200000"));
    return BuiltinFunctionParity.environment(
        DataTypes.ROW(
            DataTypes.FIELD("id", DataTypes.INT()),
            DataTypes.FIELD("host", DataTypes.STRING()),
            DataTypes.FIELD("path", DataTypes.STRING()),
            DataTypes.FIELD("message", DataTypes.STRING()),
            DataTypes.FIELD("event_text", DataTypes.STRING())),
        rows);
  }
}
