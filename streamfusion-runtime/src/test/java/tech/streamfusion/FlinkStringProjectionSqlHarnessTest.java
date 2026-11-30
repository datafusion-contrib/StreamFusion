package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Locale;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class FlinkStringProjectionSqlHarnessTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void logProjectionMatchesFlinkAcrossMinuteBucketsAndStringBranches(boolean nullableTimestamp) {
    var comparison =
        NativeFailureParity.run(
            () -> inputs(nullableTimestamp),
            "SELECT id, CASE WHEN host IS NULL OR CHAR_LENGTH(TRIM(host)) = 0"
                + " OR path IS NULL OR CHAR_LENGTH(TRIM(path)) = 0 THEN message"
                + " ELSE CONCAT(host, ',', path, ',', message) END, "
                + "SUBSTR(event_text, 0, 8) AS ds, SUBSTR(event_text, 9, 2) AS hh, "
                + "LPAD(CAST(CAST(SUBSTR(event_text, 11, 2) AS INT) / 15 * 15 AS VARCHAR), 2, '0')"
                + " AS mm FROM src");
    comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
    var nativeRun = comparison.nativeRun();
    assertTrue(nativeRun.fallbackReasons().isEmpty(), nativeRun.toString());
    assertTrue(nativeRun.plan().contains("NativeCalc"), nativeRun.plan());
    assertTrue(nativeRun.plan().contains("jvmFunctions=[]"), nativeRun.plan());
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
