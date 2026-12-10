package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkLegacyEncodeSqlHarnessTest {
  @org.junit.jupiter.api.io.TempDir
  java.nio.file.Path sinkDirectory;

  @ParameterizedTest
  @ValueSource(
      strings = {
        "SELECT ENCODE(s,c) FROM src",
        "SELECT CAST(ENCODE(s,c) AS BYTES), CAST(ENCODE(s,c) AS BINARY(3)) FROM src",
        "SELECT DECODE(ENCODE(s,c),c), ENCODE(s,c) = ENCODE('hello',c) FROM src",
        "SELECT CASE WHEN s IS NULL THEN ENCODE('fallback',c) ELSE ENCODE(s,c) END FROM src",
        "SELECT ENCODE(s,c), ENCODE(s,'UTF-16') FROM src WHERE ENCODE(s,c) <> ENCODE('',c)"
      })
  void variableBytesAndFusedConsumersMatchTheHost(String sql) throws Exception {
    BuiltinFunctionParity.assertParity(FlinkLegacyEncodeSqlHarnessTest::environment, sql);
  }

  @Test
  void hostSchemaRemainsFixedWhileValuesRemainVariable() throws Exception {
    var table = environment();
    var query = table.sqlQuery("SELECT ENCODE(s,c) FROM src");
    assertEquals(BINARY(1), query.getResolvedSchema().getColumnDataTypes().get(0));
    NativeParity.assertParity(
        FlinkLegacyEncodeSqlHarnessTest::environment, "SELECT ENCODE(s,c) FROM src");
  }

  @Test
  void terminalCountsGroupTheActualEncodedBytes() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkLegacyEncodeSqlHarnessTest::environment,
        "SELECT ENCODE(s,c), COUNT(*) FROM src GROUP BY ENCODE(s,c)");
  }

  @Test
  void numericAggregatesCanGroupByTheOriginalBytes() throws Exception {
    var result = NativeFailureParity.run(FlinkLegacyEncodeSqlHarnessTest::environment,
        "SELECT ENCODE(s,c), SUM(CHAR_LENGTH(s)) FROM src GROUP BY ENCODE(s,c)");
    result.assertSuccess(NativeFailureParity.Route.NATIVE);
    org.junit.jupiter.api.Assertions.assertTrue(
        result.nativeRun().plan().contains("NativeColumnarGroupAggregate"), result.nativeRun().plan());
  }

  @Test
  void variableBytesReachAParquetSinkWithoutTruncation() throws Exception {
    assertEquals(writeSink(false, "BYTES"), writeSink(true, "BYTES"));
  }

  @Test
  void fixedWidthParquetSinkWritesTheActualEncodedBytes() throws Exception {
    var expected = writeSink(false, "BINARY(1)");
    assertEquals(7, expected.size());
    org.junit.jupiter.api.Assertions.assertTrue(expected.contains("[104, 101, 108, 108, 111]"));
    org.junit.jupiter.api.Assertions.assertTrue(expected.contains("null"));
    assertEquals(expected, writeSink(true, "BINARY(1)"));
  }

  private java.util.List<String> writeSink(boolean nativeMode, String type)
      throws Exception {
    var table = environment();
    var directory = java.nio.file.Files.createTempDirectory(sinkDirectory, "encoded-");
    table.executeSql(
        "CREATE TABLE encoded (b "
            + type
            + ") WITH ('connector'='filesystem',"
            + "'format'='parquet','path'='"
            + directory.toUri()
            + "')");
    var scan = nativeMode ? tech.streamfusion.planner.NativePlanner.install(table) : null;
    String encoded = type.equals("BINARY(1)") ? "ENCODE(s,c)" : "CAST(ENCODE(s,c) AS BYTES)";
    String sql = "INSERT INTO encoded SELECT " + encoded + " FROM src";
    if (nativeMode) {
      String plan = table.explainSql(sql);
      org.junit.jupiter.api.Assertions.assertTrue(
          plan.contains("NativeParquetSink"), plan + scan.explainSummary());
    }
    table.executeSql(sql).await();
    if (nativeMode) {
      org.junit.jupiter.api.Assertions.assertTrue(scan.substitutions() > 0, scan.explainSummary());
    }
    var rows = new java.util.ArrayList<String>();
    try (var input = table.sqlQuery("SELECT b FROM encoded").execute().collect()) {
      while (input.hasNext()) rows.add(Arrays.toString((byte[]) input.next().getField(0)));
    }
    java.util.Collections.sort(rows);
    return rows;
  }

  private static TableEnvironment environment() {
    return BuiltinFunctionParity.environment(
        ROW(FIELD("s", STRING()), FIELD("c", STRING())),
        Arrays.asList(
            Row.of("hello", "UTF-8"),
            Row.of("help", "UTF-8"),
            Row.of("", "UTF-16"),
            Row.of("中😀", "UTF-8"),
            Row.of(null, "UTF-8"),
            Row.of("hello", "UTF-8"),
            Row.of("abcdef", "UTF-16LE")));
  }
}
