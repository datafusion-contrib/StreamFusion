package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static tech.streamfusion.compat.FlinkTestSources.fromData;

import java.math.BigDecimal;
import java.util.Arrays;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.runtime.typeutils.ExternalTypeInfo;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkLegacyBasicCastSqlHarnessTest {
  @Test
  void legacyCharacterLengthsKeepUnicodeAndComposedPredicates() throws Exception {
    for (String sql : Arrays.asList("SELECT id, CAST(s AS CHAR(3)) FROM src",
        "SELECT id, CAST(s AS CHAR(1)), CAST(s AS VARCHAR(1)) FROM src",
        "SELECT id FROM src WHERE CAST(s AS CHAR(1)) LIKE '%x%'",
        "SELECT id, CASE WHEN CAST(s AS CHAR(1))='x' THEN 1 ELSE 0 END FROM src")) {
      NativeParity.assertParity(() -> stringRows(true, false,
          "", "x", "longx", "\u4e2d\u6587", "\ud83d\ude00x", "e\u0301", "\ud800x", null), sql);
    }
  }

  @Test
  void modernCharacterWidthsCountCodePointsAndKeepUneditedRepresentations() throws Exception {
    String[] texts = {null, "", "x", " a ", "中文x", "e\u0301", "\ud83d\ude00x",
        "\ud800x", "x\udc00", "?", "\ud800", "\udc00", "\u0000x", "  "};
    var rows = new java.util.ArrayList<Row>();
    for (int id = 0; id < 5003; id++) rows.add(Row.of(id, texts[id % texts.length]));
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id,CAST(s AS CHAR(1)),CAST(s AS CHAR(3)),CAST(s AS VARCHAR(1)),"
            + "TRY_CAST(s AS CHAR(6)),TRY_CAST(s AS VARCHAR(2)) FROM src",
        false, ROW(FIELD("id", INT()), FIELD("s", STRING())), rows);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void characterWidthCastsComposeWithTotalAsciiProducers(boolean legacy) throws Exception {
    var rows = new java.util.ArrayList<Row>();
    for (int id = 0; id < 5003; id++) {
      Long value = id % 11 == 0 ? null : id % 7 == 0 ? Long.MIN_VALUE
          : id % 5 == 0 ? Long.MAX_VALUE : (long) id - 2500;
      rows.add(Row.of(id, value, id % 13 == 0 ? null : id % 2 == 0));
    }
    var type = ROW(FIELD("id", INT()), FIELD("n", BIGINT()), FIELD("b", BOOLEAN()));
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id,CAST(CAST(n AS STRING) AS CHAR(8)),TRY_CAST(CAST(n AS STRING) AS VARCHAR(6)),"
            + "CHAR_LENGTH(TRY_CAST(CAST(n AS STRING) AS CHAR(4))),"
            + "TRY_CAST(CAST(b AS STRING) AS VARCHAR(3)),"
            + "TRY_CAST(CAST(n AS STRING) AS CHAR(2147483647)),"
            + "CASE WHEN n<0 THEN TRY_CAST(CAST(n AS STRING) AS CHAR(4)) END FROM src",
        legacy, type, rows);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void characterTryCastKeepsTheReleasedIdentityAndWidthRules(boolean legacy) throws Exception {
    String[] texts = {null, "", "x", "中文x", "e\u0301", "\ud83d\ude00x", "\ud800x", "x\udc00"};
    var rows = new java.util.ArrayList<Row>();
    for (int id = 0; id < 5003; id++) {
      rows.add(Row.of(id, texts[id % texts.length], texts[(id + 3) % texts.length]));
    }
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id,TRY_CAST(s AS CHAR(2)),TRY_CAST(s AS VARCHAR(2)),"
            + "TRY_CAST(c AS VARCHAR(8)),TRY_CAST(c AS STRING),"
            + "CAST(s AS CHAR(2147483647)),TRY_CAST(c AS CHAR(2147483647)) FROM src",
        legacy, ROW(FIELD("id", INT()), FIELD("s", STRING()), FIELD("c", VARCHAR(6))), rows);
  }

  @Test
  void legacyNotNullDecimalResultsReachDropEnforcement() throws Exception {
    NativeParity.assertParity(() -> {
      var table = stringRows(true, true, "1.25", "bad", "99999999999999999999999999999", "2.50");
      table.getConfig().set("table.exec.sink.not-null-enforcer", "DROP");
      return table;
    }, "SELECT CAST(s AS DECIMAL(10,2)) FROM src");
  }

  @ParameterizedTest
  @ValueSource(strings = {"hashmap", "tech.streamfusion.state.RocksDBNativeStateBackendFactory"})
  void legacyConversionsStayIdenticalAcrossRepeatedRecovery(String backend) {
    var type = ROW(FIELD("id", INT()), FIELD("s", STRING()));
    var rows = Arrays.asList(Row.of(1, "1.25"), Row.of(2, "bad"), Row.of(3, (Object) null),
        Row.of(4, "-2.555"), Row.of(5, "99999999999999999999999999999"),
        Row.of(6, "0"), Row.of(7, "12.34"), Row.of(8, ""), Row.of(9, "7.50"));
    try (var recovery = new PortableSqlRecovery(backend, rows, ExternalTypeInfo.<Row>of(type),
        Schema.newBuilder().fromRowDataType(type).build(), false, 3, 6).withExecutionMetrics()) {
      java.util.function.Function<org.apache.flink.table.api.TableEnvironment,
          org.apache.flink.table.api.TableEnvironment> configure = table -> {
        table.getConfig().set("table.exec.legacy-cast-behaviour", "ENABLED");
        return table;
      };
      var runs = NativeFailureParity.runRecovery(() -> configure.apply(recovery.uninterrupted()),
          () -> configure.apply(recovery.get()),
          "SELECT id, CAST(s AS DECIMAL(10,2)), CAST(s AS CHAR(1)) FROM recovery_input");
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      org.junit.jupiter.api.Assertions.assertEquals(runs.host().resultTypes(), runs.nativeRun().resultTypes());
      recovery.verifyRepeatedRecovery();
      RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), "NativeCalc");
    }
  }

  private static StreamTableEnvironment stringRows(boolean legacy, boolean notNull, String... values) {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    table.getConfig().set("table.exec.legacy-cast-behaviour", legacy ? "ENABLED" : "DISABLED");
    var type = ROW(FIELD("id", INT()), FIELD("s", notNull ? STRING().notNull() : STRING()));
    java.util.List<Row> rows = new java.util.ArrayList<>();
    for (int i = 0; i < values.length; i++) rows.add(Row.of(i, values[i]));
    table.createTemporaryView("src", table.fromDataStream(fromData(env, rows, ExternalTypeInfo.<Row>of(type)),
        Schema.newBuilder().fromRowDataType(type).build()));
    return table;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void basicCastsRetainTheConfiguredHostSemantics(boolean legacy) throws Exception {
    for (String expression : Arrays.asList(
        "CAST(s AS DECIMAL(10,2))", "CAST(b AS VARCHAR)", "CAST(s AS CHAR(3))",
        "CAST(c AS CHAR(3))", "CAST(d AS VARCHAR)", "CAST(d AS CHAR(3))")) {
      NativeParity.assertParity(() -> environment(legacy, false),
          "SELECT id, " + expression + " FROM src");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"DECIMAL(10,2)", "DECIMAL(38,6)"})
  void legacyMalformedAndOverflowDecimalInputsRemainNull(String decimal) throws Exception {
    NativeParity.assertParity(() -> stringRows(true, false,
        "1.25e3", "-1.005", "1.005", ".5", "+0.00", "  -1.235  ",
        "-99999999999999999999999999999999999999999", "NaN", "0x1", null),
        "SELECT id, CAST(s AS " + decimal + ") FROM src");
    NativeParity.assertParity(() -> environment(true, true),
        "SELECT id, CAST(s AS " + decimal + ") FROM src");
    NativeParity.assertParity(() -> environment(true, true),
        "SELECT id, CASE WHEN id=1 THEN CAST(s AS " + decimal + ") ELSE NULL END FROM src");
    NativeParity.assertParity(() -> environment(true, true),
        "SELECT id, CAST(s AS " + decimal + ") FROM src WHERE id=99");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void nullableTextDecimalUsesBothReleasedParsersWithoutJvmEvaluation(boolean legacy) throws Exception {
    String[] values = {null, "", "1e", "x", "1xx", "1e2Z", "1e-44", "\r", ".", "+.",
        "9.995", "000.1", "0e9999", "1.20\r", "1\t1", "1\n", "1\0", "١.٥",
        "12345678901234567", "+12345678901234567", "1234567890123456789",
        "99999999999999999999999999999999999999", "-123456.9995", "0.0000000000000000005"};
    var rows = new java.util.ArrayList<Row>();
    for (int id = 0; id < 5003; id++) {
      rows.add(Row.of(id, values[id % values.length]));
    }
    String cast = legacy ? "CAST" : "TRY_CAST";
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id, " + cast + "(s AS DECIMAL(3,2)), TRY_CAST(s AS DECIMAL(18,3)), "
            + cast + "(s AS DECIMAL(38,2)), TRY_CAST(s AS DECIMAL(18,18)) IS NULL FROM src",
        legacy, ROW(FIELD("id", INT().notNull()), FIELD("s", STRING())), rows);
  }

  @Test
  void strictTextDecimalPreservesConversionFailuresAndSkippedRows() throws Exception {
    NativeFailureParity.run(() -> stringRows(false, false, "bad"),
        "SELECT CAST(s AS DECIMAL(18,2)) FROM src")
        .assertFailure(NumberFormatException.class, NativeFailureParity.Phase.ROW_EVALUATION,
            NativeFailureParity.Route.NATIVE);
    var exponent = NativeFailureParity.run(() -> stringRows(false, false, "1e-44"),
        "SELECT CAST(s AS DECIMAL(18,2)) FROM src");
    assertInstanceOf(ArrayIndexOutOfBoundsException.class, exponent.host().rootCause());
    assertInstanceOf(ArrayIndexOutOfBoundsException.class, exponent.nativeRun().rootCause());
    assertEquals(NativeFailureParity.Phase.ROW_EVALUATION, exponent.nativeRun().phase());
    assertEquals(NativeFailureParity.Route.NATIVE, exponent.nativeRun().route());
    if (exponent.host().rootCause().getStackTrace().length > 0) {
      // HotSpot can omit the stock exception's stack after many failed parses in this JVM.
      assertEquals(NativeFailureParity.Phase.ROW_EVALUATION, exponent.host().phase());
    }
    NativeFailureParity.run(() -> stringRows(false, false, "bad"),
        "SELECT CAST(s AS DECIMAL(38,2)) FROM src")
        .assertFailure(NumberFormatException.class, NativeFailureParity.Phase.ROW_EVALUATION,
            NativeFailureParity.Route.NATIVE);
    NativeParity.assertParity(() -> stringRows(false, false, "bad", "1.25"),
        "SELECT CASE WHEN id=1 THEN CAST(s AS DECIMAL(38,2)) ELSE NULL END FROM src");
    NativeParity.assertParity(() -> stringRows(false, false, "bad"),
        "SELECT CAST(s AS DECIMAL(38,2)) FROM src WHERE id<0");
  }

  @Test
  void decimalDivisionRemainderAndMixedArithmeticFormatInNativeCalc() throws Exception {
    var rows = new java.util.ArrayList<Row>();
    for (int id = 0; id < 5003; id++) {
      rows.add(Row.of(id, id % 19 == 0 ? null : BigDecimal.valueOf(499987L * (id - 2501), 3),
          id % 23 == 0 ? null : id - 2501));
    }
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id,CAST(d / 3.125 AS STRING),TRY_CAST(MOD(d,1.125) AS CHAR(48)),"
            + "TRY_CAST(d + n AS VARCHAR(15)),TRY_CAST((d - n) / 0.002 AS STRING) FROM src",
        false, ROW(FIELD("id", INT()), FIELD("d", DECIMAL(22, 3)), FIELD("n", INT())), rows);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void floatingTextPreservesJavaValuesAndCharacterWidths(boolean legacy) throws Exception {
    String[] edges = {null, "", "bad", "nan", "NaN", "-NaN", "Infinity", "-Infinity", " 1.5F ",
        "\u0000-0.0\t", "\u00a01.0", "3.4028235677973366e38", "1e99999999", "-1e-99999999",
        "0x1p0", "-0x0p-2147483648", "+0X.8P+1d", "0x1.0000010000000001p0",
        "0x1.00000000000008p0", "0x1.00000000000008001p0", "0x0.00000000000008p-1022",
        "0x0.00000000000008001p-1022", "0x1.fffffffffffff8p1023", "0x1.fffffep127",
        "0x1p-150", "0x1.00000000000000001p-150", "0x1p", "0x.p7", "0x1p1fF"};
    var rows = new java.util.ArrayList<Row>();
    var random = new java.util.Random(392881L);
    for (int id = 0; id < 5003; id++) {
      double d = Double.longBitsToDouble(random.nextLong());
      float f = Float.intBitsToFloat(random.nextInt());
      String text = id < edges.length ? edges[id]
          : id % 2 == 0 ? Double.toHexString(d) : Float.toString(f);
      rows.add(Row.of(id, text, id % 11 == 0 ? null : d, id % 13 == 0 ? null : f));
    }
    String parse = legacy ? "CAST" : "TRY_CAST";
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id, " + parse + "(s AS FLOAT), " + parse + "(s AS DOUBLE), "
            + "CAST(d AS STRING), TRY_CAST(f AS CHAR(32)), CAST(d AS VARCHAR(5)), "
            + "CAST(TRY_CAST(s AS DOUBLE) AS STRING) FROM src",
        legacy, ROW(FIELD("id", INT()), FIELD("s", STRING()), FIELD("d", DOUBLE()),
            FIELD("f", FLOAT())), rows);
  }

  @Test
  void strictFloatingTextKeepsErrorsBehindFiltersAndCase() throws Exception {
    NativeFailureParity.run(() -> stringRows(false, false, "  inf  "),
        "SELECT CAST(s AS DOUBLE) FROM src")
        .assertFailure(NumberFormatException.class, "For input string: \"inf\"",
            NativeFailureParity.Phase.ROW_EVALUATION, NativeFailureParity.Route.NATIVE);
    NativeParity.assertParity(() -> stringRows(false, false, "bad", "0x1.fP5"),
        "SELECT CASE WHEN id=1 THEN CAST(s AS FLOAT) ELSE NULL END FROM src");
    NativeParity.assertParity(() -> stringRows(false, false, "bad"),
        "SELECT CAST(s AS DOUBLE) FROM src WHERE id<0");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void floatingDecimalKeepsDecimalFromJavaSpelling(boolean legacy) throws Exception {
    double[] edges = {0, -0.0, 0.05, -0.05, 1.55, -1.55, 1.005, Double.MAX_VALUE,
        Double.MIN_VALUE, 999999.995, Math.nextDown(1.55), Math.nextUp(1.55)};
    var rows = new java.util.ArrayList<Row>();
    var random = new java.util.Random(336923L);
    for (int id = 0; id < 5003; id++) {
      double value = id < edges.length ? edges[id] : Double.longBitsToDouble(random.nextLong());
      float narrowed = (float) value;
      rows.add(Row.of(id, id % 29 == 28 || !Double.isFinite(value) ? null : value,
          id % 31 == 30 || !Float.isFinite(narrowed) ? null : narrowed));
    }
    String cast = legacy ? "CAST" : "TRY_CAST";
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id, " + cast + "(d AS DECIMAL(10,1)), " + cast + "(f AS DECIMAL(10,1)), "
            + "TRY_CAST(d AS DECIMAL(38,19)), TRY_CAST(f AS DECIMAL(38,38)) FROM src",
        legacy, ROW(FIELD("id", INT()), FIELD("d", DOUBLE()), FIELD("f", FLOAT())), rows);
  }

  private static StreamTableEnvironment environment(boolean legacy, boolean malformed) {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    table.getConfig().set("table.exec.legacy-cast-behaviour", legacy ? "ENABLED" : "DISABLED");
    var type = ROW(FIELD("id", INT().notNull()), FIELD("s", STRING()), FIELD("b", BOOLEAN()),
        FIELD("c", CHAR(2)), FIELD("d", DECIMAL(7,2)));
    var rows = Arrays.asList(
        Row.of(1, "1.25", true, "ab", new BigDecimal("1.25")),
        Row.of(2, malformed ? "bad" : "2.50", false, "cd", new BigDecimal("-2.50")),
        Row.of(3, null, null, null, null),
        Row.of(4, malformed ? "99999999999999999999999999999999999999999" : "0", true, "",
            new BigDecimal("0.00")),
        Row.of(5, malformed ? "  -1.235 " : "-1.235", false, "x", new BigDecimal("99999.99")));
    table.createTemporaryView("src", table.fromDataStream(fromData(env, rows, ExternalTypeInfo.<Row>of(type)),
        Schema.newBuilder().fromRowDataType(type).build()));
    return table;
  }
}
