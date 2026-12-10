package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;
import static org.junit.jupiter.api.Assertions.*;
import static tech.streamfusion.compat.FlinkTestSources.fromData;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.runtime.typeutils.ExternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.planner.NativePlanner;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkScalarCompositionSqlHarnessTest {
  @Test
  void halfPowerMatchesReleasedSquareRootAcrossFloatingPointValues() throws Exception {
    var rows = new ArrayList<Row>();
    var random = new SplittableRandom(513);
    for (int id = 0; id < 5003; id++) {
      Double value = id < 11 ? floatingPointValue(id)
          : Double.valueOf(Double.longBitsToDouble(random.nextLong()));
      rows.add(Row.of(id, value));
    }
    verify(ROW(FIELD("id", INT()), FIELD("v", DOUBLE())), rows,
        "SELECT id,SQRT(v),POWER(v,0.5) FROM src", false, false);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void castFormatsDirectFloatingPredicatesWithReleasedSpellingAndWidth(boolean legacy)
      throws Exception {
    verify(floatingPointType(), floatingPointRows(),
        "SELECT id,CAST(v<CAST(0 AS DOUBLE) AS STRING),"
            + "TRY_CAST(v=v AS CHAR(7)),CAST(f<>f AS VARCHAR(3)) FROM src", legacy, true);
  }

  @Test
  void decimalClassificationUsesReleasedFloatingPointBoxing() throws Exception {
    verify(floatingPointType(), floatingPointRows(),
        "SELECT id,IS_DECIMAL(v),IS_DECIMAL(f),NOT IS_DECIMAL(v) FROM src", false, true);
  }

  @Test
  void absUsesNativeDivisionWhenTheLiteralCannotBeZero() throws Exception {
    var rows = List.of(Row.of(Integer.MIN_VALUE, Long.MIN_VALUE),
        Row.of(Integer.MAX_VALUE, Long.MAX_VALUE), Row.of(-7, -7L), Row.of(3, 3L),
        Row.of(0, 0L), Row.of(null, null));
    verify(ROW(FIELD("i", INT()), FIELD("n", BIGINT())), rows,
        "SELECT ABS(i/3),ABS(i/(-1)),ABS(n/3),ABS(n/(-1)) FROM src", false, true);
  }

  @Test
  void decodedLengthCaseOnlyDecodesRowsSelectedByAnIntegerPredicate() throws Exception {
    var rows = List.of(Row.of(1, "8J+YgA=="), Row.of(7, "7aCA"), Row.of(2, null),
        Row.of(0, "!A"), Row.of(null, "!A"), Row.of(1, ""));
    verify(ROW(FIELD("n", INT()), FIELD("v", STRING())), rows,
        "SELECT CASE WHEN n>0 THEN CHAR_LENGTH(FROM_BASE64(v)) ELSE -1 END FROM src",
        false, true);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void scalarUdfReceivesActualFixedBinaryBytes(boolean legacy) throws Exception {
    verify(ROW(FIELD("id", INT()), FIELD("s", STRING())),
        List.of(Row.of(1, "a"), Row.of(2, null), Row.of(3, ""), Row.of(4, "abcdef")),
        "SELECT id,fixed_bytes(CAST(s AS BINARY(4))) FROM src", legacy, false);
    verify(ROW(FIELD("id", INT()), FIELD("b", BINARY(4))),
        List.of(Row.of(1, new byte[] {0, -1, 1, 2}), Row.of(2, null)),
        "SELECT id,fixed_bytes(b) FROM src", legacy, false);
  }

  @FunctionHint(input = @DataTypeHint("BINARY(4)"), output = @DataTypeHint("BYTES"))
  public static class FixedBytes extends ScalarFunction {
    public byte[] eval(byte[] value) {
      return value;
    }
  }

  private static DataType floatingPointType() {
    return ROW(FIELD("id", INT()), FIELD("v", DOUBLE()), FIELD("f", FLOAT()));
  }

  private static List<Row> floatingPointRows() {
    var rows = new ArrayList<Row>();
    for (int id = 0; id < 11; id++) {
      Double value = floatingPointValue(id);
      rows.add(Row.of(id, value, value == null ? null : value.floatValue()));
    }
    return rows;
  }

  private static Double floatingPointValue(int index) {
    switch (index) {
      case 0: return null;
      case 1: return -0.0;
      case 2: return 0.0;
      case 3: return Double.NEGATIVE_INFINITY;
      case 4: return Double.POSITIVE_INFINITY;
      case 5: return Double.NaN;
      case 6: return Double.MIN_VALUE;
      case 7: return Double.MIN_NORMAL;
      case 8: return Double.MAX_VALUE;
      case 9: return -1.0;
      case 10: return 81.0;
      default: throw new IllegalArgumentException("unexpected test input " + index);
    }
  }

  private static void verify(DataType input, List<Row> rows, String sql,
      boolean legacy, boolean pure) throws Exception {
    List<List<Object>> expected = null;
    ResolvedSchema expectedSchema = null;
    try (var metrics = new RecoveryExecutionMetrics()) {
      for (boolean accelerated : new boolean[] {false, true}) {
        var config = new Configuration();
        config.setString("table.exec.legacy-cast-behaviour", legacy ? "ENABLED" : "DISABLED");
        var env = metrics.environment(config, 1, 0);
        var table = StreamTableEnvironment.create(env);
        table.getConfig().getConfiguration().addAll(config);
        table.createTemporarySystemFunction("fixed_bytes", new FixedBytes());
        table.createTemporaryView("src", fromData(env, rows, ExternalTypeInfo.<Row>of(input)),
            Schema.newBuilder().fromRowDataType(input).build());
        var scan = accelerated ? NativePlanner.install(table) : null;
        var schema = table.sqlQuery(sql).getResolvedSchema();
        List<List<Object>> actual = new ArrayList<>();
        try (var iterator = table.executeSql(sql).collect()) {
          while (iterator.hasNext()) {
            Row row = iterator.next();
            var fields = new ArrayList<Object>(row.getArity());
            for (int i = 0; i < row.getArity(); i++) {
              fields.add(NativeParity.comparableValue(row.getField(i)));
            }
            actual.add(fields);
          }
        }
        assertEquals(rows.size(), actual.size(), sql);
        if (!accelerated) {
          expected = actual;
          expectedSchema = schema;
        } else {
          assertEquals(expectedSchema, schema, sql);
          assertEquals(NativeParity.multiset(expected), NativeParity.multiset(actual), sql);
          assertTrue(scan.fallbackReasons().isEmpty(), scan.explainSummary());
          if (pure) {
            assertFalse(scan.functionExecutions().isEmpty(), scan.explainSummary());
            assertTrue(scan.functionExecutions().stream().allMatch(route -> route.contains("jvm=[]")),
                scan.explainSummary());
          }
          RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
        }
      }
    }
  }
}
