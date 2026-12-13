package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import tech.streamfusion.planner.NativePlanner;

class FlinkIntegerPrintfSqlHarnessTest {
  @TestFactory
  Stream<DynamicTest> releasedPrintfContract() {
    try {
      BuiltInFunctionDefinitions.class.getField("PRINTF");
    } catch (NoSuchFieldException absent) {
      return Stream.of(DynamicTest.dynamicTest("released Flink has no PRINTF", () -> {
        for (boolean nativeRun : new boolean[] {false, true}) {
          var table = BuiltinFunctionParity.environment(
              DataTypes.ROW(DataTypes.FIELD("n", DataTypes.INT())), List.of(Row.of(1)));
          if (nativeRun) NativePlanner.install(table);
          var failure = assertThrows(ValidationException.class,
              () -> table.sqlQuery("SELECT PRINTF('%d',n) FROM src"));
          assertTrue(failure.getMessage().contains("SQL validation failed"), failure.toString());
        }
      }));
    }
    var cases = new ArrayList<DynamicTest>();
    for (String type : List.of("TINYINT", "SMALLINT", "INT", "BIGINT")) {
      for (boolean nullable : new boolean[] {false, true}) {
        cases.add(DynamicTest.dynamicTest(type + " nullable=" + nullable, () -> {
          var expressions = new ArrayList<String>();
          for (String format : List.of("%d", "%+08d", "% 08d", "%-12d", "%s", "%.0s",
              "%12.3S", "%x", "%08X", "%o", "%2$s:%1$d:%<x:%s",
              "%3%/%1$(020d/%1$#020X/%2$#-25o/%-3%",
              "%%:%1$d/%2$08x/%<X", "%b", "%B", "%.0b", "%8.2B", "%-8.3b",
              "%2$b:%1$d:%<B:%s", "%1$-12.4H/%2$h/%<H", "中%%😀%1$d café %2$H")) {
            expressions.add("PRINTF('" + format + "',n,CAST(n AS BIGINT))");
          }
          if (System.lineSeparator().equals("\n")) {
            expressions.add("PRINTF('%n%1$d%n%<h%%n',n)");
          }
          expressions.add("PRINTF('%d/%1$x',n+CAST(1 AS " + type + "))");
          expressions.add("PRINTF('%b/%1$B',n+CAST(1 AS " + type + "))");
          expressions.add("PRINTF('%1$b/%2$b/%<B/%b',n,id)");
          if (type.equals("BIGINT")) {
            expressions.add("PRINTF('%1$22tQ/%<ts/%1$-20TQ',n)");
          }
          String query = "SELECT id," + String.join(",", expressions) + " FROM src";
          FlinkIntegralEpochSqlHarnessTest.verify(type, nullable, "UTC", query, true);
          FlinkIntegralEpochSqlHarnessTest.verify(type, nullable, "UTC", query + " WHERE id<0", true);
          FlinkIntegralEpochSqlHarnessTest.verify(type, nullable, "UTC",
              "SELECT id,CHAR_LENGTH(PRINTF('%s/%d',n,n)) FROM src", true);
        }));
      }
    }
    cases.add(DynamicTest.dynamicTest("unverified formats and producers stay generated", () -> {
      FlinkIntegralEpochSqlHarnessTest.verify("INT", true, "UTC",
          "SELECT id,PRINTF('%n/%d',n),PRINTF('%#s',n),PRINTF('%+b',n),PRINTF('%0$d',n),"
              + "PRINTF('%s',CAST(n AS STRING)),"
              + "PRINTF(CASE WHEN id<1000 THEN '%d' ELSE '%08d' END,n) FROM src", false);
      FlinkIntegralEpochSqlHarnessTest.verify("INT", true, "UTC",
          "SELECT id,PRINTF('%d',n/0) FROM src WHERE id<0", false);
    }));
    cases.add(DynamicTest.dynamicTest("runtime Unicode formats preserve UTF-16 width", () -> {
      var type = DataTypes.ROW(
          DataTypes.FIELD("id", DataTypes.INT()),
          DataTypes.FIELD("f", DataTypes.STRING()),
          DataTypes.FIELD("s", DataTypes.STRING()),
          DataTypes.FIELD("cp", DataTypes.INT()),
          DataTypes.FIELD("b", DataTypes.BOOLEAN()));
      var rows = List.of(
          Row.of(0, "中%1$5.3s/%2$3c/%3$b/%3$H", "é😀o", 0x1f600, false),
          Row.of(1, "%%:%1$-4s%n", "é", 0xe9, null),
          Row.of(2, "中%1$5.3s/%2$3c/%3$b/%3$H", null, null, true),
          Row.of(3, null, "😀", null, false),
          Row.of(4, "%.1s", "😀", null, false),
          Row.of(5, "%S", "Straße", null, false),
          Row.of(6, "%2$c", "é", 0xd800, false),
          Row.of(7, "%q", null, null, null));
      for (String condition : List.of("id < 4", "id >= 4", "id < 0")) {
        BuiltinFunctionParity.assertParity(
            () -> BuiltinFunctionParity.environment(type, rows),
            "SELECT id,PRINTF(f,s,cp,b) FROM src WHERE " + condition);
      }
      BuiltinFunctionParity.assertParity(
          () -> BuiltinFunctionParity.environment(type, rows),
          "SELECT id,PRINTF(CASE WHEN id = 0 OR id = 2 THEN '中%3.2s' ELSE '%.1s' END,s) FROM src");
      BuiltinFunctionParity.assertParity(
          () -> BuiltinFunctionParity.environment(type, rows),
          "SELECT id,PRINTF('%1$h/%1$S/%1$5.1S/%2$C',s,cp) FROM src WHERE id < 2 OR id = 5");
      BuiltinFunctionParity.assertParity(
          () -> BuiltinFunctionParity.environment(type, rows),
          "SELECT id,PRINTF(f,s,cp+1,NOT b) FROM src WHERE id < 4");
    }));
    cases.add(DynamicTest.dynamicTest("text precision preserves split UTF-16 units for consumers", () -> {
      var type = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT()), DataTypes.FIELD("s", DataTypes.STRING()));
      var rows = List.of(Row.of(0, "😀"), Row.of(1, "?"), Row.of(2, "é"),
          Row.of(3, ""), Row.of(4, null), Row.of(5, "中😀"), Row.of(6, "😃"));
      var factory = (java.util.function.Supplier<org.apache.flink.table.api.TableEnvironment>)
          () -> BuiltinFunctionParity.environment(type, rows);
      String format = "CASE WHEN id=6 THEN CAST(NULL AS STRING) "
          + "WHEN id=0 OR id=1 THEN '%5.1s' ELSE '%4.2s' END";
      String selected = "PRINTF(" + format + ",s)";
      String sql = "SELECT id,PRINTF('%.1s',s),PRINTF('%1$-5.1s',s),PRINTF('%5.1s',s),"
          + "REPLACE(PRINTF('%.1s',s),'?','!'),PRINTF('%.1s',s) = '?',"
          + selected + ", " + selected + " = '    ?' FROM src";
      BuiltinFunctionParity.assertParity(factory, sql);
      BuiltinFunctionParity.assertParity(factory, sql + " WHERE id<0");
      var table = factory.get();
      var scan = NativePlanner.install(table);
      assertTrue(table.explainSql(sql).contains("NativeCalc"));
      assertTrue(scan.functionExecutions().stream().anyMatch(
          route -> route.contains("PRINTF") && route.contains("jvm=[]")), scan.explainSummary());

      String group = "SELECT prefix,COUNT(*) FROM (SELECT " + selected
          + " AS prefix FROM src) GROUP BY prefix";
      var plan = NativePlanner.explain(factory.get(), group);
      assertTrue(plan.contains("NativeColumnarGroupAggregate"), plan);
      tech.streamfusion.runtime.common.NativeParity.assertChangelogParity(factory, group);
    }));
    cases.add(DynamicTest.dynamicTest("character formatting retains surrogate identity and invalid codes", () -> {
      var type = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT()), DataTypes.FIELD("cp", DataTypes.INT()));
      var rows = List.of(Row.of(0, 63), Row.of(1, 0xd800), Row.of(2, 0xdc00),
          Row.of(3, 0x1f600), Row.of(4, 0), Row.of(5, -1), Row.of(6, 0x110000),
          Row.of(7, null), Row.of(8, 0x10ffff));
      var factory = (java.util.function.Supplier<org.apache.flink.table.api.TableEnvironment>)
          () -> BuiltinFunctionParity.environment(type, rows);
      String sql = "SELECT id,PRINTF('%c',cp),PRINTF('%1$-5c',cp),PRINTF('%5c',cp),"
          + "CHAR_LENGTH(PRINTF('%c',cp)),PRINTF('%c',cp) = '?' FROM src";
      BuiltinFunctionParity.assertParity(factory, sql);
      BuiltinFunctionParity.assertParity(factory, sql + " WHERE id<0");
      var table = factory.get();
      var scan = NativePlanner.install(table);
      assertTrue(table.explainSql(sql).contains("NativeCalc"));
      assertTrue(scan.functionExecutions().stream().anyMatch(
          route -> route.contains("PRINTF") && route.contains("jvm=[]")), scan.explainSummary());
    }));
    cases.add(DynamicTest.dynamicTest("decimal formatting and hashing retain the coefficient and scale", () -> {
      var type = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT()),
          DataTypes.FIELD("d", DataTypes.DECIMAL(38, 9)),
          DataTypes.FIELD("c", DataTypes.DECIMAL(18, 3)));
      var rows = List.of(
          Row.of(0, new java.math.BigDecimal("1234567890123456789.012345678"),
              new java.math.BigDecimal("-123456789123456.789")),
          Row.of(1, new java.math.BigDecimal("-1234567890123456789.012345678"),
              new java.math.BigDecimal("123456789123456.789")),
          Row.of(2, java.math.BigDecimal.ZERO, java.math.BigDecimal.ZERO),
          Row.of(3, null, null));
      BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, rows),
          "SELECT id, PRINTF('%1$s/%1$h/%2$H/%<s',d,c) FROM src");
    }));
    cases.add(DynamicTest.dynamicTest("runtime floating formats match Java Formatter", () -> {
      var type = DataTypes.ROW(
          DataTypes.FIELD("id", DataTypes.INT()), DataTypes.FIELD("d", DataTypes.DOUBLE()),
          DataTypes.FIELD("f", DataTypes.FLOAT()));
      var rows = List.of(Row.of(0, -0.0, -0.0f), Row.of(1, -12.0, -12.0f),
          Row.of(2, Double.MIN_VALUE, Float.MIN_VALUE),
          Row.of(3, Double.NEGATIVE_INFINITY, Float.POSITIVE_INFINITY),
          Row.of(4, Double.NaN, Float.NaN), Row.of(5, null, null),
          Row.of(6, 12.0, 12.0f), Row.of(7, Double.MAX_VALUE, Float.MAX_VALUE));
      BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, rows),
          "SELECT id,PRINTF('%a/%1$020.2A/%1$.14A/%1$h/%1$b',d),"
              + "PRINTF('%a/%1$.0a/%1$H/%1$b',f) FROM src");
      BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, rows),
          "SELECT id,PRINTF('%08a/%1$+09a/%1$ 09a/%1$020.14a',d),"
              + "PRINTF('%020.2a/%1$+020.2A/%1$ 020.2a',f) FROM src");
      BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, rows),
          "SELECT id,PRINTF('%(012.2f/%1$#.0f',d),PRINTF('%+012.3f',f) FROM src WHERE id<>2");
      var decimalRows = List.of(Row.of(0, -1234.567, -1234.567f),
          Row.of(1, 0.0000123456, 0.0000123456f), Row.of(2, 999.999, 999.999f),
          Row.of(3, 0.0, -0.0f), Row.of(4, 1.005, 1.005f), Row.of(5, null, null));
      for (String filter : List.of("id <> 4", "id = 4")) {
        BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, decimalRows),
            "SELECT id,PRINTF('%(,012.2f/%1$.2E/%1$,.4g',d),"
                + "PRINTF('%+,015.3f/%1$#.0e/%1$.0G',f) FROM src WHERE " + filter);
      }
      var boxedRows = List.of(Row.of(0, -0.0, -0.0f), Row.of(1, 0.5, -1.125f),
          Row.of(2, 10_002_000.0, 16_777_216.0f), Row.of(3, 0.0009765625, 0.0009765625f),
          Row.of(4, Double.POSITIVE_INFINITY, Float.NaN), Row.of(5, null, null));
      for (String filter : List.of("id <> 3", "id = 3")) {
        BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, boxedRows),
            "SELECT id,PRINTF('%12.6s/%1$S',d),PRINTF('%s/%1$h',f) FROM src WHERE " + filter);
      }
    }));
    cases.add(DynamicTest.dynamicTest("calendar fields use the worker time zone", () -> {
      var type = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT()),
          DataTypes.FIELD("n", DataTypes.BIGINT()));
      var rows = List.of(Row.of(0, 0L), Row.of(1, -10_001L), Row.of(2, 1_704_067_200_123L),
          Row.of(3, 1_721_088_000_999L), Row.of(4, null));
      BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, rows),
          "SELECT id, PRINTF('%1$tF/%<tT/%<tz/%<tr/%<tD/%<tA/%<ta/%<tB/%<th/%<te/%<tj/',n),"
              + "PRINTF('%1$-28Tc/%<tZ/%<tY/%<ty/%<tC/%<tk/%<tl/%<tN/%<tL/%<tp',n) FROM src");
    }));
    cases.add(DynamicTest.dynamicTest("timestamp object text and hashes keep nanoseconds", () -> {
      var type = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT()),
          DataTypes.FIELD("t", DataTypes.TIMESTAMP(9)),
          DataTypes.FIELD("z", DataTypes.TIMESTAMP_LTZ(9)));
      var rows = List.of(
          Row.of(0, java.time.LocalDateTime.parse("1969-12-31T23:59:59.999999999"),
              java.time.Instant.parse("1969-12-31T23:59:59.999999999Z")),
          Row.of(1, java.time.LocalDateTime.parse("2024-01-01T00:00:00"),
              java.time.Instant.parse("2024-03-31T00:59:59.123456Z")),
          Row.of(2, null, null));
      BuiltinFunctionParity.assertParity(() -> BuiltinFunctionParity.environment(type, rows),
          "SELECT id,PRINTF('%s/%1$H/%1$b',t),PRINTF('%s/%1$h/%1$B',z) FROM src");
    }));
    cases.add(DynamicTest.dynamicTest("verified formats feed serialized group keys", () -> {
      var type = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT()), DataTypes.FIELD("n", DataTypes.INT()));
      var rows = List.of(Row.of(0, -5), Row.of(1, -5), Row.of(2, null), Row.of(3, 450));
      for (String format : List.of("%(08d", "中%1$(08d😀")) {
        String sql = "SELECT v,COUNT(*) FROM (SELECT PRINTF('" + format + "',n) AS v FROM src) GROUP BY v";
        var runs = NativeFailureParity.run(() -> BuiltinFunctionParity.environment(type, rows), sql);
        runs.assertSuccess(NativeFailureParity.Route.NATIVE);
        String plan = NativePlanner.explain(BuiltinFunctionParity.environment(type, rows), sql);
        assertTrue(plan.contains("NativeColumnarGroupAggregate"), plan);
      }
    }));
    return cases.stream();
  }
}
