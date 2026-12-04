package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tech.streamfusion.runtime.common.NativeParity;

/**
 * A constant {@code VALUES} relation has no native operator, but as an input-less leaf it stays on
 * Flink like a row-wise source: the operators above it still form a native island.
 */
class FlinkValuesLeafSqlHarnessTest {
  private static final String COUNTRIES =
      "(VALUES (1, 'Canada'), (2, 'India'), (3, 'Japan')) AS c(code, name)";

  static Stream<Arguments> queries() {
    return Stream.of(
        Arguments.of(
            "join",
            "SELECT s.id, s.v, c.name FROM test_input s JOIN " + COUNTRIES + " ON s.id = c.code"),
        Arguments.of(
            "union all",
            "SELECT id, k FROM test_input"
                + " UNION ALL SELECT id, k FROM (VALUES (100, 'Z'), (101, 'Y')) AS t(id, k)"),
        Arguments.of(
            "group by over union all",
            "SELECT k, COUNT(*) AS n, SUM(v) AS total FROM (SELECT k, v FROM test_input"
                + " UNION ALL SELECT k, v FROM"
                + " (VALUES ('A', CAST(100 AS BIGINT)), ('Z', CAST(5 AS BIGINT))) AS t(k, v))"
                + " GROUP BY k"),
        Arguments.of(
            "group by over join",
            "SELECT c.name, COUNT(*) AS n FROM test_input s JOIN "
                + COUNTRIES
                + " ON s.id = c.code GROUP BY c.name"),
        Arguments.of(
            "calc directly over values",
            "SELECT k, COUNT(*) AS n FROM (SELECT k FROM test_input UNION ALL SELECT k FROM"
                + " (VALUES (100, 'A'), (101, 'B'), (102, 'Z')) AS t(id, k) WHERE id > 100)"
                + " GROUP BY k"),
        Arguments.of(
            "values only", "SELECT code, UPPER(name) FROM " + COUNTRIES + " WHERE code > 1"),
        Arguments.of(
            "widened decimal literals",
            "SELECT s.id, t.amount FROM test_input s JOIN"
                + " (VALUES (1, 2.5), (2, 10), (3, 0.125)) AS t(id, amount) ON s.id = t.id"),
        Arguments.of(
            "null literal",
            "SELECT s.id, t.label FROM test_input s JOIN"
                + " (VALUES (1, CAST(NULL AS STRING)), (2, 'x')) AS t(id, label) ON s.id = t.id"),
        Arguments.of(
            "string literals of different lengths",
            "SELECT s.id, c.name, CHAR_LENGTH(c.name) AS len, c.name = 'India' AS is_india"
                + " FROM test_input s JOIN (VALUES (1, 'India'), (2, 'Canada')) AS c(code, name)"
                + " ON s.id = c.code"),
        Arguments.of(
            "boolean and temporal literals",
            "SELECT s.id, t.flag, t.d, t.ts FROM test_input s JOIN (VALUES"
                + " (1, TRUE, DATE '2020-01-02', TIMESTAMP '2020-01-02 03:04:05.123'),"
                + " (2, FALSE, DATE '1999-12-31', TIMESTAMP '1999-12-31 23:59:59.999'))"
                + " AS t(id, flag, d, ts) ON s.id = t.id"),
        Arguments.of(
            "union all with empty values",
            "SELECT id, k FROM test_input UNION ALL SELECT id, k FROM"
                + " (VALUES (1, 'x')) AS t(id, k) WHERE id < 0"),
        Arguments.of(
            "join with empty values",
            "SELECT s.id, t.k FROM test_input s JOIN"
                + " (SELECT id, k FROM (VALUES (1, 'x')) AS t(id, k) WHERE id < 0) t"
                + " ON s.id = t.id"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("queries")
  void operatorsAboveValuesRunNatively(String name, String sql) {
    var runs =
        NativeFailureParity.run(
            () -> PortableSqlFixtures.environment(RuntimeExecutionMode.STREAMING, Map.of()), sql);

    if (name.equals("group by over union all")) {
      // Independent UNION inputs may interleave differently, changing intermediate sums.
      var expected =
          Map.of(
              List.of("A", 4L, 127L), 1L,
              List.of("B", 2L, 8L), 1L,
              List.of("Z", 1L, 5L), 1L);
      for (var outcome : List.of(runs.host(), runs.nativeRun())) {
        assertEquals(null, outcome.failure(), runs::toString);
        for (int end = 1; end <= outcome.rows().size(); end++) {
          assertTrue(
              NativeParity.collapsedChangelog(outcome.rows().subList(0, end)).values().stream()
                  .allMatch(count -> count > 0),
              runs::toString);
        }
        assertEquals(expected, NativeParity.collapsedChangelog(outcome.rows()), runs::toString);
      }
      assertEquals(NativeFailureParity.Route.NATIVE, runs.nativeRun().route(), runs::toString);
    } else {
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
    }
    assertTrue(runs.nativeRun().operatorTypes().contains("StreamPhysicalValues"), runs::toString);
    assertEquals(List.of(), runs.nativeRun().fallbackReasons(), runs::toString);
  }
}
