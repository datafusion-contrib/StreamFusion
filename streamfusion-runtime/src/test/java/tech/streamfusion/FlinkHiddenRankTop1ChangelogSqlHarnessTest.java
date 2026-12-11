package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.planner.NativePlanner;
import tech.streamfusion.runtime.common.NativeParity;

/**
 * When the planner hides the rank column of an append-only Top-1 and projects a constant instead,
 * Flink's fast Top-1 still replaces a partition's winner with an UPDATE_BEFORE/UPDATE_AFTER pair.
 * Hidden-rank Top-N above one row keeps DELETE/INSERT, because the evicted and entering rows are
 * different rows.
 */
class FlinkHiddenRankTop1ChangelogSqlHarnessTest {
  private static final String ISSUE_QUERY =
      "SELECT k, id, rn FROM (SELECT 0 AS k, id,"
          + " ROW_NUMBER() OVER (PARTITION BY 0 ORDER BY id DESC) AS rn FROM test_input) t"
          + " WHERE rn = 1";

  static Stream<Arguments> queries() {
    return Stream.of(
        Arguments.of("global winner, constant rank projected", ISSUE_QUERY),
        Arguments.of(
            "partitioned winner, rank dropped",
            "SELECT k, id FROM (SELECT k, id,"
                + " ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC) AS rn FROM test_input) t"
                + " WHERE rn = 1"),
        Arguments.of(
            "nullable sort key",
            "SELECT k, id, v FROM (SELECT k, id, v,"
                + " ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC NULLS FIRST) AS rn"
                + " FROM test_input) t WHERE rn = 1"),
        Arguments.of(
            "tied sort keys keep the first winner",
            "SELECT id, k FROM (SELECT id, k,"
                + " ROW_NUMBER() OVER (ORDER BY k ASC) AS rn FROM test_input) t WHERE rn = 1"),
        Arguments.of(
            "top three, rank hidden",
            "SELECT id FROM (SELECT id,"
                + " ROW_NUMBER() OVER (ORDER BY id DESC) AS rn FROM test_input) t WHERE rn <= 3"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("queries")
  void hiddenRankChangelogMatchesFlinkEventForEvent(String name, String sql) throws Exception {
    assertTrue(NativePlanner.explain(environment(), sql).contains("NativeColumnarTopN"), name);
    NativeParity.assertOrderedKindedParity(
        FlinkHiddenRankTop1ChangelogSqlHarnessTest::environment, sql);
  }

  @Test
  void winnerReplacementIsAnUpdatePair() {
    var runs =
        NativeFailureParity.run(FlinkHiddenRankTop1ChangelogSqlHarnessTest::environment, ISSUE_QUERY);

    runs.assertSuccess(NativeFailureParity.Route.NATIVE);
    assertEquals(
        List.of(
            List.of("+I", 0, 1, 1L),
            List.of("-U", 0, 1, 1L),
            List.of("+U", 0, 2, 1L),
            List.of("-U", 0, 2, 1L),
            List.of("+U", 0, 3, 1L),
            List.of("-U", 0, 3, 1L),
            List.of("+U", 0, 4, 1L),
            List.of("-U", 0, 4, 1L),
            List.of("+U", 0, 5, 1L)),
        runs.nativeRun().rows(),
        runs::toString);
  }

  @ParameterizedTest
  @ValueSource(strings = {"hashmap", "tech.streamfusion.state.RocksDBNativeStateBackendFactory"})
  void hiddenRankWinnerSurvivesRecovery(String backend) throws Exception {
    String sql =
        "SELECT k, v FROM (SELECT k, v,"
            + " ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC) AS rn FROM recovery_input)"
            + " WHERE rn = 1";
    try (var recovery = new PortableSqlRecovery(backend).withExecutionMetrics()) {
      var runs = NativeFailureParity.runRecovery(recovery::uninterrupted, recovery, sql);
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(runs.host().rows(), runs.nativeRun().rows(), runs::toString);
      recovery.verifyRepeatedRecovery();
      RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), "NativeColumnarTopN");
    }
  }

  @ParameterizedTest
  @CsvSource({"hashmap,ONE_PHASE", "hashmap,TWO_PHASE",
      "tech.streamfusion.state.RocksDBNativeStateBackendFactory,ONE_PHASE",
      "tech.streamfusion.state.RocksDBNativeStateBackendFactory,TWO_PHASE"})
  void groupedRetractingOffsetPreservesOrderedChangesAfterRecovery(String backend, String phase)
      throws Exception {
    var rows = List.of(
        Row.of(1, 5L), Row.of(2, 5L),
        Row.of(3, 1L), Row.of(null, null),
        Row.of(2, 9L), Row.of(3, 8L),
        Row.of(3, 8L), Row.of(1, -4L),
        Row.ofKind(RowKind.DELETE, 3, 8L),
        Row.ofKind(RowKind.DELETE, 3, 8L),
        Row.ofKind(RowKind.DELETE, 3, 1L),
        Row.of(4, 20L));
    var info = Types.ROW_NAMED(
        new String[] {"k", "v"}, Types.INT,
        Types.LONG);
    var schema = Schema.newBuilder()
        .column("k", DataTypes.INT())
        .column("v", DataTypes.BIGINT()).build();
    String sql = "SELECT k, SUM(v) AS total FROM recovery_input GROUP BY k "
        + "ORDER BY total DESC NULLS LAST LIMIT 2 OFFSET 1";
    try (var recovery = new PortableSqlRecovery(backend, rows, info, schema, true, 4, 8)
        .withExecutionMetrics()) {
      var runs = NativeFailureParity.runRecovery(
          () -> miniBatch(recovery.get(), phase),
          () -> miniBatch(recovery.get(), phase), sql);
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(runs.host().rows(), runs.nativeRun().rows(), runs::toString);
      recovery.verifyRepeatedRecovery(true);
      RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), "NativeColumnarGroupAggregate");
      if (phase.equals("TWO_PHASE"))
        RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), "NativeColumnarLocalGroupAggregate");
      RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), "NativeColumnarTopN");
    }
  }

  private static TableEnvironment miniBatch(TableEnvironment table, String phase) {
    table.getConfig().set("table.optimizer.agg-phase-strategy", phase);
    table.getConfig().set("table.exec.mini-batch.enabled", "true");
    table.getConfig().set("table.exec.mini-batch.allow-latency",
        Duration.ofMillis(System.currentTimeMillis()).plusDays(1).toMillis() + " ms");
    table.getConfig().set("table.exec.mini-batch.size", "4");
    return table;
  }

  private static TableEnvironment environment() {
    return PortableSqlFixtures.environment(RuntimeExecutionMode.STREAMING, Map.of());
  }
}
