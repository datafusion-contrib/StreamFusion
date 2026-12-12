package tech.streamfusion.runtime.stream.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static tech.streamfusion.compat.FlinkTestSources.fromData;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.testutils.InMemoryReporter;
import org.apache.flink.runtime.testutils.MiniClusterResource;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.util.TestStreamEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.planner.NativePlanner;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkUpdateFastVariableTopNSqlHarnessTest {
  static Stream<Arguments> queries() {
    return Stream.of(
            "k", "MOD(k, 3) + 1", "CAST(MOD(k, 3) + 1 AS INT)", "CAST(MOD(k, 3) + 1 AS SMALLINT)")
        .flatMap(
            bound ->
                Stream.of(false, true)
                    .flatMap(
                        rank ->
                            Stream.of(false, true).map(ties -> Arguments.of(bound, rank, ties))));
  }

  @ParameterizedTest
  @MethodSource("queries")
  void updateFastBoundsMatchReleasedFlink(String bound, boolean rank, boolean ties)
      throws Exception {
    String sql = query(bound, rank, ties);
    String hostPlan = environment(false).explainSql(sql);
    assertTrue(hostPlan.contains("UpdateFastStrategy"), hostPlan);
    String plan = NativePlanner.explain(environment(false), sql);
    assertTrue(plan.contains("NativeColumnarTopN"), plan);
    NativeParity.assertOrderedKindedParity(() -> environment(false), sql);
  }

  static Stream<Arguments> changingQueries() {
    return Stream.of(
            "MOD(id, 3) + 1",
            "MOD(n, 3) + 1",
            "CAST(MOD(n, 3) + 1 AS INT)",
            "CAST(MOD(n, 3) + 1 AS SMALLINT)",
            "CASE WHEN id = 0 THEN -1 ELSE 2 END",
            "CASE WHEN id = 0 THEN 0 ELSE 2 END",
            "CASE WHEN id = 0 THEN 200 ELSE 2 END")
        .flatMap(
            bound ->
                Stream.of(false, true)
                    .flatMap(
                        rank ->
                            Stream.of(false, true).map(ties -> Arguments.of(bound, rank, ties))));
  }

  @ParameterizedTest
  @MethodSource("changingQueries")
  void changingBoundsKeepTheFirstProposalAndOriginalPayload(
      String bound, boolean rank, boolean ties) throws Exception {
    String sql =
        query(bound, rank, ties)
            .replace(
                "SUM(id) AS payload",
                "CASE WHEN MOD(COUNT(v), 2) = 0 THEN CAST(NULL AS STRING)"
                    + " ELSE CAST(SUM(id) AS STRING) END AS payload");
    String hostPlan = environment(false).explainSql(sql);
    assertTrue(hostPlan.contains("UpdateFastStrategy"), hostPlan);
    String plan = NativePlanner.explain(environment(false), sql);
    assertTrue(plan.contains("NativeColumnarTopN"), plan);
    NativeParity.assertOrderedKindedParity(() -> environment(false), sql);
  }

  @ParameterizedTest
  @ValueSource(strings = {"MOD(id, 3) + 1", "MOD(n, 3) + 1"})
  void changingBoundsWithTtlKeepTheHostsBufferedStateClock(String bound) throws Exception {
    NativeParity.assertOrderedKindedParity(
        () -> {
          var table = environment(false);
          // Verify TTL admission without expiring rows at different wall times in the two jobs.
          table.getConfig().setIdleStateRetention(java.time.Duration.ofHours(1));
          return table;
        },
        query(bound, true, false));
  }

  @Test
  void changingBoundsWithTtlAndUnverifiedRowKeysStayOnFlink() throws Exception {
    String sql = query("MOD(n, 3) + 1", true, true)
        .replace("SUM(id)", "SUM(CAST(id AS BIGINT))")
        .replace("FROM src GROUP BY k, id",
            "FROM (SELECT k, CAST(id AS STRING) AS id, v FROM src) GROUP BY k, id");
    NativeParity.assertFallbackReasonContains(() -> {
      var table = environment(false);
      table.getConfig().setIdleStateRetention(java.time.Duration.ofHours(1));
      return table;
    }, sql, "changing update-fast bounds with TTL require a unique sort key");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void changingBoundsWithTiedIntegralKeysUseVerifiedRankState(boolean rocks) throws Exception {
    try (var metrics = new tech.streamfusion.RecoveryExecutionMetrics()) {
      Supplier<TableEnvironment> source = () -> {
        var config = new org.apache.flink.configuration.Configuration();
        if (rocks) {
          config.setString("state.backend.type",
              tech.streamfusion.state.RocksDBNativeStateBackendFactory.class.getName());
        }
        var env = metrics.environment(config, 1, 128L << 20);
        var table = environment(env, false);
        table.getConfig().setIdleStateRetention(java.time.Duration.ofHours(1));
        return table;
      };
      String sql = query("MOD(n, 3) + 1", true, true);
      NativeParity.assertOrderedKindedParity(source, sql);
      tech.streamfusion.RecoveryExecutionMetrics.assertConsumed(
          metrics.nativeOperators(), "NativeColumnarTopN");
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void nullableChangingUpdateFastBoundsReadTheSerializedPrimitiveSlot(boolean ttl)
      throws Exception {
    Supplier<TableEnvironment> source = () -> {
      var table = environment(false);
      if (ttl) table.getConfig().setIdleStateRetention(java.time.Duration.ofHours(1));
      return table;
    };
    String bound = "CASE WHEN MOD(id,2)=0 THEN CAST(NULL AS BIGINT) ELSE MOD(n,3)+1 END";
    String sql = query(bound, true, false);
    String plan = NativePlanner.explain(source.get(), sql);
    assertTrue(plan.contains("NativeColumnarTopN"), plan);
    NativeParity.assertOrderedKindedParity(source, sql);
  }

  @ParameterizedTest
  @ValueSource(strings = {"MOD(id, 3) + 1", "MOD(n, 3) + 1"})
  void changingUpdateFastBoundsUseTheVerifiedMiniBatchOrder(String bound) throws Exception {
    Supplier<TableEnvironment> input = () -> {
      var table = environment(true);
      // Let the count trigger, rather than the clock, determine the bundle boundaries.
      table.getConfig().set("table.exec.mini-batch.allow-latency", "1 h");
      return table;
    };
    String sql = query(bound, true, false);
    String plan = NativePlanner.explain(input.get(), sql);
    assertTrue(plan.contains("NativeColumnarTopN"), plan);
    NativeParity.assertOrderedKindedParity(input, sql);
  }

  @ParameterizedTest
  @MethodSource("computedPartitions")
  void computedPartitionBoundsOverGroupsMatchReleasedFlink(String partition, String bound)
      throws Exception {
    for (boolean rank : new boolean[] {false, true}) {
      String sql =
          query(bound, rank, false)
              .replace("PARTITION BY k", "PARTITION BY " + partition)
              .replace("n DESC, id ASC", "n DESC, k ASC, id ASC");
      String hostPlan = environment(false).explainSql(sql);
      // Flink cannot carry the grouped upsert key through these computed partition keys.
      assertTrue(hostPlan.contains("RetractStrategy"), hostPlan);
      String plan = NativePlanner.explain(environment(false), sql);
      assertTrue(plan.contains("NativeColumnarTopN"), plan);
      NativeParity.assertOrderedKindedParity(() -> environment(false), sql);
      NativeParity.assertChangelogParity(() -> environment(true), sql);
    }
  }

  static Stream<Arguments> computedPartitions() {
    return Stream.of(
        Arguments.of("MOD(k, 3)", "MOD(k, 3) + 1"),
        Arguments.of("CAST(MOD(k, 3) AS SMALLINT)", "CAST(MOD(k, 3) AS SMALLINT) + 1"),
        Arguments.of("MOD(k, 3), MOD(id, 2)", "MOD(k, 3) + MOD(id, 2) + 1"));
  }

  static Stream<Arguments> orderedQueries() {
    return queries().filter(args -> !(boolean) args.get()[2]);
  }

  @ParameterizedTest
  @MethodSource("orderedQueries")
  void miniBatchRetainsPerPartitionBounds(String bound, boolean rank, boolean ties)
      throws Exception {
    // Group aggregation emits each bundle in map order. Break rank ties explicitly so the
    // materialized result is deterministic across engines; row-by-row tests cover tied arrivals.
    NativeParity.assertChangelogParity(() -> environment(true), query(bound, rank, ties));
  }

  @ParameterizedTest
  @ValueSource(strings = {"partition", "computed", "changing"})
  void variableBoundsActuallyProcessNativeRows(String mode) throws Exception {
    boolean computedPartition = mode.equals("computed");
    boolean changing = mode.equals("changing");
    var reporter = InMemoryReporter.createWithRetainedMetrics();
    var cluster =
        new MiniClusterResource(
            new MiniClusterResourceConfiguration.Builder()
                .setConfiguration(reporter.addToConfiguration(new Configuration()))
                .setNumberTaskManagers(1)
                .setNumberSlotsPerTaskManager(2)
                .build());
    cluster.before();
    try {
      var table = environment(new TestStreamEnvironment(cluster.getMiniCluster(), 1), false);
      String sql = query(changing ? "MOD(n, 3) + 1" : "MOD(k, 3) + 1", true, false);
      if (computedPartition) sql = sql.replace("PARTITION BY k", "PARTITION BY MOD(k, 3)");
      String hostPlan = table.explainSql(sql);
      assertTrue(
          hostPlan.contains(computedPartition ? "RetractStrategy" : "UpdateFastStrategy"),
          hostPlan);
      var scan = NativePlanner.install(table);
      var result = table.executeSql(sql);
      try (var rows = result.collect()) {
        while (rows.hasNext()) rows.next();
      }
      assertTrue(scan.fallbackReasons().isEmpty(), scan.explainSummary());
      var groups =
          reporter.findOperatorMetricGroups(
              result.getJobClient().orElseThrow().getJobID(), "(?i)NativeColumnarTopN");
      assertEquals(1, groups.size(), "the variable rank must execute natively");
      var metrics = reporter.getMetricsByGroup(groups.iterator().next());
      assertTrue(((Counter) metrics.get("numRecordsIn")).getCount() > 0);
      assertTrue(((Counter) metrics.get("numRecordsOut")).getCount() > 0);
      long invalid = ((Counter) metrics.get("topn.invalidTopSize")).getCount();
      if (changing) assertTrue(invalid > 0, "later proposals must increment the mismatch counter");
      else assertEquals(0, invalid);
    } finally {
      cluster.after();
    }
  }

  private static String query(String bound, boolean rank, boolean ties) {
    return "SELECT k, id, n, payload"
        + (rank ? ", rn" : "")
        + " FROM (SELECT k, id, n, payload, "
        + bound
        + " AS rank_end, ROW_NUMBER() OVER (PARTITION BY k ORDER BY n DESC"
        + (ties ? "" : ", id ASC")
        + ") AS rn FROM (SELECT k, id, COUNT(v) AS n, SUM(id) AS payload FROM src GROUP BY k, id))"
        + " WHERE rn <= rank_end";
  }

  private static TableEnvironment environment(boolean miniBatch) {
    return environment(StreamExecutionEnvironment.getExecutionEnvironment(), miniBatch);
  }

  private static TableEnvironment environment(StreamExecutionEnvironment env, boolean miniBatch) {
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    if (miniBatch) {
      table.getConfig().set("table.exec.mini-batch.enabled", "true");
      table.getConfig().set("table.exec.mini-batch.allow-latency", "1 s");
      table.getConfig().set("table.exec.mini-batch.size", "37");
    }
    List<Row> rows = new ArrayList<>();
    for (int round = 0; round < 4; round++) {
      for (long k : new long[] {-2, 0, 1, 2, 3, 200, Long.MAX_VALUE}) {
        for (long i = 0; i < 130; i++) {
          long id = round % 2 == 0 ? i : 129 - i;
          rows.add(Row.of(k, id, round == 1 && id % 3 == 0 ? null : (long) round));
        }
      }
    }
    var source =
        fromData(
            env,
            rows,
            Types.ROW_NAMED(new String[] {"k", "id", "v"}, Types.LONG, Types.LONG, Types.LONG));
    table.createTemporaryView(
        "src",
        table.fromDataStream(
            source,
            Schema.newBuilder()
                .column("k", DataTypes.BIGINT().notNull())
                .column("id", DataTypes.BIGINT().notNull())
                .column("v", DataTypes.BIGINT())
                .build()));
    return table;
  }
}
