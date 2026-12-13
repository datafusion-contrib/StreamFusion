package tech.streamfusion.runtime.stream.sql;

import static tech.streamfusion.compat.FlinkTestSources.fromData;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import tech.streamfusion.runtime.common.NativeParity;

/**
 * Event-time temporal table join: orders joined to the version of a currency-rates table valid at each
 * order's rowtime ({@code FOR SYSTEM_TIME AS OF o.rt}). The rates table is a versioned table built the
 * canonical way — a row-time deduplication (keep the latest row per currency) over an append-only
 * changelog. Each order matches the rate whose version period covers its time; the result is
 * deterministic (watermark-gated), so it is value-compared to the host.
 */
class FlinkTemporalJoinSqlHarnessTest {

  private static final String JOIN =
      "SELECT o.currency, o.amount, r.rate "
          + "FROM Orders AS o "
          + "JOIN Rates FOR SYSTEM_TIME AS OF o.rt AS r "
          + "ON o.currency = r.currency";

  @Test
  void temporalJoinMatchesHost() throws Exception {
    NativeParity.assertParity(FlinkTemporalJoinSqlHarnessTest::environment, JOIN);
  }

  @Test
  void temporalJoinWithNonEquiPredicateMatchesHost() throws Exception {
    // A residual non-equi condition (o.amount < r.rate) beyond the equi key + FOR SYSTEM_TIME is
    // applied natively as the join filter; a probe whose valid version fails it does not match.
    NativeParity.assertParity(
        FlinkTemporalJoinSqlHarnessTest::environment,
        "SELECT o.currency, o.amount, r.rate "
            + "FROM Orders AS o "
            + "JOIN Rates FOR SYSTEM_TIME AS OF o.rt AS r "
            + "ON o.currency = r.currency AND o.amount < r.rate");
  }

  @Test
  void temporalJsonPredicateReadsTheSelectedVersion() throws Exception {
    String sql = JOIN + " AND JSON_VALUE(CONCAT('{\"a\":', CAST(o.amount AS STRING), '}'),"
        + " CASE WHEN r.rate > 10 THEN '$.a' ELSE '$.missing' END RETURNING INT) = o.amount";
    String plan = tech.streamfusion.planner.NativePlanner.explain(environment(), sql);
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("NativeTemporalJoin"), plan);
    NativeParity.assertParity(FlinkTemporalJoinSqlHarnessTest::environment, sql);
  }

  @Test
  void leftTemporalJoinMatchesHost() throws Exception {
    // A GBP order has no rate version at all → null-padded by the LEFT join.
    NativeParity.assertParity(
        FlinkTemporalJoinSqlHarnessTest::environment,
        "SELECT o.currency, o.amount, r.rate "
            + "FROM Orders AS o "
            + "LEFT JOIN Rates FOR SYSTEM_TIME AS OF o.rt AS r "
            + "ON o.currency = r.currency");
  }

  @Test
  void stateTtlMatchesHost() throws Exception {
    // With idle-state retention on (1h — nothing expires in-test, and per Flink's cleanup-timer
    // scheme nothing observable changes without an expiry) the join routes natively and must
    // still match the host — pinning the routing and the retention/clock threading.
    NativeParity.assertParity(
        () -> {
          TableEnvironment tEnv = environment();
          tEnv.getConfig().set("table.exec.state.ttl", "1 h");
          return tEnv;
        },
        JOIN);
  }

  private static TableEnvironment environment() {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
    tEnv.createTemporaryView("Orders", orders(env), schema("amount"));
    tEnv.createTemporaryView("RatesRaw", rates(env), schema("rate"));
    // The versioned rates table: the latest row per currency by rowtime (a row-time deduplication),
    // which Flink treats as a versioned table usable in FOR SYSTEM_TIME AS OF.
    tEnv.executeSql(
        "CREATE TEMPORARY VIEW Rates AS SELECT currency, rate, rt FROM "
            + "(SELECT *, ROW_NUMBER() OVER (PARTITION BY currency ORDER BY rt DESC) AS rn "
            + " FROM RatesRaw) WHERE rn = 1");
    return tEnv;
  }

  // Orders: USD@150, EUR@250, USD@450, GBP@260 (GBP has no rate).
  private static DataStream<Row> orders(StreamExecutionEnvironment env) {
    return fromData(
            env,
            Types.ROW_NAMED(
                new String[] {"currency", "amount", "ts"}, Types.STRING, Types.LONG, Types.LONG),
            Row.of("USD", 1L, 150L),
            Row.of("EUR", 2L, 250L),
            Row.of("GBP", 4L, 260L),
            Row.of("USD", 3L, 450L))
        .assignTimestampsAndWatermarks(watermarks());
  }

  // Rates versions: USD 10@100 then 20@300; EUR 99@100.
  private static DataStream<Row> rates(StreamExecutionEnvironment env) {
    return fromData(
            env,
            Types.ROW_NAMED(
                new String[] {"currency", "rate", "ts"}, Types.STRING, Types.LONG, Types.LONG),
            Row.of("USD", 10L, 100L),
            Row.of("EUR", 99L, 100L),
            Row.of("USD", 20L, 300L))
        .assignTimestampsAndWatermarks(watermarks());
  }

  private static WatermarkStrategy<Row> watermarks() {
    return WatermarkStrategy.<Row>forBoundedOutOfOrderness(Duration.ofSeconds(5))
        .withTimestampAssigner((row, ts) -> (Long) row.getField(2));
  }

  private static Schema schema(String valueColumn) {
    return Schema.newBuilder()
        .column("currency", DataTypes.STRING())
        .column(valueColumn, DataTypes.BIGINT())
        .column("ts", DataTypes.BIGINT())
        .columnByMetadata("rt", DataTypes.TIMESTAMP_LTZ(3), "rowtime")
        .watermark("rt", "SOURCE_WATERMARK()")
        .build();
  }
}
