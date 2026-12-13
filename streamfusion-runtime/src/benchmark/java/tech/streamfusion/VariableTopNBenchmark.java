package tech.streamfusion;

import java.util.Arrays;
import java.util.Locale;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import tech.streamfusion.planner.NativePlanner;

@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class VariableTopNBenchmark {
  private static final long ROWS = Long.getLong("variabletopn.rows", 1_000_000L);
  private static final int WARMUP = Integer.getInteger("variabletopn.warmup", 2);
  private static final int RUNS = Integer.getInteger("variabletopn.runs", 5);
  private static final boolean RETRACTING = Boolean.getBoolean("variabletopn.retracting");
  private static final boolean COUNT_MINI_BATCH = Boolean.getBoolean("variabletopn.countMiniBatch");
  private static final boolean EXPECT_NATIVE =
      Boolean.parseBoolean(System.getProperty("variabletopn.expectNative", "true"));
  private static final boolean UPDATE_FAST = Boolean.getBoolean("variabletopn.updateFast");
  private static final boolean COMPUTED_PARTITION =
      Boolean.getBoolean("variabletopn.computedPartition");
  private static final boolean CHANGING_BOUND = Boolean.getBoolean("variabletopn.changingBound");
  private static final boolean TIED_ROCKS = Boolean.getBoolean("variabletopn.tiedRocks");
  private static final boolean TIED_SORT = TIED_ROCKS || Boolean.getBoolean("variabletopn.tiedSort");
  private static final long TTL_MILLIS = Long.getLong("variabletopn.ttlMillis", 0L);
  private static final int SOURCE_KEYS = COMPUTED_PARTITION ? 8192 : 4096;
  private static final String PARTITION = COMPUTED_PARTITION ? "MOD(k, 4096)" : "k";
  private static final String BOUND =
      CHANGING_BOUND ? "MOD(COALESCE(v, 0), 3) + 1" : "MOD(" + PARTITION + ", 3) + 1";
  private static final String SQL =
      COUNT_MINI_BATCH
          ? "INSERT INTO sink SELECT k, n, rn FROM (SELECT k, n,"
              + " ROW_NUMBER() OVER (ORDER BY n DESC, k ASC) AS rn"
              + " FROM (SELECT k, COUNT(*) AS n FROM src GROUP BY k))"
              + " WHERE rn <= k"
          : rankQuery();

  private static String rankQuery() {
    return UPDATE_FAST
          ? "INSERT INTO sink SELECT k, n AS v, rn FROM (SELECT k, v, n, "
              + BOUND
              + " AS rank_end,"
              + " ROW_NUMBER() OVER (PARTITION BY "
              + PARTITION
              + " ORDER BY n DESC" + (TIED_SORT ? "" : ", v ASC") + ") AS rn"
              + " FROM (SELECT k, v, COUNT(*) AS n FROM src GROUP BY k, v)) WHERE rn <= rank_end"
          : "INSERT INTO sink SELECT k, v, rn FROM (SELECT k, v, "
              + BOUND
              + " AS rank_end,"
              + " ROW_NUMBER() OVER (PARTITION BY "
              + PARTITION
              + " ORDER BY v DESC) AS rn FROM src) WHERE rn <="
              + " rank_end";
  }

  @Test
  void variableTopN() throws Exception {
    if ((UPDATE_FAST || COUNT_MINI_BATCH)
        && !environment().explainSql(SQL).contains("UpdateFastStrategy")) {
      throw new IllegalStateException("Expected Flink's update-fast strategy");
    }
    String plan = NativePlanner.explain(environment(), SQL);
    if (EXPECT_NATIVE) {
      if (!plan.contains("NativeColumnarTopN") || !plan.contains("RowDataToArrow")
          || !plan.contains("ArrowToRowData")) {
        throw new IllegalStateException("Expected native variable Top-N and both transposes: " + plan);
      }
      if (COUNT_MINI_BATCH && (!plan.contains("NativeColumnarLocalGroupAggregate")
          || !plan.contains("NativeColumnarGroupAggregate"))) {
        throw new IllegalStateException("Expected both native COUNT aggregate phases: " + plan);
      }
    } else if (plan.contains("NativeColumnarTopN")) {
      throw new IllegalStateException("Expected the preceding stock Top-N route: " + plan);
    }
    double[][] times = new double[2][RUNS];
    for (int trial = 0; trial < WARMUP + RUNS; trial++) {
      for (int turn = 0; turn < 2; turn++) {
        int engine = (trial + turn) % 2;
        var table = environment();
        var scan = engine == 1 ? NativePlanner.install(table) : null;
        long start = System.nanoTime();
        table.executeSql(SQL).await();
        double seconds = (System.nanoTime() - start) / 1e9;
        if (scan != null && EXPECT_NATIVE && scan.substitutions() == 0)
          throw new IllegalStateException(scan.explainSummary());
        if (trial >= WARMUP) times[engine][trial - WARMUP] = seconds;
      }
    }
    double host = median(times[0]);
    double nativeTime = median(times[1]);
    System.out.printf(
        Locale.ROOT,
        "[variable-top-n] computed_partition=%s retracting=%s update_fast=%s changing_bound=%s"
            + " count_mini_batch=%s ttl_ms=%d rows=%d Flink=%.6fs Native=%.6fs ratio=%.3fx"
            + " host_trials=%s native_trials=%s%n",
        COMPUTED_PARTITION,
        RETRACTING,
        UPDATE_FAST || COUNT_MINI_BATCH,
        CHANGING_BOUND || COUNT_MINI_BATCH,
        COUNT_MINI_BATCH,
        TTL_MILLIS,
        ROWS,
        host,
        nativeTime,
        host / nativeTime,
        Arrays.toString(times[0]),
        Arrays.toString(times[1]));
  }

  private static double median(double[] values) {
    double[] sorted = values.clone();
    Arrays.sort(sorted);
    return sorted[sorted.length / 2];
  }

  private static TableEnvironment environment() {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    if (COUNT_MINI_BATCH) {
      table.getConfig().set("table.optimizer.agg-phase-strategy", "TWO_PHASE");
      table.getConfig().set("table.exec.mini-batch.enabled", "true");
      table.getConfig().set("table.exec.mini-batch.allow-latency", "3600 s");
      table.getConfig().set("table.exec.mini-batch.size", "128");
    }
    if (TIED_ROCKS) {
      table.getConfig().set("state.backend.type",
          tech.streamfusion.state.RocksDBNativeStateBackendFactory.class.getName());
    }
    if (TTL_MILLIS > 0) {
      table.getConfig().setIdleStateRetention(java.time.Duration.ofMillis(TTL_MILLIS));
    }
    var input =
        env.fromSequence(0, ROWS - 1)
            .map(
                i -> {
                  if (COUNT_MINI_BATCH) return Row.of(1 + i % SOURCE_KEYS, i);
                  if (UPDATE_FAST) return Row.of(i % SOURCE_KEYS, (i / 4096) % 16);
                  if (!RETRACTING) return Row.of(i % SOURCE_KEYS, i);
                  long cycle = i / 16384;
                  return Row.ofKind(
                      cycle % 2 == 0 ? RowKind.INSERT : RowKind.DELETE,
                      i % SOURCE_KEYS,
                      (cycle / 2) * 16384 + i % 16384);
                })
            .returns(Types.ROW_NAMED(new String[] {"k", "v"}, Types.LONG, Types.LONG));
    var schema =
        org.apache.flink.table.api.Schema.newBuilder()
            .column("k", org.apache.flink.table.api.DataTypes.BIGINT().notNull())
            .column("v", org.apache.flink.table.api.DataTypes.BIGINT())
            .build();
    table.createTemporaryView(
        "src",
        RETRACTING
            ? table.fromChangelogStream(input, schema)
            : table.fromDataStream(input, schema));
    table.executeSql(
        "CREATE TABLE sink (k BIGINT, v BIGINT, rn BIGINT) WITH ('connector' = 'blackhole')");
    return table;
  }
}
