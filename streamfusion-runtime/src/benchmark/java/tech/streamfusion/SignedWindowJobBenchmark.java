package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import tech.streamfusion.planner.NativePlanner;

@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class SignedWindowJobBenchmark {
  private static final long ROWS = Long.getLong("signedWindow.rows", 32_768);
  private static final int RUNS = Integer.getInteger("signedWindow.runs", 3);
  private static final int WARMUP = Integer.getInteger("signedWindow.warmup", 1);

  @Test
  void compareStreamingRocksDbJobs() throws Exception {
    var requested = System.getProperty("signedWindow.engine", "both");
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      for (String phase : new String[] {"ONE_PHASE", "TWO_PHASE"}) {
        for (int trial = 0; trial < WARMUP + RUNS; trial++) {
          for (int turn = 0; turn < 2; turn++) {
            boolean accelerated = (trial + turn) % 2 == 1;
            String engine = accelerated ? "native" : "flink";
            if (!requested.equals("both") && !requested.equals(engine)) continue;
            double seconds = execute(metrics, phase, accelerated);
            System.out.printf(Locale.ROOT, "SIGNED_WINDOW_JOB,%d,%s,%s,%d,%.9f%n",
                ROWS, phase, engine, trial - WARMUP, seconds);
          }
        }
      }
    }
  }

  private static double execute(RecoveryExecutionMetrics metrics, String phase, boolean accelerated)
      throws Exception {
    var config = new Configuration();
    config.setString("state.backend.type", accelerated
        ? "tech.streamfusion.state.RocksDBNativeStateBackendFactory" : "rocksdb");
    config.setString("state.backend.rocksdb.memory.fixed-per-slot", "64 mb");
    var env = metrics.environment(config, 1, 0);
    var table = StreamTableEnvironment.create(env);
    table.getConfig().set("table.optimizer.agg-phase-strategy", phase);
    var changes = env.fromSequence(0, ROWS * 3 - 1)
        .map(i -> {
          long row = i / 3;
          long step = i % 3;
          RowKind kind = step == 0 ? RowKind.INSERT
              : step == 1 ? RowKind.UPDATE_BEFORE : RowKind.UPDATE_AFTER;
          long value = step == 2 ? (row % 128 + 1) : row % 128;
          return Row.ofKind(kind, (int) (row % 64), value,
              Instant.ofEpochMilli(row * 12));
        })
        .returns(Types.ROW_NAMED(new String[] {"k", "v", "rt"}, Types.INT, Types.LONG,
            Types.INSTANT))
        .assignTimestampsAndWatermarks(
            WatermarkStrategy.<Row>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                .withTimestampAssigner((row, previous) ->
                    ((Instant) row.getField(2)).toEpochMilli()));
    var schema = Schema.newBuilder().column("k", DataTypes.INT())
        .column("v", DataTypes.BIGINT()).column("rt", DataTypes.TIMESTAMP_LTZ(3))
        .watermark("rt", "SOURCE_WATERMARK()").build();
    table.createTemporaryView("changes",
        table.fromChangelogStream(changes, schema, ChangelogMode.all()));
    if (accelerated) NativePlanner.install(table);
    String sql = "SELECT k, window_start, window_end, MIN(v), MAX(v) FILTER (WHERE v > 9), "
        + "COUNT(DISTINCT v) FROM TABLE(HOP(TABLE changes, DESCRIPTOR(rt), INTERVAL '5' SECOND, "
        + "INTERVAL '10' SECOND)) GROUP BY k, window_start, window_end";
    var result = table.sqlQuery(sql);
    table.createTemporaryTable("sink",
        TableDescriptor.forConnector("blackhole")
            .schema(Schema.newBuilder().fromResolvedSchema(result.getResolvedSchema()).build()).build());
    long start = System.nanoTime();
    var job = table.executeSql("INSERT INTO sink " + sql);
    job.await();
    double duration = (System.nanoTime() - start) / 1e9;
    if (accelerated && Boolean.parseBoolean(System.getProperty("signedWindow.expectNative", "true"))) {
      var jobId = job.getJobClient().orElseThrow().getJobID().toString();
      if (phase.equals("ONE_PHASE")) {
        assertTrue(metrics.recordsIn(jobId, "NativeColumnarWindowAggExecNode") > 0,
            metrics.nativeOperators()::toString);
      } else {
        assertTrue(metrics.recordsIn(jobId, "NativeColumnarLocalWindowAggExecNode") > 0,
            metrics.nativeOperators()::toString);
        assertTrue(metrics.recordsIn(jobId, "NativeColumnarGlobalWindowAggExecNode") > 0,
            metrics.nativeOperators()::toString);
      }
    }
    return duration;
  }
}
