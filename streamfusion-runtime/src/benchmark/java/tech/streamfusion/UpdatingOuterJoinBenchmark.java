package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Locale;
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
class UpdatingOuterJoinBenchmark {
  private static final long ROWS = Long.getLong("outerJoin.rows", 8192);
  private static final int RUNS = Integer.getInteger("outerJoin.runs", 3);
  private static final int WARMUP = Integer.getInteger("outerJoin.warmup", 1);
  private static final int CHANGES = Integer.getInteger("outerJoin.changes", 256);

  @Test
  void compareStreamingRocksDbJobs() throws Exception {
    String requested = System.getProperty("outerJoin.engine", "both");
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      for (long keys : new long[] {1, Math.max(2, ROWS / 32), ROWS}) {
        for (int trial = 0; trial < WARMUP + RUNS; trial++) {
          for (int turn = 0; turn < 2; turn++) {
            boolean accelerated = (trial + turn) % 2 == 1;
            String engine = accelerated ? "native" : "flink";
            if (!requested.equals("both") && !requested.equals(engine)) continue;
            double seconds = execute(metrics, keys, accelerated);
            System.out.printf(Locale.ROOT, "OUTER_JOIN_JOB,%d,%d,%d,%s,%d,%.9f%n",
                ROWS, keys, CHANGES, engine, trial - WARMUP, seconds);
          }
        }
      }
    }
  }

  private static double execute(RecoveryExecutionMetrics metrics, long keys, boolean accelerated)
      throws Exception {
    var config = new Configuration();
    config.setString("state.backend.type", accelerated
        ? "tech.streamfusion.state.RocksDBNativeStateBackendFactory" : "rocksdb");
    config.setString("state.backend.rocksdb.memory.fixed-per-slot", "64 mb");
    var env = metrics.environment(config, 1, 0);
    var table = StreamTableEnvironment.create(env);
    var left = env.fromSequence(0, ROWS + 2 * CHANGES - 1)
        .map(i -> {
          boolean seed = i < ROWS;
          long index = seed ? i : (i - ROWS) / 2;
          boolean replace = !seed && (i - ROWS) % 2 == 1;
          RowKind kind = seed ? RowKind.INSERT
              : replace ? RowKind.UPDATE_AFTER : RowKind.UPDATE_BEFORE;
          long value = replace ? ROWS + index : index;
          return Row.ofKind(kind, index, index % keys, value, "x".repeat(128));
        })
        .returns(Types.ROW_NAMED(new String[] {"id", "k", "v", "payload"}, Types.LONG, Types.LONG,
            Types.LONG, Types.STRING));
    var leftSchema = Schema.newBuilder().column("id", DataTypes.BIGINT().notNull())
        .column("k", DataTypes.BIGINT()).column("v", DataTypes.BIGINT())
        .column("payload", DataTypes.STRING()).primaryKey("id");
    table.createTemporaryView("left_rows",
        table.fromChangelogStream(left, leftSchema.build(), ChangelogMode.all()));
    var right = env.fromSequence(0, keys - 1)
        .map(i -> Row.of(i, i * 3))
        .returns(Types.ROW_NAMED(new String[] {"k", "v"}, Types.LONG, Types.LONG));
    table.createTemporaryView("right_rows", right);
    if (accelerated) NativePlanner.install(table);
    String sql = "SELECT l.id, l.v, l.payload, r.v AS rv FROM left_rows l LEFT JOIN right_rows r "
        + "ON l." + (keys == ROWS ? "id" : "k") + " = r.k";
    var result = table.sqlQuery(sql);
    table.createTemporaryTable("sink",
        TableDescriptor.forConnector("blackhole")
            .schema(Schema.newBuilder().fromResolvedSchema(result.getResolvedSchema()).build()).build());
    long start = System.nanoTime();
    var job = table.executeSql("INSERT INTO sink " + sql);
    job.await();
    double duration = (System.nanoTime() - start) / 1e9;
    if (accelerated) {
      var jobId = job.getJobClient().orElseThrow().getJobID().toString();
      assertTrue(metrics.recordsIn(jobId, "NativeColumnarUpdatingJoin") > 0,
          metrics.nativeOperators()::toString);
    }
    return duration;
  }
}
