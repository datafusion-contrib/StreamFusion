package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class FlinkSplitDistinctWindowRecoveryTest {
  private static final LocalDateTime EPOCH = LocalDateTime.of(1970, 1, 1, 0, 0);

  @ParameterizedTest(name = "split DISTINCT {0} {1}, backend {2}")
  @CsvSource({
    "TUMBLE,ONE_PHASE,hashmap", "TUMBLE,TWO_PHASE,hashmap",
    "HOP,ONE_PHASE,hashmap", "HOP,TWO_PHASE,hashmap",
    "CUMULATE,ONE_PHASE,hashmap", "CUMULATE,TWO_PHASE,hashmap",
    "TUMBLE,ONE_PHASE,rocksdb", "TUMBLE,TWO_PHASE,rocksdb",
    "HOP,ONE_PHASE,rocksdb", "HOP,TWO_PHASE,rocksdb",
    "CUMULATE,ONE_PHASE,rocksdb", "CUMULATE,TWO_PHASE,rocksdb"
  })
  void resumesSplitWindowsAfterTwoCheckpoints(String shape, String phase, String backend) {
    List<Row> input = List.of(
        row(0, 1, 10, "a", 1L), row(1, 1, 10, "b", 2L),
        row(1, 2, null, null, null), row(6, 1, 20, "a", 3L),
        row(0, 1, 99, "late", 99L), row(6, 1, 20, "a", 4L),
        row(7, 1, 21, "a", 5L), row(8, 1, 21, "b", 6L),
        row(8, 2, null, null, null), row(11, 1, 20, "c", 7L),
        row(6, 1, 98, "late", 98L), row(11, 1, 20, "c", 8L),
        row(12, 2, null, null, null), row(15, 1, 20, "a", 9L));
    var type = Types.ROW_NAMED(
        new String[] {"ts", "k", "i", "s", "v"},
        Types.LOCAL_DATE_TIME, Types.INT, Types.INT, Types.STRING, Types.LONG);
    var schema = Schema.newBuilder().column("ts", DataTypes.TIMESTAMP(3))
        .column("k", DataTypes.INT()).column("i", DataTypes.INT())
        .column("s", DataTypes.STRING()).column("v", DataTypes.BIGINT())
        .watermark("ts", "SOURCE_WATERMARK()").build();
    String factory = backend.equals("rocksdb")
        ? "tech.streamfusion.state.RocksDBNativeStateBackendFactory" : backend;
    String intervals = shape.equals("TUMBLE") ? "INTERVAL '5' SECOND"
        : "INTERVAL '5' SECOND, INTERVAL '10' SECOND";
    String sql = "SELECT k, window_start, window_end, COUNT(DISTINCT i), COUNT(DISTINCT s), "
        + "COUNT(*), SUM(v) FROM TABLE(" + shape
        + "(TABLE recovery_input, DESCRIPTOR(ts), " + intervals + ")) "
        + "GROUP BY k, window_start, window_end";
    try (var recovery = new PortableSqlRecovery(factory, input, type, schema, false, 6, 10)
        .withWatermarks(Map.of(4, 4999L, 9, 9999L, 14, 59999L))
        .withExecutionMetrics()) {
      var runs = NativeFailureParity.runRecovery(
          () -> configure(recovery.uninterrupted(), phase),
          () -> configure(recovery.get(), phase), sql);
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(runs.host().resultTypes(), runs.nativeRun().resultTypes());
      assertTrue(runs.host().plan().contains("HASH_CODE"), runs.host().plan());
      if (phase.equals("TWO_PHASE")) {
        RecoveryExecutionMetrics.assertConsumed(
            recovery.nativeExecution(), "NativeColumnarLocalWindowAggregate");
        RecoveryExecutionMetrics.assertConsumed(
            recovery.nativeExecution(), "NativeColumnarGlobalWindowAggregate");
      } else {
        RecoveryExecutionMetrics.assertConsumed(
            recovery.nativeExecution(), "NativeColumnarWindowAggregate");
      }
      recovery.verifyRepeatedRecovery();
    }
  }

  private static TableEnvironment configure(TableEnvironment table, String phase) {
    table.getConfig().set("table.optimizer.agg-phase-strategy", phase);
    table.getConfig().set("table.optimizer.distinct-agg.split.enabled", "true");
    return table;
  }

  private static Row row(int seconds, int key, Integer number, String text, Long value) {
    return Row.of(EPOCH.plusSeconds(seconds), key, number, text, value);
  }
}
