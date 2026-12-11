package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;
import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.runtime.typeutils.ExternalTypeInfo;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.compat.FlinkTestSources;

class FlinkPercentileSqlHarnessTest {
  private static final org.apache.flink.table.types.DataType SOURCE_TYPE =
      ROW(
          FIELD("k", INT()),
          FIELD("v", BIGINT()),
          FIELD("d", DECIMAL(24, 19)),
          FIELD("frequency", INT()));
  private static final Schema SOURCE_SCHEMA =
      Schema.newBuilder().fromRowDataType(SOURCE_TYPE).build();

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "false | PERCENTILE(v, 0.5), PERCENTILE(d, 0.25, frequency)",
        "false | PERCENTILE(v, ARRAY[0.75, 0.0, 0.5, 1.0, 0.5], frequency)",
        "true | PERCENTILE(v, 0.5), PERCENTILE(d, 0.25, frequency)",
        "true | PERCENTILE(v, ARRAY[0.75, 0.0, 0.5, 1.0, 0.5], frequency)"
      })
  void groupedPercentilesMatchStockWithNullsAndFrequencies(boolean rocks, String aggregates)
      throws Exception {
    try (var metrics = new RecoveryExecutionMetrics()) {
      var runs =
          NativeFailureParity.run(
              () -> source(metrics, rocks), "SELECT k, " + aggregates + " FROM src GROUP BY k");
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertTrue(
          runs.nativeRun().plan().contains("NativeColumnarGroupAggregate"),
          runs.nativeRun().toString());
      RecoveryExecutionMetrics.assertConsumed(
          metrics.nativeOperators(), "NativeColumnarGroupAggregate");
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void checkpointRecoversScalarAndArrayPercentilesBeforeRetractions(boolean rocks) {
    try (var recovery =
        new PortableSqlRecovery(
                rocks ? "tech.streamfusion.state.RocksDBNativeStateBackendFactory" : "hashmap",
                input(),
                ExternalTypeInfo.<Row>of(SOURCE_TYPE),
                SOURCE_SCHEMA,
                true,
                2,
                7)
            .withExecutionMetrics()) {
      var runs =
          NativeFailureParity.runRecovery(
              recovery::uninterrupted,
              recovery::get,
              "SELECT k, PERCENTILE(d, 0.5), "
                  + "PERCENTILE(v, ARRAY[0.75, 0.25, 0.5], frequency) "
                  + "FROM recovery_input GROUP BY k");
      runs.assertSuccess(NativeFailureParity.Route.NATIVE);
      recovery.verifyRepeatedRecovery();
      RecoveryExecutionMetrics.assertConsumed(
          recovery.nativeExecution(), "NativeColumnarGroupAggregate");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"1.0 - 2.0", "1.0 + 2.0", "ARRAY[0.5, 1.25]"})
  void invalidPercentilesPreserveTheRuntimeFailure(String percentage) throws Exception {
    try (var metrics = new RecoveryExecutionMetrics()) {
      var runs =
          NativeFailureParity.run(
              () -> source(metrics, false),
              "SELECT k, PERCENTILE(v, " + percentage + ") FROM src GROUP BY k");
      runs.assertFailure(
          IllegalArgumentException.class,
          "Percentage of PERCENTILE should be between [0.0, 1.0]",
          NativeFailureParity.Phase.ROW_EVALUATION,
          NativeFailureParity.Route.NATIVE);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"NULL", "-0.25", "1.25"})
  void invalidLiteralPercentagesAreRejectedByThePlanner(String percentage) {
    try (var metrics = new RecoveryExecutionMetrics()) {
      var runs =
          NativeFailureParity.run(
              () -> source(metrics, false),
              "SELECT k, PERCENTILE(v, " + percentage + ") FROM src GROUP BY k");
      for (var outcome : List.of(runs.host(), runs.nativeRun())) {
        assertEquals(NativeFailureParity.Phase.PLANNING, outcome.phase(), outcome::toString);
        Class<? extends Throwable> expected =
            percentage.equals("NULL")
                ? org.apache.calcite.sql.validate.SqlValidatorException.class
                : org.apache.flink.table.api.ValidationException.class;
        assertInstanceOf(expected, outcome.rootCause());
      }
    }
  }

  private static TableEnvironment source(RecoveryExecutionMetrics metrics, boolean rocks) {
    var config = new Configuration();
    if (rocks) {
      config.setString(
          "state.backend.type", "tech.streamfusion.state.RocksDBNativeStateBackendFactory");
    }
    var env = metrics.environment(config, 1, 0);
    var table = StreamTableEnvironment.create(env);
    table.createTemporaryView(
        "src",
        table.fromChangelogStream(
            FlinkTestSources.fromData(env, input(), ExternalTypeInfo.<Row>of(SOURCE_TYPE)),
            SOURCE_SCHEMA));
    return table;
  }

  private static List<Row> input() {
    var scale = new BigDecimal("0.0000000000000000001");
    return List.of(
        Row.of(0, 1L, scale, 1),
        Row.of(0, 8L, BigDecimal.ONE.add(scale), 2),
        Row.of(0, 12L, BigDecimal.TEN, null),
        Row.of(0, 1L, scale, -1),
        Row.ofKind(RowKind.UPDATE_BEFORE, 0, 8L, BigDecimal.ONE.add(scale), 2),
        Row.ofKind(RowKind.UPDATE_AFTER, 0, 4L, BigDecimal.TEN, 3),
        Row.of(0, null, null, 3),
        Row.of(1, null, null, null),
        Row.of(2, Long.MAX_VALUE, BigDecimal.ZERO, 1),
        Row.of(2, Long.MIN_VALUE, BigDecimal.ZERO, 1),
        Row.ofKind(RowKind.DELETE, 2, Long.MAX_VALUE, BigDecimal.ZERO, 1));
  }
}
