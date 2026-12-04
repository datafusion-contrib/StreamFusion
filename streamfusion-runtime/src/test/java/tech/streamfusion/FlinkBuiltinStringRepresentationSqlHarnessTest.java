package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.functions.FunctionKind;
import org.apache.flink.table.functions.SpecializedFunction.SpecializedContext;
import org.apache.flink.table.module.Module;
import org.apache.flink.table.runtime.functions.table.BuiltInTableFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.InputTypeStrategies;
import org.apache.flink.table.types.inference.TypeStrategies;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.planner.NativePlanner;
import tech.streamfusion.state.RocksDBNativeStateBackendFactory;

class FlinkBuiltinStringRepresentationSqlHarnessTest {
  private static final BuiltInFunctionDefinition DEF = definition("COMPARE_TEXT", Compare.class);
  private static final BuiltInFunctionDefinition RAW = definition("RAW_KEY", RawKey.class);

  private static BuiltInFunctionDefinition definition(String name, Class<?> runtime) {
    return BuiltInFunctionDefinition.newBuilder()
          .name(name)
          .kind(FunctionKind.TABLE)
          .inputTypeStrategy(
              InputTypeStrategies.sequence(
                  InputTypeStrategies.logical(LogicalTypeFamily.CHARACTER_STRING),
                  InputTypeStrategies.logical(LogicalTypeFamily.CHARACTER_STRING)))
          .outputTypeStrategy(TypeStrategies.argument(0))
          .runtimeClass(runtime.getName())
          .build();
  }

  private static final String FROM =
      " FROM src s, LATERAL TABLE(COMPARE_TEXT(s.first_text, s.second_text)) t(v)";

  @Test
  void supplementaryAndBmpStringsRetainFlinkJavaOrdering() {
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      var comparison =
          NativeFailureParity.run(() -> environment(metrics), "SELECT s.id, t.v" + FROM);
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      // UTF-16 orders U+E000 above U+1F642. Their UTF-8 byte order is reversed.
      assertEquals(List.of(List.of("+I", 0, "1")), comparison.nativeRun().rows());
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeTableFunction");
    }
  }

  @Test
  void nativeFilterKeepsTheJavaStringCacheForTheBuiltin() {
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      String from = FROM.replace("src s", "(SELECT * FROM src WHERE CHAR_LENGTH(first_text) > 0) s");
      var comparison =
          NativeFailureParity.run(() -> environment(metrics), "SELECT s.id, t.v" + from);
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(List.of(List.of("+I", 0, "1")), comparison.nativeRun().rows());
      assertTrue(comparison.nativeRun().plan().contains("NativeFilter")
          || comparison.nativeRun().plan().contains("NativeCalc"), comparison::toString);
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeTableFunction");
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void filteredDatagenKeepsItsBuiltinAfterCompiledPlanReload(boolean grouped) throws Exception {
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      var table = NativePlannerTestEnvironment.create(metrics.environment(configuration(), 1, 0));
      loadBuiltin(table);
      table.executeSql("CREATE TABLE generated_src (content STRING) WITH ("
          + "'connector' = 'datagen', 'number-of-rows' = '8', 'fields.content.length' = '32')");
      table.executeSql("CREATE TABLE output_table (token STRING"
          + (grouped ? ", n BIGINT" : "") + ") WITH ('connector' = 'blackhole')");
      table.getConfig().set("table.optimizer.agg-phase-strategy", "ONE_PHASE");
      var scan = NativePlanner.install(table);
      String select = "SELECT t.v" + (grouped ? ", COUNT(*)" : "") + " FROM "
          + "(SELECT content FROM generated_src WHERE CHAR_LENGTH(content) > 1) s, "
          + "LATERAL TABLE(COMPARE_TEXT(s.content, '|')) t(v)"
          + (grouped ? " GROUP BY t.v" : "");
      String sqlPlan = table.explainSql(select);
      assertTrue(sqlPlan.contains("NativeTableFunction"), sqlPlan);
      assertTrue(scan.fallbackReasons().isEmpty(), scan.explainSummary());
      String portable = table.compilePlanSql("INSERT INTO output_table " + select).asJsonString();
      assertTrue(portable.contains("stream-exec-correlate"), portable);
      var reloaded = table.loadPlan(PlanReference.fromJsonString(portable));
      String explain = reloaded.explain();
      assertTrue(explain.contains("NativeTableFunction"), explain);
      assertTrue(explain.contains("NativeCalc"), explain);
      var submitted = reloaded.execute();
      submitted.await();
      String jobId = submitted.getJobClient().orElseThrow().getJobID().toString();
      assertEquals(8L, metrics.recordsIn(jobId, "NativeTableFunction"));
      assertTrue(metrics.recordsIn(jobId, "NativeCalc") >= 8, metrics.nativeOperators()::toString);
      if (grouped) {
        RecoveryExecutionMetrics.assertConsumed(
            metrics.nativeOperators(), "NativeColumnarGroupAggregate");
      }
    }
  }

  @Test
  void reloadedCumulativeWindowConsumesTheBuiltinResult() throws Exception {
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      var table = NativePlannerTestEnvironment.create(metrics.environment(configuration(), 1, 0));
      loadBuiltin(table);
      table.getConfig().set("table.optimizer.agg-phase-strategy", "ONE_PHASE");
      table.executeSql("CREATE TABLE timed_source (ms BIGINT, "
          + "rt AS TO_TIMESTAMP_LTZ(ms, 3), WATERMARK FOR rt AS rt) WITH ("
          + "'connector' = 'datagen', 'fields.ms.kind' = 'sequence', "
          + "'fields.ms.start' = '1', 'fields.ms.end' = '8')");
      table.executeSql(
          "CREATE TABLE output_table (token STRING, n BIGINT) WITH ('connector' = 'blackhole')");
      String sql = "INSERT INTO output_table "
          + "WITH split AS (SELECT rt, v FROM timed_source, LATERAL TABLE(RAW_KEY('a', '|')) t(v)) "
          + "SELECT v, COUNT(*) FROM TABLE(CUMULATE(TABLE split, DESCRIPTOR(rt), "
          + "INTERVAL '2' SECOND, INTERVAL '10' SECOND)) GROUP BY v, window_start, window_end";
      String portable = table.compilePlanSql(sql).asJsonString();
      var reloaded = table.loadPlan(PlanReference.fromJsonString(portable));
      String explain = reloaded.explain();
      assertTrue(explain.contains("NativeTableFunction"), explain);
      assertTrue(explain.contains("NativeColumnarWindowAggregate"), explain);
      reloaded.execute().await();
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeTableFunction");
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeColumnarWindowAggregate");
    }
  }

  @Test
  void groupedCountConsumesTheBuiltinResult() {
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      var comparison =
          NativeFailureParity.run(
              () -> environment(metrics), "SELECT t.v, COUNT(*)" + FROM + " GROUP BY t.v");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(List.of(List.of("+I", "1", 1L)), comparison.nativeRun().rows());
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeTableFunction");
      RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeColumnarGroupAggregate");
    }
  }

  @Test
  void unverifiedAggregateReportsTheMissingConsumerContract() {
    try (var metrics = RecoveryExecutionMetrics.countersOnly()) {
      var comparison =
          NativeFailureParity.run(
              () -> environment(metrics), "SELECT t.v, MIN(t.v)" + FROM + " GROUP BY t.v");
      comparison.assertSuccess(NativeFailureParity.Route.FALLBACK);
      assertTrue(
          comparison.nativeRun().fallbackReasons().stream()
              .anyMatch(reason -> reason.contains("COMPARE_TEXT has no verified StringData transport")),
          comparison::toString);
    }
  }

  @Test
  void rawStringGroupingKeepsIndependentKeysThroughRetractionsAndRecovery() {
    var input = new ArrayList<Row>();
    for (String key : new String[] {"a", "b", null, "中", "🙂", "", "a", "b", "a", "b"}) {
      input.add(Row.of(key));
    }
    for (int i = 0; i < 6; i++) {
      input.add(Row.ofKind(RowKind.DELETE, input.get(i).getField(0)));
    }
    var schema = Schema.newBuilder().column("s", DataTypes.STRING()).build();
    try (var recovery =
        new PortableSqlRecovery(
            RocksDBNativeStateBackendFactory.class.getName(), input,
            Types.ROW_NAMED(new String[] {"s"}, Types.STRING), schema, true, 5, 12)
            .withExecutionMetrics()) {
      var comparison =
          NativeFailureParity.runRecovery(
              () -> configureBuiltin(recovery.uninterrupted()),
              () -> configureBuiltin(recovery.get()),
              "SELECT v, COUNT(*) FROM recovery_input, "
                  + "LATERAL TABLE(RAW_KEY(s, '|')) t(v) GROUP BY v");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(comparison.host().resultTypes(), comparison.nativeRun().resultTypes());
      recovery.verifyRepeatedRecovery();
      RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), "NativeTableFunction");
      RecoveryExecutionMetrics.assertConsumed(
          recovery.nativeExecution(), "NativeColumnarGroupAggregate");
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cumulativeWindowsKeepRawStringKeysThroughLateRowsAndRecovery(boolean rocks) {
    var input = new ArrayList<Row>();
    for (int i = 0; i < 20; i++) {
      String key = i % 3 == 0 ? "a" : i % 3 == 1 ? "b" : null;
      input.add(Row.of(key, Instant.ofEpochMilli(i >= 16 ? 100 : i * 500L)));
    }
    var schema =
        Schema.newBuilder()
            .column("s", DataTypes.STRING())
            .column("rt", DataTypes.TIMESTAMP_LTZ(3))
            .watermark("rt", "SOURCE_WATERMARK()")
            .build();
    try (var recovery =
        new PortableSqlRecovery(
            rocks ? RocksDBNativeStateBackendFactory.class.getName() : "hashmap", input,
            Types.ROW_NAMED(new String[] {"s", "rt"}, Types.STRING, Types.INSTANT),
            schema, false, 6, 12)
            .withExecutionMetrics()
            .withWatermarks(Map.of(16, 29_999L, 20, 59_999L))) {
      var comparison =
          NativeFailureParity.runRecovery(
              () -> configureBuiltin(recovery.uninterrupted()),
              () -> configureBuiltin(recovery.get()),
              "WITH split AS (SELECT rt, v FROM recovery_input, "
                  + "LATERAL TABLE(RAW_KEY(s, '|')) t(v)) "
                  + "SELECT v, COUNT(*), window_start, window_end FROM TABLE("
                  + "CUMULATE(TABLE split, DESCRIPTOR(rt), INTERVAL '2' SECOND, INTERVAL '10' SECOND)) "
                  + "GROUP BY v, window_start, window_end");
      comparison.assertSuccess(NativeFailureParity.Route.NATIVE);
      assertEquals(comparison.host().resultTypes(), comparison.nativeRun().resultTypes());
      recovery.verifyRepeatedRecovery();
      RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), "NativeTableFunction");
      RecoveryExecutionMetrics.assertConsumed(recovery.nativeExecution(), "NativeColumnarWindowAgg");
    }
  }

  private static TableEnvironment configureBuiltin(TableEnvironment table) {
    loadBuiltin(table);
    table.getConfig().set("streamfusion.transpose.batchRows", "2");
    return table;
  }

  private static Configuration configuration() {
    var config = new Configuration();
    config.set(StateBackendOptions.STATE_BACKEND, RocksDBNativeStateBackendFactory.class.getName());
    return config;
  }

  private static StreamTableEnvironment environment(RecoveryExecutionMetrics metrics) {
    var env = metrics.environment(configuration(), 1, 0);
    env.getConfig().enableObjectReuse();
    var table = StreamTableEnvironment.create(env);
    table.getConfig().set("table.optimizer.agg-phase-strategy", "ONE_PHASE");
    table.createTemporaryView(
        "src",
        env.fromElements(Row.of(0, "\uE000", "🙂"))
            .returns(
                Types.ROW_NAMED(
                    new String[] {"id", "first_text", "second_text"},
                    Types.INT,
                    Types.STRING,
                    Types.STRING)));
    loadBuiltin(table);
    return table;
  }

  private static void loadBuiltin(TableEnvironment table) {
    table.loadModule(
        "compare_text",
        new Module() {
          @Override
          public Set<String> listFunctions() {
            return Set.of(DEF.getName(), RAW.getName());
          }

          @Override
          public Optional<FunctionDefinition> getFunctionDefinition(String name) {
            if (DEF.getName().equalsIgnoreCase(name)) return Optional.of(DEF);
            return RAW.getName().equalsIgnoreCase(name) ? Optional.of(RAW) : Optional.empty();
          }
        });
    table.useModules("compare_text", "core");
  }

  public static class Compare extends BuiltInTableFunction<StringData> {
    public Compare(SpecializedContext context) {
      super(DEF, context);
    }

    @Override
    public DataType getOutputDataType() {
      return getArgumentDataTypes().get(0);
    }

    public void eval(StringData first, StringData second) {
      collect(StringData.fromString(Integer.toString(Integer.signum(first.compareTo(second)))));
    }
  }
  public static class RawKey extends BuiltInTableFunction<StringData> {
    public RawKey(SpecializedContext context) {
      super(RAW, context);
    }

    @Override
    public DataType getOutputDataType() {
      return getArgumentDataTypes().get(0);
    }

    public void eval(StringData first, StringData ignored) {
      if (first == null) {
        collect(null);
      } else if ("a".equals(first.toString())) {
        collect(BinaryStringData.fromBytes(new byte[] {(byte) 0x80}));
      } else if ("b".equals(first.toString())) {
        collect(BinaryStringData.fromBytes(new byte[] {(byte) 0x81}));
      } else {
        collect(first);
      }
    }
  }

}
