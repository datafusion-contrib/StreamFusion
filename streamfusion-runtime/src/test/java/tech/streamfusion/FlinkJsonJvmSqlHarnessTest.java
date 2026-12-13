package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static tech.streamfusion.compat.FlinkTestSources.fromData;

import java.util.ArrayList;
import java.util.List;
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
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkJsonJvmSqlHarnessTest {
  @ParameterizedTest
  @ValueSource(
      strings = {
        "JSON_VALUE(s, p DEFAULT 'empty' ON EMPTY DEFAULT 'error' ON ERROR)",
        "JSON_VALUE(s, p)",
        "JSON_QUERY(s, p)",
        "JSON_QUERY(s, p WITH CONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR)",
        "JSON_QUERY(s, p WITH UNCONDITIONAL ARRAY WRAPPER EMPTY OBJECT ON EMPTY EMPTY ARRAY ON"
            + " ERROR)"
      })
  void dynamicPathsUseReleasedFlinkForSelectionAndErrors(String expression) throws Exception {
    if (expression.startsWith("JSON_QUERY")
        && !tech.streamfusion.compat.FlinkTestCapabilities.DYNAMIC_JSON_QUERY) {
      NativeFailureParity.run(
              FlinkJsonJvmSqlHarnessTest::dynamicPaths, "SELECT id, " + expression + " FROM inputs")
          .assertFailure(
              org.apache.flink.table.planner.codegen.CodeGenException.class,
              "Unsupported call: JSON_QUERY",
              NativeFailureParity.Phase.PLANNING,
              NativeFailureParity.Route.FALLBACK);
      return;
    }
    NativeParity.assertParity(
        FlinkJsonJvmSqlHarnessTest::dynamicPaths, "SELECT id, " + expression + " FROM inputs");
  }

  @Test
  void definiteRuntimeValuePathsUseNativeCalcWithAGeneratedFallback() throws Exception {
    String sql = "SELECT id, JSON_VALUE(s, p NULL ON EMPTY NULL ON ERROR) FROM inputs";
    var plan = tech.streamfusion.planner.NativePlanner.explain(definiteRuntimePaths(), sql);
    assertTrue(plan.contains("nativeFunctions=[JSON_VALUE]"), plan);
    assertTrue(plan.contains("jvmFunctions=[JSON_VALUE]"), plan);
    NativeFailureParity.run(FlinkJsonJvmSqlHarnessTest::definiteRuntimePaths, sql)
        .assertSuccess(NativeFailureParity.Route.NATIVE);
  }

  @Test
  void runtimeValueLengthAndSizeMatchReleasedScalarResults() throws Exception {
    String sql = "SELECT id, JSON_VALUE(s, p) FROM inputs";
    var plan = tech.streamfusion.planner.NativePlanner.explain(runtimeValueSizePaths(), sql);
    assertTrue(plan.contains("nativeFunctions=[JSON_VALUE]"), plan);
    assertTrue(plan.contains("jvmFunctions=[JSON_VALUE]"), plan);
    NativeFailureParity.run(FlinkJsonJvmSqlHarnessTest::runtimeValueSizePaths, sql)
        .assertSuccess(NativeFailureParity.Route.NATIVE);
  }

  @Test
  void definiteRuntimeQueryPathsUseNativeCalcWithAGeneratedFallback() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        tech.streamfusion.compat.FlinkTestCapabilities.DYNAMIC_JSON_QUERY);
    String sql = "SELECT id, JSON_QUERY(s, p) FROM inputs";
    var plan = tech.streamfusion.planner.NativePlanner.explain(definiteRuntimePaths(), sql);
    assertTrue(plan.contains("nativeFunctions=[JSON_QUERY]"), plan);
    assertTrue(plan.contains("jvmFunctions=[JSON_QUERY]"), plan);
    NativeFailureParity.run(FlinkJsonJvmSqlHarnessTest::definiteRuntimePaths, sql)
        .assertSuccess(NativeFailureParity.Route.NATIVE);
  }

  @Test
  void runtimeQueryNumericFiltersPreservePathModeAndEmptyResults() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        tech.streamfusion.compat.FlinkTestCapabilities.DYNAMIC_JSON_QUERY);
    String sql = "SELECT id, JSON_QUERY(s, p) FROM inputs";
    var plan = tech.streamfusion.planner.NativePlanner.explain(numericRuntimePaths(), sql);
    assertTrue(plan.contains("nativeFunctions=[JSON_QUERY]"), plan);
    assertTrue(plan.contains("jvmFunctions=[JSON_QUERY]"), plan);
    NativeFailureParity.run(FlinkJsonJvmSqlHarnessTest::numericRuntimePaths, sql)
        .assertSuccess(NativeFailureParity.Route.NATIVE);
  }

  @Test
  void runtimeQueryTerminalSelectorsPreservePathModeAndEmptyResults() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        tech.streamfusion.compat.FlinkTestCapabilities.DYNAMIC_JSON_QUERY);
    String sql = "SELECT id, JSON_QUERY(s, p) FROM inputs";
    var plan = tech.streamfusion.planner.NativePlanner.explain(terminalRuntimePaths(), sql);
    assertTrue(plan.contains("nativeFunctions=[JSON_QUERY]"), plan);
    assertTrue(plan.contains("jvmFunctions=[JSON_QUERY]"), plan);
    NativeFailureParity.run(FlinkJsonJvmSqlHarnessTest::terminalRuntimePaths, sql)
        .assertSuccess(NativeFailureParity.Route.NATIVE);
  }

  @Test
  void runtimeAndStaticReadersKeepTheirSharedEvaluationSchedule() throws Exception {
    String sql = "SELECT id, JSON_VALUE(s,p), JSON_VALUE(s,'$.b') FROM inputs";
    if (!tech.streamfusion.compat.JsonRuntimeCompat.LEGACY_SQL_JSON) {
      var plan = tech.streamfusion.planner.NativePlanner.explain(definiteRuntimePaths(), sql);
      assertTrue(plan.contains("jsonEvaluation=[JVM]"), plan);
    }
    NativeParity.assertParity(FlinkJsonJvmSqlHarnessTest::definiteRuntimePaths, sql);
  }

  @Test
  void dynamicPathsAlsoRunInsidePredicates() throws Exception {
    NativeParity.assertParity(
        FlinkJsonJvmSqlHarnessTest::dynamicPaths,
        "SELECT id FROM inputs WHERE JSON_VALUE(s, p DEFAULT 'missing' ON EMPTY DEFAULT 'missing'"
            + " ON ERROR) = 'missing'");
  }

  @Test
  void unsupportedDynamicExistsKeepsTheHostPlanningFailure() {
    NativeFailureParity.run(
            FlinkJsonJvmSqlHarnessTest::dynamicPaths,
            "SELECT JSON_EXISTS(s, p UNKNOWN ON ERROR) FROM inputs")
        .assertFailure(
            org.apache.flink.table.planner.codegen.CodeGenException.class,
            "Unsupported call: JSON_EXISTS",
            NativeFailureParity.Phase.PLANNING,
            NativeFailureParity.Route.FALLBACK);
  }

  @Test
  void filteredChangelogRowsKeepTheirKindsAndSkipInvalidProjections() throws Exception {
    NativeParity.assertOrderedKindedParity(
        () -> {
          var env = StreamExecutionEnvironment.getExecutionEnvironment();
          env.setParallelism(1);
          var table = StreamTableEnvironment.create(env);
          var source =
              fromData(
                  env,
                  List.of(
                      Row.ofKind(RowKind.INSERT, 1, "{\"n\":1}"),
                      Row.ofKind(RowKind.INSERT, 0, "invalid"),
                      Row.ofKind(RowKind.UPDATE_BEFORE, 1, "{\"n\":1}"),
                      Row.ofKind(RowKind.UPDATE_AFTER, 2, "{\"n\":2}"),
                      Row.ofKind(RowKind.DELETE, 0, "invalid"),
                      Row.ofKind(RowKind.DELETE, 2, "{\"n\":2}")),
                  Types.ROW_NAMED(new String[] {"id", "s"}, Types.INT, Types.STRING));
          table.createTemporaryView(
              "inputs",
              table.fromChangelogStream(
                  source,
                  Schema.newBuilder()
                      .column("id", DataTypes.INT())
                      .column("s", DataTypes.STRING())
                      .build()));
          return table;
        },
        "SELECT id, JSON_VALUE(s, '$.n' RETURNING INTEGER ERROR ON ERROR), JSON_OBJECT('n' VALUE"
            + " id) FROM inputs WHERE id <> 0 AND JSON_EXISTS(s, '$.n' ERROR ON ERROR)");
  }

  @Test
  void generatedJsonResultsComposeWithNativeAggregation() throws Exception {
    NativeParity.assertParity(
        FlinkJsonJvmSqlHarnessTest::dynamicPaths,
        "SELECT JSON_EXISTS(s, '$.a'), COUNT(*) FROM inputs GROUP BY JSON_EXISTS(s, '$.a')");
  }

  @Test
  void planIdentifiesTheJvmEvaluatorInsideNativeCalc() {
    String plan =
        tech.streamfusion.planner.NativePlanner.explain(
            dynamicPaths(), "SELECT JSON_QUERY(s, '$.a[0:2].z') FROM inputs");
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("NativeCalc"), plan);
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("jsonEvaluation=[JVM]"), plan);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "JSON_VALUE(s, '$.a')",
        "JSON_EXISTS(s, '$.a')",
        "s IS JSON VALUE",
        "JSON_QUOTE(s)",
        "JSON_UNQUOTE(s)",
        "JSON_STRING(s)",
        "JSON_OBJECT('a' VALUE s)"
      })
  void verifiedFastPathsKeepTheirNativeEvaluator(String expression) throws Exception {
    tech.streamfusion.compat.FlinkTestCapabilities.requireJsonFunctions(expression);
    String sql = "SELECT " + expression + " FROM inputs";
    String plan = tech.streamfusion.planner.NativePlanner.explain(dynamicPaths(), sql);
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("NativeCalc"), plan);
    boolean parser =
        expression.startsWith("JSON_VALUE")
            || expression.startsWith("JSON_EXISTS")
            || expression.contains("IS JSON");
    assertEquals(
        parser && !tech.streamfusion.operator.NativeJsonRuntime.available(),
        plan.contains("jsonEvaluation=[JVM]"),
        plan);
    NativeParity.assertParity(FlinkJsonJvmSqlHarnessTest::dynamicPaths, sql);
  }

  @Test
  void simpleJsonPredicateKeepsTheNativeFilter() throws Exception {
    String sql = "SELECT id FROM inputs WHERE JSON_EXISTS(s, '$.a')";
    String plan = tech.streamfusion.planner.NativePlanner.explain(dynamicPaths(), sql);
    if (tech.streamfusion.operator.NativeJsonRuntime.available()) {
      assertTrue(plan.contains("NativeFilter"), plan);
    } else {
      assertTrue(plan.contains("NativeCalc") && plan.contains("jsonEvaluation=[JVM]"), plan);
    }
    NativeParity.assertParity(FlinkJsonJvmSqlHarnessTest::dynamicPaths, sql);
  }

  @Test
  void arrayInputUsesTheGeneratedBatchBridge() throws Exception {
    NativeParity.assertParity(
        () -> {
          var env = StreamExecutionEnvironment.getExecutionEnvironment();
          env.setParallelism(1);
          var table = StreamTableEnvironment.create(env);
          table.createTemporaryView(
              "inputs",
              fromData(
                  env,
                  List.of(Row.of((Object) new String[] {"value", null})),
                  Types.ROW_NAMED(new String[] {"a"}, Types.OBJECT_ARRAY(Types.STRING))));
          return table;
        },
        "SELECT JSON_STRING(a) FROM inputs");
  }

  @Test
  void queryStringsCannotLoseIdentityBeforeGrouping() throws Exception {
    NativeParity.assertFallbackReasonContains(
        FlinkJsonJvmSqlHarnessTest::dynamicPaths,
        "SELECT JSON_QUERY(s, '$.a'), COUNT(*) FROM inputs GROUP BY JSON_QUERY(s, '$.a')",
        "JSON string identity requires a final projection");
  }

  @Test
  void mixedJsonCalcExecutesAcrossBatchesAndFiltersBeforeEvaluation() throws Exception {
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
      var env = new TestStreamEnvironment(cluster.getMiniCluster(), 1);
      var table = StreamTableEnvironment.create(env);
      table.createTemporaryView(
          "inputs",
          env.fromSequence(0, 5002)
              .map(
                  id ->
                      Row.of(
                          id,
                          id % 3 == 0 ? "invalid" : "{\"a\":[1,2,3],\"n\":" + id + "}",
                          new String[] {id.toString(), null},
                          java.util.Map.of("id", new String[] {id.toString(), null})))
              .returns(
                  Types.ROW_NAMED(
                      new String[] {"id", "s", "a", "m"},
                      Types.LONG,
                      Types.STRING,
                      Types.OBJECT_ARRAY(Types.STRING),
                      Types.MAP(Types.STRING, Types.OBJECT_ARRAY(Types.STRING)))),
          org.apache.flink.table.api.Schema.newBuilder()
              .column("id", org.apache.flink.table.api.DataTypes.BIGINT())
              .column("s", org.apache.flink.table.api.DataTypes.STRING())
              .column(
                  "a",
                  org.apache.flink.table.api.DataTypes.ARRAY(
                      org.apache.flink.table.api.DataTypes.STRING()))
              .column(
                  "m",
                  org.apache.flink.table.api.DataTypes.MAP(
                      org.apache.flink.table.api.DataTypes.STRING().notNull(),
                      org.apache.flink.table.api.DataTypes.ARRAY(
                          org.apache.flink.table.api.DataTypes.STRING())))
              .build());
      String sql =
          "SELECT id, JSON_QUERY(s, '$.a[0:2]' ERROR ON ERROR), JSON_VALUE(s, '$.n' ERROR ON"
              + " ERROR), JSON_STRING(a), a, JSON_STRING(m), m FROM inputs WHERE MOD(id, 3) <> 0";
      var scan = tech.streamfusion.planner.NativePlanner.install(table);
      assertTrue(table.explainSql(sql).contains("jsonEvaluation=[JVM]"));
      var result = table.executeSql(sql);
      try (var rows = result.collect()) {
        for (long id = 0; id < 5003; id++) {
          if (id % 3 != 0)
            assertEquals(
                NativeParity.comparableValue(
                    Row.of(
                        id,
                        "[1,2]",
                        Long.toString(id),
                        "[\"" + id + "\",null]",
                        new String[] {Long.toString(id), null},
                        "{\"id\":[\"" + id + "\",null]}",
                        java.util.Map.of("id", new String[] {Long.toString(id), null}))),
                NativeParity.comparableValue(rows.next()));
        }
        org.junit.jupiter.api.Assertions.assertFalse(rows.hasNext());
      }
      assertTrue(scan.fallbackReasons().isEmpty(), scan.explainSummary());
      var groups =
          reporter.findOperatorMetricGroups(
              result.getJobClient().orElseThrow().getJobID(), "(?i)NativeCalc\\(");
      assertEquals(1, groups.size());
      var metrics = reporter.getMetricsByGroup(groups.iterator().next());
      assertEquals(5003, ((Counter) metrics.get("numRecordsIn")).getCount());
      assertEquals(3335, ((Counter) metrics.get("numRecordsOut")).getCount());
    } finally {
      cluster.after();
    }
  }

  private static TableEnvironment definiteRuntimePaths() {
    return dynamicPaths(null, "$", "$.a", "$.a[0]", "$.a[-1]", "$.a[0].x", "$.b", "$[2]");
  }

  private static TableEnvironment numericRuntimePaths() {
    return dynamicPaths(null, "$.a[?(@.x > 0)]", "$.a[?(@.x <= -1)]", "$.a[?(@.x>=1)]",
        "$.a[?(@.x<0)]", "$.a");
  }

  private static TableEnvironment runtimeValueSizePaths() {
    return dynamicPaths(null, "$.length()", "$.a.length()", "$.a.size()", "$.a[0].size()",
        "$.x.size()", "$.a[*].x", "$.a[0,1].x", "$['a'][0][\"x\"]");
  }

  private static TableEnvironment terminalRuntimePaths() {
    return dynamicPaths(null, "$.a[*]", "$.a[0,2,-1]", "$.a[-2:]", "$.a[*].x", "$.a..x",
        "$.a..*", "$.a[?(@.x)]", "$.a[?(@.x==1)].x",
        "$.a[?(@.x!=-1)].t", "$.a[?(@.x)].t", "$.a['a', 'x']", "$.a[\"a\",\"a\",\"missing\"]",
        "$.a.length()", "$.a.size()");
  }

  private static TableEnvironment dynamicPaths() {
    return dynamicPaths(
        null, "$", "$.a", "$.a[0,2,-1]", "$.a[0,0]", "$.a[:2]", "$.a[-2:]", "$..a",
        "$['a','b']", "$.a[?(@.x > 0)].x", "$.a.length()", "$.a[0:2:3]", "$['\\uGGGG']",
        "invalid");
  }

  private static TableEnvironment dynamicPaths(String... paths) {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    var rows = new ArrayList<Row>();
    for (String path : paths) {
      for (String mode : new String[] {"strict ", "lax "}) {
        for (String document :
            new String[] {
              null,
              "invalid",
              "null",
              "[]",
              "[1,2,3]",
              "{}",
              "{\"a\":null}",
              "{\"a\":1}",
              "{\"a\":[1,2,3],\"b\":false}",
              "{\"a\":[{\"x\":1},{\"x\":-1},null],\"b\":\"value\"}",
              "{\"a\":[{\"x\":\"\\u0031\",\"t\":null},{\"x\":\"1.0\",\"t\":\"string\"},"
                  + "{\"x\":1.000000000000000001,\"t\":{}},{\"x\":1,\"t\":[3]},{\"t\":true}]}",
              "{\"a\":{\"a\":\"nested\"}}",
              "{\"a\":1,\"a\":2}",
              "{\"a\":[],\"bad\":[}"
            }) {
          rows.add(Row.of(rows.size(), document, path == null ? null : mode + path));
        }
      }
    }
    table.createTemporaryView(
        "inputs",
        fromData(
            env,
            rows,
            Types.ROW_NAMED(new String[] {"id", "s", "p"}, Types.INT, Types.STRING, Types.STRING)));
    return table;
  }
}
