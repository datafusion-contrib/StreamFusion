package tech.streamfusion.runtime.stream.sql;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.planner.NativePlanner;
import tech.streamfusion.runtime.common.NativeParity;

/**
 * Regular (non-windowed) equi-joins match the host — INNER, LEFT/RIGHT/FULL outer, and SEMI/ANTI. The
 * native updating join keeps a per-side keyed multiset and, for the outer/semi/anti families, a
 * per-row match-degree, emitting the join changelog (null-padded outer rows, bare semi/anti rows). An
 * INNER append join is insert-only; outer/anti joins retract null-pads as matches arrive, so their
 * output is a changelog even over append-only inputs. Where the output is a changelog the collapsed
 * (net materialized) result is compared, since a two-input join's raw changelog is
 * interleaving-dependent but its materialization is deterministic.
 */
class FlinkRegularJoinSqlHarnessTest {

  @Test
  void upsertKeysSurviveNativeCalcSubstitution() throws Exception {
    String sql =
        "SELECT a.f0, a.v, b.f1 FROM (SELECT f0, f1 + 1 AS v FROM up) a "
            + "JOIN probe b ON a.f0 = b.f0";
    String plan = tech.streamfusion.planner.NativePlanner.explain(upsertCalcEnvironment(), sql);
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("NativeColumnarUpdatingJoin"), plan);
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("NativeCalc"), plan);
    org.junit.jupiter.api.Assertions.assertTrue(plan.contains("leftJoinKeyUnique=[true]"), plan);
    NativeParity.assertChangelogParity(FlinkRegularJoinSqlHarnessTest::upsertCalcEnvironment, sql);
  }

  private static TableEnvironment upsertCalcEnvironment() {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    var source =
        fromData(
            env,
            Row.ofKind(org.apache.flink.types.RowKind.INSERT, 1L, 10L),
            Row.ofKind(org.apache.flink.types.RowKind.UPDATE_AFTER, 1L, 20L),
            Row.ofKind(org.apache.flink.types.RowKind.UPDATE_AFTER, 1L, 30L));
    table.createTemporaryView(
        "up",
        table.fromChangelogStream(
            source,
            Schema.newBuilder()
                .column("f0", DataTypes.BIGINT().notNull())
                .column("f1", DataTypes.BIGINT())
                .primaryKey("f0")
                .build(),
            org.apache.flink.table.connector.ChangelogMode.upsert()));
    table.createTemporaryView("probe", fromData(env, Row.of(1L, 100L)));
    return table;
  }

  @Test
  void hotKeyResidualJoinMatchesHostAcrossOutputChunks() throws Exception {
    for (String condition : new String[] {"a.v < b.v", "a.v > b.v"}) {
      NativeParity.assertParity(
          FlinkRegularJoinSqlHarnessTest::hotKeyEnvironment,
          "SELECT a.k, a.v, b.v FROM hot_left a JOIN hot_right b ON a.k = b.k AND " + condition);
    }
  }

  private static TableEnvironment hotKeyEnvironment() {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    StreamTableEnvironment table = StreamTableEnvironment.create(env);
    var type = Types.ROW_NAMED(new String[] {"k", "v"}, Types.INT, Types.LONG);
    Row[] left =
        java.util.stream.IntStream.range(0, 32).mapToObj(i -> Row.of(1, 100L)).toArray(Row[]::new);
    Row[] right =
        java.util.stream.IntStream.range(0, 257).mapToObj(i -> Row.of(1, 10L)).toArray(Row[]::new);
    table.createTemporaryView("hot_left", fromData(env, type, left));
    table.createTemporaryView("hot_right", fromData(env, type, right));
    return table;
  }

  @ParameterizedTest
  @ValueSource(strings = {"JOIN", "LEFT JOIN", "INTERVAL", "WINDOW"})
  void dynamicJsonPredicateMatchesHostOnJoinedCandidates(String join) throws Exception {
    String candidatePairs;
    String operator;
    switch (join) {
      case "INTERVAL":
        candidatePairs = "json_docs a JOIN json_paths b ON a.k = b.k AND "
            + "a.rt BETWEEN b.rt - INTERVAL '1' SECOND AND b.rt + INTERVAL '1' SECOND";
        operator = "NativeIntervalJoin";
        break;
      case "WINDOW":
        candidatePairs = "(SELECT * FROM TABLE(TUMBLE(TABLE json_docs, DESCRIPTOR(rt),"
            + " INTERVAL '1' SECOND))) a "
            + "JOIN (SELECT * FROM TABLE(TUMBLE(TABLE json_paths, DESCRIPTOR(rt),"
            + " INTERVAL '1' SECOND))) b "
            + "ON a.k = b.k AND a.window_start = b.window_start AND a.window_end = b.window_end";
        operator = "NativeWindowJoin";
        break;
      default:
        candidatePairs = "json_docs a " + join + " json_paths b ON a.k = b.k";
        operator = "NativeColumnarUpdatingJoin";
    }
    String sql = "SELECT a.k, a.j, b.p, b.expected FROM " + candidatePairs
        + " AND JSON_VALUE(a.j,b.p RETURNING INT "
        + "DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR) = b.expected";
    String plan = NativePlanner.explain(jsonPredicateEnvironment(false), sql);
    assertTrue(plan.contains(operator), plan);
    NativeParity.assertChangelogParity(() -> jsonPredicateEnvironment(false), sql);
  }

  @Test
  void dynamicSqlJsonPredicateKeepsIndependentSelectorOutcomes() throws Exception {
    String sql = "SELECT a.k,a.j,b.p,b.expected FROM json_docs a LEFT JOIN json_paths b"
        + " ON a.k = b.k AND JSON_VALUE(a.j,b.p RETURNING INT"
        + " DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR) = b.expected"
        + " AND (JSON_EXISTS(a.j, 'lax $.items[*].x') OR b.p = '$.a.x')";
    try (var metrics = new tech.streamfusion.RecoveryExecutionMetrics()) {
      NativeParity.assertChangelogParity(() -> jsonPredicateEnvironment(false, metrics), sql);
      tech.streamfusion.RecoveryExecutionMetrics.assertConsumed(
          metrics.nativeOperators(), "NativeColumnarUpdatingJoin");
    }
  }

  @Test
  void dynamicSqlJsonPredicateBorrowsTheJoinedArrayColumn() throws Exception {
    String sql = "SELECT a.k,b.p,b.expected FROM json_arrays a JOIN json_paths b ON a.k = b.k "
        + "AND JSON_VALUE(JSON_STRING(a.items),b.p RETURNING INT "
        + "DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR) = b.expected";
    String plan = NativePlanner.explain(jsonPredicateEnvironment(false), sql);
    assertTrue(plan.contains("NativeColumnarUpdatingJoin"), plan);
    NativeParity.assertParity(() -> jsonPredicateEnvironment(false), sql);
  }

  @Test
  void dynamicJsonPredicateReadsSerializedNestedCharacterValues() throws Exception {
    String sql = "SELECT a.k,b.p,b.expected FROM json_text_arrays a JOIN json_paths b ON a.k = b.k "
        + "AND JSON_VALUE(a.items[1],b.p RETURNING INT "
        + "DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR) = b.expected";
    try (var metrics = new tech.streamfusion.RecoveryExecutionMetrics()) {
      NativeParity.assertParity(() -> jsonPredicateEnvironment(false, metrics), sql);
      tech.streamfusion.RecoveryExecutionMetrics.assertConsumed(
          metrics.nativeOperators(), "NativeColumnarUpdatingJoin");
    }
  }

  @Test
  void dynamicJsonPredicateReadsSerializedMapValuesAndIndependentPaths() throws Exception {
    String sql = "SELECT a.k,b.p,b.expected FROM json_text_maps a JOIN json_paths b ON a.k = b.k "
        + "AND JSON_VALUE(a.items['doc'],b.p RETURNING INT "
        + "DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR) = b.expected "
        + "AND (JSON_EXISTS(a.items['doc'], 'lax $.b') IS TRUE OR b.p <> '$.a.x')";
    try (var metrics = new tech.streamfusion.RecoveryExecutionMetrics()) {
      NativeParity.assertParity(() -> jsonPredicateEnvironment(false, metrics), sql);
      tech.streamfusion.RecoveryExecutionMetrics.assertConsumed(
          metrics.nativeOperators(), "NativeColumnarUpdatingJoin");
    }
  }

  @Test
  void dynamicJsonQueryWrapperStaysInsideTheResidual() throws Exception {
    String sql = "SELECT a.k,b.p,b.expected FROM json_docs a JOIN json_paths b ON a.k = b.k "
        + "AND JSON_VALUE(JSON_QUERY(a.j,b.p WITH CONDITIONAL ARRAY WRAPPER "
        + "EMPTY ARRAY ON EMPTY NULL ON ERROR),'$[0]' RETURNING INT "
        + "DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR) = b.expected";
    if (!tech.streamfusion.compat.FlinkTestCapabilities.DYNAMIC_JSON_QUERY) {
      for (boolean nativeRun : new boolean[] {false, true}) {
        var table = jsonPredicateEnvironment(false);
        if (nativeRun) NativePlanner.install(table);
        var error = assertThrows(org.apache.flink.table.planner.codegen.CodeGenException.class,
            () -> table.executeSql(sql));
        assertTrue(error.getMessage().contains("Unsupported call: JSON_QUERY"), error.toString());
      }
      return;
    }
    try (var metrics = new tech.streamfusion.RecoveryExecutionMetrics()) {
      NativeParity.assertParity(() -> jsonPredicateEnvironment(false, metrics), sql);
      tech.streamfusion.RecoveryExecutionMetrics.assertConsumed(
          metrics.nativeOperators(), "NativeColumnarUpdatingJoin");
    }
  }

  @Test
  void intervalRejectsOutOfRangeRowsBeforeReadingJson() throws Exception {
    String sql = "SELECT a.k, b.expected FROM json_docs a JOIN json_paths b "
        + "ON a.k = b.k AND a.rt BETWEEN b.rt - INTERVAL '1' SECOND AND b.rt + INTERVAL '1' SECOND "
        + "AND JSON_VALUE(a.j,b.p RETURNING INT ERROR ON ERROR) = b.expected";
    String plan = NativePlanner.explain(jsonPredicateEnvironment(true), sql);
    assertTrue(plan.contains("NativeIntervalJoin"), plan);
    NativeParity.assertParity(() -> jsonPredicateEnvironment(true), sql);
  }

  private static TableEnvironment jsonPredicateEnvironment(boolean errorMode) {
    return jsonPredicateEnvironment(errorMode, null);
  }

  private static TableEnvironment jsonPredicateEnvironment(
      boolean errorMode, tech.streamfusion.RecoveryExecutionMetrics metrics) {
    var env = metrics == null ? StreamExecutionEnvironment.getExecutionEnvironment()
        : metrics.environment(new org.apache.flink.configuration.Configuration(), 1, 0);
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    var docs = Types.ROW_NAMED(new String[] {"k", "j", "ts"}, Types.INT, Types.STRING, Types.LONG);
    var paths = Types.ROW_NAMED(new String[] {"k", "p", "expected", "ts"},
        Types.INT, Types.STRING, Types.INT, Types.LONG);
    var docRows = new java.util.ArrayList<>(java.util.List.of(
        Row.of(1, "{\"a\":{\"x\":7},\"b\":null}", 100L),
        Row.of(1, "{\"a\":{\"x\":8}}", 101L),
        Row.of(1, "broken", errorMode ? 9000L : 102L)));
    var pathRows = new java.util.ArrayList<>(java.util.List.of(
        Row.of(1, "$.a.x", 7, 150L), Row.of(1, errorMode ? "$.a.x" : "$..x", 8, 151L),
        Row.of(1, "$.a.x", 7, 152L), Row.of(1, "$.a.x", 7, 153L),
        Row.of(1, "$.a.x", 7, 154L), Row.of(1, "$.a.x", 7, 155L)));
    if (!errorMode) {
      docRows.addAll(java.util.List.of(Row.of(1, null, 103L), Row.of(2, "{}", 104L),
          Row.of(3, "{\"a\":{}}", 105L),
          Row.of(4, "{\"items\":[{\"x\":7},{\"x\":9}],\"a\":{\"x\":7}}", 106L),
          Row.of(4, "{\"items\":[{\"x\":7}],\"a\":null}", 107L),
          Row.of(4, "{\"items\":[]}", 108L)));
      pathRows.addAll(java.util.List.of(Row.of(1, "$.missing", -1, 156L),
          Row.of(1, "$[", -2, 157L), Row.of(1, null, null, 158L), Row.of(2, "$.a", -1, 159L),
          Row.of(1, "$[0]", 7, 160L),
          Row.of(4, "strict $.items[0].x", 7, 161L),
          Row.of(4, "lax $.items[*].x", -1, 162L),
          Row.of(4, "lax $.items[*].x", -2, 163L),
          Row.of(4, "lax $.items[0,1].x", -2, 164L),
          Row.of(4, "lax $.items[0:2].x", -1, 165L),
          Row.of(4, "lax $.items[?(@.x == 7)].x", 7, 166L),
          Row.of(4, "lax $..x", -2, 167L)));
    }
    var rowTime = Schema.newBuilder().columnByMetadata("rt", DataTypes.TIMESTAMP_LTZ(3), "rowtime")
        .watermark("rt", "SOURCE_WATERMARK()").build();
    var watermarks = WatermarkStrategy.<Row>forBoundedOutOfOrderness(Duration.ofSeconds(30));
    table.createTemporaryView("json_docs",
        fromData(env, docRows, docs).assignTimestampsAndWatermarks(
            watermarks.withTimestampAssigner((row, previous) -> row.<Long>getFieldAs(2))),
        rowTime);
    table.createTemporaryView("json_paths",
        fromData(env, pathRows, paths).assignTimestampsAndWatermarks(
            watermarks.withTimestampAssigner((row, previous) -> row.<Long>getFieldAs(3))),
        rowTime);
    var arrays = Types.ROW_NAMED(new String[] {"k", "items"}, Types.INT, Types.OBJECT_ARRAY(Types.INT));
    table.createTemporaryView("json_arrays", fromData(env, arrays,
        Row.of(1, new Integer[] {7, null}), Row.of(1, new Integer[0]), Row.of(2, null)),
        Schema.newBuilder().column("k", DataTypes.INT())
            .column("items", DataTypes.ARRAY(DataTypes.INT())).build());
    var texts = Types.ROW_NAMED(
        new String[] {"k", "items"}, Types.INT, Types.OBJECT_ARRAY(Types.STRING));
    table.createTemporaryView("json_text_arrays",
        fromData(env, texts, Row.of(1, new String[] {"{\"a\":{\"x\":7}}", "😀"}),
            Row.of(1, new String[] {"broken"}), Row.of(1, new String[] {null}),
            Row.of(1, new String[0]), Row.of(2, null)),
        Schema.newBuilder().column("k", DataTypes.INT())
            .column("items", DataTypes.ARRAY(DataTypes.STRING())).build());
    var maps = Types.ROW_NAMED(
        new String[] {"k", "items"}, Types.INT, Types.MAP(Types.STRING, Types.STRING));
    table.createTemporaryView("json_text_maps",
        fromData(env, maps,
            Row.of(1, java.util.Map.of("doc", "{\"a\":{\"x\":7},\"b\":[1,2]}")),
            Row.of(1, java.util.Map.of("doc", "broken")), Row.of(1, java.util.Map.of()),
            Row.of(2, null)),
        Schema.newBuilder().column("k", DataTypes.INT())
            .column("items", DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING())).build());
    return table;
  }

  @Test
  void innerJoinOfAppendStreamsMatchesHost() throws Exception {
    NativeParity.assertParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT a.k, a.v, b.w FROM A AS a JOIN B AS b ON a.k = b.k");
  }

  @Test
  void innerJoinOfChangelogStreamsMatchesHost() throws Exception {
    // Both sides are GROUP BY results (changelogs); the join consumes and emits retractions. A
    // two-input join's raw changelog is interleaving-dependent (transient pairings vary run to run),
    // but its net materialized result is deterministic — so compare the collapsed changelog.
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT la.k, la.sv, rb.sw FROM "
            + "(SELECT k, SUM(v) AS sv FROM A GROUP BY k) la JOIN "
            + "(SELECT k, SUM(w) AS sw FROM B GROUP BY k) rb ON la.k = rb.k");
  }

  @Test
  void uniqueKeyUpdatingJoinUnderMiniBatchMatchesHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::miniBatchEnvironment,
        "SELECT la.k, la.sv, rb.sw FROM "
            + "(SELECT k, SUM(v) AS sv FROM A GROUP BY k) la JOIN "
            + "(SELECT k, SUM(w) AS sw FROM B GROUP BY k) rb ON la.k = rb.k");
  }

  @Test
  void uniqueKeyOuterJoinsUnderMiniBatchMatchHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::miniBatchEnvironment,
        "SELECT la.k, la.sv, rb.sw FROM "
            + "(SELECT k, SUM(v) AS sv FROM A GROUP BY k) la LEFT JOIN "
            + "(SELECT k, SUM(w) AS sw FROM B GROUP BY k) rb ON la.k = rb.k");
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::miniBatchEnvironment,
        "SELECT la.k, la.sv, rb.sw FROM "
            + "(SELECT k, SUM(v) AS sv FROM A GROUP BY k) la FULL JOIN "
            + "(SELECT k, SUM(w) AS sw FROM B GROUP BY k) rb ON la.k = rb.k");
  }

  @Test
  void uniqueKeySemiAndAntiJoinsUnderMiniBatchMatchHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::miniBatchEnvironment,
        "SELECT la.k, la.sv FROM (SELECT k, SUM(v) AS sv FROM A GROUP BY k) la "
            + "WHERE EXISTS (SELECT 1 FROM (SELECT k, SUM(w) AS sw FROM B GROUP BY k) rb "
            + "WHERE rb.k = la.k)");
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::miniBatchEnvironment,
        "SELECT la.k, la.sv FROM (SELECT k, SUM(v) AS sv FROM A GROUP BY k) la "
            + "WHERE NOT EXISTS (SELECT 1 FROM (SELECT k, SUM(w) AS sw FROM B GROUP BY k) rb "
            + "WHERE rb.k = la.k)");
  }

  @Test
  void nonUniqueJoinRemainsImmediateUnderMiniBatch() throws Exception {
    NativeParity.assertParity(
        FlinkRegularJoinSqlHarnessTest::miniBatchEnvironment,
        "SELECT a.k, a.v, b.w FROM A AS a JOIN B AS b ON a.k = b.k");
  }

  @Test
  void leftJoinMatchesHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT a.k, a.v, b.w FROM A AS a LEFT JOIN B AS b ON a.k = b.k");
  }

  @Test
  void rightJoinMatchesHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT a.k, a.v, b.w FROM A AS a RIGHT JOIN B AS b ON a.k = b.k");
  }

  @Test
  void fullJoinMatchesHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT a.k, a.v, b.w FROM A AS a FULL JOIN B AS b ON a.k = b.k");
  }

  @Test
  void semiJoinMatchesHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT a.k, a.v FROM A AS a WHERE EXISTS (SELECT 1 FROM B AS b WHERE b.k = a.k)");
  }

  @Test
  void antiJoinMatchesHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT a.k, a.v FROM A AS a WHERE NOT EXISTS (SELECT 1 FROM B AS b WHERE b.k = a.k)");
  }

  @Test
  void innerJoinWithNonEquiPredicateMatchesHost() throws Exception {
    // A residual non-equi condition (a.v < b.w) gates which same-key pairs match; an INNER append
    // join stays insert-only.
    NativeParity.assertParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT a.k, a.v, b.w FROM A AS a JOIN B AS b ON a.k = b.k AND a.v < b.w");
  }

  @Test
  void leftJoinWithNonEquiPredicateMatchesHost() throws Exception {
    // The predicate (a.v > b.w) holds for no pair here, so every left row is null-padded — exercising
    // the degree and the residual predicate together. The output is a changelog.
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT a.k, a.v, b.w FROM A AS a LEFT JOIN B AS b ON a.k = b.k AND a.v > b.w");
  }

  @Test
  void leftJoinOfChangelogStreamsMatchesHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT la.k, la.sv, rb.sw FROM "
            + "(SELECT k, SUM(v) AS sv FROM A GROUP BY k) la LEFT JOIN "
            + "(SELECT k, SUM(w) AS sw FROM B GROUP BY k) rb ON la.k = rb.k");
  }

  @Test
  void fullJoinOfChangelogStreamsMatchesHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT la.k, la.sv, rb.sw FROM "
            + "(SELECT k, SUM(v) AS sv FROM A GROUP BY k) la FULL JOIN "
            + "(SELECT k, SUM(w) AS sw FROM B GROUP BY k) rb ON la.k = rb.k");
  }

  /**
   * A self-join reads the same view twice; sub-plan reuse (enabled under the native planner, with
   * native nodes digest-barriered) shares the rowwise prefix while each branch keeps its own entry
   * transpose. Parity plus the suite's native leak check pin the fan-out down: shared rowwise
   * records must not corrupt either island, and no Arrow batch may be freed twice.
   */
  @Test
  void selfJoinOverSharedRowwisePrefixMatchesHost() throws Exception {
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT a.k, a.v + b.v FROM A a JOIN A b ON a.k = b.k");
  }

  @Test
  void stateTtlMatchesHost() throws Exception {
    // With idle-state TTL on (1h — nothing expires in-test) the join routes natively and must
    // still match the host. The collapsed compare, as everywhere in this file: a two-input join's
    // raw changelog is interleaving-dependent, its materialization deterministic.
    NativeParity.assertChangelogParity(
        () -> {
          TableEnvironment tEnv = environment();
          tEnv.getConfig().set("table.exec.state.ttl", "1 h");
          return tEnv;
        },
        "SELECT la.k, la.sv, rb.sw FROM "
            + "(SELECT k, SUM(v) AS sv FROM A GROUP BY k) la JOIN "
            + "(SELECT k, SUM(w) AS sw FROM B GROUP BY k) rb ON la.k = rb.k");
  }

  @Test
  void perSideStateTtlHintRoutesAndMatchesHost() throws Exception {
    tech.streamfusion.compat.FlinkTestCapabilities.requireStateTtlHint();
    // A per-side STATE_TTL hint (KV syntax keyed by table alias, 0 = left / 1 = right internally)
    // with the job retention at 0: the hint alone must switch each side's retention on the native
    // operator, matching Flink's hint-over-config precedence.
    NativeParity.assertChangelogParity(
        FlinkRegularJoinSqlHarnessTest::environment,
        "SELECT /*+ STATE_TTL('a' = '1h', 'b' = '2h') */ a.k, a.v, b.w "
            + "FROM A AS a JOIN B AS b ON a.k = b.k");
  }

  @Test
  void outerJoinWithStateTtlMatchesHost() throws Exception {
    // TTL on the degree-bearing outer family: null-pads and their retractions must still match.
    NativeParity.assertChangelogParity(
        () -> {
          TableEnvironment tEnv = environment();
          tEnv.getConfig().set("table.exec.state.ttl", "1 h");
          return tEnv;
        },
        "SELECT a.k, a.v, b.w FROM A AS a LEFT JOIN B AS b ON a.k = b.k");
  }

  private static TableEnvironment environment() {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
    tEnv.getConfig().set("table.optimizer.agg-phase-strategy", "ONE_PHASE");

    DataStream<Row> a =
        fromData(
            env,
            Types.ROW_NAMED(new String[] {"k", "v"}, Types.LONG, Types.LONG),
            Row.of(1L, 10L),
            Row.of(1L, 20L),
            Row.of(2L, 30L));
    DataStream<Row> b =
        fromData(
            env,
            Types.ROW_NAMED(new String[] {"k", "w"}, Types.LONG, Types.LONG),
            Row.of(1L, 100L),
            Row.of(2L, 200L),
            Row.of(2L, 300L),
            Row.of(3L, 400L));
    tEnv.createTemporaryView(
        "A",
        a,
        Schema.newBuilder()
            .column("k", DataTypes.BIGINT())
            .column("v", DataTypes.BIGINT())
            .build());
    tEnv.createTemporaryView(
        "B",
        b,
        Schema.newBuilder()
            .column("k", DataTypes.BIGINT())
            .column("w", DataTypes.BIGINT())
            .build());
    return tEnv;
  }

  private static TableEnvironment miniBatchEnvironment() {
    TableEnvironment tEnv = environment();
    tEnv.getConfig().set("table.exec.mini-batch.enabled", "true");
    tEnv.getConfig().set("table.exec.mini-batch.allow-latency", "1 s");
    tEnv.getConfig().set("table.exec.mini-batch.size", "4");
    return tEnv;
  }
}
