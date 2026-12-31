package tech.streamfusion.planner.stream;

import static org.junit.jupiter.api.Assertions.*;

import java.util.stream.Stream;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.example.canonical.CanonicalFixtureFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.operator.CanonicalRowKeyFixture;
import tech.streamfusion.operator.NativeColumnarDeduplicateOperator;
import tech.streamfusion.operator.NativeColumnarKeepLastDeduplicateOperator;
import tech.streamfusion.state.StockBufferedDedupStateContract;
import tech.streamfusion.state.StockDedupStateContract;

class CanonicalDedupRowKeyPlanTest {
  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  void projectedRowKeysDoNotChangeUnrelatedWatermarkPayloads(boolean compiled, boolean shared)
      throws Exception {
    var config = new Configuration();
    config.setString("streamfusion.native.enabled", "true");
    var table = NativePlannerTestEnvironment.create(config, CanonicalFixtureFactory.class);
    table.executeSql("CREATE TABLE input_table(k " + CanonicalRowKeyFixture.sql(false)
        + ",v BIGINT,p ROW<i BIGINT>"
        + ",rt AS TO_TIMESTAMP_LTZ(v,3),WATERMARK FOR rt AS rt - INTERVAL '1' HOUR)"
        + " WITH ('connector'='canonical-fixture','insert-only'='true')");
    table.executeSql("CREATE VIEW projected AS SELECT p AS payload,v,k AS rk,rt FROM input_table");
    table.executeSql("CREATE TABLE output_table(k BIGINT,v BIGINT,p ROW<i BIGINT>)"
        + " WITH ('connector'='blackhole')");
    String query = "INSERT INTO output_table SELECT rk.i,v,payload"
        + " FROM (SELECT *,ROW_NUMBER() OVER(PARTITION BY rk ORDER BY rt DESC) AS rn"
        + " FROM projected) WHERE rn=1"
        + (shared ? " UNION ALL SELECT rk.i,v,payload FROM projected" : "");
    var planner = (PlannerBase) ((TableEnvironmentImpl) table).getPlanner();
    var transformations = compiled
        ? planner.translatePlan(planner.loadPlan(PlanReference.fromJsonString(
            table.compilePlanSql(query).asJsonString())))
        : CanonicalRegularJoinPlanTest.translate(planner, query);
    var graph = CanonicalRegularJoinPlanTest.graph(planner, table, transformations);
    assertEquals(1, graph.getStreamNodes().stream()
        .filter(node -> node.getOperatorName().contains("NativeDeduplicate")).count(),
        graph.getStreamingPlanAsJSON());
    if (compiled) {
      assertEquals(shared ? 0 : 1, graph.getStreamNodes().stream()
          .filter(node -> node.getOperatorName().contains("NativeWatermarkAssigner")).count(),
          graph.getStreamingPlanAsJSON());
      if (shared) assertEquals(1, graph.getStreamNodes().stream()
          .filter(node -> node.getOperatorName().startsWith("WatermarkAssigner")).count(),
          graph.getStreamingPlanAsJSON());
    }
    int keys = 0, payloads = 0;
    for (var node : graph.getStreamNodes()) {
      if (!(node.getOperatorFactory() instanceof SimpleOperatorFactory)) continue;
      var operator = ((SimpleOperatorFactory<?>) node.getOperatorFactory()).getOperator();
      if (!(operator instanceof tech.streamfusion.operator.RowDataToArrowOperator)) continue;
      boolean watermarkInput = node.getOutEdges().stream().anyMatch(edge ->
          graph.getStreamNode(edge.getTargetId()).getOperatorName().contains("NativeWatermarkAssigner"));
      if (!shared && !watermarkInput) continue;
      var encoded = (byte[]) GroupAggregateStockTestFixture.field(operator, "arrowSchema");
      var schema = org.apache.arrow.vector.types.pojo.Schema.deserializeMessage(
          java.nio.ByteBuffer.wrap(encoded));
      for (var field : schema.getFields()) {
        var physical = new org.apache.arrow.vector.types.pojo.Schema(java.util.List.of(field)).toJson();
        if (field.getName().equals("k") || field.getName().equals("rk")) {
          if (physical.contains("streamfusion.nested-row-binary")) keys++;
        } else if (!shared && (field.getName().equals("p") || field.getName().equals("payload"))) {
          payloads++;
          assertFalse(physical.contains("streamfusion.nested-row-binary"), physical);
        }
      }
    }
    assertTrue(keys > 0, graph.getStreamingPlanAsJSON());
    if (!shared) assertTrue(payloads > 0, graph.getStreamingPlanAsJSON());
  }

  static Stream<Arguments> cases() {
    return tech.streamfusion.CanonicalTestMatrix.select(
        Stream.of("proc-first", "proc-last", "row-first", "row-last")
            .flatMap(
                mode ->
                    Stream.of(false, true)
                        .flatMap(
                            mini ->
                                Stream.of(false, true)
                                    .flatMap(
                                        nested ->
                                            Stream.of(false, true)
                                                .flatMap(
                                                    compiled ->
                                                        Stream.of(false, true)
                                                            .map(
                                                                ttl ->
                                                                    Arguments.of(
                                                                        mode, mini, nested,
                                                                        compiled, ttl)))))));
  }

  @ParameterizedTest
  @MethodSource("cases")
  void capturedDeduplicationKeepsTheBinaryRowKeyBoundary(
      String mode, boolean mini, boolean nested, boolean compiled, boolean ttl) throws Exception {
    var config = new Configuration();
    config.setString("streamfusion.native.enabled", "true");
    config.setString("table.exec.state.ttl", ttl ? "1 h" : "0 ms");
    config.setString("table.exec.mini-batch.enabled", Boolean.toString(mini));
    config.setString("table.exec.mini-batch.size", "3");
    config.setString("table.exec.mini-batch.allow-latency", "1 h");
    var table = NativePlannerTestEnvironment.create(config, CanonicalFixtureFactory.class);
    table.executeSql(
        "CREATE TABLE input_table(k "
            + CanonicalRowKeyFixture.sql(nested)
            + ",v BIGINT,pt AS PROCTIME(),rt AS TO_TIMESTAMP_LTZ(v,3),"
            + "WATERMARK FOR rt AS rt - INTERVAL '1' HOUR) WITH"
            + " ('connector'='canonical-fixture','insert-only'='true')");
    table.executeSql(
        "CREATE TABLE output_table(k BIGINT,v BIGINT,n BIGINT) WITH ('connector'='blackhole')");
    String query =
        "INSERT INTO output_table SELECT k.i,v,k.i FROM (SELECT *,ROW_NUMBER() OVER"
            + " (PARTITION BY k ORDER BY "
            + (mode.startsWith("proc") ? "pt" : "rt")
            + (mode.endsWith("first") ? " ASC" : " DESC")
            + ") AS rn FROM input_table) WHERE rn=1";
    var planner = (PlannerBase) ((TableEnvironmentImpl) table).getPlanner();
    var plan = compiled ? table.compilePlanSql(query) : null;
    String portable = compiled ? plan.asJsonString() : "";
    var transformations =
        compiled
            ? planner.translatePlan(planner.loadPlan(PlanReference.fromJsonString(portable)))
            : CanonicalRegularJoinPlanTest.translate(planner, query);
    var graph = CanonicalRegularJoinPlanTest.graph(planner, table, transformations);
    if (compiled && mode.startsWith("row")) {
      assertTrue(graph.getStreamNodes().stream()
          .anyMatch(node -> node.getOperatorName().contains("NativeWatermarkAssigner")),
          graph.getStreamingPlanAsJSON());
    }
    var owners =
        graph.getStreamNodes().stream()
            .filter(node -> node.getOperatorFactory() instanceof SimpleOperatorFactory)
            .map(node -> ((SimpleOperatorFactory<?>) node.getOperatorFactory()).getOperator())
            .filter(
                operator ->
                    operator instanceof NativeColumnarDeduplicateOperator
                        || operator instanceof NativeColumnarKeepLastDeduplicateOperator)
            .collect(java.util.stream.Collectors.toList());
    assertEquals(1, owners.size(), graph.getStreamingPlanAsJSON());
    boolean buffered =
        mode.equals("row-first") && !mini && tech.streamfusion.compat.CanonicalTestCompat.flink22();
    assertInstanceOf(
        (Class<?>)
            (buffered ? StockBufferedDedupStateContract.class : StockDedupStateContract.class),
        GroupAggregateStockTestFixture.field(owners.get(0), "stockStateContract"));
    if (buffered)
      assertEquals(true, GroupAggregateStockTestFixture.field(owners.get(0), "binaryRowKeys"));
    assertTrue(
        graph.getStreamNodes().stream()
            .filter(node -> node.getOperatorFactory() instanceof SimpleOperatorFactory)
            .map(node -> ((SimpleOperatorFactory<?>) node.getOperatorFactory()).getOperator())
            .filter(tech.streamfusion.operator.RowDataToArrowOperator.class::isInstance)
            .anyMatch(
                operator -> {
                  try {
                    var schema =
                        org.apache.arrow.vector.types.pojo.Schema.deserializeMessage(
                            java.nio.ByteBuffer.wrap(
                                (byte[])
                                    GroupAggregateStockTestFixture.field(operator, "arrowSchema")));
                    return schema.toJson().contains("streamfusion.nested-row-binary");
                  } catch (Exception failure) {
                    throw new AssertionError(failure);
                  }
                }),
        "The actual input boundary must carry binary nested rows");
    assertFalse(portable.contains("tech.streamfusion"));
    if (compiled) assertEquals(portable, plan.asJsonString());
  }
}
