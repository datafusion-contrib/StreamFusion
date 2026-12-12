package tech.streamfusion.planner.stream;

import static org.junit.jupiter.api.Assertions.*;

import java.util.stream.Stream;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.operator.NativeColumnarTopNOperator;

class CanonicalUpdateRankAdmissionTest {
  static Stream<Arguments> updatingRanks() {
    return Stream.of("ttl", "offset-ttl", "nullable-bound")
        .flatMap(mode -> Stream.of(false, true).map(compiled -> Arguments.of(mode, compiled)));
  }

  @ParameterizedTest
  @MethodSource("updatingRanks")
  void updatingRanksRequireAQualifiedStateContract(String mode, boolean compiled)
      throws Exception {
    var config = new Configuration();
    config.setString("streamfusion.native.enabled", "true");
    config.setString("table.exec.state.ttl", mode.endsWith("ttl") ? "1 h" : "0 ms");
    var table = NativePlannerTestEnvironment.create(config);
    table.executeSql("CREATE TABLE input_table(k BIGINT,v BIGINT) WITH ('connector'='datagen')");
    table.executeSql(
        "CREATE TABLE output_table(k BIGINT,v BIGINT,n BIGINT) WITH ('connector'='blackhole')");
    String group =
        "SELECT k,v,COUNT(*) AS c"
            + (mode.equals("nullable-bound")
                ? ",CASE WHEN k IS NULL THEN CAST(NULL AS BIGINT) ELSE MOD(ABS(k),3)+1 END AS b"
                : "")
            + " FROM input_table GROUP BY k,v";
    String query =
        "INSERT INTO output_table SELECT k,v,rn FROM (SELECT *,"
            + "ROW_NUMBER() OVER (PARTITION BY k ORDER BY c DESC) AS rn FROM ("
            + group
            + ")) WHERE "
            + (mode.equals("offset-ttl") ? "rn>=2 AND " : "")
            + "rn<="
            + (mode.equals("nullable-bound") ? "b" : "3");
    var planner = (PlannerBase) ((TableEnvironmentImpl) table).getPlanner();
    var plan = compiled ? table.compilePlanSql(query) : null;
    var transformations =
        compiled
            ? planner.translatePlan(
                planner.loadPlan(PlanReference.fromJsonString(plan.asJsonString())))
            : CanonicalRegularJoinPlanTest.translate(planner, query);
    var graph = CanonicalRegularJoinPlanTest.graph(planner, table, transformations);
    boolean nativeRank = graph.getStreamNodes().stream()
        .anyMatch(node -> node.getOperatorFactory() instanceof SimpleOperatorFactory
            && ((SimpleOperatorFactory<?>) node.getOperatorFactory()).getOperator()
                instanceof NativeColumnarTopNOperator);
    assertEquals(mode.equals("nullable-bound"), nativeRank, graph.getStreamingPlanAsJSON());
    if (!nativeRank) {
      assertTrue(
          graph.getStreamNodes().stream().anyMatch(node -> node.getOperatorName().contains("Rank")),
          graph.getStreamingPlanAsJSON());
    }
  }
}
