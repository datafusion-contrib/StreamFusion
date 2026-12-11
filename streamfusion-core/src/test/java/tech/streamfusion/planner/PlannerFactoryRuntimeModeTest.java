package tech.streamfusion.planner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.NativePlannerTestEnvironment;
import tech.streamfusion.planner.batch.NativeBatchPlanner;
import tech.streamfusion.planner.stream.NativeStreamPlanner;

/** Verifies deployed planner selection and job-scoped switches in both runtime modes. */
class PlannerFactoryRuntimeModeTest {
  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void selectsTheRuntimePlannerAndReadsTheSwitchOnEachQuery(boolean streaming, boolean enabled)
      throws Exception {
    var config = new Configuration();
    config.setString("streamfusion.native.enabled", Boolean.toString(enabled));
    config.setString("parallelism.default", "1");
    var tables =
        (TableEnvironmentImpl)
            (streaming
                ? NativePlannerTestEnvironment.create(config)
                : NativePlannerTestEnvironment.createBatch(config));
    assertTrue(
        streaming
            ? tables.getPlanner() instanceof NativeStreamPlanner
            : tables.getPlanner() instanceof NativeBatchPlanner);
    tables.executeSql(
        "CREATE TABLE src(id BIGINT) WITH ('connector'='datagen',"
            + "'number-of-rows'='3','fields.id.kind'='sequence',"
            + "'fields.id.start'='0','fields.id.end'='2')");
    String query = "SELECT id + 1 AS v FROM src WHERE id >= 1";
    assertEquals(enabled, tables.explainSql(query).contains("NativeCalc"));
    tables.getConfig().set("streamfusion.native.enabled", Boolean.toString(!enabled));
    assertEquals(!enabled, tables.explainSql(query).contains("NativeCalc"));
    var rows = new ArrayList<String>();
    try (var result = tables.executeSql(query).collect()) {
      while (result.hasNext()) rows.add(result.next().toString());
    }
    rows.sort(String::compareTo);
    assertEquals(List.of("+I[2]", "+I[3]"), rows);
  }
}
