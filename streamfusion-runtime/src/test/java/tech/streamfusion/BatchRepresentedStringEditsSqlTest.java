package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.compat.FlinkTestContexts;

class BatchRepresentedStringEditsSqlTest {
  @TempDir Path files;

  @ParameterizedTest
  @CsvSource({"BATCH,false", "BATCH,true", "STREAMING,false", "STREAMING,true"})
  void combinedEditsPreserveValuesAndConsumeNativeInput(String mode, boolean json) throws Exception {
    Files.writeString(files.resolve("rows.json"),
        "{\"id\":1,\"s\":\"Bob\"}\n{\"id\":2,\"s\":\"Alice\"}\n"
            + "{\"id\":3,\"s\":\"\\uD83D\\uDE00\\uE000\"}\n"
            + "{\"id\":4,\"s\":\"\\uD800\"}\n{\"id\":5,\"s\":\"e\\u0301\"}\n"
            + "{\"id\":6,\"s\":null}\n{\"id\":7,\"s\":\"\"}\n"
            + "{\"id\":8,\"s\":\"\\u00DF\\u0130i\"}\n");
    try (var metrics = new RecoveryExecutionMetrics()) {
      var config = new Configuration();
      config.setString("streamfusion.transpose.batchRows", "2");
      metrics.setAsContext(config, 1, 128L << 20);
      List<String> expected = null;
      for (boolean enabled : List.of(false, true)) {
        var table = mode.equals("BATCH") ? NativePlannerTestEnvironment.createBatch(config)
            : NativePlannerTestEnvironment.create(config);
        table.getConfig().set("streamfusion.native.enabled", Boolean.toString(enabled));
        if (json) table.executeSql("CREATE TABLE src(id INT,s STRING) WITH"
            + " ('connector'='filesystem','format'='json','path'='" + files.toUri() + "')");
        table.executeSql("CREATE TABLE out_rows(id INT,u STRING,l STRING,r STRING)"
            + " WITH ('connector'='json-utf16-results')");
        String source = json ? "src" : "(VALUES(1,'Bob'),(2,'Alice')) AS t(id,s)";
        String sql = "INSERT INTO out_rows SELECT id,UPPER(s),LOWER(s),REVERSE(s) FROM " + source;
        var scan = mode.equals("BATCH")
            ? tech.streamfusion.planner.NativePlanner.installBatch(table.getConfig()) : null;
        String plan = table.explainSql(sql) + (scan == null ? "" : "\n" + scan.explainSummary());
        if (enabled) assertTrue(plan.contains("NativeCalc"), plan);
        var job = table.executeSql(sql).getJobClient().orElseThrow();
        List<String> captured = job.getJobExecutionResult().get()
            .getAccumulatorResult(Utf16ResultTableFactory.RESULTS);
        assertNotNull(captured, plan);
        var rows = new ArrayList<>(captured);
        rows.sort(String::compareTo);
        if (enabled) {
          assertEquals(expected, rows, plan);
          assertTrue(metrics.recordsIn(job.getJobID().toString(), "NativeCalc") > 0, plan);
        } else expected = rows;
      }
    } finally {
      FlinkTestContexts.clearForRemoteSubmission();
    }
  }
}
