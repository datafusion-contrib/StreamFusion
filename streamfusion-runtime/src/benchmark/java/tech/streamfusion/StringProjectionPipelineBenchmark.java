package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Locale;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import tech.streamfusion.planner.NativePlanner;

/** Fused log projection over a row source and a blackhole row sink. */
@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class StringProjectionPipelineBenchmark {
  private static final Pattern NATIVE_LENGTH =
      Pattern.compile("nativeFunctions=\\[[^\\]]*\\bLENGTH\\b");
  private static final Pattern JVM_LENGTH = Pattern.compile("jvmFunctions=\\[[^\\]]*\\bLENGTH\\b");
  private static final String GUARD_SQL =
      "host IS NULL OR CHAR_LENGTH(TRIM(host)) = 0"
          + " OR path IS NULL OR CHAR_LENGTH(TRIM(path)) = 0";
  private static final String MESSAGE_SQL =
      "CASE WHEN " + GUARD_SQL + " THEN message"
          + " ELSE CONCAT(host, ',', path, ',', message) END";
  private static final String DATE_HOUR_SQL = "SUBSTR(event_text, 0, 8), SUBSTR(event_text, 9, 2)";
  private static final String MINUTE_SQL =
      "LPAD(CAST(CAST(SUBSTR(event_text, 11, 2) AS INT) / 15 * 15 AS VARCHAR), 2, '0')";

  private enum Projection {
    FULL(
        MESSAGE_SQL + ", " + DATE_HOUR_SQL + ", " + MINUTE_SQL,
        "v STRING, ds STRING, hh STRING, mm STRING"),
    GUARD(GUARD_SQL, "blank BOOLEAN"),
    MESSAGE(MESSAGE_SQL, "v STRING"),
    DATE_HOUR(DATE_HOUR_SQL, "ds STRING, hh STRING"),
    MINUTE(MINUTE_SQL, "mm STRING");

    private final String sql;
    private final String columns;

    Projection(String sql, String columns) {
      this.sql = sql;
      this.columns = columns;
    }
  }

  @Test
  void boundedRowSourceToRowSink() throws Exception {
    long rows = Long.getLong("string.projection.rows", 2_000_000);
    int width = Integer.getInteger("string.projection.width", 16);
    int warmups = Integer.getInteger("string.projection.warmups", 2);
    int runs = Integer.getInteger("string.projection.runs", 5);
    String engine = System.getProperty("string.projection.engine", "native");
    boolean previous = engine.equals("previous");
    boolean nativeRun = engine.equals("native") || previous;
    assertTrue(nativeRun || engine.equals("flink"), "Unrecognized projection engine " + engine);
    boolean hive = Boolean.getBoolean("string.projection.hive");
    String part = System.getProperty("string.projection.part", "full");
    Projection projection = Projection.valueOf(part.toUpperCase(Locale.ROOT).replace('-', '_'));
    boolean usesHiveLength = hive && projection.sql.contains("CHAR_LENGTH(");
    String select =
        usesHiveLength ? projection.sql.replace("CHAR_LENGTH(", "LENGTH(") : projection.sql;
    String filledHost = "h".repeat(width);
    String filledPath = "/" + "p".repeat(width);
    String blank = " ".repeat(width);
    String message = "payload ".repeat(16);
    String[] timestamps =
        IntStream.range(0, 60)
            .mapToObj(minute -> String.format(Locale.ROOT, "2026113020%02d00", minute))
            .toArray(String[]::new);

    for (int trial = 0; trial < warmups + runs; trial++) {
      try (var metrics = new RecoveryExecutionMetrics()) {
        var env = metrics.environment(new Configuration(), 1, 0);
        var tables = StreamTableEnvironment.create(env);
        if (hive) {
          tables.executeSql("LOAD MODULE hive WITH ('hive-version' = '3.1.3')");
          tables.executeSql("USE MODULES core, hive");
        }
        var source =
            env.fromSequence(0, rows - 1)
                .map(
                    row ->
                        Row.of(
                            row % 17 == 0 ? null : row % 11 == 0 ? blank : filledHost,
                            row % 19 == 0 ? null : row % 13 == 0 ? blank : filledPath,
                            row % 23 == 0 ? null : message,
                            timestamps[(int) (row % 60)]))
                .returns(
                    Types.ROW_NAMED(
                        new String[] {"host", "path", "message", "event_text"},
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING));
        tables.createTemporaryView(
            "inputs",
            source,
            Schema.newBuilder()
                .column("host", DataTypes.STRING())
                .column("path", DataTypes.STRING())
                .column("message", DataTypes.STRING())
                .column("event_text", DataTypes.STRING())
                .build());
        tables.executeSql(
            "CREATE TABLE output_rows(" + projection.columns + ")"
                + " WITH ('connector' = 'blackhole')");

        String statement = "INSERT INTO output_rows SELECT " + select + " FROM inputs";
        if (nativeRun) {
          String plan = NativePlanner.explain(tables, statement);
          assertTrue(plan.contains("NativeCalc"), plan);
          if (usesHiveLength && previous) {
            assertTrue(JVM_LENGTH.matcher(plan).find(), plan);
            assertTrue(!NATIVE_LENGTH.matcher(plan).find(), plan);
          } else {
            assertTrue(
                usesHiveLength
                    ? NATIVE_LENGTH.matcher(plan).find()
                    : plan.contains("jvmFunctions=[]"),
                plan);
          }
          assertTrue(plan.contains("RowDataToArrow"), plan);
          assertTrue(plan.contains("ArrowToRowData"), plan);
        }
        long start = System.nanoTime();
        tables.executeSql(statement).await();
        double elapsed = (System.nanoTime() - start) / 1e9;
        if (nativeRun) {
          RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
        }
        System.out.printf(
            Locale.ROOT,
            "[string-projection] engine=%s part=%s trial=%d warmup=%s rows=%d width=%d seconds=%.9f%n",
            engine,
            part,
            trial,
            trial < warmups,
            rows,
            width,
            elapsed);
      }
    }
  }
}
