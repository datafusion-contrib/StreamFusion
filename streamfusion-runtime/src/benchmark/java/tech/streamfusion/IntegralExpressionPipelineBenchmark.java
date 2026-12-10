package tech.streamfusion;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Locale;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.runtime.typeutils.ExternalTypeInfo;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import tech.streamfusion.planner.NativePlanner;

/** Scalar expressions retaining the rowwise source/sink, JNI and both transposes. */
@EnabledIfEnvironmentVariable(named = "SF_BENCHMARK", matches = "true")
class IntegralExpressionPipelineBenchmark {
  @Test
  void boundedRuntimeExpressionWithBothPerimeterTransposes() throws Exception {
    int count = Integer.getInteger("integral.expression.rows", 1_000_000);
    int warmups = Integer.getInteger("integral.expression.warmups", 2);
    int runs = Integer.getInteger("integral.expression.runs", 5);
    boolean previous = Boolean.getBoolean("sf.integral.previous");
    boolean previousNative = Boolean.getBoolean("sf.integral.previousNative");
    boolean fallback = previous && Boolean.getBoolean("sf.integral.fallbackControl");
    boolean booleanInput = Boolean.getBoolean("sf.integral.booleanInput");
    boolean bigintInput = Boolean.getBoolean("sf.integral.bigintInput");
    boolean doubleInput = Boolean.getBoolean("sf.integral.doubleInput");
    boolean stringInput = Boolean.getBoolean("sf.integral.stringInput");
    int decimalPrecision = Integer.getInteger("sf.integral.decimalPrecision", 0);
    int decimalScale = Integer.getInteger("sf.integral.decimalScale", 0);
    int timestampPrecision = Integer.getInteger("sf.integral.timestampPrecision", -1);
    boolean epochMillisInput = Boolean.getBoolean("sf.integral.epochMillisInput");
    boolean epochSecondsInput = Boolean.getBoolean("sf.integral.epochSecondsInput");
    boolean notNull = Boolean.getBoolean("sf.integral.primaryNotNull");
    boolean decimalTruth = "decimal-truth".equals(System.getenv("SF_INTEGRAL_CORPUS"));
    String secondary = System.getProperty("sf.integral.secondaryType", "");
    String container = System.getProperty("sf.integral.containerType", "");
    assertTrue(secondary.isEmpty() || secondary.equals("INT") || secondary.equals("BIGINT")
        || secondary.equals("VARCHAR(4096)"));
    var primary = !container.isEmpty()
        ? org.apache.flink.table.types.utils.TypeConversions.fromLogicalToDataType(
            org.apache.flink.table.types.logical.utils.LogicalTypeParser.parse(
                container, Thread.currentThread().getContextClassLoader()))
        : stringInput ? DataTypes.VARCHAR(4096)
        : timestampPrecision >= 0 ? DataTypes.TIMESTAMP_LTZ(timestampPrecision)
        : decimalPrecision > 0 ? DataTypes.DECIMAL(decimalPrecision, decimalScale)
        : booleanInput ? DataTypes.BOOLEAN()
        : doubleInput ? DataTypes.DOUBLE()
        : bigintInput || epochMillisInput || epochSecondsInput ? DataTypes.BIGINT() : DataTypes.INT();
    var inputType = notNull ? primary.notNull() : primary;
    var second = secondary.equals("VARCHAR(4096)") ? DataTypes.VARCHAR(4096)
        : secondary.equals("BIGINT") ? DataTypes.BIGINT() : DataTypes.INT();
    var sourceType = secondary.isEmpty() ? DataTypes.ROW(DataTypes.FIELD("v", inputType))
        : DataTypes.ROW(DataTypes.FIELD("v", inputType),
            DataTypes.FIELD("n", notNull ? second.notNull() : second));
    String expression = System.getProperty("sf.integral.expression", "ABS(v+CAST(1 AS $TYPE))")
        .replace("$TYPE", bigintInput ? "BIGINT" : "INT");
    for (int trial = 0; trial < warmups + runs; trial++) {
      for (int turn = 0; turn < 2; turn++) {
        boolean nativeRun = ((trial + turn) & 1) == 1;
        try (var metrics = new RecoveryExecutionMetrics()) {
          var env = metrics.environment(new org.apache.flink.configuration.Configuration(), 1, 0);
          var table = StreamTableEnvironment.create(env);
          if (timestampPrecision >= 0 || epochMillisInput || epochSecondsInput) table.getConfig().setLocalTimeZone(
              java.time.ZoneId.of(System.getProperty("sf.integral.zone", "UTC")));
          table.getConfig().set("table.exec.legacy-cast-behaviour",
              Boolean.getBoolean("sf.integral.legacy") ? "ENABLED" : "DISABLED");
          BigInteger maximum = BigInteger.TEN.pow(decimalPrecision).subtract(BigInteger.ONE);
          var decimalEpochs = decimalPrecision > 0
                  && "decimal-epoch".equals(System.getenv("SF_INTEGRAL_CORPUS"))
              ? tech.streamfusion.planner.IntegralExpressionBenchmarkFunctions
                  .decimalEpochCoefficients(decimalPrecision, decimalScale) : null;
          if (container.isEmpty()) {
            var source = env.fromSequence(0, count - 1).map(i -> {
              Object value;
              if (stringInput) {
                value = tech.streamfusion.planner.IntegralExpressionBenchmarkFunctions
                    .jsonInputText((int) (i % 1024));
              } else if (epochSecondsInput) {
                value = tech.streamfusion.planner.IntegralExpressionBenchmarkFunctions.epochSeconds(i);
              } else if (epochMillisInput) {
                value = tech.streamfusion.planner.IntegralExpressionBenchmarkFunctions.epochMillis(i);
              } else if (timestampPrecision >= 0) {
                value = java.time.Instant.ofEpochMilli(
                    tech.streamfusion.planner.IntegralExpressionBenchmarkFunctions.temporalMillis(i))
                    .plusNanos(timestampPrecision > 3 ? i % 1024 * 7919 % 1000000 : 0);
              } else if (decimalPrecision > 0) {
                BigInteger unscaled;
                if (decimalEpochs != null) {
                  unscaled = decimalEpochs.get((int) (i % decimalEpochs.size()));
                } else unscaled = decimalTruth && i % 17 == 2 ? BigInteger.ZERO
                    : i % 17 == 0 ? maximum : i % 17 == 1 ? maximum.negate()
                    : BigInteger.valueOf((i % 2 == 0 ? -1L : 1L)
                        * (decimalPrecision == 4 ? i * 7919L % 10000 : 9007199254740993L + i * 7919L));
                value = new BigDecimal(unscaled, decimalScale);
              } else if (booleanInput) value = i % 2 == 0;
              else if (doubleInput) value = tech.streamfusion.planner.IntegralExpressionBenchmarkFunctions
                  .doubleValue(i.intValue());
              else if (bigintInput) value = i % 17 == 0 ? Long.MIN_VALUE
                  : (i % 2 == 0 ? -1L : 1L) * (9007199254740993L + i * 7919L);
              else value = i % 17 == 0 ? Integer.MIN_VALUE : (int) ((i % 2 == 0 ? -1 : 1) * i * 7919);
              Object first = !notNull && i % 7 == 0 ? null : value;
              if (secondary.isEmpty()) return Row.of(first);
              long index = i + 3;
              Object other;
              if (secondary.equals("VARCHAR(4096)")) other =
                  tech.streamfusion.planner.IntegralExpressionBenchmarkFunctions.jsonInputText((int) (index % 1024));
              else if (secondary.equals("INT")) other = index % 17 == 0 ? Integer.MIN_VALUE
                  : (int) ((index % 2 == 0 ? -1L : 1L) * index * 7919L);
              else other = index % 17 == 0 ? Long.MIN_VALUE
                  : (index % 2 == 0 ? -1L : 1L) * (9007199254740993L + index * 7919L);
              return Row.of(first, !notNull && i % 11 == 0 ? null : other);
            }).returns(ExternalTypeInfo.<Row>of(sourceType));
            table.createTemporaryView("inputs", source,
                Schema.newBuilder().fromRowDataType(sourceType).build());
          } else {
            // The fixture generator creates all nested strings from well-formed Java text.
            // Declare that guarantee while keeping the row generator and rowwise sink.
            VerifiedUtf8Fixture.register(table, "inputs",
                sourceEnv -> sourceEnv.fromSequence(0, count - 1).map(i ->
                    (org.apache.flink.table.data.RowData) org.apache.flink.table.data.GenericRowData.of(
                        !notNull && i % 7 == 0 ? null
                            : tech.streamfusion.planner.IntegralExpressionBenchmarkFunctions
                                .jsonContainerInput(container, (int) (i % 1024))))
                    .returns(org.apache.flink.table.runtime.typeutils.InternalTypeInfo.of(
                        (org.apache.flink.table.types.logical.RowType) sourceType.getLogicalType())),
                sourceType);
          }
          var resultTypes = table.sqlQuery("SELECT " + expression + " FROM inputs")
              .getResolvedSchema().getColumnDataTypes();
          var declarations = new java.util.ArrayList<String>();
          for (int column = 0; column < resultTypes.size(); column++)
            declarations.add("v" + column + " " + resultTypes.get(column).getLogicalType().asSerializableString());
          table.executeSql("CREATE TABLE output_rows(" + String.join(",", declarations)
              + ") WITH ('connector'='blackhole')");
          String sql = "INSERT INTO output_rows SELECT " + expression + " FROM inputs";
          var scan = nativeRun ? NativePlanner.install(table) : null;
          String plan = table.explainSql(sql);
          if (nativeRun && !fallback) {
            assertTrue(plan.contains("NativeCalc"), () -> plan + scan.explainSummary());
            assertTrue(plan.contains("RowDataToArrow"), plan);
            assertTrue(plan.contains("ArrowToRowData"), plan);
            assertFalse(scan.functionExecutions().isEmpty());
            assertEquals(!previous || previousNative,
                scan.functionExecutions().stream().allMatch(route -> route.contains("jvm=[]")),
                scan.functionExecutions().toString());
            assertTrue(scan.fallbackReasons().isEmpty(), scan.fallbackReasons().toString());
          } else if (nativeRun) {
            assertFalse(plan.contains("NativeCalc"), plan);
            assertEquals(0, scan.substitutions());
            String expectedReason = System.getProperty(
                "sf.integral.fallbackReason", "unsupported TRY_CAST DECIMAL");
            assertTrue(scan.fallbackReasons().stream()
                .anyMatch(reason -> reason.contains(expectedReason)),
                scan.fallbackReasons().toString());
          }
          long start = System.nanoTime();
          table.executeSql(sql).await();
          double elapsed = (System.nanoTime() - start) / 1e9;
          if (nativeRun && !fallback)
            RecoveryExecutionMetrics.assertConsumed(metrics.nativeOperators(), "NativeCalc");
          if (nativeRun && fallback) assertTrue(metrics.nativeOperators().isEmpty());
          System.out.printf(Locale.ROOT,
              "[integral-expression-pipeline] engine=%s trial=%d warmup=%s rows=%d seconds=%.9f%n",
              nativeRun ? previous ? "previous" : "native" : "stock", trial, trial < warmups, count, elapsed);
        }
      }
    }
  }
}
