package tech.streamfusion;

import static org.apache.flink.table.api.DataTypes.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static tech.streamfusion.compat.FlinkTestSources.fromData;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.operator.NativeUdf;
import tech.streamfusion.planner.NativePlanner;
import tech.streamfusion.runtime.common.NativeParity;

class FlinkExactFloatingMathSqlHarnessTest {
  private static final String[] UNARY = {
    "EXP", "LN", "LOG10", "SIN", "COS", "TAN", "ASIN", "ACOS", "ATAN", "COSH", "SINH", "TANH",
    "COT", "DEGREES", "RADIANS", "LOG", "LOG2"
  };

  static Stream<Arguments> unaryCases() {
    return Stream.of(UNARY)
        .flatMap(
            fn ->
                Stream.of("DOUBLE", "FLOAT", "BIGINT", "DECIMAL(20,6)")
                    .map(type -> Arguments.of(fn, type)));
  }

  @ParameterizedTest
  @MethodSource("unaryCases")
  void exactMathKeepsTypesAndSpecialValues(String function, String type) throws Exception {
    assertFalse(Boolean.getBoolean("streamfusion.expression.allowIncompatible"));
    assertFalse(Boolean.getBoolean("streamfusion.expression." + function + ".allowIncompatible"));
    String operand = "CAST(x AS " + type + ")";
    compare(
        () -> input(type.equals("DOUBLE") || type.equals("FLOAT")),
        "SELECT id, "
            + function
            + "("
            + operand
            + "), "
            + "CASE WHEN id < 0 THEN "
            + function
            + "("
            + operand
            + ") ELSE 1E0 END FROM src");
  }

  @ParameterizedTest
  @ValueSource(strings = {"TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DECIMAL"})
  void directNumericInputsUseTheirResolvedOverloads(String type) throws Exception {
    String expressions =
        Stream.of(UNARY).map(fn -> fn + "(v)").collect(java.util.stream.Collectors.joining(", "));
    compare(() -> typedInput(type), "SELECT " + expressions + " FROM src");
  }

  private static TableEnvironment typedInput(String type) {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    org.apache.flink.api.common.typeinfo.TypeInformation<?> info;
    switch (type) {
      case "TINYINT":
        info = Types.BYTE;
        break;
      case "SMALLINT":
        info = Types.SHORT;
        break;
      case "INT":
        info = Types.INT;
        break;
      case "BIGINT":
        info = Types.LONG;
        break;
      case "FLOAT":
        info = Types.FLOAT;
        break;
      default:
        info = Types.BIG_DEC;
    }
    Row[] rows = new Row[4];
    int[] values = {-1, 0, 42};
    for (int i = 0; i < 3; i++) {
      int n = values[i];
      Object value;
      switch (type) {
        case "TINYINT":
          value = (byte) n;
          break;
        case "SMALLINT":
          value = (short) n;
          break;
        case "INT":
          value = n;
          break;
        case "BIGINT":
          value = (long) n;
          break;
        case "FLOAT":
          value = (float) n;
          break;
        default:
          value = java.math.BigDecimal.valueOf(n);
      }
      rows[i] = Row.of(value);
    }
    rows[3] = Row.of((Object) null);
    table.createTemporaryView(
        "src", fromData(env, Types.ROW_NAMED(new String[] {"v"}, info), rows));
    return table;
  }

  static Stream<Arguments> binaryCases() {
    return Stream.of("ATAN2", "LOG")
        .flatMap(
            fn ->
                Stream.of("DOUBLE", "FLOAT", "BIGINT", "DECIMAL(20,6)")
                    .map(type -> Arguments.of(fn, type)));
  }

  @Test
  void workerQualifiedMathKeepsTheReleasedRuntimeResults() throws Exception {
    String sql = "SELECT id,EXP(x),SIN(x),COS(x),TAN(x),COT(x),POWER(x,y),LN(x),LOG10(x),LOG2(x),LOG(x,y) FROM src";
    assertWorkerMathRoutes(input(true), sql);
    compare(() -> input(true), sql);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void workerQualifiedMathCoercesDirectExactNumericColumns(boolean wide) throws Exception {
    var decimalType = wide ? DECIMAL(38, 18) : DECIMAL(18, 6);
    var type = ROW(FIELD("id", INT()), FIELD("x", decimalType), FIELD("y", decimalType),
        FIELD("n", BIGINT()));
    var rows = new ArrayList<Row>();
    var random = new java.util.Random(101908473L);
    long[] edges = {-1, 0, 1, Long.MIN_VALUE, Long.MAX_VALUE, (1L << 53) + 1};
    for (int id = 0; id < 5003; id++) {
      long x = id < edges.length ? edges[id] : random.nextLong();
      long y = id < edges.length ? edges[edges.length - 1 - id] : random.nextLong();
      long n = id < edges.length ? edges[id] : random.nextLong();
      rows.add(Row.of(id, id % 29 == 28 ? null : mathDecimal(x, y, wide),
          id % 31 == 30 ? null : mathDecimal(y, Math.abs(n / 3), wide),
          id % 43 == 42 ? null : n));
    }
    Supplier<TableEnvironment> source = () -> BuiltinFunctionParity.environment(type, rows);
    String sql = "SELECT id,EXP(x),SIN(x),COS(y),TAN(y),COT(x),POWER(x,n),LN(y),LOG10(x),LOG2(n),LOG(x,y) FROM src";
    assertWorkerMathRoutes(source.get(), sql);
    compare(source, sql);
  }

  private static java.math.BigDecimal mathDecimal(long x, long y, boolean wide) {
    if (!wide) return java.math.BigDecimal.valueOf(x % 1_000_000_000_000_000_000L, 6);
    return new java.math.BigDecimal(
        java.math.BigInteger.valueOf(x).multiply(java.math.BigInteger.valueOf(y)), 18);
  }

  private static void assertWorkerMathRoutes(TableEnvironment table, String sql) {
    var scan = NativePlanner.install(table);
    assertTrue(table.explainSql(sql).contains("NativeCalc"));
    for (String name : List.of("EXP", "SIN", "COS", "TAN", "COT", "POWER", "LN", "LOG10", "LOG2", "LOG")) {
      assertTrue(scan.functionExecutions().stream().anyMatch(route ->
          route.contains("native=[") && route.split("jvm=\\[", 2)[0].contains(name)),
          scan.explainSummary());
    }
  }

  @Test
  void computedHalfPowerKeepsTheReleasedDoubleOperand() throws Exception {
    String sql = "SELECT id, POWER(x+y,0.5), POWER(x-y,0.5) FROM src";
    assertNativePower(input(true), sql);
    compare(() -> input(true), sql);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void standardDeviationUsesExactHalfPowerAfterNativeAggregation(boolean integral) throws Exception {
    var type = ROW(FIELD("k", INT()), FIELD("v", integral ? INT() : DOUBLE()));
    var rows = List.of(
        Row.of(1, varianceInput(integral, -5)), Row.of(1, varianceInput(integral, 9)),
        Row.of(1, (Object) null), Row.of(2, (Object) null),
        Row.of(3, varianceInput(integral, 7)),
        Row.of(4, varianceInput(integral, 1)), Row.of(4, varianceInput(integral, 1)));
    Supplier<TableEnvironment> source = () -> BuiltinFunctionParity.environment(type, rows);
    String expressions = "STDDEV(v), STDDEV_POP(v), STDDEV_SAMP(v)";
    String grouped = "SELECT k, " + expressions + " FROM src GROUP BY k";
    assertNativePower(source.get(), grouped);
    compare(source, grouped);
    compare(source, "SELECT " + expressions + " FROM src WHERE k < 0");
  }

  private static Object varianceInput(boolean integral, int value) {
    return integral ? (Object) value : (double) value;
  }

  private static void assertNativePower(TableEnvironment table, String sql) {
    var scan = NativePlanner.install(table);
    assertTrue(table.explainSql(sql).contains("NativeCalc"));
    assertTrue(scan.functionExecutions().stream().anyMatch(route ->
        route.contains("native=[") && route.split("jvm=\\[", 2)[0].contains("POWER")),
        scan.explainSummary());
  }

  @Test
  void computedDoubleInputsFeedVerifiedWorkerMath() throws Exception {
    String sql = "SELECT id,EXP(x+y),SIN(x-y),COS(x+y),TAN(x-y),COT(x*y),POWER(x+y,x-y),"
        + "LN(x/y),LOG10(x+y),LOG2(x+y),LOG(x-y,x+y) FROM src";
    var table = input(true);
    var scan = NativePlanner.install(table);
    assertTrue(table.explainSql(sql).contains("NativeCalc"));
    var routes = scan.functionExecutions().stream()
        .filter(route -> route.contains("native=["))
        .map(route -> route.split("jvm=\\[", 2)[0])
        .collect(java.util.stream.Collectors.joining(" "));
    for (String function : List.of("EXP", "TAN", "COT", "POWER", "LN", "LOG", "LOG10", "LOG2")) {
      assertTrue(java.util.regex.Pattern.compile("\\b" + function + "\\b").matcher(routes).find(),
          scan.explainSummary());
    }
    compare(() -> input(true), sql);
    compare(() -> input(true), sql + " WHERE id<0");
  }

  @Test
  void qualifiedArmWorkersDoNotRegisterTheMathEvaluator() throws Exception {
    var function = new ArmMathFallback();
    var descriptor = NativeUdf.Descriptor.forArmMathFallback(function,
        ArmMathFallback.class.getMethod("eval", Double.class),
        new int[] {NativeUdf.TYPE_DOUBLE}, NativeUdf.TYPE_DOUBLE);
    var binding = new NativeUdf.Binding(new NativeUdf.Descriptor[] {descriptor}, new int[] {0});
    try {
      int sine = tech.streamfusion.planner.common.CertifiedOp.ARM_SIN;
      long[] bound = binding.bind(new long[] {0, NativeUdf.TYPE_DOUBLE, sine});
      assertEquals(Native.hasVerifiedArmMath(), bound[0] == -1L);
      int certificate = Native.hasVerifiedArmMath() && Runtime.version().feature() == 17
          ? tech.streamfusion.planner.common.CertifiedOp.ARM_SIN_FUSED : sine;
      assertEquals(certificate, bound[2]);
    } finally {
      binding.unbind();
    }
  }

  @Test
  void qualifiedHalfPowerWorkersDoNotRegisterTheMathEvaluator() throws Exception {
    var function = new ArmMathFallback();
    var descriptor = NativeUdf.Descriptor.forHalfPowerFallback(function,
        ArmMathFallback.class.getMethod("eval", Double.class),
        new int[] {NativeUdf.TYPE_DOUBLE}, NativeUdf.TYPE_DOUBLE);
    var binding = new NativeUdf.Binding(new NativeUdf.Descriptor[] {descriptor}, new int[] {0});
    boolean linuxTemurin17 = "Linux".equals(System.getProperty("os.name"))
        && "amd64".equals(System.getProperty("os.arch"))
        && "Temurin-17.0.17+10".equals(System.getProperty("java.vendor.version"))
        && "OpenJDK 64-Bit Server VM".equals(System.getProperty("java.vm.name"));
    try {
      assertEquals(Native.hasVerifiedArmMath() || linuxTemurin17,
          binding.bind(new long[] {0})[0] == -1L);
    } finally {
      binding.unbind();
    }
  }

  public static final class ArmMathFallback extends org.apache.flink.table.functions.ScalarFunction {
    public Double eval(Double input) {
      return input;
    }
  }

  @ParameterizedTest
  @MethodSource("angleInputs")
  void directAnglesInverseTrigAndHyperbolicUseExactNativeMath(org.apache.flink.table.types.DataType type,
      java.util.function.LongFunction<Object> value) throws Exception {
    long[] edges = {0, Long.MIN_VALUE, 1, 0x0010000000000000L, 0x7fefffffffffffffL,
        0x7ff0000000000000L, 0xfff0000000000000L, 0x7ff8000000000000L,
        0x408633ce8fb9f87cL, 0x408633ce8fb9f87dL, 0x408633ce8fb9f87eL,
        0x3fd62e42ffffffffL, 0x3fd62e4300000000L, 0x4036000000000000L};
    var rows = new ArrayList<Row>();
    var random = new java.util.Random(8123721L);
    for (int id = 0; id < 5003; id++) {
      long bits = id < edges.length ? edges[id] : random.nextLong();
      long second = id < edges.length * edges.length ? edges[id % edges.length] : random.nextLong();
      rows.add(Row.of(id, id % 37 == 36 ? null : value.apply(bits),
          id % 41 == 40 ? null : value.apply(second)));
    }
    String powers = type.getLogicalType().is(org.apache.flink.table.types.logical.LogicalTypeRoot.DOUBLE)
        ? ",POWER(v,0),POWER(v,1),POWER(v,2)" : "";
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id,DEGREES(v),RADIANS(v),ASIN(v),ACOS(v),ATAN(v),ATAN2(v,w),SINH(v),COSH(v),TANH(v)"
            + powers + " FROM src",
        false, ROW(FIELD("id", INT()), FIELD("v", type), FIELD("w", type)), rows);
  }

  static Stream<Arguments> angleInputs() {
    return Stream.of(
        angleInput(DOUBLE(), Double::longBitsToDouble),
        angleInput(FLOAT(), bits -> Float.intBitsToFloat((int) (bits ^ (bits >>> 32)))),
        angleInput(BIGINT(), bits -> bits),
        angleInput(DECIMAL(18, 6),
            bits -> java.math.BigDecimal.valueOf(bits % 1_000_000_000_000_000_000L, 6)),
        angleInput(DECIMAL(38, 18), bits -> new java.math.BigDecimal(
            java.math.BigInteger.valueOf(bits).multiply(java.math.BigInteger.valueOf(bits / 10)), 18)));
  }

  private static Arguments angleInput(org.apache.flink.table.types.DataType type,
      java.util.function.LongFunction<Object> value) {
    return Arguments.of(type, value);
  }

  @ParameterizedTest
  @MethodSource("binaryCases")
  void binaryMathPreservesDomainResults(String function, String type) throws Exception {
    compare(
        () -> input(type.equals("DOUBLE") || type.equals("FLOAT")),
        "SELECT id, " + function + "(CAST(x AS " + type + "), CAST(y AS " + type + ")) FROM src");
  }

  static Stream<Arguments> roundingCases() {
    return Stream.of("ROUND", "TRUNCATE")
        .flatMap(
            fn ->
                Stream.of("FLOAT", "DOUBLE", "TINYINT", "SMALLINT", "INT", "BIGINT")
                    .filter(
                        type ->
                            !fn.equals("TRUNCATE")
                                || !(type.equals("TINYINT") || type.equals("SMALLINT")))
                    .map(type -> Arguments.of(fn, type)));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void literalFloatingScalesUseExactNativeRounding(boolean single) throws Exception {
    double[] edge = {0, -0.0, 0.5, -0.5, 1.005, 2.675, 999.5, 1.0e19, 9.9e19,
        Double.MIN_NORMAL, Double.MIN_VALUE, -Double.MIN_VALUE, 4.9e-19, 5.0e-19,
        Math.nextDown(0.5), Math.nextUp(0.5), 1.1754944e-38};
    var random = new java.util.Random(1283771L);
    var rows = new ArrayList<Row>();
    for (int id = 0; id < 5003; id++) {
      double value = id < edge.length ? edge[id]
          : Math.scalb(random.nextDouble() - 0.5, random.nextInt(186) - 120);
      if (id % 53 == 0 && id >= edge.length) rows.add(Row.of(id, (Object) null));
      else if (single) rows.add(Row.of(id, (float) value));
      else rows.add(Row.of(id, value));
    }
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id,ROUND(v),ROUND(v,-2),ROUND(v,2),ROUND(v,38),ROUND(v,-38),"
            + "TRUNCATE(v),TRUNCATE(v,-2),TRUNCATE(v,18),TRUNCATE(v,-38) FROM src",
        false, ROW(FIELD("id", INT()), FIELD("v", single ? FLOAT() : DOUBLE())), rows);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void narrowRuntimeScalesUseExactNativeRounding(boolean single) throws Exception {
    double[] values = {0, -0.0, 0.5, 1.005, -2.675, 999.5, 9.9e19, Double.MIN_VALUE};
    var rows = new ArrayList<Row>();
    for (int id = 0; id < 256; id++) {
      double value = values[id % values.length];
      int scale = id == 0 ? Short.MIN_VALUE : id == 1 ? Short.MAX_VALUE : (id / 3) % 41 - 20;
      Object floatingValue = single ? (Object) (float) value : value;
      Object scaleValue = single ? (Object) (byte) scale : (short) scale;
      rows.add(Row.of(id, id % 29 == 28 ? null : floatingValue,
          id % 17 == 16 ? null : scaleValue));
    }
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id,ROUND(v,p),TRUNCATE(v,p),CASE WHEN id<100 THEN ROUND(v,p) ELSE v END FROM src",
        false, ROW(FIELD("id", INT()), FIELD("v", single ? FLOAT() : DOUBLE()),
            FIELD("p", single ? TINYINT() : SMALLINT())), rows);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void boundedIntegerScaleExpressionsUseNativeRounding(boolean single) throws Exception {
    var rows = new ArrayList<Row>();
    double[] values = {-0.0, 0.5, 1.005, -2.675, 999.5, 9.9e19, Double.MIN_VALUE};
    for (int id = 0; id < 5003; id++) {
      double value = values[id % values.length];
      Object floatingValue = single ? (Object) (float) value : value;
      Integer scale = id < 2 ? id == 0 ? Integer.MIN_VALUE : Integer.MAX_VALUE : id % 60 - 30;
      rows.add(Row.of(id, id % 29 == 28 ? null : floatingValue, id % 17 == 16 ? null : scale));
    }
    FlinkBooleanStringCastSqlHarnessTest.assertRuntimeCasts(
        "SELECT id,ROUND(v,LEAST(2,GREATEST(-2,p))),"
            + "TRUNCATE(v,GREATEST(-4,p)),"
            + "ROUND(v,CASE WHEN MOD(id,3)=0 THEN -5 WHEN id<7 THEN 2 ELSE NULL END) FROM src",
        false, ROW(FIELD("id", INT()), FIELD("v", single ? FLOAT() : DOUBLE()), FIELD("p", INT())),
        rows);
  }

  @ParameterizedTest
  @ValueSource(strings = {"ROUND", "TRUNCATE"})
  void integerScaleColumnsUseTheNativeKernelAndKeepExtremeFailures(String function)
      throws Exception {
    String expression = function + "(x,n)";
    var plan = NativePlanner.explain(input(false), "SELECT " + expression + " FROM src");
    assertTrue(plan.contains("nativeFunctions=[" + function + "]"), plan);
    assertTrue(plan.contains("jvmFunctions=[" + function + "]"), plan);
    compare(() -> input(false), "SELECT id," + expression + " FROM src");
    compare(() -> environment(Row.of(0, 0.0, 1.0, Integer.MIN_VALUE)),
        "SELECT id," + expression + " FROM src");
    var failure = NativeFailureParity.run(
        () -> environment(Row.of(0, 1.0, 1.0, Integer.MIN_VALUE)),
        "SELECT " + expression + " FROM src");
    failure.assertFailure(ArithmeticException.class, "Underflow",
        NativeFailureParity.Phase.ROW_EVALUATION, NativeFailureParity.Route.NATIVE);
  }

  @ParameterizedTest
  @MethodSource("roundingCases")
  void roundingKeepsRuntimeScalesAndNestedConsumers(String function, String type) throws Exception {
    assertFalse(Boolean.getBoolean("streamfusion.expression.ROUND.allowIncompatible"));
    String x = "CAST(x AS " + type + ")";
    compare(
        () -> input(false),
        "SELECT id, "
            + function
            + "("
            + x
            + "), "
            + function
            + "("
            + x
            + ", n), "
            + function
            + "("
            + x
            + ", -2), "
            + "CAST("
            + function
            + "("
            + x
            + ", n) AS STRING) FROM src");
  }

  @ParameterizedTest
  @ValueSource(strings = {"TINYINT", "SMALLINT"})
  void narrowIntegerTruncateRetainsHostCompilationFailure(String type) {
    var comparison =
        NativeFailureParity.run(
            () -> input(false), "SELECT TRUNCATE(CAST(x AS " + type + "), n) FROM src");
    assertTrue(comparison.host().failure() != null, comparison.toString());
    comparison.assertFailure(
        comparison.host().rootCause().getClass(),
        "Assignment conversion not possible",
        comparison.host().phase(),
        NativeFailureParity.Route.FALLBACK);
  }

  static Stream<Arguments> failureCases() {
    return Stream.of("ROUND", "TRUNCATE")
        .flatMap(
            fn ->
                Stream.of(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)
                    .flatMap(
                        value ->
                            Stream.of("DOUBLE", "FLOAT")
                                .map(type -> Arguments.of(fn, value, type))));
  }

  @ParameterizedTest
  @MethodSource("failureCases")
  void roundingFailuresAndUnselectedBranchesMatchHost(String function, double value, String type)
      throws Exception {
    Supplier<TableEnvironment> source = () -> environment(Row.of(0, value, 1.0, 2));
    String call = function + "(CAST(x AS " + type + "), n)";
    var comparison = NativeFailureParity.run(source, "SELECT " + call + " FROM src");
    assertTrue(comparison.host().failure() != null, comparison.toString());
    var cause = comparison.host().rootCause();
    comparison.assertFailure(
        cause.getClass(),
        String.valueOf(cause.getMessage()),
        NativeFailureParity.Phase.ROW_EVALUATION,
        NativeFailureParity.Route.NATIVE);
    compare(source, "SELECT CASE WHEN id = 0 THEN 1E0 ELSE " + call + " END FROM src");
    compare(source, "SELECT id FROM src WHERE id <> 0 AND " + call + " > 0", "NativeFilter");
  }

  @ParameterizedTest
  @ValueSource(strings = {"TAN(x)", "COSH(x)", "TRUNCATE(x, n)"})
  void exactMathComposesWithGroupedIntegerSums(String expression) throws Exception {
    Supplier<TableEnvironment> source =
        () -> {
          var table = input(false);
          table.getConfig().set("table.exec.mini-batch.enabled", "true");
          table.getConfig().set("table.exec.mini-batch.allow-latency", "1 h");
          table.getConfig().set("table.exec.mini-batch.size", "32");
          return table;
        };
    String sql =
        "SELECT MOD(id, 4), SUM(CAST("
            + expression
            + " * 1000 AS BIGINT)) FROM src GROUP BY MOD(id, 4)";
    compare(source, sql, "NativeColumnarGroupAggregate");
    assertTrue(NativePlanner.explain(source.get(), sql).contains("NativeCalc"));
  }

  private static void compare(Supplier<TableEnvironment> source, String sql) throws Exception {
    compare(source, sql, "NativeCalc");
  }

  private static void compare(Supplier<TableEnvironment> source, String sql, String operator)
      throws Exception {
    var expected = source.get().sqlQuery(sql).getResolvedSchema().getColumnDataTypes();
    var table = source.get();
    NativePlanner.install(table);
    assertEquals(expected, table.sqlQuery(sql).getResolvedSchema().getColumnDataTypes());
    String plan = NativePlanner.explain(source.get(), sql);
    NativeParity.assertParity(source, sql);
    assertTrue(plan.contains(operator), plan);
  }

  private static TableEnvironment input(boolean special) {
    List<Double> values =
        new ArrayList<>(
            java.util.Arrays.asList(
                null,
                0.0,
                -0.0,
                1.0,
                -1.0,
                0.46,
                -0.46,
                2.675,
                -2.675,
                42.0,
                123.456,
                -123.456,
                1.2345678901234567,
                Double.MIN_VALUE,
                Double.MIN_NORMAL));
    if (special)
      values.addAll(
          List.of(
              Double.MAX_VALUE,
              -Double.MAX_VALUE,
              Double.NaN,
              Double.POSITIVE_INFINITY,
              Double.NEGATIVE_INFINITY));
    Integer[] scales = {null, -3, -1, 0, 1, 2, 6, 18};
    Row[] rows = new Row[values.size() * values.size()];
    for (int i = 0; i < rows.length; i++) {
      rows[i] =
          Row.of(
              i,
              values.get(i / values.size()),
              values.get(i % values.size()),
              scales[i % scales.length]);
    }
    return environment(rows);
  }

  private static TableEnvironment environment(Row... rows) {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    var table = StreamTableEnvironment.create(env);
    table.createTemporaryView(
        "src",
        fromData(
            env,
            Types.ROW_NAMED(
                new String[] {"id", "x", "y", "n"},
                Types.INT,
                Types.DOUBLE,
                Types.DOUBLE,
                Types.INT),
            rows));
    return table;
  }
}
