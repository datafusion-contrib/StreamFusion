package tech.streamfusion.planner;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Locale;
import org.apache.calcite.rel.core.Project;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.internal.TableImpl;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.operations.PlannerQueryOperation;
import org.apache.flink.table.runtime.typeutils.ExternalTypeInfo;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeParser;
import org.apache.flink.types.Row;
import tech.streamfusion.operator.NativeUdf;

/** Actual released SQL/encoder controls for prepared scalar expressions. */
public final class IntegralExpressionBenchmarkFunctions {
  private static NativeUdf.Binding binding;
  private static FlinkExpressionFunction stock;
  private static RowData[] rows;
  private static String type;
  private static LogicalTypeRoot outputRoot;
  private static LogicalTypeRoot[] outputRoots;
  private static boolean booleanOutput;
  private static boolean longOutput;
  private static boolean stringOutput;
  private static volatile long consumed;
  private static final String JSON_SCALAR_LONG_TEXT = "0123456789".repeat(64);
  private static final long[] TIMESTAMP_EPOCHS = {Long.MIN_VALUE, Long.MAX_VALUE,
      -62135596800000L, -12219292800000L, -2208988800000L, -86400001, -1, 0, 1,
      951827696123L, 1706659200000L, 1710037800000L, 253402300799999L};
  private static final long[] EPOCH_MILLIS = {Long.MIN_VALUE, Long.MAX_VALUE,
      -62167219200001L, -62167219200000L, -62167219199999L,
      253402300799999L, 253402300800000L, -62135596800000L, -12219292800000L,
      -86400001, -1, 0, 1, 951827696123L, 1706659200000L, 1710037800000L};
  private static final long[] EPOCH_SECONDS = {Long.MIN_VALUE, Long.MAX_VALUE,
      Long.MIN_VALUE / 1000 - 1, Long.MAX_VALUE / 1000 + 1,
      -62167219201L, -62167219200L, -62167219199L, 253402300798L,
      253402300799L, 253402300800L, -62135596800L, -12219292800L,
      -86401, -1, 0, 1, 951827696, 1706659200, 1710037800};

  private IntegralExpressionBenchmarkFunctions() {}

  public static String register(String element, boolean nullable, boolean binary, int count)
      throws Exception {
    Thread.currentThread().setContextClassLoader(IntegralExpressionBenchmarkFunctions.class.getClassLoader());
    type = element;
    boolean javaStrings = "1".equals(System.getenv("SF_INTEGRAL_JAVA_STRINGS"));
    var environment = javaStrings ? StreamExecutionEnvironment.getExecutionEnvironment() : null;
    var table = javaStrings ? StreamTableEnvironment.create(environment)
        : TableEnvironment.create(EnvironmentSettings.inStreamingMode());
    boolean timestampInput = type.startsWith("TIMESTAMP_LTZ(") || epochMillisInput() || epochSecondsInput();
    if (timestampInput) table.getConfig().setLocalTimeZone(
        java.time.ZoneId.of(System.getProperty("sf.integral.zone", "UTC")));
    table.getConfig().set("table.exec.legacy-cast-behaviour",
        Boolean.getBoolean("sf.integral.legacy") ? "ENABLED" : "DISABLED");
    String declaration = ("plain-timestamp".equals(System.getenv("SF_INTEGRAL_CORPUS"))
        ? type.replace("TIMESTAMP_LTZ(", "TIMESTAMP(") : type) + (nullable ? "" : " NOT NULL");
    String secondary = System.getProperty("sf.integral.secondaryType", "");
    if (!secondary.isEmpty() && !List.of("TINYINT", "SMALLINT", "INT", "BIGINT", "DOUBLE", "VARCHAR(4096)").contains(secondary))
      throw new IllegalArgumentException("Unsupported secondary input " + secondary);
    String secondaryDeclaration = secondary + (nullable ? "" : " NOT NULL");
    if (javaStrings) {
      if (!type.equals("VARCHAR(4096)") || !secondary.equals("INT") || binary)
        throw new IllegalArgumentException("Java-string input requires VARCHAR(4096), INT and GenericRowData");
      var text = DataTypes.VARCHAR(4096);
      var integer = DataTypes.INT();
      var sourceType = DataTypes.ROW(DataTypes.FIELD("v", nullable ? text : text.notNull()),
          DataTypes.FIELD("n", nullable ? integer : integer.notNull()));
      ((StreamTableEnvironment) table).createTemporaryView("inputs",
          tech.streamfusion.compat.FlinkTestSources.fromData(environment,
              List.of(Row.of("fixture", 0)), ExternalTypeInfo.<Row>of(sourceType)),
          Schema.newBuilder().fromRowDataType(sourceType).build());
    } else {
      table.executeSql("CREATE TABLE inputs(v " + declaration
          + (secondary.isEmpty() ? "" : ",n " + secondaryDeclaration)
          + ") WITH ('connector'='datagen')");
    }
    String expression = System.getProperty("sf.integral.expression", "ABS(v+CAST(1 AS $TYPE))")
        .replace("$TYPE", type);
    var query = ((TableImpl) table.sqlQuery("SELECT " + expression + " FROM inputs")).getQueryOperation();
    var project = (Project) ((PlannerQueryOperation) query).getCalciteTree();
    LogicalType inputType = LogicalTypeParser.parse(declaration, getLoader());
    LogicalType[] inputTypes = secondary.isEmpty() ? new LogicalType[] {inputType}
        : new LogicalType[] {inputType, LogicalTypeParser.parse(secondaryDeclaration, getLoader())};
    LogicalType outputType = FlinkTypeFactory.toLogicalType(project.getProjects().get(0).getType());
    LogicalType[] outputTypes = project.getProjects().stream()
        .map(node -> FlinkTypeFactory.toLogicalType(node.getType())).toArray(LogicalType[]::new);
    outputRoots = java.util.Arrays.stream(outputTypes).map(LogicalType::getTypeRoot)
        .toArray(LogicalTypeRoot[]::new);
    outputRoot = outputType.getTypeRoot();
    booleanOutput = outputType.getTypeRoot() == LogicalTypeRoot.BOOLEAN;
    longOutput = outputType.getTypeRoot() == LogicalTypeRoot.BIGINT;
    stringOutput = outputType.getTypeRoot() == LogicalTypeRoot.VARCHAR
        || outputType.getTypeRoot() == LogicalTypeRoot.CHAR;
    stock = FlinkExpressionGenerator.generate(project.getProjects(), null,
        inputTypes, RowType.of(outputTypes), table.getConfig(), getLoader());
    var context = new FunctionContext(null) {
      @Override public ClassLoader getUserCodeClassLoader() { return getLoader(); }
    };
    stock.open(context);
    boolean previous = Boolean.getBoolean("sf.integral.previous");
    boolean fallbackControl = Boolean.getBoolean("sf.integral.fallbackControl");
    if (fallbackControl && !previous)
      throw new IllegalStateException("A fallback control requires the preceding encoder");
    String fallbackReason = null;
    boolean wholeCalc = Boolean.getBoolean("sf.integral.wholeCalc");
    if (outputTypes.length > 1 && !wholeCalc)
      throw new IllegalArgumentException("Multiple benchmark results require whole-Calc encoding");
    if (wholeCalc && fallbackControl)
      throw new IllegalArgumentException("A whole-Calc control must use its production encoder");
    var encoded = fallbackControl ? null : wholeCalc
        ? RexExpression.encodeCalc(org.apache.calcite.rel.logical.LogicalCalc.create(
            project.getInput(), org.apache.calcite.rex.RexProgram.create(
                project.getInput().getRowType(), project.getProjects(), null, project.getRowType(),
                project.getCluster().getRexBuilder())))
        : RexExpression.encode(project.getProjects().get(0), project);
    if (fallbackControl) {
      var constructor = RexExpression.class.getDeclaredConstructor();
      constructor.setAccessible(true);
      encoded = constructor.newInstance();
      var configure = RexExpression.class.getDeclaredMethod("configure", org.apache.flink.table.api.TableConfig.class);
      configure.setAccessible(true);
      configure.invoke(encoded, table.getConfig());
      var emit = RexExpression.class.getDeclaredMethod("emit", org.apache.calcite.rex.RexNode.class);
      emit.setAccessible(true);
      if (!(Boolean) emit.invoke(encoded, project.getProjects().get(0))) {
        var reason = RexExpression.class.getDeclaredField("reason");
        reason.setAccessible(true);
        fallbackReason = (String) reason.get(encoded);
        String expectedReason = System.getProperty("sf.integral.fallbackReason", "");
        if (fallbackReason == null || (expectedReason.isEmpty()
            ? !fallbackReason.startsWith("unsupported TRY_CAST DECIMAL")
            : !fallbackReason.equals(expectedReason)))
          throw new IllegalStateException("Unexpected preceding fallback: " + fallbackReason);
        encoded = null;
      } else {
        throw new IllegalStateException("Expected the preceding encoder to reject this signature");
      }
    }
    if (encoded == null && !fallbackControl)
      throw new IllegalStateException("Expected an admitted integer expression");
    var serializer = new RowDataSerializer(RowType.of(inputTypes));
    rows = new RowData[count];
    boolean runtimeJsonPath = "json-runtime-path".equals(System.getenv("SF_INTEGRAL_CORPUS"));
    boolean runtimeValueSize = "json-runtime-value-size".equals(System.getenv("SF_INTEGRAL_CORPUS"));
    boolean runtimeJsonQuery = "json-runtime-query".equals(System.getenv("SF_INTEGRAL_CORPUS"));
    boolean jsonNumericFilter = "json-numeric-filter".equals(System.getenv("SF_INTEGRAL_CORPUS"));
    boolean runtimeNumericFilter = jsonNumericFilter && !secondary.isEmpty();
    boolean runtimeTerminalSelector = "json-terminal-selector".equals(System.getenv("SF_INTEGRAL_CORPUS"));
    boolean runtimeMember = "json-runtime-member".equals(System.getenv("SF_INTEGRAL_CORPUS"));
    boolean runtimeFloatingRound = "floating-runtime-round".equals(System.getenv("SF_INTEGRAL_CORPUS"));
    for (int i = 0; i < count; i++) {
      Object primary = nullable && i % 7 == 0 ? null : value(type, i);
      RowData row;
      if (secondary.isEmpty()) {
        row = GenericRowData.of(primary);
      } else {
        Object second = nullable && i % 11 == 0 ? null
            : runtimeFloatingRound ? (i + 3) % 17 - 8
            : runtimeNumericFilter
                ? StringData.fromString(RUNTIME_JSON_NUMERIC_PATHS[(i + 3) % RUNTIME_JSON_NUMERIC_PATHS.length])
            : runtimeTerminalSelector
                ? StringData.fromString(RUNTIME_JSON_TERMINAL_PATHS[(i + 3) % RUNTIME_JSON_TERMINAL_PATHS.length])
            : runtimeMember
                ? StringData.fromString(RUNTIME_JSON_MEMBER_PATHS[(i + 3) % RUNTIME_JSON_MEMBER_PATHS.length])
            : runtimeValueSize
                ? StringData.fromString(RUNTIME_JSON_VALUE_SIZE_PATHS[(i + 3) % RUNTIME_JSON_VALUE_SIZE_PATHS.length])
            : runtimeJsonPath || runtimeJsonQuery
                ? StringData.fromString(runtimeJsonPath(i + 3, runtimeJsonQuery))
            : value(secondary, i + 3);
        row = GenericRowData.of(primary, second);
      }
      rows[i] = binary ? serializer.toBinaryRow(row).copy() : row;
    }
    if (fallbackControl) {
      System.err.println("PREVIOUS_FALLBACK," + fallbackReason);
      return new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(
          Map.of("fallback", true, "reason", fallbackReason));
    }
    boolean previousNative = Boolean.getBoolean("sf.integral.previousNative");
    boolean workerArmMath = Boolean.getBoolean("sf.integral.workerArmMath");
    boolean rawJson = !previous && "json-raw".equals(System.getenv("SF_INTEGRAL_CORPUS"));
    String hybridBuiltin = null;
    if (!previous) {
      if (rawJson) hybridBuiltin = System.getProperty("sf.integral.expression").startsWith("JSON_OBJECT")
          ? "JSON_OBJECT" : "JSON_ARRAY";
      else if (runtimeJsonPath || runtimeValueSize) hybridBuiltin = "JSON_VALUE";
      else if (runtimeJsonQuery || runtimeNumericFilter || runtimeTerminalSelector || runtimeMember) hybridBuiltin = "JSON_QUERY";
      else if (runtimeFloatingRound) hybridBuiltin = "ROUND";
    }
    if (!workerArmMath && hybridBuiltin == null
        && (previous && !previousNative) == encoded.jvmFunctionCalls().isEmpty())
      throw new IllegalStateException("Unexpected encoder route: " + encoded.jvmFunctionCalls());
    if (!previous && encoded.nativeFunctionCalls().isEmpty())
      throw new IllegalStateException("Expected the intended native function before constant folding");
    String requiredFunction = System.getenv("SF_INTEGRAL_REQUIRED_FUNCTION");
    if (requiredFunction != null && !(previous && !previousNative ? encoded.jvmFunctionCalls()
        : encoded.nativeFunctionCalls()).contains(requiredFunction))
      throw new IllegalStateException("Missing intended function " + requiredFunction
          + ": native=" + encoded.nativeFunctionCalls() + ", jvm=" + encoded.jvmFunctionCalls());
    if (hybridBuiltin != null && (!encoded.nativeFunctionCalls().contains(hybridBuiltin)
        || !encoded.jvmFunctionCalls().contains(hybridBuiltin))) {
      throw new IllegalStateException("Expected native " + hybridBuiltin + " and its Flink fallback");
    }
    binding = encoded.udfBinding();
    long[] constants = binding.bind(encoded.longs(), context);
    int[] payload = encoded.payload().clone();
    if (workerArmMath) {
      int[] kinds = encoded.kinds();
      int certified = 0;
      for (int i = 0; i < kinds.length; i++) {
        if (kinds[i] != tech.streamfusion.planner.common.ExpressionKind.CERTIFIED_BUILTIN.code()) continue;
        if (constants[payload[i]] != -1L)
          throw new IllegalStateException("Expected native evaluation without registering a math evaluator");
        certified++;
      }
      if (certified != outputTypes.length)
        throw new IllegalStateException("Expected a verified native math route for every projection");
    }
    if (javaStrings) {
      int caseKind = tech.streamfusion.planner.common.ExpressionKind.REPRESENTED_STRING_CASE.code();
      int caseSelectKind = tech.streamfusion.planner.common.ExpressionKind.REPRESENTED_STRING_CASE_SELECT.code();
      int[] offsets = {-1, -1};
      int[] kinds = encoded.kinds();
      for (int i = 0; i < kinds.length; i++) {
        if (kinds[i] != caseKind && kinds[i] != caseSelectKind) continue;
        int mode = payload[i] == -1 ? 1 : 0;
        if (offsets[mode] == -1) {
          offsets[mode] = constants.length;
          constants = tech.streamfusion.operator.JdkCharacterTable.appendCaseMappings(constants, mode == 1);
        }
        payload[i] = offsets[mode];
      }
    }
    var program = new java.util.LinkedHashMap<String,Object>(Map.of(
        "kinds", encoded.kinds(), "payload", payload,
        "child_counts", encoded.childCounts(), "longs", constants,
        "doubles", encoded.doubles(), "strings", encoded.strings(),
        "boolean_output", booleanOutput, "string_output", stringOutput,
        "long_output", longOutput, "integer_output", outputType.getTypeRoot().name()));
    program.put("projection_roots", wholeCalc ? encoded.projectionRoots() : new int[] {0});
    program.put("output_count", outputTypes.length);
    return new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(program);
  }

  /** A rejected native signature runs in Java on RowData in the actual preceding implementation. */
  public static void main(String[] args) throws Exception {
    String element = args[0];
    boolean nullable = Boolean.parseBoolean(args[1]);
    boolean binary = Boolean.parseBoolean(args[2]);
    int count = Integer.parseInt(args[3]);
    int loops = Integer.parseInt(args[4]);
    int warmups = Integer.parseInt(args[5]);
    int runs = Integer.parseInt(args[6]);
    try {
      var route = new com.fasterxml.jackson.databind.ObjectMapper()
          .readTree(register(element, nullable, binary, count));
      if (!route.path("fallback").asBoolean())
        throw new IllegalStateException("This control must verify stock fallback");
      long expected = measure(1)[1] * loops;
      for (int trial = 0; trial < warmups + runs; trial++) {
        for (int turn = 0; turn < 2; turn++) {
          int engine = (trial + turn) & 1;
          long[] measured = measure(loops);
          if (measured[1] != expected) throw new IllegalStateException("Fallback checksum differs");
          System.out.printf(Locale.ROOT, "integral_expression,%s,%s,%s,%d,%d,%d,%s,%s,%d,%d%n",
              element, nullable, binary, count, count * loops, trial, trial < warmups,
              engine == 0 ? "flink" : "previous", measured[0], measured[1]);
        }
      }
    } finally {
      close();
    }
  }

  private static ClassLoader getLoader() {
    return IntegralExpressionBenchmarkFunctions.class.getClassLoader();
  }

  private static Object value(String type, int row) {
    long v = row * 7919L;
    switch (type) {
      case "ARRAY<INT>":
      case "ARRAY<VARCHAR(128)>":
      case "ROW<z INT,a VARCHAR(128)>":
        return jsonContainerInput(type, row);
      case "VARCHAR(4096)": return org.apache.flink.table.data.StringData.fromString(
          jsonInputText(row));
      case "BOOLEAN": return row % 2 == 0;
      case "DOUBLE": return doubleValue(row);
      case "TINYINT": return row % 17 == 0 ? Byte.MIN_VALUE : (byte) v;
      case "SMALLINT": return row % 17 == 0 ? Short.MIN_VALUE : (short) v;
      case "INT": return row % 17 == 0 ? Integer.MIN_VALUE : (int) ((row % 2 == 0 ? -1L : 1L) * v);
      case "BIGINT": return epochSecondsInput() ? epochSeconds(row)
          : epochMillisInput() ? epochMillis(row) : row % 17 == 0 ? Long.MIN_VALUE
          : (row % 2 == 0 ? -1L : 1L) * (9007199254740993L + v);
      case "TIMESTAMP_LTZ(3)": return org.apache.flink.table.data.TimestampData.fromEpochMillis(
          temporalMillis(row));
      case "TIMESTAMP_LTZ(9)": return org.apache.flink.table.data.TimestampData.fromEpochMillis(
          temporalMillis(row), (row * 7919) % 1000000);
      default:
        if (!type.startsWith("DECIMAL(") || !type.endsWith(")"))
          throw new IllegalArgumentException(type);
        String[] decimal = type.substring(8, type.length() - 1).split(",");
        int precision = Integer.parseInt(decimal[0]);
        int scale = Integer.parseInt(decimal[1]);
        if ("arm-decimal-math".equals(System.getenv("SF_INTEGRAL_CORPUS"))) {
          return DecimalData.fromBigDecimal(BigDecimal.valueOf(row % 99999, scale), precision, scale);
        }
        if ("decimal-epoch".equals(System.getenv("SF_INTEGRAL_CORPUS"))) {
          var values = decimalEpochCoefficients(precision, scale);
          return DecimalData.fromBigDecimal(new BigDecimal(values.get(row % values.size()), scale),
              precision, scale);
        }
        BigInteger maximum = BigInteger.TEN.pow(precision).subtract(BigInteger.ONE);
        boolean decimalTruth = "decimal-truth".equals(System.getenv("SF_INTEGRAL_CORPUS"));
        BigInteger unscaled = decimalTruth && row % 17 == 2 ? BigInteger.ZERO
            : row % 17 == 0 ? maximum : row % 17 == 1 ? maximum.negate()
            : BigInteger.valueOf((row % 2 == 0 ? -1L : 1L)
                * (precision == 4 ? v % 10000 : 9007199254740993L + v));
        return DecimalData.fromBigDecimal(new BigDecimal(unscaled, scale), precision, scale);
    }
  }

  public static Object jsonContainerInput(String type, int row) {
    if (type.startsWith("ROW<"))
      return GenericRowData.of(row % 11 == 0 ? null : jsonContainerInteger(row),
          row % 13 == 0 ? null : org.apache.flink.table.data.StringData.fromString(jsonContainerText(row)));
    int width = Integer.parseInt(System.getenv().getOrDefault("SF_INTEGRAL_CONTAINER_WIDTH", "4"));
    Object[] values = new Object[row % 13 == 0 ? 0 : width];
    for (int index = 0; index < values.length; index++) {
      int position = row + index;
      values[index] = position % 11 == 0 ? null : type.equals("ARRAY<INT>")
          ? jsonContainerInteger(position)
          : org.apache.flink.table.data.StringData.fromString(jsonContainerText(position));
    }
    return new org.apache.flink.table.data.GenericArrayData(values);
  }

  private static int jsonContainerInteger(int index) {
    return index % 17 == 0 ? Integer.MIN_VALUE : index * 7919;
  }

  public static String jsonContainerText(int index) {
    return "text-" + index % 1024 + "/\\\"\u0000\ud83d\ude00";
  }

  public static List<BigInteger> decimalEpochCoefficients(int precision, int scale) {
    BigInteger limit = BigInteger.TEN.pow(precision);
    BigInteger factor = BigInteger.TEN.pow(scale);
    var values = new java.util.ArrayList<BigInteger>(List.of(
        BigInteger.ZERO, BigInteger.ONE, BigInteger.ONE.negate(),
        limit.subtract(BigInteger.ONE), BigInteger.ONE.subtract(limit)));
    for (long integer : new long[] {0, -1, 1, -86401, 951827696, 1706659200,
        -62167219200L, 253402300799L, 253402300800L, -62167219200000L,
        253402300799999L, 253402300800000L, Long.MIN_VALUE, Long.MAX_VALUE}) {
      for (int wrap : new int[] {0, -1, 1}) {
        BigInteger base = BigInteger.valueOf(integer)
            .add(BigInteger.ONE.shiftLeft(64).multiply(BigInteger.valueOf(wrap))).multiply(factor);
        for (int fraction : new int[] {-1, 0, 1}) {
          BigInteger coefficient = base.add(BigInteger.valueOf(fraction));
          if (coefficient.abs().compareTo(limit) < 0) values.add(coefficient);
        }
      }
    }
    return values;
  }

  public static String jsonScalarText(int row) {
    switch (row % 8) {
      case 0: return "";
      case 1: return "plain";
      case 2: return "a/b\\c\"d";
      case 3: return "\0\t\r\n\b\f\u001f";
      case 4: return "\\uD800";
      case 5: return "\u4e2d\u6587\ud83d\ude00";
      case 6: return "{\"a\":1}";
      default: return JSON_SCALAR_LONG_TEXT;
    }
  }

  public static double doubleValue(int row) {
    double value;
    switch (row % 17) {
      case 0: return -0.0;
      case 1: value = Double.NEGATIVE_INFINITY; break;
      case 2: value = Double.POSITIVE_INFINITY; break;
      case 3: value = Double.NaN; break;
      case 4: return Double.MIN_VALUE;
      default: return (row * 7919.0) / 13.0 * (row % 2 == 0 ? -1.0 : 1.0);
    }
    return "floating-runtime-round".equals(System.getenv("SF_INTEGRAL_CORPUS")) ? 2.675 : value;
  }

  private static final String[] BASE64_SAMPLES = {"YWJj", "/w==", "7aCA", "AA==", "YQ==", ""};
  private static final String[] REGEX_PREFIX_SAMPLES = {"plain suffix", "no plain", "\nplain", "plain", ""};

  public static String jsonInputText(int row) {
    String corpus = System.getenv("SF_INTEGRAL_CORPUS");
    if ("json-raw".equals(corpus))
      return "{\"z\":" + row + ",\"a\":[true,1.2300,null],\"p\":\"text\"}";
    if ("json-runtime-path".equals(corpus) || "json-runtime-query".equals(corpus))
      return "{\"n\":" + row + ",\"b\":[false,\"text\"],\"u\":{\"z\":12.30}}";
    if ("json-runtime-member".equals(corpus))
      return "{\"a\":{\"z\":[" + row + ",null],\"n\":1.25}}";
    if ("json-numeric-filter".equals(corpus) || "json-terminal-selector".equals(corpus)
        || "json-runtime-value-size".equals(corpus))
      return "{\"a\":[{\"z\":" + row + ".25},{\"z\":-" + row
          + "},{\"z\":\"2\"},{\"n\":true}],\"p\":\"text\"}";
    if ("cast-text".equals(corpus)) {
      switch (row % 7) {
        case 0: return "-1.005";
        case 1: return "bad";
        case 2: return "00.00999e+2";
        case 3: return "0x1.3p-9";
        case 4: return "  .3  ";
        default: return row + ".005";
      }
    }
    if ("base64".equals(corpus)) return BASE64_SAMPLES[row % BASE64_SAMPLES.length];
    if ("regex-prefix".equals(corpus)) return REGEX_PREFIX_SAMPLES[row % REGEX_PREFIX_SAMPLES.length];
    if (corpus == null || !corpus.startsWith("json-query")) return jsonScalarText(row);
    if (corpus.equals("json-query-wide")) {
      StringBuilder document = new StringBuilder("{\"a\":{");
      for (int i = 31; i >= 0; i--) {
        if (i != 31) document.append(',');
        document.append('"').append('f').append(i).append("\":[")
            .append(row + i).append(",\"text\",null]");
      }
      return document.append("},\"drop\":true}").toString();
    }
    if (corpus.equals("json-query-deep"))
      return "{\"a\":" + "{\"n\":".repeat(24) + row + "}".repeat(24) + "}";
    switch (row % 8) {
      case 0: return "{\"a\":{\"z\":7,\"a\":2.5000,\"name\":\"plain\"},\"drop\":0}";
      case 1: return "{\"a\":[1,2.5000,-0,1e10,1e-8],\"b\":true}";
      case 2: return "{\"a\":{\"dup\":1,\"d\\u0075p\":2,\"x\":\"a/b\\\\c\\\"d\"}}";
      case 3: return "{\"a\":{\"\u4e2d\u6587\":\"\ud83d\ude00\",\"p\":\"\\uD800\"}}";
      case 4: return "{\"a\":null}";
      case 5: return "{\"missing\":[]}";
      case 6: return "{\"a\":\"text\"}";
      default: return "{\"a\":{\"long\":\"" + JSON_SCALAR_LONG_TEXT + "\"}}";
    }
  }

  private static String runtimeJsonPath(int row, boolean query) {
    String[] paths = query ? RUNTIME_JSON_QUERY_PATHS : RUNTIME_JSON_PATHS;
    return paths[row % paths.length];
  }

  private static final String[] RUNTIME_JSON_PATHS = {
      "strict $.n", "lax $.b[-1]", "$.u.z", "$.missing", "$.b[0]"
  };
  private static final String[] RUNTIME_JSON_QUERY_PATHS = {
      "strict $.b", "lax $.u", "$.b", "$.missing", "$.u"
  };
  private static final String[] RUNTIME_JSON_NUMERIC_PATHS = {
      "$.a[?(@.z > 0)]", "$.a[?(@.z <= 0)]", "strict $.a[?(@.z >= 1)]",
      "lax $.a[?(@.z < -1)]", "$.missing[?(@.z>0)]"
  };
  private static final String[] RUNTIME_JSON_VALUE_SIZE_PATHS = {
      "$.a.length()", "lax $.a.size()", "$.a[0,2].z", "$.a[*].z", "$['a'][0]['z']"
  };
  private static final String[] RUNTIME_JSON_MEMBER_PATHS = {
      "$.a['n','z']", "$.a[\"z\",\"n\",\"n\",\"absent\"]", "$.a['absent','missing']",
      "lax $.a.length()", "$.a.size()"
  };
  private static final String[] RUNTIME_JSON_TERMINAL_PATHS = {
      "$.a[*]", "$.a[0,-1,1]", "lax $.a[-3:]", "$.a[*].z", "$.a[?(@.z)]", "$.a..z"
  };

  public static long temporalMillis(long row) {
    int index = (int) (row % TIMESTAMP_EPOCHS.length);
    return TIMESTAMP_EPOCHS[index] + (index < 2 ? 0 : row / TIMESTAMP_EPOCHS.length * 7919);
  }

  private static boolean epochMillisInput() {
    return Boolean.getBoolean("sf.integral.epochMillisInput")
        || "epoch-millis".equals(System.getenv("SF_INTEGRAL_CORPUS"));
  }

  public static long epochMillis(long row) {
    int index = (int) (row % EPOCH_MILLIS.length);
    return EPOCH_MILLIS[index] + (index < 7 ? 0 : row / EPOCH_MILLIS.length * 7919);
  }

  private static boolean epochSecondsInput() {
    return Boolean.getBoolean("sf.integral.epochSecondsInput")
        || "epoch-seconds".equals(System.getenv("SF_INTEGRAL_CORPUS"));
  }

  public static long epochSeconds(long row) {
    int index = (int) (row % EPOCH_SECONDS.length);
    return EPOCH_SECONDS[index] + (index < 10 ? 0 : row / EPOCH_SECONDS.length * 7919);
  }

  public static long[] measure(int loops) throws Exception {
    if (outputRoots.length > 1) return measureMany(loops);
    long sum = 0;
    long start = System.nanoTime();
    for (int loop = 0; loop < loops; loop++) {
      for (RowData input : rows) {
        RowData result = (RowData) stock.evalRow(input);
        if (result.isNullAt(0)) sum--;
        else if (booleanOutput) sum += result.getBoolean(0) ? 1 : 0;
        else if (longOutput) sum += result.getLong(0);
        else if (stringOutput) {
          var value = (BinaryStringData) result.getString(0);
          int length = value.getSizeInBytes();
          sum += length + (length == 0 ? 0 : value.byteAt(0) + value.byteAt(length - 1));
        }
        else switch (outputRoot) {
          case TINYINT: sum += result.getByte(0); break;
          case SMALLINT: sum += result.getShort(0); break;
          case INTEGER: sum += result.getInt(0); break;
          case BIGINT: sum += result.getLong(0); break;
          case DOUBLE: sum += Double.doubleToLongBits(result.getDouble(0)); break;
          case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            var timestamp = result.getTimestamp(0, 3);
            sum += timestamp.getMillisecond() + timestamp.getNanoOfMillisecond();
            break;
          default: throw new IllegalArgumentException(outputRoot.toString());
        }
      }
    }
    consumed = sum;
    return new long[] {System.nanoTime() - start, sum};
  }

  private static long[] measureMany(int loops) throws Exception {
    long sum = 0;
    long start = System.nanoTime();
    for (int loop = 0; loop < loops; loop++) {
      for (RowData input : rows) {
        RowData result = (RowData) stock.evalRow(input);
        for (int column = 0; column < outputRoots.length; column++) {
          if (result.isNullAt(column)) { sum--; continue; }
          switch (outputRoots[column]) {
            case BOOLEAN: sum += result.getBoolean(column) ? 1 : 0; break;
            case INTEGER: sum += result.getInt(column); break;
            case DOUBLE: sum += Double.doubleToLongBits(result.getDouble(column)); break;
            case CHAR:
            case VARCHAR:
              var value = (BinaryStringData) result.getString(column);
              int length = value.getSizeInBytes();
              sum += length + (length == 0 ? 0 : value.byteAt(0) + value.byteAt(length - 1));
              break;
            default: throw new IllegalArgumentException(outputRoots[column].toString());
          }
        }
      }
    }
    consumed = sum;
    return new long[] {System.nanoTime() - start, sum};
  }

  public static void close() throws Exception {
    if (binding != null) binding.unbind();
    if (stock != null) stock.close();
    binding = null;
    stock = null;
    rows = null;
    outputRoots = null;
  }
}
