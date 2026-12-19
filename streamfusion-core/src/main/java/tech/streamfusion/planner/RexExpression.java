package tech.streamfusion.planner;

import static tech.streamfusion.planner.CollectionExpressionSemantics.*;
import static tech.streamfusion.planner.ExpressionTypeSemantics.*;
import static tech.streamfusion.planner.NumericExpressionSemantics.*;
import static tech.streamfusion.planner.ScalarFunctionSemantics.*;
import static tech.streamfusion.planner.TemporalExpressionSemantics.*;
import static tech.streamfusion.planner.UdfCallResolver.*;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Base64;
import java.util.BitSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Calc;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexLocalRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlJsonConstructorNullClause;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlSyntax;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalCalc;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalDataStreamScan;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalTableSourceScan;
import tech.streamfusion.compat.FlinkCompat;
import tech.streamfusion.operator.EncodedPredicate;
import tech.streamfusion.operator.NativeUdf;
import tech.streamfusion.operator.WatermarkExpression;
import tech.streamfusion.planner.common.Admission;
import tech.streamfusion.planner.common.CalcOutputTypeCheck;
import tech.streamfusion.planner.common.CastTarget;
import tech.streamfusion.planner.common.CertifiedOp;
import tech.streamfusion.planner.common.EncodedExpression;
import tech.streamfusion.planner.common.ExpressionKind;
import tech.streamfusion.planner.common.ScalarOp;

/**
 * Encodes a {@link RexNode} into the compact pre-order form the native engine decodes (see {@link
 * tech.streamfusion.Native#createFilterExpression}): parallel {@code kinds}/{@code payload}/{@code
 * childCounts} arrays plus typed literal pools. The encoding is the JVM counterpart of the native
 * expression builder, and admits only the operations the native side evaluates with verified Flink
 * parity; an unsupported node makes the whole encode fail (returning null), so the containing
 * operator falls back to Flink.
 */
final class RexExpression implements EncodedExpression {
  // UnicodeDecoder replaced U+FFFE on JDK 11; newer JDKs preserve it as a character.
  private static final boolean REPLACE_REVERSED_UTF16_BOM =
      new String(new byte[] {(byte) 0xff, (byte) 0xfe}, java.nio.charset.StandardCharsets.UTF_16BE)
          .equals("\ufffd");

  // Node kinds, mirrored on the native side.
  private static final int KIND_INPUT_REF = ExpressionKind.INPUT_REF.code();
  private static final int KIND_LIT_LONG = ExpressionKind.LIT_LONG.code();
  private static final int KIND_LIT_DOUBLE = ExpressionKind.LIT_DOUBLE.code();
  private static final int KIND_LIT_STRING = ExpressionKind.LIT_STRING.code();
  private static final int KIND_LIT_BOOL = ExpressionKind.LIT_BOOL.code();
  private static final int KIND_LIT_NULL = ExpressionKind.LIT_NULL.code();
  private static final int KIND_CALL = ExpressionKind.CALL.code();
  // Narrow integer literals keep their declared width (the value still rides in the long pool) so
  // native arithmetic evaluates in the same type as the host rather than a widened one.
  private static final int KIND_LIT_INT = ExpressionKind.LIT_INT.code();
  private static final int KIND_LIT_SMALL = ExpressionKind.LIT_SMALL.code();
  private static final int KIND_LIT_TINY = ExpressionKind.LIT_TINY.code();
  // A cast node: payload is the target type code, with one child (the casted expression).
  private static final int KIND_CAST = ExpressionKind.CAST.code();
  // PROCTIME_MATERIALIZE observes the current execution-time TIMESTAMP_LTZ(3).
  private static final int KIND_PROCTIME = ExpressionKind.PROCTIME.code();
  // Field access: extract a named field from a ROW/struct-typed child. payload is the string-pool
  // index of the field name, with one child (the struct-typed expression). Nested access (a.b.c)
  // nests these, the child being itself a field access. Mirrors DataFusion's get_field.
  private static final int KIND_FIELD_ACCESS = ExpressionKind.FIELD_ACCESS.code();
  // Exact decimal cast: payload packs precision*100 + scale; one decimal or integer child.
  // Rounds HALF_UP before checking precision, returning NULL on overflow.
  private static final int KIND_CAST_DECIMAL = ExpressionKind.CAST_DECIMAL.code();
  // An exact DECIMAL literal: payload indexes the string pool, whose entry is
  // "unscaled|precision|scale"
  // (the unscaled integer as a string, as it can exceed i64). The native side builds a Decimal128
  // scalar,
  // so decimal arithmetic stays exact instead of routing through double.
  private static final int KIND_LIT_DECIMAL = ExpressionKind.LIT_DECIMAL.code();
  // A JVM UDF call: payload indexes the long pool at [udf id, return-type code]; children are the
  // argument expressions. The native JvmUdf node upcalls NativeUdf.invokeUdf to run the actual
  // Flink
  // ScalarFunction.eval over each batch (columnar), so a non-builtin UDF stays inside the native
  // island.
  private static final int KIND_UDF = ExpressionKind.UDF.code();
  // Runtime decimal rounding to text, retaining a JVM evaluator for exceptional scales.
  private static final int KIND_DECIMAL_ROUND_TEXT = ExpressionKind.DECIMAL_ROUND_TEXT.code();
  private static final int KIND_DECIMAL_RUNTIME_ROUND_CAST =
      ExpressionKind.DECIMAL_RUNTIME_ROUND_CAST.code();
  // Proven numeric cast batches avoid an upcall; exceptional batches retain Flink's evaluator.
  private static final int KIND_NUMERIC_CAST = ExpressionKind.NUMERIC_CAST.code();
  private static final int KIND_ARRAY_CAST = ExpressionKind.ARRAY_CAST.code();
  private static final int KIND_CERTIFIED_BUILTIN = ExpressionKind.CERTIFIED_BUILTIN.code();
  private static final int KIND_ZONED_EXTRACT = ExpressionKind.ZONED_EXTRACT.code();
  private static final int KIND_COLLECTION_CAST = ExpressionKind.COLLECTION_CAST.code();
  private static final int KIND_DECIMAL_IF = ExpressionKind.DECIMAL_IF.code();
  // A narrowing cast to an integer type: payload is the target integer type code (CAST_TINYINT..
  // CAST_BIGINT), one child. Built natively as a wrapping/saturating kernel matching Flink's
  // primitive
  // Java cast, since arrow's own cast errors on overflow rather than wrapping.
  private static final int KIND_CAST_NARROW = ExpressionKind.CAST_NARROW.code();

  // ARRAY[i] / MAP[key] subscript (Calcite's ITEM): collection and runtime index/key children.
  // Payload bit 0 marks compact timestamp keys; bit 1 preserves logical MAP over List storage.
  private static final int KIND_ITEM = ExpressionKind.ITEM.code();

  // Decimal arithmetic: low 16 payload bits pack result precision*100 + scale;
  // bit 16 retains Flink 1.18's implicit integer conversions. Two children
  // (the
  // operands). A fused native kernel reproduces Flink's 38-significant-digit quotient + rescale.
  private static final int KIND_DECIMAL_DIVIDE = ExpressionKind.DECIMAL_DIVIDE.code();
  private static final int KIND_DECIMAL_MOD = ExpressionKind.DECIMAL_MOD.code();

  // A single-precision literal, so a FLOAT expression is not widened to double by its constants.
  private static final int KIND_LIT_FLOAT = ExpressionKind.LIT_FLOAT.code();
  private static final int KIND_LIT_BINARY = ExpressionKind.LIT_BINARY.code();
  private static final int KIND_LIT_TEMPORAL = ExpressionKind.LIT_TEMPORAL.code();
  private static final int KIND_CLOCK = ExpressionKind.CLOCK.code();
  private static final int KIND_LIT_TIMESTAMP = ExpressionKind.LIT_TIMESTAMP.code();
  private static final int KIND_DECIMAL_ROUND = ExpressionKind.DECIMAL_ROUND.code();
  private static final int KIND_RANDOM = ExpressionKind.RANDOM.code();
  private static final int KIND_STRING_TO_INTEGER = ExpressionKind.STRING_TO_INTEGER.code();
  private static final int KIND_INTEGER_TO_STRING = ExpressionKind.INTEGER_TO_STRING.code();
  private static final int KIND_DECIMAL_TRUNCATE = ExpressionKind.DECIMAL_TRUNCATE.code();
  private static final int KIND_FROM_UNIXTIME = ExpressionKind.FROM_UNIXTIME.code();
  private static final int KIND_DECIMAL_FLOAT = ExpressionKind.DECIMAL_FLOAT.code();
  // Whole-row JVM evaluation; long pool [udf id, output Arrow schema string index].
  private static final int KIND_ROW_UDF = ExpressionKind.ROW_UDF.code();
  private static final int KIND_BINARY_CAST = ExpressionKind.BINARY_CAST.code();
  private static final int KIND_BINARY_ELT = ExpressionKind.BINARY_ELT.code();
  // A typed NULL carries a one-field Arrow IPC schema in the string pool.
  private static final int KIND_LIT_TYPED_NULL = ExpressionKind.LIT_TYPED_NULL.code();
  // Fused exact arithmetic: payload is the declared result precision*100 + scale; two children.
  private static final int KIND_DECIMAL_ADD = ExpressionKind.DECIMAL_ADD.code();
  private static final int KIND_DECIMAL_SUBTRACT = ExpressionKind.DECIMAL_SUBTRACT.code();
  private static final int KIND_DECIMAL_MULTIPLY = ExpressionKind.DECIMAL_MULTIPLY.code();

  // Cast target type codes, mirrored on the native side.
  private static final int CAST_TINYINT = CastTarget.TINYINT.code();
  private static final int CAST_SMALLINT = CastTarget.SMALLINT.code();
  private static final int CAST_INTEGER = CastTarget.INTEGER.code();
  private static final int CAST_BIGINT = CastTarget.BIGINT.code();
  private static final int CAST_FLOAT = CastTarget.FLOAT.code();
  private static final int CAST_DOUBLE = CastTarget.DOUBLE.code();
  private static final int CAST_STRING = CastTarget.STRING.code();

  private final ExpressionBuffer writer = new ExpressionBuffer();
  // Unary functions whose native (Rust) result can differ from the host's JVM result — locale case
  // folding and non-correctly-rounded transcendental math — keyed to their native op code. Admitted
  // only under the allowIncompatible flag (see NativeConfig); defaults use exact JVM evaluation.
  private static final Map<String, Integer> INCOMPATIBLE_UNARY =
      Map.ofEntries(
          Map.entry("UPPER", ScalarOp.UPPER),
          Map.entry("LOWER", ScalarOp.LOWER),
          Map.entry("EXP", ScalarOp.EXP),
          Map.entry("LN", ScalarOp.LN),
          Map.entry("SIN", ScalarOp.SIN),
          Map.entry("COS", ScalarOp.COS),
          Map.entry("TAN", ScalarOp.TAN),
          Map.entry("ASIN", ScalarOp.ASIN),
          Map.entry("ACOS", ScalarOp.ACOS),
          Map.entry("ATAN", ScalarOp.ATAN),
          Map.entry("LOG10", ScalarOp.LOG10));

  // UDFs referenced by KIND_UDF nodes, and the longs-pool slots holding their local indices. Rather
  // than registering into NativeUdf's (planner-JVM) registry at encode time and baking a global id
  // —
  // which a task manager's empty registry wouldn't have — we carry a serializable descriptor per
  // UDF
  // and bake its local index; the operator registers them at open() and patches the slots.
  private final List<tech.streamfusion.operator.NativeUdf.Descriptor> udfs = new ArrayList<>();
  private final List<Integer> udfIdSlots = new ArrayList<>();
  private final Set<String> nativeFunctionCalls = new LinkedHashSet<>();
  private final Set<String> jvmFunctionCalls = new LinkedHashSet<>();

  private final List<Integer> projectionRoots = new ArrayList<>();
  private final java.util.Set<Integer> variableBinaryProjections = new java.util.HashSet<>();
  private final java.util.Set<Integer> binaryStringProjections = new java.util.HashSet<>();
  private int conditionRoot = -1;
  private String[] outputNames = new String[0];
  // Why the encode declined, set at the first (innermost) un-admitted node; null if it succeeded.
  private String reason;
  // The session time zone (table.local-time-zone) — needed to format/extract a TIMESTAMP_LTZ, whose
  // calendar fields depend on it. Predicate encoders receive their owning relational node too.
  private String sessionZoneId;
  private String calendarZoneOffsets;
  private String dateFormatOffsets;
  private boolean dateFormatOffsetsResolved;
  private boolean calendarZoneResolved;
  // A bare predicate without a relational context conservatively declines host-exact numeric casts.
  private Boolean legacyCastBehaviour;
  private boolean watermarkAvailable;
  private org.apache.flink.configuration.ReadableConfig temporalConfig =
      new org.apache.flink.configuration.Configuration();
  // Root of the projection currently being encoded; null for conditions and bare predicates.
  private RexNode projectionRoot;
  private int binaryUdfCalls;
  private boolean rowFusion;
  private boolean byteBackedRowResult;
  private boolean serializedJsonRowResult;
  private boolean calcProjection;
  private boolean runtimeJsonReader;
  private boolean unnestOperand;
  private boolean preserveCollections;
  private boolean serializedJsonJoin;
  private boolean aliasedFunctionInput;
  private boolean skipMapKeyCaches;
  private boolean javaStringInputs;
  private boolean verifiedCharacterWidthInputs;
  private boolean byteBackedTrimInputs;
  private final BitSet casedTrimInputs = new BitSet();
  private final BitSet previouslyEditedStringInputs = new BitSet();
  private final Map<Integer, List<BitSet>> decodedStringInputs = new java.util.HashMap<>();
  private static final int TRIM_SET_CASED = 1 << 8;
  private static final int TRIM_SET_SHARED_EMPTY = 1 << 9;
  private boolean pairwiseStringComparisons;
  private String jvmExecutionReason;
  private final Set<String> jvmExpressionDetails = new LinkedHashSet<>();
  private final java.util.Set<String> statefulUdfEvaluations = new java.util.HashSet<>();
  private ClassLoader expressionClassLoader = RexExpression.class.getClassLoader();

  private final ScalarCastRules.Context castContext = new ScalarCastRules.Context() {
    @Override
    public Boolean legacyBehaviour() { return legacyCastBehaviour; }
    @Override
    public boolean requiresRowEvaluation(RexNode operand) { return requiresRowShortCircuit(operand); }
    @Override
    public boolean supportsBooleanText(RexNode operand) { return nativeBooleanCastOperand(operand); }
    @Override
    public boolean operand(RexNode operand) { return emit(operand); }
    @Override
    public boolean host(RexCall call) { return emitHostExpression(call, true); }
    @Override
    public void node(ExpressionKind kind, int payload, int children) { add(kind.code(), payload, children); }
    @Override
    public void integerLiteral(int value) { add(KIND_LIT_INT, writer.longCount(), 0); writer.appendLong((long) value); }
    @Override
    public void booleanLiteral(boolean value) { add(KIND_LIT_BOOL, writer.longCount(), 0); writer.appendLong(value ? 1L : 0L); }
  };

  private RexExpression() {}

  @Override
  public boolean requiresWholeStructInputs() {
    return rowFusion;
  }

  @Override
  public int jvmExpressionCount() {
    return udfs.size();
  }

  @Override
  public List<String> jvmExpressionDetails() {
    return List.copyOf(jvmExpressionDetails);
  }

  @Override
  public boolean requiresCollectionRepresentation() {
    return preserveCollections;
  }

  @Override
  public boolean requiresOriginalStringInputs() {
    return ExpressionPlanning.requiresOriginalStringInputs(kinds(), payload(), longs());
  }

  @Override
  public boolean supportsStructuredInput() {
    return preserveCollections || skipMapKeyCaches;
  }

  @Override
  public Set<Integer> referencedInputs() { return writer.referencedInputs(); }

  static Set<Integer> referencedInputs(int[] kinds, int[] payload) {
    Set<Integer> inputs = new LinkedHashSet<>();
    for (int i = 0; i < kinds.length; i++) {
      if (kinds[i] == KIND_INPUT_REF) inputs.add(payload[i]);
    }
    return inputs;
  }

  static int[] remapInputPayload(int[] kinds, int[] payload, int[] map) {
    int[] remapped = payload.clone();
    for (int i = 0; i < kinds.length; i++) {
      if (kinds[i] == KIND_INPUT_REF) remapped[i] = map[payload[i]];
    }
    return remapped;
  }

  /**
   * Records the first decline reason and returns false, so callers can {@code return reject(...)}.
   */
  private boolean reject(String why) {
    if (reason == null) {
      reason = why;
    }
    return false;
  }

  /** The encoded expression, or null if {@code node} contains an unsupported operation. */
  static RexExpression encode(RexNode node) {
    Admission<RexExpression> prepared = prepare(node, null);
    return prepared.isAccepted() ? prepared.value() : null;
  }

  static RexExpression encode(RexNode node, org.apache.calcite.rel.RelNode context) {
    Admission<RexExpression> prepared = prepare(node, context);
    return prepared.isAccepted() ? prepared.value() : null;
  }

  static Admission<RexExpression> prepare(RexNode node, org.apache.calcite.rel.RelNode context) {
    RexExpression encoder = new RexExpression();
    if (context != null) encoder.configureForExpression(context);
    return encoder.emit(node) ? Admission.accepted(encoder)
        : Admission.declined(encoder.reasonOrDefault());
  }

  static RexExpression encodeSerializedJsonPredicate(RexNode node, RelNode context) {
    return encodeSerializedJsonPredicate(node, org.apache.flink.table.planner.utils.ShortcutUtils.unwrapTableConfig(context),
        org.apache.flink.table.planner.utils.ShortcutUtils.unwrapClassLoader(context));
  }

  static RexExpression encodeSerializedJsonPredicate(
      RexNode node, org.apache.flink.table.api.TableConfig config, ClassLoader loader) {
    if (!(node instanceof RexCall)
        || node.getType().getSqlTypeName() != SqlTypeName.BOOLEAN
        || !containsSqlJson(node)
        || !RexUtil.isDeterministic(node)
        || ExpressionPlanning.containsUserFunction(node)) return null;
    var encoder = new RexExpression();
    encoder.configure(config);
    encoder.expressionClassLoader = loader;
    encoder.serializedJsonJoin = true;
    // The candidate columns have crossed Flink's binary row shuffle contract.
    // Generate the complete predicate so path errors and its lazy branches share one evaluation.
    return encoder.emitHostExpression((RexCall) node, true, false) ? encoder : null;
  }

  private void configureForExpression(RelNode context) {
    expressionClassLoader = org.apache.flink.table.planner.utils.ShortcutUtils.unwrapClassLoader(context);
    configure(org.apache.flink.table.planner.utils.ShortcutUtils.unwrapTableConfig(context));
    aliasedFunctionInput = context.getInputs().stream().anyMatch(JvmFunctionConversions::aliasedProducer);
  }

  /**
   * Packages an encoded single-expression predicate (its root at node 0) for a native join
   * operator, or {@link EncodedPredicate#NONE} when there is no predicate.
   */
  static EncodedPredicate toEncodedPredicate(RexExpression predicate) {
    return ExpressionPlanning.predicate(predicate);
  }

  /**
   * Encodes a whole {@link Calc} — its optional condition followed by every projection expression —
   * into one shared set of pools, recording each tree's root node. Returns null if any node is an
   * operation the native engine does not admit, so the Calc falls back to the host.
   */
  static RexExpression encodeCalc(Calc calc) {
    return encodeCalc(calc, false);
  }

  static RexExpression encodeCalc(Calc calc, boolean javaJsonInput) {
    Admission<RexExpression> prepared = prepareCalc(calc, javaJsonInput);
    return prepared.isAccepted() ? prepared.value() : null;
  }

  static Admission<RexExpression> prepareCalc(Calc calc, boolean javaJsonInput) {
    CalcEncoding encoded = tryEncodeCalc(calc);
    if (!encoded.supported()) return Admission.declined(encoded.encoder().reasonOrDefault());
    RexExpression encoder = encoded.encoder();
    if (javaJsonInput) {
      if (encoder.rowFusion && JsonStringIdentity.scalarJsonProjection(calc)) {
        var generated = forCalc(calc);
        generated.serializedJsonRowResult = true;
        return generated.emitRowCalc(calc) ? Admission.accepted(generated)
            : Admission.declined(generated.reasonOrDefault());
      }
      if (encoder.rowFusion || !encoder.jvmFunctionCalls.isEmpty())
        return Admission.declined("JSON string identity requires native scalar evaluation");
      RexProgram program = calc.getProgram();
      for (int i = 0; i < encoder.projectionRoots.size(); i++) {
        int root = encoder.projectionRoots.get(i);
        RexNode expression = program.expandLocalRef(program.getProjectList().get(i));
        if (encoder.writer.kind(root) == KIND_CALL
            && encoder.writer.payloadAt(root) == ScalarOp.JSON_VALUE
            && JsonStringIdentity.jsonValueWithColumnInput(expression)) {
          encoder.writer.rewritePayload(root, ScalarOp.JSON_VALUE_JAVA_INPUT);
          encoder.preserveCollections = true;
        } else if (encoder.writer.kind(root) == ExpressionKind.REPRESENTED_STRING_EDIT.code()
            && JsonStringIdentity.serializedRepresentedString(expression)) {
          // The checked downstream boundary observes the edited string after Flink serialization.
          encoder.writer.rewriteKind(root, ExpressionKind.SERIALIZED_STRING_EDIT);
        }
      }
    }
    return Admission.accepted(encoder);
  }

  static RexExpression encodeHostCalc(Calc calc, String reason) {
    return encodeHostCalc(calc, reason, false);
  }

  static RexExpression encodeHostCalc(Calc calc, String reason, boolean byteBackedRowResult) {
    var encoder = forCalc(calc);
    encoder.jvmExecutionReason = reason;
    encoder.byteBackedRowResult = byteBackedRowResult;
    encoder.byteBackedTrimInputs |= byteBackedRowResult;
    return encoder.emitRowCalc(calc) ? encoder : null;
  }

  static RexExpression encodeUnnestOperand(Calc calc) {
    CalcEncoding encoded = tryEncodeCalc(calc, true);
    return encoded.supported() ? encoded.encoder() : null;
  }

  static RexExpression encodeProjections(List<RexNode> projections, List<String> names) {
    RexExpression encoder = new RexExpression();
    for (RexNode projection : projections) {
      encoder.projectionRoot = projection;
      encoder.projectionRoots.add(encoder.writer.nodeCount());
      if (!encoder.emit(projection)) {
        return null;
      }
    }
    encoder.outputNames = names.toArray(new String[0]);
    return encoder;
  }

  /**
   * A watermark projection uses millisecond-valued temporal kernels in the same expression tree as
   * Calc. Its intermediate results never become timestamp columns in the data pipeline.
   */
  static RexExpression encodeWatermark(RexNode expression, int rowtimeColumn, boolean epochMillis) {
    RexExpression encoder = new RexExpression();
    encoder.projectionRoots.add(0);
    encoder.outputNames = new String[] {"watermark_millis"};
    return encoder.emitWatermark(expression, rowtimeColumn, epochMillis) ? encoder : null;
  }

  private boolean emitWatermark(RexNode expression, int rowtimeColumn, boolean epochMillis) {
    if (isWatermarkRowtime(expression, rowtimeColumn, epochMillis)) {
      add(KIND_CALL, WatermarkExpression.TIMESTAMP_MILLIS, 1);
      add(KIND_INPUT_REF, rowtimeColumn, 0);
      return true;
    }
    if (!(expression instanceof RexCall)) {
      return reject("watermark requires a rowtime expression");
    }
    RexCall call = (RexCall) expression;
    if (call.getKind() != SqlKind.MINUS
        || call.getOperands().size() != 2
        || !(call.getOperands().get(1) instanceof RexLiteral)) {
      return reject("watermark admits subtraction of constant intervals");
    }
    RexLiteral interval = (RexLiteral) call.getOperands().get(1);
    SqlTypeFamily family = interval.getType().getSqlTypeName().getFamily();
    if (family != SqlTypeFamily.INTERVAL_DAY_TIME && family != SqlTypeFamily.INTERVAL_YEAR_MONTH) {
      return reject("watermark subtraction requires an interval");
    }
    BigDecimal value = interval.getValueAs(BigDecimal.class);
    if (value == null || value.signum() < 0) {
      return reject("watermark requires a nonnegative interval literal");
    }
    boolean months = family == SqlTypeFamily.INTERVAL_YEAR_MONTH;
    long amount;
    try {
      amount = months ? value.intValueExact() : value.longValueExact();
    } catch (ArithmeticException outOfRange) {
      return reject("watermark interval exceeds Flink's internal range");
    }
    add(
        KIND_CALL,
        months ? WatermarkExpression.SUBTRACT_MONTHS : WatermarkExpression.SUBTRACT_MILLIS,
        2);
    RexNode timestamp = call.getOperands().get(0);
    // Fuse a direct timestamp read with the shift; composed expressions keep their original order.
    if (isWatermarkRowtime(timestamp, rowtimeColumn, epochMillis)) {
      add(KIND_INPUT_REF, rowtimeColumn, 0);
    } else if (!emitWatermark(timestamp, rowtimeColumn, epochMillis)) {
      return false;
    }
    add(months ? KIND_LIT_INT : KIND_LIT_LONG, writer.longCount(), 0);
    writer.appendLong(amount);
    return true;
  }

  private static boolean isWatermarkRowtime(RexNode node, int column, boolean epochMillis) {
    if (!epochMillis) {
      return node instanceof RexInputRef && ((RexInputRef) node).getIndex() == column;
    }
    if (!(node instanceof RexCall)) {
      return false;
    }
    RexCall call = (RexCall) node;
    if (!"TO_TIMESTAMP_LTZ".equals(call.getOperator().getName())
        || call.getOperands().size() != 2
        || !(call.getOperands().get(0) instanceof RexInputRef)
        || ((RexInputRef) call.getOperands().get(0)).getIndex() != column
        || !(call.getOperands().get(1) instanceof RexLiteral)) {
      return false;
    }
    BigDecimal precision = ((RexLiteral) call.getOperands().get(1)).getValueAs(BigDecimal.class);
    return precision != null && precision.compareTo(BigDecimal.valueOf(3)) == 0;
  }

  /**
   * Why {@code calc} cannot be encoded for the native engine (the first un-admitted op/operand), or
   * null if it can — for surfacing fallback reasons (ticket 29).
   */
  static String reasonForCalc(Calc calc) {
    CalcEncoding encoded = tryEncodeCalc(calc);
    return encoded.supported() ? null : encoded.encoder().reasonOrDefault();
  }

  private static final class CalcEncoding {
    private final RexExpression encoder;
    private final boolean supported;

    private CalcEncoding(RexExpression encoder, boolean supported) {
      this.encoder = encoder;
      this.supported = supported;
    }

    public RexExpression encoder() {
      return encoder;
    }

    public boolean supported() {
      return supported;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) return true;
      if (other == null || getClass() != other.getClass()) return false;
      CalcEncoding that = (CalcEncoding) other;
      return java.util.Objects.equals(encoder, that.encoder) && supported == that.supported;
    }

    @Override
    public int hashCode() {
      int result = 0;
      result = 31 * result + java.util.Objects.hashCode(encoder);
      result = 31 * result + Boolean.hashCode(supported);
      return result;
    }

    @Override
    public String toString() {
      return "CalcEncoding[encoder=" + encoder + ", supported=" + supported + "]";
    }
  }

  private static CalcEncoding tryEncodeCalc(Calc calc) {
    return tryEncodeCalc(calc, false);
  }

  private static CalcEncoding tryEncodeCalc(Calc calc, boolean unnestOperand) {
    RexExpression encoder = forCalc(calc);
    encoder.unnestOperand = unnestOperand;
    if (NativeConfig.collectionExpressionsEnabled()
        && unsafeDecimalArraySearch(calc.getProgram())) {
      // The columnar JVM view cannot reproduce unchecked reads of NULL binary DECIMAL cells.
      encoder.reject("ARRAY_CONTAINS requires Flink's binary DECIMAL array getter");
      return new CalcEncoding(encoder, false);
    }
    if ((NativeConfig.metadataExpressionsEnabled() || NativeConfig.collectionExpressionsEnabled())
        && calc.getProgram().getExprList().stream().anyMatch(encoder::unpairedMetadataIdentifier)) {
      encoder.reject("metadata identifiers containing unpaired UTF-16 require Flink");
      return new CalcEncoding(encoder, false);
    }
    if (tech.streamfusion.arrow.ArrowConversion.nestedScalarUdfsEnabled()
        && (calc.getProgram().getCondition() != null
            || calc.getProgram().getProjectList().stream()
                .anyMatch(ref -> !(calc.getProgram().expandLocalRef(ref) instanceof RexInputRef)))
        && (containsRowExpression(calc.getProgram()) || usesCollectionScalarUdf(calc.getProgram()))) {
      encoder.jvmExecutionReason =
          usesCollectionScalarUdf(calc.getProgram())
              ? "collection UDF signatures require Flink's whole-Calc evaluation"
              : "ROW metadata requires Flink's whole-Calc evaluation";
      return new CalcEncoding(encoder, encoder.emitRowCalc(calc));
    }
    if (CollectionExpressionSemantics.requiresStringCarrierEvaluation(calc)) {
      encoder.jvmExecutionReason = "owned string carriers require generated scalar evaluation";
      return new CalcEncoding(encoder, encoder.emitRowCalc(calc));
    }
    boolean supported = encoder.emitCalc(calc);
    if (supported && !encoder.rowFusion && encoder.nativeFunctionCalls.contains("JSON_QUERY")
        && (calc.getRowType().getFieldList().stream()
                .anyMatch(field -> rowCalcTypeCode(field.getType(), false) < 0)
            || encoder.referencedInputs().stream().anyMatch(index -> rowCalcTypeCode(
                calc.getInput().getRowType().getFieldList().get(index).getType(), false) < 0))) {
      supported =
          encoder.reject(
              "JSON_QUERY retains generated evaluation for unverified container boundaries");
    }
    if (supported && !encoder.rowFusion
        && !tech.streamfusion.compat.JsonRuntimeCompat.LEGACY_SQL_JSON) {
      int readers = bufferedJsonCalls(calc.getProgram());
      boolean isolatedRuntimePath = readers == 1 && encoder.runtimeJsonReader && encoder.udfs.size() == 1;
      if (!isolatedRuntimePath && readers > 0
          && (!encoder.udfs.isEmpty() || readers > 1 && !scheduledJsonReaders(calc.getProgram()))) {
        encoder = forCalc(calc);
        encoder.jvmExecutionReason =
            "multiple JSON readers require row-major evaluation of shared token-buffer limits";
        supported = encoder.emitRowCalc(calc);
      }
    }
    boolean metadataTypeMismatch = false;
    boolean representation =
        CollectionExpressionSemantics.requiresGeneratedEvaluation(calc.getProgram());
    if (supported && !encoder.rowFusion) {
      boolean requiresFixedBinary = encoder.requiresFixedBinaryRow(calc.getProgram());
      if (requiresFixedBinary) {
        // Preserve native admission before selecting a different evaluation schedule. A fresh
        // encoder must not retain descriptors or pools from the column-at-a-time attempt.
        // Fixed BINARY results use the row's declared schema rather than a variable binary UDF
        // result.
        encoder = forCalc(calc);
        encoder.jvmExecutionReason = "fixed BINARY results require whole-Calc JVM evaluation";
        supported = encoder.emitRowCalc(calc);
      }
    }
    boolean metadata =
        NativeConfig.collectionExpressionsEnabled()
            && calc.getProgram().getExprList().stream()
                .anyMatch(
                    node ->
                        node instanceof RexCall
                            && isBuiltinDefinition(
                                (RexCall) node,
                                org.apache.flink.table.functions.BuiltInFunctionDefinitions
                                    .TYPE_OF));
    if (supported
        && !encoder.rowFusion
        && (containsGeneratedCollectionFunction(calc.getProgram()) || metadata || representation
            || encoder.nativeFunctionCalls.contains("JSON_QUERY"))) {
      String mismatch =
          representation
              ? "collection representations require Flink evaluation for this consumer"
              : CalcOutputTypeCheck.mismatch(
                  encoder, calc.getInput().getRowType(), calc.getRowType());
      if (mismatch != null) {
        supported = encoder.reject(mismatch);
        metadataTypeMismatch = metadata || representation;
      }
    }
    if (!supported
        && (containsSqlJson(calc.getProgram())
            || containsCollectionStringFunction(calc.getProgram())
            || containsGeneratedCollectionFunction(calc.getProgram())
            || metadataTypeMismatch)) {
      // A failed native attempt may have populated pools and UDF bindings. Generate the complete
      // Calc in a fresh encoder so short-circuiting and row evaluation order stay with Flink.
      String nativeReason = encoder.reasonOrDefault();
      encoder = forCalc(calc);
      encoder.jvmExecutionReason = nativeReason;
      supported = encoder.emitRowCalc(calc);
    }
    return new CalcEncoding(encoder, supported);
  }

  private static boolean unsafeArrayContains(RexCall call) {
    var args = call.getOperands();
    return "ARRAY_CONTAINS".equals(call.getOperator().getName())
        && args.size() == 2
        && args.get(0).getType().getSqlTypeName() == SqlTypeName.ARRAY
        && args.get(0).getType().getComponentType().isNullable()
        && (!args.get(1).getType().isNullable()
            || RexUtil.isLiteral(args.get(1), true)
                && !RexUtil.isNullLiteral(args.get(1), true));
  }

  private static boolean unsafeDecimalArraySearch(RexNode node) {
    if (!(node instanceof RexCall)) return false;
    var call = (RexCall) node;
    return unsafeArrayContains(call)
            && call.getOperands().get(0).getType().getComponentType().getSqlTypeName()
                == SqlTypeName.DECIMAL
        || call.getOperands().stream().anyMatch(RexExpression::unsafeDecimalArraySearch);
  }

  private static boolean unsafeDecimalArraySearch(RexProgram program) {
    return program.getProjectList().stream()
            .anyMatch(ref -> unsafeDecimalArraySearch(program.expandLocalRef(ref)))
        || program.getCondition() != null
            && unsafeDecimalArraySearch(program.expandLocalRef(program.getCondition()));
  }

  private boolean requiresFixedBinaryRow(RexProgram program) {
    for (int i = 0; i < program.getProjectList().size(); i++) {
      if (program.getProjectList().get(i).getType().getSqlTypeName() != SqlTypeName.BINARY)
        continue;
      int root = projectionRoots.get(i);
      int kind = writer.kind(root);
      if (kind == KIND_INPUT_REF || variableBinaryProjections.contains(i)
          || kind == KIND_BINARY_CAST && writer.payloadAt(root) < 0
          || kind == KIND_BINARY_ELT && writer.payloadAt(root) > 0) continue;
      return true;
    }
    return false;
  }

  private static RexExpression forCalc(Calc calc) {
    RexExpression encoder = new RexExpression();
    encoder.expressionClassLoader =
        org.apache.flink.table.planner.utils.ShortcutUtils.unwrapClassLoader(calc);
    encoder.configure(org.apache.flink.table.planner.utils.ShortcutUtils.unwrapTableConfig(calc));
    int[] constructions={0};
    var objectVisitor=new org.apache.calcite.rex.RexVisitorImpl<Void>(true) {
      @Override public Void visitCall(RexCall call) {
        if (call.getOperator().getName().equals("OBJECT_OF")) constructions[0]++;
        return super.visitCall(call);
      }
    };
    for(var project:calc.getProgram().getProjectList()) calc.getProgram().expandLocalRef(project).accept(objectVisitor);
    if(calc.getProgram().getCondition()!=null)calc.getProgram().expandLocalRef(calc.getProgram().getCondition()).accept(objectVisitor);
    encoder.uniqueObjectConstruction=constructions[0]==1;
    encoder.watermarkAvailable = true;
    var input = calc.getInput();
    encoder.javaStringInputs = HostStringInputs.areJavaBacked(input);
    // The streaming transpose can carry the original bytes and Java caches from a row scan.
    var stringSource = forwardingStringSource(input);
    encoder.verifiedCharacterWidthInputs = HostStringInputs.guaranteesUtf8(stringSource);
    encoder.byteBackedTrimInputs =
        calc instanceof org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalCalc
            && stringSource instanceof org.apache.calcite.rel.core.TableScan
            && !(stringSource instanceof ColumnarOutput)
            && !encoder.verifiedCharacterWidthInputs;
    encoder.pairwiseStringComparisons = usesPairwiseStringComparison(calc);
    encoder.aliasedFunctionInput = JvmFunctionConversions.aliasedProducer(calc.getInput());
    return encoder;
  }

  private static org.apache.calcite.rel.RelNode forwardingStringSource(
      org.apache.calcite.rel.RelNode node) {
    while (node instanceof ColumnarOutput
        && ((ColumnarOutput) node).forwardsStringRepresentation()) {
      node = node.getInput(0);
    }
    return node;
  }

  static boolean usesPairwiseStringComparison(Calc calc) {
    var input = forwardingStringSource(calc.getInput());
    if (!(input instanceof StreamPhysicalTableSourceScan
        || input instanceof StreamPhysicalDataStreamScan)) {
      return false;
    }
    var program = calc.getProgram();
    var usage = new PairwiseStringUsage();
    if ((program.getCondition() != null
            && !comparisonPreservesCaches(program.expandLocalRef(program.getCondition()), usage))
        || !program.getProjectList().stream()
            .map(program::expandLocalRef)
            .allMatch(value -> comparisonPreservesCaches(value, usage))) {
      return false;
    }
    // Ordering currently falls back on these row inputs. Introduce it only when both operands
    // already feed byte kernels in this Calc, so ordering shares their conversion work.
    usage.orderingInputs.andNot(usage.byteKernelInputs);
    return usage.hasComparison && usage.orderingInputs.isEmpty();
  }

  private static final class PairwiseStringUsage {
    boolean hasComparison;
    final BitSet orderingInputs = new BitSet();
    final BitSet byteKernelInputs = new BitSet();
  }

  private static boolean comparisonPreservesCaches(RexNode node, PairwiseStringUsage usage) {
    if (node instanceof RexInputRef || node instanceof RexLiteral) return true;
    if (!(node instanceof RexCall)) return false;
    var call = (RexCall) node;
    int comparison = inputStringComparison(call);
    if (comparison >= 0) {
      usage.hasComparison = true;
      if (comparison != ScalarOp.EQUAL && comparison != ScalarOp.NOT_EQUAL) {
        for (RexNode operand : call.getOperands()) {
          if (operand instanceof RexInputRef)
            usage.orderingInputs.set(((RexInputRef) operand).getIndex());
        }
      }
      return true;
    }
    var operator = call.getOperator();
    // These built-ins traverse bytes without decoding their arguments into cached Java strings.
    boolean readsOnlyBytes =
        operator == SqlStdOperatorTable.CHAR_LENGTH
            || operator == SqlStdOperatorTable.CHARACTER_LENGTH
            || operator == SqlStdOperatorTable.POSITION;
    if (readsOnlyBytes) {
      for (RexNode operand : call.getOperands()) {
        if (operand instanceof RexInputRef && isCharacter(operand)) {
          usage.byteKernelInputs.set(((RexInputRef) operand).getIndex());
        }
      }
    }
    boolean nullCheck = call.getKind() == SqlKind.IS_NULL || call.getKind() == SqlKind.IS_NOT_NULL;
    if (!readsOnlyBytes
        && !nullCheck
        && (JsonStringIdentity.containsCharacter(call.getType())
            || FlinkCompat.scalarFunction(operator) != null
            || call.getOperands().stream()
                .anyMatch(arg -> JsonStringIdentity.containsCharacter(arg.getType())))) {
      return false;
    }
    return call.getOperands().stream()
        .allMatch(operand -> comparisonPreservesCaches(operand, usage));
  }

  private static int inputStringComparison(RexCall call) {
    var operands = call.getOperands();
    if (operands.size() != 2 || operands.stream().noneMatch(RexInputRef.class::isInstance)
        || operands.stream().anyMatch(a -> !isCharacter(a)
            || !(a instanceof RexInputRef || JsonStringIdentity.isNonNullCharacterLiteral(a)
                && !JsonStringIdentity.containsSensitiveString(a)))) return -1;
    var operator = call.getOperator();
    if (operator == SqlStdOperatorTable.LESS_THAN) return ScalarOp.LESS_THAN;
    if (operator == SqlStdOperatorTable.LESS_THAN_OR_EQUAL) return ScalarOp.LESS_OR_EQUAL;
    if (operator == SqlStdOperatorTable.GREATER_THAN) return ScalarOp.GREATER_THAN;
    if (operator == SqlStdOperatorTable.GREATER_THAN_OR_EQUAL) return ScalarOp.GREATER_OR_EQUAL;
    if (operator == SqlStdOperatorTable.EQUALS) return ScalarOp.EQUAL;
    if (operator == SqlStdOperatorTable.NOT_EQUALS) return ScalarOp.NOT_EQUAL;
    return -1;
  }

  /**
   * Original input columns for a complete JVM Calc; other expression trees retain native dispatch.
   */
  private static int[] rowCalcInputColumns(
      int[] kinds, int[] payload, int[] childCounts, int[] projectionRoots, int conditionRoot) {
    if (kinds.length < 2 || kinds[0] != KIND_ROW_UDF
        || conditionRoot >= 0
        || projectionRoots.length != 1
        || projectionRoots[0] != 0
        || childCounts[0] != kinds.length - 1) return null;
    for (int i = 1; i < kinds.length; i++) {
      if (kinds[i] != KIND_INPUT_REF || childCounts[i] != 0) return null;
    }
    return java.util.Arrays.copyOfRange(payload, 1, kinds.length);
  }

  static boolean isRowCalc(int[] kinds) {
    return kinds.length > 0 && (kinds[0] == KIND_ROW_UDF
        || kinds[0] == ExpressionKind.CERTIFIED_ROW_BUILTIN.code());
  }

  private void configure(org.apache.flink.table.api.TableConfig tableConfig) {
    sessionZoneId = tableConfig.getLocalTimeZone().getId();
    calendarZoneOffsets = null;
    dateFormatOffsets = null;
    dateFormatOffsetsResolved = false;
    calendarZoneResolved = false;
    var expressionConfig = org.apache.flink.table.api.TableConfig.getDefault();
    expressionConfig.setRootConfiguration(tableConfig.getRootConfiguration());
    expressionConfig.addConfiguration(tableConfig.getConfiguration());
    expressionConfig.setLocalTimeZone(tableConfig.getLocalTimeZone());
    temporalConfig = expressionConfig;
    legacyCastBehaviour =
        tableConfig
            .get(
                org.apache.flink.table.api.config.ExecutionConfigOptions
                    .TABLE_EXEC_LEGACY_CAST_BEHAVIOUR)
            .isEnabled();
  }

  private boolean emitCalc(Calc calc) {
    calcProjection = true;
    RexProgram program = calc.getProgram();
    if (calc instanceof StreamPhysicalCalc && ExpressionPlanning.containsPrint(program)) {
      jvmExecutionReason = "PRINT requires Flink's row-major evaluation";
      return emitRowCalc(calc);
    }
    skipMapKeyCaches = program.getCondition() == null
        && program.getProjectList().stream().map(program::expandLocalRef)
            .allMatch(RexExpression::readsOnlyMapValues);
    if (containsTemporalUdf(program)) {
      if (!NativeConfig.temporalUdfEnabled()) {
        return reject("temporal scalar UDF execution is explicitly disabled");
      }
      jvmExecutionReason = "temporal scalar UDFs require Flink's external/internal conversions";
      return emitRowCalc(calc);
    }
    if (NativeConfig.sharedStatefulUdfEnabled() && hasSharedStatefulUdf(program)) {
      jvmExecutionReason = "shared stateful scalar UDF requires Flink's row-major evaluation";
      return emitRowCalc(calc);
    }
    if (binaryUdfCallCount(program) > 1) {
      jvmExecutionReason = "multiple binary UDF calls require whole-Calc JVM evaluation";
      return emitRowCalc(calc);
    }
    boolean directCharset = calc instanceof StreamPhysicalCalc && standaloneCharset(program);
    if (!directCharset && containsRuntimeCharset(program)) {
      jvmExecutionReason = "runtime charset resolution requires whole-Calc JVM evaluation";
      return emitRowCalc(calc);
    }
    if (!directCharset
        && (program.getProjectList().stream()
                .anyMatch(ref -> LegacyBinaryResults.containsEncode(program.expandLocalRef(ref)))
            || program.getCondition() != null
                && LegacyBinaryResults.containsEncode(program.expandLocalRef(program.getCondition())))) {
      jvmExecutionReason = "legacy binary results require whole-Calc JVM evaluation";
      return emitRowCalc(calc);
    }
    projectionRoot = null;
    if (program.getCondition() != null) {
      RexNode condition =
          SearchArguments.expandSearch(
              calc.getCluster().getRexBuilder(),
              null,
              program.expandLocalRef(program.getCondition()));
      conditionRoot = writer.nodeCount();
      if (!emit(condition)) {
        return false;
      }
      recordEditedStringInputs(condition);
    }
    for (RexLocalRef ref : program.getProjectList()) {
      projectionRoots.add(writer.nodeCount());
      // Expand a Sarg/SEARCH the same as in the condition — a `FILTER (WHERE x >= a AND x < b)`
      // lowers its range into a SEARCH inside a projected expression, not just the condition.
      RexNode projection =
          SearchArguments.expandSearch(
              calc.getCluster().getRexBuilder(), null, program.expandLocalRef(ref));
      projectionRoot = projection;
      if (!emit(projection)) {
        return false;
      }
      recordStringInputDecoding(projection);
      recordEditedStringInputs(projection);
    }
    outputNames = calc.getRowType().getFieldNames().toArray(new String[0]);
    return true;
  }

  private static boolean containsTemporalUdf(RexProgram program) {
    return program.getCondition() != null
            && containsTemporalUdf(program.expandLocalRef(program.getCondition()))
        || program.getProjectList().stream()
            .anyMatch(project -> containsTemporalUdf(program.expandLocalRef(project)));
  }

  private static boolean containsTemporalUdf(RexNode node) {
    if (node instanceof org.apache.calcite.rex.RexFieldAccess) {
      return containsTemporalUdf(((org.apache.calcite.rex.RexFieldAccess) node).getReferenceExpr());
    }
    if (!(node instanceof RexCall)) return false;
    RexCall call = (RexCall) node;
    return tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator()) != null
            && (isTemporalUdfType(call.getType())
                || call.getOperands().stream().anyMatch(arg -> isTemporalUdfType(arg.getType())))
        || call.getOperands().stream().anyMatch(RexExpression::containsTemporalUdf);
  }

  private static boolean isTemporalUdfType(RelDataType type) {
    return type.getSqlTypeName() == SqlTypeName.DATE
        || type.getSqlTypeName() == SqlTypeName.TIME
        || type.getSqlTypeName() == SqlTypeName.TIMESTAMP
        || type.getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
  }

  private static boolean standaloneCharset(RexProgram program) {
    if (program.getCondition() != null) {
      RexNode predicate = program.expandLocalRef(program.getCondition());
      if (containsRuntimeCharset(predicate) || LegacyBinaryResults.containsEncode(predicate))
        return false;
    }
    boolean found = false;
    for (var project : program.getProjectList()) {
      RexNode expression = program.expandLocalRef(project);
      if (expression instanceof RexCall && certifiedCharset((RexCall) expression) > 0) {
        if (found) return false;
        found = true;
      } else if (!(expression instanceof RexInputRef || expression instanceof RexLiteral)) {
        return false;
      }
    }
    return found;
  }

  private static int certifiedCharset(RexCall call) {
    boolean decode = call.getOperator() == FlinkSqlOperatorTable.DECODE;
    if (!decode && call.getOperator() != FlinkSqlOperatorTable.ENCODE) return 0;
    var args = call.getOperands();
    if (args.size() != 2
        || args.stream().anyMatch(arg -> !(arg instanceof RexInputRef || arg instanceof RexLiteral))
        || !isCharacter(args.get(1))
        || !(decode
            ? SqlTypeFamily.BINARY.contains(args.get(0).getType())
            : isCharacter(args.get(0)))) return 0;
    if (args.get(1) instanceof RexLiteral) {
      String name = ((RexLiteral) args.get(1)).getValueAs(String.class);
      if (name == null) return 0;
      try {
        String canonical = java.nio.charset.Charset.forName(name).name();
        if (!(canonical.equals("GBK") || canonical.equals("windows-1252"))
            && (decode || call.getType().getSqlTypeName() != SqlTypeName.BINARY)) return 0;
      } catch (IllegalArgumentException unsupported) {
        return 0;
      }
    }
    if (!decode) return CertifiedOp.ENCODE_CHARSET;
    return REPLACE_REVERSED_UTF16_BOM
        ? CertifiedOp.DECODE_CHARSET_LEGACY_BOM : CertifiedOp.DECODE_CHARSET;
  }

  private static boolean containsRuntimeCharset(RexProgram program) {
    // Composed runtime charsets need the generated program's representation checks.
    return program.getCondition() != null
            && containsRuntimeCharset(program.expandLocalRef(program.getCondition()))
        || program.getProjectList().stream()
            .anyMatch(project -> containsRuntimeCharset(program.expandLocalRef(project)));
  }

  private static boolean containsRuntimeCharset(RexNode node) {
    if (node instanceof org.apache.calcite.rex.RexFieldAccess) {
      org.apache.calcite.rex.RexFieldAccess access = ((org.apache.calcite.rex.RexFieldAccess) node);

      return containsRuntimeCharset(access.getReferenceExpr());
    }
    return node instanceof RexCall
        && ((((RexCall) node).getOperator().getName().equals("ENCODE")
                    || ((RexCall) node).getOperator().getName().equals("DECODE"))
                && ((RexCall) node).getOperands().size() == 2
                && !(((RexCall) node).getOperands().get(1) instanceof RexLiteral)
            || ((RexCall) node)
                .getOperands().stream().anyMatch(RexExpression::containsRuntimeCharset));
  }

  private static boolean hasSharedStatefulUdf(RexProgram program) {
    java.util.Set<String> functions = new java.util.HashSet<>();
    boolean[] shared = {false};
    var visitor =
        new org.apache.calcite.rex.RexVisitorImpl<Void>(true) {
          @Override
          public Void visitCall(RexCall call) {
            var function = tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator());
            if (function != null
                && !function.isDeterministic()
                && !functions.add(function.functionIdentifier())) shared[0] = true;
            return super.visitCall(call);
          }
        };
    if (program.getCondition() != null)
      program.expandLocalRef(program.getCondition()).accept(visitor);
    for (RexLocalRef project : program.getProjectList())
      program.expandLocalRef(project).accept(visitor);
    return shared[0];
  }

  private static int binaryUdfCallCount(RexProgram program) {
    int[] count = {0};
    var visitor =
        new org.apache.calcite.rex.RexVisitorImpl<Void>(true) {
          @Override
          public Void visitCall(RexCall call) {
            if (call.getType().getSqlTypeName() == SqlTypeName.VARBINARY
                && tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator())
                    != null) {
              count[0]++;
            }
            return super.visitCall(call);
          }
        };
    if (program.getCondition() != null)
      program.expandLocalRef(program.getCondition()).accept(visitor);
    for (RexLocalRef project : program.getProjectList())
      program.expandLocalRef(project).accept(visitor);
    return count[0];
  }

  static boolean containsSqlJson(RexProgram program) {
    if (program.getCondition() != null
        && containsSqlJson(program.expandLocalRef(program.getCondition()))) return true;
    return program.getProjectList().stream()
        .anyMatch(project -> containsSqlJson(program.expandLocalRef(project)));
  }

  private static int bufferedJsonCalls(RexProgram program) {
    int[] count = {0};
    var visitor = new org.apache.calcite.rex.RexVisitorImpl<Void>(true) {
      @Override
      public Void visitCall(RexCall call) {
        String name = call.getOperator().getName().toUpperCase(Locale.ROOT);
        if (bufferedJsonFunction(name)) count[0]++;
        return super.visitCall(call);
      }
    };
    if (program.getCondition() != null)
      program.expandLocalRef(program.getCondition()).accept(visitor);
    for (RexLocalRef projection : program.getProjectList())
      program.expandLocalRef(projection).accept(visitor);
    return count[0];
  }

  private static boolean scheduledJsonReaders(RexProgram program) {
    if (program.getCondition() != null
        && containsBufferedJson(program.expandLocalRef(program.getCondition()))) return false;
    for (RexLocalRef projection : program.getProjectList()) {
      RexNode node = program.expandLocalRef(projection);
      if (!containsBufferedJson(node)) continue;
      if (!(node instanceof RexCall)) return false;
      RexCall call = (RexCall) node;
      String name = call.getOperator().getName().toUpperCase(Locale.ROOT);
      if (!bufferedJsonFunction(name) || call.getOperands().isEmpty()) return false;
      RexNode document = call.getOperands().get(0);
      if (!(document instanceof RexInputRef || document instanceof RexLiteral)) return false;
    }
    return true;
  }

  private static boolean bufferedJsonFunction(String name) {
    return name.equals("JSON_VALUE") || name.equals("JSON_QUERY") || name.equals("JSON_EXISTS")
        || name.startsWith("IS JSON ") || name.startsWith("IS NOT JSON ");
  }

  private static boolean containsBufferedJson(RexNode node) {
    if (!(node instanceof RexCall)) return false;
    RexCall call = (RexCall) node;
    return bufferedJsonFunction(call.getOperator().getName().toUpperCase(Locale.ROOT))
        || call.getOperands().stream().anyMatch(RexExpression::containsBufferedJson);
  }

  private static boolean containsSqlJson(RexNode node) {
    if (node instanceof org.apache.calcite.rex.RexFieldAccess) {
      org.apache.calcite.rex.RexFieldAccess access = ((org.apache.calcite.rex.RexFieldAccess) node);

      return containsSqlJson(access.getReferenceExpr());
    }
    if (!(node instanceof RexCall)) return false;
    RexCall call = ((RexCall) node);

    switch (call.getOperator().getName().toUpperCase(Locale.ROOT)) {
      case "JSON_VALUE":
      case "JSON_EXISTS":
      case "JSON_QUERY":
      case "JSON_QUOTE":
      case "JSON_UNQUOTE":
      case "JSON_STRING":
      case "JSON_OBJECT":
      case "JSON_ARRAY":
      case "JSON":
      case "IS JSON VALUE":
      case "IS NOT JSON VALUE":
      case "IS JSON OBJECT":
      case "IS NOT JSON OBJECT":
      case "IS JSON ARRAY":
      case "IS NOT JSON ARRAY":
      case "IS JSON SCALAR":
      case "IS NOT JSON SCALAR":
        return true;
      default:
        return call.getOperands().stream().anyMatch(RexExpression::containsSqlJson);
    }
  }

  private static boolean containsRowExpression(RexProgram program) {
    var visitor =
        new org.apache.calcite.rex.RexVisitorImpl<Boolean>(true) {
          @Override
          public Boolean visitCall(RexCall call) {
            if (isBuiltinDefinition(call, org.apache.flink.table.functions.BuiltInFunctionDefinitions.TYPE_OF))
              return false;
            if (!nativeRowRepresentation(call)
                && (containsRowType(call.getType())
                    || call.getOperands().stream().anyMatch(arg -> containsRowType(arg.getType()))))
              return true;
            return call.getOperands().stream()
                .anyMatch(arg -> Boolean.TRUE.equals(arg.accept(this)));
          }

          @Override
          public Boolean visitInputRef(RexInputRef ref) {
            return false;
          }

          @Override
          public Boolean visitFieldAccess(org.apache.calcite.rex.RexFieldAccess access) {
            return access.getReferenceExpr().accept(this);
          }
        };
    if (program.getCondition() != null
        && Boolean.TRUE.equals(program.expandLocalRef(program.getCondition()).accept(visitor)))
      return true;
    return program.getProjectList().stream()
        .anyMatch(project -> Boolean.TRUE.equals(program.expandLocalRef(project).accept(visitor)));
  }

  private static boolean nativeRowRepresentation(RexCall call) {
    return NativeConfig.collectionExpressionsEnabled()
        && (nativeBasicRow(call) || nativeJsonStringContainer(call) || nativeRepresentedMapConstructor(call)
            || nativeInputMapProjection(call)
            || isBuiltinDefinition(
                    call, org.apache.flink.table.functions.BuiltInFunctionDefinitions.MAP_ENTRIES)
                && call.getOperands().size() == 1
                && nativeBasicMap(call.getOperands().get(0).getType()));
  }

  private static boolean containsCollectionStringFunction(RexProgram program) {
    return program.getCondition() != null
            && containsCollectionStringFunction(program.expandLocalRef(program.getCondition()))
        || program.getProjectList().stream()
            .anyMatch(project -> containsCollectionStringFunction(program.expandLocalRef(project)));
  }

  static boolean usesCollectionScalarUdf(RexProgram program) {
    if (!tech.streamfusion.arrow.ArrowConversion.nestedScalarUdfsEnabled()) return false;
    return program.getCondition() != null
            && containsCollectionScalarUdf(program.expandLocalRef(program.getCondition()))
        || program.getProjectList().stream()
            .anyMatch(ref -> containsCollectionScalarUdf(program.expandLocalRef(ref)));
  }

  private static boolean containsCollectionScalarUdf(RexNode node) {
    if (node instanceof RexFieldAccess)
      return containsCollectionScalarUdf(((RexFieldAccess) node).getReferenceExpr());
    if (!(node instanceof RexCall)) return false;
    var call = (RexCall) node;
    return tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator()) != null
            && (isCollectionUdfType(call.getType())
                || call.getOperands().stream()
                    .anyMatch(arg -> isCollectionUdfType(arg.getType())))
        || call.getOperands().stream().anyMatch(RexExpression::containsCollectionScalarUdf);
  }

  private static boolean isCollectionUdfType(RelDataType type) {
    return type.getSqlTypeName() == SqlTypeName.MAP
        || type.getSqlTypeName() == SqlTypeName.ARRAY
        || type.getSqlTypeName() == SqlTypeName.ROW
            && (rowCalcTypeCode(type, false) < 0 || containsNonNullElementArray(type));
  }

  private static boolean containsNonNullElementArray(RelDataType type) {
    return type.getSqlTypeName() == SqlTypeName.ARRAY && !type.getComponentType().isNullable()
        || type.getComponentType() != null && containsNonNullElementArray(type.getComponentType())
        || type.getKeyType() != null && containsNonNullElementArray(type.getKeyType())
        || type.getValueType() != null && containsNonNullElementArray(type.getValueType())
        || type.isStruct()
            && type.getFieldList().stream()
                .anyMatch(field -> containsNonNullElementArray(field.getType()));
  }

  private static boolean isNestedUdfType(RelDataType type) {
    return type.getSqlTypeName() == SqlTypeName.ROW || isCollectionUdfType(type);
  }

  private static boolean scalarArrayTypeSupported(RelDataType type) {
    if (type.getSqlTypeName() != SqlTypeName.ARRAY) return true;
    var element = type.getComponentType();
    switch (element.getSqlTypeName()) {
      case ARRAY:
        return scalarArrayTypeSupported(element);
      case BOOLEAN:
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      case BIGINT:
      case FLOAT:
      case DOUBLE:
      case DECIMAL:
      case CHAR:
      case VARCHAR:
      case VARBINARY:
      case DATE:
      case TIME:
      case TIMESTAMP:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        return true;
      default:
        return false;
    }
  }

  private static boolean containsCollectionStringFunction(RexNode node) {
    if (node instanceof org.apache.calcite.rex.RexFieldAccess) {
      org.apache.calcite.rex.RexFieldAccess access = ((org.apache.calcite.rex.RexFieldAccess) node);

      return containsCollectionStringFunction(access.getReferenceExpr());
    }
    return node instanceof RexCall
        && (java.util.Set.of("REGEXP_EXTRACT_ALL", "STR_TO_MAP")
                .contains(((RexCall) node).getOperator().getName())
            || ((RexCall) node)
                .getOperands().stream().anyMatch(RexExpression::containsCollectionStringFunction));
  }

  private boolean emitRowCalc(Calc calc) {
    rowFusion = true;
    RexProgram program = calc.getProgram();
    boolean collectionProgram =
        CollectionExpressionSemantics.requiresStringCarrierEvaluation(calc)
            || (usesCollectionFunctions(program) || usesCollectionScalarUdf(program))
                && program.getExprList().stream()
                    .anyMatch(
                        expression ->
                            CollectionExpressionSemantics.sensitive(expression.getType()));
    preserveCollections = collectionProgram || containsSqlJson(program);
    List<RexNode> arguments = new ArrayList<>();
    List<org.apache.flink.table.types.logical.LogicalType> types = new ArrayList<>();
    List<Integer> codes = new ArrayList<>();
    Map<Integer, RexInputRef> inputs = new java.util.LinkedHashMap<>();
    var remap =
        new org.apache.calcite.rex.RexShuttle() {
          @Override
          public RexNode visitInputRef(RexInputRef input) {
            return inputs.computeIfAbsent(
                input.getIndex(),
                ignored -> {
                  int code = rowCalcTypeCode(input.getType(), collectionProgram);
                  if (code < 0)
                    throw new IllegalArgumentException(
                        "row-fused UDF input type is not supported: " + input.getType());
                  if (preserveCollections) code = rowCalcTypeCode(input.getType(), true);
                  RexInputRef replacement = new RexInputRef(arguments.size(), input.getType());
                  arguments.add(input);
                  types.add(
                      org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalType(
                          input.getType()));
                  codes.add(code);
                  return replacement;
                });
          }
        };
    try {
      RexNode condition =
          program.getCondition() == null
              ? null
              : SearchArguments.expandSearch(
                  calc.getCluster().getRexBuilder(),
                  null,
                  program.expandLocalRef(program.getCondition()));
      if (condition != null) {
        if (!validateGeneratedExpression(condition)) return false;
        condition = condition.accept(remap);
      }
      List<RexNode> projections = new ArrayList<>();
      for (RexLocalRef ref : program.getProjectList()) {
        RexNode projection =
            SearchArguments.expandSearch(
                calc.getCluster().getRexBuilder(), null, program.expandLocalRef(ref));
        if (!validateDecimalRoundingBoundary(projection)) return false;
        if (!validateGeneratedExpression(projection)) return false;
        if (JsonStringIdentity.containsCharacter(projection.getType())
            && JsonStringIdentity.containsBinaryString(projection)
            && !(byteBackedRowResult && SqlTypeFamily.CHARACTER.contains(projection.getType()))) {
          return reject("binary-backed STRING requires a final scalar projection");
        }
        if (LegacyBinaryResults.variableResult(
            projection, Boolean.TRUE.equals(legacyCastBehaviour)))
          variableBinaryProjections.add(projections.size());
        if (rowCalcTypeCode(projection.getType(), collectionProgram) < 0
            && !LegacyBinaryResults.variableResult(
                projection, Boolean.TRUE.equals(legacyCastBehaviour)))
          return reject("row-fused UDF output type is not supported: " + projection.getType());
        projections.add(projection.accept(remap));
      }
      RexNode originalProjection = condition == null && projections.size() == 1 && !byteBackedRowResult
          ? program.expandLocalRef(program.getProjectList().get(0)) : null;
      int regex = directCollectionRegex(originalProjection);
      if (regex != 0) {
        // Supply inspected literals to Rust while preserving the original constant expressions
        // inside Flink's generated evaluator.
        preserveCollections = true;
        arguments.clear();
        types.clear();
        codes.clear();
        var references = new ArrayList<RexNode>();
        var call = (RexCall) originalProjection;
        for (RexNode operand : call.getOperands()) {
          references.add(operand instanceof RexLiteral
              ? operand : new RexInputRef(arguments.size(), operand.getType()));
          arguments.add(operand);
          types.add(org.apache.flink.table.planner.calcite.FlinkTypeFactory
              .toLogicalType(operand.getType()));
          int code = rowCalcTypeCode(operand.getType(), true);
          codes.add(code == tech.streamfusion.operator.NativeUdf.TYPE_STRING
              ? tech.streamfusion.operator.NativeUdf.TYPE_INTERNAL : code);
        }
        projections.set(0, call.clone(call.getType(), references));
      }
      var exactCalls = exactDoubleTruncateCalls(calc);
      if (condition != null) condition = condition.accept(exactCalls);
      projections.replaceAll(projection -> projection.accept(exactCalls));
      if (arguments.isEmpty()) {
        types.add(new org.apache.flink.table.types.logical.IntType());
        codes.add(tech.streamfusion.operator.NativeUdf.TYPE_INT);
      }
      var resultType =
          org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalRowType(
              calc.getRowType());
      if (!variableBinaryProjections.isEmpty()) {
        var fields = new java.util.ArrayList<>(resultType.getFields());
        for (int index : variableBinaryProjections) {
          var field = fields.get(index);
          fields.set(
              index,
              new org.apache.flink.table.types.logical.RowType.RowField(
                  field.getName(),
                  new org.apache.flink.table.types.logical.VarBinaryType(
                      field.getType().isNullable(),
                      org.apache.flink.table.types.logical.VarBinaryType.MAX_LENGTH)));
        }
        resultType = new org.apache.flink.table.types.logical.RowType(fields);
      }
      var function =
          FlinkExpressionGenerator.generate(
              projections,
              condition,
              types.toArray(org.apache.flink.table.types.logical.LogicalType[]::new),
              resultType,
              temporalConfig,
              expressionClassLoader,
              preserveCollections && !serializedJsonRowResult);
      Method eval = FlinkExpressionFunction.class.getMethod("eval", Object[].class);
      int index =
          addUdf(
              tech.streamfusion.operator.NativeUdf.Descriptor.forFunction(
                  function,
                  eval,
                  codes.stream().mapToInt(Integer::intValue).toArray(),
                  tech.streamfusion.operator.NativeUdf.TYPE_ROW));
      projectionRoots.add(writer.nodeCount());
      add(regex == 0 ? KIND_ROW_UDF : ExpressionKind.CERTIFIED_ROW_BUILTIN.code(),
          writer.longCount(), Math.max(1, arguments.size()));
      writer.appendLong((long) index);
      writer.appendLong((long) writer.stringCount());
      if (regex != 0) writer.appendLong((long) regex);
      var schema = function.arrowResultSchema();
      writer.appendString(Base64.getEncoder().encodeToString(schema.serializeAsMessage()));
      if (arguments.isEmpty()) {
        add(KIND_LIT_INT, writer.longCount(), 0);
        writer.appendLong(0L);
      }
      for (RexNode argument : arguments) if (!emit(argument)) return false;
      outputNames = calc.getRowType().getFieldNames().toArray(new String[0]);
      nativeFunctionCalls.clear();
      jvmFunctionCalls.clear();
      captureCalcFunctions(calc, jvmFunctionCalls);
      if (regex != 0) nativeFunctionCalls.add(((RexCall) originalProjection).getOperator().getName());
      return true;
    } catch (Exception unsupported) {
      return reject("host Calc cannot be generated: " + unsupported.getMessage());
    }
  }

  private int directCollectionRegex(RexNode projection) {
    if (!(projection instanceof RexCall)) return 0;
    var call = (RexCall) projection;
    var operands = call.getOperands();
    if (operands.stream().anyMatch(operand ->
        !(operand instanceof RexInputRef || operand instanceof RexLiteral)
            || rowCalcTypeCode(operand.getType(), true) < 0
            || JsonStringIdentity.containsSensitiveString(operand))) return 0;
    int arity = operands.size();
    if ((arity == 2 || arity == 3)
        && tech.streamfusion.compat.FlinkCompat.isBuiltinRegexpExtractAll(call.getOperator())) {
      return CertifiedOp.REGEXP_ARRAY_RESULT;
    }
    if ((arity == 1 || arity == 3) && call.getOperator() == FlinkSqlOperatorTable.STR_TO_MAP) {
      return CertifiedOp.REGEXP_MAP_RESULT;
    }
    return 0;
  }

  private String reasonOrDefault() {
    return reason != null ? reason : "unsupported Calc expression";
  }

  @Override
  public List<String> nativeFunctionCalls() {
    return List.copyOf(nativeFunctionCalls);
  }

  @Override
  public List<String> jvmFunctionCalls() {
    return List.copyOf(jvmFunctionCalls);
  }

  @Override
  public String jvmExecutionReason() {
    return jvmExecutionReason != null
        ? jvmExecutionReason
        : "host-exact or scalar-UDF implementation selected";
  }

  private void captureCalcFunctions(Calc calc, Set<String> calls) {
    RexProgram program = calc.getProgram();
    if (program.getCondition() != null) {
      captureFunctions(
          SearchArguments.expandSearch(
              calc.getCluster().getRexBuilder(),
              null,
              program.expandLocalRef(program.getCondition())),
          calls);
    }
    for (RexLocalRef projection : program.getProjectList()) {
      captureFunctions(
          SearchArguments.expandSearch(
              calc.getCluster().getRexBuilder(), null, program.expandLocalRef(projection)),
          calls);
    }
  }

  private static void captureFunctions(RexNode expression, Set<String> calls) {
    expression.accept(
        new org.apache.calcite.rex.RexVisitorImpl<Void>(true) {
          @Override
          public Void visitCall(RexCall call) {
            if (isFunction(call)) {
              calls.add(call.getOperator().getName().toUpperCase(Locale.ROOT));
            }
            return super.visitCall(call);
          }
        });
  }

  private static boolean isFunction(RexCall call) {
    SqlSyntax syntax = call.getOperator().getSyntax();
    return call.getKind() == SqlKind.CAST
        || call.getKind() == SqlKind.MINUS_PREFIX
        || call.getOperator() == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRY_CAST
        || call.getKind() == SqlKind.ARRAY_VALUE_CONSTRUCTOR
        || call.getKind() == SqlKind.MAP_VALUE_CONSTRUCTOR
        || call.getKind() == SqlKind.ROW
        || syntax == SqlSyntax.FUNCTION
        || syntax == SqlSyntax.FUNCTION_STAR
        || syntax == SqlSyntax.FUNCTION_ID;
  }

  /** The pre-order node index of each projection tree's root. */
  @Override
  public int[] projectionRoots() {
    return toIntArray(projectionRoots);
  }

  @Override
  public boolean isVariableBinaryProjection(int index) {
    return variableBinaryProjections.contains(index);
  }

  @Override
  public boolean isBinaryStringProjection(int index) {
    return binaryStringProjections.contains(index);
  }

  /** The condition tree's root node index, or -1 if the Calc has no condition. */
  @Override
  public int conditionRoot() {
    return conditionRoot;
  }

  /** The Calc's output column names, in order. */
  @Override
  public String[] outputNames() {
    return outputNames;
  }

  /**
   * Remaps every top-level input-column reference through {@code map} (old column index → new), in
   * place. Used when the entry transpose prunes the input: the Arrow batch the native operator sees
   * holds only the read columns, compacted, so each {@code INPUT_REF} points at its new position.
   * Nested field access is encoded by name and the pruned fields keep their names, so it is
   * unaffected.
   */
  @Override
  public RexExpression remapInputs(int[] map) {
    writer.remapInputs(map);
    return this;
  }

  @Override
  public int[] kinds() { return writer.kinds(); }

  @Override
  public int[] payload() { return writer.payload(); }

  @Override
  public boolean exceedsTreeDepth(int limit) { return writer.exceedsTreeDepth(limit); }

  @Override
  public int[] childCounts() { return writer.childCounts(); }

  @Override
  public long[] longs() { return writer.longs(); }

  @Override
  public double[] doubles() { return writer.doubles(); }

  @Override
  public String[] strings() { return writer.strings(); }

  /**
   * Records a UDF to register at operator open() and returns its local index (baked into the {@code
   * longs} pool in place of a plan-time global id); also notes the next {@code longs} slot as the
   * one holding that index, so the operator's {@link tech.streamfusion.operator.NativeUdf.Binding}
   * can patch it to the runtime id.
   */
  private int addUdf(tech.streamfusion.operator.NativeUdf.Descriptor descriptor) {
    int localIndex = udfs.size();
    udfs.add(descriptor);
    udfIdSlots.add(writer.longCount());
    return localIndex;
  }

  /** The UDF registrations this encoded expression needs, to carry into the operator. */
  @Override
  public tech.streamfusion.operator.NativeUdf.Binding udfBinding() {
    return new tech.streamfusion.operator.NativeUdf.Binding(
        udfs.toArray(new tech.streamfusion.operator.NativeUdf.Descriptor[0]),
        toIntArray(udfIdSlots),
        udfs.size() == 1
            ? rowCalcInputColumns(
                kinds(), payload(), childCounts(), projectionRoots(), conditionRoot())
            : null);
  }

  /**
   * Appends {@code node} in pre-order; returns false (abandoning the encode) on an unsupported
   * node.
   */
  private boolean emit(RexNode node) {
    if (node instanceof RexCall) {
      var call = (RexCall) node;
      if (node == projectionRoot && calcProjection && !unnestOperand && legacyCastBehaviour != null
          && verifiedDecimalCharacterProjectionDefault(call)) {
        // The released Calc writes the CAST's initialized empty string for this final slot.
        // Other consumers still need the arithmetic NULL flag.
        add(KIND_CALL, ScalarOp.IF_NULL, 2);
        if (!emitDecimalCharacterCast(call)) return false;
        emitString("");
        nativeFunctionCalls.add("CAST");
        return true;
      }
      int rounding = decimalIntegralConsumer(call);
      if (rounding != 0) {
        var decimal = (RexCall) call.getOperands().get(0);
        nativeFunctionCalls.add(decimal.getOperator().getName());
        if (SqlTypeFamily.INTEGER.contains(call.getType())) {
          int target = narrowingIntTargetCode(SqlTypeName.BIGINT, call.getType().getSqlTypeName());
          if (target >= 0) add(KIND_CAST_NARROW, target, 1);
        }
        add(KIND_CALL, rounding, 1);
        return emit(decimal.getOperands().get(0));
      }
    }
    if (node instanceof RexCall
        && (node == projectionRoot || projectionRoot == null && writer.nodeCount() == conditionRoot)
        && (requiresDecimalCastFusion(node)
            || node == projectionRoot && requiresDecimalProjectionDefaults(node))) {
      if (requiresDecimalCastFusion(node) && legacyCastBehaviour == null) {
        return reject("Computed DECIMAL CAST requires the configured cast behavior");
      }
      return emitHostExpression((RexCall) node, true);
    }
    if (node instanceof RexInputRef) {
      add(KIND_INPUT_REF, ((RexInputRef) node).getIndex(), 0);
      return true;
    }
    if (node instanceof RexLiteral) {
      return emitLiteral((RexLiteral) node);
    }
    if (node instanceof RexCall) {
      RexCall call = (RexCall) node;
      if (call.getKind() == SqlKind.AS
          && call.getOperands().size() == 2
          && call.getOperands().get(1) instanceof RexLiteral
          && call.getType().equals(call.getOperands().get(0).getType())) {
        return emit(call.getOperands().get(0));
      }
      int root = writer.nodeCount();
      if (!emitCall(call)) {
        return false;
      }
      if (isFunction(call)) {
        String name = call.getOperator().getName().toUpperCase(Locale.ROOT);
        if (root < writer.nodeCount() && isJvmKind(writer.kind(root))) {
          jvmFunctionCalls.add(name);
        } else {
          nativeFunctionCalls.add(name);
        }
      }
      return true;
    }
    if (node instanceof RexFieldAccess) {
      RexFieldAccess access = (RexFieldAccess) node;
      add(KIND_FIELD_ACCESS, writer.stringCount(), 1);
      writer.appendString(access.getField().getName());
      return emit(access.getReferenceExpr());
    }
    return reject("unsupported expression node: " + node);
  }

  private boolean emitTypedNull(RelDataType type) {
    try {
      var logicalType =
          org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalType(type);
      var schema =
          tech.streamfusion.arrow.ArrowConversion.toArrowSchema(
              org.apache.flink.table.types.logical.RowType.of(logicalType));
      add(KIND_LIT_TYPED_NULL, writer.stringCount(), 0);
      writer.appendString(Base64.getEncoder().encodeToString(schema.serializeAsMessage()));
      return true;
    } catch (org.apache.flink.table.api.TableException
        | UnsupportedOperationException unsupportedType) {
      return reject("unsupported NULL literal type: " + type);
    }
  }

  private boolean emitLiteral(RexLiteral literal) {
    SqlTypeName type = literal.getType().getSqlTypeName();
    int temporalType = temporalTypeCode(literal.getType());
    if (temporalType == 11) {
      org.apache.flink.table.data.TimestampData timestamp =
          literal.isNull()
              ? null
              : org.apache.flink.table.data.TimestampData.fromLocalDateTime(
                  java.time.LocalDateTime.parse(
                      literal
                          .getValueAs(org.apache.calcite.util.TimestampString.class)
                          .toString()
                          .replace(' ', 'T')));
      add(KIND_LIT_TIMESTAMP, writer.longCount(), 0);
      writer.appendLong(timestamp == null ? 0L : 1L);
      writer.appendLong(timestamp == null ? 0L : timestamp.getMillisecond());
      writer.appendLong(timestamp == null ? 0L : (long) timestamp.getNanoOfMillisecond());
      return true;
    }
    if (temporalType >= 0) {
      long value = 0;
      if (!literal.isNull()) {
        try {
          switch (temporalType) {
            case 9:
              value =
                  literal.getValueAs(org.apache.calcite.util.DateString.class).getDaysSinceEpoch();
              break;
            case 10:
              value = literal.getValueAs(org.apache.calcite.util.TimeString.class).getMillisOfDay();
              break;
            case 12:
            case 13:
              value = literal.getValueAs(Long.class);
              break;
            default:
              throw new IllegalArgumentException("unsupported temporal literal " + type);
          }
        } catch (ArithmeticException e) {
          return reject("temporal literal exceeds its integer range");
        }
      }
      add(KIND_LIT_TEMPORAL, writer.longCount(), 0);
      writer.appendLong((long) temporalType);
      writer.appendLong(literal.isNull() ? 0L : 1L);
      writer.appendLong(value);
      return true;
    }
    if (literal.isNull()) {
      if (type == SqlTypeName.CHAR
          || type == SqlTypeName.VARCHAR
          || type == SqlTypeName.VARBINARY) {
        if (type == SqlTypeName.VARBINARY) return emitBinaryLiteral(null);
        add(KIND_LIT_STRING, writer.stringCount(), 0);
        writer.appendString(null);
        return true;
      }
      if (type == SqlTypeName.NULL) {
        add(KIND_LIT_NULL, -1, 0);
        return true;
      }
      return emitTypedNull(literal.getType());
    }
    switch (type) {
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      case BIGINT:
        {
          Long value = literal.getValueAs(Long.class);
          if (value == null) {
            return false;
          }
          add(integerLiteralKind(type), writer.longCount(), 0);
          writer.appendLong(value);
          return true;
        }
      case DECIMAL:
        {
          BigDecimal value = literal.getValueAs(BigDecimal.class);
          if (value == null) {
            return false;
          }
          // Emit as an exact Decimal128: one string-pool entry "unscaled|precision|scale", where
          // unscaled is the integer value at the declared scale (a string, as it can exceed i64).
          // Decimal arithmetic then stays in Decimal128 rather than routing through double.
          int precision = literal.getType().getPrecision();
          int scale = literal.getType().getScale();
          BigDecimal rounded = value.setScale(scale, RoundingMode.HALF_UP);
          if (rounded.precision() > precision) {
            add(KIND_CAST_DECIMAL, precision * 100 + scale, 1);
            add(KIND_LIT_NULL, -1, 0);
            return true;
          }
          BigInteger unscaled = rounded.unscaledValue();
          add(KIND_LIT_DECIMAL, writer.stringCount(), 0);
          writer.appendString(unscaled + "|" + precision + "|" + scale);
          return true;
        }
      case FLOAT:
      case REAL:
        {
          Double value = literal.getValueAs(Double.class);
          if (value == null) {
            return false;
          }
          // The host evaluates FLOAT arithmetic in single precision. A double literal would widen
          // the
          // whole expression, changing both the result type the plan promised and its last bits.
          add(KIND_LIT_FLOAT, writer.doubleCount(), 0);
          writer.appendDouble(value);
          return true;
        }
      case DOUBLE:
        {
          Double value = literal.getValueAs(Double.class);
          if (value == null) {
            return false;
          }
          add(KIND_LIT_DOUBLE, writer.doubleCount(), 0);
          writer.appendDouble(value);
          return true;
        }
      case CHAR:
      case VARCHAR:
        {
          String value = literal.getValueAs(String.class);
          if (value == null) {
            return false;
          }
          add(KIND_LIT_STRING, writer.stringCount(), 0);
          writer.appendString(value);
          return true;
        }
      case BINARY:
      case VARBINARY:
        {
          org.apache.calcite.avatica.util.ByteString value =
              literal.getValueAs(org.apache.calcite.avatica.util.ByteString.class);
          if (value == null) {
            return false;
          }
          return emitBinaryLiteral(value.getBytes());
        }
      case BOOLEAN:
        {
          Boolean value = literal.getValueAs(Boolean.class);
          if (value == null) {
            return false;
          }
          add(KIND_LIT_BOOL, writer.longCount(), 0);
          writer.appendLong(value ? 1L : 0L);
          return true;
        }
      default:
        return reject("unsupported literal type: " + type);
    }
  }

  private boolean emitBinaryLiteral(byte[] bytes) {
    add(KIND_LIT_BINARY, writer.longCount(), 0);
    writer.appendLong(bytes == null ? -1L : bytes.length);
    if (bytes != null) {
      for (byte item : bytes) writer.appendLong((long) (item & 0xff));
    }
    return true;
  }

  private boolean emitCollectionOperand(RexNode node) {
    if (node instanceof RexInputRef && Set.of(SqlTypeName.MAP,SqlTypeName.MULTISET).contains(node.getType().getSqlTypeName())) {
      add(KIND_CALL, ScalarOp.COLLECTION_STRING_MAP_INPUT,1);
      return emit(node);
    }
    if (isCharacter(node) && node instanceof RexLiteral) {
      RexLiteral literal = (RexLiteral) node;
      add(KIND_CALL, ScalarOp.COLLECTION_STRING_LITERAL, 1);
      if (literal.isNull()) {
        add(KIND_LIT_BINARY, writer.longCount(), 0);
        writer.appendLong(-1L);
      } else {
        String value = literal.getValueAs(String.class);
        add(KIND_LIT_BINARY, writer.longCount(), 0);
        writer.appendLong((long) value.length() * 2);
        for (int i = 0; i < value.length(); i++) {
          writer.appendLong((long) (value.charAt(i) & 0xff));
          writer.appendLong((long) (value.charAt(i) >>> 8));
        }
      }
      return true;
    }
    return emit(node);
  }

  private boolean emitRepresentedCollectionCall(RexCall call, int opcode) {
    preserveCollections = true;
    add(KIND_CALL, opcode, call.getOperands().size());
    for (RexNode operand : call.getOperands()) {
      if (!emitCollectionOperand(operand)) return false;
    }
    return true;
  }

  private static boolean readsOnlyMapValues(RexNode projection) {
    return (projection instanceof RexInputRef || projection instanceof RexLiteral)
            && !CollectionExpressionSemantics.sensitive(projection.getType())
        || projection instanceof RexCall
            && ((RexCall) projection).getOperator().getName().equals("MAP_VALUES")
            && ((RexCall) projection).getOperands().get(0) instanceof RexInputRef
            && !CollectionExpressionSemantics.sensitive(projection.getType())
            && nativeInputMapProjection((RexCall) projection);
  }

  private boolean uniqueObjectConstruction;

  private static boolean verifiedSortInput(RexNode node) {
    if (!(node instanceof RexCall)) return false;
    var call = (RexCall) node;
    if (tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator()) != null) return false;
    if (call.getOperator().getName().equals("ARRAY_DISTINCT")) return true;
    if (call.getKind() == SqlKind.ARRAY_VALUE_CONSTRUCTOR) return call.getOperands().size() < 32;
    if (!call.getOperator().getName().equals("ARRAY_SLICE") || call.getOperands().size() != 3)
      return false;
    var args = call.getOperands();
    if (!(args.get(1) instanceof RexLiteral) || !(args.get(2) instanceof RexLiteral)
        || ((RexLiteral) args.get(1)).isNull() || ((RexLiteral) args.get(2)).isNull()) return false;
    Integer start = ((RexLiteral) args.get(1)).getValueAs(Integer.class);
    Integer end = ((RexLiteral) args.get(2)).getValueAs(Integer.class);
    return start != null && start == 1 && end != null && end >= 1 && end < 32;
  }

  private boolean emitCall(RexCall call) {
    var hiveTrimInput = HiveTrimLength.input(call);
    if (hiveTrimInput != null) {
      return emitCertifiedBuiltin(call, CertifiedOp.HIVE_TRIM_EMPTY, null, hiveTrimInput);
    }
    int trim = nativeTrimOperation(call);
    if (trim != 0) {
      var args = call.getOperands();
      return emitNativeTrim(call, args.get(args.size() == 3 ? 2 : 0), args.get(1), trim);
    }
    if (call == projectionRoot && javaStringInputs && isCaseOverStringChoice(call)) {
      return emitCaseOverStringChoice(call);
    }
    if (call == projectionRoot && isRepresentedString(call)
        && (NativeStringFusion.representedEdit(call) != ScalarOp.REPLACE
            || call.getOperands().stream().anyMatch(RexExpression::isRepresentedString))) {
      return emitRepresentedString(call);
    }
    if ((call.getOperator() == SqlStdOperatorTable.CHAR_LENGTH
            || call.getOperator() == SqlStdOperatorTable.CHARACTER_LENGTH)
        && call.getOperands().size() == 1 && isRepresentedString(call.getOperands().get(0))) {
      add(ExpressionKind.REPRESENTED_STRING_LENGTH.code(), 0, 1);
      return emitRepresentedString((RexCall) call.getOperands().get(0));
    }
    if ((call.getOperator() == SqlStdOperatorTable.CHAR_LENGTH
            || call.getOperator() == SqlStdOperatorTable.CHARACTER_LENGTH)
        && call.getOperands().size() == 1 && nativeTrimOperation(call.getOperands().get(0)) != 0) {
      return emitBuiltinCall(call, ScalarOp.CHAR_LENGTH);
    }
    if (canCompareRepresentedStrings(call)) {
      var literalComparison = NativeStringFusion.match(call);
      if (literalComparison == null || !literalComparison.isNativeLiteralComparison()) {
        var operands = call.getOperands();
        int comparison = opCode(call.getKind());
        for (int side = 0; side < operands.size(); side++) {
          RexNode operand = operands.get(side);
          RexNode other = operands.get(1 - side);
          if (operand instanceof RexInputRef && directStringEdit(other)
              && ((RexCall) other).getOperands().stream().anyMatch(operand::equals)) {
            // Evaluating the other operand warms the same Flink StringData instance.
            comparison |= 0x100 << side;
          }
        }
        add(ExpressionKind.REPRESENTED_STRING_COMPARISON.code(), comparison, 2);
        for (RexNode operand : call.getOperands()) {
          if (!emitStringOperand(operand)) return false;
        }
        return true;
      }
    }
    if (call.getKind() == SqlKind.CASE && nativeStringPredicateCase(call)) {
      return emitBuiltinCall(call, ScalarOp.CASE);
    }
    if ((call.getKind() == SqlKind.IS_NULL || call.getKind() == SqlKind.IS_NOT_NULL)
        && call.getOperands().size() == 1
        && (isRepresentedString(call.getOperands().get(0))
            || nativeTrimOperation(call.getOperands().get(0)) != 0)) {
      add(KIND_CALL, call.getKind() == SqlKind.IS_NULL ? ScalarOp.IS_NULL : ScalarOp.IS_NOT_NULL, 1);
      return emitStringOperand(call.getOperands().get(0));
    }
    if ((call.getKind() == SqlKind.IS_NOT_DISTINCT_FROM || call.getKind() == SqlKind.IS_DISTINCT_FROM)
        && nativeNullSafeReferences(call)) return emitNullSafeReferences(call);
    if (containsMetadataDependentDecimalRounding(call)) {
      if (!validateDecimalRoundingBoundary(call)) return false;
      return emitHostExpression(call, true);
    }
    if (call.getOperands().size() == 1) {
      var sign = verifiedCompactDecimalSign(call.getOperands().get(0));
      if (sign != null && (call.getKind() == SqlKind.IS_NULL || call.getKind() == SqlKind.IS_NOT_NULL)) {
        add(KIND_CALL, opCode(call.getKind()), 1);
        return emit(sign.getOperands().get(0));
      }
      if (sign != null && call.getKind() == SqlKind.CAST
          && call.getType().getSqlTypeName() == SqlTypeName.VARCHAR
          && call.getType().getPrecision() == Integer.MAX_VALUE) {
        // Compact Flink SIGN allows +/-1 even when precision equals scale. Widen only the
        // internal input to the sign kernel so its formatted value retains the original scale.
        int scale = sign.getType().getScale();
        add(KIND_CAST, CAST_STRING, 1);
        add(KIND_CALL, ScalarOp.SIGN, 1);
        add(KIND_CAST_DECIMAL, (scale + 1) * 100 + scale, 1);
        return emit(sign.getOperands().get(0));
      }
    }
    if ((call.getKind() == SqlKind.CAST && SqlTypeFamily.CHARACTER.contains(call.getType())
            || call.getType().getSqlTypeName() == SqlTypeName.DECIMAL
                && (call.getKind() == SqlKind.CASE || call.getOperator().getName().equals("IF")))
        && call.getOperands().stream().anyMatch(NumericExpressionSemantics::containsCompactDecimalSign)) {
      return emitHostExpression(call, true);
    }
    if ((call.getKind() == SqlKind.AND || call.getKind() == SqlKind.OR)
        && containsExactScalarFunction(call)) {
      return emitHostExpression(call, true);
    }
    int primitiveCase = nativePrimitiveCase(call);
    if (primitiveCase != 0) {
      var input = (RexCall) call.getOperands().get(0);
      // Signed integer text contains no letters, so casing needs no second scan or output buffer.
      if (nativeIntegerTextProducer(input) != null) return emit(input);
      if (nativeBooleanCharacterCast(input)) return emitBooleanCharacterCast(input, primitiveCase == 51);
      return emitBuiltinCall(call, primitiveCase);
    }
    if ((call.getOperator()
                == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.CHAR_LENGTH
            || call.getOperator()
                == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.CHARACTER_LENGTH)
        && call.getOperands().size() == 1
        && call.getOperands().get(0) instanceof RexCall
        && (nativePrintf((RexCall) call.getOperands().get(0)) != 0
            || nativePrimitiveCase((RexCall) call.getOperands().get(0)) != 0)) {
      // Qualified primitive formatting/casing produces ASCII, so no UTF-16 identity is lost.
      return emitBuiltinCall(call, ScalarOp.CHAR_LENGTH);
    }
    int primitiveStringExtremum =
        isBuiltinDefinition(
                call, org.apache.flink.table.functions.BuiltInFunctionDefinitions.GREATEST)
            ? ScalarOp.GREATEST
            : isBuiltinDefinition(
                    call, org.apache.flink.table.functions.BuiltInFunctionDefinitions.LEAST)
                ? ScalarOp.LEAST
                : 0;
    if (primitiveStringExtremum != 0 && isCharacter(call) && call.getOperands().size() >= 2
        && call.getOperands().stream().allMatch(NumericExpressionSemantics::nativePrimitiveAsciiResult)) {
      return emitPrimitiveStringExtremum(call, primitiveStringExtremum);
    }
    if (call == projectionRoot && JsonStringIdentity.widensSerializedUnionString(call)) {
      RexNode input = call.getOperands().get(0);
      projectionRoot = input;
      try {
        return emit(input);
      } finally {
        projectionRoot = call;
      }
    }
    var decodedOperands = call.getOperands();
    if (call == projectionRoot && isBase64StringCase(call)) {
      binaryStringProjections.add(projectionRoots.size() - 1);
      return emitBase64StringCase(call);
    }
    if (decodedOperands.size() == 1 && isBase64Value(decodedOperands.get(0))) {
      RexCall decoder = (RexCall) decodedOperands.get(0);
      var operator = call.getOperator();
      if (operator == FlinkSqlOperatorTable.CHAR_LENGTH
          || operator == FlinkSqlOperatorTable.CHARACTER_LENGTH) {
        add(KIND_CALL, ScalarOp.CHAR_LENGTH, 1);
        return emitBase64Value(decoder);
      }
      if (operator == FlinkSqlOperatorTable.TO_BASE64) {
        add(KIND_CALL, ScalarOp.TO_BASE64_BINARY, 1);
        return emitBase64Value(decoder);
      }
      if (call.getKind() == SqlKind.IS_NULL || call.getKind() == SqlKind.IS_NOT_NULL) {
        add(KIND_CALL, opCode(call.getKind()), 1);
        return emitBase64Value(decoder);
      }
      if ((call.getKind() == SqlKind.CAST || operator == FlinkSqlOperatorTable.TRY_CAST)
          && SqlTypeFamily.BINARY.contains(call.getType()) && legacyCastBehaviour != null) {
        var target = call.getType().getSqlTypeName();
        int length = call.getType().getPrecision();
        if (legacyCastBehaviour) {
          add(KIND_BINARY_CAST, 0, 1);
          if (call == projectionRoot && target == SqlTypeName.BINARY)
            variableBinaryProjections.add(projectionRoots.size() - 1);
        } else if (target == SqlTypeName.BINARY) {
          add(KIND_BINARY_CAST, -length, 1);
        } else {
          add(KIND_BINARY_CAST,
              length == org.apache.flink.table.types.logical.VarBinaryType.MAX_LENGTH ? 0 : length, 1);
        }
        return emitBase64Value(decoder);
      }
    }
    if (isBase64ByteComparison(call)) {
      add(KIND_CALL, opCode(call.getKind()), 2);
      for (RexNode operand : decodedOperands) {
        if (operand instanceof RexLiteral) {
          String value = ((RexLiteral) operand).getValueAs(String.class);
          emitBinaryLiteral(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        } else {
          // A fresh decoded value has no Java cache. Flink compares the stored bytes
          // even when the other operand already has a cached Java string.
          add(KIND_BINARY_CAST, 0, 1);
          if (!(isBase64Decode(operand) ? emitBase64Bytes((RexCall) operand) : emit(operand)))
            return false;
        }
      }
      return true;
    }
    if (isBase64LengthCase(call) || isBase64NullTestCase(call)) {
      return emitBuiltinCall(call, ScalarOp.CASE);
    }
    if (call == projectionRoot && isNativeVariantCase(call)) {
      return emitVariantCase(call);
    }
    if (hasBoundedBinaryLiteralComparison(call)) return emitBoundedBinaryLiteralComparison(call);
    // The fused call produces an integer without passing a collection through Arrow.
    var regexCardinality = NativeStringFusion.regexCardinality(call);
    if (regexCardinality != null) {
      if (!emitCertifiedBuiltin(call, regexCardinality.operation, regexCardinality)) return false;
      nativeFunctionCalls.add(((RexCall) call.getOperands().get(0)).getOperator().getName());
      return true;
    }
    boolean primitivePrintfComparison = nativePrimitivePrintfComparison(call);
    if (call.getOperands().stream()
        .anyMatch(
            operand ->
                containsDecimalUdf(operand)
                    || (!primitivePrintfComparison && JsonStringIdentity.containsSensitiveString(operand))
                    || containsCacheSensitiveString(operand)
                    || containsModernBoundedBinaryCharacterCast(operand))) {
      return emitHostExpression(call, true);
    }
    if (tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator()) != null) {
      return emitUdf(call);
    }
    if (NativeConfig.collectionExpressionsEnabled() && call.getKind()==SqlKind.MAP_VALUE_CONSTRUCTOR) {
      var args=call.getOperands();
      if (nativeRepresentedMapConstructor(call)) {
        if (args.stream().anyMatch(this::requiresRowShortCircuit))
          return reject("MAP retains Flink evaluation for fallible arguments");
        return emitRepresentedCollectionCall(call,225);
      }
      java.util.Set<RexNode> keys=new java.util.HashSet<>();
      if (!nativeBasicMap(call.getType()) || args.isEmpty() || args.size()%2!=0
          || args.stream().anyMatch(this::requiresRowShortCircuit))
        return reject("MAP uses Flink evaluation outside total nullable basic pairs");
      if (args.size() > 2 && !tech.streamfusion.compat.FlinkCompat.ORDERED_MAP_CONSTRUCTORS)
        return reject("MAP retains Flink 1.18's generated-expression grouping order");
      for(int i=0;i<args.size();i+=2) {
        RexNode key=args.get(i);
        if (!(key instanceof RexLiteral || key instanceof RexInputRef) || !keys.add(key))
          return reject("MAP retains Flink's generated-expression key deduplication");
      }
      if (!hostSupportsConstructorField(call.getType().getKeyType())
          || !hostSupportsConstructorField(call.getType().getValueType()))
        return reject("MAP retains Flink 1.18's narrow-constructor code-generation failure");
      return emitBuiltinCall(call, ScalarOp.MAP_CONSTRUCTOR);
    }
    if (NativeConfig.collectionExpressionsEnabled() && call.getKind()==SqlKind.ROW) {
      if (call.getOperands().stream().anyMatch(arg -> !hostSupportsConstructorField(arg.getType())))
        return reject("ROW retains Flink 1.18's narrow-constructor code-generation failure");
      if (!nativeBasicRow(call)
          || call.getOperands().stream().anyMatch(this::requiresRowShortCircuit))
        return reject("ROW uses Flink evaluation outside total basic fields");
      boolean represented = call.getOperands().stream().anyMatch(ExpressionTypeSemantics::isCharacter);
      if (represented) preserveCollections = true;
      add(KIND_CALL, represented ? ScalarOp.BINARY_ROW_CONSTRUCTOR : ScalarOp.ROW_CONSTRUCTOR,call.getOperands().size()*2);
      for(int i=0;i<call.getOperands().size();i++) {
        if (!emitStringLiteral(call.getType().getFieldList().get(i).getName())
            || !(represented ? emitCollectionOperand(call.getOperands().get(i)) : emit(call.getOperands().get(i)))) return false;
      }
      return true;
    }
    if (NativeConfig.collectionExpressionsEnabled()
        && call.getOperator().getName().equals("OBJECT_UPDATE")) {
      if (!uniqueObjectConstruction || !nativeObjectUpdate(call))
        return reject(
            "OBJECT_UPDATE retains Flink mutation for shared or non-inline objects and non-atomic"
                + " values");
      var args=call.getOperands();var original=(RexCall)args.get(0);
      java.util.Map<String,RexNode> fields=new java.util.LinkedHashMap<>();
      for(int i=1;i<original.getOperands().size();i+=2)
        fields.put(((RexLiteral)original.getOperands().get(i)).getValueAs(String.class),original.getOperands().get(i+1));
      for(int i=1;i<args.size();i+=2)
        fields.put(((RexLiteral)args.get(i)).getValueAs(String.class),args.get(i+1));
      boolean represented = call.getType().getFieldList().stream()
          .anyMatch(field -> SqlTypeFamily.CHARACTER.contains(field.getType()));
      if (represented) preserveCollections = true;
      add(KIND_CALL, represented ? ScalarOp.OBJECT_CONSTRUCTOR : ScalarOp.OBJECT_UPDATE,call.getType().getFieldCount()*2);
      for(var field:call.getType().getFieldList()) {
        RexNode value=fields.get(field.getName());
        if (value==null || !emitStringLiteral(field.getName())
            || !(represented ? emitCollectionOperand(value) : emit(value))) return false;
      }
      return true;
    }
    if (NativeConfig.collectionExpressionsEnabled()
        && call.getOperator().getName().equals("OBJECT_OF")) {
      if (!nativeObjectOf(call) || call.getOperands().stream().anyMatch(this::requiresRowShortCircuit))
        return reject("OBJECT_OF uses Flink evaluation outside total basic fields");
      boolean represented = call.getType().getFieldList().stream()
          .anyMatch(field -> SqlTypeFamily.CHARACTER.contains(field.getType()));
      if (represented) preserveCollections = true;
      add(KIND_CALL, represented ? ScalarOp.OBJECT_CONSTRUCTOR : ScalarOp.OBJECT_OF,call.getOperands().size()-1);
      for(int i=1;i<call.getOperands().size();i+=2) {
        if (!emitStringLiteral(call.getType().getFieldList().get((i-1)/2).getName())
            || !(represented ? emitCollectionOperand(call.getOperands().get(i+1))
                : emit(call.getOperands().get(i+1)))) return false;
      }
      return true;
    }
    if (call.getKind()==SqlKind.ARRAY_VALUE_CONSTRUCTOR
        && !hostSupportsConstructorField(call.getType().getComponentType()))
      return reject("ARRAY retains Flink 1.18's narrow-constructor code-generation failure");
    if (NativeConfig.collectionExpressionsEnabled()
        && call.getKind() == SqlKind.ARRAY_VALUE_CONSTRUCTOR
        && nativeStringCollectionOperation(call)
        && !call.getOperands().isEmpty())
      return emitRepresentedCollectionCall(call, 171);
    boolean ordinaryArray = call.getKind() == SqlKind.ARRAY_VALUE_CONSTRUCTOR
        && call.getType().getComponentType().isNullable()
        && java.util.Set.of(SqlTypeName.BOOLEAN,SqlTypeName.TINYINT,SqlTypeName.SMALLINT,
            SqlTypeName.INTEGER,SqlTypeName.BIGINT,SqlTypeName.DECIMAL,SqlTypeName.DATE,
            SqlTypeName.TIME,SqlTypeName.TIMESTAMP,SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
            .contains(call.getType().getComponentType().getSqlTypeName())
        && call.getOperands().stream().noneMatch(this::requiresRowShortCircuit);
    if ((unnestOperand || ordinaryArray)
        && call.getKind() == SqlKind.ARRAY_VALUE_CONSTRUCTOR
        && !call.getOperands().isEmpty()
        && NativeConfig.collectionExpressionsEnabled()) {
      RelDataType element = call.getType().getComponentType();
      if (java.util.Set.of(
                  SqlTypeName.TINYINT,
                  SqlTypeName.SMALLINT,
                  SqlTypeName.INTEGER,
                  SqlTypeName.BIGINT,
                  SqlTypeName.FLOAT,
                  SqlTypeName.DOUBLE,
                  SqlTypeName.DECIMAL,
                  SqlTypeName.BOOLEAN,
                  SqlTypeName.DATE,
                  SqlTypeName.TIME,
                  SqlTypeName.TIMESTAMP,
                  SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
              .contains(element.getSqlTypeName())
          && call.getOperands().stream()
              .allMatch(
                  arg ->
                      org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(
                          element, arg.getType()))) {
        boolean compactTimestamp =
            (element.getSqlTypeName() == SqlTypeName.TIMESTAMP
                    || element.getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
                && element.getPrecision() <= 3;
        return emitBuiltinCall(call, compactTimestamp ? ScalarOp.ARRAY_CONSTRUCTOR_COMPACT_TIMESTAMP : ScalarOp.ARRAY_CONSTRUCTOR);
      }
    }
    if (isBuiltinDefinition(
        call, org.apache.flink.table.functions.BuiltInFunctionDefinitions.TYPE_OF)) {
      if (!NativeConfig.metadataExpressionsEnabled())
        return reject("TYPEOF requires streamfusion.experimental.metadataExpressions=true");
      return emitTypeOf(call);
    }
    if (call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.CURRENT_DATABASE
        || isBuiltinDefinition(
            call, org.apache.flink.table.functions.BuiltInFunctionDefinitions.CURRENT_DATABASE)) {
      if (!NativeConfig.metadataExpressionsEnabled())
        return reject(
            "CURRENT_DATABASE requires streamfusion.experimental.metadataExpressions=true");
      if (!call.getOperands().isEmpty()) return reject("CURRENT_DATABASE requires no arguments");
      var database =
          temporalConfig.getOptional(
              org.apache.flink.table.planner.utils.InternalConfigOptions
                  .TABLE_QUERY_CURRENT_DATABASE);
      if (!database.isPresent())
        return reject("CURRENT_DATABASE requires the query database context");
      return emitStringLiteral(database.get());
    }
    if (pairwiseStringComparisons) {
      int comparison = inputStringComparison(call);
      if (comparison >= 0) {
        add(ExpressionKind.STRING_COMPARISON.code(), comparison, 2);
        return emit(call.getOperands().get(0)) && emit(call.getOperands().get(1));
      }
    }
    {
      boolean switchResult0;
      switch (call.getKind()) {
        case LESS_THAN:
        case LESS_THAN_OR_EQUAL:
        case GREATER_THAN:
        case GREATER_THAN_OR_EQUAL:
          switchResult0 =
              call.getOperands().stream()
                  .anyMatch(operand -> SqlTypeFamily.CHARACTER.contains(operand.getType()));
          break;
        default:
          switchResult0 = false;
          break;
      }
      if (switchResult0 && !primitivePrintfComparison) {
        return reject("Flink string ordering depends on its Java or serialized representation");
      }
    }
    if ((call.getKind() == SqlKind.EQUALS || call.getKind() == SqlKind.NOT_EQUALS)
        && hasImplicitStringNumericCast(call)) {
      return reject("Flink rejects implicit VARCHAR/numeric equality during code generation");
    }
    if (isTimestampIdentityCast(call)) {
      return emit(call.getOperands().get(0));
    }
    if (call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.UUID
        || call.getOperator()
                instanceof org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction
            && ((org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction)
                        call.getOperator())
                    .getDefinition()
                == org.apache.flink.table.functions.BuiltInFunctionDefinitions.UUID) {
      if (!call.getOperands().isEmpty()
          || call.getType().getSqlTypeName() != SqlTypeName.CHAR
          || call.getType().getPrecision() != 36) {
        return reject("UUID requires the zero-argument CHAR(36) contract");
      }
      return emitBuiltinCall(call, ScalarOp.UUID);
    }
    if (call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.RAND
        || call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.RAND_INTEGER) {
      return emitRandom(call);
    }
    if (call.getOperator()
        == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.CARDINALITY) {
      if (call.getOperands().size() != 1
          || !java.util.Set.of(SqlTypeName.ARRAY, SqlTypeName.MAP)
              .contains(call.getOperands().get(0).getType().getSqlTypeName())) {
        return reject("CARDINALITY requires one ARRAY or MAP operand");
      }
      if (!NativeConfig.collectionExpressionsEnabled())
        return reject("CARDINALITY requires streamfusion.experimental.collectionExpressions=true");
      return emitBuiltinCall(call, ScalarOp.CARDINALITY);
    }
    long roundingWidth = nativeRoundingWidth(call);
    if (roundingWidth > 0) {
      boolean ltzCeil = call.getKind() == SqlKind.CEIL
          && call.getOperands().get(0).getType().getSqlTypeName()
              == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
          // Numeric epochs have zero fractions and bounded millis, so plain CEIL is exact.
          && !nativeTotalEpochTimestamp(call.getOperands().get(0));
      add(KIND_CALL, ltzCeil ? ScalarOp.UTC_LTZ_CEIL : ScalarOp.TEMPORAL_ROUND, ltzCeil ? 2 : 3);
      if (!emit(call.getOperands().get(0))) {
        return false;
      }
      add(KIND_LIT_LONG, writer.longCount(), 0);
      writer.appendLong(roundingWidth);
      if (!ltzCeil) {
        add(KIND_LIT_BOOL, writer.longCount(), 0);
        writer.appendLong("FLOOR".equals(call.getOperator().getName()) ? 0L : 1L);
      }
      return true;
    }
    String unixTimeFormat = nativeUnixTimeFormat(call);
    if (unixTimeFormat != null) {
      add(KIND_FROM_UNIXTIME, writer.stringCount(), 1);
      writer.appendString(unixTimeFormat);
      return emit(call.getOperands().get(0));
    }
    if (isNativeCalendarRound(call)) {
      add(KIND_CALL, ScalarOp.CALENDAR_ROUND, 3);
      if (!emit(call.getOperands().get(0))) return false;
      add(KIND_LIT_BOOL, writer.longCount(), 0);
      writer.appendLong(
          "YEAR".equals(String.valueOf(((RexLiteral) call.getOperands().get(1)).getValue()))
              ? 1L
              : 0L);
      add(KIND_LIT_BOOL, writer.longCount(), 0);
      writer.appendLong(call.getKind() == SqlKind.FLOOR ? 0L : 1L);
      return true;
    }
    String zonedRound = nativeZonedRound(call);
    if (zonedRound != null) {
      add(ExpressionKind.ZONED_ROUND.code(), writer.stringCount(), 1);
      writer.appendString(zonedRound);
      return emit(call.getOperands().get(0));
    }
    if ("ELT".equals(call.getOperator().getName())
        && SqlTypeFamily.BINARY.contains(call.getType())) {
      if (!tech.streamfusion.arrow.ArrowConversion.binaryEltEnabled())
        return reject("binary ELT explicitly disabled");
      if (call.getOperands().get(0).getType().getSqlTypeName() == SqlTypeName.INTEGER
          && call.getOperands().stream().noneMatch(this::requiresRowShortCircuit)) {
        add(KIND_BINARY_ELT, 0, call.getOperands().size());
        for (RexNode operand : call.getOperands()) if (!emit(operand)) return false;
        return true;
      }
    }
    Integer floatingRound = nativeFloatingRoundPosition(call);
    boolean runtimeFloatingRound = floatingRound == null && nativeFloatingRoundRuntimePosition(call);
    if (floatingRound != null || runtimeFloatingRound) {
      int flags = call.getOperator() == FlinkSqlOperatorTable.TRUNCATE ? 1 : 0;
      if (Runtime.version().feature() == 17) flags |= 2;
      int position = floatingRound == null ? 0 : floatingRound - Short.MIN_VALUE;
      add(ExpressionKind.FLOATING_ROUND.code(), (position << 2) | flags, runtimeFloatingRound ? 2 : 1);
      nativeFunctionCalls.add(call.getOperator().getName());
      return emit(call.getOperands().get(0))
          && (!runtimeFloatingRound || emit(call.getOperands().get(1)));
    }
    if (certifiedFloatingRoundRuntimePosition(call)) {
      int operation = call.getOperator() == FlinkSqlOperatorTable.ROUND
          ? CertifiedOp.ROUND_FLOATING
          : Runtime.version().feature() == 17
              ? CertifiedOp.TRUNCATE_FLOATING_JDK17 : CertifiedOp.TRUNCATE_FLOATING_JDK11;
      nativeFunctionCalls.add(call.getOperator().getName());
      return emitCertifiedBuiltin(call, operation);
    }
    if (isExactDoubleTruncate(call)) return emitExactDoubleTruncate(call);
    if (nativeTemporalExtremum(call))
      return emitBuiltinCall(
          call,
          "GREATEST".equalsIgnoreCase(call.getOperator().getName())
              ? ScalarOp.TEMPORAL_GREATEST
              : ScalarOp.TEMPORAL_LEAST);
    String zonedExtract = nativeZonedExtract(call);
    if (zonedExtract != null) {
      add(KIND_ZONED_EXTRACT, writer.stringCount(), 1);
      writer.appendString(zonedExtract);
      return emit(call.getOperands().get(1));
    }
    int intervalArithmetic = nativeIntervalArithmetic(call);
    if (intervalArithmetic != 0) {
      add(KIND_CALL, intervalArithmetic, 3);
      for (RexNode operand : call.getOperands()) if (!emit(operand)) return false;
      add(KIND_LIT_BOOL, writer.longCount(), 0);
      writer.appendLong(call.getKind() == SqlKind.MINUS ? 1L : 0L);
      return true;
    }
    int printf = NumericExpressionSemantics.nativePrintf(call, call == projectionRoot);
    if (printf != 0) {
      add(KIND_CALL, printf, call.getOperands().size());
      for (RexNode operand : call.getOperands()) {
        RexNode integerText = nativeIntegerTextProducer(operand);
        if (!emit(integerText == null ? operand : integerText)) return false;
      }
      return true;
    }
    int charset = call == projectionRoot ? certifiedCharset(call) : 0;
    if (charset > 0) {
      if (charset == CertifiedOp.ENCODE_CHARSET
          && call.getType().getSqlTypeName() == SqlTypeName.BINARY) {
        variableBinaryProjections.add(projectionRoots.size() - 1);
      }
      return emitCertifiedBuiltin(call, charset);
    }
    int certifiedBuiltin = certifiedBuiltin(call);
    if (certifiedBuiltin != 0) return emitCertifiedBuiltin(call, certifiedBuiltin);
    int decimalEpoch = nativeDecimalEpochTimestamp(call);
    if (!unnestOperand && decimalEpoch != 0) {
      add(KIND_CALL, decimalEpoch, 1);
      return emit(call.getOperands().get(0));
    }
    int epochTimestamp = nativeEpochTimestamp(call);
    if (epochTimestamp != 0
        && (!unnestOperand || call.getOperands().size() == 2)
        && (epochTimestamp == ScalarOp.UNNEST_EPOCH_MILLIS
                && unnestOperand
                && call.getOperands().get(0).getType().getSqlTypeName() == SqlTypeName.BIGINT
            || call.getOperands().get(0) instanceof RexInputRef
            || call.getOperands().get(0) instanceof RexLiteral
            || !unnestOperand && nativeIntegralOperand(call.getOperands().get(0)))) {
      add(KIND_CALL, epochTimestamp, 1);
      if (call.getOperands().get(0).getType().getSqlTypeName() != SqlTypeName.BIGINT) {
        add(KIND_CAST, CAST_BIGINT, 1);
      }
      return emit(call.getOperands().get(0));
    }
    if (!unnestOperand && nativeRuntimeEpochTimestamp(call)) {
      var precision = (RexCall) call.getOperands().get(1);
      add(KIND_CALL, ScalarOp.UNNEST_EPOCH_PRECISION, 1 + precision.getOperands().size());
      if (call.getOperands().get(0).getType().getSqlTypeName() != SqlTypeName.BIGINT) {
        add(KIND_CAST, CAST_BIGINT, 1);
      }
      if (!emit(call.getOperands().get(0))) return false;
      for (int i = 0; i < precision.getOperands().size() - 1; i += 2) {
        if (!emit(precision.getOperands().get(i))
            || !emitBoundedIntegralPosition(precision.getOperands().get(i + 1))) return false;
      }
      return emitBoundedIntegralPosition(
          precision.getOperands().get(precision.getOperands().size() - 1));
    }
    if (unnestOperand && isNativeUnnestTemporalCast(call)) return emitCast(call);
    String dateFormat = nativeLtzDateFormatPattern(call);
    if (dateFormat != null) {
      RexNode timestamp = call.getOperands().get(0);
      var zone = java.time.ZoneId.of(sessionZoneId);
      if (zone.normalized().equals(java.time.ZoneOffset.UTC)) {
        return emitTranslatedDateFormat(timestamp, dateFormat);
      }
      if (!dateFormatOffsetsResolved) {
        dateFormatOffsets = NativeUnixTimeFormat.encodeDateTimeFormatterOffsets(zone);
        dateFormatOffsetsResolved = true;
      }
      if (dateFormatOffsets != null) {
        add(ExpressionKind.ZONED_DATE_FORMAT.code(), writer.stringCount(), 1);
        writer.appendString(dateFormatOffsets + "|" + dateFormat);
        return emit(timestamp);
      }
    }
    if (certifiedIntegralRoundingPosition(call)) {
      return emitCertifiedBuiltin(call,
          call.getOperator() == FlinkSqlOperatorTable.ROUND
              ? CertifiedOp.ROUND_INTEGER : CertifiedOp.TRUNCATE_INTEGER);
    }
    double angleFactor = nativeAngleFactor(call);
    int floatingMath = nativeExactFloatingOperation(call);
    if (angleFactor != 0.0 || floatingMath != 0) {
      boolean angle = angleFactor != 0.0;
      add(KIND_CALL, angle ? ScalarOp.MULTIPLY : floatingMath, angle ? 2 : call.getOperands().size());
      for (RexNode input : call.getOperands()) {
        SqlTypeName type = input.getType().getSqlTypeName();
        if (type == SqlTypeName.DECIMAL) {
          add(KIND_DECIMAL_FLOAT, CAST_DOUBLE, 1);
        } else if (type != SqlTypeName.DOUBLE) {
          add(KIND_CAST, CAST_DOUBLE, 1);
        }
        if (!emit(input)) return false;
      }
      if (angle) {
        add(KIND_LIT_DOUBLE, writer.doubleCount(), 0);
        writer.appendDouble(angleFactor);
      }
      nativeFunctionCalls.add(call.getOperator().getName());
      return true;
    }
    int fixedPower = directFixedPower(call);
    if (fixedPower >= 0) {
      RexNode base = call.getOperands().get(0);
      nativeFunctionCalls.add(call.getOperator().getName());
      if (fixedPower == 1) return emit(base);
      if (fixedPower == 2) {
        add(KIND_CALL, ScalarOp.MULTIPLY, 2);
        return emit(base) && emit(base);
      }
      add(KIND_CALL, ScalarOp.CASE, 3);
      add(KIND_CALL, ScalarOp.IS_NULL, 1);
      if (!emit(base) || !emitTypedNull(call.getType())) return false;
      add(KIND_LIT_DOUBLE, writer.doubleCount(), 0);
      writer.appendDouble(1.0);
      return true;
    }
    if (needsTemporalFunction(call) || needsExactPower(call) || needsExactScalarFunction(call)) {
      return emitHostExpression(call, false);
    }
    if (call.getKind() == SqlKind.MINUS_PREFIX) {
      if (nativeDecimalNegate(call)) {
        return emitBuiltinCall(call, ScalarOp.NEGATE_INTEGER);
      }
      if (nativeIntegralNegate(call)) {
        boolean scalar = org.apache.calcite.plan.RelOptUtil.InputFinder.bits(call).isEmpty();
        return emitBuiltinCall(call, scalar ? ScalarOp.NEGATE_INTEGER : ScalarOp.NEGATE);
      }
      return emitFloatUnary(call, ScalarOp.NEGATE);
    }
    if (call.getKind() == SqlKind.CAST
        || call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRY_CAST) {
      return emitCast(call);
    }
    // Reinterpret only re-tags a value's type (e.g. stripping a time-attribute/ROWTIME marker),
    // never
    // changing the value — an identity projection of its first operand.
    if (call.getKind() == SqlKind.REINTERPRET) {
      return emit(call.getOperands().get(0));
    }
    if (call.getKind() == SqlKind.EXTRACT) {
      return emitExtract(call);
    }
    // Transmit Flink's resolved result type to each fused decimal kernel. Generic arithmetic
    // followed by a cast can overflow before rescaling, or infer a different intermediate scale.
    if (isDecimalArithmetic(call)) {
      int precision = call.getType().getPrecision();
      int scale = call.getType().getScale();
      int kind;
      switch (call.getKind()) {
        case PLUS:
          kind = KIND_DECIMAL_ADD;
          break;
        case MINUS:
          kind = KIND_DECIMAL_SUBTRACT;
          break;
        case TIMES:
          kind = KIND_DECIMAL_MULTIPLY;
          break;
        case DIVIDE:
          kind = KIND_DECIMAL_DIVIDE;
          break;
        case MOD:
          kind = KIND_DECIMAL_MOD;
          break;
        default:
          throw new IllegalStateException("not decimal arithmetic: " + call.getKind());
      }
      // Flink 1.18 casts integer operands inside the arithmetic null guard. Such
      // an implicit cast may overflow even when the mathematical result fits.
      int legacyIntegerCast =
          tech.streamfusion.compat.FlinkCompat.DECIMAL_ARITHMETIC_CASTS_INTEGERS_TO_RESULT
                  && call.getOperands().stream()
                      .anyMatch(operand -> SqlTypeFamily.INTEGER.contains(operand.getType()))
              ? 1 << 16
              : 0;
      add(kind, legacyIntegerCast | (precision * 100 + scale), 2);
      for (RexNode operand : call.getOperands()) {
        if (!emit(operand)) {
          return false;
        }
      }
      return true;
    }
    String functionName = call.getOperator().getName().toUpperCase(Locale.ROOT);
    int clockField;
    switch (functionName) {
      case "CURRENT_TIMESTAMP":
      case "CURRENT_ROW_TIMESTAMP":
      case "NOW":
        clockField = 0;
        break;
      case "LOCALTIMESTAMP":
        clockField = 1;
        break;
      case "CURRENT_DATE":
        clockField = 2;
        break;
      case "CURRENT_TIME":
      case "LOCALTIME":
        clockField = 3;
        break;
      case "CURRENT_WATERMARK":
        clockField = 5;
        break;
      case "UNIX_TIMESTAMP":
        clockField = call.getOperands().isEmpty() ? 4 : -1;
        break;
      default:
        clockField = -1;
        break;
    }
    if (clockField >= 0) {
      if (clockField == 5 && !watermarkAvailable) {
        return reject("CURRENT_WATERMARK requires a Calc runtime context");
      }
      String zone =
          sessionZoneId == null ? "UTC" : java.time.ZoneId.of(sessionZoneId).normalized().getId();
      if ("Z".equals(zone)) {
        zone = "UTC";
      }
      if (clockField >= 1 && clockField <= 3 && !nativeZoneSupported(zone)) {
        return reject("unsupported clock time zone " + zone);
      }
      add(KIND_CLOCK, writer.stringCount(), 0);
      writer.appendString(clockField + "|" + zone);
      return true;
    }
    if ("PROCTIME".equals(functionName)) {
      add(KIND_LIT_TEMPORAL, writer.longCount(), 0);
      writer.appendLong((long) temporalTypeCode(call.getType()));
      writer.appendLong(0L);
      writer.appendLong(0L);
      return true;
    }
    if ("PROCTIME_MATERIALIZE".equals(functionName)) {
      add(KIND_PROCTIME, 0, 0);
      return true;
    }
    if ("ITEM".equals(functionName)) {
      return emitItem(call);
    }
    if ("COALESCE".equals(functionName)) {
      if ((!RexUtil.isDeterministic(call) && !isNativeClockSelection(call))
          || containsScalarUdf(call)
          || requiresRowShortCircuit(call)) {
        return emitHostExpression(call, true);
      }
      return emitCoalesceAsCase(call.getOperands());
    }
    if (call.getOperator()
        == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.IF) {
      if (call.getOperands().size() != 3) return reject("IF requires three operands");
      boolean supportedType;
      switch (call.getType().getSqlTypeName()) {
        case BOOLEAN:
        case TINYINT:
        case SMALLINT:
        case INTEGER:
        case BIGINT:
        case FLOAT:
        case REAL:
        case DOUBLE:
        case DECIMAL:
        case CHAR:
        case VARCHAR:
        case DATE:
        case TIME:
        case TIMESTAMP:
        case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        case BINARY:
        case VARBINARY:
          supportedType = true;
          break;
        default:
          supportedType = false;
          break;
      }
      if (!supportedType) return reject("IF requires a verified scalar result type");
      boolean mixedExact = nativeMixedExactIf(call);
      if (!RexUtil.isDeterministic(call)
          || containsScalarUdf(call)
          || (!mixedExact
              && call.getOperands().subList(1, 3).stream()
                  .anyMatch(
                      operand ->
                          !org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(
                              operand.getType(), call.getType())))) {
        // Flink inserts branch casts in codegen and can hoist volatile/UDF evaluation.
        return emitHostExpression(call, true);
      }
      if (mixedExact) {
        add(KIND_DECIMAL_IF, call.getType().getPrecision() * 100 + call.getType().getScale(), 3);
      } else {
        add(KIND_CALL, opCode(SqlKind.CASE), 3);
      }
      for (RexNode operand : call.getOperands()) {
        if (!emit(operand)) return false;
      }
      return true;
    }
    Object functionCandidate;
    if ((functionCandidate = call.getOperator())
            instanceof org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction
        && ((org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction)
                    functionCandidate)
                .getDefinition()
            == org.apache.flink.table.functions.BuiltInFunctionDefinitions.IF_NULL) {
      return emitBuiltinCall(call, ScalarOp.IF_NULL);
    }
    if (call.getOperator()
        == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.HASH_CODE) {
      if (call.getOperands().size() != 1) return reject("HASH_CODE requires one operand");
      switch (call.getOperands().get(0).getType().getSqlTypeName()) {
        case BOOLEAN:
        case TINYINT:
        case SMALLINT:
        case INTEGER:
        case BIGINT:
        case FLOAT:
        case REAL:
        case DOUBLE:
        case DECIMAL:
        case CHAR:
        case VARCHAR:
        case DATE:
        case TIME:
        case TIMESTAMP:
          return emitBuiltinCall(call, ScalarOp.HASH_CODE);
        default:
          return reject("HASH_CODE requires a verified scalar type");
      }
    }
    if ("ENCODE".equals(functionName)) {
      return emitCharsetFunction(call, ScalarOp.ENCODE, SqlTypeFamily.CHARACTER);
    }
    if ("DECODE".equals(functionName)) {
      return emitCharsetFunction(call, ScalarOp.DECODE, SqlTypeFamily.BINARY);
    }
    if ("TO_DATE".equals(functionName)) {
      return emitCharacterFunction(call, ScalarOp.TO_DATE, 1, 1);
    }
    if ("JSON_QUOTE".equals(functionName)) {
      return emitCharacterFunction(call, ScalarOp.JSON_QUOTE, 1, 1);
    }
    if ("JSON_UNQUOTE".equals(functionName)) {
      return emitCharacterFunction(call, ScalarOp.JSON_UNQUOTE, 1, 1);
    }
    if ("JSON_STRING".equals(functionName)) {
      int op = tech.streamfusion.compat.JsonRuntimeCompat.PRESERVES_DECIMAL_SCALE
          ? ScalarOp.JSON_SERIALIZE : ScalarOp.JSON_SERIALIZE_LEGACY;
      if (nativeJsonStringContainer(call)) {
        if (call != projectionRoot || !calcProjection)
          return reject("container JSON_STRING requires a final Calc projection");
        preserveCollections = true;
        return emitBuiltinCall(call, op);
      }
      if (call.getOperands().size() != 1 || !isJsonScalarValue(call.getOperands().get(0))) {
        return reject("JSON_STRING requires a character, boolean, integer, or decimal scalar");
      }
      return emitBuiltinCall(call, op);
    }
    if ("JSON_OBJECT".equals(functionName)) {
      return emitJsonObject(call);
    }
    if ("JSON_ARRAY".equals(functionName)) {
      return emitJsonArray(call);
    }
    if ("JSON_QUERY".equals(functionName)) {
      return emitJsonQuery(call);
    }
    if ("JSON_VALUE".equals(functionName)) {
      return emitJsonValue(call);
    }
    if ("JSON_EXISTS".equals(functionName)) {
      return emitJsonExists(call);
    }
    int jsonPredicate;
    switch (functionName) {
      case "IS JSON VALUE":
      case "IS NOT JSON VALUE":
        jsonPredicate = ScalarOp.IS_JSON_VALUE;
        break;
      case "IS JSON OBJECT":
      case "IS NOT JSON OBJECT":
        jsonPredicate = ScalarOp.IS_JSON_OBJECT;
        break;
      case "IS JSON ARRAY":
      case "IS NOT JSON ARRAY":
        jsonPredicate = ScalarOp.IS_JSON_ARRAY;
        break;
      case "IS JSON SCALAR":
      case "IS NOT JSON SCALAR":
        jsonPredicate = ScalarOp.IS_JSON_SCALAR;
        break;
      default:
        jsonPredicate = -1;
        break;
    }
    if (jsonPredicate >= 0) {
      return emitIsJson(call, jsonPredicate, functionName.startsWith("IS NOT"));
    }
    if (NativeConfig.collectionExpressionsEnabled() && nativeStringCollectionOperation(call)) {
      var args = call.getOperands();
      if (args.stream().anyMatch(this::requiresRowShortCircuit))
        return reject(functionName + " retains Flink evaluation for fallible operands");
      int opcode;
      switch (functionName) {
        case "ARRAY_APPEND":
          opcode = ScalarOp.ARRAY_APPEND;
          break;
        case "ARRAY_PREPEND":
          opcode = ScalarOp.ARRAY_PREPEND;
          break;
        case "ARRAY_REMOVE":
          opcode = ScalarOp.ARRAY_REMOVE;
          break;
        case "ARRAY_CONTAINS":
          if (unsafeArrayContains(call))
            return reject("ARRAY_CONTAINS retains unchecked non-null needle getters");
          opcode = ScalarOp.ARRAY_CONTAINS;
          break;
        case "ARRAY_POSITION":
          opcode = ScalarOp.ARRAY_POSITION;
          break;
        case "ARRAY_DISTINCT":
          opcode = ScalarOp.ARRAY_DISTINCT;
          break;
        case "ARRAY_CONCAT":
          opcode = ScalarOp.ARRAY_CONCAT;
          break;
        case "ARRAY_UNION":
          opcode = ScalarOp.ARRAY_UNION_STRUCTURAL;
          break;
        case "ARRAY_EXCEPT":
          opcode = ScalarOp.ARRAY_EXCEPT;
          break;
        case "ARRAY_INTERSECT":
          opcode = ScalarOp.ARRAY_INTERSECT;
          break;
        case "ARRAY_MIN":
          opcode = ScalarOp.STRING_ARRAY_MIN;
          break;
        case "ARRAY_MAX":
          opcode = ScalarOp.STRING_ARRAY_MAX;
          break;
        case "ARRAY_SORT":
          opcode = ScalarOp.ARRAY_TIMSORT;
          break;
        case "ELEMENT":
          opcode =
              tech.streamfusion.compat.FlinkCompat.TABLE_RUNTIME_ELEMENT_EXCEPTION
                  ? ScalarOp.ELEMENT
                  : ScalarOp.ELEMENT_LEGACY_EXCEPTION;
          break;
        default: return reject("unsupported represented collection operation " + functionName);
      }
      return emitRepresentedCollectionCall(call, opcode);
    }
    if (NativeConfig.collectionExpressionsEnabled()
        && ("ARRAY_CONTAINS".equals(functionName) || "ARRAY_POSITION".equals(functionName))) {
      var args = call.getOperands();
      if (args.size() != 2 || args.get(0).getType().getSqlTypeName() != SqlTypeName.ARRAY) {
        return reject(functionName + " requires an ARRAY and a matching element");
      }
      var element = args.get(0).getType().getComponentType();
      if (!java.util.Set.of(SqlTypeName.BOOLEAN, SqlTypeName.TINYINT, SqlTypeName.SMALLINT,
                  SqlTypeName.INTEGER, SqlTypeName.BIGINT, SqlTypeName.DECIMAL)
              .contains(element.getSqlTypeName())
          || !org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(
              element, args.get(1).getType())) {
        return reject(functionName + " uses Flink evaluation outside matching basic element types");
      }
      if (args.stream().anyMatch(this::requiresRowShortCircuit)) {
        return reject(functionName + " uses Flink evaluation for fallible arguments");
      }
      // Flink derives CONTAINS' element getter from the needle, including its nullability.
      if (unsafeArrayContains(call)) {
        return reject(functionName + " uses Flink evaluation for non-null needles");
      }
      return emitBuiltinCall(call, "ARRAY_CONTAINS".equals(functionName) ? ScalarOp.ARRAY_CONTAINS : ScalarOp.ARRAY_POSITION);
    }
    if (NativeConfig.collectionExpressionsEnabled()
        && ("ARRAY_APPEND".equals(functionName) || "ARRAY_PREPEND".equals(functionName)
            || "ARRAY_REMOVE".equals(functionName))) {
      var args = call.getOperands();
      if (args.size() != 2 || !nativeBasicArray(args.get(0).getType())
          || !org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(
              args.get(0).getType().getComponentType(), args.get(1).getType())
          || args.stream().anyMatch(this::requiresRowShortCircuit)) {
        return reject(functionName + " uses Flink evaluation outside total matching basic arrays");
      }
      return emitBuiltinCall(
          call,
          "ARRAY_APPEND".equals(functionName)
              ? ScalarOp.ARRAY_APPEND
              : "ARRAY_PREPEND".equals(functionName)
                  ? ScalarOp.ARRAY_PREPEND
                  : ScalarOp.ARRAY_REMOVE);
    }
    if (NativeConfig.collectionExpressionsEnabled()
        && ("ARRAY_CONCAT".equals(functionName) || "ARRAY_UNION".equals(functionName)
            || "ARRAY_EXCEPT".equals(functionName) || "ARRAY_INTERSECT".equals(functionName))) {
      var args = call.getOperands();
      if (args.size() < 2 || !"ARRAY_CONCAT".equals(functionName) && args.size() != 2
          || args.stream().anyMatch(arg -> !nativeBasicArray(arg.getType())
              || !org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(
                  args.get(0).getType(),arg.getType()) || requiresRowShortCircuit(arg))) {
        return reject(functionName + " uses Flink evaluation outside total matching basic arrays");
      }
      return emitBuiltinCall(
          call,
          "ARRAY_CONCAT".equals(functionName)
              ? ScalarOp.ARRAY_CONCAT
              : "ARRAY_UNION".equals(functionName)
                  ? ScalarOp.ARRAY_UNION
                  : "ARRAY_EXCEPT".equals(functionName)
                      ? ScalarOp.ARRAY_EXCEPT
                      : ScalarOp.ARRAY_INTERSECT);
    }
    if (NativeConfig.collectionExpressionsEnabled() && ("MAP_KEYS".equals(functionName) || "MAP_VALUES".equals(functionName) || "MAP_ENTRIES".equals(functionName))) {
      var args=call.getOperands();
      boolean represented = call == projectionRoot && nativeInputMapProjection(call);
      if (args.size()!=1 || (!nativeBasicMap(args.get(0).getType()) && !represented)
          || requiresRowShortCircuit(args.get(0)))
        return reject(functionName + " uses Flink evaluation outside total nullable basic maps");
      // Value-only projections cannot observe the keys' original Java string caches.
      if (represented && !skipMapKeyCaches) preserveCollections = true;
      int projection =
          "MAP_KEYS".equals(functionName)
              ? ScalarOp.MAP_KEYS
              : "MAP_VALUES".equals(functionName) ? ScalarOp.MAP_VALUES : ScalarOp.MAP_ENTRIES;
      return represented && !skipMapKeyCaches ? emitRepresentedCollectionCall(call,projection) : emitBuiltinCall(call, projection);
    }
    if (NativeConfig.collectionExpressionsEnabled() && "MAP_UNION".equals(functionName)) {
      var args=call.getOperands();
      if (nativeRepresentedMapUnion(call) && args.stream().noneMatch(this::requiresRowShortCircuit))
        return emitRepresentedCollectionCall(call,195);
      if (args.isEmpty() || args.stream().anyMatch(arg -> !nativeBasicMap(arg.getType())
          || !org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(args.get(0).getType(),arg.getType())
          || requiresRowShortCircuit(arg)))
        return reject("MAP_UNION uses Flink evaluation outside matching total nullable basic maps");
      return emitBuiltinCall(call, ScalarOp.MAP_UNION);
    }
    if (NativeConfig.collectionExpressionsEnabled() && "ARRAY_JOIN".equals(functionName)) {
      if (!nativeArrayJoin(call) || call.getOperands().stream().anyMatch(this::requiresRowShortCircuit))
        return reject("ARRAY_JOIN uses Flink evaluation outside total nullable string arrays");
      return emitBuiltinCall(call, ScalarOp.ARRAY_JOIN);
    }
    if (NativeConfig.collectionExpressionsEnabled() && "MAP_FROM_ARRAYS".equals(functionName)) {
      var args=call.getOperands();
      if (nativeRepresentedMapArrays(call) && args.stream().noneMatch(this::requiresRowShortCircuit))
        return emitRepresentedCollectionCall(call,191);
      if (args.size()!=2 || args.stream().anyMatch(arg->!nativeBasicArray(arg.getType())
          || requiresRowShortCircuit(arg)))
        return reject("MAP_FROM_ARRAYS uses Flink evaluation outside total basic nullable arrays");
      return emitBuiltinCall(call, ScalarOp.MAP_FROM_ARRAYS);
    }
    if (NativeConfig.collectionExpressionsEnabled() && "ELEMENT".equals(functionName)) {
      var args=call.getOperands();
      if (args.size()!=1 || !nativeBasicArray(args.get(0).getType())
          || requiresRowShortCircuit(args.get(0)))
        return reject("ELEMENT uses Flink evaluation outside total basic nullable arrays");
      if (!tech.streamfusion.compat.FlinkCompat.TABLE_RUNTIME_ELEMENT_EXCEPTION
          && java.util.Set.of(SqlTypeName.TINYINT,SqlTypeName.SMALLINT)
              .contains(args.get(0).getType().getComponentType().getSqlTypeName()))
        return reject("ELEMENT retains Flink 1.18's narrow-element code-generation failure");
      return emitBuiltinCall(call, tech.streamfusion.compat.FlinkCompat.TABLE_RUNTIME_ELEMENT_EXCEPTION ? ScalarOp.ELEMENT : ScalarOp.ELEMENT_LEGACY_EXCEPTION);
    }
    if (NativeConfig.collectionExpressionsEnabled() && "ARRAY_SORT".equals(functionName)) {
      var args = call.getOperands();
      if (args.isEmpty()
          || args.size() > 3
          || !nativeBasicArray(args.get(0).getType())
          || args.get(0).getType().getComponentType().getSqlTypeName() == SqlTypeName.BOOLEAN
          || args.stream().anyMatch(this::requiresRowShortCircuit)
          || args.stream().skip(1).anyMatch(arg -> arg.getType().getSqlTypeName() != SqlTypeName.BOOLEAN)) {
        return reject(
            "ARRAY_SORT requires nullable integer/DECIMAL elements and total Boolean options");
      }
      if (verifiedSortInput(args.get(0))) {
        if (args.stream()
            .skip(1)
            .anyMatch(arg -> !(arg instanceof RexLiteral) || ((RexLiteral) arg).isNull()))
          return emitBuiltinCall(call, ScalarOp.ARRAY_SORT);
        boolean ascending =
            args.size() < 2
                || Boolean.TRUE.equals(((RexLiteral) args.get(1)).getValueAs(Boolean.class));
        boolean nullFirst =
            args.size() < 3
                ? ascending
                : Boolean.TRUE.equals(((RexLiteral) args.get(2)).getValueAs(Boolean.class));
        add(KIND_CALL, ScalarOp.ARRAY_SORT_DEFAULT, 3);
        if (!emit(args.get(0))) return false;
        emitStringLiteral(ascending ? "ASC" : "DESC");
        return emitStringLiteral(nullFirst ? "NULLS FIRST" : "NULLS LAST");
      }
      return emitBuiltinCall(call, ScalarOp.ARRAY_TIMSORT);
    }
    if (NativeConfig.collectionExpressionsEnabled()
        && ("ARRAY_MIN".equals(functionName) || "ARRAY_MAX".equals(functionName))) {
      var args = call.getOperands();
      if (args.size() != 1 || args.get(0).getType().getSqlTypeName() != SqlTypeName.ARRAY
          || !java.util.Set.of(SqlTypeName.TINYINT, SqlTypeName.SMALLINT,
                  SqlTypeName.INTEGER, SqlTypeName.BIGINT, SqlTypeName.DECIMAL)
              .contains(args.get(0).getType().getComponentType().getSqlTypeName())) {
        return reject(functionName + " uses Flink evaluation outside integer and DECIMAL arrays");
      }
      if (!args.get(0).getType().getComponentType().isNullable()) {
        return reject(functionName + " uses Flink evaluation for NOT NULL array elements");
      }
      if (requiresRowShortCircuit(args.get(0))) {
        return reject(functionName + " uses Flink evaluation for fallible arguments");
      }
      return emitBuiltinCall(call, "ARRAY_MIN".equals(functionName) ? ScalarOp.ARRAY_MIN : ScalarOp.ARRAY_MAX);
    }
    if ("ARRAY_DISTINCT".equals(functionName)) {
      if (call.getOperands().size() != 1
          || call.getOperands().get(0).getType().getSqlTypeName() != SqlTypeName.ARRAY
          || !java.util.Set.of(
                  SqlTypeName.TINYINT,
                  SqlTypeName.SMALLINT,
                  SqlTypeName.INTEGER,
                  SqlTypeName.BIGINT,
                  SqlTypeName.BOOLEAN)
              .contains(call.getOperands().get(0).getType().getComponentType().getSqlTypeName())) {
        return reject("ARRAY_DISTINCT requires a BOOLEAN or integer ARRAY");
      }
      return emitBuiltinCall(call, ScalarOp.ARRAY_DISTINCT);
    }
    if (NativeConfig.collectionExpressionsEnabled()
        && ("ARRAY_REVERSE".equals(functionName) || "ARRAY_SLICE".equals(functionName))) {
      int maximum = "ARRAY_REVERSE".equals(functionName) ? 1 : 3;
      int minimum = "ARRAY_REVERSE".equals(functionName) ? 1 : 2;
      var args = call.getOperands();
      if (args.size() < minimum
          || args.size() > maximum
          || args.get(0).getType().getSqlTypeName() != SqlTypeName.ARRAY
          || args.stream()
              .skip(1)
              .anyMatch(arg -> arg.getType().getSqlTypeName() != SqlTypeName.INTEGER)) {
        return reject(functionName + " requires an ARRAY and resolved INT bounds");
      }
      if (!args.get(0).getType().getComponentType().isNullable())
        return reject(functionName + " uses Flink evaluation for NOT NULL array elements");
      if (CollectionExpressionSemantics.fixedBinary(args.get(0).getType()))
        return reject(functionName + " does not admit fixed BINARY array elements");
      if (nativeRepresentedArrayOperation(call)) preserveCollections = true;
      return emitBuiltinCall(call, maximum == 1 ? ScalarOp.ARRAY_REVERSE : ScalarOp.ARRAY_SLICE);
    }
    if ("SPLIT".equals(functionName)) {
      List<RexNode> args = call.getOperands();
      if (NativeConfig.collectionExpressionsEnabled() && nativeRepresentedSplit(call)
          && args.stream().noneMatch(this::requiresRowShortCircuit))
        return emitRepresentedCollectionCall(call, 223);
      if (args.size() != 2
          || !isCharacter(args.get(0))
          || !isCharacter(args.get(1))
          || !(args.get(1) instanceof RexLiteral)) {
        return reject("SPLIT requires a literal non-empty character separator");
      }
      String separator = ((RexLiteral) args.get(1)).getValueAs(String.class);
      if (separator == null || separator.isEmpty()) {
        return reject("SPLIT requires a literal non-empty character separator");
      }
      return emitBuiltinCall(call, ScalarOp.SPLIT);
    }
    if ("STARTSWITH".equals(functionName)) {
      if (call.getOperands().size() == 2
          && call.getOperands().stream().allMatch(arg -> SqlTypeFamily.BINARY.contains(arg.getType())))
        return emitBuiltinCall(call, ScalarOp.BINARY_STARTS_WITH);
      return emitCharacterFunction(call, ScalarOp.STARTS_WITH, 2, 2);
    }
    if ("ENDSWITH".equals(functionName)) {
      if (call.getOperands().size() == 2
          && call.getOperands().stream().allMatch(arg -> SqlTypeFamily.BINARY.contains(arg.getType())))
        return emitBuiltinCall(call, ScalarOp.BINARY_ENDS_WITH);
      return emitCharacterFunction(call, ScalarOp.ENDS_WITH, 2, 2);
    }
    if (call.getOperator()
        == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.INSTR) {
      return emitInstr(call);
    }
    if ("LOCATE".equals(functionName)) {
      return emitStringSearch(call, ScalarOp.STRPOS, true);
    }
    if ("BIN".equals(functionName)) {
      return emitEncoding(call, ScalarOp.BIN, true, false);
    }
    if ("IS_ALPHA".equals(functionName) && nativeStringClassification(call)) {
      return emitCharacterFunction(call, ScalarOp.STRING_IS_ALPHA, 1, 1);
    }
    if ("IS_ALPHA".equals(functionName) && nativeNumericClassification(call)) {
      return emitNumericClassification(call, ScalarOp.NUMERIC_IS_ALPHA, false);
    }
    if ("IS_DIGIT".equals(functionName) && nativeStringClassification(call)) {
      return emitCharacterFunction(call, ScalarOp.STRING_IS_DIGIT, 1, 1);
    }
    if ("IS_DIGIT".equals(functionName) && nativeNumericClassification(call)) {
      return emitNumericClassification(call, ScalarOp.NUMERIC_IS_DIGIT, true);
    }
    if ("IS_DECIMAL".equals(functionName) && nativeStringClassification(call)) {
      return emitCharacterFunction(call, ScalarOp.STRING_TO_DECIMAL, 1, 1);
    }
    if ("IS_DECIMAL".equals(functionName) && nativeNumericClassification(call)) {
      return emitNumericClassification(call, ScalarOp.NUMERIC_TO_DECIMAL, true);
    }
    if ("HEX".equals(functionName)) {
      return emitEncoding(call, ScalarOp.HEX_INTEGER, true, true);
    }
    if ("TO_BASE64".equals(functionName)) {
      if (call.getOperands().size() == 1
          && call.getOperands().get(0).getType().getSqlTypeName().getFamily()
              == SqlTypeFamily.BINARY) {
        return emitBuiltinCall(call, ScalarOp.TO_BASE64_BINARY);
      }
      if (call.getOperands().size() == 1
          && call.getOperands().get(0) instanceof RexCall
          && isCharacter(call.getOperands().get(0))) {
        var source = (RexCall) call.getOperands().get(0);
        if (FlinkCompat.scalarFunction(source.getOperator()) != null
            && JvmFunctionConversions.rawStringResult(source)) {
          add(KIND_CALL, ScalarOp.TO_BASE64_BINARY, 1);
          return emitUdf(source, true);
        }
      }
      return emitEncoding(call, ScalarOp.TO_BASE64, false, true);
    }
    if (nativeFromBase64(call)) {
      if (call != projectionRoot) return emitHostExpression(call, true);
      binaryStringProjections.add(projectionRoots.size() - 1);
      return emitBuiltinCall(call, ScalarOp.FROM_BASE64);
    }
    int variantJsonOperation = FlinkCompat.variantJsonOperation(call.getOperator());
    if (variantJsonOperation >= 0) {
      if (call != projectionRoot) return reject("VARIANT requires a final projection");
      return emitBuiltinCall(call, variantJsonOperation);
    }
    if ("UNHEX".equals(functionName)) {
      return emitEncoding(call, ScalarOp.UNHEX, false, true);
    }
    if ("GREATEST".equals(functionName)) {
      return emitExtremum(call, ScalarOp.GREATEST);
    }
    if ("LEAST".equals(functionName)) {
      return emitExtremum(call, ScalarOp.LEAST);
    }
    if ("INITCAP".equals(functionName)) {
      return emitCharacterFunction(call, ScalarOp.INITCAP, 1, 1);
    }
    if ("TRANSLATE".equals(functionName) || "TRANSLATE3".equals(functionName)) {
      return emitCharacterFunction(call, ScalarOp.TRANSLATE, 3, 3);
    }
    if ("BTRIM".equals(functionName)) {
      return emitTrimSet(call, ScalarOp.TRIM, 1);
    }
    if ("LTRIM".equals(functionName) && call.getOperands().size() == 2) {
      return emitTrimSet(call, ScalarOp.LTRIM, 2);
    }
    if ("RTRIM".equals(functionName) && call.getOperands().size() == 2) {
      return emitTrimSet(call, ScalarOp.RTRIM, 2);
    }
    if ("ELT".equals(functionName)) {
      return emitElt(call);
    }
    if ("URL_ENCODE".equals(functionName)) {
      return emitCharacterFunction(call, ScalarOp.URL_ENCODE, 1, 1);
    }
    if ("URL_DECODE".equals(functionName)) {
      return emitCharacterFunction(call, Runtime.version().feature() >= 25 ? ScalarOp.URL_DECODE_ASCII : ScalarOp.URL_DECODE, 1, 1);
    }
    if ("OVERLAY".equals(functionName)) {
      return emitOverlay(call);
    }
    if ("CONCAT".equals(functionName) || "||".equals(functionName)) {
      return emitStringCall(call, ScalarOp.CONCAT, 1, Integer.MAX_VALUE);
    }
    if ("CONCAT_WS".equals(functionName)) {
      return emitStringCall(call, ScalarOp.CONCAT_WS, 1, Integer.MAX_VALUE);
    }
    int hashOp = hashOpCode(functionName);
    if (hashOp >= 0) {
      return emitStringCall(call, hashOp, 1, 1);
    }
    if ("SHA2".equals(functionName)) {
      return emitSha2(call);
    }
    if ("TRIM".equals(functionName)) {
      return emitTrim(call);
    }
    if ("SUBSTRING".equals(functionName) || "SUBSTR".equals(functionName)) {
      return emitStringWithIntegers(call, ScalarOp.SUBSTRING, 2, 3);
    }
    if ("REPLACE".equals(functionName)) {
      List<RexNode> args = call.getOperands();
      if (args.size() != 3) {
        return reject("REPLACE requires 3 arguments");
      }
      add(KIND_CALL, ScalarOp.REPLACE, 3);
      for (RexNode arg : args) {
        if (!emit(arg)) {
          return false;
        }
      }
      return true;
    }
    if ("POSITION".equals(functionName)) {
      // POSITION(sub IN s) sends the needle before the string.
      List<RexNode> args = call.getOperands();
      if (args.size() != 2) {
        return reject("POSITION requires 2 arguments (no FROM start)");
      }
      add(KIND_CALL, ScalarOp.POSITION, 2);
      return emit(args.get(0)) && emit(args.get(1));
    }
    if ("SPLIT_INDEX".equals(functionName)) {
      return emitSplitIndex(call.getOperands());
    }
    if ("REGEXP_EXTRACT".equals(functionName)) {
      return emitRegexpExtract(call.getOperands());
    }
    if ("DATE_FORMAT".equals(functionName)) {
      return emitDateFormat(call.getOperands());
    }
    if ("ABS".equals(functionName)) {
      if (nativeDecimalAbs(call)) {
        RexNode operand = call.getOperands().get(0);
        // Verified DECIMAL negation is exact; ABS need not materialize its intermediate array.
        while (operand instanceof RexCall
            && nativeDecimalArithmeticUnary((RexCall) operand,
                org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.UNARY_MINUS)) {
          operand = ((RexCall) operand).getOperands().get(0);
        }
        add(KIND_CALL, ScalarOp.ABS_INTEGER, 1);
        return emit(operand);
      }
      if (nativeIntegralAbs(call)) return emitBuiltinCall(call, ScalarOp.ABS_INTEGER);
      return emitFloatUnary(call, ScalarOp.ABS_FLOAT);
    }
    if ("FLOOR".equals(functionName)) {
      if (nativeIntegralRounding(call)) return emit(call.getOperands().get(0));
      return emitFloatUnary(call, ScalarOp.FLOOR_FLOAT);
    }
    if ("CEIL".equals(functionName) || "CEILING".equals(functionName)) {
      if (nativeIntegralRounding(call)) return emit(call.getOperands().get(0));
      return emitFloatUnary(call, ScalarOp.CEIL_FLOAT);
    }
    if ("SIGN".equals(functionName)) {
      if (nativeIntegralSign(call) || nativeDecimalSign(call)) return emitBuiltinCall(call, ScalarOp.SIGN);
      return emitFloatUnary(call, ScalarOp.SIGN);
    }
    if ("REPEAT".equals(functionName)) {
      // REPEAT(s, n): repeat s n times — operands [s, n], same order as DataFusion repeat.
      List<RexNode> args = call.getOperands();
      if (args.size() != 2) {
        return reject("REPEAT requires 2 arguments");
      }
      add(KIND_CALL, ScalarOp.REPEAT, 2);
      return emit(args.get(0)) && emit(args.get(1));
    }
    if ("LEFT".equals(functionName)) {
      return emitStringWithIntegers(call, ScalarOp.LEFT, 2, 2);
    }
    if ("RIGHT".equals(functionName)) {
      return emitStringWithIntegers(call, ScalarOp.RIGHT, 2, 2);
    }
    if ("LPAD".equals(functionName)) {
      return emitPad(call, ScalarOp.LPAD);
    }
    if ("RPAD".equals(functionName)) {
      return emitPad(call, ScalarOp.RPAD);
    }
    // Functions whose native result can differ from the host — locale case folding (UPPER/LOWER)
    // and
    // last-ULP transcendental math. They fall back unless the allowIncompatible flag opts them in.
    Integer incompatUnaryOp = INCOMPATIBLE_UNARY.get(functionName);
    if (incompatUnaryOp != null) {
      return emitIncompatibleUnary(call, incompatUnaryOp);
    }
    if ("POWER".equals(functionName) || "POW".equals(functionName)) {
      return emitIncompatiblePower(call);
    }
    if (call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.ROUND
        || call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRUNCATE) {
      if (nativeIntegralRounding(call)) return emit(call.getOperands().get(0));
      if (nativeIntegralRoundPosition(call) || nativeIntegralTruncatePosition(call)) {
        // The operand proof excludes failures, so a NULL position needs no intermediate arrays.
        if (call.getOperands().get(1) instanceof RexLiteral
            && ((RexLiteral) call.getOperands().get(1)).isNull()) return emitTypedNull(call.getType());
        add(KIND_CALL, "ROUND".equals(functionName) ? ScalarOp.ROUND_INTEGER : ScalarOp.TRUNCATE_INTEGER, 2);
        return emit(call.getOperands().get(0))
            && emitBoundedIntegralPosition(call.getOperands().get(1));
      }
      if (!call.getOperands().isEmpty()
          && call.getOperands().get(0).getType().getSqlTypeName() == SqlTypeName.DECIMAL) {
        return emitDecimalRound(call);
      }
      return call.getOperator()
              == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.ROUND
          ? emitIncompatibleRound(call)
          : reject("TRUNCATE requires a DECIMAL operand");
    }
    int fnOp = functionOpCode(call.getOperator().getName());
    if (fnOp >= 0) {
      // The admitted scalar functions are all unary over a single string argument.
      if (call.getOperands().size() != 1) {
        return reject("unsupported arity for " + call.getOperator().getName());
      }
      add(KIND_CALL, fnOp, 1);
      return emit(call.getOperands().get(0));
    }
    if (call.getOperator()
        instanceof org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction) {
      return emitUdf(call);
    }
    int op = opCode(call.getKind());
    if (op < 0) {
      return reject("unsupported function/operator: " + call.getOperator().getName());
    }
    List<RexNode> operands = call.getOperands();
    switch (call.getKind()) {
      case NOT:
      case IS_NULL:
      case IS_NOT_NULL:
      case IS_TRUE:
      case IS_NOT_TRUE:
      case IS_FALSE:
      case IS_NOT_FALSE:
        if (operands.size() != 1) {
          return false;
        }
        add(KIND_CALL, op, 1);
        return emit(operands.get(0));
      case AND:
      case OR:
        if (operands.stream().anyMatch(this::requiresRowShortCircuit)) {
          if ((call == projectionRoot || projectionRoot == null && writer.nodeCount() == conditionRoot)
              && containsFloatingDecimalCast(call)) {
            // Keep Flink's short-circuiting around casts that can throw on NaN and infinity.
            return emitHostExpression(call, true);
          }
          return reject("Fallible expressions under AND/OR require Flink's row short-circuiting");
        }
        if (operands.size() >= 16 && operands.stream().allMatch(RexExpression::pureBooleanOperand))
          return emitBalancedBoolean(operands, 0, operands.size(), op);
        // Calcite leaves AND/OR n-ary; the native binary op needs a left-deep nesting, which a
        // pre-order stream encodes as (n-1) call headers followed by the operands in order.
        if (operands.size() < 2) {
          return false;
        }
        for (int i = 0; i < operands.size() - 1; i++) {
          add(KIND_CALL, op, 2);
        }
        for (RexNode operand : operands) {
          if (!emit(operand)) {
            return false;
          }
        }
        return true;
      case CASE:
        if (directBinaryMultisetCase(call))
          return reject("fixed BINARY MULTISET CASE requires generated Flink branch casts");
        // Searched CASE: operands are [when1, then1, …, else] — kept n-ary, the native side pairs
        // them back into when/then branches with a trailing else.
        if (operands.isEmpty()) {
          return false;
        }
        add(KIND_CALL, op, operands.size());
        for (RexNode operand : operands) {
          if (!emit(operand)) {
            return false;
          }
        }
        return true;
      default:
        // The remaining admitted ops (arithmetic and comparisons) are strictly binary.
        if (operands.size() != 2) {
          return false;
        }
        int narrowResult = arithmeticNarrowResult(call);
        if (narrowResult >= 0) {
          add(KIND_CAST_NARROW, narrowResult, 1);
        }
        add(KIND_CALL, op, 2);
        return emit(operands.get(0)) && emit(operands.get(1));
    }
  }

  private static boolean hasImplicitStringNumericCast(RexCall comparison) {
    boolean character = false;
    boolean numeric = false;
    for (RexNode operand : comparison.getOperands()) {
      character |= operand.getType().getSqlTypeName().getFamily() == SqlTypeFamily.CHARACTER;
      numeric |= operand.getType().getSqlTypeName().getFamily() == SqlTypeFamily.NUMERIC;
      if (operand instanceof RexCall && operand.getKind() == SqlKind.CAST) {
        RexNode source = ((RexCall) operand).getOperands().get(0);
        boolean sourceString =
            source.getType().getSqlTypeName().getFamily() == SqlTypeFamily.CHARACTER;
        boolean targetNumeric =
            operand.getType().getSqlTypeName().getFamily() == SqlTypeFamily.NUMERIC;
        if (sourceString && targetNumeric) {
          return true;
        }
      }
    }
    return character && numeric;
  }

  private boolean emitInstr(RexCall call) {
    List<RexNode> args = call.getOperands();
    if (args.size() == 2) {
      return emitStringSearch(call, ScalarOp.STRPOS, false);
    }
    if (args.size() < 3
        || args.size() > 4
        || !isCharacter(args.get(0))
        || !isCharacter(args.get(1))
        || args.subList(2, args.size()).stream().anyMatch(arg -> !isInt32(arg))) {
      return reject("INSTR requires two character strings and optional INT start/occurrence");
    }
    return emitBuiltinCall(call, ScalarOp.INSTR);
  }

  private boolean emitStringSearch(RexCall call, int op, boolean locate) {
    List<RexNode> args = call.getOperands();
    String name = call.getOperator().getName();
    if (args.size() != 2 && !(locate && args.size() == 3)) {
      return reject(name + (locate ? " requires 2 or 3 arguments" : " requires 2 arguments"));
    }
    for (int i = 0; i < 2; i++) {
      SqlTypeName type = args.get(i).getType().getSqlTypeName();
      if (type.getFamily() != SqlTypeFamily.CHARACTER && type != SqlTypeName.NULL) {
        return reject(name + ": only character strings admitted");
      }
    }
    if (args.size() == 3) {
      SqlTypeName startType = args.get(2).getType().getSqlTypeName();
      if (startType != SqlTypeName.TINYINT
          && startType != SqlTypeName.SMALLINT
          && startType != SqlTypeName.INTEGER
          && startType != SqlTypeName.NULL) {
        return reject("LOCATE start must be TINYINT, SMALLINT, or INTEGER");
      }
      op = ScalarOp.LOCATE;
    }
    add(KIND_CALL, op, args.size());
    // LOCATE takes (needle, string[, start]); the native functions take the string first.
    return emit(args.get(locate ? 1 : 0))
        && emit(args.get(locate ? 0 : 1))
        && (args.size() == 2 || emit(args.get(2)));
  }

  private boolean emitJsonArray(RexCall call) {
    List<RexNode> args = call.getOperands();
    if (args.isEmpty() || !(args.get(0) instanceof RexLiteral)) {
      return reject("JSON_ARRAY requires a literal NULL policy");
    }
    Object nullClause = ((RexLiteral) args.get(0)).getValue();
    String policy;
    if (nullClause == SqlJsonConstructorNullClause.NULL_ON_NULL) {
      policy = "NULL";
    } else if (nullClause == SqlJsonConstructorNullClause.ABSENT_ON_NULL) {
      policy = "ABSENT";
    } else {
      return reject("JSON_ARRAY: unsupported NULL policy");
    }
    List<RexNode> values = args.subList(1, args.size());
    if (tech.streamfusion.compat.JsonRuntimeCompat.PRESERVES_DECIMAL_SCALE
        && call == projectionRoot && calcProjection
        && !values.isEmpty()
        && values.stream().allMatch(value -> directRawJsonInput(value) != null)) {
      return emitHostExpression(call, true);
    }
    String format = jsonConstructorPolicy(policy, values);
    if (format == null) return reject("JSON_ARRAY requires verified JSON values");
    add(KIND_CALL, ScalarOp.JSON_ARRAY, args.size());
    emitString(format);
    for (RexNode arg : args.subList(1, args.size())) {
      if (!emit(arg)) return false;
    }
    return true;
  }

  private boolean emitJsonObject(RexCall call) {
    List<RexNode> args = call.getOperands();
    if (args.isEmpty() || args.size() % 2 != 1 || !(args.get(0) instanceof RexLiteral)) {
      return reject("JSON_OBJECT requires a NULL policy and key/value pairs");
    }
    Object policyValue = ((RexLiteral) args.get(0)).getValue();
    if (!(policyValue instanceof SqlJsonConstructorNullClause)) {
      return reject("JSON_OBJECT: unsupported NULL policy");
    }
    SqlJsonConstructorNullClause nullClause = ((SqlJsonConstructorNullClause) policyValue);

    String policy;
    switch (nullClause) {
      case NULL_ON_NULL:
        policy = "NULL";
        break;
      case ABSENT_ON_NULL:
        policy = "ABSENT";
        break;
      default:
        throw new IncompatibleClassChangeError();
    }
    for (int index = 1; index < args.size(); index += 2) {
      Object keyCandidate;
      if (!((keyCandidate = args.get(index)) instanceof RexLiteral)
          || !isCharacter(((RexLiteral) keyCandidate))
          || ((RexLiteral) keyCandidate).isNull()) {
        return reject("JSON_OBJECT requires non-null literal character keys");
      }
      RexLiteral key = ((RexLiteral) keyCandidate);

      String name = key.getValueAs(String.class);
      if (name == null || name.codePoints().anyMatch(c -> c >= 0xd800 && c <= 0xdfff)) {
        return reject("JSON_OBJECT requires keys with well-formed Unicode");
      }
    }
    List<RexNode> values = new java.util.ArrayList<>(args.size() / 2);
    for (int index = 2; index < args.size(); index += 2) values.add(args.get(index));
    if (directRawJsonObjectInput(call) != null) return emitHostExpression(call, true);
    String format = jsonConstructorPolicy(policy, values);
    if (format == null) return reject("JSON_OBJECT requires verified JSON values");
    add(KIND_CALL, ScalarOp.JSON_OBJECT, args.size());
    emitString(format);
    for (RexNode arg : args.subList(1, args.size())) {
      if (!emit(arg)) {
        return false;
      }
    }
    return true;
  }

  private static String jsonConstructorPolicy(String policy, List<RexNode> values) {
    StringBuilder raw = new StringBuilder(values.size());
    boolean hasRaw = false;
    for (RexNode value : values) {
      boolean constructor = value instanceof RexCall && directJsonConstructor((RexCall) value);
      if (!constructor && !isJsonScalarValue(value)) return null;
      raw.append(constructor ? '1' : '0');
      hasRaw |= constructor;
    }
    String format = tech.streamfusion.compat.JsonRuntimeCompat.PRESERVES_DECIMAL_SCALE
        ? policy : "LEGACY_" + policy;
    return hasRaw ? format + ":" + raw : format;
  }

  private static boolean directJsonConstructor(RexCall value) {
    var operator = value.getOperator();
    return operator == FlinkSqlOperatorTable.JSON_OBJECT || operator == FlinkSqlOperatorTable.JSON_ARRAY
        || operator == SqlStdOperatorTable.JSON_OBJECT || operator == SqlStdOperatorTable.JSON_ARRAY;
  }

  private static RexInputRef directRawJsonInput(RexNode value) {
    if (!(value instanceof RexCall)) return null;
    RexCall raw = (RexCall) value;
    if (!"JSON".equals(raw.getOperator().getName()) || raw.getOperands().size() != 1) return null;
    RexNode input = raw.getOperands().get(0);
    return input instanceof RexInputRef && isCharacter(input) ? (RexInputRef) input : null;
  }

  private RexInputRef directRawJsonObjectInput(RexCall call) {
    var args = call.getOperands();
    if (!tech.streamfusion.compat.JsonRuntimeCompat.PRESERVES_DECIMAL_SCALE
        || call != projectionRoot || !calcProjection
        || !"JSON_OBJECT".equals(call.getOperator().getName())
        || args.size() != 3 || !(args.get(1) instanceof RexLiteral)
        || !JsonStringIdentity.isNonNullCharacterLiteral(args.get(1))) return null;
    String key = ((RexLiteral) args.get(1)).getValueAs(String.class);
    if (key == null || key.codePoints().anyMatch(c -> c >= 0xd800 && c <= 0xdfff)) return null;
    return directRawJsonInput(args.get(2));
  }

  private int certifiedRawJsonConstructor(RexCall call, List<RexNode> arguments) {
    if (!tech.streamfusion.compat.JsonRuntimeCompat.PRESERVES_DECIMAL_SCALE
        || call != projectionRoot || !calcProjection) return 0;
    var operands = call.getOperands();
    RexInputRef objectDocument = directRawJsonObjectInput(call);
    boolean object = objectDocument != null && arguments.equals(List.of(operands.get(1), objectDocument));
    boolean array = "JSON_ARRAY".equals(call.getOperator().getName())
        && operands.size() > 1
        && arguments.equals(operands.subList(1, operands.size()).stream()
            .map(RexExpression::directRawJsonInput)
            .collect(tech.streamfusion.compat.ListCollectors.toList()));
    if ((!object && !array) || !tech.streamfusion.operator.NativeJsonRuntime.available()) return 0;
    String policy = jsonSymbol(operands.get(0));
    if ("ABSENT_ON_NULL".equals(policy))
      return object ? CertifiedOp.JSON_RAW_OBJECT_ABSENT : CertifiedOp.JSON_RAW_ARRAY_ABSENT;
    if ("NULL_ON_NULL".equals(policy))
      return object ? CertifiedOp.JSON_RAW_OBJECT_NULL : CertifiedOp.JSON_RAW_ARRAY_NULL;
    return 0;
  }

  private static boolean isJsonScalarValue(RexNode value) {
    // Flink treats direct JSON constructors as raw JSON, despite their character return type.
    if (value instanceof RexCall
        && List.of("JSON_OBJECT", "JSON_ARRAY", "JSON")
            .contains(((RexCall) value).getOperator().getName().toUpperCase(Locale.ROOT))) {
      return false;
    }
    switch (value.getType().getSqlTypeName()) {
      case CHAR:
      case VARCHAR:
      case BOOLEAN:
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      case BIGINT:
      case DECIMAL:
        return true;
      default:
        return false;
    }
  }

  private boolean emitCharsetFunction(RexCall call, int op, SqlTypeFamily inputFamily) {
    List<RexNode> args = call.getOperands();
    if (args.size() != 2
        || args.get(0).getType().getSqlTypeName().getFamily() != inputFamily
        || !(args.get(1) instanceof RexLiteral)) {
      return reject(call.getOperator().getName() + " requires a literal charset");
    }
    String name = ((RexLiteral) args.get(1)).getValueAs(String.class);
    if (name == null) {
      return reject(call.getOperator().getName() + ": NULL charset");
    }
    String charset;
    try {
      charset = java.nio.charset.Charset.forName(name).name();
    } catch (IllegalArgumentException e) {
      return reject(call.getOperator().getName() + ": unknown charset");
    }
    if (!List.of("UTF-8", "US-ASCII", "ISO-8859-1", "UTF-16", "UTF-16BE", "UTF-16LE")
        .contains(charset)) {
      return reject(call.getOperator().getName() + ": unverified charset " + charset);
    }
    add(KIND_CALL, op, op == ScalarOp.DECODE ? 3 : 2);
    if (!emit(args.get(0))) {
      return false;
    }
    add(KIND_LIT_STRING, writer.stringCount(), 0);
    writer.appendString(charset);
    if (op == ScalarOp.DECODE) {
      add(KIND_LIT_BOOL, writer.longCount(), 0);
      writer.appendLong(REPLACE_REVERSED_UTF16_BOM ? 1L : 0L);
    }
    return true;
  }

  private boolean emitExtremum(RexCall call, int op) {
    List<RexNode> args = call.getOperands();
    if (args.size() < 2) {
      return reject(call.getOperator().getName() + " requires at least two arguments");
    }
    RelDataType result = call.getType();
    if (nativeMixedExactExtremum(call)) {
      add(KIND_CALL, op, args.size());
      for (RexNode arg : args) {
        if (!emitDecimalCoercion(arg, result)) return false;
      }
      return true;
    }
    SqlTypeName type = result.getSqlTypeName();
    boolean integer = SqlTypeFamily.INTEGER.getTypeNames().contains(type);
    boolean character = type.getFamily() == SqlTypeFamily.CHARACTER;
    if (character && args.stream().anyMatch(arg -> !isAsciiLiteralResult(arg))) {
      return reject(call.getOperator().getName() + " requires ASCII-provable string operands");
    }
    if (!integer && !character && type != SqlTypeName.BOOLEAN && type != SqlTypeName.DECIMAL) {
      return reject(
          call.getOperator().getName()
              + " supports integers, strings, boolean, and matching decimals");
    }
    for (RexNode arg : args) {
      RelDataType input = arg.getType();
      SqlTypeName inputType = input.getSqlTypeName();
      boolean admitted =
          integer
              ? SqlTypeFamily.INTEGER.getTypeNames().contains(inputType)
              : character
                  ? inputType.getFamily() == SqlTypeFamily.CHARACTER
                  : inputType == type
                      && (type != SqlTypeName.DECIMAL
                          || (input.getPrecision() == result.getPrecision()
                              && input.getScale() == result.getScale()));
      if (!admitted) {
        return reject(call.getOperator().getName() + " operand types require unverified coercion");
      }
    }
    return emitBuiltinCall(call, op);
  }

  private boolean emitTrimSet(RexCall call, int op, int min) {
    var args = call.getOperands();
    if (!args.isEmpty() && isCharacter(args.get(0))
        && (args.size() == 1
            || args.size() == 2 && args.get(1) instanceof RexLiteral
                && " ".equals(((RexLiteral) args.get(1)).getValueAs(String.class)))) {
      return emitSpaceTrim(args.get(0), op);
    }
    if (call.getOperands().size() == 2 && !(call.getOperands().get(1) instanceof RexLiteral)) {
      return reject(call.getOperator().getName() + " requires a literal trim set");
    }
    return emitCharacterFunction(call, op, min, 2);
  }

  private boolean emitCharacterFunction(RexCall call, int op, int min, int max) {
    if (call.getOperands().size() < min
        || call.getOperands().size() > max
        || call.getOperands().stream().anyMatch(arg -> !isCharacter(arg))) {
      return reject(
          call.getOperator().getName() + " requires " + min + ".." + max + " character arguments");
    }
    return emitBuiltinCall(call, op);
  }

  private boolean emitRandom(RexCall call) {
    boolean integer =
        call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.RAND_INTEGER;
    List<RexNode> args = call.getOperands();
    int required = integer ? 1 : 0;
    if (args.size() < required
        || args.size() > required + 1
        || args.stream().anyMatch(arg -> arg.getType().getSqlTypeName() != SqlTypeName.INTEGER)) {
      return reject("RAND/RAND_INTEGER require Flink's INT seed and bound overloads");
    }
    boolean seeded = args.size() > required;
    int flags =
        (integer ? 1 : 0)
            | (seeded ? 2 : 0)
            | (seeded && args.get(0) instanceof RexLiteral ? 4 : 0);
    add(KIND_RANDOM, flags, args.size());
    for (RexNode arg : args) {
      if (!emit(arg)) {
        return false;
      }
    }
    return true;
  }

  private static boolean nativeNullSafeReferences(RexCall call) {
    if (call.getOperands().size() != 2
        || call.getOperands().stream().anyMatch(node -> !(node instanceof RexInputRef)))
      return false;
    var left = call.getOperands().get(0).getType();
    var right = call.getOperands().get(1).getType();
    if (left.getSqlTypeName() == SqlTypeName.VARCHAR
        && right.getSqlTypeName() == SqlTypeName.VARCHAR) return true;
    if (!org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(left, right)) return false;
    return java.util.Set.of(
            SqlTypeName.BOOLEAN,
            SqlTypeName.TINYINT,
            SqlTypeName.SMALLINT,
            SqlTypeName.INTEGER,
            SqlTypeName.BIGINT,
            SqlTypeName.DECIMAL,
            SqlTypeName.DATE,
            SqlTypeName.VARCHAR)
        .contains(left.getSqlTypeName());
  }

  private boolean emitNullSafeReferences(RexCall call) {
    var left = call.getOperands().get(0);
    var right = call.getOperands().get(1);
    if (call.getKind() == SqlKind.IS_DISTINCT_FROM) add(KIND_CALL, ScalarOp.NOT, 1);
    // CASE(a IS NULL, b IS NULL, CASE(b IS NULL, false, a=b)); references have no effects.
    add(KIND_CALL, ScalarOp.CASE, 3);
    add(KIND_CALL, ScalarOp.IS_NULL, 1);
    if (!emit(left)) return false;
    add(KIND_CALL, ScalarOp.IS_NULL, 1);
    if (!emit(right)) return false;
    add(KIND_CALL, ScalarOp.CASE, 3);
    add(KIND_CALL, ScalarOp.IS_NULL, 1);
    if (!emit(right)) return false;
    add(KIND_LIT_BOOL, writer.longCount(), 0);
    writer.appendLong(0L);
    add(KIND_CALL, ScalarOp.EQUAL, 2);
    return emit(left) && emit(right);
  }

  private static boolean pureBooleanOperand(RexNode node) {
    if (node instanceof RexInputRef || node instanceof RexLiteral) return true;
    if (!(node instanceof RexCall)) return false;
    var call = (RexCall) node;
    return call.getOperator().isDeterministic()
        && !call.getOperator().isDynamicFunction()
        && tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator()) == null
        && call.getOperands().stream().allMatch(RexExpression::pureBooleanOperand);
  }

  private boolean emitBalancedBoolean(List<RexNode> operands, int start, int end, int operation) {
    if (end - start == 1) return emit(operands.get(start));
    add(KIND_CALL, operation, 2);
    int middle = start + (end - start + 1) / 2;
    return emitBalancedBoolean(operands, start, middle, operation)
        && emitBalancedBoolean(operands, middle, end, operation);
  }

  private boolean requiresRowShortCircuit(RexNode node) {
    if (!(node instanceof RexCall)) {
      return false;
    }
    RexCall call = ((RexCall) node);

    return isExactDoubleTruncate(call)
        || mayFailOnRow(call)
        || call.getOperands().stream().anyMatch(this::requiresRowShortCircuit);
  }

  private static boolean containsFloatingDecimalCast(RexNode node) {
    if (node instanceof RexFieldAccess) {
      return containsFloatingDecimalCast(((RexFieldAccess) node).getReferenceExpr());
    }
    if (!(node instanceof RexCall)) return false;
    var call = (RexCall) node;
    return (call.getKind() == SqlKind.CAST || call.getOperator() == FlinkSqlOperatorTable.TRY_CAST)
            && call.getType().getSqlTypeName() == SqlTypeName.DECIMAL
            && call.getOperands().size() == 1
            && ScalarCastRules.floating(call.getOperands().get(0).getType().getSqlTypeName())
        || call.getOperands().stream().anyMatch(RexExpression::containsFloatingDecimalCast);
  }

  private boolean mayFailOnRow(RexCall call) {
    if (ScalarCastRules.mayFailOnRow(call, legacyCastBehaviour)
        || nativeFloatingRoundPosition(call) != null
        || nativeFloatingRoundRuntimePosition(call)
        || certifiedFloatingRoundRuntimePosition(call)) return true;
    if (nativeFromBase64(call)) return true;
    int variant = FlinkCompat.variantJsonOperation(call.getOperator());
    if (variant == ScalarOp.PARSE_JSON
        || variant == ScalarOp.TRY_PARSE_JSON
            && call.getOperands().size() == 2
            && call.getOperands().get(1).getType().isNullable()) return true;
    if (call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.RAND_INTEGER
        && !isIntLiteralAtLeast(call.getOperands().get(call.getOperands().size() - 1), 1)) {
      return true;
    }
    if (call.getType().getSqlTypeName().getFamily() == SqlTypeFamily.NUMERIC
        && call.getType().getSqlTypeName() != SqlTypeName.FLOAT
        && call.getType().getSqlTypeName() != SqlTypeName.REAL
        && call.getType().getSqlTypeName() != SqlTypeName.DOUBLE
        && (call.getKind() == SqlKind.MOD || call.getKind() == SqlKind.DIVIDE)
        && !hasNonzeroIntegerDivisor(call)
        && !(isDecimalArithmetic(call) && hasTotalDecimalDivision(call))) {
      return true;
    }
    String name = call.getOperator().getName().toUpperCase(Locale.ROOT);
    List<RexNode> args = call.getOperands();
    if (name.equals("ELEMENT")) return true;
    if (name.equals("MAP_FROM_ARRAYS"))
      return args.size()!=2 || !args.get(0).equals(args.get(1));
    if (call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.INSTR
        && args.size() >= 3
        && (!isIntLiteralAtLeast(args.get(2), Integer.MIN_VALUE + 1)
            || args.size() == 4 && !isIntLiteralAtLeast(args.get(3), 1))) {
      return true;
    }
    Object roundCandidate;
    if ((call.getOperator()
                == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.ROUND
            || call.getOperator()
                == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRUNCATE)
        && args.size() == 2
        && args.get(0).getType().getSqlTypeName() == SqlTypeName.DECIMAL
        && (roundCandidate = args.get(1)) instanceof RexLiteral
        && !((RexLiteral) roundCandidate).isNull()
        && !isIntLiteralAtLeast(((RexLiteral) roundCandidate), -38)) {
      return true;
    }
    if ("JSON_VALUE".equals(name)) {
      if (call.getType().getSqlTypeName() != SqlTypeName.VARCHAR) {
        return true;
      }
      for (int i = 2; i < args.size(); ) {
        String policy = jsonSymbol(args.get(i));
        if ("ERROR".equals(policy)) {
          return true;
        }
        i += "DEFAULT".equals(policy) ? 3 : 2;
      }
    }
    if ("JSON_EXISTS".equals(name) && args.size() == 3 && "ERROR".equals(jsonSymbol(args.get(2)))) {
      return true;
    }
    if ("JSON_QUERY".equals(name) && args.size() == 5
        && "ERROR".equals(jsonSymbol(args.get(3)))) return true;
    return false;
  }

  private boolean jsonRuntimeAvailable() {
    try {
      if (tech.streamfusion.operator.NativeJsonRuntime.available()) {
        return true;
      }
    } catch (LinkageError incompatibleJackson) {
      // Loading the runtime class itself may fail before available() can run.
    }
    return reject(
        "SQL/JSON requires the verified Jackson runtime with a shared thread-local token buffer");
  }

  private boolean emitJsonQuery(RexCall call) {
    if (!jsonRuntimeAvailable() || JsonPathSpec.unicodeVersion() == null) return false;
    if (directRuntimeJsonQuery(call)) {
      preserveCollections = true;
      return emitHostExpression(call, true);
    }
    List<RexNode> args = call.getOperands();
    if (!calcProjection || call != projectionRoot || call.getType().getSqlTypeName() != SqlTypeName.VARCHAR
        || args.size() != 5 || !isCharacter(args.get(0))
        || !(args.get(0) instanceof RexInputRef || args.get(0) instanceof RexLiteral)
        || !knownJsonPaths(args.get(1), JsonPathSpec::normalizeQuery)) {
      return reject(
          "JSON_QUERY requires a final VARCHAR projection with a direct document and verified"
              + " path");
    }
    String wrapper = jsonSymbol(args.get(2));
    if (wrapper != null && wrapper.startsWith("WITH_")) wrapper = wrapper.substring(5);
    String empty = jsonSymbol(args.get(3));
    String error = jsonSymbol(args.get(4));
    if (wrapper == null || empty == null || error == null
        || !List.of("WITHOUT_ARRAY", "CONDITIONAL_ARRAY", "UNCONDITIONAL_ARRAY").contains(wrapper)
        || !List.of("NULL", "EMPTY_ARRAY", "EMPTY_OBJECT", "ERROR").contains(empty)
        || !List.of("NULL", "EMPTY_ARRAY", "EMPTY_OBJECT").contains(error)) {
      return reject(
          "JSON_QUERY retains generated evaluation for unverified paths or ERROR ON ERROR");
    }
    preserveCollections = true;
    add(KIND_CALL, ScalarOp.JSON_QUERY, 6);
    if (!emit(args.get(0))) return false;
    if (!emitKnownJsonPaths(args.get(1), JsonPathSpec::normalizeQuery)) return false;
    for (String value : new String[] {wrapper, empty, error, JsonPathSpec.unicodeVersion()})
      emitString(value);
    return true;
  }

  private boolean directRuntimeJsonQuery(RexCall call) {
    List<RexNode> args = call.getOperands();
    return !tech.streamfusion.compat.JsonRuntimeCompat.LEGACY_SQL_JSON
        && call == projectionRoot && calcProjection && "JSON_QUERY".equals(call.getOperator().getName())
        && call.getType().getSqlTypeName() == SqlTypeName.VARCHAR && args.size() == 5
        && args.get(0) instanceof RexInputRef && args.get(1) instanceof RexInputRef
        && isCharacter(args.get(0)) && isCharacter(args.get(1))
        && "WITHOUT_ARRAY".equals(jsonSymbol(args.get(2)))
        && "NULL".equals(jsonSymbol(args.get(3))) && "NULL".equals(jsonSymbol(args.get(4)));
  }

  private boolean emitJsonValue(RexCall call) {
    if (!jsonRuntimeAvailable()) {
      return false;
    }
    if (JsonPathSpec.unicodeVersion() == null) {
      return reject("JSON_VALUE requires verified JDK 11, 17, 21, 24 or 25 token rules");
    }
    List<RexNode> args = call.getOperands();
    if (directRuntimeJsonValue(call)) return emitHostExpression(call, true);
    SqlTypeName returnType = call.getType().getSqlTypeName();
    int op;
    switch (returnType) {
      case VARCHAR:
        op = ScalarOp.JSON_VALUE;
        break;
      case BOOLEAN:
        op = ScalarOp.JSON_VALUE_BOOLEAN;
        break;
      case INTEGER:
        op = ScalarOp.JSON_VALUE_INTEGER;
        break;
      case DOUBLE:
        op = ScalarOp.JSON_VALUE_DOUBLE;
        break;
      default:
        op = -1;
        break;
    }
    if (op < 0) {
      return reject("JSON_VALUE supports RETURNING VARCHAR, BOOLEAN, INTEGER or DOUBLE");
    }
    if (args.size() < 2 || !isCharacter(args.get(0))
        || !knownJsonPaths(args.get(1), JsonPathSpec::normalize)) {
      return reject("JSON_VALUE requires a verified set of literal paths");
    }
    String empty = "NULL";
    String error = "NULL";
    String emptyDefault = null;
    String errorDefault = null;
    for (int i = 2; i < args.size(); ) {
      String behavior = jsonSymbol(args.get(i++));
      String defaultValue = null;
      if ("DEFAULT".equals(behavior)) {
        Object literalCandidate;
        if (i >= args.size()
            || !((literalCandidate = args.get(i++)) instanceof RexLiteral)
            || (defaultValue = jsonDefault(((RexLiteral) literalCandidate), returnType)) == null) {
          return reject(
              "JSON_VALUE DEFAULT requires a non-null literal matching RETURNING; DOUBLE defaults"
                  + " are not admitted");
        }

      } else if (!"NULL".equals(behavior) && !"ERROR".equals(behavior)) {
        return reject("JSON_VALUE has an unsupported behavior");
      }
      if (i >= args.size()) {
        return reject("JSON_VALUE requires ON EMPTY or ON ERROR after a behavior");
      }
      String mode = jsonSymbol(args.get(i++));
      if ("EMPTY".equals(mode)) {
        empty = behavior;
        emptyDefault = defaultValue;
      } else if ("ERROR".equals(mode)) {
        error = behavior;
        errorDefault = defaultValue;
      } else {
        return reject("JSON_VALUE has an unsupported behavior target");
      }
    }
    if ("ERROR".equals(error)) {
      return reject("JSON_VALUE ERROR ON ERROR requires Flink's generated exception handling");
    }
    if (returnType == SqlTypeName.BOOLEAN
        && ("NULL".equals(empty) || "NULL".equals(error))
        && call != projectionRoot) {
      return reject(
          "JSON_VALUE BOOLEAN with NULL policies requires a direct projection; Flink unboxes null"
              + " in boolean contexts");
    }
    add(KIND_CALL, op, 7);
    if (!emit(args.get(0))) {
      return false;
    }
    if (!emitKnownJsonPaths(args.get(1), JsonPathSpec::normalize)) return false;
    for (String value : new String[] {empty, emptyDefault, error, errorDefault}) {
      emitString(value);
    }
    emitString(JsonPathSpec.unicodeVersion());
    return true;
  }

  private boolean directRuntimeJsonValue(RexCall call) {
    List<RexNode> args = call.getOperands();
    if (call != projectionRoot || !calcProjection || !"JSON_VALUE".equals(call.getOperator().getName())
        || call.getType().getSqlTypeName() != SqlTypeName.VARCHAR || args.size() < 2
        || args.size() % 2 != 0 || !(args.get(0) instanceof RexInputRef)
        || !(args.get(1) instanceof RexInputRef) || !isCharacter(args.get(0))
        || !isCharacter(args.get(1))) return false;
    for (int i = 2; i < args.size(); i += 2) {
      String mode = jsonSymbol(args.get(i + 1));
      if (!"NULL".equals(jsonSymbol(args.get(i)))
          || !("EMPTY".equals(mode) || "ERROR".equals(mode))) return false;
    }
    return true;
  }

  private static String jsonDefault(RexLiteral literal, SqlTypeName returnType) {
    if (literal.isNull()) {
      return null;
    }
    SqlTypeName literalType = literal.getType().getSqlTypeName();
    if (returnType == SqlTypeName.VARCHAR && isCharacter(literal)) {
      return literal.getValueAs(String.class);
    }
    if (returnType == SqlTypeName.BOOLEAN && literalType == SqlTypeName.BOOLEAN) {
      return literal.getValueAs(Boolean.class).toString();
    }
    if (returnType == SqlTypeName.INTEGER && literalType == SqlTypeName.INTEGER) {
      return Integer.toString(literal.getValueAs(BigDecimal.class).intValueExact());
    }
    // DOUBLE defaults are generated as Double/DecimalData, not the BigDecimal object
    // that Flink's RETURNING conversion expects. Preserve that behavior on Flink.
    return null;
  }

  private boolean emitIsJson(RexCall call, int op, boolean negate) {
    if (!jsonRuntimeAvailable()) {
      return false;
    }
    if (JsonPathSpec.unicodeVersion() == null) {
      return reject("IS JSON requires verified JDK 11, 17, 21, 24 or 25 token rules");
    }
    if (call.getOperands().size() != 1 || !isCharacter(call.getOperands().get(0))) {
      return reject("IS JSON requires one character argument");
    }
    if (negate) {
      add(KIND_CALL, opCode(SqlKind.NOT), 1);
    }
    add(KIND_CALL, op, 2);
    if (!emit(call.getOperands().get(0))) {
      return false;
    }
    emitString(JsonPathSpec.unicodeVersion());
    return true;
  }

  private boolean emitJsonExists(RexCall call) {
    if (!jsonRuntimeAvailable()) {
      return false;
    }
    if (JsonPathSpec.unicodeVersion() == null) {
      return reject("JSON_EXISTS requires verified JDK 11, 17, 21, 24 or 25 token rules");
    }
    List<RexNode> args = call.getOperands();
    String path = jsonPath(args);
    if (path == null || args.size() > 3) {
      return reject("JSON_EXISTS requires a literal definite member/index path");
    }
    String error = args.size() == 2 ? "FALSE" : jsonSymbol(args.get(2));
    if (error == null || !List.of("TRUE", "FALSE", "UNKNOWN", "ERROR").contains(error)) {
      return reject("JSON_EXISTS has an unsupported ON ERROR behavior");
    }
    if ("UNKNOWN".equals(error) && call != projectionRoot) {
      return reject(
          "JSON_EXISTS UNKNOWN ON ERROR requires a direct projection; Flink unboxes null in boolean"
              + " contexts");
    }
    if ("ERROR".equals(error)) {
      return emitJsonExistsError(args);
    }
    add(KIND_CALL, ScalarOp.JSON_EXISTS, 4);
    if (!emit(args.get(0))) {
      return false;
    }
    emitString(path);
    emitString(error);
    emitString(JsonPathSpec.unicodeVersion());
    return true;
  }

  private boolean emitJsonExistsError(List<RexNode> args) {
    Method implementation;
    try {
      implementation =
          tech.streamfusion.operator.NativeBuiltinFunctions.class.getMethod(
              "jsonExistsError", String.class, String.class);
    } catch (ReflectiveOperationException unavailable) {
      return reject("JSON_EXISTS host error handling unavailable: " + unavailable.getMessage());
    }
    int string = tech.streamfusion.operator.NativeUdf.TYPE_STRING;
    int result = tech.streamfusion.operator.NativeUdf.TYPE_BOOLEAN;
    int localIndex =
        addUdf(
            tech.streamfusion.operator.NativeUdf.Descriptor.forBuiltin(
                implementation, new int[] {string, string}, result));
    add(KIND_UDF, writer.longCount(), 2);
    writer.appendLong((long) localIndex);
    writer.appendLong((long) result);
    return emit(args.get(0)) && emit(args.get(1));
  }

  private static String jsonPath(List<RexNode> args) {
    Object literalCandidate2;
    if (args.size() < 2
        || !isCharacter(args.get(0))
        || !((literalCandidate2 = args.get(1)) instanceof RexLiteral)
        || !isCharacter(((RexLiteral) literalCandidate2))
        || ((RexLiteral) literalCandidate2).isNull()) {
      return null;
    }
    RexLiteral literal = ((RexLiteral) literalCandidate2);

    return JsonPathSpec.normalize(literal.getValueAs(String.class));
  }

  private boolean knownJsonPaths(RexNode node, java.util.function.Function<String, String> normalize) {
    if (node instanceof RexLiteral) {
      var literal = (RexLiteral) node;
      return isCharacter(literal) && !literal.isNull()
          && normalize.apply(literal.getValueAs(String.class)) != null;
    }
    if (!(node instanceof RexCall) || node.getKind() != SqlKind.CASE) return false;
    List<RexNode> inputs = ((RexCall) node).getOperands();
    for (int i = 0; i < inputs.size() - 1; i += 2) {
      if (!pureBooleanOperand(inputs.get(i)) || requiresRowShortCircuit(inputs.get(i))
          || !knownJsonPaths(inputs.get(i + 1), normalize)) return false;
    }
    return knownJsonPaths(inputs.get(inputs.size() - 1), normalize);
  }

  private boolean emitKnownJsonPaths(
      RexNode node, java.util.function.Function<String, String> normalize) {
    if (node instanceof RexLiteral) {
      emitString(normalize.apply(((RexLiteral) node).getValueAs(String.class)));
      return true;
    }
    List<RexNode> inputs = ((RexCall) node).getOperands();
    add(KIND_CALL, ScalarOp.CASE, inputs.size());
    for (int i = 0; i < inputs.size() - 1; i += 2) {
      if (!emit(inputs.get(i)) || !emitKnownJsonPaths(inputs.get(i + 1), normalize)) return false;
    }
    return emitKnownJsonPaths(inputs.get(inputs.size() - 1), normalize);
  }

  private static String jsonSymbol(RexNode node) {
    Object symbolCandidate;
    return node instanceof RexLiteral
            && ((RexLiteral) node).getType().getSqlTypeName() == SqlTypeName.SYMBOL
            && (symbolCandidate = ((RexLiteral) node).getValue()) instanceof Enum<?>
        ? ((Enum<?>) symbolCandidate).name()
        : null;
  }

  private void emitString(String value) {
    add(KIND_LIT_STRING, writer.stringCount(), 0);
    writer.appendString(value);
  }

  private static boolean isBase64Decode(RexNode operand) {
    return operand instanceof RexCall && nativeFromBase64((RexCall) operand);
  }

  private static boolean isBase64Value(RexNode operand) {
    return isBase64Decode(operand)
        || operand instanceof RexCall && isBase64StringCase((RexCall) operand);
  }

  private static boolean isBase64StringCase(RexCall call) {
    if (call.getKind() != SqlKind.CASE || !isCharacter(call)) return false;
    var operands = call.getOperands();
    if (operands.size() < 3 || operands.size() % 2 == 0) return false;
    boolean decoded = false;
    for (int i = 0; i < operands.size(); i++) {
      RexNode operand = operands.get(i);
      if (i % 2 == 0 && i != operands.size() - 1) {
        if (!nativeBooleanFormattingOperand(operand)) return false;
      } else if (isBase64Value(operand)) {
        decoded = true;
      } else if (!(operand instanceof RexLiteral)
          || !isCharacter(operand) && !((RexLiteral) operand).isNull()
          || JsonStringIdentity.containsSensitiveString(operand)) {
        return false;
      }
    }
    return decoded;
  }

  private boolean emitBase64StringCase(RexCall call) {
    var operands = call.getOperands();
    add(KIND_CALL, ScalarOp.BYTE_STRING_CASE, operands.size());
    for (int i = 0; i < operands.size(); i++) {
      RexNode operand = operands.get(i);
      if (i % 2 == 0 && i != operands.size() - 1) {
        if (!emit(operand)) return false;
      } else if (operand instanceof RexLiteral) {
        var literal = (RexLiteral) operand;
        emitBinaryLiteral(literal.isNull() ? null
            : literal.getValueAs(String.class).getBytes(java.nio.charset.StandardCharsets.UTF_8));
      } else if (!emitBase64Value((RexCall) operand)) {
        return false;
      }
    }
    return true;
  }

  private boolean emitBase64Value(RexCall call) {
    return isBase64Decode(call) ? emitBase64Bytes(call) : emitBase64StringCase(call);
  }

  private static boolean isBase64NullTestCase(RexCall call) {
    if (call.getKind() != SqlKind.CASE || call.getType().getSqlTypeName() != SqlTypeName.BOOLEAN)
      return false;
    var operands = call.getOperands();
    if (operands.size() < 3 || operands.size() % 2 == 0) return false;
    boolean tested = false;
    for (int i = 0; i < operands.size(); i++) {
      var operand = operands.get(i);
      if (i % 2 == 0 && i != operands.size() - 1) {
        if (!nativeBooleanFormattingOperand(operand)) return false;
      } else if (operand instanceof RexCall) {
        var test = (RexCall) operand;
        if ((test.getKind() != SqlKind.IS_NULL && test.getKind() != SqlKind.IS_NOT_NULL)
            || !isBase64Value(test.getOperands().get(0))) return false;
        tested = true;
      } else if (!(operand instanceof RexLiteral)) {
        return false;
      }
    }
    return tested;
  }

  private static boolean isNativeVariantCase(RexCall call) {
    if (call.getKind() != SqlKind.CASE || !"VARIANT".equals(call.getType().getSqlTypeName().name()))
      return false;
    var operands = call.getOperands();
    if (operands.size() < 3 || operands.size() % 2 == 0) return false;
    for (int i = 0; i < operands.size(); i++) {
      RexNode operand = operands.get(i);
      if (i % 2 == 0 && i != operands.size() - 1) {
        if (!nativeBooleanFormattingOperand(operand)) return false;
      } else if (!(operand instanceof RexLiteral && ((RexLiteral) operand).isNull())
          && (!(operand instanceof RexCall)
              || FlinkCompat.variantJsonOperation(((RexCall) operand).getOperator()) < 0
                  && !isNativeVariantCase((RexCall) operand))) {
        return false;
      }
    }
    return true;
  }

  private boolean emitVariantCase(RexCall call) {
    var operands = call.getOperands();
    add(KIND_CALL, ScalarOp.CASE, operands.size());
    for (int i = 0; i < operands.size(); i++) {
      RexNode operand = operands.get(i);
      if (i % 2 == 0 && i != operands.size() - 1) {
        if (!emit(operand)) return false;
      } else if (operand instanceof RexLiteral) {
        add(KIND_LIT_NULL, 0, 0);
      } else {
        var branch = (RexCall) operand;
        int operation = FlinkCompat.variantJsonOperation(branch.getOperator());
        if (!(operation >= 0 ? emitBuiltinCall(branch, operation) : emitVariantCase(branch)))
          return false;
      }
    }
    return true;
  }

  private static boolean isBase64LengthCase(RexCall call) {
    if (call.getKind() != SqlKind.CASE || call.getType().getSqlTypeName() != SqlTypeName.INTEGER)
      return false;
    var operands = call.getOperands();
    if (operands.size() < 3 || operands.size() % 2 == 0) return false;
    boolean decodes = false;
    for (int i = 0; i < operands.size(); i++) {
      RexNode operand = operands.get(i);
      if (i % 2 == 0 && i != operands.size() - 1) {
        if (!nativeBooleanFormattingOperand(operand)) return false;
      } else if (!(operand instanceof RexLiteral)) {
        if (!(operand instanceof RexCall)) return false;
        var length = (RexCall) operand;
        if ((length.getOperator() != FlinkSqlOperatorTable.CHAR_LENGTH
                && length.getOperator() != FlinkSqlOperatorTable.CHARACTER_LENGTH)
            || length.getOperands().size() != 1 || !isBase64Decode(length.getOperands().get(0)))
          return false;
        decodes = true;
      }
    }
    return decodes;
  }

  private static boolean isBase64ByteComparison(RexCall call) {
    var operator = call.getOperator();
    if (operator != SqlStdOperatorTable.EQUALS
        && operator != SqlStdOperatorTable.NOT_EQUALS
        && operator != SqlStdOperatorTable.LESS_THAN
        && operator != SqlStdOperatorTable.LESS_THAN_OR_EQUAL
        && operator != SqlStdOperatorTable.GREATER_THAN
        && operator != SqlStdOperatorTable.GREATER_THAN_OR_EQUAL) return false;
    var operands = call.getOperands();
    return operands.size() == 2
        && operands.stream().anyMatch(RexExpression::isBase64Decode)
        && operands.stream().allMatch(
            operand -> isBase64Decode(operand)
                || operand instanceof RexInputRef && isCharacter(operand)
                || JsonStringIdentity.isNonNullCharacterLiteral(operand)
                    && !JsonStringIdentity.containsUnpairedSurrogate(
                        ((RexLiteral) operand).getValueAs(String.class)));
  }

  private boolean emitBase64Bytes(RexCall decoder) {
    nativeFunctionCalls.add("FROM_BASE64");
    return emitBuiltinCall(decoder, ScalarOp.FROM_BASE64);
  }

  private boolean emitBuiltinCall(RexCall call, int op) {
    add(KIND_CALL, op, call.getOperands().size());
    for (RexNode arg : call.getOperands()) {
      if (!emit(arg)) {
        return false;
      }
    }
    return true;
  }

  private boolean emitElt(RexCall call) {
    List<RexNode> args = call.getOperands();
    if (args.size() < 2
        || args.get(0).getType().getSqlTypeName() != SqlTypeName.INTEGER
        || args.subList(1, args.size()).stream().anyMatch(arg -> !isCharacter(arg))) {
      // Flink 2.2.1 casts its Number index to java.lang.Integer after checking the bounds.
      return reject("ELT requires an INTEGER index and character values");
    }
    return emitBuiltinCall(call, ScalarOp.ELT);
  }

  private boolean emitOverlay(RexCall call) {
    List<RexNode> args = call.getOperands();
    if ((args.size() != 3 && args.size() != 4)
        || !isCharacter(args.get(0))
        || !isCharacter(args.get(1))
        || args.subList(2, args.size()).stream()
            .anyMatch(
                arg ->
                    !SqlTypeFamily.INTEGER
                        .getTypeNames()
                        .contains(arg.getType().getSqlTypeName()))) {
      return reject("OVERLAY requires two character strings and integer positions");
    }
    add(KIND_CALL, ScalarOp.OVERLAY, args.size());
    for (int i = 0; i < args.size(); i++) {
      if (i >= 2) {
        add(KIND_CAST, CAST_BIGINT, 1);
      }
      if (!emit(args.get(i))) {
        return false;
      }
    }
    return true;
  }

  private boolean emitEncoding(RexCall call, int op, boolean integers, boolean strings) {
    String name = call.getOperator().getName();
    if (call.getOperands().size() != 1) {
      return reject(name + " requires 1 argument");
    }
    RexNode arg = call.getOperands().get(0);
    SqlTypeName type = arg.getType().getSqlTypeName();
    boolean integer =
        type == SqlTypeName.TINYINT
            || type == SqlTypeName.SMALLINT
            || type == SqlTypeName.INTEGER
            || type == SqlTypeName.BIGINT;
    boolean string = type.getFamily() == SqlTypeFamily.CHARACTER;
    if (!(integers && integer) && !(strings && string) && type != SqlTypeName.NULL) {
      return reject(name + ": unsupported input type " + type);
    }
    if (op == ScalarOp.HEX_INTEGER && !integer) {
      op = ScalarOp.HEX_STRING;
    }
    add(KIND_CALL, op, 1);
    return emit(arg);
  }

  private boolean emitStringCall(RexCall call, int op, int minArgs, int maxArgs) {
    List<RexNode> args = call.getOperands();
    if (args.size() < minArgs || args.size() > maxArgs) {
      return reject("unsupported arity for " + call.getOperator().getName());
    }
    for (RexNode arg : args) {
      if (arg.getType().getSqlTypeName().getFamily() != SqlTypeFamily.CHARACTER
          && arg.getType().getSqlTypeName() != SqlTypeName.NULL) {
        return reject(call.getOperator().getName() + ": only character strings admitted");
      }
    }
    add(KIND_CALL, op, args.size());
    for (RexNode arg : args) {
      if (!emit(arg)) {
        return false;
      }
    }
    return true;
  }

  private static int hashOpCode(String name) {
    switch (name) {
      case "SHA1":
        return ScalarOp.SHA1;
      case "MD5":
        return ScalarOp.MD5;
      case "SHA224":
        return ScalarOp.SHA224;
      case "SHA256":
        return ScalarOp.SHA256;
      case "SHA384":
        return ScalarOp.SHA384;
      case "SHA512":
        return ScalarOp.SHA512;
      default:
        return -1;
    }
  }

  private boolean emitSha2(RexCall call) {
    List<RexNode> args = call.getOperands();
    if (args.size() != 2) {
      return reject("SHA2: only the two-argument UTF-8 form is admitted");
    }
    int op = literalSha2Op(call);
    if (op < 0) {
      return reject("SHA2 requires a literal bit length of 224, 256, 384, or 512");
    }
    if (args.get(0).getType().getSqlTypeName().getFamily() != SqlTypeFamily.CHARACTER
        && args.get(0).getType().getSqlTypeName() != SqlTypeName.NULL) {
      return reject("SHA2: only character strings admitted");
    }
    add(KIND_CALL, op, 1);
    return emit(args.get(0));
  }

  private static int literalSha2Op(RexCall call) {
    if (call.getOperands().size() != 2) return -1;
    RexNode bitLength = call.getOperands().get(1);
    if (!(bitLength instanceof RexLiteral) || ((RexLiteral) bitLength).isNull()) return -1;
    try {
      int bits = ((RexLiteral) bitLength).getValueAs(BigDecimal.class).intValueExact();
      return bits == 224 || bits == 256 || bits == 384 || bits == 512
          ? hashOpCode("SHA" + bits)
          : -1;
    } catch (ArithmeticException e) {
      return -1;
    }
  }

  private static int arithmeticNarrowResult(RexCall call) {
    switch (call.getKind()) {
      case PLUS:
      case MINUS:
      case TIMES:
      case DIVIDE:
      case MOD:
        break;
      default:
        return -1;
    }
    switch (call.getType().getSqlTypeName()) {
      case TINYINT:
        return CAST_TINYINT;
      case SMALLINT:
        return CAST_SMALLINT;
      case INTEGER:
        return CAST_INTEGER;
      default:
        return -1;
    }
  }

  private static boolean isNativeClockSelection(RexCall call) {
    // Flink's materialized clock has millisecond precision. Its direct precision-3 COALESCE
    // code generation has an argument-nullability mismatch on the supported 2.2 line.
    return call.getType().getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
        && call.getType().getPrecision() > 3
        && call.getOperands().stream().allMatch(RexExpression::isClockSelectionOperand);
  }

  private static boolean isClockSelectionOperand(RexNode node) {
    if (node.getType().getSqlTypeName() != SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
      return false;
    }
    if (node instanceof RexInputRef) {
      return true;
    }
    if (!(node instanceof RexCall)) {
      return node instanceof RexLiteral && RexLiteral.isNullLiteral(node);
    }
    RexCall call = (RexCall) node;
    if (call.getOperator()
        == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.PROCTIME) {
      return call.getOperands().isEmpty();
    }
    if (call.getOperator()
        == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable
            .PROCTIME_MATERIALIZE) {
      return call.getOperands().size() == 1 && isClockSelectionOperand(call.getOperands().get(0));
    }
    return call.getKind() == SqlKind.CAST
        && call.getOperands().size() == 1
        && call.getType().getPrecision() >= call.getOperands().get(0).getType().getPrecision()
        && isClockSelectionOperand(call.getOperands().get(0));
  }

  /**
   * Lowers {@code COALESCE(a, b, …, z)} to the searched CASE the host defines it as — {@code CASE
   * WHEN a IS NOT NULL THEN a WHEN b IS NOT NULL THEN b … ELSE z} — so it rides the admitted CASE
   * path with identical (first-non-null) semantics. Calcite does not pre-expand COALESCE here, so
   * we expand it ourselves rather than admit a separate op.
   */
  private boolean emitCoalesceAsCase(List<RexNode> operands) {
    int n = operands.size();
    if (n < 2) {
      return false;
    }
    // CASE operands are [when1, then1, …, else]; each leading arg becomes an IS NOT NULL guard and
    // the same arg as its result, with the final arg the else.
    add(KIND_CALL, opCode(SqlKind.CASE), 2 * (n - 1) + 1);
    for (int i = 0; i < n - 1; i++) {
      add(KIND_CALL, opCode(SqlKind.IS_NOT_NULL), 1);
      if (!emit(operands.get(i))) {
        return false;
      }
      if (!emit(operands.get(i))) {
        return false;
      }
    }
    return emit(operands.get(n - 1));
  }

  private static boolean verifiedDecimalCharacterProjectionDefault(RexCall call) {
    if (call.getKind() != SqlKind.CAST || call.getOperands().size() != 1
        || call.getType().isNullable() || !SqlTypeFamily.CHARACTER.contains(call.getType())) {
      return false;
    }
    RexNode input = call.getOperands().get(0);
    return input instanceof RexCall && !input.getType().isNullable()
        && isDecimalArithmetic((RexCall) input) && nativeDecimalFormattingArithmetic(input, false);
  }

  private boolean emitDecimalCharacterCast(RexCall call) {
    RelDataType target = call.getType();
    boolean bounded = Boolean.FALSE.equals(legacyCastBehaviour)
        && target.getPrecision() != Integer.MAX_VALUE;
    return emitAsciiCharacterWidth(call, bounded, true);
  }

  private boolean emitAsciiCharacterWidth(RexCall call, boolean bounded, boolean formatDecimal) {
    RelDataType target = call.getType();
    boolean pad = target.getSqlTypeName() == SqlTypeName.CHAR;
    if (bounded) add(KIND_CALL, pad ? ScalarOp.RPAD : ScalarOp.LEFT, pad ? 3 : 2);
    if (formatDecimal) add(KIND_CAST, CAST_STRING, 1);
    if (!emit(call.getOperands().get(0))) return false;
    if (bounded) {
      add(KIND_LIT_INT, writer.longCount(), 0);
      writer.appendLong((long) target.getPrecision());
      if (pad) emitString(" ");
    }
    return true;
  }

  /** Emits only native or host-exact casts that preserve Flink's configured cast semantics. */
  private boolean emitCast(RexCall call) {
    if (call.getOperands().size() != 1) {
      return reject("unsupported CAST arity");
    }
    Admission<ScalarCastRules.Plan> scalar = ScalarCastRules.prepare(call, castContext);
    if (scalar.isAccepted()) return scalar.value().emit(castContext);
    if (scalar.status() == Admission.Status.DECLINED) return reject(scalar.reason());
    RelDataType sourceType = call.getOperands().get(0).getType();
    RelDataType resultType = call.getType();
    boolean tryCast =
        call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRY_CAST;
    SqlTypeName source = sourceType.getSqlTypeName();
    SqlTypeName targetType = resultType.getSqlTypeName();
    if (NativeConfig.collectionExpressionsEnabled() && nativeCollectionCast(call)) {
      if (legacyCastBehaviour == null || requiresRowShortCircuit(call.getOperands().get(0)))
        return reject("Container cast requires configured Flink evaluation semantics");
      var logicalType = org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalType(resultType);
      var schema = tech.streamfusion.arrow.ArrowConversion.toArrowSchema(
          org.apache.flink.table.types.logical.RowType.of(logicalType));
      int length = targetType == SqlTypeName.CHAR ? -resultType.getPrecision()
          : targetType == SqlTypeName.VARCHAR ? resultType.getPrecision() : 0;
      add(KIND_COLLECTION_CAST, writer.stringCount(), 1);
      writer.appendString((tryCast || legacyCastBehaviour ? "1" : "0") + "|"
          + (legacyCastBehaviour ? "1" : "0") + "|" + length + "|"
          + Base64.getEncoder().encodeToString(schema.serializeAsMessage()));
      preserveCollections = true;
      return emitCollectionOperand(call.getOperands().get(0));
    }
    if (NativeConfig.collectionExpressionsEnabled()
        && source == SqlTypeName.ARRAY
        && targetType == SqlTypeName.ARRAY
        && nativeExactArrayCast(sourceType, resultType)) {
      if (requiresRowShortCircuit(call.getOperands().get(0)))
        return reject("ARRAY cast arguments require Flink's row evaluation");
      var logicalType =
          org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalType(resultType);
      var schema =
          tech.streamfusion.arrow.ArrowConversion.toArrowSchema(
              org.apache.flink.table.types.logical.RowType.of(logicalType));
      add(KIND_ARRAY_CAST, writer.stringCount(), 1);
      writer.appendString(Base64.getEncoder().encodeToString(schema.serializeAsMessage()));
      return emit(call.getOperands().get(0));
    }
    if (unnestOperand && !tryCast && isNativeUnnestTemporalCast(call)) {
      boolean utc =
          java.time.ZoneId.of(sessionZoneId).normalized().equals(java.time.ZoneOffset.UTC);
      boolean date = targetType == SqlTypeName.DATE;
      add(KIND_CALL, utc ? (date ? ScalarOp.UNNEST_UTC_DATE : ScalarOp.UNNEST_UTC_TIME) : (date ? ScalarOp.UNNEST_ZONED_DATE : ScalarOp.UNNEST_ZONED_TIME), (date ? 1 : 2) + (utc ? 0 : 1));
      RexNode value = call.getOperands().get(0);
      if (!emit(value) || !utc && !emitUnnestZoneOffset(value)) return false;
      if (targetType == SqlTypeName.TIME) {
        add(KIND_LIT_INT, writer.longCount(), 0);
        writer.appendLong(
            (long)
                tech.streamfusion.compat.FlinkCompat.timestampToTimeTruncationFactor(
                    resultType.getPrecision()));
      }
      return true;
    }
    int sourceInteger = numericRank(source);
    int targetInteger = numericRank(targetType);
    if (tryCast && source == SqlTypeName.BOOLEAN && SqlTypeFamily.CHARACTER.contains(resultType)) {
      return emitHostExpression(call, true);
    }
    if (source == SqlTypeName.DECIMAL
        && SqlTypeFamily.CHARACTER.contains(resultType)
        && (targetType == SqlTypeName.VARCHAR && resultType.getPrecision() == Integer.MAX_VALUE
            || legacyCastBehaviour != null)
        && (nativeDecimalUnaryOperand(call.getOperands().get(0),
                org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.ABS)
            || nativeDecimalUnaryOperand(call.getOperands().get(0),
                org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.UNARY_MINUS)
            || nonNullDecimalArithmetic(call.getOperands().get(0))
            || (tryCast || sourceType.isNullable()) && resultType.isNullable()
                && nativeDecimalFormattingArithmetic(call.getOperands().get(0), tryCast))) {
      return emitDecimalCharacterCast(call);
    }
    RexNode integerTextDecimal = nativeIntegerTextDecimal(call);
    if (!unnestOperand && integerTextDecimal != null) {
      add(KIND_CAST_DECIMAL, resultType.getPrecision() * 100 + resultType.getScale(), 1);
      return emit(integerTextDecimal);
    }
    boolean decimalFromFloating = ScalarCastRules.floating(source)
        && (Runtime.version().feature() == 11 || Runtime.version().feature() == 17);
    if (!unnestOperand && targetType == SqlTypeName.DECIMAL
        && (decimalFromFloating || SqlTypeFamily.CHARACTER.contains(sourceType))
        && (tryCast || legacyCastBehaviour != null)
        && (tryCast || resultType.isNullable()
            || !decimalFromFloating && !Boolean.TRUE.equals(legacyCastBehaviour))
        && !requiresRowShortCircuit(call.getOperands().get(0))) {
      int decimal = resultType.getPrecision() * 100 + resultType.getScale();
      // Flink declares the floating conversion non-failing in its cast rule. As a result,
      // neither TRY_CAST nor legacy CAST catches its NumberFormatException for NaN or infinity.
      if (!decimalFromFloating && (tryCast || Boolean.TRUE.equals(legacyCastBehaviour)))
        decimal |= 1 << 16;
      if (decimalFromFloating) decimal |= 1 << 17;
      add(ExpressionKind.PARSED_DECIMAL.code(), decimal, 1);
      return emit(call.getOperands().get(0));
    }
    if (!unnestOperand && ScalarCastRules.floating(targetType)
        && SqlTypeFamily.CHARACTER.contains(sourceType)
        && (tryCast || legacyCastBehaviour != null)
        && (!Boolean.TRUE.equals(legacyCastBehaviour) || resultType.isNullable())
        && !requiresRowShortCircuit(call.getOperands().get(0))) {
      int flags = targetType == SqlTypeName.DOUBLE ? 0 : 1;
      if (tryCast || Boolean.TRUE.equals(legacyCastBehaviour)) flags |= 2;
      add(ExpressionKind.TEXT_FLOAT.code(), flags, 1);
      return emit(call.getOperands().get(0));
    }
    if (!unnestOperand && ScalarCastRules.floating(source)
        && SqlTypeFamily.CHARACTER.contains(resultType) && legacyCastBehaviour != null
        && Runtime.version().feature() <= 18
        && !requiresRowShortCircuit(call.getOperands().get(0))) {
      int width = legacyCastBehaviour ? Integer.MAX_VALUE : resultType.getPrecision();
      if (!legacyCastBehaviour && targetType == SqlTypeName.CHAR) width = -width;
      add(ExpressionKind.FLOAT_TO_STRING.code(), width, 1);
      return emit(call.getOperands().get(0));
    }
    if (tryCast && (source == SqlTypeName.VARCHAR || source == SqlTypeName.CHAR)) {
      {
        boolean switchResult1;
        switch (targetType) {
          case DECIMAL:
          case DATE:
          case TIME:
          case TIMESTAMP:
          case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            switchResult1 = true;
            break;
          default:
            switchResult1 = false;
            break;
        }
        if (switchResult1) return emitHostExpression(call, true);
      }
    }
    if (tryCast && source == SqlTypeName.BOOLEAN && targetInteger >= 0 && targetInteger <= 3
        && nativeBooleanFormattingOperand(call.getOperands().get(0))) {
      add(KIND_CAST, wideningTargetCode(SqlTypeName.TINYINT, targetType), 1);
      return emit(call.getOperands().get(0));
    }
    if (nativeIntegralBooleanTryCast(call)) {
      add(KIND_CALL, opCode(SqlKind.NOT_EQUALS), 2);
      if (!emit(call.getOperands().get(0))) return false;
      add(integerLiteralKind(source), writer.longCount(), 0);
      writer.appendLong(0L);
      return true;
    }
    if (nativeDecimalBooleanTryCast(call)) {
      add(KIND_CALL, opCode(SqlKind.NOT_EQUALS), 2);
      if (!emit(call.getOperands().get(0))) return false;
      add(KIND_LIT_DECIMAL, writer.stringCount(), 0);
      writer.appendString("0|" + sourceType.getPrecision() + "|" + sourceType.getScale());
      return true;
    }
    if (call == projectionRoot && calcProjection
        && Boolean.FALSE.equals(legacyCastBehaviour)
        && SqlTypeFamily.CHARACTER.contains(sourceType)
        && SqlTypeFamily.CHARACTER.contains(resultType)
        && resultType.getPrecision() != Integer.MAX_VALUE
        && (targetType == SqlTypeName.CHAR || resultType.getPrecision() < sourceType.getPrecision())
        && !org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(sourceType, resultType)
        && (verifiedCharacterWidthInputs && call.getOperands().get(0) instanceof RexInputRef
            || JsonStringIdentity.isNonNullCharacterLiteral(call.getOperands().get(0)))) {
      int width = targetType == SqlTypeName.CHAR ? -resultType.getPrecision() : resultType.getPrecision();
      // CAST is a typed SQL projection and must expose an ordinary VARCHAR Arrow vector
      // to downstream joins and aggregates. Its code-point width does not need a UTF-16 cache.
      add(ExpressionKind.SERIALIZED_STRING_EDIT.code(), ScalarOp.CHARACTER_CAST_WIDTH, 2);
      if (!emit(call.getOperands().get(0))) return false;
      add(KIND_LIT_INT, writer.longCount(), 0);
      writer.appendLong((long) width);
      return true;
    }
    if (SqlTypeFamily.CHARACTER.contains(sourceType)
        && SqlTypeFamily.CHARACTER.contains(resultType)) {
      RexNode operand = call.getOperands().get(0);
      boolean plainAscii = nativePrimitiveAsciiResult(operand)
          && !requiresRowShortCircuit(operand);
      boolean identity = resultType.getPrecision() == Integer.MAX_VALUE
          || Boolean.TRUE.equals(legacyCastBehaviour)
          || targetType == SqlTypeName.VARCHAR && resultType.getPrecision() >= sourceType.getPrecision()
          || org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(sourceType, resultType);
      if (plainAscii && !identity && Boolean.FALSE.equals(legacyCastBehaviour)) {
        return emitAsciiCharacterWidth(call, true, false);
      }
      if (identity && (!tryCast || plainAscii || operand instanceof RexInputRef
          || operand instanceof RexLiteral)) {
        return emit(operand);
      }
    }
    boolean integralTryCast = tryCast && sourceInteger >= 0 && sourceInteger <= 3
        && targetInteger >= 0 && targetInteger <= 3
        && nativeIntegralOperand(call.getOperands().get(0));
    boolean floatingTryCast = tryCast
        && (sourceInteger >= 4 && targetInteger >= 0
            || targetInteger >= 4 && (sourceInteger >= 0 || source == SqlTypeName.DECIMAL));
    if (tryCast && !integralTryCast && !floatingTryCast
        && !(source == SqlTypeName.DECIMAL && targetType == SqlTypeName.DECIMAL)) {
      return reject("unsupported TRY_CAST " + source + "→" + targetType);
    }
    // A cast that leaves the value unchanged — same base type and precision/scale, differing only
    // in
    // nullability or a time-attribute marker (Flink's `CAST(... ):TIMESTAMP_LTZ *ROWTIME*` that
    // marks
    // the event-time column) — is an identity projection: emit the operand so the column passes
    // through.
    if (org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(sourceType, resultType)) {
      return emit(call.getOperands().get(0));
    }
    RelDataType decimalSource =
        source == SqlTypeName.ARRAY ? sourceType.getComponentType() : sourceType;
    RelDataType floatingTarget =
        targetType == SqlTypeName.ARRAY ? resultType.getComponentType() : resultType;
    if ((source == SqlTypeName.ARRAY) == (targetType == SqlTypeName.ARRAY)
        && decimalSource.getSqlTypeName() == SqlTypeName.DECIMAL
        && (floatingTarget.getSqlTypeName() == SqlTypeName.FLOAT
            || floatingTarget.getSqlTypeName() == SqlTypeName.REAL
            || floatingTarget.getSqlTypeName() == SqlTypeName.DOUBLE)) {
      add(
          KIND_DECIMAL_FLOAT,
          floatingTarget.getSqlTypeName() == SqlTypeName.DOUBLE ? CAST_DOUBLE : CAST_FLOAT,
          1);
      return emit(call.getOperands().get(0));
    }
    // Exact-source casts round HALF_UP and return NULL on overflow. Float/double and string
    // sources use the host-exact cast upcall below.
    if (targetType == SqlTypeName.DECIMAL) {
      boolean exactSource =
          source == SqlTypeName.DECIMAL || numericRank(source) >= 0 && numericRank(source) <= 3;
      if (exactSource) {
        add(KIND_CAST_DECIMAL, resultType.getPrecision() * 100 + resultType.getScale(), 1);
        return emit(call.getOperands().get(0));
      }
    }
    int target = source == SqlTypeName.DOUBLE
        && (targetType == SqlTypeName.FLOAT || targetType == SqlTypeName.REAL)
        ? CAST_FLOAT : wideningTargetCode(source, targetType);
    if (target >= 0) {
      add(KIND_CAST, target, 1);
      return emit(call.getOperands().get(0));
    }
    // A narrowing cast to an integer target (a wider integer, or a float/double, narrowed to an
    // integer type). Java keeps the low bits for integer sources. Floating sources saturate to
    // INT/BIGINT with NaN→0, then discard high bits for byte/short targets. The native kernel
    // uses staged Rust casts for the same conversion; see divergences/07.
    int narrowTarget = narrowingIntTargetCode(source, targetType);
    if (narrowTarget >= 0) {
      add(KIND_CAST_NARROW, narrowTarget, 1);
      return emit(call.getOperands().get(0));
    }
    // Remaining formatting/parsing casts — floating/string, string-to-DECIMAL,
    // computed DECIMAL-to-character, narrowing/padding strings and inexact float/double→DECIMAL —
    // run Flink's own CastExecutor through the columnar JVM upcall, so
    // trailing zeros, scientific-notation thresholds, trim semantics, and failure behavior are the
    // host's own (see HostCastFunction).
    if (hostCastSupported(sourceType, resultType)) {
      return emitHostCast(call, sourceType, resultType);
    }
    return reject("unsupported CAST " + source + "→" + targetType);
  }

  /**
   * The number↔string / string-length / float→decimal casts routed through the host's cast rules.
   */
  private static boolean hostCastSupported(RelDataType sourceType, RelDataType resultType) {
    SqlTypeName source = sourceType.getSqlTypeName();
    SqlTypeName target = resultType.getSqlTypeName();
    boolean sourceString = source == SqlTypeName.VARCHAR || source == SqlTypeName.CHAR;
    boolean targetString = target == SqlTypeName.VARCHAR || target == SqlTypeName.CHAR;
    boolean sourceNumeric = numericRank(source) >= 0 || source == SqlTypeName.DECIMAL;
    boolean targetNumeric = numericRank(target) >= 0 || target == SqlTypeName.DECIMAL;
    boolean sourceFloat =
        source == SqlTypeName.FLOAT || source == SqlTypeName.REAL || source == SqlTypeName.DOUBLE;
    return ((sourceNumeric || source == SqlTypeName.BOOLEAN) && targetString)
        || (sourceString && targetNumeric)
        || (sourceString && targetString)
        || (sourceFloat && target == SqlTypeName.DECIMAL);
  }

  private String nativeUnixTimeFormat(RexCall call) {
    if (!"FROM_UNIXTIME".equalsIgnoreCase(call.getOperator().getName())
        || call.getOperands().isEmpty()
        || call.getOperands().size() > 2) return null;
    SqlTypeName input = call.getOperands().get(0).getType().getSqlTypeName();
    if (input != SqlTypeName.BIGINT
        && input != SqlTypeName.INTEGER
        && input != SqlTypeName.SMALLINT
        && input != SqlTypeName.TINYINT) return null;
    String pattern = "yyyy-MM-dd HH:mm:ss";
    if (call.getOperands().size() == 2) {
      Object literalCandidate3;
      if (!((literalCandidate3 = call.getOperands().get(1)) instanceof RexLiteral)) return null;
      RexLiteral literal = ((RexLiteral) literalCandidate3);

      pattern = literal.getValueAs(String.class);
    }
    return NativeUnixTimeFormat.encode(pattern, sessionZoneId);
  }

  private static boolean needsTemporalFunction(RexCall call) {
    String name = call.getOperator().getName().toUpperCase(Locale.ROOT);
    if (java.util.Set.of(
            "TO_TIMESTAMP",
            "TO_TIMESTAMP_LTZ",
            "TIMESTAMPADD",
            "TIMESTAMPDIFF",
            "CONVERT_TZ",
            "FROM_UNIXTIME")
        .contains(name)) {
      return true;
    }
    if ("TO_DATE".equals(name)) {
      return call.getOperands().size() == 2;
    }
    if ("UNIX_TIMESTAMP".equals(name)) {
      return !call.getOperands().isEmpty();
    }
    if ("DATE_FORMAT".equals(name)) {
      Object formatCandidate;
      if (NativeConfig.allowsIncompatible("DATE_FORMAT")
          && call.getOperands().size() == 2
          && (formatCandidate = call.getOperands().get(1)) instanceof RexLiteral
          && call.getOperands().get(0).getType().getSqlTypeName()
              == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
          && toChronoFormat(((RexLiteral) formatCandidate).getValueAs(String.class)) != null) {
        return false;
      }
      Object timestampOperandCandidate;
      Object formatLiteralCandidate;
      return call.getOperands().size() != 2
          || !((formatLiteralCandidate = call.getOperands().get(1)) instanceof RexLiteral)
          || call.getOperands().get(0).getType().getSqlTypeName() != SqlTypeName.TIMESTAMP
          || (timestampOperandCandidate = call.getOperands().get(0)) instanceof RexCall
              && needsTemporalFunction(((RexCall) timestampOperandCandidate))
          || toNumericDateFormat(((RexLiteral) formatLiteralCandidate).getValueAs(String.class))
              == null;
    }
    if (call.getKind() == SqlKind.EXTRACT) {
      String unit = String.valueOf(((RexLiteral) call.getOperands().get(0)).getValue());
      SqlTypeName source = call.getOperands().get(1).getType().getSqlTypeName();
      if (NativeConfig.allowsIncompatible("EXTRACT")
          && source == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
          && extractField(unit) != null) {
        return false;
      }
      Object childCandidate;
      if ((childCandidate = call.getOperands().get(1)) instanceof RexCall
          && !isTimestampIdentityCast((RexCall) childCandidate)
          && ((RexCall) childCandidate).getKind() != SqlKind.REINTERPRET
          && needsTemporalFunction(((RexCall) childCandidate))) {
        return true;
      }
      return !(java.util.Set.of(
                  "YEAR", "MONTH", "DAY", "QUARTER", "WEEK", "DOY", "DOW", "HOUR", "MINUTE",
                  "SECOND")
              .contains(unit)
          && (source == SqlTypeName.DATE
              || source == SqlTypeName.TIMESTAMP
              || source == SqlTypeName.TIME
                  && java.util.Set.of("HOUR", "MINUTE", "SECOND").contains(unit)));
    }
    if (("FLOOR".equals(name) || "CEIL".equals(name) || "CEILING".equals(name))
        && call.getOperands().size() == 2) {
      return true;
    }
    boolean temporalOperand =
        call.getOperands().stream().anyMatch(operand -> temporalTypeCode(operand.getType()) >= 0);
    switch (call.getKind()) {
      case CAST:
        return temporalOperand || temporalTypeCode(call.getType()) >= 0;
      case EQUALS:
      case NOT_EQUALS:
      case LESS_THAN:
      case LESS_THAN_OR_EQUAL:
      case GREATER_THAN:
      case GREATER_THAN_OR_EQUAL:
        return temporalOperand && !nativeDateComparison(call);
      case IS_DISTINCT_FROM:
      case IS_NOT_DISTINCT_FROM:
        return temporalOperand;
      case PLUS:
      case MINUS:
      case TIMES:
      case DIVIDE:
      case MOD:
      case MINUS_PREFIX:
        return temporalOperand;
      default:
        return "DATETIME_PLUS".equals(name) || "-".equals(name) && temporalOperand;
    }
  }

  private static boolean nativeDateComparison(RexCall call) {
    return call.getOperands().size() == 2
        && call.getOperands().stream().allMatch(operand ->
            operand.getType().getSqlTypeName() == SqlTypeName.DATE
                && (operand instanceof RexInputRef || operand instanceof RexLiteral));
  }

  private boolean nativeMixedExactIf(RexCall call) {
    return call.getType().getSqlTypeName() == SqlTypeName.DECIMAL
        && call.getOperands().size() == 3
        && (call.getType().getPrecision() > 18 || nativeCompactMixedExactIf(call))
        // The decimal selector evaluates both arguments before choosing the value.
        && call.getOperands().subList(1, 3).stream().noneMatch(this::requiresRowShortCircuit)
        && call.getOperands().subList(1, 3).stream()
            .anyMatch(
                branch ->
                    !org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(
                        branch.getType(), call.getType()))
        && call.getOperands().subList(1, 3).stream()
            .allMatch(branch -> SqlTypeFamily.INTEGER.contains(branch.getType())
                ? nativeIntegralOperand(branch)
                : nativeDecimalFormattingArithmetic(branch, true));
  }

  private static boolean nativeCompactMixedExactIf(RexCall call) {
    RexNode left = call.getOperands().get(1);
    RexNode right = call.getOperands().get(2);
    if (!(left instanceof RexInputRef) || !(right instanceof RexInputRef)) return false;
    RelDataType decimal = left.getType();
    RelDataType integer = right.getType();
    if (SqlTypeFamily.INTEGER.contains(decimal)) {
      integer = decimal;
      decimal = right.getType();
    }
    RelDataType result = call.getType();
    int resultIntegerDigits = result.getPrecision() - result.getScale();
    return SqlTypeFamily.INTEGER.contains(integer)
        && integer.getSqlTypeName() != SqlTypeName.BIGINT
        && decimal.getSqlTypeName() == SqlTypeName.DECIMAL
        && result.getScale() >= decimal.getScale()
        && resultIntegerDigits >= integer.getPrecision()
        && resultIntegerDigits >= decimal.getPrecision() - decimal.getScale();
  }

  private boolean emitDecimalCoercion(RexNode operand, RelDataType result) {
    if (!org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(operand.getType(), result)) {
      add(KIND_CAST_DECIMAL, result.getPrecision() * 100 + result.getScale(), 1);
    }
    return emit(operand);
  }

  private static boolean nativeTemporalExtremum(RexCall call) {
    String name = call.getOperator().getName();
    SqlTypeName result = call.getType().getSqlTypeName();
    return ("GREATEST".equalsIgnoreCase(name) || "LEAST".equalsIgnoreCase(name))
        && java.util.Set.of(
                SqlTypeName.DATE,
                SqlTypeName.TIME,
                SqlTypeName.TIMESTAMP,
                SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
            .contains(result)
        && call.getOperands().size() >= 2
        && call.getOperands().stream()
            .allMatch(
                operand ->
                    org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(
                        operand.getType(), call.getType()));
  }

  private String calendarZoneOffsets() {
    if (!calendarZoneResolved) {
      calendarZoneOffsets = NativeUnixTimeFormat.encodeCalendarOffsets(sessionZoneId);
      calendarZoneResolved = true;
    }
    return calendarZoneOffsets;
  }

  private String nativeZonedRound(RexCall call) {
    if (call.getKind() != SqlKind.FLOOR && call.getKind() != SqlKind.CEIL) return null;
    if (call.getOperands().size() != 2 || !(call.getOperands().get(1) instanceof RexLiteral)
        || call.getOperands().get(0).getType().getSqlTypeName()
            != SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) return null;
    String unit = String.valueOf(((RexLiteral) call.getOperands().get(1)).getValue());
    switch (unit) {
      case "MILLISECOND":
      case "SECOND":
      case "MINUTE":
        if (!tech.streamfusion.compat.FlinkCompat.supportsSubHourLtzRounding()) return null;
        break;
      case "HOUR":
      case "DAY":
      case "WEEK":
      case "MONTH":
      case "QUARTER":
      case "YEAR":
      case "DECADE":
      case "CENTURY":
      case "MILLENNIUM":
        break;
      default:
        return null;
    }
    String history = calendarZoneOffsets();
    return history == null ? null : call.getKind() + "|" + unit + "|" + history;
  }

  private String nativeZonedExtract(RexCall call) {
    if (call.getKind() != SqlKind.EXTRACT
        || call.getOperands().size() != 2
        || !(call.getOperands().get(0) instanceof RexLiteral)
        || call.getOperands().get(1).getType().getSqlTypeName()
            != SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) return null;
    String unit = String.valueOf(((RexLiteral) call.getOperands().get(0)).getValue());
    if (!java.util.Set.of(
            "YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND", "QUARTER", "WEEK", "DOY", "DOW")
        .contains(unit)) return null;
    String history = calendarZoneOffsets();
    return history == null ? null : unit + "|" + history;
  }

  private static int nativeIntervalArithmetic(RexCall call) {
    if (call.getOperands().size() != 2
        || !(call.getKind() == SqlKind.PLUS
            || call.getKind() == SqlKind.MINUS
            || "DATETIME_PLUS".equals(call.getOperator().getName()))) return 0;
    SqlTypeName input = call.getOperands().get(0).getType().getSqlTypeName();
    RelDataType interval = call.getOperands().get(1).getType();
    boolean months = interval.getSqlTypeName().getFamily() == SqlTypeFamily.INTERVAL_YEAR_MONTH;
    if (!months && interval.getSqlTypeName().getFamily() != SqlTypeFamily.INTERVAL_DAY_TIME)
      return 0;
    if (input == SqlTypeName.TIMESTAMP || input == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
      return months ? ScalarOp.TIMESTAMP_ARITHMETIC_MONTHS : ScalarOp.TIMESTAMP_ARITHMETIC_MILLIS;
    if (input == SqlTypeName.DATE) {
      if (months) return ScalarOp.DATE_ARITHMETIC_MONTHS;
      if (call.getType().getSqlTypeName() == SqlTypeName.TIMESTAMP) return ScalarOp.TIMESTAMP_ARITHMETIC_MILLIS;
      if (!(call.getOperands().get(1) instanceof RexLiteral)) return 0;
      BigDecimal value = ((RexLiteral) call.getOperands().get(1)).getValueAs(BigDecimal.class);
      if (value == null
          || value
                  .abs()
                  .compareTo(
                      BigDecimal.valueOf(Integer.MAX_VALUE).multiply(BigDecimal.valueOf(86400000)))
              > 0) return 0;
      return ScalarOp.DATE_ARITHMETIC_MILLIS;
    }
    return input == SqlTypeName.TIME && !months ? ScalarOp.TIME_ARITHMETIC_MILLIS : 0;
  }

  private boolean isNativeCalendarRound(RexCall call) {
    if (call.getKind() != SqlKind.FLOOR && call.getKind() != SqlKind.CEIL) return false;
    if (call.getOperands().size() != 2 || !(call.getOperands().get(1) instanceof RexLiteral))
      return false;
    SqlTypeName input = call.getOperands().get(0).getType().getSqlTypeName();
    boolean utcLtz = nativeUtcRoundOperand(call);
    return (input == SqlTypeName.DATE || input == SqlTypeName.TIMESTAMP || utcLtz)
        && java.util.Set.of("MONTH", "YEAR")
            .contains(String.valueOf(((RexLiteral) call.getOperands().get(1)).getValue()));
  }

  private static int nativeDecimalEpochTimestamp(RexCall call) {
    if (!tech.streamfusion.compat.FlinkCompat.isBuiltinEpochTimestamp(call.getOperator())
        || call.getOperands().isEmpty()
        || call.getOperands().get(0).getType().getSqlTypeName() != SqlTypeName.DECIMAL
        || !(nativeDecimalUnaryOperand(call.getOperands().get(0),
                org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.ABS)
            || nativeDecimalUnaryOperand(call.getOperands().get(0),
                org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.UNARY_MINUS)))
        return 0;
    BigDecimal precision = nativeEpochPrecision(call);
    if (precision == null) return 0;
    if (precision.compareTo(BigDecimal.valueOf(3)) == 0) return ScalarOp.DECIMAL_EPOCH_MILLIS;
    return precision.signum() == 0 ? ScalarOp.DECIMAL_EPOCH_SECONDS : 0;
  }

  private static int nativeEpochTimestamp(RexCall call) {
    if (!tech.streamfusion.compat.FlinkCompat.isBuiltinEpochTimestamp(call.getOperator())
        || call.getOperands().isEmpty()
        || !SqlTypeFamily.INTEGER.contains(call.getOperands().get(0).getType())) return 0;
    BigDecimal precision = nativeEpochPrecision(call);
    if (precision == null) return 0;
    if (precision.compareTo(BigDecimal.valueOf(3)) == 0) return ScalarOp.UNNEST_EPOCH_MILLIS;
    return precision.signum() == 0 ? ScalarOp.UNNEST_EPOCH_SECONDS : 0;
  }

  private static BigDecimal nativeEpochPrecision(RexCall call) {
    if (call.getOperands().size() == 1) return BigDecimal.valueOf(3);
    return call.getOperands().size() == 2 && call.getOperands().get(1) instanceof RexLiteral
        ? ((RexLiteral) call.getOperands().get(1)).getValueAs(BigDecimal.class) : null;
  }

  private static boolean nativeRuntimeEpochTimestamp(RexCall call) {
    return "TO_TIMESTAMP_LTZ".equals(call.getOperator().getName())
        && call.getOperands().size() == 2
        && SqlTypeFamily.INTEGER.contains(call.getOperands().get(0).getType())
        && nativeIntegralOperand(call.getOperands().get(0))
        && call.getOperands().get(1) instanceof RexCall
        && nativeBoundedIntegralCase(call.getOperands().get(1), value -> value == 0 || value == 3);
  }

  private boolean nativeUtcRoundOperand(RexCall call) {
    RexNode operand = call.getOperands().get(0);
    return operand.getType().getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
        && sessionZoneId != null
        && java.time.ZoneId.of(sessionZoneId).normalized().equals(java.time.ZoneOffset.UTC)
        && (operand instanceof RexInputRef
            || operand instanceof RexLiteral
            || !unnestOperand && (nativeTotalEpochTimestamp(operand)
                || nativeTotalDecimalEpochTimestamp(operand)));
  }

  private String nativeLtzDateFormatPattern(RexCall call) {
    if (unnestOperand || call.getOperator() != FlinkSqlOperatorTable.DATE_FORMAT
        || call.getOperands().size() != 2 || sessionZoneId == null
        || NativeConfig.allowsIncompatible("DATE_FORMAT")) {
      return null;
    }
    RexNode timestamp = call.getOperands().get(0);
    if (timestamp.getType().getSqlTypeName() != SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
        || !(timestamp instanceof RexInputRef || nativeTotalEpochTimestamp(timestamp)
            || nativeTotalDecimalEpochTimestamp(timestamp))
        || !(call.getOperands().get(1) instanceof RexLiteral)) {
      return null;
    }
    return toNumericDateFormat(((RexLiteral) call.getOperands().get(1)).getValueAs(String.class));
  }

  private static boolean nativeTotalEpochTimestamp(RexNode node) {
    if (!(node instanceof RexCall)) return false;
    RexCall call = (RexCall) node;
    return tech.streamfusion.compat.FlinkCompat.isBuiltinEpochTimestamp(call.getOperator())
        && (nativeEpochTimestamp(call) != 0
                && nativeIntegralOperand(call.getOperands().get(0))
            || nativeRuntimeEpochTimestamp(call));
  }

  private static boolean nativeTotalDecimalEpochTimestamp(RexNode node) {
    return node instanceof RexCall && nativeDecimalEpochTimestamp((RexCall) node) != 0;
  }

  private boolean isNativeUnnestTemporalCast(RexCall call) {
    return call.getKind() == SqlKind.CAST
        && call.getOperator()
            != org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRY_CAST
        && call.getOperands().size() == 1
        && call.getOperands().get(0).getType().getSqlTypeName()
            == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
        && sessionZoneId != null
        && (call.getType().getSqlTypeName() == SqlTypeName.DATE
            || call.getType().getSqlTypeName() == SqlTypeName.TIME);
  }

  private boolean emitUnnestZoneOffset(RexNode timestamp) {
    var function = new tech.streamfusion.operator.UnnestTimeZoneOffsetFunction(sessionZoneId);
    Method eval;
    try {
      eval = function.getClass().getMethod("eval", Long.class);
    } catch (ReflectiveOperationException unavailable) {
      return reject("UNNEST time-zone offset unavailable: " + unavailable.getMessage());
    }
    int index =
        addUdf(
            tech.streamfusion.operator.NativeUdf.Descriptor.forFunction(
                function,
                eval,
                new int[] {tech.streamfusion.operator.NativeUdf.TYPE_LONG},
                tech.streamfusion.operator.NativeUdf.TYPE_INT));
    add(KIND_UDF, writer.longCount(), 1);
    writer.appendLong((long) index);
    writer.appendLong((long) tech.streamfusion.operator.NativeUdf.TYPE_INT);
    jvmFunctionCalls.add("SESSION_TIME_ZONE_OFFSET");
    add(KIND_CALL, WatermarkExpression.TIMESTAMP_MILLIS, 1);
    return emit(timestamp);
  }

  private boolean emitBooleanCharacterCast(RexCall call, boolean lowercase) {
    return ScalarCastRules.emitBooleanText(call, lowercase, castContext);
  }

  private boolean emitPrimitiveStringExtremum(RexCall call, int opcode) {
    if (legacyCastBehaviour == null || !call.getOperands().stream()
        .allMatch(operand -> operand instanceof RexCall
                && nativePrimitiveBooleanText((RexCall) operand)
            || primitiveBooleanTextLiteral(operand, legacyCastBehaviour) != null)) {
      return emitBuiltinCall(call, opcode);
    }
    // Both Boolean spellings order false before true. Select before allocating their text.
    add(KIND_CALL, ScalarOp.BOOLEAN_TO_LOWERCASE_STRING, 3);
    add(KIND_CALL, opcode, call.getOperands().size());
    for (RexNode operand : call.getOperands()) {
      if (operand instanceof RexCall) {
        if (!emit(((RexCall) operand).getOperands().get(0))) return false;
      } else {
        add(KIND_LIT_BOOL, writer.longCount(), 0);
        writer.appendLong(primitiveBooleanTextLiteral(operand, legacyCastBehaviour) ? 1L : 0L);
      }
    }
    add(KIND_LIT_BOOL, writer.longCount(), 0);
    writer.appendLong(legacyCastBehaviour ? 1L : 0L);
    add(KIND_LIT_INT, writer.longCount(), 0);
    writer.appendLong((long) Integer.MAX_VALUE);
    return true;
  }

  private boolean emitNumericClassification(RexCall call, int opcode, boolean integralResult) {
    RexNode operand = call.getOperands().get(0);
    if (operand instanceof RexCall
        && SqlTypeFamily.INTEGER.contains(operand.getType())
        && nativeIntegralOperand(operand)) {
      // This predicate is type-based, and the verified integer tree cannot fail or mutate state.
      add(KIND_LIT_BOOL, writer.longCount(), 0);
      writer.appendLong(integralResult ? 1L : 0L);
      return true;
    }
    return emitBuiltinCall(call, opcode);
  }

  private boolean emitBoundedIntegralPosition(RexNode node) {
    if (!(node instanceof RexCall)) return emit(node);
    var call = (RexCall) node;
    if (call.getKind() != SqlKind.CASE) {
      boolean greatest = isBuiltinDefinition(
          call, org.apache.flink.table.functions.BuiltInFunctionDefinitions.GREATEST);
      boolean least = isBuiltinDefinition(
          call, org.apache.flink.table.functions.BuiltInFunctionDefinitions.LEAST);
      if (!greatest && !least) return emit(node);
      add(KIND_CALL, greatest ? ScalarOp.GREATEST : ScalarOp.LEAST, call.getOperands().size());
      for (RexNode operand : call.getOperands()) {
        if (!emitBoundedIntegralPosition(operand)) return false;
      }
      return true;
    }
    add(KIND_CALL, ScalarOp.ROUND_POSITION, call.getOperands().size());
    for (int i = 0; i < call.getOperands().size() - 1; i += 2) {
      if (!emit(call.getOperands().get(i))
          || !emitBoundedIntegralPosition(call.getOperands().get(i + 1))) return false;
    }
    return emitBoundedIntegralPosition(call.getOperands().get(call.getOperands().size() - 1));
  }

  private boolean validateDecimalRoundingBoundary(RexNode node) {
    if (!containsMetadataDependentDecimalRounding(node)) return true;
    String operation =
        containsRuntimeDecimalRounding(node)
            ? "DECIMAL ROUND/TRUNCATE runtime scale"
            : "DECIMAL FLOOR/CEIL";
    SqlTypeName type = node.getType().getSqlTypeName();
    if (type == SqlTypeName.ARRAY
        || type == SqlTypeName.MAP
        || type == SqlTypeName.MULTISET
        || type == SqlTypeName.ROW) {
      return reject(operation + " requires a verified scalar consumer");
    }
    if (unnormalizedDecimalRounding(node)) {
      return reject(operation + " result retains value-dependent precision/scale at the boundary");
    }
    return true;
  }

  private long nativeRoundingWidth(RexCall call) {
    String name = call.getOperator().getName();
    Object unitCandidate;
    if (!("FLOOR".equals(name) || "CEIL".equals(name) || "CEILING".equals(name))
        || call.getOperands().size() != 2
        || !((unitCandidate = call.getOperands().get(1)) instanceof RexLiteral)) {
      return -1;
    }
    RexNode operand = call.getOperands().get(0);
    boolean utcLtz = nativeUtcRoundOperand(call);
    if (operand.getType().getSqlTypeName() != SqlTypeName.TIMESTAMP && !utcLtz) return -1;
    RexLiteral unit = ((RexLiteral) unitCandidate);
    if (utcLtz && !tech.streamfusion.compat.FlinkCompat.supportsSubHourLtzRounding()
        && !java.util.Set.of("DAY", "HOUR").contains(String.valueOf(unit.getValue()))) return -1;

    switch (String.valueOf(unit.getValue())) {
      case "DAY":
        return 86_400_000L;
      case "HOUR":
        return 3_600_000L;
      case "MINUTE":
        return 60_000L;
      case "SECOND":
        return 1_000L;
      case "MILLISECOND":
        return 1L;
      default:
        return -1L;
    }
  }

  private boolean emitExactDoubleTruncate(RexCall call) {
    return emitHostExpression(call, false);
  }

  private boolean emitHostExpression(RexCall call, boolean fuseConsumers) {
    return emitHostExpression(call, fuseConsumers, true);
  }

  private boolean emitHostExpression(RexCall call, boolean fuseConsumers, boolean tryFusion) {
    boolean decimalProjectionDefaults = requiresDecimalCastFusion(call)
        || call == projectionRoot && requiresDecimalProjectionDefaults(call);
    NativeStringFusion fusion =
        tryFusion && !decimalProjectionDefaults ? NativeStringFusion.match(call) : null;
    if (fusion != null) {
      if (fusion.isNativeLiteralComparison()) {
        if (!validateHostStringInputs(call)) return false;
        nativeFunctionCalls.add(fusion.producerName());
        add(ExpressionKind.STRING_FUSION.code(), fusion.operation, fusion.operands.size());
        for (RexNode operand : fusion.operands) if (!emit(operand)) return false;
        return true;
      }
      return emitCertifiedBuiltin(call, fusion.operation, fusion);
    }
    fuseConsumers |= needsExactScalarFunction(call);
    if (!validateHostStringInputs(call)) return false;
    if (fuseConsumers && !validateGeneratedExpression(call)) return false;
    List<RexNode> arguments = new ArrayList<>();
    List<org.apache.flink.table.types.logical.LogicalType> types = new ArrayList<>();
    List<Integer> codes = new ArrayList<>();
    int armMath = certifiedArmMath(call);
    RexNode expression;
    try {
      if (armMath == 0) {
        expression = hostExpressionArguments(call, arguments, types, codes, fuseConsumers);
      } else {
        List<RexNode> operands = new ArrayList<>();
        for (RexNode operand : call.getOperands()) {
          operands.add(hostExpressionInput(operand, arguments, types, codes));
        }
        expression = call.clone(call.getType(), operands);
      }
    } catch (IllegalArgumentException e) {
      return reject(e.getMessage());
    }
    captureFunctions(expression, jvmFunctionCalls);
    int returnCode = hostCastTypeCode(call.getType());
    boolean binaryStringResult =
        SqlTypeFamily.CHARACTER.contains(call.getType())
            && JsonStringIdentity.containsBinaryString(call);
    if (binaryStringResult) {
      if (call != projectionRoot) {
        return reject("binary-backed STRING requires a final scalar projection");
      }
      // Flink strings may contain arbitrary bytes, which Arrow Utf8 must never carry.
      returnCode = tech.streamfusion.operator.NativeUdf.TYPE_BINARY;
      binaryStringProjections.add(projectionRoots.size() - 1);
    }
    if (returnCode < 0) {
      return reject("unsupported generated-expression result type " + call.getType());
    }
    if (arguments.isEmpty()) {
      types.add(new org.apache.flink.table.types.logical.IntType());
      codes.add(tech.streamfusion.operator.NativeUdf.TYPE_INT);
    }
    int rawJson = certifiedRawJsonConstructor(call, arguments);
    boolean originalStrings =
        fuseConsumers
            && (rawJson != 0 || containsCacheSensitiveString(call)
                || JsonStringIdentity.containsSensitiveString(call)
                || containsModernBoundedBinaryCharacterCast(call))
            && codes.contains(tech.streamfusion.operator.NativeUdf.TYPE_STRING);
    if (originalStrings) {
      codes.replaceAll(
          code ->
              code == tech.streamfusion.operator.NativeUdf.TYPE_STRING
                  ? tech.streamfusion.operator.NativeUdf.TYPE_INTERNAL
                  : code);
    }
    FlinkExpressionFunction function;
    Method eval;
    try {
      var argumentTypes = types.toArray(org.apache.flink.table.types.logical.LogicalType[]::new);
      if (expression instanceof RexCall && isExactDoubleTruncate(((RexCall) expression))) {
        function = FlinkExpressionGenerator.doubleTruncate(
            ((RexCall) expression), argumentTypes, temporalConfig, expressionClassLoader);
      } else if (decimalProjectionDefaults && call == projectionRoot) {
        function = FlinkExpressionGenerator.generateProjection(
            expression, argumentTypes, temporalConfig, expressionClassLoader, binaryStringResult);
      } else {
        function = FlinkExpressionGenerator.generate(
            expression, argumentTypes, temporalConfig, expressionClassLoader, binaryStringResult);
      }
      eval = FlinkExpressionFunction.class.getMethod("eval", Object[].class);
    } catch (Exception e) {
      return reject("host expression cannot be generated: " + e.getMessage());
    }
    for (org.apache.flink.table.functions.ScalarFunction dependency : function.functions()) {
      if (!claimUdfEvaluation(dependency)) return false;
    }
    int halfPower = exactHalfPower(call, arguments);
    int certified = armMath != 0 ? armMath : rawJson;
    boolean localJsonValue = directRuntimeJsonValue(call);
    boolean localJsonQuery = directRuntimeJsonQuery(call);
    if ((localJsonValue || localJsonQuery) && arguments.equals(call.getOperands().subList(0, 2))
        && tech.streamfusion.operator.NativeJsonRuntime.available()) {
      runtimeJsonReader = true;
      if (localJsonQuery) {
        certified = CertifiedOp.JSON_QUERY_RUNTIME_PATH;
      } else {
        certified = tech.streamfusion.compat.JsonRuntimeCompat.LEGACY_SQL_JSON
            ? CertifiedOp.JSON_VALUE_RUNTIME_PATH_LEGACY : CertifiedOp.JSON_VALUE_RUNTIME_PATH;
      }
    }
    if (certified != 0 || halfPower != 0) nativeFunctionCalls.add(call.getOperator().getName());
    int[] inputCodes = codes.stream().mapToInt(Integer::intValue).toArray();
    var descriptor = armMath != 0
        ? tech.streamfusion.operator.NativeUdf.Descriptor.forArmMathFallback(function, eval, inputCodes, returnCode)
        : halfPower != 0
            ? tech.streamfusion.operator.NativeUdf.Descriptor.forHalfPowerFallback(function, eval, inputCodes, returnCode)
            : tech.streamfusion.operator.NativeUdf.Descriptor.forFunction(function, eval, inputCodes, returnCode);
    int localIndex = addUdf(descriptor);
    RexCall decimalRoundText = call == projectionRoot
        ? FlinkExpressionGenerator.decimalRoundingTextCall(expression) : null;
    RexCall decimalRoundCast = call == projectionRoot
        ? FlinkExpressionGenerator.decimalRuntimeRoundCast(expression) : null;
    RexCall decimalRound = decimalRoundText != null ? decimalRoundText : decimalRoundCast;
    jvmExpressionDetails.add(call + " -> " + call.getType());
    boolean numericCast =
        Boolean.TRUE.equals(legacyCastBehaviour)
            && expression instanceof RexCall
            && expression.getKind() == SqlKind.CAST
            && ((RexCall) expression).getOperands().get(0) instanceof RexInputRef
            && isLegacyNumericCast(
                ((RexCall) expression).getOperands().get(0).getType(), call.getType());
    int kind = halfPower != 0 || certified != 0 || originalStrings ? KIND_CERTIFIED_BUILTIN : KIND_UDF;
    if (decimalRoundText != null) {
      kind = KIND_DECIMAL_ROUND_TEXT;
    } else if (decimalRoundCast != null) {
      kind = KIND_DECIMAL_RUNTIME_ROUND_CAST;
    } else if (numericCast) {
      kind = KIND_NUMERIC_CAST;
    }
    add(kind, writer.longCount(), Math.max(1, arguments.size()));
    writer.appendLong((long) localIndex);
    writer.appendLong((long) returnCode);
    if (decimalRound != null) {
      if (decimalRoundCast != null) nativeFunctionCalls.add(decimalRound.getOperator().getName());
      writer.appendLong(
          decimalRound.getOperator()
                  == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRUNCATE
              ? 1L
              : 0L);
    } else if (halfPower != 0) {
      writer.appendLong(halfPower);
    } else if (certified != 0) {
      writer.appendLong(certified);
    } else if (!numericCast && originalStrings) {
      // Operation zero retains the exact evaluator and original string caches without a Rust shortcut.
      writer.appendLong(0L);
    }
    if (arguments.isEmpty()) {
      add(KIND_LIT_INT, writer.longCount(), 0);
      writer.appendLong(0L);
    }
    for (RexNode argument : arguments) {
      if (!emit(argument)) {
        return false;
      }
    }
    return true;
  }

  private static int certifiedArmMath(RexCall call) {
    // Compute only total IEEE arithmetic here. Its verified DOUBLE result can
    // feed the worker kernel or the released evaluator for the same overload.
    List<RexNode> arguments = call.getOperands();
    if (call.getType().getSqlTypeName() != SqlTypeName.DOUBLE
        || !arguments.stream().allMatch(arg -> arg instanceof RexInputRef
            && (arg.getType().getSqlTypeName() == SqlTypeName.DOUBLE
                || SqlTypeFamily.EXACT_NUMERIC.contains(arg.getType()))
            || arg instanceof RexCall && arg.getType().getSqlTypeName() == SqlTypeName.DOUBLE
                && nativeFloatingPredicateOperand(arg))
        || NativeConfig.allowsIncompatible(call.getOperator().getName())) return 0;
    if (call.getOperator() == FlinkSqlOperatorTable.EXP && arguments.size() == 1)
      return CertifiedOp.ARM_EXP;
    if (call.getOperator() == FlinkSqlOperatorTable.TAN && arguments.size() == 1)
      return CertifiedOp.ARM_TAN;
    if ((call.getOperator() == FlinkSqlOperatorTable.SIN
        || call.getOperator() == SqlStdOperatorTable.SIN) && arguments.size() == 1)
      return CertifiedOp.ARM_SIN;
    if ((call.getOperator() == FlinkSqlOperatorTable.COS
        || call.getOperator() == SqlStdOperatorTable.COS) && arguments.size() == 1)
      return CertifiedOp.ARM_COS;
    if (call.getOperator() == FlinkSqlOperatorTable.COT && arguments.size() == 1)
      return CertifiedOp.ARM_COT;
    if (call.getOperator() == SqlStdOperatorTable.POWER && arguments.size() == 2)
      return CertifiedOp.ARM_POWER;
    if ((call.getOperator() == FlinkSqlOperatorTable.LN || call.getOperator() == FlinkSqlOperatorTable.LOG)
        && arguments.size() == 1) return CertifiedOp.ARM_LN;
    if (call.getOperator() == FlinkSqlOperatorTable.LOG10 && arguments.size() == 1)
      return CertifiedOp.ARM_LOG10;
    if (call.getOperator() == FlinkSqlOperatorTable.LOG2 && arguments.size() == 1)
      return CertifiedOp.ARM_LOG2;
    if (call.getOperator() == FlinkSqlOperatorTable.LOG && arguments.size() == 2)
      return CertifiedOp.ARM_LOG;
    return 0;
  }

  private static boolean isJvmKind(int kind) {
    return kind == KIND_UDF
        || kind == ExpressionKind.RUST_SCALAR_UDF.code()
        || kind == KIND_ROW_UDF
        || kind == ExpressionKind.CERTIFIED_ROW_BUILTIN.code()
        || kind == KIND_DECIMAL_ROUND_TEXT
        || kind == KIND_DECIMAL_RUNTIME_ROUND_CAST
        || kind == KIND_NUMERIC_CAST
        || kind == KIND_CERTIFIED_BUILTIN;
  }

  private int certifiedBuiltin(RexCall call) {
    if (certifiedPrintf(call)) return CertifiedOp.PRINTF;
    if (call.getOperands().stream()
        .anyMatch(arg -> !(arg instanceof RexInputRef) && !(arg instanceof RexLiteral))) return 0;
    if (call.getOperands().stream()
        .filter(RexLiteral.class::isInstance)
        .map(RexLiteral.class::cast)
        .filter(ExpressionTypeSemantics::isCharacter)
        .anyMatch(
            literal ->
                !literal.isNull()
                    && literal
                        .getValueAs(String.class)
                        .chars()
                        .anyMatch(c -> c >= 0xd800 && c <= 0xdfff))) return 0;
    int temporalCast = certifiedTemporalCast(call);
    if (temporalCast != 0) return temporalCast;
    int trim = isDynamicTrim(call) ? explicitTrimDirection(call) : 0;
    if (trim != 0) return trim;
    if (call.getKind() == SqlKind.LIKE && call.getOperands().size() == 3) return CertifiedOp.LIKE_WITH_ESCAPE;
    if (call.getKind() == SqlKind.SIMILAR) return CertifiedOp.SIMILAR;
    var operands = call.getOperands();
    if (call.getOperator() == FlinkSqlOperatorTable.FROM_UNIXTIME && operands.size() == 2
        && SqlTypeFamily.INTEGER.contains(operands.get(0).getType())
        && isCharacter(operands.get(1)) && sessionZoneId != null) {
      var zone = java.util.TimeZone.getTimeZone(java.time.ZoneId.of(sessionZoneId));
      var normalized = zone.toZoneId().normalized();
      if (normalized instanceof java.time.ZoneOffset) {
        int offsetSeconds = ((java.time.ZoneOffset) normalized).getTotalSeconds();
        if (offsetSeconds % 60 == 0) {
          return CertifiedOp.FROM_UNIXTIME_RUNTIME_NUMERIC | offsetSeconds / 60 << 16;
        }
      }
    }
    if (call.getOperator() == FlinkSqlOperatorTable.DATE_FORMAT
        && operands.size() == 2 && operands.get(0).getType().getSqlTypeName() == SqlTypeName.TIMESTAMP
        && operands.get(1) instanceof RexInputRef) {
      return CertifiedOp.DATE_FORMAT_RUNTIME_NUMERIC;
    }
    if (!operands.isEmpty() && operands.stream().allMatch(ExpressionTypeSemantics::isCharacter)) {
      if (call.getOperator() == FlinkSqlOperatorTable.TO_DATE && operands.size() == 2)
        return CertifiedOp.TO_DATE_FORMATTED;
      if (call.getOperator() == FlinkSqlOperatorTable.CONVERT_TZ && operands.size() == 3)
        return CertifiedOp.CONVERT_TZ_FIXED;
      if (call.getOperator() == FlinkSqlOperatorTable.UNIX_TIMESTAMP && operands.size() <= 2
          && sessionZoneId != null
          && java.time.ZoneId.of(sessionZoneId).normalized().equals(java.time.ZoneOffset.UTC))
        return CertifiedOp.UNIX_TIMESTAMP_TEXT_UTC;

      if (call.getOperator() == FlinkSqlOperatorTable.TO_TIMESTAMP && operands.size() <= 2)
        return CertifiedOp.TO_TIMESTAMP_TEXT;
      if (tech.streamfusion.compat.FlinkCompat.isBuiltinEpochTimestamp(call.getOperator())
          && operands.size() <= 3)
        return CertifiedOp.TO_TIMESTAMP_LTZ_TEXT;
    }
    switch (call.getOperator().getName().toUpperCase(Locale.ROOT)) {
      case "REGEXP":
        return CertifiedOp.REGEXP;
      case "REGEXP_REPLACE":
        return CertifiedOp.REGEXP_REPLACE;
      case "REGEXP_EXTRACT":
        return NativeConfig.allowsIncompatible("REGEXP_EXTRACT") ? 0 : CertifiedOp.REGEXP_EXTRACT;
      case "REGEXP_COUNT":
        return CertifiedOp.REGEXP_COUNT;
      case "REGEXP_INSTR":
        return CertifiedOp.REGEXP_INSTR;
      case "REGEXP_SUBSTR":
        return CertifiedOp.REGEXP_SUBSTR;
      case "PARSE_URL":
        return CertifiedOp.PARSE_URL;
      case "SHA2":
        return literalSha2Op(call) < 0
                && call.getOperands().size() == 2
                && isCharacter(call.getOperands().get(0))
                && call.getOperands().get(1).getType().getSqlTypeName() == SqlTypeName.INTEGER
            ? CertifiedOp.SHA2_RUNTIME
            : 0;
      case "SPLIT_INDEX":
        return call.getOperands().size() == 3
                && isCharacter(call.getOperands().get(0))
                && call.getOperands().get(1).getType().getSqlTypeName() == SqlTypeName.INTEGER
                && call.getOperands().get(2).getType().getSqlTypeName() == SqlTypeName.INTEGER
            ? CertifiedOp.SPLIT_INDEX_INTEGER
            : 0;
      default:
        return 0;
    }
  }

  private int certifiedTemporalCast(RexCall call) {
    if (unnestOperand || call.getOperands().size() != 1
        || call.getKind() != SqlKind.CAST && call.getOperator() != FlinkSqlOperatorTable.TRY_CAST) {
      return 0;
    }
    var source = call.getOperands().get(0).getType();
    var target = call.getType();
    boolean utc = sessionZoneId != null
        && java.time.ZoneId.of(sessionZoneId).normalized().equals(java.time.ZoneOffset.UTC);
    switch (target.getSqlTypeName()) {
      case DATE:
      case TIME:
      case TIMESTAMP:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        if (!SqlTypeFamily.CHARACTER.contains(source)
            || target.getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE && !utc) return 0;
        int precision = Math.max(target.getPrecision(), 0);
        return precision <= 9 ? CertifiedOp.PARSE_TEMPORAL_CAST | precision << 16 : 0;
      case VARCHAR:
        if (target.getPrecision() != Integer.MAX_VALUE
            || source.getSqlTypeName() != SqlTypeName.TIMESTAMP
                && (source.getSqlTypeName() != SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE || !utc)
            || source.getPrecision() < 0 || source.getPrecision() > 9) return 0;
        return CertifiedOp.FORMAT_TIMESTAMP_CAST | source.getPrecision() << 16
            | (tech.streamfusion.compat.FlinkCompat.TIMESTAMP_CAST_PRESERVES_SIGNIFICANT_FRACTIONS
                ? 1 << 20 : 0);
      default:
        return 0;
    }
  }

  private static boolean isJdkCaseConversion(RexCall call) {
    return (call.getOperator() == SqlStdOperatorTable.UPPER
            || call.getOperator() == SqlStdOperatorTable.LOWER)
        && call.getOperands().size() == 1
        && !NativeConfig.allowsIncompatible(call.getOperator().getName());
  }

  static boolean isRepresentedCase(RexCall call) {
    return isJdkCaseConversion(call) && NativeStringFusion.textOperand(call.getOperands().get(0));
  }

  private static boolean isCaseOverStringChoice(RexCall call) {
    if (!isJdkCaseConversion(call) || !(call.getOperands().get(0) instanceof RexCall)) return false;
    var choice = (RexCall) call.getOperands().get(0);
    if (choice.getKind() != SqlKind.CASE || choice.getOperands().size() != 3) return false;
    return choice.getOperands().subList(1, 3).stream().allMatch(value ->
        isCharacter(value) && (value instanceof RexInputRef || value instanceof RexLiteral));
  }

  private boolean emitCaseOverStringChoice(RexCall call) {
    var arguments = ((RexCall) call.getOperands().get(0)).getOperands();
    nativeFunctionCalls.add(call.getOperator().getName());
    add(ExpressionKind.REPRESENTED_STRING_CASE_SELECT.code(),
        call.getOperator() == SqlStdOperatorTable.UPPER ? -1 : -2, arguments.size());
    return emit(arguments.get(0)) && emit(arguments.get(1)) && emit(arguments.get(2));
  }

  static boolean isRepresentedString(RexNode node) {
    if (!(node instanceof RexCall)) return false;
    var call = (RexCall) node;
    return FlinkCompat.scalarFunction(call.getOperator()) == null
        && (isRepresentedCase(call) || NativeStringFusion.representedEdit(call) >= 0);
  }

  private boolean emitRepresentedString(RexCall call) {
    nativeFunctionCalls.add(call.getOperator().getName().toUpperCase(Locale.ROOT));
    if (isRepresentedCase(call)) {
      RexNode source = call.getOperands().get(0);
      var decoded = source instanceof RexInputRef
          ? decodedStringInputs.get(((RexInputRef) source).getIndex()) : null;
      add(ExpressionKind.REPRESENTED_STRING_CASE.code(),
          call.getOperator() == SqlStdOperatorTable.UPPER ? -1 : -2, decoded == null ? 1 : 2);
      if (!emitStringOperand(source)) return false;
      if (decoded != null) emitDecodingPredicate(decoded);
      return true;
    } else {
      int edit = NativeStringFusion.representedEdit(call);
      if (edit == ScalarOp.PRINTF_CHARACTER) {
        add(ExpressionKind.REPRESENTED_STRING_EDIT.code(), edit, 2);
        if (!emit(call.getOperands().get(1))) return false;
        add(KIND_LIT_INT, writer.longCount(), 0);
        writer.appendLong(NativeStringFusion.printfCharacter(call).longValue());
        return true;
      }
      if (edit == ScalarOp.PRINTF_TEXT_PREFIX) {
        add(ExpressionKind.REPRESENTED_STRING_EDIT.code(), edit, 2);
        return emitStringOperand(call.getOperands().get(1))
            && emitPrintfTextPrefixChoice(call.getOperands().get(0));
      }
      add(ExpressionKind.REPRESENTED_STRING_EDIT.code(), edit, call.getOperands().size());
    }
    for (RexNode operand : call.getOperands()) {
      if (isRepresentedString(operand)) {
        if (!emitRepresentedString((RexCall) operand)) return false;
      } else if (!emit(operand)) return false;
    }
    return true;
  }

  private boolean emitPrintfTextPrefixChoice(RexNode format) {
    if (format instanceof RexLiteral) {
      var literal = (RexLiteral) format;
      long layout = -1;
      if (!literal.isNull()) {
        var prefix = IntegerPrintfFormat.textPrefix(literal.getValueAs(String.class));
        // Two nine-bit fields followed by the left-alignment bit. -1 is a NULL format.
        layout = prefix.width | (prefix.precision << 9) | (prefix.leftAligned ? 1 << 18 : 0);
      }
      add(KIND_LIT_INT, writer.longCount(), 0);
      writer.appendLong(layout);
      return true;
    }
    var operands = ((RexCall) format).getOperands();
    add(KIND_CALL, ScalarOp.CASE, operands.size());
    for (int index = 0; index < operands.size() - 1; index += 2) {
      if (!emit(operands.get(index)) || !emitPrintfTextPrefixChoice(operands.get(index + 1))) {
        return false;
      }
    }
    return emitPrintfTextPrefixChoice(operands.get(operands.size() - 1));
  }

  private static boolean isSubstringResult(RexNode value) {
    if (!(value instanceof RexCall)) return false;
    var call = (RexCall) value;
    if (FlinkCompat.scalarFunction(call.getOperator()) != null) return false;
    switch (call.getOperator().getName().toUpperCase(Locale.ROOT)) {
      case "LEFT":
      case "RIGHT":
      case "SUBSTR":
      case "SUBSTRING":
        return call.getOperands().stream()
            .allMatch(arg -> arg instanceof RexInputRef || arg instanceof RexLiteral);
      default:
        return false;
    }
  }

  private boolean nativeTrimOperand(RexNode value) {
    return value instanceof RexInputRef || value instanceof RexLiteral
        || isRepresentedString(value) || javaStringInputs && isSubstringResult(value)
        || nativeTrimOperation(value) != 0;
  }

  private int nativeTrimOperation(RexNode node) {
    if (!(node instanceof RexCall) || !(byteBackedTrimInputs || javaStringInputs)) return 0;
    var call = (RexCall) node;
    int trim = explicitTrimDirection(call);
    if (trim == 0) return 0;
    var args = call.getOperands();
    RexNode set = args.get(1);
    RexNode source = args.get(args.size() == 3 ? 2 : 0);
    if (set instanceof RexLiteral
        && " ".equals(((RexLiteral) set).getValueAs(String.class))
        && !isRepresentedString(source)) return 0;
    return nativeTrimOperand(set) && nativeTrimOperand(source) ? trim : 0;
  }

  private static int explicitTrimDirection(RexCall call) {
    var args = call.getOperands();
    if (call.getOperator() == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRIM
        && args.size() == 3 && args.get(0) instanceof RexLiteral
        && isCharacter(args.get(1)) && isCharacter(args.get(2))) {
      switch (String.valueOf(((RexLiteral) args.get(0)).getValue())) {
        case "BOTH": return CertifiedOp.TRIM;
        case "LEADING": return CertifiedOp.LTRIM;
        case "TRAILING": return CertifiedOp.RTRIM;
        default: return 0;
      }
    }
    if (args.size() != 2 || !isCharacter(args.get(0)) || !isCharacter(args.get(1))) return 0;
    if (call.getOperator().getName().equalsIgnoreCase("BTRIM")
        && call.getOperator() instanceof org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction
        && ((org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction) call.getOperator())
                .getDefinition()
            instanceof org.apache.flink.table.functions.BuiltInFunctionDefinition)
      return CertifiedOp.TRIM;
    if (call.getOperator() == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.LTRIM)
      return CertifiedOp.LTRIM;
    if (call.getOperator() == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.RTRIM)
      return CertifiedOp.RTRIM;
    return 0;
  }

  private boolean emitNativeTrim(RexCall call, RexNode source, RexNode set, int operation) {
    nativeFunctionCalls.add(call.getOperator().getName().toUpperCase(Locale.ROOT));
    int setField = set instanceof RexInputRef ? ((RexInputRef) set).getIndex() : -1;
    if (setField >= 0 && casedTrimInputs.get(setField)) {
      operation |= TRIM_SET_CASED;
    }
    if (isSubstringResult(set) || nativeTrimOperation(set) != 0
        || set instanceof RexCall && isRepresentedCase((RexCall) set))
      operation |= TRIM_SET_SHARED_EMPTY;
    var decoded = decodedStringInputs.get(setField);
    add(ExpressionKind.STRING_TRIM.code(), operation, decoded == null ? 2 : 3);
    if (!emitStringOperand(set) || !emitStringOperand(source)) return false;
    if (decoded != null) emitDecodingPredicate(decoded);
    return true;
  }

  private void recordStringInputDecoding(RexNode projection) {
    if (!(projection instanceof RexCall)) return;
    var call = (RexCall) projection;
    if (FlinkCompat.scalarFunction(call.getOperator()) != null) return;
    var args = call.getOperands();
    if (isRepresentedCase(call) && args.get(0) instanceof RexInputRef) {
      casedTrimInputs.set(((RexInputRef) args.get(0)).getIndex());
      return;
    }
    if (NativeStringFusion.representedEdit(call) < 0
        || args.stream().anyMatch(arg -> !(arg instanceof RexInputRef)
            && (!(arg instanceof RexLiteral) || ((RexLiteral) arg).isNull()))) return;
    var nonNull = new BitSet();
    for (var arg : args) {
      if (arg instanceof RexInputRef) nonNull.set(((RexInputRef) arg).getIndex());
    }
    // Flink decodes the Java arguments once every operand passes the call's NULL guard.
    for (var arg : args) {
      if (arg instanceof RexInputRef && isCharacter(arg)) {
        var field = ((RexInputRef) arg).getIndex();
        decodedStringInputs.computeIfAbsent(field, ignored -> new ArrayList<>()).add(nonNull);
      }
    }
  }

  private void recordEditedStringInputs(RexNode expression) {
    if (!(expression instanceof RexCall)) return;
    var call = (RexCall) expression;
    if (NativeStringFusion.representedEdit(call) >= 0 || isRepresentedCase(call)) {
      for (var operand : call.getOperands()) {
        if (operand instanceof RexInputRef && isCharacter(operand)) {
          previouslyEditedStringInputs.set(((RexInputRef) operand).getIndex());
        }
      }
    }
    call.getOperands().forEach(this::recordEditedStringInputs);
  }

  private void emitDecodingPredicate(List<BitSet> clauses) {
    for (int i = 0; i < clauses.size(); i++) {
      if (i + 1 < clauses.size()) add(KIND_CALL, ScalarOp.OR, 2);
      var fields = clauses.get(i);
      for (int field = fields.nextSetBit(0); field >= 0; field = fields.nextSetBit(field + 1)) {
        if (fields.nextSetBit(field + 1) >= 0) add(KIND_CALL, ScalarOp.AND, 2);
        add(KIND_CALL, ScalarOp.IS_NOT_NULL, 1);
        add(KIND_INPUT_REF, field, 0);
      }
    }
  }

  private boolean emitStringOperand(RexNode operand) {
    return isRepresentedString(operand) ? emitRepresentedString((RexCall) operand) : emit(operand);
  }

  private boolean canCompareRepresentedStrings(RexCall call) {
    var args = call.getOperands();
    SqlKind kind = call.getKind();
    boolean comparison = kind == SqlKind.EQUALS || kind == SqlKind.NOT_EQUALS
        || kind == SqlKind.LESS_THAN || kind == SqlKind.LESS_THAN_OR_EQUAL
        || kind == SqlKind.GREATER_THAN || kind == SqlKind.GREATER_THAN_OR_EQUAL;
    return comparison
        && args.size() == 2
        && args.stream().anyMatch(arg -> isRepresentedString(arg) || nativeTrimOperation(arg) != 0)
        && args.stream().allMatch(arg -> isRepresentedString(arg) || nativeTrimOperation(arg) != 0
            || arg instanceof RexLiteral && NativeStringFusion.textOperand(arg)
            || arg instanceof RexInputRef && isCharacter(arg)
                && !previouslyEditedStringInputs.get(((RexInputRef) arg).getIndex())
                && args.stream().anyMatch(RexExpression::directStringEdit));
  }

  private static boolean directStringEdit(RexNode node) {
    if (!isRepresentedString(node)) return false;
    var edit = (RexCall) node;
    return NativeStringFusion.representedEdit(edit) >= 0
        && edit.getOperands().stream().allMatch(
            operand -> operand instanceof RexInputRef || operand instanceof RexLiteral);
  }

  private boolean nativeStringPredicateCase(RexCall call) {
    var args = call.getOperands();
    if (args.size() < 3 || args.size() % 2 == 0 || isCharacter(call)) return false;
    for (int i = 0; i < args.size() - 1; i += 2) {
      if (!(args.get(i) instanceof RexCall)
          || !canCompareRepresentedStrings((RexCall) args.get(i))
          || !(args.get(i + 1) instanceof RexLiteral)) return false;
    }
    return args.get(args.size() - 1) instanceof RexLiteral;
  }

  private boolean emitCertifiedBuiltin(RexCall call, int operation) {
    return emitCertifiedBuiltin(call, operation, null);
  }

  private boolean emitCertifiedBuiltin(RexCall call, int operation, NativeStringFusion fusion) {
    return emitCertifiedBuiltin(call, operation, fusion, null);
  }

  private boolean emitCertifiedBuiltin(
      RexCall call, int operation, NativeStringFusion fusion, RexInputRef hiveTrimInput) {
    if (!validateHostStringInputs(call)) return false;
    int certificate = operation & 0xffff;
    boolean trim = operation >= CertifiedOp.TRIM && operation <= CertifiedOp.RTRIM;
    boolean sqlTrim = trim && isRuntimeSqlTrim(call);
    List<RexNode> operands =
        hiveTrimInput != null ? List.of(hiveTrimInput)
            : sqlTrim ? call.getOperands().subList(1, 3)
            : trim ? List.of(call.getOperands().get(1), call.getOperands().get(0))
                : fusion == null ? call.getOperands() : fusion.operands;
    List<RexNode> references = new ArrayList<>();
    List<org.apache.flink.table.types.logical.LogicalType> types = new ArrayList<>();
    int[] codes = new int[operands.size()];
    for (int i = 0; i < operands.size(); i++) {
      RexNode operand = operands.get(i);
      codes[i] = hostCastTypeCode(operand.getType());
      if (codes[i] < 0) return emitHostExpression(call, fusion != null, false);
      if ((fusion != null || trim || hiveTrimInput != null
              || certificate >= CertifiedOp.TO_TIMESTAMP_TEXT && certificate <= CertifiedOp.PARSE_TEMPORAL_CAST
              || certificate == CertifiedOp.FROM_UNIXTIME_RUNTIME_NUMERIC
              || operation >= CertifiedOp.ENCODE_CHARSET && operation <= CertifiedOp.DECODE_CHARSET_LEGACY_BOM)
          && codes[i] == tech.streamfusion.operator.NativeUdf.TYPE_STRING) {
        codes[i] = tech.streamfusion.operator.NativeUdf.TYPE_INTERNAL;
      }
      references.add(
          operand instanceof RexLiteral ? operand : new RexInputRef(i, operand.getType()));
      types.add(
          org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalType(operand.getType()));
    }
    boolean byteTrimResult = trim && byteBackedTrimInputs && call == projectionRoot;
    int returnCode = byteTrimResult
        ? tech.streamfusion.operator.NativeUdf.TYPE_BINARY
        : hostCastTypeCode(call.getType());
    if (returnCode < 0) return emitHostExpression(call, fusion != null, false);
    if (byteTrimResult) binaryStringProjections.add(projectionRoots.size() - 1);
    int index;
    try {
      if (sqlTrim) references.add(0, call.getOperands().get(0));
      else if (trim) java.util.Collections.swap(references, 0, 1);
      var expression = hiveTrimInput != null
          ? call.accept(new org.apache.calcite.rex.RexShuttle() {
              @Override
              public RexNode visitInputRef(RexInputRef input) {
                return references.get(0);
              }
            })
          : fusion == null ? call.clone(call.getType(), references) : fusion.expression(references);
      var function =
          FlinkExpressionGenerator.generate(
              expression,
              types.toArray(org.apache.flink.table.types.logical.LogicalType[]::new),
              temporalConfig,
              expressionClassLoader,
              byteTrimResult);
      for (var dependency : function.functions()) if (!claimUdfEvaluation(dependency)) return false;
      var eval = FlinkExpressionFunction.class.getMethod("eval", Object[].class);
      if (hiveTrimInput != null) {
        index = addUdf(NativeUdf.Descriptor.forUtf8CertifiedFunction(function, eval, codes, returnCode));
      } else if (operation >= CertifiedOp.TO_DATE_FORMATTED && operation <= CertifiedOp.CONVERT_TZ_FIXED
          || certificate == CertifiedOp.FROM_UNIXTIME_RUNTIME_NUMERIC) {
        index = addUdf(NativeUdf.Descriptor.forLegacyCalendarCertifiedFunction(function, eval, codes, returnCode));
      } else {
        index = addUdf(NativeUdf.Descriptor.forFunction(function, eval, codes, returnCode));
      }
    } catch (Exception e) {
      return reject("certified builtin evaluator unavailable: " + e.getMessage());
    }
    if (hiveTrimInput != null) nativeFunctionCalls.add("LENGTH");
    jvmFunctionCalls.add(hiveTrimInput == null ? call.getOperator().getName() : "LENGTH");
    add(KIND_CERTIFIED_BUILTIN, writer.longCount(), operands.size());
    writer.appendLong((long) index);
    writer.appendLong((long) returnCode);
    writer.appendLong((long) operation);
    for (RexNode operand : operands) if (!emit(operand)) return false;
    return true;
  }

  private RexNode hostExpressionArguments(
      RexNode node,
      List<RexNode> arguments,
      List<org.apache.flink.table.types.logical.LogicalType> types,
      List<Integer> codes,
      boolean fuseConsumers) {
    if (node instanceof RexLiteral) {
      return node;
    }
    if (node instanceof RexCall
        && (fuseConsumers
            || needsTemporalFunction(((RexCall) node))
                && nativeUnixTimeFormat(((RexCall) node)) == null
            || needsExactPower(((RexCall) node))
            || isExactDoubleTruncate(((RexCall) node))
            || needsExactScalarFunction(((RexCall) node)))) {
      RexCall call = ((RexCall) node);

      List<RexNode> operands = new ArrayList<>();
      boolean rawObject = directRawJsonObjectInput(call) != null;
      for (int index = 0; index < call.getOperands().size(); index++) {
        RexNode operand = call.getOperands().get(index);
        operands.add(rawObject && index == 1
            ? hostExpressionInput(operand, arguments, types, codes)
            : hostExpressionArguments(operand, arguments, types, codes, fuseConsumers));
      }
      return call.clone(call.getType(), operands);
    }
    return hostExpressionInput(node, arguments, types, codes);
  }

  private RexInputRef hostExpressionInput(
      RexNode node,
      List<RexNode> arguments,
      List<org.apache.flink.table.types.logical.LogicalType> types,
      List<Integer> codes) {
    int code = hostCastTypeCode(node.getType());
    if (code < 0 && serializedJsonJoin && node instanceof RexInputRef) {
      code = rowCalcTypeCode(node.getType());
    }
    if (code < 0) {
      throw new IllegalArgumentException(
          "unsupported generated-expression argument type " + node.getType());
    }
    RexInputRef reference = new RexInputRef(arguments.size(), node.getType());
    arguments.add(node);
    types.add(
        org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalType(node.getType()));
    codes.add(code);
    return reference;
  }

  /** Emits a host-exact cast as a JVM-upcall node running Flink's own {@code CastExecutor}. */
  private boolean emitHostCast(RexCall call, RelDataType sourceType, RelDataType resultType) {
    if (legacyCastBehaviour == null) {
      return reject(
          "CAST "
              + sourceType.getSqlTypeName()
              + "→"
              + resultType.getSqlTypeName()
              + ": host-exact cast requires the configured cast behavior");
    }
    boolean floatingDecimal =
        resultType.getSqlTypeName() == SqlTypeName.DECIMAL
            && (sourceType.getSqlTypeName() == SqlTypeName.FLOAT
                || sourceType.getSqlTypeName() == SqlTypeName.REAL
                || sourceType.getSqlTypeName() == SqlTypeName.DOUBLE);
    boolean characterDouble =
        sourceType.getSqlTypeName() == SqlTypeName.CHAR
            && resultType.getSqlTypeName() == SqlTypeName.DOUBLE;
    if (legacyCastBehaviour
        && !(floatingDecimal
            || characterDouble
            || (SqlTypeFamily.CHARACTER.contains(sourceType)
                && resultType.getSqlTypeName() == SqlTypeName.DECIMAL)
            || ((sourceType.getSqlTypeName() == SqlTypeName.DECIMAL
                    || sourceType.getSqlTypeName() == SqlTypeName.BOOLEAN)
                && SqlTypeFamily.CHARACTER.contains(resultType)))) {
      return reject("unverified legacy host cast " + sourceType + " to " + resultType);
    }
    if (legacyCastBehaviour
        && (floatingDecimal
            || characterDouble
            || SqlTypeFamily.CHARACTER.contains(sourceType)
                && resultType.getSqlTypeName() == SqlTypeName.DECIMAL)) {
      // Generated casts retain legacy failure wrapping and borrow numeric Arrow inputs.
      return emitHostExpression(call, true);
    }
    int sourceCode = hostCastTypeCode(sourceType);
    int targetCode = hostCastTypeCode(resultType);
    if (sourceCode < 0 || targetCode < 0) {
      return reject("unsupported host-cast operand type " + sourceType.getSqlTypeName());
    }
    HostCastFunction function =
        new HostCastFunction(
            org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalType(sourceType),
            org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalType(resultType),
            legacyCastBehaviour);
    Method eval;
    try {
      eval = HostCastFunction.class.getMethod("eval", Object.class);
    } catch (ReflectiveOperationException e) {
      return reject("host cast unavailable: " + e.getMessage());
    }
    int localIndex =
        addUdf(
            tech.streamfusion.operator.NativeUdf.Descriptor.forFunction(
                function, eval, new int[] {sourceCode}, targetCode));
    add(KIND_UDF, writer.longCount(), 1);
    writer.appendLong((long) localIndex);
    writer.appendLong((long) targetCode);
    return emit(call.getOperands().get(0));
  }

  private static boolean isLegacyNumericCast(RelDataType source, RelDataType target) {
    return target.getSqlTypeName() == SqlTypeName.DECIMAL
            && (source.getSqlTypeName() == SqlTypeName.FLOAT
                || source.getSqlTypeName() == SqlTypeName.REAL
                || source.getSqlTypeName() == SqlTypeName.DOUBLE)
        || source.getSqlTypeName() == SqlTypeName.CHAR
            && target.getSqlTypeName() == SqlTypeName.DOUBLE;
  }

  /**
   * The target integer code for a narrowing cast to an integer type — an integer→narrower-integer
   * or a float/double→integer cast — or -1 if {@code target} is not an integer type or the cast is
   * not narrowing (widening is handled by {@link #wideningTargetCode}, an identity/same-rank cast
   * earlier). Admitted because Flink's primitive Java cast wraps (integer source) / saturates with
   * NaN→0 (float source), which the native wrapping kernel reproduces.
   */
  private static int narrowingIntTargetCode(SqlTypeName source, SqlTypeName target) {
    int from = source == SqlTypeName.DECIMAL ? 4 : numericRank(source);
    if (from < 0) {
      return -1;
    }
    switch (target) {
      case TINYINT:
        return from > 0 ? CAST_TINYINT : -1;
      case SMALLINT:
        return from > 1 ? CAST_SMALLINT : -1;
      case INTEGER:
        return from > 2 ? CAST_INTEGER : -1;
      case BIGINT:
        return from > 3 ? CAST_BIGINT : -1;
      default:
        return -1;
    }
  }

  /** The literal kind for an exact-integer SQL type, preserving its declared width. */
  private static int integerLiteralKind(SqlTypeName type) {
    switch (type) {
      case TINYINT:
        return KIND_LIT_TINY;
      case SMALLINT:
        return KIND_LIT_SMALL;
      case INTEGER:
        return KIND_LIT_INT;
      default:
        return KIND_LIT_LONG;
    }
  }

  /**
   * Emits collection access with Flink's one-based array and first-matching map semantics. Invalid
   * array literals remain on the host so its plan-time validation error is preserved.
   */
  private boolean emitItem(RexCall call) {
    RexNode collection = call.getOperands().get(0);
    RexNode subscript = call.getOperands().get(1);
    SqlTypeName collectionType = collection.getType().getSqlTypeName();
    if (collectionType == SqlTypeName.ARRAY) {
      if (subscript.getType().getSqlTypeName() != SqlTypeName.INTEGER
          && subscript.getType().getSqlTypeName() != SqlTypeName.NULL) {
        return reject("ARRAY index must be INT");
      }
      if (subscript instanceof RexLiteral
          && !((RexLiteral) subscript).isNull()
          && !isIntLiteralAtLeast(subscript, 1)) {
        return reject("ARRAY index below 1");
      }
    } else if (collectionType == SqlTypeName.MAP
        && !(subscript instanceof RexLiteral)
        && !List.of(
                SqlTypeName.TINYINT,
                SqlTypeName.SMALLINT,
                SqlTypeName.INTEGER,
                SqlTypeName.BIGINT,
                SqlTypeName.DECIMAL,
                SqlTypeName.CHAR,
                SqlTypeName.VARCHAR,
                SqlTypeName.BOOLEAN,
                SqlTypeName.BINARY,
                SqlTypeName.VARBINARY,
                SqlTypeName.DATE,
                SqlTypeName.TIME,
                SqlTypeName.TIMESTAMP,
                SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
            .contains(collection.getType().getKeyType().getSqlTypeName())) {
      return reject("dynamic MAP key type " + collection.getType().getKeyType());
    } else if (collectionType != SqlTypeName.MAP) {
      return reject("ITEM over " + collectionType + " (only ARRAY and MAP)");
    }
    if (collectionType == SqlTypeName.MAP
        && !(subscript instanceof RexLiteral)
        && !org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(
            collection.getType().getKeyType(), subscript.getType())
        && !(collection.getType().getKeyType().getFamily() == SqlTypeFamily.CHARACTER
            && subscript.getType().getFamily() == SqlTypeFamily.CHARACTER)) {
      return reject("dynamic MAP lookup requires matching key types");
    }
    int compactTimestampKey = 0;
    if (collectionType == SqlTypeName.MAP) {
      RelDataType keyType = collection.getType().getKeyType();
      SqlTypeName keyName = keyType.getSqlTypeName();
      boolean timestampKey =
          keyName == SqlTypeName.TIMESTAMP || keyName == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
      if (keyType.isNullable()
          && (timestampKey && keyType.getPrecision() > 3
              || keyName == SqlTypeName.DECIMAL && keyType.getPrecision() > 18)) {
        return reject("nullable non-compact MAP key requires host lookup");
      }
      compactTimestampKey = timestampKey && keyType.getPrecision() <= 3 ? 1 : 0;
    }
    // Keep the logical MAP tag when its Arrow storage is an IPC-safe List of entries.
    add(KIND_ITEM, compactTimestampKey + (collectionType == SqlTypeName.MAP ? 2 : 0), 2);
    return emit(collection) && emit(subscript);
  }

  private boolean emitStringWithIntegers(RexCall call, int op, int min, int max) {
    List<RexNode> args = call.getOperands();
    if (args.size() < min
        || args.size() > max
        || !isCharacter(args.get(0))
        || args.stream().skip(1).anyMatch(arg -> !isInt32(arg))) {
      return reject(call.getOperator().getName() + " requires a string and INT parameters");
    }
    return emitBuiltinCall(call, op);
  }

  private boolean emitPad(RexCall call, int op) {
    List<RexNode> args = call.getOperands();
    if (args.size() != 3
        || !isCharacter(args.get(0))
        || !isInt32(args.get(1))
        || !isCharacter(args.get(2))) {
      return reject(call.getOperator().getName() + " requires STRING, INT, STRING arguments");
    }
    return emitBuiltinCall(call, op);
  }

  private boolean emitSplitIndex(List<RexNode> args) {
    if (args.size() != 3
        || !isCharacter(args.get(0))
        || !isCharacter(args.get(1))
        || !isInt32(args.get(2))) {
      return reject("SPLIT_INDEX requires STRING, STRING, INT arguments");
    }
    add(KIND_CALL, ScalarOp.SPLIT_INDEX, 3);
    for (RexNode arg : args) {
      if (!emit(arg)) {
        return false;
      }
    }
    return true;
  }

  /**
   * Emits {@code REGEXP_EXTRACT(str, pattern[, groupIndex])}. By default it routes through the
   * host's own {@code SqlFunctionUtils.regexpExtract} as a JVM-upcall node (see {@link
   * #emitRegexpExtractJvm}), so the regex is evaluated by {@code java.util.regex} exactly as Flink
   * would — byte-identical, and the rest of the expression still runs natively. Under the {@code
   * allowIncompatible} flag it instead uses the pure native Rust {@code regex} path (op 88, faster,
   * no JVM crossing), which agrees with Java on common syntax but can diverge on advanced features
   * (backreferences, lookaround, some Unicode/class edges).
   */
  private boolean emitRegexpExtract(List<RexNode> args) {
    if (NativeConfig.allowsIncompatible("REGEXP_EXTRACT")) {
      return emitRegexpExtractNative(args);
    }
    return emitRegexpExtractJvm(args);
  }

  /**
   * The pure-native REGEXP_EXTRACT (op 88), opt-in behind the allowIncompatible flag. The pattern
   * must be a string literal (so the native side compiles it once per batch) and the group index a
   * literal ≥ 0. The two-argument form (no explicit index) falls back.
   */
  private boolean emitRegexpExtractNative(List<RexNode> args) {
    if (args.size() != 3) {
      return reject("REGEXP_EXTRACT requires 3 arguments (str, pattern, groupIndex)");
    }
    if (!(args.get(1) instanceof RexLiteral)) {
      return reject("REGEXP_EXTRACT requires a literal pattern");
    }
    if (!isIntLiteralAtLeast(args.get(2), 0)) {
      return reject("REGEXP_EXTRACT requires a literal group index ≥ 0");
    }
    add(KIND_CALL, ScalarOp.REGEXP_EXTRACT, 3);
    for (RexNode arg : args) {
      if (!emit(arg)) {
        return false;
      }
    }
    return true;
  }

  /**
   * Emits {@code REGEXP_EXTRACT} as a JVM-upcall node (op {@link #KIND_UDF}) backed by {@code
   * NativeBuiltinFunctions.regexpExtract} — Flink's own {@code SqlFunctionUtils.regexpExtract}
   * logic byte-for-byte, minus its per-call {@code Pattern.compile}. The native engine packs the
   * argument columns and upcalls per batch, so the match runs under {@code java.util.regex} and is
   * byte-identical to the host for every pattern (the two- and three-argument forms both apply).
   * The string arguments must be string-typed and the group index INTEGER or BIGINT; anything else
   * falls back.
   */
  private boolean emitRegexpExtractJvm(List<RexNode> args) {
    if (args.size() != 2 && args.size() != 3) {
      return reject("REGEXP_EXTRACT requires 2 or 3 arguments (str, pattern[, groupIndex])");
    }
    for (int i = 0; i < 2; i++) {
      if (udfTypeCode(args.get(i).getType().getSqlTypeName())
          != tech.streamfusion.operator.NativeUdf.TYPE_STRING) {
        return reject("REGEXP_EXTRACT requires string str/pattern arguments");
      }
    }
    Class<?>[] signature;
    int[] argCodes;
    if (args.size() == 3) {
      int indexCode = udfTypeCode(args.get(2).getType().getSqlTypeName());
      Class<?> indexClass;
      if (indexCode == tech.streamfusion.operator.NativeUdf.TYPE_INT) {
        indexClass = int.class;
      } else if (indexCode == tech.streamfusion.operator.NativeUdf.TYPE_LONG) {
        indexClass = long.class;
      } else {
        return reject("REGEXP_EXTRACT group index must be INTEGER or BIGINT");
      }
      signature = new Class<?>[] {String.class, String.class, indexClass};
      argCodes =
          new int[] {
            tech.streamfusion.operator.NativeUdf.TYPE_STRING,
            tech.streamfusion.operator.NativeUdf.TYPE_STRING,
            indexCode
          };
    } else {
      signature = new Class<?>[] {String.class, String.class};
      argCodes =
          new int[] {
            tech.streamfusion.operator.NativeUdf.TYPE_STRING,
            tech.streamfusion.operator.NativeUdf.TYPE_STRING
          };
    }
    Method regexpExtract;
    try {
      regexpExtract =
          tech.streamfusion.operator.NativeBuiltinFunctions.class.getMethod(
              "regexpExtract", signature);
    } catch (ReflectiveOperationException e) {
      return reject("REGEXP_EXTRACT host implementation unavailable: " + e.getMessage());
    }
    int returnCode = tech.streamfusion.operator.NativeUdf.TYPE_STRING;
    int localIndex =
        addUdf(
            tech.streamfusion.operator.NativeUdf.Descriptor.forBuiltin(
                regexpExtract, argCodes, returnCode));
    add(KIND_UDF, writer.longCount(), args.size());
    writer.appendLong((long) localIndex);
    writer.appendLong((long) returnCode);
    for (RexNode arg : args) {
      if (!emit(arg)) {
        return false;
      }
    }
    return true;
  }

  private Method rejectUdfMethod(String reason) {
    reject(reason);
    return null;
  }

  private Method checkedUdfMethod(RexCall call) {
    return checkedUdfMethod(call, false);
  }

  private Method checkedUdfMethod(RexCall call, boolean rawStringResult) {
    var scalar = tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator());
    if (scalar == null) {
      return rejectUdfMethod("unsupported function/operator: " + call.getOperator().getName());
    }
    if (!JvmFunctionConversions.preservesArguments(call, aliasedFunctionInput))
      return rejectUdfMethod(
          "UDF arguments may retain mutable aliases from an upstream JVM function");
    if (scalar instanceof org.apache.flink.table.functions.SpecializedFunction) {
      return rejectUdfMethod("UDF specialization requires Flink's code-generation context");
    }
    SqlTypeName resultType = call.getType().getSqlTypeName();
    if (!scalarArrayTypeSupported(call.getType())
        || call.getOperands().stream().anyMatch(arg -> !scalarArrayTypeSupported(arg.getType())))
      return rejectUdfMethod("ARRAY UDF elements require verified basic Java conversions");
    if (!rowFusion && resultType == SqlTypeName.VARBINARY && ++binaryUdfCalls > 1) {
      return rejectUdfMethod("multiple binary UDF calls may share mutable result buffers");
    }
    boolean nested = rowFusion && tech.streamfusion.arrow.ArrowConversion.nestedScalarUdfsEnabled();
    boolean nestedBoundary =
        isNestedUdfType(call.getType())
            || call.getOperands().stream()
                .anyMatch(arg -> isNestedUdfType(arg.getType()));
    if (nested && nestedBoundary) {
      try {
        if (scalar
                .getClass()
                .getMethod("getTypeInference", org.apache.flink.table.catalog.DataTypeFactory.class)
                .getDeclaringClass()
            != org.apache.flink.table.functions.ScalarFunction.class
            && !JvmFunctionConversions.defaults(call))
          return rejectUdfMethod(
              "nested UDF custom type inference requires unverified Java conversions");
      } catch (ReflectiveOperationException failure) {
        return rejectUdfMethod("nested UDF type inference is unavailable");
      }
    }
    int returnCode =
        nested && isNestedUdfType(call.getType())
            ? rowCalcTypeCode(call.getType(), preserveCollections)
            : udfTypeCode(call.getType());
    if (returnCode < 0 && !(rowFusion && isTemporalUdfType(call.getType()))) {
      return rejectUdfMethod("UDF return type not native: " + call.getType().getSqlTypeName());
    }
    List<RexNode> args = call.getOperands();
    for (RexNode argument : args) {
      int argumentCode =
          nested && isNestedUdfType(argument.getType())
              ? rowCalcTypeCode(argument.getType(), preserveCollections)
              : scalarUdfArgumentCode(argument, resultType);
      if (argumentCode < 0 && !(rowFusion && isTemporalUdfType(argument.getType()))) {
        return rejectUdfMethod(
            "UDF argument type not native: " + argument.getType().getSqlTypeName());
      }
    }
    Method eval = resolveEval(scalar, args);
    if (eval == null) {
      return rejectUdfMethod(
          "UDF " + scalar.getClass().getName() + " has no single eval of arity " + args.size());
    }
    if (nested) {
      Class<?>[] parameters = eval.getParameterTypes();
      for (int i = 0; i < args.size(); i++) {
        Class<?> parameter =
            eval.isVarArgs() && i >= parameters.length - 1
                ? parameters[parameters.length - 1].getComponentType()
                : parameters[i];
        if (args.get(i).getType().getSqlTypeName() == SqlTypeName.ROW
            && parameter != org.apache.flink.types.Row.class)
          return rejectUdfMethod("nested UDF arguments require the external Java Row conversion");
        if (args.get(i).getType().getSqlTypeName() == SqlTypeName.MAP
            && parameter != java.util.Map.class)
          return rejectUdfMethod("MAP UDF arguments require the external Java Map conversion");
      }
    }
    if (rawStringResult
        && !org.apache.flink.table.data.StringData.class.isAssignableFrom(eval.getReturnType()))
      return rejectUdfMethod("byte-consuming UDF result must return Flink StringData");
    if (!rawStringResult && isCharacter(call) && eval.getReturnType() != String.class)
      return rejectUdfMethod("UDF character result has no verified UTF-8 representation");
    if ((resultType == SqlTypeName.ARRAY
            && eval.getReturnType() != defaultExternalClass(call.getType()))
        || (resultType == SqlTypeName.MAP
            && !java.util.Map.class.isAssignableFrom(eval.getReturnType()))
        || (resultType == SqlTypeName.DECIMAL && eval.getReturnType() != BigDecimal.class)
        || (resultType == SqlTypeName.VARBINARY && eval.getReturnType() != byte[].class)
        || (resultType == SqlTypeName.ROW
            && eval.getReturnType() != org.apache.flink.types.Row.class)
        || (resultType == SqlTypeName.DATE
            && eval.getReturnType() != java.time.LocalDate.class)
        || (resultType == SqlTypeName.TIME
            && eval.getReturnType() != java.time.LocalTime.class)
        || (resultType == SqlTypeName.TIMESTAMP
            && eval.getReturnType() != java.time.LocalDateTime.class)
        || (resultType == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
            && eval.getReturnType() != java.time.Instant.class)) {
      return rejectUdfMethod("UDF result uses an unsupported Java conversion class");
    }
    return eval;
  }

  private boolean validateGeneratedExpression(RexNode node) {
    if (node instanceof org.apache.calcite.rex.RexFieldAccess)
      return validateGeneratedExpression(
          ((org.apache.calcite.rex.RexFieldAccess) node).getReferenceExpr());
    if (!(node instanceof RexCall)) return true;
    RexCall call = ((RexCall) node);

    if (!validateHostStringInputs(call)) return false;
    var scalar = tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator());
    if (scalar != null) {
      if (!JvmFunctionConversions.preservesArguments(call, aliasedFunctionInput))
        return reject("UDF arguments may retain mutable aliases from an upstream JVM function");
      boolean recursive =
          rowFusion
              && tech.streamfusion.arrow.ArrowConversion.nestedScalarUdfsEnabled()
              && (isNestedUdfType(call.getType())
                  || call.getOperands().stream().anyMatch(arg -> isNestedUdfType(arg.getType())));
      if (recursive) {
        if (scalar instanceof org.apache.flink.table.functions.SpecializedFunction)
          return reject("UDF specialization requires Flink's code-generation context");
        if (!JvmFunctionConversions.verifiedScalar(call))
          return reject("nested UDF custom type inference requires unverified Java conversions");
      } else if (checkedUdfMethod(call) == null) return false;
    }
    return call.getOperands().stream().allMatch(this::validateGeneratedExpression);
  }

  private boolean validateHostStringInputs(RexNode node) {
    if (!(node instanceof RexCall)) return true;
    RexCall call = ((RexCall) node);

    String name = call.getOperator().getName().toUpperCase(Locale.ROOT);
    boolean stringOrdering;
    switch (call.getKind()) {
      case LESS_THAN:
      case LESS_THAN_OR_EQUAL:
      case GREATER_THAN:
      case GREATER_THAN_OR_EQUAL:
        stringOrdering =
            call.getOperands().stream()
                .anyMatch(operand -> SqlTypeFamily.CHARACTER.contains(operand.getType()));
        break;
      default:
        stringOrdering = false;
        break;
    }
    if ((isDynamicTrim(call) && !byteBackedTrimInputs
            || stringOrdering
            || (name.equals("GREATEST") || name.equals("LEAST"))
                && SqlTypeFamily.CHARACTER.contains(call.getType()))
        && !javaStringInputs
        && call.getOperands().stream()
            .filter(ExpressionTypeSemantics::isCharacter)
            .anyMatch(operand -> !isAsciiLiteralResult(operand))) {
      return reject("string representation before Arrow is not proven Java-backed");
    }
    return call.getOperands().stream().allMatch(this::validateHostStringInputs);
  }

  /**
   * Emits a Flink user {@link org.apache.flink.table.functions.ScalarFunction} call as a JVM-upcall
   * node (op {@link #KIND_UDF}). The function is registered in {@link
   * tech.streamfusion.operator.NativeUdf} and invoked per batch by the native {@code JvmUdf}
   * expression, which runs the actual {@code eval} over the Arrow argument columns (columnar) — so
   * the result is byte-identical to Flink. Admitted only when the definition is a {@code
   * ScalarFunction}, every argument and the result map to a supported marshalling type, and exactly
   * one {@code eval} overload of the right arity exists (an ambiguous overload is not guessed);
   * otherwise the call falls back.
   */
  private boolean emitUdf(RexCall call) {
    return emitUdf(call, false);
  }

  private boolean emitUdf(RexCall call, boolean rawStringResult) {
    Method eval = checkedUdfMethod(call, rawStringResult);
    if (eval == null) return false;
    var scalar = tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator());
    if (!claimUdfEvaluation(scalar)) return false;
    if (rawStringResult) jvmFunctionCalls.add(call.getOperator().getName().toUpperCase(Locale.ROOT));
    int returnCode = rawStringResult
        ? tech.streamfusion.operator.NativeUdf.TYPE_BINARY
        : udfTypeCode(call.getType());
    List<RexNode> args = call.getOperands();
    int[] argCodes =
        args.stream().mapToInt(arg -> scalarUdfArgumentCode(arg, call.getType().getSqlTypeName()))
            .toArray();
    int localIndex =
        addUdf(
            tech.streamfusion.operator.NativeUdf.Descriptor.forFunction(
                scalar, eval, argCodes, returnCode));
    String rustId =
        !rawStringResult
                && scalar.isDeterministic()
                && scalar instanceof tech.streamfusion.udf.RustUdf
            ? ((tech.streamfusion.udf.RustUdf) scalar).rustFunctionId()
            : null;
    add(
        rustId == null ? KIND_UDF : ExpressionKind.RUST_SCALAR_UDF.code(),
        writer.longCount(),
        args.size());
    writer.appendLong((long) localIndex);
    writer.appendLong((long) returnCode);
    if (rustId != null) {
      writer.appendLong((long) writer.stringCount());
      writer.appendString(rustId);
    }
    for (RexNode arg : args) {
      if (!emit(arg)) {
        return false;
      }
    }
    return true;
  }

  private static int scalarUdfArgumentCode(RexNode argument, SqlTypeName resultType) {
    if (resultType == SqlTypeName.VARBINARY
        && argument.getType().getSqlTypeName() == SqlTypeName.BINARY)
      return tech.streamfusion.operator.NativeUdf.TYPE_BINARY;
    return udfTypeCode(argument.getType());
  }

  private boolean claimUdfEvaluation(org.apache.flink.table.functions.ScalarFunction function) {
    if (!function.isDeterministic() && !statefulUdfEvaluations.add(function.functionIdentifier())) {
      return reject("shared stateful scalar UDF requires Flink's per-row invocation order");
    }
    return true;
  }

  /**
   * Emits the retained Rust extraction paths. Other units and types are handled by the generated
   * temporal evaluator before reaching this method.
   */
  private boolean emitExtract(RexCall call) {
    List<RexNode> operands = call.getOperands();
    if (operands.size() != 2 || !(operands.get(0) instanceof RexLiteral)) {
      return reject("unsupported EXTRACT form");
    }
    RexNode source = operands.get(1);
    SqlTypeName sourceType = source.getType().getSqlTypeName();
    String calendarUnit = String.valueOf(((RexLiteral) operands.get(0)).getValue());
    int calendarOp;
    switch (calendarUnit) {
      case "YEAR":
        calendarOp = ScalarOp.YEAR;
        break;
      case "MONTH":
        calendarOp = ScalarOp.MONTH;
        break;
      case "DAY":
        calendarOp = ScalarOp.DAY;
        break;
      case "HOUR":
        calendarOp = ScalarOp.HOUR;
        break;
      case "MINUTE":
        calendarOp = ScalarOp.MINUTE;
        break;
      case "SECOND":
        calendarOp = ScalarOp.SECOND;
        break;
      case "QUARTER":
        calendarOp = ScalarOp.QUARTER;
        break;
      case "WEEK":
        calendarOp = ScalarOp.WEEK;
        break;
      case "DOY":
        calendarOp = ScalarOp.DAY_OF_YEAR;
        break;
      case "DOW":
        calendarOp = ScalarOp.DAY_OF_WEEK;
        break;
      default:
        calendarOp = -1;
        break;
    }
    if (calendarOp >= 0
        && (sourceType == SqlTypeName.DATE
            || sourceType == SqlTypeName.TIMESTAMP
            || sourceType == SqlTypeName.TIME)) {
      add(KIND_CALL, calendarOp, 1);
      return emit(source);
    }
    if (sourceType != SqlTypeName.TIMESTAMP
        && sourceType != SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
      return reject("EXTRACT: only a TIMESTAMP or TIMESTAMP_LTZ argument is supported");
    }
    SqlTypeName returnType = call.getType().getSqlTypeName();
    if (returnType != SqlTypeName.BIGINT && returnType != SqlTypeName.INTEGER) {
      return reject("EXTRACT: only integer-valued fields supported");
    }
    Object unit = ((RexLiteral) operands.get(0)).getValue();
    String field = extractField(unit == null ? null : unit.toString());
    if (field == null) {
      return reject("EXTRACT: unsupported time unit " + unit);
    }
    if (sourceType == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
      return emitExtractLtz(source, unit, field, returnType);
    }
    add(KIND_CALL, ScalarOp.EXTRACT, 2);
    if (!emit(source)) {
      return false;
    }
    add(KIND_LIT_STRING, writer.stringCount(), 0);
    writer.appendString(field);
    return true;
  }

  /**
   * {@code EXTRACT} over a {@code TIMESTAMP_LTZ}, whose fields depend on the session time zone. By
   * default routes through Flink's own {@code DateTimeUtils.extractFromTimestamp(unit, ts, zone)}
   * via the JVM upcall (byte-identical); behind {@code allowIncompatible} emits the native {@code
   * chrono-tz} path (op 91: the timestamp, the chrono field name, the zone id).
   */
  private boolean emitExtractLtz(
      RexNode source, Object unit, String field, SqlTypeName returnType) {
    if (sessionZoneId == null) {
      return reject("EXTRACT over TIMESTAMP_LTZ: session time zone unavailable");
    }
    int returnCode =
        returnType == SqlTypeName.INTEGER
            ? tech.streamfusion.operator.NativeUdf.TYPE_INT
            : tech.streamfusion.operator.NativeUdf.TYPE_LONG;
    if (NativeConfig.allowsIncompatible("EXTRACT")) {
      if (!nativeZoneSupported(sessionZoneId)) {
        return reject("EXTRACT: native path needs an IANA or fixed-offset session time zone");
      }
      add(KIND_CALL, ScalarOp.EXTRACT_LTZ, 3);
      if (!emit(source)) {
        return false;
      }
      add(KIND_LIT_STRING, writer.stringCount(), 0);
      writer.appendString(field);
      add(KIND_LIT_STRING, writer.stringCount(), 0);
      writer.appendString(sessionZoneId);
      return true;
    }
    return emitLtzUpcall(
        source,
        new tech.streamfusion.operator.LtzDateTimeFunctions.Extract(unit.toString(), sessionZoneId),
        returnCode);
  }

  /**
   * Emits {@code DATE_FORMAT(timestamp, format)} (op 86). Admitted only for a plain {@code
   * TIMESTAMP} (not local-zoned, whose formatting would depend on the session zone) with a literal
   * format whose Java pattern translates to supported numeric tokens (see {@link
   * #toChronoFormat}); the plain-timestamp kernel preserves Java year-of-era rather than Chrono's
   * signed year semantics. Other patterns use the
   * generated temporal evaluator before reaching this method.
   */
  private boolean emitDateFormat(List<RexNode> args) {
    if (args.size() != 2) {
      return reject("DATE_FORMAT requires 2 arguments");
    }
    RexNode timestamp = args.get(0);
    SqlTypeName tsType = timestamp.getType().getSqlTypeName();
    if (tsType != SqlTypeName.TIMESTAMP && tsType != SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
      return reject("DATE_FORMAT: only a TIMESTAMP or TIMESTAMP_LTZ argument is supported");
    }
    if (!(args.get(1) instanceof RexLiteral)) {
      return reject("DATE_FORMAT: format must be a literal");
    }
    String javaPattern = ((RexLiteral) args.get(1)).getValueAs(String.class);
    if (tsType == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
      return emitDateFormatLtz(timestamp, javaPattern);
    }
    return emitNumericDateFormat(timestamp, javaPattern);
  }

  private boolean emitNumericDateFormat(RexNode timestamp, String javaPattern) {
    String chrono = toNumericDateFormat(javaPattern);
    if (chrono == null) {
      return reject("DATE_FORMAT: unsupported format pattern");
    }
    return emitTranslatedDateFormat(timestamp, chrono);
  }

  private boolean emitTranslatedDateFormat(RexNode timestamp, String chrono) {
    add(KIND_CALL, ScalarOp.DATE_FORMAT, 2);
    if (!emit(timestamp)) {
      return false;
    }
    add(KIND_LIT_STRING, writer.stringCount(), 0);
    writer.appendString(chrono);
    return true;
  }

  /**
   * {@code DATE_FORMAT} over a {@code TIMESTAMP_LTZ}, whose formatting depends on the session time
   * zone. By default it routes through Flink's own {@code DateTimeUtils.formatTimestamp(ts,
   * pattern, zone)} via the columnar JVM upcall — byte-identical. Behind {@code allowIncompatible}
   * it emits the pure-native {@code chrono-tz} path (op 90: the timestamp, the chrono pattern, the
   * zone id), which can diverge from the JVM at tz-database edges (see the divergences note).
   */
  private boolean emitDateFormatLtz(RexNode timestamp, String javaPattern) {
    if (sessionZoneId == null) {
      return reject("DATE_FORMAT over TIMESTAMP_LTZ: session time zone unavailable");
    }
    if (NativeConfig.allowsIncompatible("DATE_FORMAT")) {
      String chrono = toChronoFormat(javaPattern);
      if (chrono == null) {
        return reject("DATE_FORMAT: unsupported format pattern");
      }
      if (!nativeZoneSupported(sessionZoneId)) {
        return reject("DATE_FORMAT: native path needs an IANA or fixed-offset session time zone");
      }
      add(KIND_CALL, ScalarOp.DATE_FORMAT_LTZ, 3);
      if (!emit(timestamp)) {
        return false;
      }
      add(KIND_LIT_STRING, writer.stringCount(), 0);
      writer.appendString(chrono);
      add(KIND_LIT_STRING, writer.stringCount(), 0);
      writer.appendString(sessionZoneId);
      return true;
    }
    return emitLtzUpcall(
        timestamp,
        new tech.streamfusion.operator.LtzDateTimeFunctions.DateFormat(javaPattern, sessionZoneId),
        tech.streamfusion.operator.NativeUdf.TYPE_STRING);
  }

  /**
   * Emits an arity-1 JVM upcall over a single {@code TIMESTAMP_LTZ} column (marshalled as epoch
   * millis), backed by the given serializable {@link
   * org.apache.flink.table.functions.ScalarFunction} that calls Flink's own zone-aware datetime
   * code — the LTZ parity path, mirroring {@link #emitRegexpExtractJvm}.
   */
  private boolean emitLtzUpcall(
      RexNode timestamp, org.apache.flink.table.functions.ScalarFunction function, int returnCode) {
    Method eval;
    try {
      eval = function.getClass().getMethod("eval", Long.class);
    } catch (ReflectiveOperationException e) {
      return reject("LTZ datetime host implementation unavailable: " + e.getMessage());
    }
    int localIndex =
        addUdf(
            tech.streamfusion.operator.NativeUdf.Descriptor.forFunction(
                function,
                eval,
                new int[] {tech.streamfusion.operator.NativeUdf.TYPE_TIMESTAMP},
                returnCode));
    add(KIND_UDF, writer.longCount(), 1);
    writer.appendLong((long) localIndex);
    writer.appendLong((long) returnCode);
    return emit(timestamp);
  }

  /** A unary incompatible function, native only under its allowIncompatible flag. */
  private boolean emitIncompatibleUnary(RexCall call, int op) {
    String name = call.getOperator().getName();
    if (!NativeConfig.allowsIncompatible(name)) {
      // Exact numeric calls are handled by the generated-expression path before this point.
      if (op == ScalarOp.UPPER || op == ScalarOp.LOWER) return emitHostExpression(call, true);
      return reject(incompatibleReason(name));
    }
    if (call.getOperands().size() != 1) {
      return reject(name + " requires one argument");
    }
    add(KIND_CALL, op, 1);
    return emit(call.getOperands().get(0));
  }

  private boolean modernBoundedBinaryCharacterCast(RexCall call) {
    return ScalarCastRules.modernBoundedBinaryCharacterCast(call, legacyCastBehaviour);
  }

  private boolean hasBoundedBinaryLiteralComparison(RexCall call) {
    if (call.getKind() != SqlKind.EQUALS && call.getKind() != SqlKind.NOT_EQUALS) return false;
    var args = call.getOperands();
    if (args.size() != 2) return false;
    RexNode literal = args.get(0) instanceof RexLiteral ? args.get(0) : args.get(1);
    RexNode cast = literal == args.get(0) ? args.get(1) : args.get(0);
    return JsonStringIdentity.isNonNullCharacterLiteral(literal)
        && !JsonStringIdentity.containsSensitiveString(literal)
        && cast instanceof RexCall
        && ScalarCastRules.modernBoundedBinaryCharacterCast((RexCall) cast, legacyCastBehaviour)
        && ((RexCall) cast).getOperands().get(0) instanceof RexInputRef;
  }

  private boolean emitBoundedBinaryLiteralComparison(RexCall call) {
    var args = call.getOperands();
    boolean literalFirst = args.get(0) instanceof RexLiteral;
    RexCall cast = (RexCall) args.get(literalFirst ? 1 : 0);
    int length = cast.getType().getPrecision();
    add(KIND_CALL, ScalarOp.BINARY_CHARACTER_EQUALITY, 4);
    if (!emit(cast.getOperands().get(0))) return false;
    add(KIND_LIT_INT, writer.longCount(), 0);
    writer.appendLong(cast.getType().getSqlTypeName() == SqlTypeName.CHAR ? -length : length);
    if (!emit(args.get(literalFirst ? 0 : 1))) return false;
    add(KIND_LIT_BOOL, writer.longCount(), 0);
    writer.appendLong(call.getKind() == SqlKind.NOT_EQUALS ? 1 : 0);
    return true;
  }

  private boolean containsModernBoundedBinaryCharacterCast(RexNode node) {
    if (node instanceof RexFieldAccess) {
      return containsModernBoundedBinaryCharacterCast(
          ((RexFieldAccess) node).getReferenceExpr());
    }
    return node instanceof RexCall
        && (modernBoundedBinaryCharacterCast((RexCall) node)
            || ((RexCall) node).getOperands().stream()
                .anyMatch(this::containsModernBoundedBinaryCharacterCast));
  }

  static boolean isDynamicTrim(RexCall call) {
    return isRuntimeSqlTrim(call)
        || java.util.Set.of("BTRIM", "LTRIM", "RTRIM")
            .contains(call.getOperator().getName().toUpperCase(Locale.ROOT))
            && call.getOperands().size() == 2
            && !(call.getOperands().get(1) instanceof RexLiteral);
  }

  private static boolean containsCacheSensitiveString(RexNode node) {
    if (!(node instanceof RexCall)) return false;
    RexCall call = (RexCall) node;
    String name = call.getOperator().getName();
    return ((name.equalsIgnoreCase("UPPER") || name.equalsIgnoreCase("LOWER"))
            && !NativeConfig.allowsIncompatible(name))
        || isDynamicTrim(call)
        || call.getOperands().stream().anyMatch(RexExpression::containsCacheSensitiveString);
  }

  private static BigDecimal powerExponent(RexCall call) {
    var args = call.getOperands();
    if (call.getOperator() != SqlStdOperatorTable.POWER
        || args.size() != 2
        || call.getType().getSqlTypeName() != SqlTypeName.DOUBLE
        || !(args.get(1) instanceof RexLiteral)) return null;
    return ((RexLiteral) args.get(1)).getValueAs(BigDecimal.class);
  }

  private static BigDecimal directPowerExponent(RexCall call) {
    BigDecimal exponent = powerExponent(call);
    if (exponent == null) return null;
    RexNode base = call.getOperands().get(0);
    return base instanceof RexInputRef && base.getType().getSqlTypeName() == SqlTypeName.DOUBLE
        ? exponent : null;
  }

  private static boolean directHalfPower(RexCall call) {
    // Both Flink SQL convertlets lower SQRT to POWER with an exact half exponent.
    BigDecimal exponent = directPowerExponent(call);
    return exponent != null && exponent.compareTo(BigDecimal.valueOf(0.5)) == 0;
  }

  private static int exactHalfPower(RexCall call, List<RexNode> arguments) {
    BigDecimal exponent = powerExponent(call);
    // The generated evaluator and the certified kernel must receive the same, already resolved base.
    if (exponent == null || exponent.compareTo(BigDecimal.valueOf(0.5)) != 0
        || arguments.size() != 1 || !arguments.get(0).equals(call.getOperands().get(0))) return 0;
    var base = arguments.get(0).getType();
    if (base.getSqlTypeName() == SqlTypeName.DOUBLE) return CertifiedOp.HALF_POWER;
    if (base.getSqlTypeName() == SqlTypeName.DECIMAL) return CertifiedOp.HALF_POWER_DECIMAL;
    return SqlTypeFamily.INTEGER.contains(base) ? CertifiedOp.HALF_POWER_INTEGER : 0;
  }

  private static int directFixedPower(RexCall call) {
    BigDecimal exponent = directPowerExponent(call);
    if (exponent == null || NativeConfig.allowsIncompatible("POWER")) return -1;
    if (exponent.signum() == 0) return 0;
    if (exponent.compareTo(BigDecimal.ONE) == 0) return 1;
    return exponent.compareTo(BigDecimal.valueOf(2)) == 0 ? 2 : -1;
  }

  private static boolean needsExactPower(RexCall call) {
    String name = call.getOperator().getName();
    return ("POWER".equalsIgnoreCase(name) || "POW".equalsIgnoreCase(name))
        && directFixedPower(call) < 0
        && (directHalfPower(call) || !NativeConfig.allowsIncompatible("POWER"));
  }

  /** The opt-in Rust implementation; the default path uses Flink's generated Math.pow call. */
  private boolean emitIncompatiblePower(RexCall call) {
    if (!NativeConfig.allowsIncompatible("POWER")) {
      return reject(incompatibleReason("POWER"));
    }
    List<RexNode> args = call.getOperands();
    if (args.size() != 2) {
      return reject("POWER requires 2 arguments");
    }
    add(KIND_CALL, ScalarOp.POWER, 2);
    return emit(args.get(0)) && emit(args.get(1));
  }

  private boolean emitDecimalRound(RexCall call) {
    boolean truncate =
        call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRUNCATE;
    List<RexNode> args = call.getOperands();
    if (args.isEmpty()
        || args.size() > 2
        || args.size() == 2 && (!(args.get(1) instanceof RexLiteral) || !isInt32(args.get(1)))) {
      return reject("DECIMAL " + call.getOperator().getName() + " requires a literal INT scale");
    }
    Integer round =
        args.size() == 1
            ? Integer.valueOf(0)
            : ((RexLiteral) args.get(1)).getValueAs(Integer.class);
    RelDataType input = args.get(0).getType();
    RelDataType output = call.getType();
    if (round != null && round < -38) {
      if (truncate) {
        return emitHostExpression(call, true);
      }
      HostDecimalRoundFunction function =
          new HostDecimalRoundFunction(input.getPrecision(), input.getScale(), round);
      Method eval;
      try {
        eval = HostDecimalRoundFunction.class.getMethod("eval", BigDecimal.class);
      } catch (ReflectiveOperationException e) {
        return reject("decimal ROUND unavailable: " + e.getMessage());
      }
      int returnCode = hostCastTypeCode(output);
      int localIndex =
          addUdf(
              tech.streamfusion.operator.NativeUdf.Descriptor.forFunction(
                  function, eval, new int[] {hostCastTypeCode(input)}, returnCode));
      add(KIND_UDF, writer.longCount(), 1);
      writer.appendLong((long) localIndex);
      writer.appendLong((long) returnCode);
      return emit(args.get(0));
    }
    add(
        truncate ? KIND_DECIMAL_TRUNCATE : KIND_DECIMAL_ROUND,
        output.getPrecision() * 100 + output.getScale(),
        2);
    if (!emit(args.get(0))) {
      return false;
    }
    if (args.size() == 2) {
      return emit(args.get(1));
    }
    add(KIND_LIT_INT, writer.longCount(), 0);
    writer.appendLong(0L);
    return true;
  }

  /** {@code ROUND(x [, scale])} over float/double, native only under the flag. */
  private boolean emitIncompatibleRound(RexCall call) {
    if (!NativeConfig.allowsIncompatible("ROUND")) {
      return reject(incompatibleReason("ROUND"));
    }
    List<RexNode> args = call.getOperands();
    if (args.isEmpty() || args.size() > 2) {
      return reject("ROUND requires 1 or 2 arguments");
    }
    SqlTypeName type = args.get(0).getType().getSqlTypeName();
    if (type != SqlTypeName.FLOAT && type != SqlTypeName.REAL && type != SqlTypeName.DOUBLE) {
      return reject("ROUND: only float/double operands admitted");
    }
    if (args.size() == 2 && !(args.get(1) instanceof RexLiteral)) {
      return reject("ROUND: scale must be a literal");
    }
    add(KIND_CALL, ScalarOp.ROUND_FLOAT, args.size());
    for (RexNode arg : args) {
      if (!emit(arg)) {
        return false;
      }
    }
    return true;
  }

  private boolean unpairedMetadataIdentifier(RexNode node) {
    if (node instanceof RexFieldAccess)
      return unpairedMetadataIdentifier(((RexFieldAccess) node).getReferenceExpr());
    if (!(node instanceof RexCall)) return false;
    var call = (RexCall) node;
    if (isBuiltinDefinition(
            call, org.apache.flink.table.functions.BuiltInFunctionDefinitions.TYPE_OF)
        && !call.getOperands().isEmpty()) {
      var args = call.getOperands();
      boolean serializable =
          args.size() == 2
              && args.get(1) instanceof RexLiteral
              && Boolean.TRUE.equals(((RexLiteral) args.get(1)).getValueAs(Boolean.class));
      try {
        var type =
            org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalType(
                args.get(0).getType());
        String text = serializable ? type.asSerializableString() : type.asSummaryString();
        if (JsonStringIdentity.containsUnpairedSurrogate(text)) return true;
      } catch (Exception unsupported) {
        // The ordinary encoder retains TYPEOF's unsupported-serialization behavior.
      }
    }
    if ((call.getOperator()
                == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable
                    .CURRENT_DATABASE
            || isBuiltinDefinition(
                call, org.apache.flink.table.functions.BuiltInFunctionDefinitions.CURRENT_DATABASE))
        && temporalConfig
            .getOptional(
                org.apache.flink.table.planner.utils.InternalConfigOptions
                    .TABLE_QUERY_CURRENT_DATABASE)
            .map(JsonStringIdentity::containsUnpairedSurrogate)
            .orElse(false)) return true;
    return call.getOperands().stream().anyMatch(this::unpairedMetadataIdentifier);
  }

  private boolean emitTypeOf(RexCall call) {
    var args = call.getOperands();
    if (args.size() != 1 && args.size() != 2) return reject("TYPEOF requires one or two arguments");
    if (args.size() == 2 && !(args.get(1) instanceof RexLiteral)) {
      return reject("TYPEOF requires a literal serialization flag");
    }
    var type =
        org.apache.flink.table.planner.calcite.FlinkTypeFactory.toLogicalType(
            args.get(0).getType());
    boolean serializable =
        args.size() == 2
            && Boolean.TRUE.equals(((RexLiteral) args.get(1)).getValueAs(Boolean.class));
    String result;
    try {
      result = serializable ? type.asSerializableString() : type.asSummaryString();
    } catch (Exception unsupported) {
      if (!serializable) return reject("TYPEOF cannot summarize the resolved type");
      result = null;
    }
    if (!(args.get(0) instanceof RexInputRef) && !(args.get(0) instanceof RexLiteral)) {
      add(KIND_CALL, ScalarOp.TYPE_OF, 2);
      if (!emit(args.get(0))) return false;
    }
    return emitStringLiteral(result);
  }

  private boolean emitStringLiteral(String value) {
    add(KIND_LIT_STRING, writer.stringCount(), 0);
    writer.appendString(value);
    return true;
  }

  private static String incompatibleReason(String name) {
    return name
        + ": native result may differ from the host; enable with -Dstreamfusion.expression."
        + name.toUpperCase(Locale.ROOT)
        + ".allowIncompatible=true";
  }

  /** Whether {@code node} is an integer literal whose value is at least {@code min}. */
  private static boolean isIntLiteralAtLeast(RexNode node, long min) {
    if (!(node instanceof RexLiteral)) {
      return false;
    }
    Long value = ((RexLiteral) node).getValueAs(Long.class);
    return value != null && value >= min;
  }

  /** Reuses the literal-set trim kernels for SQL's BOTH/LEADING/TRAILING syntax. */
  private boolean emitTrim(RexCall call) {
    List<RexNode> operands = call.getOperands();
    Object trimCandidate;
    Object flagCandidate;
    if (operands.size() != 3
        || !((flagCandidate = operands.get(0)) instanceof RexLiteral)
        || !((trimCandidate = operands.get(1)) instanceof RexLiteral)
        || !isCharacter(((RexLiteral) trimCandidate))
        || !isCharacter(operands.get(2))) {
      return reject("TRIM requires a literal trim set");
    }
    RexLiteral flag = ((RexLiteral) flagCandidate);

    RexLiteral trim = ((RexLiteral) trimCandidate);

    int op;
    switch (String.valueOf(flag.getValue())) {
      case "BOTH":
        op = ScalarOp.TRIM;
        break;
      case "LEADING":
        op = ScalarOp.LTRIM;
        break;
      case "TRAILING":
        op = ScalarOp.RTRIM;
        break;
      default:
        op = -1;
        break;
    }
    if (op < 0) {
      return reject("unsupported TRIM direction");
    }
    if (" ".equals(trim.getValueAs(String.class))) {
      return emitSpaceTrim(operands.get(2), op);
    }
    add(KIND_CALL, op, 2);
    return emit(operands.get(2)) && emit(trim);
  }

  private boolean emitSpaceTrim(RexNode value, int operation) {
    int opcode = operation == ScalarOp.TRIM ? ScalarOp.TRIM_WHITESPACE
        : operation == ScalarOp.LTRIM ? ScalarOp.LTRIM_WHITESPACE : ScalarOp.RTRIM_WHITESPACE;
    add(KIND_CALL, opcode, 1);
    return emit(value);
  }

  /**
   * The op code for an admitted scalar function (matched by name, since Flink delivers them as
   * {@code OTHER_FUNCTION} calls), or -1. ASCII-equivalent to the host; the Unicode edges (case
   * folding, code-point vs UTF-16 length) are recorded in divergences/07.
   */
  private static int functionOpCode(String name) {
    // Compatible (always-native) unary functions only. Functions whose native result can diverge
    // from
    // the host (UPPER/LOWER, transcendental math) are handled by the incompatible dispatch in
    // emitCall, gated behind the allowIncompatible flag — see INCOMPATIBLE_UNARY.
    switch (name.toUpperCase(Locale.ROOT)) {
      case "CHAR_LENGTH":
      case "CHARACTER_LENGTH":
        return ScalarOp.CHAR_LENGTH;
      case "REVERSE":
        return ScalarOp.REVERSE;
      case "LTRIM":
        return ScalarOp.LTRIM_WHITESPACE;
      case "RTRIM":
        return ScalarOp.RTRIM_WHITESPACE;
      case "ASCII":
        return ScalarOp.ASCII;
      case "CHR":
        return ScalarOp.CHR;
      default:
        return -1;
    }
  }

  /**
   * Emits a unary numeric function (op code {@code op}) admitted only over a float/double operand.
   * Integer and decimal contracts use separate typed or generated paths: integer rounding retains
   * its resolved width, and Java integer overflow differs from checked floating-function adapters.
   */
  private boolean emitFloatUnary(RexCall call, int op) {
    if (call.getOperands().size() != 1) {
      return reject(call.getOperator().getName() + ": requires one argument");
    }
    SqlTypeName type = call.getOperands().get(0).getType().getSqlTypeName();
    if (type != SqlTypeName.FLOAT && type != SqlTypeName.REAL && type != SqlTypeName.DOUBLE) {
      return reject(call.getOperator().getName() + ": only float/double operands admitted");
    }
    add(KIND_CALL, op, 1);
    return emit(call.getOperands().get(0));
  }

  private static int opCode(SqlKind kind) {
    switch (kind) {
      case PLUS:
        return ScalarOp.ADD;
      case MINUS:
        return ScalarOp.SUBTRACT;
      case TIMES:
        return ScalarOp.MULTIPLY;
      case DIVIDE:
        return ScalarOp.DIVIDE;
      case MOD:
        return ScalarOp.MOD;
      case GREATER_THAN:
        return ScalarOp.GREATER_THAN;
      case GREATER_THAN_OR_EQUAL:
        return ScalarOp.GREATER_OR_EQUAL;
      case LESS_THAN:
        return ScalarOp.LESS_THAN;
      case LESS_THAN_OR_EQUAL:
        return ScalarOp.LESS_OR_EQUAL;
      case EQUALS:
        return ScalarOp.EQUAL;
      case NOT_EQUALS:
        return ScalarOp.NOT_EQUAL;
      case AND:
        return ScalarOp.AND;
      case OR:
        return ScalarOp.OR;
      case NOT:
        return ScalarOp.NOT;
      case IS_NULL:
        return ScalarOp.IS_NULL;
      case IS_NOT_NULL:
        return ScalarOp.IS_NOT_NULL;
      case IS_TRUE:
        return ScalarOp.IS_TRUE;
      case IS_NOT_TRUE:
        return ScalarOp.IS_NOT_TRUE;
      case IS_FALSE:
        return ScalarOp.IS_FALSE;
      case IS_NOT_FALSE:
        return ScalarOp.IS_NOT_FALSE;
      case CASE:
        return ScalarOp.CASE;
      case LIKE:
        return ScalarOp.LIKE;
      default:
        return -1;
    }
  }

  private void add(int kind, int payloadValue, int childCount) {
    writer.node(kind, payloadValue, childCount);
  }

  private static int[] toIntArray(List<Integer> values) {
    int[] out = new int[values.size()];
    for (int i = 0; i < out.length; i++) {
      out[i] = values.get(i);
    }
    return out;
  }
}
