package tech.streamfusion.planner;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalCalc;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalGroupAggregate;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalJoin;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalRank;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSortLimit;

/**
 * Keeps sensitive Java UTF-16 results inside a generated expression or at the final output
 * boundary.
 */
public final class JsonStringIdentity {
  private JsonStringIdentity() {}

  public static boolean containsSensitiveString(RexNode expression) {
    if (isNonNullCharacterLiteral(expression)) {
      RexLiteral literal = ((RexLiteral) expression);

      return containsUnpairedSurrogate(literal.getValueAs(String.class));
    }
    if (expression instanceof RexFieldAccess) {
      RexFieldAccess access = ((RexFieldAccess) expression);

      return containsSensitiveString(access.getReferenceExpr());
    }
    if (!(expression instanceof RexCall)) return false;
    RexCall call = ((RexCall) expression);

    if (call.getOperator().getName().equals("REGEXP_EXTRACT_ALL")
        || call.getOperator().getName().equals("STR_TO_MAP")) return true;
    if (SqlTypeFamily.CHARACTER.contains(call.getType())
        && (call.getOperator().getName().equals("JSON_VALUE")
            || call.getOperator().getName().equals("JSON_QUERY")
            || call.getOperator().getName().equals("JSON_UNQUOTE")
            || call.getOperator().getName().equals("PRINTF")
            || call.getOperator() == FlinkSqlOperatorTable.PRINT
            || (call.getOperator().getName().equals("LPAD")
                    || call.getOperator().getName().equals("RPAD")
                    || call.getOperator().getName().equals("OVERLAY"))
                && !NativeStringFusion.asciiPaddingOrOverlay(call)
            // Runtime charsets include CESU-8, which can return isolated UTF-16 surrogates.
            || call.getOperator().getName().equals("DECODE")
                && call.getOperands().size() == 2
                && !(call.getOperands().get(1) instanceof RexLiteral)
            || call.getOperator().getName().equals("FROM_BASE64"))) {
      return true;
    }
    return call.getOperands().stream().anyMatch(JsonStringIdentity::containsSensitiveString);
  }

  public static boolean containsRepresentedCase(RexNode expression) {
    if (expression instanceof RexFieldAccess) {
      return containsRepresentedCase(((RexFieldAccess) expression).getReferenceExpr());
    }
    if (!(expression instanceof RexCall)) return false;
    var call = (RexCall) expression;
    return RexExpression.isRepresentedCase(call)
        || call.getOperands().stream().anyMatch(JsonStringIdentity::containsRepresentedCase);
  }

  static boolean isNonNullCharacterLiteral(RexNode expression) {
    if (!(expression instanceof RexLiteral)) return false;
    RexLiteral literal = (RexLiteral) expression;
    // SEARCH carries a SARG literal whose relational type is the searched column's type.
    return !literal.isNull()
        && SqlTypeFamily.CHARACTER.contains(literal.getType())
        && literal.getTypeName().getFamily() == SqlTypeFamily.CHARACTER;
  }

  static boolean containsUnpairedSurrogate(String value) {
    for (int i = 0; i < value.length(); i++) {
      char unit = value.charAt(i);
      if (Character.isHighSurrogate(unit)) {
        if (++i == value.length() || !Character.isLowSurrogate(value.charAt(i))) return true;
      } else if (Character.isLowSurrogate(unit)) {
        return true;
      }
    }
    return false;
  }

  private static boolean containsDecodedBinaryCast(RexNode expression) {
    if (expression instanceof RexFieldAccess)
      return containsDecodedBinaryCast(((RexFieldAccess) expression).getReferenceExpr());
    if (!(expression instanceof RexCall)) return false;
    var call = (RexCall) expression;
    return decodedBinaryCast(call)
        || call.getOperands().stream().anyMatch(JsonStringIdentity::containsDecodedBinaryCast);
  }

  private static boolean decodedBinaryCast(RexCall call) {
    return (call.getKind() == SqlKind.CAST
            || call.getOperator() == FlinkSqlOperatorTable.TRY_CAST)
        && SqlTypeFamily.CHARACTER.contains(call.getType())
        && call.getOperands().size() == 1
        && SqlTypeFamily.BINARY.contains(call.getOperands().get(0).getType());
  }

  static boolean crossesOperatorBoundary(RelNode root, boolean finalOutput) {
    return boundaryProof(root, finalOutput) == null;
  }

  public static final class BoundaryProof {
    private final Set<RelNode> projections = Collections.newSetFromMap(new IdentityHashMap<>());
    private boolean rowSinkRequired;

    public Set<RelNode> projections() {
      return projections;
    }

    public boolean rowSinkRequired() {
      return rowSinkRequired;
    }
  }

  public static BoundaryProof boundaryProof(RelNode root, boolean finalOutput) {
    var proof = new BoundaryProof();
    return collectProjections(root, null, finalOutput, finalOutput, null, false, proof) ? proof : null;
  }

  private static boolean collectProjections(
      RelNode node, RelNode parent, boolean finalOutput, boolean forwarding,
      RelNode serializedBoundary, boolean terminalBoundary, BoundaryProof proof) {
    if (node instanceof StreamPhysicalCalc
        && !(parent == null && finalOutput)
        && !(parent instanceof StreamPhysicalSink)) {
      StreamPhysicalCalc calc = ((StreamPhysicalCalc) node);

      var program = calc.getProgram();
      var projections = program.getProjectList();
      for (int index = 0; index < projections.size(); index++) {
        var projection = projections.get(index);
        RexNode expression = program.expandLocalRef(projection);
        // A decoded cast is Java-backed in Flink; Arrow UTF-8 alone cannot preserve its cache
        // for representation-sensitive downstream comparators. Fused consumers stay in the Calc.
        if (containsCharacter(expression.getType())
            && (containsSensitiveString(expression)
                || containsRepresentedCase(expression)
                || containsDecodedBinaryCast(expression))) {
          boolean serialized =
              serializedBoundaryString(expression, index, serializedBoundary, terminalBoundary);
          if (!serialized && !(forwarding && serializedUnionString(expression))) return false;
          if (!serialized || decodedBase64Leaf(expression)) proof.rowSinkRequired = true;
          proof.projections.add(node);
        }
      }
      if (proof.projections.contains(node)) {
        for (int index = 0; index < projections.size(); index++) {
          var projection = projections.get(index);
          RexNode expression = program.expandLocalRef(projection);
          if (forwarding
                  && (serializedUnionString(expression)
                      || safeUnionValue(expression, calc.getInput()))
              || serializedBoundaryString(expression, index, serializedBoundary, terminalBoundary)
              || expression instanceof RexLiteral && ((RexLiteral) expression).isNull()) continue;
          if (containsCharacter(expression.getType()) || hasCharacterInput(expression)) return false;
        }
        if (program.getCondition() != null
            && hasCharacterInput(program.expandLocalRef(program.getCondition()))) return false;
      }
    }
    boolean next = node instanceof StreamPhysicalSink || forwarding && isUnionAll(node);
    RelNode nextBoundary = null;
    if (node instanceof StreamPhysicalGroupAggregate
            && (forwarding || serializesInput(node.getInput(0)))
        || shufflesOrderedRows(node)
        || node instanceof StreamPhysicalJoin
            && node.getInputs().stream().allMatch(JsonStringIdentity::serializesInput)) {
      nextBoundary = node;
    } else if (node instanceof Exchange || isUnionAll(node) || forwardsRowsWithoutText(node)) {
      nextBoundary = serializedBoundary;
    }
    boolean nextTerminalBoundary = nextBoundary == node ? forwarding : terminalBoundary;
    for (RelNode input : node.getInputs()) {
      if (!collectProjections(input, node, false, next, nextBoundary, nextTerminalBoundary, proof)) {
        return false;
      }
    }
    return true;
  }

  private static boolean isUnionAll(RelNode node) {
    return node instanceof Union && ((Union) node).all;
  }

  private static boolean shufflesOrderedRows(RelNode node) {
    return (node instanceof StreamPhysicalRank || node instanceof StreamPhysicalSortLimit)
        && serializesInput(node.getInput(0));
  }

  private static boolean serializesInput(RelNode input) {
    if (!(input instanceof Exchange)) return false;
    var distribution = ((Exchange) input).getDistribution().getType();
    return distribution == RelDistribution.Type.HASH_DISTRIBUTED
        || distribution == RelDistribution.Type.SINGLETON;
  }

  private static boolean forwardsRowsWithoutText(RelNode node) {
    if (!(node instanceof StreamPhysicalCalc)) return false;
    var program = ((StreamPhysicalCalc) node).getProgram();
    return program.projectsOnlyIdentity() && (program.getCondition() == null
        || !hasCharacterInput(program.expandLocalRef(program.getCondition())));
  }

  private static boolean hasCharacterInput(RexNode expression) {
    if (expression instanceof RexInputRef) return containsCharacter(expression.getType());
    if (expression instanceof RexFieldAccess)
      return hasCharacterInput(((RexFieldAccess) expression).getReferenceExpr());
    return expression instanceof RexCall
        && ((RexCall) expression).getOperands().stream().anyMatch(JsonStringIdentity::hasCharacterInput);
  }

  private static boolean safeUnionValue(RexNode expression, RelNode input) {
    RexNode value = unwrapWideningVarchar(expression);
    return isNonNullCharacterLiteral(value) && !containsSensitiveString(value)
        || value instanceof RexInputRef
            && SqlTypeFamily.CHARACTER.contains(value.getType())
            && HostStringInputs.guaranteesUtf8(input);
  }

  /** Generated JSON_VALUE can forward its owned scalar result through a row-sink UNION. */
  public static boolean scalarJsonProjection(org.apache.calcite.rel.core.Calc calc) {
    var program = calc.getProgram();
    if (program.getCondition() != null) return false;
    boolean json = false;
    for (var projection : program.getProjectList()) {
      RexNode value = unwrapWideningVarchar(program.expandLocalRef(projection));
      if (value instanceof RexInputRef || value instanceof RexLiteral) continue;
      if (!(value instanceof RexCall) || !characterJsonValue((RexCall) value)) return false;
      json = true;
    }
    return json;
  }

  private static boolean serializedUnionString(RexNode expression) {
    expression = unwrapWideningVarchar(expression);
    if (!(expression instanceof RexCall)
        || !SqlTypeFamily.CHARACTER.contains(expression.getType())) return false;
    var call = (RexCall) expression;
    if (decodedBinaryCast(call)) {
      RexNode operand = call.getOperands().get(0);
      return operand instanceof RexInputRef || operand instanceof RexLiteral;
    }
    if (decodedBase64Leaf(call)) return true;
    if (representedPaddingOrOverlay(call)) return true;
    return characterJsonValue(call)
        && (call.getOperands().get(0) instanceof RexInputRef
            || literalJsonDocument(call.getOperands().get(0)))
        && call.getOperands().stream().noneMatch(operand -> operand instanceof RexLiteral
            && containsSensitiveString(operand));
  }

  private static boolean serializedBoundaryString(
      RexNode expression, int index, RelNode boundary, boolean terminalBoundary) {
    if (boundary == null) return false;
    expression = unwrapWideningVarchar(expression);
    if (boundary instanceof StreamPhysicalRank || boundary instanceof StreamPhysicalSortLimit
        || boundary instanceof StreamPhysicalJoin) {
      // The comparators and retained rows observe the serialized StringData after the exchange.
      return serializedStringProducer(expression);
    }
    if (!(boundary instanceof StreamPhysicalGroupAggregate)) return false;
    var group = (StreamPhysicalGroupAggregate) boundary;
    if (java.util.Arrays.stream(group.grouping()).noneMatch(key -> key == index)) {
      return false;
    }
    if (decodedBase64Leaf(expression)) return terminalBoundary && LegacyBinaryResults.countsRows(group);
    if (!serializesInput(group.getInput(0))
        || !serializedStringProducer(expression)) {
      return false;
    }
    // Group keys use Flink's serialized bytes. The accumulators use independent inputs.
    var input = group.getInput().getRowType().getFieldList();
    var calls = group.aggCalls();
    if (calls.isEmpty()) return false;
    for (int i = 0; i < calls.size(); i++) {
      var call = calls.apply(i);
      if (call.isDistinct() || call.filterArg >= 0
          || call.getArgList().contains(index)
          || !call.getCollation().getFieldCollations().isEmpty()) return false;
      switch (call.getAggregation().getKind()) {
        case COUNT:
          break;
        case SUM:
        case SUM0:
          if (call.getArgList().size() != 1
              || !SqlTypeFamily.INTEGER.contains(input.get(call.getArgList().get(0)).getType())) {
            return false;
          }
          break;
        default:
          return false;
      }
    }
    return true;
  }

  private static boolean serializedStringProducer(RexNode expression) {
    if (!(expression instanceof RexCall)) return false;
    var call = (RexCall) expression;
    return serializedRepresentedString(call) || NumericExpressionSemantics.nativePrintf(call, true) != 0;
  }

  private static boolean representedPaddingOrOverlay(RexCall call) {
    int edit = NativeStringFusion.representedEdit(call);
    return (edit == tech.streamfusion.planner.common.ScalarOp.LPAD
            || edit == tech.streamfusion.planner.common.ScalarOp.RPAD
            || edit == tech.streamfusion.planner.common.ScalarOp.OVERLAY)
        && RexExpression.isRepresentedString(call);
  }

  static boolean serializedRepresentedString(RexNode expression) {
    var value = unwrapWideningVarchar(expression);
    if (!(value instanceof RexCall)) return false;
    var call = (RexCall) value;
    return representedPaddingOrOverlay(call) || NativeStringFusion.supportsPrintfTextPrefix(call)
        || NativeStringFusion.printfCharacter(call) != null;
  }

  private static boolean decodedBase64Leaf(RexNode expression) {
    expression = unwrapWideningVarchar(expression);
    if (!(expression instanceof RexCall)
        || !ScalarFunctionSemantics.nativeFromBase64((RexCall) expression)) return false;
    RexNode source = ((RexCall) expression).getOperands().get(0);
    return source instanceof RexInputRef || source instanceof RexLiteral;
  }

  static boolean widensSerializedUnionString(RexCall call) {
    RexNode source = unwrapWideningVarchar(call);
    return source != call && serializedUnionString(source);
  }

  private static RexNode unwrapWideningVarchar(RexNode expression) {
    while (expression instanceof RexCall && expression.getKind() == SqlKind.CAST) {
      RexNode input = ((RexCall) expression).getOperands().get(0);
      if (expression.getType().getSqlTypeName() != SqlTypeName.VARCHAR
          || input.getType().getSqlTypeName() != SqlTypeName.VARCHAR
          || input.getType().getPrecision() > expression.getType().getPrecision()) break;
      expression = input;
    }
    return expression;
  }

  private static boolean literalJsonDocument(RexNode expression) {
    if (expression instanceof RexLiteral) return !containsSensitiveString(expression);
    if (!(expression instanceof RexCall) || expression.getKind() != SqlKind.CASE) return false;
    var operands = ((RexCall) expression).getOperands();
    for (int i = 0; i < operands.size() - 1; i += 2) {
      if (hasCharacterInput(operands.get(i)) || !literalJsonDocument(operands.get(i + 1)))
        return false;
    }
    return literalJsonDocument(operands.get(operands.size() - 1));
  }

  static boolean jsonValueWithColumnInput(RexNode expression) {
    expression = unwrapWideningVarchar(expression);
    return expression instanceof RexCall
        && characterJsonValue((RexCall) expression)
        && ((RexCall) expression).getOperands().get(0) instanceof RexInputRef;
  }

  private static boolean characterJsonValue(RexCall call) {
    return SqlTypeFamily.CHARACTER.contains(call.getType())
        && call.getOperator().getName().equals("JSON_VALUE")
        && tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator()) == null;
  }

  static boolean containsBinaryString(RexNode expression) {
    if (expression instanceof RexFieldAccess) {
      RexFieldAccess access = ((RexFieldAccess) expression);

      return containsBinaryString(access.getReferenceExpr());
    }
    return expression instanceof RexCall
        && (((RexCall) expression).getOperator().getName().equals("FROM_BASE64")
            || ((RexCall) expression)
                .getOperands().stream().anyMatch(JsonStringIdentity::containsBinaryString));
  }

  public static boolean projectsBinaryString(RelNode node) {
    if (node instanceof StreamPhysicalCalc) {
      StreamPhysicalCalc calc = ((StreamPhysicalCalc) node);

      var program = calc.getProgram();
      for (var projection : program.getProjectList()) {
        RexNode expression = program.expandLocalRef(projection);
        if (containsCharacter(expression.getType()) && containsBinaryString(expression)) return true;
      }
    }
    return node.getInputs().stream().anyMatch(JsonStringIdentity::projectsBinaryString);
  }

  /** A verified decoder at the final sink edge produces raw bytes without a Java string cache. */
  public static boolean hasOnlyDirectDecodedByteOutputs(RelNode node) {
    if (!(node instanceof StreamPhysicalCalc)) return false;
    var program = ((StreamPhysicalCalc) node).getProgram();
    boolean hasDecode = false;
    for (var projection : program.getProjectList()) {
      var expression = program.expandLocalRef(projection);
      if (!containsCharacter(expression.getType())) continue;
      if (!containsBinaryString(expression)) {
        if (containsSensitiveString(expression) || containsRepresentedCase(expression)
            || containsDecodedBinaryCast(expression)) return false;
        continue;
      }
      var decoded = unwrapWideningVarchar(expression);
      if (!(decoded instanceof RexCall) || !ScalarFunctionSemantics.nativeFromBase64((RexCall) decoded))
        return false;
      hasDecode = true;
    }
    return hasDecode;
  }

  public static boolean containsCharacter(RelDataType type) {
    if (SqlTypeFamily.CHARACTER.contains(type)) return true;
    if (type.getComponentType() != null && containsCharacter(type.getComponentType())) return true;
    if (type.getKeyType() != null && containsCharacter(type.getKeyType())) return true;
    if (type.getValueType() != null && containsCharacter(type.getValueType())) return true;
    return type.isStruct()
        && type.getFieldList().stream().anyMatch(field -> containsCharacter(field.getType()));
  }
}
