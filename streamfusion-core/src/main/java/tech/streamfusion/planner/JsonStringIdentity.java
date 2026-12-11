package tech.streamfusion.planner;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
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
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;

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
    return finalUnionJsonInputs(root, finalOutput) == null;
  }

  public static Set<RelNode> finalUnionJsonInputs(RelNode root, boolean finalOutput) {
    Set<RelNode> calcs = Collections.newSetFromMap(new IdentityHashMap<>());
    return collectUnionProjections(root, null, finalOutput, finalOutput, false, calcs) ? calcs : null;
  }

  private static boolean collectUnionProjections(
      RelNode node, RelNode parent, boolean finalOutput, boolean forwarding, boolean groupInput,
      Set<RelNode> calcs) {
    if (node instanceof StreamPhysicalCalc
        && !(parent == null && finalOutput)
        && !(parent instanceof StreamPhysicalSink)) {
      StreamPhysicalCalc calc = ((StreamPhysicalCalc) node);

      var program = calc.getProgram();
      for (var projection : program.getProjectList()) {
        RexNode expression = program.expandLocalRef(projection);
        // A decoded cast is Java-backed in Flink; Arrow UTF-8 alone cannot preserve its cache
        // for representation-sensitive downstream comparators. Fused consumers stay in the Calc.
        if (containsCharacter(expression.getType())
            && (containsSensitiveString(expression)
                || containsRepresentedCase(expression)
                || containsDecodedBinaryCast(expression))) {
          if (!(forwarding && serializedUnionString(expression)
              || groupInput && serializedGroupString(expression))) return false;
          calcs.add(node);
        }
      }
      if (calcs.contains(node)) {
        for (var projection : program.getProjectList()) {
          RexNode expression = program.expandLocalRef(projection);
          if (forwarding && serializedUnionString(expression)
              || groupInput && serializedGroupString(expression)
              || expression instanceof RexLiteral && ((RexLiteral) expression).isNull()) continue;
          if (containsCharacter(expression.getType()) || hasCharacterInput(expression)) return false;
        }
        if (program.getCondition() != null
            && hasCharacterInput(program.expandLocalRef(program.getCondition()))) return false;
      }
    }
    boolean next = node instanceof StreamPhysicalSink
        || forwarding && node instanceof Union && ((Union) node).all;
    boolean nextGroupInput = forwarding && node instanceof StreamPhysicalGroupAggregate
            && LegacyBinaryResults.countsRows((StreamPhysicalGroupAggregate) node)
        || groupInput && node instanceof Exchange;
    for (RelNode input : node.getInputs()) {
      if (!collectUnionProjections(input, node, false, next, nextGroupInput, calcs)) return false;
    }
    return true;
  }

  private static boolean hasCharacterInput(RexNode expression) {
    if (expression instanceof RexInputRef) return containsCharacter(expression.getType());
    if (expression instanceof RexFieldAccess)
      return hasCharacterInput(((RexFieldAccess) expression).getReferenceExpr());
    return expression instanceof RexCall
        && ((RexCall) expression).getOperands().stream().anyMatch(JsonStringIdentity::hasCharacterInput);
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

  private static boolean serializedGroupString(RexNode expression) {
    expression = unwrapWideningVarchar(expression);
    // A COUNT(*) group materializes these keys exactly as Flink's binary row key serializer.
    return decodedBase64Leaf(expression)
        || expression instanceof RexCall && representedPaddingOrOverlay((RexCall) expression);
  }

  private static boolean representedPaddingOrOverlay(RexCall call) {
    int edit = NativeStringFusion.representedEdit(call);
    return (edit == tech.streamfusion.planner.common.ScalarOp.LPAD
            || edit == tech.streamfusion.planner.common.ScalarOp.RPAD
            || edit == tech.streamfusion.planner.common.ScalarOp.OVERLAY)
        && RexExpression.isRepresentedString(call);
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
