package tech.streamfusion.planner;

import static tech.streamfusion.planner.ExpressionTypeSemantics.*;
import static tech.streamfusion.planner.NumericExpressionSemantics.*;

import java.util.Locale;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import tech.streamfusion.planner.common.ScalarOp;

/** Chooses exact builtin evaluation from semantic facts, independently of wire storage. */
final class ScalarFunctionSemantics {
  private ScalarFunctionSemantics() {}

  static double nativeAngleFactor(RexCall call) {
    if (!directNumericDoubleResult(call, 1)) return 0.0;
    // The released Flink operators delegate to Math.toDegrees/toRadians. Both supported
    // JDKs implement each with one double multiply and this pre-rounded constant.
    if (call.getOperator() == FlinkSqlOperatorTable.DEGREES) return 57.29577951308232;
    if (call.getOperator() == FlinkSqlOperatorTable.RADIANS) return 0.017453292519943295;
    return 0.0;
  }

  static int nativeExactFloatingOperation(RexCall call) {
    if (call.getOperator() == FlinkSqlOperatorTable.ATAN2)
      return directNumericDoubleResult(call, 2) ? ScalarOp.EXACT_ATAN2 : 0;
    if (!directNumericDoubleResult(call, 1)
        || NativeConfig.allowsIncompatible(call.getOperator().getName())) return 0;
    if (call.getOperator() == FlinkSqlOperatorTable.ASIN) return ScalarOp.EXACT_ASIN;
    if (call.getOperator() == FlinkSqlOperatorTable.ACOS) return ScalarOp.EXACT_ACOS;
    if (call.getOperator() == FlinkSqlOperatorTable.ATAN) return ScalarOp.EXACT_ATAN;
    if (Runtime.version().feature() == 11 || Runtime.version().feature() == 17) {
      if (call.getOperator() == FlinkSqlOperatorTable.SINH) return ScalarOp.EXACT_SINH;
      if (call.getOperator() == FlinkSqlOperatorTable.COSH) return ScalarOp.EXACT_COSH;
      if (call.getOperator() == FlinkSqlOperatorTable.TANH) return ScalarOp.EXACT_TANH;
    }
    return 0;
  }

  static Integer nativeFloatingRoundPosition(RexCall call) {
    if (!nativeFloatingRound(call)) return null;
    if (call.getOperands().size() == 1) return 0;
    RexNode scale = call.getOperands().get(1);
    if (!(scale instanceof RexLiteral)) return null;
    Integer position = ((RexLiteral) scale).getValueAs(Integer.class);
    return position != null && position >= Short.MIN_VALUE && position <= Short.MAX_VALUE
        ? position : null;
  }

  static boolean nativeFloatingRoundRuntimePosition(RexCall call) {
    if (!nativeFloatingRound(call) || call.getOperands().size() != 2) return false;
    RexNode scale = call.getOperands().get(1);
    IntegralPositionRange range = integralPositionRange(scale);
    if (range != null && (range.isNullOnly()
        || range.lower >= Short.MIN_VALUE
            && (range.upper <= Short.MAX_VALUE
                || call.getOperator() == FlinkSqlOperatorTable.TRUNCATE))) return true;
    if (scale instanceof RexCall && scale.getKind() == SqlKind.CAST
        && scale.getType().getSqlTypeName() == SqlTypeName.INTEGER) {
      scale = ((RexCall) scale).getOperands().get(0);
    }
    return scale instanceof RexInputRef && (scale.getType().getSqlTypeName() == SqlTypeName.SMALLINT
        || scale.getType().getSqlTypeName() == SqlTypeName.TINYINT);
  }

  static boolean certifiedFloatingRoundRuntimePosition(RexCall call) {
    return nativeFloatingRound(call) && call.getOperands().size() == 2
        && integralPositionRange(call.getOperands().get(1)) != null;
  }

  private static boolean nativeFloatingRound(RexCall call) {
    if (call.getOperator() != FlinkSqlOperatorTable.ROUND
        && call.getOperator() != FlinkSqlOperatorTable.TRUNCATE) return false;
    return (Runtime.version().feature() == 11 || Runtime.version().feature() == 17)
        && !call.getOperands().isEmpty()
        && call.getOperands().size() <= 2
        && ScalarCastRules.floating(call.getType().getSqlTypeName())
        && call.getType().getSqlTypeName() == call.getOperands().get(0).getType().getSqlTypeName()
        && (call.getOperator() != FlinkSqlOperatorTable.ROUND || !NativeConfig.allowsIncompatible("ROUND"));
  }

  private static boolean directNumericDoubleResult(RexCall call, int arity) {
    if (call.getOperands().size() != arity || call.getType().getSqlTypeName() != SqlTypeName.DOUBLE)
      return false;
    return call.getOperands().stream().allMatch(input ->
        (input instanceof RexInputRef || input instanceof RexLiteral)
            && SqlTypeFamily.NUMERIC.contains(input.getType()));
  }

  static boolean nativeFromBase64(RexCall call) {
    return call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.FROM_BASE64
        && call.getOperands().size() == 1
        && (SqlTypeFamily.CHARACTER.contains(call.getOperands().get(0).getType())
            || SqlTypeFamily.BINARY.contains(call.getOperands().get(0).getType()));
  }

  static boolean needsExactScalarFunction(RexCall call) {
    if (call.getKind() == SqlKind.LIKE && call.getOperands().size() == 3
        || call.getKind() == SqlKind.SIMILAR) return true;
    if (call.getOperands().isEmpty()) return false;
    SqlTypeName input = call.getOperands().get(0).getType().getSqlTypeName();
    boolean integral;
    switch (input) {
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      case BIGINT:
        integral = true;
        break;
      default:
        integral = false;
        break;
    }
    boolean exact = integral || input == SqlTypeName.DECIMAL;
    if (call.getKind() == SqlKind.MINUS_PREFIX)
      return exact && !nativeIntegralNegate(call) && !nativeDecimalNegate(call);
    switch (call.getOperator().getName().toUpperCase(Locale.ROOT)) {
      case "ABS":
        return exact && !nativeIntegralAbs(call) && !nativeDecimalAbs(call);
      case "SIGN":
        return exact && !nativeIntegralSign(call) && !nativeDecimalSign(call);
      case "FLOOR":
      case "CEIL":
      case "CEILING":
        return integral && call.getOperands().size() == 1 && !nativeIntegralRounding(call);
      case "TRUNCATE":
        return (integral
                || SqlTypeFamily.APPROXIMATE_NUMERIC.contains(call.getOperands().get(0).getType()))
            && !nativeIntegralRounding(call)
            && !nativeIntegralTruncatePosition(call)
            && nativeFloatingRoundPosition(call) == null
            && !nativeFloatingRoundRuntimePosition(call);
      case "ROUND":
        return input != SqlTypeName.DECIMAL
            && SqlTypeFamily.NUMERIC.contains(call.getOperands().get(0).getType())
            && !nativeIntegralRounding(call)
            && !nativeIntegralRoundPosition(call)
            && nativeFloatingRoundPosition(call) == null
            && !nativeFloatingRoundRuntimePosition(call)
            && !NativeConfig.allowsIncompatible("ROUND");
      case "EXP":
      case "LN":
      case "LOG10":
      case "SIN":
      case "COS":
      case "TAN":
        return SqlTypeFamily.NUMERIC.contains(call.getOperands().get(0).getType())
            && !NativeConfig.allowsIncompatible(call.getOperator().getName());
      case "ASIN":
      case "ACOS":
      case "ATAN":
        return SqlTypeFamily.NUMERIC.contains(call.getOperands().get(0).getType())
            && !NativeConfig.allowsIncompatible(call.getOperator().getName())
            && nativeExactFloatingOperation(call) == 0;
      case "COSH":
      case "SINH":
      case "TANH":
        return SqlTypeFamily.NUMERIC.contains(call.getOperands().get(0).getType())
            && nativeExactFloatingOperation(call) == 0;
      case "COT":
      case "LOG":
      case "LOG2":
        return SqlTypeFamily.NUMERIC.contains(call.getOperands().get(0).getType());
      case "ATAN2":
        return SqlTypeFamily.NUMERIC.contains(call.getOperands().get(0).getType())
            && nativeExactFloatingOperation(call) == 0;
      case "DEGREES":
      case "RADIANS":
        return SqlTypeFamily.NUMERIC.contains(call.getOperands().get(0).getType())
            && nativeAngleFactor(call) == 0.0;
      case "TRY_CAST":
        return input == SqlTypeName.BOOLEAN
            && SqlTypeFamily.CHARACTER.contains(call.getType())
            && !nativeBooleanCharacterCast(call);
      case "REGEXP":
      case "REGEXP_REPLACE":
      case "REGEXP_COUNT":
      case "REGEXP_INSTR":
      case "REGEXP_SUBSTR":
        return true;
      case "REGEXP_EXTRACT_ALL":
      case "STR_TO_MAP":
        return true;
      case "PARSE_URL":
        return true;
      case "PRINTF":
        return nativePrintf(call) == 0;
      case "STARTSWITH":
      case "ENDSWITH":
        return false;
      case "ELT":
        return input == SqlTypeName.INTEGER && SqlTypeFamily.BINARY.contains(call.getType());
      case "FROM_BASE64":
        return !nativeFromBase64(call);
      case "IS_DECIMAL":
      case "IS_DIGIT":
      case "IS_ALPHA":
        return !nativeStringClassification(call) && !nativeNumericClassification(call);
      case "SHA2":
        return call.getOperands().size() == 2
            && (!(call.getOperands().get(1) instanceof RexLiteral)
                || ((RexLiteral) call.getOperands().get(1)).isNull());
      case "SPLIT_INDEX":
        return call.getOperands().size() == 3
            && SqlTypeFamily.INTEGER.contains(call.getOperands().get(1).getType());
      case "BTRIM":
      case "LTRIM":
      case "RTRIM":
        return call.getOperands().size() == 2 && !(call.getOperands().get(1) instanceof RexLiteral);
      case "TRIM":
        return isRuntimeSqlTrim(call);
      case "GREATEST":
      case "LEAST":
        return SqlTypeFamily.CHARACTER.contains(call.getType())
            || temporalTypeCode(call.getType()) >= 0
            || call.getType().getSqlTypeName() == SqlTypeName.DECIMAL
                && !nativeMixedExactExtremum(call)
                && call.getOperands().stream()
                    .anyMatch(
                        operand ->
                            !org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(
                                operand.getType(), call.getType()));
      default:
        return false;
    }
  }

  static boolean containsExactScalarFunction(RexNode node) {
    return node instanceof RexCall
        && (needsExactScalarFunction(((RexCall) node))
            || ((RexCall) node)
                .getOperands().stream()
                    .anyMatch(ScalarFunctionSemantics::containsExactScalarFunction));
  }

  static boolean isRuntimeSqlTrim(RexCall call) {
    return call.getOperator()
            == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRIM
        && call.getOperands().size() == 3
        && call.getOperands().get(0) instanceof RexLiteral
        && !(call.getOperands().get(1) instanceof RexLiteral)
        && isCharacter(call.getOperands().get(1))
        && isCharacter(call.getOperands().get(2));
  }
}
