package tech.streamfusion.planner;

import java.util.List;
import java.util.Set;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Calc;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.rex.RexUtil;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import tech.streamfusion.operator.EncodedPredicate;
import tech.streamfusion.planner.common.Admission;
import tech.streamfusion.planner.common.CertifiedOp;
import tech.streamfusion.planner.common.EncodedExpression;
import tech.streamfusion.planner.common.ExpressionKind;
import tech.streamfusion.planner.common.ScalarOp;

/** Shared expression admission without exposing the mutable encoder or stream rewrite rules. */
public final class ExpressionPlanning {
  private ExpressionPlanning() {}

  public static RexNode expandSearch(RexBuilder builder, RexProgram program, RexNode expression) {
    return SearchArguments.expandSearch(builder, program, expression);
  }

  public static org.apache.flink.table.planner.codegen.CodeGeneratorContext codeGeneratorContext(
      org.apache.flink.configuration.ReadableConfig config,
      ClassLoader classLoader,
      String defaultClassLoaderTerm,
      boolean recursiveContainers) {
    return new JvmFunctionCodeGeneratorContext(
        config, classLoader, defaultClassLoaderTerm, recursiveContainers);
  }

  public static Admission<EncodedExpression> prepareCalc(Calc calc, boolean javaJsonInput) {
    return RexExpression.prepareCalc(calc, javaJsonInput).map(expression -> expression);
  }

  public static boolean usesPairwiseStringComparison(Calc calc) {
    return RexExpression.usesPairwiseStringComparison(calc);
  }

  public static boolean requiresOriginalStringInputs(int[] kinds, int[] payload, long[] longs) {
    for (int i = 0; i < kinds.length; i++) {
      int kind = kinds[i];
      if (kind == ExpressionKind.STRING_COMPARISON.code()
          || kind == ExpressionKind.STRING_FUSION.code()
          || kind == ExpressionKind.REPRESENTED_STRING_CASE.code()
          || kind == ExpressionKind.REPRESENTED_STRING_EDIT.code()
          || kind == ExpressionKind.SERIALIZED_STRING_EDIT.code()
              && payload[i] != ScalarOp.CHARACTER_CAST_WIDTH
          || kind == ExpressionKind.STRING_TRIM.code()
          || kind == ExpressionKind.CERTIFIED_BUILTIN.code()
              && certifiedNeedsOriginalStrings((int) longs[payload[i] + 2])) {
        return true;
      }
    }
    return false;
  }

  private static boolean certifiedNeedsOriginalStrings(int operation) {
    switch (operation) {
      case CertifiedOp.HIVE_TRIM_EMPTY:
      case CertifiedOp.ROUND_INTEGER:
      case CertifiedOp.TRUNCATE_INTEGER:
      case CertifiedOp.HALF_POWER:
      case CertifiedOp.HALF_POWER_INTEGER:
      case CertifiedOp.HALF_POWER_DECIMAL:
      case CertifiedOp.ARM_EXP:
      case CertifiedOp.ARM_TAN:
      case CertifiedOp.ARM_COT:
      case CertifiedOp.ARM_POWER:
      case CertifiedOp.ARM_LN:
      case CertifiedOp.ARM_LOG:
      case CertifiedOp.ARM_LOG10:
      case CertifiedOp.ARM_LOG2:
      case CertifiedOp.ARM_SIN:
      case CertifiedOp.ARM_COS:
      case CertifiedOp.ARM_SIN_FUSED:
      case CertifiedOp.ARM_COS_FUSED:
      case CertifiedOp.ROUND_FLOATING:
      case CertifiedOp.TRUNCATE_FLOATING_JDK11:
      case CertifiedOp.TRUNCATE_FLOATING_JDK17:
        return false;
      default:
        return true;
    }
  }

  public static EncodedExpression encodeCalc(Calc calc) {
    return RexExpression.encodeCalc(calc);
  }

  public static EncodedExpression encodeCalc(Calc calc, boolean javaJsonInput) {
    return RexExpression.encodeCalc(calc, javaJsonInput);
  }

  public static Admission<EncodedExpression> prepare(RexNode expression, RelNode context) {
    return RexExpression.prepare(expression, context).map(value -> value);
  }

  public static EncodedExpression encode(RexNode expression) {
    return RexExpression.encode(expression);
  }

  public static EncodedExpression encode(RexNode expression, RelNode context) {
    return RexExpression.encode(expression, context);
  }

  public static EncodedExpression encodeJoinPredicate(RexNode expression, RelNode context) {
    EncodedExpression predicate = encode(expression, context);
    if (predicate != null) return predicate;
    return encodeSerializedJsonPredicate(expression, context);
  }

  public static EncodedExpression encodeSerializedJsonPredicate(RexNode expression, RelNode context) {
    if (!context.getInputs().stream().allMatch(ExpressionPlanning::serializesRows)) return null;
    return RexExpression.encodeSerializedJsonPredicate(expression, context);
  }

  public static EncodedExpression encodeSerializedJsonPredicate(
      RexNode expression, org.apache.flink.table.api.TableConfig config, ClassLoader loader) {
    return RexExpression.encodeSerializedJsonPredicate(expression, config, loader);
  }

  private static boolean serializesRows(RelNode input) {
    if (input instanceof Calc && ((Calc) input).getProgram().projectsOnlyIdentity()) {
      return serializesRows(input.getInput(0));
    }
    if (!(input instanceof Exchange)) return false;
    var distribution = ((Exchange) input).getDistribution().getType();
    return distribution == RelDistribution.Type.HASH_DISTRIBUTED
        || distribution == RelDistribution.Type.BROADCAST_DISTRIBUTED
        || distribution == RelDistribution.Type.SINGLETON;
  }

  public static EncodedExpression encodeHostCalc(Calc calc, String reason) {
    return RexExpression.encodeHostCalc(calc, reason);
  }

  public static EncodedExpression encodeByteBackedHostCalc(Calc calc) {
    return RexExpression.encodeHostCalc(calc, "unverified UTF-8 text input", true);
  }

  public static boolean containsPrint(RexProgram program) {
    return program.getExprList().stream().anyMatch(expression -> {
      RexCall call = RexUtil.findOperatorCall(FlinkSqlOperatorTable.PRINT, expression);
      return call != null && call.getOperator() == FlinkSqlOperatorTable.PRINT;
    });
  }

  public static boolean containsRuntimeTrim(RexProgram program) {
    return program.getProjectList().stream().map(program::expandLocalRef)
            .anyMatch(ExpressionPlanning::containsRuntimeTrim)
        || program.getCondition() != null
            && containsRuntimeTrim(program.expandLocalRef(program.getCondition()));
  }

  private static boolean containsRuntimeTrim(RexNode expression) {
    if (expression instanceof RexFieldAccess)
      return containsRuntimeTrim(((RexFieldAccess) expression).getReferenceExpr());
    if (!(expression instanceof RexCall)) return false;
    var call = (RexCall) expression;
    return RexExpression.isDynamicTrim(call)
        || call.getOperands().stream().anyMatch(ExpressionPlanning::containsRuntimeTrim);
  }

  public static boolean containsUserFunction(RexNode expression) {
    if (expression instanceof RexFieldAccess) {
      return containsUserFunction(((RexFieldAccess) expression).getReferenceExpr());
    }
    if (!(expression instanceof RexCall)) return false;
    var call = (RexCall) expression;
    return tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator()) != null
        || call.getOperands().stream().anyMatch(ExpressionPlanning::containsUserFunction);
  }

  public static EncodedExpression encodeUnnestOperand(Calc calc) {
    return RexExpression.encodeUnnestOperand(calc);
  }

  public static EncodedExpression encodeProjections(List<RexNode> projections, List<String> names) {
    return RexExpression.encodeProjections(projections, names);
  }

  public static EncodedExpression encodeWatermark(
      RexNode expression, int rowtimeColumn, boolean epochMillis) {
    return RexExpression.encodeWatermark(expression, rowtimeColumn, epochMillis);
  }

  public static String reasonForCalc(Calc calc) {
    return RexExpression.reasonForCalc(calc);
  }

  public static boolean containsGeneratedCollectionFunction(RexProgram program) {
    return CollectionExpressionSemantics.containsGeneratedCollectionFunction(program);
  }

  public static boolean containsGeneratedCollectionFunction(RexNode expression) {
    return CollectionExpressionSemantics.containsGeneratedCollectionFunction(expression);
  }

  public static boolean collectionAggregateElement(RelDataType type) {
    return CollectionExpressionSemantics.collectionAggregateElement(type);
  }

  public static boolean usesCollectionFunctions(RexProgram program) {
    return CollectionExpressionSemantics.usesCollectionFunctions(program);
  }

  public static boolean usesCollectionScalarUdf(RexProgram program) {
    return RexExpression.usesCollectionScalarUdf(program);
  }

  public static boolean containsSqlJson(RexProgram program) {
    return RexExpression.containsSqlJson(program);
  }

  public static boolean isRowCalc(int[] kinds) {
    return RexExpression.isRowCalc(kinds);
  }

  public static Set<Integer> referencedInputs(int[] kinds, int[] payload) {
    return RexExpression.referencedInputs(kinds, payload);
  }

  public static int[] remapInputPayload(int[] kinds, int[] payload, int[] map) {
    return RexExpression.remapInputPayload(kinds, payload, map);
  }

  public static EncodedExpression encodePredicate(RexNode condition, RelNode context) {
    return condition == null
        ? null
        : RexExpression.encode(
            SearchArguments.expandSearch(context.getCluster().getRexBuilder(), null, condition),
            context);
  }

  public static EncodedPredicate predicate(EncodedExpression expression) {
    if (expression == null) return EncodedPredicate.NONE;
    return new EncodedPredicate(
        expression.kinds(),
        expression.payload(),
        expression.childCounts(),
        expression.longs(),
        expression.doubles(),
        expression.strings(),
        expression.udfBinding());
  }

  /** Returns the input of a direct field projection, or -1 for a computed expression. */
  public static int projectedInput(org.apache.calcite.rex.RexNode expression) {
    while (expression instanceof org.apache.calcite.rex.RexFieldAccess)
      expression = ((org.apache.calcite.rex.RexFieldAccess) expression).getReferenceExpr();
    return expression instanceof org.apache.calcite.rex.RexInputRef
        ? ((org.apache.calcite.rex.RexInputRef) expression).getIndex() : -1;
  }

  public static boolean unverifiedInput(Calc calc) {
    return CollectionExpressionSemantics.unverifiedInput(calc);
  }
}
