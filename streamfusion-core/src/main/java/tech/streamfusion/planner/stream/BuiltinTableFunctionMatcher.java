package tech.streamfusion.planner.stream;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.FunctionKind;
import org.apache.flink.table.functions.UserDefinedFunctionHelper;
import org.apache.flink.table.planner.codegen.calls.BridgingFunctionGenUtil.DefaultExpressionEvaluatorFactory;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalCorrelate;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.flink.table.runtime.functions.table.BuiltInTableFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.TypeInferenceUtil;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import tech.streamfusion.planner.ExpressionPlanning;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.JsonStringIdentity;
import tech.streamfusion.planner.JvmFunctionConversions;
import tech.streamfusion.planner.JvmFunctionTypes;

/** Admission for synchronous built-ins using Flink's internal character string conversions. */
final class BuiltinTableFunctionMatcher {
  private BuiltinTableFunctionMatcher() {}

  static boolean hasShape(StreamPhysicalCorrelate node) {
    return node.scan().getCall() instanceof RexCall
        && hasShape((RexCall) node.scan().getCall());
  }

  static boolean hasShape(RexCall call) {
    var operator = call.getOperator();
    if (!(operator instanceof BridgingSqlFunction) || GeneratedUnnestMatcher.hasShape(call))
      return false;
    var definition = ((BridgingSqlFunction) operator).getDefinition();
    return definition instanceof BuiltInFunctionDefinition
        && definition.getKind() == FunctionKind.TABLE;
  }

  static boolean matches(StreamPhysicalCorrelate node) {
    var join = UnnestMatcher.joinType(node);
    if ((join != JoinRelType.INNER && join != JoinRelType.LEFT)
        || node.condition().isDefined()
        || !preservesInputStrings(node.getInput())
        || !JvmFunctionTypes.scalarRow(node.getInput().getRowType())
        || !JvmFunctionTypes.scalarRow(node.getRowType())) return false;

    var result = node.scan().getRowType();
    return result.getFieldCount() == 1
        && matchesCall(
            (RexCall) node.scan().getCall(),
            result.getFieldList().get(0).getType(),
            ShortcutUtils.unwrapTableConfig(node),
            ShortcutUtils.unwrapClassLoader(node));
  }

  static boolean matchesCall(
      RexCall call, RelDataType resultType, TableConfig config, ClassLoader loader) {
    return SqlTypeFamily.CHARACTER.contains(resultType)
        && !call.getOperands().isEmpty()
        && call.getOperands().stream().allMatch(BuiltinTableFunctionMatcher::stringOperand)
        && verifiedConversions(call, config, loader);
  }

  private static boolean stringOperand(RexNode operand) {
    return SqlTypeFamily.CHARACTER.contains(operand.getType())
        && (operand instanceof RexLiteral
            || operand instanceof RexInputRef
            || (operand instanceof RexFieldAccess
                && ((RexFieldAccess) operand).getReferenceExpr() instanceof RexCorrelVariable));
  }

  private static boolean verifiedConversions(RexCall call, TableConfig config, ClassLoader loader) {
    var function = (BridgingSqlFunction) call.getOperator();
    var definition = (BuiltInFunctionDefinition) function.getDefinition();
    if (definition.getRuntimeClass().isEmpty()) return false;
    try {
      // The SQL definition supplies logical types. Flink selects the Java conversions only
      // after specialization, using the original call, including its literal arguments.
      var context = JvmFunctionConversions.callContext(call);
      var evaluatorFactory =
          new DefaultExpressionEvaluatorFactory(config, loader, function.getRexFactory());
      var runtime =
          UserDefinedFunctionHelper.createSpecializedFunction(
              function.getName(),
              definition,
              context,
              PlannerBase.class.getClassLoader(),
              config,
              evaluatorFactory);
      if (!(runtime instanceof BuiltInTableFunction)) return false;
      var inference = runtime.getTypeInference(function.getDataTypeFactory());
      var inferred = TypeInferenceUtil.runTypeInference(inference, context, null);
      return inferred.getExpectedArgumentTypes().stream()
              .allMatch(BuiltinTableFunctionMatcher::internalString)
          && internalString(inferred.getOutputDataType());
    } catch (RuntimeException failure) {
      return false;
    }
  }

  private static boolean internalString(DataType type) {
    return type.getLogicalType().is(LogicalTypeFamily.CHARACTER_STRING)
        && type.getConversionClass() == StringData.class;
  }

  private static boolean preservesInputStrings(RelNode node) {
    if (!(node instanceof ColumnarOutput)) return true;
    if (node instanceof StreamPhysicalNativeWatermarkAssigner) {
      return preservesInputStrings(node.getInput(0));
    }
    RexProgram program;
    if (node instanceof StreamPhysicalNativeFilter) {
      program = ((StreamPhysicalNativeFilter) node).sourceProgram();
    } else if (node instanceof StreamPhysicalNativeCalc) {
      program = ((StreamPhysicalNativeCalc) node).sourceProgram();
    } else {
      return false;
    }
    return preservesStringCaches(program) && preservesInputStrings(node.getInput(0));
  }

  static boolean preservesStringCaches(RexProgram program) {
    // A later JVM callback can observe the original Java cache. Allow string passthrough
    // and operations that read the raw bytes or null bit without populating that cache.
    return program != null
        && JvmFunctionTypes.scalarRow(program.getInputRowType())
        && program.getProjectList().stream().map(program::expandLocalRef)
            .noneMatch(project -> JsonStringIdentity.containsCharacter(project.getType())
                && !(project instanceof RexInputRef))
        && program.getExprList().stream().allMatch(BuiltinTableFunctionMatcher::preservesStringCache);
  }

  private static boolean preservesStringCache(RexNode expression) {
    if (!(expression instanceof RexCall)) return true;
    var call = (RexCall) expression;
    if (ExpressionPlanning.containsUserFunction(call)
        || JsonStringIdentity.containsCharacter(call.getType())) return false;
    if (call.getOperands().stream().noneMatch(arg -> JsonStringIdentity.containsCharacter(arg.getType())))
      return true;
    var op = call.getOperator();
    return op == SqlStdOperatorTable.CHAR_LENGTH
        || op == SqlStdOperatorTable.CHARACTER_LENGTH
        || op == FlinkSqlOperatorTable.CHAR_LENGTH
        || op == FlinkSqlOperatorTable.CHARACTER_LENGTH
        || op == SqlStdOperatorTable.IS_NULL
        || op == SqlStdOperatorTable.IS_NOT_NULL;
  }

  static StreamPhysicalNativeTableFunction findBuiltin(RelNode node) {
    if (node instanceof StreamPhysicalNativeTableFunction
        && ((StreamPhysicalNativeTableFunction) node).usesInternalStrings()) {
      return (StreamPhysicalNativeTableFunction) node;
    }
    for (RelNode input : node.getInputs()) {
      var builtin = findBuiltin(input);
      if (builtin != null) return builtin;
    }
    return null;
  }

  static String unsupportedReason(StreamPhysicalCorrelate node) {
    var call = (RexCall) node.scan().getCall();
    String prefix = "correlate: " + call.getOperator().getName();
    if (!preservesInputStrings(node.getInput())) {
      return prefix + " has no verified StringData transport from " + node.getInput().getRelTypeName();
    }
    var join = UnnestMatcher.joinType(node);
    if ((join != JoinRelType.INNER && join != JoinRelType.LEFT) || node.condition().isDefined())
      return prefix + " requires INNER or LEFT ON TRUE";
    if (!JvmFunctionTypes.scalarRow(node.getInput().getRowType())
        || !JvmFunctionTypes.scalarRow(node.getRowType())) return prefix + " requires scalar rows";
    var result = node.scan().getRowType();
    if (result.getFieldCount() != 1
        || !SqlTypeFamily.CHARACTER.contains(result.getFieldList().get(0).getType()))
      return prefix + " requires one atomic character result";
    if (call.getOperands().isEmpty()
        || !call.getOperands().stream().allMatch(BuiltinTableFunctionMatcher::stringOperand))
      return prefix + " requires character column or literal arguments";
    return prefix + " has no verified internal StringData conversions after specialization";
  }
}
