package tech.streamfusion.planner.stream;

import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.planner.codegen.CorrelateCodeGenerator$;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.SingleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.planner.utils.JavaScalaConversionUtil;
import org.apache.flink.table.runtime.operators.TableStreamOperator;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.configuration.NativeRuntimeOptions;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.NativeColumnarBuiltinTableFunctionOperator;
import tech.streamfusion.operator.NativeColumnarTableFunctionOperator;
import tech.streamfusion.operator.NativeRustTableFunctionOperator;
import tech.streamfusion.planner.ExpressionPlanning;
import tech.streamfusion.planner.NativeConfig;
import tech.streamfusion.udf.ArrowTableFunction;
import tech.streamfusion.udf.RustUdf;

/** Uses Flink's own correlate generator for conversion, predicates, outer rows and lifecycle. */
public final class NativeTableFunctionExecNode extends ExecNodeBase<ArrowBatch>
    implements StreamExecNode<ArrowBatch>, SingleTransformationTranslator<ArrowBatch> {
  private final RowType inputType;
  private final RexCall invocation;
  private final RexNode condition;
  private final boolean left;
  private final boolean preserveCollections;
  private final boolean preserveInternalStrings;
  private final RowType correlatedType;
  private final int[] projection;
  private final boolean hasProjection;

  NativeTableFunctionExecNode(
      ReadableConfig config,
      RowType inputType,
      RowType outputType,
      RowType correlatedType,
      int[] projection,
      boolean hasProjection,
      RexCall invocation,
      RexNode condition,
      boolean left,
      boolean preserveCollections,
      boolean preserveInternalStrings,
      String description) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext("stream-exec-native-table-function_1"),
        config,
        Collections.singletonList(InputProperty.DEFAULT),
        outputType,
        description);
    this.inputType = inputType;
    this.correlatedType = correlatedType;
    this.projection = projection;
    this.hasProjection = hasProjection;
    this.invocation = invocation;
    this.condition = condition;
    this.left = left;
    this.preserveCollections = preserveCollections;
    this.preserveInternalStrings = preserveInternalStrings;
  }

  String functionName() {
    return invocation.getOperator().getName();
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    var input = (Transformation<ArrowBatch>) getInputEdges().get(0).translateToPlan(planner);
    var context =
        ExpressionPlanning.codeGeneratorContext(
                config,
                planner.getFlinkContext().getClassLoader(),
                "getRuntimeContext().getUserCodeClassLoader()",
                true)
            .setOperatorBaseClass(TableStreamOperator.class);
    RexNode shifted =
        condition == null ? null : RexUtil.shift(condition, inputType.getFieldCount());
    var generated =
        CorrelateCodeGenerator$.MODULE$.generateOperator(
            context,
            config,
            inputType,
            JavaScalaConversionUtil.toScala(Optional.ofNullable(shifted)),
            correlatedType,
            left ? FlinkJoinType.LEFT : FlinkJoinType.INNER,
            invocation,
            "ColumnarJvmTableFunction",
            true);
    RowType outputType = (RowType) getOutputType();
    var resultProjection =
        hasProjection
                && outputType.getChildren().stream()
                    .anyMatch(type -> !type.isNullable() && type.getChildren().isEmpty())
            ? tech.streamfusion.compat.RuntimeCompat.tableFunctionProjection(
                config,
                planner.getFlinkContext().getClassLoader(),
                correlatedType,
                outputType,
                projection)
            : null;
    int batchRows = NativeConfig.transposeBatchRows(config);
    var generatedOperator = generated.getGeneratedClass();
    var definition =
        invocation.getOperator() instanceof BridgingSqlFunction
            ? ((BridgingSqlFunction) invocation.getOperator()).getDefinition()
            : null;
    int[] arrowArguments =
        invocation.getOperands().stream()
            .mapToInt(NativeTableFunctionExecNode::arrowArgument)
            .toArray();
    boolean directArguments = Arrays.stream(arrowArguments).allMatch(argument -> argument >= 0);
    if (directArguments
        && (condition == null || condition.isAlwaysTrue())
        && resultProjection == null
        && !preserveInternalStrings
        && !preserveCollections
        && outputType.getChildren().stream()
            .allMatch(type -> type.getTypeRoot() == LogicalTypeRoot.INTEGER)) {
      String rustId =
          RustUdf.binding(
              definition,
              RustUdf.Kind.TABLE,
              Arrays.stream(arrowArguments)
                  .mapToObj(inputType::getTypeAt)
                  .collect(Collectors.toList()),
              correlatedType
                  .getChildren()
                  .subList(inputType.getFieldCount(), correlatedType.getFieldCount()));
      if (rustId != null) {
        var operator =
            new NativeRustTableFunctionOperator(
                rustId, arrowArguments, projection, outputType, left);
        return ExecNodeUtil.createOneInputTransformation(
            input,
            createTransformationMeta("native-rust-table-function", config),
            operator,
            ArrowBatchTypeInformation.INSTANCE,
            input.getParallelism(),
            false);
      }
    }
    NativeColumnarTableFunctionOperator operator;
    if (definition instanceof ArrowTableFunction
        && config.get(NativeRuntimeOptions.BATCH_UDFS)
        && !preserveCollections
        && !preserveInternalStrings
        && (condition == null || condition.isAlwaysTrue())
        && directArguments) {
      var fields = correlatedType.getFields();
      operator =
          new NativeColumnarTableFunctionOperator.Batch(
              inputType, outputType, projection, batchRows, resultProjection,
              (TableFunction<?>) definition,
              new RowType(fields.subList(inputType.getFieldCount(), fields.size())),
              arrowArguments, left);
    } else if (preserveInternalStrings) {
      operator = new NativeColumnarBuiltinTableFunctionOperator(
          inputType, outputType, generatedOperator, projection, batchRows, resultProjection);
    } else {
      operator = new NativeColumnarTableFunctionOperator(
          inputType, outputType, generatedOperator, projection, batchRows, preserveCollections,
          null, resultProjection);
    }
    return ExecNodeUtil.createOneInputTransformation(
        input,
        createTransformationMeta("native-table-function", config),
        operator,
        ArrowBatchTypeInformation.INSTANCE,
        input.getParallelism(),
        false);
  }

  private static int arrowArgument(RexNode argument) {
    if (argument instanceof RexInputRef) return ((RexInputRef) argument).getIndex();
    if (argument instanceof RexFieldAccess
        && ((RexFieldAccess) argument).getReferenceExpr() instanceof RexCorrelVariable) {
      return ((RexFieldAccess) argument).getField().getIndex();
    }
    return -1;
  }
}
