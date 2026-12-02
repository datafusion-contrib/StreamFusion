package tech.streamfusion.planner.common;

import java.util.Collections;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.SingleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.NativeBoundedProjectionCalcOperator;
import tech.streamfusion.operator.NativeCalcOperator;
import tech.streamfusion.operator.NativeUdf;

/**
 * Wraps the columnar native Calc operator into the plan; it consumes and produces Arrow batches,
 * filtering by the encoded condition and projecting the encoded expressions.
 */
public class CommonCalcExecNode extends ExecNodeBase<ArrowBatch>
    implements SingleTransformationTranslator<ArrowBatch> {

  private static final String TRANSFORMATION = "native-calc";

  private final int[] kinds;
  private final int[] payload;
  private final int[] childCounts;
  private final long[] longs;
  private final double[] doubles;
  private final String[] strings;
  private final int[] projectionRoots;
  private final int conditionRoot;
  private final String[] outputNames;
  private final NativeUdf.Binding udfBinding;
  private final boolean dropRowKind;

  public CommonCalcExecNode(
      ReadableConfig tableConfig, InputProperty inputProperty, String description, CalcSpec spec) {
    this(tableConfig, inputProperty, description, spec, false);
  }

  public CommonCalcExecNode(
      ReadableConfig tableConfig, InputProperty inputProperty, String description, CalcSpec spec,
      boolean dropRowKind) {
    this(tableConfig, inputProperty, spec.outputType(), description,
        spec.expression().kinds(), spec.expression().payload(), spec.expression().childCounts(),
        spec.expression().longs(), spec.expression().doubles(), spec.expression().strings(),
        spec.expression().projectionRoots(), spec.expression().conditionRoot(),
        spec.expression().outputNames(), spec.expression().udfBinding(), dropRowKind);
  }

  public CommonCalcExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType outputType,
      String description,
      int[] kinds,
      int[] payload,
      int[] childCounts,
      long[] longs,
      double[] doubles,
      String[] strings,
      int[] projectionRoots,
      int conditionRoot,
      String[] outputNames,
      NativeUdf.Binding udfBinding) {
    this(tableConfig, inputProperty, outputType, description, kinds, payload, childCounts, longs,
        doubles, strings, projectionRoots, conditionRoot, outputNames, udfBinding, false);
  }

  private CommonCalcExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType outputType,
      String description,
      int[] kinds,
      int[] payload,
      int[] childCounts,
      long[] longs,
      double[] doubles,
      String[] strings,
      int[] projectionRoots,
      int conditionRoot,
      String[] outputNames,
      NativeUdf.Binding udfBinding,
      boolean dropRowKind) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext("stream-exec-native-calc_1"),
        tableConfig,
        Collections.singletonList(inputProperty),
        outputType,
        description);
    this.kinds = kinds;
    this.payload = payload;
    this.childCounts = childCounts;
    this.longs = longs;
    this.doubles = doubles;
    this.strings = strings;
    this.projectionRoots = projectionRoots;
    this.conditionRoot = conditionRoot;
    this.outputNames = outputNames;
    this.udfBinding = udfBinding;
    this.dropRowKind = dropRowKind;
  }

  @Override
  protected String getSimplifiedName() {
    return "NativeCalcExecNode";
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    Transformation<ArrowBatch> input =
        (Transformation<ArrowBatch>) getInputEdges().get(0).translateToPlan(planner);
    return ExecNodeUtil.createOneInputTransformation(
        input,
        createTransformationMeta(TRANSFORMATION, getDescription(), getDescription(), config),
        createOperator(
            kinds,
            payload,
            childCounts,
            longs,
            doubles,
            strings,
            projectionRoots,
            conditionRoot,
            outputNames,
            udfBinding),
        ArrowBatchTypeInformation.INSTANCE,
        input.getParallelism(),
        false);
  }

  protected NativeCalcOperator createOperator(
      int[] kinds, int[] payload, int[] childCounts, long[] longs, double[] doubles,
      String[] strings, int[] projectionRoots, int conditionRoot, String[] outputNames,
      NativeUdf.Binding udfBinding) {
    if (dropRowKind) {
      return new NativeBoundedProjectionCalcOperator(kinds, payload, childCounts, longs, doubles,
          strings, projectionRoots, conditionRoot, outputNames, udfBinding);
    }
    return new NativeCalcOperator(kinds, payload, childCounts, longs, doubles, strings,
        projectionRoots, conditionRoot, outputNames, udfBinding);
  }
}
