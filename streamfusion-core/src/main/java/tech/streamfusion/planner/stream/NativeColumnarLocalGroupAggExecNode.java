package tech.streamfusion.planner.stream;

import java.util.Collections;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.NativeColumnarLocalGroupAggregateOperator;
import tech.streamfusion.operator.NativeColumnarStockMiniBatchLocalGroupAggregateOperator;

/**
 * Wraps the stateless local two-phase GROUP BY pre-aggregate into the plan; Arrow batches in/out.
 */
public class NativeColumnarLocalGroupAggExecNode extends ExecNodeBase<ArrowBatch>
    implements StreamExecNode<ArrowBatch> {

  private static final String TRANSFORMATION = "native-columnar-local-group-aggregate";

  private final int[] aggregateKinds;
  private final int[] valueTypes;
  private final int[] valueColumns;
  private final int[] filterColumns;
  private final int[] auxiliaryColumns;
  private final int[] keyColumns;
  private final int[] distinctViewSources;
  private final int[] keyTimestampPrecisions;
  private boolean stockAppendDistinct;
  private boolean stockMiniBatchOrder;
  private boolean serializedStringPartials;

  public NativeColumnarLocalGroupAggExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType outputType,
      String description,
      int[] aggregateKinds,
      int[] valueTypes,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] distinctViewSources,
      int[] keyTimestampPrecisions) {
    this(
        tableConfig,
        inputProperty,
        outputType,
        description,
        aggregateKinds,
        valueTypes,
        valueColumns,
        filterColumns,
        keyColumns,
        distinctViewSources,
        keyTimestampPrecisions,
        new int[0]);
  }

  public NativeColumnarLocalGroupAggExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType outputType,
      String description,
      int[] aggregateKinds,
      int[] valueTypes,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] distinctViewSources,
      int[] keyTimestampPrecisions,
      int[] auxiliaryColumns) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext("stream-exec-native-columnar-local-group-aggregate_1"),
        tableConfig,
        Collections.singletonList(inputProperty),
        outputType,
        description);
    this.aggregateKinds = aggregateKinds;
    this.valueTypes = valueTypes;
    this.valueColumns = valueColumns;
    this.filterColumns = filterColumns;
    this.auxiliaryColumns = auxiliaryColumns;
    this.keyColumns = keyColumns;
    this.distinctViewSources = distinctViewSources;
    this.keyTimestampPrecisions = keyTimestampPrecisions;
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    Transformation<ArrowBatch> input =
        (Transformation<ArrowBatch>) getInputEdges().get(0).translateToPlan(planner);
    // The size trigger that caps the bundle, like Flink's CountBundleTrigger (mini-batch.size).
    long miniBatchSize = tech.streamfusion.compat.FlinkCompat.miniBatchSize(config);
    NativeColumnarLocalGroupAggregateOperator operator;
    if (serializedStringPartials) {
      operator = new NativeColumnarLocalGroupAggregateOperator.SerializedStringPartials(
          aggregateKinds, valueTypes, valueColumns, filterColumns, keyColumns, distinctViewSources,
          keyTimestampPrecisions, miniBatchSize, auxiliaryColumns, stockMiniBatchOrder);
    } else if (stockMiniBatchOrder) {
      operator = new NativeColumnarStockMiniBatchLocalGroupAggregateOperator(
          aggregateKinds, valueTypes, valueColumns, filterColumns, keyColumns, distinctViewSources,
          keyTimestampPrecisions, miniBatchSize, auxiliaryColumns);
    } else {
      operator = new NativeColumnarLocalGroupAggregateOperator(
          aggregateKinds, valueTypes, valueColumns, filterColumns, keyColumns, distinctViewSources,
          keyTimestampPrecisions, miniBatchSize, auxiliaryColumns);
    }
    if (stockAppendDistinct) operator.withStockAppendDistinct();
    Transformation<ArrowBatch> transformation =
        ExecNodeUtil.createOneInputTransformation(
            input,
            createTransformationMeta(TRANSFORMATION, config),
            operator,
            ArrowBatchTypeInformation.INSTANCE,
            input.getParallelism(),
            false);
    return transformation;
  }

  void serializeStringPartials() {
    serializedStringPartials = true;
  }

  NativeColumnarLocalGroupAggExecNode withStockMiniBatchOrder(boolean enabled) {
    stockMiniBatchOrder = enabled;
    return this;
  }

  public NativeColumnarLocalGroupAggExecNode withStockAppendDistinct() {
    this.stockAppendDistinct = true;
    return this;
  }
}
