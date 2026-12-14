package tech.streamfusion.planner.stream;

import java.util.Collections;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.SingleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.NativeColumnarSessionWindowAggregateOperator;
import tech.streamfusion.operator.NativeWindowOperatorCore;
import tech.streamfusion.planner.FlinkKeyGroupUtils;

/**
 * Execution node for the columnar session-window aggregate: it consumes Arrow batches from a
 * columnar exchange and emits the window-result batches (Arrow), wrapping {@link
 * NativeColumnarSessionWindowAggregateOperator}. The row-fed twin is {@link
 * NativeSessionWindowAggExecNode}.
 */
public class NativeColumnarSessionWindowAggExecNode extends ExecNodeBase<ArrowBatch>
    implements StreamExecNode<ArrowBatch>, SingleTransformationTranslator<ArrowBatch> {

  private static final String TRANSFORMATION = "native-columnar-session-window-aggregate";

  private final long gapMillis;
  private final int timeColumn;
  private final int[] valueColumns;
  private int[] filterColumns;
  private final int[] keyColumns;
  private final int[] valueTypes;
  private final int[] aggregateKinds;
  private final boolean proctime;
  private final boolean timestampLtz;
  private final int[] keyTimestampPrecisions;
  private int stateMaxParallelism = -1;
  private String stateSessionTimeZoneId;

  public NativeColumnarSessionWindowAggExecNode withStockState(
      int maxParallelism, String timeZoneId) {
    stateMaxParallelism = maxParallelism;
    stateSessionTimeZoneId = timeZoneId;
    return this;
  }

  public NativeColumnarSessionWindowAggExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType outputType,
      String description,
      long gapMillis,
      int timeColumn,
      int[] valueColumns,
      int[] keyColumns,
      int[] valueTypes,
      int[] aggregateKinds,
      boolean proctime,
      boolean timestampLtz,
      int[] keyTimestampPrecisions) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext("stream-exec-native-columnar-session-window-aggregate_1"),
        tableConfig,
        Collections.singletonList(inputProperty),
        outputType,
        description);
    this.gapMillis = gapMillis;
    this.timeColumn = timeColumn;
    this.valueColumns = valueColumns;
    this.keyColumns = keyColumns;
    this.valueTypes = valueTypes;
    this.aggregateKinds = aggregateKinds;
    this.proctime = proctime;
    this.timestampLtz = timestampLtz;
    this.keyTimestampPrecisions = keyTimestampPrecisions;
  }

  NativeColumnarSessionWindowAggExecNode withFilters(int[] filters) {
    this.filterColumns = filters;
    return this;
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    Transformation<ArrowBatch> input =
        (Transformation<ArrowBatch>) getInputEdges().get(0).translateToPlan(planner);
    String sessionTimeZoneId =
        stateSessionTimeZoneId == null
            ? planner.getTableConfig().getLocalTimeZone().getId()
            : stateSessionTimeZoneId;
    String timeZoneId = timestampLtz ? sessionTimeZoneId : "UTC";
    RowType outputType = (RowType) getOutputType();
    int maxParallelism =
        stateMaxParallelism > 0
            ? stateMaxParallelism
            : FlinkKeyGroupUtils.maxParallelism(planner.getExecEnv(), input.getParallelism());
    OneInputTransformation<ArrowBatch, ArrowBatch> transformation =
        ExecNodeUtil.createOneInputTransformation(
            input,
            createTransformationMeta(TRANSFORMATION, config),
            new NativeColumnarSessionWindowAggregateOperator(
                gapMillis,
                timeColumn,
                NativeColumnarSessionWindowAggregateOperator.valueColumnsWithFilters(
                    valueColumns, filterColumns),
                keyColumns,
                NativeWindowOperatorCore.keyTypes(outputType, keyColumns.length),
                valueTypes,
                aggregateKinds,
                timeZoneId,
                timestampLtz,
                sessionTimeZoneId,
                outputType,
                proctime,
                keyTimestampPrecisions,
                maxParallelism),
            ArrowBatchTypeInformation.INSTANCE,
            input.getParallelism(),
            false);
    FlinkKeyGroupUtils.applyColumnarKeying(transformation, maxParallelism);
    return transformation;
  }
}
