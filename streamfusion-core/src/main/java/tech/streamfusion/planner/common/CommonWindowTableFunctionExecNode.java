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
import tech.streamfusion.operator.NativeWindowTableFunctionOperator;

/**
 * Wraps the stateless native windowing table function into the plan; it consumes and produces Arrow
 * batches, assigning each row to its window(s) and appending window_start/window_end/window_time.
 */
public class CommonWindowTableFunctionExecNode extends ExecNodeBase<ArrowBatch>
    implements SingleTransformationTranslator<ArrowBatch> {

  private static final String TRANSFORMATION = "native-window-table-function";

  private String calendarZoneId;
  private long gridOffsetMillis;
  private final int timeColumn;
  private final long windowMillis;
  private final long slideMillis;
  private final boolean cumulative;
  private final long boundaryOffsetMillis;
  private final boolean proctime;

  public CommonWindowTableFunctionExecNode(
      String nodeName,
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType outputType,
      String description,
      int timeColumn,
      long windowMillis,
      long slideMillis,
      boolean cumulative,
      boolean proctime,
      long boundaryOffsetMillis) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext(nodeName),
        tableConfig,
        Collections.singletonList(inputProperty),
        outputType,
        description);
    this.timeColumn = timeColumn;
    this.windowMillis = windowMillis;
    this.slideMillis = slideMillis;
    this.cumulative = cumulative;
    this.boundaryOffsetMillis = boundaryOffsetMillis;
    this.proctime = proctime;
  }

  public CommonWindowTableFunctionExecNode withCalendarZone(String zoneId) {
    calendarZoneId = zoneId;
    return this;
  }

  public CommonWindowTableFunctionExecNode withGridOffset(long offsetMillis) {
    gridOffsetMillis = offsetMillis;
    return this;
  }

  @Override
  protected String getSimplifiedName() {
    return "NativeWindowTableFunctionExecNode";
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    Transformation<ArrowBatch> input =
        (Transformation<ArrowBatch>) getInputEdges().get(0).translateToPlan(planner);
    return ExecNodeUtil.createOneInputTransformation(
        input,
        createTransformationMeta(TRANSFORMATION, config),
        new NativeWindowTableFunctionOperator(
                timeColumn, windowMillis, slideMillis, cumulative, proctime, boundaryOffsetMillis)
            .withCalendarZone(calendarZoneId)
            .withGridOffset(gridOffsetMillis),
        ArrowBatchTypeInformation.INSTANCE,
        input.getParallelism(),
        false);
  }
}
