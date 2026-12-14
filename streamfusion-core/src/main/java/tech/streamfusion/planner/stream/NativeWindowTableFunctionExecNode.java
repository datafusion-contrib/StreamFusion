package tech.streamfusion.planner.stream;

import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.planner.common.CommonWindowTableFunctionExecNode;

/** Assigns streaming windows using the shared Arrow transformation. */
public class NativeWindowTableFunctionExecNode extends CommonWindowTableFunctionExecNode
    implements StreamExecNode<ArrowBatch> {
  public NativeWindowTableFunctionExecNode(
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
        "stream-exec-native-window-table-function_1",
        tableConfig,
        inputProperty,
        outputType,
        description,
        timeColumn,
        windowMillis,
        slideMillis,
        cumulative,
        proctime,
        boundaryOffsetMillis);
  }

  @Override
  public NativeWindowTableFunctionExecNode withCalendarZone(String zoneId) {
    super.withCalendarZone(zoneId);
    return this;
  }
}
