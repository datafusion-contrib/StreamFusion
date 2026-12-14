package tech.streamfusion.planner.batch;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.plan.logical.CumulativeWindowSpec;
import org.apache.flink.table.planner.plan.logical.HoppingWindowSpec;
import org.apache.flink.table.planner.plan.logical.TumblingWindowSpec;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalWindowTableFunction;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import tech.streamfusion.planner.ColumnarInput;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.common.CommonWindowTableFunctionExecNode;
import tech.streamfusion.planner.common.NativePlanDetails;

/** Assigns bounded windows with the same Arrow kernel as the streaming TVF. */
final class BatchPhysicalNativeWindowTableFunction extends BatchPhysicalNativeSingleRel
    implements ColumnarInput, ColumnarOutput {
  static final class Assignment {
    final int timeColumn;
    final long sizeMillis;
    final long slideMillis;
    final long offsetMillis;
    final boolean cumulative;
    final boolean localZoned;

    private Assignment(
        int timeColumn,
        long sizeMillis,
        long slideMillis,
        long offsetMillis,
        boolean cumulative,
        boolean localZoned) {
      this.timeColumn = timeColumn;
      this.sizeMillis = sizeMillis;
      this.slideMillis = slideMillis;
      this.offsetMillis = offsetMillis;
      this.cumulative = cumulative;
      this.localZoned = localZoned;
    }

    static Assignment create(BatchPhysicalWindowTableFunction tvf) {
      var windowing = tvf.windowing();
      var type = windowing.getTimeAttributeType().getTypeRoot();
      boolean ltz = type == LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
      if (windowing.isProctime() || !ltz && type != LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE)
        return null;
      var spec = windowing.getWindow();
      Duration size;
      Duration slide;
      Duration offset;
      boolean cumulative = false;
      if (spec instanceof TumblingWindowSpec) {
        var tumble = (TumblingWindowSpec) spec;
        size = tumble.getSize();
        slide = size;
        offset = tumble.getOffset();
      } else if (spec instanceof HoppingWindowSpec) {
        var hop = (HoppingWindowSpec) spec;
        size = hop.getSize();
        slide = hop.getSlide();
        offset = hop.getOffset();
      } else if (spec instanceof CumulativeWindowSpec) {
        var cumulate = (CumulativeWindowSpec) spec;
        size = cumulate.getMaxSize();
        slide = cumulate.getStep();
        offset = cumulate.getOffset();
        cumulative = true;
      } else {
        return null;
      }
      try {
        long sizeMillis = exactMillis(size);
        long slideMillis = exactMillis(slide);
        long offsetMillis = offset == null ? 0 : exactMillis(offset);
        int inputs = tvf.getInput().getRowType().getFieldCount();
        var fields = tvf.getRowType().getFieldNames();
        if (sizeMillis <= 0
            || slideMillis <= 0
            || sizeMillis % slideMillis != 0
            || fields.size() != inputs + 3
            || !fields
                .subList(inputs, inputs + 3)
                .equals(List.of("window_start", "window_end", "window_time"))) return null;
        return new Assignment(
            windowing.getTimeAttributeIndex(),
            sizeMillis,
            slideMillis,
            Math.floorMod(offsetMillis, cumulative ? sizeMillis : slideMillis),
            cumulative,
            ltz);
      } catch (ArithmeticException unsupported) {
        return null;
      }
    }

    private static long exactMillis(Duration duration) {
      long millis = duration.toMillis();
      if (!Duration.ofMillis(millis).equals(duration))
        throw new ArithmeticException("Sub-millisecond window interval");
      return millis;
    }
  }

  private final Assignment assignment;

  BatchPhysicalNativeWindowTableFunction(RelNode original, RelNode input, Assignment assignment) {
    this(original, input, assignment, NativePlanDetails.from(original));
  }

  private BatchPhysicalNativeWindowTableFunction(
      RelNode original, RelNode input, Assignment assignment, NativePlanDetails details) {
    super(original, input, details);
    this.assignment = assignment;
  }

  @Override
  public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
    var copy = new BatchPhysicalNativeWindowTableFunction(this, inputs.get(0), assignment, details);
    copy.traitSet = traits;
    return copy;
  }

  @Override
  public ExecNode<?> translateToExecNode() {
    var tableConfig = ShortcutUtils.unwrapTableConfig(this);
    var zone = tableConfig.getLocalTimeZone();
    boolean regional = assignment.localZoned && !zone.getRules().isFixedOffset();
    long zoneOffset =
        assignment.localZoned && !regional
            ? 1000L * zone.getRules().getOffset(Instant.EPOCH).getTotalSeconds()
            : 0;
    var exec =
        new CommonWindowTableFunctionExecNode(
                "batch-exec-native-window-table-function_1",
                tableConfig,
                inputProperty(InputProperty.DamBehavior.PIPELINED),
                FlinkTypeFactory.toLogicalRowType(getRowType()),
                getRelDetailedDescription(),
                assignment.timeColumn,
                assignment.sizeMillis,
                assignment.slideMillis,
                assignment.cumulative,
                false,
                zoneOffset)
            .withCalendarZone(regional ? zone.getId() : null)
            .withGridOffset(assignment.offsetMillis);
    return new BatchNativeExecNode<>(tableConfig, exec);
  }
}
