package tech.streamfusion.planner.stream;

import java.util.BitSet;
import java.util.List;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import tech.streamfusion.planner.ColumnarInput;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.FlinkKeyGroupUtils;
import tech.streamfusion.planner.common.WindowAggregateKind;

/**
 * The columnar twin of {@link StreamPhysicalNativeWindowAggregate}: the same single-phase event-time
 * window aggregate, consuming Arrow batches ({@link ColumnarInput}) from a columnar exchange and
 * emitting the window-result batches as Arrow ({@link ColumnarOutput}). Every native operator but a
 * source/sink is Arrow → Arrow; the planner inserts the {@code ArrowToRowData} transpose
 * before a rowwise sink at the island perimeter.
 */
public class StreamPhysicalNativeColumnarWindowAggregate extends StreamPhysicalNativeSingleRel
    implements ColumnarInput, ColumnarOutput {

  private final boolean cumulative;
  private final long windowMillis;
  private final long slideMillis;
  private final int timeColumn;
  private final int[] valueColumns;
  private final int[] filterColumns;
  private final int[] keyColumns;
  private final int[] valueTypes;
  private final int[] aggregateKinds;
  private final boolean proctime;
  private final boolean timestampLtz;
  private final int windowStartColumn;
  private final int windowEndColumn;
  private int[] byteStringKeys = new int[0];

  public StreamPhysicalNativeColumnarWindowAggregate(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      RelNode input,
      RelDataType outputRowType,
      boolean cumulative,
      long windowMillis,
      long slideMillis,
      int timeColumn,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] valueTypes,
      int[] aggregateKinds,
      boolean proctime,
      boolean timestampLtz) {
    this(
        cluster,
        traitSet,
        input,
        outputRowType,
        cumulative,
        windowMillis,
        slideMillis,
        timeColumn,
        valueColumns,
        filterColumns,
        keyColumns,
        valueTypes,
        aggregateKinds,
        proctime,
        timestampLtz,
        -1,
        -1);
  }

  public StreamPhysicalNativeColumnarWindowAggregate(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      RelNode input,
      RelDataType outputRowType,
      boolean cumulative,
      long windowMillis,
      long slideMillis,
      int timeColumn,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] valueTypes,
      int[] aggregateKinds,
      boolean proctime,
      boolean timestampLtz,
      int windowStartColumn,
      int windowEndColumn) {
    super(cluster, traitSet, input, outputRowType);
    this.cumulative = cumulative;
    this.windowMillis = windowMillis;
    this.slideMillis = slideMillis;
    this.timeColumn = timeColumn;
    this.valueColumns = valueColumns;
    this.filterColumns = filterColumns;
    this.keyColumns = keyColumns;
    this.valueTypes = valueTypes;
    this.aggregateKinds = aggregateKinds;
    this.proctime = proctime;
    this.timestampLtz = timestampLtz;
    this.windowStartColumn = windowStartColumn;
    this.windowEndColumn = windowEndColumn;
  }

  BitSet byteKeyOutputs(BitSet input) {
    if (proctime || windowStartColumn >= 0) return null;
    for (int i = 0; i < aggregateKinds.length; i++) {
      int kind = aggregateKinds[i];
      if (kind == WindowAggregateKind.COUNT && valueColumns[i] < 0) continue;
      if ((kind == WindowAggregateKind.SUM || kind == WindowAggregateKind.SUM_ZERO)
          && valueTypes[i] == 0 && valueColumns[i] >= 0 && !input.get(valueColumns[i])) continue;
      return null;
    }
    return ByteStringInputs.groupingKeyOutputs(input, keyColumns);
  }

  StreamPhysicalNativeColumnarWindowAggregate withByteStringKeys(RelNode input, BitSet keys) {
    var updated = (StreamPhysicalNativeColumnarWindowAggregate) copy(getTraitSet(), List.of(input));
    updated.byteStringKeys = keys.stream().toArray();
    return updated;
  }

  @Override
  public boolean acceptsCollectionRepresentation() {
    return CollectionValueIdentity.scalarAggregateInputs(
        getInput(), keyColumns, valueColumns, aggregateKinds, WindowAggregateMatcher::nullOnlyInput);
  }

  @Override
  public boolean requireWatermark() {
    return !proctime; // proctime windows fire on a processing-time timer, not a watermark
  }

  @Override
  public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
    var copy = new StreamPhysicalNativeColumnarWindowAggregate(
        getCluster(),
        traitSet,
        inputs.get(0),
        outputRowType,
        cumulative,
        windowMillis,
        slideMillis,
        timeColumn,
        valueColumns,
        filterColumns,
        keyColumns,
        valueTypes,
        aggregateKinds,
        proctime,
        timestampLtz,
        windowStartColumn,
        windowEndColumn);
    copy.byteStringKeys = byteStringKeys;
    return copy;
  }

  @Override
  public ExecNode<?> translateToExecNode() {
    return new NativeColumnarWindowAggExecNode(
        ShortcutUtils.unwrapTableConfig(this),
        InputProperty.DEFAULT,
        FlinkTypeFactory$.MODULE$.toLogicalRowType(getRowType()),
        getRelDetailedDescription(),
        cumulative,
        windowMillis,
        slideMillis,
        timeColumn,
        valueColumns,
        filterColumns,
        keyColumns,
        valueTypes,
        aggregateKinds,
        proctime,
        timestampLtz,
        FlinkKeyGroupUtils.timestampPrecisions(getInput().getRowType(), keyColumns),
        windowStartColumn,
        windowEndColumn).withByteStringKeys(byteStringKeys);
  }
}
