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
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalRel;
import org.apache.flink.table.planner.plan.utils.ChangelogPlanUtils;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import tech.streamfusion.planner.ColumnarInput;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.FlinkKeyGroupUtils;
import tech.streamfusion.planner.common.GroupAggregateKind;

/**
 * Columnar form of the non-windowed {@code GROUP BY} aggregate: Arrow batches in and out ({@link
 * ColumnarInput} and {@link ColumnarOutput}), so it flows Arrow between native operators with no
 * transpose — substituted when the aggregate's keyed input is kept columnar across the exchange.
 * The emitted changelog carries its kind on the batch's {@code $row_kind$} column.
 */
public class StreamPhysicalNativeColumnarGroupAggregate extends StreamPhysicalNativeSingleRel
    implements ColumnarInput, ColumnarOutput {

  private final int[] aggregateKinds;
  private final int[] valueTypes;
  private final int[] valueColumns;
  private final int[] keyColumns;
  private final int[] filterColumns;
  private final int[] countColumns;
  private final int[] distinctViewColumns;
  private final int recordCountColumn;
  private final boolean generateUpdateBefore;
  // Per-operator TTL from a STATE_TTL hint on the host aggregate (-1 = no hint); the exec node
  // resolves it against table.exec.state.ttl at translate time, hint winning.
  private final long stateTtlHintMillis;
  private Boolean stockMiniBatchAppendOnly;
  private boolean mergesLocalPartials;

  public StreamPhysicalNativeColumnarGroupAggregate(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      RelNode input,
      RelDataType outputRowType,
      int[] aggregateKinds,
      int[] valueTypes,
      int[] valueColumns,
      int[] keyColumns,
      int[] filterColumns,
      int[] countColumns,
      int[] distinctViewColumns,
      int recordCountColumn,
      boolean generateUpdateBefore,
      long stateTtlHintMillis) {
    super(cluster, traitSet, input, outputRowType);
    this.aggregateKinds = aggregateKinds;
    this.valueTypes = valueTypes;
    this.valueColumns = valueColumns;
    this.keyColumns = keyColumns;
    this.filterColumns = filterColumns;
    this.countColumns = countColumns;
    this.distinctViewColumns = distinctViewColumns;
    this.recordCountColumn = recordCountColumn;
    this.generateUpdateBefore = generateUpdateBefore;
    this.stateTtlHintMillis = stateTtlHintMillis;
  }

  /** Group keys use the stock binary key format independently of integral accumulators. */
  BitSet byteKeyOutputs(BitSet input) {
    if (mergesLocalPartials) return null;
    for (int i = 0; i < aggregateKinds.length; i++) {
      int kind = aggregateKinds[i];
      int type = valueTypes[i];
      int value = valueColumns[i];
      boolean filtered = i < filterColumns.length && filterColumns[i] >= 0;
      boolean distinct = i < distinctViewColumns.length && distinctViewColumns[i] >= 0;
      if (filtered || distinct || value >= 0 && input.get(value)) return null;
      if (kind != GroupAggregateKind.COUNT
          && !((kind == GroupAggregateKind.SUM || kind == GroupAggregateKind.SUM_ZERO)
              && (type == 0 || type == 2 || type == 4 || type == 5))) return null;
    }
    return ByteStringInputs.groupingKeyOutputs(input, keyColumns);
  }

  boolean usesJsonTextExtrema() {
    if (mergesLocalPartials) return false;
    boolean extrema = false;
    for (int i = 0; i < aggregateKinds.length; i++) {
      if (valueTypes[i] != 3) continue;
      if (aggregateKinds[i] != GroupAggregateKind.MIN_APPEND
          && aggregateKinds[i] != GroupAggregateKind.MAX_APPEND) return false;
      extrema = true;
    }
    return extrema && java.util.Arrays.stream(keyColumns).noneMatch(key ->
        org.apache.calcite.sql.type.SqlTypeFamily.CHARACTER.contains(
            getInput().getRowType().getFieldList().get(key).getType()));
  }

  boolean usesSerializedTextValues() {
    if (mergesLocalPartials || !(getInput() instanceof StreamPhysicalNativeColumnarExchange))
      return false;
    boolean text = false;
    for (int i = 0; i < aggregateKinds.length; i++) {
      if (valueTypes[i] != 3) continue;
      int kind = aggregateKinds[i];
      if (kind != GroupAggregateKind.MIN && kind != GroupAggregateKind.MAX
          && kind != GroupAggregateKind.COUNT && kind != GroupAggregateKind.COUNT_DISTINCT)
        return false;
      text = true;
    }
    return text && java.util.Arrays.stream(keyColumns).noneMatch(key ->
        org.apache.calcite.sql.type.SqlTypeFamily.CHARACTER.contains(
            getInput().getRowType().getFieldList().get(key).getType()));
  }

  boolean hasCollectionResults() {
    for (int encoded : aggregateKinds) {
      int kind = baseKind(encoded);
      if (kind >= 48 && kind <= 53) return true;
    }
    return false;
  }

  boolean preservesCollections() {
    return hasCollectionResults() || requiresCollectionInputs();
  }

  boolean requiresCollectionInputs() {
    if (hasCollectionResults()) return false;
    for (int i = 0; i < aggregateKinds.length; i++) {
      int kind = baseKind(aggregateKinds[i]);
      if (valueTypes[i] == 100
          && (kind == 7
              || kind == 12
              || kind == 13
              || kind == 15
              || kind == 16
              || kind == 19
              || kind == 20)) return true;
    }
    return false;
  }

  private static int baseKind(int encoded) {
    return encoded
        & ~(tech.streamfusion.Native.AGGREGATE_DISTINCT_TTL
            | tech.streamfusion.Native.AGGREGATE_DISTINCT_APPEND);
  }

  @Override
  public boolean acceptsCollectionRepresentation() {
    return requiresCollectionInputs()
        || CollectionValueIdentity.scalarAggregateInputs(
            getInput(),
            keyColumns,
            valueColumns,
            aggregateKinds,
            kind -> baseKind(kind) == WindowAggregateMatcher.KIND_COUNT);
  }

  @Override
  public boolean requireWatermark() {
    return false;
  }

  /** Number of output-prefix fields forming this GROUP BY node's upsert key. */
  int groupingCount() {
    return keyColumns.length;
  }

  boolean supportsStockMiniBatchOrder() {
    if (keyColumns.length == 0 || aggregateKinds.length == 0
        || java.util.Arrays.stream(distinctViewColumns).anyMatch(column -> column >= 0)) return false;
    for (int index = 0; index < aggregateKinds.length; index++) {
      int kind = aggregateKinds[index];
      if (mergesLocalPartials) {
        if (kind != GroupAggregateKind.SUM || (countColumns[index] >= 0) != (recordCountColumn >= 0))
          return false;
      } else {
        if (countColumns.length > index && countColumns[index] >= 0) return false;
        if (kind == GroupAggregateKind.COUNT) continue;
        if (kind != GroupAggregateKind.SUM && kind != GroupAggregateKind.SUM_ZERO
            && kind != GroupAggregateKind.MIN && kind != GroupAggregateKind.MAX
            && kind != GroupAggregateKind.MIN_APPEND && kind != GroupAggregateKind.MAX_APPEND) {
          return false;
        }
      }
      int type = valueTypes[index];
      if (type != 0 && type != 2 && type != 4 && type != 5) return false;
    }
    return true;
  }

  boolean usesStockMiniBatchOrder() {
    return stockMiniBatchAppendOnly != null;
  }

  StreamPhysicalNativeColumnarGroupAggregate withStockMiniBatchOrder() {
    var copy = copy(getTraitSet(), getInputs());
    copy.stockMiniBatchAppendOnly = mergesLocalPartials ? recordCountColumn < 0
        : ChangelogPlanUtils.isInsertOnly((StreamPhysicalRel) getInput());
    return copy;
  }

  StreamPhysicalNativeColumnarGroupAggregate withLocalPartials() {
    mergesLocalPartials = true;
    return this;
  }

  @Override
  public StreamPhysicalNativeColumnarGroupAggregate copy(RelTraitSet traitSet, List<RelNode> inputs) {
    var copy = new StreamPhysicalNativeColumnarGroupAggregate(
        getCluster(),
        traitSet,
        inputs.get(0),
        outputRowType,
        aggregateKinds,
        valueTypes,
        valueColumns,
        keyColumns,
        filterColumns,
        countColumns,
        distinctViewColumns,
        recordCountColumn,
        generateUpdateBefore,
        stateTtlHintMillis);
    copy.stockMiniBatchAppendOnly = stockMiniBatchAppendOnly;
    copy.mergesLocalPartials = mergesLocalPartials;
    return copy;
  }

  @Override
  public ExecNode<?> translateToExecNode() {
    return new NativeColumnarGroupAggExecNode(
        ShortcutUtils.unwrapTableConfig(this),
        InputProperty.DEFAULT,
        FlinkTypeFactory$.MODULE$.toLogicalRowType(getRowType()),
        getRelDetailedDescription(),
        aggregateKinds,
        valueTypes,
        valueColumns,
        keyColumns,
        filterColumns,
        countColumns,
        distinctViewColumns,
        recordCountColumn,
        generateUpdateBefore,
        stateTtlHintMillis,
        FlinkKeyGroupUtils.timestampPrecisions(getInput().getRowType(), keyColumns))
        .withStockMiniBatchOrder(stockMiniBatchAppendOnly, mergesLocalPartials);
  }
}
