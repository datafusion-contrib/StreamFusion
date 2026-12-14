package tech.streamfusion.planner.stream;

import java.util.BitSet;
import java.util.List;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import tech.streamfusion.planner.ColumnarInput;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.FlinkKeyGroupUtils;
import tech.streamfusion.planner.common.EncodedExpression;

/**
 * Physical node for the regular (non-windowed) INNER updating join, run by the native joiner. Arrow
 * batches in on both inputs and out ({@link ColumnarInput} and {@link ColumnarOutput}); each input is
 * shuffled by its equi-join key (a columnar exchange where the side sits on a columnar producer,
 * otherwise a transpose at the boundary). It preserves the replaced node's output type and traits —
 * including its retracting changelog mode — and needs no watermark (unbounded keyed state).
 */
public class StreamPhysicalNativeColumnarUpdatingJoin extends StreamPhysicalNativeBiRel {

  private int[] leftBytePayload = new int[0];
  private int[] rightBytePayload = new int[0];
  private final int[] leftKeys;
  private final int[] rightKeys;
  private final int[] filterNulls;
  private final int joinType;
  private final EncodedExpression predicate;
  private final boolean leftJoinKeyUnique;
  private final boolean rightJoinKeyUnique;
  private final boolean leftInsertOnly;
  private final boolean rightInsertOnly;
  // Per-side TTLs from a STATE_TTL hint on the host join (-1 = no hint for that side); the exec
  // node resolves each against table.exec.state.ttl at translate time, hint winning.
  private final long leftStateTtlHintMillis;
  private final long rightStateTtlHintMillis;

  public StreamPhysicalNativeColumnarUpdatingJoin(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      RelNode left,
      RelNode right,
      RelDataType outputRowType,
      int[] leftKeys,
      int[] rightKeys,
      int[] filterNulls,
      int joinType,
      EncodedExpression predicate,
      boolean leftJoinKeyUnique,
      boolean rightJoinKeyUnique,
      boolean leftInsertOnly,
      boolean rightInsertOnly,
      long leftStateTtlHintMillis,
      long rightStateTtlHintMillis) {
    super(cluster, traitSet, left, right, outputRowType);
    this.leftKeys = leftKeys;
    this.rightKeys = rightKeys;
    this.filterNulls = filterNulls;
    this.joinType = joinType;
    this.predicate = predicate;
    this.leftJoinKeyUnique = leftJoinKeyUnique;
    this.rightJoinKeyUnique = rightJoinKeyUnique;
    this.leftInsertOnly = leftInsertOnly;
    this.rightInsertOnly = rightInsertOnly;
    this.leftStateTtlHintMillis = leftStateTtlHintMillis;
    this.rightStateTtlHintMillis = rightStateTtlHintMillis;
  }

  @Override
  public boolean requireWatermark() {
    return false;
  }

  boolean hasUserFunctions() {
    return predicate != null
        && predicate.udfBinding() != null
        && predicate.udfBinding().hasUserFunctions();
  }

  boolean isInsertOnlyInnerJoin() {
    return joinType == 0 && leftInsertOnly && rightInsertOnly;
  }

  boolean supportsByteStrings() {
    // The shared BinaryRow encoder hashes byte-backed and UTF-8 STRING identically.
    return predicate == null
        && getLeft() instanceof StreamPhysicalNativeColumnarExchange
        && getRight() instanceof StreamPhysicalNativeColumnarExchange;
  }

  StreamPhysicalNativeColumnarUpdatingJoin withBytePayload(
      List<RelNode> inputs, BitSet left, BitSet right) {
    var updated = (StreamPhysicalNativeColumnarUpdatingJoin) copy(getTraitSet(), inputs);
    updated.leftBytePayload = left.stream().toArray();
    updated.rightBytePayload = right.stream().toArray();
    return updated;
  }

  @Override
  public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
    var copy =
        new StreamPhysicalNativeColumnarUpdatingJoin(
            getCluster(),
            traitSet,
            inputs.get(0),
            inputs.get(1),
            outputRowType,
            leftKeys,
            rightKeys,
            filterNulls,
            joinType,
            predicate,
            leftJoinKeyUnique,
            rightJoinKeyUnique,
            leftInsertOnly,
            rightInsertOnly,
            leftStateTtlHintMillis,
            rightStateTtlHintMillis);
    copy.leftBytePayload = leftBytePayload;
    copy.rightBytePayload = rightBytePayload;
    return copy;
  }

  @Override
  public RelWriter explainTerms(RelWriter writer) {
    return super.explainTerms(writer)
        .item("leftJoinKeyUnique", leftJoinKeyUnique)
        .item("rightJoinKeyUnique", rightJoinKeyUnique);
  }

  @Override
  public ExecNode<?> translateToExecNode() {
    return new NativeColumnarUpdatingJoinExecNode(
            ShortcutUtils.unwrapTableConfig(this),
            InputProperty.DEFAULT,
            InputProperty.DEFAULT,
            FlinkTypeFactory$.MODULE$.toLogicalRowType(getRowType()),
            getRelDetailedDescription(),
            leftKeys,
            rightKeys,
            filterNulls,
            joinType,
            FlinkTypeFactory$.MODULE$.toLogicalRowType(getLeft().getRowType()),
            FlinkTypeFactory$.MODULE$.toLogicalRowType(getRight().getRowType()),
            predicate,
            FlinkKeyGroupUtils.timestampPrecisions(getLeft().getRowType(), leftKeys),
            leftJoinKeyUnique,
            rightJoinKeyUnique,
            leftInsertOnly,
            rightInsertOnly,
            leftStateTtlHintMillis,
            rightStateTtlHintMillis)
        .withBytePayload(leftBytePayload, rightBytePayload);
  }
}
