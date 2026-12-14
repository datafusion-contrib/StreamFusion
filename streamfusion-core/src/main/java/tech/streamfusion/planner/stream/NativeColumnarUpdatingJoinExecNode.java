package tech.streamfusion.planner.stream;

import java.util.Arrays;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.transformations.TwoInputTransformation;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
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
import tech.streamfusion.operator.NativeColumnarUpdatingJoinOperator;
import tech.streamfusion.operator.NativeUdf;
import tech.streamfusion.planner.FlinkKeyGroupUtils;
import tech.streamfusion.planner.common.EncodedExpression;

/**
 * Wraps the columnar regular (updating) join operator into the plan; Arrow batches in and out.
 * INNER/LEFT/RIGHT/FULL/SEMI/ANTI, with an optional residual non-equi predicate.
 */
public class NativeColumnarUpdatingJoinExecNode extends ExecNodeBase<ArrowBatch>
    implements StreamExecNode<ArrowBatch> {

  private Integer stateMaxParallelism;

  public NativeColumnarUpdatingJoinExecNode withStateMaxParallelism(int maximum) {
    stateMaxParallelism = maximum;
    return this;
  }

  private static final String TRANSFORMATION = "native-updating-join";
  private static final int[] EMPTY_INT = new int[0];
  private static final long[] EMPTY_LONG = new long[0];
  private static final double[] EMPTY_DOUBLE = new double[0];
  private static final String[] EMPTY_STRING = new String[0];

  private final int[] leftKeys;
  private final int[] rightKeys;
  private final int[] filterNulls;
  private final int joinType;
  private final RowType leftType;
  private final RowType rightType;
  private final EncodedExpression predicate;
  private final int[] keyTimestampPrecisions;
  private final boolean leftJoinKeyUnique;
  private final boolean rightJoinKeyUnique;
  private final boolean leftInsertOnly;
  private final boolean rightInsertOnly;
  // Per-side TTLs from a STATE_TTL hint on the join (-1 = no hint for that side); each resolves
  // against the job-wide table.exec.state.ttl at translate time, hint winning — Flink's
  // StateMetadata rule, which carries the join's retention per input.
  private final long leftStateTtlHintMillis;
  private final long rightStateTtlHintMillis;

  public NativeColumnarUpdatingJoinExecNode(
      ReadableConfig tableConfig,
      InputProperty leftInputProperty,
      InputProperty rightInputProperty,
      RowType outputType,
      String description,
      int[] leftKeys,
      int[] rightKeys,
      int[] filterNulls,
      int joinType,
      RowType leftType,
      RowType rightType,
      EncodedExpression predicate,
      int[] keyTimestampPrecisions,
      boolean leftJoinKeyUnique,
      boolean rightJoinKeyUnique,
      boolean leftInsertOnly,
      boolean rightInsertOnly,
      long leftStateTtlHintMillis,
      long rightStateTtlHintMillis) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext("stream-exec-native-updating-join_1"),
        tableConfig,
        Arrays.asList(leftInputProperty, rightInputProperty),
        outputType,
        description);
    this.leftKeys = leftKeys;
    this.rightKeys = rightKeys;
    this.filterNulls = filterNulls;
    this.joinType = joinType;
    this.leftType = leftType;
    this.rightType = rightType;
    this.predicate = predicate;
    this.keyTimestampPrecisions = keyTimestampPrecisions;
    this.leftJoinKeyUnique = leftJoinKeyUnique;
    this.rightJoinKeyUnique = rightJoinKeyUnique;
    this.leftInsertOnly = leftInsertOnly;
    this.rightInsertOnly = rightInsertOnly;
    this.leftStateTtlHintMillis = leftStateTtlHintMillis;
    this.rightStateTtlHintMillis = rightStateTtlHintMillis;
  }

  private int[] leftBytePayload = new int[0];
  private int[] rightBytePayload = new int[0];

  NativeColumnarUpdatingJoinExecNode withBytePayload(int[] left, int[] right) {
    leftBytePayload = left.clone();
    rightBytePayload = right.clone();
    return this;
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    Transformation<ArrowBatch> left =
        (Transformation<ArrowBatch>) getInputEdges().get(0).translateToPlan(planner);
    Transformation<ArrowBatch> right =
        (Transformation<ArrowBatch>) getInputEdges().get(1).translateToPlan(planner);
    int maxParallelism =
        stateMaxParallelism != null
            ? stateMaxParallelism
            : leftKeys.length == 0
                ? 1
                : FlinkKeyGroupUtils.maxParallelism(planner.getExecEnv(), left.getParallelism());
    boolean miniBatch =
        joinType <= 3
            && (leftJoinKeyUnique && rightJoinKeyUnique || leftInsertOnly && rightInsertOnly)
            && config.get(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED);
    long miniBatchSize = config.get(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_SIZE);
    // The host validates even when our updating, non-unique path executes immediately.
    if (joinType <= 3 && config.get(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED)) {
      miniBatchSize = tech.streamfusion.compat.FlinkCompat.joinMiniBatchSize(config);
    }
    long leftStateTtlMillis =
        leftStateTtlHintMillis >= 0 ? leftStateTtlHintMillis : config.getStateRetentionTime();
    long rightStateTtlMillis =
        rightStateTtlHintMillis >= 0 ? rightStateTtlHintMillis : config.getStateRetentionTime();
    TwoInputTransformation<ArrowBatch, ArrowBatch, ArrowBatch> transformation =
        ExecNodeUtil.createTwoInputTransformation(
            left,
            right,
            createTransformationMeta(TRANSFORMATION, config),
            new NativeColumnarUpdatingJoinOperator(
                    leftKeys,
                    rightKeys,
                    filterNulls,
                    joinType,
                    leftType,
                    rightType,
                    predicate == null ? EMPTY_INT : predicate.kinds(),
                    predicate == null ? EMPTY_INT : predicate.payload(),
                    predicate == null ? EMPTY_INT : predicate.childCounts(),
                    predicate == null ? EMPTY_LONG : predicate.longs(),
                    predicate == null ? EMPTY_DOUBLE : predicate.doubles(),
                    predicate == null ? EMPTY_STRING : predicate.strings(),
                    predicate == null ? NativeUdf.Binding.EMPTY : predicate.udfBinding(),
                    keyTimestampPrecisions,
                    leftJoinKeyUnique,
                    rightJoinKeyUnique,
                    miniBatch,
                    miniBatchSize,
                    leftStateTtlMillis,
                    rightStateTtlMillis,
                    maxParallelism)
                .withBytePayload(leftBytePayload, rightBytePayload),
            ArrowBatchTypeInformation.INSTANCE,
            left.getParallelism(),
            false);
    FlinkKeyGroupUtils.applyColumnarKeying(transformation, maxParallelism);
    return transformation;
  }
}
