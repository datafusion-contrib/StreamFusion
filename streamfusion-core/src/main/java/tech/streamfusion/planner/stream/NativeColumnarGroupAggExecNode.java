package tech.streamfusion.planner.stream;

import java.util.Collections;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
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
import tech.streamfusion.operator.NativeColumnarGroupAggregateOperator;
import tech.streamfusion.operator.NativeColumnarStockMiniBatchGroupAggregateOperator;
import tech.streamfusion.planner.FlinkKeyGroupUtils;

/** Wraps the columnar non-windowed GROUP BY operator into the plan; Arrow batches in and out. */
public class NativeColumnarGroupAggExecNode extends ExecNodeBase<ArrowBatch>
    implements StreamExecNode<ArrowBatch> {

  private static final String TRANSFORMATION = "native-columnar-group-aggregate";

  private final int[] aggregateKinds;
  private final int[] valueTypes;
  private final int[] valueColumns;
  private final int[] keyColumns;
  private final int[] filterColumns;
  private final int[] countColumns;
  private final int[] distinctViewColumns;
  private final int recordCountColumn;
  private final boolean generateUpdateBefore;
  // Per-operator TTL from a STATE_TTL hint on the aggregate (-1 = no hint); resolved against the
  // job-wide table.exec.state.ttl at translate time, hint winning — Flink's StateMetadata rule.
  private final long stateTtlHintMillis;
  private final int[] keyTimestampPrecisions;
  private Integer stateMaxParallelism;
  private Boolean stockMiniBatchAppendOnly;

  private boolean stockMergePartials;

  NativeColumnarGroupAggExecNode withStockMiniBatchOrder(Boolean appendOnly, boolean mergePartials) {
    stockMiniBatchAppendOnly = appendOnly;
    stockMergePartials = mergePartials;
    return this;
  }

  public int groupingKeyCount() {
    return keyColumns.length;
  }

  public boolean hasStockGroupPartials() {
    for (int i = 0; i < aggregateKinds.length; i++) {
      int kind = aggregateKinds[i];
      if (kind != 0
          && kind != 1
          && kind != 2
          && kind != 4
          && kind != 7
          && kind != 9
          && kind != 10
          && kind != 11
          && kind != 22
          && kind != 23) return false;
      int type = valueTypes[i];
      if (type < 0 || type == 7 || type > 10) return false;
      if ((kind == 22 || kind == 23) && type != 0) return false;
    }
    return true;
  }

  public boolean hasStockDistinctState() {
    for (int kind : aggregateKinds) if (kind == 7 || kind == 9) return true;
    return false;
  }

  public boolean hasStringExtrema() {
    for (int i = 0; i < aggregateKinds.length; i++)
      if (valueTypes[i] == 3
          && (aggregateKinds[i] == 1
              || aggregateKinds[i] == 2
              || aggregateKinds[i] == 10
              || aggregateKinds[i] == 11)) return true;
    return false;
  }

  public NativeColumnarGroupAggExecNode withStateMaxParallelism(int maximum) {
    if (maximum < 1)
      throw new IllegalArgumentException("State maximum parallelism must be positive");
    stateMaxParallelism = maximum;
    return this;
  }

  public NativeColumnarGroupAggExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType outputType,
      String description,
      int[] aggregateKinds,
      int[] valueTypes,
      int[] valueColumns,
      int[] keyColumns,
      int[] filterColumns,
      int[] countColumns,
      int[] distinctViewColumns,
      int recordCountColumn,
      boolean generateUpdateBefore,
      long stateTtlHintMillis,
      int[] keyTimestampPrecisions) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext("stream-exec-native-columnar-group-aggregate_1"),
        tableConfig,
        Collections.singletonList(inputProperty),
        outputType,
        description);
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
    this.keyTimestampPrecisions = keyTimestampPrecisions;
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    Transformation<ArrowBatch> input =
        (Transformation<ArrowBatch>) getInputEdges().get(0).translateToPlan(planner);
    int maxParallelism =
        stateMaxParallelism != null
            ? stateMaxParallelism
            : FlinkKeyGroupUtils.maxParallelism(planner.getExecEnv(), input.getParallelism());
    boolean miniBatch = config.get(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED);
    long miniBatchSize =
        miniBatch ? tech.streamfusion.compat.FlinkCompat.miniBatchSize(config) : -1;
    long stateTtlMillis =
        stateTtlHintMillis >= 0 ? stateTtlHintMillis : config.getStateRetentionTime();
    NativeColumnarGroupAggregateOperator operator =
        stockMiniBatchAppendOnly == null
            ? new NativeColumnarGroupAggregateOperator(
                aggregateKinds,
                valueTypes,
                valueColumns,
                keyColumns,
                filterColumns,
                countColumns,
                distinctViewColumns,
                recordCountColumn,
                generateUpdateBefore,
                miniBatch,
                miniBatchSize,
                stateTtlMillis,
                keyTimestampPrecisions,
                maxParallelism)
            : new NativeColumnarStockMiniBatchGroupAggregateOperator(
                aggregateKinds,
                valueTypes,
                valueColumns,
                keyColumns,
                filterColumns,
                countColumns,
                distinctViewColumns,
                recordCountColumn,
                generateUpdateBefore,
                miniBatch,
                miniBatchSize,
                stateTtlMillis,
                keyTimestampPrecisions,
                maxParallelism,
                stockMiniBatchAppendOnly,
                stockMergePartials);
    OneInputTransformation<ArrowBatch, ArrowBatch> transformation =
        ExecNodeUtil.createOneInputTransformation(
            input,
            createTransformationMeta(TRANSFORMATION, config),
            operator,
            ArrowBatchTypeInformation.INSTANCE,
            input.getParallelism(),
            false);
    FlinkKeyGroupUtils.applyColumnarKeying(transformation, maxParallelism);
    return transformation;
  }
}
