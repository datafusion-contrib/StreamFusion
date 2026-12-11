package tech.streamfusion.operator;

/** Emits grouped results in Flink's mini-batch iteration order. */
public final class NativeColumnarStockMiniBatchGroupAggregateOperator
    extends NativeColumnarGroupAggregateOperator {
  private static final long serialVersionUID = 1L;

  private final boolean appendOnly;
  private final boolean mergePartials;

  public NativeColumnarStockMiniBatchGroupAggregateOperator(
      int[] aggregateKinds,
      int[] valueTypes,
      int[] valueColumns,
      int[] keyColumns,
      int[] filterColumns,
      int[] countColumns,
      int[] distinctViewColumns,
      int recordCountColumn,
      boolean generateUpdateBefore,
      boolean miniBatch,
      long miniBatchSize,
      long stateTtlMillis,
      int[] keyTimestampPrecisions,
      int maxParallelism,
      boolean appendOnly,
      boolean mergePartials) {
    super(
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
        maxParallelism);
    this.appendOnly = appendOnly;
    this.mergePartials = mergePartials;
  }

  @Override
  protected void configureStateHandle() {
    configureCapturedHandle(handle, directRocksDBState());
  }

  @Override
  protected void configureCapturedHandle(long target, boolean persistent) {
    configureStockMiniBatchOrder(target, persistent, appendOnly, mergePartials);
  }
}
