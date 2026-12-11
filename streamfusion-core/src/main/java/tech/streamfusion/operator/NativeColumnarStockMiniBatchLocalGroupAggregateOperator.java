package tech.streamfusion.operator;

import tech.streamfusion.Native;

/** Emits local partial aggregates in Flink's mini-batch iteration order. */
public final class NativeColumnarStockMiniBatchLocalGroupAggregateOperator
    extends NativeColumnarLocalGroupAggregateOperator {
  private static final long serialVersionUID = 1L;

  public NativeColumnarStockMiniBatchLocalGroupAggregateOperator(
      int[] aggregateKinds,
      int[] valueTypes,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] distinctViewSources,
      int[] keyTimestampPrecisions,
      long miniBatchSize,
      int[] auxiliaryColumns) {
    super(
        aggregateKinds,
        valueTypes,
        valueColumns,
        filterColumns,
        keyColumns,
        distinctViewSources,
        keyTimestampPrecisions,
        miniBatchSize,
        auxiliaryColumns);
  }

  @Override
  protected void configureMiniBatchOrder(long target) {
    Native.configureLocalGroupMiniBatchOrder(target);
  }
}
