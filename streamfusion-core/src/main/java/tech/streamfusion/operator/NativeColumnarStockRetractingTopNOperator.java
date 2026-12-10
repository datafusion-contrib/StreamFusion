package tech.streamfusion.operator;

import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.Native;

/** Uses Flink's retracting rank state for the verified grouped mini-batch inputs. */
public final class NativeColumnarStockRetractingTopNOperator extends NativeColumnarTopNOperator {
  private static final long serialVersionUID = 1L;

  public NativeColumnarStockRetractingTopNOperator(
      int[] partitionColumns,
      int[] keyTimestampPrecisions,
      RowType rowType,
      int[] sortIndices,
      int[] sortAscending,
      int[] sortNullsFirst,
      long offset,
      long limit,
      boolean outputRankNumber,
      boolean retracting,
      int[] rowKeyColumns,
      int[] rowKeyTimestampPrecisions,
      boolean generateUpdateBefore,
      boolean netDiff,
      long miniBatchSize,
      long stateTtlMillis,
      int maxParallelism,
      int rankEndColumn,
      boolean firstBound,
      boolean nonTimeRowNumber) {
    super(
        partitionColumns,
        keyTimestampPrecisions,
        rowType,
        sortIndices,
        sortAscending,
        sortNullsFirst,
        offset,
        limit,
        outputRankNumber,
        retracting,
        rowKeyColumns,
        rowKeyTimestampPrecisions,
        generateUpdateBefore,
        netDiff,
        miniBatchSize,
        stateTtlMillis,
        maxParallelism,
        rankEndColumn,
        firstBound,
        nonTimeRowNumber);
  }

  @Override
  protected void configureStateHandle() {
    Native.enableStockRetractingTopNState(handle, directRocksDBState());
    super.configureStateHandle();
  }

  @Override
  protected void configureCapturedHandle(long target, boolean persistent) {
    Native.enableStockRetractingTopNState(target, persistent);
    super.configureCapturedHandle(target, persistent);
  }
}
