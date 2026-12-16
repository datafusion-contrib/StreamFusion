package tech.streamfusion.operator;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.CDataDictionaryProvider;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import tech.streamfusion.Native;
import tech.streamfusion.compat.FlinkStreamOperator;
import tech.streamfusion.operator.stream.MiniBatchBoundary;
import tech.streamfusion.operator.stream.MiniBatchMetrics;
import tech.streamfusion.operator.stream.MiniBatchMetrics.FlushReason;

/**
 * Local half of a two-phase non-windowed {@code GROUP BY}, columnar in and out — the Arrow analog
 * of Flink's {@code MapBundleOperator} wrapping {@code MiniBatchLocalGroupAggFunction}. It buffers
 * a mini-batch of rows into per-key accumulators (held in the native handle) and flushes one
 * partial row per key downstream to the native global merge.
 *
 * <p>Flush is driven exactly like Flink's bundle: the mini-batch marker the {@link
 * NativeColumnarMiniBatchAssignerOperator} emits arrives as a {@link Watermark} ({@link
 * #processWatermark}), a size trigger caps the buffer at {@code miniBatchSize} rows, and the buffer
 * is always drained before a checkpoint ({@link #prepareSnapshotPreBarrier}) and at end of input
 * ({@link #finish}). Because it is drained ahead of every barrier the buffer is transient — there
 * is no checkpointed state here; the durable state lives in the global half.
 */
public class NativeColumnarLocalGroupAggregateOperator extends FlinkStreamOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private static final long serialVersionUID = 6057537904823758500L;

  private final int[] aggregateKinds;
  private final int[] valueTypes;
  private final int[] valueColumns;
  private final int[] filterColumns;
  private final int[] auxiliaryColumns;
  private final int[] keyColumns;
  private final int[] distinctViewSources;
  private final int[] keyTimestampPrecisions;
  private final long miniBatchSize;
  private boolean stockAppendDistinct;

  private transient BufferAllocator allocator;
  private transient CDataDictionaryProvider dictionaries;
  private transient long handle;
  private transient MiniBatchBoundary boundary;
  private transient MiniBatchMetrics miniBatchMetrics;
  private transient NativeMemoryBudget memoryBudget;
  private transient boolean failed;

  public NativeColumnarLocalGroupAggregateOperator(
      int[] aggregateKinds,
      int[] valueTypes,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] distinctViewSources,
      int[] keyTimestampPrecisions,
      long miniBatchSize) {
    this(
        aggregateKinds,
        valueTypes,
        valueColumns,
        filterColumns,
        keyColumns,
        distinctViewSources,
        keyTimestampPrecisions,
        miniBatchSize,
        new int[0]);
  }

  public NativeColumnarLocalGroupAggregateOperator(
      int[] aggregateKinds,
      int[] valueTypes,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] distinctViewSources,
      int[] keyTimestampPrecisions,
      long miniBatchSize,
      int[] auxiliaryColumns) {
    this.aggregateKinds = aggregateKinds;
    this.valueTypes = valueTypes;
    this.valueColumns = valueColumns;
    this.filterColumns = filterColumns;
    this.auxiliaryColumns = auxiliaryColumns;
    this.keyColumns = keyColumns;
    this.distinctViewSources = distinctViewSources;
    this.keyTimestampPrecisions = keyTimestampPrecisions;
    this.miniBatchSize = miniBatchSize;
  }

  private transient NativeResources resources;

  @Override
  public void open() throws Exception {
    resources = new NativeResources();
    super.open();
    failed = false;
    allocator = NativeAllocator.SHARED;
    dictionaries = NativeAllocator.DICTIONARIES;
    memoryBudget = resources.own(NativeMemoryBudget.registerFor(this));
    memoryBudget.registerStateMetric(getMetricGroup());
    handle =
        Native.createLocalGroupAggregator(
            aggregateKinds,
            valueTypes,
            valueColumns,
            filterColumns,
            keyColumns,
            distinctViewSources,
            keyTimestampPrecisions,
            memoryBudget.nativeHandle());
    resources.own(
        () -> {
          long closing = handle;
          handle = 0;
          if (closing != 0) Native.closeLocalGroupAggregator(closing);
        });
    if (stockAppendDistinct) Native.configureLocalGroupStockAppendCanonical(handle);
    configureMiniBatchOrder(handle);
    if (auxiliaryColumns.length > 0) {
      Native.configureLocalGroupAggregateArguments(handle, auxiliaryColumns);
    }
    boundary = new MiniBatchBoundary(miniBatchSize);
    miniBatchMetrics = new MiniBatchMetrics(getMetricGroup(), true);
  }

  protected void configureMiniBatchOrder(long target) {}

  public NativeColumnarLocalGroupAggregateOperator withStockAppendDistinct() {
    this.stockAppendDistinct = true;
    return this;
  }

  protected boolean serializesStringPartials() {
    return false;
  }

  /** The qualified local/global boundary materializes STRING partials before shuffling. */
  public static final class SerializedStringPartials
      extends NativeColumnarLocalGroupAggregateOperator {
    private static final long serialVersionUID = 1L;
    private final boolean stockMiniBatchOrder;

    public SerializedStringPartials(
        int[] aggregateKinds,
        int[] valueTypes,
        int[] valueColumns,
        int[] filterColumns,
        int[] keyColumns,
        int[] distinctViewSources,
        int[] keyTimestampPrecisions,
        long miniBatchSize,
        int[] auxiliaryColumns,
        boolean stockMiniBatchOrder) {
      super(aggregateKinds, valueTypes, valueColumns, filterColumns, keyColumns,
          distinctViewSources, keyTimestampPrecisions, miniBatchSize, auxiliaryColumns);
      this.stockMiniBatchOrder = stockMiniBatchOrder;
    }

    @Override
    protected boolean serializesStringPartials() {
      return true;
    }

    @Override
    protected void configureMiniBatchOrder(long target) {
      if (stockMiniBatchOrder) Native.configureLocalGroupMiniBatchOrder(target);
    }
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> element) {
    ColumnarRecordMetrics.countIngested(getMetricGroup(), element.getValue().rowCount());
    VectorSchemaRoot in = element.getValue().root();
    int rows = in.getRowCount();
    miniBatchMetrics.onPhysicalBatch();
    try {
      if (rows == 0) {
        update(in);
      } else {
        int offset = 0;
        while (offset < rows) {
          boolean firstContribution = offset == 0 || boundary.bufferedRows() == 0;
          int length = boundary.nextSliceLength(rows - offset);
          if (length < rows - offset) {
            miniBatchMetrics.onPhysicalBatchSplit();
          }
          if (offset == 0 && length == rows) {
            update(in);
          } else {
            try (VectorSchemaRoot slice = in.slice(offset, length)) {
              update(slice);
            }
          }
          miniBatchMetrics.onSlice(length, firstContribution);
          miniBatchMetrics.onCurrentKeys(Native.localGroupAggregatorStagedKeys(handle));
          offset += length;
          if (boundary.onSlice(length)) {
            flushBundle(FlushReason.COUNT);
          }
        }
      }
    } finally {
      in.close();
    }
    publishStateBytes();
  }

  private void update(VectorSchemaRoot in) {
    BufferAllocator inAllocator =
        in.getFieldVectors().isEmpty() ? allocator : in.getFieldVectors().get(0).getAllocator();
    try (ArrowArray inArray = ArrowArray.allocateNew(inAllocator);
        ArrowSchema inSchema = ArrowSchema.allocateNew(inAllocator)) {
      Data.exportVectorSchemaRoot(inAllocator, in, dictionaries, inArray, inSchema);
      Native.updateLocalGroupAggregator(handle, inArray.memoryAddress(), inSchema.memoryAddress());
    } catch (RuntimeException | Error failure) {
      failed = true;
      throw failure;
    }
  }

  @Override
  public void processWatermark(Watermark mark) throws Exception {
    flushBundle(FlushReason.WATERMARK);
    publishStateBytes();
    super.processWatermark(mark);
  }

  /** Samples the native state size for the operator's gauges; task-thread only. */
  private void publishStateBytes() {
    if (memoryBudget != null) {
      memoryBudget.publishStateBytes(Native.localGroupAggregatorStateBytes(handle));
    }
  }

  @Override
  public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
    flushBundle(FlushReason.CHECKPOINT);
    super.prepareSnapshotPreBarrier(checkpointId);
  }

  @Override
  public void finish() throws Exception {
    flushBundle(FlushReason.FINISH);
    super.finish();
  }

  private void flushBundle(FlushReason reason) {
    // Cleanup may call finish after failure; partially updated state must never be flushed.
    if (failed || handle == 0 || boundary == null || miniBatchMetrics == null) {
      return;
    }
    long transientBytes = Native.localGroupAggregatorStateBytes(handle);
    try (ArrowArray outArray = ArrowArray.allocateNew(allocator);
        ArrowSchema outSchema = ArrowSchema.allocateNew(allocator)) {
      Native.flushLocalGroupAggregator(handle, outArray.memoryAddress(), outSchema.memoryAddress());
      VectorSchemaRoot partial =
          Data.importVectorSchemaRoot(allocator, outArray, outSchema, dictionaries);
      int outputRows = partial.getRowCount();
      miniBatchMetrics.onFlush(reason, outputRows, outputRows, transientBytes);
      if (outputRows == 0) {
        partial.close();
      } else if (serializesStringPartials()) {
        // Flink's local/global exchange serializes the partial STRING before merging.
        try (partial; var serialized = tech.streamfusion.arrow.ArrowFileBatch.of(partial)) {
          ColumnarRecordMetrics.emit(output, getMetricGroup(),
              new ArrowBatch(serialized.root().slice(0, outputRows)));
        }
      } else {
        ColumnarRecordMetrics.emit(output, getMetricGroup(), new ArrowBatch(partial));
      }
    } catch (RuntimeException | Error failure) {
      failed = true;
      throw failure;
    }
    boundary.reset();
  }

  @Override
  public void close() throws Exception {
    NativeResources.closeAll(resources, super::close);
  }
}
