package tech.streamfusion.operator;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.MapListRepresentation;
import tech.streamfusion.operator.stream.MiniBatchBoundary;
import tech.streamfusion.operator.stream.MiniBatchMetrics;
import tech.streamfusion.operator.stream.MiniBatchMetrics.FlushReason;
import tech.streamfusion.state.RocksDBNativeStateSupport;

/**
 * Regular (non-windowed) updating join, fed Arrow batches on both inputs and emitting Arrow
 * batches. Supports INNER, LEFT/RIGHT/FULL outer, and SEMI/ANTI: the native joiner keeps a per-side
 * keyed multiset and, for the outer/semi/anti families, a per-row match-degree to emit and retract
 * null-padded (outer) or bare (semi/anti) rows as a row's degree crosses 0↔1 — a faithful port of
 * Flink's {@code StreamingJoinOperator}/{@code StreamingSemiAntiJoinOperator}. The changelog flows
 * Arrow with no per-operator transpose; the row↔Arrow conversion happens only at the host edges.
 * Each input batch is folded into its side and the join changelog it produces is emitted
 * immediately (carrying the changelog kind on the output batch's {@code $row_kind$} column).
 *
 * <p>The left/right input schemas are handed to the joiner at construction (exported through the C
 * Data Interface) so an outer join can type the null-padding for a side before its first batch
 * arrives.
 */
public class NativeColumnarUpdatingJoinOperator extends AbstractNativeStatefulOperator<ArrowBatch>
    implements TwoInputStreamOperator<ArrowBatch, ArrowBatch, ArrowBatch> {
  private static final long serialVersionUID = -8215475999572835331L;
  private static final int[] NO_BYTE_PAYLOAD = {};

  private final int[] leftKeys;
  private final int[] rightKeys;
  private final int[] filterNulls;
  private final int joinType;
  private final RowType leftType;
  private final RowType rightType;
  // Residual non-equi predicate, encoded over the joined [left.., right..] row (empty = none); the
  // same encoding the filter engine consumes.
  private final int[] predKinds;
  private final int[] predPayload;
  private final int[] predChildCounts;
  private final long[] predLongs;
  private final double[] predDoubles;
  private final String[] predStrings;
  private final NativeUdf.Binding predBinding;
  private final boolean leftJoinKeyUnique;
  private final boolean rightJoinKeyUnique;
  private final boolean miniBatch;
  private final long miniBatchSize;
  private final long leftStateTtlMillis;
  private final long rightStateTtlMillis;

  private transient long[] boundPredLongs;
  private transient Native.BatchReceiver batchReceiver;
  private transient long emittedRows;
  private transient MiniBatchBoundary boundary;
  private transient MiniBatchMetrics miniBatchMetrics;
  private transient BatchCoalescer leftCoalescer;
  private transient BatchCoalescer rightCoalescer;
  private transient long leftBundleRows;
  private transient long rightBundleRows;
  private transient int leftBundleReducedSize;
  private transient int rightBundleReducedSize;

  public NativeColumnarUpdatingJoinOperator withBytePayload(int[] left, int[] right) {
    return left.length == 0 && right.length == 0 ? this : new ByteBacked(this, left, right);
  }

  protected int[] bytePayloadColumns(boolean left) {
    return NO_BYTE_PAYLOAD;
  }

  private static final class ByteBacked extends NativeColumnarUpdatingJoinOperator {
    private static final long serialVersionUID = 1L;

    private final int[] leftColumns;
    private final int[] rightColumns;

    private ByteBacked(NativeColumnarUpdatingJoinOperator source, int[] left, int[] right) {
      super(
          source.leftKeys,
          source.rightKeys,
          source.filterNulls,
          source.joinType,
          source.leftType,
          source.rightType,
          source.predKinds,
          source.predPayload,
          source.predChildCounts,
          source.predLongs,
          source.predDoubles,
          source.predStrings,
          source.predBinding,
          source.keyTimestampPrecisions(),
          source.leftJoinKeyUnique,
          source.rightJoinKeyUnique,
          source.miniBatch,
          source.miniBatchSize,
          source.leftStateTtlMillis,
          source.rightStateTtlMillis,
          source.maxParallelism());
      leftColumns = left.clone();
      rightColumns = right.clone();
    }

    @Override
    protected int[] bytePayloadColumns(boolean left) {
      return left ? leftColumns : rightColumns;
    }
  }

  public NativeColumnarUpdatingJoinOperator(
      int[] leftKeys,
      int[] rightKeys,
      int[] filterNulls,
      int joinType,
      RowType leftType,
      RowType rightType,
      int[] predKinds,
      int[] predPayload,
      int[] predChildCounts,
      long[] predLongs,
      double[] predDoubles,
      String[] predStrings,
      NativeUdf.Binding predBinding,
      int[] keyTimestampPrecisions,
      boolean leftJoinKeyUnique,
      boolean rightJoinKeyUnique,
      boolean miniBatch,
      long miniBatchSize,
      long leftStateTtlMillis,
      long rightStateTtlMillis,
      int maxParallelism) {
    super("updating join", keyTimestampPrecisions, maxParallelism);
    this.leftKeys = leftKeys;
    this.rightKeys = rightKeys;
    this.filterNulls = filterNulls;
    this.joinType = joinType;
    this.leftType = leftType;
    this.rightType = rightType;
    this.predKinds = predKinds;
    this.predPayload = predPayload;
    this.predChildCounts = predChildCounts;
    this.predLongs = predLongs;
    this.predDoubles = predDoubles;
    this.predStrings = predStrings;
    this.predBinding = predBinding;
    this.leftJoinKeyUnique = leftJoinKeyUnique;
    this.rightJoinKeyUnique = rightJoinKeyUnique;
    this.miniBatch = miniBatch;
    this.miniBatchSize = miniBatchSize;
    this.leftStateTtlMillis = leftStateTtlMillis;
    this.rightStateTtlMillis = rightStateTtlMillis;
  }

  // The residual predicate's bound longs must exist before any create/restore call reads them.
  @Override
  protected void beforeHandleCreation() throws Exception {
    ownResource(predBinding::unbind);
    boundPredLongs =
        predBinding.bind(
            predLongs,
            new org.apache.flink.table.functions.FunctionContext(getRuntimeContext()),
            null,
            runtimeOptions());
  }

  @Override
  protected boolean usesDirectRocksDBState() {
    return true;
  }

  @Override
  protected RocksDBNativeStateSupport resolveRocksDBState(boolean rawStateRestored) {
    return resolveRocksDB(
        rawStateRestored, () -> true, Math.max(leftStateTtlMillis, rightStateTtlMillis));
  }

  @Override
  protected long createRocksDBHandle(
      RocksDBNativeStateSupport rocksdb, byte[][] restoredPartitions) {
    return withRetainedRowSchemas(
        leftType,
        rightType,
        bytePayloadColumns(true),
        bytePayloadColumns(false),
        (left, right) ->
            Native.createRocksDBUpdatingJoiner(
                leftKeys,
                rightKeys,
                filterNulls,
                keyTimestampPrecisions(),
                joinType,
                left,
                right,
                predKinds,
                predPayload,
                predChildCounts,
                boundPredLongs,
                predDoubles,
                predStrings,
                leftJoinKeyUnique,
                rightJoinKeyUnique,
                miniBatch,
                leftStateTtlMillis,
                rightStateTtlMillis,
                getProcessingTimeService().getCurrentProcessingTime(),
                memoryBudgetBytes(),
                rocksdb.tableDirectory(),
                maxParallelism(),
                rocksdb.optionsJson(),
                rocksdb.sharedResourcesHandle(),
                rocksdb.sourceDirectories(),
                rocksdb.sourceSnapshotTokens(),
                rocksdb.keyGroupStart(),
                rocksdb.keyGroupEnd(),
                rocksdb.aligned(),
                restoredPartitions));
  }

  @Override
  protected String[] checkpointRocksDBHandle(String snapshotDirectory) {
    return directRocksDBState()
        ? Native.checkpointRocksDBUpdatingJoiner(handle, snapshotDirectory)
        : super.checkpointRocksDBHandle(snapshotDirectory);
  }

  @Override
  protected long createHandle() {
    return withRetainedRowSchemas(
        leftType,
        rightType,
        bytePayloadColumns(true),
        bytePayloadColumns(false),
        (left, right) ->
            Native.createUpdatingJoiner(
                leftKeys,
                rightKeys,
                filterNulls,
                keyTimestampPrecisions(),
                joinType,
                left,
                right,
                predKinds,
                predPayload,
                predChildCounts,
                boundPredLongs,
                predDoubles,
                predStrings,
                leftJoinKeyUnique,
                rightJoinKeyUnique,
                miniBatch,
                leftStateTtlMillis,
                rightStateTtlMillis,
                memoryBudgetBytes()));
  }

  @Override
  protected long restoreRawHandle(byte[][] snapshots) {
    return withRetainedRowSchemas(
        leftType,
        rightType,
        bytePayloadColumns(true),
        bytePayloadColumns(false),
        (left, right) ->
            Native.restoreUpdatingJoinerPartitions(
                leftKeys,
                rightKeys,
                filterNulls,
                keyTimestampPrecisions(),
                joinType,
                left,
                right,
                predKinds,
                predPayload,
                predChildCounts,
                boundPredLongs,
                predDoubles,
                predStrings,
                leftJoinKeyUnique,
                rightJoinKeyUnique,
                miniBatch,
                leftStateTtlMillis,
                rightStateTtlMillis,
                getProcessingTimeService().getCurrentProcessingTime(),
                snapshots,
                memoryBudgetBytes()));
  }

  @Override
  protected byte[][] snapshotRawPartitions() {
    return Native.snapshotUpdatingJoinerPartitions(
        handle, maxParallelism(), keyTimestampPrecisions());
  }

  @Override
  protected byte[][] snapshotCanonicalPartitions() {
    return directRocksDBState()
        ? Native.snapshotRocksDBUpdatingJoinerPartitions(handle)
        : snapshotRawPartitions();
  }

  @Override
  protected boolean writeAsyncMemorySnapshot(
      org.apache.flink.runtime.state.CheckpointableKeyedStateBackend<?> backend, long timerDeadline, long checkpointId)
      throws Exception {
    return captureAsyncMemorySnapshot(backend, timerDeadline, checkpointId,
        () -> Native.captureUpdatingJoinerSnapshot(handle, maxParallelism()));
  }

  @Override
  protected java.util.function.LongConsumer memoryStateCopier() {
    final long source = handle;
    return target -> Native.copyUpdatingJoinCanonicalMemoryState(source, target);
  }

  @Override
  protected void closeHandle() {
    closeCapturedHandle(handle, directRocksDBState());
  }

  @Override
  protected void closeCapturedHandle(long handle, boolean persistent) {
    if (persistent) {
      Native.closeRocksDBUpdatingJoiner(handle);
    } else {
      Native.closeUpdatingJoiner(handle);
    }
  }

  @Override
  protected long stateBytesHandle() {
    return directRocksDBState()
        ? Native.rocksdbUpdatingJoinerStateBytes(handle)
        : Native.updatingJoinerStateBytes(handle);
  }

  @Override
  public void open() throws Exception {
    super.open();
    batchReceiver = this::emitNativeBatch;
    if (miniBatch) {
      boundary = new MiniBatchBoundary(miniBatchSize);
      miniBatchMetrics = new MiniBatchMetrics(getMetricGroup());
      getMetricGroup().gauge("leftBundleReducedSize", () -> leftBundleReducedSize);
      getMetricGroup().gauge("rightBundleReducedSize", () -> rightBundleReducedSize);
    }
    leftCoalescer =
        ownResource(
            BatchCoalescer.create(
                runtimeOptions(), getProcessingTimeService(), in -> ingest(in, true)));
    rightCoalescer =
        ownResource(
            BatchCoalescer.create(
                runtimeOptions(), getProcessingTimeService(), in -> ingest(in, false)));
  }

  @Override
  public void processElement1(StreamRecord<ArrowBatch> element) {
    ColumnarRecordMetrics.countIngested(getMetricGroup(), element.getValue().rowCount());
    ingestSide(element.getValue().root(), true);
  }

  @Override
  public void processElement2(StreamRecord<ArrowBatch> element) {
    ColumnarRecordMetrics.countIngested(getMetricGroup(), element.getValue().rowCount());
    ingestSide(element.getValue().root(), false);
  }

  private void ingestSide(VectorSchemaRoot in, boolean left) {
    if (leftCoalescer == null) {
      ingest(in, left);
      return;
    }
    // The join changelog depends on the interleaving of the two inputs, so cross-side order must
    // survive coalescing: draining the other side before buffering this one means at most one side
    // is ever pending, and batches still reach the joiner in arrival order.
    (left ? rightCoalescer : leftCoalescer).flush();
    (left ? leftCoalescer : rightCoalescer).add(in);
  }

  private void ingest(VectorSchemaRoot in, boolean left) {
    process(in, left);
    publishStateBytes();
  }

  private void process(VectorSchemaRoot in, boolean left) {
    if (!miniBatch) {
      join(in, left);
      return;
    }
    int rows = in.getRowCount();
    miniBatchMetrics.onPhysicalBatch();
    try {
      int offset = 0;
      while (offset < rows) {
        boolean firstContribution = offset == 0 || boundary.bufferedRows() == 0;
        int length = boundary.nextSliceLength(rows - offset);
        if (length < rows - offset) {
          miniBatchMetrics.onPhysicalBatchSplit();
        }
        if (offset == 0 && length == rows) {
          joinOpen(in, left);
        } else {
          try (VectorSchemaRoot slice = in.slice(offset, length)) {
            joinOpen(slice, left);
          }
        }
        miniBatchMetrics.onSlice(length, firstContribution);
        if (left) {
          leftBundleRows += length;
        } else {
          rightBundleRows += length;
        }
        offset += length;
        if (boundary.onSlice(length)) {
          flushBundle(FlushReason.COUNT);
        }
      }
    } finally {
      in.close();
    }
  }

  private void join(VectorSchemaRoot in, boolean left) {
    try {
      joinOpen(in, left);
    } finally {
      in.close();
    }
  }

  private void joinOpen(VectorSchemaRoot in, boolean left) {
    BufferAllocator inAllocator =
        in.getFieldVectors().isEmpty() ? allocator : in.getFieldVectors().get(0).getAllocator();
    try (SerializedJoinInput prepared =
            SerializedJoinInput.prepare(in, left ? leftType : rightType);
        ArrowArray inArray = ArrowArray.allocateNew(inAllocator);
        ArrowSchema inSchema = ArrowSchema.allocateNew(inAllocator)) {
      Data.exportVectorSchemaRoot(
          inAllocator,
          MapListRepresentation.forExport(prepared.root()),
          dictionaries,
          inArray,
          inSchema);
      // Flink's TtlTimeProvider clock: the processing-time service is System.currentTimeMillis in
      // production and harness-controlled in tests, so expiry is deterministic to test.
      long now = getProcessingTimeService().getCurrentProcessingTime();
      if (directRocksDBState()) {
        if (left) {
          Native.pushLeftRocksDBUpdatingJoiner(
              handle, inArray.memoryAddress(), inSchema.memoryAddress(), now, batchReceiver);
        } else {
          Native.pushRightRocksDBUpdatingJoiner(
              handle, inArray.memoryAddress(), inSchema.memoryAddress(), now, batchReceiver);
        }
      } else if (left) {
        Native.pushLeftUpdatingJoiner(
            handle, inArray.memoryAddress(), inSchema.memoryAddress(), now, batchReceiver);
      } else {
        Native.pushRightUpdatingJoiner(
            handle, inArray.memoryAddress(), inSchema.memoryAddress(), now, batchReceiver);
      }
    }
  }

  private void emitNativeBatch(long arrayAddress, long schemaAddress) {
    try (ArrowArray array = ArrowArray.wrap(arrayAddress);
        ArrowSchema schema = ArrowSchema.wrap(schemaAddress)) {
      VectorSchemaRoot out = Data.importVectorSchemaRoot(allocator, array, schema, dictionaries);
      if (out.getRowCount() == 0) {
        out.close();
        return;
      }
      emittedRows += out.getRowCount();
      ArrowBatch batch = new ArrowBatch(out);
      try {
        ColumnarRecordMetrics.emit(output, getMetricGroup(), batch);
      } catch (RuntimeException | Error failure) {
        batch.closeUnclaimed();
        throw failure;
      }
    }
  }

  @Override
  public void processWatermark1(Watermark mark) throws Exception {
    flushBeforeInputWatermark();
    super.processWatermark1(mark);
  }

  @Override
  public void processWatermark2(Watermark mark) throws Exception {
    flushBeforeInputWatermark();
    super.processWatermark2(mark);
  }

  private void flushBeforeInputWatermark() {
    flushCoalescers();
    if (miniBatch && hasBufferedBundle()) {
      flushBundle(FlushReason.WATERMARK);
      publishStateBytes();
    }
  }

  @Override
  public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
    flushCoalescers();
    if (miniBatch && hasBufferedBundle()) {
      flushBundle(FlushReason.CHECKPOINT);
    }
    super.prepareSnapshotPreBarrier(checkpointId);
  }

  @Override
  public void finish() throws Exception {
    flushCoalescers();
    if (miniBatch && hasBufferedBundle()) {
      flushBundle(FlushReason.FINISH);
    }
    super.finish();
  }

  private void flushCoalescers() {
    if (leftCoalescer != null) {
      leftCoalescer.flush();
      rightCoalescer.flush();
    }
  }

  private boolean hasBufferedBundle() {
    return leftBundleRows != 0 || rightBundleRows != 0;
  }

  private void flushBundle(FlushReason reason) {
    boolean direct = directRocksDBState();
    long transientBytes =
        direct
            ? Native.rocksdbUpdatingJoinerStagingBytes(handle)
            : Native.updatingJoinerStagingBytes(handle);
    long touchedKeys =
        direct
            ? Native.rocksdbUpdatingJoinerStagedKeys(handle)
            : Native.updatingJoinerStagedKeys(handle);
    long leftRecords =
        direct
            ? Native.rocksdbUpdatingJoinerStagedRecords(handle, true)
            : Native.updatingJoinerStagedRecords(handle, true);
    long rightRecords =
        direct
            ? Native.rocksdbUpdatingJoinerStagedRecords(handle, false)
            : Native.updatingJoinerStagedRecords(handle, false);
    leftBundleReducedSize = saturatedInt(Math.max(0, leftBundleRows - leftRecords));
    rightBundleReducedSize = saturatedInt(Math.max(0, rightBundleRows - rightRecords));
    long before = emittedRows;
    if (direct) {
      Native.flushRocksDBUpdatingJoiner(handle, batchReceiver);
    } else {
      Native.flushUpdatingJoiner(handle, batchReceiver);
    }
    miniBatchMetrics.onFlush(reason, emittedRows - before, touchedKeys, transientBytes);
    boundary.reset();
    leftBundleRows = 0;
    rightBundleRows = 0;
  }

  private static int saturatedInt(long value) {
    return (int) Math.min(Integer.MAX_VALUE, value);
  }


}
