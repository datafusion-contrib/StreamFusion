package tech.streamfusion.operator;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.ByteStringTransport;
import tech.streamfusion.arrow.MapListRepresentation;
import tech.streamfusion.operator.stream.MiniBatchBoundary;
import tech.streamfusion.operator.stream.MiniBatchMetrics;
import tech.streamfusion.operator.stream.MiniBatchMetrics.FlushReason;
import tech.streamfusion.state.RocksDBNativeStateSupport;

/**
 * Append-only streaming Top-N, fed Arrow batches and emitting Arrow batches. The changelog flows
 * Arrow with no per-operator transpose; each partitioned shuffle stays columnar where the input is
 * a columnar producer, and the row↔Arrow conversion happens only at the host edges. The output
 * batch carries the changelog kind on its {@code $row_kind$} column. Unbounded non-time ROW_NUMBER
 * retains every row and selects row-identity update pairs after handle creation/restoration.
 */
public class NativeColumnarTopNOperator extends AbstractNativeStatefulOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private static final long serialVersionUID = 2333881483346346987L;
  private static final int[] NO_BYTE_PAYLOAD = {};

  private final int[] partitionColumns;
  private final RowType rowType;
  private final int[] sortIndices;
  private final int[] sortAscending;
  private final int[] sortNullsFirst;
  private final long offset;
  private final long limit;
  private final int rankEndColumn;
  private final boolean firstBound;
  private final boolean nonTimeRowNumber;
  private final boolean outputRankNumber;
  private final boolean retracting;
  // Update-fast mode (Flink's UpdatableTopNFunction shape): the unique-key columns identifying the
  // row a record replaces; null for the append-only and retracting rankers.
  private final int[] rowKeyColumns;
  private final int[] rowKeyTimestampPrecisions;
  private final boolean generateUpdateBefore;
  private final boolean netDiff;
  private final long miniBatchSize;
  private final long stateTtlMillis;

  private transient MiniBatchBoundary boundary;
  private transient MiniBatchMetrics miniBatchMetrics;
  private transient BatchCoalescer coalescer;
  private transient long cacheSize;
  private transient double cacheHitRate;
  private transient long cacheBytes;
  private transient Counter invalidTopSize;

  public NativeColumnarTopNOperator(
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
      int maxParallelism) {
    this(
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
        -1);
  }

  public NativeColumnarTopNOperator(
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
      int rankEndColumn) {
    this(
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
        false);
  }

  public NativeColumnarTopNOperator(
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
      boolean firstBound) {
    this(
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
        false);
  }

  public NativeColumnarTopNOperator(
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
    super("top-n", keyTimestampPrecisions, maxParallelism);
    this.partitionColumns = partitionColumns;
    this.rowType = rowType;
    this.sortIndices = sortIndices;
    this.sortAscending = sortAscending;
    this.sortNullsFirst = sortNullsFirst;
    this.offset = offset;
    this.limit = limit;
    if (firstBound && (rankEndColumn < 0 || offset != 0)) {
      throw new IllegalArgumentException(
          "first-bound state requires variable Top-N without OFFSET");
    }
    if (nonTimeRowNumber
        && (offset != 0
            || limit != Long.MAX_VALUE
            || rankEndColumn != -1
            || !outputRankNumber
            || retracting
            || rowKeyColumns != null
            || !generateUpdateBefore
            || netDiff
            || firstBound
            || stateTtlMillis > 0)) {
      throw new IllegalArgumentException(
          "non-time ROW_NUMBER requires unbounded insert-only state without TTL or net diff");
    }
    this.rankEndColumn = rankEndColumn;
    this.firstBound = firstBound;
    this.nonTimeRowNumber = nonTimeRowNumber;
    this.outputRankNumber = outputRankNumber;
    this.retracting = retracting;
    this.rowKeyColumns = rowKeyColumns;
    this.rowKeyTimestampPrecisions = rowKeyTimestampPrecisions;
    this.generateUpdateBefore = generateUpdateBefore;
    this.netDiff = netDiff && !firstBound && !nonTimeRowNumber;
    this.miniBatchSize = miniBatchSize;
    this.stateTtlMillis = stateTtlMillis;
  }

  /** Whether this is Flink's UpdatableTopNFunction shape (a unique-keyed changelog input). */
  private boolean updateFast() {
    return rowKeyColumns != null;
  }

  private long rankCacheSize = org.apache.flink.table.api.config.ExecutionConfigOptions
      .TABLE_EXEC_RANK_TOPN_CACHE_SIZE.defaultValue();
  private boolean tiedRowKeyOrder;

  public void setTiedRowKeyOrder(boolean enabled) {
    tiedRowKeyOrder = enabled;
  }

  public void setRankCacheSize(long size) {
    rankCacheSize = size;
  }

  private RowType keyType(int[] columns) {
    return RowType.of(java.util.Arrays.stream(columns).mapToObj(rowType::getTypeAt)
        .toArray(org.apache.flink.table.types.logical.LogicalType[]::new));
  }

  private boolean usesStockTtlCache() {
    return firstBound && updateFast() && stateTtlMillis > 0;
  }

  private void flushStockTtlCache() {
    if (usesStockTtlCache()) {
      Native.flushTopNTtlCache(handle, directRocksDBState(),
          getProcessingTimeService().getCurrentProcessingTime());
    }
  }

  @Override
  protected boolean usesDirectRocksDBState() {
    return true;
  }

  @Override
  protected RocksDBNativeStateSupport resolveRocksDBState(boolean rawStateRestored) {
    return resolveRocksDB(rawStateRestored, () -> true, stateTtlMillis);
  }

  @Override
  protected long createRocksDBHandle(
      RocksDBNativeStateSupport rocksdb, byte[][] restoredPartitions) {
    long now = getProcessingTimeService().getCurrentProcessingTime();
    if (updateFast()) {
      return withInputSchema(
          schemaAddress ->
              Native.createRocksDBUpdateFastTopNRanker(
                  partitionColumns,
                  keyTimestampPrecisions(),
                  rowKeyColumns,
                  rowKeyTimestampPrecisions,
                  sortIndices,
                  sortAscending,
                  sortNullsFirst,
                  offset,
                  limit,
                  rankEndColumn,
                  outputRankNumber,
                  generateUpdateBefore,
                  stateTtlMillis,
                  now,
                  memoryBudgetBytes(),
                  schemaAddress,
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
    return withInputSchema(
        schemaAddress ->
            Native.createRocksDBTopNRanker(
                partitionColumns,
                keyTimestampPrecisions(),
                sortIndices,
                sortAscending,
                sortNullsFirst,
                offset,
                limit,
                rankEndColumn,
                outputRankNumber,
                retracting,
                generateUpdateBefore,
                netDiff,
                stateTtlMillis,
                now,
                memoryBudgetBytes(),
                schemaAddress,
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

  public NativeColumnarTopNOperator withBytePayload(int[] columns) {
    return columns.length == 0 ? this : new ByteBacked(this, columns);
  }

  protected int[] bytePayloadColumns() {
    return NO_BYTE_PAYLOAD;
  }

  private static final class ByteBacked extends NativeColumnarTopNOperator {
    private static final long serialVersionUID = 1L;

    private final int[] columns;

    private ByteBacked(NativeColumnarTopNOperator source, int[] columns) {
      super(
          source.partitionColumns,
          source.keyTimestampPrecisions(),
          source.rowType,
          source.sortIndices,
          source.sortAscending,
          source.sortNullsFirst,
          source.offset,
          source.limit,
          source.outputRankNumber,
          source.retracting,
          source.rowKeyColumns,
          source.rowKeyTimestampPrecisions,
          source.generateUpdateBefore,
          source.netDiff,
          source.miniBatchSize,
          source.stateTtlMillis,
          source.maxParallelism(),
          source.rankEndColumn,
          source.firstBound,
          source.nonTimeRowNumber);
      this.columns = columns.clone();
    }

    @Override
    protected int[] bytePayloadColumns() {
      return columns;
    }
  }

  private long withInputSchema(java.util.function.LongUnaryOperator action) {
    return hasStockStateContract()
        ? withRowSchema(
            tech.streamfusion.arrow.MapListRepresentation.forIpc(
                tech.streamfusion.arrow.ArrowConversion.toBinaryRowKeySchema(
                    rowType, partitionColumns)),
            action)
        : withRowSchema(
            ByteStringTransport.inputSchema(
                MapListRepresentation.forIpc(runtimeOptions().arrowSchema(rowType)),
                bytePayloadColumns()),
            action);
  }

  @Override
  protected String[] checkpointRocksDBHandle(String snapshotDirectory) {
    if (directRocksDBState()) flushStockTtlCache();
    return directRocksDBState()
        ? Native.checkpointRocksDBTopNRanker(handle, snapshotDirectory)
        : super.checkpointRocksDBHandle(snapshotDirectory);
  }

  @Override
  protected byte[][] snapshotCanonicalPartitions() {
    if (directRocksDBState()) flushStockTtlCache();
    return directRocksDBState()
        ? Native.snapshotRocksDBTopNRankerPartitions(handle)
        : snapshotRawPartitions();
  }

  @Override
  protected long createHandle() {
    if (updateFast()) {
      return Native.createUpdateFastTopNRanker(
          partitionColumns,
          keyTimestampPrecisions(),
          rowKeyColumns,
          rowKeyTimestampPrecisions,
          sortIndices,
          sortAscending,
          sortNullsFirst,
          offset,
          limit,
          rankEndColumn,
          outputRankNumber,
          generateUpdateBefore,
          stateTtlMillis,
          memoryBudgetBytes());
    }
    return Native.createTopNRanker(
        partitionColumns,
        keyTimestampPrecisions(),
        sortIndices,
        sortAscending,
        sortNullsFirst,
        offset,
        limit,
        rankEndColumn,
        outputRankNumber,
        retracting,
        generateUpdateBefore,
        netDiff,
        stateTtlMillis,
        memoryBudgetBytes());
  }

  @Override
  protected long restoreRawHandle(byte[][] snapshots) {
    if (updateFast()) {
      return Native.restoreUpdateFastTopNRankerPartitions(
          partitionColumns,
          keyTimestampPrecisions(),
          rowKeyColumns,
          rowKeyTimestampPrecisions,
          sortIndices,
          sortAscending,
          sortNullsFirst,
          offset,
          limit,
          rankEndColumn,
          outputRankNumber,
          generateUpdateBefore,
          stateTtlMillis,
          getProcessingTimeService().getCurrentProcessingTime(),
          snapshots,
          memoryBudgetBytes());
    }
    return Native.restoreTopNRankerPartitions(
        partitionColumns,
        keyTimestampPrecisions(),
        sortIndices,
        sortAscending,
        sortNullsFirst,
        offset,
        limit,
        rankEndColumn,
        outputRankNumber,
        retracting,
        generateUpdateBefore,
        netDiff,
        stateTtlMillis,
        getProcessingTimeService().getCurrentProcessingTime(),
        snapshots,
        memoryBudgetBytes());
  }

  @Override
  protected byte[][] snapshotRawPartitions() {
    flushStockTtlCache();
    return Native.snapshotTopNRankerPartitions(handle, maxParallelism(), keyTimestampPrecisions());
  }

  @Override
  protected boolean writeAsyncMemorySnapshot(
      CheckpointableKeyedStateBackend<?> backend, long timerDeadline, long checkpointId) throws Exception {
    return captureAsyncMemorySnapshot(backend, timerDeadline, checkpointId, () -> {
      flushStockTtlCache();
      return Native.captureTopNRankerSnapshot(handle, maxParallelism());
    });
  }

  @Override
  protected java.util.function.LongConsumer memoryStateCopier() {
    final long source = handle;
    return target -> Native.copyTopNCanonicalMemoryState(source, target);
  }

  @Override
  protected void closeHandle() {
    closeCapturedHandle(handle, directRocksDBState());
  }

  @Override
  protected void closeCapturedHandle(long handle, boolean persistent) {
    if (persistent) {
      Native.closeRocksDBTopNRanker(handle);
    } else {
      Native.closeTopNRanker(handle);
    }
  }

  @Override
  protected long stateBytesHandle() {
    return directRocksDBState()
        ? Native.rocksdbTopNRankerStateBytes(handle)
        : Native.topNRankerStateBytes(handle);
  }

  @Override
  protected void configureCapturedHandle(long captured, boolean persistent) {
    if (nonTimeRowNumber) Native.enableNonTimeRowNumber(captured, persistent);
    if (firstBound) Native.enableTopNFirstBound(captured, persistent, generateUpdateBefore);
  }

  @Override
  protected void configureStateHandle() {
    if (nonTimeRowNumber) Native.enableNonTimeRowNumber(handle, directRocksDBState());
    if (firstBound) Native.enableTopNFirstBound(handle, directRocksDBState(), generateUpdateBefore);
    if (usesStockTtlCache()) {
      if (tiedRowKeyOrder && directRocksDBState()) {
        var backend = (tech.streamfusion.state.RocksDBNativeKeyedStateBackend<?>)
            getKeyedStateBackend();
        try {
          backend.discardRestoredCanonicalState(
              RankRowKeyOrder.NamespaceSerializer.INSTANCE,
              RankRowKeyOrder.descriptor(keyType(rowKeyColumns), stateTtlMillis));
        } catch (Exception e) {
          throw new IllegalStateException("Cannot import Top-N heap row-key state into RocksDB", e);
        }
      }
      RankRowKeyOrder rowKeyOrder = tiedRowKeyOrder && !directRocksDBState()
          ? new RankRowKeyOrder(this.<Integer>getKeyedStateBackend(), partitionColumns.length,
              keyType(rowKeyColumns), stateTtlMillis,
              () -> getProcessingTimeService().getCurrentProcessingTime())
          : null;
      Native.enableTopNTtlCache(handle, directRocksDBState(),
          new RankPartitionCache(partitionColumns.length, rankCacheSize, stateTtlMillis, rowKeyOrder));
    }
  }

  @Override
  public void open() throws Exception {
    super.open();
    invalidTopSize = getMetricGroup().counter("topn.invalidTopSize");
    if (!retracting) {
      cacheHitRate = directRocksDBState() ? 0.0 : 1.0;
      getMetricGroup().gauge("topn.cache.hitRate", () -> cacheHitRate);
      if (directRocksDBState()) getMetricGroup().gauge("topn.cache.bytes", () -> cacheBytes);
      getMetricGroup().gauge("topn.cache.size", () -> cacheSize);
      publishCacheSize();
    }
    if (netDiff) {
      boundary = new MiniBatchBoundary(miniBatchSize);
      miniBatchMetrics = new MiniBatchMetrics(getMetricGroup());
    }
    coalescer =
        ownResource(
            BatchCoalescer.create(runtimeOptions(), getProcessingTimeService(), this::ingest));
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> element) {
    ColumnarRecordMetrics.countIngested(getMetricGroup(), element.getValue().rowCount());
    VectorSchemaRoot in = element.getValue().root();
    if (coalescer != null) {
      coalescer.add(in);
    } else {
      ingest(in);
    }
  }

  private void ingest(VectorSchemaRoot in) {
    if (!netDiff) {
      try {
        push(in);
      } finally {
        in.close();
      }
      publishStateBytes();
      publishCacheSize();
      return;
    }

    int rows = in.getRowCount();
    miniBatchMetrics.onPhysicalBatch();
    try {
      if (rows == 0) {
        push(in);
      } else {
        int offset = 0;
        while (offset < rows) {
          boolean firstContribution = offset == 0 || boundary.bufferedRows() == 0;
          int length = boundary.nextSliceLength(rows - offset);
          if (length < rows - offset) {
            miniBatchMetrics.onPhysicalBatchSplit();
          }
          if (offset == 0 && length == rows) {
            push(in);
          } else {
            try (VectorSchemaRoot slice = in.slice(offset, length)) {
              push(slice);
            }
          }
          miniBatchMetrics.onSlice(length, firstContribution);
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
    publishCacheSize();
  }

  private void publishCacheSize() {
    if (retracting || handle == 0) return;
    if (directRocksDBState()) {
      long[] stats = Native.rocksdbTopNRankerCacheStats(handle);
      cacheSize = stats[0];
      cacheHitRate = stats[1] + stats[2] == 0 ? 0.0 : (double) stats[1] / (stats[1] + stats[2]);
      cacheBytes = stats[3];
    } else {
      cacheSize = Native.topNRankerCacheSize(handle);
    }
  }

  private void push(VectorSchemaRoot in) {
    BufferAllocator inAllocator =
        in.getFieldVectors().isEmpty() ? allocator : in.getFieldVectors().get(0).getAllocator();
    try (ArrowArray inArray = ArrowArray.allocateNew(inAllocator);
        ArrowSchema inSchema = ArrowSchema.allocateNew(inAllocator);
        ArrowArray outArray = ArrowArray.allocateNew(allocator);
        ArrowSchema outSchema = ArrowSchema.allocateNew(allocator)) {
      Data.exportVectorSchemaRoot(
          inAllocator, MapListRepresentation.forExport(in), dictionaries, inArray, inSchema);
      // Flink's TtlTimeProvider clock: the processing-time service is System.currentTimeMillis in
      // production and harness-controlled in tests, so expiry is deterministic to test.
      long now = getProcessingTimeService().getCurrentProcessingTime();
      if (directRocksDBState()) {
        invalidTopSize.inc(
            Native.pushRocksDBTopNRanker(
                handle,
                inArray.memoryAddress(),
                inSchema.memoryAddress(),
                now,
                outArray.memoryAddress(),
                outSchema.memoryAddress()));
      } else {
        invalidTopSize.inc(
            Native.pushTopNRanker(
                handle,
                inArray.memoryAddress(),
                inSchema.memoryAddress(),
                now,
                outArray.memoryAddress(),
                outSchema.memoryAddress()));
      }
      VectorSchemaRoot out =
          Data.importVectorSchemaRoot(allocator, outArray, outSchema, dictionaries);
      if (out.getRowCount() > 0) {
        ColumnarRecordMetrics.emit(output, getMetricGroup(), new ArrowBatch(out));
      } else {
        out.close();
      }
    }
  }

  @Override
  public void processWatermark(Watermark mark) throws Exception {
    if (coalescer != null) {
      coalescer.flush();
    }
    if (netDiff) {
      flushBundle(FlushReason.WATERMARK);
      publishStateBytes();
    }
    super.processWatermark(mark);
  }

  @Override
  public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
    if (coalescer != null) {
      coalescer.flush();
    }
    if (netDiff) {
      flushBundle(FlushReason.CHECKPOINT);
    }
    super.prepareSnapshotPreBarrier(checkpointId);
  }

  @Override
  public void finish() throws Exception {
    if (coalescer != null) {
      coalescer.flush();
    }
    if (netDiff) {
      flushBundle(FlushReason.FINISH);
    }
    super.finish();
  }

  private void flushBundle(FlushReason reason) {
    // Flink harness cleanup can call finish after state initialization or open failed.
    if (handle == 0 || boundary == null || miniBatchMetrics == null) {
      return;
    }
    long transientBytes =
        directRocksDBState()
            ? Native.rocksdbTopNRankerStagingBytes(handle)
            : Native.topNRankerStagingBytes(handle);
    long touchedPartitions =
        directRocksDBState()
            ? Native.rocksdbTopNRankerStagedPartitions(handle)
            : Native.topNRankerStagedPartitions(handle);
    try (ArrowArray outArray = ArrowArray.allocateNew(allocator);
        ArrowSchema outSchema = ArrowSchema.allocateNew(allocator)) {
      if (directRocksDBState()) {
        Native.flushRocksDBTopNRanker(handle, outArray.memoryAddress(), outSchema.memoryAddress());
      } else {
        Native.flushTopNRanker(handle, outArray.memoryAddress(), outSchema.memoryAddress());
      }
      VectorSchemaRoot out =
          Data.importVectorSchemaRoot(allocator, outArray, outSchema, dictionaries);
      int outputRows = out.getRowCount();
      miniBatchMetrics.onFlush(reason, outputRows, touchedPartitions, transientBytes);
      if (outputRows > 0) {
        ColumnarRecordMetrics.emit(output, getMetricGroup(), new ArrowBatch(out));
      } else {
        out.close();
      }
    }
    boundary.reset();
  }

}
