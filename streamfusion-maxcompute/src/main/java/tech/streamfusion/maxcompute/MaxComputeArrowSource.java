package tech.streamfusion.maxcompute;

import flink.connector.odps.com.aliyun.odps.table.configuration.ReaderOptions;
import flink.connector.odps.com.aliyun.odps.table.read.SplitReader;
import flink.connector.odps.com.aliyun.odps.table.read.TableIncrementalReadSession;
import flink.connector.odps.com.aliyun.odps.table.read.split.InputSplit;
import flink.connector.odps.com.aliyun.odps.table.read.split.InputSplitWithRowRange;
import flink.connector.odps.com.aliyun.odps.table.read.split.impl.RowRangeInputSplit;
import flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.vector.IntVector;
import org.apache.flink.api.common.eventtime.WatermarkAlignmentParams;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.SingleThreadMultiplexSourceReaderBase;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.odps.sink.table.TableUtils;
import org.apache.flink.odps.source.OdpsSourceBase;
import org.apache.flink.odps.source.split.OdpsSourceSplit;
import org.apache.flink.odps.table.OdpsOptions;
import org.apache.flink.odps.util.ArrowUtils;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.ExceptionUtils;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.TimestampAccessor;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.NativeSourceRecord;
import tech.streamfusion.operator.NativeSourceWatermarks;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.operator.TaskOffHeapMemory;
import tech.streamfusion.operator.WatermarkExpression;

/** Preserves MaxCompute's split planning and checkpoint format while emitting Arrow batches. */
public final class MaxComputeArrowSource<CheckpointT>
    implements Source<ArrowBatch, OdpsSourceSplit, CheckpointT> {
  private static final long serialVersionUID = 1L;

  private final OdpsSourceBase<CheckpointT> delegate;
  private final OdpsConf connection;
  private final org.apache.flink.configuration.Configuration options;
  private final RowType rowType;
  private final List<String> metadata;
  private final Set<String> wireOnlyFields;
  private final int rowtimeIndex;
  private final WatermarkExpression watermark;
  private final long idleTimeoutMillis;
  private final Long splitRowLimit;
  private final boolean emitOnEvent;
  private final WatermarkAlignmentParams alignment;

  public MaxComputeArrowSource(
      OdpsSourceBase<CheckpointT> delegate,
      OdpsConf connection,
      org.apache.flink.configuration.Configuration options,
      RowType rowType,
      List<String> metadata,
      Set<String> wireOnlyFields,
      int rowtimeIndex,
      WatermarkExpression watermark,
      long idleTimeoutMillis) {
    this(delegate, connection, options, rowType, metadata, wireOnlyFields, rowtimeIndex, watermark,
        idleTimeoutMillis, null);
  }

  public MaxComputeArrowSource(
      OdpsSourceBase<CheckpointT> delegate,
      OdpsConf connection,
      org.apache.flink.configuration.Configuration options,
      RowType rowType,
      List<String> metadata,
      Set<String> wireOnlyFields,
      int rowtimeIndex,
      WatermarkExpression watermark,
      long idleTimeoutMillis,
      Long splitRowLimit) {
    this(delegate, connection, options, rowType, metadata, wireOnlyFields, rowtimeIndex, watermark,
        idleTimeoutMillis, splitRowLimit, false);
  }

  public MaxComputeArrowSource(
      OdpsSourceBase<CheckpointT> delegate,
      OdpsConf connection,
      org.apache.flink.configuration.Configuration options,
      RowType rowType,
      List<String> metadata,
      Set<String> wireOnlyFields,
      int rowtimeIndex,
      WatermarkExpression watermark,
      long idleTimeoutMillis,
      Long splitRowLimit,
      boolean emitOnEvent) {
    this(delegate, connection, options, rowType, metadata, wireOnlyFields, rowtimeIndex, watermark,
        idleTimeoutMillis, splitRowLimit, emitOnEvent, null);
  }

  public MaxComputeArrowSource(
      OdpsSourceBase<CheckpointT> delegate,
      OdpsConf connection,
      org.apache.flink.configuration.Configuration options,
      RowType rowType,
      List<String> metadata,
      Set<String> wireOnlyFields,
      int rowtimeIndex,
      WatermarkExpression watermark,
      long idleTimeoutMillis,
      Long splitRowLimit,
      boolean emitOnEvent,
      WatermarkAlignmentParams alignment) {
    this.delegate = delegate;
    this.connection = connection;
    this.options = options;
    this.rowType = rowType;
    this.metadata = List.copyOf(metadata);
    this.wireOnlyFields = Set.copyOf(wireOnlyFields);
    this.rowtimeIndex = rowtimeIndex;
    this.watermark = watermark;
    this.idleTimeoutMillis = idleTimeoutMillis;
    this.splitRowLimit = splitRowLimit;
    this.emitOnEvent = emitOnEvent;
    this.alignment = alignment;
  }

  public Long splitRowLimit() {
    return splitRowLimit;
  }

  public Transformation<ArrowBatch> addTo(StreamExecutionEnvironment environment, String name) {
    var strategy = watermark == null
        ? WatermarkStrategy.<ArrowBatch>noWatermarks()
        : NativeSourceWatermarks.strategy(idleTimeoutMillis, emitOnEvent);
    if (alignment != null) {
      strategy = strategy.withWatermarkAlignment(
          alignment.getWatermarkGroup(),
          Duration.ofMillis(alignment.getMaxAllowedWatermarkDrift()),
          Duration.ofMillis(alignment.getUpdateInterval()));
    }
    return environment
        .fromSource(this, strategy, name, ArrowBatchTypeInformation.INSTANCE)
        .getTransformation();
  }

  @Override
  public Boundedness getBoundedness() {
    return delegate.getBoundedness();
  }

  @Override
  public SplitEnumerator<OdpsSourceSplit, CheckpointT> createEnumerator(
      SplitEnumeratorContext<OdpsSourceSplit> context) throws Exception {
    return delegate.createEnumerator(context);
  }

  @Override
  public SplitEnumerator<OdpsSourceSplit, CheckpointT> restoreEnumerator(
      SplitEnumeratorContext<OdpsSourceSplit> context, CheckpointT checkpoint) throws Exception {
    return delegate.restoreEnumerator(context, checkpoint);
  }

  @Override
  public SimpleVersionedSerializer<OdpsSourceSplit> getSplitSerializer() {
    return delegate.getSplitSerializer();
  }

  @Override
  public SimpleVersionedSerializer<CheckpointT> getEnumeratorCheckpointSerializer() {
    return delegate.getEnumeratorCheckpointSerializer();
  }

  @Override
  public SourceReader<ArrowBatch, OdpsSourceSplit> createReader(SourceReaderContext context) {
    TaskOffHeapMemory.initialize(context.getConfiguration());
    TaskOffHeapMemory.registerMetrics(context.metricGroup());
    var batches = context.metricGroup().counter("maxcomputeArrowReadBatches");
    var rows = context.metricGroup().counter("maxcomputeArrowReadRows");
    if (options.get(OdpsOptions.SCAN_PARTITION_LATEST)) {
      return new MaxComputeLatestPartitionReader(context, () -> new Reader(context, batches, rows));
    }
    return new Reader(context, batches, rows);
  }

  private final class Reader
      extends SingleThreadMultiplexSourceReaderBase<
          NativeSourceRecord, ArrowBatch, OdpsSourceSplit, Cursor> {
    private final UnclaimedBatches unclaimed;

    Reader(
        SourceReaderContext context,
        org.apache.flink.metrics.Counter batches,
        org.apache.flink.metrics.Counter rows) {
      this(context, batches, rows, new UnclaimedBatches());
    }

    private Reader(
        SourceReaderContext context,
        org.apache.flink.metrics.Counter batches,
        org.apache.flink.metrics.Counter rows,
        UnclaimedBatches unclaimed) {
      super(
          () -> new BatchSplitReader(unclaimed),
          (record, output, state) -> {
            long count = record.nextOffset() - state.offset;
            try {
              record.emit(output, offset -> state.offset = offset);
              batches.inc();
              rows.inc(count);
            } catch (Throwable failure) {
              record.discardUnclaimed();
              throw failure;
            }
          },
          context.getConfiguration(),
          context);
      this.unclaimed = unclaimed;
    }

    @Override
    public void close() throws Exception {
      try (var ignored = unclaimed) {
        super.close();
      }
    }

    @Override
    public void start() {
      if (getNumberOfCurrentlyAssignedSplits() == 0) context.sendSplitRequest();
    }

    @Override
    protected void onSplitFinished(Map<String, Cursor> finished) {
      if (getNumberOfCurrentlyAssignedSplits() == 0) context.sendSplitRequest();
    }

    @Override
    protected Cursor initializedState(OdpsSourceSplit split) {
      return new Cursor(split);
    }

    @Override
    protected OdpsSourceSplit toSplitType(String splitId, Cursor state) {
      var split = state.split;
      return new OdpsSourceSplit(
          splitId,
          split.getSplitIndex(),
          split.getSplit(),
          split.getBatchReadSession(),
          state.offset);
    }
  }

  private Set<String> incrementalColumns() {
    var columns = new java.util.HashSet<>(wireOnlyFields);
    columns.addAll(Set.of("__meta_op_type", "__meta_timestamp", "__operation"));
    return columns;
  }

  private static final class Cursor {
    final OdpsSourceSplit split;
    long offset;

    Cursor(OdpsSourceSplit split) {
      this.split = split;
      offset = split.getRecordsToSkip();
    }
  }

  final class BatchSplitReader
      implements org.apache.flink.connector.base.source.reader.splitreader.SplitReader<
          NativeSourceRecord, OdpsSourceSplit> {
    private final ArrayDeque<OdpsSourceSplit> pending = new ArrayDeque<>();
    private final UnclaimedBatches unclaimed;
    private final Object pauseLock = new Object();
    private final org.apache.arrow.vector.types.pojo.Schema outputLayout =
        ArrowConversion.toArrowSchema(rowType);
    private final org.apache.arrow.vector.types.pojo.Schema layout =
        new org.apache.arrow.vector.types.pojo.Schema(
            outputLayout.getFields().subList(0, rowType.getFieldCount() - metadata.size()));
    private final MaxComputeArrowBuffers.ImportPlan snapshotBuffers =
        new MaxComputeArrowBuffers.ImportPlan(layout, wireOnlyFields);
    private final MaxComputeArrowBuffers.ImportPlan incrementalBuffers =
        new MaxComputeArrowBuffers.ImportPlan(layout, incrementalColumns());
    private final WatermarkExpression.Evaluator watermarks =
        watermark == null ? null : watermark.open();
    private final long maxRows = splitRowLimit == null ? Long.MAX_VALUE : splitRowLimit;
    private final int sdkBatchRows = options.get(OdpsOptions.SPLIT_BATCH_READ_SIZE);
    private final int metadataBatchRows =
        Math.min(sdkBatchRows, OdpsOptions.SPLIT_BATCH_READ_SIZE.defaultValue());
    private OdpsSourceSplit active;
    private OwnedReader reader;
    private long restoreOffset;
    private long fetched;
    private long metadataEnd = -1;
    private boolean paused;
    private boolean wakeRequested; // guarded by pauseLock
    private NativeSourceWatermarks.EventBatch eventBatch;
    private long splitWatermark = Long.MIN_VALUE;

    BatchSplitReader(UnclaimedBatches unclaimed) {
      this.unclaimed = unclaimed;
    }

    @Override
    public RecordsWithSplitIds<NativeSourceRecord> fetch() throws IOException {
      if (paused) {
        awaitWakeUp();
        return BatchRecords.empty();
      }
      if (eventBatch != null) return nextEventBatch();
      if (active == null) {
        active = pending.removeFirst();
        restoreOffset = active.getRecordsToSkip();
        fetched = 0;
        if (splitRowLimit != null && restoreOffset >= maxRows) return finishActive();
        InputSplit input = active.getSplit();
        if (input instanceof InputSplitWithRowRange) {
          var range = ((InputSplitWithRowRange) input).getRowRange();
          long count = range.getNumRecord();
          if (restoreOffset > count) {
            throw new IOException(
                "MaxCompute checkpoint exceeds its row-range split: " + active.splitId());
          }
          if (layout.getFields().isEmpty()
              && metadataBatchRows > 0
              && !(active.getBatchReadSession() instanceof TableIncrementalReadSession)) {
            // The session's row range gives the count and all projected values are split metadata.
            metadataEnd = Math.min(count, maxRows);
            fetched = restoreOffset;
            return fetchMetadata();
          }
          if (restoreOffset > 0 || count > maxRows) {
            long remaining = Math.min(count, maxRows) - restoreOffset;
            if (remaining == 0) return finishActive();
            input =
                new RowRangeInputSplit(
                    input.getSessionId(), range.getStartIndex() + restoreOffset, remaining);
            fetched = restoreOffset;
          }
        }
        reader = open(active, input);
      }
      if (metadataEnd >= 0) return fetchMetadata();
      while (fetched < maxRows && reader.delegate.hasNext()) {
        try (var source = reader.delegate.get()) {
          int count = source.getRowCount();
          int withinLimit = (int) Math.min(count, maxRows - fetched);
          long end = fetched + withinLimit;
          if (count == 0 || end <= restoreOffset) {
            fetched = end;
            continue;
          }
          int skip = (int) Math.max(0, restoreOffset - fetched);
          var owned = reader;
          boolean incremental = active.getBatchReadSession() instanceof TableIncrementalReadSession;
          var root =
              (incremental ? incrementalBuffers : snapshotBuffers)
                  .borrow(source, NativeAllocator.SHARED, owned::retain, owned::release);
          if (skip > 0 || withinLimit < count) {
            try (var complete = root) {
              root = complete.slice(skip, withinLimit - skip);
            }
          }
          root = appendMetadata(root, source, active.getBucketId(), incremental, skip);
          return emit(root, end);
        }
      }
      if (restoreOffset > fetched) {
        throw new IOException(
            "MaxCompute split ended before its checkpoint offset: " + active.splitId());
      }
      return finishActive();
    }

    private RecordsWithSplitIds<NativeSourceRecord> fetchMetadata() throws IOException {
      if (fetched == metadataEnd) return finishActive();
      int count = (int) Math.min(metadataBatchRows, metadataEnd - fetched);
      var data = new org.apache.arrow.vector.VectorSchemaRoot(layout, List.of(), count);
      var root = appendMetadata(data, null, active.getBucketId(), false, 0);
      return emit(root, fetched + count);
    }

    private BatchRecords emit(org.apache.arrow.vector.VectorSchemaRoot root, long end) {
      fetched = end;
      if (emitOnEvent) {
        eventBatch = new NativeSourceWatermarks.EventBatch(
            root, rowtimeIndex, watermarks, end - root.getRowCount(), splitWatermark);
        return nextEventBatch();
      }
      return BatchRecords.batch(
          active.splitId(), NativeSourceRecord.fromRoot(root, end, rowtimeIndex, watermarks),
          unclaimed);
    }

    private BatchRecords nextEventBatch() {
      var record = eventBatch.next();
      if (!eventBatch.hasNext()) {
        var drained = eventBatch;
        eventBatch = null;
        splitWatermark = drained.watermark();
        try {
          drained.close();
        } catch (RuntimeException | Error failure) {
          record.discardUnclaimed();
          throw failure;
        }
      }
      return BatchRecords.batch(active.splitId(), record, unclaimed);
    }

    private RecordsWithSplitIds<NativeSourceRecord> finishActive() {
      String finished = active.splitId();
      closeActive();
      return BatchRecords.finished(finished);
    }

    private org.apache.arrow.vector.VectorSchemaRoot appendMetadata(
        org.apache.arrow.vector.VectorSchemaRoot data,
        VectorSchemaRoot wire,
        int bucket,
        boolean incremental,
        int wireOffset)
        throws IOException {
      if (metadata.isEmpty() && !incremental) return data;
      var vectors = new java.util.ArrayList<>(data.getFieldVectors());
      var added = new java.util.ArrayList<org.apache.arrow.vector.FieldVector>();
      int rows = data.getRowCount();
      try {
        for (int i = 0; i < metadata.size(); i++) {
          String key = metadata.get(i);
          var field = outputLayout.getFields().get(layout.getFields().size() + i);
          var vector = field.createVector(NativeAllocator.SHARED);
          added.add(vector);
          vector.setInitialCapacity(rows);
          vector.allocateNew();
          if ("bucket_id".equals(key)) {
            var buckets = (IntVector) vector;
            for (int row = 0; row < rows; row++) buckets.set(row, bucket);
          } else {
            var timestamps = new TimestampAccessor(vector);
            var timestamp = TimestampData.fromEpochMillis(bucket);
            for (int row = 0; row < rows; row++) timestamps.set(row, timestamp);
          }
          vector.setValueCount(rows);
          vectors.add(vector);
        }
        if (incremental) {
          var op = wire.getVector("__meta_op_type");
          if (op == null) op = wire.getVector("__operation");
          if (!(op instanceof flink.connector.odps.org.apache.arrow.vector.TinyIntVector)) {
            throw new IOException("MaxCompute incremental Arrow batch has no operation vector");
          }
          var kinds =
              new org.apache.arrow.vector.TinyIntVector(
                  RowDataArrowConverter.ROW_KIND_COLUMN, NativeAllocator.SHARED);
          added.add(kinds);
          kinds.allocateNew(rows);
          var operation = (flink.connector.odps.org.apache.arrow.vector.TinyIntVector) op;
          for (int row = 0; row < rows; row++) {
            kinds.set(row, ArrowUtils.toFlinkRowKind(operation.get(wireOffset + row)).toByteValue());
          }
          kinds.setValueCount(rows);
          vectors.add(kinds);
        }
        var result = new org.apache.arrow.vector.VectorSchemaRoot(vectors);
        result.setRowCount(rows);
        return result;
      } catch (Throwable failure) {
        added.forEach(org.apache.arrow.vector.FieldVector::close);
        data.close();
        throw failure;
      }
    }

    private OwnedReader open(OdpsSourceSplit split, InputSplit input) throws IOException {
      var builder =
          ReaderOptions.newBuilder()
              .withSettings(TableUtils.getEnvironmentSettings(connection))
              .withCompressionCodec(options.get(OdpsOptions.COMPRESS_CODEC))
              .withReuseBatch(false)
              .withMaxBatchRowCount(sdkBatchRows);
      if (options.get(OdpsOptions.SCAN_DISK_SPILL_ENABLED)) {
        var spill =
            flink.connector.odps.com.aliyun.odps.table.configuration.DiskSpillBufferOptions
                .newBuilder()
                .withMemoryBufferCapacity(options.get(OdpsOptions.SCAN_DISK_SPILL_MEMORY_CAPACITY))
                .withMaxSpillBytes(options.get(OdpsOptions.SCAN_DISK_SPILL_MAX_BYTES))
                .build();
        builder.withDiskSpillBuffer(spill);
      }
      return new OwnedReader(split.getBatchReadSession().createArrowReader(input, builder.build()));
    }

    @Override
    public void handleSplitsChanges(SplitsChange<OdpsSourceSplit> change) {
      if (!(change instanceof SplitsAddition)) {
        throw new UnsupportedOperationException("Unsupported MaxCompute split change: " + change);
      }
      pending.addAll(change.splits());
    }

    @Override
    public void pauseOrResumeSplits(
        Collection<OdpsSourceSplit> pause, Collection<OdpsSourceSplit> resume) {
      if (active != null) {
        if (!paused && pause.stream().anyMatch(split -> active.splitId().equals(split.splitId()))) {
          synchronized (pauseLock) {
            // An earlier active fetch may have been woken to deliver this pause.
            wakeRequested = false;
          }
          paused = true;
        }
        if (resume.stream().anyMatch(split -> active.splitId().equals(split.splitId()))) {
          paused = false;
        }
      }
    }

    private void awaitWakeUp() throws IOException {
      synchronized (pauseLock) {
        try {
          while (!wakeRequested) {
            pauseLock.wait();
          }
          wakeRequested = false;
        } catch (InterruptedException failure) {
          Thread.currentThread().interrupt();
          throw new IOException("Interrupted while waiting for a paused MaxCompute split", failure);
        }
      }
    }

    @Override
    public void wakeUp() {
      synchronized (pauseLock) {
        wakeRequested = true;
        pauseLock.notify();
      }
    }

    @Override
    public void close() {
      try {
        closeActive();
      } finally {
        pending.clear();
        if (watermarks != null) watermarks.close();
      }
    }

    private void closeActive() {
      var closing = reader;
      reader = null;
      active = null;
      metadataEnd = -1;
      paused = false;
      splitWatermark = Long.MIN_VALUE;
      try (var buffered = eventBatch) {
        eventBatch = null;
      } finally {
        if (closing != null) closing.release();
      }
    }
  }

  private static final class OwnedReader {
    private final SplitReader<VectorSchemaRoot> delegate;
    private final AtomicInteger references = new AtomicInteger(1);

    OwnedReader(SplitReader<VectorSchemaRoot> delegate) {
      this.delegate = delegate;
    }

    void retain() {
      references.incrementAndGet();
    }

    void release() {
      if (references.decrementAndGet() == 0) {
        try {
          delegate.close();
        } catch (IOException failure) {
          throw new UncheckedIOException("Closing a MaxCompute Arrow reader", failure);
        }
      }
    }
  }

  /** Tracks batches still owned by the fetcher or Flink's queue at reader shutdown. */
  static final class UnclaimedBatches implements AutoCloseable {
    private ArrayDeque<NativeSourceRecord> pending = new ArrayDeque<>();

    void add(NativeSourceRecord batch) {
      synchronized (this) {
        if (pending != null) {
          pending.addLast(batch);
          return;
        }
      }
      batch.discardUnclaimed();
    }

    synchronized void remove(NativeSourceRecord batch) {
      if (pending != null) pending.removeFirstOccurrence(batch);
    }

    @Override
    public void close() {
      ArrayDeque<NativeSourceRecord> discarded;
      synchronized (this) {
        discarded = pending;
        pending = null;
      }
      if (discarded == null) return;
      RuntimeException failure = null;
      for (var batch : discarded) {
        try {
          batch.discardUnclaimed();
        } catch (RuntimeException cleanup) {
          failure = ExceptionUtils.firstOrSuppressed(cleanup, failure);
        }
      }
      if (failure != null) throw failure;
    }
  }

  private static final class BatchRecords implements RecordsWithSplitIds<NativeSourceRecord> {
    private final Set<String> finished;
    private final UnclaimedBatches unclaimed;
    private String split;
    private NativeSourceRecord batch;

    private BatchRecords(
        String split, NativeSourceRecord batch, Set<String> finished, UnclaimedBatches unclaimed) {
      this.split = split;
      this.batch = batch;
      this.finished = finished;
      this.unclaimed = unclaimed;
    }

    static BatchRecords batch(String split, NativeSourceRecord batch, UnclaimedBatches unclaimed) {
      unclaimed.add(batch);
      return new BatchRecords(split, batch, Set.of(), unclaimed);
    }

    static BatchRecords empty() {
      return new BatchRecords(null, null, Set.of(), null);
    }

    static BatchRecords finished(String split) {
      return new BatchRecords(null, null, Set.of(split), null);
    }

    @Override
    public String nextSplit() {
      String next = split;
      split = null;
      return next;
    }

    @Override
    public NativeSourceRecord nextRecordFromSplit() {
      NativeSourceRecord next = batch;
      batch = null;
      if (next != null) unclaimed.remove(next);
      return next;
    }

    @Override
    public Set<String> finishedSplits() {
      return finished;
    }

    @Override
    public void recycle() {
      var discarded = nextRecordFromSplit();
      if (discarded != null) discarded.discardUnclaimed();
    }
  }
}
