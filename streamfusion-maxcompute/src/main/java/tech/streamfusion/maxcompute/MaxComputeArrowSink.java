package tech.streamfusion.maxcompute;

import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.odps.storage.StorageWriter;
import org.apache.flink.odps.table.OdpsOptions;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.odps.util.OdpsUtils;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.TaskOffHeapMemory;

/** Supplies retained Arrow vectors to the released connector's Storage upload lifecycle. */
public final class MaxComputeArrowSink implements Sink<ArrowBatch> {
  private static final long serialVersionUID = 1L;
  private static final long FLUSH_RECHECK_MILLIS = 25L;

  private final OdpsConf connection;
  private final Configuration options;
  private final TableIdentifier table;
  private final String partition;
  private final RowType logicalType;
  private final Set<String> normalizedPartitions;

  public MaxComputeArrowSink(
      OdpsConf connection,
      Configuration options,
      TableIdentifier table,
      String partition,
      RowType logicalType,
      Set<String> normalizedPartitions) {
    this.connection = connection;
    this.options = options;
    this.table = table;
    this.partition = partition;
    this.logicalType = logicalType;
    this.normalizedPartitions = Set.copyOf(normalizedPartitions);
  }

  @Override
  public SinkWriter<ArrowBatch> createWriter(InitContext context) throws IOException {
    return new Writer(context);
  }

  private final class Writer implements SinkWriter<ArrowBatch> {
    private final StorageWriter<org.apache.arrow.vector.VectorSchemaRoot> upload;
    private final ProcessingTimeService timers;
    private final long flushMillis;
    private final int subtask;
    private final int maxBatchRows;
    private final org.apache.flink.metrics.Counter batches;
    private final org.apache.flink.metrics.Counter rows;
    private final MaxComputeArrowBuffers.SliceConsumer writeSlice = this::uploadSlice;
    private ScheduledFuture<?> timer;

    Writer(InitContext context) throws IOException {
      long batchSize = options.get(OdpsOptions.INSERT_ARROW_WRITE_BATCH_SIZE);
      if (batchSize <= 0) throw new IOException("Writer batch and buffer limits must be positive");
      maxBatchRows = (int) Math.min(batchSize, Integer.MAX_VALUE);
      TaskOffHeapMemory.registerMetrics(context.metricGroup());
      timers = context.getProcessingTimeService();
      flushMillis = options.get(OdpsOptions.SINK_FLUSH_MAX_INTERVAL).toMillis();
      subtask = context.getSubtaskId();
      batches = context.metricGroup().counter("maxcomputeArrowWrittenBatches");
      rows = context.metricGroup().counter("maxcomputeArrowWrittenRows");
      upload = open();
      try {
        schedule(flushMillis);
      } catch (RuntimeException failure) {
        try {
          close();
        } catch (Exception cleanup) {
          failure.addSuppressed(cleanup);
        }
        throw failure;
      }
    }

    @Override
    public void write(ArrowBatch batch, Context context) throws IOException {
      try (var root = batch.root()) {
        MaxComputeArrowBuffers.forEachSlice(root, maxBatchRows, writeSlice);
      } catch (UncheckedIOException failure) {
        throw failure.getCause();
      }
    }

    private void uploadSlice(org.apache.arrow.vector.VectorSchemaRoot slice) {
      upload.write(slice);
      batches.inc();
      rows.inc(slice.getRowCount());
    }

    @Override
    public void flush(boolean endOfInput) throws IOException {
      upload.flush();
    }

    private void onProcessingTime(long timestamp) {
      schedule(upload.tryFlushAsync() ? flushMillis : FLUSH_RECHECK_MILLIS);
    }

    @Override
    public void close() throws Exception {
      if (timer != null) timer.cancel(false);
      upload.close();
    }

    private void schedule(long delay) {
      if (timers != null && delay > 0) {
        timer =
            timers.registerTimer(timers.getCurrentProcessingTime() + delay, this::onProcessingTime);
      }
    }

    private StorageWriter<org.apache.arrow.vector.VectorSchemaRoot> open() throws IOException {
      try {
        return StorageWriter.open(
            OdpsUtils.getMaxStorageClient(connection, options),
            table,
            partition,
            subtask,
            // Each storage encoder input already contains a complete bounded Arrow batch.
            1,
            options.get(OdpsOptions.INSERT_WRITER_BUFFER_SIZE).getBytes(),
            options.get(OdpsOptions.INSERT_WRITER_MAX_PENDING_BUFFERS),
            (schema, template) -> new BatchEncoder(template));
      } catch (Exception failure) {
        throw new IOException("Opening the MaxCompute Arrow writer", failure);
      }
    }
  }

  private final class BatchEncoder
      implements StorageWriter.Encoder<org.apache.arrow.vector.VectorSchemaRoot> {
    private final VectorSchemaRoot template;
    private final MaxComputeArrowBuffers.ExportPlan buffers;
    private VectorSchemaRoot pending;

    BatchEncoder(VectorSchemaRoot template) {
      this.template = template;
      buffers =
          new MaxComputeArrowBuffers.ExportPlan(
              template.getSchema(),
              template.getVector(0).getAllocator(),
              logicalType.getFieldNames(),
              logicalType,
              normalizedPartitions,
              options.get(OdpsOptions.PARTITION_DEFAULT_VALUE));
    }

    @Override
    public void write(org.apache.arrow.vector.VectorSchemaRoot batch) {
      try {
        pending = buffers.borrow(batch);
      } catch (IOException failure) {
        throw new UncheckedIOException(failure);
      }
    }

    @Override
    public VectorSchemaRoot finishBatch() {
      return pending;
    }

    @Override
    public void reset() {
      if (pending != null) {
        var closing = pending;
        pending = null;
        closing.close();
      }
    }

    @Override
    public void close() {
      try (var unused = template) {
        reset();
      }
    }
  }
}
