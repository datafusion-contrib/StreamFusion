package tech.streamfusion.maxcompute;

import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import flink.connector.odps.com.aliyun.odps.table.configuration.WriterOptions;
import flink.connector.odps.com.aliyun.odps.table.write.BatchWriter;
import flink.connector.odps.com.aliyun.odps.table.write.WriterAttemptId;
import flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.IntStream;
import org.apache.flink.odps.sink.common.AbstractWriteFunction;
import org.apache.flink.odps.sink.common.AbstractWriteOperator;
import org.apache.flink.odps.sink.common.AbstractWriteOperatorFactory;
import org.apache.flink.odps.sink.common.OdpsWriteCoordinatorProvider;
import org.apache.flink.odps.sink.common.OdpsWriteOperatorFactory.OdpsWriteOperatorFactoryBuilder;
import org.apache.flink.odps.sink.insert.InsertFunction;
import org.apache.flink.odps.sink.utils.WriterStatus;
import org.apache.flink.odps.table.OdpsOptions;
import org.apache.flink.odps.util.OdpsUtils;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.RowKind;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ColumnarRecordMetrics;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.operator.TaskOffHeapMemory;

/** Uses the coordinated Tunnel writer's checkpoint and block protocol with Arrow batches. */
public final class MaxComputeTunnelArrowWriter {
  private MaxComputeTunnelArrowWriter() {}

  public static StreamOperatorFactory<Object> factory(OdpsWriteOperatorFactoryBuilder builder) {
    return new Factory(builder);
  }

  private static final class Factory extends AbstractWriteOperatorFactory<RowData> {
    private final OdpsWriteOperatorFactoryBuilder builder;

    Factory(OdpsWriteOperatorFactoryBuilder builder) {
      super(
          builder.getConf(),
          builder.isFileCached()
              ? operator(new MaxComputeCachedArrowWriter.CachedInsert(builder))
              : operator(new ArrowInsert(builder)));
      this.builder = builder;
    }

    @Override
    public OperatorCoordinator.Provider getCoordinatorProvider(String name, OperatorID id) {
      return new OdpsWriteCoordinatorProvider(name, id, builder);
    }
  }

  interface BatchWriterFunction extends java.io.Serializable {
    void write(ArrowBatch batch) throws IOException;
  }

  private static <F extends AbstractWriteFunction<RowData> & BatchWriterFunction> Operator operator(
      F writer) {
    return new Operator(writer, writer);
  }

  private static final class Operator extends AbstractWriteOperator<RowData> {
    private final BatchWriterFunction writer;

    Operator(AbstractWriteFunction<RowData> function, BatchWriterFunction writer) {
      super(function);
      this.writer = writer;
    }

    @Override
    public void open() throws Exception {
      super.open();
      TaskOffHeapMemory.initialize(
          getRuntimeContext().getTaskManagerRuntimeInfo().getConfiguration());
      TaskOffHeapMemory.registerMetrics(getMetricGroup());
    }

    @Override
    public void processElement(StreamRecord<RowData> element) throws Exception {
      // The released operator manages coordination. The physical edge carries ArrowBatch.
      StreamRecord<?> record = element;
      var batch = (ArrowBatch) record.getValue();
      ColumnarRecordMetrics.countIngested(getMetricGroup(), batch.rowCount());
      writer.write(batch);
    }
  }

  private static final class ArrowInsert extends InsertFunction implements BatchWriterFunction {
    private static final long MAILBOX_YIELD_ROWS = 10_000;

    private final boolean standalone;
    private final MaxComputeTunnelPartitions partitioning;
    private final int[] payloadColumns;
    private final int maxBatchRows;

    private transient Map<String, PartitionBatches> partitions;
    private transient long pendingRows;

    ArrowInsert(OdpsWriteOperatorFactoryBuilder builder) {
      super(
          builder.getConf(),
          builder.getOdpsConf(),
          TableIdentifier.of(
              builder.getProjectName(), builder.getSchemaName(), builder.getTableName()),
          builder.getPartition(),
          builder.getDataSchema(),
          builder.isDynamicPartition(),
          builder.isGroupPartition(),
          builder.isSupportPartitionGrouping(),
          builder.getWriteOptions(),
          builder.getPartitionAssigner(),
          builder.getWriteOperationType(),
          builder.getRowType());
      standalone = builder.isStandalone();
      long batchSize = builder.getConf().get(OdpsOptions.INSERT_ARROW_WRITE_BATCH_SIZE);
      // The released InsertFunction flushes after the row count exceeds this setting.
      maxBatchRows = (int) Math.min(Integer.MAX_VALUE - 1L, Math.max(0, batchSize)) + 1;
      partitioning =
          new MaxComputeTunnelPartitions(
              rowType,
              dataSchema.getPartitionKeys(),
              builder.getPartition(),
              builder.getConf().get(OdpsOptions.PARTITION_DEFAULT_VALUE));
      var names = rowType.getFieldNames();
      var columns = IntStream.range(0, names.size())
          .filter(index -> !dataSchema.getPartitionKeys().contains(names.get(index)))
          .toArray();
      payloadColumns =
          isDynamicPartition && !isGroupPartition && columns.length > 0 && columns.length < names.size()
              ? columns : null;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration configuration)
        throws IOException {
      partitions = new LinkedHashMap<>();
      super.open(configuration);
    }

    @Override
    public void write(ArrowBatch batch) throws IOException {
      var root = batch.root();
      if (root.getRowCount() == 0) {
        root.close();
        return;
      }
      // The released uncached InsertFunction rejects retractions before writing any row.
      var kinds = (org.apache.arrow.vector.TinyIntVector)
          root.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
      if (kinds != null) {
        byte insert = RowKind.INSERT.toByteValue();
        for (int row = 0; row < root.getRowCount(); row++) {
          if (kinds.get(row) != insert) {
            try (root) {
              throw new UnsupportedOperationException("MaxCompute Tunnel INSERT requires insert rows");
            }
          }
        }
      }
      if (!isDynamicPartition) {
        enqueue(partition, root);
      } else if (isGroupPartition) {
        String key;
        try {
          key = partitioning.partitionOfGroupedBatch(root);
        } catch (RuntimeException | Error failure) {
          root.close();
          throw failure;
        }
        enqueue(key, root);
      } else {
        partitioning.group(root, payloadColumns, this::enqueue);
      }
    }

    private void enqueue(String key, org.apache.arrow.vector.VectorSchemaRoot root)
        throws IOException {
      var batch = partitions.computeIfAbsent(key, ignored -> new PartitionBatches());
      batch.pending.addLast(root);
      pendingRows += root.getRowCount();
      if (!sessionRequest.containsKey(key)) {
        if (standalone || isGroupPartition) bootstrapForGroupPartition(key);
        else sendBootstrapEvent(key);
      }
      if (ready(key)) {
        drain(key, batch);
      } else if (pendingRows >= MAILBOX_YIELD_ROWS) {
        awaitMailbox();
        if (ready(key)) drain(key, batch);
      }
    }

    private boolean ready(String key) {
      String session = sessionRequest.get(key);
      return session != null && !session.isEmpty();
    }

    private void awaitMailbox() throws IOException {
      try {
        executor.yield();
      } catch (InterruptedException failure) {
        Thread.currentThread().interrupt();
        throw new IOException("Waiting for the MaxCompute Tunnel coordinator", failure);
      }
    }

    private void drain(String key, PartitionBatches batch) throws IOException {
      if (batch.pending.isEmpty()) return;
      var writer = odpsArrowWriterMap.get(key);
      if (writer == null) writer = openBlock(key, batch);
      while (!batch.pending.isEmpty()) {
        try (var input = batch.pending.removeFirst()) {
          pendingRows -= input.getRowCount();
          batch.buffers.writeSlices(input, maxBatchRows, writer);
        }
      }
      odpsArrowWriterUpdateTime.put(key, processingTimeService.getCurrentProcessingTime());
    }

    private BatchWriter<VectorSchemaRoot> openBlock(String key, PartitionBatches batch)
        throws IOException {
      var session = odpsSessionMap.get(key);
      if (session == null) {
        session =
            OdpsUtils.getOrCreateWriteSession(
                tableIdentifier, key, sessionRequest.get(key), settings, false);
        odpsSessionMap.put(key, session);
      }
      long block =
          odpsArrowWriterBlockNumber.getOrDefault(key, (long) taskID - taskParallel) + taskParallel;
      var writer =
          session.createArrowWriter(
              block,
              WriterAttemptId.of(0),
              WriterOptions.newBuilder().withSettings(settings).build());
      odpsArrowWriterMap.put(key, writer);
      try (var template = writer.newElement()) {
        batch.buffers = MaxComputeArrowBuffers.ExportPlan.forWholeRow(
            template, rowType, payloadColumns);
      }
      odpsArrowWriterBlockNumber.put(key, block);
      return writer;
    }

    @Override
    protected void snapshotState(long checkpoint) throws IOException {
      if (standalone) flushRemaining(inputEnded, checkpoint);
      else super.snapshotState(checkpoint);
    }

    @Override
    protected void flushRemaining(boolean endInput, long checkpoint) throws IOException {
      for (var entry : partitions.entrySet()) {
        var batch = entry.getValue();
        if (batch.pending.isEmpty()) continue;
        String key = entry.getKey();
        while (!ready(key)) awaitMailbox();
        drain(key, batch);
      }
      if (standalone) {
        commitWriter();
        for (WriterStatus status : statuses) {
          odpsSessionMap
              .get(status.getPartitionSpec())
              .commit(
                  new flink.connector.odps.com.aliyun.odps.table.write.WriterCommitMessage[] {
                    status.getWriterMessage()
                  });
        }
        reset();
        commitConfirming = false;
      } else {
        super.flushRemaining(endInput, checkpoint);
      }
    }

    @Override
    public void onProcessingTime(long timestamp) throws IOException {
      for (var entry : partitions.entrySet()) {
        String key = entry.getKey();
        var batch = entry.getValue();
        if (ready(key)) drain(key, batch);
        Long updated = odpsArrowWriterUpdateTime.get(key);
        if (updated != null && timestamp - updated >= writerCheckInterval) {
          finishBlock(key);
          batch.buffers = null;
        }
      }
      processingTimeService.registerTimer(
          processingTimeService.getCurrentProcessingTime() + writerCheckInterval, this);
    }

    private void finishBlock(String key) throws IOException {
      var writer = odpsArrowWriterMap.get(key);
      writer.close();
      var status = new WriterStatus();
      status.setPartitionSpec(key);
      status.setSessionId(odpsSessionMap.get(key).getId());
      status.setWriterMessage(writer.commit());
      status.setTotalRecords(writer.currentMetricsValues().counter("recordCount").get().getCount());
      statuses.add(status);
      odpsArrowWriterMap.remove(key);
      odpsArrowWriterUpdateTime.remove(key);
    }

    @Override
    protected void reset() {
      if (partitions != null) {
        for (var batch : partitions.values()) {
          while (!batch.pending.isEmpty()) batch.pending.removeFirst().close();
        }
        partitions.clear();
      }
      pendingRows = 0;
      super.reset();
    }

    private static final class PartitionBatches {
      final ArrayDeque<org.apache.arrow.vector.VectorSchemaRoot> pending = new ArrayDeque<>();
      MaxComputeArrowBuffers.ExportPlan buffers;
    }
  }
}
