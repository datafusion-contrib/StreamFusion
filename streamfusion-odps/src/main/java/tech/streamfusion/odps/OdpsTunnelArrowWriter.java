package tech.streamfusion.odps;

import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import flink.connector.odps.com.aliyun.odps.table.configuration.WriterOptions;
import flink.connector.odps.com.aliyun.odps.table.write.BatchWriter;
import flink.connector.odps.com.aliyun.odps.table.write.WriterAttemptId;
import flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.arrow.vector.VarCharVector;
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
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ColumnarRecordMetrics;
import tech.streamfusion.operator.TaskOffHeapMemory;

/** Uses the coordinated Tunnel writer's checkpoint and block protocol with Arrow batches. */
public final class OdpsTunnelArrowWriter {
  private OdpsTunnelArrowWriter() {}

  public static StreamOperatorFactory<Object> factory(OdpsWriteOperatorFactoryBuilder builder) {
    return new Factory(builder);
  }

  private static final class Factory extends AbstractWriteOperatorFactory<RowData> {
    private final OdpsWriteOperatorFactoryBuilder builder;

    Factory(OdpsWriteOperatorFactoryBuilder builder) {
      super(builder.getConf(), new Operator(new ArrowInsert(builder)));
      this.builder = builder;
    }

    @Override
    public OperatorCoordinator.Provider getCoordinatorProvider(String name, OperatorID id) {
      return new OdpsWriteCoordinatorProvider(name, id, builder);
    }
  }

  private static final class Operator extends AbstractWriteOperator<RowData> {
    private final ArrowInsert writer;

    Operator(ArrowInsert writer) {
      super(writer);
      this.writer = writer;
    }

    @Override
    public void open() throws Exception {
      super.open();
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

  private static final class ArrowInsert extends InsertFunction {
    private static final long MAILBOX_YIELD_ROWS = 10_000;

    private final boolean standalone;
    private final String partitionPrefix;
    private final String defaultPartition;
    private final List<String> partitionFields;
    private final int[] partitionOrdinals;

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
      String configured = builder.getPartition();
      partitionPrefix = configured == null || configured.isEmpty() ? "" : configured + ",";
      var fixed =
          partitionPrefix.isEmpty() ? Set.<String>of() : new PartitionSpec(configured).keys();
      partitionFields =
          dataSchema.getPartitionKeys().stream()
              .filter(name -> !fixed.contains(name))
              .collect(java.util.stream.Collectors.toList());
      partitionOrdinals =
          partitionFields.stream().mapToInt(rowType.getFieldNames()::indexOf).toArray();
      defaultPartition = builder.getConf().get(OdpsOptions.PARTITION_DEFAULT_VALUE);
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration configuration)
        throws IOException {
      partitions = new LinkedHashMap<>();
      super.open(configuration);
    }

    void write(ArrowBatch batch) throws IOException {
      var root = batch.root();
      if (root.getRowCount() == 0) {
        root.close();
        return;
      }
      if (isDynamicPartition) {
        groupPartitions(root);
      } else {
        enqueue(partition, root);
      }
    }

    private void groupPartitions(org.apache.arrow.vector.VectorSchemaRoot root) throws IOException {
      var groups = new LinkedHashMap<String, Integer>();
      var names = new ArrayList<String>();
      var destinations = new int[root.getRowCount()];
      var columns = new VarCharVector[partitionOrdinals.length];
      boolean owned = true;
      try {
        for (int i = 0; i < columns.length; i++) {
          columns[i] = (VarCharVector) root.getVector(partitionOrdinals[i]);
        }
        for (int row = 0; row < destinations.length; row++) {
          String name = partitionFor(columns, row);
          destinations[row] =
              groups.computeIfAbsent(
                  name,
                  key -> {
                    names.add(key);
                    return names.size() - 1;
                  });
        }
        if (names.size() == 1) {
          owned = false;
          enqueue(names.get(0), root);
        } else {
          OdpsArrowRoutes.split(
              root,
              destinations,
              (group, vectors) -> {
                try {
                  enqueue(names.get(group), vectors);
                } catch (IOException failure) {
                  throw new UncheckedIOException(failure);
                }
              });
        }
      } catch (UncheckedIOException failure) {
        throw failure.getCause();
      } finally {
        if (owned) root.close();
      }
    }

    private String partitionFor(VarCharVector[] columns, int row) {
      var spec = new StringBuilder(partitionPrefix);
      for (int i = 0; i < columns.length; i++) {
        if (i != 0) spec.append(',');
        var value = columns[i].getObject(row);
        spec.append(partitionFields.get(i))
            .append("='")
            .append(value == null || value.getLength() == 0 ? defaultPartition : value.toString())
            .append('\'');
      }
      return spec.toString();
    }

    private void enqueue(String key, org.apache.arrow.vector.VectorSchemaRoot root)
        throws IOException {
      var batch = partitions.computeIfAbsent(key, ignored -> new PartitionBatches());
      batch.pending.addLast(root);
      pendingRows += root.getRowCount();
      if (!sessionRequest.containsKey(key)) {
        if (standalone) bootstrapForGroupPartition(key);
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
        try (var input = batch.pending.removeFirst();
            var output = batch.buffers.borrow(input)) {
          pendingRows -= input.getRowCount();
          writer.write(output);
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
        batch.buffers =
            new OdpsArrowBuffers.ExportPlan(
                template.getSchema(),
                template.getVector(0).getAllocator(),
                rowType.getFieldNames(),
                rowType,
                Set.of(),
                "");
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
      OdpsArrowBuffers.ExportPlan buffers;
    }
  }
}
