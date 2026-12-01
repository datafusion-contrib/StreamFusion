package tech.streamfusion.odps;

import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import flink.connector.odps.com.aliyun.odps.table.configuration.WriterOptions;
import flink.connector.odps.com.aliyun.odps.table.enviroment.EnvironmentSettings;
import flink.connector.odps.com.aliyun.odps.table.write.BatchWriter;
import flink.connector.odps.com.aliyun.odps.table.write.TableBatchWriteSession;
import flink.connector.odps.com.aliyun.odps.table.write.WriterAttemptId;
import flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Set;
import org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.odps.sink.cache.BucketStateSerializer;
import org.apache.flink.odps.sink.cache.BucketWriter;
import org.apache.flink.odps.sink.cache.Buckets;
import org.apache.flink.odps.sink.cache.InProgressFileWriter;
import org.apache.flink.odps.sink.cache.PartitionBucketWriter;
import org.apache.flink.odps.sink.common.OdpsWriteOperatorFactory.OdpsWriteOperatorFactoryBuilder;
import org.apache.flink.odps.sink.insert.FileCachedInsertFunction;
import org.apache.flink.odps.sink.table.TunnelCommitMessage;
import org.apache.flink.odps.sink.table.TunnelMultiBlockCommitMessage;
import org.apache.flink.odps.sink.writer.CommitInfo;
import org.apache.flink.odps.sink.writer.DataWriter;
import org.apache.flink.odps.sink.writer.PartitionCommitInfo;
import org.apache.flink.odps.sink.writer.PartitionWriterInfo;
import org.apache.flink.odps.sink.writer.WriterInfo;
import org.apache.flink.odps.table.OdpsOptions;
import org.apache.flink.odps.util.OdpsUtils;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchSerializer;
import tech.streamfusion.operator.NativeSourceRecord;

/** Spills Arrow batches through the released file-cache and uploads them in Tunnel blocks. */
final class OdpsCachedArrowWriter {
  private OdpsCachedArrowWriter() {}

  static final class CachedInsert extends FileCachedInsertFunction
      implements OdpsTunnelArrowWriter.BatchWriterFunction {
    private final OdpsTunnelPartitions partitioning;
    private final int maxBatchRows;

    CachedInsert(OdpsWriteOperatorFactoryBuilder builder) {
      super(
          builder.getConf(),
          builder.getOdpsConf(),
          TableIdentifier.of(
              builder.getProjectName(), builder.getSchemaName(), builder.getTableName()),
          builder.getPartition(),
          builder.getDataSchema(),
          builder.isDynamicPartition(),
          builder.isGroupPartition(),
          builder.getWriteOptions(),
          builder.getPartitionAssigner(),
          builder.getWriteOperationType(),
          builder.getRowType());
      long batchSize = config.get(OdpsOptions.INSERT_ARROW_WRITE_BATCH_SIZE);
      maxBatchRows = (int) Math.min(Integer.MAX_VALUE, Math.max(1, batchSize));
      partitioning =
          new OdpsTunnelPartitions(
              rowType,
              dataSchema.getPartitionKeys(),
              builder.getPartition(),
              config.get(OdpsOptions.PARTITION_DEFAULT_VALUE));
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
      super.initializeState(context);
      // Bind the data plane before the first bucket is opened. Keep the released worker
      // threads, processing timers, file rolls, writer acknowledgements and checkpoint state.
      Field writerField = field(Buckets.class, "bucketWriter");
      var files = (PartitionBucketWriter) writerField.get(buckets);
      var codec = new CacheSerializer();
      field(PartitionBucketWriter.class, "inputSerializer").set(files, codec);
      var writer = new CachedBucketWriter(files);
      var assigner = new AssignedPartition();
      writerField.set(buckets, writer);
      field(Buckets.class, "bucketAssigner").set(buckets, assigner);
      field(Buckets.class, "bucketStateSerializer")
          .set(
              buckets,
              new BucketStateSerializer<>(
                  assigner.getSerializer(),
                  writer.getCommitInfoSerializer(),
                  writer.getCommittingFileSerializer()));
    }

    @Override
    public void close() throws Exception {
      // The released file-cache function leaves its partition creation executor open.
      try (var executor = partitionCreateExecutor) {
        super.close();
      }
    }

    @Override
    public void write(ArrowBatch batch) throws IOException {
      var root = batch.root();
      if (inputEnded || root.getRowCount() == 0) {
        root.close();
      } else if (!isDynamicPartition) {
        cache(partition, root);
      } else if (isGroupPartition) {
        String key;
        try {
          key = partitioning.partitionOfGroupedBatch(root);
        } catch (RuntimeException | Error failure) {
          root.close();
          throw failure;
        }
        cache(key, root);
      } else {
        partitioning.group(root, this::cache);
      }
    }

    private void cache(String partition, org.apache.arrow.vector.VectorSchemaRoot root)
        throws IOException {
      var batch = new ArrowBatch(root);
      try {
        buckets.onElement(
            new CachedBatch(partition, batch),
            processingTimeService.getCurrentProcessingTime(),
            null,
            Long.MAX_VALUE);
      } catch (Throwable failure) {
        try {
          new NativeSourceRecord(batch, 0, Long.MIN_VALUE).discardUnclaimed();
        } catch (RuntimeException | Error cleanup) {
          failure.addSuppressed(cleanup);
        }
        if (failure instanceof IOException) throw (IOException) failure;
        if (failure instanceof Error) throw (Error) failure;
        throw new IOException("Caching MaxCompute Arrow data", failure);
      }
    }

    private final class CachedBucketWriter implements BucketWriter<RowData, String> {
      private final PartitionBucketWriter files;

      CachedBucketWriter(PartitionBucketWriter files) {
        this.files = files;
      }

      @Override
      public InProgressFileWriter<RowData, String> openNewInProgressFile(
          String partition, long time) throws IOException {
        return files.openNewInProgressFile(partition, time);
      }

      @Override
      public DataWriter<RowData> openDataWriter(String partition, WriterInfo writer)
          throws IOException {
        String sessionId = writer == null ? null : ((PartitionWriterInfo) writer).getSessionId();
        var session =
            OdpsUtils.getOrCreateWriteSession(
                tableIdentifier, partition, sessionId, settings, false);
        return new Upload(session, partition, taskID, taskParallel, rowType, settings, maxBatchRows);
      }

      @Override
      public SimpleVersionedSerializer<InProgressFileWriter.CommittingFile<RowData>>
          getCommittingFileSerializer() {
        return files.getCommittingFileSerializer();
      }

      @Override
      public SimpleVersionedSerializer<CommitInfo> getCommitInfoSerializer() {
        return files.getCommitInfoSerializer();
      }
    }
  }

  private static Field field(Class<?> owner, String name) throws ReflectiveOperationException {
    Field field = owner.getDeclaredField(name);
    field.setAccessible(true);
    return field;
  }

  private static final class AssignedPartition implements BucketAssigner<RowData, String> {
    @Override
    public String getBucketId(RowData item, Context context) {
      return ((CachedBatch) item).partition;
    }

    @Override
    public SimpleVersionedSerializer<String> getSerializer() {
      return SimpleVersionedStringSerializer.INSTANCE;
    }
  }

  /** The cache's erased element type is RowData. Its payload and serializer are Arrow batches. */
  private static final class CachedBatch extends JoinedRowData {
    final String partition;
    final ArrowBatch batch;

    CachedBatch(String partition, ArrowBatch batch) {
      this.partition = partition;
      this.batch = batch;
    }
  }

  private static final class CacheSerializer extends TypeSerializer<RowData> {
    private final ArrowBatchSerializer arrow = new ArrowBatchSerializer(false);

    @Override
    public boolean isImmutableType() {
      return false;
    }

    @Override
    public TypeSerializer<RowData> duplicate() {
      return new CacheSerializer();
    }

    @Override
    public RowData createInstance() {
      return null;
    }

    @Override
    public RowData copy(RowData value) {
      return value;
    }

    @Override
    public RowData copy(RowData value, RowData reuse) {
      return copy(value);
    }

    @Override
    public int getLength() {
      return -1;
    }

    @Override
    public void serialize(RowData value, DataOutputView output) throws IOException {
      arrow.serialize(((CachedBatch) value).batch, output);
    }

    @Override
    public RowData deserialize(DataInputView input) throws IOException {
      return new CachedBatch(null, arrow.deserialize(input));
    }

    @Override
    public RowData deserialize(RowData reuse, DataInputView input) throws IOException {
      return deserialize(input);
    }

    @Override
    public void copy(DataInputView input, DataOutputView output) throws IOException {
      arrow.copy(input, output);
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof CacheSerializer;
    }

    @Override
    public int hashCode() {
      return CacheSerializer.class.hashCode();
    }

    @Override
    public TypeSerializerSnapshot<RowData> snapshotConfiguration() {
      return new CacheSerializerSnapshot();
    }
  }

  public static final class CacheSerializerSnapshot extends SimpleTypeSerializerSnapshot<RowData> {
    public CacheSerializerSnapshot() {
      super(CacheSerializer::new);
    }
  }

  private static final class Upload implements DataWriter<RowData> {
    private final TableBatchWriteSession session;
    private final String partition;
    private final int taskParallel;
    private final RowType type;
    private final EnvironmentSettings settings;
    private final int maxBatchRows;
    private final ArrayList<Long> committedBlocks = new ArrayList<>();
    private long block;
    private long rows;
    private BatchWriter<VectorSchemaRoot> writer;
    private OdpsArrowBuffers.ExportPlan buffers;

    Upload(
        TableBatchWriteSession session,
        String partition,
        int subtask,
        int taskParallel,
        RowType type,
        EnvironmentSettings settings,
        int maxBatchRows) {
      this.session = session;
      this.partition = partition;
      this.taskParallel = taskParallel;
      this.type = type;
      this.settings = settings;
      this.maxBatchRows = maxBatchRows;
      block = subtask;
    }

    @Override
    public void addElement(RowData item) throws IOException {
      try (var input = ((CachedBatch) item).batch.root()) {
        if (input.getRowCount() == 0) return;
        if (writer == null) {
          writer =
              session.createArrowWriter(
                  block,
                  WriterAttemptId.of(0),
                  WriterOptions.newBuilder().withSettings(settings).build());
          try (var template = writer.newElement()) {
            buffers =
                new OdpsArrowBuffers.ExportPlan(
                    template.getSchema(),
                    template.getVector(0).getAllocator(),
                    type.getFieldNames(),
                    type,
                    Set.of(),
                    "");
          }
        }
        buffers.writeSlices(input, maxBatchRows, writer);
        rows += input.getRowCount();
      }
    }

    @Override
    public void flush() throws IOException {
      if (writer == null) return;
      var committed = writer.commit();
      if (committed instanceof TunnelCommitMessage) {
        committedBlocks.add(((TunnelCommitMessage) committed).getBlockId());
      }
      writer = null;
      buffers = null;
      block += taskParallel;
    }

    @Override
    public CommitInfo finish(long checkpoint) throws IOException {
      flush();
      return new PartitionCommitInfo(
          checkpoint,
          sessionId(),
          partition,
          rows,
          new TunnelMultiBlockCommitMessage(sessionId(), committedBlocks));
    }

    @Override
    public String sessionId() {
      return session.getId();
    }

    @Override
    public void reset() {
      if (writer != null) {
        try {
          writer.close();
        } catch (IOException failure) {
          throw new UncheckedIOException(failure);
        } finally {
          writer = null;
          buffers = null;
        }
      }
    }

    @Override
    public void abort() {
      reset();
    }
  }
}
