package tech.streamfusion.odps;

import flink.connector.odps.com.aliyun.odps.OdpsException;
import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.aliyun.odps.Table;
import flink.connector.odps.com.aliyun.odps.storage.MaxStorageClient;
import flink.connector.odps.com.aliyun.odps.storage.write.TableArrowWriter;
import flink.connector.odps.com.aliyun.odps.storage.write.TableWriteSession;
import flink.connector.odps.com.aliyun.odps.storage.write.TableWriteSessionBuilder;
import flink.connector.odps.com.aliyun.odps.storage.write.WriteMode;
import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.TwoPhaseCommittingSink;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.odps.table.OdpsOptions;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.odps.util.OdpsUtils;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.ExceptionUtils;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.TaskOffHeapMemory;

/** Stages full-row Arrow mutations in one Storage session per partition and checkpoint. */
public final class OdpsTransactionalUpsertSink
    implements TwoPhaseCommittingSink<ArrowBatch, OdpsTransactionalUpsertSink.StagedPartition> {
  private static final long serialVersionUID = 1L;
  private static final String STREAM = "flink-upsert";
  private static final long VERSION = 1L;

  private final OdpsConf connection;
  private final Configuration options;
  private final TableIdentifier identifier;
  private final RowType type;
  private final String staticPartition;
  private final OdpsTunnelPartitions dynamicPartitions;
  private final int dynamicPartitionLimit;
  private final boolean groupedPartitions;
  public enum Sharing {
    LOCAL,
    BATCH,
    STREAMING
  }

  private final Sharing sharing;

  public OdpsTransactionalUpsertSink(
      OdpsConf connection,
      Configuration options,
      TableIdentifier identifier,
      RowType type,
      String staticPartition,
      OdpsTunnelPartitions dynamicPartitions,
      Sharing sharing) {
    this.connection = connection;
    this.options = options;
    this.identifier = identifier;
    this.type = type;
    this.staticPartition = staticPartition;
    this.dynamicPartitions = dynamicPartitions;
    dynamicPartitionLimit = options.get(OdpsOptions.SINK_DYNAMIC_PARTITION_LIMIT);
    groupedPartitions = options.get(OdpsOptions.SINK_GROUP_PARTITION);
    this.sharing = sharing;
  }

  @Override
  public PrecommittingSinkWriter<ArrowBatch, StagedPartition> createWriter(InitContext context) {
    TaskOffHeapMemory.registerMetrics(context.metricGroup());
    return new Writer(
        context.metricGroup(),
        context.getNumberOfParallelSubtasks() > 1,
        STREAM,
        VERSION,
        null);
  }

  @Override
  public Committer<StagedPartition> createCommitter() {
    return new Committer<StagedPartition>() {
      private MaxStorageClient client;

      @Override
      public void commit(Collection<CommitRequest<StagedPartition>> requests) throws IOException {
        if (requests.isEmpty()) return;
        if (client == null) client = OdpsUtils.getMaxStorageClient(connection, options);
        int maxRetries = options.get(OdpsOptions.UPSERT_COMMIT_MAX_RETRIES);
        Collection<CommitRequest<StagedPartition>> ordered = requests;
        if (sharing == Sharing.STREAMING && requests.size() > 1) {
          var byEpoch = new ArrayList<>(requests);
          byEpoch.sort(Comparator.comparingLong(request -> request.getCommittable().epoch));
          ordered = byEpoch;
        }
        for (var request : ordered) {
          var partition = request.getCommittable();
          for (int attempt = 0; ; attempt++) {
            try {
              // A failed call retains the session so it can be reopened to retry the commit.
              var staged = session(client, partition.partition)
                  .withSessionId(partition.session).build();
              staged.commit(partition.streams, partition.versions);
              break;
            } catch (RuntimeException failure) {
              // Preserve commit order for this partition even when a server response is lost.
              if (attempt >= maxRetries) {
                throw new IOException(
                    "Committing MaxCompute Arrow session " + partition.session, failure);
              }
            }
          }
        }
      }

      @Override
      public void close() {
        if (client != null) client.close();
      }
    };
  }

  TableWriteSessionBuilder session(
      MaxStorageClient client, String partition) {
    var builder = client.createTableWriteSessionBuilder(identifier).withWriteMode(WriteMode.BATCH);
    return partition.isEmpty() ? builder : builder.withPartition(new PartitionSpec(partition));
  }

  public boolean fileCached() {
    return options.get(OdpsOptions.SINK_FILE_CACHED_ENABLE);
  }

  public boolean usesSharedBatch() {
    return sharing == Sharing.BATCH;
  }

  public boolean usesSharedSessions() {
    return sharing != Sharing.LOCAL;
  }

  public org.apache.flink.api.dag.Transformation<?> attachShared(
      org.apache.flink.streaming.api.datastream.DataStream<ArrowBatch> input, int parallelism) {
    return OdpsSharedUpsert.attach(this, input, parallelism, sharing == Sharing.STREAMING);
  }

  String staticPartition() {
    return staticPartition;
  }

  MaxStorageClient createClient() {
    return OdpsUtils.getMaxStorageClient(connection, options);
  }

  Table targetTable() {
    return OdpsUtils.getOdps(connection)
        .tables().get(identifier.getProject(), identifier.getSchema(), identifier.getTable());
  }

  boolean hasDynamicPartitions() {
    return dynamicPartitions != null;
  }

  void checkPartitionLimit(int partitions) throws IOException {
    if (hasDynamicPartitions() && !groupedPartitions && partitions >= dynamicPartitionLimit) {
      throw new IOException("Dynamic partition limit: " + dynamicPartitionLimit);
    }
  }

  @FunctionalInterface
  interface SessionLookup {
    String get(String partition) throws IOException;
  }

  final class Writer implements PrecommittingSinkWriter<ArrowBatch, StagedPartition> {
    private final LinkedHashMap<String, Upload> active = new LinkedHashMap<>();
    private final Set<String> created = new HashSet<>();
    private final boolean groupedInput;
    private final String stream;
    private final long version;
    private final SessionLookup sharedSession;
    private final Counter batches;
    private final Counter rows;
    private final OdpsUpsertSpill spill;
    private final int flushRetries;
    private final long bufferLimit = options.get(OdpsOptions.UPSERT_WRITER_MAX_BUFFER_SIZE).getBytes();
    private MaxStorageClient client;
    private Table table;
    private long bufferedBytes;

    Writer(MetricGroup metrics, boolean groupedInput, String stream, long version,
        SessionLookup sharedSession) {
      this.groupedInput = groupedInput;
      batches = metrics.counter("odpsArrowWrittenBatches");
      rows = metrics.counter("odpsArrowWrittenRows");
      spill = fileCached()
          ? new OdpsUpsertSpill(options, metrics.counter("odpsArrowSpilledBatches"))
          : null;
      flushRetries = spill == null ? 0 : options.get(OdpsOptions.SINK_FILE_WRITER_MAX_RETRIES);
      this.stream = stream;
      this.version = version;
      this.sharedSession = sharedSession;
    }

    @Override
    public void write(ArrowBatch batch, Context context) throws IOException {
      writeBatch(batch);
    }

    void writeBatch(ArrowBatch batch) throws IOException {
      if (spill == null) stageBatch(batch.root());
      else spill.append(batch.root(), this::stageBatch);
    }

    private void stageBatch(VectorSchemaRoot root) throws IOException {
      if (dynamicPartitions != null && !groupedInput) {
        dynamicPartitions.group(root, this::writePartition);
        return;
      }
      String partition = staticPartition;
      if (dynamicPartitions != null && root.getRowCount() != 0) {
        try {
          partition = dynamicPartitions.partitionOfGroupedBatch(root);
        } catch (RuntimeException | Error failure) {
          root.close();
          throw failure;
        }
      }
      writePartition(partition, root);
    }

    private void writePartition(String partition, VectorSchemaRoot root)
        throws IOException {
      try (root) {
        int count = root.getRowCount();
        if (count == 0) return;
        var upload = active.get(partition);
        if (upload == null) {
          if (sharedSession == null) {
            checkPartitionLimit(active.size());
            if (dynamicPartitions != null && !created.contains(partition)) {
              ensurePartition(partition);
            }
          }
          upload = open(partition);
          active.put(partition, upload);
        }
        long previousBytes = upload.writer.getCachedSize();
        try (var wire = upload.buffers.borrow(root)) {
          upload.writer.writeBatch(wire);
        }
        bufferedBytes += upload.writer.getCachedSize() - previousBytes;
        if (bufferedBytes >= bufferLimit) flushUploads();
        batches.inc();
        rows.inc(count);
      } catch (RuntimeException failure) {
        throw new IOException("Writing a staged MaxCompute Arrow batch", failure);
      }
    }

    private void ensurePartition(String partition) throws IOException {
      try {
        if (table == null) {
          table = targetTable();
        }
        table.createPartition(new PartitionSpec(partition), true);
        created.add(partition);
      } catch (OdpsException failure) {
        throw new IOException("Creating MaxCompute partition " + partition, failure);
      }
    }

    private Upload open(String partition) throws IOException {
      if (client == null) client = createClient();
      var builder = session(client, partition);
      if (sharedSession != null) builder.withSessionId(sharedSession.get(partition));
      var staged = builder.build();
      TableArrowWriter writer = null;
      try {
        writer =
            (TableArrowWriter)
                staged.createWriterBuilder(stream, version)
                    .withExactlyOnceMode(true)
                    .withBufferSize(bufferLimit)
                    .withAutoFlushEnabled(false)
                    .build();
        try (var template = writer.createVectorSchemaRoot()) {
          return new Upload(
              staged,
              writer,
              new OdpsArrowBuffers.ExportPlan(
                  template.getSchema(), writer.getAllocator(), type.getFieldNames(), type, Set.of(), ""));
        }
      } catch (RuntimeException failure) {
        if (writer != null) {
          try {
            writer.close();
          } catch (RuntimeException cleanup) {
            failure.addSuppressed(cleanup);
          }
        }
        if (sharedSession == null) {
          try {
            staged.close();
          } catch (RuntimeException cleanup) {
            failure.addSuppressed(cleanup);
          }
        }
        throw failure;
      }
    }

    @Override
    public void flush(boolean endOfInput) throws IOException {
      if (spill != null) spill.drain(this::stageBatch);
      flushUploads();
    }

    private void flushUploads() throws IOException {
      for (var upload : active.values()) {
        if (upload.writer.getCachedSize() == 0) continue;
        for (int attempt = 0; ; attempt++) {
          try {
            upload.writer.flush();
            break;
          } catch (RuntimeException failure) {
            // The synchronous SDK flush retains the exact bytes and row offset on failure.
            if (attempt >= flushRetries) {
              throw new IOException("Flushing staged MaxCompute Arrow batches", failure);
            }
          }
        }
      }
      bufferedBytes = 0;
    }

    @Override
    public Collection<StagedPartition> prepareCommit() throws IOException {
      if (spill != null) flush(false);
      var result = new ArrayList<StagedPartition>(active.size());
      try {
        for (var entry : active.entrySet()) {
          var upload = entry.getValue();
          upload.writer.close();
          result.add(new StagedPartition(
              entry.getKey(), upload.session.getId(), List.of(stream), List.of(version)));
        }
      } catch (RuntimeException failure) {
        throw new IOException("Closing staged MaxCompute Arrow streams", failure);
      }
      // Flink now owns the committables. Closing their sessions would abort them before commit.
      active.clear();
      bufferedBytes = 0;
      return result;
    }

    @Override
    public void close() throws Exception {
      Exception failure = null;
      if (spill != null) {
        try {
          spill.close();
        } catch (IOException cleanup) {
          failure = cleanup;
        }
      }
      for (var upload : active.values()) {
        try (var staged = sharedSession == null ? upload.session : null;
            var writer = upload.writer) {
          // Abort local sessions on teardown. Shared sessions belong to the batch coordinator.
        } catch (Exception cleanup) {
          failure = ExceptionUtils.firstOrSuppressed(cleanup, failure);
        }
      }
      active.clear();
      if (client != null) {
        try {
          client.close();
        } catch (Exception cleanup) {
          failure = ExceptionUtils.firstOrSuppressed(cleanup, failure);
        }
      }
      if (failure != null) throw failure;
    }
  }

  private static final class Upload {
    final TableWriteSession session;
    final TableArrowWriter writer;
    final OdpsArrowBuffers.ExportPlan buffers;

    Upload(
        TableWriteSession session, TableArrowWriter writer, OdpsArrowBuffers.ExportPlan buffers) {
      this.session = session;
      this.writer = writer;
      this.buffers = buffers;
    }
  }

  static final class StagedPartition {
    final String partition;
    final String session;
    final List<String> streams;
    final List<Long> versions;
    final long epoch;

    StagedPartition(String partition, String session, List<String> streams, List<Long> versions) {
      this(partition, session, streams, versions, 0);
    }

    StagedPartition(
        String partition, String session, List<String> streams, List<Long> versions, long epoch) {
      this.partition = partition;
      this.session = session;
      this.streams = List.copyOf(streams);
      this.versions = List.copyOf(versions);
      this.epoch = epoch;
    }
  }

  @Override
  public SimpleVersionedSerializer<StagedPartition> getCommittableSerializer() {
    return new SimpleVersionedSerializer<StagedPartition>() {
      @Override
      public int getVersion() {
        return 3;
      }

      @Override
      public byte[] serialize(StagedPartition value) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
          out.writeUTF(value.partition);
          out.writeUTF(value.session);
          out.writeInt(value.streams.size());
          for (int i = 0; i < value.streams.size(); i++) {
            out.writeUTF(value.streams.get(i));
            out.writeLong(value.versions.get(i));
          }
          out.writeLong(value.epoch);
        }
        return bytes.toByteArray();
      }

      @Override
      public StagedPartition deserialize(int version, byte[] bytes) throws IOException {
        if (version < 1 || version > 3) {
          throw new IOException("Unsupported MaxCompute commit version " + version);
        }
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
          String partition = input.readUTF();
          String session = input.readUTF();
          if (version == 1) {
            return new StagedPartition(partition, session, List.of(STREAM), List.of(VERSION));
          }
          int size = input.readInt();
          if (size < 1 || size > input.available() / 10) {
            throw new IOException("Invalid MaxCompute commit stream count " + size);
          }
          var streams = new ArrayList<String>(size);
          var versions = new ArrayList<Long>(size);
          for (int i = 0; i < size; i++) {
            streams.add(input.readUTF());
            versions.add(input.readLong());
          }
          return new StagedPartition(partition, session, streams, versions, version >= 3 ? input.readLong() : 0);
        }
      }
    };
  }
}
