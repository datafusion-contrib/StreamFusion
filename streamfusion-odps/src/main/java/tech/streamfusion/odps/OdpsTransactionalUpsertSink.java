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

  public OdpsTransactionalUpsertSink(
      OdpsConf connection,
      Configuration options,
      TableIdentifier identifier,
      RowType type,
      String staticPartition,
      OdpsTunnelPartitions dynamicPartitions) {
    this.connection = connection;
    this.options = options;
    this.identifier = identifier;
    this.type = type;
    this.staticPartition = staticPartition;
    this.dynamicPartitions = dynamicPartitions;
  }

  @Override
  public PrecommittingSinkWriter<ArrowBatch, StagedPartition> createWriter(InitContext context) {
    TaskOffHeapMemory.registerMetrics(context.metricGroup());
    return new Writer(context);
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
        for (var request : requests) {
          var partition = request.getCommittable();
          for (int attempt = 0; ; attempt++) {
            try {
              // A failed call retains the session so it can be reopened to retry the commit.
              var staged = session(client, partition.partition)
                  .withSessionId(partition.session).build();
              staged.commit(List.of(STREAM), List.of(VERSION));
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

  private TableWriteSessionBuilder session(
      MaxStorageClient client, String partition) {
    var builder = client.createTableWriteSessionBuilder(identifier).withWriteMode(WriteMode.BATCH);
    return partition.isEmpty() ? builder : builder.withPartition(new PartitionSpec(partition));
  }

  private final class Writer implements PrecommittingSinkWriter<ArrowBatch, StagedPartition> {
    private final LinkedHashMap<String, Upload> active = new LinkedHashMap<>();
    private final Set<String> created = new HashSet<>();
    private final boolean groupedInput;
    private final Counter batches;
    private final Counter rows;
    private final long bufferLimit = options.get(OdpsOptions.UPSERT_WRITER_MAX_BUFFER_SIZE).getBytes();
    private MaxStorageClient client;
    private Table table;
    private long bufferedBytes;

    Writer(InitContext context) {
      groupedInput = context.getNumberOfParallelSubtasks() > 1;
      batches = context.metricGroup().counter("odpsArrowWrittenBatches");
      rows = context.metricGroup().counter("odpsArrowWrittenRows");
    }

    @Override
    public void write(ArrowBatch batch, Context context) throws IOException {
      var root = batch.root();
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
          if (dynamicPartitions != null && !created.contains(partition)) ensurePartition(partition);
          upload = open(partition);
          active.put(partition, upload);
        }
        long previousBytes = upload.writer.getCachedSize();
        try (var wire = upload.buffers.borrow(root)) {
          upload.writer.writeBatch(wire);
        }
        bufferedBytes += upload.writer.getCachedSize() - previousBytes;
        if (bufferedBytes >= bufferLimit) flush(false);
        batches.inc();
        rows.inc(count);
      } catch (RuntimeException failure) {
        throw new IOException("Writing a staged MaxCompute Arrow batch", failure);
      }
    }

    private void ensurePartition(String partition) throws IOException {
      try {
        if (table == null) {
          table = OdpsUtils.getOdps(connection)
              .tables().get(identifier.getProject(), identifier.getSchema(), identifier.getTable());
        }
        table.createPartition(new PartitionSpec(partition), true);
        created.add(partition);
      } catch (OdpsException failure) {
        throw new IOException("Creating MaxCompute partition " + partition, failure);
      }
    }

    private Upload open(String partition) {
      if (client == null) client = OdpsUtils.getMaxStorageClient(connection, options);
      var staged = session(client, partition).build();
      TableArrowWriter writer = null;
      try {
        writer =
            (TableArrowWriter)
                staged.createWriterBuilder(STREAM, VERSION)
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
        try {
          staged.close();
        } catch (RuntimeException cleanup) {
          failure.addSuppressed(cleanup);
        }
        throw failure;
      }
    }

    @Override
    public void flush(boolean endOfInput) throws IOException {
      try {
        for (var upload : active.values()) upload.writer.flush();
        bufferedBytes = 0;
      } catch (RuntimeException failure) {
        throw new IOException("Flushing staged MaxCompute Arrow batches", failure);
      }
    }

    @Override
    public Collection<StagedPartition> prepareCommit() throws IOException {
      var result = new ArrayList<StagedPartition>(active.size());
      try {
        for (var entry : active.entrySet()) {
          var upload = entry.getValue();
          upload.writer.close();
          result.add(new StagedPartition(entry.getKey(), upload.session.getId()));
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
      for (var upload : active.values()) {
        try (var staged = upload.session; var writer = upload.writer) {
          // Close the Arrow stream before aborting the uncheckpointed session.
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

    StagedPartition(String partition, String session) {
      this.partition = partition;
      this.session = session;
    }
  }

  @Override
  public SimpleVersionedSerializer<StagedPartition> getCommittableSerializer() {
    return new SimpleVersionedSerializer<StagedPartition>() {
      @Override
      public int getVersion() {
        return 1;
      }

      @Override
      public byte[] serialize(StagedPartition value) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
          out.writeUTF(value.partition);
          out.writeUTF(value.session);
        }
        return bytes.toByteArray();
      }

      @Override
      public StagedPartition deserialize(int version, byte[] bytes) throws IOException {
        if (version != 1) throw new IOException("Unsupported MaxCompute commit version " + version);
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
          return new StagedPartition(input.readUTF(), input.readUTF());
        }
      }
    };
  }
}
