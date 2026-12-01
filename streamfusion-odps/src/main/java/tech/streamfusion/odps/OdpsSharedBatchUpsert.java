package tech.streamfusion.odps;

import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.aliyun.odps.Table;
import flink.connector.odps.com.aliyun.odps.storage.MaxStorageClient;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.TwoPhaseCommittingSink;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.apache.flink.runtime.operators.coordination.OperatorEventGateway;
import org.apache.flink.runtime.operators.coordination.OperatorEventHandler;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.AbstractStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.CoordinatedOperatorFactory;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.transformations.StreamExchangeMode;
import org.apache.flink.streaming.runtime.partitioner.GlobalPartitioner;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailbox;
import tech.streamfusion.odps.OdpsTransactionalUpsertSink.StagedPartition;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.TaskOffHeapMemory;

/** Coordinates one Storage session per partition for a bounded Flink batch job. */
final class OdpsSharedBatchUpsert {
  private OdpsSharedBatchUpsert() {}

  static Transformation<?> attach(
      OdpsTransactionalUpsertSink sink, DataStream<ArrowBatch> input, int parallelism) {
    var writers =
        new OneInputTransformation<>(
            input.getTransformation(),
            "NativeOdpsSink: Shared Arrow Writer",
            new WriterFactory(sink),
            PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO,
            parallelism,
            true);
    // Only manifests cross this edge. The blocking exchange makes all successful writer
    // attempts available before any shared session is published.
    var manifests =
        new PartitionTransformation<byte[]>(
            writers, new GlobalPartitioner<>(), StreamExchangeMode.BATCH);
    return new DataStream<>(input.getExecutionEnvironment(), manifests)
        .sinkTo(new CommitSink(sink))
        .name("NativeOdpsSink: Shared Storage")
        .setParallelism(1)
        .getTransformation();
  }

  private static final class WriterFactory extends AbstractStreamOperatorFactory<byte[]>
      implements OneInputStreamOperatorFactory<ArrowBatch, byte[]>,
          CoordinatedOperatorFactory<byte[]> {
    private final OdpsTransactionalUpsertSink sink;

    WriterFactory(OdpsTransactionalUpsertSink sink) {
      this.sink = sink;
      setChainingStrategy(ChainingStrategy.HEAD);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends StreamOperator<byte[]>> T createStreamOperator(
        StreamOperatorParameters<byte[]> parameters) {
      var dispatcher = parameters.getOperatorEventDispatcher();
      var id = parameters.getStreamConfig().getOperatorID();
      // Flink delivers coordinator events at task priority, below the chain-local mailbox.
      var mailbox = parameters.getContainingTask().getMailboxExecutorFactory()
          .createExecutor(TaskMailbox.MIN_PRIORITY);
      var writer = new UploadOperator(sink, mailbox, dispatcher.getOperatorEventGateway(id));
      writer.setup(parameters.getContainingTask(), parameters.getStreamConfig(), parameters.getOutput());
      dispatcher.registerEventHandler(id, writer);
      return (T) writer;
    }

    @Override
    public OperatorCoordinator.Provider getCoordinatorProvider(String name, OperatorID id) {
      return new Provider(id, sink);
    }

    @Override
    public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader loader) {
      return UploadOperator.class;
    }
  }

  private static final class UploadOperator extends AbstractStreamOperator<byte[]>
      implements OneInputStreamOperator<ArrowBatch, byte[]>, BoundedOneInput, OperatorEventHandler {
    private final OdpsTransactionalUpsertSink sink;
    private final MailboxExecutor mailbox;
    private final OperatorEventGateway gateway;
    private final Map<String, String> sessions = new HashMap<>();
    private transient OdpsTransactionalUpsertSink.Writer writer;

    UploadOperator(OdpsTransactionalUpsertSink sink, MailboxExecutor mailbox, OperatorEventGateway gateway) {
      this.sink = sink;
      this.mailbox = mailbox;
      this.gateway = gateway;
    }

    @Override
    public void open() throws Exception {
      super.open();
      var context = getRuntimeContext();
      TaskOffHeapMemory.initialize(context.getTaskManagerRuntimeInfo().getConfiguration());
      TaskOffHeapMemory.registerMetrics(getMetricGroup());
      writer = sink.new Writer(
          getMetricGroup().counter("odpsArrowWrittenBatches"),
          getMetricGroup().counter("odpsArrowWrittenRows"),
          false,
          "flink-writer-" + context.getIndexOfThisSubtask(),
          1L + context.getAttemptNumber(),
          this::session);
    }

    private String session(String partition) throws IOException {
      if (!sessions.containsKey(partition)) {
        gateway.sendEventToCoordinator(new SessionRequest(partition));
        while (!sessions.containsKey(partition)) {
          try {
            mailbox.yield();
          } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted awaiting a MaxCompute batch session", failure);
          }
        }
      }
      return sessions.get(partition);
    }

    @Override
    public void handleOperatorEvent(OperatorEvent event) {
      var assignment = (SessionAssigned) event;
      sessions.put(assignment.partition, assignment.id);
    }

    @Override
    public void processElement(StreamRecord<ArrowBatch> element) throws IOException {
      writer.writeBatch(element.getValue());
    }

    @Override
    public void endInput() throws IOException {
      var serializer = sink.getCommittableSerializer();
      for (var partition : writer.prepareCommit()) {
        output.collect(new StreamRecord<>(serializer.serialize(partition)));
      }
    }

    @Override
    public void close() throws Exception {
      try {
        if (writer != null) writer.close();
      } finally {
        super.close();
      }
    }
  }

  private static final class SessionRequest implements OperatorEvent {
    final String partition;

    SessionRequest(String partition) {
      this.partition = partition;
    }
  }

  private static final class SessionAssigned implements OperatorEvent {
    final String partition;
    final String id;

    SessionAssigned(String partition, String id) {
      this.partition = partition;
      this.id = id;
    }
  }

  private static final class Provider implements OperatorCoordinator.Provider {
    private final OperatorID id;
    private final OdpsTransactionalUpsertSink sink;

    Provider(OperatorID id, OdpsTransactionalUpsertSink sink) {
      this.id = id;
      this.sink = sink;
    }

    @Override
    public OperatorID getOperatorId() {
      return id;
    }

    @Override
    public OperatorCoordinator create(OperatorCoordinator.Context context) {
      return new SessionCoordinator(sink, context);
    }
  }

  private static final class SessionCoordinator implements OperatorCoordinator {
    private final OdpsTransactionalUpsertSink sink;
    private final Context context;
    private final Map<Integer, Map<Integer, SubtaskGateway>> gateways = new HashMap<>();
    // Session and SDK resources are confined to the executor.
    private final Map<String, String> sessions = new HashMap<>();
    private ExecutorService executor;
    private MaxStorageClient client;
    private Table table;

    SessionCoordinator(OdpsTransactionalUpsertSink sink, Context context) {
      this.sink = sink;
      this.context = context;
    }

    @Override
    public void start() {
      executor = Executors.newSingleThreadExecutor(runnable -> {
        var thread = new Thread(runnable, "maxcompute-batch-sessions");
        thread.setDaemon(true);
        return thread;
      });
    }

    @Override
    public void handleEventFromOperator(int subtask, int attempt, OperatorEvent event) {
      var request = (SessionRequest) event;
      var gateway = gateways.getOrDefault(subtask, Map.of()).get(attempt);
      if (gateway == null) return;
      executor.execute(() -> {
        String id;
        try {
          id = sessions.get(request.partition);
          if (id == null) {
            if (client == null) client = sink.createClient();
            if (sink.hasDynamicPartitions()) {
              if (table == null) table = sink.targetTable();
              table.createPartition(new PartitionSpec(request.partition), true);
            }
            id = sink.session(client, request.partition).build().getId();
            sessions.put(request.partition, id);
          }
        } catch (Exception failure) {
          context.failJob(new IOException("Creating MaxCompute batch session", failure));
          return;
        }
        // A writer attempt may have been replaced while ODPS was allocating the session.
        gateway.sendEvent(new SessionAssigned(request.partition, id));
      });
    }

    @Override
    public void executionAttemptReady(int subtask, int attempt, SubtaskGateway gateway) {
      gateways.computeIfAbsent(subtask, ignored -> new HashMap<>()).put(attempt, gateway);
    }

    @Override
    public void executionAttemptFailed(int subtask, int attempt, Throwable failure) {
      var attempts = gateways.get(subtask);
      if (attempts != null) attempts.remove(attempt);
    }

    @Override
    public void subtaskReset(int subtask, long checkpoint) {
      gateways.remove(subtask);
    }

    @Override
    public void checkpointCoordinator(long checkpoint, CompletableFuture<byte[]> result) {
      result.completeExceptionally(new IOException("MaxCompute shared writer requires Flink batch execution"));
    }

    @Override
    public void resetToCheckpoint(long checkpoint, byte[] state) {
      if (state != null) throw new IllegalArgumentException("Unexpected MaxCompute batch checkpoint state");
    }

    @Override
    public void notifyCheckpointComplete(long checkpoint) {}

    @Override
    public void close() throws Exception {
      if (executor == null) return;
      // Close the client on its owning thread after the last in-flight session request.
      executor.submit(() -> {
        if (client != null) client.close();
      });
      executor.shutdown();
      if (!executor.awaitTermination(5, TimeUnit.SECONDS)) executor.shutdownNow();
    }
  }

  private static final class CommitSink implements TwoPhaseCommittingSink<byte[], StagedPartition> {
    private final OdpsTransactionalUpsertSink sink;

    CommitSink(OdpsTransactionalUpsertSink sink) {
      this.sink = sink;
    }

    @Override
    public PrecommittingSinkWriter<byte[], StagedPartition> createWriter(InitContext context) {
      var serializer = sink.getCommittableSerializer();
      return new PrecommittingSinkWriter<byte[], StagedPartition>() {
        private final Map<String, PartitionStreams> sessions = new LinkedHashMap<>();

        @Override
        public void write(byte[] manifest, Context ignored) throws IOException {
          var entry = serializer.deserialize(serializer.getVersion(), manifest);
          var pending = sessions.computeIfAbsent(entry.partition, key -> new PartitionStreams(entry.session));
          if (!pending.session.equals(entry.session)) {
            throw new IOException("Multiple MaxCompute batch sessions for partition " + entry.partition);
          }
          for (int i = 0; i < entry.streams.size(); i++) {
            pending.streams.merge(entry.streams.get(i), entry.versions.get(i), Math::max);
          }
        }

        @Override
        public Collection<StagedPartition> prepareCommit() {
          var result = new ArrayList<StagedPartition>(sessions.size());
          sessions.forEach((partition, entry) -> result.add(new StagedPartition(
              partition, entry.session, new ArrayList<>(entry.streams.keySet()),
              new ArrayList<>(entry.streams.values()))));
          sessions.clear();
          return result;
        }

        @Override
        public void flush(boolean endOfInput) {}

        @Override
        public void close() {}
      };
    }

    @Override
    public Committer<StagedPartition> createCommitter() {
      return sink.createCommitter();
    }

    @Override
    public SimpleVersionedSerializer<StagedPartition> getCommittableSerializer() {
      return sink.getCommittableSerializer();
    }
  }

  private static final class PartitionStreams {
    final String session;
    final Map<String, Long> streams = new TreeMap<>();

    PartitionStreams(String session) {
      this.session = session;
    }
  }
}
