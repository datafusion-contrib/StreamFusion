package tech.streamfusion.maxcompute;

import flink.connector.odps.com.aliyun.odps.OdpsException;
import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.aliyun.odps.Table;
import flink.connector.odps.com.aliyun.odps.storage.MaxStorageClient;
import flink.connector.odps.com.aliyun.odps.storage.write.TableWriteSession;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.TwoPhaseCommittingSink;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.runtime.operators.coordination.CoordinationRequestHandler;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.apache.flink.runtime.operators.coordination.OperatorEventGateway;
import org.apache.flink.runtime.operators.coordination.OperatorEventHandler;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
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
import org.apache.flink.streaming.api.operators.collect.CollectCoordinationResponse;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.transformations.StreamExchangeMode;
import org.apache.flink.streaming.runtime.partitioner.BroadcastPartitioner;
import org.apache.flink.streaming.runtime.partitioner.GlobalPartitioner;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailbox;
import org.apache.flink.util.SerializedValue;
import tech.streamfusion.maxcompute.MaxComputeTransactionalUpsertSink.StagedPartition;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.TaskOffHeapMemory;

/** Coordinates Storage sessions across parallel Arrow writers. */
final class MaxComputeSharedUpsert {
  private MaxComputeSharedUpsert() {}

  static Transformation<?> attach(
      MaxComputeTransactionalUpsertSink sink, DataStream<ArrowBatch> input, int parallelism,
      boolean streaming) {
    var writers =
        new OneInputTransformation<>(
            input.getTransformation(),
            "NativeMaxComputeSink: Shared Arrow Writer",
            new WriterFactory(sink, streaming),
            PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO,
            parallelism,
            true);
    // The streaming exchange has one receiver. A broadcast edge keeps its barriers
    // aligned even when the upstream Arrow shuffle checkpoints in-flight data. The
    // committer then sees the full manifests for this checkpoint before taking its snapshot.
    var manifests =
        new PartitionTransformation<byte[]>(
            writers,
            streaming ? new BroadcastPartitioner<>() : new GlobalPartitioner<>(),
            streaming ? StreamExchangeMode.PIPELINED : StreamExchangeMode.BATCH);
    var commit = streaming
        ? new MaxComputeStreamingUpsertManifests(sink, parallelism)
        : new CommitSink(sink);
    var committer = new DataStream<>(input.getExecutionEnvironment(), manifests)
        .sinkTo(commit)
        .name("NativeMaxComputeSink: Shared Storage")
        .setParallelism(1);
    if (streaming) committer.setMaxParallelism(1);
    return committer.getTransformation();
  }

  private static final class WriterFactory extends AbstractStreamOperatorFactory<byte[]>
      implements OneInputStreamOperatorFactory<ArrowBatch, byte[]>,
          CoordinatedOperatorFactory<byte[]> {
    private final MaxComputeTransactionalUpsertSink sink;

    private final boolean streaming;

    WriterFactory(MaxComputeTransactionalUpsertSink sink, boolean streaming) {
      this.sink = sink;
      this.streaming = streaming;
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
      var writer = new UploadOperator(sink, mailbox, dispatcher.getOperatorEventGateway(id), streaming);
      writer.setup(parameters.getContainingTask(), parameters.getStreamConfig(), parameters.getOutput());
      dispatcher.registerEventHandler(id, writer);
      return (T) writer;
    }

    @Override
    public OperatorCoordinator.Provider getCoordinatorProvider(String name, OperatorID id) {
      return new Provider(id, sink, streaming);
    }

    @Override
    public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader loader) {
      return UploadOperator.class;
    }
  }

  private static final class UploadOperator extends AbstractStreamOperator<byte[]>
      implements OneInputStreamOperator<ArrowBatch, byte[]>, BoundedOneInput, OperatorEventHandler {
    private final MaxComputeTransactionalUpsertSink sink;
    private final MailboxExecutor mailbox;
    private final OperatorEventGateway gateway;
    private final Map<String, String> sessions = new HashMap<>();
    private final TreeMap<Long, String> leases = new TreeMap<>();
    private final boolean streaming;
    private transient MaxComputeTransactionalUpsertSink.Writer writer;
    private transient ListState<Long> checkpointEpoch;
    private long epoch;
    private boolean finished;
    private boolean announced;

    UploadOperator(MaxComputeTransactionalUpsertSink sink, MailboxExecutor mailbox,
        OperatorEventGateway gateway, boolean streaming) {
      this.sink = sink;
      this.mailbox = mailbox;
      this.gateway = gateway;
      this.streaming = streaming;
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
      super.initializeState(context);
      if (streaming) {
        checkpointEpoch = context.getOperatorStateStore().getListState(
            new ListStateDescriptor<>("maxcompute-shared-writer-epoch", LongSerializer.INSTANCE));
        epoch = context.getRestoredCheckpointId().orElse(0);
        for (long restored : checkpointEpoch.get()) {
          if (restored != epoch) throw new IOException("Inconsistent MaxCompute writer checkpoint");
        }
      }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
      super.snapshotState(context);
      // Flink does not assign a restored checkpoint ID to a completely stateless vertex.
      if (streaming) checkpointEpoch.update(List.of(context.getCheckpointId()));
    }

    @Override
    public void open() throws Exception {
      super.open();
      var context = getRuntimeContext();
      TaskOffHeapMemory.initialize(context.getTaskManagerRuntimeInfo().getConfiguration());
      TaskOffHeapMemory.registerMetrics(getMetricGroup());
      writer = sink.new Writer(
          getMetricGroup(),
          false,
          "flink-writer-" + context.getIndexOfThisSubtask(),
          1L + context.getAttemptNumber(),
          this::session);
    }

    private String session(String partition) throws IOException {
      if (streaming) {
        if (sink.hasDynamicPartitions()) return requestCheckpointSession(partition);
        while (!leases.containsKey(epoch)) awaitSession();
        return leases.get(epoch);
      }
      if (!sessions.containsKey(partition)) {
        gateway.sendEventToCoordinator(new SessionRequest(partition));
        while (!sessions.containsKey(partition)) awaitSession();
      }
      return sessions.get(partition);
    }

    private String requestCheckpointSession(String partition) throws IOException {
      var context = getRuntimeContext();
      var request = new PartitionSessionRequest(
          partition, epoch, context.getIndexOfThisSubtask(), context.getAttemptNumber());
      var rpc = getContainingTask().getEnvironment().getOperatorCoordinatorEventGateway();
      try {
        // The RPC reply is independent of the checkpoint-gated operator event channel.
        // The mailbox must not reenter this writer while its first batch is being opened.
        var response = (CollectCoordinationResponse) rpc.sendRequestToCoordinator(
            getOperatorID(), new SerializedValue<>(request)).get();
        return response.getResults(StringSerializer.INSTANCE).get(0);
      } catch (ExecutionException failure) {
        throw new IOException(
            "Opening MaxCompute session for partition " + partition, failure.getCause());
      } catch (InterruptedException failure) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted awaiting a MaxCompute session", failure);
      }
    }

    private void awaitSession() throws IOException {
      try {
        mailbox.yield();
      } catch (InterruptedException failure) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted awaiting a MaxCompute session", failure);
      }
    }

    @Override
    public void handleOperatorEvent(OperatorEvent event) {
      if (event instanceof CheckpointSession) {
        var assignment = (CheckpointSession) event;
        if (assignment.epoch >= epoch) leases.put(assignment.epoch, assignment.id);
      } else {
        var assignment = (SessionAssigned) event;
        sessions.put(assignment.partition, assignment.id);
      }
    }

    @Override
    public void processElement(StreamRecord<ArrowBatch> element) throws IOException {
      writer.writeBatch(element.getValue());
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
      super.prepareSnapshotPreBarrier(checkpointId);
      if (streaming && !finished) sealEpoch(checkpointId);
    }

    @Override
    public void endInput() throws IOException {
      if (streaming) {
        sealEpoch(Long.MAX_VALUE);
        finished = true;
      } else {
        var serializer = sink.getCommittableSerializer();
        for (var partition : writer.prepareCommit()) {
          output.collect(new StreamRecord<>(serializer.serialize(partition)));
        }
      }
    }

    private void sealEpoch(long nextEpoch) throws IOException {
      int subtask = getRuntimeContext().getIndexOfThisSubtask();
      var serializer = sink.getCommittableSerializer();
      if (!announced) {
        // A formerly finished subtask may participate again after Flink restores the vertex.
        output.collect(new StreamRecord<>(MaxComputeStreamingUpsertManifests.manifest(
            subtask, epoch, epoch, List.of(), serializer)));
        announced = true;
      }
      var staged = writer.prepareCommit();
      output.collect(new StreamRecord<>(MaxComputeStreamingUpsertManifests.manifest(
          subtask,
          epoch,
          nextEpoch,
          staged,
          serializer)));
      gateway.sendEventToCoordinator(new EpochReport(epoch, nextEpoch, !staged.isEmpty()));
      leases.headMap(nextEpoch, false).clear();
      epoch = nextEpoch;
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

  private static final class PartitionSessionRequest implements CoordinationRequest {
    private final String partition;
    private final long epoch;
    private final int subtask;
    private final int attempt;

    PartitionSessionRequest(String partition, long epoch, int subtask, int attempt) {
      this.partition = partition;
      this.epoch = epoch;
      this.subtask = subtask;
      this.attempt = attempt;
    }
  }

  private static final class CheckpointSession implements OperatorEvent {
    final long epoch;
    final String id;

    CheckpointSession(long epoch, String id) {
      this.epoch = epoch;
      this.id = id;
    }
  }

  private static final class EpochReport implements OperatorEvent {
    final long epoch;
    final long next;
    final boolean used;

    EpochReport(long epoch, long next, boolean used) {
      this.epoch = epoch;
      this.next = next;
      this.used = used;
    }
  }

  private static final class Provider implements OperatorCoordinator.Provider {
    private final OperatorID id;
    private final MaxComputeTransactionalUpsertSink sink;

    private final boolean streaming;

    Provider(OperatorID id, MaxComputeTransactionalUpsertSink sink, boolean streaming) {
      this.id = id;
      this.sink = sink;
      this.streaming = streaming;
    }

    @Override
    public OperatorID getOperatorId() {
      return id;
    }

    @Override
    public OperatorCoordinator create(OperatorCoordinator.Context context) {
      return streaming
          ? new StreamingSessions(sink, context)
          : new SessionCoordinator(sink, context);
    }
  }

  private static class SessionCoordinator implements OperatorCoordinator {
    private static final int PARTITION_CACHE_CAPACITY = 1024;

    final MaxComputeTransactionalUpsertSink sink;
    final Context context;
    final Map<Integer, Map<Integer, SubtaskGateway>> gateways = new HashMap<>();
    // Session and SDK resources are confined to the executor.
    private final Map<String, String> sessions = new HashMap<>();
    private final Map<String, Boolean> createdPartitions = new LinkedHashMap<>(16, 0.75f, true);
    ExecutorService executor;
    private MaxStorageClient client;
    private Table table;

    SessionCoordinator(MaxComputeTransactionalUpsertSink sink, Context context) {
      this.sink = sink;
      this.context = context;
    }

    @Override
    public void start() {
      executor = Executors.newSingleThreadExecutor(runnable -> {
        var thread = new Thread(runnable, "maxcompute-write-sessions");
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
            id = createSession(request.partition, sessions.size()).getId();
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

    final TableWriteSession createSession(String partition, int partitions)
        throws OdpsException, IOException {
      sink.checkPartitionLimit(partitions);
      if (client == null) client = sink.createClient();
      if (sink.hasDynamicPartitions() && createdPartitions.get(partition) == null) {
        if (table == null) table = sink.targetTable();
        table.createPartition(new PartitionSpec(partition), true);
        createdPartitions.put(partition, Boolean.TRUE);
        if (createdPartitions.size() > PARTITION_CACHE_CAPACITY) {
          var oldest = createdPartitions.keySet().iterator();
          oldest.next();
          oldest.remove();
        }
      }
      return sink.session(client, partition).build();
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

  /** Shares partition sessions across writers within each checkpoint epoch. */
  private static final class StreamingSessions extends SessionCoordinator
      implements CoordinationRequestHandler {
    private static final org.slf4j.Logger LOG =
        org.slf4j.LoggerFactory.getLogger(StreamingSessions.class);

    private final TreeMap<Long, Lease> leases = new TreeMap<>();
    private final Map<Integer, TreeMap<Long, EpochReport>> reports = new HashMap<>();
    private long firstEpoch;
    private boolean resettingSubtasks;
    private long[] progress;

    StreamingSessions(MaxComputeTransactionalUpsertSink sink, Context context) {
      super(sink, context);
    }

    @Override
    public void start() {
      super.start();
      resetProgress(firstEpoch);
    }

    @Override
    public void executionAttemptReady(int subtask, int attempt, SubtaskGateway gateway) {
      super.executionAttemptReady(subtask, attempt, gateway);
      resettingSubtasks = false;
      if (sink.hasDynamicPartitions()) return;
      long first = firstEpoch;
      executor.execute(() -> {
        try {
          // Initialization and restoration need the current epoch before consuming any input.
          String partition = sink.staticPartition();
          reserve(first, partition);
          for (var entry : leases.entrySet()) {
            var session = entry.getValue().sessions.get(partition);
            gateway.sendEvent(new CheckpointSession(entry.getKey(), session.getId()));
          }
        } catch (Exception failure) {
          context.failJob(new IOException("Opening initial MaxCompute Storage session", failure));
        }
      });
    }

    @Override
    public void checkpointCoordinator(long checkpoint, CompletableFuture<byte[]> result) {
      if (sink.hasDynamicPartitions()) {
        result.complete(new byte[0]);
        return;
      }
      var targets = new HashMap<Integer, SubtaskGateway>();
      gateways.forEach((subtask, attempts) ->
          attempts.values().forEach(gateway -> targets.put(subtask, gateway)));
      executor.execute(() -> {
        try {
          var sends = new ArrayList<CompletableFuture<?>>();
          for (var target : targets.entrySet()) {
            if (progress[target.getKey()] != Long.MAX_VALUE) {
              var session = reserve(checkpoint, sink.staticPartition());
              sends.add(target.getValue().sendEvent(new CheckpointSession(
                  checkpoint, session.getId())));
            }
          }
          // This completes before the holder gates events and starts propagating the barrier.
          CompletableFuture.allOf(sends.toArray(new CompletableFuture<?>[0]))
              .whenComplete((ignored, failure) -> {
                if (failure == null) result.complete(new byte[0]);
                else result.completeExceptionally(failure);
              });
        } catch (Exception failure) {
          result.completeExceptionally(failure);
        }
      });
    }

    @Override
    public CompletableFuture<CoordinationResponse> handleCoordinationRequest(
        CoordinationRequest event) {
      if (!(event instanceof PartitionSessionRequest) || !sink.hasDynamicPartitions()) {
        return CompletableFuture.failedFuture(new IOException("Unexpected MaxCompute session request"));
      }
      var request = (PartitionSessionRequest) event;
      if (!gateways.getOrDefault(request.subtask, Map.of()).containsKey(request.attempt)) {
        return CompletableFuture.failedFuture(new IOException("Inactive MaxCompute writer attempt"));
      }
      return CompletableFuture.supplyAsync(() -> {
        try {
          if (request.epoch < progress[request.subtask]) {
            throw new IOException("Expired MaxCompute writer epoch " + request.epoch);
          }
          var session = reserve(request.epoch, request.partition);
          var payload = new DataOutputSerializer(64);
          StringSerializer.INSTANCE.serialize(session.getId(), payload);
          // The RPC transport decodes responses before switching to the job classloader.
          return new CollectCoordinationResponse(
              "maxcompute-write-session", 0, List.of(payload.getCopyOfBuffer()));
        } catch (OdpsException | IOException failure) {
          throw new CompletionException(failure);
        }
      }, executor);
    }

    private TableWriteSession reserve(long epoch, String partition)
        throws OdpsException, IOException {
      var lease = leases.computeIfAbsent(epoch, ignored -> new Lease());
      var session = lease.sessions.get(partition);
      if (session == null) {
        session = createSession(partition, lease.sessions.size());
        lease.sessions.put(partition, session);
      }
      return session;
    }

    @Override
    public void handleEventFromOperator(int subtask, int attempt, OperatorEvent event) {
      if (!gateways.getOrDefault(subtask, Map.of()).containsKey(attempt)) return;
      var report = (EpochReport) event;
      executor.execute(() -> receive(subtask, report));
    }

    private void receive(int subtask, EpochReport report) {
      if (report.epoch < progress[subtask]) return;
      var unprocessed = reports.computeIfAbsent(subtask, ignored -> new TreeMap<>());
      unprocessed.put(report.epoch, report);
      EpochReport next;
      while ((next = unprocessed.remove(progress[subtask])) != null) {
        var lease = leases.get(next.epoch);
        if (lease != null && next.used) lease.used = true;
        progress[subtask] = next.next;
      }
      long common = Arrays.stream(progress).min().orElse(Long.MAX_VALUE);
      var retired = leases.headMap(common, false);
      retired.values().forEach(lease -> {
        if (!lease.used) abort(lease);
      });
      retired.clear();
    }

    @Override
    public void subtaskReset(int subtask, long checkpoint) {
      super.subtaskReset(subtask, checkpoint);
      if (!resettingSubtasks) {
        // The pipelined manifest exchange keeps all stream writers in the same failover region.
        resettingSubtasks = true;
        reset(checkpoint);
      }
    }

    @Override
    public void resetToCheckpoint(long checkpoint, byte[] state) {
      reset(checkpoint);
    }

    private void reset(long checkpoint) {
      firstEpoch = Math.max(0, checkpoint);
      if (executor == null) return;
      long restoredEpoch = firstEpoch;
      executor.execute(() -> {
        // Completed checkpoint manifests refer to older sessions. Their committer owns them.
        leases.tailMap(restoredEpoch, true).values().forEach(this::abort);
        leases.clear();
        resetProgress(restoredEpoch);
      });
    }

    private void resetProgress(long epoch) {
      progress = new long[context.currentParallelism()];
      Arrays.fill(progress, epoch);
      reports.clear();
    }

    @Override
    public void notifyCheckpointComplete(long checkpoint) {
      // Finished writers may have no gateway after restore. Bound coordinator state even if
      // a final usage report was unavailable. The committer owns all staged older sessions.
      executor.execute(() -> leases.headMap(checkpoint, false).clear());
    }

    private void abort(Lease lease) {
      for (var session : lease.sessions.values()) {
        try {
          session.abort();
        } catch (RuntimeException failure) {
          LOG.warn("Could not discard MaxCompute session {}", session.getId(), failure);
        }
      }
    }

    private static final class Lease {
      final Map<String, TableWriteSession> sessions = new HashMap<>();
      boolean used;
    }
  }

  private static final class CommitSink implements TwoPhaseCommittingSink<byte[], StagedPartition> {
    private final MaxComputeTransactionalUpsertSink sink;

    CommitSink(MaxComputeTransactionalUpsertSink sink) {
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
