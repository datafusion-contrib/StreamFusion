package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

import flink.connector.odps.com.aliyun.odps.table.DataSchema;
import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import flink.connector.odps.com.aliyun.odps.table.write.WriterCommitMessage;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.odps.sink.event.SinkTaskEvent;
import org.apache.flink.odps.sink.event.TaskAckEvent;
import org.apache.flink.odps.sink.insert.FileCachedInsertCoordinator;
import org.apache.flink.odps.sink.utils.AsyncExecuteThread;
import org.apache.flink.odps.sink.utils.WriterStatus;
import org.apache.flink.odps.table.OdpsOptions;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.operators.coordination.MockOperatorCoordinatorContext;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.junit.jupiter.api.Test;

class MaxComputeCachedCommitCoordinatorTest {
  private static final long END_OF_INPUT = Long.MAX_VALUE;

  @Test
  void boundedCommitAcknowledgesParticipantsAfterAnotherPartitionWriterFinished()
      throws Exception {
    var context = new MockOperatorCoordinatorContext(new OperatorID(), 3);
    try (var coordinator = new TestCoordinator(context)) {
      coordinator.startWithFinishedPeer();
      coordinator.commit(0, "original");
      coordinator.commit(1, "original");
      coordinator.next(AsyncExecuteThread.CommitRequest.class).requestDone(null);
      coordinator.drain();
      assertEquals(Set.of(0, 1), coordinator.acknowledged("original", true));
    }
    assertFalse(context.isJobFailed(), () -> String.valueOf(context.getJobFailureReason()));
  }

  @Test
  void retriesACommitAgainstTheOriginalSession() throws Exception {
    var context = new MockOperatorCoordinatorContext(new OperatorID(), 3);
    try (var coordinator = new TestCoordinator(context)) {
      coordinator.startWithFinishedPeer();
      coordinator.failFirstCommit = true;
      coordinator.commit(0, "original");
      coordinator.commit(1, "original");
      coordinator.next(AsyncExecuteThread.CommitRequest.class).execute();
      assertEquals(List.of("original", "original"), coordinator.commitAttempts);
      assertNull(coordinator.requests.poll());
    }
    assertFalse(context.isJobFailed(), () -> String.valueOf(context.getJobFailureReason()));
  }

  @Test
  void replacementSessionWaitsForAllOriginalWritersAfterEndOfInput() throws Exception {
    var context = new MockOperatorCoordinatorContext(new OperatorID(), 3);
    try (var coordinator = new TestCoordinator(context)) {
      coordinator.startWithFinishedPeer();
      coordinator.commit(0, "original");
      coordinator.commit(1, "original");
      var original = coordinator.next(AsyncExecuteThread.CommitRequest.class);
      coordinator.endInput(0, false);
      coordinator.endInput(1, false);
      original.requestDone(new IOException("Original session unavailable"));
      coordinator.next(AsyncExecuteThread.BootstrapRequest.class)
          .requestDone(null, "replacement");
      coordinator.drain();
      assertEquals(Set.of(0, 1), coordinator.acknowledged("replacement", false));
      coordinator.commit(0, "replacement");
      assertNull(coordinator.requests.poll(), "One replayed writer cannot commit a shared session");
      coordinator.commit(1, "replacement");
      var replacement = coordinator.next(AsyncExecuteThread.CommitRequest.class);
      assertEquals("replacement", replacement.getSessionId());
      replacement.requestDone(null);
      coordinator.drain();
      assertEquals(Set.of(0, 1), coordinator.acknowledged("replacement", true));
    }
    assertFalse(context.isJobFailed(), () -> String.valueOf(context.getJobFailureReason()));
  }

  private static final class TestCoordinator extends FileCachedInsertCoordinator {
    private final List<RecordingGateway> readers = new ArrayList<>();
    private final LinkedBlockingQueue<AsyncExecuteThread.ExecuteRequest> requests =
        new LinkedBlockingQueue<>();
    private final List<String> commitAttempts = new ArrayList<>();
    private boolean failFirstCommit;

    TestCoordinator(OperatorCoordinator.Context context) {
      super("test", new Configuration().set(OdpsOptions.RETRY_DELAY_MILLIS, 1L), context,
          new OdpsConf("test", "test", "http://127.0.0.1", "test"),
          TableIdentifier.of("test", "default", "target"), "",
          new DataSchema(List.of()), true, false, null);
    }

    @Override
    protected void commitWriteSession(
        List<WriterCommitMessage> messages, String partition, String session, long rows)
        throws IOException {
      commitAttempts.add(session);
      if (failFirstCommit && commitAttempts.size() == 1) {
        throw new IOException("Transient capacity rejection");
      }
    }

    @Override
    protected void addExecuteRequest(String partition, AsyncExecuteThread.ExecuteRequest request) {
      requests.add(request);
    }

    void startWithFinishedPeer() throws Exception {
      start();
      for (int task = 0; task < 3; task++) {
        var gateway = new RecordingGateway(task);
        readers.add(gateway);
        subtaskReady(task, gateway);
      }
      endInput(2, true);
    }

    void endInput(int task, boolean committed) {
      handleEndInputEvent(
          SinkTaskEvent.builder().taskID(task).checkpointID(END_OF_INPUT)
              .endInput(true).inputCommitted(committed).build());
    }

    <T extends AsyncExecuteThread.ExecuteRequest> T next(Class<T> type) throws Exception {
      return assertInstanceOf(type, requests.poll(5, TimeUnit.SECONDS));
    }

    void drain() throws Exception {
      var drained = new CompletableFuture<Void>();
      executor.execute(() -> drained.complete(null), "Drain test acknowledgements");
      drained.get(5, TimeUnit.SECONDS);
    }

    Set<Integer> acknowledged(String session, boolean committed) {
      var result = new HashSet<Integer>();
      for (var gateway : readers) {
        long count = gateway.acknowledgements.stream()
            .filter(ack -> session.equals(ack.getSessionId()) && ack.isCommitted() == committed)
            .count();
        if (count != 0) {
          assertEquals(1, count);
          result.add(gateway.task);
        }
      }
      return result;
    }

    void commit(int task, String session) {
      var status = new WriterStatus();
      status.setPartitionSpec("ds='current'");
      status.setSessionId(session);
      status.setTotalRecords(1);
      handleCommitEvent(
          SinkTaskEvent.builder().taskID(task).checkpointID(END_OF_INPUT)
              .writeSuccess(true).writeStatus(List.of(status)).build());
    }
  }

  private static final class RecordingGateway implements OperatorCoordinator.SubtaskGateway {
    private final int task;
    private final List<TaskAckEvent> acknowledgements = new ArrayList<>();

    RecordingGateway(int task) {
      this.task = task;
    }

    @Override
    public CompletableFuture<Acknowledge> sendEvent(OperatorEvent event) {
      acknowledgements.add((TaskAckEvent) event);
      return CompletableFuture.completedFuture(Acknowledge.get());
    }

    @Override
    public ExecutionAttemptID getExecution() {
      throw new UnsupportedOperationException();
    }

    @Override
    public int getSubtask() {
      return task;
    }
  }
}
