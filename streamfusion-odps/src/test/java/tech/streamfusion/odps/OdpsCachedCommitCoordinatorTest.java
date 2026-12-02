package tech.streamfusion.odps;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import flink.connector.odps.com.aliyun.odps.table.DataSchema;
import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.odps.sink.event.SinkTaskEvent;
import org.apache.flink.odps.sink.event.TaskAckEvent;
import org.apache.flink.odps.sink.insert.FileCachedInsertCoordinator;
import org.apache.flink.odps.sink.utils.AsyncExecuteThread;
import org.apache.flink.odps.sink.utils.WriterStatus;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.operators.coordination.MockOperatorCoordinatorContext;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.junit.jupiter.api.Test;

class OdpsCachedCommitCoordinatorTest {
  @Test
  void boundedCommitAcknowledgesParticipantsAfterAnotherPartitionWriterFinished()
      throws Exception {
    var acknowledgements = new ArrayList<Integer>();
    var context = new MockOperatorCoordinatorContext(new OperatorID(), 3);
    try (var coordinator = new TestCoordinator(context)) {
      coordinator.start();
      for (int task = 0; task < 3; task++) {
        coordinator.subtaskReady(task, new RecordingGateway(task, acknowledgements));
      }
      coordinator.handleEndInputEvent(
          SinkTaskEvent.builder().taskID(2).checkpointID(Long.MAX_VALUE)
              .endInput(true).inputCommitted(true).build());
      coordinator.commit(0);
      coordinator.commit(1);
    }
    assertFalse(context.isJobFailed(), () -> String.valueOf(context.getJobFailureReason()));
    assertEquals(2, acknowledgements.size());
    assertEquals(Set.of(0, 1), new HashSet<>(acknowledgements));
  }

  private static final class TestCoordinator extends FileCachedInsertCoordinator {
    TestCoordinator(OperatorCoordinator.Context context) {
      super("test", new Configuration(), context,
          new OdpsConf("test", "test", "http://127.0.0.1", "test"),
          TableIdentifier.of("test", "default", "target"), "",
          new DataSchema(List.of()), true, false, null);
    }

    @Override
    protected void initEnv() {
      executeThreads = new AsyncExecuteThread[0];
      currentActiveSessions = new HashMap<>();
      pendingCompletedTaskIds = new HashSet<>();
      taskCheckpointStatus = new HashMap<>();
    }

    @Override
    protected void handleEndInputEvent(SinkTaskEvent event) {
      super.handleEndInputEvent(event);
    }

    @Override
    protected void addExecuteRequest(String partition, AsyncExecuteThread.ExecuteRequest request) {
      request.requestDone(null);
    }

    void commit(int task) {
      var status = new WriterStatus();
      status.setPartitionSpec("ds='current'");
      status.setSessionId("current-session");
      status.setTotalRecords(1);
      handleCommitEvent(
          SinkTaskEvent.builder().taskID(task).checkpointID(Long.MAX_VALUE)
              .writeSuccess(true).writeStatus(List.of(status)).build());
    }
  }

  private static final class RecordingGateway implements OperatorCoordinator.SubtaskGateway {
    private final int task;
    private final List<Integer> acknowledgements;

    RecordingGateway(int task, List<Integer> acknowledgements) {
      this.task = task;
      this.acknowledgements = acknowledgements;
    }

    @Override
    public CompletableFuture<Acknowledge> sendEvent(OperatorEvent event) {
      assertTrue(((TaskAckEvent) event).isCommitted());
      acknowledgements.add(task);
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
