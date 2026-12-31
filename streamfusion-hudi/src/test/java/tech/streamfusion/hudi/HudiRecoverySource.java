package tech.streamfusion.hudi;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;

/** Pauses a bounded fixture at a known offset until Flink checkpoints its emitted data. */
final class HudiRecoverySource extends RichParallelSourceFunction<Long>
    implements CheckpointedFunction, CheckpointListener {
  private final String marker;
  private final long size;
  private final long recoveryOffset;
  private volatile boolean running = true;
  private long next;
  private long recoveryCheckpoint = Long.MAX_VALUE;
  private transient ListState<Long> offsets;
  private transient CountDownLatch checkpointComplete;

  HudiRecoverySource(Path marker, long size, long recoveryOffset) {
    this.marker = marker.toString();
    this.size = size;
    this.recoveryOffset = recoveryOffset;
  }

  @Override
  public void initializeState(FunctionInitializationContext context) throws Exception {
    checkpointComplete = new CountDownLatch(1);
    offsets =
        context.getOperatorStateStore().getListState(new ListStateDescriptor<>("offset", Long.class));
    for (long restored : offsets.get()) next = restored;
  }

  @Override
  public void snapshotState(FunctionSnapshotContext context) throws Exception {
    offsets.update(List.of(next));
    if (next == recoveryOffset && recoveryCheckpoint == Long.MAX_VALUE) {
      recoveryCheckpoint = context.getCheckpointId();
    }
  }

  @Override
  public void notifyCheckpointComplete(long checkpoint) {
    if (checkpoint >= recoveryCheckpoint) checkpointComplete.countDown();
  }

  @Override
  public void cancel() {
    running = false;
    if (checkpointComplete != null) checkpointComplete.countDown();
  }

  @Override
  public void run(SourceContext<Long> context) throws Exception {
    getRuntimeContext()
        .getIntCounter("recoveredAttempt")
        .add(getRuntimeContext().getAttemptNumber());
    var failureMarker = Path.of(marker);
    boolean failOnce = !Files.exists(failureMarker);
    long limit = failOnce ? recoveryOffset : size;
    while (running && next < limit) {
      synchronized (context.getCheckpointLock()) {
        context.collect(next++);
      }
    }
    if (running && failOnce) {
      if (!checkpointComplete.await(60, TimeUnit.SECONDS)) {
        throw new IllegalStateException("No completed Hudi checkpoint at the recovery offset");
      }
      if (running) {
        Files.createFile(failureMarker);
        throw new IllegalStateException("Expected failure after a completed Hudi checkpoint");
      }
    }
  }
}
