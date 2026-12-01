package tech.streamfusion.paimon;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableStateManager;
import org.apache.paimon.flink.sink.Committer;
import org.apache.paimon.flink.sink.CommitterOperator;
import org.apache.paimon.flink.sink.CommitterOperatorFactory;
import org.apache.paimon.flink.sink.StoreCommitter;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.table.FileStoreTable;

/** Publishes Paimon's final append snapshot only after Flink checkpoints the complete input. */
final class NativePaimonAppendCommitter
    extends CommitterOperator<Committable, ManifestCommittable> {
  private static final long END_INPUT = Long.MAX_VALUE;

  private final Checkpoint checkpoint;
  private long finalCheckpointId = Long.MAX_VALUE;
  private boolean finalCommitEnabled;

  private NativePaimonAppendCommitter(
      StreamOperatorParameters<Committable> parameters,
      String commitUser,
      Committer.Factory<Committable, ManifestCommittable> factory,
      CommittableStateManager<ManifestCommittable> stateManager,
      @Nullable Long endInputWatermark,
      Checkpoint checkpoint) {
    super(
        parameters,
        true,
        true,
        commitUser,
        context -> {
          var committer = (CheckpointedStoreCommitter) factory.create(context);
          committer.checkpoint = checkpoint;
          return committer;
        },
        stateManager,
        endInputWatermark);
    this.checkpoint = checkpoint;
  }

  @Override
  public void endInput() {
    checkpoint.inputEnded = true;
  }

  @Override
  public void snapshotState(StateSnapshotContext context) throws Exception {
    checkpoint.id = context.getCheckpointId();
    super.snapshotState(context);
    if (checkpoint.inputEnded && finalCheckpointId == Long.MAX_VALUE) {
      finalCheckpointId = checkpoint.id;
    }
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) throws Exception {
    // Let older completions commit their own files. Paimon's endInput makes every completion
    // publish through the terminal identifier, so enable it only for a fully captured input.
    if (!finalCommitEnabled && checkpointId >= finalCheckpointId) {
      super.endInput();
      finalCommitEnabled = true;
    }
    super.notifyCheckpointComplete(checkpointId);
  }

  private static final class Checkpoint {
    private long id;
    private boolean inputEnded;
  }

  private static final class CheckpointedStoreCommitter extends StoreCommitter {
    @Nullable private final Long endInputWatermark;
    private Checkpoint checkpoint;

    CheckpointedStoreCommitter(
        FileStoreTable table, Committer.Context context, @Nullable Long endInputWatermark) {
      super(table, table.newCommit(context.commitUser()).ignoreEmptyCommit(false), context);
      this.endInputWatermark = endInputWatermark;
    }

    @Override
    public Map<Long, List<Committable>> groupByCheckpoint(Collection<Committable> committables) {
      var groups = super.groupByCheckpoint(committables);
      if (!checkpoint.inputEnded) {
        // A writer finishing early has only finished its own input. Its files belong to
        // this checkpoint and must be recoverable without publishing the final identifier.
        var earlyFiles = groups.remove(END_INPUT);
        if (earlyFiles != null) {
          groups.computeIfAbsent(checkpoint.id, ignored -> new ArrayList<>()).addAll(earlyFiles);
        }
      }
      return groups;
    }

    @Override
    public ManifestCommittable combine(
        long checkpointId, long watermark, List<Committable> committables) {
      // Paimon would normally set this at endInput, before the final snapshot is taken.
      long commitWatermark =
          checkpointId == END_INPUT && endInputWatermark != null ? endInputWatermark : watermark;
      return super.combine(checkpointId, commitWatermark, committables);
    }
  }

  static final class Factory extends CommitterOperatorFactory<Committable, ManifestCommittable> {
    Factory(
        FileStoreTable table,
        String commitUser,
        CommittableStateManager<ManifestCommittable> stateManager,
        @Nullable Long endInputWatermark) {
      super(
          true,
          true,
          commitUser,
          context -> new CheckpointedStoreCommitter(table, context, endInputWatermark),
          stateManager,
          endInputWatermark);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends StreamOperator<Committable>> T createStreamOperator(
        StreamOperatorParameters<Committable> parameters) {
      return (T)
          new NativePaimonAppendCommitter(
              parameters,
              initialCommitUser,
              committerFactory,
              committableStateManager,
              endInputWatermark,
              new Checkpoint());
    }

    @Override
    @SuppressWarnings("rawtypes")
    public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader classLoader) {
      return NativePaimonAppendCommitter.class;
    }
  }
}
