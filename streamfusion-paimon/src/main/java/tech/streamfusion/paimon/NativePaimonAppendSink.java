package tech.streamfusion.paimon;

import javax.annotation.Nullable;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.operators.OneInputStreamOperatorFactory;
import org.apache.paimon.flink.FlinkConnectorOptions;
import org.apache.paimon.flink.sink.AppendTableSink;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableStateManager;
import org.apache.paimon.flink.sink.CommitterOperatorFactory;
import org.apache.paimon.flink.sink.FlinkSink;
import org.apache.paimon.flink.sink.StoreSinkWrite;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.table.FileStoreTable;
import tech.streamfusion.operator.BucketedArrowBatch;

/**
 * Paimon's bucket-unaware append sink fed with routed Arrow batches. Its write topology, including
 * the in-job compaction coordinator and worker lifecycle, remains in Paimon. The writer consumes
 * bundles and the shared maintenance adapter decorates the worker payload rewrite. It keeps no
 * per-bucket writer state; coordinator commits retain Paimon's separate pending-checkpoint state.
 */
public final class NativePaimonAppendSink extends AppendTableSink<BucketedArrowBatch> {
  private static final long serialVersionUID = 1L;

  public NativePaimonAppendSink(FileStoreTable table, @Nullable Integer parallelism) {
    super(table, null, parallelism);
  }

  @Override
  public DataStream<Committable> doWrite(
      DataStream<BucketedArrowBatch> input, String user, @Nullable Integer parallelism) {
    var written = super.doWrite(input, user, parallelism);
    NativePaimonMaintenance.accelerate(
        written.getTransformation(), FlinkSink.isStreaming(input.getExecutionEnvironment()));
    return written;
  }

  @Override
  protected OneInputStreamOperatorFactory<BucketedArrowBatch, Committable>
      createWriteOperatorFactory(StoreSinkWrite.Provider writeProvider, String commitUser) {
    writeProvider = NativeAppendSinkWrite.provider(writeProvider);
    if (coordinatorCommitEnabled()) {
      return new NativePaimonCoordinatorCommitOperator.Factory(
          table, writeProvider, commitUser, createCommitterFactory());
    }
    return new NativePaimonWriteOperator.Factory(table, writeProvider, commitUser, true);
  }

  @Override
  protected boolean coordinatorCommitEnabled() {
    return table
        .coreOptions()
        .toConfiguration()
        .get(FlinkConnectorOptions.SINK_COORDINATOR_COMMIT_ENABLED);
  }

  @Override
  protected CommittableStateManager<ManifestCommittable> createCommittableStateManager() {
    return createRestoreOnlyCommittableStateManager(table);
  }

  @Override
  protected CommitterOperatorFactory<Committable, ManifestCommittable>
      createCommitterOperatorFactory(
          boolean streamingCheckpointEnabled, String commitUser, @Nullable Long endInputWatermark) {
    if (!streamingCheckpointEnabled) {
      return super.createCommitterOperatorFactory(false, commitUser, endInputWatermark);
    }
    return new NativePaimonAppendCommitter.Factory(
        table, commitUser, createCommittableStateManager(), endInputWatermark);
  }
}
