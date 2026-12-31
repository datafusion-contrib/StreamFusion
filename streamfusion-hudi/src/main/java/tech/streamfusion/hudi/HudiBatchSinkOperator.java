package tech.streamfusion.hudi;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.apache.flink.util.IOUtils;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.index.bucket.BucketIdentifier;
import org.apache.hudi.sink.common.AbstractStreamWriteFunction;
import org.apache.hudi.sink.common.AbstractWriteOperator;
import org.apache.hudi.sink.event.WriteMetadataEvent;
import org.apache.hudi.sink.utils.TimeWait;
import org.apache.hudi.table.action.commit.BucketInfo;
import org.apache.hudi.table.action.commit.BucketType;
import org.apache.hudi.util.FlinkTaskContextSupplier;
import org.apache.hudi.util.StreamerUtil;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.NativeAllocator;

/** Transfers Rust-prepared batches to caller-assigned handles under Hudi's coordinator. */
final class HudiBatchSinkOperator extends AbstractWriteOperator<ArrowBatch> {
  HudiBatchSinkOperator(Configuration conf, RowType type, boolean bucketed) {
    super(new Function(conf, type, bucketed));
  }

  @Override
  public void open() throws Exception {
    NativeAllocator.initializeFor(this);
    super.open();
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> record) throws Exception {
    int rows = record.getValue().rowCount();
    super.processElement(record);
    getMetricGroup().getIOMetricGroup().getNumRecordsInCounter().inc(rows - 1L);
  }

  private static final class Pending implements AutoCloseable {
    private final HudiRs.Writer writer;
    private final HudiRsStager.StagedWriter mutation;
    private long bytes;

    Pending(HudiRs.Writer writer, HudiRsStager.StagedWriter mutation) {
      this.writer = writer;
      this.mutation = mutation;
    }

    @Override
    public void close() throws IOException {
      writer.close();
    }
  }

  private static final class Function extends AbstractStreamWriteFunction<ArrowBatch> {
    private final RowType type;
    private final boolean bucketed;
    private final boolean overwrite;
    private final boolean waitForPreviousCommit;
    private transient HudiRsStager stager;
    private transient Map<Pair<String, Integer>, Pending> pending;
    private transient Map<String, Map<Integer, String>> catalog;
    private transient Map<Pair<String, Integer>, BucketInfo> assignments;
    private transient List<WriteStatus> completed;
    private transient long budget;
    private transient long batchBudget;
    private transient long buffered;
    private transient String filePrefix;
    private transient int fileSequence;
    private transient String pendingInstant;
    private transient boolean recovering;

    Function(Configuration conf, RowType type, boolean bucketed) {
      super(conf);
      this.type = type;
      this.bucketed = bucketed;
      this.overwrite = bucketed && OptionsResolver.isInsertOverwrite(conf);
      this.waitForPreviousCommit = bucketed && OptionsResolver.isBlockingInstantGeneration(conf);
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
      super.initializeState(context);
      recovering = context.isRestored();
    }

    @Override
    public void open(Configuration ignored) {
      pending = new LinkedHashMap<>();
      catalog = new HashMap<>();
      assignments = new HashMap<>();
      completed = new ArrayList<>();
      budget = OptionsResolver.getWriteBufferSizeInBytes(config);
      batchBudget =
          bucketed
              ? (long) (config.get(FlinkOptions.WRITE_BATCH_SIZE) * 1024 * 1024)
              : Long.MAX_VALUE;
      filePrefix = UUID.randomUUID().toString();
      stager =
          new HudiRsStager(
              writeClient,
              HudiTypes.encoderSchema(type),
              metaClient,
              new FlinkTaskContextSupplier(getRuntimeContext()),
              bucketed && "MERGE_ON_READ".equals(config.get(FlinkOptions.TABLE_TYPE)),
              config.get(FlinkOptions.PRE_COMBINE));
    }

    @Override
    public void processElement(ArrowBatch batch, Context context, Collector<RowData> out)
        throws IOException {
      try (var root = batch.root()) {
        if (root.getRowCount() == 0) return;
        var group =
            Pair.of(
                ((VarCharVector) root.getVector(HudiRs.PARTITION)).getObject(0).toString(),
                ((IntVector) root.getVector(HudiRs.BUCKET)).get(0));
        long bytes = root.getFieldVectors().stream().mapToLong(v -> v.getBufferSize()).sum();
        var active = pending.get(group);
        if (active != null && (!active.writer.canWrite() || active.bytes + bytes > batchBudget)) {
          finish(group);
          active = null;
        }
        if (pendingInstant == null) {
          awaitPreviousCommits();
          pendingInstant = instantToWrite(true);
        }
        if (active == null) {
          active = begin(group);
          pending.put(group, active);
        }
        active.writer.write(root);
        active.bytes = Math.addExact(active.bytes, bytes);
        buffered = Math.addExact(buffered, bytes);
        while (buffered > budget) {
          var largest =
              pending.entrySet().stream()
                  .max(java.util.Comparator.comparingLong(entry -> entry.getValue().bytes))
                  .orElseThrow()
                  .getKey();
          finish(largest);
        }
      }
    }

    private Pending begin(Pair<String, Integer> group) throws IOException {
      if (!bucketed) {
        var writer =
            stager.openCreate(pendingInstant, group.getLeft(), filePrefix + "-" + fileSequence++);
        return new Pending(writer, null);
      }
      var assigned = assignments.computeIfAbsent(group, this::assign);
      var staged = stager.openMutation(pendingInstant, assigned);
      return new Pending(staged.writer, staged);
    }

    private BucketInfo assign(Pair<String, Integer> group) {
      var ids = catalog.computeIfAbsent(group.getLeft(), this::loadPartition);
      String previous = ids.get(group.getRight());
      if (previous != null && !overwrite) {
        return new BucketInfo(BucketType.UPDATE, previous, group.getLeft());
      }
      String fileId = BucketIdentifier.newBucketFileIdPrefix(group.getRight());
      return new BucketInfo(BucketType.INSERT, fileId, group.getLeft());
    }

    private Map<Integer, String> loadPartition(String partition) {
      var ids = new HashMap<Integer, String>();
      if (!overwrite) {
        writeClient
            .getHoodieTable()
            .getHoodieView()
            .getLatestFileSlices(partition)
            .forEach(
                slice -> {
                  String file = slice.getFileId();
                  String duplicate = ids.put(BucketIdentifier.bucketIdFromFileId(file), file);
                  if (duplicate != null) {
                    throw new HoodieException(
                        "Multiple file groups for one Hudi bucket: " + duplicate);
                  }
                });
      }
      return ids;
    }

    private void awaitPreviousCommits() {
      if (!bucketed || checkpointId < 0 || (!recovering && !waitForPreviousCommit)) return;
      // A COW rewrite needs the preceding checkpoint's base files. The coordinator can
      // have an inflight instant before it receives the metadata that activates its commit guard.
      var wait =
          TimeWait.builder()
              .timeout(config.get(FlinkOptions.WRITE_COMMIT_ACK_TIMEOUT))
              .interval(50)
              .action("previous Hudi commits before opening a file-group writer")
              .build();
      while (correspondent.requestInflightInstants().keySet().stream()
          .anyMatch(id -> id < checkpointId)) {
        wait.waitFor();
      }
      recovering = false;
    }

    private void finish(Pair<String, Integer> group) throws IOException {
      try (var active = pending.remove(group)) {
        buffered -= active.bytes;
        WriteStatus status;
        if (active.mutation == null) {
          var stat = active.writer.finish(HoodieWriteStat.class);
          status = stat == null ? null : HudiRsStager.status(stat);
        } else {
          status = stager.finishMutation(active.mutation);
        }
        if (status != null) {
          completed.add(status);
          if (active.mutation != null)
            catalog
                .get(group.getLeft())
                .put(group.getRight(), active.mutation.bucket.getFileIdPrefix());
        }
      }
    }

    @Override
    public void snapshotState() {
      flush(false);
    }

    @Override
    public void endInput() {
      super.endInput();
      flush(true);
      writeStatuses.clear();
    }

    private void flush(boolean endInput) {
      try {
        if (pendingInstant == null && waitForPreviousCommit) awaitPreviousCommits();
        currentInstant = pendingInstant == null ? instantToWrite(false) : pendingInstant;
        for (var group : List.copyOf(pending.keySet())) finish(group);
        StreamerUtil.validateWriteStatus(config, currentInstant, completed);
        sendWriteMetadataEvent(
            WriteMetadataEvent.builder()
                .taskID(taskID)
                .checkpointId(checkpointId)
                .instantTime(currentInstant)
                .writeStatus(List.copyOf(completed))
                .lastBatch(true)
                .endInput(endInput)
                .build());
        writeStatuses.addAll(completed);
        completed.clear();
        assignments.clear();
        pendingInstant = null;
      } catch (IOException failure) {
        throw new HoodieException("Cannot finish Rust Hudi file groups", failure);
      }
    }

    @Override
    public void close() throws Exception {
      try {
        if (pending != null) IOUtils.closeAll(pending.values());
      } finally {
        super.close();
      }
    }
  }
}
