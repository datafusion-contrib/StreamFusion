package tech.streamfusion.hudi;

import java.util.List;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.OptionsInference;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.HoodieSource;
import org.apache.hudi.source.enumerator.HoodieSplitEnumeratorState;
import org.apache.hudi.source.reader.HoodieSourceReader;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitComparator;
import org.apache.hudi.table.HoodieTableSource;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.TaskOffHeapMemory;
import tech.streamfusion.parquet.NativeParquet;

/** Retains Hudi's enumerators and state formats, replacing only the task payload reader. */
public final class NativeHudiSource
    implements Source<ArrowBatch, HoodieSourceSplit, HoodieSplitEnumeratorState> {
  private final HoodieSource<RowData> delegate;
  private final Configuration configuration;
  private final RowType output;
  private final String tableName;
  private final int batchRows;
  private final String morSchema;

  public static NativeHudiSource from(
      HoodieTableSource table, RowType output, int batchRows, int parallelism) {
    return plan(table, output).create(batchRows, parallelism);
  }

  public static Plan plan(HoodieTableSource table, RowType output) {
    String schema = validateOptions(table, output, false);
    return new Plan((HoodieTableSource) table.copy(), output, schema);
  }

  /** The pinned SQL source returns every filter as a residual; Java may also prune files. */
  public static Plan planSql(HoodieTableSource table, RowType output) {
    String schema = validateOptions(table, output, true);
    return new Plan((HoodieTableSource) table.copy(), output, schema);
  }

  /** Validated file contract, shared by planning and runtime translation without repeated I/O. */
  public static final class Plan {
    private final HoodieTableSource table;
    private final RowType output;
    private final String morSchema;

    private Plan(HoodieTableSource table, RowType output, String morSchema) {
      this.table = table;
      this.output = output;
      this.morSchema = morSchema;
    }

    public boolean mergesFileGroups() {
      return morSchema != null;
    }

    public Transformation<ArrowBatch> readBatch(Transformation<RowData> input, int rows) {
      if (!(input instanceof SourceTransformation)) return null;
      var original = (SourceTransformation<?, ?, ?>) input;
      if (!(original.getSource() instanceof HoodieSource)
          || original.getBoundedness() != Boundedness.BOUNDED) return null;
      var source = create(rows, original.getParallelism());
      var result =
          new SourceTransformation<>(
              "NativeHudiBatchSource",
              source,
              WatermarkStrategy.noWatermarks(),
              ArrowBatchTypeInformation.INSTANCE,
              original.getParallelism(),
              original.isParallelismConfigured());
      if (original.getMaxParallelism() > 0) result.setMaxParallelism(original.getMaxParallelism());
      result.setDescription(original.getDescription());
      // One Hudi source can be translated into multiple bounded scan vertices. Let Flink
      // derive the identity of each vertex from the batch graph.
      if (original.getUserProvidedNodeHash() != null)
        result.setUidHash(original.getUserProvidedNodeHash());
      result.setResources(original.getMinResources(), original.getPreferredResources());
      result.setChainingStrategy(original.getChainingStrategy());
      original.getSlotSharingGroup().ifPresent(result::setSlotSharingGroup);
      return result;
    }

    public NativeHudiSource create(int batchRows, int parallelism) {
      var copy = (HoodieTableSource) table.copy();
      OptionsInference.setupSourceTasks(copy.getConf(), parallelism);
      try {
        var source = releasedSource(copy);
        return new NativeHudiSource(
            source,
            copy.getConf(),
            output,
            copy.getMetaClient().getTableConfig().getTableName(),
            batchRows,
            morSchema);
      } catch (ReflectiveOperationException failure) {
        throw new IllegalArgumentException("Unsupported Hudi source factory", failure);
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static HoodieSource<RowData> releasedSource(HoodieTableSource copy)
      throws ReflectiveOperationException {
    // Hudi 1.2.1 captures a non-serializable bucket predicate. SQL retains the residual filter.
    var bucketPruner = HoodieTableSource.class.getDeclaredField("dataBucketFunc");
    bucketPruner.setAccessible(true);
    bucketPruner.set(copy, org.apache.hudi.common.util.Option.empty());
    var factory = HoodieTableSource.class.getDeclaredMethod("createHoodieSource");
    factory.setAccessible(true);
    return (HoodieSource<RowData>) factory.invoke(copy);
  }

  @SuppressWarnings("unchecked")
  private static List<HoodieSourceSplit> boundedIncrementalSplits(HoodieTableSource table) {
    try {
      var source = releasedSource((HoodieTableSource) table.copy());
      var splits = HoodieSource.class.getDeclaredMethod("createBatchHoodieSplits");
      splits.setAccessible(true);
      return (List<HoodieSourceSplit>) splits.invoke(source);
    } catch (ReflectiveOperationException failure) {
      throw new IllegalArgumentException("Cannot verify the Hudi incremental file slices", failure);
    }
  }

  public int readTasks() {
    return configuration.get(FlinkOptions.READ_TASKS);
  }

  public static void validate(HoodieTableSource source, RowType output) {
    validateOptions(source, output, false);
  }

  private static String validateOptions(
      HoodieTableSource source, RowType output, boolean residualFilters) {
    if (source.getClass() != HoodieTableSource.class
        || !HudiRelease.supported(HoodieTableSource.class))
      throw new IllegalArgumentException("Hudi source requires the released 1.2.1 implementation");
    var meta = source.getMetaClient();
    if (meta == null || meta.getCommitsTimeline().filterCompletedInstants().empty())
      throw new IllegalArgumentException(
          "Hudi tables without a completed snapshot retain the stock source");
    var conf = source.getConf();
    var table = meta.getTableConfig();
    boolean streaming = conf.get(FlinkOptions.READ_AS_STREAMING);
    boolean mor = table.getTableType() == HoodieTableType.MERGE_ON_READ;
    String query = conf.get(FlinkOptions.QUERY_TYPE);
    boolean incremental = FlinkOptions.QUERY_TYPE_INCREMENTAL.equals(query);
    boolean readOptimized = FlinkOptions.QUERY_TYPE_READ_OPTIMIZED.equals(query);
    boolean windowed = streaming || incremental;
    boolean cdc = conf.get(FlinkOptions.CDC_ENABLED) && windowed;
    boolean intermediate = conf.get(FlinkOptions.CHANGELOG_ENABLED) && mor && streaming;
    boolean skipMerge = FlinkOptions.REALTIME_SKIP_MERGE.equals(conf.get(FlinkOptions.MERGE_TYPE));
    if (!conf.get(FlinkOptions.READ_SOURCE_V2_ENABLED)
        || !(FlinkOptions.QUERY_TYPE_SNAPSHOT.equals(query)
            || incremental
            || readOptimized && !streaming)
        || !(table.getTableType() == HoodieTableType.COPY_ON_WRITE || mor)
        || table.getBaseFileFormat() != HoodieFileFormat.PARQUET)
      throw new IllegalArgumentException("Unsupported Hudi Parquet Source V2 query");
    if (windowed && (!table.populateMetaFields() || table.getTableVersion().versionCode() != 9))
      throw new IllegalArgumentException(
          "Incremental Hudi reads require version-9 commit metadata");
    if (conf.get(FlinkOptions.CDC_ENABLED) && !cdc
        || conf.get(FlinkOptions.CHANGELOG_ENABLED) && !intermediate
        || !conf.get(FlinkOptions.READ_UTC_TIMEZONE)
        || table.getBootstrapBasePath().isPresent()
        || !residualFilters && !source.getPredicates().isEmpty()
        || !windowed && conf.get(FlinkOptions.READ_START_COMMIT) != null
        || (streaming || !incremental) && conf.get(FlinkOptions.READ_END_COMMIT) != null
        || Boolean.parseBoolean(conf.toMap().getOrDefault("hoodie.schema.on.read.enable", "false")))
      throw new IllegalArgumentException(
          "Hudi partition, filter, evolution, time-range or changelog contract is not admitted");
    if (output.getFieldCount() == 0)
      throw new IllegalArgumentException("Hudi zero-column reads are not admitted");
    try {
      var limit = HoodieTableSource.class.getDeclaredField("limit");
      limit.setAccessible(true);
      if (limit.getLong(source) != -1)
        throw new IllegalArgumentException("Hudi pushed limits are not admitted");
    } catch (ReflectiveOperationException failure) {
      throw new IllegalArgumentException("Unsupported Hudi limit contract", failure);
    }
    var allowed =
        java.util.Set.of(
            "read.source-v2.enabled",
            "read.tasks",
            "read.streaming.enabled",
            "read.utc-timezone",
            "read.streaming.check-interval",
            "read.start-commit",
            "read.end-commit",
            "read.commits.limit",
            FlinkOptions.MERGE_TYPE.key(),
            FlinkOptions.READ_CDC_FROM_CHANGELOG.key());
    for (String key : conf.toMap().keySet())
      if ((key.startsWith("read.") && !allowed.contains(key))
          || key.startsWith("hoodie.datasource.read.")
          || key.startsWith("parquet.")
          || key.startsWith("hoodie.parquet.encryption."))
        throw new IllegalArgumentException("Hudi source option is not admitted: " + key);
    if (cdc || intermediate && skipMerge) return HudiMorReadPlan.validateChangelog(source, output);
    if (!FlinkOptions.REALTIME_PAYLOAD_COMBINE.equals(conf.get(FlinkOptions.MERGE_TYPE)))
      throw new IllegalArgumentException("Hudi snapshot requires the payload-combine reader");
    if (!NativeParquet.isLoaded())
      throw new IllegalArgumentException("Native Parquet module is unavailable");
    var selected = incremental && !streaming ? boundedIncrementalSplits(source) : null;
    if (mor && !readOptimized) return HudiMorReadPlan.validate(source, output, selected);
    var physical =
        org.apache.hudi.util.HoodieSchemaConverter.convertToRowType(source.getTableSchema());
    validateProjection(physical, output);
    var storage = source.getMetaClient().getStorage();
    var files =
        selected == null
            ? source.getBaseFileOnlyFileSlices(source.getMetaClient()).stream()
                .map(slice -> slice.getBaseFile().get().getPath())
            : selected.stream()
                .map(
                    split ->
                        split
                            .getBasePath()
                            .orElseThrow(
                                () ->
                                    new IllegalArgumentException(
                                        "Hudi COW incremental split has no base file")));
    for (var paths = files.iterator(); paths.hasNext(); ) {
      var stored =
          HudiTypes.fileSchema(storage, new org.apache.hudi.storage.StoragePath(paths.next()));
      validateProjection(stored, output);
      if (windowed) {
        int commit = stored.getFieldNames().indexOf("_hoodie_commit_time");
        if (commit < 0
            || stored.getTypeAt(commit).getTypeRoot()
                != org.apache.flink.table.types.logical.LogicalTypeRoot.VARCHAR)
          throw new IllegalArgumentException(
              "Incremental Hudi base-file reads require stored commit strings");
      }
    }
    return null;
  }

  static void validateProjection(RowType physical, RowType output) {
    for (int i = 0; i < output.getFieldCount(); i++) {
      String name = output.getFieldNames().get(i);
      int position = physical.getFieldNames().indexOf(name);
      HudiTypes.validate(output.getTypeAt(i), true);
      if (name.startsWith("_hoodie_")
          || position < 0
          || !HudiTypes.compatible(output.getTypeAt(i), physical.getTypeAt(position)))
        throw new IllegalArgumentException(
            "Hudi physical projection or metadata contract is not admitted for "
                + name
                + ": requested "
                + output.getTypeAt(i)
                + ", stored "
                + (position < 0 ? "missing" : physical.getTypeAt(position)));
    }
  }

  NativeHudiSource(
      HoodieSource<RowData> delegate,
      Configuration configuration,
      RowType output,
      String tableName,
      int batchRows) {
    this(delegate, configuration, output, tableName, batchRows, null);
  }

  private NativeHudiSource(
      HoodieSource<RowData> delegate,
      Configuration configuration,
      RowType output,
      String tableName,
      int batchRows,
      String morSchema) {
    if (batchRows <= 0) throw new IllegalArgumentException("Hudi requires a positive batch size");
    this.delegate = delegate;
    this.configuration = new Configuration(configuration);
    this.output = output;
    this.tableName = tableName;
    this.batchRows = batchRows;
    this.morSchema = morSchema;
  }

  @Override
  public Boundedness getBoundedness() {
    return delegate.getBoundedness();
  }

  @Override
  public SourceReader<ArrowBatch, HoodieSourceSplit> createReader(SourceReaderContext context) {
    TaskOffHeapMemory.initialize(context.getConfiguration());
    TaskOffHeapMemory.registerMetrics(context.metricGroup());
    var pending = new HudiReadBatches();
    var nativeBatches = context.metricGroup().counter("nativeHudiBatches");
    var nativeRows = context.metricGroup().counter("nativeHudiRows");
    var scan = HoodieScanContext.builder().conf(configuration).limit(-1).build();
    return new HoodieSourceReader<ArrowBatch>(
        tableName,
        (record, target, split) -> {
          var batch = record.record();
          int count = batch.rowCount();
          pending.claim(batch);
          target.collect(batch);
          context.metricGroup().getIOMetricGroup().getNumRecordsInCounter().inc(count - 1L);
          split.updatePosition(record.fileOffset(), split.getConsumed() + count);
          nativeBatches.inc();
          nativeRows.inc(count);
        },
        scan,
        context,
        () ->
            new HudiSplitReader(
                configuration, output, batchRows, pending, morSchema, context.getConfiguration()),
        new HoodieSourceSplitComparator()) {
      @Override
      public void close() throws Exception {
        try (var owned = pending) {
          super.close();
        }
      }
    };
  }

  @Override
  public SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> createEnumerator(
      SplitEnumeratorContext<HoodieSourceSplit> context) throws Exception {
    return delegate.createEnumerator(context);
  }

  @Override
  public SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> restoreEnumerator(
      SplitEnumeratorContext<HoodieSourceSplit> context, HoodieSplitEnumeratorState state)
      throws Exception {
    return delegate.restoreEnumerator(context, state);
  }

  @Override
  public SimpleVersionedSerializer<HoodieSourceSplit> getSplitSerializer() {
    return delegate.getSplitSerializer();
  }

  @Override
  public SimpleVersionedSerializer<HoodieSplitEnumeratorState> getEnumeratorCheckpointSerializer() {
    return delegate.getEnumeratorCheckpointSerializer();
  }
}
