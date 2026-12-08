package tech.streamfusion.planner.stream;

import flink.connector.odps.com.aliyun.odps.Column;
import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.odps.sink.common.OdpsWriteOperatorFactory.OdpsWriteOperatorFactoryBuilder;
import org.apache.flink.odps.sink.common.OdpsWriteOptions;
import org.apache.flink.odps.sink.common.WriteOperationType;
import org.apache.flink.odps.sink.utils.Pipelines;
import org.apache.flink.odps.table.OdpsDynamicTableSink;
import org.apache.flink.odps.table.OdpsOptions;
import org.apache.flink.odps.table.OdpsTablePath;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.odps.util.OdpsTableUtil;
import org.apache.flink.odps.util.OdpsUtils;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.abilities.sink.PartitioningSpec;
import org.apache.flink.table.planner.plan.metadata.FlinkRelMetadataQuery;
import org.apache.flink.table.planner.plan.nodes.calcite.Sink;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;
import org.apache.flink.table.planner.plan.utils.UpsertKeyUtil;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.compat.FlinkCompat;
import tech.streamfusion.maxcompute.MaxComputeArrowSink;
import tech.streamfusion.maxcompute.MaxComputeBucketRouter;
import tech.streamfusion.maxcompute.MaxComputeTransactionalUpsertSink;
import tech.streamfusion.maxcompute.MaxComputeTransactionalUpsertSink.Sharing;
import tech.streamfusion.maxcompute.MaxComputeTunnelArrowWriter;
import tech.streamfusion.maxcompute.MaxComputeTunnelPartitions;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.NativeConstraintEnforcer;
import tech.streamfusion.operator.NativeDropNullConstraintEnforcer;
import tech.streamfusion.operator.MaxComputeLengthEnforcer;
import tech.streamfusion.operator.OrderedKeyGroupReassembler;
import tech.streamfusion.operator.SplitByKeyGroupOperator;
import tech.streamfusion.planner.ColumnarKeyGroupPartitioner;
import tech.streamfusion.planner.FlinkKeyGroupUtils;

final class MaxComputeSinkPlan {
  final RowType type;
  final boolean acceptsUpdates;
  private final org.apache.flink.api.connector.sink2.Sink<ArrowBatch> writer;
  private final OdpsWriteOperatorFactoryBuilder tunnel;
  private final Integer parallelism;
  private final Route route;
  private final MaxComputeTunnelPartitions groupedUpsert;
  private final String[] requiredFields;
  private final boolean dropNulls;
  private final boolean constrainLength;
  private final Materializer materializer;

  private MaxComputeSinkPlan(
      RowType type,
      boolean acceptsUpdates,
      org.apache.flink.api.connector.sink2.Sink<ArrowBatch> writer,
      OdpsWriteOperatorFactoryBuilder tunnel,
      Integer parallelism,
      Route route,
      MaxComputeTunnelPartitions groupedUpsert,
      String[] requiredFields,
      boolean dropNulls,
      boolean constrainLength,
      Materializer materializer) {
    this.type = type;
    this.acceptsUpdates = acceptsUpdates;
    this.writer = writer;
    this.tunnel = tunnel;
    this.parallelism = parallelism;
    this.route = route;
    this.groupedUpsert = groupedUpsert;
    this.requiredFields = requiredFields;
    this.dropNulls = dropNulls;
    this.constrainLength = constrainLength;
    this.materializer = materializer;
  }

  boolean enforcesLength() {
    return constrainLength;
  }

  boolean usesTunnel() {
    return tunnel != null;
  }

  boolean usesCheckpointedStorage() {
    return writer instanceof MaxComputeTransactionalUpsertSink;
  }

  boolean usesSharedBatch() {
    return writer instanceof MaxComputeTransactionalUpsertSink
        && ((MaxComputeTransactionalUpsertSink) writer).usesSharedBatch();
  }

  boolean acceptsUnsortedBatchPartitions(BatchPhysicalSink node) {
    if (tunnel == null && !(writer instanceof MaxComputeArrowSink) && !usesCheckpointedStorage()) {
      return false;
    }
    try {
      // Flink clears this flag when the SQL input already has a collation.
      return Boolean.TRUE.equals(field((OdpsDynamicTableSink) node.tableSink(), "dynamicGrouping"));
    } catch (ReflectiveOperationException incompatible) {
      return false;
    }
  }

  boolean usesSharedSessions() {
    return writer instanceof MaxComputeTransactionalUpsertSink
        && ((MaxComputeTransactionalUpsertSink) writer).usesSharedSessions();
  }

  boolean fileCached() {
    return (tunnel != null && tunnel.isFileCached())
        || (writer instanceof MaxComputeTransactionalUpsertSink
            && ((MaxComputeTransactionalUpsertSink) writer).fileCached());
  }

  boolean materializes() {
    return materializer != null;
  }

  static MaxComputeSinkPlan capture(Sink node) {
    return capture(node, null);
  }

  static MaxComputeSinkPlan capture(
      Sink node, StreamPhysicalSink materializedSink) {
    if (node.tableSink().getClass() != OdpsDynamicTableSink.class) return null;
    RowType type =
        (RowType)
            node.contextResolvedTable()
                .getResolvedSchema()
                .toPhysicalRowDataType()
                .getLogicalType();
    if (!MaxComputePlannerExtension.supportsLayout(type)) {
      throw new IllegalArgumentException("Unsupported MaxCompute sink Arrow layout");
    }
    var tableConfig = ShortcutUtils.unwrapTableConfig(node);
    boolean dropNulls =
        tableConfig.get(ExecutionConfigOptions.TABLE_EXEC_SINK_NOT_NULL_ENFORCER)
            == ExecutionConfigOptions.NotNullEnforcer.DROP;
    boolean constrainLength =
        tableConfig.get(ExecutionConfigOptions.TABLE_EXEC_SINK_TYPE_LENGTH_ENFORCER)
                == ExecutionConfigOptions.TypeLengthEnforcer.TRIM_PAD
            && MaxComputeLengthEnforcer.required(type);
    String constraint = SinkConstraintGate.fallbackReason(node, true, true, constrainLength);
    if (constraint != null) throw new IllegalArgumentException(constraint);
    var requiredFields = new String[type.getFieldCount()];
    for (int i = 0; i < type.getFieldCount(); i++) {
      if (!type.getTypeAt(i).isNullable()
          && node.getInput().getRowType().getFieldList().get(i).getType().isNullable()) {
        requiredFields[i] = type.getFieldNames().get(i);
      }
    }
    var sink = (OdpsDynamicTableSink) node.tableSink().copy();
    for (var ability : FlinkCompat.sinkAbilities(node)) {
      if (!(ability instanceof PartitioningSpec)) {
        throw new IllegalArgumentException("Unsupported MaxCompute sink ability");
      }
      ability.apply(sink);
    }
    try {
      var options = new Configuration((Configuration) field(sink, "flinkConf"));
      var operation = (WriteOperationType) field(sink, "writeOperationType");
      boolean coordinated = options.get(OdpsOptions.SINK_COORDINATOR_ENABLE);
      if ((operation != WriteOperationType.INSERT && operation != WriteOperationType.UPSERT)
          || (boolean) field(sink, "overwrite")) {
        throw new IllegalArgumentException("MaxCompute write requires the full-row Storage writer");
      }
      // The Tunnel INSERT writer does not use the partial-column upsert settings.
      if (options.get(OdpsOptions.UPSERT_PARTIAL_COLUMN_ENABLE)
          && (!coordinated || operation == WriteOperationType.UPSERT)) {
        throw new IllegalArgumentException("MaxCompute partial-column writes require the stock writer");
      }

      var connection = (OdpsConf) field(sink, "odpsConf");
      var path = (OdpsTablePath) field(sink, "identifier");
      var table =
          OdpsUtils.getOdps(connection)
              .tables()
              .get(path.getProjectName(), path.getSchemaName(), path.getTableName());
      var schema = table.getSchema();
      @SuppressWarnings("unchecked")
      var partitions = (List<String>) field(sink, "partitionKeys");
      var actualPartitions =
          schema.getPartitionColumns().stream()
              .map(Column::getName)
              .collect(java.util.stream.Collectors.toList());
      if (!actualPartitions.equals(partitions)) {
        throw new IllegalArgumentException(
            "MaxCompute sink partition schema differs from the SQL table");
      }
      @SuppressWarnings("unchecked")
      var staticPartition =
          new LinkedHashMap<>((LinkedHashMap<String, String>) field(sink, "staticPartitionSpec"));
      if (staticPartition.isEmpty()) {
        options
            .getOptional(OdpsOptions.SINK_PARTITION)
            .filter(partition -> !partition.isBlank())
            .ifPresent(
                partition ->
                    staticPartition.putAll(
                        OdpsUtils.getPartitionSpecKVMap(new PartitionSpec(partition))));
      }
      OdpsUtils.validatePartitionSpec(staticPartition, partitions);
      Set<String> dynamicPartitions =
          partitions.stream()
              .filter(name -> !staticPartition.containsKey(name))
              .collect(java.util.stream.Collectors.toSet());
      boolean supportedPartitions = dynamicPartitions.stream().allMatch(
          name -> type.getTypeAt(type.getFieldIndex(name)).isAnyOf(
              LogicalTypeRoot.TINYINT, LogicalTypeRoot.SMALLINT, LogicalTypeRoot.INTEGER,
              LogicalTypeRoot.BIGINT, LogicalTypeRoot.CHAR, LogicalTypeRoot.VARCHAR));
      String writePartition = OdpsUtils.generatePartition(staticPartition);
      var identifier =
          TableIdentifier.of(
              path.getProjectName(),
              path.getSchemaName() == null ? "default" : path.getSchemaName(),
              path.getTableName());
      if (coordinated) {
        if (options.get(OdpsOptions.SINK_GROUP_PARTITION) && dynamicPartitions.isEmpty()) {
          throw new IllegalArgumentException(
              "MaxCompute grouped writes require dynamic partitions");
        }
        var columns = new ArrayList<>(schema.getColumns());
        columns.addAll(schema.getPartitionColumns());
        var warehouseType = (RowType) OdpsTableUtil.toRowDataType(columns).getLogicalType();
        OdpsTableUtil.checkPartialSchema(type, warehouseType);
      }
      Integer parallelism = options.get(OdpsOptions.SINK_PARALLELISM);
      Materializer materializer =
          materializedSink == null ? null : Materializer.capture(materializedSink, type);
      if (coordinated && operation == WriteOperationType.UPSERT) {
        boolean dynamic = !dynamicPartitions.isEmpty();
        boolean groupPartitions = options.get(OdpsOptions.SINK_GROUP_PARTITION);
        boolean grouped = dynamic && groupPartitions;
        boolean singleWriter = Integer.valueOf(1).equals(parallelism);
        boolean share = !grouped && !singleWriter;
        Sharing sharing = Sharing.LOCAL;
        if (share) {
          sharing = node instanceof BatchPhysicalSink ? Sharing.BATCH : Sharing.STREAMING;
        }
        if (!checkpointedStorageOptions(options) || !supportedPartitions) {
          throw new IllegalArgumentException(
              "Unsupported checkpoint or partition configuration for MaxCompute Arrow upsert");
        }
        List<String> primary = table.getPrimaryKey();
        if (primary == null || primary.isEmpty()) {
          throw new IllegalArgumentException(
              "MaxCompute UPSERT requires a backing primary-key table");
        }
        var fields = type.getFieldNames();
        var bucketKeys = share ? table.getClusterInfo().getClusterCols() : List.<String>of();
        if (!fields.containsAll(primary)
            || !fields.containsAll(bucketKeys)
            || schema.getColumns().stream()
                .anyMatch(column -> !column.isNullable() && !fields.contains(column.getName()))) {
          throw new IllegalArgumentException(
              "MaxCompute Arrow UPSERT requires the warehouse keys and non-null columns");
        }
        var partitioning =
            dynamic
                ? new MaxComputeTunnelPartitions(
                    type, partitions, writePartition, options.get(OdpsOptions.PARTITION_DEFAULT_VALUE))
                : null;
        Route sharedRoute =
            sharing != Sharing.LOCAL
                ? new Route(
                    schema.getColumns(),
                    bucketKeys,
                    partitions,
                    staticPartition,
                    options.get(OdpsOptions.PARTITION_DEFAULT_VALUE),
                    (int) table.getClusterInfo().getBucketNum(),
                    true,
                    false)
                : null;
        return new MaxComputeSinkPlan(
            type,
            true,
            new MaxComputeTransactionalUpsertSink(
                connection, options, identifier, type, writePartition, partitioning, sharing),
            null,
            parallelism,
            sharedRoute,
            grouped ? partitioning : null,
            requiredFields,
            dropNulls,
            constrainLength,
            materializer);
      }
      if (coordinated) {
        // An explicit Arrow selection takes precedence over the legacy record buffer setting.
        boolean arrow =
            options
                .getOptional(OdpsOptions.INSERT_ARROW_WRITER_ENABLE)
                .orElseGet(
                    () -> options.get(OdpsOptions.INSERT_WRITER_BUFFER_SIZE)
                        .equals(OdpsOptions.INSERT_WRITER_BUFFER_SIZE.defaultValue()));
        if (operation != WriteOperationType.INSERT
            || options.get(OdpsOptions.INSERT_STREAMING_TUNNEL_ENABLE)
            || !arrow
            || !supportedPartitions) {
          throw new IllegalArgumentException(
              "MaxCompute coordinated write requires Tunnel Arrow INSERT with integer or string partitions");
        }
        // The released writer checks this setting when it opens timers and commits blocks.
        options.set(OdpsOptions.INSERT_ARROW_WRITER_ENABLE, true);
        var tunnel =
            new OdpsWriteOperatorFactoryBuilder(path.getProjectName(), path.getTableName())
                .setConf(options)
                .setOdpsConf(connection)
                .setSchemaName(path.getSchemaName())
                .setPartition(writePartition)
                .setTableSchema(schema)
                .setStandAlone(options.get(OdpsOptions.SINK_STANDALONE_ENABLE))
                .setFileCached(options.get(OdpsOptions.SINK_FILE_CACHED_ENABLE))
                .setGroupPartition(options.get(OdpsOptions.SINK_GROUP_PARTITION))
                .setDynamicPartition(!dynamicPartitions.isEmpty())
                .setRowType(type)
                .setWriteOptions(OdpsWriteOptions.builder().build());
        return new MaxComputeSinkPlan(
            type,
            false,
            null,
            tunnel,
            parallelism,
            null,
            null,
            requiredFields,
            dropNulls,
            constrainLength,
            null);
      }
      var primary = table.getPrimaryKey();
      boolean primaryKeyTable = primary != null && !primary.isEmpty();
      if (!supportedPartitions) {
        throw new IllegalArgumentException(
            "MaxCompute real-time writes require integer or string dynamic partitions");
      }
      if (operation == WriteOperationType.UPSERT && !primaryKeyTable) {
        throw new IllegalArgumentException(
            "MaxCompute UPSERT requires a backing primary-key table");
      }
      boolean bucketOnly = options.get(OdpsOptions.SINK_SHUFFLE_BUCKET_ONLY_ENABLE);
      boolean dynamicShuffle =
          !bucketOnly
              && !dynamicPartitions.isEmpty()
              && options.get(OdpsOptions.SINK_DYNAMIC_SHUFFLE_ENABLE);
      String defaultPartition = options.get(OdpsOptions.PARTITION_DEFAULT_VALUE);
      Route route =
          primaryKeyTable
              ? new Route(
                  schema.getColumns(),
                  primary,
                  partitions,
                  staticPartition,
                  defaultPartition,
                  (int) table.getClusterInfo().getBucketNum(),
                  bucketOnly,
                  dynamicShuffle)
              : null;
      return new MaxComputeSinkPlan(
          type,
          operation == WriteOperationType.UPSERT,
          new MaxComputeArrowSink(
              connection,
              options,
              identifier,
              primaryKeyTable ? null : writePartition,
              type,
              dynamicPartitions),
          null,
          parallelism,
          route,
          null,
          requiredFields,
          dropNulls,
          constrainLength,
          materializer);
    } catch (ReflectiveOperationException | ClassCastException | LinkageError incompatible) {
      throw new IllegalArgumentException("Incompatible MaxCompute sink API", incompatible);
    }
  }

  private static boolean checkpointedStorageOptions(Configuration options) {
    if (options.get(OdpsOptions.SINK_FILE_CACHED_ENABLE) && !supportsUpsertSpill(options)) {
      return false;
    }
    return List.of(
            OdpsOptions.UPSERT_WRITE_SLOT_NUM,
            OdpsOptions.UPSERT_WRITER_THREAD_NUM,
            OdpsOptions.UPSERT_WRITER_CONNECTION_LIMIT,
            OdpsOptions.UPSERT_WRITER_BUCKET_BUFFER_SIZE,
            OdpsOptions.UPSERT_WRITER_FLUSH_MAX_RETRIES,
            OdpsOptions.UPSERT_FLUSH_CONCURRENT,
            OdpsOptions.UPSERT_COMMIT_THREAD_NUM,
            OdpsOptions.UPSERT_COMMIT_TIMEOUT,
            OdpsOptions.UPSERT_NIO_THREAD_NUM,
            OdpsOptions.UPSERT_MAJOR_COMPACT_ENABLE,
            OdpsOptions.UPSERT_MAJOR_COMPACT_MIN_COMMITS)
        .stream()
        .allMatch(option -> java.util.Objects.equals(options.get(option), option.defaultValue()));
  }

  private static boolean supportsUpsertSpill(Configuration options) {
    long pageBytes = options.get(OdpsOptions.SINK_FILE_MEMORY_SEGMENT_SIZE).getBytes();
    return pageBytes >= org.apache.flink.runtime.memory.MemoryManager.MIN_PAGE_SIZE
        && pageBytes <= Integer.MAX_VALUE
        && (pageBytes & (pageBytes - 1)) == 0
        && options.get(OdpsOptions.SINK_FILE_CACHE_MEMORY).getBytes() >= pageBytes
        && options.get(OdpsOptions.SINK_FILE_ROLLING_MAX_SIZE).getBytes() > 0
        && options.get(OdpsOptions.SINK_THREAD_NUM) > 0
        && options.get(OdpsOptions.SINK_FILE_WRITER_MAX_RETRIES) >= 0;
  }

  Transformation<?> translate(
      PlannerBase planner, Transformation<ArrowBatch> input, String description) {
    return translate(planner, input, description, null);
  }

  Transformation<?> translate(
      PlannerBase planner,
      Transformation<ArrowBatch> input,
      String description,
      ExecNodeConfig config) {
    var environment = planner.getExecEnv();
    int writers = parallelism == null ? input.getParallelism() : parallelism;
    if (writers <= 0) writers = environment.getParallelism();
    if (java.util.Arrays.stream(requiredFields).anyMatch(java.util.Objects::nonNull)) {
      var enforcer =
          dropNulls
              ? new NativeDropNullConstraintEnforcer(requiredFields)
              : new NativeConstraintEnforcer(requiredFields);
      input =
          new OneInputTransformation<>(
              input,
              "MaxCompute NOT NULL enforcer",
              SimpleOperatorFactory.of(enforcer),
              ArrowBatchTypeInformation.INSTANCE,
              input.getParallelism(),
              false);
    }
    if (constrainLength) {
      input =
          new OneInputTransformation<>(
              input,
              "MaxCompute Arrow length enforcer",
              SimpleOperatorFactory.of(new MaxComputeLengthEnforcer(type)),
              ArrowBatchTypeInformation.INSTANCE,
              input.getParallelism(),
              false);
    }
    if (materializer != null) {
      input = materializer.apply(type, input, planner, config, writers, parallelism != null);
    }
    DataStream<ArrowBatch> stream = new DataStream<>(environment, input);
    if (route != null && writers > 1) {
      var router =
          new MaxComputeBucketRouter(
              type,
              route.columns,
              route.primary,
              route.partitions,
              route.staticPartition,
              route.defaultPartition,
              route.buckets,
              writers,
              route.bucketOnly);
      var routed =
          new OneInputTransformation<>(
              input,
              route.dynamic
                  ? "MaxCompute Arrow Dynamic Shuffle"
                  : "MaxCompute Arrow Partition/Bucket Router",
              router.factory(route.dynamic, input.getParallelism()),
              ArrowBatchTypeInformation.INSTANCE,
              input.getParallelism(),
              false);
      if (usesSharedSessions() && !usesSharedBatch()) {
        var partition = new PartitionTransformation<>(
            routed, new MaxComputeBucketRouter.SharedWriterDestination());
        stream = new DataStream<>(environment, partition);
      } else {
        stream = new DataStream<>(environment, routed)
            .partitionCustom(new MaxComputeBucketRouter.Destination(), ArrowBatch::keyGroup);
      }
    }
    var grouped = groupedUpsert;
    if (tunnel != null && tunnel.isGroupPartition() && tunnel.isDynamicPartition()) {
      grouped =
          new MaxComputeTunnelPartitions(
              type,
              tunnel.getDataSchema().getPartitionKeys(),
              tunnel.getPartition(),
              tunnel.getConf().get(OdpsOptions.PARTITION_DEFAULT_VALUE));
    }
    if (grouped != null && (tunnel != null || writers > 1)) {
      var partitioned =
          new OneInputTransformation<>(
              input,
              "MaxCompute Arrow Partition Router",
              SimpleOperatorFactory.of(new MaxComputeTunnelPartitions.Router(grouped, writers)),
              ArrowBatchTypeInformation.INSTANCE,
              input.getParallelism(),
              false);
      stream =
          new DataStream<>(environment, partitioned)
              .partitionCustom(new MaxComputeBucketRouter.Destination(), ArrowBatch::keyGroup);
    }
    if (tunnel != null) {
      var upload =
          new OneInputTransformation<>(
              stream.getTransformation(),
              tunnel.isFileCached() ? "NativeMaxComputeCachedTunnelWriter" : "NativeMaxComputeTunnelWriter",
              MaxComputeTunnelArrowWriter.factory(tunnel),
              TypeInformation.of(Object.class),
              writers,
              parallelism != null);
      var result =
          new DataStream<>(environment, upload)
              .addSink(Pipelines.DummySink0.INSTANCE)
              .setParallelism(1)
              .name("NativeMaxComputeSink")
              .getTransformation();
      result.setDescription(description);
      return result;
    }
    var result =
        usesSharedSessions()
            ? ((MaxComputeTransactionalUpsertSink) writer).attachShared(stream, writers)
            : stream.sinkTo(writer).name("NativeMaxComputeSink").setParallelism(writers).getTransformation();
    result.setDescription(description);
    return result;
  }

  private static final class Materializer {
    private final int[] keys;
    private final int[] inputUpsertKeys;

    private Materializer(int[] keys, int[] inputUpsertKeys) {
      this.keys = keys;
      this.inputUpsertKeys = inputUpsertKeys;
    }

    static Materializer capture(StreamPhysicalSink sink, RowType type) {
      var primary = sink.contextResolvedTable().getResolvedSchema().getPrimaryKey().orElseThrow();
      int[] keys = primary.getColumns().stream().mapToInt(type.getFieldNames()::indexOf).toArray();
      int[] inputUpsertKeys =
          UpsertKeyUtil.getSmallestKey(
              FlinkRelMetadataQuery.reuseOrCreate(sink.getCluster().getMetadataQuery())
                  .getUpsertKeys(sink.getInput()));
      return new Materializer(keys, inputUpsertKeys);
    }

    Transformation<ArrowBatch> apply(
        RowType type,
        Transformation<ArrowBatch> input,
        PlannerBase planner,
        ExecNodeConfig config,
        int writers,
        boolean configured) {
      var environment = planner.getExecEnv();
      int groups = FlinkKeyGroupUtils.maxParallelism(environment, writers);
      int[] descriptor = FlinkKeyGroupUtils.stockKeyDescriptor(type, keys);
      boolean recoverable = environment.getCheckpointConfig().isUnalignedCheckpointsEnabled();
      var split =
          new OneInputTransformation<>(
              input,
              "MaxCompute materializer key split",
              SimpleOperatorFactory.of(
                  new SplitByKeyGroupOperator(keys, descriptor, groups, recoverable)),
              ArrowBatchTypeInformation.INSTANCE,
              input.getParallelism(),
              false);
      var partition =
          new PartitionTransformation<>(
              split, new ColumnarKeyGroupPartitioner(groups, recoverable));
      partition.setParallelism(writers);
      partition.setMaxParallelism(groups);
      Transformation<ArrowBatch> routed = partition;
      if (recoverable) {
        routed =
            new OneInputTransformation<>(
                partition,
                "MaxCompute materializer key reassembly",
                SimpleOperatorFactory.of(new OrderedKeyGroupReassembler(groups)),
                ArrowBatchTypeInformation.INSTANCE,
                writers,
                configured);
        routed.setMaxParallelism(groups);
      }
      var operator =
          SinkMaterializerFactory.createCanonical(
              type,
              keys,
              descriptor,
              inputUpsertKeys,
              config.getStateRetentionTime(),
              groups,
              "LEGACY",
              config);
      var materialized =
          new OneInputTransformation<>(
              routed,
              "NativeSinkMaterializer",
              SimpleOperatorFactory.of(operator),
              ArrowBatchTypeInformation.INSTANCE,
              writers,
              configured);
      FlinkKeyGroupUtils.applyColumnarKeying(materialized, groups);
      return materialized;
    }
  }

  private static final class Route {
    final List<Column> columns;
    final List<String> primary;
    final List<String> partitions;
    final LinkedHashMap<String, String> staticPartition;
    final String defaultPartition;
    final int buckets;
    final boolean bucketOnly;
    final boolean dynamic;

    Route(
        List<Column> columns,
        List<String> primary,
        List<String> partitions,
        LinkedHashMap<String, String> staticPartition,
        String defaultPartition,
        int buckets,
        boolean bucketOnly,
        boolean dynamic) {
      this.columns = columns;
      this.primary = primary;
      this.partitions = partitions;
      this.staticPartition = staticPartition;
      this.defaultPartition = defaultPartition;
      this.buckets = buckets;
      this.bucketOnly = bucketOnly;
      this.dynamic = dynamic;
    }
  }

  private static Object field(OdpsDynamicTableSink owner, String name)
      throws ReflectiveOperationException {
    Field field = OdpsDynamicTableSink.class.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(owner);
  }
}
