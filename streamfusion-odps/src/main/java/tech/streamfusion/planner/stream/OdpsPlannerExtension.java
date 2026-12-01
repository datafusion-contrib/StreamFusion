package tech.streamfusion.planner.stream;

import flink.connector.odps.com.aliyun.odps.table.TableIdentifier;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import org.apache.calcite.rel.RelNode;
import org.apache.flink.api.common.eventtime.WatermarkAlignmentParams;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.odps.source.OdpsSourceBase;
import org.apache.flink.odps.source.OdpsSplitStrategy;
import org.apache.flink.odps.source.OdpsStartupMode;
import org.apache.flink.odps.table.OdpsDynamicTableSink;
import org.apache.flink.odps.table.OdpsDynamicTableSource;
import org.apache.flink.odps.table.OdpsOptions;
import org.apache.flink.odps.util.OdpsConf;
import org.apache.flink.odps.util.OdpsTypeUtil;
import org.apache.flink.odps.util.OdpsUtils;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSort;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalTableSourceScan;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalTableSourceScan;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.planner.plan.utils.ChangelogPlanUtils;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.odps.OdpsArrowSource;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.planner.NativeConfig;
import tech.streamfusion.planner.NativePlannerExtension;
import tech.streamfusion.planner.common.StreamPlanningContext;
import tech.streamfusion.planner.common.StreamRule;

/** Optional MaxCompute plans based on the released connector's SQL runtime providers. */
public final class OdpsPlannerExtension implements NativePlannerExtension {
  private static final boolean VERIFIED_CONNECTOR = verifiedConnector();

  private static final Set<LogicalTypeRoot> SCALAR_LAYOUTS =
      Set.of(
          LogicalTypeRoot.BOOLEAN,
          LogicalTypeRoot.TINYINT,
          LogicalTypeRoot.SMALLINT,
          LogicalTypeRoot.INTEGER,
          LogicalTypeRoot.BIGINT,
          LogicalTypeRoot.FLOAT,
          LogicalTypeRoot.DOUBLE,
          LogicalTypeRoot.CHAR,
          LogicalTypeRoot.VARCHAR);
  private static final Set<LogicalTypeRoot> SOURCE_LAYOUTS =
      Set.of(
          LogicalTypeRoot.VARBINARY,
          LogicalTypeRoot.BINARY,
          LogicalTypeRoot.DATE,
          LogicalTypeRoot.DECIMAL,
          LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE,
          LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE,
          LogicalTypeRoot.ARRAY,
          LogicalTypeRoot.MAP,
          LogicalTypeRoot.ROW);

  @Override
  public void addSubstitutions(List<StreamRule<?>> entries) {
    // Resolve the optional connector before the extension is registered.
    Class<?> source = OdpsDynamicTableSource.class;
    Class<?> sink = OdpsDynamicTableSink.class;
    entries.add(
        StreamRule.of(StreamPhysicalTableSourceScan.class, "odpsSource", this::streamSource)
            .matching(
                scan ->
                    sourceEnabled()
                        && isSource(scan.getTable().unwrap(TableSourceTable.class), source))
            .changelogSafe());
    entries.add(
        StreamRule.of(StreamPhysicalSink.class, "odpsSink", this::streamSink)
            .matching(node -> sinkEnabled() && node.tableSink().getClass() == sink)
            .changelogSafe());
  }

  @Override
  public BatchSink planBatchSink(BatchPhysicalSink sink, ReadableConfig config) {
    if (!sinkEnabled()) return null;
    try {
      var plan = OdpsSinkPlan.capture(sink);
      if (plan == null) return null;
      if (!plan.usesSharedBatch()) return plan::translate;
      return new BatchSink() {
        @Override
        public RelNode input(RelNode original) {
          return removePartitionSort(sink, original);
        }

        @Override
        public Transformation<?> translate(
            PlannerBase planner, Transformation<ArrowBatch> input, String description) {
          return plan.translate(planner, input, description);
        }
      };
    } catch (IllegalArgumentException incompatible) {
      return null;
    }
  }

  private static RelNode removePartitionSort(BatchPhysicalSink sink, RelNode input) {
    if (!(input instanceof BatchPhysicalSort)
        || !(sink.contextResolvedTable().getResolvedTable() instanceof ResolvedCatalogTable)) {
      return input;
    }
    var sort = (BatchPhysicalSort) input;
    if (sort.offset != null || sort.fetch != null) return input;
    var table = (ResolvedCatalogTable) sink.contextResolvedTable().getResolvedTable();
    var partitionKeys = table.getPartitionKeys();
    var fields = sort.getRowType().getFieldNames();
    // Flink adds a sort to group rows for the stock sink. The shared writer routes Arrow
    // batches itself. Ordering across partitions cannot affect the result of an upsert.
    if (sort.getCollation().getFieldCollations().stream()
        .allMatch(field -> partitionKeys.contains(fields.get(field.getFieldIndex())))) {
      return sort.getInput();
    }
    return input;
  }

  private org.apache.calcite.rel.RelNode streamSink(
      StreamPhysicalSink sink, StreamPlanningContext context) {
    try {
      var original = (StreamPhysicalSink) context.originalNode(sink);
      boolean insertOnly = ChangelogPlanUtils.inputInsertOnly(original);
      boolean materialize = sink.upsertMaterialize() && !insertOnly;
      if (materialize && context.keyedStateUnsupportedReason() != null) {
        context.decline(context.keyedStateUnsupportedReason());
        return null;
      }
      var plan = OdpsSinkPlan.capture(sink, materialize ? original : null);
      if (plan != null && !plan.acceptsUpdates && !insertOnly) {
        context.decline("MaxCompute append requires insert-only input");
        return null;
      }
      return plan == null
          ? null
          : new StreamPhysicalNativeOdpsSink(
              sink.getCluster(), sink.getTraitSet(), sink.getInput(), sink.getRowType(), plan);
    } catch (IllegalArgumentException incompatible) {
      context.decline(incompatible.getMessage());
      return null;
    }
  }

  @Override
  public BatchSource planBatchSource(BatchPhysicalTableSourceScan scan, ReadableConfig config) {
    var table = scan.getTable().unwrap(TableSourceTable.class);
    if (!sourceEnabled() || !isSource(table, OdpsDynamicTableSource.class)) return null;
    var type = FlinkTypeFactory$.MODULE$.toLogicalRowType(scan.getRowType());
    var source = source(table, type, null);
    if (source == null) return null;
    return (planner, input, output, rows) -> source.addTo(planner.getExecEnv(), "NativeOdpsSource");
  }

  private org.apache.calcite.rel.RelNode streamSource(
      StreamPhysicalTableSourceScan scan, StreamPlanningContext context) {
    var watermark = ScanWatermarkSpec.of(scan, true);
    if (watermark == ScanWatermarkSpec.UNSUPPORTED) {
      context.decline("Unsupported MaxCompute source watermark expression");
      return null;
    }
    var type = FlinkTypeFactory$.MODULE$.toLogicalRowType(scan.getRowType());
    var source = source(scan.getTable().unwrap(TableSourceTable.class), type, watermark);
    if (source == null) {
      context.decline("MaxCompute scan has no verified Arrow layout or source mode");
      return null;
    }
    return new StreamPhysicalNativeOdpsSource(
        scan.getCluster(), scan.getTraitSet(), scan.getRowType(), source);
  }

  private static OdpsArrowSource<?> source(
      TableSourceTable table, RowType type, ScanWatermarkSpec watermark) {
    if (type.getFieldCount() == 0
        || type.getChildren().stream().anyMatch(child -> !supportsSourceType(child))) {
      return null;
    }
    try {
      var copy = (OdpsDynamicTableSource) table.tableSource().copy();
      @SuppressWarnings("unchecked")
      var metadata = (List<String>) field(copy, "metadataKeys");
      if (metadata.stream()
          .anyMatch(key -> !key.equals("bucket_id") && !key.equals("bucket_time"))) {
        return null;
      }
      var options = new Configuration((Configuration) field(copy, "flinkConf"));
      var split = options.getOptional(OdpsOptions.SPLIT_STRATEGY).orElse(OdpsSplitStrategy.BYTE_SIZE);
      if (options.get(OdpsOptions.SCAN_MODE) == OdpsStartupMode.INCREMENTAL
          || options.get(OdpsOptions.SCAN_PARTITION_LATEST)
          || (split != OdpsSplitStrategy.BYTE_SIZE && split != OdpsSplitStrategy.ROW_OFFSET)) {
        return null;
      }
      WatermarkAlignmentParams alignment = null;
      if (watermark != null) {
        var strategy = (WatermarkStrategy<?>) field(copy, "watermarkStrategy");
        if (strategy == null) return null;
        var parameters = strategy.getAlignmentParameters();
        if (parameters.isEnabled()) alignment = parameters;
        copy.applyWatermark(null);
      }
      var connection = (OdpsConf) field(copy, "odpsConf");
      var wireOnly = selectRowCountWitness(copy, connection);
      if (wireOnly == null) return null;
      var provider = copy.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
      if (!(provider instanceof SourceProvider)) return null;
      var delegate = ((SourceProvider) provider).createSource();
      if (!(delegate instanceof OdpsSourceBase)
          || delegate.getBoundedness() != Boundedness.BOUNDED) return null;
      var limit = (Long) field(copy, "limit");
      return new OdpsArrowSource<>(
          (OdpsSourceBase<?>) delegate,
          connection,
          options,
          type,
          metadata,
          wireOnly,
          watermark == null ? -1 : watermark.rowtimeIndex,
          watermark == null ? null : watermark.expression,
          watermark == null ? 0 : watermark.idleTimeoutMillis,
          limit != null && limit >= 0 ? limit : null,
          watermark != null && watermark.emitOnEvent,
          alignment);
    } catch (ReflectiveOperationException | ClassCastException | LinkageError incompatible) {
      return null;
    }
  }

  /** The SDK interprets an empty data-column list as a request for all data columns. */
  private static Set<String> selectRowCountWitness(OdpsDynamicTableSource source, OdpsConf connection)
      throws ReflectiveOperationException {
    @SuppressWarnings("unchecked")
    var partitions = (List<String>) field(source, "partitionKeys");
    var selected = (TableSchema) field(source, "tableSchema");
    for (String name : selected.getFieldNames()) {
      if (!partitions.contains(name)) return Set.of();
    }
    var declared = (ResolvedSchema) field(source, "resolvedSchema");
    var candidates =
        declared.getColumns().stream()
            .filter(column -> column.isPhysical() && !partitions.contains(column.getName()))
            .collect(java.util.stream.Collectors.toList());
    Column witness =
        candidates.isEmpty()
            ? warehouseRowCountWitness(connection, (TableIdentifier) field(source, "identifier"))
            : candidates.stream()
                .filter(OdpsPlannerExtension::isFixedWidthWitness)
                .findFirst()
                .orElse(candidates.get(0));
    if (witness == null) return null;
    var schema =
        TableSchema.builder()
            .fields(selected.getFieldNames(), selected.getFieldDataTypes())
            .field(witness.getName(), witness.getDataType())
            .build();
    Field projected = OdpsDynamicTableSource.class.getDeclaredField("tableSchema");
    projected.setAccessible(true);
    projected.set(source, schema);
    return Set.of(witness.getName());
  }

  private static Column warehouseRowCountWitness(OdpsConf connection, TableIdentifier identifier) {
    Column first = null;
    for (var column : OdpsUtils.getTableSchema(connection, identifier).getColumns()) {
      Column witness;
      try {
        witness = Column.physical(column.getName(), OdpsTypeUtil.toFlinkType(column.getTypeInfo()));
      } catch (IllegalArgumentException | UnsupportedOperationException unsupported) {
        continue;
      }
      if (isFixedWidthWitness(witness)) return witness;
      if (first == null) first = witness;
    }
    return first;
  }

  private static boolean isFixedWidthWitness(Column column) {
    return column
        .getDataType()
        .getLogicalType()
        .isAnyOf(
            LogicalTypeRoot.BOOLEAN,
            LogicalTypeRoot.TINYINT,
            LogicalTypeRoot.SMALLINT,
            LogicalTypeRoot.INTEGER,
            LogicalTypeRoot.BIGINT,
            LogicalTypeRoot.FLOAT,
            LogicalTypeRoot.DOUBLE);
  }

  private static boolean isSource(TableSourceTable table, Class<?> type) {
    return table != null && table.tableSource().getClass() == type;
  }

  private static boolean supportsSourceType(org.apache.flink.table.types.logical.LogicalType type) {
    return (SCALAR_LAYOUTS.contains(type.getTypeRoot())
            || SOURCE_LAYOUTS.contains(type.getTypeRoot()))
        && type.getChildren().stream().allMatch(OdpsPlannerExtension::supportsSourceType);
  }

  static boolean supportsLayout(RowType type) {
    return type.getFieldCount() != 0
        && type.getChildren().stream().allMatch(OdpsPlannerExtension::supportsSourceType);
  }

  private static boolean sourceEnabled() {
    return enabled() && NativeConfig.operatorEnabled("odpsSource");
  }

  private static boolean sinkEnabled() {
    return enabled() && NativeConfig.operatorEnabled("odpsSink");
  }

  private static boolean enabled() {
    return VERIFIED_CONNECTOR
        && Boolean.parseBoolean(System.getProperty("streamfusion.odps.enabled", "true"));
  }

  private static boolean verifiedConnector() {
    try (var resource =
        OdpsDynamicTableSource.class.getResourceAsStream(
            "/META-INF/maven/com.aliyun.odps/flink-connector-maxcompute/pom.properties")) {
      if (resource == null) return false;
      var properties = new Properties();
      properties.load(resource);
      return "1.0.0-1.17".equals(properties.getProperty("version"));
    } catch (IOException unavailable) {
      return false;
    }
  }

  private static Object field(OdpsDynamicTableSource owner, String name)
      throws ReflectiveOperationException {
    Field field = OdpsDynamicTableSource.class.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(owner);
  }
}
