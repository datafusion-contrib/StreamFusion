package tech.streamfusion.odps;

import flink.connector.odps.com.aliyun.odps.Column;
import flink.connector.odps.com.aliyun.odps.tunnel.hasher.TypeHasher;
import flink.connector.odps.com.aliyun.odps.type.TypeInfo;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.api.common.functions.Partitioner;
import org.apache.flink.odps.sink.shuffle.AssignmentSource;
import org.apache.flink.odps.sink.shuffle.PartitionBucketAssignment;
import org.apache.flink.odps.sink.shuffle.PartitionBucketAssignmentEvent;
import org.apache.flink.odps.sink.shuffle.PartitionBucketAssignmentRegistry;
import org.apache.flink.odps.sink.shuffle.PartitionBucketKey;
import org.apache.flink.odps.sink.shuffle.PartitionBucketShuffleCoordinatorProvider;
import org.apache.flink.odps.sink.shuffle.PartitionBucketStatistics;
import org.apache.flink.odps.sink.shuffle.PartitionBucketStatisticsEvent;
import org.apache.flink.odps.sink.shuffle.RegistryAssignmentSource;
import org.apache.flink.odps.sink.shuffle.StaticHashAssignmentSource;
import org.apache.flink.odps.util.RowDataToOdpsConverters;
import org.apache.flink.runtime.io.network.api.writer.SubtaskStateMapper;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.coordination.OperatorEventGateway;
import org.apache.flink.runtime.plugable.SerializationDelegate;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.CoordinatedOperatorFactory;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.arrow.TimestampAccessor;
import tech.streamfusion.compat.FlinkStreamOperator;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ColumnarRecordMetrics;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.NativeSourceRecord;

/** Sends each primary-key mutation to the stock partition/bucket destination as an Arrow batch. */
public final class OdpsBucketRouter extends FlinkStreamOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private static final long serialVersionUID = 1L;
  private static final int PARTITION_COMPARISON_MISSES = 8;
  private static final int PARTITION_COMPARISON_INTERVAL = 32;

  private final int[] keyPositions;
  private final TypeInfo[] keyTypes;
  private final LogicalType[] logicalTypes;
  private final int[] partitionPositions;
  private final List<String> dynamicPartitions;
  private final String staticPrefix;
  private final String defaultPartition;
  private final int buckets;
  private final int writers;
  private final boolean bucketOnly;
  private final RowDataToOdpsConverters.RowDataToOdpsPrimaryKeyFieldConverter[] converters;
  private AssignmentSource assignment = new StaticHashAssignmentSource();
  private String assignmentId;
  private transient OperatorEventGateway coordinator;
  private transient PartitionBucketStatistics statistics;
  private transient PartitionBucketAssignment pending;
  private transient long lastCheckpoint;
  private transient int[] fixedPartitionRoutes;

  public OdpsBucketRouter(
      RowType schema,
      List<Column> columns,
      List<String> keys,
      List<String> partitions,
      Map<String, String> staticPartition,
      String defaultPartition,
      int buckets,
      int writers,
      boolean bucketOnly) {
    var names = schema.getFieldNames();
    keyPositions = keys.stream().mapToInt(names::indexOf).toArray();
    keyTypes =
        keys.stream()
            .map(
                name ->
                    columns.stream()
                        .filter(column -> name.equals(column.getName()))
                        .findFirst()
                        .orElseThrow()
                        .getTypeInfo())
            .toArray(TypeInfo[]::new);
    logicalTypes =
        keys.stream()
            .map(name -> schema.getTypeAt(names.indexOf(name)))
            .toArray(LogicalType[]::new);
    dynamicPartitions = new ArrayList<>();
    var fixed = new ArrayList<String>();
    for (String name : partitions) {
      if (staticPartition.containsKey(name)) fixed.add(name + "=" + staticPartition.get(name));
      else dynamicPartitions.add(name);
    }
    partitionPositions = dynamicPartitions.stream().mapToInt(names::indexOf).toArray();
    staticPrefix = String.join("/", fixed);
    this.defaultPartition = defaultPartition;
    this.buckets = buckets;
    this.writers = writers;
    this.bucketOnly = bucketOnly;
    converters =
        Arrays.stream(logicalTypes)
            .map(RowDataToOdpsConverters::createKeyConverter)
            .toArray(RowDataToOdpsConverters.RowDataToOdpsPrimaryKeyFieldConverter[]::new);
  }

  public StreamOperatorFactory<ArrowBatch> factory(boolean dynamic, int upstreamParallelism) {
    return dynamic
        ? new CoordinatedFactory(this, upstreamParallelism)
        : SimpleOperatorFactory.of(this);
  }

  @Override
  public void open() throws Exception {
    super.open();
    NativeAllocator.initializeFor(this);
    if (coordinator != null) {
      PartitionBucketAssignmentRegistry.getInstance().register(assignmentId);
      statistics = new PartitionBucketStatistics(getRuntimeContext().getIndexOfThisSubtask());
    }
  }

  @Override
  public void close() throws Exception {
    try {
      if (statistics != null) PartitionBucketAssignmentRegistry.getInstance().release(assignmentId);
    } finally {
      super.close();
    }
  }

  @Override
  public void snapshotState(StateSnapshotContext context) throws Exception {
    super.snapshotState(context);
    if (coordinator == null) return;
    lastCheckpoint = context.getCheckpointId();
    if (pending != null && pending.getValidFromCheckpointId() <= lastCheckpoint) {
      PartitionBucketAssignmentRegistry.getInstance().updateAssignment(assignmentId, pending);
      pending = null;
    }
    if (!statistics.getBucketCounts().isEmpty()) {
      coordinator.sendEventToCoordinator(new PartitionBucketStatisticsEvent(statistics));
      statistics = new PartitionBucketStatistics(getRuntimeContext().getIndexOfThisSubtask());
    }
  }

  private void accept(PartitionBucketAssignment assignment) {
    long from = assignment.getValidFromCheckpointId();
    if (from == PartitionBucketAssignment.APPLY_IMMEDIATELY || from <= lastCheckpoint) {
      PartitionBucketAssignmentRegistry.getInstance().updateAssignment(assignmentId, assignment);
    } else if (pending == null || assignment.getVersion() > pending.getVersion()) {
      pending = assignment;
    }
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> element) {
    VectorSchemaRoot root = element.getValue().root();
    boolean forwarded = false;
    try {
      int rows = root.getRowCount();
      ColumnarRecordMetrics.countIngested(getMetricGroup(), rows);
      if (rows == 0) return;
      if (writers == 1) {
        forwarded = true;
        forward(element, root, 0);
        return;
      }
      Routing routing = destinations(root);
      if (routing.targets.size() == 1) {
        forwarded = true;
        forward(element, root, routing.targets.get(0));
      } else {
        OdpsArrowRoutes.split(
            root,
            routing.groups,
            (group, vectors) -> forward(element, vectors, routing.targets.get(group)));
      }
    } finally {
      if (!forwarded) root.close();
    }
  }

  private void forward(StreamRecord<ArrowBatch> element, VectorSchemaRoot root, int destination) {
    var batch = new ArrowBatch(root, destination);
    try {
      ColumnarRecordMetrics.forward(
          output, getMetricGroup(), element.copy(batch), root.getRowCount());
    } catch (Throwable failure) {
      try {
        new NativeSourceRecord(batch, 0, Long.MIN_VALUE).discardUnclaimed();
      } catch (RuntimeException | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  Routing destinations(VectorSchemaRoot root) {
    boolean fixedPartition =
        !bucketOnly
            && partitionPositions.length == 0
            && assignment instanceof StaticHashAssignmentSource;
    int[] fixedRoutes = fixedPartition ? fixedPartitionRoutes() : null;
    int[] result = new int[root.getRowCount()];
    var destinations = new ArrayList<Integer>();
    int[] groups = new int[writers];
    Arrays.fill(groups, -1);
    int[] hashes = new int[keyPositions.length];
    var timestamps = new TimestampAccessor[keyPositions.length];
    var keyVectors = new FieldVector[keyPositions.length];
    var partitions = new FieldVector[partitionPositions.length];
    for (int key = 0; key < keyPositions.length; key++) {
      FieldVector vector = root.getVector(keyPositions[key]);
      keyVectors[key] = scalarVector(vector);
      if (TimestampAccessor.isTimestamp(vector)) timestamps[key] = new TimestampAccessor(vector);
    }
    if (!bucketOnly) {
      for (int i = 0; i < partitionPositions.length; i++) {
        partitions[i] = scalarVector(root.getVector(partitionPositions[i]));
      }
    }
    String partitionName = staticPrefix;
    int nextPartitionComparison = 1;
    int consecutivePartitionChanges = 0;
    for (int row = 0; row < result.length; row++) {
      for (int key = 0; key < keyPositions.length; key++) {
        Object value = keyValue(keyVectors[key], row, logicalTypes[key], timestamps[key]);
        Object converted = converters[key].convert(keyTypes[key], value);
        hashes[key] =
            converted == null ? 0 : TypeHasher.hash(keyTypes[key].getOdpsType(), converted);
      }
      int bucket = TypeHasher.CombineHashVal(hashes) % buckets;
      int target;
      if (bucketOnly) {
        target = bucket % writers;
      } else if (fixedRoutes != null) {
        target = fixedRoutes[bucket];
      } else {
        boolean compare = row >= nextPartitionComparison;
        if (compare && OdpsTunnelPartitions.samePartition(partitions, row - 1, row)) {
          consecutivePartitionChanges = 0;
        } else {
          partitionName = partition(partitions, row);
          // Sample periodically once consecutive comparisons stop finding repeated partitions.
          if (compare && ++consecutivePartitionChanges >= PARTITION_COMPARISON_MISSES) {
            nextPartitionComparison = row + PARTITION_COMPARISON_INTERVAL;
          }
        }
        var key = new PartitionBucketKey(partitionName, bucket);
        if (statistics != null) statistics.increment(key, 1);
        target = assignment.route(key, writers);
      }
      if (groups[target] < 0) {
        groups[target] = destinations.size();
        destinations.add(target);
      }
      result[row] = groups[target];
    }
    return new Routing(result, destinations);
  }

  private int[] fixedPartitionRoutes() {
    if (fixedPartitionRoutes == null) {
      var routes = new int[buckets];
      for (int bucket = 0; bucket < routes.length; bucket++) {
        routes[bucket] = assignment.route(new PartitionBucketKey(staticPrefix, bucket), writers);
      }
      fixedPartitionRoutes = routes;
    }
    return fixedPartitionRoutes;
  }

  static final class Routing {
    final int[] groups;
    final List<Integer> targets;

    Routing(int[] groups, List<Integer> targets) {
      this.groups = groups;
      this.targets = targets;
    }
  }

  private String partition(FieldVector[] columns, int row) {
    if (partitionPositions.length == 0) return staticPrefix;
    var partition = new StringBuilder(staticPrefix);
    for (int i = 0; i < partitionPositions.length; i++) {
      FieldVector vector = columns[i];
      Object value =
          vector instanceof BaseVariableWidthVector && !vector.isNull(row)
              ? asString((BaseVariableWidthVector) vector, row)
              : vector.getObject(row);
      if (partition.length() > 0) partition.append('/');
      partition.append(dynamicPartitions.get(i)).append('=');
      String text = value == null ? "" : value.toString();
      partition.append(text.isEmpty() ? defaultPartition : text);
    }
    return partition.toString();
  }

  private static FieldVector scalarVector(FieldVector vector) {
    var string = OdpsArrowBuffers.stringVector(vector);
    return string != null ? string : vector;
  }

  private static String asString(BaseVariableWidthVector vector, int row) {
    return new String(OdpsArrowBuffers.stringBytes(vector, row), StandardCharsets.UTF_8);
  }

  private static Object keyValue(
      FieldVector vector, int row, LogicalType type, TimestampAccessor timestamps) {
    if (vector.isNull(row)) return null;
    if (timestamps != null) return timestamps.getTimestamp(row);
    if (type.is(LogicalTypeRoot.CHAR) || type.is(LogicalTypeRoot.VARCHAR)) {
      return asString((BaseVariableWidthVector) vector, row);
    }
    if (vector instanceof DateDayVector) return ((DateDayVector) vector).get(row);
    if (vector instanceof DecimalVector) {
      var decimal = (DecimalType) type;
      return DecimalData.fromBigDecimal(
          ((DecimalVector) vector).getObject(row), decimal.getPrecision(), decimal.getScale());
    }
    return vector.getObject(row);
  }

  /** Supplies Arrow statistics to the released connector's assignment coordinator. */
  private static final class CoordinatedFactory extends AbstractStreamOperatorFactory<ArrowBatch>
      implements OneInputStreamOperatorFactory<ArrowBatch, ArrowBatch>,
          CoordinatedOperatorFactory<ArrowBatch> {
    private final OdpsBucketRouter router;
    private final int upstreamParallelism;

    CoordinatedFactory(OdpsBucketRouter router, int upstreamParallelism) {
      this.router = router;
      this.upstreamParallelism = upstreamParallelism;
      setChainingStrategy(ChainingStrategy.HEAD);
      router.assignmentId = "streamfusion-maxcompute-" + java.util.UUID.randomUUID();
      router.assignment = new RegistryAssignmentSource(router.assignmentId);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends StreamOperator<ArrowBatch>> T createStreamOperator(
        StreamOperatorParameters<ArrowBatch> parameters) {
      var id = parameters.getStreamConfig().getOperatorID();
      var dispatcher = parameters.getOperatorEventDispatcher();
      router.coordinator = dispatcher.getOperatorEventGateway(id);
      dispatcher.registerEventHandler(
          id,
          event -> {
            if (event instanceof PartitionBucketAssignmentEvent) {
              router.accept(((PartitionBucketAssignmentEvent) event).getAssignment());
            }
          });
      router.setup(
          parameters.getContainingTask(), parameters.getStreamConfig(), parameters.getOutput());
      return (T) router;
    }

    @Override
    public OperatorCoordinator.Provider getCoordinatorProvider(String name, OperatorID id) {
      return new PartitionBucketShuffleCoordinatorProvider(id, upstreamParallelism, router.writers);
    }

    @Override
    public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader classLoader) {
      return OdpsBucketRouter.class;
    }
  }

  /** Stock partitionCustom sends the computed destination to the corresponding writer subtask. */
  /** Routes already partitioned Arrow batches and retains their original channels on restore. */
  public static final class SharedWriterDestination extends StreamPartitioner<ArrowBatch> {
    private static final long serialVersionUID = 1L;

    @Override
    public int selectChannel(SerializationDelegate<StreamRecord<ArrowBatch>> record) {
      return record.getInstance().getValue().keyGroup();
    }

    @Override
    public StreamPartitioner<ArrowBatch> copy() {
      return new SharedWriterDestination();
    }

    @Override
    public SubtaskStateMapper getUpstreamSubtaskStateMapper() {
      return SubtaskStateMapper.UNSUPPORTED;
    }

    @Override
    public SubtaskStateMapper getDownstreamSubtaskStateMapper() {
      // Reassigning captured destinations after rescaling would change mutation ordering.
      return SubtaskStateMapper.UNSUPPORTED;
    }

    @Override
    public boolean isPointwise() {
      return false;
    }

    @Override
    public String toString() {
      return "MAXCOMPUTE_BUCKET";
    }
  }

  public static final class Destination implements Partitioner<Integer> {
    private static final long serialVersionUID = 1L;

    @Override
    public int partition(Integer target, int parallelism) {
      return target;
    }
  }
}
