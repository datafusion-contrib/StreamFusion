package tech.streamfusion.operator;

import tech.streamfusion.planner.common.WindowAggregateKind;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.TimestampAccessor;
import tech.streamfusion.operator.window.stream.WindowTimeDomain;
import tech.streamfusion.state.RocksDBNativeStateSupport;

/**
 * Input-agnostic core of the native window operators: it owns the native aggregator handle and its
 * checkpointed state, fires on watermarks, and emits the closed windows — everything except how
 * input arrives. A row-fed subclass ({@link NativeWindowOperatorBase}) buffers {@link RowData}; a
 * columnar subclass feeds Arrow batches directly. Both share the handle lifecycle, state, and emit
 * paths here.
 *
 * <p>Window state lives natively and is snapshotted into operator state; a snapshot first flushes
 * any pending input so it reflects every record seen. The window bounds produced are local
 * wall-clock timestamps in the session zone, matching how the host renders event-time windows.
 */
public abstract class NativeWindowOperatorCore<OUT> extends AbstractNativeStatefulOperator<OUT> {
  private static final long serialVersionUID = -8327978377020572226L;

  private transient long canonicalInputWatermark;

  @Override
  public void initializeState(org.apache.flink.runtime.state.StateInitializationContext context)
      throws Exception {
    canonicalInputWatermark = Long.MIN_VALUE;
    super.initializeState(context);
  }

  @Override
  protected long canonicalWatermark() {
    return canonicalInputWatermark;
  }

  @Override
  protected void restoreCanonicalWatermark(long watermark) {
    canonicalInputWatermark = watermark;
  }

  public static final int KIND_RETRACT_SUM = WindowAggregateKind.RETRACT_SUM;
  public static final int KIND_RETRACT_COUNT = WindowAggregateKind.RETRACT_COUNT;
  public static final int KIND_LIVE_COUNT = WindowAggregateKind.LIVE_COUNT;
  public static final int KIND_HIDDEN_LIVE_COUNT = WindowAggregateKind.HIDDEN_LIVE_COUNT;
  public static final int KIND_COUNT_DISTINCT_WITH_COUNTS = WindowAggregateKind.COUNT_DISTINCT_WITH_COUNTS;

  protected static final int TIMESTAMP_PRECISION = 3;

  /**
   * Value-type codes matching the native side. Strings and timestamps carry extrema as well as
   * counts; dates, BOOLEAN and TIME also carry COUNT(DISTINCT) values.
   */
  protected static final int TYPE_BIGINT = 0;

  protected static final int TYPE_DOUBLE = 1;
  protected static final int TYPE_INT = 2;
  protected static final int TYPE_STRING = 3;
  protected static final int TYPE_SMALLINT = 4;
  protected static final int TYPE_TINYINT = 5;
  protected static final int TYPE_FLOAT = 6;

  /** Grouping-key BOOLEAN keeps its key code; value BOOLEAN uses VALUE_BOOLEAN. */
  protected static final int TYPE_BOOLEAN = 7;

  protected static final int TYPE_DATE = 8;
  protected static final int VALUE_TIME = 9;
  protected static final int VALUE_BOOLEAN = 10;
  protected static final int KEY_BINARY = 11;
  protected static final int KEY_MONTHS = 12;
  protected static final int KEY_MILLIS = 13;

  // Parameterized type codes pack precision/scale into the code so they thread through the existing
  // int[] without parallel arrays. Timestamp keys keep their milliseconds and fractional nanos (any
  // Flink
  // precision); decimal keys/values ride in an Arrow decimal vector of the given precision/scale.
  protected static final int TYPE_TIMESTAMP_BASE = 1000; // + precision (0..9)
  protected static final int TYPE_DECIMAL_BASE = 2000; // + precision * 100 + scale

  public static int decimalCode(int precision, int scale) {
    return TYPE_DECIMAL_BASE + precision * 100 + scale;
  }

  private static boolean isTimestamp(int code) {
    return code >= TYPE_TIMESTAMP_BASE && code < TYPE_DECIMAL_BASE;
  }

  private static int timestampPrecision(int code) {
    return code - TYPE_TIMESTAMP_BASE;
  }

  private static boolean isDecimal(int code) {
    return code >= TYPE_DECIMAL_BASE;
  }

  private static int decimalPrecision(int code) {
    return (code - TYPE_DECIMAL_BASE) / 100;
  }

  private static int decimalScale(int code) {
    return (code - TYPE_DECIMAL_BASE) % 100;
  }

  private static final long NANOS_PER_MILLI = 1_000_000L;

  /** Aggregate kind code for COUNT, whose partial is always a bigint regardless of value type. */
  protected static final int KIND_COUNT = WindowAggregateKind.COUNT;

  private static final int KIND_MIN = WindowAggregateKind.MIN;
  private static final int KIND_MAX = WindowAggregateKind.MAX;

  private final String timeZoneId;
  private long windowOffsetMillis;
  private boolean finalWindows;
  protected final long slideMillis;
  protected final int[] aggregateKinds;
  // One value-column type per aggregate (positionally matching aggregateKinds), so a window can
  // aggregate over different value columns.
  protected final int[] valueTypes;
  protected final long windowMillis;

  private transient ZoneId zone;
  private transient boolean fixedBoundaryOffset;
  private transient long fixedAssignmentOffsetMillis;
  private transient ZoneId regionalAssignmentZone;

  /**
   * Creates a core backed by raw Flink keyed state. The timestamp descriptors describe the logical
   * grouping key recursively, in BinaryRow field order.
   */
  protected NativeWindowOperatorCore(
      String stateName,
      long windowMillis,
      long slideMillis,
      int[] valueTypes,
      int[] aggregateKinds,
      String timeZoneId,
      int[] keyTimestampPrecisions,
      int maxParallelism) {
    super(stateName, keyTimestampPrecisions, maxParallelism);
    this.windowMillis = windowMillis;
    this.slideMillis = slideMillis;
    this.valueTypes = valueTypes;
    this.aggregateKinds = aggregateKinds;
    this.timeZoneId = timeZoneId;
  }

  /** Number of visible final aggregates, excluding an internal live-row count. */
  protected final int aggregateCount() {
    int size = aggregateKinds.length;
    return size > 0 && aggregateKinds[size - 1] == KIND_HIDDEN_LIVE_COUNT ? size - 1 : size;
  }

  /** Flushes any input buffered by the subclass into the native aggregator. */
  protected abstract void flushPending();

  /** Emits the windows the watermark has closed, fetched from the native aggregator. */
  protected abstract void emitClosedWindows(long watermark);

  /** Creates a fresh native aggregator handle. */
  @Override
  protected long createHandle() {
    return Native.createTumblingAggregator(
        windowMillis, slideMillis, valueTypes, aggregateKinds, memoryBudgetBytes());
  }

  /** Restores a native aggregator handle from a checkpoint snapshot. */
  protected long restoreHandle(byte[] snapshot) {
    return Native.restoreTumblingAggregator(
        windowMillis, slideMillis, valueTypes, aggregateKinds, snapshot, memoryBudgetBytes());
  }

  /**
   * Restores the fixed-window native state assigned to this task after a raw keyed-state rescale.
   */
  @Override
  protected long restoreRawHandle(byte[][] snapshots) {
    return Native.restoreTumblingAggregatorPartitions(
        windowMillis,
        slideMillis,
        false,
        valueTypes,
        aggregateKinds,
        snapshots,
        memoryBudgetBytes());
  }

  /** Returns every fixed-window raw key group from one native checkpoint pass. */
  @Override
  protected byte[][] snapshotRawPartitions() {
    return Native.snapshotTumblingAggregatorPartitions(
        handle, maxParallelism(), keyTimestampPrecisions());
  }

  /** Creates an aligned-window aggregator whose state lives directly in a Rust-owned RocksDB. */
  protected final long createRocksDBWindowAggregatorHandle(
      RocksDBNativeStateSupport rocksdb,
      boolean cumulative,
      int[] keyTypes,
      byte[][] restoredPartitions) {
    return Native.createRocksDBWindowAggregator(
        windowMillis,
        slideMillis,
        cumulative,
        valueTypes,
        aggregateKinds,
        keyTypes,
        keyTimestampPrecisions(),
        memoryBudgetBytes(),
        rocksdb.tableDirectory(),
        maxParallelism(),
        rocksdb.optionsJson(),
        rocksdb.sharedResourcesHandle(),
        rocksdb.sourceDirectories(),
        rocksdb.sourceSnapshotTokens(),
        rocksdb.keyGroupStart(),
        rocksdb.keyGroupEnd(),
        rocksdb.aligned(),
        restoredPartitions,
        restoredProcessingTimeTimerDeadline());
  }

  @Override
  protected String[] checkpointRocksDBHandle(String snapshotDirectory) {
    return directRocksDBState()
        ? Native.checkpointRocksDBWindowAggregator(
            handle, processingTimeTimerDeadlineForSnapshot(), snapshotDirectory)
        : super.checkpointRocksDBHandle(snapshotDirectory);
  }

  @Override
  protected long rocksdbTimerDeadline() {
    return Native.rocksdbWindowAggregatorTimerDeadline(handle);
  }

  @Override
  protected byte[][] snapshotCanonicalPartitions() {
    return directRocksDBState()
        ? Native.snapshotRocksDBWindowAggregatorPartitions(
            handle, maxParallelism(), keyTimestampPrecisions())
        : snapshotRawPartitions();
  }

  /** Folds an exported batch into the native aggregator. */
  protected void updateHandle(long arrayAddress, long schemaAddress) {
    if (directRocksDBState()) {
      Native.pushRocksDBWindowAggregator(handle, arrayAddress, schemaAddress);
    } else {
      Native.updateTumblingAggregator(handle, arrayAddress, schemaAddress);
    }
  }

  /** Fetches the windows the watermark has closed from the native aggregator. */
  protected void flushHandle(long watermark, long arrayAddress, long schemaAddress) {
    watermark = WindowTimeDomain.closeThreshold(watermark, 0);
    if (directRocksDBState()) {
      Native.flushRocksDBWindowAggregator(handle, watermark, arrayAddress, schemaAddress);
    } else {
      Native.flushTumblingAggregator(handle, watermark, arrayAddress, schemaAddress);
    }
  }

  /** Serializes the native aggregator's open state for a checkpoint. */
  protected byte[] snapshotHandle() {
    return Native.snapshotTumblingAggregator(handle);
  }

  /** Releases the native aggregator handle. */
  @Override
  protected java.util.function.LongConsumer memoryStateCopier() {
    final long source = handle;
    return target -> Native.copyWindowAggregatorCanonicalMemoryState(source, target);
  }

  @Override
  protected void closeHandle() {
    closeCapturedHandle(handle, directRocksDBState());
  }

  @Override
  protected void closeCapturedHandle(long handle, boolean persistent) {
    if (persistent) {
      Native.closeRocksDBWindowAggregator(handle);
    } else {
      Native.closeTumblingAggregator(handle);
    }
  }

  /** The native aggregator's tracked state footprint in bytes (zero when unaccounted). */
  @Override
  protected long stateBytesHandle() {
    return directRocksDBState()
        ? Native.rocksdbWindowAggregatorStateBytes(handle)
        : Native.tumblingAggregatorStateBytes(handle);
  }

  // Every window operator can arm a processing-time timer (the proctime modes do; the event-time
  // ones write the frame with no deadline), so the family shares one raw payload layout.
  @Override
  protected boolean carriesProcessingTimeTimer() {
    return true;
  }

  /**
   * A snapshot must reflect every record seen, so pending input is folded in before it is taken.
   */
  @Override
  protected void beforeSnapshotState() {
    flushPending();
  }

  @Override
  protected void configureCapturedHandle(long captured, boolean persistent) {
    if (!usesAlignedWindowAssignment()) return;
    Native.setFixedWindowFinalWindows(captured, finalWindows);
    Native.setFixedWindowOffset(captured, windowOffsetMillis);
    var configured = ZoneId.of(timeZoneId);
    if (configured.getRules().isFixedOffset()) {
      Native.setFixedWindowAssignmentOffset(captured, WindowTimeDomain.offsetMillis(timeZoneId));
    } else if (permitsRegionalCalendar()) {
      Native.setFixedWindowCalendar(captured, new WindowCalendar(timeZoneId));
    }
  }

  @Override
  protected void configureStateHandle() {
    super.configureStateHandle();
    if (usesAlignedWindowAssignment()) Native.setFixedWindowFinalWindows(handle, finalWindows);
    if (usesAlignedWindowAssignment()) Native.setFixedWindowOffset(handle, windowOffsetMillis);
    zone = ZoneId.of(timeZoneId);
    fixedBoundaryOffset = zone.getRules().isFixedOffset();
    if (fixedBoundaryOffset) {
      fixedAssignmentOffsetMillis = WindowTimeDomain.offsetMillis(timeZoneId);
      if (usesAlignedWindowAssignment()) {
        Native.setFixedWindowAssignmentOffset(handle, fixedAssignmentOffsetMillis);
      }
    } else if (usesAlignedWindowAssignment() && permitsRegionalCalendar()) {
      regionalAssignmentZone = zone;
      Native.setFixedWindowCalendar(handle, new WindowCalendar(timeZoneId));
    }
  }

  protected boolean usesAlignedWindowAssignment() {
    return true;
  }

  protected boolean permitsRegionalCalendar() {
    return true;
  }

  protected long assignmentTimestampMillis(long epochMillis) {
    return regionalAssignmentZone == null
        ? epochMillis
        : org.apache.flink.table.runtime.util.TimeWindowUtil.toUtcTimestampMills(
            epochMillis, regionalAssignmentZone);
  }

  protected boolean usesLocalWindowBounds() {
    return regionalAssignmentZone != null;
  }

  protected final ZoneId windowShiftZone() {
    return zone;
  }

  protected final long fixedGridStart(long epochMillis, long gridMillis) {
    return WindowTimeDomain.gridStart(
        epochMillis,
        gridMillis,
        Math.subtractExact(fixedAssignmentOffsetMillis, windowOffsetMillis));
  }

  public final void setWindowOffsetMillis(long offsetMillis) {
    if (handle != 0) throw new IllegalStateException("Window offset must be bound before opening");
    windowOffsetMillis = offsetMillis;
  }

  public final void setFinalWindows() {
    if (handle != 0)
      throw new IllegalStateException("Window mode must be bound before initialization");
    finalWindows = true;
  }

  public final boolean isFinalWindow() {
    return finalWindows;
  }

  @Override
  public void processWatermark(Watermark mark) throws Exception {
    if (hasStockStateContract() && mark.getTimestamp() < canonicalInputWatermark)
      mark = new Watermark(canonicalInputWatermark);
    flushBeforeWatermark(mark.getTimestamp());
    canonicalInputWatermark = mark.getTimestamp();
    if (isEventTimeWindow()) {
      emitClosedWindows(mark.getTimestamp());
    }
    publishStateBytes();
    super.processWatermark(mark);
  }

  protected void flushBeforeWatermark(long watermark) {
    flushPending();
  }

  protected boolean isEventTimeWindow() {
    return true;
  }

  /** Window start (epoch millis) rendered as a session-zone local timestamp, as the host does. */
  protected final LocalDateTime toLocal(long epochMillis) {
    return Instant.ofEpochMilli(epochMillis).atZone(zone).toLocalDateTime();
  }

  /**
   * Inverse of the window-boundary local rendering (see {@code fillLocalTimestamps}): an upstream
   * window operator emits its boundaries as the session-zone wall-clock stored as if UTC, so a
   * window-attached re-aggregation must undo that shift back to epoch millis before folding —
   * otherwise its own boundary rendering would double-shift them (the boundaries would then miss an
   * equi-join on the window bounds).
   */
  protected final long toEpochFromLocal(long localMillis) {
    if (fixedBoundaryOffset) return Math.subtractExact(localMillis, fixedAssignmentOffsetMillis);
    return Instant.ofEpochMilli(localMillis)
        .atZone(ZoneOffset.UTC)
        .toLocalDateTime()
        .atZone(zone)
        .toInstant()
        .toEpochMilli();
  }

  /**
   * Folds raw rows (event-time column, value, optional key) into the native aggregator. Shared by
   * the single-phase and local operators, which both consume raw input.
   */
  protected final void updateRaw(
      List<RowData> rows, int timeColumn, int[] valueColumns, int[] keyColumns, int[] keyTypes) {
    BigIntVector ts = new BigIntVector("ts", allocator);
    FieldVector[] values = new FieldVector[valueColumns.length];
    FieldVector[] keys = new FieldVector[keyColumns.length];
    List<FieldVector> vectors = new ArrayList<>();
    vectors.add(ts);
    for (int a = 0; a < valueColumns.length; a++) {
      values[a] = newValueVector("value" + a, valueTypes[a]);
      vectors.add(values[a]);
    }
    for (int j = 0; j < keyColumns.length; j++) {
      keys[j] = newKeyVector("key" + j, keyTypes[j]);
      vectors.add(keys[j]);
    }
    try (VectorSchemaRoot root = new VectorSchemaRoot(vectors);
        ArrowArray array = ArrowArray.allocateNew(allocator);
        ArrowSchema schema = ArrowSchema.allocateNew(allocator)) {
      for (int i = 0; i < rows.size(); i++) {
        RowData row = rows.get(i);
        ts.setSafe(i, row.getTimestamp(timeColumn, TIMESTAMP_PRECISION).getMillisecond());
        for (int a = 0; a < valueColumns.length; a++) {
          if (valueColumns[a] < 0) {
            ((BigIntVector) values[a]).setSafe(i, 1L); // COUNT(*): a non-null constant counts rows
          } else {
            setValue(values[a], i, row, valueColumns[a], valueTypes[a]);
          }
        }
        for (int j = 0; j < keyColumns.length; j++) {
          setKey(keys[j], i, row, keyColumns[j], keyTypes[j]);
        }
      }
      root.setRowCount(rows.size());
      Data.exportVectorSchemaRoot(allocator, root, dictionaries, array, schema);
      updateHandle(array.memoryAddress(), schema.memoryAddress());
    }
  }

  /**
   * Folds an Arrow batch into the native aggregator, reading the event-time, value, and key columns
   * positionally — the columnar analog of {@link #updateRaw}. The time column arrives as
   * component-pair timestamps (how the row→Arrow transpose encodes them) and is reduced to the
   * epoch millis the native aggregator expects.
   */
  protected final void updateColumnar(
      VectorSchemaRoot in, int timeColumn, int[] valueColumns, int[] keyColumns, int[] keyTypes) {
    updateColumnar(in, timeColumn, valueColumns, null, keyColumns, keyTypes);
  }

  protected final void updateColumnar(
      VectorSchemaRoot in,
      int timeColumn,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] keyTypes) {
    updateColumnarInternal(in, timeColumn, 0L, valueColumns, filterColumns, keyColumns, keyTypes);
  }

  /**
   * Proctime variant of {@link #updateColumnar}: every row's window-assignment time is the
   * operator's current processing time {@code nowMillis} (read once per batch by the caller), not a
   * row column — matching Flink's processing-time window assigner, which uses the clock rather than
   * a row value.
   */
  protected final void updateColumnarProctime(
      VectorSchemaRoot in, long nowMillis, int[] valueColumns, int[] keyColumns, int[] keyTypes) {
    updateColumnarProctime(in, nowMillis, valueColumns, null, keyColumns, keyTypes);
  }

  protected final void updateColumnarProctime(
      VectorSchemaRoot in,
      long nowMillis,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] keyTypes) {
    updateColumnarInternal(in, -1, nowMillis, valueColumns, filterColumns, keyColumns, keyTypes);
  }

  /**
   * Window-attached variant of {@link #updateColumnar}: the input rows already carry their window
   * as {@code windowStartColumn}/{@code windowEndColumn} (timestamp components, as the transpose
   * encodes them) rather than a rowtime to slice — an upstream window aggregate's output
   * re-aggregated per window (Nexmark q5). Emits an Arrow batch with the canonical {@code
   * window_start}/{@code window_end} (epoch millis), {@code value{i}}, and {@code key{j}} columns
   * the native window-attached fold reads.
   */
  protected final void updateColumnarAttached(
      VectorSchemaRoot in,
      int windowStartColumn,
      int windowEndColumn,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] keyTypes,
      boolean finalPhase) {
    int rows = in.getRowCount();
    BigIntVector windowStart = new BigIntVector("window_start", allocator);
    BigIntVector windowEnd = new BigIntVector("window_end", allocator);
    FieldVector[] values = new FieldVector[valueColumns.length];
    FieldVector[] srcValues = new FieldVector[valueColumns.length];
    BitVector[] filters = new BitVector[valueColumns.length];
    boolean[] sharedValues = new boolean[valueColumns.length];
    FieldVector[] keys = new FieldVector[keyColumns.length];
    List<FieldVector> vectors = new ArrayList<>();
    vectors.add(windowStart);
    vectors.add(windowEnd);
    for (int a = 0; a < valueColumns.length; a++) {
      values[a] = newValueVector("value" + a, valueTypes[a]);
      srcValues[a] = valueColumns[a] < 0 ? null : in.getFieldVectors().get(valueColumns[a]);
      if (filterColumns != null && filterColumns[a] >= 0) {
        filters[a] = (BitVector) in.getVector(filterColumns[a]);
      }
      sharedValues[a] = filters[a] == null &&
          values[a] instanceof BigIntVector
              && srcValues[a] instanceof BigIntVector
              && srcValues[a].getAllocator().getRoot() == allocator.getRoot();
      vectors.add(values[a]);
    }
    for (int j = 0; j < keyColumns.length; j++) {
      keys[j] = newKeyVector("key" + j, keyTypes[j]);
      vectors.add(keys[j]);
    }
    TinyIntVector sourceKinds = (TinyIntVector) in.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
    TinyIntVector changes =
        sourceKinds == null
            ? null
            : new TinyIntVector(RowDataArrowConverter.ROW_KIND_COLUMN, allocator);
    if (changes != null) vectors.add(changes);
    TimestampAccessor srcStart = new TimestampAccessor(in.getVector(windowStartColumn));
    TimestampAccessor srcEnd = new TimestampAccessor(in.getVector(windowEndColumn));
    try (VectorSchemaRoot root = new VectorSchemaRoot(vectors);
        ArrowArray array = ArrowArray.allocateNew(allocator);
        ArrowSchema schema = ArrowSchema.allocateNew(allocator)) {
      for (int a = 0; a < valueColumns.length; a++) {
        if (sharedValues[a]) srcValues[a].makeTransferPair(values[a]).splitAndTransfer(0, rows);
      }
      for (int i = 0; i < rows; i++) {
        // The upstream boundaries are session-zone wall-clock (see toEpochFromLocal); fold on epoch
        // millis so this aggregate's own boundary rendering shifts them exactly once, not twice.
        windowStart.setSafe(
            i,
            usesLocalWindowBounds()
                ? srcStart.getMillis(i)
                : toEpochFromLocal(srcStart.getMillis(i)));
        windowEnd.setSafe(
            i,
            usesLocalWindowBounds() ? srcEnd.getMillis(i) : toEpochFromLocal(srcEnd.getMillis(i)));
        if (changes != null) changes.setSafe(i, sourceKinds.get(i));
        for (int a = 0; a < valueColumns.length; a++) {
          if (sharedValues[a]) continue;
          if (filters[a] != null && (filters[a].isNull(i) || filters[a].get(i) == 0)) {
            values[a].setNull(i);
          } else if (valueColumns[a] < 0) {
            ((BigIntVector) values[a]).setSafe(i, 1L); // COUNT(*): a non-null constant counts rows
          } else {
            copyValue(values[a], i, srcValues[a], valueTypes[a]);
          }
        }
        for (int j = 0; j < keyColumns.length; j++) {
          setKeyFromVector(keys[j], i, in.getFieldVectors().get(keyColumns[j]), keyTypes[j]);
        }
      }
      root.setRowCount(rows);
      Data.exportVectorSchemaRoot(allocator, root, dictionaries, array, schema);
      if (finalPhase) {
        Native.updateAttachedFinalWindowAggregator(
            handle, array.memoryAddress(), schema.memoryAddress());
      } else {
        Native.updateAttachedTumblingAggregator(
            handle, array.memoryAddress(), schema.memoryAddress());
      }
    }
  }

  private void updateColumnarInternal(
      VectorSchemaRoot in,
      int timeColumn,
      long proctimeMillis,
      int[] valueColumns,
      int[] filterColumns,
      int[] keyColumns,
      int[] keyTypes) {
    boolean proctime = timeColumn < 0;
    TimestampAccessor srcTs = proctime ? null : new TimestampAccessor(in.getVector(timeColumn));
    int rows = in.getRowCount();
    BigIntVector ts = new BigIntVector("ts", allocator);
    FieldVector[] values = new FieldVector[valueColumns.length];
    FieldVector[] srcValues = new FieldVector[valueColumns.length];
    boolean[] countValues = new boolean[valueColumns.length];
    TimestampAccessor[] timestampSources = new TimestampAccessor[valueColumns.length];
    TimestampAccessor[] timestampTargets = new TimestampAccessor[valueColumns.length];
    boolean[] sharedValues = new boolean[valueColumns.length];
    BitVector[] filters = new BitVector[valueColumns.length];
    FieldVector[] keys = new FieldVector[keyColumns.length];
    List<FieldVector> vectors = new ArrayList<>();
    vectors.add(ts);
    for (int a = 0; a < valueColumns.length; a++) {
      countValues[a] = aggregateKinds[a] == KIND_COUNT || aggregateKinds[a] == KIND_RETRACT_COUNT;
      if (countValues[a]) {
        values[a] = new BigIntVector("value" + a, allocator);
      } else if (isTimestamp(valueTypes[a])
          && timestampPrecision(valueTypes[a]) <= 3
          && (aggregateKinds[a] == KIND_MIN || aggregateKinds[a] == KIND_MAX)) {
        values[a] = new TimeStampMilliVector("value" + a, allocator);
      } else {
        values[a] = newValueVector("value" + a, valueTypes[a]);
      }
      srcValues[a] = valueColumns[a] < 0 ? null : in.getFieldVectors().get(valueColumns[a]);
      if (filterColumns != null && filterColumns[a] >= 0) {
        filters[a] = (BitVector) in.getVector(filterColumns[a]);
      }
      if (!countValues[a] && srcValues[a] != null && isTimestamp(valueTypes[a])) {
        timestampSources[a] = new TimestampAccessor(srcValues[a]);
        timestampTargets[a] = new TimestampAccessor(values[a]);
        // Arrow can retain a view only within one root allocator; external roots need a copy.
        if ((aggregateKinds[a] == KIND_MIN || aggregateKinds[a] == KIND_MAX)
            && timestampPrecision(valueTypes[a]) > 3
            && filters[a] == null
            && srcValues[a].getAllocator().getRoot() == allocator.getRoot()
            && TimestampAccessor.isComponentTimestamp(srcValues[a].getField())) {
          sharedValues[a] = true;
        }
      }
      vectors.add(values[a]);
    }
    for (int j = 0; j < keyColumns.length; j++) {
      keys[j] = newKeyVector("key" + j, keyTypes[j]);
      vectors.add(keys[j]);
    }
    TinyIntVector sourceKinds = (TinyIntVector) in.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
    TinyIntVector changes =
        sourceKinds == null
            ? null
            : new TinyIntVector(RowDataArrowConverter.ROW_KIND_COLUMN, allocator);
    if (changes != null) vectors.add(changes);
    try (VectorSchemaRoot root = new VectorSchemaRoot(vectors);
        ArrowArray array = ArrowArray.allocateNew(allocator);
        ArrowSchema schema = ArrowSchema.allocateNew(allocator)) {
      for (int a = 0; a < valueColumns.length; a++) {
        if (sharedValues[a]) {
          srcValues[a].makeTransferPair(values[a]).splitAndTransfer(0, rows);
        }
      }
      for (int i = 0; i < rows; i++) {
        ts.setSafe(i, assignmentTimestampMillis(proctime ? proctimeMillis : srcTs.getMillis(i)));
        if (changes != null) changes.setSafe(i, sourceKinds.get(i));
        for (int a = 0; a < valueColumns.length; a++) {
          if (sharedValues[a]) continue;
          // Preserve every change for window liveness; FILTER masks only this aggregate.
          if (filters[a] != null && (filters[a].isNull(i) || filters[a].get(i) == 0)) {
            values[a].setNull(i);
          } else if (valueColumns[a] < 0) {
            ((BigIntVector) values[a]).setSafe(i, 1L); // COUNT(*): a non-null constant counts rows
          } else if (countValues[a]) {
            if (srcValues[a].isNull(i)) values[a].setNull(i);
            else ((BigIntVector) values[a]).setSafe(i, 1L);
          } else if (timestampSources[a] != null) {
            if (timestampSources[a].isNull(i)) {
              timestampTargets[a].set(i, null);
            } else if (timestampPrecision(valueTypes[a]) <= 3) {
              timestampTargets[a].setMillis(i, timestampSources[a].getMillis(i));
            } else {
              timestampTargets[a].set(i, timestampSources[a].getTimestamp(i));
            }
          } else {
            copyValue(values[a], i, srcValues[a], valueTypes[a]);
          }
        }
        for (int j = 0; j < keyColumns.length; j++) {
          setKeyFromVector(keys[j], i, in.getFieldVectors().get(keyColumns[j]), keyTypes[j]);
        }
      }
      root.setRowCount(rows);
      Data.exportVectorSchemaRoot(allocator, root, dictionaries, array, schema);
      updateHandle(array.memoryAddress(), schema.memoryAddress());
    }
  }

  /** Creates the Arrow vector carrying a value column, matching the native value-type code. */
  private FieldVector newValueVector(String name, int valueType) {
    if (isTimestamp(valueType)) {
      return TimestampAccessor.field(name, true).createVector(allocator);
    }
    if (isDecimal(valueType)) {
      return new DecimalVector(
          name, allocator, decimalPrecision(valueType), decimalScale(valueType));
    }
    switch (valueType) {
      case VALUE_BOOLEAN:
        return new BitVector(name, allocator);
      case VALUE_TIME:
        return new TimeMilliVector(name, allocator);
      case TYPE_STRING:
        return new VarCharVector(name, allocator);
      case TYPE_DATE:
        return new DateDayVector(name, allocator);
      case TYPE_DOUBLE:
        return new Float8Vector(name, allocator);
      case TYPE_INT:
        return new IntVector(name, allocator);
      case TYPE_SMALLINT:
        return new SmallIntVector(name, allocator);
      case TYPE_TINYINT:
        return new TinyIntVector(name, allocator);
      case TYPE_FLOAT:
        return new Float4Vector(name, allocator);
      default:
        return new BigIntVector(name, allocator);
    }
  }

  /** Copies row {@code i}'s value from the input row into the value vector. */
  private void setValue(FieldVector value, int i, RowData row, int column, int valueType) {
    if (row.isNullAt(column)) {
      value.setNull(i);
      return;
    }
    if (isTimestamp(valueType)) {
      setTimestampValue(
          value, i, row.getTimestamp(column, timestampPrecision(valueType)), valueType);
      return;
    }
    if (isDecimal(valueType)) {
      ((DecimalVector) value)
          .setSafe(
              i,
              row.getDecimal(column, decimalPrecision(valueType), decimalScale(valueType))
                  .toBigDecimal());
      return;
    }
    switch (valueType) {
      case VALUE_BOOLEAN:
        ((BitVector) value).setSafe(i, row.getBoolean(column) ? 1 : 0);
        break;
      case VALUE_TIME:
        ((TimeMilliVector) value).setSafe(i, row.getInt(column));
        break;
      case TYPE_STRING:
        ((VarCharVector) value).setSafe(i, row.getString(column).toBytes());
        break;
      case TYPE_DATE:
        ((DateDayVector) value).setSafe(i, row.getInt(column));
        break;
      case TYPE_DOUBLE:
        ((Float8Vector) value).setSafe(i, row.getDouble(column));
        break;
      case TYPE_INT:
        ((IntVector) value).setSafe(i, row.getInt(column));
        break;
      case TYPE_SMALLINT:
        ((SmallIntVector) value).setSafe(i, row.getShort(column));
        break;
      case TYPE_TINYINT:
        ((TinyIntVector) value).setSafe(i, row.getByte(column));
        break;
      case TYPE_FLOAT:
        ((Float4Vector) value).setSafe(i, row.getFloat(column));
        break;
      default:
        ((BigIntVector) value).setSafe(i, row.getLong(column));
    }
  }

  /** Copies row {@code i}'s value from a source Arrow vector into the value vector. */
  private void copyValue(FieldVector value, int i, FieldVector source, int valueType) {
    if (source.isNull(i)) {
      value.setNull(i);
      return;
    }
    if (isTimestamp(valueType)) {
      setTimestampValue(value, i, new TimestampAccessor(source).getTimestamp(i), valueType);
      return;
    }
    if (isDecimal(valueType)) {
      ((DecimalVector) value).setSafe(i, ((DecimalVector) source).getObject(i));
      return;
    }
    switch (valueType) {
      case VALUE_BOOLEAN:
        ((BitVector) value).setSafe(i, ((BitVector) source).get(i));
        break;
      case VALUE_TIME:
        ((TimeMilliVector) value).setSafe(i, ((TimeMilliVector) source).get(i));
        break;
      case TYPE_STRING:
        ((VarCharVector) value).setSafe(i, stringBytes(source, i));
        break;
      case TYPE_DATE:
        ((DateDayVector) value).setSafe(i, ((DateDayVector) source).get(i));
        break;
      case TYPE_DOUBLE:
        ((Float8Vector) value).setSafe(i, ((Float8Vector) source).get(i));
        break;
      case TYPE_INT:
        ((IntVector) value).setSafe(i, ((IntVector) source).get(i));
        break;
      case TYPE_SMALLINT:
        ((SmallIntVector) value).setSafe(i, ((SmallIntVector) source).get(i));
        break;
      case TYPE_TINYINT:
        ((TinyIntVector) value).setSafe(i, ((TinyIntVector) source).get(i));
        break;
      case TYPE_FLOAT:
        ((Float4Vector) value).setSafe(i, ((Float4Vector) source).get(i));
        break;
      default:
        ((BigIntVector) value).setSafe(i, ((BigIntVector) source).get(i));
    }
  }

  private static void setTimestampValue(
      FieldVector vector, int row, TimestampData timestamp, int valueType) {
    // Flink's distinct key serializer stores compact timestamps as milliseconds, even when
    // the incoming internal value still carries a fraction left by an identity cast.
    if (timestampPrecision(valueType) <= 3) {
      timestamp = TimestampData.fromEpochMillis(timestamp.getMillisecond());
    }
    TimestampAccessor.set(vector, row, timestamp);
  }

  /** Copies row {@code i}'s key into the selected stock or legacy native carriage type. */
  private static void setKeyFromVector(FieldVector target, int i, FieldVector source, int keyType) {
    if (source.isNull(i)) {
      target.setNull(i);
      return;
    }
    if (isTimestamp(keyType)) {
      TimestampAccessor.set(target, i, new TimestampAccessor(source).getTimestamp(i));
      return;
    }
    if (isDecimal(keyType)) {
      ((DecimalVector) target).setSafe(i, ((DecimalVector) source).getObject(i));
      return;
    }
    switch (keyType) {
      case TYPE_FLOAT:
        ((Float4Vector) target).setSafe(i, ((Float4Vector) source).get(i));
        break;
      case TYPE_DOUBLE:
        ((Float8Vector) target).setSafe(i, ((Float8Vector) source).get(i));
        break;
      case TYPE_TINYINT:
        ((TinyIntVector) target).setSafe(i, ((TinyIntVector) source).get(i));
        break;
      case TYPE_SMALLINT:
        ((SmallIntVector) target).setSafe(i, ((SmallIntVector) source).get(i));
        break;
      case VALUE_TIME:
        ((TimeMilliVector) target).setSafe(i, ((TimeMilliVector) source).get(i));
        break;
      case KEY_MONTHS:
        ((IntVector) target).setSafe(i, ((IntVector) source).get(i));
        break;
      case KEY_BINARY:
        ((VarBinaryVector) target).setSafe(i, stringBytes(source, i));
        break;
      case TYPE_STRING:
        ((VarCharVector) target).setSafe(i, stringBytes(source, i));
        break;
      case TYPE_BOOLEAN:
        ((BitVector) target).setSafe(i, ((BitVector) source).get(i));
        break;
      case TYPE_DATE:
        ((DateDayVector) target).setSafe(i, ((DateDayVector) source).get(i));
        break;
      default:
        long value =
            keyType == TYPE_INT ? ((IntVector) source).get(i) : ((BigIntVector) source).get(i);
        if (target instanceof IntVector) ((IntVector) target).setSafe(i, (int) value);
        else ((BigIntVector) target).setSafe(i, value);
    }
  }

  private static byte[] stringBytes(FieldVector source, int row) {
    // Group keys use Flink's serialized bytes, even when a projection retains a Java cache.
    FieldVector bytes = tech.streamfusion.arrow.ByteStringTransport.bytes(source);
    return bytes instanceof VarBinaryVector
        ? ((VarBinaryVector) bytes).get(row)
        : ((VarCharVector) bytes).get(row);
  }

  /**
   * The grouping-key type codes for an aggregate's first {@code keyCount} output columns (the keys
   * lead the row in the host's order). Legacy native INT keys widen to int64; stock-bound INT keys
   * retain int32. The code records the type to read on input and emit on output.
   */
  public static int[] keyTypes(RowType outputType, int keyCount, int[] byteStringKeys) {
    int[] types = keyTypes(outputType, keyCount);
    for (int column : byteStringKeys) types[column] = KEY_BINARY;
    return types;
  }

  public static int[] keyTypes(RowType outputType, int keyCount) {
    int[] types = new int[keyCount];
    for (int j = 0; j < keyCount; j++) {
      LogicalType type = outputType.getTypeAt(j);
      switch (type.getTypeRoot()) {
        case FLOAT:
          types[j] = TYPE_FLOAT;
          break;
        case DOUBLE:
          types[j] = TYPE_DOUBLE;
          break;
        case TINYINT:
          types[j] = TYPE_TINYINT;
          break;
        case SMALLINT:
          types[j] = TYPE_SMALLINT;
          break;
        case TIME_WITHOUT_TIME_ZONE:
          types[j] = VALUE_TIME;
          break;
        case BINARY:
        case VARBINARY:
          types[j] = KEY_BINARY;
          break;
        case INTERVAL_YEAR_MONTH:
          types[j] = KEY_MONTHS;
          break;
        case INTERVAL_DAY_TIME:
          types[j] = KEY_MILLIS;
          break;
        case INTEGER:
          types[j] = TYPE_INT;
          break;
        case VARCHAR:
        case CHAR:
          types[j] = TYPE_STRING;
          break;
        case BOOLEAN:
          types[j] = TYPE_BOOLEAN;
          break;
        case DATE:
          types[j] = TYPE_DATE;
          break;
        case TIMESTAMP_WITHOUT_TIME_ZONE:
        case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
          types[j] = TYPE_TIMESTAMP_BASE + LogicalTypeChecks.getPrecision(type);
          break;
        case DECIMAL:
          types[j] =
              decimalCode(LogicalTypeChecks.getPrecision(type), LogicalTypeChecks.getScale(type));
          break;
        default:
          types[j] = TYPE_BIGINT;
      }
    }
    return types;
  }

  /**
   * Creates a key vector, retaining stock INT width while preserving legacy native INT widening.
   */
  protected final FieldVector newKeyVector(String name, int keyType) {
    if (keyType == TYPE_INT
        && (hasStockStateContract()
            || (keyTimestampPrecisions().length > 0
                && keyTimestampPrecisions()[0] == Native.STOCK_KEY_PROJECTION))) {
      return new IntVector(name, allocator);
    }
    if (isTimestamp(keyType)) {
      return TimestampAccessor.field(name, true).createVector(allocator);
    }
    if (isDecimal(keyType)) {
      return new DecimalVector(name, allocator, decimalPrecision(keyType), decimalScale(keyType));
    }
    switch (keyType) {
      case TYPE_FLOAT:
        return new Float4Vector(name, allocator);
      case TYPE_DOUBLE:
        return new Float8Vector(name, allocator);
      case TYPE_TINYINT:
        return new TinyIntVector(name, allocator);
      case TYPE_SMALLINT:
        return new SmallIntVector(name, allocator);
      case VALUE_TIME:
        return new TimeMilliVector(name, allocator);
      case KEY_MONTHS:
        return new IntVector(name, allocator);
      case KEY_BINARY:
        return new VarBinaryVector(name, allocator);
      case TYPE_STRING:
        return new VarCharVector(name, allocator);
      case TYPE_BOOLEAN:
        return new BitVector(name, allocator);
      case TYPE_DATE:
        return new DateDayVector(name, allocator);
      default:
        return new BigIntVector(name, allocator);
    }
  }

  /** Copies row {@code i}'s key into the selected stock or legacy native carriage type. */
  protected static void setKey(FieldVector vector, int i, RowData row, int column, int keyType) {
    if (row.isNullAt(column)) {
      vector.setNull(i);
      return;
    }
    if (isTimestamp(keyType)) {
      TimestampData t = row.getTimestamp(column, timestampPrecision(keyType));
      TimestampAccessor.set(vector, i, t);
      return;
    }
    if (isDecimal(keyType)) {
      ((DecimalVector) vector)
          .setSafe(
              i,
              row.getDecimal(column, decimalPrecision(keyType), decimalScale(keyType))
                  .toBigDecimal());
      return;
    }
    switch (keyType) {
      case TYPE_FLOAT:
        ((Float4Vector) vector).setSafe(i, row.getFloat(column));
        break;
      case TYPE_DOUBLE:
        ((Float8Vector) vector).setSafe(i, row.getDouble(column));
        break;
      case TYPE_TINYINT:
        ((TinyIntVector) vector).setSafe(i, row.getByte(column));
        break;
      case TYPE_SMALLINT:
        ((SmallIntVector) vector).setSafe(i, row.getShort(column));
        break;
      case VALUE_TIME:
        ((TimeMilliVector) vector).setSafe(i, row.getInt(column));
        break;
      case KEY_MONTHS:
        ((IntVector) vector).setSafe(i, row.getInt(column));
        break;
      case KEY_BINARY:
        ((VarBinaryVector) vector).setSafe(i, row.getBinary(column));
        break;
      case TYPE_STRING:
        ((VarCharVector) vector).setSafe(i, row.getString(column).toBytes());
        break;
      case TYPE_BOOLEAN:
        ((BitVector) vector).setSafe(i, row.getBoolean(column) ? 1 : 0);
        break;
      case TYPE_DATE:
        // Flink stores DATE as the epoch-day int; carry it in a Date32 (day) vector.
        ((DateDayVector) vector).setSafe(i, row.getInt(column));
        break;
      default:
        if (vector instanceof IntVector) ((IntVector) vector).setSafe(i, row.getInt(column));
        else
          ((BigIntVector) vector)
              .setSafe(i, keyType == TYPE_INT ? row.getInt(column) : row.getLong(column));
    }
  }

  /** Boxes a native-produced key cell back to the emitted column's internal type. */
  protected static Object boxKey(FieldVector vector, int i, int keyType) {
    if (vector.isNull(i)) {
      return null;
    }
    if (isTimestamp(keyType)) {
      if (TimestampAccessor.isTimestamp(vector))
        return new TimestampAccessor(vector).getTimestamp(i);
      long nanos = ((BigIntVector) vector).get(i);
      return TimestampData.fromEpochMillis(
          Math.floorDiv(nanos, NANOS_PER_MILLI), (int) Math.floorMod(nanos, NANOS_PER_MILLI));
    }
    if (isDecimal(keyType)) {
      return DecimalData.fromBigDecimal(
          ((DecimalVector) vector).getObject(i), decimalPrecision(keyType), decimalScale(keyType));
    }
    switch (keyType) {
      case TYPE_FLOAT:
        return ((Float4Vector) vector).get(i);
      case TYPE_DOUBLE:
        return ((Float8Vector) vector).get(i);
      case TYPE_TINYINT:
        return ((TinyIntVector) vector).get(i);
      case TYPE_SMALLINT:
        return ((SmallIntVector) vector).get(i);
      case VALUE_TIME:
        return ((TimeMilliVector) vector).get(i);
      case KEY_MONTHS:
        return ((IntVector) vector).get(i);
      case KEY_BINARY:
        return ((VarBinaryVector) vector).get(i);
      case TYPE_STRING:
        return StringData.fromBytes(((VarCharVector) vector).get(i));
      case TYPE_BOOLEAN:
        return ((BitVector) vector).get(i) != 0;
      case TYPE_DATE:
        return ((DateDayVector) vector).get(i);
      default:
        long value =
            vector instanceof IntVector
                ? ((IntVector) vector).get(i)
                : ((BigIntVector) vector).get(i);
        if (keyType == TYPE_INT) {
          return (int) value; // separate return: a ternary would promote both arms to long
        }
        return value;
    }
  }

  /** Reads a result/partial cell, boxing by the vector's type so RowData gets the column's type. */
  protected static Object readScalar(FieldVector vector, int row) {
    if (vector.isNull(row)) {
      return null;
    }
    if (vector instanceof Float8Vector) {
      return ((Float8Vector) vector).get(row);
    }
    if (vector instanceof Float4Vector) {
      return ((Float4Vector) vector).get(row);
    }
    if (vector instanceof IntVector) {
      return ((IntVector) vector).get(row);
    }
    if (vector instanceof SmallIntVector) {
      return ((SmallIntVector) vector).get(row);
    }
    if (vector instanceof TinyIntVector) {
      return ((TinyIntVector) vector).get(row);
    }
    if (vector instanceof DecimalVector) {
      DecimalVector decimal = (DecimalVector) vector;
      return DecimalData.fromBigDecimal(
          decimal.getObject(row), decimal.getPrecision(), decimal.getScale());
    }
    return ((BigIntVector) vector).get(row);
  }
}
