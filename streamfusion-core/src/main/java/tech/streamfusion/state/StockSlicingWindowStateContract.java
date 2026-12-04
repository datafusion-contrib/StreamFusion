package tech.streamfusion.state;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.flink.api.common.state.OperatorStateStore;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.runtime.state.KeyGroupedInternalPriorityQueue;
import org.apache.flink.streaming.api.operators.TimerHeapInternalTimer;
import org.apache.flink.streaming.api.operators.TimerSerializer;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.util.TimeWindowUtil;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.ByteStringTransport;
import tech.streamfusion.operator.NativeAllocator;

/** Released TVF/legacy fixed-window accumulators, timers and their watermark lifecycle. */
public final class StockSlicingWindowStateContract implements StockStateContract {
  private static final long serialVersionUID = 1L;
  private static final String STATE = "window-aggs";
  private static final String EVENTS = "_timer_state/event_window-timers";
  private static final String PROCESSING = "_timer_state/processing_window-timers";
  private final TypeSerializer<RowData> keys;
  private final RowType keyType;
  private final RowType accumulators;
  private final RowType bridgeType;
  private final RowType timerBridgeType;
  private final long slice;
  private final long size;
  private final boolean legacy;
  private final boolean shared;
  private final int countStar;
  private final ZoneId zone;
  private final int[] averageOffsets;
  private final List<StockWindowDistinctView> distinctViews;
  private final int scalarFields;
  private final WindowStart finalWindows;
  private final boolean processingTime;
  private int[] byteStringKeys;

  @FunctionalInterface
  public interface WindowStart extends java.io.Serializable {
    long start(long end);
  }

  private transient StockWindowWatermark watermark;
  private transient CheckpointableKeyedStateBackend<RowData> timerBackend;
  private transient KeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<RowData, Object>> events;
  private transient KeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<RowData, Object>>
      processing;

  public StockSlicingWindowStateContract(
      TypeSerializer<RowData> keys,
      RowType keyType,
      RowType accumulators,
      long size,
      String zone,
      int[] averageOffsets) {
    this(keys, keyType, accumulators, size, size, false, -1, zone, averageOffsets);
  }

  public StockSlicingWindowStateContract(
      TypeSerializer<RowData> keys,
      RowType keyType,
      RowType accumulators,
      long size,
      long slice,
      boolean shared,
      int countStar,
      String zone,
      int[] averageOffsets) {
    this(
        keys,
        keyType,
        accumulators,
        size,
        slice,
        shared,
        countStar,
        zone,
        averageOffsets,
        List.of(),
        accumulators.getFieldCount());
  }

  public StockSlicingWindowStateContract(
      TypeSerializer<RowData> keys,
      RowType keyType,
      RowType accumulators,
      long size,
      long slice,
      boolean shared,
      int countStar,
      String zone,
      int[] averageOffsets,
      List<StockWindowDistinctView> distinctViews,
      int scalarFields) {
    this(
        keys,
        keyType,
        accumulators,
        size,
        slice,
        shared,
        countStar,
        zone,
        averageOffsets,
        distinctViews,
        scalarFields,
        null);
  }

  public StockSlicingWindowStateContract(
      TypeSerializer<RowData> keys,
      RowType keyType,
      RowType accumulators,
      long size,
      long slice,
      boolean shared,
      int countStar,
      String zone,
      int[] averageOffsets,
      List<StockWindowDistinctView> distinctViews,
      int scalarFields,
      WindowStart finalWindows) {
    this(
        keys,
        keyType,
        accumulators,
        size,
        slice,
        shared,
        countStar,
        zone,
        averageOffsets,
        distinctViews,
        scalarFields,
        finalWindows,
        false);
  }

  public StockSlicingWindowStateContract(
      TypeSerializer<RowData> keys,
      RowType keyType,
      RowType accumulators,
      long size,
      long slice,
      boolean shared,
      int countStar,
      String zone,
      int[] averageOffsets,
      List<StockWindowDistinctView> distinctViews,
      int scalarFields,
      WindowStart finalWindows,
      boolean processingTime) {
    this(
        keys,
        keyType,
        accumulators,
        size,
        slice,
        shared,
        countStar,
        zone,
        averageOffsets,
        distinctViews,
        scalarFields,
        finalWindows,
        processingTime,
        false);
  }

  public static StockSlicingWindowStateContract legacy(
      TypeSerializer<RowData> keys,
      RowType keyType,
      RowType accumulators,
      long size,
      long slice,
      boolean shared,
      int countStar,
      String zone,
      int[] averageOffsets,
      List<StockWindowDistinctView> views,
      int scalarFields,
      boolean processingTime) {
    return new StockSlicingWindowStateContract(
        keys,
        keyType,
        accumulators,
        size,
        slice,
        shared,
        countStar,
        zone,
        averageOffsets,
        views,
        scalarFields,
        null,
        processingTime,
        true);
  }

  private StockSlicingWindowStateContract(
      TypeSerializer<RowData> keys,
      RowType keyType,
      RowType accumulators,
      long size,
      long slice,
      boolean shared,
      int countStar,
      String zone,
      int[] averageOffsets,
      List<StockWindowDistinctView> distinctViews,
      int scalarFields,
      WindowStart finalWindows,
      boolean processingTime,
      boolean legacy) {
    this.legacy = legacy;
    this.size = size;
    this.processingTime = processingTime;
    if (shared && finalWindows != null)
      throw new IllegalArgumentException("Final windows cannot use shared-slice state");
    this.finalWindows = finalWindows;
    if (size <= 0 || slice <= 0 || size % slice != 0)
      throw new IllegalArgumentException("Window size must be a positive multiple of its slice");
    this.keys = keys.duplicate();
    this.keyType = keyType;
    this.accumulators = accumulators;
    this.slice = slice;
    this.shared = shared;
    this.countStar = countStar;
    this.zone = ZoneId.of(zone);
    this.averageOffsets = averageOffsets.clone();
    this.distinctViews = List.copyOf(distinctViews);
    this.scalarFields = scalarFields;
    if (scalarFields < 0 || scalarFields + distinctViews.size() != accumulators.getFieldCount())
      throw new IllegalArgumentException("Unexpected scalar/window-view accumulator layout");
    for (int i = scalarFields; i < accumulators.getFieldCount(); i++) {
      var type = accumulators.getTypeAt(i);
      if (!(type instanceof org.apache.flink.table.types.logical.RawType)
          || !(((org.apache.flink.table.types.logical.RawType<?>) type).getTypeSerializer()
              instanceof org.apache.flink.table.dataview.NullSerializer))
        throw new IllegalArgumentException(
            "Window view placeholder must use the stock NULL serializer");
    }
    for (int offset : averageOffsets)
      if (offset < 0
          || offset + 1 >= scalarFields
          || !accumulators
              .getTypeAt(offset + 1)
              .is(org.apache.flink.table.types.logical.LogicalTypeRoot.BIGINT))
        throw new IllegalArgumentException("Invalid AVG accumulator offset");
    var fields = new ArrayList<RowType.RowField>();
    fields.add(new RowType.RowField("window_start", new BigIntType(false)));
    fields.add(new RowType.RowField("window_end", new BigIntType(false)));
    for (int i = 0; i < keyType.getFieldCount(); i++)
      fields.add(new RowType.RowField("key" + i, keyType.getTypeAt(i)));
    for (int i = 0; i < scalarFields; i++)
      fields.add(new RowType.RowField("acc" + i, accumulators.getTypeAt(i)));
    bridgeType = new RowType(fields);
    timerBridgeType = new RowType(fields.subList(1, 2 + keyType.getFieldCount()));
  }

  public void setByteStringKeys(int[] keys) {
    byteStringKeys = keys.clone();
  }

  private org.apache.arrow.vector.types.pojo.Schema byteStringSchema(RowType row, int keyOffset) {
    if (byteStringKeys == null || byteStringKeys.length == 0) return null;
    return ByteStringTransport.inputSchema(
        ArrowConversion.toArrowSchema(row),
        java.util.Arrays.stream(byteStringKeys).map(key -> key + keyOffset).toArray());
  }

  @Override
  public void configureNativeState(long handle, boolean persistent) {
    if (finalWindows != null) Native.setFixedWindowFinalWindows(handle, true);
    for (var view : distinctViews) view.configure(handle);
    if (shared && legacy) Native.configureLegacySlicingWindowCanonical(handle, countStar);
    else if (shared)
      Native.configureSlicingWindowCanonical(
          handle,
          countStar,
          processingTime
              || tech.streamfusion.compat.FlinkPlanCompat.restoresWindowTimerWatermark());
    if (!processingTime) Native.restoreTumblingCanonicalWatermark(handle, restoredWatermark());
  }

  @Override
  public TypeSerializer<RowData> keySerializer() {
    return keys.duplicate();
  }

  @Override
  public Map<String, StateDescriptor.Type> stateDescriptors() {
    var states = new java.util.HashMap<String, StateDescriptor.Type>();
    states.put(STATE, StateDescriptor.Type.VALUE);
    for (var view : distinctViews) {
      for (var entry : view.stateDescriptors().entrySet())
        if (states.put(entry.getKey(), entry.getValue()) != null)
          throw new IllegalStateException("Duplicate window state descriptor: " + entry.getKey());
    }
    return Map.copyOf(states);
  }

  @Override
  public TypeSerializer<?> namespaceSerializer(String state) {
    if (!stateDescriptors().containsKey(state))
      throw new IllegalArgumentException("Unknown window state: " + state);
    return namespaceSerializer();
  }

  @Override
  public Map<String, StockStateInventory.Timer> timerSchema() {
    return Map.of(
        EVENTS,
        processingTime
            ? StockStateInventory.Timer.empty(namespaceSerializer())
            : StockStateInventory.Timer.consumed(namespaceSerializer()),
        PROCESSING,
        processingTime
            ? StockStateInventory.Timer.consumed(namespaceSerializer())
            : StockStateInventory.Timer.empty(namespaceSerializer()));
  }

  @Override
  public void initializeOperatorState(OperatorStateStore store, boolean restored) throws Exception {
    if (!legacy) watermark = new StockWindowWatermark(store, restored);
    else if (!store.getRegisteredStateNames().isEmpty()
        || !store.getRegisteredBroadcastStateNames().isEmpty())
      throw new IllegalStateException("Legacy fixed windows have no operator-state contract");
  }

  @Override
  public void snapshotOperatorState(long value) throws Exception {
    if (legacy) return;
    if (watermark == null)
      throw new IllegalStateException("Window operator state is not initialized");
    watermark.snapshot(value);
  }

  @Override
  public long restoredWatermark() {
    if (legacy) return Long.MIN_VALUE;
    if (watermark == null)
      throw new IllegalStateException("Window operator state is not initialized");
    return watermark.restoredWatermark();
  }

  @SuppressWarnings("unchecked")
  private TypeSerializer<Object> namespaceSerializer() {
    return (TypeSerializer<Object>)
        (TypeSerializer<?>)
            (legacy
                ? new org.apache.flink.table.runtime.operators.window.TimeWindow.Serializer()
                : LongSerializer.INSTANCE);
  }

  private Object namespace(long end, boolean timer) {
    return legacy
        ? new org.apache.flink.table.runtime.operators.window.TimeWindow(
            timer ? Math.subtractExact(end, size) : windowStart(end), end)
        : end;
  }

  private long end(Object namespace, boolean timer) {
    if (!legacy) return (Long) namespace;
    var window = (org.apache.flink.table.runtime.operators.window.TimeWindow) namespace;
    long end = window.getEnd();
    if (window.getStart() != (timer ? Math.subtractExact(end, size) : windowStart(end)))
      throw new IllegalStateException("Legacy fixed-window namespace has different bounds");
    return end;
  }

  private StockWindowDistinctView.Namespaces<Object> viewNamespaces() {
    return new StockWindowDistinctView.Namespaces<Object>() {
      public TypeSerializer<Object> serializer() {
        return namespaceSerializer();
      }

      public Object stock(long end, RowData key) {
        return namespace(local(end), false);
      }

      public long nativeEnd(Object namespace, RowData key) {
        return nativeBound(end(namespace, false));
      }

      public boolean live(Object namespace) {
        return shared || StockSlicingWindowStateContract.this.live(end(namespace, false));
      }
    };
  }

  private long windowStart(long end) {
    return finalWindows == null ? Math.subtractExact(end, slice) : finalWindows.start(end);
  }

  private ValueStateDescriptor<RowData> descriptor() {
    return new ValueStateDescriptor<>(STATE, new RowDataSerializer(accumulators));
  }

  private void bindTimers(CheckpointableKeyedStateBackend<RowData> backend) {
    if (timerBackend == backend) return;
    events = backend.create(EVENTS, new TimerSerializer<>(keys.duplicate(), namespaceSerializer()));
    processing =
        backend.create(PROCESSING, new TimerSerializer<>(keys.duplicate(), namespaceSerializer()));
    timerBackend = backend;
  }

  private KeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<RowData, Object>> activeTimers() {
    return processingTime ? processing : events;
  }

  private boolean live(long end) {
    return processingTime || deadline(end) > restoredWatermark();
  }

  @Override
  public void clearProjectionTimers(CheckpointableKeyedStateBackend<RowData> backend)
      throws Exception {
    bindTimers(backend);
    while (events.poll() != null) {}
    while (processing.poll() != null) {}
  }

  @Override
  public void exportState(
      CheckpointableKeyedStateBackend<RowData> backend, long handle, boolean persistent)
      throws Exception {
    clear(backend);
    var keyRows = new StockKeyProjection(keyType);
    var accRows = new RowDataSerializer(accumulators);
    var descriptor = descriptor();
    var getters = getters(bridgeType);
    Native.BatchReceiver receiver =
        (arrayAddress, schemaAddress) -> {
          try (var array = ArrowArray.wrap(arrayAddress);
              var schema = ArrowSchema.wrap(schemaAddress);
              var root =
                  Data.importVectorSchemaRoot(
                      NativeAllocator.SHARED, array, schema, NativeAllocator.DICTIONARIES)) {
            var reader = ArrowConversion.createArrowReader(root, bridgeType);
            for (int index = 0; index < root.getRowCount(); index++) {
              var row = reader.read(index);
              long start = local(row.getLong(0));
              long end = local(row.getLong(1));
              if (start != windowStart(end))
                throw new IllegalStateException(
                    "Native window bounds disagree with stock namespace");
              var key = new GenericRowData(keyType.getFieldCount());
              for (int i = 0; i < key.getArity(); i++)
                key.setField(i, getters[i + 2].getFieldOrNull(row));
              var binary = keyRows.project(key);
              backend.setCurrentKey(binary);
              var value = new GenericRowData(accumulators.getFieldCount());
              for (int i = 0; i < scalarFields; i++)
                value.setField(i, getters[2 + key.getArity() + i].getFieldOrNull(row));
              for (int offset : averageOffsets)
                if (value.isNullAt(offset) && value.getLong(offset + 1) == 0)
                  value.setField(
                      offset, StockWindowAccumulators.zero(accumulators.getTypeAt(offset)));
              backend
                  .getPartitionedState(namespace(end, false), namespaceSerializer(), descriptor)
                  .update(accRows.copy(value));
              if (!shared)
                activeTimers()
                    .add(new TimerHeapInternalTimer<>(deadline(end), binary, namespace(end, true)));
            }
          } catch (Exception failure) {
            throw new IllegalStateException("Cannot export stock window state", failure);
          }
        };
    if (shared) {
      Native.exportSlicingWindowCanonical(handle, false, receiver);
      var timerGetters = getters(timerBridgeType);
      Native.exportSlicingWindowCanonical(
          handle,
          true,
          (arrayAddress, schemaAddress) -> {
            try (var array = ArrowArray.wrap(arrayAddress);
                var schema = ArrowSchema.wrap(schemaAddress);
                var root =
                    Data.importVectorSchemaRoot(
                        NativeAllocator.SHARED, array, schema, NativeAllocator.DICTIONARIES)) {
              var reader = ArrowConversion.createArrowReader(root, timerBridgeType);
              for (int index = 0; index < root.getRowCount(); index++) {
                var row = reader.read(index);
                long end = local(row.getLong(0));
                var key = new GenericRowData(keyType.getFieldCount());
                for (int i = 0; i < key.getArity(); i++)
                  key.setField(i, timerGetters[1 + i].getFieldOrNull(row));
                activeTimers()
                    .add(
                        new TimerHeapInternalTimer<>(
                            deadline(end), keyRows.project(key), namespace(end, true)));
              }
            } catch (Exception failure) {
              throw new IllegalStateException("Cannot export shared window timers", failure);
            }
          });
    } else Native.exportTumblingAggregatorCanonical(handle, receiver);
    for (var view : distinctViews)
      view.exportState(backend, keyType, handle, viewNamespaces(), false);
  }

  @Override
  public void importState(
      CheckpointableKeyedStateBackend<RowData> backend, long handle, boolean persistent)
      throws Exception {
    configureNativeState(handle, persistent);
    StockStateInventory.validate(
        backend,
        stateDescriptors().entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    entry ->
                        new StockStateInventory.State(entry.getValue(), namespaceSerializer()))),
        timerSchema(),
        keys);
    bindTimers(backend);
    var keyRows = new RowDataSerializer(keyType);
    var descriptor = descriptor();
    try (var inventory = new StockStateSpool(keyRows)) {
      long scheduled = 0, observed = 0;
      try (var timers =
          StockTimerSnapshot.<RowData, Object>iterator(
              backend, processingTime ? PROCESSING : EVENTS)) {
        while (timers.hasNext()) {
          var timer = timers.next();
          var key = keyRows.toBinaryRow(timer.getKey()).copy();
          long end = end(timer.getNamespace(), true);
          if (timer.getTimestamp() != deadline(end) || !live(end) || !inventory.add(1, key, end))
            throw new IllegalStateException("Unexpected stock window timer");
          inventory.addOwner(key);
          scheduled++;
        }
      }
      try (var entries = backend.<Object>getKeysAndNamespaces(STATE)) {
        var iterator = entries.iterator();
        while (iterator.hasNext()) {
          var entry = iterator.next();
          var key = keyRows.toBinaryRow(entry.f0).copy();
          long end = end(entry.f1, false);
          boolean future = live(end);
          if (shared && future && !inventory.hasAny(1, key))
            throw new IllegalStateException("Stock shared window key has no pending timer");
          if (!shared && future) {
            if (!inventory.contains(1, key, end) || !inventory.add(2, key, end))
              throw new IllegalStateException("Stock window accumulator has no matching timer");
            observed++;
          }
        }
      }
      if (!shared && observed != scheduled)
        throw new IllegalStateException("Stock window timer has no accumulator");
      var keyGetters = getters(keyType);
      var accGetters =
          getters(
              RowType.of(
                  accumulators
                      .getChildren()
                      .subList(0, scalarFields)
                      .toArray(new org.apache.flink.table.types.logical.LogicalType[0])));
      var batch =
          new StockRowBatch(
              bridgeType, false, byteStringSchema(bridgeType, 2),
              (rows, array, schema) -> importBatch(rows, handle, array, schema));
      try (var entries = backend.<Object>getKeysAndNamespaces(STATE)) {
        var iterator = entries.iterator();
        while (iterator.hasNext()) {
          var entry = iterator.next();
          var key = keyRows.toBinaryRow(entry.f0).copy();
          long end = end(entry.f1, false);
          backend.setCurrentKey(key);
          var value =
              backend
                  .getPartitionedState(namespace(end, false), namespaceSerializer(), descriptor)
                  .value();
          if (value == null) throw new IllegalStateException("Stock window has no accumulator");
          // Released global combination can retain expired unshared bytes without a timer.
          // A past shared slice can still contribute when another record schedules a later window.
          if (!shared && !live(end)) continue;
          var row = new GenericRowData(bridgeType.getFieldCount());
          row.setField(0, nativeBound(windowStart(end)));
          row.setField(1, nativeBound(end));
          for (int i = 0; i < keyGetters.length; i++)
            row.setField(2 + i, keyGetters[i].getFieldOrNull(key));
          for (int i = 0; i < accGetters.length; i++)
            row.setField(2 + keyGetters.length + i, accGetters[i].getFieldOrNull(value));
          batch.append(row);
        }
      }
      batch.flush();
      if (shared) {
        var timers =
            new StockRowBatch(
                timerBridgeType, false, byteStringSchema(timerBridgeType, 1),
                (a, schema) ->
                    Native.importSlicingWindowCanonical(
                        handle, keyType.getFieldCount(), true, a, schema));
        try (var owners = inventory.owners()) {
          while (owners.hasNext()) {
            var key = owners.next();
            try (var ends = inventory.times(1, key)) {
              while (ends.hasNext()) {
                var row = new GenericRowData(timerBridgeType.getFieldCount());
                row.setField(0, nativeBound(ends.next()));
                for (int i = 0; i < keyGetters.length; i++)
                  row.setField(1 + i, keyGetters[i].getFieldOrNull(key));
                timers.append(row);
              }
            }
          }
        }
        timers.flush();
      }
    }
    if (!processingTime) Native.restoreTumblingCanonicalWatermark(handle, restoredWatermark());
    for (var view : distinctViews)
      view.importState(backend, keyType, handle, descriptor, viewNamespaces(), false);
    if (!distinctViews.isEmpty()) Native.finishWindowCanonicalDistinct(handle);
    clear(backend);
  }

  private long local(long bound) {
    return zone.getRules().isFixedOffset()
        ? TimeWindowUtil.toUtcTimestampMills(bound, zone)
        : bound;
  }

  private long nativeBound(long local) {
    return zone.getRules().isFixedOffset() ? TimeWindowUtil.toEpochMills(local, zone) : local;
  }

  private long deadline(long end) {
    return TimeWindowUtil.toEpochMillsForTimer(Math.subtractExact(end, 1), zone);
  }

  private static RowData.FieldGetter[] getters(RowType type) {
    var getters = new RowData.FieldGetter[type.getFieldCount()];
    for (int i = 0; i < getters.length; i++)
      getters[i] = RowData.createFieldGetter(type.getTypeAt(i), i);
    return getters;
  }

  private void importBatch(List<RowData> rows, long handle, long array, long schema) {
    if (shared)
      Native.importSlicingWindowCanonical(handle, keyType.getFieldCount(), false, array, schema);
    else Native.importTumblingAggregatorCanonical(handle, keyType.getFieldCount(), array, schema);
  }
}
