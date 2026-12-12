package tech.streamfusion.operator;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.function.LongSupplier;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.base.BooleanSerializer;
import org.apache.flink.api.common.typeutils.base.TypeSerializerSingleton;
import org.apache.flink.api.common.typeutils.base.array.BytePrimitiveArraySerializer;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.internal.InternalMapState;
import org.apache.flink.runtime.state.ttl.TtlStateFactory;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.util.StateConfigUtil;
import org.apache.flink.table.types.logical.RowType;

/** Mirrors the row-key iteration of Flink's heap MapState without storing a second row payload. */
public final class RankRowKeyOrder {
  private final KeyedStateBackend<Integer> backend;
  private final int partitionArity;
  private final int rowKeyArity;
  private final InternalMapState<Integer, Namespace, RowData, Boolean> ordered;
  private long stateTime = Long.MIN_VALUE;
  private final Map<Long, Map<BinaryRowData, Boolean>> working = new HashMap<>();

  RankRowKeyOrder(KeyedStateBackend<Integer> backend, int partitionArity,
      RowType keyType, long ttlMillis, LongSupplier currentTime) {
    this.backend = backend;
    this.partitionArity = partitionArity;
    rowKeyArity = keyType.getFieldCount();
    try {
      ordered = TtlStateFactory.createStateAndWrapWithTtlIfEnabled(
          NamespaceSerializer.INSTANCE, descriptor(keyType, ttlMillis), backend,
          () -> stateTime == Long.MIN_VALUE ? currentTime.getAsLong() : stateTime);
    } catch (Exception e) {
      throw new IllegalStateException("Cannot initialize Top-N heap row-key state", e);
    }
  }

  static MapStateDescriptor<RowData, Boolean> descriptor(RowType keyType, long ttlMillis) {
    var descriptor = new MapStateDescriptor<>("native-topn-row-key-order",
        new RowDataSerializer(keyType), BooleanSerializer.INSTANCE);
    descriptor.enableTimeToLive(StateConfigUtil.createTtlConfig(ttlMillis));
    return descriptor;
  }

  int[] restore(long token, byte[] partition, byte[] keys, int[] ends, long now, long[] ages)
      throws Exception {
    var rowKeys = new HashMap<BinaryRowData, Boolean>();
    var rowIndices = new HashMap<BinaryRowData, Integer>();
    var incomingKeys = new BinaryRowData[ends.length];
    visit(keys, ends, (key, position, add) -> {
      var copy = key.copy();
      incomingKeys[position] = copy;
      rowIndices.put(copy, position);
    });
    var prior = backend.getCurrentKey();
    stateTime = now;
    var order = new int[ends.length];
    try {
      var saved = state(partition);
      var existing = saved.keys().iterator();
      // Native RocksDB derives this order directly from its serialized keys. Its canonical
      // savepoint has no heap MapState yet; seed it in the order Flink reads RocksDB keys.
      if (ends.length > 0 && !existing.hasNext()) {
        Integer[] serializedOrder = new Integer[ends.length];
        Arrays.setAll(serializedOrder, i -> i);
        Arrays.sort(serializedOrder, (left, right) ->
            compareSerializedKeys(incomingKeys[left], incomingKeys[right]));
        for (int index : serializedOrder) {
          stateTime = ages[index];
          saved.put(incomingKeys[index], Boolean.TRUE);
        }
        stateTime = now;
        existing = saved.keys().iterator();
      }
      int count = 0;
      while (existing.hasNext()) {
        var binary = (BinaryRowData) existing.next();
        Integer index = rowIndices.remove(binary);
        if (index != null) {
          rowKeys.put(binary, Boolean.TRUE);
          order[count++] = index;
        }
      }
    } finally {
      try {
        backend.setCurrentKey(prior);
      } finally {
        stateTime = Long.MIN_VALUE;
      }
    }
    if (!rowIndices.isEmpty()) {
      throw new IllegalStateException("Top-N heap row-key state is missing live ranking entries");
    }
    working.put(token, rowKeys);
    return order;
  }

  private static int compareSerializedKeys(BinaryRowData left, BinaryRowData right) {
    int width = Integer.compare(left.getSizeInBytes(), right.getSizeInBytes());
    if (width != 0) return width;
    var a = left.getSegments()[0];
    var b = right.getSegments()[0];
    return a.compare(b, left.getOffset(), right.getOffset(), left.getSizeInBytes());
  }

  void save(long token, byte[] partition, byte[] keys, int[] ends, int edits,
      long stamp, boolean retire) throws Exception {
    if (ends.length == 0) {
      if (retire) working.remove(token);
      return;
    }
    boolean writes = ends.length > edits;
    boolean deletes = false;
    for (int i = 0; i < edits && !deletes; i++) deletes = ends[i] < 0;
    if (retire && !writes && !deletes) {
      working.remove(token);
      return;
    }
    var rowKeys = working.computeIfAbsent(token, ignored -> new HashMap<>());
    var dirty = new HashSet<BinaryRowData>();
    var prior = backend.getCurrentKey();
    stateTime = stamp;
    try {
      var saved = writes || deletes ? state(partition) : null;
      visit(keys, ends, (key, position, add) -> {
        if (position >= edits) dirty.add(key.copy());
        else if (!add) {
          rowKeys.remove(key);
          saved.remove(key);
        } else if (!retire || writes) {
          rowKeys.put(key.copy(), Boolean.TRUE);
        }
      });
      if (writes) {
        for (RowData key : rowKeys.keySet()) {
          if (dirty.remove(key)) saved.put(key, Boolean.TRUE);
        }
      }
    } finally {
      try {
        backend.setCurrentKey(prior);
      } finally {
        stateTime = Long.MIN_VALUE;
      }
    }
    if (!dirty.isEmpty()) {
      throw new IllegalStateException("Top-N working row-key order is missing dirty entries");
    }
    if (retire) working.remove(token);
  }

  private MapState<RowData, Boolean> state(byte[] partition) throws Exception {
    var row = new BinaryRowData(partitionArity);
    row.pointTo(MemorySegmentFactory.wrap(partition), 0, partition.length);
    // The heap table hashes key and namespace together. An integer with the original
    // partition's hash and a void-hash namespace give it the same cleanup traversal order.
    backend.setCurrentKey(row.hashCode());
    ordered.setCurrentNamespace(new Namespace(partition));
    return ordered;
  }

  private void visit(byte[] keys, int[] ends, KeyVisitor visitor) throws Exception {
    var row = new BinaryRowData(rowKeyArity);
    var storage = MemorySegmentFactory.wrap(keys);
    int start = 0;
    for (int i = 0; i < ends.length; i++) {
      int end = Math.abs(ends[i]);
      row.pointTo(storage, start, end - start);
      visitor.accept(row, i, ends[i] > 0);
      start = end;
    }
  }

  static final class Namespace {
    private final byte[] bytes;

    Namespace(byte[] bytes) {
      this.bytes = bytes;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Namespace && Arrays.equals(bytes, ((Namespace) other).bytes);
    }

    @Override
    public int hashCode() {
      return VoidNamespace.INSTANCE.hashCode();
    }
  }

  public static final class NamespaceSerializer extends TypeSerializerSingleton<Namespace> {
    private static final long serialVersionUID = 1L;
    static final NamespaceSerializer INSTANCE = new NamespaceSerializer();

    @Override
    public boolean isImmutableType() {
      return true;
    }

    @Override
    public Namespace createInstance() {
      return new Namespace(new byte[0]);
    }

    @Override
    public Namespace copy(Namespace value) {
      return value;
    }

    @Override
    public Namespace copy(Namespace value, Namespace reuse) {
      return value;
    }

    @Override
    public int getLength() {
      return BytePrimitiveArraySerializer.INSTANCE.getLength();
    }

    @Override
    public void serialize(Namespace value, DataOutputView target) throws IOException {
      BytePrimitiveArraySerializer.INSTANCE.serialize(value.bytes, target);
    }

    @Override
    public Namespace deserialize(DataInputView source) throws IOException {
      return new Namespace(BytePrimitiveArraySerializer.INSTANCE.deserialize(source));
    }

    @Override
    public Namespace deserialize(Namespace reuse, DataInputView source) throws IOException {
      return deserialize(source);
    }

    @Override
    public void copy(DataInputView source, DataOutputView target) throws IOException {
      BytePrimitiveArraySerializer.INSTANCE.copy(source, target);
    }

    @Override
    public TypeSerializerSnapshot<Namespace> snapshotConfiguration() {
      return new Snapshot();
    }

    public static final class Snapshot extends SimpleTypeSerializerSnapshot<Namespace> {
      public Snapshot() {
        super(() -> INSTANCE);
      }
    }
  }

  @FunctionalInterface
  private interface KeyVisitor {
    void accept(BinaryRowData key, int position, boolean add) throws Exception;
  }
}
