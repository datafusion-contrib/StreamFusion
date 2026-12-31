package tech.streamfusion.state;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryRawValueData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.binary.BinarySegmentUtils;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.RowDataArrowConverter;

/** Positive STRING multisets from append-only rank output, without independently expiring views. */
public final class StockGroupExtremaView implements Serializable {
  private static final long serialVersionUID = 1L;
  private static final int CHUNK_ROWS = 1024;
  private final String name;
  private final int aggregate, accumulator;
  private final boolean minimum;
  private final TypeSerializer<StringData> values;
  private final TypeSerializer<Long> counts;
  private final RowType bridge;

  @SuppressWarnings("unchecked")
  public StockGroupExtremaView(
      String name,
      int aggregate,
      int accumulator,
      boolean minimum,
      org.apache.flink.table.types.logical.LogicalType valueType,
      TypeSerializer<?> values,
      TypeSerializer<?> counts) {
    if (!StockGroupDistinctView.supportsAggregateIndex(aggregate))
      throw new IllegalArgumentException("Extrema companion index is not representable");
    this.name = name;
    this.aggregate = aggregate;
    this.accumulator = accumulator;
    this.minimum = minimum;
    this.values = (TypeSerializer<StringData>) values.duplicate();
    this.counts = (TypeSerializer<Long>) counts.duplicate();
    bridge =
        RowType.of(
            new VarBinaryType(false, VarBinaryType.MAX_LENGTH),
            valueType.copy(false),
            new BigIntType(false));
  }

  Map<String, StateDescriptor.Type> stateDescriptors() {
    return Map.of(name, StateDescriptor.Type.MAP);
  }

  private MapState<StringData, Long> state(CheckpointableKeyedStateBackend<RowData> backend)
      throws Exception {
    return backend.getPartitionedState(
        VoidNamespace.INSTANCE,
        VoidNamespaceSerializer.INSTANCE,
        new MapStateDescriptor<>(name, values, counts));
  }

  void exportState(
      CheckpointableKeyedStateBackend<RowData> backend,
      RowType keys,
      RowType accumulatorType,
      StockValueState<RowData> accumulators,
      long handle,
      boolean persistent)
      throws Exception {
    var map = state(backend);
    Native.exportGroupTypedCanonical(
        handle,
        persistent,
        aggregate,
        (arrayAddress, schemaAddress) -> {
          try (var array = ArrowArray.wrap(arrayAddress);
              var schema = ArrowSchema.wrap(schemaAddress);
              var root =
                  Data.importVectorSchemaRoot(
                      NativeAllocator.SHARED, array, schema, NativeAllocator.DICTIONARIES)) {
            var reader = ArrowConversion.createArrowReader(root, bridge);
            for (int i = 0; i < root.getRowCount(); i++) {
              var row = reader.read(i);
              long count = row.getLong(2);
              if (row.isNullAt(1) || count <= 0)
                throw new IllegalStateException(
                    "Rank extrema requires positive nonnull membership");
              var encoded = row.getBinary(0);
              var key = new BinaryRowData(keys.getFieldCount());
              key.pointTo(MemorySegmentFactory.wrap(encoded), 0, encoded.length);
              backend.setCurrentKey(key);
              map.put(values.copy(row.getString(1)), count);
              var wrapped = accumulators.value();
              if (wrapped == null) throw new IllegalStateException("Orphan extrema membership");
              RowData original = wrapped.getUserValue();
              var copy = new GenericRowData(accumulatorType.getFieldCount());
              for (int field = 0; field < copy.getArity(); field++)
                copy.setField(
                    field,
                    RowData.createFieldGetter(accumulatorType.getTypeAt(field), field)
                        .getFieldOrNull(original));
              var nested = original.getRow(accumulator, 3);
              copy.setField(
                  accumulator,
                  GenericRowData.of(
                      nested.isNullAt(0) ? null : values.copy(nested.getString(0)),
                      nested.getLong(1) + 1,
                      BinaryRawValueData.fromBytes(new byte[] {0})));
              accumulators.update(copy, wrapped.getLastAccessTimestamp());
            }
          } catch (Exception failure) {
            throw new IllegalStateException("Cannot export rank extrema view " + name, failure);
          }
        });
  }

  void importState(
      CheckpointableKeyedStateBackend<RowData> backend,
      RowType keys,
      StockValueState<RowData> accumulators,
      long handle,
      boolean persistent,
      boolean validating,
      StockGroupDistinctView.KeyValidator validate)
      throws Exception {
    var map = state(backend);
    var serializer = new RowDataSerializer(keys);
    var rows = new ArrayList<RowData>(CHUNK_ROWS);
    try (var stream = backend.getKeys("accState", VoidNamespace.INSTANCE)) {
      var owners = stream.iterator();
      while (owners.hasNext()) {
        var key = owners.next();
        validate.validate(key);
        backend.setCurrentKey(key);
        var wrapped = accumulators.value();
        if (wrapped == null) continue;
        var header = wrapped.getUserValue().getRow(accumulator, 3);
        var binary = serializer.toBinaryRow(key);
        byte[] encoded =
            BinarySegmentUtils.copyToBytes(
                binary.getSegments(), binary.getOffset(), binary.getSizeInBytes());
        long size = 0;
        StringData selected = null;
        var entries = map.entries();
        if (entries != null)
          for (var entry : entries) {
            if (entry.getKey() == null || entry.getValue() == null || entry.getValue() <= 0)
              throw new IllegalStateException("Rank extrema has non-positive retained membership");
            var value = entry.getKey();
            if (selected == null
                || (minimum ? value.compareTo(selected) < 0 : value.compareTo(selected) > 0))
              selected = values.copy(value);
            size++;
            rows.add(GenericRowData.of(encoded, values.copy(value), entry.getValue()));
            if (rows.size() == CHUNK_ROWS) {
              batch(rows, handle, persistent, validating);
              rows.clear();
            }
          }
        if (size != header.getLong(1)
            || (selected == null) != header.isNullAt(0)
            || selected != null
                && !java.util.Arrays.equals(selected.toBytes(), header.getString(0).toBytes()))
          throw new IllegalStateException("Rank extrema header and membership differ");
      }
    }
    try (var stream = backend.getKeys(name, VoidNamespace.INSTANCE)) {
      var owners = stream.iterator();
      while (owners.hasNext()) {
        backend.setCurrentKey(owners.next());
        if (accumulators.value() == null) throw new IllegalStateException("Orphan extrema view");
      }
    }
    batch(rows, handle, persistent, validating);
  }

  private void batch(List<RowData> rows, long handle, boolean persistent, boolean validating) {
    if (rows.isEmpty()) return;
    try (var root = RowDataArrowConverter.write(rows, bridge, NativeAllocator.SHARED);
        var array = ArrowArray.allocateNew(NativeAllocator.SHARED);
        var schema = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
      Data.exportVectorSchemaRoot(
          NativeAllocator.SHARED, root, NativeAllocator.DICTIONARIES, array, schema);
      Native.transferGroupTypedCanonical(
          handle, persistent, aggregate, array.memoryAddress(), schema.memoryAddress(), validating);
    }
  }
}
