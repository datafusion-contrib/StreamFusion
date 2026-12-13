package tech.streamfusion.state;

import static org.junit.jupiter.api.Assertions.*;
import static org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness.repackageState;
import static org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness.repartitionOperatorState;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.Test;
import tech.streamfusion.Native;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.operator.TaskOffHeapMemory;

class CanonicalNativeStateTest {
  static final String OPERATOR = "chunk-copy-test";

  static final class Operator extends AbstractStreamOperator<Integer>
      implements OneInputStreamOperator<Integer, Integer> {
    public void processElement(StreamRecord<Integer> record) {}

    CheckpointableKeyedStateBackend<?> backend() {
      return (CheckpointableKeyedStateBackend<?>) getKeyedStateBackend();
    }
  }

  static KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> harness(Operator op)
      throws Exception {
    return harness(op, 1, 0);
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, Integer, Integer> harness(
      Operator op, int parallelism, int subtask) throws Exception {
    var harness =
        new KeyedOneInputStreamOperatorTestHarness<>(op, value -> value, Types.INT, 128,
            parallelism, subtask);
    harness.setStateBackend(new org.apache.flink.runtime.state.hashmap.HashMapStateBackend());
    harness.setCheckpointStorage(
        new org.apache.flink.runtime.state.storage.JobManagerCheckpointStorage(32 * 1024 * 1024));
    return harness;
  }

  static byte[] partition(int keyGroup, int bytes) {
    byte[] partition = new byte[Integer.BYTES + bytes];
    ByteBuffer.wrap(partition).putInt(keyGroup);
    for (int i = Integer.BYTES; i < partition.length; i++)
      partition[i] = (byte) (i * 31 + keyGroup);
    return partition;
  }

  @Test
  void abortedSubsumedAndCanceledHeapCapturesReleaseTheirReservations() throws Exception {
    var operator = new Operator();
    try (var harness = harness(operator); var cancelables = new CloseableRegistry()) {
      harness.open();
      long handle = Native.createGroupAggregator(
          new int[] {0}, new int[] {0}, new int[] {-1}, new int[] {0}, new int[] {-1},
          new int[] {-1}, new int[] {-1}, new int[] {-1}, -1, true, false, 0, 1 << 24);
      try {
        insertGroups(handle, List.of(GenericRowData.of(42L)), RowType.of(new BigIntType()));
        var snapshots = new CanonicalNativeState.HeapSnapshots(cancelables);
        java.util.function.LongSupplier view = () ->
            Native.captureGroupAggregatorSnapshot(handle, 128);
        long reserved = TaskOffHeapMemory.reservedBytes();
        for (long id : new long[] {1, 2, 3}) {
          assertTrue(CanonicalNativeState.captureAndWriteAsyncHeap(
              operator.backend(), OPERATOR, Long.MIN_VALUE, 4096, snapshots, id, view));
        }
        assertEquals(3, cancelables.getNumberOfRegisteredCloseables());
        assertEquals(reserved + 3 * 4096, TaskOffHeapMemory.reservedBytes());

        snapshots.abort(1);
        snapshots.abort(1);
        snapshots.complete(2);
        assertEquals(1, cancelables.getNumberOfRegisteredCloseables());
        assertEquals(reserved + 4096, TaskOffHeapMemory.reservedBytes());

        cancelables.close();
        snapshots.complete(3);
        assertEquals(0, cancelables.getNumberOfRegisteredCloseables());
        assertEquals(reserved, TaskOffHeapMemory.reservedBytes());
      } finally {
        Native.closeGroupAggregator(handle);
      }
    }
  }

  private static List<List<Object>> insertGroups(long handle, List<RowData> rows, RowType type) {
    var allocator = NativeAllocator.SHARED;
    var dictionaries = NativeAllocator.DICTIONARIES;
    try (var input = RowDataArrowConverter.write(rows, type, allocator, true);
        var array = ArrowArray.allocateNew(allocator);
        var schema = ArrowSchema.allocateNew(allocator);
        var output = ArrowArray.allocateNew(allocator);
        var outputSchema = ArrowSchema.allocateNew(allocator)) {
      Data.exportVectorSchemaRoot(allocator, input, dictionaries, array, schema);
      Native.updateGroupAggregator(handle, array.memoryAddress(), schema.memoryAddress(), 0L,
          output.memoryAddress(), outputSchema.memoryAddress());
      try (var imported = Data.importVectorSchemaRoot(allocator, output, outputSchema, dictionaries)) {
        assertTrue(imported.getRowCount() >= rows.size());
        var change = new java.util.ArrayList<List<Object>>(imported.getRowCount());
        for (int row = 0; row < imported.getRowCount(); row++) {
          var fields = new java.util.ArrayList<Object>(imported.getFieldVectors().size());
          for (var field : imported.getFieldVectors()) fields.add(field.getObject(row));
          change.add(fields);
        }
        return change;
      }
    }
  }

  @Test
  void asynchronousHeapStateRescalesBothWaysAndRestoresTheCapturedPayloads() throws Exception {
    var writer = new Operator();
    var type = RowType.of(new BigIntType(), VarCharType.STRING_TYPE, new DecimalType(18, 3));
    List<RowData> continuation = List.of(group(42, "用户42", 1000), group(126, "other", -28),
        group(200, null, 500));
    OperatorSubtaskState original;
    byte[][] expected;
    List<List<Object>> expectedAfterContinuation;
    try (var harness = harness(writer); var cancelables = new CloseableRegistry()) {
      harness.open();
      long handle = openCheckpointGroup(new byte[0][]);
      try {
        var rows = IntStream.range(0, 128).<RowData>mapToObj(key -> group(key, "用户" + key, key))
            .collect(tech.streamfusion.compat.ListCollectors.toList());
        insertGroups(handle, rows, type);
        expected = Native.snapshotGroupAggregatorPartitions(handle, 128, new int[] {-1});
        CanonicalNativeState.write(writer.backend(), expected, OPERATOR, 12000);
        var captures = new CanonicalNativeState.HeapSnapshots(cancelables);
        assertTrue(CanonicalNativeState.captureAndWriteAsyncHeap(
            writer.backend(), OPERATOR, 12345, 1 << 18, captures, 1,
            () -> Native.captureGroupAggregatorSnapshot(handle, 128)));
        expectedAfterContinuation = insertGroups(handle, continuation, type);
        original = harness.snapshot(1, 1);
        assertEquals(0, cancelables.getNumberOfRegisteredCloseables());
      } finally {
        Native.closeGroupAggregator(handle);
      }
    }
    var split = new OperatorSubtaskState[2];
    int restoredPartitions = 0;
    for (int subtask = 0; subtask < split.length; subtask++) {
      var operator = new Operator();
      try (var harness = harness(operator, 2, subtask)) {
        harness.initializeState(repartitionOperatorState(original, 128, 1, 2, subtask));
        harness.open();
        split[subtask] = harness.snapshot(2, 2);
        var state = CanonicalNativeState.readAndClear(operator.backend(), OPERATOR);
        assertEquals(12345, state.timerDeadline);
        assertFalse(state.partitions.isEmpty());
        restoredPartitions += state.partitions.size();
      }
    }
    assertEquals(expected.length, restoredPartitions);
    var reader = new Operator();
    try (var harness = harness(reader)) {
      harness.initializeState(repartitionOperatorState(repackageState(split), 128, 2, 1, 0));
      harness.open();
      var state = CanonicalNativeState.readAndClear(reader.backend(), OPERATOR);
      assertEquals(12345, state.timerDeadline);
      assertEquals(expected.length, state.partitions.size());
      for (int i = 0; i < expected.length; i++) {
        assertArrayEquals(Arrays.copyOfRange(expected[i], Integer.BYTES, expected[i].length),
            state.partitions.get(i));
      }
      long resumed = openCheckpointGroup(state.partitions.toArray(new byte[0][]));
      try {
        assertEquals(expectedAfterContinuation, insertGroups(resumed, continuation, type));
      } finally {
        Native.closeGroupAggregator(resumed);
      }
    }
  }

  private static RowData group(long key, String value, long amount) {
    return GenericRowData.of(key, value == null ? null : StringData.fromString(value),
        DecimalData.fromBigDecimal(BigDecimal.valueOf(amount, 3), 18, 3));
  }

  private static long openCheckpointGroup(byte[][] snapshots) {
    return Native.restoreGroupAggregatorPartitions(
        new int[] {0, 7, 1}, new int[] {0, 3, 2803}, new int[] {-1, 1, 2}, new int[] {0},
        new int[] {-1}, new int[] {-1, -1, -1}, new int[] {-1, -1, -1}, new int[] {-1, -1, -1},
        -1, true, false, 0, 0, snapshots, 1 << 24);
  }

  @Test
  void chunkBoundariesRemainIndependentAndRecoverAfterReplacement() throws Exception {
    int chunk = CanonicalNativeState.CHUNK_BYTES;
    int[] sizes = {0, 1, chunk - 1, chunk, chunk + 1, chunk * 2 + 13};
    byte[][] partitions =
        IntStream.range(0, sizes.length)
            .mapToObj(i -> partition(i, sizes[i]))
            .toArray(byte[][]::new);
    List<byte[]> expected =
        Arrays.stream(partitions)
            .map(p -> Arrays.copyOfRange(p, Integer.BYTES, p.length))
            .collect(java.util.stream.Collectors.toList());
    OperatorSubtaskState snapshot;
    var writer = new Operator();
    try (var harness = harness(writer)) {
      harness.open();
      CanonicalNativeState.write(writer.backend(), partitions, OPERATOR, 12345);
      for (byte[] partition : partitions) Arrays.fill(partition, (byte) 0);
      snapshot = harness.snapshot(1, 1);
    }
    var reader = new Operator();
    try (var harness = harness(reader)) {
      harness.initializeState(snapshot);
      harness.open();
      var restored = CanonicalNativeState.readAndClear(reader.backend(), OPERATOR);
      assertEquals(12345, restored.timerDeadline);
      assertEquals(expected.size(), restored.partitions.size());
      for (int i = 0; i < expected.size(); i++)
        assertArrayEquals(expected.get(i), restored.partitions.get(i));
      assertTrue(
          CanonicalNativeState.readAndClear(reader.backend(), OPERATOR).partitions.isEmpty());
      CanonicalNativeState.write(
          reader.backend(), new byte[][] {partition(0, chunk * 2 + 1)}, OPERATOR, 10);
      CanonicalNativeState.write(reader.backend(), new byte[][] {partition(0, 3)}, OPERATOR, 20);
      var replaced = CanonicalNativeState.readAndClear(reader.backend(), OPERATOR);
      assertEquals(20, replaced.timerDeadline);
      assertArrayEquals(Arrays.copyOfRange(partition(0, 3), 4, 7), replaced.partitions.get(0));
    }
  }
}
