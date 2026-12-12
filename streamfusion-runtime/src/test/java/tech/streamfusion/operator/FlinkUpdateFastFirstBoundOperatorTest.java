package tech.streamfusion.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.SavepointType;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.generated.GeneratedRecordComparator;
import org.apache.flink.table.runtime.generated.RecordComparator;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.rank.AbstractTopNFunction;
import org.apache.flink.table.runtime.operators.rank.RankType;
import org.apache.flink.table.runtime.operators.rank.UpdatableTopNFunction;
import org.apache.flink.table.runtime.operators.rank.VariableRankRange;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.util.StateConfigUtil;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tech.streamfusion.planner.FlinkKeyGroupUtils;
import tech.streamfusion.state.RocksDBNativeStateBackendFactory;

@ExtendWith(CoalescingOff.class)
class FlinkUpdateFastFirstBoundOperatorTest {
  private static final int MAX_PARALLELISM = 128;
  private static final RowType INPUT =
      RowType.of(new BigIntType(), new BigIntType(), new BigIntType(), new BigIntType());

  @Test
  void releasedNullableBoundsFollowThePhysicalRowGetter() throws Exception {
    var nullProposal = GenericRowData.of(1L, 10L, 10L, null);
    try (var stock = flinkHarness(true, true, 1000)) {
      stock.open();
      assertThrows(NullPointerException.class,
          () -> stock.processElement(new StreamRecord<>(nullProposal)));
    }
    try (var stock = flinkHarness(true, true, 1000)) {
      stock.open();
      var serializer = new RowDataSerializer(INPUT);
      stock.processElement(new StreamRecord<>(serializer.toBinaryRow(nullProposal)));
      stock.processElement(new StreamRecord<>(serializer.toBinaryRow(row(1, 11, 20, 2))));
      assertTrue(stock.getOutput().isEmpty(), "serialized NULL establishes a first bound of zero");
    }
  }

  @Test
  void stockCheckpointRefreshesDirtyRowsIndependentlyOfTheFirstBound() throws Exception {
    OperatorSubtaskState checkpoint;
    try (var before = flinkHarness(true, true, 1000)) {
      before.open();
      before.setProcessingTime(5000);
      before.setStateTtlProcessingTime(5000);
      before.processElement(new StreamRecord<>(row(1, 10, 10, 1)));
      before.setProcessingTime(5750);
      before.setStateTtlProcessingTime(5750);
      checkpoint = before.snapshot(1, 5750);
    }
    try (var after = flinkHarness(true, true, 1000)) {
      after.setProcessingTime(6000);
      after.setStateTtlProcessingTime(6000);
      after.initializeState(checkpoint);
      after.open();
      // At 6000 the old bound has expired. The older row remains until 6750 because its
      // dirty buffer entry was written at the checkpoint, so the new proposal enters at rank 2.
      after.processElement(new StreamRecord<>(row(1, 20, 20, 2)));
      var output = new ArrayList<List<Object>>();
      for (Object item : after.getOutput()) {
        if (item instanceof StreamRecord<?>) {
          output.add(values((RowData) ((StreamRecord<?>) item).getValue()));
        }
      }
      assertEquals(List.of(List.of(org.apache.flink.types.RowKind.INSERT, 1L, 20L, 20L, 2L, 2L)),
          output);
    }
  }

  @ParameterizedTest
  @EnumSource(Transition.class)
  void dirtyRowsRefreshOnCheckpointWhileTheFirstBoundExpires(Transition transition)
      throws Exception {
    OperatorSubtaskState nativeSnapshot;
    OperatorSubtaskState stockSnapshot;
    try (var candidate = nativeHarness(true, transition.sourceRocks, true, 1, 0, 1000, 10000);
        var stock = flinkHarness(true, true, 1000)) {
      candidate.open();
      stock.open();
      compare(candidate, stock, true, 5000, row(1, 10, 10, 1), row(2, 11, 10, 3));
      compare(candidate, stock, true, 5100, row(2, 12, 10, 3), row(2, 13, 10, 3));
      compare(candidate, stock, true, 5500, row(2, 11, 1, 3));
      candidate.setProcessingTime(5750);
      stock.setProcessingTime(5750);
      stock.setStateTtlProcessingTime(5750);
      nativeSnapshot = transition.snapshot(candidate);
      stockSnapshot = stock.snapshot(1, 5750);
    }
    try (var candidate = nativeHarness(true, transition.targetRocks, true, 1, 0, 1000, 10000);
        var stock = flinkHarness(true, true, 1000)) {
      candidate.setProcessingTime(6000);
      stock.setProcessingTime(6000);
      stock.setStateTtlProcessingTime(6000);
      candidate.initializeState(nativeSnapshot);
      stock.initializeState(stockSnapshot);
      candidate.open();
      stock.open();
      compare(candidate, stock, true, 6000, row(1, 20, 20, 2), row(2, 14, 10, 4));
      compare(candidate, stock, true, 6500, row(2, 13, 2, 1));
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void sizeEvictionPublishesDirtyRowsWithoutRenewingTheBound(boolean rocks, boolean tied)
      throws Exception {
    try (var candidate = nativeHarness(true, rocks, true, 1, 0, 1000, 100, tied);
        var stock = flinkHarness(true, true, 1000, 100, rocks)) {
      candidate.open();
      stock.open();
      compare(candidate, stock, true, 5000, row(1, 10, 10, 1), row(1, 11, 11, 3));
      compare(candidate, stock, true, 5750, row(2, 30, 10, 5));
      compare(candidate, stock, true, 6000, row(1, 20, 20, 4));
    }
  }

  @Test
  void cacheExpiryDropsDirtyRowsAndReloadsTheLastCheckpointedVersion() throws Exception {
    try (var candidate = nativeHarness(true, false, true, 1, 0, 1000, 100);
        var stock = flinkHarness(true, true, 1000, 100)) {
      candidate.open();
      stock.open();
      compare(candidate, stock, true, 5000, row(1, 10, 10, 1));
      candidate.setProcessingTime(5050);
      stock.setProcessingTime(5050);
      stock.setStateTtlProcessingTime(5050);
      candidate.snapshot(1, 5050).discardState();
      stock.snapshot(1, 5050).discardState();
      compare(candidate, stock, true, 5100, row(1, 10, 5, 1));
      // Guava's expiry uses the monotonic system clock. The durable TTL clock is harness-controlled.
      java.util.concurrent.TimeUnit.MILLISECONDS.sleep(1100);
      compare(candidate, stock, true, 5600, row(1, 20, 8, 1));
    }
  }

  @Test
  void stockRestoreCanCollapseDuplicateInnerRanksAfterPartialTieExpiry() throws Exception {
    OperatorSubtaskState state;
    try (var stock = flinkHarness(true, true, 1000)) {
      stock.open();
      stockRows(stock, 5000, row(1, 10, 10, 100), row(1, 11, 10, 100), row(1, 12, 10, 100));
      stock.snapshot(1, 5000).discardState();
      stockRows(stock, 5500, row(1, 11, 10, 101), row(1, 12, 10, 101));
      state = stock.snapshot(2, 5500);
    }
    try (var stock = flinkHarness(true, true, 1000)) {
      stock.setProcessingTime(6000);
      stock.setStateTtlProcessingTime(6000);
      stock.initializeState(state);
      stock.open();
      stockRows(stock, 6000, row(1, 13, 10, 100));
      state = stock.snapshot(3, 6000);
    }
    try (var stock = flinkHarness(true, true, 1000)) {
      stock.setProcessingTime(6200);
      stock.setStateTtlProcessingTime(6200);
      stock.initializeState(state);
      stock.open();
      stockRows(stock, 6200, row(1, 14, 20, 100));
      var output = new ArrayList<List<Object>>();
      for (Object item : stock.getOutput()) {
        if (item instanceof StreamRecord<?>) {
          output.add(values((RowData) ((StreamRecord<?>) item).getValue()));
        }
      }
      assertEquals(List.of(List.of(org.apache.flink.types.RowKind.INSERT, 1L, 14L, 20L, 100L, 3L)),
          output);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "false,false,false", "false,false,true", "true,true,false", "true,true,true",
    "false,true,false", "false,true,true", "true,false,false", "true,false,true"
  })
  void restorePreservesTheVisibleAndShadowedTiedRows(
      boolean sourceRocks, boolean targetRocks, boolean rank) throws Exception {
    OperatorSubtaskState candidateState;
    OperatorSubtaskState stockState;
    try (var candidate = nativeHarness(rank, sourceRocks, true, 1, 0, 1000, 10000, true);
        var stock = flinkHarness(rank, true, 1000, 10000, sourceRocks)) {
      candidate.open();
      stock.open();
      compare(candidate, stock, rank, 5000,
          row(1, 10, 10, 100), row(1, 11, 10, 100), row(1, 255, 10, 100));
      candidate.snapshot(1, 5000).discardState();
      stock.snapshot(1, 5000).discardState();
      compare(candidate, stock, rank, 5500, row(1, 11, 10, 101), row(1, 255, 10, 101));
      candidateState = canonical(candidate, 2, 5500);
      stockState = canonical(stock, 2, 5500);
    }
    try (var candidate = nativeHarness(rank, targetRocks, true, 1, 0, 1000, 10000, true);
        var stock = flinkHarness(rank, true, 1000, 10000, targetRocks)) {
      candidate.setProcessingTime(6000);
      stockRows(stock, 6000);
      candidate.initializeState(candidateState);
      stock.initializeState(stockState);
      candidate.open();
      stock.open();
      compare(candidate, stock, rank, 6000, row(1, 256, 10, 100));
      var sameBackend = targetRocks ? Transition.ROCKSDB_CHECKPOINT : Transition.MEMORY_CHECKPOINT;
      candidateState = sameBackend.snapshot(candidate, 3, 6000);
      stockState = sameBackend.snapshot(stock, 3, 6000);
    }
    try (var candidate = nativeHarness(rank, targetRocks, true, 1, 0, 1000, 10000, true);
        var stock = flinkHarness(rank, true, 1000, 10000, targetRocks)) {
      candidate.setProcessingTime(6200);
      stockRows(stock, 6200);
      candidate.initializeState(candidateState);
      stock.initializeState(stockState);
      candidate.open();
      stock.open();
      compare(candidate, stock, rank, 6200, row(1, 14, 20, 100));
      // Little-endian BinaryRow serialization reverses this pair's numeric order.
      boolean littleEndian = java.nio.ByteOrder.nativeOrder() == java.nio.ByteOrder.LITTLE_ENDIAN;
      long visibleId = targetRocks ? (littleEndian ? 255 : 256) : visibleTiedKey(stock);
      long hiddenId = visibleId == 255 ? 256 : 255;
      compare(candidate, stock, rank, 6200, row(1, visibleId, 9, 100));
      if (rank) {
        RowData hidden = row(1, hiddenId, 10, 100);
        var stockFailure = assertThrows(RuntimeException.class, () -> stockRows(stock, 6250, hidden));
        assertTrue(stockFailure.getMessage().contains("Failed to find the sortKey"));
        candidate.setProcessingTime(6250);
        candidate.setStateTtlProcessingTime(6250);
        try (var allocator = new RootAllocator()) {
          var nativeFailure = assertThrows(RuntimeException.class, () -> candidate.processElement(
              new StreamRecord<>(new ArrowBatch(
                  RowDataArrowConverter.write(List.of(hidden), INPUT, allocator, true), 0))));
          assertTrue(nativeFailure.getMessage().contains("Failed to find the sortKey"),
              nativeFailure.toString());
        }
      } else {
        compare(candidate, stock, false, 6250, row(1, hiddenId, 10, 100), row(1, hiddenId, 5, 100));
      }
    }
  }

  private static long visibleTiedKey(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness) throws Exception {
    var operator = (KeyedProcessOperator<?, ?, ?>) harness.getOperator();
    var field = UpdatableTopNFunction.class.getDeclaredField("buffer");
    field.setAccessible(true);
    var buffer = (org.apache.flink.table.runtime.operators.rank.TopNBuffer)
        field.get(operator.getUserFunction());
    for (var entry : buffer.entrySet()) {
      for (RowData key : entry.getValue()) {
        long id = key.getLong(1);
        if (id == 255 || id == 256) return id;
      }
    }
    throw new AssertionError("Flink restored neither tied candidate");
  }

  private static void stockRows(
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> stock,
      long now, RowData... rows) throws Exception {
    stock.setProcessingTime(now);
    stock.setStateTtlProcessingTime(now);
    var serializer = new RowDataSerializer(INPUT);
    for (RowData row : rows) stock.processElement(new StreamRecord<>(serializer.copy(row)));
  }

  @ParameterizedTest
  @MethodSource("transitions")
  void firstBoundMatchesReleasedFlinkAcrossRestoreWithTtlDisabled(
      Transition transition, boolean rank, boolean updateBefore) throws Exception {
    OperatorSubtaskState nativeSnapshot;
    OperatorSubtaskState flinkSnapshot;
    try (var nativeHarness = nativeHarness(rank, transition.sourceRocks, updateBefore);
        var flink = flinkHarness(rank, updateBefore)) {
      nativeHarness.open();
      flink.open();
      compare(
          nativeHarness,
          flink,
          rank,
          5000,
          row(1, 10, 20, -1),
          row(2, 10, 20, 0),
          row(3, 10, 20, 1),
          row(4, 10, 20, 3));
      compare(
          nativeHarness,
          flink,
          rank,
          5700,
          row(1, 10, 20, 2),
          row(2, 10, 20, 2),
          row(3, 10, 20, 2),
          row(4, 10, 20, 1),
          row(1, 20, 20, 5),
          row(2, 20, 20, 5),
          row(3, 20, 20, 5),
          row(4, 20, 20, 5));
      nativeSnapshot = transition.snapshot(nativeHarness);
      flinkSnapshot = flink.snapshot(1, 1);
    }
    try (var nativeHarness = nativeHarness(rank, transition.targetRocks, updateBefore);
        var flink = flinkHarness(rank, updateBefore)) {
      nativeHarness.initializeState(nativeSnapshot);
      flink.initializeState(flinkSnapshot);
      nativeHarness.open();
      flink.open();
      compare(
          nativeHarness,
          flink,
          rank,
          5999,
          row(1, 10, 20, 3),
          row(2, 10, 20, 3),
          row(3, 10, 20, 3),
          row(4, 10, 20, 1));
      // Advancing time cannot replace the first proposal when TTL is disabled.
      compare(
          nativeHarness,
          flink,
          rank,
          6000,
          row(1, 30, 10, 2),
          row(2, 30, 10, 2),
          row(3, 30, 10, 3),
          row(4, 10, 20, -1));
      compare(
          nativeHarness,
          flink,
          rank,
          6001,
          row(1, 10, 5, 1),
          row(2, 10, 5, 0),
          row(3, 10, 5, 2),
          row(4, 20, 20, 2));
      nativeSnapshot =
          nativeHarness
              .snapshotWithLocalState(2, 2, SavepointType.savepoint(SavepointFormatType.CANONICAL))
              .getJobManagerOwnedState();
      flinkSnapshot = flink.snapshot(2, 2);
    }
    try (var nativeHarness = nativeHarness(rank, transition.targetRocks, updateBefore);
        var flink = flinkHarness(rank, updateBefore)) {
      nativeHarness.initializeState(nativeSnapshot);
      flink.initializeState(flinkSnapshot);
      nativeHarness.open();
      flink.open();
      // Canonical restore retains negative and zero bounds as well as their row state.
      compare(
          nativeHarness,
          flink,
          rank,
          7000,
          row(1, 40, 2, 3),
          row(2, 40, 2, 1),
          row(3, 40, 2, 0),
          row(4, 40, 2, 2));
      nativeSnapshot = transition.snapshot(nativeHarness);
      flinkSnapshot = flink.snapshot(3, 3);
    }
    try (var nativeHarness = nativeHarness(rank, transition.targetRocks, updateBefore);
        var flink = flinkHarness(rank, updateBefore)) {
      nativeHarness.initializeState(nativeSnapshot);
      flink.initializeState(flinkSnapshot);
      nativeHarness.open();
      flink.open();
      compare(
          nativeHarness,
          flink,
          rank,
          9000,
          row(1, 10, 1, 3),
          row(2, 10, 1, 1),
          row(3, 10, 1, 0),
          row(4, 10, 1, 2));
    }
  }

  @ParameterizedTest
  @MethodSource("transitions")
  void changingBoundsSurviveScaleOutAndBack(
      Transition transition, boolean rank, boolean updateBefore) throws Exception {
    long[][] keys = keysForTwoSubtasks(2);
    try (var flink = flinkHarness(rank, updateBefore)) {
      flink.open();
      OperatorSubtaskState initial;
      try (var before = nativeHarness(rank, transition.sourceRocks, updateBefore)) {
        before.open();
        for (long[] taskKeys : keys) {
          compare(
              before,
              flink,
              rank,
              5000,
              row(taskKeys[0], 10, 20, -1),
              row(taskKeys[1], 10, 20, 2),
              row(taskKeys[1], 20, 30, 9));
        }
        initial = canonical(before);
      }
      var states = new OperatorSubtaskState[2];
      for (int task = 0; task < 2; task++) {
        try (var scaled = nativeHarness(rank, transition.targetRocks, updateBefore, 2, task)) {
          scaled.initializeState(
              AbstractStreamOperatorTestHarness.repartitionOperatorState(
                  initial, MAX_PARALLELISM, 1, 2, task));
          scaled.open();
          compare(
              scaled,
              flink,
              rank,
              6000,
              row(keys[task][0], 10, 10, 3),
              row(keys[task][1], 20, 10, 0),
              row(keys[task][1], 30, 5, 7));
          states[task] = canonical(scaled);
        }
      }
      try (var merged = nativeHarness(rank, transition.sourceRocks, updateBefore)) {
        merged.initializeState(
            AbstractStreamOperatorTestHarness.repartitionOperatorState(
                AbstractStreamOperatorTestHarness.repackageState(states),
                MAX_PARALLELISM,
                2,
                1,
                0));
        merged.open();
        for (long[] taskKeys : keys) {
          compare(
              merged,
              flink,
              rank,
              9000,
              row(taskKeys[0], 10, 5, 2),
              row(taskKeys[1], 10, 1, -1),
              row(taskKeys[1], 30, 0, 4));
        }
      }
    }
  }

  private static java.util.stream.Stream<Arguments> ttlRescales() {
    return java.util.stream.Stream.of(Transition.MEMORY_TO_ROCKSDB, Transition.ROCKSDB_TO_MEMORY)
        .flatMap(transition -> java.util.stream.Stream.of(false, true)
            .map(tied -> Arguments.of(transition, tied)));
  }

  @ParameterizedTest
  @MethodSource("ttlRescales")
  void dirtyRowTtlAgesSurviveScaleOutAndBack(Transition transition, boolean tied) throws Exception {
    // The harness clock drives durable TTL. Keep the live cache far from wall-clock expiry
    // while the native and stock harnesses take their snapshots at different times.
    long ttlMillis = Duration.ofHours(1).toMillis();
    long insertedAt = 5 * ttlMillis;
    long updatedAt = insertedAt + ttlMillis / 2;
    long initialSnapshotAt = insertedAt + 3 * ttlMillis / 4;
    long scaleOutAt = insertedAt + ttlMillis;
    long scaledSnapshotAt = scaleOutAt + 2 * ttlMillis / 5;
    long scaleInAt = scaleOutAt + (tied ? 3 * ttlMillis / 5 : 3 * ttlMillis / 4);
    long[][] keys = keysForTwoSubtasks(1);
    OperatorSubtaskState initial;
    OperatorSubtaskState stockState;
    try (var candidate =
            nativeHarness(true, transition.sourceRocks, true, 1, 0, ttlMillis, 10000, tied);
        var stock = flinkHarness(true, true, ttlMillis, 10000, transition.sourceRocks)) {
      candidate.open();
      stock.open();
      for (long[] task : keys) {
        long key = task[0];
        if (tied) {
          compare(candidate, stock, true, insertedAt,
              row(key, 10, 10, 100), row(key, 11, 10, 100), row(key, 255, 10, 100));
        } else {
          compare(candidate, stock, true, insertedAt, row(key, 10, 10, 1));
        }
      }
      if (tied) {
        candidate.snapshot(1, insertedAt).discardState();
        stock.snapshot(1, insertedAt).discardState();
        for (long[] task : keys) {
          long key = task[0];
          compare(candidate, stock, true, updatedAt, row(key, 11, 10, 101), row(key, 255, 10, 101));
        }
      }
      candidate.setProcessingTime(initialSnapshotAt);
      stockRows(stock, initialSnapshotAt);
      initial = canonical(candidate, 2, initialSnapshotAt);
      stockState = canonical(stock, 2, initialSnapshotAt);
    }
    var scaledStates = new OperatorSubtaskState[2];
    try (var stock = flinkHarness(true, true, ttlMillis, 10000, transition.targetRocks)) {
      stockRows(stock, scaleOutAt);
      stock.initializeState(stockState);
      stock.open();
      for (int task = 0; task < 2; task++) {
        try (var candidate = nativeHarness(
            true, transition.targetRocks, true, 2, task, ttlMillis, 10000, tied)) {
          candidate.setProcessingTime(scaleOutAt);
          candidate.initializeState(AbstractStreamOperatorTestHarness.repartitionOperatorState(
              initial, MAX_PARALLELISM, 1, 2, task));
          candidate.open();
          long key = keys[task][0];
          compare(candidate, stock, true, scaleOutAt,
              tied ? row(key, 256, 10, 100) : row(key, 20, 20, 4));
          candidate.setProcessingTime(scaledSnapshotAt);
          scaledStates[task] = canonical(candidate, 3, scaledSnapshotAt);
        }
      }
      stockRows(stock, scaledSnapshotAt);
      stockState = canonical(stock, 3, scaledSnapshotAt);
    }
    try (var candidate =
            nativeHarness(true, transition.sourceRocks, true, 1, 0, ttlMillis, 10000, tied);
        var stock = flinkHarness(true, true, ttlMillis, 10000, transition.sourceRocks)) {
      candidate.setProcessingTime(scaleInAt);
      stockRows(stock, scaleInAt);
      candidate.initializeState(AbstractStreamOperatorTestHarness.repartitionOperatorState(
          AbstractStreamOperatorTestHarness.repackageState(scaledStates), MAX_PARALLELISM, 2, 1, 0));
      stock.initializeState(stockState);
      candidate.open();
      stock.open();
      for (long[] task : keys) {
        compare(candidate, stock, true, scaleInAt, row(task[0], 30, 30, tied ? 100 : 4));
      }
    }
  }

  private static long[][] keysForTwoSubtasks(int each) {
    long[][] keys = new long[2][each];
    int[] counts = new int[2];
    var serializer = new RowDataSerializer(new BigIntType());
    for (long key = 0; counts[0] < each || counts[1] < each; key++) {
      int group = KeyGroupRangeAssignment.computeKeyGroupForKeyHash(
          serializer.toBinaryRow(GenericRowData.of(key)).hashCode(), MAX_PARALLELISM);
      int task = KeyGroupRangeAssignment.computeOperatorIndexForKeyGroup(MAX_PARALLELISM, 2, group);
      if (counts[task] < each) keys[task][counts[task]++] = key;
    }
    return keys;
  }

  private static OperatorSubtaskState canonical(AbstractStreamOperatorTestHarness<?> harness)
      throws Exception {
    return canonical(harness, 1, 1);
  }

  private static OperatorSubtaskState canonical(
      AbstractStreamOperatorTestHarness<?> harness, long checkpoint, long now) throws Exception {
    return harness
        .snapshotWithLocalState(checkpoint, now, SavepointType.savepoint(SavepointFormatType.CANONICAL))
        .getJobManagerOwnedState();
  }

  private static java.util.stream.Stream<Arguments> transitions() {
    List<Arguments> cases = new ArrayList<>();
    for (Transition transition : Transition.values()) {
      for (boolean rank : new boolean[] {false, true}) {
        for (boolean updateBefore : new boolean[] {false, true}) {
          cases.add(Arguments.of(transition, rank, updateBefore));
        }
      }
    }
    return cases.stream();
  }

  private static void compare(
      KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> nativeHarness,
      KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> flink,
      boolean rank,
      long now,
      RowData... rows)
      throws Exception {
    nativeHarness.setProcessingTime(now);
    nativeHarness.setStateTtlProcessingTime(now);
    flink.setProcessingTime(now);
    flink.setStateTtlProcessingTime(now);
    var serializer = new RowDataSerializer(INPUT);
    for (RowData row : rows) flink.processElement(new StreamRecord<>(serializer.copy(row)));
    try (var allocator = new RootAllocator()) {
      nativeHarness.processElement(
          new StreamRecord<>(
              new ArrowBatch(
                  RowDataArrowConverter.write(List.of(rows), INPUT, allocator, true),
                  nativeHarness.getEnvironment().getTaskInfo().getIndexOfThisSubtask())));
      List<List<Object>> actual = new ArrayList<>();
      RowType output =
          rank
              ? RowType.of(
                  new BigIntType(),
                  new BigIntType(),
                  new BigIntType(),
                  new BigIntType(),
                  new BigIntType())
              : INPUT;
      while (!nativeHarness.getOutput().isEmpty()) {
        Object event = nativeHarness.getOutput().poll();
        if (event instanceof StreamRecord<?>) {
          StreamRecord<?> record = ((StreamRecord<?>) event);

          try (var root = ((ArrowBatch) record.getValue()).root()) {
            for (RowData row : RowDataArrowConverter.read(root, output)) actual.add(values(row));
          }
        }
      }
      List<List<Object>> expected = new ArrayList<>();
      while (!flink.getOutput().isEmpty()) {
        Object event = flink.getOutput().poll();
        if (event instanceof StreamRecord<?>) {
          StreamRecord<?> record = ((StreamRecord<?>) event);
          expected.add(values((RowData) record.getValue()));
        }
      }
      assertEquals(expected, actual, "rank=" + rank + ", time=" + now);
    }
  }

  private static List<Object> values(RowData row) {
    List<Object> values = new ArrayList<>();
    values.add(row.getRowKind());
    for (int i = 0; i < row.getArity(); i++) values.add(row.getLong(i));
    return values;
  }

  private static RowData row(long key, long id, long score, long bound) {
    return GenericRowData.of(key, id, score, bound);
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      nativeHarness(boolean rank, boolean rocks, boolean updateBefore) throws Exception {
    return nativeHarness(rank, rocks, updateBefore, 1, 0);
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      nativeHarness(boolean rank, boolean rocks, boolean updateBefore, int parallelism, int task)
          throws Exception {
    return nativeHarness(rank, rocks, updateBefore, parallelism, task, 0, 10000);
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      nativeHarness(boolean rank, boolean rocks, boolean updateBefore, int parallelism, int task,
          long ttlMillis, long cacheSize) throws Exception {
    return nativeHarness(rank, rocks, updateBefore, parallelism, task, ttlMillis, cacheSize, false);
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      nativeHarness(boolean rank, boolean rocks, boolean updateBefore, int parallelism, int task,
          long ttlMillis, long cacheSize, boolean tiedRowKeyOrder) throws Exception {
    var operator =
        new NativeColumnarTopNOperator(
            new int[] {0},
            new int[] {-1},
            INPUT,
            new int[] {2},
            new int[] {1},
            new int[] {1},
            0,
            Long.MAX_VALUE,
            rank,
            false,
            new int[] {0, 1},
            new int[] {-1, -1},
            updateBefore,
            false,
            -1,
            ttlMillis,
            MAX_PARALLELISM,
            3,
            true);
    operator.setRankCacheSize(cacheSize);
    operator.setTiedRowKeyOrder(tiedRowKeyOrder);
    int[] stateKeys = FlinkKeyGroupUtils.stateKeysForSubtasks(MAX_PARALLELISM, parallelism);
    var harness =
        new KeyedOneInputStreamOperatorTestHarness<>(
            operator,
            batch -> stateKeys[batch.destination()],
            Types.INT,
            MAX_PARALLELISM,
            parallelism,
            task);
    if (rocks) {
      harness.setStateBackend(rocksBackend());
    }
    harness.setup(new ArrowBatchSerializer());
    return harness;
  }

  private static org.apache.flink.runtime.state.StateBackend rocksBackend() throws Exception {
    var config = new Configuration();
    config.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
    return new RocksDBNativeStateBackendFactory().createFromConfig(
        config, FlinkUpdateFastFirstBoundOperatorTest.class.getClassLoader());
  }

  private static KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> flinkHarness(
      boolean rank, boolean updateBefore) throws Exception {
    return flinkHarness(rank, updateBefore, 0);
  }

  private static KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> flinkHarness(
      boolean rank, boolean updateBefore, long ttlMillis) throws Exception {
    return flinkHarness(rank, updateBefore, ttlMillis, 10000);
  }

  private static KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> flinkHarness(
      boolean rank, boolean updateBefore, long ttlMillis, long cacheSize) throws Exception {
    return flinkHarness(rank, updateBefore, ttlMillis, cacheSize, false);
  }

  private static KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> flinkHarness(
      boolean rank, boolean updateBefore, long ttlMillis, long cacheSize, boolean rocks) throws Exception {
    var comparator =
        new GeneratedRecordComparator("", "", new Object[0]) {
          @Override
          public RecordComparator newInstance(ClassLoader loader) {
            return (left, right) -> Long.compare(left.getLong(0), right.getLong(0));
          }
        };
    AbstractTopNFunction function =
        new UpdatableTopNFunction(
            StateConfigUtil.createTtlConfig(ttlMillis),
            InternalTypeInfo.of(INPUT),
            new LongKey(0, 1),
            comparator,
            new LongKey(2),
            RankType.ROW_NUMBER,
            new VariableRankRange(3),
            updateBefore,
            rank,
            cacheSize);
    var operator = new KeyedProcessOperator<RowData, RowData, RowData>(function);
    function.setKeyContext(operator);
    var key = new LongKey(0);
    var harness =
        new KeyedOneInputStreamOperatorTestHarness<>(
            operator, key, key.getProducedType(), MAX_PARALLELISM, 1, 0);
    if (rocks) harness.setStateBackend(rocksBackend());
    harness.setup(
        new RowDataSerializer(
            rank
                ? RowType.of(
                    new BigIntType(),
                    new BigIntType(),
                    new BigIntType(),
                    new BigIntType(),
                    new BigIntType())
                : INPUT));
    return harness;
  }

  private static class LongKey implements RowDataKeySelector {
    private final int[] indices;
    private final RowType type;
    private final RowDataSerializer serializer;

    LongKey(int... indices) {
      this.indices = indices;
      var types = new BigIntType[indices.length];
      java.util.Arrays.setAll(types, ignored -> new BigIntType());
      type = RowType.of(types);
      serializer = new RowDataSerializer(type);
    }

    @Override
    public RowData getKey(RowData row) {
      var projected = new GenericRowData(indices.length);
      for (int i = 0; i < indices.length; i++) projected.setField(i, row.getLong(indices[i]));
      return serializer.toBinaryRow(projected).copy();
    }

    @Override
    public InternalTypeInfo<RowData> getProducedType() {
      return InternalTypeInfo.of(type);
    }

    public RowDataKeySelector copy() {
      return new LongKey(indices);
    }
  }

  private enum Transition {
    MEMORY_CHECKPOINT(false, false),
    ROCKSDB_CHECKPOINT(true, true),
    MEMORY_TO_ROCKSDB(false, true),
    ROCKSDB_TO_MEMORY(true, false);

    final boolean sourceRocks;
    final boolean targetRocks;

    Transition(boolean sourceRocks, boolean targetRocks) {
      this.sourceRocks = sourceRocks;
      this.targetRocks = targetRocks;
    }

    OperatorSubtaskState snapshot(AbstractStreamOperatorTestHarness<?> harness) throws Exception {
      return snapshot(harness, 1, 1);
    }

    OperatorSubtaskState snapshot(AbstractStreamOperatorTestHarness<?> harness, long id, long now)
        throws Exception {
      if (sourceRocks != targetRocks) return canonical(harness, id, now);
      var snapshot = harness.snapshot(id, now);
      if (sourceRocks)
        assertInstanceOf(
            IncrementalRemoteKeyedStateHandle.class,
            snapshot.getManagedKeyedState().iterator().next());
      harness.notifyOfCompletedCheckpoint(id);
      return snapshot;
    }
  }
}
