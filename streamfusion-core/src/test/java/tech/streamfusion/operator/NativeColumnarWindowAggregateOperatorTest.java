package tech.streamfusion.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tech.streamfusion.planner.FlinkKeyGroupUtils;

/**
 * The columnar window operator (Arrow-batch input) produces the same window aggregates the row-fed
 * operator did — proving the columnar input extraction (time nanos→millis, value, keys) and the
 * Arrow-batch emit (the window-result reshape, with the bounds rendered as session-local
 * timestamps) are correct. Output is now an Arrow batch shaped to the output row type; read it back
 * with the boundary converter, as the dedicated transpose operator does.
 */
class NativeColumnarWindowAggregateOperatorTest {
  private static final int MAX_PARALLELISM = 128;

  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
  void processingTimeTimestampExtremaPreserveDigitsAndTimersAfterRestore(boolean rocks)
      throws Exception {
    RowType input =
        RowType.of(new BigIntType(), new TimestampType(9), new LocalZonedTimestampType(3));
    RowType output =
        RowType.of(
            new BigIntType(),
            new TimestampType(9),
            new LocalZonedTimestampType(9),
            new TimestampType(3),
            new TimestampType(3));
    TimestampData early = TimestampData.fromEpochMillis(-62135596800000L, 1);
    TimestampData late = TimestampData.fromEpochMillis(253402300799999L, 999999);
    OperatorSubtaskState snapshot;
    try (BufferAllocator allocator = new RootAllocator();
        var before = temporalProctimeHarness(output, rocks)) {
      before.setup(new ArrowBatchSerializer());
      before.open();
      before.setProcessingTime(500);
      before.processElement(
          new StreamRecord<>(
              new ArrowBatch(
                  RowDataArrowConverter.write(
                      List.of(
                          GenericRowData.of(
                              1L,
                              TimestampData.fromEpochMillis(-1, 999999),
                              TimestampData.fromEpochMillis(9999)),
                          GenericRowData.of(1L, null, TimestampData.fromEpochMillis(9999)),
                          GenericRowData.of(2L, null, TimestampData.fromEpochMillis(9999))),
                      input,
                      allocator))));
      snapshot = before.snapshot(1, 1);
      assertTrue(before.getOutput().isEmpty());
    }
    try (BufferAllocator allocator = new RootAllocator();
        var restored = temporalProctimeHarness(output, rocks)) {
      restored.setup(new ArrowBatchSerializer());
      restored.initializeState(snapshot);
      restored.open();
      restored.setProcessingTime(800);
      restored.processElement(
          new StreamRecord<>(
              new ArrowBatch(
                  RowDataArrowConverter.write(
                      List.of(
                          GenericRowData.of(1L, early, TimestampData.fromEpochMillis(-9999)),
                          GenericRowData.of(1L, late, TimestampData.fromEpochMillis(-9999)),
                          GenericRowData.of(2L, null, TimestampData.fromEpochMillis(-9999))),
                      input,
                      allocator))));
      restored.setProcessingTime(998);
      assertTrue(restored.getOutput().isEmpty());
      restored.setProcessingTime(999);
      List<List<Object>> rows = new ArrayList<>();
      while (!restored.getOutput().isEmpty()) {
        Object event = restored.getOutput().poll();
        if (event instanceof StreamRecord<?>) {
          try (var root = ((ArrowBatch) ((StreamRecord<?>) event).getValue()).root()) {
            for (RowData row : RowDataArrowConverter.read(root, output)) {
              rows.add(
                  java.util.Arrays.asList(
                      row.getRowKind(),
                      row.getLong(0),
                      row.isNullAt(1) ? null : row.getTimestamp(1, 9),
                      row.isNullAt(2) ? null : row.getTimestamp(2, 9),
                      row.getTimestamp(3, 3).getMillisecond(),
                      row.getTimestamp(4, 3).getMillisecond()));
            }
          }
        }
      }
      rows.sort(java.util.Comparator.comparingLong(row -> (Long) row.get(1)));
      assertEquals(
          List.of(
              java.util.Arrays.asList(
                  org.apache.flink.types.RowKind.INSERT, 1L, early, late, 0L, 1000L),
              java.util.Arrays.asList(
                  org.apache.flink.types.RowKind.INSERT, 2L, null, null, 0L, 1000L)),
          rows);
    }
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      temporalProctimeHarness(RowType output, boolean rocks) throws Exception {
    var harness =
        rawHarness(
            new NativeColumnarWindowAggregateOperator(
                false,
                1000,
                1000,
                2,
                new int[] {1, 1},
                new int[] {0},
                new int[] {0},
                new int[] {1009, 1009},
                new int[] {1, 2},
                "UTC",
                output,
                true,
                new int[] {-1},
                MAX_PARALLELISM));
    if (rocks)
      harness.setStateBackend(
          new tech.streamfusion.state.RocksDBNativeStateBackendFactory()
              .createFromConfig(
                  new org.apache.flink.configuration.Configuration(),
                  NativeColumnarWindowAggregateOperatorTest.class.getClassLoader()));
    return harness;
  }

  @Test
  void processingTimeStringExtremaUseTheExistingClockWindows() throws Exception {
    RowType input = RowType.of(new VarCharType(), new LocalZonedTimestampType(3));
    RowType output =
        RowType.of(
            new VarCharType(), new VarCharType(), new TimestampType(3), new TimestampType(3));
    for (int shape = 0; shape < 3; shape++) {
      long size = (shape + 1) * 1000L;
      var operator =
          new NativeColumnarWindowAggregateOperator(
              shape == 2,
              size,
              1000,
              1,
              new int[] {0, 0},
              new int[0],
              new int[0],
              new int[] {3, 3},
              new int[] {1, 2},
              "UTC",
              output,
              true,
              new int[0],
              MAX_PARALLELISM);
      try (BufferAllocator allocator = new RootAllocator();
          var harness = rawHarness(operator)) {
        harness.setup(new ArrowBatchSerializer());
        harness.open();
        harness.setProcessingTime(500);
        List<RowData> rows = new ArrayList<>();
        for (String value : new String[] {null, "z", "", "\ud83d\ude00"}) {
          rows.add(
              GenericRowData.of(
                  value == null ? null : StringData.fromString(value),
                  TimestampData.fromEpochMillis(0)));
        }
        harness.processElement(
            new StreamRecord<>(
                new ArrowBatch(RowDataArrowConverter.write(rows, input, allocator))));
        harness.setProcessingTime(999);
        List<List<Object>> actual = new ArrayList<>();
        while (!harness.getOutput().isEmpty()) {
          Object event = harness.getOutput().poll();
          if (event instanceof StreamRecord<?>) {
            StreamRecord<?> record = (StreamRecord<?>) event;
            try (VectorSchemaRoot root = ((ArrowBatch) record.getValue()).root()) {
              for (RowData row : RowDataArrowConverter.read(root, output)) {
                actual.add(
                    List.of(
                        row.getString(0).toString(),
                        row.getString(1).toString(),
                        row.getTimestamp(2, 3).getMillisecond(),
                        row.getTimestamp(3, 3).getMillisecond()));
              }
            }
          }
        }
        assertEquals(List.of(List.of("", "\ud83d\ude00", shape == 1 ? -1000L : 0L, 1000L)), actual);
      }
    }
  }

  // Input schema [value BIGINT, rt TIMESTAMP_LTZ(3)]; output [total BIGINT, window_start,
  // window_end].
  private static final RowType SCHEMA =
      RowType.of(
          new LogicalType[] {new BigIntType(), new LocalZonedTimestampType(3)},
          new String[] {"value", "rt"});

  private static final RowType OUTPUT =
      RowType.of(
          new LogicalType[] {new BigIntType(), new TimestampType(3), new TimestampType(3)},
          new String[] {"total", "window_start", "window_end"});

  private static final RowType LEGACY_EVENT_OUTPUT =
      RowType.of(
          new LogicalType[] {
            new BigIntType(),
            new TimestampType(3),
            new TimestampType(3),
            new LocalZonedTimestampType(3),
            new LocalZonedTimestampType(3)
          },
          new String[] {"total", "window_start", "window_end", "rowtime", "proctime"});

  private static final RowType LEGACY_PROCTIME_OUTPUT =
      RowType.of(
          new LogicalType[] {
            new BigIntType(),
            new TimestampType(3),
            new TimestampType(3),
            new LocalZonedTimestampType(3)
          },
          new String[] {"total", "window_start", "window_end", "proctime"});

  private static final RowType LEGACY_NO_PROPERTIES_OUTPUT =
      RowType.of(new LogicalType[] {new BigIntType()}, new String[] {"total"});

  // [key BIGINT, value BIGINT, rt TIMESTAMP_LTZ(3)] / [key, total, window_start, window_end].
  private static final RowType KEYED_SCHEMA =
      RowType.of(
          new LogicalType[] {new BigIntType(), new BigIntType(), new LocalZonedTimestampType(3)},
          new String[] {"key", "value", "rt"});

  private static final RowType KEYED_OUTPUT =
      RowType.of(
          new LogicalType[] {
            new BigIntType(), new BigIntType(), new TimestampType(3), new TimestampType(3)
          },
          new String[] {"key", "total", "window_start", "window_end"});

  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
  void processingTimeStringExtremaContinueAfterRestore(boolean rocks) throws Exception {
    RowType input =
        RowType.of(
            new BigIntType(),
            new VarCharType(VarCharType.MAX_LENGTH),
            new LocalZonedTimestampType(3));
    RowType output =
        RowType.of(
            new BigIntType(),
            new VarCharType(VarCharType.MAX_LENGTH),
            new VarCharType(VarCharType.MAX_LENGTH),
            new TimestampType(3),
            new TimestampType(3));
    OperatorSubtaskState snapshot;
    try (BufferAllocator allocator = new RootAllocator();
        var before = stringProctimeHarness(output, rocks)) {
      before.setup(new ArrowBatchSerializer());
      before.open();
      before.setProcessingTime(500);
      before.processElement(
          new StreamRecord<>(
              new ArrowBatch(
                  RowDataArrowConverter.write(
                      List.of(
                          GenericRowData.of(
                              1L, StringData.fromString("z"), TimestampData.fromEpochMillis(9999)),
                          GenericRowData.of(1L, null, TimestampData.fromEpochMillis(9999)),
                          GenericRowData.of(2L, null, TimestampData.fromEpochMillis(9999))),
                      input,
                      allocator))));
      snapshot = before.snapshot(1L, 1L);
      assertTrue(before.getOutput().isEmpty());
    }
    String wide = "\u4e2d".repeat(1024);
    try (BufferAllocator allocator = new RootAllocator();
        var restored = stringProctimeHarness(output, rocks)) {
      restored.setup(new ArrowBatchSerializer());
      restored.initializeState(snapshot);
      restored.open();
      restored.setProcessingTime(800);
      restored.processElement(
          new StreamRecord<>(
              new ArrowBatch(
                  RowDataArrowConverter.write(
                      List.of(
                          GenericRowData.of(
                              1L, StringData.fromString(""), TimestampData.fromEpochMillis(-9999)),
                          GenericRowData.of(
                              1L,
                              StringData.fromString(wide),
                              TimestampData.fromEpochMillis(-9999)),
                          GenericRowData.of(2L, null, TimestampData.fromEpochMillis(-9999))),
                      input,
                      allocator))));
      restored.setProcessingTime(998);
      assertTrue(restored.getOutput().isEmpty());
      restored.setProcessingTime(999);
      List<List<Object>> rows = new ArrayList<>();
      while (!restored.getOutput().isEmpty()) {
        Object event = restored.getOutput().poll();
        if (event instanceof StreamRecord<?>) {
          try (var root = ((ArrowBatch) ((StreamRecord<?>) event).getValue()).root()) {
            for (RowData row : RowDataArrowConverter.read(root, output)) {
              rows.add(
                  java.util.Arrays.asList(
                      row.getRowKind(),
                      row.getLong(0),
                      row.isNullAt(1) ? null : row.getString(1).toString(),
                      row.isNullAt(2) ? null : row.getString(2).toString(),
                      row.getTimestamp(3, 3).getMillisecond(),
                      row.getTimestamp(4, 3).getMillisecond()));
            }
          }
        }
      }
      rows.sort(java.util.Comparator.comparingLong(row -> (Long) row.get(1)));
      assertEquals(
          List.of(
              java.util.Arrays.asList(
                  org.apache.flink.types.RowKind.INSERT, 1L, "", wide, 0L, 1000L),
              java.util.Arrays.asList(
                  org.apache.flink.types.RowKind.INSERT, 2L, null, null, 0L, 1000L)),
          rows);
    }
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      stringProctimeHarness(RowType output, boolean rocks) throws Exception {
    var harness =
        rawHarness(
            new NativeColumnarWindowAggregateOperator(
                false,
                1000,
                1000,
                2,
                new int[] {1, 1},
                new int[] {0},
                new int[] {0},
                new int[] {3, 3},
                new int[] {1, 2},
                "UTC",
                output,
                true,
                new int[] {-1},
                MAX_PARALLELISM));
    if (rocks)
      harness.setStateBackend(
          new tech.streamfusion.state.RocksDBNativeStateBackendFactory()
              .createFromConfig(
                  new org.apache.flink.configuration.Configuration(),
                  NativeColumnarWindowAggregateOperatorTest.class.getClassLoader()));
    return harness;
  }

  @Test
  void proctimeRowsAtAFiredTimersClockAreNotLate() throws Exception {
    try (BufferAllocator allocator = new RootAllocator();
        var harness = rawHarness(operator(OUTPUT, true))) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      harness.setProcessingTime(500);
      harness.processElement(new StreamRecord<>(batch(allocator, event(1, 0))));
      harness.setProcessingTime(999);
      assertEquals(List.of(row(1, 0, 1000)), collect(harness));
      harness.processElement(new StreamRecord<>(batch(allocator, event(2, 0))));
      harness.prepareSnapshotPreBarrier(1);
      harness.setProcessingTime(1000);
      assertEquals(List.of(row(2, 0, 1000)), collect(harness));
    }
  }

  @Test
  void closesAtTheLastMillisecondAndRejectsSubsequentLateRows() throws Exception {
    NativeColumnarWindowAggregateOperator operator = operator(OUTPUT, false);
    try (BufferAllocator allocator = new RootAllocator();
        var harness = rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      harness.processElement(new StreamRecord<>(batch(allocator, event(1, 0))));
      harness.processWatermark(new Watermark(998));
      assertEquals(List.of(), collect(harness));
      harness.processWatermark(new Watermark(999));
      assertEquals(List.of(row(1, 0, 1000)), collect(harness));
      harness.processElement(new StreamRecord<>(batch(allocator, event(2, 500))));
      harness.processWatermark(new Watermark(1000));
      assertEquals(List.of(), collect(harness));
    }
  }

  @Test
  void nullableFiltersPreserveWindowLivenessAcrossArrowVectorGrowth() throws Exception {
    RowType output =
        RowType.of(
            new BigIntType(),
            new BigIntType(),
            new BigIntType(),
            new TimestampType(3),
            new TimestampType(3));
    var operator =
        new NativeColumnarWindowAggregateOperator(
            false,
            1000,
            1000,
            1,
            new int[] {-1, 0, -1},
            new int[] {2, 3, -1},
            new int[0],
            new int[0],
            new int[] {0, 0, 0},
            new int[] {
              NativeWindowOperatorCore.KIND_RETRACT_COUNT,
              NativeWindowOperatorCore.KIND_RETRACT_SUM,
              NativeWindowOperatorCore.KIND_LIVE_COUNT
            },
            "UTC",
            true,
            "UTC",
            output,
            false,
            new int[0],
            MAX_PARALLELISM);
    try (BufferAllocator allocator = new RootAllocator();
        var harness = rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      BigIntVector value = new BigIntVector("value", allocator);
      TimeStampVector rt =
          (TimeStampVector)
              new Field(
                      "rt",
                      FieldType.nullable(new ArrowType.Timestamp(TimeUnit.MILLISECOND, null)),
                      List.of())
                  .createVector(allocator);
      BitVector accepted = new BitVector("accepted", allocator);
      BitVector unknown = new BitVector("unknown", allocator);
      VectorSchemaRoot input = VectorSchemaRoot.of(value, rt, accepted, unknown);
      input.allocateNew();
      for (int i = 0; i < 8193; i++) {
        value.setSafe(i, 1);
        rt.setSafe(i, 1);
        accepted.setSafe(i, i % 3 == 2 ? 0 : 1);
        if (i % 3 == 0) accepted.setNull(i);
        unknown.setSafe(i, 1);
        unknown.setNull(i);
      }
      input.setRowCount(8193);
      harness.processElement(new StreamRecord<>(new ArrowBatch(input)));
      harness.processWatermark(new Watermark(1000));
      try (VectorSchemaRoot root = outputRoot(harness)) {
        RowData row = RowDataArrowConverter.read(root, output).get(0);
        assertEquals(1, root.getRowCount());
        assertEquals(2731, row.getLong(0));
        assertTrue(row.isNullAt(1));
        assertEquals(8193, row.getLong(2));
      }
    }
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
    "false,false",
    "true,false",
    "false,true",
    "true,true"
  })
  void filteredAggregatesRestoreIndependentStateAndEmptySelections(boolean rocks, boolean distinct)
      throws Exception {
    RowType input =
        RowType.of(
            new BigIntType(),
            new LocalZonedTimestampType(3),
            new org.apache.flink.table.types.logical.BooleanType(),
            new org.apache.flink.table.types.logical.BooleanType());
    RowType output =
        RowType.of(new BigIntType(), new BigIntType(), new TimestampType(3), new TimestampType(3));
    OperatorSubtaskState checkpoint;
    try (BufferAllocator allocator = new RootAllocator();
        var before = filteredHarness(output, rocks, distinct)) {
      before.setup(new ArrowBatchSerializer());
      before.open();
      before.processElement(
          new StreamRecord<>(
              new ArrowBatch(
                  RowDataArrowConverter.write(
                      List.of(
                          GenericRowData.of(10L, TimestampData.fromEpochMillis(1), true, false),
                          GenericRowData.of(20L, TimestampData.fromEpochMillis(1), false, true),
                          GenericRowData.of(-999L, TimestampData.fromEpochMillis(1), null, null),
                          GenericRowData.of(7L, TimestampData.fromEpochMillis(1001), false, null)),
                      input,
                      allocator))));
      checkpoint = before.snapshot(1L, 1L);
    }
    try (BufferAllocator allocator = new RootAllocator();
        var restored = filteredHarness(output, rocks, distinct)) {
      restored.setup(new ArrowBatchSerializer());
      restored.initializeState(checkpoint);
      restored.open();
      restored.processElement(
          new StreamRecord<>(
              new ArrowBatch(
                  RowDataArrowConverter.write(
                      List.of(
                          GenericRowData.of(5L, TimestampData.fromEpochMillis(1), true, false),
                          GenericRowData.of(10L, TimestampData.fromEpochMillis(1), true, true),
                          GenericRowData.of(999L, TimestampData.fromEpochMillis(1), false, null)),
                      input,
                      allocator))));
      restored.processWatermark(new Watermark(2000));
      List<RowData> rows = new ArrayList<>();
      while (!restored.getOutput().isEmpty()) {
        Object event = restored.getOutput().poll();
        if (event instanceof StreamRecord<?>) {
          StreamRecord<?> record = ((StreamRecord<?>) event);

          try (var root = ((ArrowBatch) record.getValue()).root()) {
            rows.addAll(RowDataArrowConverter.read(root, output));
          }
        }
      }
      rows.sort(java.util.Comparator.comparingLong(row -> row.getTimestamp(2, 3).getMillisecond()));
      assertEquals(2, rows.size());
      assertEquals(distinct ? 2L : 5L, rows.get(0).getLong(0));
      assertEquals(distinct ? 2L : 20L, rows.get(0).getLong(1));
      assertEquals(0L, rows.get(0).getTimestamp(2, 3).getMillisecond());
      if (distinct) {
        assertEquals(0L, rows.get(1).getLong(0));
        assertEquals(0L, rows.get(1).getLong(1));
      } else {
        assertTrue(rows.get(1).isNullAt(0));
        assertTrue(rows.get(1).isNullAt(1));
      }
      assertEquals(1000L, rows.get(1).getTimestamp(2, 3).getMillisecond());
    }
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      filteredHarness(RowType output, boolean rocks, boolean distinct) throws Exception {
    return filteredHarness(output, rocks, distinct, false);
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      filteredHarness(RowType output, boolean rocks, boolean distinct, boolean proctime)
          throws Exception {
    var operator =
        new NativeColumnarWindowAggregateOperator(
            false,
            1000,
            1000,
            proctime ? -1 : 1,
            new int[] {0, 0},
            new int[] {2, 3},
            new int[0],
            new int[0],
            new int[] {0, 0},
            distinct ? new int[] {7, 7} : new int[] {1, 2},
            "UTC",
            true,
            "UTC",
            output,
            proctime,
            new int[0],
            MAX_PARALLELISM);
    var harness = rawHarness(operator);
    if (rocks)
      harness.setStateBackend(
          new tech.streamfusion.state.RocksDBNativeStateBackendFactory()
              .createFromConfig(
                  new org.apache.flink.configuration.Configuration(),
                  NativeColumnarWindowAggregateOperatorTest.class.getClassLoader()));
    return harness;
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
    "false,false",
    "true,false",
    "false,true",
    "true,true"
  })
  void processingTimeFiltersSurviveRecoveryAndPreserveEmptyWindows(boolean rocks, boolean distinct)
      throws Exception {
    RowType input =
        RowType.of(
            new BigIntType(),
            new LocalZonedTimestampType(3),
            new org.apache.flink.table.types.logical.BooleanType(),
            new org.apache.flink.table.types.logical.BooleanType());
    RowType output =
        RowType.of(new BigIntType(), new BigIntType(), new TimestampType(3), new TimestampType(3));
    OperatorSubtaskState checkpoint;
    try (BufferAllocator allocator = new RootAllocator();
        var before = filteredHarness(output, rocks, distinct, true)) {
      before.setup(new ArrowBatchSerializer());
      before.open();
      before.setProcessingTime(500);
      before.processElement(
          new StreamRecord<>(
              new ArrowBatch(
                  RowDataArrowConverter.write(
                      List.of(
                          GenericRowData.of(10L, TimestampData.fromEpochMillis(1), true, false),
                          GenericRowData.of(20L, TimestampData.fromEpochMillis(1), false, true),
                          GenericRowData.of(-999L, TimestampData.fromEpochMillis(1), null, null)),
                      input,
                      allocator))));
      checkpoint = before.snapshot(1, 0);
    }
    try (BufferAllocator allocator = new RootAllocator();
        var restored = filteredHarness(output, rocks, distinct, true)) {
      restored.setup(new ArrowBatchSerializer());
      restored.initializeState(checkpoint);
      restored.setProcessingTime(800);
      restored.open();
      restored.processElement(
          new StreamRecord<>(
              new ArrowBatch(
                  RowDataArrowConverter.write(
                      List.of(
                          GenericRowData.of(5L, TimestampData.fromEpochMillis(1), true, false),
                          GenericRowData.of(10L, TimestampData.fromEpochMillis(1), true, true),
                          GenericRowData.of(999L, TimestampData.fromEpochMillis(1), false, null)),
                      input,
                      allocator))));
      restored.setProcessingTime(1000);
      restored.processElement(
          new StreamRecord<>(
              new ArrowBatch(
                  RowDataArrowConverter.write(
                      List.of(GenericRowData.of(7L, TimestampData.fromEpochMillis(1), false, null)),
                      input,
                      allocator))));
      restored.setProcessingTime(2000);
      var rows = new ArrayList<RowData>();
      while (!restored.getOutput().isEmpty()) {
        Object event = restored.getOutput().poll();
        if (event instanceof StreamRecord<?>) {
          try (var root = ((ArrowBatch) ((StreamRecord<?>) event).getValue()).root()) {
            rows.addAll(RowDataArrowConverter.read(root, output));
          }
        }
      }
      rows.sort(java.util.Comparator.comparingLong(row -> row.getTimestamp(2, 3).getMillisecond()));
      assertEquals(2, rows.size());
      assertEquals(distinct ? 2L : 5L, rows.get(0).getLong(0));
      assertEquals(distinct ? 2L : 20L, rows.get(0).getLong(1));
      assertEquals(0L, rows.get(0).getTimestamp(2, 3).getMillisecond());
      assertEquals(1000L, rows.get(1).getTimestamp(2, 3).getMillisecond());
      if (distinct) {
        assertEquals(0L, rows.get(1).getLong(0));
        assertEquals(0L, rows.get(1).getLong(1));
      } else {
        assertTrue(rows.get(1).isNullAt(0));
        assertTrue(rows.get(1).isNullAt(1));
      }
    }
  }

  @Test
  void emitsWindowAggregatesFromArrowBatches() throws Exception {
    NativeColumnarWindowAggregateOperator operator =
        new NativeColumnarWindowAggregateOperator(
            false,
            1000,
            1000,
            1,
            new int[] {0},
            new int[0],
            new int[0],
            new int[] {0},
            new int[] {0},
            "UTC",
            OUTPUT,
            false,
            new int[0],
            MAX_PARALLELISM);
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();

      harness.processElement(
          new StreamRecord<>(batch(allocator, event(1, 0), event(2, 500), event(3, 1000))));
      harness.processWatermark(new Watermark(1000));
      assertEquals(List.of(row(3, 0, 1000)), collect(harness));

      harness.processElement(new StreamRecord<>(batch(allocator, event(4, 1500), event(5, 2500))));
      harness.processWatermark(new Watermark(3000));
      assertEquals(List.of(row(7, 1000, 2000), row(5, 2000, 3000)), collect(harness));
    }
  }

  @Test
  void emitsLegacyEventTimeProperties() throws Exception {
    NativeColumnarWindowAggregateOperator operator = operator(LEGACY_EVENT_OUTPUT, false);
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      harness.processElement(new StreamRecord<>(batch(allocator, event(1, 0), event(2, 500))));
      harness.processWatermark(new Watermark(1000));

      try (VectorSchemaRoot root = outputRoot(harness)) {
        RowData result = RowDataArrowConverter.read(root, LEGACY_EVENT_OUTPUT).get(0);
        assertEquals(3L, result.getLong(0));
        assertEquals(0L, result.getTimestamp(1, 3).getMillisecond());
        assertEquals(1000L, result.getTimestamp(2, 3).getMillisecond());
        assertEquals(999L, result.getTimestamp(3, 3).getMillisecond());
        assertTrue(result.isNullAt(4));
      }
    }
  }

  @ParameterizedTest
  @EnumSource(TimeUnit.class)
  void negativeTimestampUsesItsMillisecondInEveryArrowUnit(TimeUnit unit) throws Exception {
    NativeColumnarWindowAggregateOperator operator =
        new NativeColumnarWindowAggregateOperator(
            false,
            1000,
            1000,
            1,
            new int[] {0},
            new int[0],
            new int[0],
            new int[] {0},
            new int[] {0},
            "UTC",
            OUTPUT,
            false,
            new int[0],
            MAX_PARALLELISM);
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      BigIntVector value = new BigIntVector("value", allocator);
      TimeStampVector rt =
          (TimeStampVector)
              new Field("rt", FieldType.nullable(new ArrowType.Timestamp(unit, null)), List.of())
                  .createVector(allocator);
      VectorSchemaRoot root = VectorSchemaRoot.of(value, rt);
      root.allocateNew();
      value.setSafe(0, 7);
      rt.setSafe(0, -1);
      root.setRowCount(1);
      harness.processElement(new StreamRecord<>(new ArrowBatch(root)));
      harness.processWatermark(new Watermark(0));
      assertEquals(List.of(row(7, -1000, 0)), collect(harness));
    }
  }

  @Test
  void emitsLegacyProctimePropertyAsNull() throws Exception {
    NativeColumnarWindowAggregateOperator operator =
        new NativeColumnarWindowAggregateOperator(
            false,
            1000,
            1000,
            1,
            new int[] {0},
            new int[0],
            new int[0],
            new int[] {0},
            new int[] {0},
            "Asia/Kolkata",
            true,
            "Asia/Kolkata",
            LEGACY_PROCTIME_OUTPUT,
            true,
            new int[0],
            MAX_PARALLELISM);
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      harness.setProcessingTime(500);
      harness.processElement(new StreamRecord<>(batch(allocator, event(3, 9000))));
      harness.setProcessingTime(1000);

      try (VectorSchemaRoot root = outputRoot(harness)) {
        RowData result = RowDataArrowConverter.read(root, LEGACY_PROCTIME_OUTPUT).get(0);
        assertEquals(3L, result.getLong(0));
        assertEquals(19_800_000L, result.getTimestamp(1, 3).getMillisecond());
        assertEquals(19_801_000L, result.getTimestamp(2, 3).getMillisecond());
        assertTrue(result.isNullAt(3));
      }
    }
  }

  @Test
  void emitsLegacyWindowWithoutProperties() throws Exception {
    NativeColumnarWindowAggregateOperator operator = operator(LEGACY_NO_PROPERTIES_OUTPUT, false);
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      harness.processElement(new StreamRecord<>(batch(allocator, event(4, 0))));
      harness.processWatermark(new Watermark(1000));

      try (VectorSchemaRoot root = outputRoot(harness)) {
        RowData result = RowDataArrowConverter.read(root, LEGACY_NO_PROPERTIES_OUTPUT).get(0);
        assertEquals(4L, result.getLong(0));
      }
    }
  }

  /**
   * Proctime windows ignore the row time column and assign by the operator's processing-time clock,
   * firing on a processing-time timer. Driving the clock with {@code setProcessingTime} makes this
   * deterministic (proctime is non-deterministic in a real run — see the CLAUDE.md note). The event
   * times below are deliberately scattered to show they are ignored: assignment is by the clock.
   */
  @Test
  void emitsProctimeWindowsOnTimer() throws Exception {
    NativeColumnarWindowAggregateOperator operator =
        new NativeColumnarWindowAggregateOperator(
            false,
            1000,
            1000,
            1,
            new int[] {0},
            new int[0],
            new int[0],
            new int[] {0},
            new int[] {0},
            "UTC",
            OUTPUT,
            true,
            new int[0],
            MAX_PARALLELISM);
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();

      harness.setProcessingTime(500);
      harness.processElement(
          new StreamRecord<>(batch(allocator, event(1, 7000), event(2, 0), event(3, 9000))));
      assertEquals(List.of(), collect(harness)); // window [0,1000) still open at proctime 500
      harness.setProcessingTime(998);
      assertEquals(List.of(), collect(harness));
      harness.setProcessingTime(999); // fires at end minus one millisecond
      assertEquals(List.of(row(6, 0, 1000)), collect(harness));

      harness.setProcessingTime(1500);
      harness.processElement(new StreamRecord<>(batch(allocator, event(4, 100), event(5, 8000))));
      harness.setProcessingTime(2000);
      assertEquals(List.of(row(9, 1000, 2000)), collect(harness));
    }
  }

  @Test
  void attachedBoundsCarrySignedChangesAndAggregateFilters() throws Exception {
    var operator = new NativeColumnarWindowAggregateOperator(
        false, 1000, 1000, -1, new int[] {0, -1}, new int[] {3, -1},
        new int[0], new int[0], new int[] {0, 0},
        new int[] {NativeWindowOperatorCore.KIND_RETRACT_SUM, NativeWindowOperatorCore.KIND_HIDDEN_LIVE_COUNT},
        "UTC", false, "UTC", OUTPUT, false, new int[0], MAX_PARALLELISM, 1, 2);
    var type = RowType.of(new BigIntType(), new TimestampType(3), new TimestampType(3),
        new org.apache.flink.table.types.logical.BooleanType());
    var start = TimestampData.fromEpochMillis(0);
    var end = TimestampData.fromEpochMillis(1000);
    var rows = List.<RowData>of(
        GenericRowData.of(2L, start, end, true),
        GenericRowData.of(5L, start, end, true),
        GenericRowData.ofKind(org.apache.flink.types.RowKind.UPDATE_BEFORE, 5L, start, end, true),
        GenericRowData.ofKind(org.apache.flink.types.RowKind.UPDATE_AFTER, 9L, start, end, false));
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      var input = RowDataArrowConverter.write(rows, type, allocator, true);
      harness.processElement(new StreamRecord<>(new ArrowBatch(input)));
      harness.processWatermark(new Watermark(1000));
      assertEquals(List.of(row(2, 0, 1000)), collect(harness));
    }
  }

  @Test
  void proctimeWindowsApplySignedChangesAtTheOperatorClock() throws Exception {
    var operator = new NativeColumnarWindowAggregateOperator(
        false, 1000, 1000, 1, new int[] {0, -1}, new int[0], new int[0],
        new int[] {0, 0},
        new int[] {NativeWindowOperatorCore.KIND_RETRACT_SUM, NativeWindowOperatorCore.KIND_HIDDEN_LIVE_COUNT},
        "UTC", OUTPUT, true, new int[0], MAX_PARALLELISM);
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      harness.setProcessingTime(500);
      var before = event(4, 9000);
      before.setRowKind(org.apache.flink.types.RowKind.UPDATE_BEFORE);
      var after = event(7, 10000);
      after.setRowKind(org.apache.flink.types.RowKind.UPDATE_AFTER);
      var removed = event(7, 50000);
      removed.setRowKind(org.apache.flink.types.RowKind.DELETE);
      var first = RowDataArrowConverter.write(List.of(event(4, 8000), before, after), SCHEMA,
          allocator, true);
      harness.processElement(new StreamRecord<>(new ArrowBatch(first)));
      harness.setProcessingTime(999);
      assertEquals(List.of(row(7, 0, 1000)), collect(harness));

      harness.setProcessingTime(1100);
      var second = RowDataArrowConverter.write(List.of(event(7, 8000), removed), SCHEMA,
          allocator, true);
      harness.processElement(new StreamRecord<>(new ArrowBatch(second)));
      harness.setProcessingTime(1999);
      assertEquals(List.of(), collect(harness));
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
    "false,1000,1000",
    "false,1000,500",
    "true,3000,1000"
  })
  void proctimeWindowsDeduplicateUntilTheirTimersClose(boolean cumulative, long size, long slide)
      throws Exception {
    var operator =
        new NativeColumnarWindowAggregateOperator(
            cumulative,
            size,
            slide,
            1,
            new int[] {0},
            new int[0],
            new int[0],
            new int[] {0},
            new int[] {7},
            "UTC",
            OUTPUT,
            true,
            new int[0],
            MAX_PARALLELISM);
    try (BufferAllocator allocator = new RootAllocator();
        var harness = rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      harness.setProcessingTime(1300);
      harness.processElement(new StreamRecord<>(batch(allocator, event(1, 42), event(1, 0))));
      harness.processElement(new StreamRecord<>(batch(allocator, event(1, 9000), event(2, 0))));
      assertEquals(List.of(), collect(harness));
      harness.setProcessingTime(3000);
      var expected =
          cumulative
              ? List.of(row(2, 0, 2000), row(2, 0, 3000))
              : slide == size
                  ? List.of(row(2, 1000, 2000))
                  : List.of(row(2, 500, 1500), row(2, 1000, 2000));
      assertEquals(expected, collect(harness));
    }
  }

  /**
   * A proctime hopping window leaves several windows open at once, so the timer chains: each firing
   * closes the earliest-ending open window and schedules the next slide boundary. A single row at
   * proctime 1300 (slide 500, size 1000) lands in windows [500,1500) and [1000,2000), which close
   * in order as the clock crosses 1500 then 2000.
   */
  @Test
  void emitsProctimeHoppingWindowsOnChainedTimers() throws Exception {
    NativeColumnarWindowAggregateOperator operator =
        new NativeColumnarWindowAggregateOperator(
            false,
            1000,
            500,
            1,
            new int[] {0},
            new int[0],
            new int[0],
            new int[] {0},
            new int[] {0},
            "UTC",
            OUTPUT,
            true,
            new int[0],
            MAX_PARALLELISM);
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();

      harness.setProcessingTime(1300);
      harness.processElement(new StreamRecord<>(batch(allocator, event(10, 42))));
      assertEquals(List.of(), collect(harness)); // both windows still open at proctime 1300
      harness.setProcessingTime(1500);
      assertEquals(List.of(row(10, 500, 1500)), collect(harness));
      harness.setProcessingTime(2000);
      assertEquals(List.of(row(10, 1000, 2000)), collect(harness));
    }
  }

  /**
   * A proctime cumulative window nests several windows sharing a start, all open at once. A single
   * row at proctime 500 (step 1000, max size 3000) lands in [0,1000), [0,2000) and [0,3000); the
   * chained timer emits each as the clock crosses its end.
   */
  @Test
  void emitsProctimeCumulativeWindowsOnChainedTimers() throws Exception {
    NativeColumnarWindowAggregateOperator operator =
        new NativeColumnarWindowAggregateOperator(
            true,
            3000,
            1000,
            1,
            new int[] {0},
            new int[0],
            new int[0],
            new int[] {0},
            new int[] {0},
            "UTC",
            OUTPUT,
            true,
            new int[0],
            MAX_PARALLELISM);
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(operator)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();

      harness.setProcessingTime(500);
      harness.processElement(new StreamRecord<>(batch(allocator, event(10, 42))));
      assertEquals(List.of(), collect(harness));
      harness.setProcessingTime(1000);
      assertEquals(List.of(row(10, 0, 1000)), collect(harness));
      harness.setProcessingTime(2000);
      assertEquals(List.of(row(10, 0, 2000)), collect(harness));
      harness.setProcessingTime(3000);
      assertEquals(List.of(row(10, 0, 3000)), collect(harness));
    }
  }

  @Test
  void rawKeyedProctimeWindowRearmsTimerAfterRestore() throws Exception {
    OperatorSubtaskState snapshot;
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> before =
            proctimeRawHarness()) {
      before.setup(new ArrowBatchSerializer());
      before.open();
      before.setProcessingTime(500);
      before.processElement(new StreamRecord<>(batch(allocator, event(6, 9999))));
      snapshot = before.snapshot(1L, 1L);
      collect(before);
    }

    try (KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> restored =
        proctimeRawHarness()) {
      restored.setup(new ArrowBatchSerializer());
      restored.initializeState(snapshot);
      restored.open();
      // No input after recovery: the restored timer is solely responsible for closing the window.
      restored.setProcessingTime(1000);
      assertEquals(List.of(row(6, 0, 1000)), collect(restored));
    }
  }

  /**
   * A checkpoint barrier landing mid-stream — after rows for an event-time window have arrived but
   * before the watermark closes it — must lose nothing. {@code snapshotState} flushes the buffered
   * input into native state before serializing, so restoring into a fresh operator resumes the
   * still-open window and combines the pre- and post-restore rows. Pins the synchronous-mailbox
   * guarantee (divergences/04): buffered work survives a checkpoint even though native compute runs
   * synchronously on the task thread. (Re-added after the row-fed operator carrying the original
   * test was deleted in the fully-columnar migration.)
   */
  @Test
  void bufferedInputSurvivesCheckpointMidStream() throws Exception {
    OperatorSubtaskState snapshot;
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(eventTimeOperator())) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      // Rows land in window [0,1000); the watermark stays below 1000, so the window is still open
      // and
      // its two rows are buffered — not yet emitted — when the checkpoint barrier arrives.
      harness.processElement(new StreamRecord<>(batch(allocator, event(1, 0), event(2, 500))));
      assertEquals(List.of(), collect(harness));
      snapshot = harness.snapshot(1L, 1L);
    }

    // A fresh operator restored from that snapshot must resume the open window: a third row joins
    // the
    // two that survived the checkpoint, and closing the window with a watermark emits their sum.
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
            rawHarness(eventTimeOperator())) {
      harness.setup(new ArrowBatchSerializer());
      harness.initializeState(snapshot);
      harness.open();
      harness.processElement(new StreamRecord<>(batch(allocator, event(3, 700))));
      harness.processWatermark(new Watermark(1000));
      assertEquals(List.of(row(6, 0, 1000)), collect(harness)); // 1 + 2 (pre-checkpoint) + 3 (post)
    }
  }

  @Test
  void consecutiveCheckpointsPreserveUnsetNonzeroKeyGroupContext() throws Exception {
    NativeColumnarWindowAggregateOperator operator = eventTimeOperator();
    try (KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness =
        new KeyedOneInputStreamOperatorTestHarness<>(
            operator, batch -> 0, Types.INT, MAX_PARALLELISM, 4, 1)) {
      harness.setup(new ArrowBatchSerializer());
      harness.open();
      harness.snapshot(1L, 1L);
      harness.snapshot(2L, 2L);
    }
  }

  /** Raw keyed window state must redistribute by BinaryRow/Flink key group across a rescale. */
  @Test
  void rawKeyedWindowStateRescalesAndContinuesAggregation() throws Exception {
    long[] keys = keysForBothSubtasks();
    OperatorSubtaskState snapshot;
    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> before =
            keyedHarness(1, 0)) {
      before.setup(new ArrowBatchSerializer());
      before.open();
      before.processElement(
          new StreamRecord<>(
              keyedBatch(allocator, keyedEvent(keys[0], 1, 0), keyedEvent(keys[1], 2, 0))));
      snapshot = before.snapshot(1L, 1L);
      keyedCollect(before);
    }

    try (BufferAllocator allocator = new RootAllocator();
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> restored0 =
            keyedHarness(2, 0);
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> restored1 =
            keyedHarness(2, 1)) {
      restored0.setup(new ArrowBatchSerializer());
      restored1.setup(new ArrowBatchSerializer());
      restored0.initializeState(
          AbstractStreamOperatorTestHarness.repartitionOperatorState(
              snapshot, MAX_PARALLELISM, 1, 2, 0));
      restored1.initializeState(
          AbstractStreamOperatorTestHarness.repartitionOperatorState(
              snapshot, MAX_PARALLELISM, 1, 2, 1));
      restored0.open();
      restored1.open();
      for (int index = 0; index < keys.length; index++) {
        long key = keys[index];
        int destination = destinationForKey(key);
        KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> restored =
            destination == 0 ? restored0 : restored1;
        restored.processElement(
            new StreamRecord<>(
                keyedBatch(allocator, destination, keyedEvent(key, (index + 1L) * 10, 500))));
      }
      restored0.processWatermark(new Watermark(1000));
      restored1.processWatermark(new Watermark(1000));
      List<List<Long>> actual = new ArrayList<>();
      actual.addAll(keyedCollect(restored0));
      actual.addAll(keyedCollect(restored1));
      actual.sort(java.util.Comparator.comparing(row -> row.get(0)));
      List<List<Long>> expected =
          new ArrayList<>(List.of(keyedRow(keys[0], 11, 0, 1000), keyedRow(keys[1], 22, 0, 1000)));
      expected.sort(java.util.Comparator.comparing(row -> row.get(0)));
      assertEquals(expected, actual);
    }
  }

  private static NativeColumnarWindowAggregateOperator eventTimeOperator() {
    return new NativeColumnarWindowAggregateOperator(
        false,
        1000,
        1000,
        1,
        new int[] {0},
        new int[0],
        new int[0],
        new int[] {0},
        new int[] {0},
        "UTC",
        OUTPUT,
        false,
        new int[0],
        MAX_PARALLELISM);
  }

  private static NativeColumnarWindowAggregateOperator operator(
      RowType outputType, boolean proctime) {
    return new NativeColumnarWindowAggregateOperator(
        false,
        1000,
        1000,
        1,
        new int[] {0},
        new int[0],
        new int[0],
        new int[] {0},
        new int[] {0},
        "UTC",
        outputType,
        proctime,
        new int[0],
        MAX_PARALLELISM);
  }

  private static RowData event(long value, long eventTimeMillis) {
    GenericRowData row = new GenericRowData(2);
    row.setField(0, value);
    row.setField(1, TimestampData.fromEpochMillis(eventTimeMillis));
    return row;
  }

  private static RowData keyedEvent(long key, long value, long eventTimeMillis) {
    GenericRowData row = new GenericRowData(3);
    row.setField(0, key);
    row.setField(1, value);
    row.setField(2, TimestampData.fromEpochMillis(eventTimeMillis));
    return row;
  }

  private static ArrowBatch batch(BufferAllocator allocator, RowData... rows) {
    VectorSchemaRoot root = RowDataArrowConverter.write(List.of(rows), SCHEMA, allocator);
    return new ArrowBatch(root);
  }

  private static ArrowBatch keyedBatch(BufferAllocator allocator, RowData... rows) {
    return new ArrowBatch(RowDataArrowConverter.write(List.of(rows), KEYED_SCHEMA, allocator));
  }

  private static ArrowBatch keyedBatch(
      BufferAllocator allocator, int destination, RowData... rows) {
    return new ArrowBatch(
        RowDataArrowConverter.write(List.of(rows), KEYED_SCHEMA, allocator), destination);
  }

  private static List<Long> row(long total, long start, long end) {
    return List.of(total, start, end);
  }

  private static List<Long> keyedRow(long key, long total, long start, long end) {
    return List.of(key, total, start, end);
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      keyedHarness(int parallelism, int subtask) throws Exception {
    int[] stateKeys = FlinkKeyGroupUtils.stateKeysForSubtasks(MAX_PARALLELISM, parallelism);
    return new KeyedOneInputStreamOperatorTestHarness<>(
        new NativeColumnarWindowAggregateOperator(
            false,
            1000,
            1000,
            2,
            new int[] {1},
            new int[] {0},
            new int[] {0},
            new int[] {0},
            new int[] {0},
            "UTC",
            KEYED_OUTPUT,
            false,
            new int[] {-1},
            MAX_PARALLELISM),
        batch -> stateKeys[batch.destination() >= 0 ? batch.destination() : 0],
        Types.INT,
        MAX_PARALLELISM,
        parallelism,
        subtask);
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      proctimeRawHarness() throws Exception {
    return proctimeRawHarness(false, 1000, 1000);
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch>
      proctimeRawHarness(boolean cumulative, long size, long slide) throws Exception {
    return rawHarness(
        new NativeColumnarWindowAggregateOperator(
            cumulative,
            size,
            slide,
            1,
            new int[] {0},
            new int[0],
            new int[0],
            new int[] {0},
            new int[] {0},
            "UTC",
            OUTPUT,
            true,
            new int[0],
            MAX_PARALLELISM));
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
    "false,false,1000,1000", "true,false,1000,1000",
    "false,false,2000,1000", "true,false,2000,1000",
    "false,true,3000,1000", "true,true,3000,1000"
  })
  void processingTimeWindowsIgnoreWatermarksAndCompletionBeforeTheirTimer(
      boolean rocks, boolean cumulative, long size, long slide) throws Exception {
    OperatorSubtaskState snapshot;
    try (BufferAllocator allocator = new RootAllocator();
        var before = proctimeRawHarness(cumulative, size, slide)) {
      if (rocks)
        before.setStateBackend(
            new tech.streamfusion.state.RocksDBNativeStateBackendFactory()
                .createFromConfig(
                    new org.apache.flink.configuration.Configuration(),
                    getClass().getClassLoader()));
      before.setup(new ArrowBatchSerializer());
      before.open();
      before.setProcessingTime(500);
      before.processElement(new StreamRecord<>(batch(allocator, event(7, 9000))));
      before.processWatermark(new Watermark(9000));
      before.processWatermark(Watermark.MAX_WATERMARK);
      before.getOperator().finish();
      assertEquals(List.of(), collect(before));
      snapshot = before.snapshot(1, 1);
    }
    try (var restored = proctimeRawHarness(cumulative, size, slide)) {
      if (rocks)
        restored.setStateBackend(
            new tech.streamfusion.state.RocksDBNativeStateBackendFactory()
                .createFromConfig(
                    new org.apache.flink.configuration.Configuration(),
                    getClass().getClassLoader()));
      restored.setup(new ArrowBatchSerializer());
      restored.initializeState(snapshot);
      restored.open();
      restored.setProcessingTime(1000);
      assertEquals(List.of(row(7, cumulative ? 0 : 1000 - size, 1000)), collect(restored));
      for (long end = 2000; end <= size; end += slide) {
        restored.setProcessingTime(end);
        assertEquals(List.of(row(7, cumulative ? 0 : end - size, end)), collect(restored));
      }
    }
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> rawHarness(
      NativeColumnarWindowAggregateOperator operator) throws Exception {
    return new KeyedOneInputStreamOperatorTestHarness<>(
        operator, batch -> 0, Types.INT, MAX_PARALLELISM, 1, 0);
  }

  private static List<List<Long>> collect(
      OneInputStreamOperatorTestHarness<ArrowBatch, ArrowBatch> harness) {
    List<List<Long>> rows = new ArrayList<>();
    while (!harness.getOutput().isEmpty()) {
      Object event = harness.getOutput().poll();
      if (event instanceof StreamRecord) {
        try (VectorSchemaRoot root = ((ArrowBatch) ((StreamRecord<?>) event).getValue()).root()) {
          for (RowData r : RowDataArrowConverter.read(root, OUTPUT)) {
            rows.add(
                List.of(
                    r.getLong(0),
                    r.getTimestamp(1, 3).getMillisecond(),
                    r.getTimestamp(2, 3).getMillisecond()));
          }
        }
      }
    }
    return rows;
  }

  private static VectorSchemaRoot outputRoot(
      OneInputStreamOperatorTestHarness<ArrowBatch, ArrowBatch> harness) {
    Object event = harness.getOutput().poll();
    StreamRecord<?> record = assertInstanceOf(StreamRecord.class, event);
    return assertInstanceOf(ArrowBatch.class, record.getValue()).root();
  }

  private static List<List<Long>> keyedCollect(
      OneInputStreamOperatorTestHarness<ArrowBatch, ArrowBatch> harness) {
    List<List<Long>> rows = new ArrayList<>();
    while (!harness.getOutput().isEmpty()) {
      Object event = harness.getOutput().poll();
      if (event instanceof StreamRecord) {
        try (VectorSchemaRoot root = ((ArrowBatch) ((StreamRecord<?>) event).getValue()).root()) {
          for (RowData r : RowDataArrowConverter.read(root, KEYED_OUTPUT)) {
            rows.add(
                List.of(
                    r.getLong(0),
                    r.getLong(1),
                    r.getTimestamp(2, 3).getMillisecond(),
                    r.getTimestamp(3, 3).getMillisecond()));
          }
        }
      }
    }
    return rows;
  }

  private static long[] keysForBothSubtasks() {
    long[] keys = new long[] {Long.MIN_VALUE, Long.MIN_VALUE};
    for (long candidate = 0;
        candidate < 10_000 && (keys[0] == Long.MIN_VALUE || keys[1] == Long.MIN_VALUE);
        candidate++) {
      int subtask = destinationForKey(candidate);
      if (keys[subtask] == Long.MIN_VALUE) {
        keys[subtask] = candidate;
      }
    }
    if (keys[0] == Long.MIN_VALUE || keys[1] == Long.MIN_VALUE) {
      throw new AssertionError("did not find one key for each rescaled subtask");
    }
    return keys;
  }

  private static int destinationForKey(long key) {
    int keyGroup =
        KeyGroupRangeAssignment.computeKeyGroupForKeyHash(
            new org.apache.flink.table.runtime.typeutils.RowDataSerializer(
                    RowType.of(new BigIntType()))
                .toBinaryRow(GenericRowData.of(key))
                .hashCode(),
            MAX_PARALLELISM);
    return KeyGroupRangeAssignment.computeOperatorIndexForKeyGroup(MAX_PARALLELISM, 2, keyGroup);
  }
}
