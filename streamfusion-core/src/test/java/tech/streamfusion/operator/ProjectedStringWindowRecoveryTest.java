package tech.streamfusion.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.ByteStringTransport;

class ProjectedStringWindowRecoveryTest {
  private static final RowType INPUT =
      RowType.of(new VarCharType(), new BigIntType(), new TimestampType(3));
  private static final RowType OUTPUT =
      RowType.of(new VarCharType(), new BigIntType(), new TimestampType(3), new TimestampType(3));

  @ParameterizedTest
  @CsvSource({"false,3", "true,3", "false,11", "true,11"})
  void representedKeysRetainWindowStateAcrossRestore(boolean rocks, int keyType) throws Exception {
    var text = keyType == 11 ? BinaryStringData.fromBytes(new byte[] {(byte) 0xff})
        : BinaryStringData.fromString("\ud83d\ude00");
    OperatorSubtaskState snapshot;
    try (var allocator = new RootAllocator(); var before = harness(rocks, keyType)) {
      before.setup(new ArrowBatchSerializer());
      before.open();
      before.processElement(new StreamRecord<>(input(allocator, text, 0, keyType)));
      snapshot = before.snapshot(1, 1);
    }
    try (var allocator = new RootAllocator(); var restored = harness(rocks, keyType)) {
      restored.setup(new ArrowBatchSerializer());
      restored.initializeState(snapshot);
      restored.open();
      restored.processElement(new StreamRecord<>(input(allocator, text, 3, keyType)));
      restored.processWatermark(Watermark.MAX_WATERMARK);
      var rows = new ArrayList<String>();
      for (Object event : restored.getOutput()) {
        if (!(event instanceof StreamRecord<?>)) continue;
        try (var root = ((ArrowBatch) ((StreamRecord<?>) event).getValue()).root()) {
          for (var row : RowDataArrowConverter.read(root, OUTPUT)) {
            String key = row.isNullAt(0) ? "NULL"
                : Base64.getEncoder().encodeToString(row.getString(0).toBytes());
            rows.add(key + ":" + row.getLong(1) + ":"
                + row.getTimestamp(2, 3).getMillisecond() + ":"
                + row.getTimestamp(3, 3).getMillisecond());
          }
        }
      }
      rows.sort(String::compareTo);
      var expected = new ArrayList<>(List.of("YQ==:5:0:1000", "NULL:7:0:1000",
          Base64.getEncoder().encodeToString(text.toBytes()) + ":9:0:1000"));
      expected.sort(String::compareTo);
      assertEquals(expected, rows);
      restored.getOutput().clear();
    }
  }

  private static ArrowBatch input(
      RootAllocator allocator, BinaryStringData text, int offset, int keyType) {
    var schema = ArrowConversion.toArrowInputSchema(INPUT, true);
    if (keyType == 11) schema = ByteStringTransport.inputSchema(schema, new int[] {0});
    var root = VectorSchemaRoot.create(schema, allocator);
    try {
      var writer = ArrowConversion.createRowDataArrowWriter(root, INPUT);
      writer.write(GenericRowData.of(BinaryStringData.fromString("a"), 1L + offset,
          TimestampData.fromEpochMillis(100 + offset)));
      writer.write(GenericRowData.of(null, 2L + offset,
          TimestampData.fromEpochMillis(100 + offset)));
      writer.write(GenericRowData.of(text, 3L + offset,
          TimestampData.fromEpochMillis(100 + offset)));
      writer.finish();
      return new ArrowBatch(root);
    } catch (Throwable failure) {
      root.close();
      throw failure;
    }
  }

  private static KeyedOneInputStreamOperatorTestHarness<Integer, ArrowBatch, ArrowBatch> harness(
      boolean rocks, int keyType) throws Exception {
    var operator = new NativeColumnarWindowAggregateOperator(false, 1000, 1000, 2,
        new int[] {1}, new int[] {0}, new int[] {keyType}, new int[] {0}, new int[] {0},
        "UTC", OUTPUT, false, new int[] {-1}, 128);
    var harness = new KeyedOneInputStreamOperatorTestHarness<>(
        operator, batch -> 0, Types.INT, 128, 1, 0);
    if (rocks) harness.setStateBackend(
        new tech.streamfusion.state.RocksDBNativeStateBackendFactory().createFromConfig(
            new org.apache.flink.configuration.Configuration(),
            ProjectedStringWindowRecoveryTest.class.getClassLoader()));
    return harness;
  }
}
