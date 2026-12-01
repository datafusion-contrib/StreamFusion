package tech.streamfusion.odps;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.CDataDictionaryProvider;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import tech.streamfusion.Native;

class OdpsArrowBuffersTest {
  @Test
  void payloadAndValidityKeepTheirAddressesThroughRustAndBackToTheSinkSdk() throws Exception {
    var schema =
        new Schema(
            List.of(
                Field.nullable("id", new ArrowType.Int(32, true)),
                Field.nullable("payload", ArrowType.Utf8.INSTANCE)));
    var wireSchema =
        flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema.fromJSON(schema.toJson());
    var references = new AtomicInteger();
    try (var sdkAllocator = new flink.connector.odps.org.apache.arrow.memory.RootAllocator();
        var nativeAllocator = new RootAllocator();
        var sdkInput =
            flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot.create(
                wireSchema, sdkAllocator);
        var dictionaries = new CDataDictionaryProvider();
        var input = ArrowArray.allocateNew(nativeAllocator);
        var inputSchema = ArrowSchema.allocateNew(nativeAllocator);
        var output = ArrowArray.allocateNew(nativeAllocator);
        var outputSchema = ArrowSchema.allocateNew(nativeAllocator)) {
      sdkInput.allocateNew();
      var original =
          (flink.connector.odps.org.apache.arrow.vector.IntVector) sdkInput.getVector("id");
      original.setSafe(0, 10);
      original.setNull(1);
      original.setSafe(2, -30);
      var originalText =
          (flink.connector.odps.org.apache.arrow.vector.VarCharVector) sdkInput.getVector("payload");
      byte[] utf8 = "arrow 字".getBytes(StandardCharsets.UTF_8);
      originalText.setSafe(0, utf8);
      originalText.setNull(1);
      originalText.setSafe(2, new byte[0]);
      sdkInput.setRowCount(3);
      long values = original.getDataBuffer().memoryAddress();
      long validity = original.getValidityBuffer().memoryAddress();
      long textOffsets = originalText.getOffsetBuffer().memoryAddress();
      long textData = originalText.getDataBuffer().memoryAddress();
      long textValidity = originalText.getValidityBuffer().memoryAddress();

      try (var borrowed =
          OdpsArrowBuffers.importBatch(
              sdkInput,
              schema,
              nativeAllocator,
              references::incrementAndGet,
              references::decrementAndGet)) {
        sdkInput.clear();
        Data.exportVectorSchemaRoot(nativeAllocator, borrowed, dictionaries, input, inputSchema);
      }
      Native.echoBatch(
          input.memoryAddress(), inputSchema.memoryAddress(),
          output.memoryAddress(), outputSchema.memoryAddress());
      var roundTrip =
          Data.importVectorSchemaRoot(nativeAllocator, output, outputSchema, dictionaries);
      try (var sink = OdpsArrowBuffers.exportBatch(roundTrip, wireSchema, sdkAllocator)) {
        var rustValues = (IntVector) roundTrip.getVector("id");
        assertEquals(values, rustValues.getDataBuffer().memoryAddress());
        assertEquals(validity, rustValues.getValidityBuffer().memoryAddress());
        var rustText = (VarCharVector) roundTrip.getVector("payload");
        assertEquals(textOffsets, rustText.getOffsetBuffer().memoryAddress());
        assertEquals(textData, rustText.getDataBuffer().memoryAddress());
        assertEquals(textValidity, rustText.getValidityBuffer().memoryAddress());
        roundTrip.close();
        var sdkValues =
            (flink.connector.odps.org.apache.arrow.vector.IntVector) sink.getVector("id");
        assertEquals(values, sdkValues.getDataBuffer().memoryAddress());
        assertEquals(validity, sdkValues.getValidityBuffer().memoryAddress());
        assertEquals(10, sdkValues.get(0));
        assertTrue(sdkValues.isNull(1));
        assertEquals(-30, sdkValues.get(2));
        var sinkText =
            (flink.connector.odps.org.apache.arrow.vector.VarCharVector) sink.getVector("payload");
        assertEquals(textOffsets, sinkText.getOffsetBuffer().memoryAddress());
        assertEquals(textData, sinkText.getDataBuffer().memoryAddress());
        assertEquals(textValidity, sinkText.getValidityBuffer().memoryAddress());
        assertEquals("arrow 字", new String(sinkText.get(0), StandardCharsets.UTF_8));
        assertTrue(sinkText.isNull(1));
        assertEquals(0, sinkText.getValueLength(2));
      } finally {
        roundTrip.close();
      }
      assertEquals(0, references.get());
      assertEquals(0, sdkAllocator.getAllocatedMemory());
    }
  }
}
