package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.CDataDictionaryProvider;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.ByteStringTransport;
import tech.streamfusion.operator.RowDataArrowConverter;

class MaxComputeArrowBuffersTest {
  @Test
  void tunnelExportBindsPayloadByOrdinalInBothFullAndProjectedBatches() throws Exception {
    var type = RowType.of(
        new LogicalType[] {new VarCharType(), new VarCharType(32), new VarCharType()},
        new String[] {"ds", "content", "hh"});
    var schema = new Schema(List.of(
        Field.nullable("omitted", ArrowType.Utf8.INSTANCE),
        Field.nullable("content", ArrowType.Utf8.INSTANCE)));
    var wireSchema = flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema.fromJSON(
        schema.toJson());
    try (var allocator = new RootAllocator();
        var sdkAllocator = new flink.connector.odps.org.apache.arrow.memory.RootAllocator();
        var template = flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot.create(
            wireSchema, sdkAllocator)) {
      var export = MaxComputeArrowBuffers.ExportPlan.forWholeRow(template, type, new int[] {1});
      for (boolean projected : List.of(false, true)) {
        var content = new VarCharVector("EXPR$1", allocator);
        try (var root = projected
            ? VectorSchemaRoot.of(content)
            : VectorSchemaRoot.of(
                new VarCharVector("EXPR$0", allocator), content, new VarCharVector("EXPR$2", allocator))) {
          root.allocateNew();
          content.setSafe(0, "保留的数据".getBytes(StandardCharsets.UTF_8));
          root.setRowCount(1);
          try (var batch = export.borrow(root)) {
            assertTrue(batch.getVector(0).isNull(0));
            assertEquals("保留的数据", batch.getVector(1).getObject(0).toString());
          }
        }
      }
      assertEquals(0, allocator.getAllocatedMemory());
      assertEquals(0, sdkAllocator.getAllocatedMemory());
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "false,true", "true,true"})
  void rewrittenStringsKeepCodePointWidthsAndSliceOffsets(boolean byteString, boolean normalize)
      throws Exception {
    var schema = new Schema(List.of(Field.nullable("ds", ArrowType.Utf8.INSTANCE)));
    var sourceSchema = byteString ? ByteStringTransport.resultSchema(schema) : schema;
    var wireSchema = flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema.fromJSON(
        schema.toJson());
    var type = RowType.of(new LogicalType[] {new VarCharType(4)}, new String[] {"ds"});
    try (var allocator = new RootAllocator();
        var sdkAllocator = new flink.connector.odps.org.apache.arrow.memory.RootAllocator()) {
      var export = new MaxComputeArrowBuffers.ExportPlan(wireSchema, sdkAllocator,
          type.getFieldNames(), type, normalize ? Set.of("ds") : Set.of(), "💡é字abc");
      flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot rewritten;
      try (var source = VectorSchemaRoot.create(sourceSchema, allocator)) {
        source.allocateNew();
        var values = (BaseVariableWidthVector) source.getVector(0);
        values.setSafe(0, "outside slice".getBytes(StandardCharsets.UTF_8));
        values.setNull(1);
        values.setSafe(2, new byte[0]);
        values.setSafe(3, "aé😀zq".getBytes(StandardCharsets.UTF_8));
        values.setSafe(4, "字😀".getBytes(StandardCharsets.UTF_8));
        values.setSafe(5, "keep".getBytes(StandardCharsets.UTF_8));
        source.setRowCount(6);
        if (normalize) {
          try (var slice = source.slice(1, 2); var defaults = export.borrow(slice)) {
            var output = (flink.connector.odps.org.apache.arrow.vector.VarCharVector) defaults.getVector(0);
            assertEquals("💡é字a", output.getObject(0).toString());
            assertEquals("💡é字a", output.getObject(1).toString());
          }
        }
        try (var slice = source.slice(1, 5)) {
          rewritten = export.borrow(slice);
        }
      }
      try (rewritten) {
        var values = (flink.connector.odps.org.apache.arrow.vector.VarCharVector) rewritten.getVector(0);
        if (normalize) {
          assertEquals("💡é字a", values.getObject(0).toString());
          assertEquals("💡é字a", values.getObject(1).toString());
        } else {
          assertTrue(values.isNull(0));
          assertEquals("", values.getObject(1).toString());
        }
        assertEquals("aé😀z", values.getObject(2).toString());
        assertEquals("字😀", values.getObject(3).toString());
        assertEquals("keep", values.getObject(4).toString());
      }
      assertEquals(0, sdkAllocator.getAllocatedMemory());
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  @Test
  void boundsWriterBatchesWhileRetainingCompatibleValueBuffers() throws Exception {
    var idField = Field.nullable("id", new ArrowType.Int(32, true));
    var payloadField = Field.nullable("payload", ArrowType.Utf8.INSTANCE);
    var byteType = new ArrowType.Int(8, true);
    var schema =
        new Schema(
            List.of(
                idField,
                payloadField,
                Field.notNullable(RowDataArrowConverter.ROW_KIND_COLUMN, byteType)));
    var exportSchema =
        new Schema(List.of(idField, payloadField, Field.notNullable("__operation", byteType)));
    var wireSchema =
        flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema.fromJSON(
            exportSchema.toJson());
    byte[] payload = "arrow 字".getBytes(StandardCharsets.UTF_8);
    try (var sdkAllocator = new flink.connector.odps.org.apache.arrow.memory.RootAllocator();
        var nativeAllocator = new RootAllocator();
        var source = VectorSchemaRoot.create(schema, nativeAllocator)) {
      source.allocateNew();
      var ids = (IntVector) source.getVector(0);
      var text = (VarCharVector) source.getVector(1);
      var rowKinds = (TinyIntVector) source.getVector(2);
      for (int row = 0; row < 19; row++) {
        ids.setSafe(row, row * 3);
        rowKinds.setSafe(row, (row % 2 == 0 ? RowKind.UPDATE_AFTER : RowKind.DELETE).toByteValue());
        if (row % 3 == 0) text.setNull(row);
        else text.setSafe(row, payload);
      }
      source.setRowCount(19);
      var batches = new AtomicInteger();
      MaxComputeArrowBuffers.forEachSlice(
          source,
          19,
          batch -> {
            assertSame(source, batch);
            batches.incrementAndGet();
          });
      assertEquals(1, batches.get());
      long allocated = nativeAllocator.getAllocatedMemory();
      for (int maxRows : List.of(8, 5)) {
        var lengths = new ArrayList<Integer>();
        var consumed = new AtomicInteger();
        MaxComputeArrowBuffers.forEachSlice(
            source,
            maxRows,
            batch -> {
              try (var output = MaxComputeArrowBuffers.exportBatch(batch, wireSchema, sdkAllocator)) {
                int offset = consumed.getAndAdd(batch.getRowCount());
                lengths.add(output.getRowCount());
                var sdkIds =
                    (flink.connector.odps.org.apache.arrow.vector.IntVector) output.getVector(0);
                var sdkText =
                    (flink.connector.odps.org.apache.arrow.vector.VarCharVector) output.getVector(1);
                var operations =
                    (flink.connector.odps.org.apache.arrow.vector.TinyIntVector) output.getVector(2);
                assertEquals(
                    ids.getDataBuffer().memoryAddress() + offset * Integer.BYTES,
                    sdkIds.getDataBuffer().memoryAddress());
                assertEquals(
                    text.getDataBuffer().memoryAddress() + text.getStartOffset(offset),
                    sdkText.getDataBuffer().memoryAddress());
                for (int index = 0; index < batch.getRowCount(); index++) {
                  assertEquals((offset + index) * 3, sdkIds.get(index));
                  assertEquals((byte) ((offset + index) % 2 == 0 ? 'U' : 'D'), operations.get(index));
                  if ((offset + index) % 3 == 0) assertTrue(sdkText.isNull(index));
                  else {
                    assertEquals("arrow 字", new String(sdkText.get(index), StandardCharsets.UTF_8));
                  }
                }
              }
            });
        assertEquals(maxRows == 8 ? List.of(8, 8, 3) : List.of(5, 5, 5, 4), lengths);
        assertEquals(19, consumed.get());
        assertEquals(allocated, nativeAllocator.getAllocatedMemory());
        assertEquals(0, sdkAllocator.getAllocatedMemory());
      }
      var failure = new IOException("write failure");
      assertSame(
          failure,
          assertThrows(
              IOException.class,
              () ->
                  MaxComputeArrowBuffers.forEachSlice(
                      source, 5, batch -> {
                        throw failure;
                      })));
      assertEquals(allocated, nativeAllocator.getAllocatedMemory());
    }
  }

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
          MaxComputeArrowBuffers.importBatch(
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
      try (var sink = MaxComputeArrowBuffers.exportBatch(roundTrip, wireSchema, sdkAllocator)) {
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
