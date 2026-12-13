package tech.streamfusion.arrow;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import tech.streamfusion.operator.RowDataArrowConverter;

class ArrowFileBatchTest {
  @Test
  void cachedStringsReachFilesAsEightLogicalColumnsWithBorrowedOriginalBytes() {
    var types = new org.apache.flink.table.types.logical.LogicalType[8];
    java.util.Arrays.fill(types, new VarCharType());
    var type = RowType.of(types);
    try (var allocator = new RootAllocator()) {
      List<RowData> rows =
          List.of(
              GenericRowData.of(
                  BinaryStringData.fromBytes(new byte[] {(byte) 0xff}),
                  BinaryStringData.fromString("sequence"),
                  BinaryStringData.fromString(""),
                  BinaryStringData.fromString("é🙂"),
                  BinaryStringData.fromString("\ud800"),
                  BinaryStringData.fromBytes(new byte[] {'2'}),
                  BinaryStringData.fromBytes(new byte[] {'1'}),
                  BinaryStringData.fromBytes(new byte[] {'0'})),
              GenericRowData.of(null, null, null, null, null, null, null, null));
      Schema schema =
          ByteStringTransport.inputSchema(
              ArrowConversion.toArrowSchema(type),
              java.util.stream.IntStream.range(0, 8).toArray());
      VectorSchemaRoot source = VectorSchemaRoot.create(schema, allocator);
      var caches = new StringCacheColumns.Writer(type, allocator);
      var writer = ArrowConversion.createRowDataArrowWriter(source, type);
      for (int row = 0; row < rows.size(); row++) {
        caches.write(rows.get(row), row);
        writer.write(rows.get(row));
      }
      writer.finish();
      var vectors = new ArrayList<>(source.getFieldVectors());
      vectors.addAll(caches.finish(rows.size()));
      var fields = new ArrayList<>(schema.getFields());
      for (var vector : vectors.subList(schema.getFields().size(), vectors.size()))
        fields.add(vector.getField());
      source =
          new VectorSchemaRoot(
              new Schema(fields, schema.getCustomMetadata()), vectors, rows.size());
      assertEquals(12, source.getFieldVectors().size());
      assertEquals(schema, ArrowFileBatch.schema(source.getSchema()));
      long address = source.getVector(0).getDataBuffer().memoryAddress();
      boolean sourceClosed = false;
      try (var file = ArrowFileBatch.of(source)) {
        assertEquals(8, file.root().getFieldVectors().size());
        assertEquals(2, file.root().getRowCount());
        assertEquals(address, file.root().getVector(0).getDataBuffer().memoryAddress());
        assertNull(StringCacheColumns.readers(file.root(), 8));
        source.close();
        sourceClosed = true;
        for (int field = 0; field < 8; field++) {
          var vector = (VarBinaryVector) file.root().getVector(field);
          assertArrayEquals(rows.get(0).getString(field).toBytes(), vector.get(0));
          assertTrue(vector.isNull(1));
        }
      } finally {
        if (!sourceClosed) source.close();
      }
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  @Test
  void markedCacheColumnsDoNotShiftValuesAndNamesAloneDoNotRemoveSqlFields() {
    var type = RowType.of(new BigIntType(), new VarCharType());
    try (var allocator = new RootAllocator();
        var original =
            RowDataArrowConverter.write(
                List.of(GenericRowData.of(42L, StringData.fromString("value"))),
                type,
                allocator,
                false,
                true)) {
      var vectors = new ArrayList<>(original.getFieldVectors());
      var cache = vectors.remove(2);
      vectors.add(0, cache);
      // This wrapper borrows the original vectors, which retain their sole source owner.
      var reordered =
          new VectorSchemaRoot(
              vectors.stream().map(v -> v.getField()).collect(java.util.stream.Collectors.toList()),
              vectors,
              1);
      try (var file = ArrowFileBatch.of(reordered)) {
        assertEquals(2, file.root().getFieldVectors().size());
        var row = ArrowConversion.createArrowReader(file.root(), type).read(0);
        assertEquals(42L, row.getLong(0));
        assertEquals("value", row.getString(1).toString());
      }
      assertEquals(42L, ((BigIntVector) original.getVector(0)).get(0));
      Field namedLikeCache =
          new Field(
              StringCacheColumns.name(0), FieldType.nullable(ArrowType.Utf8.INSTANCE), List.of());
      Schema unmarked = new Schema(List.of(namedLikeCache), Map.of("owner", "sql"));
      assertSame(unmarked, ArrowFileBatch.schema(unmarked));
    }
  }

  @Test
  void fileSchemaAndBorrowedValuesExcludeNestedKindsWithoutCopyingPayloads() {
    var type = RowType.of(RowType.of(new BigIntType(), new VarCharType()));
    try (var allocator = new RootAllocator()) {
      var nested = GenericRowData.of(42L, StringData.fromString("é🙂"));
      nested.setRowKind(RowKind.DELETE);
      var source = RowDataArrowConverter.write(List.of(GenericRowData.of(nested)), type, allocator);
      var original = (StructVector) source.getVector(0);
      assertNotNull(NestedRepresentation.kinds(original));
      long address = ((BigIntVector) original.getVectorById(0)).getDataBuffer().memoryAddress();
      boolean sourceClosed = false;
      try (var file = ArrowFileBatch.of(source)) {
        var values = (StructVector) file.root().getVector(0);
        assertEquals(2, values.size(), "File fields must match the two declared SQL fields");
        assertEquals(
            address, ((BigIntVector) values.getVectorById(0)).getDataBuffer().memoryAddress());
        source.close();
        sourceClosed = true;
        var row = ArrowConversion.createArrowReader(file.root(), type).read(0).getRow(0, 2);
        assertEquals(42, row.getLong(0));
        assertEquals("é🙂", row.getString(1).toString());
        assertEquals(
            RowKind.INSERT, row.getRowKind(), "File formats do not encode nested RowKinds");
      } finally {
        if (!sourceClosed) source.close();
      }
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  @Test
  void arraysMapsNullParentsAndFileDescriptorsKeepOnlySqlFields() {
    var child = RowType.of(new BigIntType(), new VarCharType());
    var type =
        RowType.of(
            child,
            new org.apache.flink.table.types.logical.ArrayType(child),
            new org.apache.flink.table.types.logical.MapType(
                new org.apache.flink.table.types.logical.IntType(), child));
    try (var allocator = new RootAllocator()) {
      var nested = GenericRowData.of(9L, StringData.fromString("value"));
      nested.setRowKind(RowKind.UPDATE_BEFORE);
      try (var source =
              RowDataArrowConverter.write(
                  List.of(
                      GenericRowData.of(
                          nested,
                          new org.apache.flink.table.data.GenericArrayData(
                              new Object[] {null, nested}),
                          new org.apache.flink.table.data.GenericMapData(
                              java.util.Map.of(1, nested))),
                      GenericRowData.of(null, null, null)),
                  type,
                  allocator);
          var file = ArrowFileBatch.of(source)) {
        var schema = tech.streamfusion.compat.FileSinkCompat.encoderSchema(type);
        assertEquals(
            schema.getFields().get(0).getChildren(),
            file.root().getSchema().getFields().get(0).getChildren());
        assertEquals(2, schema.getFields().get(0).getChildren().size());
        var reader = ArrowConversion.createArrowReader(file.root(), type);
        var row = reader.read(0);
        assertTrue(row.getArray(1).isNullAt(0));
        assertEquals(9L, row.getArray(1).getRow(1, 2).getLong(0));
        assertEquals("value", row.getMap(2).valueArray().getRow(0, 2).getString(1).toString());
        row = reader.read(1);
        assertTrue(row.isNullAt(0));
        assertTrue(row.isNullAt(1));
        assertTrue(row.isNullAt(2));
      }
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  @Test
  void anOrdinaryBatchKeepsItsExistingBuffersAndOwnership() {
    var type = RowType.of(new BigIntType());
    try (var allocator = new RootAllocator();
        var source =
            RowDataArrowConverter.write(List.of(GenericRowData.of(42L)), type, allocator)) {
      try (var file = ArrowFileBatch.of(source)) {
        assertSame(source, file.root());
      }
      assertEquals(42, ((BigIntVector) source.getVector(0)).get(0));
    }
  }
}
