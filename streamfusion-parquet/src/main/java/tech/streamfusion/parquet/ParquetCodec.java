package tech.streamfusion.parquet;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import tech.streamfusion.arrow.ArrowFileBatch;
import tech.streamfusion.format.ColumnarFileCodec;
import tech.streamfusion.operator.NativeAllocator;

/** Adapts the optional Parquet module to the shared columnar file lifecycle. */
public final class ParquetCodec implements ColumnarFileCodec {

  @Override
  public boolean acceptsVariableWidthBinary() {
    return true;
  }

  @Override
  public Encoder createEncoder(
      org.apache.arrow.vector.types.pojo.Schema schema,
      int[] partitions,
      String[] keys,
      String[] values,
      boolean changelog,
      java.io.OutputStream output) {

    var encoderSchema = ArrowFileBatch.schema(schema);
    long handle;
    var allocator = tech.streamfusion.operator.NativeAllocator.SHARED;
    try (var exported = org.apache.arrow.c.ArrowSchema.allocateNew(allocator)) {
      org.apache.arrow.c.Data.exportSchema(
          allocator, encoderSchema, tech.streamfusion.operator.NativeAllocator.DICTIONARIES, exported);
      handle =
          NativeParquet.createParquetEncoder(
              exported.memoryAddress(),
              partitions,
              keys,
              values,
              changelog,
              output,
              new byte[1 << 20]);
    }
    return new Encoder() {
      private boolean closed;

      public void write(long array, int[] rows, int offset, int count) {
        if (closed) throw new IllegalStateException("Parquet writer is closed");
        NativeParquet.parquetEncoderWrite(handle, array, rows, offset, count);
      }

      @Override
      public void write(VectorSchemaRoot batch, int[] rows, int offset, int count)
          throws java.io.IOException {
        int columns = Math.min(encoderSchema.getFields().size(), batch.getFieldVectors().size());
        boolean variableWidth = false;
        for (int i = 0; i < columns; i++) {
          if (encoderSchema.getFields().get(i).getType() instanceof ArrowType.FixedSizeBinary
              && batch.getVector(i).getField().getType() instanceof ArrowType.Binary) {
            variableWidth = true;
            break;
          }
        }
        if (!variableWidth) {
          Encoder.super.write(batch, rows, offset, count);
          return;
        }
        if (closed) throw new IllegalStateException("Parquet writer is closed");
        var allocator = batch.getVector(0).getAllocator();
        try (var logical = ArrowFileBatch.of(batch);
            var array = ArrowArray.allocateNew(allocator);
            var schema = ArrowSchema.allocateNew(allocator)) {
          Data.exportVectorSchemaRoot(
              allocator, logical.root(), NativeAllocator.DICTIONARIES, array, schema);
          try {
            NativeParquet.parquetEncoderWriteWithSchema(
                handle, array.memoryAddress(), schema.memoryAddress(), rows, offset, count);
          } finally {
            if (array.snapshot().release != 0) array.release();
            if (schema.snapshot().release != 0) schema.release();
          }
        }
      }

      public long estimatedBytes() {
        return NativeParquet.parquetEncoderEstimatedBytes(handle);
      }

      public long bufferedBytes() {
        return NativeParquet.parquetEncoderBufferedBytes(handle);
      }

      public void finish() {
        NativeParquet.parquetEncoderFinish(handle);
      }

      public void close() {
        if (!closed) {
          closed = true;
          NativeParquet.closeParquetEncoder(handle);
        }
      }
    };
  }

  public long createDecoder(Object in, long length, long schema, String[] names, int rows) {
    return NativeParquet.createParquetDecoder(in, length, schema, names, rows);
  }

  public boolean next(long h, long a, long s) {
    return NativeParquet.parquetDecoderNext(h, a, s);
  }

  public long readerMemory(long h) {
    return NativeParquet.parquetDecoderMaxRowGroupBytes(h);
  }

  public void closeDecoder(long h) {
    NativeParquet.closeParquetDecoder(h);
  }
}
