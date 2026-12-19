package tech.streamfusion.operator;

import java.util.ArrayList;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.Native;
import tech.streamfusion.state.RocksDBNativeStateSupport;
import tech.streamfusion.udf.RustUdf;

/** Hosts a Rust keyed UDF with Flink's managed checkpoint and key-group lifecycle. */
public final class NativeRustKeyedFunctionOperator
    extends AbstractNativeStatefulOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private final String functionId;
  private final RustUdf.Kind kind;
  private final RowType outputType;
  private final int keyColumn;
  private final int valueColumn;
  private final int timeColumn;
  private final boolean updateBefore;

  public NativeRustKeyedFunctionOperator(
      String functionId,
      RustUdf.Kind kind,
      RowType outputType,
      int keyColumn,
      int valueColumn,
      int timeColumn,
      boolean updateBefore,
      int maxParallelism) {
    super("rust-udf:" + functionId, new int[0], maxParallelism);
    this.functionId = functionId;
    this.kind = kind;
    this.outputType = outputType;
    this.keyColumn = keyColumn;
    this.valueColumn = valueColumn;
    this.timeColumn = timeColumn;
    this.updateBefore = updateBefore;
  }

  @Override
  protected RocksDBNativeStateSupport resolveRocksDBState(boolean rawStateRestored) {
    // The live Rust UDF state stays in memory. Flink can persist its partitioned checkpoint on
    // either backend without allocating a second native RocksDB instance.
    return null;
  }

  @Override
  protected long createHandle() {
    return restoreRawHandle(new byte[0][]);
  }

  @Override
  protected long restoreRawHandle(byte[][] snapshots) {
    var fields = new ArrayList<>(runtimeOptions().arrowSchema(outputType).getFields());
    fields.add(
        Field.notNullable(RowDataArrowConverter.ROW_KIND_COLUMN, new ArrowType.Int(8, true)));
    return withRowSchema(
        new Schema(fields),
        schema ->
            Native.createRustKeyedFunction(
                functionId,
                kind.code(),
                keyColumn,
                valueColumn,
                timeColumn,
                schema,
                updateBefore,
                maxParallelism(),
                memoryBudgetBytes(),
                snapshots));
  }

  @Override
  protected byte[][] snapshotRawPartitions() {
    return Native.snapshotRustKeyedFunction(handle);
  }

  @Override
  protected long stateBytesHandle() {
    return Native.rustKeyedFunctionStateBytes(handle);
  }

  @Override
  protected void closeHandle() {
    Native.closeRustKeyedFunction(handle);
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> record) {
    ColumnarRecordMetrics.countIngested(getMetricGroup(), record.getValue().rowCount());
    VectorSchemaRoot result;
    try (var input = record.getValue().root();
        var inputArray = ArrowArray.allocateNew(allocator);
        var inputSchema = ArrowSchema.allocateNew(allocator);
        var outputArray = ArrowArray.allocateNew(allocator);
        var outputSchema = ArrowSchema.allocateNew(allocator)) {
      Data.exportVectorSchemaRoot(allocator, input, dictionaries, inputArray, inputSchema);
      publishStateBytes(
          Native.pushRustKeyedFunction(
              handle,
              inputArray.memoryAddress(),
              inputSchema.memoryAddress(),
              outputArray.memoryAddress(),
              outputSchema.memoryAddress()));
      result = Data.importVectorSchemaRoot(allocator, outputArray, outputSchema, dictionaries);
    }
    emit(result);
  }

  @Override
  public void processWatermark(Watermark watermark) throws Exception {
    if (timeColumn >= 0) {
      VectorSchemaRoot result;
      try (var outputArray = ArrowArray.allocateNew(allocator);
          var outputSchema = ArrowSchema.allocateNew(allocator)) {
        publishStateBytes(
            Native.watermarkRustKeyedFunction(
                handle,
                watermark.getTimestamp(),
                outputArray.memoryAddress(),
                outputSchema.memoryAddress()));
        result = Data.importVectorSchemaRoot(allocator, outputArray, outputSchema, dictionaries);
      }
      emit(result);
    }
    super.processWatermark(watermark);
  }

  private void emit(VectorSchemaRoot result) {
    if (result.getRowCount() == 0) result.close();
    else ColumnarRecordMetrics.emitOwned(output, getMetricGroup(), result);
  }
}
