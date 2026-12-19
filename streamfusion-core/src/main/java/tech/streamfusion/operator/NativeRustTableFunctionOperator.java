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
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.Native;
import tech.streamfusion.compat.FlinkStreamOperator;

public final class NativeRustTableFunctionOperator extends FlinkStreamOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private final String functionId;
  private final int[] arguments;
  private final int[] projection;
  private final RowType outputType;
  private final boolean left;
  private transient long handle;

  public NativeRustTableFunctionOperator(
      String functionId, int[] arguments, int[] projection, RowType outputType, boolean left) {
    this.functionId = functionId;
    this.arguments = arguments;
    this.projection = projection;
    this.outputType = outputType;
    this.left = left;
  }

  @Override
  public void open() throws Exception {
    super.open();
    NativeAllocator.initializeFor(this);
    var fields = new ArrayList<>(runtimeOptions().arrowSchema(outputType).getFields());
    fields.add(
        Field.notNullable(RowDataArrowConverter.ROW_KIND_COLUMN, new ArrowType.Int(8, true)));
    try (var schema = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
      Data.exportSchema(
          NativeAllocator.SHARED, new Schema(fields), NativeAllocator.DICTIONARIES, schema);
      handle =
          Native.createRustTableFunction(
              functionId, arguments, projection, schema.memoryAddress(), left);
    }
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> record) {
    ColumnarRecordMetrics.countIngested(getMetricGroup(), record.getValue().rowCount());
    var allocator = NativeAllocator.SHARED;
    var dictionaries = NativeAllocator.DICTIONARIES;
    VectorSchemaRoot result;
    try (var input = record.getValue().root();
        var inputArray = ArrowArray.allocateNew(allocator);
        var inputSchema = ArrowSchema.allocateNew(allocator);
        var outputArray = ArrowArray.allocateNew(allocator);
        var outputSchema = ArrowSchema.allocateNew(allocator)) {
      Data.exportVectorSchemaRoot(allocator, input, dictionaries, inputArray, inputSchema);
      Native.pushRustTableFunction(
          handle,
          inputArray.memoryAddress(),
          inputSchema.memoryAddress(),
          outputArray.memoryAddress(),
          outputSchema.memoryAddress());
      result = Data.importVectorSchemaRoot(allocator, outputArray, outputSchema, dictionaries);
    }
    if (result.getRowCount() == 0) result.close();
    else ColumnarRecordMetrics.emitOwned(output, getMetricGroup(), result);
  }

  @Override
  public void close() throws Exception {
    long closing = handle;
    handle = 0;
    NativeResources.closeAll(
        () -> {
          if (closing != 0) Native.closeRustTableFunction(closing);
        },
        super::close);
  }
}
