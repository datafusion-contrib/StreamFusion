package tech.streamfusion.examples;

import java.util.List;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.FieldVector;
import org.apache.flink.table.functions.ScalarFunction;
import tech.streamfusion.udf.ArrowScalarFunction;

public class RustArrowScalar extends ScalarFunction implements ArrowScalarFunction {
  public Integer eval(Integer value) {
    return value == null ? null : value ^ 1;
  }

  private static native void toggle(
      long inputArray, long inputSchema, long outputArray, long outputSchema);

  private static final class Library {
    static {
      System.loadLibrary("arrow_scalar_udf");
    }

    static void load() {}
  }

  @Override
  public void evalBatch(List<FieldVector> arguments, int rows, FieldVector output) {
    Library.load();
    var allocator = output.getAllocator();
    try (var input = ArrowArray.allocateNew(allocator);
        var inputSchema = ArrowSchema.allocateNew(allocator);
        var result = ArrowArray.allocateNew(allocator);
        var resultSchema = ArrowSchema.allocateNew(allocator)) {
      Data.exportVector(allocator, arguments.get(0), null, input, inputSchema);
      toggle(
          input.memoryAddress(),
          inputSchema.memoryAddress(),
          result.memoryAddress(),
          resultSchema.memoryAddress());
      try (var vector = Data.importVector(allocator, result, resultSchema, null)) {
        vector.makeTransferPair(output).transfer();
      }
    }
  }
}
