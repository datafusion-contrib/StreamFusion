package tech.streamfusion.udf;

import java.util.List;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;

/** Optional Arrow callback for a synchronous Flink {@code TableFunction}. */
public interface ArrowTableFunction {
  /**
   * Fills the output columns with the emitted rows and returns their count. Write the zero-based
   * input row index for each emitted row into {@code parents}, in nondecreasing order. Missing
   * parent indices represent inputs that emit no rows. The engine finalizes all vector counts.
   * Inputs are read-only and all vectors are borrowed for this call.
   */
  int evalBatch(List<FieldVector> arguments, int rows, List<FieldVector> output, IntVector parents)
      throws Exception;
}
