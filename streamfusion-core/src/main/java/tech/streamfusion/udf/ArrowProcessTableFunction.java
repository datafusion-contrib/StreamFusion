package tech.streamfusion.udf;

import java.util.List;
import org.apache.arrow.vector.FieldVector;

/** Optional Arrow callback for a Flink {@code ProcessTableFunction}. */
public interface ArrowProcessTableFunction {
  /**
   * Processes a batch from one table argument. The columns are read-only, borrowed Arrow views in
   * table column order. Use {@code evaluator} for each row to apply its ordinary Flink callback and
   * access state, emit rows, or register timers under the correct key and event time. Flink
   * continues to apply its late-record rules and deliver timer callbacks separately.
   */
  void evalBatch(int input, List<FieldVector> columns, int rows, ArrowRowEvaluator evaluator)
      throws Exception;
}
