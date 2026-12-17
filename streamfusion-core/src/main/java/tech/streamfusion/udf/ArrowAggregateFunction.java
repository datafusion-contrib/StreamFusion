package tech.streamfusion.udf;

import java.util.List;
import org.apache.arrow.vector.FieldVector;

/** Optional Arrow callback for a Flink {@code AggregateFunction}. */
public interface ArrowAggregateFunction {
  /**
   * Processes read-only Arrow argument columns in SQL argument order. Use {@code evaluator} for
   * each input row to apply the ordinary Flink aggregate callback with its keyed accumulator.
   * Argument vectors and the evaluator are borrowed for this call.
   */
  void evalBatch(List<FieldVector> arguments, int rows, ArrowRowEvaluator evaluator)
      throws Exception;
}
