package tech.streamfusion.udf;

import java.util.List;
import org.apache.arrow.vector.FieldVector;

/** Optional Arrow callback for a Flink {@code ScalarFunction} registered in the usual way. */
public interface ArrowScalarFunction {
  /**
   * Writes one result for each logical input row. Argument vectors follow SQL argument order. Their
   * Arrow fields describe the actual transport types. The arguments are read-only and all vectors
   * are borrowed for the duration of the call. The result vector is preallocated and the engine
   * sets its value count after the call. Write a null for each SQL NULL result.
   *
   * <p>Implement the ordinary Flink {@code eval} method with the same semantics for execution paths
   * that cannot use the Arrow callback.
   */
  void evalBatch(List<FieldVector> arguments, int rows, FieldVector result) throws Exception;
}
