package tech.streamfusion.udf;

/** Applies the ordinary Flink callback to an input row with its current key and state. */
@FunctionalInterface
public interface ArrowRowEvaluator {
  /** Call once per input row, in order, during the Arrow callback. */
  void evalRow(int row) throws Exception;
}
