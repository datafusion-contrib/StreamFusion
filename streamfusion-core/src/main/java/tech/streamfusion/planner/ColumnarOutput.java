package tech.streamfusion.planner;

/**
 * Marks a physical rel that produces {@link tech.streamfusion.operator.ArrowBatch}es
 * rather than rows — a native columnar operator, a columnar source, or the row→Arrow transpose. The
 * transition pass uses this (with {@link ColumnarInput}) to decide whether an edge needs a
 * row↔columnar transpose.
 */
public interface ColumnarOutput {
  /** Whether this producer is admitted only when its immediate consumer keeps the Arrow carrier. */
  default boolean requiresColumnarConsumer() {
    return false;
  }

  /** Whether this single-input producer forwards the input's string bytes and caches as-is. */
  default boolean forwardsStringRepresentation() {
    return false;
  }
}
