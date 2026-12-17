package tech.streamfusion.operator;

import tech.streamfusion.udf.ArrowRowEvaluator;

/** Ensures the stateful callback visits the original input rows in their original order. */
public final class ArrowBatchRowEvaluation implements ArrowRowEvaluator, AutoCloseable {
  private final int rows;
  private final ArrowRowEvaluator evaluator;
  private int next;
  private boolean closed;

  public ArrowBatchRowEvaluation(int rows, ArrowRowEvaluator evaluator) {
    this.rows = rows;
    this.evaluator = evaluator;
  }

  @Override
  public void evalRow(int row) throws Exception {
    if (closed) throw new IllegalStateException("Arrow batch callback has finished");
    if (row != next || row >= rows) {
      throw new IllegalArgumentException("Expected the next input row " + next + ", got " + row);
    }
    evaluator.evalRow(row);
    next++;
  }

  public void finish() {
    if (next != rows) {
      throw new IllegalStateException("Batch callback evaluated " + next + " of " + rows + " rows");
    }
  }

  @Override
  public void close() {
    closed = true;
  }
}
