package tech.streamfusion.operator;

import java.time.Duration;
import java.util.NoSuchElementException;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

/**
 * The native source's per-split watermark strategy, reproducing Flink's pushed-down SQL watermark
 * (`WATERMARK FOR rt AS rt [- INTERVAL const]`). The source operator runs one
 * generator per split and combines them with min + idleness — Flink's own machinery, driven by the
 * batch record metadata the emitter supplies (each per-partition batch's max watermark candidate).
 * Periodic mode emits the split's running maximum on the pipeline's auto-watermark interval.
 * On-event mode uses Arrow slices to preserve the order of rows and advancing watermarks.
 */
public final class NativeSourceWatermarks {

  private NativeSourceWatermarks() {}

  public static WatermarkStrategy<ArrowBatch> strategy(long idleTimeoutMillis) {
    return strategy(idleTimeoutMillis, false);
  }

  public static WatermarkStrategy<ArrowBatch> strategy(long idleTimeoutMillis, boolean emitOnEvent) {
    WatermarkStrategy<ArrowBatch> strategy =
        WatermarkStrategy.forGenerator(
            context -> emitOnEvent ? new OnEventGenerator() : new MaxCandidateGenerator());
    return idleTimeoutMillis > 0
        ? strategy.withIdleness(Duration.ofMillis(idleTimeoutMillis))
        : strategy;
  }

  /** Owns a batch while the split reader emits its slices. */
  public static final class EventBatch implements AutoCloseable {
    private final WatermarkExpression.Values candidates;
    private final WatermarkExpression.Values rowtimes;
    private final long firstOffset;
    private final int rowCount;
    private VectorSchemaRoot root;
    private int nextRow;
    private long watermark;

    public EventBatch(
        VectorSchemaRoot root,
        int rowtimeIndex,
        WatermarkExpression.Evaluator expression,
        long firstOffset,
        long previousWatermark) {
      this.root = root;
      this.firstOffset = firstOffset;
      rowCount = root.getRowCount();
      watermark = previousWatermark;
      try {
        rowtimes = WatermarkExpression.timestampValues(root.getVector(rowtimeIndex));
        candidates = expression.evaluate(root);
      } catch (RuntimeException | Error failure) {
        root.close();
        throw failure;
      }
    }

    public boolean hasNext() {
      return nextRow < rowCount;
    }

    public long watermark() {
      return watermark;
    }

    public NativeSourceRecord next() {
      if (!hasNext()) throw new NoSuchElementException();
      int start = nextRow;
      long maxRowtime = Long.MIN_VALUE;
      long maxCandidate = Long.MIN_VALUE;
      // Flink emits the row that advances the watermark before emitting the watermark itself.
      // Group preceding rows that cannot advance it into the same Arrow slice.
      while (nextRow < rowCount) {
        int row = nextRow++;
        if (!rowtimes.isNull(row)) maxRowtime = Math.max(maxRowtime, rowtimes.getMillis(row));
        if (!candidates.isNull(row)) {
          long candidate = candidates.getMillis(row);
          maxCandidate = Math.max(maxCandidate, candidate);
          if (candidate > watermark) {
            watermark = candidate;
            break;
          }
        }
      }
      VectorSchemaRoot emitted;
      if (start == 0 && nextRow == rowCount) {
        emitted = root;
        root = null;
      } else {
        emitted = root.slice(start, nextRow - start);
      }
      return new NativeSourceRecord(
          new ArrowBatch(emitted, new Summary(maxRowtime, maxCandidate)), firstOffset + nextRow,
          maxRowtime);
    }

    @Override
    public void close() {
      try (var remaining = root) {
        root = null;
        candidates.close();
      }
    }
  }

  /**
   * Evaluate before reducing: calendar month-end clamping can reverse timestamp order. Rowtime is a
   * timestamp or a BIGINT carrying epoch millis for {@code TO_TIMESTAMP_LTZ(col, 3)}.
   */
  static Summary summarize(
      VectorSchemaRoot root, int index, WatermarkExpression.Evaluator expression) {
    if (index < 0) {
      return new Summary(Long.MIN_VALUE, Long.MIN_VALUE);
    }
    FieldVector vector = root.getVector(index);
    WatermarkExpression.Values rowtimes = WatermarkExpression.timestampValues(vector);
    int rows = root.getRowCount();
    long max = Long.MIN_VALUE;
    long candidate = Long.MIN_VALUE;
    try (WatermarkExpression.Values candidates = expression.evaluate(root)) {
      for (int i = 0; i < rows; i++) {
        if (!vector.isNull(i)) {
          max = Math.max(max, rowtimes.getMillis(i));
        }
        if (!candidates.isNull(i)) {
          candidate = Math.max(candidate, candidates.getMillis(i));
        }
      }
    }
    return new Summary(max, candidate);
  }

  /**
   * Source-local values that remain readable after downstream releases the batch's Arrow buffers.
   */
  static final class Summary {
    final long maxRowtimeMillis;
    final long maxWatermarkMillis;

    Summary(long maxRowtimeMillis, long maxWatermarkMillis) {
      this.maxRowtimeMillis = maxRowtimeMillis;
      this.maxWatermarkMillis = maxWatermarkMillis;
    }
  }

  private static final class MaxCandidateGenerator implements WatermarkGenerator<ArrowBatch> {

    private long currentWatermark = Long.MIN_VALUE;

    @Override
    public void onEvent(ArrowBatch batch, long timestamp, WatermarkOutput output) {
      currentWatermark = Math.max(currentWatermark, batch.sourceWatermarkMillis());
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
      output.emitWatermark(new Watermark(currentWatermark));
    }
  }

  private static final class OnEventGenerator implements WatermarkGenerator<ArrowBatch> {
    @Override
    public void onEvent(ArrowBatch batch, long timestamp, WatermarkOutput output) {
      long candidate = batch.sourceWatermarkMillis();
      if (candidate != Long.MIN_VALUE) output.emitWatermark(new Watermark(candidate));
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {}
  }
}
