package tech.streamfusion.operator;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.ByteStringTransport;
import tech.streamfusion.operator.window.stream.FlinkWindowMetrics;

/**
 * The final-result layer of the window operator core: adds {@link #emitFinal}, which fetches the
 * windows a watermark has closed and emits them as an Arrow batch shaped to the operator's output
 * row type ({@code [key?, agg…, window_start, window_end]}). Window operators that produce final
 * per-window results (single-phase, global, session) extend this; the partial-emitting local
 * operator extends the output-agnostic {@link NativeWindowOperatorCore} directly. Every native
 * operator but a source/sink is Arrow → Arrow, so the final aggregates emit Arrow too; the
 * transpose to {@code RowData} for a rowwise sink is the dedicated {@code ArrowToRowDataOperator},
 * inserted by the planner at the island perimeter.
 */
public abstract class NativeRowWindowOperatorCore extends NativeWindowOperatorCore<ArrowBatch> {
  private static final long serialVersionUID = 1257052797006630588L;



  private final RowType outputType;
  protected final boolean inputTimestampLtz;
  private final String sessionTimeZoneId;
  private transient ZoneId sessionZone;
  private transient FlinkWindowMetrics flinkWindowMetrics;

  protected NativeRowWindowOperatorCore(
      String stateName,
      long windowMillis,
      long slideMillis,
      int[] valueTypes,
      int[] aggregateKinds,
      String timeZoneId,
      boolean inputTimestampLtz,
      String sessionTimeZoneId,
      RowType outputType,
      int[] keyTimestampPrecisions,
      int maxParallelism) {
    super(
        stateName,
        windowMillis,
        slideMillis,
        valueTypes,
        aggregateKinds,
        timeZoneId,
        keyTimestampPrecisions,
        maxParallelism);
    this.outputType = outputType;
    this.inputTimestampLtz = inputTimestampLtz;
    this.sessionTimeZoneId = sessionTimeZoneId;
  }

  @Override
  protected boolean permitsRegionalCalendar() {
    return inputTimestampLtz;
  }

  @Override
  public void open() throws Exception {
    super.open();
    sessionZone = ZoneId.of(sessionTimeZoneId);
    flinkWindowMetrics =
        new FlinkWindowMetrics(getMetricGroup(), getProcessingTimeService());
  }

  @Override
  public void processWatermark(Watermark mark) throws Exception {
    if (isEventTimeWindow()) {
      flinkWindowMetrics.onWatermark(mark.getTimestamp());
    }
    super.processWatermark(mark);
  }

  /** Samples the native late-row total into Flink's counter and meter. */
  protected final void reportLateRecords(long cumulativeLateRecords) {
    flinkWindowMetrics.reportLateRecords(cumulativeLateRecords);
  }

  /**
   * Emits the windows the watermark has closed as Arrow batches in the output row order {@code
   * [key?, agg0..aggN-1, window_start, window_end]}. The native flush carries keys in their natural
   * type (int widened to int64, timestamps as component pairs), the aggregate results already in
   * their output Arrow type, and the two window bounds as int64 epoch millis; this reshapes them
   * into the output Arrow schema, narrowing int keys, carrying timestamp-key components through,
   * and rendering the window bounds as session-local timestamps (matching the host). Nothing is
   * emitted for an empty flush.
   */
  protected final void emitFinal(long watermark, int[] keyTypes) {
    flushBatches(watermark, (arrayAddress, schemaAddress) -> {
      if (Thread.currentThread().isInterrupted()) {
        throw new java.util.concurrent.CancellationException("native window firing interrupted");
      }
      try (ArrowArray array = ArrowArray.wrap(arrayAddress);
          ArrowSchema schema = ArrowSchema.wrap(schemaAddress);
          VectorSchemaRoot flush = Data.importVectorSchemaRoot(allocator, array, schema, dictionaries)) {
        emitFinalBatch(flush, keyTypes);
      }
    });
  }

  protected void flushBatches(long watermark, Native.BatchReceiver receiver) {
    try (ArrowArray array = ArrowArray.allocateNew(allocator);
        ArrowSchema schema = ArrowSchema.allocateNew(allocator)) {
      flushHandle(watermark, array.memoryAddress(), schema.memoryAddress());
      receiver.accept(array.memoryAddress(), schema.memoryAddress());
    }
  }

  private void emitFinalBatch(VectorSchemaRoot flush, int[] keyTypes) {
    int keyCount = keyTypes.length;
    int aggregates = aggregateCount();
    int n = flush.getRowCount();
    if (n == 0) {
      return;
    }
    var schema = runtimeOptions().arrowSchema(outputType);
    int[] byteStringKeys =
        java.util.stream.IntStream.range(0, keyCount)
            .filter(key -> keyTypes[key] == KEY_BINARY
                && outputType.getTypeAt(key).is(LogicalTypeFamily.CHARACTER_STRING))
            .toArray();
    if (byteStringKeys.length > 0) schema = ByteStringTransport.inputSchema(schema, byteStringKeys);
    VectorSchemaRoot out = VectorSchemaRoot.create(schema, allocator);
    int properties = outputType.getFieldCount() - keyCount - aggregates;
    boolean transferBuffers = properties == 0;
    boolean emitted = false;
    try {
      if (!transferBuffers) out.allocateNew();
      for (int j = 0; j < keyCount; j++) {
        copyKeyColumn(flush.getVector("key" + j), out.getVector(j), n, transferBuffers);
      }
      for (int a = 0; a < aggregates; a++) {
        if (transferBuffers) {
          transferColumn(flush.getVector("result" + a), out.getVector(keyCount + a));
        } else {
          copyColumn(flush.getVector("result" + a), out.getVector(keyCount + a), n);
        }
      }
      // Window properties follow the keys and aggregates. TVF aggregates carry start/end.
      // Legacy
      // group windows carry none, or start/end plus rowtime/proctime attributes in Flink's
      // order.
      int base = keyCount + aggregates;
      if (properties == 1) {
        throw new IllegalStateException("window output cannot contain exactly one property");
      }
      BigIntVector starts = (BigIntVector) flush.getVector("window_start");
      BigIntVector ends = (BigIntVector) flush.getVector("window_end");
      if (properties >= 2) {
        fillLocalTimestamps(starts, out.getVector(base), isLtz(base), n);
        fillLocalTimestamps(ends, out.getVector(base + 1), isLtz(base + 1), n);
      }
      if (properties >= 3 && isEventTimeWindow()) {
        fillLocalTimestamps(ends, out.getVector(base + 2), isLtz(base + 2), n, -1L);
      } else if (properties >= 3) {
        fillTimestampNulls(out.getVector(base + 2), n);
      }
      if (properties >= 4) {
        fillTimestampNulls(out.getVector(base + 3), n);
      }
      out.setRowCount(n);
      emitted = true;
      ColumnarRecordMetrics.emitOwned(output, getMetricGroup(), out);
    } finally {
      if (!emitted) out.close();
    }
  }

  private static void copyColumn(FieldVector source, FieldVector target, int n) {
    for (int i = 0; i < n; i++) target.copyFromSafe(i, i, source);
  }

  /** Moves unchanged buffers into the vector created from the declared output field. */
  private static void transferColumn(FieldVector source, FieldVector target) {
    source.makeTransferPair(target).transfer();
  }

  /**
   * Copies a key column, undoing the native carriage: an int key widened to int64 narrows back to
   * int32, and timestamp keys retain their component buffers; every other key type matches and
   * transfers its buffers only for outputs without window properties.
   */
  private static void copyKeyColumn(FieldVector source, FieldVector target, int n, boolean transferBuffers) {
    if (target instanceof IntVector && source instanceof BigIntVector) {
      if (transferBuffers) target.allocateNew();
      IntVector dst = (IntVector) target;
      BigIntVector src = (BigIntVector) source;
      for (int i = 0; i < n; i++) {
        if (src.isNull(i)) {
          dst.setNull(i);
        } else {
          dst.setSafe(i, (int) src.get(i));
        }
      }
    } else if (isTimestampVector(target) && source instanceof BigIntVector) {
      if (transferBuffers) target.allocateNew();
      BigIntVector src = (BigIntVector) source;
      for (int i = 0; i < n; i++) {
        if (src.isNull(i)) {
          setTimestampNull(target, i);
        } else {
          setTimestampNanos(target, i, src.get(i));
        }
      }
    } else if (transferBuffers) {
      transferColumn(source, target);
    } else {
      copyColumn(source, target, n);
    }
  }

  /**
   * Renders int64 epoch-millis window bounds as session-local timestamp components, as the host
   * does.
   */
  private boolean isLtz(int field) {
    return outputType.getTypeAt(field).getTypeRoot()
        == LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
  }

  private void fillLocalTimestamps(
      BigIntVector source, FieldVector target, boolean targetLtz, int n) {
    fillLocalTimestamps(source, target, targetLtz, n, 0L);
  }

  /** As above, offsetting the source millis first (e.g. -1 ms for a window's rowtime = end - 1). */
  private void fillLocalTimestamps(
      BigIntVector source, FieldVector target, boolean targetLtz, int n, long offsetMillis) {
    for (int i = 0; i < n; i++) {
      if (source.isNull(i)) {
        setTimestampNull(target, i);
      } else {
        long boundary = source.get(i) + offsetMillis;
        long rendered;
        if (usesLocalWindowBounds()) {
          rendered =
              targetLtz
                  ? org.apache.flink.table.runtime.util.TimeWindowUtil.toEpochMills(
                      boundary, sessionZone)
                  : boundary;
        } else if (targetLtz) {
          // A window-time property is an instant. LTZ input boundaries already are epoch millis;
          // plain TIMESTAMP boundaries are local wall-clock and must be interpreted in the session
          // zone.
          rendered =
              inputTimestampLtz
                  ? boundary
                  : Instant.ofEpochMilli(boundary)
                      .atZone(ZoneOffset.UTC)
                      .toLocalDateTime()
                      .atZone(sessionZone)
                      .toInstant()
                      .toEpochMilli();
        } else {
          // Visible window_start/end are plain TIMESTAMP wall-clock values.
          rendered =
              inputTimestampLtz
                  ? Instant.ofEpochMilli(boundary)
                      .atZone(sessionZone)
                      .toLocalDateTime()
                      .toInstant(ZoneOffset.UTC)
                      .toEpochMilli()
                  : boundary;
        }
        tech.streamfusion.arrow.TimestampAccessor.set(target, i,
            org.apache.flink.table.data.TimestampData.fromEpochMillis(rendered));
      }
    }
  }

  private static boolean isTimestampVector(FieldVector vector) {
    return tech.streamfusion.arrow.TimestampAccessor.isTimestamp(vector);
  }

  private static void setTimestampNanos(FieldVector target, int i, long nanos) {
    tech.streamfusion.arrow.TimestampAccessor.set(target, i,
        org.apache.flink.table.data.TimestampData.fromEpochMillis(Math.floorDiv(nanos, 1000000L), (int) Math.floorMod(nanos, 1000000L)));
  }

  private static void setTimestampNull(FieldVector target, int i) {
    tech.streamfusion.arrow.TimestampAccessor.set(target, i, null);
  }

  private static void fillTimestampNulls(FieldVector target, int n) {
    for (int i = 0; i < n; i++) {
      setTimestampNull(target, i);
    }
  }
}
