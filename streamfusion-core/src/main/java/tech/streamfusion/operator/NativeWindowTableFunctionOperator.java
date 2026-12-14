package tech.streamfusion.operator;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.CDataDictionaryProvider;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import tech.streamfusion.Native;
import tech.streamfusion.compat.FlinkStreamOperator;

/**
 * Stateless windowing table function, columnar in and out: the Arrow-batch analog of Flink's {@link
 * org.apache.flink.table.runtime.operators.window.tvf.unslicing.UnsliceWindowAggProcessor}-fed
 * {@code WindowTableFunctionOperator}. Each incoming batch is assigned to its window(s) natively
 * and emitted with {@code window_start}/{@code window_end}/{@code window_time} appended (rows
 * fanned out, one copy per window, for hopping/cumulative). It does no event-time buffering — the
 * downstream window join or aggregate does — so it forwards watermarks unchanged (the default
 * {@link AbstractStreamOperator} behavior); carrying Arrow lets it chain with the native window
 * operators without transposing.
 *
 * <p>An event-time TVF assigns each row by its rowtime column. A **proctime** TVF assigns every row
 * in a batch to the window(s) covering the operator's current processing-time clock (Flink's
 * processing-time assigner uses the clock, not a row value); the downstream window join/rank closes
 * those windows on a processing-time timer. The TVF itself stays stateless either way.
 */
public class NativeWindowTableFunctionOperator extends FlinkStreamOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private static final long serialVersionUID = 6335425657954655220L;

  private final int timeColumn;
  private final long windowMillis;
  private final long slideMillis;
  private final boolean cumulative;
  private final boolean proctime;
  private final long boundaryOffsetMillis;
  private String calendarZoneId;
  private transient WindowCalendar calendar;

  private transient BufferAllocator allocator;
  private transient CDataDictionaryProvider dictionaries;
  private transient Counter numNullRowTimeRecordsDropped;

  public NativeWindowTableFunctionOperator(
      int timeColumn, long windowMillis, long slideMillis, boolean cumulative, boolean proctime) {
    this(timeColumn, windowMillis, slideMillis, cumulative, proctime, 0);
  }

  public NativeWindowTableFunctionOperator(
      int timeColumn,
      long windowMillis,
      long slideMillis,
      boolean cumulative,
      boolean proctime,
      long boundaryOffsetMillis) {
    this(timeColumn, windowMillis, slideMillis, cumulative, proctime, boundaryOffsetMillis, null);
  }

  public NativeWindowTableFunctionOperator(
      int timeColumn,
      long windowMillis,
      long slideMillis,
      boolean cumulative,
      boolean proctime,
      String calendarZoneId) {
    this(timeColumn, windowMillis, slideMillis, cumulative, proctime, 0, calendarZoneId);
  }

  private NativeWindowTableFunctionOperator(
      int timeColumn,
      long windowMillis,
      long slideMillis,
      boolean cumulative,
      boolean proctime,
      long boundaryOffsetMillis,
      String calendarZoneId) {
    this.calendarZoneId = calendarZoneId;
    this.timeColumn = timeColumn;
    this.windowMillis = windowMillis;
    this.slideMillis = slideMillis;
    this.cumulative = cumulative;
    this.proctime = proctime;
    this.boundaryOffsetMillis = boundaryOffsetMillis;
  }

  public NativeWindowTableFunctionOperator withCalendarZone(String zoneId) {
    calendarZoneId = zoneId;
    return this;
  }

  public NativeWindowTableFunctionOperator withGridOffset(long offsetMillis) {
    return offsetMillis == 0 ? this : new OffsetWindow(this, offsetMillis);
  }

  protected long gridOffsetMillis() {
    return 0;
  }

  private static final class OffsetWindow extends NativeWindowTableFunctionOperator {
    private static final long serialVersionUID = 1L;

    private final long offsetMillis;

    private OffsetWindow(NativeWindowTableFunctionOperator source, long offsetMillis) {
      super(
          source.timeColumn,
          source.windowMillis,
          source.slideMillis,
          source.cumulative,
          source.proctime,
          source.boundaryOffsetMillis,
          source.calendarZoneId);
      this.offsetMillis = offsetMillis;
    }

    @Override
    protected long gridOffsetMillis() {
      return offsetMillis;
    }
  }

  @Override
  public void open() throws Exception {
    super.open();
    NativeAllocator.initializeFor(this);
    allocator = NativeAllocator.SHARED;
    dictionaries = NativeAllocator.DICTIONARIES;
    if (calendarZoneId != null) calendar = new WindowCalendar(calendarZoneId, proctime);
    numNullRowTimeRecordsDropped = getMetricGroup().counter("numNullRowTimeRecordsDropped");
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> element) {
    ColumnarRecordMetrics.countIngested(getMetricGroup(), element.getValue().rowCount());
    VectorSchemaRoot in = element.getValue().root();
    if (!proctime) {
      numNullRowTimeRecordsDropped.inc(in.getVector(timeColumn).getNullCount());
    }
    // The input batch's buffers belong to the upstream operator's allocator; the C Data export must
    // use that same allocator. The operator's own allocator owns only the imported result.
    BufferAllocator inAllocator =
        in.getFieldVectors().isEmpty() ? allocator : in.getFieldVectors().get(0).getAllocator();
    VectorSchemaRoot assigned;
    try (ArrowArray inArray = ArrowArray.allocateNew(inAllocator);
        ArrowSchema inSchema = ArrowSchema.allocateNew(inAllocator);
        ArrowArray outArray = ArrowArray.allocateNew(allocator);
        ArrowSchema outSchema = ArrowSchema.allocateNew(allocator)) {
      Data.exportVectorSchemaRoot(inAllocator, in, dictionaries, inArray, inSchema);
      long now = proctime ? getProcessingTimeService().getCurrentProcessingTime() : 0;
      if (calendar != null) {
        Native.assignCalendarWindows(
            inArray.memoryAddress(),
            inSchema.memoryAddress(),
            outArray.memoryAddress(),
            outSchema.memoryAddress(),
            timeColumn,
            windowMillis,
            slideMillis,
            cumulative,
            proctime,
            now,
            gridOffsetMillis(),
            calendar);
      } else {
        Native.assignWindows(
            inArray.memoryAddress(),
            inSchema.memoryAddress(),
            outArray.memoryAddress(),
            outSchema.memoryAddress(),
            timeColumn,
            windowMillis,
            slideMillis,
            cumulative,
            proctime,
            now,
            boundaryOffsetMillis,
            gridOffsetMillis());
      }
      assigned = Data.importVectorSchemaRoot(allocator, outArray, outSchema, dictionaries);
    } finally {
      in.close(); // the input batch is consumed
    }
    if (!tech.streamfusion.compat.RuntimeCompat.windowTvfPreservesRowKinds()) {
      var kinds = assigned.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
      if (kinds != null) {
        var tags = (org.apache.arrow.vector.TinyIntVector) kinds;
        tags.allocateNew(assigned.getRowCount());
        for (int row = 0; row < assigned.getRowCount(); row++) tags.setSafe(row, 0);
        tags.setValueCount(assigned.getRowCount());
      }
    }
    ColumnarRecordMetrics.emit(output, getMetricGroup(), new ArrowBatch(assigned));
  }
}
