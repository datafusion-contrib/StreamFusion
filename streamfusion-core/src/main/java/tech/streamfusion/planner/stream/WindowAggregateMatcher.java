package tech.streamfusion.planner.stream;

import tech.streamfusion.planner.common.WindowAggregateKind;
import static tech.streamfusion.operator.NativeWindowOperatorCore.KIND_HIDDEN_LIVE_COUNT;
import static tech.streamfusion.operator.NativeWindowOperatorCore.KIND_LIVE_COUNT;
import static tech.streamfusion.operator.NativeWindowOperatorCore.KIND_COUNT_DISTINCT_WITH_COUNTS;
import static tech.streamfusion.operator.NativeWindowOperatorCore.KIND_RETRACT_COUNT;
import static tech.streamfusion.operator.NativeWindowOperatorCore.KIND_RETRACT_SUM;

import java.time.Duration;
import java.util.Arrays;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Calc;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.table.planner.plan.logical.CumulativeWindowSpec;
import org.apache.flink.table.planner.plan.logical.HoppingWindowSpec;
import org.apache.flink.table.planner.plan.logical.TimeAttributeWindowingStrategy;
import org.apache.flink.table.planner.plan.logical.TumblingWindowSpec;
import org.apache.flink.table.planner.plan.logical.WindowAttachedWindowingStrategy;
import org.apache.flink.table.planner.plan.logical.WindowSpec;
import org.apache.flink.table.planner.plan.logical.WindowingStrategy;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalLocalWindowAggregate;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalRel;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalWindowAggregate;
import org.apache.flink.table.planner.plan.utils.ChangelogPlanUtils;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import tech.streamfusion.compat.FlinkCompat;

/** Shared admission and encoding for single-phase and local window aggregation. */
final class WindowAggregateMatcher {
  private static final ConfigOption<Boolean> SINGLE_PHASE_STRING_EXTREMA =
      ConfigOptions.key("streamfusion.window.string-extrema.single-phase.enabled")
          .booleanType()
          .noDefaultValue();

  static final org.apache.flink.configuration.ConfigOption<Boolean> ATTACHED_SINGLE_PHASE =
      ConfigOptions.key("streamfusion.window.attached.single-phase.enabled")
          .booleanType()
          .noDefaultValue();

  static final int KIND_SUM = WindowAggregateKind.SUM;
  /** MIN/MAX (the Rust GroupAggState routes these to the Extremes multiset). */
  static final int KIND_MIN = WindowAggregateKind.MIN;
  static final int KIND_MAX = WindowAggregateKind.MAX;
  static final int KIND_COUNT = WindowAggregateKind.COUNT;
  static final int KIND_AVG = WindowAggregateKind.AVG;
  static final int KIND_COUNT_DISTINCT = WindowAggregateKind.COUNT_DISTINCT;
  static final int KIND_SUM_ZERO = GroupAggregateMatcher.KIND_SUM_ZERO;

  /** The local half of a two-phase AVG: the widened running sum alone (the count partial is a
   * separate {@link #KIND_COUNT} state); the global divides after merging. */
  static final int KIND_AVG_PARTIAL_SUM = WindowAggregateKind.AVG_PARTIAL_SUM;

  private WindowAggregateMatcher() {}

  static boolean nullOnlyInput(int kind) {
    return kind == KIND_COUNT
        || kind == KIND_RETRACT_COUNT
        || kind == KIND_LIVE_COUNT
        || kind == tech.streamfusion.operator.NativeWindowOperatorCore.KIND_HIDDEN_LIVE_COUNT;
  }

  static boolean matches(
      RelNode node,
      WindowingStrategy windowing,
      int[] grouping,
      scala.collection.Seq<AggregateCall> aggCalls,
      RelDataType inputType) {
    if (singlePhaseStringExtremaReason(node, windowing, aggCalls, inputType) != null
        || !supportedInput(node, windowing, aggCalls, inputType)
        || !WindowZoneGate.admits(node, windowing)) {
      return false;
    }
    if (windowing instanceof WindowAttachedWindowingStrategy) {
      WindowSpec attached = windowing.getWindow();
      return admitsAttachedSinglePhase(node)
          && (attached instanceof TumblingWindowSpec
              || attached instanceof HoppingWindowSpec
              || attached instanceof CumulativeWindowSpec)
          && matchesAttachedLocal(node, windowing, grouping, aggCalls, inputType);
    }
    WindowSpec spec = windowing.getWindow();
    boolean aligned;
    if (spec instanceof TumblingWindowSpec) {
      Duration offset = ((TumblingWindowSpec) spec).getOffset();
      aligned = offset == null || offset.isZero();
    } else if (spec instanceof HoppingWindowSpec) {
      Duration offset = ((HoppingWindowSpec) spec).getOffset();
      aligned = offset == null || offset.isZero();
    } else if (spec instanceof CumulativeWindowSpec) {
      // The native cumulative assignment buckets on the max size from epoch, so only a zero offset
      // matches the host.
      Duration offset = ((CumulativeWindowSpec) spec).getOffset();
      aligned = offset == null || offset.isZero();
    } else {
      aligned = false;
    }
    if (windowing.isProctime()) {
      // Proctime windows fire on a processing-time timer chained at each slide boundary and assign by
      // the clock. The timer walks slide boundaries, so the slide must divide the size for every
      // window end to land on one — true for tumbling (slide == size) and the aligned hopping/
      // cumulative cases (a non-dividing hop falls back). Single-phase only. Sessions are not a
      // fixed-grid shape (aligned is false) and are handled by matchesSession instead.
      if (!aligned) {
        return false;
      }
      long slide = windowSlide(windowing);
      boolean slideDividesSize = slide > 0 && windowSize(windowing) % slide == 0;
      return slideDividesSize
          && proctimeTimeAttribute(windowing)
          && supportedAggregates(grouping, aggCalls, inputType);
    }
    return aligned && supportedAggregation(windowing, grouping, aggCalls, inputType);
  }

  private static boolean admitsAttachedSinglePhase(RelNode node) {
    return ShortcutUtils.unwrapTableConfig(node).getOptional(ATTACHED_SINGLE_PHASE).orElse(true);
  }

  /** Whether the window orders by processing time (fired by a clock timer rather than a watermark). */
  static boolean isProctime(WindowingStrategy windowing) {
    return windowing.isProctime();
  }

  private static boolean proctimeTimeAttribute(WindowingStrategy windowing) {
    return windowing instanceof TimeAttributeWindowingStrategy
        && supportedTimeAttribute(windowing);
  }

  /**
   * Whether the window's time attribute is one the operator renders correctly: a local-time-zone
   * attribute (window bounds emitted in the session zone) or a plain TIMESTAMP (bounds emitted as the
   * raw wall-clock — the operator is told to render in UTC via {@link #isLtz}).
   */
  static boolean supportedTimeAttribute(WindowingStrategy windowing) {
    LogicalTypeRoot root = windowing.getTimeAttributeType().getTypeRoot();
    return root == LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE
        || root == LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE;
  }

  /**
   * Whether the time attribute is local-zoned (vs a plain TIMESTAMP). The window operator renders its
   * window_start/window_end through the session zone when true, and through UTC (raw wall-clock) when
   * false — see how the exec nodes choose the render zone.
   */
  static boolean isLtz(WindowingStrategy windowing) {
    return windowing.getTimeAttributeType().getTypeRoot()
        == LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
  }

  static boolean isCumulative(WindowingStrategy windowing) {
    return windowing.getWindow() instanceof CumulativeWindowSpec;
  }

  /**
   * The local half of a two-phase hopping aggregation: the same user aggregates as the single-phase
   * matcher (one input per aggregate) over a hopping window whose slide divides its size. The local
   * pre-aggregates per slice (width = slide). The planner's intermediate also carries a synthetic
   * {@code COUNT(*)} column between the partials and the slice end; it is not an aggregate call
   * here, so {@link #hoppingLocalKinds} appends a count to fill that column (the global ignores
   * it). Every non-AVG aggregate has a single-field mergeable partial (the SUMs mirror Flink's
   * nullable-sum buffer), so the value types are the single-phase set.
   */
  static boolean matchesHoppingLocal(
      RelNode node,
      WindowingStrategy windowing,
      int[] grouping,
      scala.collection.Seq<AggregateCall> aggCalls,
      RelDataType inputType) {
    if (!supportedInput(node, windowing, aggCalls, inputType)
        || !(windowing.getWindow() instanceof HoppingWindowSpec)) {
      return false;
    }
    if (!WindowZoneGate.admits(node, windowing)) {
      return false;
    }
    HoppingWindowSpec hop = (HoppingWindowSpec) windowing.getWindow();
    if (hop.getOffset() != null && !hop.getOffset().isZero()) {
      return false;
    }
    long slide = hop.getSlide().toMillis();
    if (slide == 0 || hop.getSize().toMillis() % slide != 0) {
      return false;
    }
    return supportedAggregation(windowing, grouping, aggCalls, inputType);
  }

  /**
   * A window-attached local half (Nexmark q5): the input rows already carry their window as
   * {@code window_start}/{@code window_end} columns (an upstream window aggregate's output being
   * re-aggregated per window), so there is no rowtime to slice — the local folds each row into the one
   * window it names. AVG contributes two positional partial columns, like the hopping local.
   * Event-time only.
   */
  static boolean matchesAttachedLocal(
      RelNode node,
      WindowingStrategy windowing,
      int[] grouping,
      scala.collection.Seq<AggregateCall> aggCalls,
      RelDataType inputType) {
    if (!supportedInput(node, windowing, aggCalls, inputType)
        || (insertOnlyInput(node) && hasFilters(aggCalls))
        || !(windowing instanceof WindowAttachedWindowingStrategy)
        || !windowing.isRowtime()) {
      return false;
    }
    if (!WindowZoneGate.admits(node, windowing)) {
      return false;
    }
    return supportedAggregates(grouping, aggCalls, inputType);
  }

  /** The input-column index of the attached {@code window_start}. */
  static int windowStartColumn(WindowingStrategy windowing) {
    return ((WindowAttachedWindowingStrategy) windowing).getWindowStart();
  }

  /** The input-column index of the attached {@code window_end}. */
  static int windowEndColumn(WindowingStrategy windowing) {
    return ((WindowAttachedWindowingStrategy) windowing).getWindowEnd();
  }

  /**
   * Local-half aggregate kinds for a hopping window: the user aggregates plus a trailing
   * {@code COUNT} that fills the planner's synthetic {@code count1$1} intermediate column.
   */
  static int[] hoppingLocalKinds(scala.collection.Seq<AggregateCall> aggCalls) {
    int[] user = kinds(aggCalls);
    int[] withCount = new int[user.length + 1];
    System.arraycopy(user, 0, withCount, 0, user.length);
    withCount[user.length] = aggregateKind(SqlKind.COUNT);
    return withCount;
  }

  /** Value columns for the hopping local, including the synthetic count1 column (counts rows). */
  static int[] hoppingLocalValueColumns(scala.collection.Seq<AggregateCall> aggCalls) {
    int[] user = valueColumns(aggCalls);
    int[] withCount = Arrays.copyOf(user, user.length + 1);
    withCount[user.length] = -1; // the synthetic count1$1 counts rows over the synthesized column
    return withCount;
  }

  /** Value-type codes for the hopping local; the trailing synthetic count1 column is a bigint (0). */
  static int[] hoppingLocalValueTypes(
      scala.collection.Seq<AggregateCall> aggCalls, RelDataType inputType) {
    int[] user = valueTypeCodes(aggCalls, inputType);
    return Arrays.copyOf(user, user.length + 1); // copyOf pads the new slot with 0 (bigint)
  }

  /**
   * Slice width for the local half: the window size for tumbling, the slide for hopping, the step
   * for cumulative — i.e. the spacing between successive slice ends, which {@link #windowSlide}
   * already returns for every shape.
   */
  static long sliceSize(WindowingStrategy windowing) {
    return windowSlide(windowing);
  }

  /** A session-window aggregate the native operator handles (single-phase only by construction). */
  static boolean matchesSession(
      RelNode node,
      WindowingStrategy windowing,
      int[] grouping,
      scala.collection.Seq<AggregateCall> aggCalls,
      RelDataType inputType) {
    if (!(windowing instanceof TimeAttributeWindowingStrategy)
        || singlePhaseStringExtremaReason(node, windowing, aggCalls, inputType) != null
        || (insertOnlyInput(node) ? hasFilters(aggCalls)
            : !supportedRetractingAggregates(node, aggCalls, inputType))
        || !(FlinkCompat.isSessionWindow(windowing.getWindow()))) {
      return false;
    }
    if (!WindowZoneGate.admits(node, windowing)) {
      return false;
    }
    if (windowing.isProctime()) {
      // Proctime sessions time the gap on the clock and close on a processing-time timer registered
      // at each element's `now + gap`; the time attribute is a local-time-zone proctime column.
      return proctimeTimeAttribute(windowing) && supportedAggregates(grouping, aggCalls, inputType);
    }
    return supportedAggregation(windowing, grouping, aggCalls, inputType);
  }

  /**
   * Window-independent admission: a supported event-time attribute, scalar grouping keys, and
   * aggregates that each read a supported value column.
   */
  private static boolean supportedAggregation(
      WindowingStrategy windowing,
      int[] grouping,
      scala.collection.Seq<AggregateCall> aggCalls,
      RelDataType inputType) {
    if (!(windowing instanceof TimeAttributeWindowingStrategy) || !windowing.isRowtime()) {
      return false;
    }
    // The time attribute must be one the operator renders correctly: local-time-zone (bounds in the
    // session zone) or plain TIMESTAMP (bounds as raw wall-clock, rendered in UTC — see isLtz).
    if (!supportedTimeAttribute(windowing)) {
      return false;
    }
    return supportedAggregates(grouping, aggCalls, inputType);
  }

  /**
   * The grouping-key and aggregate terms shared by event-time and proctime windows (the time-attribute
   * gate differs and is checked by the callers): at most the supported grouping keys, and aggregates
   * that each read a single supported value column (or none, for COUNT(*)).
   */
  static boolean supportedAggregates(
      int[] grouping, scala.collection.Seq<AggregateCall> aggCalls, RelDataType inputType) {
    // An empty aggregate list is allowed — a grouping-only window (GROUP BY keys + window with no
    // aggregate function) is a windowed distinct, emitting one row per (key, window).
    if (!supportedKeys(grouping, inputType)) {
      return false;
    }

    // Each aggregate reads its own value column (so SUM(a), SUM(b) over different columns is fine),
    // or none for COUNT(*) (which the operator counts over a synthesized non-null column). The
    // per-kind value-type gates below enforce the parity intersection in
    // docs/operators/window-aggregate.md.
    for (int i = 0; i < aggCalls.size(); i++) {
      AggregateCall call = aggCalls.apply(i);
      int kind = aggregateKind(call.getAggregation().getKind());
      if (kind < 0 || !supportedFilter(call, inputType)) {
        return false;
      }
      if (call.isDistinct()) {
        if (kind != KIND_COUNT
            || call.getArgList().size() != 1
            || !supportedDistinctValueType(
                inputType
                    .getFieldList()
                    .get(call.getArgList().get(0))
                    .getType()
                    .getSqlTypeName())) {
          return false;
        }
        continue;
      }
      if (call.getArgList().isEmpty()) {
        continue; // COUNT(*) — only the zero-arg aggregate; the value column is synthesized
      }
      if (call.getArgList().size() != 1) {
        return false;
      }
      SqlTypeName valueType =
          inputType.getFieldList().get(call.getArgList().get(0)).getType().getSqlTypeName();
      if (!supportedAggregateValueType(kind, valueType)) {
        return false;
      }
      if (kind == KIND_SUM_ZERO
          && !supportedZeroSumValue(inputType.getFieldList().get(call.getArgList().get(0)).getType())) {
        return false;
      }
    }
    return true;
  }

  static boolean supportedAggregateValueType(int kind, SqlTypeName type) {
    return supportedValueType(type)
        || (kind == KIND_COUNT
            && (type == SqlTypeName.CHAR || type == SqlTypeName.VARCHAR
                || type == SqlTypeName.VARBINARY
                || type.getFamily() == SqlTypeFamily.INTERVAL_DAY_TIME
                || type.getFamily() == SqlTypeFamily.INTERVAL_YEAR_MONTH
                || type == SqlTypeName.DATE || type == SqlTypeName.TIME
                || type == SqlTypeName.BOOLEAN || GroupAggregateMatcher.isTimestampType(type)
                || type == SqlTypeName.ARRAY || type == SqlTypeName.MAP || type == SqlTypeName.ROW
                || type == SqlTypeName.MULTISET))
        || ((kind == KIND_MIN || kind == KIND_MAX)
            && (type == SqlTypeName.CHAR || type == SqlTypeName.VARCHAR
                || type == SqlTypeName.DATE || type == SqlTypeName.TIME
                || type == SqlTypeName.BOOLEAN
                || GroupAggregateMatcher.isTimestampType(type)));
  }

  static String singlePhaseStringExtremaReason(
      RelNode node,
      WindowingStrategy windowing,
      scala.collection.Seq<AggregateCall> calls,
      RelDataType inputType) {
    if (node instanceof StreamPhysicalLocalWindowAggregate
        || ShortcutUtils.unwrapTableConfig(node)
            .getOptional(SINGLE_PHASE_STRING_EXTREMA)
            .orElse(true)) {
      return null;
    }
    for (int i = 0; i < calls.size(); i++) {
      AggregateCall call = calls.apply(i);
      int kind = aggregateKind(call.getAggregation().getKind());
      if ((kind == KIND_MIN || kind == KIND_MAX) && call.getArgList().size() == 1) {
        SqlTypeName type =
            inputType.getFieldList().get(call.getArgList().get(0)).getType().getSqlTypeName();
        if (type == SqlTypeName.CHAR || type == SqlTypeName.VARCHAR) {
          return "single-phase string MIN/MAX requires "
              + SINGLE_PHASE_STRING_EXTREMA.key()
              + "=true (explicitly disabled)";
        }
      }
    }
    return null;
  }

  static boolean supportedZeroSumValue(RelDataType type) {
    switch (type.getSqlTypeName()) {
      case FLOAT:
      case DOUBLE:
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      case BIGINT:
        return true;
      case DECIMAL:
        return type.getScale() < 38;
      default:
        return false;
    }
  }

  static boolean supportedValueType(SqlTypeName type) {
    return type == SqlTypeName.BIGINT
        || type == SqlTypeName.DOUBLE
        || type == SqlTypeName.INTEGER
        || type == SqlTypeName.SMALLINT
        || type == SqlTypeName.TINYINT
        || type == SqlTypeName.FLOAT
        || type == SqlTypeName.DECIMAL;
  }

  static boolean supportedDistinctValueType(SqlTypeName type) {
    switch (type) {
      case FLOAT:
      case DOUBLE:
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      case BIGINT:
      case DECIMAL:
      case CHAR:
      case VARCHAR:
      case DATE:
      case BOOLEAN:
      case TIME:
      case TIMESTAMP:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        return true;
      default:
        return false;
    }
  }

  /**
   * Value-type code per aggregate, matching the native side. Timestamp precision and decimal
   * precision/scale are packed into their codes. COUNT(*) gets bigint (0), its synthesized column.
   */
  static int[] valueTypeCodes(scala.collection.Seq<AggregateCall> aggCalls, RelDataType inputType) {
    int[] columns = valueColumns(aggCalls);
    int[] codes = new int[columns.length];
    for (int i = 0; i < columns.length; i++) {
      codes[i] =
          columns[i] < 0
              ? 0
              : windowValueTypeCode(inputType.getFieldList().get(columns[i]).getType());
    }
    return codes;
  }

  static int typeCode(RelDataType type) {
    switch (type.getSqlTypeName()) {
      case DOUBLE:
        return 1;
      case INTEGER:
        return 2;
      case SMALLINT:
        return 4;
      case TINYINT:
        return 5;
      case FLOAT:
        return 6;
      case TIMESTAMP:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        return 7;
      case DATE:
        return 8;
      case TIME:
        return 9;
      case BOOLEAN:
        return 10;
      case CHAR:
      case VARCHAR:
        return 3; // string value (MIN/MAX over a string); value_data_type maps 3 → Utf8
      case DECIMAL:
        return tech.streamfusion.operator.NativeWindowOperatorCore.decimalCode(
            type.getPrecision(), type.getScale());
      default:
        return 0;
    }
  }

  static int windowValueTypeCode(RelDataType type) {
    return GroupAggregateMatcher.isTimestampType(type.getSqlTypeName())
        ? 1000 + type.getPrecision()
        : typeCode(type);
  }

  static int partialFieldCount(scala.collection.Seq<AggregateCall> aggCalls) {
    return partialFieldCount(aggCalls, false);
  }

  static int partialFieldCount(scala.collection.Seq<AggregateCall> aggCalls, boolean retracting) {
    int fields = 0;
    for (int i = 0; i < aggCalls.size(); i++) {
      fields += partialWidth(aggCalls.apply(i), retracting);
    }
    return fields;
  }

  static int partialWidth(AggregateCall call) {
    return partialWidth(call, false);
  }

  static boolean isExtreme(AggregateCall call) {
    return call.getAggregation().getKind() == SqlKind.MIN || call.getAggregation().getKind() == SqlKind.MAX;
  }

  static int partialWidth(AggregateCall call, boolean retracting) {
    int kind = aggregateKind(call.getAggregation().getKind());
    return kind == KIND_AVG || (retracting && kind == KIND_SUM) ? 2 : 1;
  }

  static boolean isTumbling(WindowingStrategy windowing) {
    return windowing.getWindow() instanceof TumblingWindowSpec;
  }

  /** Window size in millis: tumbling/hopping size, or a cumulative window's max size. */
  static long windowSize(WindowingStrategy windowing) {
    WindowSpec spec = windowing.getWindow();
    if (spec instanceof TumblingWindowSpec) {
      return ((TumblingWindowSpec) spec).getSize().toMillis();
    }
    if (spec instanceof HoppingWindowSpec) {
      return ((HoppingWindowSpec) spec).getSize().toMillis();
    }
    return ((CumulativeWindowSpec) spec).getMaxSize().toMillis();
  }

  /** Slide in millis: the tumbling size, the hopping slide, or a cumulative window's step. */
  static long windowSlide(WindowingStrategy windowing) {
    WindowSpec spec = windowing.getWindow();
    if (spec instanceof TumblingWindowSpec) {
      return ((TumblingWindowSpec) spec).getSize().toMillis();
    }
    if (spec instanceof HoppingWindowSpec) {
      return ((HoppingWindowSpec) spec).getSlide().toMillis();
    }
    return ((CumulativeWindowSpec) spec).getStep().toMillis();
  }

  static long gapMillis(WindowingStrategy windowing) {
    return FlinkCompat.sessionGapMillis(windowing.getWindow());
  }

  static int timeColumn(WindowingStrategy windowing) {
    return ((TimeAttributeWindowingStrategy) windowing).getTimeAttributeIndex();
  }

  /** The value column each aggregate reads, in order; -1 for COUNT(*) (no column, synthesized). */
  static int[] valueColumns(scala.collection.Seq<AggregateCall> aggCalls) {
    int[] columns = new int[aggCalls.size()];
    for (int i = 0; i < aggCalls.size(); i++) {
      columns[i] =
          aggCalls.apply(i).getArgList().isEmpty() ? -1 : aggCalls.apply(i).getArgList().get(0);
    }
    return columns;
  }

  /** The grouping key columns (zero or more); the native side keys windows by their composite. */
  static int[] keyColumns(int[] grouping) {
    return grouping;
  }

  /** True if every grouping column is a type the native grouping-key carriage handles. */
  private static boolean supportedKeys(int[] grouping, RelDataType inputType) {
    for (int column : grouping) {
      if (!supportedGroupingKeyType(inputType.getFieldList().get(column).getType().getSqlTypeName())) {
        return false;
      }
    }
    return true;
  }

  /** Base integer/character key types, shared by the scalar-key admission below. */
  static boolean supportedKeyType(SqlTypeName type) {
    return type == SqlTypeName.BIGINT
        || type == SqlTypeName.INTEGER
        || type == SqlTypeName.VARCHAR
        || type == SqlTypeName.CHAR;
  }

  /**
   * Verified scalar keys for windows, OVER partitions and time-bounded joins. Nested key
   * representations retain their separate admission guards.
   */
  static boolean supportedGroupingKeyType(SqlTypeName type) {
    if (type == SqlTypeName.BINARY
        && !tech.streamfusion.arrow.ArrowConversion.nestedScalarUdfsEnabled()
        && !tech.streamfusion.arrow.ArrowConversion.binaryEltEnabled()) {
      return false;
    }
    return supportedKeyType(type)
        || type == SqlTypeName.TINYINT
        || type == SqlTypeName.SMALLINT
        || type == SqlTypeName.FLOAT
        || type == SqlTypeName.DOUBLE
        || type == SqlTypeName.TIME
        || type == SqlTypeName.BINARY
        || type == SqlTypeName.VARBINARY
        || type.getFamily() == org.apache.calcite.sql.type.SqlTypeFamily.INTERVAL_YEAR_MONTH
        || type.getFamily() == org.apache.calcite.sql.type.SqlTypeFamily.INTERVAL_DAY_TIME
        || type == SqlTypeName.BOOLEAN
        || type == SqlTypeName.DATE
        || type == SqlTypeName.TIMESTAMP
        || type == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
        || type == SqlTypeName.DECIMAL;
  }

  static int[] kinds(scala.collection.Seq<AggregateCall> aggCalls) {
    int[] kinds = new int[aggCalls.size()];
    for (int i = 0; i < aggCalls.size(); i++) {
      AggregateCall call = aggCalls.apply(i);
      kinds[i] =
          call.isDistinct()
              ? WindowAggregateMatcher.KIND_COUNT_DISTINCT
              : aggregateKind(call.getAggregation().getKind());
    }
    return kinds;
  }

  /** Native code for the aggregate, or -1 if unsupported. Mirrors the kinds in {@code Native}. */
  static int aggregateKind(SqlKind kind) {
    switch (kind) {
      case SUM:
        return 0;
      case SUM0:
        return KIND_SUM_ZERO;
      case MIN:
        return 1;
      case MAX:
        return 2;
      case COUNT:
        return 3;
      case AVG:
        return KIND_AVG;
      default:
        return -1;
    }
  }

  /**
   * Which shape of local window pre-aggregate a node is, or null when the native operator handles
   * none of them. Tumbling, hopping and cumulative locals pre-aggregate per slice off a rowtime;
   * every non-AVG aggregate has a single-field mergeable partial (the custom SUMs mirror Flink's
   * nullable-sum buffer). AVG adds a (sum, count) pair, and the two-phase split admits the same
   * value types as the single-phase path.
   */
  enum LocalWindowVariant {
    /** Pre-aggregates per slice; the global re-buckets slices into windows. */
    TUMBLING,
    /** As tumbling, but carries a synthetic count1 column for empty-window detection. */
    HOPPING,
    /** As tumbling over a cumulative window; the partials are the plain user aggregates. */
    CUMULATIVE,
    /** The input already carries window_start/window_end, so there is no rowtime to slice (q5). */
    ATTACHED
  }

  static RelNode substitute(StreamPhysicalWindowAggregate agg, PlanContext ctx) {
    int[] keyColumns = WindowAggregateMatcher.keyColumns(agg.grouping());
    boolean attached = agg.windowing() instanceof WindowAttachedWindowingStrategy;
    boolean retracting = !insertOnlyInput(agg);
    int[] kinds = retracting ? retractingKinds(agg.aggCalls()) : kinds(agg.aggCalls());
    int[] values = valueColumns(agg.aggCalls());
    if (kinds.length > values.length) {
      values = Arrays.copyOf(values, kinds.length);
      values[values.length - 1] = -1;
    }
    int[] types =
        Arrays.copyOf(valueTypeCodes(agg.aggCalls(), agg.getInput().getRowType()), kinds.length);
    // Always columnar: the keyed shuffle stays Arrow where it sits on a columnar
    // producer (a native exchange splits the batch by the grouping keys), otherwise the transition
    // pass inserts a row→Arrow transpose at the boundary. The exchange only co-locates each key's
    // rows on one channel — the window re-groups by key itself — so its hash need not match
    // Flink's.
    return new StreamPhysicalNativeColumnarWindowAggregate(
        agg.getCluster(),
        agg.getTraitSet(),
        ctx.columnarInput(agg.getInputs().get(0), keyColumns),
        agg.getRowType(),
        !attached && WindowAggregateMatcher.isCumulative(agg.windowing()),
        WindowAggregateMatcher.windowSize(agg.windowing()),
        attached
            ? WindowAggregateMatcher.windowSize(agg.windowing())
            : WindowAggregateMatcher.windowSlide(agg.windowing()),
        attached ? -1 : WindowAggregateMatcher.timeColumn(agg.windowing()),
        values,
        filterColumns(agg.aggCalls(), kinds.length),
        keyColumns,
        types,
        kinds,
        WindowAggregateMatcher.isProctime(agg.windowing()),
        WindowAggregateMatcher.isLtz(agg.windowing()),
        attached ? WindowAggregateMatcher.windowStartColumn(agg.windowing()) : -1,
        attached ? WindowAggregateMatcher.windowEndColumn(agg.windowing()) : -1);
  }

  static RelNode substituteSession(StreamPhysicalWindowAggregate agg, PlanContext ctx) {
    int[] keyColumns = WindowAggregateMatcher.keyColumns(agg.grouping());
    int[] kinds = insertOnlyInput(agg) ? kinds(agg.aggCalls()) : retractingKinds(agg.aggCalls());
    int[] values = valueColumns(agg.aggCalls());
    if (values.length < kinds.length) {
      values = Arrays.copyOf(values, kinds.length);
      values[values.length - 1] = -1;
    }
    int[] types = Arrays.copyOf(valueTypeCodes(agg.aggCalls(), agg.getInput().getRowType()),
        kinds.length);
    // Always columnar: the keyed shuffle stays Arrow where it sits on a columnar
    // producer, otherwise the transition pass transposes at the boundary.
    return new StreamPhysicalNativeColumnarSessionWindowAggregate(
        agg.getCluster(),
        agg.getTraitSet(),
        ctx.columnarInput(agg.getInputs().get(0), keyColumns),
        agg.getRowType(),
        WindowAggregateMatcher.gapMillis(agg.windowing()),
        WindowAggregateMatcher.timeColumn(agg.windowing()),
        values,
        keyColumns,
        types,
        kinds,
        WindowAggregateMatcher.isProctime(agg.windowing()),
        WindowAggregateMatcher.isLtz(agg.windowing()))
        .withFilters(filterColumns(agg.aggCalls(), kinds.length));
  }

  static LocalWindowVariant localWindowVariant(StreamPhysicalLocalWindowAggregate agg) {
    RelDataType input = agg.getInput().getRowType();
    if (agg.windowing() instanceof WindowAttachedWindowingStrategy) {
      return matchesAttachedLocal(agg, agg.windowing(), agg.grouping(), agg.aggCalls(), input)
          ? LocalWindowVariant.ATTACHED
          : null;
    }
    if (WindowAggregateMatcher.matchesHoppingLocal(
        agg, agg.windowing(), agg.grouping(), agg.aggCalls(), input)) {
      return LocalWindowVariant.HOPPING;
    }
    boolean sliceable =
        WindowAggregateMatcher.matches(agg, agg.windowing(), agg.grouping(), agg.aggCalls(), input);
    if (sliceable && WindowAggregateMatcher.isTumbling(agg.windowing())) {
      return LocalWindowVariant.TUMBLING;
    }
    if (sliceable && WindowAggregateMatcher.isCumulative(agg.windowing())) {
      return LocalWindowVariant.CUMULATIVE;
    }
    return null;
  }

  static RelNode substituteLocal(StreamPhysicalLocalWindowAggregate agg, PlanContext ctx) {
    boolean attached = localWindowVariant(agg) == LocalWindowVariant.ATTACHED;
    RelDataType localInput = agg.getInput().getRowType();
    // Hopping carries a trailing synthetic count1 column for empty-window detection, so its kinds
    // and value columns get a matching extra entry (counts rows). But the planner only injects it
    // when the user aggregates don't already provide a row count: a COUNT(*) doubles as count1, so
    // the local emits no separate column. Detect it by the partial count in the local's output
    // (its row type is [grouping?, partials.., slice_end]) rather than assuming hopping always
    // adds one — otherwise a hopping COUNT(*) local emits a column the global does not expect.
    int partialColumns = agg.getRowType().getFieldCount() - agg.grouping().length - 1;
    boolean retracting = !insertOnlyInput(agg);
    boolean syntheticCount =
        partialColumns
            > partialFieldCount(agg.aggCalls(), retracting) + distinctViewCount(agg.aggCalls());
    int[] kinds =
        retracting
            ? retractingKinds(agg.aggCalls())
            : syntheticCount
                ? WindowAggregateMatcher.hoppingLocalKinds(agg.aggCalls())
                : WindowAggregateMatcher.kinds(agg.aggCalls());
    int[] valueColumns =
        syntheticCount
            ? WindowAggregateMatcher.hoppingLocalValueColumns(agg.aggCalls())
            : WindowAggregateMatcher.valueColumns(agg.aggCalls());
    int[] valueTypes =
        syntheticCount
            ? WindowAggregateMatcher.hoppingLocalValueTypes(agg.aggCalls(), localInput)
            : WindowAggregateMatcher.valueTypeCodes(agg.aggCalls(), localInput);
    // Window-attached mode reads the window from columns (no rowtime slice); the two modes are
    // mutually exclusive, so the unused indices are -1.
    int timeColumn = attached ? -1 : WindowAggregateMatcher.timeColumn(agg.windowing());
    int windowStartColumn =
        attached ? WindowAggregateMatcher.windowStartColumn(agg.windowing()) : -1;
    int windowEndColumn = attached ? WindowAggregateMatcher.windowEndColumn(agg.windowing()) : -1;
    // Always columnar: the local pre-aggregate emits Arrow partials. Its input feeds
    // directly (no shuffle precedes a local); the transition pass inserts a row→Arrow transpose
    // when the producer is rowwise.
    return new StreamPhysicalNativeColumnarLocalWindowAggregate(
        agg.getCluster(),
        agg.getTraitSet(),
        agg.getInputs().get(0),
        nativeLocalRowType(agg, syntheticCount, retracting, kinds),
        WindowAggregateMatcher.sliceSize(agg.windowing()),
        timeColumn,
        windowStartColumn,
        windowEndColumn,
        valueColumns,
        filterColumns(agg.aggCalls(), kinds.length),
        WindowAggregateMatcher.keyColumns(agg.grouping()),
        valueTypes,
        kinds,
        WindowAggregateMatcher.isLtz(agg.windowing()));
  }

  private static int distinctViewCount(scala.collection.Seq<AggregateCall> calls) {
    java.util.Set<java.util.List<Integer>> arguments = new java.util.HashSet<>();
    for (int i = 0; i < calls.size(); i++) {
      if (calls.apply(i).isDistinct()) arguments.add(calls.apply(i).getArgList());
    }
    return arguments.size();
  }

  private static RelDataType nativeLocalRowType(
      StreamPhysicalLocalWindowAggregate agg, boolean syntheticCount, boolean retracting,
      int[] kinds) {
    if (distinctViewCount(agg.aggCalls()) == 0
        && Arrays.stream(kinds).noneMatch(
            kind -> kind == WindowAggregateKind.RETRACT_MIN || kind == WindowAggregateKind.RETRACT_MAX)) {
      return agg.getRowType();
    }
    var factory = agg.getCluster().getTypeFactory();
    var fields = factory.builder();
    var original = agg.getRowType().getFieldList();
    int offset = agg.grouping().length;
    for (int i = 0; i < offset; i++) fields.add(original.get(i));
    for (int i = 0; i < agg.aggCalls().size(); i++) {
      AggregateCall call = agg.aggCalls().apply(i);
      if (call.isDistinct()) {
        var value =
            agg.getInput().getRowType().getFieldList().get(call.getArgList().get(0)).getType();
        var cardinality = original.get(offset++);
        fields.add(cardinality.getName(), factory.createArrayType(value, -1));
        if (retracting) {
          var bigint = factory.createSqlType(SqlTypeName.BIGINT);
          fields.add(cardinality.getName() + "$counts", factory.createArrayType(bigint, -1));
          fields.add(cardinality.getName() + "$cardinality", bigint);
        }
      } else if (retracting && isExtreme(call)) {
        var operand = agg.getInput().getRowType().getFieldList().get(call.getArgList().get(0)).getType();
        String name = original.get(offset++).getName();
        var bigint = factory.createSqlType(SqlTypeName.BIGINT);
        fields.add(name, factory.createTypeWithNullability(operand, true));
        fields.add(name + "$size", bigint);
        fields.add(name + "$values", factory.createArrayType(operand, -1));
        fields.add(name + "$counts", factory.createArrayType(bigint, -1));
      } else {
        for (int j = 0; j < partialWidth(call, retracting); j++) fields.add(original.get(offset++));
      }
    }
    if (retracting ? kinds.length > agg.aggCalls().size() : syntheticCount) {
      fields.add(original.get(offset));
    }
    fields.add(original.get(original.size() - 1));
    return fields.uniquify().build();
  }

  /**
   * The window-aggregate family matches several variants (tumbling/hopping/cumulative, local and
   * global) with extra gates, so a precise per-condition reason would be unreliable; report the
   * input-changelog or session-zone gate when it is decisive, else a coarse
   * operator-level reason naming the requirements.
   */
  static String unsupportedReason(RelNode node, WindowingStrategy windowing) {
    if (!insertOnlyInput(node)) {
      return "window aggregate: retracting input requires a verified window assignment"
          + " and signed accumulator types";
    }
    if (windowing instanceof WindowAttachedWindowingStrategy) {
      if (node instanceof StreamPhysicalWindowAggregate && !admitsAttachedSinglePhase(node)) {
        return "attached-window single-phase aggregation is explicitly disabled by "
            + ATTACHED_SINGLE_PHASE.key()
            + "=false";
      }
      return "window aggregate: attached bounds require append-only event-time input, no FILTER,"
            + " and supported aggregate/key types";
    }
    String zoneReason = WindowZoneGate.unsupportedReason(node, windowing);
    if (zoneReason != null) {
      return "window aggregate: " + zoneReason;
    }
    if (node instanceof StreamPhysicalWindowAggregate) {
      StreamPhysicalWindowAggregate aggregate = (StreamPhysicalWindowAggregate) node;
      String reason =
          singlePhaseStringExtremaReason(
              node, windowing, aggregate.aggCalls(), aggregate.getInput().getRowType());
      if (reason != null) {
        return "window aggregate: " + reason;
      }
    }
    return "window aggregate: requires a supported window/time and grouping-key type, and numeric"
               + " SUM/MIN/MAX/AVG, supported COUNT, string/timestamp MIN/MAX, or COUNT(DISTINCT)"
               + " over exact, string, or temporal values (docs/operators/window-aggregate.md)";
  }

  static boolean insertOnlyInput(RelNode node) {
    return node instanceof StreamPhysicalRel
        && ChangelogPlanUtils.inputInsertOnly(((StreamPhysicalRel) node));
  }

  private static boolean supportedInput(
      RelNode node,
      WindowingStrategy windowing,
      scala.collection.Seq<AggregateCall> calls,
      RelDataType inputType) {
    if (insertOnlyInput(node)) return !hasFilters(calls) || windowing.isRowtime();
    return (windowing.isRowtime()
            || windowing.isProctime() && node instanceof StreamPhysicalWindowAggregate)
        && supportedRetractingAggregates(node, calls, inputType);
  }

  static boolean supportedRetractingAggregates(
      RelNode window, scala.collection.Seq<AggregateCall> calls, RelDataType inputType) {
    for (int i = 0; i < calls.size(); i++) {
      AggregateCall call = calls.apply(i);
      if (!(call.isDistinct() || isExtreme(call)) || call.getArgList().size() != 1) continue;
      int column = call.getArgList().get(0);
      if (SqlTypeFamily.CHARACTER.contains(inputType.getFieldList().get(column).getType())
          && !asciiStringColumn(window.getInput(0), column)) return false;
    }
    return supportedRetractingAggregates(calls, inputType, true, true, true);
  }

  private static boolean asciiStringColumn(RelNode input, int column) {
    if (input instanceof Exchange || input instanceof StreamPhysicalNativeColumnarExchange) {
      return asciiStringColumn(input.getInput(0), column);
    }
    RexProgram program = input instanceof Calc ? ((Calc) input).getProgram()
        : input instanceof StreamPhysicalNativeCalc ? ((StreamPhysicalNativeCalc) input).sourceProgram()
        : null;
    if (program == null || column >= program.getProjectList().size()) return false;
    var expression = program.expandLocalRef(program.getProjectList().get(column));
    if (expression instanceof RexInputRef && input instanceof Calc) {
      return asciiStringColumn(input.getInput(0), ((RexInputRef) expression).getIndex());
    }
    if (expression instanceof RexLiteral) {
      var literal = (RexLiteral) expression;
      return literal.isNull() || literal.getValueAs(String.class).chars().allMatch(ch -> ch <= 127);
    }
    if (!(expression instanceof RexCall) || expression.getKind() != SqlKind.CAST) return false;
    var operand = ((RexCall) expression).getOperands().get(0).getType();
    // Every stock integral/decimal-to-STRING cast emits ASCII. Its cached UTF-16 order
    // and materialized byte order therefore give the same exact membership and extrema.
    return SqlTypeFamily.EXACT_NUMERIC.contains(operand);
  }

  static boolean supportedRetractingAggregates(
      scala.collection.Seq<AggregateCall> calls, RelDataType inputType) {
    return supportedRetractingAggregates(calls, inputType, false, false);
  }

  static boolean supportedRetractingAggregates(
      scala.collection.Seq<AggregateCall> calls, RelDataType inputType,
      boolean countedDistinct, boolean signedExtrema) {
    return supportedRetractingAggregates(calls, inputType, countedDistinct, signedExtrema, false);
  }

  static boolean supportedRetractingAggregates(
      scala.collection.Seq<AggregateCall> calls, RelDataType inputType,
      boolean countedDistinct, boolean signedExtrema, boolean asciiStrings) {
    for (int i = 0; i < calls.size(); i++) {
      AggregateCall call = calls.apply(i);
      int kind = aggregateKind(call.getAggregation().getKind());
      if (!supportedFilter(call, inputType)
          || (kind != KIND_SUM && kind != KIND_SUM_ZERO && kind != KIND_AVG && kind != KIND_COUNT
              && !(signedExtrema && (kind == KIND_MIN || kind == KIND_MAX)))) return false;
      if (kind == KIND_COUNT && !call.isDistinct() && call.getArgList().isEmpty()) continue;
      if (call.getArgList().size() != 1) return false;
      SqlTypeName type =
          inputType.getFieldList().get(call.getArgList().get(0)).getType().getSqlTypeName();
      boolean extremeType = supportedRetractingExtremeType(type)
          || asciiStrings && (type == SqlTypeName.CHAR || type == SqlTypeName.VARCHAR);
      if (call.isDistinct()) {
        if (!countedDistinct || kind != KIND_COUNT || !extremeType) return false;
        continue;
      }
      if ((kind == KIND_MIN || kind == KIND_MAX) && !extremeType) {
        return false;
      }
      if (kind == KIND_COUNT && supportedAggregateValueType(kind, type)) continue;
      if (kind == KIND_SUM_ZERO
          && !supportedZeroSumValue(inputType.getFieldList().get(call.getArgList().get(0)).getType())) {
        return false;
      }
      if ((kind == KIND_SUM || kind == KIND_AVG) && type == SqlTypeName.DECIMAL) continue;
      if ((kind == KIND_SUM || kind == KIND_AVG)
          && (type == SqlTypeName.FLOAT || type == SqlTypeName.REAL || type == SqlTypeName.DOUBLE)) {
        continue;
      }
      if ((kind == KIND_SUM || kind == KIND_AVG)
          && type != SqlTypeName.BIGINT
          && type != SqlTypeName.INTEGER
          && type != SqlTypeName.SMALLINT
          && type != SqlTypeName.TINYINT) return false;
      if (kind != KIND_MIN && kind != KIND_MAX && !supportedValueType(type)) return false;
    }
    return true;
  }

  private static boolean supportedRetractingExtremeType(SqlTypeName type) {
    switch (type) {
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      case BIGINT:
      case DECIMAL:
      case DATE:
      case TIME:
      case BOOLEAN:
      case TIMESTAMP:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        return true;
      default:
        return false;
    }
  }

  static boolean hasFilters(scala.collection.Seq<AggregateCall> calls) {
    for (int i = 0; i < calls.size(); i++) {
      if (calls.apply(i).filterArg >= 0) return true;
    }
    return false;
  }

  private static boolean supportedFilter(AggregateCall call, RelDataType inputType) {
    if (call.filterArg < 0) return true;
    int kind = aggregateKind(call.getAggregation().getKind());
    return (!call.isDistinct() || kind == KIND_COUNT)
        && (kind == KIND_SUM
            || kind == KIND_SUM_ZERO
            || kind == KIND_AVG
            || kind == KIND_COUNT
            || kind == KIND_MIN
            || kind == KIND_MAX)
        && call.filterArg < inputType.getFieldCount()
        && inputType.getFieldList().get(call.filterArg).getType().getSqlTypeName()
            == SqlTypeName.BOOLEAN;
  }

  static int[] filterColumns(scala.collection.Seq<AggregateCall> calls, int length) {
    int[] columns = new int[length];
    Arrays.fill(columns, -1);
    for (int i = 0; i < calls.size(); i++) columns[i] = calls.apply(i).filterArg;
    return columns;
  }

  static int[] retractingKinds(scala.collection.Seq<AggregateCall> calls) {
    int[] kinds = new int[calls.size()];
    boolean hasLiveCount = false;
    for (int i = 0; i < kinds.length; i++) {
      AggregateCall call = calls.apply(i);
      if (call.getAggregation().getKind() == SqlKind.SUM) {
        kinds[i] = KIND_RETRACT_SUM;
      } else if (call.getAggregation().getKind() == SqlKind.SUM0) {
        kinds[i] = KIND_SUM_ZERO;
      } else if (call.getAggregation().getKind() == SqlKind.AVG) {
        kinds[i] = KIND_AVG;
      } else if (call.getAggregation().getKind() == SqlKind.MIN) {
        kinds[i] = WindowAggregateKind.RETRACT_MIN;
      } else if (call.getAggregation().getKind() == SqlKind.MAX) {
        kinds[i] = WindowAggregateKind.RETRACT_MAX;
      } else if (call.isDistinct()) {
        kinds[i] = KIND_COUNT_DISTINCT_WITH_COUNTS;
      } else if (call.getArgList().isEmpty() && call.filterArg < 0 && !hasLiveCount) {
        kinds[i] = KIND_LIVE_COUNT;
        hasLiveCount = true;
      } else {
        kinds[i] = KIND_RETRACT_COUNT;
      }
    }
    if (hasLiveCount) return kinds;
    kinds = Arrays.copyOf(kinds, kinds.length + 1);
    kinds[kinds.length - 1] = KIND_HIDDEN_LIVE_COUNT;
    return kinds;
  }
}
