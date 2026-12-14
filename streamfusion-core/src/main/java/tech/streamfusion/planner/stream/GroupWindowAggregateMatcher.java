package tech.streamfusion.planner.stream;

import java.time.Duration;
import org.apache.calcite.rel.RelNode;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.logical.LogicalWindow;
import org.apache.flink.table.planner.plan.logical.SessionGroupWindow;
import org.apache.flink.table.planner.plan.logical.SlidingGroupWindow;
import org.apache.flink.table.planner.plan.logical.TumblingGroupWindow;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalGroupWindowAggregate;
import org.apache.flink.table.planner.plan.utils.AggregateUtil;
import org.apache.flink.table.planner.plan.utils.ChangelogPlanUtils;
import org.apache.flink.table.runtime.groupwindow.NamedWindowProperty;
import org.apache.flink.table.runtime.groupwindow.ProctimeAttribute;
import org.apache.flink.table.runtime.groupwindow.RowtimeAttribute;
import org.apache.flink.table.runtime.groupwindow.WindowEnd;
import org.apache.flink.table.runtime.groupwindow.WindowStart;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;
import scala.collection.Seq;
import tech.streamfusion.operator.RowDataArrowConverter;

/**
 * Routes supported legacy group-window aggregates onto the native window operators.
 *
 * <p>Flink deprecates every property POJO used by this physical node because the whole legacy Group
 * Window feature is deprecated. {@code StreamPhysicalGroupWindowAggregate} exposes no replacement
 * property API, so matching these types is the compatibility boundary this class exists to support.
 */
@SuppressWarnings("deprecation")
final class GroupWindowAggregateMatcher {
  private GroupWindowAggregateMatcher() {}

  static boolean matches(StreamPhysicalGroupWindowAggregate agg) {
    return unsupportedReason(agg) == null;
  }

  static String unsupportedReason(StreamPhysicalGroupWindowAggregate agg) {
    LogicalWindow window = agg.window();
    boolean session = window instanceof SessionGroupWindow;
    boolean fixed = window instanceof TumblingGroupWindow || window instanceof SlidingGroupWindow;
    if (!session && !fixed) {
      return "legacy group-window: only TUMBLE, HOP, and event-time SESSION are native";
    }

    LogicalType timeType = window.timeAttribute().getOutputDataType().getLogicalType();
    if (!supportedTimeRoot(timeType)) {
      return "legacy group-window: the time attribute must be TIMESTAMP or TIMESTAMP_LTZ";
    }
    boolean proctime = LogicalTypeChecks.isProctimeAttribute(timeType);
    if (!proctime && timeColumn(agg) < 0) {
      return "legacy group-window: host input time attribute is unavailable";
    }
    if (session && proctime) {
      return "legacy group-window: processing-time SESSION is not native";
    }
    if (agg.emitStrategy().produceUpdates() || agg.emitStrategy().getAllowLateness() > 0) {
      return "legacy group-window: early/late firing and allowed lateness are not native";
    }
    boolean retracting = !ChangelogPlanUtils.inputInsertOnly(agg);
    if (retracting && !WindowAggregateMatcher.supportedRetractingAggregates(
        agg, agg.aggCalls(), agg.getInput().getRowType())) {
      return "legacy group-window: updating input requires a supported signed aggregate";
    }
    if (!supportedProperties(agg.namedWindowProperties(), proctime)) {
      return "legacy group-window: unsupported window-property order";
    }
    if (!RowDataArrowConverter.supports(
            FlinkTypeFactory$.MODULE$.toLogicalRowType(agg.getInput().getRowType()))
        || !RowDataArrowConverter.supports(
            FlinkTypeFactory$.MODULE$.toLogicalRowType(agg.getRowType()))) {
      return "legacy group-window: an input or output column type the boundary cannot carry";
    }
    if (!retracting && WindowAggregateMatcher.hasFilters(agg.aggCalls())) {
      return "legacy group-window: filtered aggregates are unsupported";
    }
    if (!WindowAggregateMatcher.supportedAggregates(
        agg.grouping(), agg.aggCalls(), agg.getInput().getRowType())) {
      return "legacy group-window: unsupported grouping key, aggregate, or aggregate value type";
    }
    String stringReason =
        WindowAggregateMatcher.singlePhaseStringExtremaReason(
            agg, null, agg.aggCalls(), agg.getInput().getRowType());
    if (stringReason != null) {
      return "legacy group-window: " + stringReason;
    }

    if (session) {
      if (gap(agg) == null) {
        return "legacy group-window: session gap must be a time interval";
      }
      return null;
    }
    Duration size = size(agg);
    Duration slide = slide(agg);
    if (size == null || slide == null) {
      return "legacy group-window: window size and slide must be day-time intervals";
    }
    long sizeMillis = size.toMillis();
    long slideMillis = slide.toMillis();
    if (sizeMillis <= 0 || slideMillis <= 0) {
      return "legacy group-window: window size and slide must be positive";
    }
    if (proctime && sizeMillis % slideMillis != 0) {
      return "legacy group-window: processing-time HOP requires slide to divide size";
    }
    return null;
  }

  private static boolean supportedTimeRoot(LogicalType type) {
    LogicalTypeRoot root = type.getTypeRoot();
    return root == LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE
        || root == LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE;
  }

  /** Flink emits no properties, or start/end followed by the time attributes in this order. */
  private static boolean supportedProperties(
      Seq<NamedWindowProperty> properties, boolean proctime) {
    int count = properties.size();
    if (count == 0) {
      return true;
    }
    int maximum = proctime ? 3 : 4;
    if (count < 2
        || count > maximum
        || !(properties.apply(0).getProperty() instanceof WindowStart)
        || !(properties.apply(1).getProperty() instanceof WindowEnd)) {
      return false;
    }
    if (count == 2) {
      return true;
    }
    if (proctime) {
      return properties.apply(2).getProperty() instanceof ProctimeAttribute;
    }
    if (!(properties.apply(2).getProperty() instanceof RowtimeAttribute)) {
      return false;
    }
    return count < 4 || properties.apply(3).getProperty() instanceof ProctimeAttribute;
  }

  private static Duration size(StreamPhysicalGroupWindowAggregate agg) {
    Object tumblingGroupWindowCandidate;
    if ((tumblingGroupWindowCandidate = agg.window()) instanceof TumblingGroupWindow) {
      TumblingGroupWindow tumblingGroupWindow =
          ((TumblingGroupWindow) tumblingGroupWindowCandidate);

      return duration(tumblingGroupWindow.size());
    }
    return duration(((SlidingGroupWindow) agg.window()).size());
  }

  private static Duration slide(StreamPhysicalGroupWindowAggregate agg) {
    if (agg.window() instanceof TumblingGroupWindow) {
      return size(agg);
    }
    return duration(((SlidingGroupWindow) agg.window()).slide());
  }

  private static Duration duration(ValueLiteralExpression value) {
    return AggregateUtil.hasTimeIntervalType(value)
        ? value.getValueAs(Duration.class).orElse(null)
        : null;
  }

  private static Duration gap(StreamPhysicalGroupWindowAggregate agg) {
    return ((SessionGroupWindow) agg.window()).gap().getValueAs(Duration.class).orElse(null);
  }

  private static int timeColumn(StreamPhysicalGroupWindowAggregate agg) {
    return tech.streamfusion.compat.FlinkCompat.groupWindowTimeColumn(agg);
  }

  private static boolean isProctime(StreamPhysicalGroupWindowAggregate agg) {
    return LogicalTypeChecks.isProctimeAttribute(
        agg.window().timeAttribute().getOutputDataType().getLogicalType());
  }

  private static boolean isLtz(StreamPhysicalGroupWindowAggregate agg) {
    return agg.window().timeAttribute().getOutputDataType().getLogicalType().getTypeRoot()
        == LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
  }

  static RelNode substitute(StreamPhysicalGroupWindowAggregate agg, PlanContext ctx) {
    int[] keyColumns = WindowAggregateMatcher.keyColumns(agg.grouping());
    boolean retracting = !ChangelogPlanUtils.inputInsertOnly(agg);
    int[] kinds = retracting
        ? WindowAggregateMatcher.retractingKinds(agg.aggCalls())
        : WindowAggregateMatcher.kinds(agg.aggCalls());
    int[] values = WindowAggregateMatcher.valueColumns(agg.aggCalls());
    if (values.length < kinds.length) {
      values = java.util.Arrays.copyOf(values, kinds.length);
      values[values.length - 1] = -1;
    }
    int[] types = java.util.Arrays.copyOf(
        WindowAggregateMatcher.valueTypeCodes(agg.aggCalls(), agg.getInput().getRowType()),
        kinds.length);
    if (agg.window() instanceof SessionGroupWindow) {
      return new StreamPhysicalNativeColumnarSessionWindowAggregate(
          agg.getCluster(),
          agg.getTraitSet(),
          ctx.columnarInput(agg.getInputs().get(0), keyColumns),
          agg.getRowType(),
          gap(agg).toMillis(),
          timeColumn(agg),
          values,
          keyColumns,
          types,
          kinds,
          false,
          isLtz(agg)).withFilters(WindowAggregateMatcher.filterColumns(agg.aggCalls(), kinds.length));
    }
    long windowMillis = size(agg).toMillis();
    return new StreamPhysicalNativeColumnarWindowAggregate(
        agg.getCluster(),
        agg.getTraitSet(),
        ctx.columnarInput(agg.getInputs().get(0), keyColumns),
        agg.getRowType(),
        false,
        windowMillis,
        slide(agg).toMillis(),
        timeColumn(agg),
        values,
        WindowAggregateMatcher.filterColumns(agg.aggCalls(), kinds.length),
        keyColumns,
        types,
        kinds,
        isProctime(agg),
        isLtz(agg));
  }
}
