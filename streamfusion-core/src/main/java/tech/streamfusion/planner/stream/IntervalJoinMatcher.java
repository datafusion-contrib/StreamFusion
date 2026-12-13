package tech.streamfusion.planner.stream;

import java.lang.reflect.Field;
import java.util.Optional;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexNode;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.planner.plan.nodes.exec.spec.IntervalJoinSpec;
import org.apache.flink.table.planner.plan.nodes.exec.spec.JoinSpec;
import org.apache.flink.table.planner.plan.nodes.physical.common.CommonPhysicalJoin;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalIntervalJoin;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import tech.streamfusion.planner.ExpressionPlanning;
import tech.streamfusion.planner.common.EncodedExpression;

/**
 * Recognizes the event-time and processing-time interval joins the native operator implements:
 * {@code a JOIN b ON a.k = b.k AND a.rt BETWEEN b.rt + lower AND b.rt + upper}. Requires an
 * INNER/LEFT/RIGHT/FULL join, time-bounded intervals, one or more equi-join keys all of supported types
 * (bigint/int/string/boolean/date/timestamp/decimal), and null-filtering keys; a residual non-equi
 * predicate beyond the interval bounds is admitted when it is natively expressible (else it falls back).
 * Positive minimum cleanup intervals, semi/anti joins, inexpressible predicates, and unsupported key
 * types fall back.
 */
final class IntervalJoinMatcher {

  private IntervalJoinMatcher() {}

  static boolean matches(StreamPhysicalIntervalJoin join) {
    return unsupportedReason(join) == null;
  }

  /** The specific reason this interval join is not accelerable, or null if it is. */
  static String unsupportedReason(StreamPhysicalIntervalJoin join) {
    if (ShortcutUtils.unwrapTableConfig(join)
            .get(ExecutionConfigOptions.TABLE_EXEC_INTERVAL_JOIN_MIN_CLEAN_UP_INTERVAL)
            .toMillis()
        > 0) {
      return "interval join: positive table.exec.interval-join.min-cleanup-interval requires"
                 + " Flink's delayed state cleanup";
    }
    JoinSpec joinSpec = ((CommonPhysicalJoin) join).joinSpec();
    if (joinTypeCode(joinSpec.getJoinType()) < 0) {
      return "interval join: only INNER/LEFT/RIGHT/FULL joins (semi/anti are regular joins)";
    }
    int[] leftKeys = joinSpec.getLeftKeys();
    int[] rightKeys = joinSpec.getRightKeys();
    if (leftKeys.length == 0 || leftKeys.length != rightKeys.length) {
      return "interval join: needs at least one equi-join key";
    }
    if (joinSpec.getNonEquiCondition().isPresent() && nonEquiPredicate(join) == null) {
      return "interval join: the residual non-equi condition is not natively expressible";
    }
    for (boolean filterNull : joinSpec.getFilterNulls()) {
      if (!filterNull) {
        return "interval join: requires null-dropping (INNER) equi keys";
      }
    }
    RelDataType leftType = join.getLeft().getRowType();
    RelDataType rightType = join.getRight().getRowType();
    for (int i = 0; i < leftKeys.length; i++) {
      if (!WindowAggregateMatcher.supportedGroupingKeyType(
              leftType.getFieldList().get(leftKeys[i]).getType().getSqlTypeName())
          || !WindowAggregateMatcher.supportedGroupingKeyType(
              rightType.getFieldList().get(rightKeys[i]).getType().getSqlTypeName())) {
        return "interval join: unsupported equi-join key type for native scalar carriage";
      }
    }
    IntervalJoinSpec.WindowBounds bounds = windowBounds(join);
    if (bounds == null) {
      return "interval join: requires time-bounded (event-time or proctime) interval bounds";
    }
    return null;
  }

  /** True when the interval is over processing time (the operator times rows by the clock). */
  static boolean isProctime(StreamPhysicalIntervalJoin join) {
    return !windowBounds(join).isEventTime();
  }

  /**
   * The encoded residual non-equi condition (beyond the interval bounds; its input refs index into
   * the joined {@code [left.., right..]} row), or null when there is none or it is not natively
   * expressible.
   */
  static EncodedExpression nonEquiPredicate(StreamPhysicalIntervalJoin join) {
    Optional<RexNode> condition = ((CommonPhysicalJoin) join).joinSpec().getNonEquiCondition();
    if (condition.isEmpty()) {
      return null;
    }
    RexNode expanded =
        ExpressionPlanning.expandSearch(join.getCluster().getRexBuilder(), null, condition.get());
    return ExpressionPlanning.encodeJoinPredicate(expanded, join);
  }

  /** The native join-type code for a time-bounded join (0=INNER,1=LEFT,2=RIGHT,3=FULL), or -1. */
  static int joinTypeCode(FlinkJoinType joinType) {
    switch (joinType) {
      case INNER:
        return 0;
      case LEFT:
        return 1;
      case RIGHT:
        return 2;
      case FULL:
        return 3;
      default:
        return -1;
    }
  }

  static int joinTypeCode(StreamPhysicalIntervalJoin join) {
    return joinTypeCode(((CommonPhysicalJoin) join).joinSpec().getJoinType());
  }

  static int[] leftKeys(StreamPhysicalIntervalJoin join) {
    return ((CommonPhysicalJoin) join).joinSpec().getLeftKeys();
  }

  static int[] rightKeys(StreamPhysicalIntervalJoin join) {
    return ((CommonPhysicalJoin) join).joinSpec().getRightKeys();
  }

  static int leftTime(StreamPhysicalIntervalJoin join) {
    return windowBounds(join).getLeftTimeIdx();
  }

  static int rightTime(StreamPhysicalIntervalJoin join) {
    return windowBounds(join).getRightTimeIdx();
  }

  /** Inclusive lower bound (millis) on {@code left.rt - right.rt}. */
  static long lowerMillis(StreamPhysicalIntervalJoin join) {
    return windowBounds(join).getLeftLowerBound();
  }

  /** Inclusive upper bound (millis) on {@code left.rt - right.rt}. */
  static long upperMillis(StreamPhysicalIntervalJoin join) {
    return windowBounds(join).getLeftUpperBound();
  }

  /** Reads the interval bounds, which the rel keeps in a private field (no public accessor). */
  private static IntervalJoinSpec.WindowBounds windowBounds(StreamPhysicalIntervalJoin join) {
    try {
      Field field = StreamPhysicalIntervalJoin.class.getDeclaredField("windowBounds");
      field.setAccessible(true);
      return (IntervalJoinSpec.WindowBounds) field.get(join);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("failed to read interval-join window bounds", e);
    }
  }

  static RelNode substitute(StreamPhysicalIntervalJoin join, PlanContext ctx) {
    int[] leftKeys = IntervalJoinMatcher.leftKeys(join);
    int[] rightKeys = IntervalJoinMatcher.rightKeys(join);
    // Keep each input's keyed shuffle columnar where it sits on a columnar producer (a native
    // exchange splits the batch by that side's join key); otherwise the boundary gets a
    // row→Arrow transpose. The join re-groups by key in its own state, so the exchange hash need
    // not match Flink's (divergences/10). The join is always columnar (Arrow pairs out).
    return new StreamPhysicalNativeIntervalJoin(
        join.getCluster(),
        join.getTraitSet(),
        ctx.columnarInput(join.getLeft(), leftKeys),
        ctx.columnarInput(join.getRight(), rightKeys),
        join.getRowType(),
        leftKeys,
        rightKeys,
        IntervalJoinMatcher.leftTime(join),
        IntervalJoinMatcher.rightTime(join),
        IntervalJoinMatcher.lowerMillis(join),
        IntervalJoinMatcher.upperMillis(join),
        IntervalJoinMatcher.joinTypeCode(join),
        IntervalJoinMatcher.nonEquiPredicate(join),
        IntervalJoinMatcher.isProctime(join));
  }
}
