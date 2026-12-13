package tech.streamfusion.planner.stream;

import java.util.Optional;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexNode;
import org.apache.flink.table.planner.plan.logical.WindowAttachedWindowingStrategy;
import org.apache.flink.table.planner.plan.logical.WindowingStrategy;
import org.apache.flink.table.planner.plan.nodes.exec.spec.JoinSpec;
import org.apache.flink.table.planner.plan.nodes.physical.common.CommonPhysicalJoin;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalWindowJoin;
import tech.streamfusion.planner.ExpressionPlanning;
import tech.streamfusion.planner.common.EncodedExpression;

/**
 * Recognizes the event-time window joins the native operator implements: {@code a JOIN b ON a.k =
 * b.k} where both sides were windowed by identical event-time windowing TVFs, so each row carries
 * matching {@code window_start}/{@code window_end} columns. Requires an INNER/LEFT/RIGHT/FULL join,
 * equi-join keys of verified scalar types — zero or
 * more, since the sides' window bounds are always joined on, so a windows-only join (Nexmark q5)
 * matches within each window — null-filtering keys, a natively expressible residual (if any), and a
 * window-attached event-time windowing on both sides. Anything else (proctime, an inexpressible
 * filter, an unsupported key type) falls back.
 */
final class WindowJoinMatcher {

  private WindowJoinMatcher() {}

  static boolean matches(StreamPhysicalWindowJoin join) {
    return unsupportedReason(join) == null;
  }

  /** The specific reason this window join is not accelerable, or null if it is. */
  static String unsupportedReason(StreamPhysicalWindowJoin join) {
    JoinSpec joinSpec = ((CommonPhysicalJoin) join).joinSpec();
    if (IntervalJoinMatcher.joinTypeCode(joinSpec.getJoinType()) < 0) {
      return "window join: only INNER/LEFT/RIGHT/FULL joins (semi/anti are regular joins)";
    }
    int[] leftKeys = joinSpec.getLeftKeys();
    int[] rightKeys = joinSpec.getRightKeys();
    if (leftKeys.length != rightKeys.length) {
      return "window join: mismatched equi-join key counts";
    }
    // Zero user equi-keys is allowed: the native joiner always joins on the two sides' window
    // bounds
    // (window_start/window_end), so with no extra key it matches every pair within a window
    // (subject to
    // the residual) — Nexmark q5's `AuctionBids JOIN MaxBids ON starttime/endtime AND num >= maxn`.
    if (joinSpec.getNonEquiCondition().isPresent() && nonEquiPredicate(join) == null) {
      return "window join: the residual non-equi condition is not natively expressible";
    }
    for (boolean filterNull : joinSpec.getFilterNulls()) {
      if (!filterNull) {
        return "window join: requires null-dropping (INNER) equi keys";
      }
    }
    if (!(join.leftWindowing() instanceof WindowAttachedWindowingStrategy)
        || !(join.rightWindowing() instanceof WindowAttachedWindowingStrategy)) {
      return "window join: both sides must carry a window-attached window";
    }
    // Both sides close on the same trigger — both on a watermark (event time) or both on the
    // processing-time clock. The TVFs that fed them are identical, so this normally holds.
    if (join.leftWindowing().isProctime() != join.rightWindowing().isProctime()) {
      return "window join: both sides must use the same time semantics (event time or proctime)";
    }
    String zoneReason = WindowZoneGate.unsupportedReason(join, join.leftWindowing());
    if (zoneReason == null) {
      zoneReason = WindowZoneGate.unsupportedReason(join, join.rightWindowing());
    }
    if (zoneReason != null) {
      return "window join: " + zoneReason;
    }
    if (!java.util.Objects.equals(
        WindowZoneGate.calendarZoneId(join, join.leftWindowing()),
        WindowZoneGate.calendarZoneId(join, join.rightWindowing()))) {
      return "window join: both sides must use the same window calendar";
    }
    if (WindowZoneGate.boundaryOffsetMillis(join, join.leftWindowing())
        != WindowZoneGate.boundaryOffsetMillis(join, join.rightWindowing())) {
      return "window join: both sides must use the same window time domain";
    }
    RelDataType leftType = join.getLeft().getRowType();
    RelDataType rightType = join.getRight().getRowType();
    for (int i = 0; i < leftKeys.length; i++) {
      if (!WindowAggregateMatcher.supportedGroupingKeyType(
              leftType.getFieldList().get(leftKeys[i]).getType().getSqlTypeName())
          || !WindowAggregateMatcher.supportedGroupingKeyType(
              rightType.getFieldList().get(rightKeys[i]).getType().getSqlTypeName())) {
        return "window join: unsupported equi-join key type for native scalar carriage";
      }
    }
    return null;
  }

  /**
   * The encoded residual non-equi condition (its input refs index into the joined {@code [left..,
   * right..]} row), or null when there is none or it is not natively expressible.
   */
  static EncodedExpression nonEquiPredicate(StreamPhysicalWindowJoin join) {
    Optional<RexNode> condition = ((CommonPhysicalJoin) join).joinSpec().getNonEquiCondition();
    if (condition.isEmpty()) {
      return null;
    }
    RexNode expanded =
        ExpressionPlanning.expandSearch(join.getCluster().getRexBuilder(), null, condition.get());
    return ExpressionPlanning.encodeJoinPredicate(expanded, join);
  }

  /** The native join-type code (0=INNER,1=LEFT,2=RIGHT,3=FULL); never -1 once {@link #matches}. */
  static int joinTypeCode(StreamPhysicalWindowJoin join) {
    return IntervalJoinMatcher.joinTypeCode(((CommonPhysicalJoin) join).joinSpec().getJoinType());
  }

  static int[] leftKeys(StreamPhysicalWindowJoin join) {
    return ((CommonPhysicalJoin) join).joinSpec().getLeftKeys();
  }

  static int[] rightKeys(StreamPhysicalWindowJoin join) {
    return ((CommonPhysicalJoin) join).joinSpec().getRightKeys();
  }

  static int leftWindowStart(StreamPhysicalWindowJoin join) {
    return attached(join.leftWindowing()).getWindowStart();
  }

  static int leftWindowEnd(StreamPhysicalWindowJoin join) {
    return attached(join.leftWindowing()).getWindowEnd();
  }

  static int rightWindowStart(StreamPhysicalWindowJoin join) {
    return attached(join.rightWindowing()).getWindowStart();
  }

  static int rightWindowEnd(StreamPhysicalWindowJoin join) {
    return attached(join.rightWindowing()).getWindowEnd();
  }

  static boolean isProctime(StreamPhysicalWindowJoin join) {
    return join.leftWindowing().isProctime();
  }

  /** Window size in millis (both sides share the window); drives the proctime close timer. */
  static long windowMillis(StreamPhysicalWindowJoin join) {
    return WindowAggregateMatcher.windowSize(join.leftWindowing());
  }

  static long slideMillis(StreamPhysicalWindowJoin join) {
    return WindowAggregateMatcher.windowSlide(join.leftWindowing());
  }

  static boolean cumulative(StreamPhysicalWindowJoin join) {
    return WindowAggregateMatcher.isCumulative(join.leftWindowing());
  }

  private static WindowAttachedWindowingStrategy attached(WindowingStrategy windowing) {
    return (WindowAttachedWindowingStrategy) windowing;
  }

  static RelNode substitute(StreamPhysicalWindowJoin join, PlanContext ctx) {
    int[] leftKeys = WindowJoinMatcher.leftKeys(join);
    int[] rightKeys = WindowJoinMatcher.rightKeys(join);
    // Shuffle each input by its join key (columnar where it sits on a columnar producer), the
    // same coupling as the interval join. The window join then matches per window in its state.
    return new StreamPhysicalNativeWindowJoin(
            join.getCluster(),
            join.getTraitSet(),
            ctx.columnarInput(join.getLeft(), leftKeys),
            ctx.columnarInput(join.getRight(), rightKeys),
            join.getRowType(),
            leftKeys,
            rightKeys,
            WindowJoinMatcher.leftWindowStart(join),
            WindowJoinMatcher.leftWindowEnd(join),
            WindowJoinMatcher.rightWindowStart(join),
            WindowJoinMatcher.rightWindowEnd(join),
            WindowJoinMatcher.joinTypeCode(join),
            WindowJoinMatcher.nonEquiPredicate(join),
            WindowJoinMatcher.isProctime(join),
            WindowJoinMatcher.windowMillis(join),
            WindowJoinMatcher.slideMillis(join),
            WindowJoinMatcher.cumulative(join),
            WindowZoneGate.boundaryOffsetMillis(join, join.leftWindowing()))
        .withCalendarZone(WindowZoneGate.calendarZoneId(join, join.leftWindowing()));
  }
}
