package tech.streamfusion.planner.batch;

import java.util.ArrayList;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalHashJoin;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalJoinBase;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalNestedLoopJoin;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSortMergeJoin;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.operator.EncodedPredicate;
import tech.streamfusion.planner.ExpressionPlanning;
import tech.streamfusion.planner.common.EncodedExpression;

/** The existing host optimizer selects the build side; DataFusion owns the bounded hash table. */
final class BatchJoinSpec {
  final int[] leftKeys;
  final int[] rightKeys;
  final int kind;
  final boolean buildLeft;
  final boolean broadcast;
  final boolean nullEquals;
  final boolean nestedLoop;
  final boolean mergeJoin;
  final EncodedPredicate predicate;
  private final RexNode condition;
  private final EncodedExpression encoded;
  private final boolean serializedJson;

  BatchJoinSpec(BatchPhysicalJoinBase join) {
    var spec = join.joinSpec();
    nestedLoop = join instanceof BatchPhysicalNestedLoopJoin;
    mergeJoin = join instanceof BatchPhysicalSortMergeJoin;
    leftKeys = nestedLoop ? new int[0] : spec.getLeftKeys().clone();
    rightKeys = nestedLoop ? new int[0] : spec.getRightKeys().clone();
    switch (join.getJoinType()) {
      case INNER:
        kind = 0;
        break;
      case LEFT:
        kind = 1;
        break;
      case RIGHT:
        kind = 2;
        break;
      case FULL:
        kind = 3;
        break;
      case SEMI:
        kind = 4;
        break;
      case ANTI:
        kind = 5;
        break;
      default:
        throw new IllegalArgumentException("unverified bounded join kind");
    }
    buildLeft =
        mergeJoin
            || (nestedLoop
                ? ((BatchPhysicalNestedLoopJoin) join).leftIsBuild()
                : ((BatchPhysicalHashJoin) join).leftIsBuild());
    broadcast =
        !mergeJoin && (nestedLoop ? kind != 3 : ((BatchPhysicalHashJoin) join).isBroadcast());
    condition = matchingCondition(join);
    var direct = condition == null ? null : ExpressionPlanning.encodePredicate(condition, join);
    var json = direct == null && condition != null
        ? ExpressionPlanning.encodeSerializedJsonPredicate(condition, join) : null;
    serializedJson = json != null;
    encoded = serializedJson ? json : direct;
    predicate = ExpressionPlanning.predicate(encoded);
    boolean nullSafe = false;
    for (boolean filterNull : spec.getFilterNulls()) nullSafe |= !filterNull;
    nullEquals = nullSafe;
  }

  private static RexNode matchingCondition(BatchPhysicalJoinBase join) {
    var spec = join.joinSpec();
    RexNode condition = join instanceof BatchPhysicalNestedLoopJoin
        ? join.getCondition() : spec.getNonEquiCondition().orElse(null);
    boolean[] flags = spec.getFilterNulls();
    boolean mixed = false;
    for (boolean flag : flags) mixed |= flag != flags[0];
    if (!mixed) return condition;
    var builder = join.getCluster().getRexBuilder();
    var checks = new ArrayList<RexNode>();
    int rightOffset = join.getLeft().getRowType().getFieldCount();
    for (int key = 0; key < flags.length; key++) {
      if (!flags[key]) continue;
      checks.add(builder.makeCall(SqlStdOperatorTable.IS_NOT_NULL,
          builder.makeInputRef(join.getLeft(), spec.getLeftKeys()[key])));
      checks.add(builder.makeCall(SqlStdOperatorTable.IS_NOT_NULL,
          builder.makeInputRef(join.getRight().getRowType().getFieldList()
              .get(spec.getRightKeys()[key]).getType(), rightOffset + spec.getRightKeys()[key])));
    }
    var matchable = RexUtil.composeConjunction(builder, checks);
    // DataFusion has one NULL rule for the key tuple. Reject ordinary-key NULLs inside
    // matching, before a residual can run, so outer and anti joins retain those input rows.
    return condition == null ? matchable : builder.makeCall(
        SqlStdOperatorTable.CASE, matchable, condition, builder.makeLiteral(false));
  }

  static String unsupportedReason(BatchPhysicalJoinBase join) {
    var candidate = new BatchJoinSpec(join);
    if (candidate.broadcast
        && (join.getJoinType() == org.apache.calcite.rel.core.JoinRelType.FULL
            || candidate.buildLeft
                && (join.getJoinType() == org.apache.calcite.rel.core.JoinRelType.LEFT
                    || join.getJoinType() == org.apache.calcite.rel.core.JoinRelType.SEMI
                    || join.getJoinType() == org.apache.calcite.rel.core.JoinRelType.ANTI)
            || !candidate.buildLeft
                && join.getJoinType() == org.apache.calcite.rel.core.JoinRelType.RIGHT))
      return "broadcasting a preserved build side is unverified";
    var spec = join.joinSpec();
    var condition = candidate.condition;
    var encoded = candidate.encoded;
    if (condition != null && encoded == null) return "predicate expression is unsupported";
    if (encoded != null
        && (encoded.requiresOriginalStringInputs()
            || encoded.requiresCollectionRepresentation()
            || !candidate.serializedJson && !encoded.udfBinding().isEmpty()))
      return "predicate representation or JVM function is unverified";
    if (!(join instanceof BatchPhysicalNestedLoopJoin) && spec.getLeftKeys().length == 0)
      return "equijoin keys are required";
    return null;
  }

  boolean nativeSupported(BatchPhysicalJoinBase join) {
    try (var allocator = new RootAllocator();
        var left = ArrowSchema.allocateNew(allocator);
        var right = ArrowSchema.allocateNew(allocator);
        var output = ArrowSchema.allocateNew(allocator)) {
      Data.exportSchema(
          allocator,
          ArrowConversion.toBoundedInputSchema(
              FlinkTypeFactory$.MODULE$.toLogicalRowType(join.getLeft().getRowType())),
          null,
          left);
      Data.exportSchema(
          allocator,
          ArrowConversion.toBoundedInputSchema(
              FlinkTypeFactory$.MODULE$.toLogicalRowType(join.getRight().getRowType())),
          null,
          right);
      Data.exportSchema(
          allocator,
          ArrowConversion.toBoundedInputSchema(
              FlinkTypeFactory$.MODULE$.toLogicalRowType(join.getRowType())),
          null,
          output);
      var planning = predicate.binding.planningCopy(null);
      long filter = 0;
      try {
        if (predicate.kinds.length != 0) {
          filter = Native.createFilterExpression(predicate.kinds, predicate.payload,
              predicate.childCounts, planning.bind(predicate.longs,
                  new org.apache.flink.table.functions.FunctionContext(null,
                      org.apache.flink.table.planner.utils.ShortcutUtils.unwrapClassLoader(join), null)),
              predicate.doubles,
              predicate.strings);
        }
        if (mergeJoin)
          return Native.supportsBoundedMergeJoin(
              left.memoryAddress(),
              right.memoryAddress(),
              output.memoryAddress(),
              leftKeys,
              rightKeys,
              kind,
              nullEquals,
              filter);
        return Native.supportsBoundedJoinPlan(
            left.memoryAddress(),
            right.memoryAddress(),
            output.memoryAddress(),
            leftKeys,
            rightKeys,
            kind,
            buildLeft,
            nullEquals,
            nestedLoop,
            filter);
      } finally {
        if (filter != 0) Native.closeFilterExpression(filter);
        planning.unbind();
        left.release();
        right.release();
        output.release();
      }
    }
  }
}
