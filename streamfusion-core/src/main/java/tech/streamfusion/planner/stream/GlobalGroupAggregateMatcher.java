package tech.streamfusion.planner.stream;

import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalGlobalGroupAggregate;
import org.apache.flink.table.planner.plan.utils.ChangelogPlanUtils;
import tech.streamfusion.compat.FlinkCompat;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.planner.common.GroupAggregateKind;

/**
 * Recognizes the global half of a two-phase non-windowed {@code GROUP BY}: it merges the local
 * half's partials into the final per-key result, emitting a changelog exactly like the single-phase
 * {@link GroupAggregateMatcher} — so it reuses the same native group-aggregate operator. Its input
 * is the local's {@code [grouping.., partial0..]}; the partials are positional, walked with a
 * per-aggregate offset because AVG spans <em>two</em> partial columns (the widened sum, then the
 * bigint count), retracting primitive SUM spans its typed sum and bigint non-null count, and
 * SINGLE_VALUE spans a typed value and an INT count. Other aggregates span one.
 *
 * <p>Each merge folds a partial into the running result: SUM/MIN/MAX merge as themselves, a COUNT
 * merges by <em>summing</em> the partial counts (the global treats COUNT as a SUM over its bigint
 * partial column), and an AVG folds its pre-summed sum partial into the ordinary AVG state while
 * the count partial bumps the state's non-null count — so the final emit (divide, truncate toward
 * zero, cast back to the value type) is byte-identical to the single-phase AVG. Scope matches the
 * local half: integer/float/double/decimal partials, and grouping keys the boundary carries.
 */
final class GlobalGroupAggregateMatcher {

  private GlobalGroupAggregateMatcher() {}

  static boolean matches(StreamPhysicalGlobalGroupAggregate agg) {
    return unsupportedReason(agg) == null;
  }

  static String unsupportedReason(StreamPhysicalGlobalGroupAggregate agg) {
    RelDataType inputType = agg.getInput().getRowType();
    if (!RowDataArrowConverter.supports(
        FlinkTypeFactory$.MODULE$.toLogicalRowType(agg.getRowType()))) {
      return "global group aggregate: an output column type the boundary cannot carry";
    }
    int[] grouping = agg.grouping();
    // Retracting SUM carries a separate non-null count, like AVG. MIN/MAX carry their
    // structured signed maps; every retracting merge derives liveness from count1.
    boolean needRetraction = agg.needRetraction();
    if (needRetraction && agg.localAggInfoList().getIndexOfCountStar() < 0) {
      return "global group aggregate: a retracting merge without a count1 record counter";
    }
    int offset = grouping.length;
    for (int i = 0; i < agg.aggCalls().size(); i++) {
      AggregateCall call = agg.aggCalls().apply(i);
      int kind = LocalGroupAggregateMatcher.aggregateKind(call.getAggregation().getKind());
      if (kind == GroupAggregateKind.JSON_OBJECT_MERGE_ABSENT_ON_NULL) {
        if (!LocalGroupAggregateMatcher.supportedJsonObjectCall(call, agg.localAggInputRowType())
            || offset >= inputType.getFieldCount()
            || !LocalGroupAggregateMatcher.supportedJsonObjectPartial(
                inputType.getFieldList().get(offset).getType()))
          return "global JSON_OBJECTAGG requires a released character MapView partial: "
              + inputType;
        offset++;
        continue;
      }
      if (kind == GroupAggregateMatcher.KIND_LISTAGG_APPEND) {
        if (!call.getCollation().getFieldCollations().isEmpty()
            || call.getArgList().isEmpty()
            || call.getArgList().size() > 2)
          return "global LISTAGG requires verified string partials";
        if (needRetraction) {
          if (offset >= inputType.getFieldCount()
              || !LocalGroupAggregateMatcher.supportedRetractingListPartial(
                  inputType.getFieldList().get(offset).getType(), call.getArgList().size() == 2))
            return "global LISTAGG requires a released value/retraction list partial";
          offset++;
        } else {
          if (offset + 1 >= inputType.getFieldCount()
              || !LocalGroupAggregateMatcher.supportedListAggPartials(
                  inputType.getFieldList().get(offset).getType(),
                  inputType.getFieldList().get(offset + 1).getType()))
            return "global LISTAGG requires append-only string partials";
          offset += 2;
        }
        continue;
      }
      if (kind < 0 || call.getArgList().size() > 1) {
        return "global group aggregate: only SUM/MIN/MAX/COUNT/AVG/SINGLE_VALUE merges";
      }
      if (needRetraction
          && (kind != WindowAggregateMatcher.KIND_COUNT
              && kind != WindowAggregateMatcher.KIND_AVG
              && kind != GroupAggregateMatcher.KIND_SUM_ZERO
              && kind != WindowAggregateMatcher.KIND_SUM
              && kind != GroupAggregateKind.SINGLE_VALUE
              && kind != WindowAggregateMatcher.KIND_MIN
              && kind != WindowAggregateMatcher.KIND_MAX)) {
        return "global group aggregate: a retracting merge admits COUNT, AVG, SUM0 and"
            + " numeric SUM, scalar SINGLE_VALUE and mapped MIN/MAX";
      }
      // COUNT/SUM/AVG(DISTINCT x): the merge folds the local bundles' (value, count) view entries
      // into
      // the per-key distinct set — the positional partial (the bundle's count/sum) is carried but
      // not consumed, exactly as the host's distinct merge re-accumulates from the view. The value
      // type comes from the ORIGINAL local input (the call's args point into it). Same scope as the
      // local half: COUNT over the set-carriable types, SUM/AVG over admitted numeric values.
      if (call.isDistinct()) {
        if (call.getArgList().size() != 1) {
          return "global group aggregate: a distinct merge must have exactly one argument";
        }
        RelDataType value =
            agg.localAggInputRowType().getFieldList().get(call.getArgList().get(0)).getType();
        int width = spanOf(agg, i);
        if (offset + width > inputType.getFieldCount())
          return "global group aggregate: incomplete distinct partials";
        RelDataType partial = inputType.getFieldList().get(offset).getType();
        RelDataType count = width == 2 ? inputType.getFieldList().get(offset + 1).getType() : null;
        SqlTypeName partialType = partial.getSqlTypeName();
        offset += width;
        if (kind == WindowAggregateMatcher.KIND_COUNT
            && !LocalGroupAggregateMatcher.supportedDistinctValueType(value.getSqlTypeName())) {
          return "global group aggregate: unsupported COUNT(DISTINCT) value type " + value;
        }
        boolean countDistinct =
            kind == WindowAggregateMatcher.KIND_COUNT
                && partialType == SqlTypeName.BIGINT
                && LocalGroupAggregateMatcher.supportedDistinctValueType(value.getSqlTypeName());
        boolean sumDistinct =
            (kind == WindowAggregateMatcher.KIND_SUM || kind == GroupAggregateMatcher.KIND_SUM_ZERO)
                && LocalGroupAggregateMatcher.supportedDistinctSumPartial(value, partial)
                && (count == null || count.getSqlTypeName() == SqlTypeName.BIGINT);
        RelDataType result = agg.getRowType().getFieldList().get(grouping.length + i).getType();
        boolean averageDistinct =
            kind == WindowAggregateMatcher.KIND_AVG
                && LocalGroupAggregateMatcher.supportedDistinctAveragePartials(
                    value, partial, count)
                && (value.getSqlTypeName() != SqlTypeName.DECIMAL
                    ? result.getSqlTypeName() == value.getSqlTypeName()
                    : result.getSqlTypeName() == SqlTypeName.DECIMAL
                        && result.getPrecision() == 38
                        && result.getScale() == Math.max(6, value.getScale()));
        if (!countDistinct && !sumDistinct && !averageDistinct) {
          return "global group aggregate: distinct merges are COUNT (over set-carriable value"
              + " types) and SUM/AVG (over numeric values with matching widened partials); got "
              + call
              + ", value="
              + value
              + ", partial="
              + partial
              + ", count="
              + count
              + ", result="
              + result;
        }
        continue;
      }
      if (kind == GroupAggregateKind.SINGLE_VALUE) {
        RelDataType result = agg.getRowType().getFieldList().get(grouping.length + i).getType();
        if (call.isDistinct()
            || call.getArgList().size() != 1
            || offset + 1 >= inputType.getFieldCount()
            || !LocalGroupAggregateMatcher.supportedSinglePartials(
                result,
                inputType.getFieldList().get(offset).getType(),
                inputType.getFieldList().get(offset + 1).getType())) {
          return "global group aggregate: SINGLE_VALUE expects matching scalar value and INT count"
              + " partials";
        }
        offset += 2;
        continue;
      }
      if (LocalGroupAggregateMatcher.isRetractingExtreme(call, needRetraction)
          && offset < inputType.getFieldCount()
          && inputType.getFieldList().get(offset).getType().isStruct()) {
        if (call.getArgList().size() != 1
            || offset >= inputType.getFieldCount()
            || !LocalGroupAggregateMatcher.supportedExtremePartials(
                agg.localAggInputRowType().getFieldList().get(call.getArgList().get(0)).getType(),
                inputType.getFieldList().get(offset).getType()))
          return "global group aggregate: retracting MIN/MAX requires its value/map-size/map"
              + " accumulator; got "
              + inputType;
        offset++;
        continue;
      }
      if (LocalGroupAggregateMatcher.isRetractingSum(call, needRetraction)) {
        if (call.getArgList().size() != 1
            || offset + 1 >= inputType.getFieldCount()
            || !LocalGroupAggregateMatcher.supportedRetractingSumPartials(
                agg.localAggInputRowType().getFieldList().get(call.getArgList().get(0)).getType(),
                inputType.getFieldList().get(offset).getType(),
                inputType.getFieldList().get(offset + 1).getType())
            || !org.apache.calcite.sql.type.SqlTypeUtil.equalSansNullability(
                inputType.getFieldList().get(offset).getType(),
                agg.getRowType().getFieldList().get(grouping.length + i).getType()))
          return "global group aggregate: retracting SUM requires matching numeric sum"
              + " and BIGINT count partials";
        offset += 2;
        continue;
      }
      if (kind == WindowAggregateMatcher.KIND_AVG) {
        // AVG merges a (widened sum, count) partial pair into the final result column, whose type
        // must be one the AVG state's cast-back supports and must agree with the sum's width.
        if (offset + 1 >= inputType.getFieldCount()) {
          return "global group aggregate: AVG expects a (sum, count) partial pair";
        }
        RelDataType sumRel = inputType.getFieldList().get(offset).getType();
        SqlTypeName sumType = sumRel.getSqlTypeName();
        SqlTypeName countType = inputType.getFieldList().get(offset + 1).getType().getSqlTypeName();
        RelDataType resultRel = agg.getRowType().getFieldList().get(grouping.length + i).getType();
        SqlTypeName resultType = resultRel.getSqlTypeName();
        boolean intAvg = sumType == SqlTypeName.BIGINT && isIntegerAvgResult(resultType);
        boolean doubleAvg = sumType == SqlTypeName.DOUBLE && isFloatAvgResult(resultType);
        // A decimal AVG merges SUM's DECIMAL(38, s) partial and reports findAvgAggType's
        // DECIMAL(38, max(6, s)) — the exact-division emit the single-phase state implements.
        boolean decimalAvg =
            sumType == SqlTypeName.DECIMAL
                && resultType == SqlTypeName.DECIMAL
                && resultRel.getPrecision() == 38
                && resultRel.getScale() == Math.max(6, sumRel.getScale());
        if (!(intAvg || doubleAvg || decimalAvg) || countType != SqlTypeName.BIGINT) {
          return "global group aggregate: AVG merge partials must be (bigint, bigint) for an"
              + " integer average, (double, bigint) for a float/double one, or"
              + " (decimal(38, s), bigint) for a decimal one";
        }
        offset += 2;
        continue;
      }
      RelDataType partialRel = inputType.getFieldList().get(offset).getType();
      offset++;
      if (kind == GroupAggregateMatcher.KIND_SUM_ZERO
          && (call.isDistinct() || !WindowAggregateMatcher.supportedZeroSumValue(partialRel))) {
        return "global group aggregate: SUM0 requires non-DISTINCT numeric partials";
      }
      // MIN/MAX retain typed nonnumeric partials; other partials must support numeric folding.
      if (LocalGroupAggregateMatcher.isStringExtreme(kind, partialRel.getSqlTypeName())
          || LocalGroupAggregateMatcher.isTimestampExtreme(kind, partialRel.getSqlTypeName())
          || LocalGroupAggregateMatcher.isTemporalBooleanExtreme(
              kind, partialRel.getSqlTypeName())) {
        continue;
      }
      if (partialCode(partialRel) < 0) {
        return "global group aggregate: partial columns must be integer/float/double/decimal, or a"
            + " string/date/time/boolean/timestamp under MIN/MAX";
      }
    }
    // Under retraction Flink appends a count1 COUNT(*) accumulator (unless a bare COUNT(*) is
    // reused): one extra bigint partial after the real aggregates', which drives per-key liveness
    // in the merge rather than being emitted.
    if (agg.localAggInfoList().countStarInserted()) {
      if (offset >= inputType.getFieldCount()
          || inputType.getFieldList().get(offset).getType().getSqlTypeName()
              != SqlTypeName.BIGINT) {
        return "global group aggregate: the inserted count1 partial must be a trailing bigint";
      }
      offset++;
    }
    // The distinct views must be exactly the trailing input fields, one per unique distinct arg —
    // the positional contract behind distinctViewColumns().
    if (offset + distinctViewCount(agg) != inputType.getFieldCount()) {
      return "global group aggregate: unexpected partial layout";
    }
    return null;
  }

  /**
   * The partial column of the count1 record counter under a retracting merge (-1 otherwise): the
   * merged per-key sum of these partials is the live record count — zero deletes the key and emits
   * {@code -D}, exactly Flink's RecordCounter over indexOfCountStar. When the count1 was inserted
   * (not a reused bare COUNT(*)) it is liveness-only and never emitted.
   */
  static int recordCountColumn(StreamPhysicalGlobalGroupAggregate agg) {
    if (!agg.needRetraction()) {
      return -1;
    }
    return agg.grouping().length + agg.localAggInfoList().getIndexOfCountStar();
  }

  /** Native value-type code for a partial column, or -1 if unsupported. */
  private static int partialCode(RelDataType type) {
    switch (type.getSqlTypeName()) {
      case BIGINT:
        return 0;
      case DOUBLE:
        return 1;
      case FLOAT:
        return 6;
      case INTEGER:
        return 2;
      case SMALLINT:
        return 4;
      case TINYINT:
        return 5;
      case DECIMAL:
        // A decimal SUM partial arrives pre-widened to DECIMAL(38, s); MIN/MAX keep DECIMAL(p, s).
        // The packed code carries the partial's own precision/scale either way.
        return tech.streamfusion.operator.NativeWindowOperatorCore.decimalCode(
            type.getPrecision(), type.getScale());
      default:
        return -1;
    }
  }

  /** AVG result types the bigint-summed merge casts back to (Flink's integer AvgAggFunctions). */
  private static boolean isIntegerAvgResult(SqlTypeName type) {
    return type == SqlTypeName.BIGINT
        || type == SqlTypeName.INTEGER
        || type == SqlTypeName.SMALLINT
        || type == SqlTypeName.TINYINT;
  }

  /** AVG result types the double-summed merge casts back to (float narrows, double stays). */
  private static boolean isFloatAvgResult(SqlTypeName type) {
    return type == SqlTypeName.DOUBLE || type == SqlTypeName.FLOAT || type == SqlTypeName.REAL;
  }

  /** Native value-type code for an AVG's final result (the state casts back to it on emit). */
  private static int avgResultCode(SqlTypeName type) {
    switch (type) {
      case BIGINT:
        return 0;
      case DOUBLE:
        return 1;
      case INTEGER:
        return 2;
      case SMALLINT:
        return 4;
      case TINYINT:
        return 5;
      case FLOAT:
      case REAL:
        return 6;
      default:
        return -1;
    }
  }

  static int[] keyColumns(StreamPhysicalGlobalGroupAggregate agg) {
    return agg.grouping();
  }

  /** The positional partial columns, one per aggregate — an AVG's is its sum partial. */
  static int[] valueColumns(StreamPhysicalGlobalGroupAggregate agg) {
    int[] columns = new int[agg.aggCalls().size()];
    int offset = agg.grouping().length;
    for (int i = 0; i < columns.length; i++) {
      columns[i] =
          offset
              + (LocalGroupAggregateMatcher.aggregateKind(
                              agg.aggCalls().apply(i).getAggregation().getKind())
                          == GroupAggregateMatcher.KIND_LISTAGG_APPEND
                      && !agg.needRetraction()
                  ? 1
                  : 0);
      offset += spanOf(agg, i);
    }
    return columns;
  }

  /** Secondary count for AVG/SINGLE_VALUE or separator for LISTAGG; DISTINCT reads its view. */
  static int[] countColumns(StreamPhysicalGlobalGroupAggregate agg) {
    int[] columns = new int[agg.aggCalls().size()];
    int offset = agg.grouping().length;
    for (int i = 0; i < columns.length; i++) {
      if (LocalGroupAggregateMatcher.aggregateKind(
                  agg.aggCalls().apply(i).getAggregation().getKind())
              == GroupAggregateMatcher.KIND_LISTAGG_APPEND
          && !agg.needRetraction()) {
        columns[i] = offset;
      } else if (LocalGroupAggregateMatcher.isRetractingExtreme(
          agg.aggCalls().apply(i), agg.needRetraction())) {
        columns[i] = -1;
      } else
        columns[i] = spanOf(agg, i) == 2 && !agg.aggCalls().apply(i).isDistinct() ? offset + 1 : -1;
      offset += spanOf(agg, i);
    }
    return columns;
  }

  /**
   * Per-aggregate native value-type codes. A non-AVG merge is typed by its partial column; an AVG
   * by its FINAL result type (the state widens the sum itself and casts back on emit, exactly as
   * the single-phase AVG does).
   */
  static int[] valueTypeCodes(StreamPhysicalGlobalGroupAggregate agg) {
    RelDataType inputType = agg.getInput().getRowType();
    List<Integer> codes = new ArrayList<>();
    int grouping = agg.grouping().length;
    int offset = grouping;
    for (int i = 0; i < agg.aggCalls().size(); i++) {
      AggregateCall call = agg.aggCalls().apply(i);
      if (mappedExtreme(agg, i)) {
        codes.add(
            GroupAggregateMatcher.retainedValueTypeCode(
                agg.localAggInputRowType().getFieldList().get(call.getArgList().get(0)).getType()));
      } else if (call.isDistinct()) {
        // The distinct set is keyed by the original value (the call's args point into the local's
        // input row), so its code carries that value's own type.
        codes.add(
            GroupAggregateMatcher.retainedValueTypeCode(
                agg.localAggInputRowType().getFieldList().get(call.getArgList().get(0)).getType()));
      } else if (LocalGroupAggregateMatcher.aggregateKind(call.getAggregation().getKind())
              == GroupAggregateMatcher.KIND_LISTAGG_APPEND
          || call.getAggregation().getKind() == org.apache.calcite.sql.SqlKind.JSON_OBJECTAGG) {
        codes.add(3);
      } else if (LocalGroupAggregateMatcher.aggregateKind(call.getAggregation().getKind()) == 14) {
        codes.add(
            GroupAggregateMatcher.retainedValueTypeCode(
                inputType.getFieldList().get(offset).getType()));
      } else if (spanOf(agg, i) == 2) {
        // An AVG state is typed by its final result — except decimal, whose state is the sum
        // partial's DECIMAL(38, s) (the emit derives the result scale max(6, s) itself).
        RelDataType sumRel = inputType.getFieldList().get(offset).getType();
        RelDataType resultRel = agg.getRowType().getFieldList().get(grouping + i).getType();
        codes.add(
            sumRel.getSqlTypeName() == SqlTypeName.DECIMAL
                ? partialCode(sumRel)
                : avgResultCode(resultRel.getSqlTypeName()));
      } else {
        RelDataType partialRel = inputType.getFieldList().get(offset).getType();
        int kind = LocalGroupAggregateMatcher.aggregateKind(call.getAggregation().getKind());
        codes.add(
            LocalGroupAggregateMatcher.isStringExtreme(kind, partialRel.getSqlTypeName())
                ? 3
                : LocalGroupAggregateMatcher.isTimestampExtreme(kind, partialRel.getSqlTypeName())
                    ? 7
                    : LocalGroupAggregateMatcher.isTemporalBooleanExtreme(
                            kind, partialRel.getSqlTypeName())
                        ? GroupAggregateMatcher.retainedValueTypeCode(partialRel)
                        : partialCode(partialRel));
      }
      offset += spanOf(agg, i);
    }
    int[] array = new int[codes.size()];
    for (int i = 0; i < array.length; i++) {
      array[i] = codes.get(i);
    }
    return array;
  }

  /**
   * Merge kinds: COUNT merges by summing its partial counts; AVG keeps the ordinary AVG state; a
   * distinct COUNT/SUM/AVG keeps its distinct-set state fed from the view column.
   */
  static int[] kinds(StreamPhysicalGlobalGroupAggregate agg) {
    RelDataType inputType = agg.getInput().getRowType();
    int[] kinds = new int[agg.aggCalls().size()];
    Long hint = FlinkCompat.singleStateTtl(agg);
    long retention =
        hint == null
            ? org.apache.flink.table.planner.utils.ShortcutUtils.unwrapTableConfig(agg)
                .getIdleStateRetention()
                .toMillis()
            : hint;
    int offset = agg.grouping().length;
    for (int i = 0; i < kinds.length; i++) {
      AggregateCall call = agg.aggCalls().apply(i);
      int kind = LocalGroupAggregateMatcher.aggregateKind(call.getAggregation().getKind());
      if (kind == GroupAggregateMatcher.KIND_LISTAGG_APPEND && call.isDistinct()) {
        kinds[i] = agg.needRetraction() ? 33 : 32;
      } else if (kind == GroupAggregateMatcher.KIND_LISTAGG_APPEND && agg.needRetraction()) {
        kinds[i] = call.getArgList().size() == 2 ? 47 : 46;
      } else if (kind == GroupAggregateKind.JSON_OBJECT_MERGE_ABSENT_ON_NULL) {
        kinds[i] = LocalGroupAggregateMatcher.jsonObjectKind(call);
      } else if (call.isDistinct()) {
        kinds[i] =
            kind == WindowAggregateMatcher.KIND_COUNT
                ? LocalGroupAggregateMatcher.KIND_COUNT_DISTINCT
                : kind == WindowAggregateMatcher.KIND_AVG
                    ? GroupAggregateMatcher.KIND_AVG_DISTINCT
                    : kind == GroupAggregateMatcher.KIND_SUM_ZERO
                        ? GroupAggregateMatcher.KIND_SUM_ZERO_DISTINCT
                        : LocalGroupAggregateMatcher.KIND_SUM_DISTINCT;
      } else {
        if (LocalGroupAggregateMatcher.isRetractingSum(call, agg.needRetraction())
            && inputType.getFieldList().get(offset).getType().getSqlTypeName()
                == SqlTypeName.DECIMAL) kind = GroupAggregateMatcher.KIND_RETRACTING_DECIMAL_SUM;
        // A scalar MIN/MAX partial has no signed map: merge it as a running extreme.
        // A mapped partial retains the retractable multiset.
        if (mappedExtreme(agg, i)) {
          kind = kind == WindowAggregateMatcher.KIND_MIN ? 38 : 39;
        }
        if (!mappedExtreme(agg, i)
            && (kind == WindowAggregateMatcher.KIND_MIN || kind == WindowAggregateMatcher.KIND_MAX)
            && GroupAggregateMatcher.runningExtremeType(
                inputType.getFieldList().get(offset).getType().getSqlTypeName())) {
          kind =
              kind == WindowAggregateMatcher.KIND_MIN
                  ? GroupAggregateMatcher.KIND_MIN_APPEND
                  : GroupAggregateMatcher.KIND_MAX_APPEND;
        }
        kinds[i] =
            kind == WindowAggregateMatcher.KIND_COUNT
                ? WindowAggregateMatcher.KIND_SUM
                : kind == GroupAggregateMatcher.KIND_SUM_ZERO
                    ? GroupAggregateMatcher.KIND_SUM_ZERO_MERGE
                    : kind;
      }
      if (retention > 0 && call.isDistinct()) {
        kinds[i] |= tech.streamfusion.Native.AGGREGATE_DISTINCT_TTL;
        if (!agg.needRetraction()) kinds[i] |= tech.streamfusion.Native.AGGREGATE_DISTINCT_APPEND;
      }
      offset += spanOf(agg, i);
    }
    return kinds;
  }

  /**
   * The number of trailing distinct-view columns on the DECLARED input row type: one per unique
   * distinct arg list (Flink shares a view across filtered instances via a bitmask map value).
   */
  private static int distinctViewCount(StreamPhysicalGlobalGroupAggregate agg) {
    List<List<Integer>> seen = new ArrayList<>();
    for (int i = 0; i < agg.aggCalls().size(); i++) {
      AggregateCall call = agg.aggCalls().apply(i);
      if (call.isDistinct() && !seen.contains(call.getArgList())) {
        seen.add(call.getArgList());
      }
    }
    return seen.size();
  }

  /**
   * Per-aggregate distinct-view column (-1 for a non-distinct merge) in the NATIVE local's emitted
   * batch: the views trail the partials, one per unique (arg list, filter) pair in first-appearance
   * order — the native local's sharing rule (each filtered instance merges a set that saw only its
   * filter's rows), not Flink's declared per-arg-list sharing. These indices address the native
   * Arrow batch, never the declared rel row type.
   */
  static int[] distinctViewColumns(StreamPhysicalGlobalGroupAggregate agg) {
    int firstView = agg.grouping().length;
    for (int i = 0; i < agg.aggCalls().size(); i++) {
      firstView += spanOf(agg, i);
    }
    if (agg.localAggInfoList().countStarInserted()) firstView++;
    List<String> seen = new ArrayList<>();
    int[] primary = valueColumns(agg);
    int[] columns = new int[agg.aggCalls().size()];
    for (int i = 0; i < columns.length; i++) {
      AggregateCall call = agg.aggCalls().apply(i);
      if (mappedExtreme(agg, i)) {
        columns[i] = primary[i];
        continue;
      }
      if (!call.isDistinct()) {
        columns[i] = -1;
        continue;
      }
      String key = LocalGroupAggregateMatcher.distinctViewKey(call);
      if (!seen.contains(key)) {
        seen.add(key);
      }
      columns[i] = firstView + seen.indexOf(key);
    }
    return columns;
  }

  private static boolean mappedExtreme(StreamPhysicalGlobalGroupAggregate agg, int index) {
    int offset = agg.grouping().length;
    for (int i = 0; i < index; i++) offset += spanOf(agg, i);
    return LocalGroupAggregateMatcher.isRetractingExtreme(
            agg.aggCalls().apply(index), agg.needRetraction())
        && agg.getInput().getRowType().getFieldList().get(offset).getType().isStruct();
  }

  /** Positional width: two fields for AVG/SINGLE_VALUE/retracting SUM, one otherwise. */
  private static int spanOf(StreamPhysicalGlobalGroupAggregate agg, int i) {
    return LocalGroupAggregateMatcher.partialWidth(agg.aggCalls().apply(i), agg.needRetraction());
  }

  static boolean generateUpdateBefore(StreamPhysicalGlobalGroupAggregate agg) {
    return ChangelogPlanUtils.generateUpdateBefore(agg);
  }

  static RelNode substitute(StreamPhysicalGlobalGroupAggregate agg, PlanContext ctx) {
    int[] keyColumns = GlobalGroupAggregateMatcher.keyColumns(agg);
    // TTL lives on the stateful global half only (the local is a transient per-bundle buffer);
    // a STATE_TTL hint on the aggregate overrides the job-wide retention, as single-phase.
    Long stateTtlHint = FlinkCompat.singleStateTtl(agg);
    return new StreamPhysicalNativeColumnarGroupAggregate(
        agg.getCluster(),
        agg.getTraitSet(),
        ctx.columnarInput(agg.getInputs().get(0), keyColumns),
        agg.getRowType(),
        GlobalGroupAggregateMatcher.kinds(agg),
        GlobalGroupAggregateMatcher.valueTypeCodes(agg),
        GlobalGroupAggregateMatcher.valueColumns(agg),
        keyColumns,
        new int[0], // the global merge applies no FILTER — the local half already filtered
        GlobalGroupAggregateMatcher.countColumns(agg),
        GlobalGroupAggregateMatcher.distinctViewColumns(agg),
        GlobalGroupAggregateMatcher.recordCountColumn(agg),
        GlobalGroupAggregateMatcher.generateUpdateBefore(agg),
        stateTtlHint == null ? -1 : stateTtlHint).withLocalPartials();
  }
}
