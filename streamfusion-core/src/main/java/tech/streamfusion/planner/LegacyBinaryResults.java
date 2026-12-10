package tech.streamfusion.planner;

import java.util.BitSet;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalCalc;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalGroupAggregate;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;

/** Legacy binary casts and Flink 1.18 ENCODE can return bytes beyond their declared fixed width. */
public final class LegacyBinaryResults {
  private LegacyBinaryResults() {}

  static boolean containsEncode(RexNode node) {
    if (!(node instanceof RexCall)) return false;
    RexCall call = ((RexCall) node);

    return call.getOperator().getName().equals("ENCODE")
            && call.getType().getSqlTypeName() == SqlTypeName.BINARY
        || call.getOperands().stream().anyMatch(LegacyBinaryResults::containsEncode);
  }

  private static boolean containsLegacyCast(RexNode node) {
    if (!(node instanceof RexCall)) return false;
    RexCall call = ((RexCall) node);

    return call.getType().getSqlTypeName() == SqlTypeName.BINARY
            && (call.getKind() == org.apache.calcite.sql.SqlKind.CAST
                || call.getOperator()
                    == org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable.TRY_CAST)
        || call.getOperands().stream().anyMatch(LegacyBinaryResults::containsLegacyCast);
  }

  static boolean variableResult(RexNode node, boolean legacyCast) {
    return node.getType().getSqlTypeName() == SqlTypeName.BINARY
        && (containsEncode(node) || legacyCast && containsLegacyCast(node));
  }

  static boolean projects(RelNode node) {
    return !projectedColumns(node).isEmpty();
  }

  private static BitSet projectedColumns(RelNode node) {
    if (node instanceof Exchange) return projectedColumns(((Exchange) node).getInput());
    var columns = new BitSet();
    if (node instanceof StreamPhysicalCalc) {
      StreamPhysicalCalc calc = ((StreamPhysicalCalc) node);
      var program = calc.getProgram();
      boolean legacyCast = org.apache.flink.table.planner.utils.ShortcutUtils.unwrapTableConfig(calc)
          .get(org.apache.flink.table.api.config.ExecutionConfigOptions.TABLE_EXEC_LEGACY_CAST_BEHAVIOUR)
          .isEnabled();
      var input = projectedColumns(calc.getInput());
      var projections = program.getProjectList();
      for (int i = 0; i < projections.size(); i++) {
        var expression = program.expandLocalRef(projections.get(i));
        if (variableResult(expression, legacyCast)
            || expression instanceof RexInputRef && input.get(((RexInputRef) expression).getIndex()))
          columns.set(i);
      }
    } else if (node instanceof StreamPhysicalGroupAggregate) {
      var group = (StreamPhysicalGroupAggregate) node;
      var input = projectedColumns(group.getInput());
      int[] keys = group.grouping();
      for (int column = 0; column < keys.length; column++) {
        if (input.get(keys[column])) columns.set(column);
      }
    }
    return columns;
  }

  public static boolean crossesBoundary(RelNode node, boolean finalOutput) {
    if (node instanceof StreamPhysicalCalc && projects(node) && !finalOutput) return true;
    // Terminal forwarding and key-only grouping carry the original bytes. The row sink reads
    // fixed and variable vectors at their stored width.
    boolean forwarded = node instanceof StreamPhysicalSink
        || node instanceof StreamPhysicalCalc
            && readsActualWidths((StreamPhysicalCalc) node)
        || finalOutput && (node instanceof Union && ((Union) node).all
            || node instanceof Exchange
            || node instanceof StreamPhysicalGroupAggregate
                && onlyUsesLegacyColumnsAsKeys((StreamPhysicalGroupAggregate) node));
    return node.getInputs().stream().anyMatch(input -> crossesBoundary(input, forwarded));
  }

  private static boolean readsActualWidths(StreamPhysicalCalc calc) {
    var columns = projectedColumns(calc.getInput());
    if (columns.isEmpty()) return false;
    var program = calc.getProgram();
    return (program.getCondition() == null
            || widthIndependent(program.expandLocalRef(program.getCondition()), columns))
        && program.getProjectList().stream()
            .allMatch(ref -> widthIndependent(program.expandLocalRef(ref), columns));
  }

  private static boolean widthIndependent(RexNode expression, BitSet columns) {
    if (expression instanceof RexInputRef
        || RelOptUtil.InputFinder.bits(expression).asList().stream().noneMatch(columns::get))
      return true;
    if (!(expression instanceof RexCall)) return false;
    var call = (RexCall) expression;
    return call.getOperator().getName().equals("TO_BASE64")
        && tech.streamfusion.compat.FlinkCompat.scalarFunction(call.getOperator()) == null
        && call.getOperands().size() == 1
        && call.getOperands().get(0) instanceof RexInputRef;
  }

  private static boolean onlyUsesLegacyColumnsAsKeys(StreamPhysicalGroupAggregate group) {
    if (group.grouping().length == 0) return false;
    BitSet variableColumns = projectedColumns(group.getInput());
    if (variableColumns.isEmpty()) return false;
    var keys = new BitSet();
    for (int key : group.grouping()) keys.set(key);
    if (!variableColumns.stream().allMatch(keys::get)) return false;
    var calls = group.aggCalls();
    for (int i = 0; i < calls.size(); i++) {
      var call = calls.apply(i);
      if (call.getArgList().stream().anyMatch(variableColumns::get)
          || call.filterArg >= 0 && variableColumns.get(call.filterArg)
          || call.getCollation().getFieldCollations().stream()
              .anyMatch(field -> variableColumns.get(field.getFieldIndex()))) return false;
    }
    return true;
  }

  static boolean countsRows(StreamPhysicalGroupAggregate group) {
    var calls = group.aggCalls();
    if (calls.isEmpty() || group.grouping().length == 0) return false;
    for (int i = 0; i < calls.size(); i++) {
      var call = calls.apply(i);
      if (call.getAggregation().getKind() != SqlKind.COUNT || !call.getArgList().isEmpty()
          || call.isDistinct() || call.filterArg >= 0) return false;
    }
    return true;
  }

  public static boolean reachesSink(RelNode node) {
    return projects(node) || node.getInputs().stream().anyMatch(LegacyBinaryResults::reachesSink);
  }
}
