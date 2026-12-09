package tech.streamfusion.planner;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalCalc;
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
    if (node instanceof StreamPhysicalCalc) {
      StreamPhysicalCalc calc = ((StreamPhysicalCalc) node);

      var program = calc.getProgram();
      boolean legacyCast = org.apache.flink.table.planner.utils.ShortcutUtils.unwrapTableConfig(calc)
          .get(org.apache.flink.table.api.config.ExecutionConfigOptions.TABLE_EXEC_LEGACY_CAST_BEHAVIOUR)
          .isEnabled();
      return program.getProjectList().stream()
          .anyMatch(ref -> variableResult(program.expandLocalRef(ref), legacyCast));
    }
    return false;
  }

  public static boolean crossesBoundary(RelNode node, boolean finalOutput) {
    if (projects(node) && !finalOutput) return true;
    // A terminal UNION ALL forwards the actual Arrow batch. The row sink reads variable and
    // fixed binary vectors at their stored width; interior operators can assume a fixed width.
    boolean forwarded = node instanceof StreamPhysicalSink
        || finalOutput && node instanceof Union && ((Union) node).all;
    return node.getInputs().stream().anyMatch(input -> crossesBoundary(input, forwarded));
  }

  public static boolean reachesSink(RelNode node) {
    return projects(node) || node.getInputs().stream().anyMatch(LegacyBinaryResults::reachesSink);
  }
}
