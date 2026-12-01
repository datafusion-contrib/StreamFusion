package tech.streamfusion.planner;

import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import tech.streamfusion.compat.FlinkCompat;

/** The released Hive LENGTH predicate whose UTF-8 result only depends on the trim being empty. */
final class HiveTrimLength {
  private HiveTrimLength() {}

  static RexInputRef input(RexCall comparison) {
    if (comparison.getOperator() != SqlStdOperatorTable.EQUALS
        || comparison.getKind() != SqlKind.EQUALS
        || comparison.getOperands().size() != 2) return null;
    var operands = comparison.getOperands();
    if (isZero(operands.get(0))) return inputOfLength(operands.get(1));
    if (isZero(operands.get(1))) return inputOfLength(operands.get(0));
    return null;
  }

  private static boolean isZero(RexNode node) {
    return node instanceof RexLiteral
        && !((RexLiteral) node).isNull()
        && SqlTypeFamily.INTEGER.contains(node.getType())
        && Long.valueOf(0).equals(((RexLiteral) node).getValueAs(Long.class));
  }

  private static RexInputRef inputOfLength(RexNode node) {
    if (!(node instanceof RexCall)) return null;
    var length = (RexCall) node;
    if (!length.getOperator().getName().equalsIgnoreCase("LENGTH")
        || length.getType().getSqlTypeName() != SqlTypeName.INTEGER
        || length.getOperands().size() != 1
        || !(length.getOperands().get(0) instanceof RexCall)) return null;
    var trim = (RexCall) length.getOperands().get(0);
    var args = trim.getOperands();
    if (trim.getOperator() != FlinkSqlOperatorTable.TRIM
        || trim.getType().getSqlTypeName() != SqlTypeName.VARCHAR
        || args.size() != 3
        || !(args.get(0) instanceof RexLiteral)
        || !"BOTH".equals(String.valueOf(((RexLiteral) args.get(0)).getValue()))
        || !(args.get(1) instanceof RexLiteral)
        || !" ".equals(((RexLiteral) args.get(1)).getValueAs(String.class))
        || !(args.get(2) instanceof RexInputRef)
        || args.get(2).getType().getSqlTypeName() != SqlTypeName.VARCHAR) return null;
    return isReleasedHiveLength(length) ? (RexInputRef) args.get(2) : null;
  }

  private static boolean isReleasedHiveLength(RexCall length) {
    var function = FlinkCompat.scalarFunction(length.getOperator());
    if (function == null
        || !function
            .getClass()
            .getName()
            .equals("org.apache.flink.table.functions.hive.HiveGenericUDF")) {
      return false;
    }
    try {
      var wrapper = function.getClass().getMethod("getFunctionWrapper").invoke(function);
      var udf = (Class<?>) wrapper.getClass().getMethod("getUDFClass").invoke(wrapper);
      if (!udf.getName().equals("org.apache.hadoop.hive.ql.udf.generic.GenericUDFLength"))
        return false;
      var version =
          Class.forName("org.apache.hive.common.util.HiveVersionInfo", true, udf.getClassLoader());
      return "3.1.3".equals(version.getMethod("getVersion").invoke(null));
    } catch (ReflectiveOperationException | LinkageError | SecurityException unavailable) {
      return false;
    }
  }
}
