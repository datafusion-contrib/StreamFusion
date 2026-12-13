package tech.streamfusion.planner;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import org.junit.jupiter.api.Test;
import tech.streamfusion.operator.NativeUdf;
import tech.streamfusion.planner.common.CertifiedOp;
import tech.streamfusion.planner.common.ExpressionKind;

class DoubleTruncateAdmissionTest {
  @Test
  void defaultAndDynamicScaleUseTheExactRuntimeRoute() {
    var types = new JavaTypeFactoryImpl();
    var rex = new RexBuilder(types);
    var result = types.createSqlType(SqlTypeName.DOUBLE);
    var value = rex.makeInputRef(result, 0);
    var scale = rex.makeInputRef(types.createSqlType(SqlTypeName.INTEGER), 1);
    int javaVersion = Runtime.version().feature();
    boolean nativeRuntime = javaVersion == 11 || javaVersion == 17;
    int input = ExpressionKind.INPUT_REF.code();
    int generated = ExpressionKind.UDF.code();
    var defaultCall = rex.makeCall(result, FlinkSqlOperatorTable.TRUNCATE, List.of(value));
    var defaultScale = RexExpression.encodeProjections(List.of(defaultCall), List.of("value"));
    assertNotNull(defaultScale);
    int defaultKind = nativeRuntime ? ExpressionKind.FLOATING_ROUND.code() : generated;
    assertArrayEquals(new int[] {defaultKind, input}, defaultScale.kinds());
    if (nativeRuntime) assertTrue(defaultScale.jvmFunctionCalls().isEmpty());

    var dynamicCall = rex.makeCall(result, FlinkSqlOperatorTable.TRUNCATE, List.of(value, scale));
    var dynamicScale = RexExpression.encodeProjections(List.of(dynamicCall), List.of("value"));
    assertNotNull(dynamicScale);
    int dynamicKind = nativeRuntime ? ExpressionKind.CERTIFIED_BUILTIN.code() : generated;
    assertArrayEquals(new int[] {dynamicKind, input, input}, dynamicScale.kinds());
    assertEquals(1, dynamicScale.payload()[2]);
    assertEquals(NativeUdf.TYPE_DOUBLE, dynamicScale.longs()[1]);
    if (nativeRuntime) {
      int operation = javaVersion == 17
          ? CertifiedOp.TRUNCATE_FLOATING_JDK17 : CertifiedOp.TRUNCATE_FLOATING_JDK11;
      assertEquals(operation, dynamicScale.longs()[2]);
    }
  }
}
