package tech.streamfusion.planner;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.util.List;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import org.junit.jupiter.api.Test;
import tech.streamfusion.planner.common.ScalarOp;

class NumericClassificationEncodingTest {
  @Test
  void exactNumericPredicatesKeepTheirOperandsWithoutAnEvaluator() {
    var types = new FlinkTypeFactory(getClass().getClassLoader(), FlinkTypeSystem.INSTANCE);
    var rex = new RexBuilder(types);
    for (var function : List.of(FlinkSqlOperatorTable.IS_ALPHA, FlinkSqlOperatorTable.IS_DIGIT, FlinkSqlOperatorTable.IS_DECIMAL)) {
      for (var type : List.of(types.createSqlType(SqlTypeName.TINYINT),
          types.createSqlType(SqlTypeName.SMALLINT), types.createSqlType(SqlTypeName.INTEGER),
          types.createSqlType(SqlTypeName.BIGINT), types.createSqlType(SqlTypeName.DECIMAL, 18, 2),
          types.createSqlType(SqlTypeName.DECIMAL, 38, 18))) {
        for (boolean nullable : new boolean[] {false, true}) {
          var input = rex.makeInputRef(types.createTypeWithNullability(type, nullable), 0);
          for (var value : List.of(input, rex.makeNullLiteral(type),
              rex.makeExactLiteral(BigDecimal.ONE, type))) {
            var call = rex.makeCall(types.createSqlType(SqlTypeName.BOOLEAN),
                function, List.of(value));
            var encoded = RexExpression.encodeProjections(List.of(call), List.of("v"));
            assertNotNull(encoded);
            assertEquals(6, encoded.kinds()[0]);
            assertEquals(function == FlinkSqlOperatorTable.IS_ALPHA ? 241 : function == FlinkSqlOperatorTable.IS_DIGIT ? 242 : 243, encoded.payload()[0]);
            assertEquals(1, encoded.childCounts()[0]);
            assertTrue(encoded.jvmFunctionCalls().isEmpty());
            assertTrue(encoded.nativeFunctionCalls().contains(function.getName()));
          }
        }
      }
    }
  }

  @Test
  void onlyProvenFailureFreeIntegerTreesAreDiscarded() {
    var types = new FlinkTypeFactory(getClass().getClassLoader(), FlinkTypeSystem.INSTANCE);
    var rex = new RexBuilder(types);
    var type = types.createSqlType(SqlTypeName.INTEGER);
    var input = rex.makeInputRef(type, 0);
    for (var function : List.of(FlinkSqlOperatorTable.IS_ALPHA, FlinkSqlOperatorTable.IS_DIGIT, FlinkSqlOperatorTable.IS_DECIMAL)) {
      for (var operation : List.of(FlinkSqlOperatorTable.PLUS, FlinkSqlOperatorTable.MINUS,
          FlinkSqlOperatorTable.MULTIPLY, FlinkSqlOperatorTable.DIVIDE, FlinkSqlOperatorTable.MOD)) {
        var argument = rex.makeCall(type, operation, List.of(input, input));
        var call = rex.makeCall(types.createSqlType(SqlTypeName.BOOLEAN),
            function, List.of(argument));
        var encoded = RexExpression.encodeProjections(List.of(call), List.of("v"));
        assertNotNull(encoded);
        boolean safe = operation != FlinkSqlOperatorTable.DIVIDE && operation != FlinkSqlOperatorTable.MOD;
        assertEquals(safe, encoded.childCounts()[0] == 0, call.toString());
        if (safe) {
          assertTrue(encoded.jvmFunctionCalls().isEmpty());
          assertEquals(function == FlinkSqlOperatorTable.IS_ALPHA ? 0L : 1L, encoded.longs()[0]);
        } else assertTrue(encoded.jvmFunctionCalls().contains(function.getName()));
      }
    }
  }

  @Test
  void floatingPredicatesUseNativeKernelsForInputsAndLiterals() {
    var types = new FlinkTypeFactory(getClass().getClassLoader(), FlinkTypeSystem.INSTANCE);
    var rex = new RexBuilder(types);
    for (var name : List.of(SqlTypeName.FLOAT, SqlTypeName.DOUBLE)) {
      var type = types.createSqlType(name);
      var input = rex.makeInputRef(type, 0);
      var literal = rex.makeApproxLiteral(BigDecimal.ONE, type);
      var computed = rex.makeCall(type, FlinkSqlOperatorTable.PLUS, List.of(input, literal));
      for (var function : List.of(FlinkSqlOperatorTable.IS_ALPHA,
          FlinkSqlOperatorTable.IS_DIGIT, FlinkSqlOperatorTable.IS_DECIMAL)) {
        for (var operand : List.of(input, literal, rex.makeNullLiteral(type), computed)) {
          var call = rex.makeCall(types.createSqlType(SqlTypeName.BOOLEAN), function, List.of(operand));
          var encoded = RexExpression.encodeProjections(List.of(call), List.of("v"));
          assertNotNull(encoded, call.toString());
          if (operand != computed) {
            assertTrue(encoded.jvmFunctionCalls().isEmpty(), call.toString());
            assertTrue(encoded.nativeFunctionCalls().contains(function.getName()), call.toString());
            int opcode = function == FlinkSqlOperatorTable.IS_ALPHA ? ScalarOp.NUMERIC_IS_ALPHA
                : function == FlinkSqlOperatorTable.IS_DIGIT ? ScalarOp.NUMERIC_IS_DIGIT
                : ScalarOp.NUMERIC_TO_DECIMAL;
            assertEquals(opcode, encoded.payload()[0], call.toString());
          } else {
            assertTrue(encoded.jvmFunctionCalls().contains(function.getName()), call.toString());
          }
        }
      }
    }
  }
}
