package tech.streamfusion.planner.stream;

import static org.junit.jupiter.api.Assertions.*;

import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.types.logical.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class StockCalcInputTypeTest {
  private final FlinkTypeFactory types =
      new FlinkTypeFactory(getClass().getClassLoader(), FlinkTypeSystem.INSTANCE);

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void restoresOnlyTheMissingRowtimeMetadata(boolean nullable, boolean ltz) {
    LogicalType timestamp =
        ltz ? new LocalZonedTimestampType(nullable, 3) : new TimestampType(nullable, 3);
    var declared = types.createRowtimeIndicatorType(nullable, ltz);
    var restored =
        StockCalcInputType.restore(
            types, RowType.of(timestamp), new RexNode[] {new RexInputRef(0, declared)}, null);
    assertNotNull(restored);
    assertEquals(declared, restored.getFieldList().get(0).getType());
  }

  @ParameterizedTest
  @ValueSource(strings = {"precision", "nullability", "timezone", "proctime", "ordinary"})
  void physicalDifferencesRetainFallback(String shape) {
    LogicalType input =
        shape.equals("precision")
            ? new TimestampType(6)
            : shape.equals("nullability")
                ? new TimestampType(false, 3)
                : shape.equals("proctime") ? new LocalZonedTimestampType(3) : new TimestampType(3);
    var declared =
        shape.equals("proctime")
            ? types.createProctimeIndicatorType(true)
            : shape.equals("ordinary")
                ? types.createFieldTypeFromLogicalType(new TimestampType(6))
                : types.createRowtimeIndicatorType(true, shape.equals("timezone"));
    assertNull(
        StockCalcInputType.restore(
            types, RowType.of(input), new RexNode[] {new RexInputRef(0, declared)}, null));
  }

  @Test
  void conditionReferencesRestoreMetadataToo() {
    var declared = types.createRowtimeIndicatorType(true, false);
    var builder = new RexBuilder(types);
    var condition = builder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, new RexInputRef(0, declared));
    var restored =
        StockCalcInputType.restore(
            types,
            RowType.of(new TimestampType(3)),
            new RexNode[] {builder.makeLiteral(true)},
            condition);
    assertNotNull(restored);
    assertEquals(declared, restored.getFieldList().get(0).getType());
  }

  @Test
  void conflictingViewsAndInvalidOrdinalsStayGuarded() {
    var input = RowType.of(new TimestampType(3));
    var plain = types.createFieldTypeFromLogicalType(new TimestampType(3));
    var indicator = types.createRowtimeIndicatorType(true, false);
    assertNull(
        StockCalcInputType.restore(
            types,
            input,
            new RexNode[] {new RexInputRef(0, plain), new RexInputRef(0, indicator)},
            null));
    assertNull(
        StockCalcInputType.restore(
            types, input, new RexNode[] {new RexInputRef(1, indicator)}, null));
  }

  @Test
  void nestedTypesAreNotWeakenedByTimestampRestoration() {
    var child = RowType.of(new VarCharType(24), new TimestampType(3));
    var input = RowType.of(child);
    var exact = types.createFieldTypeFromLogicalType(child);
    assertNotNull(
        StockCalcInputType.restore(types, input, new RexNode[] {new RexInputRef(0, exact)}, null));
    var changed =
        types.createFieldTypeFromLogicalType(RowType.of(new VarCharType(25), new TimestampType(3)));
    assertNull(
        StockCalcInputType.restore(
            types, input, new RexNode[] {new RexInputRef(0, changed)}, null));
  }
}
