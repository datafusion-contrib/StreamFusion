package tech.streamfusion.planner.stream;

import java.util.ArrayList;
import java.util.HashMap;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

/** Restores captured rowtime metadata over the physical timestamp fields of stock ExecNodes. */
final class StockCalcInputType {
  private StockCalcInputType() {}

  static RelDataType restore(
      FlinkTypeFactory factory, RowType input, RexNode[] projections, RexNode condition) {
    var physical = factory.createFieldTypeFromLogicalType(input);
    var fields = new ArrayList<RelDataType>();
    physical.getFieldList().forEach(field -> fields.add(field.getType()));
    var declared = new HashMap<Integer, RelDataType>();
    boolean[] valid = {true};
    boolean[] restored = {false};
    var visitor =
        new RexVisitorImpl<Void>(true) {
          @Override
          public Void visitInputRef(RexInputRef reference) {
            int index = reference.getIndex();
            if (index < 0 || index >= fields.size()) {
              valid[0] = false;
              return null;
            }
            var type = reference.getType();
            var previous = declared.putIfAbsent(index, type);
            if (previous != null && !previous.equals(type)) valid[0] = false;
            if (!type.equals(physical.getFieldList().get(index).getType())) {
              if (!FlinkTypeFactory.isRowtimeIndicatorType(type)) {
                valid[0] = false;
                return null;
              }
              LogicalType logical = FlinkTypeFactory.toLogicalType(type);
              LogicalType regular =
                  logical instanceof TimestampType
                      ? new TimestampType(
                          logical.isNullable(), ((TimestampType) logical).getPrecision())
                      : logical instanceof LocalZonedTimestampType
                          ? new LocalZonedTimestampType(
                              logical.isNullable(),
                              ((LocalZonedTimestampType) logical).getPrecision())
                          : logical;
              if (!factory
                  .createFieldTypeFromLogicalType(regular)
                  .equals(physical.getFieldList().get(index).getType())) valid[0] = false;
              else {
                fields.set(index, type);
                restored[0] = true;
              }
            }
            return null;
          }
        };
    for (var projection : projections) projection.accept(visitor);
    if (condition != null) condition.accept(visitor);
    if (!valid[0]) return null;
    return restored[0] ? factory.createStructType(fields, physical.getFieldNames()) : physical;
  }
}
