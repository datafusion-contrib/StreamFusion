package tech.streamfusion.planner.batch;

import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.flink.table.functions.DeclarativeAggregateFunction;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalExchange;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalGroupAggregateBase;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalHashAggregate;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalLocalHashAggregate;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalLocalSortAggregate;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSort;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSortAggregate;
import org.apache.flink.table.runtime.functions.aggregate.FirstValueAggFunction;
import org.apache.flink.table.runtime.functions.aggregate.LastValueAggFunction;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.VarCharType;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.ArrowConversion;

/**
 * Verified host state columns; DataFusion never puts its private accumulator schema on the wire.
 */
final class BatchAggregateSpec {
  private static final int FIRST_VALUE = 7;
  private static final int LAST_VALUE = 8;
  private static final int AUXILIARY_VALUE = 9;
  final int[] keys;
  final int[] kinds;
  final int[] columns;
  final int[] filters;
  final boolean merge;
  final boolean finalOutput;
  final boolean sortGroups;

  private BatchAggregateSpec(BatchPhysicalGroupAggregateBase aggregate) {
    keys = aggregate.grouping().clone();
    sortGroups =
        keys.length != 0
            && (aggregate instanceof BatchPhysicalSortAggregate
                || aggregate instanceof BatchPhysicalLocalSortAggregate);
    merge = aggregate.isMerge();
    finalOutput = aggregate.isFinal();
    var calls = aggregate.getAggCallList();
    int[] auxiliary = aggregate.auxGrouping();
    kinds = new int[auxiliary.length + calls.size()];
    columns = new int[kinds.length];
    filters = new int[kinds.length];
    int state = keys.length + auxiliary.length;
    for (int i = 0; i < auxiliary.length; i++) {
      kinds[i] = AUXILIARY_VALUE;
      columns[i] = auxiliary[i];
      filters[i] = -1;
    }
    for (int index = 0; index < calls.size(); index++) {
      var call = calls.apply(index);
      int output = index + auxiliary.length;
      kinds[output] = kind(call.getAggregation().getKind());
      columns[output] = merge ? state : call.getArgList().isEmpty() ? -1 : call.getArgList().get(0);
      filters[output] = merge ? -1 : call.filterArg;
      state += kinds[output] == 4 || kinds[output] == 6 ? 2 : 1;
    }
  }

  static String unsupportedReason(BatchPhysicalGroupAggregateBase aggregate) {
    if (!(aggregate instanceof BatchPhysicalHashAggregate
        || aggregate instanceof BatchPhysicalLocalHashAggregate
        || aggregate instanceof BatchPhysicalSortAggregate
        || aggregate instanceof BatchPhysicalLocalSortAggregate))
      return "unverified physical aggregate";
    if (aggregate.grouping().length != 0) {
      for (int key : aggregate.grouping()) {
        var type = aggregate.getInput().getRowType().getFieldList().get(key).getType().getSqlTypeName();
        if (!groupingKey(type)
            && !(floating(type) && (aggregate instanceof BatchPhysicalHashAggregate
                || aggregate instanceof BatchPhysicalLocalHashAggregate)))
          return "unverified grouping key type";
      }
    }
    var calls = aggregate.getAggCallToAggFunction();
    if (calls.isEmpty() && aggregate.grouping().length == 0)
      return "zero-function global aggregation is unverified";
    if (aggregate.isMerge() && !aggregate.isFinal())
      return "intermediate merge-only aggregation is unverified";
    var inputs = aggregate.getInput().getRowType().getFieldList();
    var outputs = aggregate.getRowType().getFieldList();
    int states = aggregate.grouping().length;
    for (int column : aggregate.auxGrouping()) {
      if (column < 0
          || column >= inputs.size()
          || states >= outputs.size()
          || aggregate.isMerge() && column != states
          || !groupingKey(inputs.get(column).getType().getSqlTypeName())
          || !SqlTypeUtil.equalSansNullability(
              inputs.get(column).getType(), outputs.get(states).getType()))
        return "unverified auxiliary payload layout or type";
      states++;
    }
    int groupingWidth = states;
    for (int index = 0; index < calls.size(); index++) {
      var pair = calls.apply(index);
      var call = pair._1();
      var function = pair._2();
      int kind = kind(call.getAggregation().getKind());
      if (kind < 0) return "unverified batch aggregate " + call.getAggregation().getName();
      if (call.isDistinct()
          || call.isApproximate()
          || !call.getCollation().getFieldCollations().isEmpty())
        return "DISTINCT, approximate and ordered aggregates are unverified";
      boolean edgeValue = kind == FIRST_VALUE || kind == LAST_VALUE;
      if (edgeValue) {
        if (aggregate.isMerge()
            || !aggregate.isFinal()
            || (kind == FIRST_VALUE
                ? !(function instanceof FirstValueAggFunction)
                : !(function instanceof LastValueAggFunction)))
          return "FIRST_VALUE/LAST_VALUE require an unordered built-in one-phase aggregate";
      } else if (!(function instanceof DeclarativeAggregateFunction)
          || !function
              .getClass()
              .getName()
              .startsWith("org.apache.flink.table.planner.functions.aggfunctions.")) {
        return "unverified aggregate function implementation";
      }
      if (call.getArgList().size() > 1 || kind != 1 && call.getArgList().size() != 1)
        return "unverified aggregate arity";
      var result = call.getType().getSqlTypeName();
      if (!supportedResult(kind, result))
        return "unverified input/result type for " + call.getAggregation().getName();
      if ((kind == 2 || kind == 3)
          && text(result)
          && !serializedStringExtremum(aggregate, call.getArgList().get(0)))
        return "STRING extrema require serialized comparison or a verified ASCII argument";
      if (edgeValue && text(result) && !asciiProducer(aggregate.getInput(), call.getArgList().get(0)))
        return "STRING FIRST_VALUE/LAST_VALUE require a verified ASCII argument";
      if (!aggregate.isMerge()) {
        if (!call.getArgList().isEmpty()) {
          int column = call.getArgList().get(0);
          if (column < 0 || column >= aggregate.getInput().getRowType().getFieldCount())
            return "invalid aggregate argument";
          var input = aggregate.getInput().getRowType().getFieldList().get(column).getType();
          boolean decimalAggregate =
              (kind == 0 || kind == 4 || kind == 5)
                  && input.getSqlTypeName() == SqlTypeName.DECIMAL
                  && result == SqlTypeName.DECIMAL
                  && call.getType().getPrecision() == 38
                  && (kind != 4
                      ? input.getScale() == call.getType().getScale()
                      : Math.max(6, input.getScale()) == call.getType().getScale());
          if (kind != 1
              && !decimalAggregate
              && !SqlTypeUtil.equalSansNullability(input, call.getType()))
            return "unverified aggregate input/result types";
        }
        if (call.filterArg >= 0
            && (call.filterArg >= aggregate.getInput().getRowType().getFieldCount()
                || aggregate
                        .getInput()
                        .getRowType()
                        .getFieldList()
                        .get(call.filterArg)
                        .getType()
                        .getSqlTypeName()
                    != SqlTypeName.BOOLEAN)) return "aggregate FILTER is not a boolean input";
      }
      if (edgeValue) continue;
      var buffers = ((DeclarativeAggregateFunction) function).getAggBufferTypes();
      if (buffers.length != (kind == 4 || kind == 6 ? 2 : 1))
        return "unverified aggregate buffer width";
      int stateField = states;
      for (int bufferIndex = 0; bufferIndex < buffers.length; bufferIndex++) {
        var buffer = buffers[bufferIndex];
        org.apache.flink.table.types.logical.LogicalType expected;
        if (kind == 6 && bufferIndex == 1) {
          expected = new org.apache.flink.table.types.logical.IntType();
        } else if ((kind == 2 || kind == 3) && text(result)) {
          // Flink's string extrema declare an unbounded STRING accumulator even for VARCHAR(n).
          expected = new VarCharType(VarCharType.MAX_LENGTH);
        } else if (kind == 4 && bufferIndex == 0 && floating(result)) {
          expected = new org.apache.flink.table.types.logical.DoubleType();
        } else if (kind == 1 || kind == 4 && (result != SqlTypeName.DECIMAL || bufferIndex == 1)) {
          expected = new BigIntType();
        } else if (kind == 4) {
          int valueColumn = aggregate.isMerge() ? states : call.getArgList().get(0);
          var valueType =
              aggregate.getInput().getRowType().getFieldList().get(valueColumn).getType();
          if (valueType.getSqlTypeName() != SqlTypeName.DECIMAL)
            return "unverified decimal AVG input";
          expected = new org.apache.flink.table.types.logical.DecimalType(38, valueType.getScale());
        } else {
          expected = FlinkTypeFactory$.MODULE$.toLogicalType(call.getType());
        }
        if (!buffer.getLogicalType().copy(true).equals(expected.copy(true)))
          return "unverified aggregate buffer type";
        if (aggregate.isMerge()
            && (stateField >= aggregate.getInput().getRowType().getFieldCount()
                || !FlinkTypeFactory$.MODULE$
                    .toLogicalType(
                        aggregate.getInput().getRowType().getFieldList().get(stateField).getType())
                    .copy(true)
                    .equals(buffer.getLogicalType().copy(true))))
          return "unverified aggregate merge field type";
        stateField++;
      }
      states += buffers.length;
    }
    if (aggregate.isMerge() && aggregate.getInput().getRowType().getFieldCount() != states)
      return "unverified merge input layout";
    if (aggregate.getRowType().getFieldCount()
        != (aggregate.isFinal() ? groupingWidth + calls.size() : states))
      return "unverified aggregate output layout";
    return null;
  }

  static BatchAggregateSpec create(BatchPhysicalGroupAggregateBase aggregate) {
    return new BatchAggregateSpec(aggregate);
  }

  boolean readsNoInputFields() {
    return keys.length == 0
        && java.util.Arrays.stream(columns).allMatch(column -> column < 0)
        && java.util.Arrays.stream(filters).allMatch(filter -> filter < 0);
  }

  boolean nativeSupported(BatchPhysicalGroupAggregateBase aggregate, boolean projectNoFields) {
    var inputType =
        projectNoFields
            ? new org.apache.flink.table.types.logical.RowType(java.util.List.of())
            : FlinkTypeFactory$.MODULE$.toLogicalRowType(aggregate.getInput().getRowType());
    var outputType = FlinkTypeFactory$.MODULE$.toLogicalRowType(aggregate.getRowType());
    try (var allocator = new RootAllocator();
        var input = ArrowSchema.allocateNew(allocator);
        var output = ArrowSchema.allocateNew(allocator)) {
      Data.exportSchema(
          allocator, ArrowConversion.toArrowInputSchema(inputType, false), null, input);
      Data.exportSchema(
          allocator, ArrowConversion.toArrowInputSchema(outputType, false), null, output);
      try {
        if (keys.length != 0) {
          return Native.supportsBoundedGroupedAggregate(
              input.memoryAddress(),
              output.memoryAddress(),
              keys,
              kinds,
              columns,
              filters,
              merge,
              finalOutput);
        }
        return Native.supportsBoundedAggregate(
            input.memoryAddress(),
            output.memoryAddress(),
            kinds,
            columns,
            filters,
            merge,
            finalOutput);
      } finally {
        input.release();
        output.release();
      }
    }
  }

  private static int kind(SqlKind kind) {
    switch (kind) {
      case FIRST_VALUE:
        return FIRST_VALUE;
      case LAST_VALUE:
        return LAST_VALUE;
      case SINGLE_VALUE:
        return 6;
      case SUM0:
        return 5;
      case SUM:
        return 0;
      case COUNT:
        return 1;
      case MIN:
        return 2;
      case MAX:
        return 3;
      case AVG:
        return 4;
      default:
        return -1;
    }
  }

  static boolean groupingKey(SqlTypeName type) {
    return signed(type)
        || type == SqlTypeName.VARCHAR
        || type == SqlTypeName.CHAR
        || type == SqlTypeName.BOOLEAN
        || type == SqlTypeName.DECIMAL
        || type == SqlTypeName.DATE
        || type == SqlTypeName.TIME
        || type == SqlTypeName.TIMESTAMP
        || type == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
  }

  private static boolean serializedStringExtremum(
      BatchPhysicalGroupAggregateBase aggregate, int column) {
    var input = aggregate.getInput();
    if (input instanceof BatchPhysicalSort
        || input instanceof BatchPhysicalExchange
        || (aggregate instanceof BatchPhysicalHashAggregate
                || aggregate instanceof BatchPhysicalLocalHashAggregate)
            && aggregate.grouping().length != 0) return true;
    return asciiProducer(input, column);
  }

  static boolean asciiProducer(org.apache.calcite.rel.RelNode input, int column) {
    if (column < 0 || column >= input.getRowType().getFieldCount()) return false;
    if (input instanceof org.apache.calcite.rel.core.Calc) {
      var program = ((org.apache.calcite.rel.core.Calc) input).getProgram();
      var expression = program.expandLocalRef(program.getProjectList().get(column));
      while (expression instanceof org.apache.calcite.rex.RexCall) {
        var call = (org.apache.calcite.rex.RexCall) expression;
        if (call.getOperator() != org.apache.calcite.sql.fun.SqlStdOperatorTable.LOWER
            && call.getOperator() != org.apache.calcite.sql.fun.SqlStdOperatorTable.UPPER)
          return false;
        expression = call.getOperands().get(0);
      }
      return expression instanceof org.apache.calcite.rex.RexInputRef
          && asciiProducer(input.getInput(0), ((org.apache.calcite.rex.RexInputRef) expression).getIndex());
    }
    if (input instanceof BatchPhysicalSort || input instanceof BatchPhysicalExchange)
      return asciiProducer(input.getInput(0), column);
    if (!(input instanceof org.apache.calcite.rel.core.TableScan)) return false;
    var table =
        ((org.apache.calcite.rel.core.TableScan) input)
            .getTable()
            .unwrap(org.apache.flink.table.planner.plan.schema.TableSourceTable.class);
    // The released datagen character generators emit hexadecimal or decimal digits.
    return table != null
        && table.tableSource().getClass()
            == org.apache.flink.connector.datagen.table.DataGenTableSource.class;
  }

  private static boolean supportedResult(int kind, SqlTypeName type) {
    switch (kind) {
      case 0:
      case 4:
      case 5:
        return signed(type) || floating(type) || type == SqlTypeName.DECIMAL;
      case 1:
        return type == SqlTypeName.BIGINT;
      case 2:
      case 3:
        return extremum(type) || floating(type);
      case 6:
        return true;
      case FIRST_VALUE:
      case LAST_VALUE:
        return groupingKey(type);
      default:
        return false;
    }
  }

  private static boolean text(SqlTypeName type) {
    return type == SqlTypeName.VARCHAR || type == SqlTypeName.CHAR;
  }

  private static boolean extremum(SqlTypeName type) {
    return signed(type)
        || text(type)
        || type == SqlTypeName.BOOLEAN
        || type == SqlTypeName.DECIMAL
        || type == SqlTypeName.DATE
        || type == SqlTypeName.TIME
        || type == SqlTypeName.TIMESTAMP
        || type == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
  }

  static boolean floating(SqlTypeName type) {
    return type == SqlTypeName.FLOAT || type == SqlTypeName.DOUBLE;
  }

  private static boolean signed(SqlTypeName type) {
    return type == SqlTypeName.TINYINT
        || type == SqlTypeName.SMALLINT
        || type == SqlTypeName.INTEGER
        || type == SqlTypeName.BIGINT;
  }
}
