package tech.streamfusion.planner.stream;

import java.util.List;
import org.apache.calcite.rex.RexCall;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.planner.calcite.RexTableArgCall;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecProcessTableFunction;
import org.apache.flink.table.types.inference.StaticArgumentTrait;
import org.apache.flink.table.types.logical.RowType;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalGroupAggregate;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalLegacySink;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalProcessTableFunction;

final class FlinkPlannerCompat {
  private FlinkPlannerCompat() {}

  static List<RelNode> prepareTimestampComparisons(List<RelNode> roots) {
    return roots;
  }

  static RelNode prepareForRewrite(RelNode node) {
    if (node instanceof StreamPhysicalLegacySink<?>
        && node.getInput(0) instanceof StreamPhysicalGroupAggregate) {
      var group = (StreamPhysicalGroupAggregate) node.getInput(0);
      if (JvmGroupAggregateMatcher.enabledAggregate(group)
          && JvmGroupAggregateMatcher.matches(group)
          && group.getRowType().getFieldList().stream()
              .anyMatch(
                  field ->
                      field.getType().getSqlTypeName() == SqlTypeName.MULTISET
                          || field.getType().getSqlTypeName() == SqlTypeName.ARRAY))
        return PreparedLegacySink.prepare((StreamPhysicalLegacySink<?>) node);
    }
    return node;
  }

  static boolean isLegacyRowSink(RelNode node) {
    return node instanceof PreparedLegacySink;
  }

  static boolean isProcessTableFunction(ExecNode<?> node) {
    return node instanceof StreamExecProcessTableFunction;
  }

  static int[][] processTableKeys(RexCall invocation, int inputCount) {
    var keys = new int[inputCount][];
    for (var argument : StreamPhysicalProcessTableFunction.getProvidedInputArgs(invocation)) {
      if (argument.e.is(StaticArgumentTrait.SET_SEMANTIC_TABLE)) {
        var table = (RexTableArgCall) invocation.getOperands().get(argument.i);
        keys[table.getInputIndex()] = table.getPartitionKeys();
      }
    }
    return keys;
  }

  static ExecNode<?> processTableFunction(
      ExecNode<?> stock,
      ReadableConfig config,
      RexCall invocation,
      List<ChangelogMode> inputModes,
      ChangelogMode outputMode,
      List<RowType> inputTypes,
      int maximum) {
    return new StreamPhysicalNativeProcessTableFunction.RuntimeNode(
            config,
            (RowType) stock.getOutputType(),
            stock.getDescription(),
            ((StreamExecProcessTableFunction) stock).getUid(),
            invocation,
            inputModes,
            outputMode,
            inputTypes)
        .withStateMaxParallelism(maximum);
  }

  static void addSubstitutions(List<Substitution<?>> entries) {
    entries.add(
        Substitution.of(
                StreamPhysicalProcessTableFunction.class,
                "processTableFunction",
                StreamPhysicalNativeProcessTableFunction::substitute)
            .matching(function -> StreamPhysicalNativeProcessTableFunction.unsupportedReason(function) == null)
            .reason(StreamPhysicalNativeProcessTableFunction::unsupportedReason)
            .changelogSafe());
  }
}
