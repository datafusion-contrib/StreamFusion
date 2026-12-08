package tech.streamfusion.planner.stream;

import java.util.List;
import org.apache.calcite.rel.RelNode;
import tech.streamfusion.planner.NativePlannerExtension;
import tech.streamfusion.planner.common.StreamRule;

/** An independent optional adapter, installed only by the coexistence test's service JAR. */
public final class OdpsPlannerExtension implements NativePlannerExtension {
  @Override
  public void addSubstitutions(List<StreamRule<?>> substitutions) {
    for (String key : List.of("odpsSource", "odpsSink")) {
      substitutions.add(
          StreamRule.of(RelNode.class, key, (node, context) -> node).matching(node -> false));
    }
  }
}
