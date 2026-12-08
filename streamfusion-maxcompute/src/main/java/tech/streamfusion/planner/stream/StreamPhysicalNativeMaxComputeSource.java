package tech.streamfusion.planner.stream;

import java.util.List;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.AbstractRelNode;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalRel;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import tech.streamfusion.maxcompute.MaxComputeArrowSource;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.common.NativeRelDigests;

public final class StreamPhysicalNativeMaxComputeSource extends AbstractRelNode
    implements StreamPhysicalRel, ColumnarOutput {
  private final RelDataType output;
  private final MaxComputeArrowSource<?> source;
  private final long barrier = NativeRelDigests.nextId();

  StreamPhysicalNativeMaxComputeSource(
      RelOptCluster cluster, RelTraitSet traits, RelDataType output, MaxComputeArrowSource<?> source) {
    super(cluster, traits);
    this.output = output;
    this.source = source;
  }

  @Override
  public boolean requireWatermark() {
    return false;
  }

  @Override
  protected RelDataType deriveRowType() {
    return output;
  }

  @Override
  public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
    return new StreamPhysicalNativeMaxComputeSource(getCluster(), traits, output, source);
  }

  @Override
  public RelWriter explainTerms(RelWriter writer) {
    var limit = source.splitRowLimit();
    return NativeRelDigests.withBarrier(super.explainTerms(writer), barrier)
        .itemIf("splitRowLimit", limit, limit != null);
  }

  @Override
  public ExecNode<?> translateToExecNode() {
    return new SourceExecNode();
  }

  private final class SourceExecNode extends ExecNodeBase<ArrowBatch>
      implements StreamExecNode<ArrowBatch> {
    SourceExecNode() {
      super(
          ExecNodeContext.newNodeId(),
          new ExecNodeContext("stream-exec-native-maxcompute-source_1"),
          ShortcutUtils.unwrapTableConfig(StreamPhysicalNativeMaxComputeSource.this),
          List.of(),
          FlinkTypeFactory$.MODULE$.toLogicalRowType(output),
          getRelDetailedDescription());
    }

    @Override
    protected Transformation<ArrowBatch> translateToPlanInternal(
        PlannerBase planner, ExecNodeConfig config) {
      return source.addTo(planner.getExecEnv(), "NativeMaxComputeSource");
    }
  }
}
