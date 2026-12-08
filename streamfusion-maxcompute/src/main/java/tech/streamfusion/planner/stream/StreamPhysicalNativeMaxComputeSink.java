package tech.streamfusion.planner.stream;

import java.util.List;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.planner.ColumnarInput;

public final class StreamPhysicalNativeMaxComputeSink extends StreamPhysicalNativeSingleRel
    implements ColumnarInput {
  private final MaxComputeSinkPlan sink;

  StreamPhysicalNativeMaxComputeSink(
      RelOptCluster cluster,
      RelTraitSet traits,
      RelNode input,
      RelDataType output,
      MaxComputeSinkPlan sink) {
    super(cluster, traits, input, output);
    this.sink = sink;
  }

  @Override
  public RelWriter explainTerms(RelWriter writer) {
    return super.explainTerms(writer)
        .itemIf("transport", "Tunnel", sink.usesTunnel())
        .itemIf("transport", "Checkpointed Storage", sink.usesCheckpointedStorage())
        .itemIf("sharedSessions", true, sink.usesSharedSessions())
        .itemIf("fileCached", true, sink.fileCached())
        .itemIf("enforceLength", "TRIM_PAD", sink.enforcesLength())
        .itemIf("upsertMaterialize", true, sink.materializes());
  }

  @Override
  public boolean acceptsCollectionRepresentation() {
    return true;
  }

  @Override
  public boolean requireWatermark() {
    return false;
  }

  @Override
  public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
    return new StreamPhysicalNativeMaxComputeSink(
        getCluster(), traits, inputs.get(0), outputRowType, sink);
  }

  @Override
  public ExecNode<?> translateToExecNode() {
    return new SinkExecNode();
  }

  private final class SinkExecNode extends ExecNodeBase<Object> implements StreamExecNode<Object> {
    SinkExecNode() {
      super(
          ExecNodeContext.newNodeId(),
          new ExecNodeContext("stream-exec-native-maxcompute-sink_1"),
          ShortcutUtils.unwrapTableConfig(StreamPhysicalNativeMaxComputeSink.this),
          List.of(InputProperty.DEFAULT),
          sink.type,
          getRelDetailedDescription());
    }

    @Override
    @SuppressWarnings("unchecked")
    protected Transformation<Object> translateToPlanInternal(
        PlannerBase planner, ExecNodeConfig config) {
      var input = (Transformation<ArrowBatch>) getInputEdges().get(0).translateToPlan(planner);
      return (Transformation<Object>) sink.translate(planner, input, getDescription(), config);
    }
  }
}
