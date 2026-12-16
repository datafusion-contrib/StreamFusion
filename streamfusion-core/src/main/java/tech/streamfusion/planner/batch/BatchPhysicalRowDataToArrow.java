package tech.streamfusion.planner.batch;

import java.util.List;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.common.CommonRowDataToArrowExecNode;
import tech.streamfusion.planner.common.NativePlanDetails;

final class BatchPhysicalRowDataToArrow extends BatchPhysicalNativeSingleRel
    implements ColumnarOutput {
  private final int[] byteStrings;
  private final boolean stringCaches;
  private final boolean preserveCollections;
  private final boolean dropAllColumns;

  BatchPhysicalRowDataToArrow(RelNode input) {
    this(input, input, new int[0], false, false, false);
  }

  BatchPhysicalRowDataToArrow(
      RelNode input, int[] byteStrings, boolean stringCaches, boolean preserveCollections,
      boolean dropAllColumns) {
    this(input, input, byteStrings, stringCaches, preserveCollections, dropAllColumns);
  }

  private BatchPhysicalRowDataToArrow(
      RelNode original,
      RelNode input,
      int[] byteStrings,
      boolean stringCaches,
      boolean preserveCollections,
      boolean dropAllColumns) {
    super(original, input, NativePlanDetails.EMPTY);
    this.byteStrings = byteStrings.clone();
    this.stringCaches = stringCaches;
    this.preserveCollections = preserveCollections;
    this.dropAllColumns = dropAllColumns;
  }

  boolean hasByteStrings() {
    return byteStrings.length != 0;
  }

  boolean needsRowSource() {
    return byteStrings.length != 0 || stringCaches || preserveCollections || dropAllColumns;
  }

  @Override
  protected RelDataType deriveRowType() {
    return dropAllColumns ? getCluster().getTypeFactory().builder().build() : super.deriveRowType();
  }

  @Override
  public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
    var copy =
        new BatchPhysicalRowDataToArrow(
            this, inputs.get(0), byteStrings, stringCaches, preserveCollections, dropAllColumns);
    copy.traitSet = traits;
    return copy;
  }

  @Override
  public ExecNode<?> translateToExecNode() {
    var config = ShortcutUtils.unwrapTableConfig(this);
    RowType source =
        dropAllColumns ? FlinkTypeFactory.toLogicalRowType(getInput().getRowType()) : null;
    var transpose =
        new CommonRowDataToArrowExecNode(
                config,
                inputProperty(InputProperty.DamBehavior.PIPELINED),
                FlinkTypeFactory.toLogicalRowType(getRowType()),
                getRelDetailedDescription(),
                false,
                source,
                preserveCollections,
                8192,
                false,
                stringCaches)
            .withByteStringColumns(byteStrings);
    return new BatchNativeExecNode<>(config, transpose);
  }
}
