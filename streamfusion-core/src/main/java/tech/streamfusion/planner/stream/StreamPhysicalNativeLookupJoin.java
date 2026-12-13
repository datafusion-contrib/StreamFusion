package tech.streamfusion.planner.stream;

import java.util.List;
import javax.annotation.Nullable;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexProgram;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.utils.LookupJoinUtil;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import tech.streamfusion.compat.FlinkLookupCompat;
import tech.streamfusion.compat.LookupAsyncOptions;
import tech.streamfusion.compat.LookupKeys;
import tech.streamfusion.planner.ColumnarInput;
import tech.streamfusion.planner.ColumnarOutput;

/**
 * Physical node standing in for a processing-time lookup join the native operator runs. Columnar on
 * its single (probe) input and on its output ({@link ColumnarInput} / {@link ColumnarOutput}); the
 * dimension table is not an input but a lookup the operator performs per row through Flink's own
 * generated join runner (key building, pre-filter, dimension-side calc, residual condition). Keeping
 * this operator inside the island lets the probe-side Calc/source stay native rather than the whole
 * query falling back to a rowwise plan around the lookup.
 */
public class StreamPhysicalNativeLookupJoin extends StreamPhysicalNativeSingleRel
    implements ColumnarInput, ColumnarOutput {

  private final RelOptTable temporalTable;
  private final LookupKeys lookupKeys;
  private final @Nullable RexProgram calcOnTemporalTable;
  private final @Nullable RexNode preFilterCondition;
  private final @Nullable RexNode remainingJoinCondition;
  private final boolean leftOuterJoin;
  private final @Nullable LookupAsyncOptions asyncOptions;
  private final @Nullable LookupJoinUtil.RetryLookupOptions retryOptions;
  private final boolean preferCustomShuffle;
  private final ChangelogMode inputChangelogMode;

  public StreamPhysicalNativeLookupJoin(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      RelNode input,
      RelDataType outputRowType,
      RelOptTable temporalTable,
      LookupKeys lookupKeys,
      @Nullable RexProgram calcOnTemporalTable,
      @Nullable RexNode preFilterCondition,
      @Nullable RexNode remainingJoinCondition,
      boolean leftOuterJoin,
      @Nullable LookupAsyncOptions asyncOptions,
      @Nullable LookupJoinUtil.RetryLookupOptions retryOptions,
      boolean preferCustomShuffle,
      ChangelogMode inputChangelogMode) {
    super(cluster, traitSet, input, outputRowType);
    this.temporalTable = temporalTable;
    this.lookupKeys = lookupKeys;
    this.calcOnTemporalTable = calcOnTemporalTable;
    this.preFilterCondition = preFilterCondition;
    this.remainingJoinCondition = remainingJoinCondition;
    this.leftOuterJoin = leftOuterJoin;
    this.asyncOptions = asyncOptions;
    this.retryOptions = retryOptions;
    this.preferCustomShuffle = preferCustomShuffle;
    this.inputChangelogMode = inputChangelogMode;
  }

  @Override
  public boolean requireWatermark() {
    return false;
  }

  @Override
  public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
    return new StreamPhysicalNativeLookupJoin(
        getCluster(),
        traitSet,
        inputs.get(0),
        outputRowType,
        temporalTable,
        lookupKeys,
        calcOnTemporalTable,
        preFilterCondition,
        remainingJoinCondition,
        leftOuterJoin,
        asyncOptions,
        retryOptions,
        preferCustomShuffle,
        inputChangelogMode);
  }

  @Override
  public org.apache.calcite.rel.RelWriter explainTerms(org.apache.calcite.rel.RelWriter writer) {
    var result = super.explainTerms(writer);
    var table =
        temporalTable.unwrap(org.apache.flink.table.planner.plan.schema.TableSourceTable.class);
    if (table != null) result.item("lookupSource", table.tableSource().asSummaryString());
    return result;
  }

  @Override
  public ExecNode<?> translateToExecNode() {
    // Split the dimension-side calc into its projection and filter, exactly as Flink's own physical
    // node does when handing off to its exec node.
    List<RexNode> projectionOnTemporalTable = null;
    RexNode filterOnTemporalTable = null;
    if (calcOnTemporalTable != null) {
      var expanded = FlinkLookupCompat.expandCalc(calcOnTemporalTable);
      projectionOnTemporalTable = expanded.projection();
      filterOnTemporalTable = expanded.filter();
    }
    return new NativeLookupJoinExecNode(
        ShortcutUtils.unwrapTableConfig(this),
        InputProperty.DEFAULT,
        FlinkTypeFactory$.MODULE$.toLogicalRowType(getRowType()),
        getRelDetailedDescription(),
        temporalTable,
        FlinkTypeFactory$.MODULE$.toLogicalRowType(getInput().getRowType()),
        lookupKeys,
        projectionOnTemporalTable,
        filterOnTemporalTable,
        preFilterCondition,
        remainingJoinCondition,
        leftOuterJoin,
        asyncOptions,
        retryOptions,
        preferCustomShuffle,
        inputChangelogMode);
  }
}
