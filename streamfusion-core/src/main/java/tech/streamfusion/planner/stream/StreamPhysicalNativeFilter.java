package tech.streamfusion.planner.stream;

import java.util.BitSet;
import java.util.List;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Calc;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import tech.streamfusion.operator.NativeUdf;
import tech.streamfusion.planner.CollectionExpressionSemantics;
import tech.streamfusion.planner.ColumnarInput;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.ExpressionPlanning;
import tech.streamfusion.planner.common.EncodedExpression;
import tech.streamfusion.planner.common.NativePlanDetails;

/**
 * Physical node standing in for a pure filter the native operator runs. It keeps the replaced
 * node's output type (the input type — a filter does not rewrite columns) and traits, and carries
 * the encoded predicate expression the operator compiles and applies. Stateless, so it needs no
 * watermark.
 */
public class StreamPhysicalNativeFilter extends StreamPhysicalNativeSingleRel
    implements ColumnarInput, ColumnarOutput {

  private final int[] projection;
  private final int[] kinds;
  private final int[] payload;
  private final int[] childCounts;
  private final long[] longs;
  private final double[] doubles;
  private final String[] strings;
  private final NativeUdf.Binding udfBinding;
  private final Calc sourceCalc;

  StreamPhysicalNativeFilter(Calc calc, EncodedExpression condition) {
    this(
        calc.getCluster(),
        calc.getTraitSet(),
        calc.getInput(),
        calc.getRowType(),
        FilterCalcMatcher.projection(calc),
        condition.kinds(),
        condition.payload(),
        condition.childCounts(),
        condition.longs(),
        condition.doubles(),
        condition.strings(),
        condition.udfBinding(),
        NativePlanDetails.from(calc).withFunctions(condition),
        calc);
  }

  public StreamPhysicalNativeFilter(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      RelNode input,
      RelDataType outputRowType,
      int[] projection,
      int[] kinds,
      int[] payload,
      int[] childCounts,
      long[] longs,
      double[] doubles,
      String[] strings,
      NativeUdf.Binding udfBinding) {
    this(
        cluster,
        traitSet,
        input,
        outputRowType,
        projection,
        kinds,
        payload,
        childCounts,
        longs,
        doubles,
        strings,
        udfBinding,
        NativePlanDetails.EMPTY,
        null);
  }

  private StreamPhysicalNativeFilter(
      RelOptCluster cluster,
      RelTraitSet traitSet,
      RelNode input,
      RelDataType outputRowType,
      int[] projection,
      int[] kinds,
      int[] payload,
      int[] childCounts,
      long[] longs,
      double[] doubles,
      String[] strings,
      NativeUdf.Binding udfBinding,
      NativePlanDetails planDetails,
      Calc sourceCalc) {
    super(cluster, traitSet, input, outputRowType, planDetails);
    this.projection = projection;
    this.kinds = kinds;
    this.payload = payload;
    this.childCounts = childCounts;
    this.longs = longs;
    this.doubles = doubles;
    this.strings = strings;
    this.udfBinding = udfBinding;
    this.sourceCalc = sourceCalc;
  }

  RexProgram sourceProgram() {
    return sourceCalc == null ? null : sourceCalc.getProgram();
  }

  BitSet byteStringOutputs(BitSet input) {
    if (preservesCollections()
        || (udfBinding != null && !udfBinding.isEmpty())
        || !ByteStringInputs.supportsPredicate(
            0, kinds, payload, childCounts, longs, input, new BitSet()))
      return null;
    var output = new BitSet();
    for (int i = 0; i < projection.length; i++) {
      if (input.get(projection[i])) output.set(i);
    }
    return output;
  }

  BitSet representedPassthrough(BitSet input) {
    if (udfBinding != null && !udfBinding.isEmpty()
        || ByteStringInputs.readsRepresentedInput(0, kinds, payload, childCounts, input)) return null;
    var output = new BitSet();
    for (int i = 0; i < projection.length; i++) {
      if (input.get(projection[i])) output.set(i);
    }
    return output;
  }

  StreamPhysicalNativeCalc withAdaptiveText(
      RelNode input, BitSet byteStrings, boolean representedStrings, BitSet outputs,
      boolean exitsToRows) {
    if (sourceCalc == null || !input.getRowType().equals(sourceCalc.getProgram().getInputRowType()))
      return null;
    var encoded = CalcMatcher.encode(sourceCalc);
    return encoded == null ? null
        : new StreamPhysicalNativeCalc(sourceCalc, input, encoded)
            .withAdaptiveText(input, byteStrings, representedStrings, outputs, exitsToRows);
  }

  boolean hasStringPassthrough() {
    return getRowType().getFieldList().stream()
        .anyMatch(field -> SqlTypeFamily.CHARACTER.contains(field.getType()));
  }

  boolean preservesCollections() {
    return CollectionValueIdentity.scalarArrayProducer(getInput());
  }

  @Override
  public boolean carriesStringValues() {
    return CollectionExpressionSemantics.stringCarrierProducer(getInput());
  }

  @Override
  public boolean requireWatermark() {
    return false;
  }

  StreamPhysicalNativeFilter withProjection(RelTraitSet traits, RelDataType output, int[] columns) {
    int[] combined = java.util.Arrays.stream(columns).map(index -> projection[index]).toArray();
    RelNode input = getInput();
    int[] predicate = payload;
    if (input instanceof StreamPhysicalNativeUnnest) {
      boolean[] used = new boolean[input.getRowType().getFieldCount()];
      for (int column : combined) used[column] = true;
      for (int column : ExpressionPlanning.referencedInputs(kinds, payload)) used[column] = true;
      int[] kept =
          java.util.stream.IntStream.range(0, used.length).filter(index -> used[index]).toArray();
      if (kept.length < used.length) {
        int[] remap = new int[used.length];
        java.util.Arrays.fill(remap, -1);
        var type = getCluster().getTypeFactory().builder();
        for (int index = 0; index < kept.length; index++) {
          remap[kept[index]] = index;
          var field = input.getRowType().getFieldList().get(kept[index]);
          type.add(field.getName(), field.getType());
        }
        input =
            ((StreamPhysicalNativeUnnest) input)
                .withProjection(input.getTraitSet(), type.build(), kept);
        combined = java.util.Arrays.stream(combined).map(index -> remap[index]).toArray();
        predicate = ExpressionPlanning.remapInputPayload(kinds, payload, remap);
      }
    }
    return new StreamPhysicalNativeFilter(
        getCluster(),
        traits,
        input,
        output,
        combined,
        kinds,
        predicate,
        childCounts,
        longs,
        doubles,
        strings,
        udfBinding,
        planDetails.withProjection(input.getRowType(), output, combined),
        null);
  }

  @Override
  public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
    return new StreamPhysicalNativeFilter(
        getCluster(),
        traitSet,
        inputs.get(0),
        outputRowType,
        projection,
        kinds,
        payload,
        childCounts,
        longs,
        doubles,
        strings,
        udfBinding,
        planDetails,
        sourceCalc);
  }

  @Override
  public ExecNode<?> translateToExecNode() {
    return new NativeFilterExecNode(
        ShortcutUtils.unwrapTableConfig(this),
        InputProperty.DEFAULT,
        FlinkTypeFactory$.MODULE$.toLogicalRowType(getRowType()),
        getRelDetailedDescription(),
        projection,
        kinds,
        payload,
        childCounts,
        longs,
        doubles,
        strings,
        udfBinding);
  }
}
