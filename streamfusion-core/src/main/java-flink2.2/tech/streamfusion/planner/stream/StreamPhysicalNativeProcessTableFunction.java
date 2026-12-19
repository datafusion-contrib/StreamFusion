package tech.streamfusion.planner.stream;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.AbstractRelNode;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.RexTableArgCall;
import org.apache.flink.table.planner.codegen.CodeGeneratorContext;
import org.apache.flink.table.planner.codegen.EqualiserCodeGenerator;
import org.apache.flink.table.planner.codegen.HashCodeGenerator;
import org.apache.flink.table.planner.codegen.ProcessTableRunnerGenerator;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.SingleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecProcessTableFunction;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.planner.plan.nodes.exec.utils.TransformationMetadata;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalProcessTableFunction;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalRel;
import org.apache.flink.table.planner.plan.utils.ChangelogPlanUtils;
import org.apache.flink.table.planner.plan.utils.KeySelectorUtil;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.flink.table.runtime.generated.GeneratedHashFunction;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.process.RuntimeChangelogMode;
import org.apache.flink.table.runtime.operators.process.RuntimeStateInfo;
import org.apache.flink.table.runtime.operators.process.RuntimeTableSemantics;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.inference.StaticArgumentTrait;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import tech.streamfusion.configuration.NativeRuntimeOptions;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchRowKeySelector;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.NativeProcessTableFunctionFactory;
import tech.streamfusion.operator.NativeRustKeyedFunctionOperator;
import tech.streamfusion.planner.ColumnarInput;
import tech.streamfusion.planner.ColumnarOutput;
import tech.streamfusion.planner.FlinkKeyGroupUtils;
import tech.streamfusion.planner.JvmFunctionTypes;
import tech.streamfusion.planner.NativeConfig;
import tech.streamfusion.planner.RequiresRowKind;
import tech.streamfusion.udf.RustUdf;

final class StreamPhysicalNativeProcessTableFunction extends AbstractRelNode
    implements StreamPhysicalRel, ColumnarInput, ColumnarOutput, RequiresRowKind {
  private final StreamPhysicalProcessTableFunction original;
  private List<RelNode> inputs;

  private StreamPhysicalNativeProcessTableFunction(
      StreamPhysicalProcessTableFunction original, RelTraitSet traits, List<RelNode> inputs) {
    super(original.getCluster(), traits);
    this.original = original;
    this.inputs = List.copyOf(inputs);
  }

  static String unsupportedReason(StreamPhysicalProcessTableFunction function) {
    return JvmFunctionTypes.scalarRow(function.getRowType())
            && function.getInputs().stream()
                .allMatch(input -> JvmFunctionTypes.scalarRow(input.getRowType()))
        ? null
        : "process table function: input and output must have supported JVM scalar fields";
  }

  static RelNode substitute(StreamPhysicalProcessTableFunction function, PlanContext context) {
    var original = (StreamPhysicalProcessTableFunction) context.originalNode(function);
    var inputs = new ArrayList<>(function.getInputs());
    var arguments = StreamPhysicalProcessTableFunction.getProvidedInputArgs(original.getCall());
    for (var argument : arguments) {
      if (argument.e.is(StaticArgumentTrait.SET_SEMANTIC_TABLE)) {
        var table = (RexTableArgCall) original.getCall().getOperands().get(argument.i);
        int input = table.getInputIndex();
        int[] keys = table.getPartitionKeys();
        inputs.set(input, context.columnarInput(inputs.get(input), keys, keys.length == 0, true));
      }
    }
    return new StreamPhysicalNativeProcessTableFunction(original, function.getTraitSet(), inputs);
  }

  @Override
  public List<RelNode> getInputs() {
    return inputs;
  }

  @Override
  public void replaceInput(int index, RelNode input) {
    var replaced = new ArrayList<>(inputs);
    replaced.set(index, input);
    inputs = List.copyOf(replaced);
    recomputeDigest();
  }

  @Override
  public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
    return new StreamPhysicalNativeProcessTableFunction(original, traits, inputs);
  }

  @Override
  protected RelDataType deriveRowType() {
    return original.getRowType();
  }

  @Override
  public boolean requireWatermark() {
    return original.requireWatermark();
  }

  @Override
  public boolean requiresRowKind() {
    return original.getInputs().stream()
        .anyMatch(input -> !ChangelogPlanUtils.isInsertOnly((StreamPhysicalRel) input));
  }

  @Override
  public RelWriter explainTerms(RelWriter writer) {
    for (int input = 0; input < inputs.size(); input++) {
      writer.input("input#" + input, inputs.get(input));
    }
    return writer
        .item("invocation", original.getCall())
        .item("select", getRowType().getFieldNames());
  }

  @Override
  public ExecNode<?> translateToExecNode() {
    // The stock translation validates time attributes and resolves the function UID.
    var stock = (StreamExecProcessTableFunction) original.translateToExecNode();
    var inputModes =
        original.getInputs().stream()
            .map(input -> changelog((StreamPhysicalRel) input))
            .collect(Collectors.toList());
    return new RuntimeNode(
        ShortcutUtils.unwrapTableConfig(this),
        (RowType) stock.getOutputType(),
        getRelDetailedDescription(),
        stock.getUid(),
        original.getCall(),
        inputModes,
        changelog(original),
        inputs.stream()
            .map(input -> FlinkTypeFactory.toLogicalRowType(input.getRowType()))
            .collect(Collectors.toList()));
  }

  private static ChangelogMode changelog(StreamPhysicalRel node) {
    return ChangelogPlanUtils.getChangelogMode(node).get();
  }

  static final class RuntimeNode extends ExecNodeBase<ArrowBatch>
      implements StreamExecNode<ArrowBatch>, SingleTransformationTranslator<ArrowBatch> {
    private final String uid;
    private final RexCall invocation;
    private final List<ChangelogMode> inputModes;
    private final ChangelogMode outputMode;
    private final List<RowType> inputTypes;
    private int stateMaxParallelism;

    RuntimeNode(
        ReadableConfig config,
        RowType outputType,
        String description,
        String uid,
        RexCall invocation,
        List<ChangelogMode> inputModes,
        ChangelogMode outputMode,
        List<RowType> inputTypes) {
      super(
          ExecNodeContext.newNodeId(),
          new ExecNodeContext("stream-exec-native-process-table-function_1"),
          config,
          Collections.nCopies(inputTypes.size(), InputProperty.DEFAULT),
          outputType,
          description);
      this.uid = uid;
      this.invocation = invocation;
      this.inputModes = inputModes;
      this.outputMode = outputMode;
      this.inputTypes = inputTypes;
    }

    RuntimeNode withStateMaxParallelism(int maximum) {
      stateMaxParallelism = maximum;
      return this;
    }

    private static boolean millisecondTime(org.apache.flink.table.types.logical.LogicalType type) {
      if (type instanceof TimestampType) return ((TimestampType) type).getPrecision() == 3;
      return type instanceof LocalZonedTimestampType
          && ((LocalZonedTimestampType) type).getPrecision() == 3;
    }

    @Override
    protected String getSimplifiedName() {
      return "NativeProcessTableFunctionExecNode";
    }

    @Override
    @SuppressWarnings("unchecked")
    protected Transformation<ArrowBatch> translateToPlanInternal(
        PlannerBase planner, ExecNodeConfig config) {
      var inputs =
          getInputEdges().stream()
              .map(edge -> (Transformation<ArrowBatch>) edge.translateToPlan(planner))
              .collect(Collectors.toList());
      var loader = planner.getFlinkContext().getClassLoader();
      var context = new CodeGeneratorContext(config, loader);
      var timeColumns = StreamPhysicalProcessTableFunction.toInputTimeColumns(invocation);
      var tables =
          StreamPhysicalProcessTableFunction.getProvidedInputArgs(invocation).stream()
              .map(
                  argument -> {
                    var table = (RexTableArgCall) invocation.getOperands().get(argument.i);
                    int input = table.getInputIndex();
                    return new RuntimeTableSemantics(
                        argument.e.getName(),
                        input,
                        argument
                            .e
                            .getDataType()
                            .orElseGet(() -> DataTypes.of(inputTypes.get(input))),
                        table.getPartitionKeys(),
                        RuntimeChangelogMode.serialize(inputModes.get(input)),
                        argument.e.is(StaticArgumentTrait.PASS_COLUMNS_THROUGH),
                        argument.e.is(StaticArgumentTrait.SET_SEMANTIC_TABLE),
                        timeColumns.get(input));
                  })
              .collect(Collectors.toList());
      var generated =
          ProcessTableRunnerGenerator.generate(
              context,
              StreamPhysicalProcessTableFunction.toUdfCall(invocation),
              timeColumns,
              inputModes,
              outputMode);
      var states =
          generated.stateInfos().entrySet().stream()
              .map(
                  state -> {
                    var info = state.getValue();
                    long retention = config.getStateRetentionTime();
                    long ttl =
                        info.getTimeToLive()
                            .map(java.time.Duration::toMillis)
                            .orElse(retention == 0 ? Long.MAX_VALUE : retention);
                    return new RuntimeStateInfo(state.getKey(), info.getDataType(), ttl);
                  })
              .collect(Collectors.toList());
      var hashes =
          states.stream()
              .map(
                  state ->
                      HashCodeGenerator.generateRowHash(
                          context,
                          state.getDataType().getLogicalType(),
                          "StateHashCode",
                          IntStream.range(0, state.getDataType().getChildren().size()).toArray()))
              .toArray(GeneratedHashFunction[]::new);
      var equalisers =
          states.stream()
              .map(
                  state ->
                      EqualiserCodeGenerator.generateRowEquals(
                          context, state.getDataType().getLogicalType(), "StateEquals"))
              .toArray(GeneratedRecordEqualiser[]::new);
      List<RowDataKeySelector> selectors =
          tables.stream().anyMatch(RuntimeTableSemantics::hasSetSemantics)
              ? tables.stream()
                  .map(
                      table ->
                          KeySelectorUtil.getRowDataSelector(
                              loader,
                              table.partitionByColumns(),
                              InternalTypeInfo.of(inputTypes.get(table.getInputIndex()))))
                  .collect(Collectors.toList())
              : List.of();
      var metadata =
          uid == null
              ? createTransformationMeta(
                  StreamExecProcessTableFunction.PROCESS_TRANSFORMATION, config)
              : new TransformationMetadata(
                  uid, createTransformationName(config), createTransformationDescription(config));
      int parallelism = inputs.get(0).getParallelism();
      if (inputs.size() == 1
          && tables.size() == 1
          && uid != null
          && inputModes.get(0).equals(ChangelogMode.insertOnly())
          && outputMode.equals(ChangelogMode.insertOnly())
          && states.stream().allMatch(state -> state.getTimeToLive() == Long.MAX_VALUE)) {
        var table = tables.get(0);
        var call = StreamPhysicalProcessTableFunction.toUdfCall(invocation);
        int time = timeColumns.get(0);
        var inputType = inputTypes.get(0);
        if (table.hasSetSemantics()
            && !table.passColumnsThrough()
            && java.util.Arrays.equals(table.partitionByColumns(), new int[] {0})
            && call.getOperands().size() == 1
            && call.getOperands().get(0) instanceof RexTableArgCall
            && ((RexTableArgCall) call.getOperands().get(0)).getOrderKeys().length == 0
            && call.getOperator() instanceof BridgingSqlFunction
            && inputType.getFieldCount() == (time < 0 ? 2 : 3)
            && (time < 0 || time == 2 && millisecondTime(inputType.getTypeAt(time)))) {
          var output = (RowType) getOutputType();
          if (output.getFieldCount() == (time < 0 ? 2 : 3)
              && (time < 0 || millisecondTime(output.getTypeAt(2)))) {
            String rustId =
                RustUdf.binding(
                    ((BridgingSqlFunction) call.getOperator()).getDefinition(),
                    RustUdf.Kind.PROCESS_TABLE,
                    inputType.getChildren(),
                    List.of(output.getTypeAt(1)));
            if (rustId != null) {
              int maximum =
                  stateMaxParallelism > 0
                      ? stateMaxParallelism
                      : FlinkKeyGroupUtils.maxParallelism(planner.getExecEnv(), parallelism);
              var operator =
                  new NativeRustKeyedFunctionOperator(
                      rustId, RustUdf.Kind.PROCESS_TABLE, output, 0, 1, time, false, maximum);
              var rustMetadata =
                  new TransformationMetadata(
                      "rust-" + uid,
                      createTransformationName(config),
                      createTransformationDescription(config));
              var result =
                  ExecNodeUtil.createOneInputTransformation(
                      inputs.get(0),
                      rustMetadata,
                      operator,
                      ArrowBatchTypeInformation.INSTANCE,
                      parallelism,
                      false);
              FlinkKeyGroupUtils.applyColumnarKeying(result, maximum);
              return result;
            }
          }
        }
      }
      var factory =
          new NativeProcessTableFunctionFactory(
              tables,
              states,
              generated.runner(),
              hashes,
              equalisers,
              RuntimeChangelogMode.serialize(outputMode),
              inputTypes,
              (RowType) getOutputType(),
              selectors,
              NativeConfig.transposeBatchRows(config),
              config.get(NativeRuntimeOptions.BATCH_UDFS));
      if (selectors.isEmpty()) {
        return ExecNodeUtil.createOneInputTransformation(
            inputs.get(0),
            metadata,
            factory,
            ArrowBatchTypeInformation.INSTANCE,
            parallelism,
            false);
      }
      var batchSelectors =
          IntStream.range(0, selectors.size())
              .<KeySelector<ArrowBatch, RowData>>mapToObj(
                  input ->
                      new ArrowBatchRowKeySelector(inputTypes.get(input), selectors.get(input)))
              .collect(Collectors.toList());
      var result =
          ExecNodeUtil.createKeyedMultiInputTransformation(
              inputs,
              batchSelectors,
              selectors.get(0).getProducedType(),
              metadata,
              factory,
              ArrowBatchTypeInformation.INSTANCE,
              parallelism,
              false);
      result.setChainingStrategy(ChainingStrategy.HEAD_WITH_SOURCES);
      result.setMaxParallelism(
          stateMaxParallelism > 0
              ? stateMaxParallelism
              : tables.stream().anyMatch(table -> table.partitionByColumns().length == 0)
                  ? 1
                  : FlinkKeyGroupUtils.maxParallelism(planner.getExecEnv(), parallelism));
      return result;
    }
  }
}
