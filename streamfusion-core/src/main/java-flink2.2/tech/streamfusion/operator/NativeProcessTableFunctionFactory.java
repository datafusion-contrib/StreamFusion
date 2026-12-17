package tech.streamfusion.operator;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.streaming.api.operators.AbstractInput;
import org.apache.flink.streaming.api.operators.AbstractStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.Input;
import org.apache.flink.streaming.api.operators.MultipleInputStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.generated.GeneratedHashFunction;
import org.apache.flink.table.runtime.generated.GeneratedProcessTableRunner;
import org.apache.flink.table.runtime.generated.GeneratedRecordEqualiser;
import org.apache.flink.table.runtime.generated.HashFunction;
import org.apache.flink.table.runtime.generated.RecordEqualiser;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.process.AbstractProcessTableOperator;
import org.apache.flink.table.runtime.operators.process.RuntimeChangelogMode;
import org.apache.flink.table.runtime.operators.process.RuntimeStateInfo;
import org.apache.flink.table.runtime.operators.process.RuntimeTableSemantics;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.ArrowWriter;
import tech.streamfusion.compat.FlinkOutput;
import tech.streamfusion.shuffle.NativeShuffleDecompression;
import tech.streamfusion.udf.ArrowProcessTableFunction;

/** Keeps Flink's process-table runtime on the task thread with Arrow input and output. */
public final class NativeProcessTableFunctionFactory
    extends AbstractStreamOperatorFactory<ArrowBatch> {
  private static final long serialVersionUID = -6892845490137738949L;

  private final List<RuntimeTableSemantics> tables;
  private final List<RuntimeStateInfo> states;
  private final GeneratedProcessTableRunner runner;
  private final GeneratedHashFunction[] stateHashes;
  private final GeneratedRecordEqualiser[] stateEqualisers;
  private final RuntimeChangelogMode outputMode;
  private final List<RowType> inputTypes;
  private final RowType outputType;
  private final List<RowDataKeySelector> keySelectors;
  private final int batchRows;
  private final ArrowProcessTableFunction batchFunction;

  public NativeProcessTableFunctionFactory(
      List<RuntimeTableSemantics> tables,
      List<RuntimeStateInfo> states,
      GeneratedProcessTableRunner runner,
      GeneratedHashFunction[] stateHashes,
      GeneratedRecordEqualiser[] stateEqualisers,
      RuntimeChangelogMode outputMode,
      List<RowType> inputTypes,
      RowType outputType,
      List<RowDataKeySelector> keySelectors,
      int batchRows,
      boolean batchEnabled) {
    this.tables = tables;
    this.states = states;
    this.runner = runner;
    this.stateHashes = stateHashes;
    this.stateEqualisers = stateEqualisers;
    this.outputMode = outputMode;
    this.inputTypes = inputTypes;
    this.outputType = outputType;
    this.keySelectors = keySelectors;
    this.batchRows = batchRows;
    this.batchFunction =
        batchEnabled
            ? Arrays.stream(runner.getReferences())
                .filter(ArrowProcessTableFunction.class::isInstance)
                .map(ArrowProcessTableFunction.class::cast)
                .findFirst()
                .orElse(null)
            : null;
  }

  @Override
  @SuppressWarnings("unchecked")
  public <T extends StreamOperator<ArrowBatch>> T createStreamOperator(
      StreamOperatorParameters<ArrowBatch> parameters) {
    var collector = new BatchOutput(parameters.getOutput());
    var rowParameters =
        new StreamOperatorParameters<>(
            parameters.getContainingTask(),
            parameters.getStreamConfig(),
            collector,
            parameters::getProcessingTimeService,
            parameters.getOperatorEventDispatcher(),
            parameters.getMailboxExecutor());
    // The superclass emits RowData internally. BatchOutput is the only output it sees.
    return (T)
        (StreamOperator<?>)
            (keySelectors.isEmpty()
                ? new RowOperator(rowParameters, collector)
                : new SetOperator(rowParameters, collector));
  }

  @Override
  @SuppressWarnings("rawtypes")
  public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader loader) {
    return keySelectors.isEmpty() ? RowOperator.class : SetOperator.class;
  }

  private abstract class Operator extends AbstractProcessTableOperator {
    private final BatchOutput collector;
    private final StreamOperatorParameters<RowData> parameters;

    Operator(StreamOperatorParameters<RowData> parameters, BatchOutput collector) {
      super(
          parameters,
          tables,
          states,
          runner.newInstance(parameters.getContainingTask().getUserCodeClassLoader()),
          Arrays.stream(stateHashes)
              .map(
                  code -> code.newInstance(parameters.getContainingTask().getUserCodeClassLoader()))
              .toArray(HashFunction[]::new),
          Arrays.stream(stateEqualisers)
              .map(
                  code -> code.newInstance(parameters.getContainingTask().getUserCodeClassLoader()))
              .toArray(RecordEqualiser[]::new),
          outputMode);
      this.parameters = parameters;
      this.collector = collector;
    }

    @Override
    public void open() throws Exception {
      super.open();
      NativeShuffleDecompression.install(parameters.getContainingTask(), getMetricGroup());
      TaskOffHeapMemory.initialize(
          getRuntimeContext().getTaskManagerRuntimeInfo().getConfiguration());
      TaskOffHeapMemory.registerMetrics(getMetricGroup());
      collector.operator = this;
    }

    void processBatch(int input, ArrowBatch batch) throws Exception {
      try (var root = batch.root()) {
        var reader = ArrowConversion.createArrowReader(root, inputTypes.get(input));
        var kinds = (TinyIntVector) root.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
        int rows = root.getRowCount();
        if (batchFunction != null && rows > 0 && !tableSemantics.isEmpty()) {
          var evaluation =
              new ArrowBatchRowEvaluation(
                  rows, row -> evalRow(input, reader.read(row), kinds, row));
          try (evaluation) {
            batchFunction.evalBatch(
                input,
                List.copyOf(
                    root.getFieldVectors().subList(0, inputTypes.get(input).getFieldCount())),
                rows,
                evaluation);
            evaluation.finish();
          }
        } else {
          for (int row = 0; row < rows; row++) evalRow(input, reader.read(row), kinds, row);
        }
        collector.flush();
        ColumnarRecordMetrics.countIngested(getMetricGroup(), root.getRowCount());
      } finally {
        collector.discard();
      }
    }

    private void evalRow(int input, RowData value, TinyIntVector kinds, int row) throws Exception {
      value.setRowKind(kinds == null ? RowKind.INSERT : RowKind.fromByteValue(kinds.get(row)));
      if (!keySelectors.isEmpty()) setCurrentKey(keySelectors.get(input).getKey(value));
      if (!tableSemantics.isEmpty()) {
        processTableRunner.ingestTableEvent(input, value, tableSemantics.get(input).timeColumn());
      }
      processTableRunner.processEval();
    }

    @Override
    public void close() throws Exception {
      NativeResources.closeAll(collector::discard, super::close);
    }
  }

  private final class RowOperator extends Operator
      implements OneInputStreamOperator<ArrowBatch, RowData> {
    RowOperator(StreamOperatorParameters<RowData> parameters, BatchOutput collector) {
      super(parameters, collector);
    }

    @Override
    public void setKeyContextElement1(StreamRecord<?> record) {}

    @Override
    public void processElement(StreamRecord<ArrowBatch> record) throws Exception {
      processBatch(0, record.getValue());
    }

    @Override
    public void processWatermarkStatus(WatermarkStatus status) throws Exception {
      super.processWatermarkStatus(status, 1);
    }

    @Override
    public void processLatencyMarker(LatencyMarker marker) throws Exception {
      reportOrForwardLatencyMarker(marker);
    }
  }

  private final class SetOperator extends Operator implements MultipleInputStreamOperator<RowData> {
    SetOperator(StreamOperatorParameters<RowData> parameters, BatchOutput collector) {
      super(parameters, collector);
    }

    @Override
    @SuppressWarnings("rawtypes")
    public List<Input> getInputs() {
      return java.util.stream.IntStream.range(0, tableSemantics.size())
          .<Input>mapToObj(
              input ->
                  new AbstractInput<ArrowBatch, RowData>(this, input + 1) {
                    @Override
                    public void setKeyContextElement(StreamRecord record) {
                      // A columnar exchange may group multiple logical keys in a partition batch.
                    }

                    @Override
                    public void processElement(StreamRecord<ArrowBatch> record) throws Exception {
                      processBatch(input, record.getValue());
                    }
                  })
          .collect(Collectors.toList());
    }
  }

  private final class BatchOutput extends FlinkOutput<RowData> {
    private final Output<StreamRecord<ArrowBatch>> target;
    private Operator operator;
    private VectorSchemaRoot root;
    private ArrowWriter<RowData> writer;
    private TinyIntVector kinds;
    private int rows;

    BatchOutput(Output<StreamRecord<ArrowBatch>> target) {
      super(target);
      this.target = target;
    }

    @Override
    public void collect(StreamRecord<RowData> record) {
      if (root == null) {
        root =
            VectorSchemaRoot.create(
                ArrowConversion.toArrowSchema(outputType), NativeAllocator.SHARED);
        writer = ArrowConversion.createRowDataArrowWriter(root, outputType);
        kinds = new TinyIntVector(RowDataArrowConverter.ROW_KIND_COLUMN, NativeAllocator.SHARED);
        kinds.allocateNew(batchRows);
      }
      RowData row = record.getValue();
      writer.write(row);
      kinds.setSafe(rows++, row.getRowKind().toByteValue());
      if (rows == batchRows) flush();
    }

    @Override
    public void emitWatermark(Watermark watermark) {
      flush();
      super.emitWatermark(watermark);
    }

    void flush() {
      if (root == null) return;
      writer.finish();
      kinds.setValueCount(rows);
      var batch = RowDataArrowConverter.withExtraColumns(root, List.of(kinds), rows);
      clear();
      ColumnarRecordMetrics.emitOwned(target, operator.getMetricGroup(), batch);
    }

    void discard() {
      var remainingRoot = root;
      var remainingKinds = kinds;
      clear();
      NativeResources.closeAllUnchecked(remainingRoot, remainingKinds);
    }

    private void clear() {
      root = null;
      kinds = null;
      writer = null;
      rows = 0;
    }
  }
}
