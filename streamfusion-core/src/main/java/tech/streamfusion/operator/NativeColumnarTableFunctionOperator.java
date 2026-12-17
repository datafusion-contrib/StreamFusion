package tech.streamfusion.operator;

import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.runtime.generated.GeneratedClass;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.ArrowWriter;
import tech.streamfusion.arrow.ByteStringTransport;
import tech.streamfusion.compat.FlinkOutput;
import tech.streamfusion.compat.FlinkStreamOperator;
import tech.streamfusion.udf.ArrowTableFunction;

/**
 * Borrows Arrow inputs for synchronous JVM evaluation and writes every emitted value immediately.
 */
public class NativeColumnarTableFunctionOperator extends FlinkStreamOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private static final long serialVersionUID = 3389324191172110051L;

  private final RowType inputType;
  private final RowType outputType;
  private final GeneratedClass<? extends StreamOperator<RowData>> generated;
  private final int batchRows;
  private TableFunction<?> batchFunction;
  private RowType batchResultType;
  private int[] batchArguments;
  private boolean batchLeft;
  private transient boolean vectorized;
  private final int[] projection;
  private final boolean preserveCollections;
  private final int[] inputMapping;
  private final org.apache.flink.table.runtime.generated.GeneratedProjection generatedProjection;
  private transient org.apache.flink.table.runtime.generated.Projection<RowData, ? extends RowData>
      rowProjection;
  private transient org.apache.flink.table.data.utils.ProjectedRowData inputProjector;
  private transient org.apache.flink.table.data.utils.ProjectedRowData projected;
  private transient org.apache.arrow.vector.types.pojo.Schema outputSchema;
  private transient OneInputStreamOperator<RowData, RowData> evaluator;
  private transient StreamRecord<RowData> inputRecord;
  private transient VectorSchemaRoot result;
  private transient ArrowWriter<RowData> writer;
  private transient TinyIntVector resultKinds;
  private transient int count;
  private transient tech.streamfusion.arrow.StringCacheColumns.Writer caches;

  public NativeColumnarTableFunctionOperator(
      RowType inputType,
      RowType outputType,
      GeneratedClass<? extends StreamOperator<RowData>> generated,
      int[] projection,
      int batchRows) {
    this(inputType, outputType, generated, projection, batchRows, false);
  }

  public NativeColumnarTableFunctionOperator(
      RowType inputType,
      RowType outputType,
      GeneratedClass<? extends StreamOperator<RowData>> generated,
      int[] projection,
      int batchRows,
      boolean preserveCollections) {
    this(inputType, outputType, generated, projection, batchRows, preserveCollections, null);
  }

  public NativeColumnarTableFunctionOperator(
      RowType inputType,
      RowType outputType,
      GeneratedClass<? extends StreamOperator<RowData>> generated,
      int[] projection,
      int batchRows,
      boolean preserveCollections,
      int[] inputMapping) {
    this(
        inputType,
        outputType,
        generated,
        projection,
        batchRows,
        preserveCollections,
        inputMapping,
        null);
  }

  public NativeColumnarTableFunctionOperator(
      RowType inputType,
      RowType outputType,
      GeneratedClass<? extends StreamOperator<RowData>> generated,
      int[] projection,
      int batchRows,
      boolean preserveCollections,
      int[] inputMapping,
      org.apache.flink.table.runtime.generated.GeneratedProjection generatedProjection) {
    this.generatedProjection = generatedProjection;
    this.inputMapping = inputMapping;
    this.preserveCollections = preserveCollections;
    this.inputType = inputType;
    this.outputType = outputType;
    this.generated = generated;
    this.batchRows = batchRows;
    this.projection = projection;
  }

  public NativeColumnarTableFunctionOperator withArrowEvaluation(
      TableFunction<?> function, RowType resultType, int[] arguments, boolean left) {
    batchFunction = function;
    batchResultType = resultType;
    batchArguments = arguments;
    batchLeft = left;
    return this;
  }

  protected boolean preservesInternalStrings() {
    return false;
  }

  @Override
  @SuppressWarnings("unchecked")
  public void open() throws Exception {
    super.open();
    NativeAllocator.initializeFor(this);
    inputRecord = new StreamRecord<>(null);
    inputProjector =
        inputMapping == null
            ? null
            : org.apache.flink.table.data.utils.ProjectedRowData.from(inputMapping);
    outputSchema = runtimeOptions().arrowSchema(outputType, preserveCollections);
    if (preserveCollections)
      outputSchema = tech.streamfusion.arrow.NestedRepresentation.withBinaryRows(outputSchema);
    if (preservesInternalStrings()) outputSchema = ByteStringTransport.resultSchema(outputSchema);
    projected = org.apache.flink.table.data.utils.ProjectedRowData.from(projection);
    rowProjection =
        generatedProjection == null
            ? null
            : generatedProjection.newInstance(getUserCodeClassloader());
    if (batchFunction != null) {
      batchFunction.open(new FunctionContext(getRuntimeContext()));
      vectorized = true;
      return;
    }
    var collector =
        new FlinkOutput<RowData>(output) {
          @Override
          public void collect(StreamRecord<RowData> record) {
            appendProjected(record.getValue());
          }
        };
    evaluator =
        (OneInputStreamOperator<RowData, RowData>)
            generated.newInstance(
                getUserCodeClassloader(),
                generated.getReferences(),
                getContainingTask(),
                getOperatorConfig(),
                collector,
                getProcessingTimeService());
    evaluator.open();
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> element) throws Exception {
    ColumnarRecordMetrics.countIngested(getMetricGroup(), element.getValue().rowCount());
    try (var input = element.getValue().root()) {
      var reader = ArrowConversion.createArrowReader(input, inputType);
      var kinds = (TinyIntVector) input.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
      if (vectorized) {
        evaluateBatch(input, reader, kinds);
        flush();
        return;
      }
      for (int index = 0; index < input.getRowCount(); index++) {
        var row = reader.read(index);
        row.setRowKind(kinds == null ? RowKind.INSERT : RowKind.fromByteValue(kinds.get(index)));
        evaluator.processElement(
            inputRecord.replace(inputProjector == null ? row : inputProjector.replaceRow(row)));
      }
      flush();
    } finally {
      discard();
    }
  }

  private void evaluateBatch(
      VectorSchemaRoot input, tech.streamfusion.arrow.ArrowReader inputRows, TinyIntVector kinds)
      throws Exception {
    List<FieldVector> arguments = new ArrayList<>(batchArguments.length);
    for (int argument : batchArguments) arguments.add(input.getVector(argument));
    int inputs = input.getRowCount();
    try (var values =
            VectorSchemaRoot.create(
                runtimeOptions().arrowSchema(batchResultType), NativeAllocator.SHARED);
        var parents = new IntVector("parent", NativeAllocator.SHARED)) {
      for (FieldVector field : values.getFieldVectors()) field.setInitialCapacity(inputs);
      values.allocateNew();
      parents.allocateNew(inputs);
      int outputs =
          ((ArrowTableFunction) batchFunction)
              .evalBatch(
                  List.copyOf(arguments), inputs, List.copyOf(values.getFieldVectors()), parents);
      if (outputs < 0) throw new IllegalArgumentException("Negative table function result count");
      values.setRowCount(outputs);
      parents.setValueCount(outputs);
      int previous = -1;
      for (int output = 0; output < outputs; output++) {
        if (parents.isNull(output)
            || parents.get(output) < previous
            || parents.get(output) < 0
            || parents.get(output) >= inputs) {
          throw new IllegalArgumentException(
              "Table function result has an invalid parent row index");
        }
        previous = parents.get(output);
      }
      var valueRows = ArrowConversion.createArrowReader(values, batchResultType);
      var empty = new GenericRowData(batchResultType.getFieldCount());
      var joined = new JoinedRowData();
      int output = 0;
      for (int index = 0; index < inputs; index++) {
        var left = inputRows.read(index);
        joined.setRowKind(kinds == null ? RowKind.INSERT : RowKind.fromByteValue(kinds.get(index)));
        int first = output;
        while (output < outputs && parents.get(output) == index) {
          appendProjected(joined.replace(left, valueRows.read(output++)));
        }
        if (batchLeft && output == first) appendProjected(joined.replace(left, empty));
      }
    }
  }

  private void appendProjected(RowData input) {
    if (rowProjection == null) append(projected.replaceRow(input));
    else {
      RowData row = rowProjection.apply(input);
      row.setRowKind(input.getRowKind());
      append(row);
    }
  }

  private void append(RowData row) {
    if (result == null) {
      result = VectorSchemaRoot.create(outputSchema, NativeAllocator.SHARED);
      writer = ArrowConversion.createRowDataArrowWriter(result, outputType);
      if (preserveCollections || preservesInternalStrings())
        caches =
            new tech.streamfusion.arrow.StringCacheColumns.Writer(
                outputType, NativeAllocator.SHARED);
      resultKinds =
          new TinyIntVector(RowDataArrowConverter.ROW_KIND_COLUMN, NativeAllocator.SHARED);
      resultKinds.allocateNew(batchRows);
    }
    if (caches != null) caches.write(row, count);
    writer.write(row);
    resultKinds.setSafe(count++, row.getRowKind().toByteValue());
    if (count == batchRows) flush();
  }

  private void flush() {
    if (result == null) return;
    writer.finish();
    resultKinds.setValueCount(count);
    var columns = new ArrayList<FieldVector>(result.getFieldVectors());
    columns.add(resultKinds);
    if (caches != null) columns.addAll(caches.finish(count));
    caches = null;
    var batch = new VectorSchemaRoot(columns);
    batch.setRowCount(count);
    result = null;
    resultKinds = null;
    writer = null;
    count = 0;
    ColumnarRecordMetrics.emitOwned(output, getMetricGroup(), batch);
  }

  private void discard() {
    var closingResult = result;
    var closingKinds = resultKinds;
    var closingCaches = caches;
    caches = null;
    result = null;
    resultKinds = null;
    writer = null;
    count = 0;
    NativeResources.closeAllUnchecked(closingResult, closingKinds, closingCaches);
  }

  @Override
  public void finish() throws Exception {
    if (evaluator != null) evaluator.finish();
    flush();
    super.finish();
  }

  @Override
  public void close() throws Exception {
    NativeResources.closeAll(
        () -> {
          if (vectorized) batchFunction.close();
          else if (evaluator != null) evaluator.close();
        },
        this::discard,
        super::close);
  }
}
