package tech.streamfusion.planner.common;

import java.util.Collections;
import java.util.HashMap;
import java.util.stream.Collectors;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.SingleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.NestedRepresentation;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchTypeInformation;
import tech.streamfusion.operator.RowDataToArrowOperator;
import tech.streamfusion.operator.SynchronousArrowInput;
import tech.streamfusion.planner.NativeConfig;

/** Wraps the row→Arrow transpose operator into the plan, producing the columnar batch stream. */
public class CommonRowDataToArrowExecNode extends ExecNodeBase<ArrowBatch>
    implements SingleTransformationTranslator<ArrowBatch> {

  private static final String TRANSFORMATION = "row-to-arrow";

  private final int batchRows;

  private final RowType rowType;
  private final boolean carryRowKind;
  private final RowType sourceType;
  private final boolean preserveCollections;
  private final boolean jsonDocuments;
  private boolean preserveStringCaches;
  private byte[] arrowSchema;
  private boolean binaryRowKeys;
  private int[] binaryRowKeyColumns;
  private final java.util.BitSet byteStringColumns = new java.util.BitSet();
  private SourceConversion fileSource;

  public boolean acceptsNativeFileSource() {
    return sourceType == null && !carryRowKind && !preserveStringCaches && !binaryRowKeys;
  }

  public void allowNativeFileSource(SourceConversion group) {
    fileSource = group;
  }

  public boolean hasSourceConversion() {
    return fileSource != null;
  }

  /** A mode-specific source lowering may replace the ordinary row transpose. */
  @FunctionalInterface
  public interface SourceConversion {
    /** An independent reader is called with null and may still request the fallback by returning null. */
    default boolean requiresStockInput() {
      return true;
    }

    Transformation<ArrowBatch> translate(
        PlannerBase planner, Transformation<RowData> input, RowType output, int rows);
  }

  public CommonRowDataToArrowExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType rowType,
      String description,
      boolean carryRowKind,
      RowType sourceType) {
    this(tableConfig, inputProperty, rowType, description, carryRowKind, sourceType, false);
  }

  public CommonRowDataToArrowExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType rowType,
      String description,
      boolean carryRowKind,
      RowType sourceType,
      boolean preserveCollections) {
    this(
        tableConfig,
        inputProperty,
        rowType,
        description,
        carryRowKind,
        sourceType,
        preserveCollections,
        1024);
  }

  public CommonRowDataToArrowExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType rowType,
      String description,
      boolean carryRowKind,
      RowType sourceType,
      boolean preserveCollections,
      int preferredBatchRows) {
    this(
        tableConfig,
        inputProperty,
        rowType,
        description,
        carryRowKind,
        sourceType,
        preserveCollections,
        preferredBatchRows,
        false,
        false);
  }

  public CommonRowDataToArrowExecNode(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType rowType,
      String description,
      boolean carryRowKind,
      RowType sourceType,
      boolean preserveCollections,
      int preferredBatchRows,
      boolean jsonDocuments,
      boolean preserveStringCaches) {
    super(
        ExecNodeContext.newNodeId(),
        new ExecNodeContext("stream-exec-row-to-arrow_1"),
        tableConfig,
        Collections.singletonList(inputProperty),
        rowType,
        description);
    this.batchRows = NativeConfig.transposeBatchRows(tableConfig, preferredBatchRows);
    this.rowType = rowType;
    this.carryRowKind = carryRowKind;
    this.sourceType = sourceType;
    this.preserveCollections = preserveCollections;
    this.jsonDocuments = jsonDocuments;
    this.preserveStringCaches = preserveStringCaches;
  }

  private byte[] arrowSchema() {
    if (arrowSchema != null) return arrowSchema;
    var schema = ArrowConversion.toArrowInputSchema(rowType, preserveCollections);
    if (jsonDocuments) {
      var fields =
          schema.getFields().stream()
              .map(
                  field -> {
                    if (!NestedRepresentation.isString(field)) return field;
                    var metadata = new HashMap<>(field.getMetadata());
                    metadata.put(NestedRepresentation.JSON_DOCUMENT, "1");
                    return new Field(
                        field.getName(),
                        new FieldType(
                            field.isNullable(), field.getType(), field.getDictionary(), metadata),
                        field.getChildren());
                  })
              .collect(Collectors.toList());
      schema = new Schema(fields, schema.getCustomMetadata());
    }
    arrowSchema = schema.serializeAsMessage();
    return arrowSchema;
  }

  public void preserveStringCaches() {
    preserveStringCaches = true;
  }

  public CommonRowDataToArrowExecNode withBinaryRowKeys() {
    binaryRowKeys = true;
    binaryRowKeyColumns = null;
    return this;
  }

  public CommonRowDataToArrowExecNode withBinaryRowKeys(int[] columns) {
    binaryRowKeys = true;
    binaryRowKeyColumns = columns.clone();
    return this;
  }

  public CommonRowDataToArrowExecNode withByteStringColumns(int[] columns) {
    if (columns.length > 0) {
      var schema = Schema.deserializeMessage(java.nio.ByteBuffer.wrap(arrowSchema()));
      arrowSchema =
          tech.streamfusion.arrow.ByteStringTransport.inputSchema(schema, columns)
              .serializeAsMessage();
      for (int column : columns) byteStringColumns.set(column);
    }
    return this;
  }

  public static Schema binaryRowKeySchema(RowType type) {
    return ArrowConversion.toBinaryRowKeySchema(type);
  }

  @Override
  protected String getSimplifiedName() {
    return "RowDataToArrowExecNode";
  }

  @Override
  protected Transformation<ArrowBatch> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    Transformation<RowData> input = null;
    if (fileSource != null && acceptsNativeFileSource()) {
      if (fileSource.requiresStockInput()) input = stockInput(planner);
      var converted = fileSource.translate(planner, input, rowType, batchRows);
      if (converted != null) return converted;
    }
    return ordinaryTranspose(input == null ? stockInput(planner) : input, config);
  }

  @SuppressWarnings("unchecked")
  private Transformation<RowData> stockInput(PlannerBase planner) {
    return (Transformation<RowData>) getInputEdges().get(0).translateToPlan(planner);
  }

  byte[] inputSchema() {
    byte[] schema = arrowSchema();
    if (binaryRowKeys) {
      var binary = binaryRowKeyColumns == null
          ? binaryRowKeySchema(rowType)
          : ArrowConversion.toBinaryRowKeySchema(rowType, binaryRowKeyColumns);
      schema = tech.streamfusion.arrow.ByteStringTransport.inputSchema(
          binary, byteStringColumns.stream().toArray()).serializeAsMessage();
    }
    return schema;
  }

  private Transformation<ArrowBatch> ordinaryTranspose(
      Transformation<RowData> input, ExecNodeConfig config) {
    return ExecNodeUtil.createOneInputTransformation(
        SynchronousArrowInput.forTranspose(input, sourceType == null ? rowType : sourceType),
        createTransformationMeta(TRANSFORMATION, config),
        new RowDataToArrowOperator(
            rowType,
            batchRows,
            carryRowKind,
            sourceType,
            preserveStringCaches,
            inputSchema(),
            config.get(org.apache.flink.configuration.ExecutionOptions.RUNTIME_MODE)
                == org.apache.flink.api.common.RuntimeExecutionMode.BATCH),
        ArrowBatchTypeInformation.INSTANCE,
        input.getParallelism(),
        false);
  }
}
