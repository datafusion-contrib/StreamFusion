package tech.streamfusion.maxcompute;

import flink.connector.odps.com.aliyun.odps.table.write.BatchWriter;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.ForeignAllocation;
import org.apache.arrow.vector.BaseIntVector;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.odps.vectorized.writers.DecimalWriter;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.CharType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import tech.streamfusion.arrow.ByteStringTransport;
import tech.streamfusion.arrow.MapListRepresentation;
import tech.streamfusion.arrow.NestedRepresentation;
import tech.streamfusion.arrow.TimestampAccessor;
import tech.streamfusion.arrow.TimestampConversion;
import tech.streamfusion.operator.RowDataArrowConverter;

/** Retains vector buffers across the stock connector's shaded Arrow namespace. */
final class MaxComputeArrowBuffers {
  private MaxComputeArrowBuffers() {}

  @FunctionalInterface
  interface SliceConsumer {
    void accept(VectorSchemaRoot batch) throws IOException;
  }

  /** The caller owns the input. Each slice is valid for the duration of its write. */
  static void forEachSlice(VectorSchemaRoot source, int maxRows, SliceConsumer output)
      throws IOException {
    if (maxRows <= 0) throw new IllegalArgumentException("Arrow batch size must be positive");
    int rows = source.getRowCount();
    if (rows == 0) return;
    if (rows <= maxRows) {
      output.accept(source);
      return;
    }
    for (int offset = 0; offset < rows; ) {
      int length = Math.min(maxRows, rows - offset);
      try (var slice = source.slice(offset, length)) {
        output.accept(slice);
      }
      offset += length;
    }
  }

  static VectorSchemaRoot importBatch(
      flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot source,
      Schema layout,
      BufferAllocator allocator,
      Runnable retainReader,
      Runnable releaseReader)
      throws IOException {
    return new ImportPlan(layout, Set.of()).borrow(source, allocator, retainReader, releaseReader);
  }

  /** Validates a changed wire schema once, before borrowing any of its buffers. */
  static final class ImportPlan {
    private final Schema projection;
    private final Set<String> systemColumns;
    private final int[] positions;
    private flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema wireSchema;
    private Schema outputSchema;

    ImportPlan(Schema projection, Set<String> systemColumns) {
      this.projection = projection;
      this.systemColumns = Set.copyOf(systemColumns);
      positions = new int[projection.getFields().size()];
    }

    VectorSchemaRoot borrow(
        flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot source,
        BufferAllocator allocator,
        Runnable retainReader,
        Runnable releaseReader)
        throws IOException {
      var sourceSchema = source.getSchema();
      if (!sourceSchema.equals(wireSchema)) bind(sourceSchema);
      var result = VectorSchemaRoot.create(outputSchema, allocator);
      try {
        for (int i = 0; i < positions.length; i++) {
          importVector(
              source.getVector(positions[i]),
              result.getVector(i),
              allocator,
              retainReader,
              releaseReader);
        }
        result.setRowCount(source.getRowCount());
        return result;
      } catch (Throwable failure) {
        result.close();
        throw failure;
      }
    }

    private void bind(flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema source)
        throws IOException {
      Schema actual = unshadeSchema(source);
      var fields = new ArrayList<Field>(positions.length);
      var selected = new java.util.HashSet<>(systemColumns);
      for (int i = 0; i < positions.length; i++) {
        Field expected = projection.getFields().get(i);
        selected.add(expected.getName());
        positions[i] = indexOf(actual, expected.getName());
        fields.add(readLayout(actual.getFields().get(positions[i]), expected));
      }
      for (Field field : actual.getFields()) {
        if (!selected.contains(field.getName())) {
          throw new IOException(
              "MaxCompute returned a field outside the requested projection: " + field.getName());
        }
      }
      outputSchema = new Schema(fields);
      wireSchema = source;
    }
  }

  static flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot exportBatch(
      VectorSchemaRoot source,
      flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema layout,
      flink.connector.odps.org.apache.arrow.memory.BufferAllocator allocator)
      throws IOException {
    var names = new ArrayList<String>();
    for (var field : layout.getFields()) names.add(field.getName());
    return new ExportPlan(layout, allocator, names, null, Set.of(), "").borrow(source);
  }

  /** Binds the SDK writer's destination ordinals once for its session. */
  static final class ExportPlan {
    private static final int OPERATION_COLUMN = -1;
    private static final int NULL_COLUMN = -2;

    private final flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema layout;
    private final flink.connector.odps.org.apache.arrow.memory.BufferAllocator allocator;
    private final List<Field> wireFields;
    private final int[] positions;
    private final int[] projectedPositions;
    private final int projectedFieldCount;
    private final boolean[] normalize;
    private final RowType logicalType;
    private final String defaultPartition;

    ExportPlan(
        flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema layout,
        flink.connector.odps.org.apache.arrow.memory.BufferAllocator allocator,
        List<String> logicalNames,
        RowType logicalType,
        Set<String> normalizedPartitions,
        String defaultPartition) {
      this(
          layout,
          allocator,
          logicalNames,
          logicalType,
          normalizedPartitions,
          defaultPartition,
          false,
          null);
    }

    static ExportPlan forWholeRow(
        flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot template, RowType type) {
      return forWholeRow(template, type, null);
    }

    static ExportPlan forWholeRow(
        flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot template, RowType type,
        int[] projectedColumns) {
      return new ExportPlan(
          template.getSchema(), template.getVector(0).getAllocator(), type.getFieldNames(), type,
          Set.of(), "", true, projectedColumns);
    }

    private ExportPlan(
        flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema layout,
        flink.connector.odps.org.apache.arrow.memory.BufferAllocator allocator,
        List<String> logicalNames,
        RowType logicalType,
        Set<String> normalizedPartitions,
        String defaultPartition,
        boolean missingColumnsAsNull,
        int[] projectedColumns) {
      this.layout = layout;
      this.allocator = allocator;
      this.defaultPartition = defaultPartition;
      this.logicalType = logicalType;
      try {
        wireFields = unshadeSchema(layout).getFields();
      } catch (IOException failure) {
        throw new java.io.UncheckedIOException("Reading the MaxCompute writer schema", failure);
      }
      positions = new int[wireFields.size()];
      projectedPositions = projectedColumns == null ? null : new int[wireFields.size()];
      projectedFieldCount = projectedColumns == null ? -1 : projectedColumns.length;
      normalize = new boolean[wireFields.size()];
      for (int i = 0; i < wireFields.size(); i++) {
        String name = wireFields.get(i).getName();
        if ("__operation".equals(name)) {
          positions[i] = OPERATION_COLUMN;
          continue;
        }
        int position = logicalNames.indexOf(name);
        if (position < 0 && !missingColumnsAsNull) {
          throw new IllegalArgumentException("MaxCompute writer requires input column " + name);
        }
        positions[i] = position < 0 ? NULL_COLUMN : position;
        if (projectedPositions != null) {
          int projected = Arrays.binarySearch(projectedColumns, position);
          projectedPositions[i] = projected < 0 ? NULL_COLUMN : projected;
        }
        normalize[i] = normalizedPartitions.contains(name);
      }
    }

    void writeSlices(
        VectorSchemaRoot source,
        int maxRows,
        BatchWriter<flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot> writer)
        throws IOException {
      forEachSlice(
          source,
          maxRows,
          slice -> {
            try (var output = borrow(slice)) {
              writer.write(output);
            }
          });
    }

    flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot borrow(VectorSchemaRoot source)
        throws IOException {
      var result =
          flink.connector.odps.org.apache.arrow.vector.VectorSchemaRoot.create(layout, allocator);
      // NativeCalc can name the physical vectors after SQL expressions. Both layouts bind by ordinal.
      int[] sourcePositions = source.getFieldVectors().size() == projectedFieldCount
          ? projectedPositions : positions;
      try {
        for (int i = 0; i < positions.length; i++) {
          var output = result.getVector(i);
          if (positions[i] == OPERATION_COLUMN) {
            writeOperations(source, output);
            continue;
          }
          int sourcePosition = sourcePositions[i];
          if (sourcePosition == NULL_COLUMN) {
            // Arrow initializes the validity and offset buffers to zero.
            output.setInitialCapacity(source.getRowCount());
            output.allocateNew();
            continue;
          }
          var vector = source.getVector(sourcePosition);
          var type = logicalType == null ? null : logicalType.getTypeAt(positions[i]);
          if (!normalize[i]
              || !writeNormalizedPartition(
                  vector, output, type, defaultPartition, source.getRowCount())) {
            exportVector(vector, output, wireFields.get(i), type, normalize[i], allocator);
          }
        }
        result.setRowCount(source.getRowCount());
        return result;
      } catch (Throwable failure) {
        result.close();
        throw failure;
      }
    }
  }

  private static void writeOperations(
      VectorSchemaRoot source, flink.connector.odps.org.apache.arrow.vector.FieldVector target) {
    var kinds = (TinyIntVector) source.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
    var operations = (flink.connector.odps.org.apache.arrow.vector.TinyIntVector) target;
    operations.allocateNew(source.getRowCount());
    for (int row = 0; row < source.getRowCount(); row++) {
      RowKind kind = kinds == null ? RowKind.INSERT : RowKind.fromByteValue(kinds.get(row));
      byte operation = (byte) (kind == RowKind.DELETE || kind == RowKind.UPDATE_BEFORE ? 'D' : 'U');
      operations.setSafe(row, operation);
    }
  }

  private static boolean writeNormalizedPartition(
      FieldVector source,
      flink.connector.odps.org.apache.arrow.vector.FieldVector target,
      LogicalType type,
      String defaultPartition,
      int rows) {
    var values = stringVector(source);
    if (values == null) return false;
    boolean needed = false;
    for (int row = 0; row < rows; row++) {
      if (values.getValueLength(row) == 0) {
        needed = true;
        break;
      }
    }
    if (!needed) return false;
    var normalized = (flink.connector.odps.org.apache.arrow.vector.VarCharVector) target;
    int limit = stringLength(type);
    byte[] missing = clipString(defaultPartition, limit).getBytes(StandardCharsets.UTF_8);
    int end = values.getEndOffset(rows - 1);
    var data = end == 0 ? null : values.getDataBuffer().nioBuffer(0, end);
    normalized.allocateNew();
    for (int row = 0; row < rows; row++) {
      int length = values.getValueLength(row);
      if (length == 0) {
        normalized.setSafe(row, missing);
        continue;
      }
      byte[] trimmed = length > limit ? clipValue(values, row, limit) : null;
      if (trimmed != null) normalized.setSafe(row, trimmed);
      else normalized.setSafe(row, data, values.getStartOffset(row), length);
    }
    return true;
  }

  private static byte[] clipValue(BaseVariableWidthVector values, int row, int limit) {
    String value = new String(stringBytes(values, row), StandardCharsets.UTF_8);
    String clipped = clipString(value, limit);
    return clipped == value ? null : clipped.getBytes(StandardCharsets.UTF_8);
  }

  static BaseVariableWidthVector stringVector(FieldVector vector) {
    FieldVector bytes = ByteStringTransport.bytes(vector);
    return bytes instanceof VarCharVector || ByteStringTransport.isString(bytes.getField())
        ? (BaseVariableWidthVector) bytes
        : null;
  }

  static byte[] stringBytes(BaseVariableWidthVector values, int row) {
    return values instanceof VarCharVector
        ? ((VarCharVector) values).get(row)
        : ((VarBinaryVector) values).get(row);
  }

  private static Schema unshadeSchema(
      flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema schema) throws IOException {
    try {
      return Schema.deserializeMessage(ByteBuffer.wrap(schema.serializeAsMessage()));
    } catch (RuntimeException failure) {
      throw new IOException("Reading the MaxCompute Arrow schema", failure);
    }
  }

  private static int indexOf(Schema schema, String name) throws IOException {
    var fields = schema.getFields();
    for (int i = 0; i < fields.size(); i++) {
      if (fields.get(i).getName().equals(name)) return i;
    }
    throw new IOException("MaxCompute Arrow field is missing: " + name);
  }

  private static Field readLayout(Field actual, Field expected) throws IOException {
    if (actual.getDictionary() != null) {
      throw new IOException("MaxCompute returned a dictionary vector for " + expected.getName());
    }
    if (actual.getType() instanceof ArrowType.Timestamp
        && TimestampAccessor.isComponentTimestamp(expected)) {
      return new Field(expected.getName(), actual.getFieldType(), actual.getChildren());
    }
    var logicalChildren =
        expected.getChildren().stream()
            .filter(field -> !hiddenChild(field))
            .collect(java.util.stream.Collectors.toList());
    if (!actual.getType().equals(expected.getType())
        || actual.getChildren().size() != logicalChildren.size()) {
      throw new IOException(
          "Incompatible MaxCompute Arrow field " + actual + "; expected " + expected);
    }
    var children = new ArrayList<Field>();
    for (int i = 0; i < actual.getChildren().size(); i++) {
      children.add(readLayout(actual.getChildren().get(i), logicalChildren.get(i)));
    }
    return new Field(expected.getName(), actual.getFieldType(), children);
  }

  private static void importVector(
      flink.connector.odps.org.apache.arrow.vector.FieldVector source,
      FieldVector target,
      BufferAllocator allocator,
      Runnable retainReader,
      Runnable releaseReader) {
    var buffers = new ArrayList<ArrowBuf>();
    try {
      for (var buffer : source.getFieldBuffers()) {
        if (buffer.capacity() == 0) {
          buffers.add(allocator.getEmpty());
          continue;
        }
        retainReader.run();
        try {
          buffer.getReferenceManager().retain();
        } catch (Throwable failure) {
          releaseReader.run();
          throw failure;
        }
        Runnable release =
            once(
                () -> {
                  try {
                    buffer.getReferenceManager().release();
                  } finally {
                    releaseReader.run();
                  }
                });
        ArrowBuf view;
        try {
          view =
              allocator.wrapForeignAllocation(
                  new ForeignAllocation(buffer.capacity(), buffer.memoryAddress()) {
                    @Override
                    protected void release0() {
                      release.run();
                    }
                  });
        } catch (Throwable failure) {
          release.run();
          throw failure;
        }
        buffers.add(view);
        view.writerIndex(buffer.writerIndex());
      }
      target.loadFieldBuffers(
          new ArrowFieldNode(source.getValueCount(), source.getNullCount()), buffers);
    } finally {
      buffers.forEach(ArrowBuf::close);
    }
    var children = source.getChildrenFromFields();
    for (int i = 0; i < children.size(); i++) {
      importVector(
          children.get(i),
          target.getChildrenFromFields().get(i),
          allocator,
          retainReader,
          releaseReader);
    }
  }

  private static void exportVector(
      FieldVector source,
      flink.connector.odps.org.apache.arrow.vector.FieldVector target,
      Field wireField,
      LogicalType logical,
      boolean dynamicPartition,
      flink.connector.odps.org.apache.arrow.memory.BufferAllocator allocator)
      throws IOException {
    if (NestedRepresentation.isElement(source.getField())) {
      source = ((StructVector) source).getChild("value");
    }
    source = ByteStringTransport.bytes(source);
    if (convertLeaf(source, target, wireField, logical)) return;
    var actual = source.getField();
    boolean compatible =
        actual.getType().equals(wireField.getType())
            || sameTimestampUnit(actual, wireField)
            || ByteStringTransport.isString(actual) && wireField.getType() instanceof ArrowType.Utf8
            || MapListRepresentation.isMapList(actual)
                && wireField.getType() instanceof ArrowType.Map;
    if (actual.getDictionary() != null || !compatible) {
      throw new IOException(
          "Incompatible MaxCompute Arrow field " + actual + "; expected " + wireField);
    }
    int nulls = source.getNullCount();
    if (dynamicPartition && source instanceof BaseIntVector && nulls != 0) {
      // The released Storage normalizer substitutes a string, then its integer writer rejects it.
      throw new IllegalArgumentException(
          "MaxCompute Storage cannot apply a string default to integer partition "
              + source.getName());
    }
    var buffers = new ArrayList<flink.connector.odps.org.apache.arrow.memory.ArrowBuf>();
    try {
      for (ArrowBuf buffer : source.getFieldBuffers()) {
        if (buffer.capacity() == 0) {
          buffers.add(allocator.getEmpty());
          continue;
        }
        buffer.getReferenceManager().retain();
        Runnable release = once(buffer.getReferenceManager()::release);
        flink.connector.odps.org.apache.arrow.memory.ArrowBuf view;
        try {
          view =
              allocator.wrapForeignAllocation(
                  new flink.connector.odps.org.apache.arrow.memory.ForeignAllocation(
                      buffer.capacity(), buffer.memoryAddress()) {
                    @Override
                    protected void release0() {
                      release.run();
                    }
                  });
        } catch (Throwable failure) {
          release.run();
          throw failure;
        }
        buffers.add(view);
        view.writerIndex(buffer.writerIndex());
      }
      target.loadFieldBuffers(
          new flink.connector.odps.org.apache.arrow.vector.ipc.message.ArrowFieldNode(
              source.getValueCount(), nulls),
          buffers);
    } finally {
      buffers.forEach(flink.connector.odps.org.apache.arrow.memory.ArrowBuf::close);
    }
    var children = source.getChildrenFromFields();
    var targets = target.getChildrenFromFields();
    int child = 0;
    for (FieldVector vector : children) {
      if (hiddenChild(vector.getField())) continue;
      if (child >= targets.size()) {
        throw new IOException("Too many children for MaxCompute Arrow field " + wireField);
      }
      exportVector(
          vector,
          targets.get(child),
          wireField.getChildren().get(child),
          logicalChild(logical, child),
          false,
          allocator);
      child++;
    }
    if (child != targets.size()) {
      throw new IOException("Missing children for MaxCompute Arrow field " + wireField);
    }
  }

  private static boolean hiddenChild(Field field) {
    return NestedRepresentation.isBinaryRowBytes(field)
        || "1".equals(field.getMetadata().get("streamfusion.nested-row-kind"));
  }

  private static LogicalType logicalChild(LogicalType parent, int child) {
    if (parent instanceof ArrayType) return ((ArrayType) parent).getElementType();
    if (parent instanceof MapType) {
      var map = (MapType) parent;
      return RowType.of(map.getKeyType(), map.getValueType());
    }
    if (parent instanceof RowType) return ((RowType) parent).getTypeAt(child);
    return null;
  }

  private static boolean sameTimestampUnit(Field left, Field right) {
    return left.getType() instanceof ArrowType.Timestamp
        && right.getType() instanceof ArrowType.Timestamp
        && ((ArrowType.Timestamp) left.getType()).getUnit()
            == ((ArrowType.Timestamp) right.getType()).getUnit();
  }

  private static boolean convertLeaf(
      FieldVector source,
      flink.connector.odps.org.apache.arrow.vector.FieldVector target,
      Field field,
      LogicalType logical) {
    var string = stringVector(source);
    if (string != null
        && target instanceof flink.connector.odps.org.apache.arrow.vector.VarCharVector) {
      return clipStrings(
          string, (flink.connector.odps.org.apache.arrow.vector.VarCharVector) target,
          stringLength(logical));
    }
    if (source instanceof FixedSizeBinaryVector
        && target instanceof flink.connector.odps.org.apache.arrow.vector.VarBinaryVector) {
      var values = (FixedSizeBinaryVector) source;
      var output = (flink.connector.odps.org.apache.arrow.vector.VarBinaryVector) target;
      output.allocateNew();
      for (int row = 0; row < source.getValueCount(); row++) {
        if (values.isNull(row)) output.setNull(row);
        else output.setSafe(row, values.get(row));
      }
      output.setValueCount(source.getValueCount());
      return true;
    }
    if (source instanceof DecimalVector
        && target instanceof flink.connector.odps.org.apache.arrow.vector.DecimalVector
        && !source.getField().getType().equals(field.getType())) {
      var values = (DecimalVector) source;
      var output = (flink.connector.odps.org.apache.arrow.vector.DecimalVector) target;
      output.allocateNew();
      for (int row = 0; row < source.getValueCount(); row++) {
        var value =
            values.isNull(row)
                ? null
                : DecimalWriter.fromBigDecimal(
                    values.getObject(row), output.getPrecision(), output.getScale());
        if (value == null) output.setNull(row);
        else output.setSafe(row, value);
      }
      output.setValueCount(source.getValueCount());
      return true;
    }
    if (!TimestampAccessor.isTimestamp(source) || sameTimestampUnit(source.getField(), field)) {
      return false;
    }
    if (!(field.getType() instanceof ArrowType.Timestamp)
        && !(target instanceof flink.connector.odps.org.apache.arrow.vector.DateMilliVector)) {
      return false;
    }
    return writeTimestamps(source, target, field);
  }

  private static int stringLength(LogicalType type) {
    if (type instanceof CharType) return ((CharType) type).getLength();
    if (type instanceof VarCharType) return ((VarCharType) type).getLength();
    return Integer.MAX_VALUE;
  }

  private static String clipString(String value, int limit) {
    if (value.length() <= limit || value.codePointCount(0, value.length()) <= limit) return value;
    return value.substring(0, value.offsetByCodePoints(0, limit));
  }

  private static boolean clipStrings(
      BaseVariableWidthVector values,
      flink.connector.odps.org.apache.arrow.vector.VarCharVector output,
      int limit) {
    if (limit == Integer.MAX_VALUE) return false;
    int count = values.getValueCount();
    byte[][] clipped = null;
    for (int row = 0; row < count; row++) {
      if (values.getValueLength(row) > limit) {
        byte[] trimmed = clipValue(values, row, limit);
        if (trimmed != null) {
          if (clipped == null) clipped = new byte[count][];
          clipped[row] = trimmed;
        }
      }
    }
    if (clipped == null) return false;
    var data = values.getDataBuffer().nioBuffer(0, values.getEndOffset(count - 1));
    output.allocateNew();
    for (int row = 0; row < count; row++) {
      if (values.isNull(row)) output.setNull(row);
      else if (clipped[row] != null) output.setSafe(row, clipped[row]);
      else output.setSafe(row, data, values.getStartOffset(row), values.getValueLength(row));
    }
    output.setValueCount(count);
    return true;
  }

  private static boolean writeTimestamps(
      FieldVector source,
      flink.connector.odps.org.apache.arrow.vector.FieldVector target,
      Field field) {
    var accessor = new TimestampAccessor(source);
    target.allocateNew();
    for (int row = 0; row < source.getValueCount(); row++) {
      if (source.isNull(row)) {
        target.setNull(row);
        continue;
      }
      var timestamp = accessor.getTimestamp(row);
      if (target instanceof flink.connector.odps.org.apache.arrow.vector.DateMilliVector) {
        ((flink.connector.odps.org.apache.arrow.vector.DateMilliVector) target)
            .setSafe(row, timestamp.getMillisecond());
      } else {
        var unit = ((ArrowType.Timestamp) field.getType()).getUnit();
        long value;
        switch (unit) {
          case SECOND:
            value = Math.floorDiv(timestamp.getMillisecond(), 1000L);
            break;
          case MILLISECOND:
            value = timestamp.getMillisecond();
            break;
          case MICROSECOND:
            value =
                TimestampConversion.toMicros(
                    timestamp.getMillisecond(), timestamp.getNanoOfMillisecond());
            break;
          case NANOSECOND:
            value = TimestampConversion.toNanos(timestamp);
            break;
          default:
            throw new IllegalArgumentException("Unsupported MaxCompute timestamp unit " + unit);
        }
        ((flink.connector.odps.org.apache.arrow.vector.TimeStampVector) target).setSafe(row, value);
      }
    }
    target.setValueCount(source.getValueCount());
    return true;
  }

  private static Runnable once(Runnable release) {
    var released = new AtomicBoolean();
    return () -> {
      if (released.compareAndSet(false, true)) release.run();
    };
  }
}
