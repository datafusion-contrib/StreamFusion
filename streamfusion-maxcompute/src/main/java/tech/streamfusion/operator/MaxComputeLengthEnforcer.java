package tech.streamfusion.operator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Map;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.BinaryType;
import org.apache.flink.table.types.logical.CharType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import tech.streamfusion.arrow.ByteStringTransport;
import tech.streamfusion.arrow.StringCacheColumns;
import tech.streamfusion.compat.FlinkStreamOperator;

/**
 * Applies Flink 1.18 sink TRIM_PAD semantics directly to bounded Arrow string and binary fields.
 */
public final class MaxComputeLengthEnforcer extends FlinkStreamOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private final int[] limits;
  private final boolean[] pad;
  private final boolean[] strings;

  public static boolean required(RowType type) {
    return type.getChildren().stream()
        .anyMatch(
            field ->
                field instanceof CharType
                    || field instanceof BinaryType
                    || field instanceof VarCharType
                        && ((VarCharType) field).getLength() < Integer.MAX_VALUE
                    || field instanceof VarBinaryType
                        && ((VarBinaryType) field).getLength() < Integer.MAX_VALUE);
  }

  public MaxComputeLengthEnforcer(RowType type) {
    limits = new int[type.getFieldCount()];
    pad = new boolean[limits.length];
    strings = new boolean[limits.length];
    for (int column = 0; column < limits.length; column++) {
      var field = type.getTypeAt(column);
      if (field instanceof CharType) {
        limits[column] = ((CharType) field).getLength();
        pad[column] = true;
        strings[column] = true;
      } else if (field instanceof BinaryType) {
        limits[column] = ((BinaryType) field).getLength();
        pad[column] = true;
      } else if (field instanceof VarCharType) {
        limits[column] = ((VarCharType) field).getLength();
        strings[column] = true;
      } else if (field instanceof VarBinaryType) {
        limits[column] = ((VarBinaryType) field).getLength();
      }
    }
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> element) {
    var batch = element.getValue();
    var input = batch.inspectRoot();
    int rows = nonNullPrefix(input);
    byte[][][] changed = new byte[limits.length][][];
    boolean hasChanges = adjust(input, rows, changed);
    if (rows == input.getRowCount() && !hasChanges) {
      output.collect(element);
      return;
    }
    boolean hasNull = rows != input.getRowCount();
    try (var owned = batch.root()) {
      if (rows != 0) forwardChanges(element, owned, rows, changed);
    }
    if (hasNull)
      throw new NullPointerException("NULL input during MaxCompute sink length enforcement");
  }

  private boolean constrained(int column) {
    return limits[column] > 0 && limits[column] < Integer.MAX_VALUE;
  }

  private int nonNullPrefix(VectorSchemaRoot input) {
    int rows = input.getRowCount();
    for (int column = 0; column < limits.length; column++) {
      if (!constrained(column)) continue;
      var vector = input.getVector(column);
      if (vector.getNullCount() == 0) continue;
      for (int row = 0; row < rows; row++) {
        if (vector.isNull(row)) {
          rows = row;
          break;
        }
      }
    }
    return rows;
  }

  private boolean adjust(VectorSchemaRoot input, int rows, byte[][][] changed) {
    boolean any = false;
    for (int column = 0; column < limits.length; column++) {
      if (!constrained(column)) continue;
      var bytes = ByteStringTransport.bytes(input.getVector(column));
      for (int row = 0; row < rows; row++) {
        int length =
            bytes instanceof BaseVariableWidthVector
                ? ((BaseVariableWidthVector) bytes).getValueLength(row)
                : ((FixedSizeBinaryVector) bytes).getByteWidth();
        if (!pad[column] && length <= limits[column]) continue;
        if (!strings[column] && length == limits[column]) continue;
        var normalized = normalize(payload(bytes, row), column);
        if (normalized != null) {
          if (changed[column] == null) changed[column] = new byte[rows][];
          changed[column][row] = normalized;
          any = true;
        }
      }
    }
    return any;
  }

  private byte[] normalize(byte[] data, int column) {
    int limit = limits[column];
    if (!strings[column]) return Arrays.copyOf(data, limit);
    var string = BinaryStringData.fromBytes(data);
    int chars = string.numChars();
    if (chars > limit) return string.substring(0, limit).toBytes();
    if (!pad[column] || chars == limit) return null;
    var padded = Arrays.copyOf(data, data.length + limit - chars);
    Arrays.fill(padded, data.length, padded.length, (byte) ' ');
    return padded;
  }

  private void forwardChanges(
      StreamRecord<ArrowBatch> element, VectorSchemaRoot input, int rows, byte[][][] changed) {
    var vectors = new ArrayList<FieldVector>(input.getFieldVectors().size());
    Map<FieldVector, byte[][]> caches = new IdentityHashMap<>();
    var cacheReaders = StringCacheColumns.readers(input, limits.length);
    if (cacheReaders != null) {
      for (int column = 0; column < limits.length; column++) {
        if (changed[column] != null && cacheReaders[column] != null) {
          caches.put(cacheReaders[column], changed[column]);
        }
      }
    }
    ArrowBatch result = null;
    try {
      for (int column = 0; column < input.getFieldVectors().size(); column++) {
        FieldVector source = input.getVector(column);
        var allocator = source.getAllocator();
        if (column < changed.length && changed[column] != null) {
          var bytes = ByteStringTransport.bytes(source);
          var field = resizedField(source.getName(), bytes.getField(), limits[column]);
          var target = field.createVector(allocator);
          vectors.add(target);
          target.allocateNew();
          for (int row = 0; row < rows; row++) {
            byte[] value = changed[column][row];
            if (value == null) value = payload(bytes, row);
            if (target instanceof BaseVariableWidthVector) {
              ((BaseVariableWidthVector) target).setSafe(row, value);
            } else {
              ((FixedSizeBinaryVector) target).setSafe(row, value);
            }
          }
          target.setValueCount(rows);
        } else if (caches.containsKey(source)) {
          FieldVector target = source.getField().createVector(allocator);
          vectors.add(target);
          target.allocateNew();
          byte[][] normalized = caches.get(source);
          for (int row = 0; row < rows; row++) {
            if (normalized[row] == null) target.copyFromSafe(row, row, source);
            else target.setNull(row);
          }
          target.setValueCount(rows);
        } else {
          var pair = source.getTransferPair(allocator);
          vectors.add((FieldVector) pair.getTo());
          if (rows == input.getRowCount()) pair.transfer();
          else pair.splitAndTransfer(0, rows);
        }
      }
      var layout =
          new Schema(
              vectors.stream()
                  .map(FieldVector::getField)
                  .collect(java.util.stream.Collectors.toList()),
              input.getSchema().getCustomMetadata());
      var root = new VectorSchemaRoot(layout, vectors, rows);
      result = element.getValue().filtered(root, index -> index < rows);
      output.collect(element.copy(result));
    } catch (RuntimeException | Error failure) {
      try {
        if (result == null) vectors.forEach(FieldVector::close);
        else result.closeUnclaimed();
      } catch (RuntimeException | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private static Field resizedField(String name, Field field, int length) {
    FieldType type = field.getFieldType();
    if (field.getType() instanceof ArrowType.FixedSizeBinary) {
      type =
          new FieldType(
              field.isNullable(), new ArrowType.FixedSizeBinary(length), null, field.getMetadata());
    }
    return new Field(name, type, field.getChildren());
  }

  private static byte[] payload(FieldVector vector, int row) {
    if (vector instanceof VarCharVector) return ((VarCharVector) vector).get(row);
    if (vector instanceof VarBinaryVector) return ((VarBinaryVector) vector).get(row);
    return ((FixedSizeBinaryVector) vector).get(row);
  }
}
