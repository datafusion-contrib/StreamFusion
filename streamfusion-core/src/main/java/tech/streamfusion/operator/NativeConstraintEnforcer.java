package tech.streamfusion.operator;

import java.util.BitSet;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import tech.streamfusion.compat.FlinkConstraintExceptions;
import tech.streamfusion.compat.FlinkStreamOperator;

/** Enforces top-level NOT NULL constraints on Arrow batches. */
public final class NativeConstraintEnforcer extends FlinkStreamOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private static final String NOT_NULL_ERROR =
      "Column '%s' is NOT NULL, however, a null value is being written into it. "
          + "You can set job configuration 'table.exec.sink.not-null-enforcer'='DROP' "
          + "to suppress this exception and drop such records silently.";

  private final String[] fieldNames;
  private final boolean drop;

  public NativeConstraintEnforcer(String[] fieldNames) {
    this(fieldNames, false);
  }

  public NativeConstraintEnforcer(String[] fieldNames, boolean drop) {
    this.fieldNames = fieldNames.clone();
    this.drop = drop;
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> element) {
    ArrowBatch batch = element.getValue();
    VectorSchemaRoot root = batch.inspectRoot();
    boolean hasNulls = false;
    for (int column = 0; column < fieldNames.length; column++) {
      if (fieldNames[column] != null && root.getVector(column).getNullCount() != 0) {
        hasNulls = true;
        break;
      }
    }
    if (hasNulls && drop) {
      dropNullRows(element);
      return;
    }
    if (hasNulls) {
      for (int row = 0; row < root.getRowCount(); row++) {
        for (int column = 0; column < fieldNames.length; column++) {
          if (fieldNames[column] != null && root.getVector(column).isNull(row)) {
            // Stock Flink forwards the valid prefix before the first failing record.
            try (VectorSchemaRoot owned = batch.root()) {
              if (row != 0) {
                ArrowBatch prefix = batch.prefix(owned, row);
                try {
                  output.collect(element.copy(prefix));
                } catch (RuntimeException | Error failure) {
                  prefix.closeUnclaimed();
                  throw failure;
                }
              }
            }
            throw FlinkConstraintExceptions.notNull(NOT_NULL_ERROR, fieldNames[column]);
          }
        }
      }
    }
    output.collect(element);
  }

  private void dropNullRows(StreamRecord<ArrowBatch> element) {
    ArrowBatch batch = element.getValue();
    try (var input = batch.root()) {
      int rows = input.getRowCount();
      var keep = new BitSet(rows);
      keep.set(0, rows);
      for (int column = 0; column < fieldNames.length; column++) {
        if (fieldNames[column] == null) continue;
        var values = input.getVector(column);
        if (values.getNullCount() == 0) continue;
        for (int row = keep.nextSetBit(0); row >= 0; row = keep.nextSetBit(row + 1)) {
          if (values.isNull(row)) keep.clear(row);
        }
      }
      if (keep.isEmpty()) return;
      var outputRoot =
          VectorSchemaRoot.create(input.getSchema(), input.getVector(0).getAllocator());
      ArrowBatch selected = null;
      try {
        for (int column = 0; column < input.getFieldVectors().size(); column++) {
          var from = input.getVector(column);
          var to = outputRoot.getVector(column);
          to.allocateNew();
          int target = 0;
          for (int row = keep.nextSetBit(0); row >= 0; row = keep.nextSetBit(row + 1)) {
            to.copyFromSafe(row, target++, from);
          }
        }
        outputRoot.setRowCount(keep.cardinality());
        selected = batch.filtered(outputRoot, keep::get);
        output.collect(element.copy(selected));
      } catch (RuntimeException | Error failure) {
        try {
          if (selected == null) outputRoot.close();
          else selected.closeUnclaimed();
        } catch (RuntimeException | Error cleanup) {
          failure.addSuppressed(cleanup);
        }
        throw failure;
      }
    }
  }
}
