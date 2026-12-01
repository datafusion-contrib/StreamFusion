package tech.streamfusion.odps;

import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import org.apache.arrow.memory.util.ByteFunctionHelpers;
import org.apache.arrow.vector.BaseIntVector;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.compat.FlinkStreamOperator;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ColumnarRecordMetrics;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.NativeSourceRecord;

/** Groups Tunnel writes by their ODPS partition while retaining Arrow batches. */
public final class OdpsTunnelPartitions implements Serializable {
  private static final long serialVersionUID = 1L;
  private static final int REPEATED_KEY_LIMIT = 8;
  private static final int MAX_CACHE_RUN_ROWS = 8;

  private final String prefix;
  private final String defaultPartition;
  private final List<String> fields;
  private final int[] ordinals;

  public OdpsTunnelPartitions(
      RowType type, List<String> partitions, String configured, String defaultPartition) {
    prefix = configured == null || configured.isEmpty() ? "" : configured + ",";
    var fixed = prefix.isEmpty() ? Set.<String>of() : new PartitionSpec(configured).keys();
    fields =
        partitions.stream()
            .filter(name -> !fixed.contains(name))
            .collect(java.util.stream.Collectors.toList());
    ordinals = fields.stream().mapToInt(type.getFieldNames()::indexOf).toArray();
    this.defaultPartition = defaultPartition;
  }

  String partitionOfGroupedBatch(VectorSchemaRoot root) {
    return at(columns(root), 0);
  }

  @FunctionalInterface
  interface Output {
    void accept(String partition, VectorSchemaRoot owned) throws IOException;
  }

  void group(VectorSchemaRoot root, Output output) throws IOException {
    boolean retained = false;
    try {
      int rows = root.getRowCount();
      if (rows == 0) return;
      var columns = columns(root);
      String first = at(columns, 0);
      int row = partitionRunEnd(columns, 0, rows);
      if (row == rows) {
        retained = true;
        output.accept(first, root);
        return;
      }
      var groups = new HashMap<String, Integer>();
      groups.put(first, 0);
      var names = new ArrayList<String>();
      names.add(first);
      var destinations = new int[rows];
      if (row <= MAX_CACHE_RUN_ROWS) {
        row = routeRepeatedKeys(columns, destinations, groups, names, row);
      }
      while (row < rows) {
        int end = partitionRunEnd(columns, row, rows);
        Arrays.fill(destinations, row, end, destinationOf(groups, names, at(columns, row)));
        row = end;
      }
      if (names.size() == 1) {
        retained = true;
        output.accept(names.get(0), root);
      } else {
        OdpsArrowRoutes.split(
            root,
            destinations,
            (group, vectors) -> {
              try {
                output.accept(names.get(group), vectors);
              } catch (IOException failure) {
                throw new UncheckedIOException(failure);
              }
            });
      }
    } catch (UncheckedIOException failure) {
      throw failure.getCause();
    } finally {
      if (!retained) root.close();
    }
  }

  private int routeRepeatedKeys(
      FieldVector[] columns, int[] destinations, HashMap<String, Integer> groups,
      ArrayList<String> names, int row) {
    var keyRows = new int[REPEATED_KEY_LIMIT];
    int keyCount = 1;
    int missesAtCapacity = 0;
    while (row < destinations.length && missesAtCapacity < keyRows.length) {
      int end = partitionRunEnd(columns, row, destinations.length);
      int destination = -1;
      for (int i = 0; i < keyCount; i++) {
        int previous = keyRows[i];
        if (samePartition(columns, previous, row)) {
          destination = destinations[previous];
          missesAtCapacity = 0;
          break;
        }
      }
      if (destination < 0) {
        destination = destinationOf(groups, names, at(columns, row));
        if (keyCount < keyRows.length) keyRows[keyCount++] = row;
        else missesAtCapacity++;
      }
      Arrays.fill(destinations, row, end, destination);
      row = end;
    }
    return row;
  }

  private static int destinationOf(HashMap<String, Integer> groups, ArrayList<String> names, String key) {
    // The partition spec also merges raw keys that normalize to the same destination.
    return groups.computeIfAbsent(key, partition -> {
      names.add(partition);
      return names.size() - 1;
    });
  }

  private static int partitionRunEnd(FieldVector[] columns, int start, int rows) {
    int row = start + 1;
    while (row < rows && samePartition(columns, start, row)) row++;
    return row;
  }

  static boolean samePartition(FieldVector[] columns, int left, int right) {
    for (var field : columns) {
      if (field instanceof BaseVariableWidthVector) {
        var column = (BaseVariableWidthVector) field;
        // getValueLength returns zero for both null and empty strings, which route to the default.
        int length = column.getValueLength(left);
        if (length != column.getValueLength(right)) return false;
        if (length != 0) {
          var data = column.getDataBuffer();
          int leftStart = column.getStartOffset(left);
          int rightStart = column.getStartOffset(right);
          if (ByteFunctionHelpers.equal(
                  data, leftStart, leftStart + length, data, rightStart, rightStart + length)
              == 0) return false;
        }
      } else if (field instanceof BaseIntVector) {
        var column = (BaseIntVector) field;
        boolean missing = column.isNull(left);
        if (missing != column.isNull(right)
            || (!missing && column.getValueAsLong(left) != column.getValueAsLong(right))) {
          return false;
        }
      } else {
        return false;
      }
    }
    return true;
  }

  private FieldVector[] columns(VectorSchemaRoot root) {
    var columns = new FieldVector[ordinals.length];
    for (int i = 0; i < columns.length; i++) {
      var field = root.getVector(ordinals[i]);
      var bytes = OdpsArrowBuffers.stringVector(field);
      columns[i] = bytes == null ? field : bytes;
    }
    return columns;
  }

  private String at(FieldVector[] columns, int row) {
    var spec = new StringBuilder(prefix);
    for (int i = 0; i < columns.length; i++) {
      if (i != 0) spec.append(',');
      spec.append(fields.get(i)).append("='");
      appendValue(spec, columns[i], row, defaultPartition);
      spec.append('\'');
    }
    return spec.toString();
  }

  static void appendValue(StringBuilder spec, FieldVector column, int row, String defaultValue) {
    if (column instanceof BaseIntVector) {
      if (column.isNull(row)) spec.append(defaultValue);
      else spec.append(((BaseIntVector) column).getValueAsLong(row));
    } else {
      var text = (BaseVariableWidthVector) column;
      spec.append(
          text.getValueLength(row) == 0
              ? defaultValue
              : new String(OdpsArrowBuffers.stringBytes(text, row), StandardCharsets.UTF_8));
    }
  }

  public static final class Router extends FlinkStreamOperator<ArrowBatch>
      implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
    private final OdpsTunnelPartitions partitions;
    private final int parallelism;
    private final int maximum;

    public Router(OdpsTunnelPartitions partitions, int parallelism) {
      this.partitions = partitions;
      this.parallelism = parallelism;
      maximum = KeyGroupRangeAssignment.computeDefaultMaxParallelism(parallelism);
    }

    @Override
    public void open() throws Exception {
      super.open();
      NativeAllocator.initializeFor(this);
    }

    @Override
    public void processElement(StreamRecord<ArrowBatch> element) throws IOException {
      var root = element.getValue().root();
      ColumnarRecordMetrics.countIngested(getMetricGroup(), root.getRowCount());
      partitions.group(root, (key, vectors) -> forward(element, key, vectors));
    }

    private void forward(StreamRecord<ArrowBatch> input, String partition, VectorSchemaRoot root) {
      ArrowBatch batch = null;
      try {
        int destination =
            KeyGroupRangeAssignment.assignKeyToParallelOperator(partition, maximum, parallelism);
        batch = new ArrowBatch(root, destination);
        ColumnarRecordMetrics.forward(
            output, getMetricGroup(), input.copy(batch), root.getRowCount());
      } catch (RuntimeException | Error failure) {
        try {
          if (batch == null) root.close();
          else new NativeSourceRecord(batch, 0, Long.MIN_VALUE).discardUnclaimed();
        } catch (RuntimeException | Error cleanup) {
          failure.addSuppressed(cleanup);
        }
        throw failure;
      }
    }
  }
}
