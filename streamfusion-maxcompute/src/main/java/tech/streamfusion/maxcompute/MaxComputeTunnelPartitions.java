package tech.streamfusion.maxcompute;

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
import org.apache.arrow.memory.util.hash.MurmurHasher;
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
public final class MaxComputeTunnelPartitions implements Serializable {
  private static final long serialVersionUID = 1L;
  private static final int REPEATED_KEY_LIMIT = 8;
  private static final int MAX_CACHE_RUN_ROWS = 8;
  private static final int HASHED_KEY_LIMIT = 64;
  private static final int HASH_PROBE_LIMIT = 8;
  private static final MurmurHasher PARTITION_HASHER = new MurmurHasher();

  private final String prefix;
  private final String defaultPartition;
  private final List<String> fields;
  private final int[] ordinals;

  public MaxComputeTunnelPartitions(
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
    group(root, null, output);
  }

  void group(VectorSchemaRoot root, int[] payloadColumns, Output output) throws IOException {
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
        MaxComputeArrowRoutes.split(
            payloadColumns == null ? root : payloadView(root, payloadColumns),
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

  private static VectorSchemaRoot payloadView(VectorSchemaRoot root, int[] columns) {
    var vectors = new ArrayList<FieldVector>(columns.length);
    for (int column : columns) vectors.add(root.getVector(column));
    // This view borrows the source vectors until split returns. The split owns its outputs.
    return new VectorSchemaRoot(vectors);
  }

  private int routeRepeatedKeys(
      FieldVector[] columns, int[] destinations, HashMap<String, Integer> groups,
      ArrayList<String> names, int row) {
    var keyRows = new int[REPEATED_KEY_LIMIT];
    int keyCount = 1;
    while (row < destinations.length) {
      int destination = -1;
      for (int i = 0; i < keyCount; i++) {
        int previous = keyRows[i];
        if (samePartition(columns, previous, row)) {
          destination = destinations[previous];
          break;
        }
      }
      if (destination < 0) {
        if (keyCount == keyRows.length) {
          return routeHashedKeys(columns, destinations, groups, names, row, keyRows);
        }
        destination = destinationOf(groups, names, at(columns, row));
        keyRows[keyCount++] = row;
      }
      int end = partitionRunEnd(columns, row, destinations.length);
      Arrays.fill(destinations, row, end, destination);
      row = end;
    }
    return row;
  }

  private int routeHashedKeys(
      FieldVector[] columns, int[] destinations, HashMap<String, Integer> groups,
      ArrayList<String> names, int row, int[] knownRows) {
    // The lookup lives for this batch. Store positions plus one so zero marks a free slot.
    var keyRows = new int[HASHED_KEY_LIMIT * 2];
    int keyCount = 0;
    for (int known : knownRows) {
      int slot = keySlot(columns, known, keyRows);
      if (slot >= 0) {
        keyRows[slot] = known + 1;
        keyCount++;
      }
    }
    int uncachedRuns = 0;
    while (row < destinations.length && uncachedRuns < REPEATED_KEY_LIMIT) {
      int slot = keySlot(columns, row, keyRows);
      int previous = slot < 0 ? -1 : keyRows[slot] - 1;
      int destination;
      if (previous >= 0) {
        destination = destinations[previous];
        uncachedRuns = 0;
      } else {
        destination = destinationOf(groups, names, at(columns, row));
        if (slot >= 0 && keyCount < HASHED_KEY_LIMIT) {
          keyRows[slot] = row + 1;
          keyCount++;
          uncachedRuns = 0;
        } else {
          uncachedRuns++;
        }
      }
      int end = partitionRunEnd(columns, row, destinations.length);
      Arrays.fill(destinations, row, end, destination);
      row = end;
    }
    return row;
  }

  private static int keySlot(FieldVector[] columns, int row, int[] keyRows) {
    int hash = 1;
    for (var field : columns) {
      int valueHash = 0;
      if (field instanceof BaseVariableWidthVector) {
        var text = (BaseVariableWidthVector) field;
        int length = text.getValueLength(row);
        if (length != 0) {
          int start = text.getStartOffset(row);
          valueHash = PARTITION_HASHER.hashCode(text.getDataBuffer(), start, length);
        }
      } else if (field instanceof BaseIntVector && !field.isNull(row)) {
        valueHash = Long.hashCode(((BaseIntVector) field).getValueAsLong(row));
      }
      hash = 31 * hash + valueHash;
    }
    int mask = keyRows.length - 1;
    int slot = (hash ^ (hash >>> 16)) & mask;
    for (int probe = 0; probe < HASH_PROBE_LIMIT; probe++) {
      if (keyRows[slot] == 0 || samePartition(columns, row, keyRows[slot] - 1)) return slot;
      slot = (slot + 1) & mask;
    }
    return -1;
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
      var bytes = MaxComputeArrowBuffers.stringVector(field);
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
              : new String(MaxComputeArrowBuffers.stringBytes(text, row), StandardCharsets.UTF_8));
    }
  }

  public static final class Router extends FlinkStreamOperator<ArrowBatch>
      implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
    private final MaxComputeTunnelPartitions partitions;
    private final int parallelism;
    private final int maximum;

    public Router(MaxComputeTunnelPartitions partitions, int parallelism) {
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
