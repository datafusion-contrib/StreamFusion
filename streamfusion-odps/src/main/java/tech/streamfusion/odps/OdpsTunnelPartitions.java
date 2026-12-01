package tech.streamfusion.odps;

import flink.connector.odps.com.aliyun.odps.PartitionSpec;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import org.apache.arrow.vector.BaseVariableWidthVector;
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
    var groups = new LinkedHashMap<String, Integer>();
    var names = new ArrayList<String>();
    var destinations = new int[root.getRowCount()];
    boolean retained = false;
    try {
      if (destinations.length == 0) return;
      var columns = columns(root);
      for (int row = 0; row < destinations.length; row++) {
        String name = at(columns, row);
        destinations[row] =
            groups.computeIfAbsent(
                name,
                key -> {
                  names.add(key);
                  return names.size() - 1;
                });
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

  private BaseVariableWidthVector[] columns(VectorSchemaRoot root) {
    var columns = new BaseVariableWidthVector[ordinals.length];
    for (int i = 0; i < columns.length; i++) {
      columns[i] = OdpsArrowBuffers.stringVector(root.getVector(ordinals[i]));
    }
    return columns;
  }

  private String at(BaseVariableWidthVector[] columns, int row) {
    var spec = new StringBuilder(prefix);
    for (int i = 0; i < columns.length; i++) {
      if (i != 0) spec.append(',');
      var column = columns[i];
      spec.append(fields.get(i))
          .append("='")
          .append(
              column.isNull(row) || column.getValueLength(row) == 0
                  ? defaultPartition
                  : new String(OdpsArrowBuffers.stringBytes(column, row), StandardCharsets.UTF_8))
          .append('\'');
    }
    return spec.toString();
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
