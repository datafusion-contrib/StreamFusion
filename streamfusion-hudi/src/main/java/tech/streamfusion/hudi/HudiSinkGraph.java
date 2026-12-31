package tech.streamfusion.hudi;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hudi.adapter.DataStreamSinkProviderAdapter;
import org.apache.hudi.sink.append.AppendWriteOperator;
import org.apache.hudi.sink.bucket.BucketStreamWriteOperator;
import org.apache.hudi.sink.bulk.BulkInsertWriteOperator;
import org.apache.hudi.sink.common.WriteOperatorFactory;
import org.apache.hudi.table.HoodieTableSink;
import tech.streamfusion.operator.ArrowBatch;

/** Version-pinned graph boundary; SQL admission is separate from this payload adaptation. */
final class HudiSinkGraph {
  enum Mode {
    APPEND(AppendWriteOperator.class),
    BULK(BulkInsertWriteOperator.class),
    BUCKET(BucketStreamWriteOperator.class);

    final Class<?> host;

    Mode(Class<?> host) {
      this.host = host;
    }
  }

  private HudiSinkGraph() {}

  @SuppressWarnings({"rawtypes", "unchecked"})
  static DataStreamSink<?> appendValidated(
      DataStream<ArrowBatch> input,
      HoodieTableSink table,
      RowType type,
      DynamicTableSink.Context context,
      Mode mode) {
    var copied = (HoodieTableSink) table.copy();
    var provider = (DataStreamSinkProviderAdapter) copied.getSinkRuntimeProvider(context);
    var roots = input.getExecutionEnvironment().getTransformations();
    int previous = roots.size();
    DataStream<RowData> host =
        new DataStream<>(
            input.getExecutionEnvironment(), (Transformation) input.getTransformation());
    var sink = provider.consumeDataStream(host);
    var created = new java.util.ArrayList<>(roots.subList(previous, roots.size()));
    var pending = new ArrayDeque<Transformation<?>>();
    var seen = Collections.newSetFromMap(new IdentityHashMap<Transformation<?>, Boolean>());
    pending.add(sink.getTransformation());
    int replaced = 0;
    while (!pending.isEmpty()) {
      var next = pending.removeFirst();
      if (!seen.add(next)) continue;
      pending.addAll(next.getInputs());
      if (!(next instanceof OneInputTransformation)) continue;
      var operator = (OneInputTransformation<?, ?>) next;
      var factory = operator.getOperatorFactory();
      if (!(factory instanceof SimpleOperatorFactory)
          || ((SimpleOperatorFactory<?>) factory).getOperator().getClass() != mode.host) continue;
      if (mode == Mode.BUCKET && operator.getStateKeySelector() != null)
        throw new IllegalArgumentException("MOR Arrow admission requires unkeyed bucket writers");
      try {
        var replacement = OneInputTransformation.class.getDeclaredField("operatorFactory");
        replacement.setAccessible(true);
        var conf = copied.getConf();
        replacement.set(
            operator,
            mode == Mode.BULK
                ? WriteOperatorFactory.instance(conf, new HudiBulkInsertOperator(conf, type))
                : WriteOperatorFactory.instance(
                    conf, new HudiBatchSinkOperator(conf, type, mode == Mode.BUCKET)));
        var edge = OneInputTransformation.class.getDeclaredField("input");
        edge.setAccessible(true);
        int writers = operator.getParallelism();
        var routed =
            input.transform(
                "hudi-batch-routing",
                tech.streamfusion.operator.ArrowBatchTypeInformation.INSTANCE,
                new HudiBucketRouter(copied.getConf(), type, writers, mode == Mode.BUCKET));
        edge.set(
            operator,
            routed
                .partitionCustom(
                    (Integer channel, int channels) -> {
                      if (channel < 0 || channel >= channels)
                        throw new IllegalArgumentException(
                            "Invalid Hudi writer channel " + channel);
                      return channel;
                    },
                    ArrowBatch::keyGroup)
                .getTransformation());
      } catch (ReflectiveOperationException failure) {
        throw new IllegalArgumentException("Unsupported released Hudi writer topology", failure);
      }
      replaced++;
    }
    if (replaced != 1)
      throw new IllegalArgumentException("Expected one Hudi writer, found " + replaced);
    seen.clear();
    pending.add(sink.getTransformation());
    while (!pending.isEmpty()) {
      var next = pending.removeFirst();
      if (seen.add(next)) pending.addAll(next.getInputs());
    }
    // Flink also translates registered roots without a sink. Remove only our bypassed row stages.
    roots.removeIf(root -> created.contains(root) && !seen.contains(root));
    return sink;
  }
}
