package tech.streamfusion.hudi;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.util.StreamerUtil;
import tech.streamfusion.arrow.ArrowFileBatch;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.NativeAllocator;

/** Exchanges batches grouped by Rust using the partition and index definitions from Java Hudi. */
final class HudiBucketRouter extends AbstractStreamOperator<ArrowBatch>
    implements OneInputStreamOperator<ArrowBatch, ArrowBatch> {
  private final Configuration configuration;
  private final RowType type;
  private final int writers;
  private final boolean bucketed;
  private transient String routing;
  private transient org.apache.arrow.vector.types.pojo.Schema schema;

  HudiBucketRouter(Configuration configuration, RowType type, int writers, boolean bucketed) {
    this.configuration = new Configuration(configuration);
    this.type = type;
    this.writers = writers;
    this.bucketed = bucketed;
  }

  @Override
  public void open() throws Exception {
    super.open();
    NativeAllocator.initializeFor(this);
    schema = HudiTypes.encoderSchema(type);
    var options =
        new HashMap<>(
            HudiRs.options(StreamerUtil.createMetaClient(configuration).getTableConfig()));
    options.put(
        "hoodie.table.recordkey.fields",
        String.join(",", OptionsResolver.getRecordKeys(configuration)));
    options.put(
        "hoodie.datasource.write.hive_style_partitioning",
        configuration.get(FlinkOptions.HIVE_STYLE_PARTITIONING).toString());
    options.put(
        "hoodie.datasource.write.partitionpath.urlencode",
        configuration.get(FlinkOptions.URL_ENCODE_PARTITIONING).toString());
    routing =
        new ObjectMapper()
            .writeValueAsString(
                Map.of(
                    "options",
                    options,
                    "indexKeys",
                    OptionsResolver.getIndexKeyFields(configuration),
                    "buckets",
                    bucketed ? configuration.get(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS) : 0,
                    "channels",
                    writers,
                    "inputChannel",
                    getRuntimeContext().getIndexOfThisSubtask(),
                    "append",
                    !bucketed,
                    "groupBytes",
                    bucketed
                        ? Math.min(
                            OptionsResolver.getWriteBufferSizeInBytes(configuration),
                            (long) (configuration.get(FlinkOptions.WRITE_BATCH_SIZE) * 1024 * 1024))
                        : Long.MAX_VALUE,
                    "deleteOperation",
                    "delete".equals(configuration.get(FlinkOptions.OPERATION))));
  }

  @Override
  public void processElement(StreamRecord<ArrowBatch> record) throws Exception {
    long route;
    try (var root = record.getValue().root();
        var payload = ArrowFileBatch.of(root)) {
      var fields = new ArrayList<>(schema.getFields());
      var vectors = payload.root().getFieldVectors();
      if (vectors.size() > fields.size()) fields.add(vectors.get(fields.size()).getField());
      route = HudiRs.route(routing, new VectorSchemaRoot(fields, vectors, root.getRowCount()));
    }
    try {
      for (var group = HudiRs.nextGroup(route); group != null; group = HudiRs.nextGroup(route)) {
        output.collect(record.replace(group));
      }
    } finally {
      HudiRs.closeWriteRoute(route);
    }
  }
}
