package tech.streamfusion.hudi;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.operators.coordination.OperatorEventGateway;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;
import org.apache.hudi.client.HoodieFlinkWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.sink.bulk.BulkInsertWriteFunction;
import org.apache.hudi.sink.bulk.RowDataKeyGen;
import org.apache.hudi.sink.bulk.RowDataKeyGens;
import org.apache.hudi.sink.common.AbstractWriteOperator;
import org.apache.hudi.sink.event.Correspondent;
import org.apache.hudi.sink.event.WriteMetadataEvent;
import org.apache.hudi.util.FlinkTaskContextSupplier;
import org.apache.hudi.util.FlinkWriteClients;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.NativeAllocator;
import tech.streamfusion.operator.RowDataArrowConverter;
import tech.streamfusion.operator.TaskOffHeapMemory;

/** Uses Hudi's bounded bulk coordinator and streams one Arrow base-file handle at a time. */
final class HudiBulkInsertOperator extends AbstractWriteOperator<ArrowBatch> {
  HudiBulkInsertOperator(Configuration conf, RowType type) {
    super(new Function(conf, type));
  }

  @Override
  public void open() throws Exception {
    TaskOffHeapMemory.initialize(
        getContainingTask().getEnvironment().getTaskManagerInfo().getConfiguration());
    TaskOffHeapMemory.registerMetrics(getMetricGroup());
    super.open();
  }

  private static final class Function extends BulkInsertWriteFunction<ArrowBatch> {
    private final RowType type;
    private transient Correspondent requests;
    private transient OperatorEventGateway events;
    private transient HoodieFlinkWriteClient<?> client;
    private transient HudiRsStager stager;
    private transient HudiRs.Writer writer;
    private transient RowDataKeyGen keyGen;
    private transient Schema schema;
    private transient String instant;
    private transient String filePrefix;
    private transient List<WriteStatus> statuses;
    private int files;
    private int task;

    Function(Configuration conf, RowType type) {
      super(conf, type);
      this.type = type;
    }

    @Override
    public void setCorrespondent(Correspondent requests) {
      this.requests = requests;
    }

    @Override
    public void setOperatorEventGateway(OperatorEventGateway events) {
      this.events = events;
    }

    @Override
    public void open(Configuration parameters) {
      var context = new FlinkTaskContextSupplier(getRuntimeContext());
      task = context.getPartitionIdSupplier().get();
      client = FlinkWriteClients.createWriteClient(getConfig(), getRuntimeContext());
      schema = HudiTypes.encoderSchema(type);
      stager =
          new HudiRsStager(
              client, schema, client.getHoodieTable(false).getMetaClient(), context, false, false);
      filePrefix = UUID.randomUUID().toString();
      statuses = new ArrayList<>();
    }

    private void ensureInstant() {
      if (instant == null) {
        instant = requests.requestInstantTime(-1L);
        keyGen = RowDataKeyGens.instance(getConfig(), type, task, instant);
      }
    }

    @Override
    public void processElement(ArrowBatch input, Context context, Collector<RowData> ignored)
        throws IOException {
      try (var root = input.root()) {
        if (root.getRowCount() == 0) return;
        ensureInstant();
        if (writer != null && !writer.canWrite()) finishFile();
        if (writer == null) writer = stager.openCreate(instant, "", filePrefix + "-" + files++);
        var payload = new HudiAppendIOFactory.Batch(root, type);
        var kinds = (TinyIntVector) root.getVector(RowDataArrowConverter.ROW_KIND_COLUMN);
        try (var keys = new VarCharVector("_hoodie_record_key", NativeAllocator.SHARED)) {
          keys.allocateNew();
          for (int row = 0; row < root.getRowCount(); row++) {
            if (kinds != null
                && (kinds.isNull(row) || kinds.get(row) != RowKind.INSERT.toByteValue())) {
              throw new IOException("Hudi bulk insert requires INSERT rows");
            }
            payload.cursor.setRowId(row);
            keys.setSafe(row, keyGen.getRecordKey(payload.cursor).getBytes(StandardCharsets.UTF_8));
          }
          keys.setValueCount(root.getRowCount());
          var fields = new ArrayList<>(schema.getFields());
          fields.add(keys.getField());
          var vectors = new ArrayList<>(payload.data.getFieldVectors());
          vectors.add(keys);
          writer.write(new VectorSchemaRoot(fields, vectors, root.getRowCount()));
        }
      }
    }

    private void finishFile() throws IOException {
      var active = writer;
      writer = null;
      try (var owned = active) {
        statuses.add(HudiRsStager.status(owned.finish(HoodieWriteStat.class)));
      }
    }

    @Override
    public void endInput() {
      ensureInstant();
      try {
        if (writer != null) finishFile();
      } catch (IOException failure) {
        throw new UncheckedIOException(failure);
      }
      events.sendEventToCoordinator(
          WriteMetadataEvent.builder()
              .taskID(task)
              .instantTime(instant)
              .writeStatus(statuses)
              .lastBatch(true)
              .endInput(true)
              .build());
    }

    @Override
    public void close() {
      try {
        if (writer != null) writer.close();
      } finally {
        if (client != null) client.close();
      }
    }
  }
}
