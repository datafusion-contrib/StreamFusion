package tech.streamfusion.hudi;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hudi.common.table.marker.MarkerType;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.sink.append.AppendWriteFunctions;
import org.apache.hudi.table.HoodieTableSink;
import tech.streamfusion.operator.ArrowBatch;

/** Reuses the released append graph and coordinator, changing only its payload writer. */
public final class NativeHudiAppendSink {
  private NativeHudiAppendSink() {}

  public static void validate(HoodieTableSink table, RowType type) {
    var conf = table.getConf();
    var effective = HudiWriteAdmission.validateFormat(table, type);
    if (!OptionsResolver.isAppendMode(conf)
        || !java.util.Set.of("COPY_ON_WRITE", "MERGE_ON_READ")
            .contains(conf.get(FlinkOptions.TABLE_TYPE))
        || conf.get(FlinkOptions.COMPACTION_ASYNC_ENABLED)
            && "MERGE_ON_READ".equals(conf.get(FlinkOptions.TABLE_TYPE))
        || conf.get(FlinkOptions.CLUSTERING_ASYNC_ENABLED)
        || conf.get(FlinkOptions.METADATA_ENABLED)
        || conf.get(FlinkOptions.INDEX_TYPE).contains("BLOOM")
        || conf.toMap().getOrDefault("hoodie.index.type", "").contains("BLOOM")
        || !HudiRs.isLoaded()
        || OptionsResolver.getInsertPartitioner(conf).isPresent()
        || !"NONE".equalsIgnoreCase(AppendWriteFunctions.resolveBufferType(conf)))
      throw new IllegalArgumentException(
          "Only unbuffered Hudi append with metadata fields and standard Parquet output is"
              + " admitted");
    if (effective.getWriteVersion().versionCode() != 9
        || effective.getMarkersType() != MarkerType.DIRECT
        || effective.allowOperationMetadataField()
        || !effective.getWriteConcurrencyMode().name().equals("SINGLE_WRITER")) {
      throw new IllegalArgumentException("Hudi append requires standard version-9 write metadata");
    }
    var hadoop = org.apache.hudi.configuration.HadoopConfigurations.getHadoopConf(conf);
    if (org.apache.hudi.util.StreamerUtil.tableExists(conf.get(FlinkOptions.PATH), hadoop)) {
      var actual = org.apache.hudi.util.StreamerUtil.createMetaClient(conf);
      if (!actual.getTableConfig().populateMetaFields()
          || actual.getTableConfig().getTableVersion().versionCode() != 9
          || actual.getTableConfig().isCDCEnabled()
          || actual.getTableConfig().shouldDropPartitionColumns()
          || !actual.getTableType().name().equals(conf.get(FlinkOptions.TABLE_TYPE))
          || actual.getTableConfig().getBaseFileFormat()
              != org.apache.hudi.common.model.HoodieFileFormat.PARQUET)
        throw new IllegalArgumentException(
            "Existing Hudi target does not match native append admission");
    }
  }

  public static Plan plan(HoodieTableSink table, RowType type) {
    validate(table, type);
    return new Plan(
        (HoodieTableSink) table.copy(),
        HudiWriteAdmission.declaredType(table),
        HudiSinkGraph.Mode.APPEND);
  }

  public static Plan planBulk(HoodieTableSink table, RowType type) {
    var conf = table.getConf();
    var effective = HudiWriteAdmission.validateFormat(table, type);
    if (!OptionsResolver.isBulkInsertOperation(conf)
        || !HudiRs.isLoaded()
        || !java.util.Set.of("COPY_ON_WRITE", "MERGE_ON_READ")
            .contains(conf.get(FlinkOptions.TABLE_TYPE))
        || !"FLINK_STATE".equals(conf.get(FlinkOptions.INDEX_TYPE))
        || !FlinkOptions.isDefaultValueDefined(conf, FlinkOptions.PARTITION_PATH_FIELD)
        || conf.getOptional(FlinkOptions.WRITE_TASKS).orElse(-1) <= 0
        || conf.get(FlinkOptions.METADATA_ENABLED)
        || OptionsResolver.isManagedMemoryBufferEnabled(conf)) {
      throw new IllegalArgumentException(
          "Hudi bulk insert requires an unpartitioned FLINK_STATE table");
    }
    if (effective.getWriteVersion().versionCode() != 9
        || effective.getMarkersType() != MarkerType.DIRECT
        || !effective.populateMetaFields()
        || effective.allowOperationMetadataField()
        || !effective.getWriteConcurrencyMode().name().equals("SINGLE_WRITER")) {
      throw new IllegalArgumentException(
          "Hudi bulk insert requires standard version-9 write metadata");
    }
    for (var field : type.getFields()) HudiTypes.validate(field.getType(), false);
    var declared = HudiWriteAdmission.declaredType(table);
    var hadoop = org.apache.hudi.configuration.HadoopConfigurations.getHadoopConf(conf);
    if (org.apache.hudi.util.StreamerUtil.tableExists(conf.get(FlinkOptions.PATH), hadoop)) {
      var meta = org.apache.hudi.util.StreamerUtil.createMetaClient(conf);
      var stored = meta.getTableConfig();
      if (stored.getTableVersion().versionCode() != 9
          || !stored.populateMetaFields()
          || stored.isCDCEnabled()
          || stored.getPartialUpdateMode().isPresent()
          || stored.getPartitionFields().map(fields -> fields.length != 0).orElse(false)
          || !stored.getBaseFileFormat().name().equals("PARQUET")
          || !stored.getTableType().name().equals(conf.get(FlinkOptions.TABLE_TYPE))) {
        throw new IllegalArgumentException(
            "Existing Hudi table is incompatible with native bulk insert");
      }
      try {
        var physical =
            org.apache.hudi.util.HoodieSchemaConverter.convertToRowType(
                new org.apache.hudi.common.table.TableSchemaResolver(meta).getTableSchema(false));
        if (!physical.copy(true).equals(HudiWriteAdmission.canonicalType(declared).copy(true))) {
          throw new IllegalArgumentException("Hudi bulk insert requires the existing table schema");
        }
      } catch (Exception failure) {
        throw new IllegalArgumentException("Cannot verify the Hudi bulk insert target", failure);
      }
    }
    return new Plan((HoodieTableSink) table.copy(), declared, HudiSinkGraph.Mode.BULK);
  }

  public static final class Plan implements HudiSinkPlan {
    private final HoodieTableSink table;
    private final RowType declared;
    private final HudiSinkGraph.Mode mode;

    private Plan(HoodieTableSink table, RowType declared, HudiSinkGraph.Mode mode) {
      this.table = table;
      this.declared = declared;
      this.mode = mode;
    }

    public DataStreamSink<?> append(
        DataStream<ArrowBatch> input, DynamicTableSink.Context context) {
      return HudiSinkGraph.appendValidated(
          HudiWriteAdmission.constrainInput(input, declared), table, declared, context, mode);
    }
  }

  public static DataStreamSink<?> append(
      DataStream<ArrowBatch> input,
      HoodieTableSink table,
      RowType type,
      DynamicTableSink.Context context) {
    return plan(table, type).append(input, context);
  }
}
