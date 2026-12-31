package tech.streamfusion.hudi;

import java.util.List;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.table.HoodieTableSource;
import org.apache.hudi.util.HoodieSchemaConverter;

/** Verified physical schemas and merge policies for the hudi-rs Arrow reader. */
final class HudiMorReadPlan {
  private HudiMorReadPlan() {}

  static String validateChangelog(
      HoodieTableSource source, org.apache.flink.table.types.logical.RowType output) {
    var conf = source.getConf();
    var table = source.getMetaClient().getTableConfig();
    if (!HudiRs.isLoaded()
        || !HudiRs.supportsArrowTypes(output)
        || table.getPartialUpdateMode().isPresent()
        || !java.util.Set.of("EVENT_TIME_ORDERING", "COMMIT_TIME_ORDERING")
            .contains(table.getRecordMergeMode().name())
        || !java.util.Set.of(
                FlinkOptions.REALTIME_PAYLOAD_COMBINE, FlinkOptions.REALTIME_SKIP_MERGE)
            .contains(conf.get(FlinkOptions.MERGE_TYPE))) {
      throw new IllegalArgumentException(
          "Hudi native changelogs require a native reader and full-row splits");
    }
    if (!conf.get(FlinkOptions.CDC_ENABLED)
        && !"avro"
            .equalsIgnoreCase(
                conf.getString(HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key(), ""))) {
      throw new IllegalArgumentException("Stored intermediate changelogs require Avro log blocks");
    }
    try {
      var schema = new TableSchemaResolver(source.getMetaClient()).getTableSchema();
      if (!conf.get(FlinkOptions.CDC_ENABLED)
          && !schema.getField(HoodieRecord.OPERATION_METADATA_FIELD).isPresent()) {
        throw new IllegalArgumentException("Hudi intermediate changelogs require stored row kinds");
      }
      var physical = HoodieSchemaConverter.convertToRowType(schema);
      NativeHudiSource.validateProjection(physical, output);
      if (!HudiRs.supportsArrowTypes(physical))
        throw new IllegalArgumentException(
            "Hudi native changelogs require a supported table schema");
      return schema.toString();
    } catch (Exception failure) {
      throw new IllegalArgumentException("Hudi changelog schema admission failed", failure);
    }
  }

  static String validate(
      HoodieTableSource source,
      org.apache.flink.table.types.logical.RowType output,
      List<HoodieSourceSplit> boundedSplits) {
    var conf = source.getConf();
    var table = source.getMetaClient().getTableConfig();
    if (table.getTableVersion().versionCode() != 9
        || !table.populateMetaFields()
        || table.getPartialUpdateMode().isPresent()
        || table.getOrderingFields().size() > 1
        || !java.util.Set.of("EVENT_TIME_ORDERING", "COMMIT_TIME_ORDERING")
            .contains(table.getRecordMergeMode().name())
        || !"payload_combine".equals(conf.get(FlinkOptions.MERGE_TYPE))
        || org.apache.hudi.util.StreamerUtil.getMaxCompactionMemoryInBytes(conf) <= 0)
      throw new IllegalArgumentException(
          "Only full-row version-9 MOR reads with metadata are admitted");
    if (!java.util.List.of(
            "org.apache.hudi.common.model.EventTimeAvroPayload",
            "org.apache.hudi.common.model.OverwriteWithLatestAvroPayload",
            "org.apache.hudi.common.model.DefaultHoodieRecordPayload")
        .contains(String.valueOf(table.getLegacyPayloadClass())))
      throw new IllegalArgumentException("Custom MOR payload behavior is not admitted");
    try {
      var schema = new TableSchemaResolver(source.getMetaClient()).getTableSchema();
      var physical =
          HoodieSchemaConverter.convertToRowType(HoodieSchemaUtils.removeMetadataFields(schema));
      if (schema.getField(HoodieRecord.OPERATION_METADATA_FIELD).isPresent())
        throw new IllegalArgumentException(
            "Stored MOR intermediate operations require the changelog reader");
      NativeHudiSource.validateProjection(physical, output);
      for (String ordering : table.getOrderingFields()) {
        int field = physical.getFieldNames().indexOf(ordering);
        if (field < 0
            || !java.util.Set.of(
                    org.apache.flink.table.types.logical.LogicalTypeRoot.BIGINT,
                    org.apache.flink.table.types.logical.LogicalTypeRoot.INTEGER)
                .contains(physical.getTypeAt(field).getTypeRoot()))
          throw new IllegalArgumentException("MOR ordering requires a verified integer field");
      }
      var meta = source.getMetaClient();
      var splits = boundedSplits == null ? source.buildHoodieSplits(meta, conf) : boundedSplits;
      var bases = new java.util.LinkedHashSet<String>();
      var logs = new java.util.LinkedHashSet<String>();
      for (var split : splits) {
        split.getBasePath().ifPresent(bases::add);
        split.getLogPaths().ifPresent(logs::addAll);
      }
      HudiRs.validateFiles(meta, physical, List.copyOf(bases), List.copyOf(logs), false, true);
      return schema.toString();
    } catch (Exception failure) {
      throw new IllegalArgumentException(
          "Hudi MOR admission failed: " + failure.getMessage(), failure);
    }
  }
}
