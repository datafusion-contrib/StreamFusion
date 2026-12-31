package tech.streamfusion.planner.stream;

import java.util.List;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalSink;
import org.apache.flink.table.planner.plan.nodes.physical.batch.BatchPhysicalTableSourceScan;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalTableSourceScan;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.runtime.connector.sink.SinkRuntimeProviderContext;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.table.HoodieTableSink;
import org.apache.hudi.table.HoodieTableSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.streamfusion.hudi.HudiSinkPlan;
import tech.streamfusion.hudi.NativeHudiAppendSink;
import tech.streamfusion.hudi.NativeHudiMorSink;
import tech.streamfusion.hudi.NativeHudiSource;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.planner.NativeConfig;
import tech.streamfusion.planner.NativePlannerExtension;
import tech.streamfusion.planner.common.StreamRule;

/** Optional Hudi admission leaves unsupported contracts with the released connector. */
public class HudiPlannerExtension implements NativePlannerExtension {
  private static final Logger LOG = LoggerFactory.getLogger(HudiPlannerExtension.class);

  @Override
  public org.apache.flink.table.connector.source.LookupTableSource planLookupSource(
      TableSourceTable table) {
    if (!NativeConfig.operatorEnabled("hudiSource")
        || !(table.tableSource() instanceof HoodieTableSource)
        || HudiSourceMatcher.unsupportedAbility(table) != null) return null;
    return tech.streamfusion.hudi.NativeHudiLookup.forTable(
        (HoodieTableSource) table.tableSource(),
        FlinkTypeFactory$.MODULE$.toLogicalRowType(table.getRowType()));
  }

  @Override
  public BatchSource planBatchSource(BatchPhysicalTableSourceScan scan, ReadableConfig config) {
    if (!NativeConfig.operatorEnabled("hudiSource")) return null;
    var table = scan.getTable().unwrap(TableSourceTable.class);
    if (table == null || !(table.tableSource() instanceof HoodieTableSource)) return null;
    var source = (HoodieTableSource) table.tableSource();
    if (source.getConf().get(FlinkOptions.READ_AS_STREAMING)) return null;
    if (HudiSourceMatcher.unsupportedAbility(table) != null) return null;
    try {
      var plan =
          NativeHudiSource.planSql(
              source, FlinkTypeFactory$.MODULE$.toLogicalRowType(scan.getRowType()));
      return new BatchSource() {
        @Override
        public boolean guaranteesUtf8Strings() {
          // The Parquet and file-group readers provide Arrow UTF-8 for Hudi string fields.
          return true;
        }

        @Override
        public Transformation<ArrowBatch> translate(
            PlannerBase planner, Transformation<RowData> input, RowType output, int batchRows) {
          return plan.readBatch(input, batchRows);
        }
      };
    } catch (IllegalArgumentException | LinkageError failure) {
      LOG.info("StreamFusion batch Hudi source fallback: {}", failure.getMessage());
      return null;
    }
  }

  @Override
  public BatchSink planBatchSink(BatchPhysicalSink sink, ReadableConfig config) {
    if (!NativeConfig.operatorEnabled("hudiSink")
        || !(sink.tableSink() instanceof HoodieTableSink)
        || SinkConstraintGate.fallbackReason(sink, true) != null) return null;
    var table = (HoodieTableSink) sink.tableSink();
    var inputType = FlinkTypeFactory$.MODULE$.toLogicalRowType(sink.getInput().getRowType());
    try {
      HudiSinkPlan plan;
      if (OptionsResolver.isBulkInsertOperation(table.getConf())) {
        plan = NativeHudiAppendSink.planBulk(table, inputType);
      } else if (OptionsResolver.isAppendMode(table.getConf())) {
        plan = NativeHudiAppendSink.plan(table, inputType);
      } else {
        plan = NativeHudiMorSink.plan(table, inputType);
      }
      return (planner, input, description) ->
          plan.append(
                  new DataStream<>(planner.getExecEnv(), input),
                  new SinkRuntimeProviderContext(true))
              .getTransformation();
    } catch (IllegalArgumentException | LinkageError failure) {
      LOG.info("StreamFusion batch Hudi sink fallback: {}", failure.getMessage());
      return null;
    }
  }

  @Override
  public void addSubstitutions(List<StreamRule<?>> substitutions) {
    substitutions.add(
        StreamRule.of(
                org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink.class,
                "hudiSink",
                HudiSinkMatcher::substitute)
            .matching(HudiSinkMatcher::appliesTo)
            .changelogSafe());
    substitutions.add(
        StreamRule.of(
                StreamPhysicalTableSourceScan.class, "hudiSource", HudiSourceMatcher::substitute)
            .matching(HudiSourceMatcher::appliesTo)
            .changelogSafe());
  }
}
