package tech.streamfusion.planner.common;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexBuilder;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ContextResolvedTable;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.plan.abilities.sink.SinkAbilitySpec;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalSink;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SinkTableOptionsTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void statementOptionsReachNativeSinksWithoutMutatingTheCatalog(boolean alreadyMerged) {
    Map<String, String> declared =
        Map.of(
            "connector", "filesystem",
            "format", "parquet",
            "path", "file:///tmp/declared",
            "sink.parallelism", "1");
    Map<String, String> hints =
        Map.of("format", "orc", "path", "file:///tmp/hinted", "sink.parallelism", "5");
    Map<String, String> expected = new HashMap<>(declared);
    expected.putAll(hints);
    Map<String, String> catalogOptions = alreadyMerged ? expected : declared;
    Map<String, String> properties = new HashMap<>(catalogOptions);
    properties.put("schema.0.name", "id");
    properties.put("schema.0.data-type", "BIGINT");
    var resolved =
        new ResolvedCatalogTable(
            CatalogTable.fromProperties(properties),
            ResolvedSchema.physical(
                new String[] {"id"},
                new org.apache.flink.table.types.DataType[] {DataTypes.BIGINT()}));
    var types = new FlinkTypeFactory(getClass().getClassLoader(), RelDataTypeSystem.DEFAULT);
    var cluster = RelOptCluster.create(new VolcanoPlanner(), new RexBuilder(types));
    var input =
        LogicalValues.createEmpty(cluster, types.buildRelNodeRowType(RowType.of(new BigIntType())));
    var sink =
        new StreamPhysicalSink(
            cluster,
            cluster.traitSet(),
            input,
            List.of(RelHint.builder("OPTIONS").hintOptions(hints).build()),
            ContextResolvedTable.temporary(ObjectIdentifier.of("cat", "db", "out"), resolved),
            new UnusedSink(),
            null,
            new SinkAbilitySpec[0],
            false);

    Map<String, String> actual = SinkTableOptions.of(sink);
    assertEquals(expected, actual);
    actual.put("path", "file:///tmp/consumer-copy");
    assertEquals(catalogOptions, resolved.getOptions());
    assertEquals("file:///tmp/hinted", hints.get("path"));
  }

  private static final class UnusedSink implements DynamicTableSink {
    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requested) {
      return requested;
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
      throw new UnsupportedOperationException("This fixture only resolves physical plan options");
    }

    @Override
    public DynamicTableSink copy() {
      return new UnusedSink();
    }

    @Override
    public String asSummaryString() {
      return "option-fixture";
    }
  }
}
