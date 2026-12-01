package tech.streamfusion.odps;

import static org.junit.jupiter.api.Assertions.assertEquals;

import flink.connector.odps.com.aliyun.odps.Column;
import flink.connector.odps.com.aliyun.odps.type.TypeInfoFactory;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.odps.sink.partition.DefaultPartitionValueMapper;
import org.apache.flink.odps.sink.shuffle.PartitionBucketKeyExtractor;
import org.apache.flink.odps.sink.shuffle.StaticHashAssignmentSource;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class OdpsBucketRouterTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void matchesReleasedBucketRoutingWithFixedPartitionColumns(boolean partitioned) throws Exception {
    RowType type =
        RowType.of(
            new LogicalType[] {new BigIntType(false), new VarCharType(), new VarCharType()},
            new String[] {"id", "ds", "region"});
    var columns = List.of(new Column("id", TypeInfoFactory.BIGINT));
    var keys = List.of("id");
    List<String> partitions = partitioned ? List.of("ds", "region") : List.of();
    Map<String, String> fixed = partitioned ? Map.of("ds", "20261201", "region", "华北") : Map.of();
    String defaultPartition = "__HIVE_DEFAULT_PARTITION__";
    int buckets = 257;
    int writers = 7;
    var extractor =
        new PartitionBucketKeyExtractor(
            columns, keys, partitions, buckets, fixed, defaultPartition, type);
    var assignment = new StaticHashAssignmentSource();
    var router =
        new OdpsBucketRouter(
            type, columns, keys, partitions, fixed, defaultPartition, buckets, writers, false);
    var ids = new long[] {
      Long.MIN_VALUE, -9_870_443L, -1, 0, 42, 1_004_035L, Long.MAX_VALUE
    };
    try (var allocator = new RootAllocator();
        var root = VectorSchemaRoot.of(new BigIntVector("id", allocator))) {
      var vector = (BigIntVector) root.getVector(0);
      for (int row = 0; row < ids.length; row++) {
        vector.setSafe(row, ids[row]);
      }
      root.setRowCount(ids.length);
      for (int batch = 0; batch < 2; batch++) {
        var routing = router.destinations(root);
        for (int row = 0; row < ids.length; row++) {
          var key = extractor.getKey(GenericRowData.of(
              ids[row], StringData.fromString(fixed.get("ds")), StringData.fromString(fixed.get("region"))));
          assertEquals(assignment.route(key, writers), routing.targets.get(routing.groups[row]));
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void matchesReleasedPartitionAndBucketRoutingIncludingNullAndEmptyPartitions(boolean fixedDate)
      throws Exception {
    RowType type =
        RowType.of(
            new LogicalType[] {new BigIntType(false), new VarCharType(), new VarCharType()},
            new String[] {"id", "ds", "region"});
    var columns = List.of(new Column("id", TypeInfoFactory.BIGINT));
    var keys = List.of("id");
    var partitions = List.of("ds", "region");
    Map<String, String> fixed = fixedDate ? Map.of("ds", "20260919") : Map.of();
    String defaultPartition = "__HIVE_DEFAULT_PARTITION__";
    int buckets = 31;
    int writers = 7;
    var extractor =
        new PartitionBucketKeyExtractor(
            columns, keys, partitions, buckets, fixed, defaultPartition, type);
    var assignment = new StaticHashAssignmentSource();
    var normalize = new DefaultPartitionValueMapper(
        type, fixedDate ? List.of("region") : partitions, defaultPartition);
    var router =
        new OdpsBucketRouter(
            type, columns, keys, partitions, fixed, defaultPartition, buckets, writers, false);
    var bucketOnly =
        new OdpsBucketRouter(
            type, columns, keys, partitions, fixed, defaultPartition, buckets, writers, true);

    long[] ids = {-7, -7, 42, 42, 42, Long.MIN_VALUE, 0, 0, 0, Long.MAX_VALUE};
    String[] dates = {
      "20260919", "20260919", "20260919", "20260919", "20260919",
      "20260920", "20260920", "20260919", "20260919", "20260920"
    };
    String[] regions = {"华北", "华北", null, "", "us", "us", "us", "us", "eu", ""};
    var cases = new ArrayList<Integer>();
    // Enter the alternating-key path, then return to a run of repeated keys.
    for (int row = 0; row < 40; row++) cases.add(row % 2 == 0 ? 4 : 8);
    for (int row = 0; row < 40; row++) cases.add(0);
    for (int index = 0; index < ids.length; index++) cases.add(index);
    try (var allocator = new RootAllocator();
        var root =
            VectorSchemaRoot.of(
                new BigIntVector("id", allocator),
                new VarCharVector("ds", allocator),
                new VarCharVector("region", allocator))) {
      for (int row = 0; row < cases.size(); row++) {
        int index = cases.get(row);
        ((VarCharVector) root.getVector(1))
            .setSafe(row, dates[index].getBytes(StandardCharsets.UTF_8));
        ((BigIntVector) root.getVector(0)).setSafe(row, ids[index]);
        if (regions[index] != null) {
          ((VarCharVector) root.getVector(2))
              .setSafe(row, regions[index].getBytes(StandardCharsets.UTF_8));
        }
      }
      root.setRowCount(cases.size());
      var dynamicRouting = router.destinations(root);
      var bucketRouting = bucketOnly.destinations(root);
      for (int position = 0; position < cases.size(); position++) {
        int index = cases.get(position);
        var row =
            GenericRowData.of(
                ids[index],
                StringData.fromString(dates[index]),
                StringData.fromString(regions[index]));
        var key = extractor.getKey(normalize.map(row));
        assertEquals(
            assignment.route(key, writers),
            dynamicRouting.targets.get(dynamicRouting.groups[position]));
        assertEquals(
            key.getBucketId() % writers, bucketRouting.targets.get(bucketRouting.groups[position]));
      }
    }
  }
}
