package tech.streamfusion.odps;

import static org.junit.jupiter.api.Assertions.assertEquals;

import flink.connector.odps.com.aliyun.odps.Column;
import flink.connector.odps.com.aliyun.odps.type.TypeInfoFactory;
import java.nio.charset.StandardCharsets;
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
import org.junit.jupiter.api.Test;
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

  @Test
  void matchesReleasedPartitionAndBucketRoutingIncludingNullAndEmptyPartitions() throws Exception {
    RowType type =
        RowType.of(
            new LogicalType[] {new BigIntType(false), new VarCharType(), new VarCharType()},
            new String[] {"id", "ds", "region"});
    var columns = List.of(new Column("id", TypeInfoFactory.BIGINT));
    var keys = List.of("id");
    var partitions = List.of("ds", "region");
    var fixed = Map.of("ds", "20260919");
    String defaultPartition = "__HIVE_DEFAULT_PARTITION__";
    int buckets = 31;
    int writers = 7;
    var extractor =
        new PartitionBucketKeyExtractor(
            columns, keys, partitions, buckets, fixed, defaultPartition, type);
    var assignment = new StaticHashAssignmentSource();
    var normalize = new DefaultPartitionValueMapper(type, List.of("region"), defaultPartition);
    var router =
        new OdpsBucketRouter(
            type, columns, keys, partitions, fixed, defaultPartition, buckets, writers, false);
    var bucketOnly =
        new OdpsBucketRouter(
            type, columns, keys, partitions, fixed, defaultPartition, buckets, writers, true);

    long[] ids = {-7, 42, 42, 42, Long.MIN_VALUE, 0, Long.MAX_VALUE};
    String[] regions = {"华北", null, "", "us", "us", "", "eu"};
    try (var allocator = new RootAllocator();
        var root =
            VectorSchemaRoot.of(
                new BigIntVector("id", allocator),
                new VarCharVector("ds", allocator),
                new VarCharVector("region", allocator))) {
      for (int index = 0; index < ids.length; index++) {
        ((VarCharVector) root.getVector(1))
            .setSafe(index, fixed.get("ds").getBytes(StandardCharsets.UTF_8));
        ((BigIntVector) root.getVector(0)).setSafe(index, ids[index]);
        if (regions[index] != null) {
          ((VarCharVector) root.getVector(2))
              .setSafe(index, regions[index].getBytes(StandardCharsets.UTF_8));
        }
      }
      root.setRowCount(ids.length);
      var dynamicRouting = router.destinations(root);
      var bucketRouting = bucketOnly.destinations(root);
      for (int index = 0; index < ids.length; index++) {
        var row =
            GenericRowData.of(
                ids[index],
                StringData.fromString(fixed.get("ds")),
                StringData.fromString(regions[index]));
        var key = extractor.getKey(normalize.map(row));
        assertEquals(
            assignment.route(key, writers),
            dynamicRouting.targets.get(dynamicRouting.groups[index]));
        assertEquals(
            key.getBucketId() % writers, bucketRouting.targets.get(bucketRouting.groups[index]));
      }
    }
  }
}
