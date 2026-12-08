package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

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
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.FieldType;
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
import tech.streamfusion.operator.NativeAllocator;

class MaxComputeBucketRouterTest {
  @ParameterizedTest
  @ValueSource(ints = {24, 80})
  void tunnelRoutingKeepsOrderAndDefaultAliasesWithManyKeys(int distinct) throws Exception {
    var type = RowType.of(
        new LogicalType[] {new BigIntType(), new VarCharType()}, new String[] {"id", "ds"});
    var partitions = new MaxComputeTunnelPartitions(type, List.of("ds"), "", "missing");
    int defaultGroup = 12;
    try (var allocator = NativeAllocator.SHARED.newChildAllocator("odps-key-test", 0, Long.MAX_VALUE);
        var input = VectorSchemaRoot.of(new BigIntVector("id", allocator), new VarCharVector("ds", allocator))) {
      var ids = (BigIntVector) input.getVector(0);
      var keys = (VarCharVector) input.getVector(1);
      input.allocateNew();
      for (int row = 0; row < distinct + 3; row++) {
        ids.setSafe(row, row);
        if (row == defaultGroup) continue;
        String key = row == distinct + 1 ? "" : row == distinct + 2 ? "missing"
            : "k" + row % distinct;
        keys.setSafe(row, key.getBytes(StandardCharsets.UTF_8));
      }
      input.setRowCount(distinct + 3);
      int[] groups = {0};
      partitions.group(input.slice(0, input.getRowCount()), (name, part) -> {
        try (part) {
          int group = groups[0]++;
          assertEquals(group == defaultGroup ? "ds='missing'" : "ds='k" + group + "'", name);
          var routed = (BigIntVector) part.getVector(0);
          assertEquals(group == 0 ? 2 : group == defaultGroup ? 3 : 1, part.getRowCount());
          assertEquals(group, routed.get(0));
          if (group == 0) assertEquals(distinct, routed.get(1));
          if (group == defaultGroup) {
            assertEquals(distinct + 1L, routed.get(1));
            assertEquals(distinct + 2L, routed.get(2));
          }
        }
      });
      assertEquals(distinct, groups[0]);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void routedBatchesRemainReadableAfterTheirInputCloses(boolean grouped) {
    var output = new ArrayList<VectorSchemaRoot>();
    var targets = new ArrayList<Integer>();
    try (var allocator = NativeAllocator.SHARED.newChildAllocator("odps-route-test", 0, Long.MAX_VALUE)) {
      try {
        var ids = new BigIntVector("id", allocator);
        var values = ListVector.empty("values", allocator);
        var child =
            (BigIntVector) values.addOrGetVector(FieldType.nullable(new ArrowType.Int(64, true)))
                .getVector();
        long valuesAddress;
        try (var input = VectorSchemaRoot.of(ids, values)) {
          input.allocateNew();
          for (int row = 0; row < 4; row++) {
            ids.setSafe(row, row);
            if (row == 1) {
              values.setNull(row);
            } else {
              int start = values.startNewValue(row);
              child.setSafe(start, 10L + row);
              values.endValue(row, 1);
            }
          }
          input.setRowCount(4);
          valuesAddress = ids.getDataBufferAddress();
          MaxComputeArrowRoutes.split(
              input, grouped ? new int[] {5, 5, 9, 9} : new int[] {5, 9, 5, 9},
              (destination, slice) -> {
                targets.add(destination);
                output.add(slice);
              });
        }
        assertEquals(List.of(5, 9), targets);
        assertEquals(2, output.get(0).getRowCount());
        assertEquals(2, output.get(1).getRowCount());
        if (grouped) {
          assertEquals(valuesAddress, output.get(0).getVector(0).getDataBufferAddress());
          assertEquals(
              valuesAddress + 2 * Long.BYTES, output.get(1).getVector(0).getDataBufferAddress());
          assertEquals(List.of(2L, 3L), routedValues(output.get(1)));
          assertEquals(List.of(12L), output.get(1).getVector(1).getObject(0));
          assertNull(output.get(0).getVector(1).getObject(1));
        } else {
          assertEquals(List.of(0L, 2L), routedValues(output.get(0)));
          assertEquals(List.of(1L, 3L), routedValues(output.get(1)));
          assertEquals(List.of(12L), output.get(0).getVector(1).getObject(1));
          assertNull(output.get(1).getVector(1).getObject(0));
        }
      } finally {
        output.forEach(VectorSchemaRoot::close);
      }
    }
  }

  private static List<Long> routedValues(VectorSchemaRoot root) {
    var ids = (BigIntVector) root.getVector(0);
    return List.of(ids.get(0), ids.get(1));
  }

  @Test
  void matchesReleasedBucketRoutingForTypedDynamicPartitions() {
    var type = RowType.of(
        new LogicalType[] {new BigIntType(false), new BigIntType(), new VarCharType()},
        new String[] {"id", "ds", "region"});
    var columns = List.of(new Column("id", TypeInfoFactory.BIGINT));
    var keys = List.of("id");
    var partitions = List.of("ds", "region");
    var fixed = Map.of("region", "west");
    String defaults = "0";
    int buckets = 31;
    int writers = 7;
    var released =
        new PartitionBucketKeyExtractor(columns, keys, partitions, buckets, fixed, defaults, type);
    var router =
        new MaxComputeBucketRouter(type, columns, keys, partitions, fixed, defaults, buckets, writers, false);
    var assignment = new StaticHashAssignmentSource();
    Long[] values = {Long.MIN_VALUE, Long.MIN_VALUE, null, 0L, Long.MAX_VALUE, Long.MIN_VALUE};
    try (var allocator = new RootAllocator();
        var root = VectorSchemaRoot.of(new BigIntVector("id", allocator),
            new BigIntVector("ds", allocator), new VarCharVector("region", allocator))) {
      var ids = (BigIntVector) root.getVector(0);
      var dates = (BigIntVector) root.getVector(1);
      root.allocateNew();
      for (int row = 0; row < values.length; row++) {
        ids.setSafe(row, row);
        if (values[row] == null) dates.setNull(row);
        else dates.setSafe(row, values[row]);
      }
      root.setRowCount(values.length);
      var routing = router.destinations(root);
      for (int row = 0; row < values.length; row++) {
        var key = released.getKey(GenericRowData.of(
            (long) row, values[row], StringData.fromString(fixed.get("region"))));
        assertEquals(assignment.route(key, writers), routing.targets.get(routing.groups[row]));
      }
    }
  }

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
        new MaxComputeBucketRouter(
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
        new MaxComputeBucketRouter(
            type, columns, keys, partitions, fixed, defaultPartition, buckets, writers, false);
    var bucketOnly =
        new MaxComputeBucketRouter(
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
