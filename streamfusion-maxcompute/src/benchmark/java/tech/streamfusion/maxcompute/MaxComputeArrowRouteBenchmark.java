package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sun.management.ThreadMXBean;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import tech.streamfusion.operator.NativeAllocator;

@EnabledIfSystemProperty(named = "maxcompute.benchmark.routing", matches = "true")
class MaxComputeArrowRouteBenchmark {
  private static final int DESTINATIONS = 4;
  private static final int ROWS_PER_DESTINATION = 1024;
  private static final int ROWS = DESTINATIONS * ROWS_PER_DESTINATION;
  private static final int BATCHES = 240;
  private static final String LOG_VALUE = "日志-data".repeat(23);

  @Test
  void measureGroupedDestinations() {
    assertEquals("release", Path.of(System.getProperty("java.library.path")).getFileName().toString());
    int[] destinations = new int[ROWS];
    byte[] value = "abcd-汉字".repeat(28).getBytes(StandardCharsets.UTF_8);
    try (var allocator = NativeAllocator.SHARED.newChildAllocator("odps-route-bench", 0, Long.MAX_VALUE);
        var batch = VectorSchemaRoot.of(
            new BigIntVector("id", allocator), new VarCharVector("payload", allocator))) {
      var ids = (BigIntVector) batch.getVector(0);
      var strings = (VarCharVector) batch.getVector(1);
      strings.setInitialCapacity(ROWS, value.length);
      batch.allocateNew();
      for (int row = 0; row < ROWS; row++) {
        ids.setSafe(row, row);
        if (row % 11 != 0) strings.setSafe(row, value);
        destinations[row] = row / ROWS_PER_DESTINATION;
      }
      batch.setRowCount(ROWS);
      verify(batch, destinations, MaxComputeArrowRoutes::gather, value.length);
      verify(batch, destinations, MaxComputeArrowRoutes::split, value.length);
      for (int trial = -3; trial < 7; trial++) {
        boolean gatherFirst = Math.floorMod(trial, 2) == 0;
        measure(trial, batch, destinations, gatherFirst);
        measure(trial, batch, destinations, !gatherFirst);
      }
    }
  }

  @Test
  void measureTunnelPartitionKeys() throws IOException {
    assertEquals("release", Path.of(System.getProperty("java.library.path")).getFileName().toString());
    var type = RowType.of(
        new LogicalType[] {new BigIntType(), new VarCharType()}, new String[] {"id", "ds"});
    var router = new MaxComputeTunnelPartitions(type, List.of("ds"), "", "missing");
    try (var allocator = NativeAllocator.SHARED.newChildAllocator(
            "odps-partition-route-bench", 0, Long.MAX_VALUE);
        var repeated = partitionInput(allocator, 4, true);
        var interleaved = partitionInput(allocator, 64, true);
        var numerous = partitionInput(allocator, 64, false)) {
      verifyPartitions(router, repeated, 4, true);
      verifyPartitions(router, interleaved, 64, true);
      verifyPartitions(router, numerous, 64, false);
      for (int trial = -3; trial < 7; trial++) {
        if (Math.floorMod(trial, 2) == 0) {
          measurePartitions(router, repeated, 4, true, trial);
          measurePartitions(router, interleaved, 64, true, trial);
          measurePartitions(router, numerous, 64, false, trial);
        } else {
          measurePartitions(router, numerous, 64, false, trial);
          measurePartitions(router, interleaved, 64, true, trial);
          measurePartitions(router, repeated, 4, true, trial);
        }
      }
    }
  }

  @Test
  void measureTunnelLogPayloadRouting() throws IOException {
    assertEquals("release", Path.of(System.getProperty("java.library.path")).getFileName().toString());
    var type = RowType.of(
        new LogicalType[] {
          new VarCharType(), new BigIntType(), new VarCharType(), new VarCharType(), new VarCharType()
        },
        new String[] {"ds", "id", "content", "hh", "mm"});
    var router = new MaxComputeTunnelPartitions(type, List.of("ds", "hh", "mm"), "", "missing");
    int[] projection = {1, 2};
    try (var allocator = NativeAllocator.SHARED.newChildAllocator(
            "odps-log-route-bench", 0, Long.MAX_VALUE)) {
      for (int partitions : List.of(4, 24)) {
        try (var input = logBatch(allocator, partitions)) {
          verifyLogRoute(router, input, partitions, projection);
          for (int trial = -3; trial < 7; trial++) {
            boolean projectFirst = Math.floorMod(trial, 2) == 0;
            measureLogRoute(router, input, partitions, projectFirst ? projection : null, trial);
            measureLogRoute(router, input, partitions, projectFirst ? null : projection, trial);
          }
        }
      }
    }
  }

  private static VectorSchemaRoot logBatch(BufferAllocator allocator, int partitions) {
    var ds = new VarCharVector("ds", allocator);
    var id = new BigIntVector("id", allocator);
    var content = new VarCharVector("content", allocator);
    var hh = new VarCharVector("hh", allocator);
    var mm = new VarCharVector("mm", allocator);
    var root = VectorSchemaRoot.of(ds, id, content, hh, mm);
    try {
      byte[] date = "20261129".getBytes(StandardCharsets.UTF_8);
      byte[] value = LOG_VALUE.getBytes(StandardCharsets.UTF_8);
      content.setInitialCapacity(ROWS, value.length);
      root.allocateNew();
      for (int row = 0; row < ROWS; row++) {
        int key = row % partitions;
        ds.setSafe(row, date);
        id.setSafe(row, row);
        if (row % 11 != 0) content.setSafe(row, value);
        hh.setSafe(row, logHour(key).getBytes(StandardCharsets.UTF_8));
        mm.setSafe(row, logMinute(key).getBytes(StandardCharsets.UTF_8));
      }
      root.setRowCount(ROWS);
      return root;
    } catch (Throwable failure) {
      root.close();
      throw failure;
    }
  }

  private static String logHour(int key) {
    return "0" + key / 4;
  }

  private static String logMinute(int key) {
    return key % 4 == 0 ? "00" : Integer.toString(15 * (key % 4));
  }

  private static void verifyLogRoute(
      MaxComputeTunnelPartitions router, VectorSchemaRoot input, int partitions, int[] projection)
      throws IOException {
    int[] destination = {0};
    router.group(input.slice(0, ROWS), projection, (key, part) -> {
      try (part) {
        int partition = destination[0]++;
        assertEquals("ds='20261129',hh='" + logHour(partition) + "',mm='"
            + logMinute(partition) + "'", key);
        assertEquals(List.of("id", "content"), part.getSchema().getFields().stream()
            .map(org.apache.arrow.vector.types.pojo.Field::getName)
            .collect(java.util.stream.Collectors.toList()));
        var values = (VarCharVector) part.getVector("content");
        var keys = (BigIntVector) part.getVector("id");
        assertEquals((ROWS - 1 - partition) / partitions + 1, part.getRowCount());
        for (int i = 0; i < part.getRowCount(); i++) {
          int row = partition + i * partitions;
          assertEquals(row, keys.get(i));
          assertEquals(
              row % 11 == 0 ? null : LOG_VALUE,
              values.isNull(i) ? null : values.getObject(i).toString());
        }
      }
    });
    assertEquals(partitions, destination[0]);
  }

  private static void measureLogRoute(
      MaxComputeTunnelPartitions router, VectorSchemaRoot source, int partitions, int[] projection, int trial)
      throws IOException {
    long[] count = {0};
    MaxComputeTunnelPartitions.Output output = (name, part) -> {
      try (part) {
        count[0] += part.getRowCount();
      }
    };
    var memory = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long thread = Thread.currentThread().getId();
    long before = memory.getThreadAllocatedBytes(thread);
    long start = System.nanoTime();
    for (int i = 0; i < BATCHES; i++) router.group(source.slice(0, ROWS), projection, output);
    long elapsed = System.nanoTime() - start;
    long allocated = memory.getThreadAllocatedBytes(thread) - before;
    assertEquals((long) ROWS * BATCHES, count[0]);
    if (trial >= 0) {
      System.out.printf(Locale.ROOT, "odps-log-route,%s,%d,%d,%d,%.3f,%d%n",
          projection == null ? "full" : "payload", partitions, trial, BATCHES, elapsed / 1e6,
          allocated);
    }
  }

  @Test
  void measureStoragePartitionDefaults() throws IOException {
    assertEquals("release", Path.of(System.getProperty("java.library.path")).getFileName().toString());
    var type = RowType.of(new LogicalType[] {new VarCharType(128)}, new String[] {"ds"});
    String supplied = "zone-0123456789".repeat(4);
    byte[] utf8 = supplied.getBytes(StandardCharsets.UTF_8);
    try (var sourceAllocator = NativeAllocator.SHARED.newChildAllocator(
            "odps-defaults-bench", 0, Long.MAX_VALUE);
        var sdkAllocator = new flink.connector.odps.org.apache.arrow.memory.RootAllocator();
        var batch = VectorSchemaRoot.of(new VarCharVector("ds", sourceAllocator))) {
      var values = (VarCharVector) batch.getVector(0);
      values.setInitialCapacity(ROWS, utf8.length);
      batch.allocateNew();
      for (int row = 0; row < ROWS; row++) {
        if (row % 17 == 0) values.setNull(row);
        else if (row % 29 == 0) values.setSafe(row, new byte[0]);
        else values.setSafe(row, utf8);
      }
      batch.setRowCount(ROWS);
      var wireSchema = flink.connector.odps.org.apache.arrow.vector.types.pojo.Schema.fromJSON(
          batch.getSchema().toJson());
      var export = new MaxComputeArrowBuffers.ExportPlan(wireSchema, sdkAllocator,
          type.getFieldNames(), type, Set.of("ds"), "missing");
      int bytes;
      try (var output = export.borrow(batch)) {
        var normalized = (flink.connector.odps.org.apache.arrow.vector.VarCharVector) output.getVector(0);
        for (int row = 0; row < ROWS; row++) {
          String expected = row % 17 == 0 || row % 29 == 0 ? "missing" : supplied;
          assertEquals(expected, normalized.getObject(row).toString());
        }
        bytes = normalized.getEndOffset(ROWS - 1);
      }
      var memory = (ThreadMXBean) ManagementFactory.getThreadMXBean();
      long thread = Thread.currentThread().getId();
      for (int trial = -3; trial < 7; trial++) {
        long checksum = 0;
        long before = memory.getThreadAllocatedBytes(thread);
        long start = System.nanoTime();
        for (int batchNumber = 0; batchNumber < BATCHES; batchNumber++) {
          try (var output = export.borrow(batch)) {
            var normalized = (flink.connector.odps.org.apache.arrow.vector.VarCharVector) output.getVector(0);
            checksum += normalized.getEndOffset(ROWS - 1);
          }
        }
        long elapsed = System.nanoTime() - start;
        long allocated = memory.getThreadAllocatedBytes(thread) - before;
        assertEquals((long) bytes * BATCHES, checksum);
        if (trial >= 0) System.out.printf(Locale.ROOT, "odps-defaults,%d,%d,%.3f,%d%n",
            trial, BATCHES, elapsed / 1e6, allocated);
      }
    }
  }

  private static VectorSchemaRoot partitionInput(
      BufferAllocator allocator, int keys, boolean interleaved) {
    var ids = new BigIntVector("id", allocator);
    var partitions = new VarCharVector("ds", allocator);
    var root = VectorSchemaRoot.of(ids, partitions);
    try {
      byte[][] values = new byte[keys][];
      for (int key = 0; key < keys; key++) {
        values[key] = ("k" + key + "-华北").getBytes(StandardCharsets.UTF_8);
      }
      root.allocateNew();
      for (int row = 0; row < ROWS; row++) {
        ids.setSafe(row, row);
        partitions.setSafe(row, values[interleaved ? row % keys : row / (ROWS / keys)]);
      }
      root.setRowCount(ROWS);
      return root;
    } catch (Throwable failure) {
      root.close();
      throw failure;
    }
  }

  private static void verifyPartitions(
      MaxComputeTunnelPartitions router, VectorSchemaRoot input, int keys, boolean interleaved)
      throws IOException {
    Map<String, Integer> routes = new HashMap<>();
    for (int key = 0; key < keys; key++) routes.put("ds='k" + key + "-华北'", key);
    int[] groups = {0};
    int rowsPerKey = ROWS / keys;
    router.group(input.slice(0, ROWS), (name, part) -> {
      try (part) {
        int key = routes.get(name);
        assertEquals(groups[0]++, key);
        assertEquals(rowsPerKey, part.getRowCount());
        var ids = (BigIntVector) part.getVector(0);
        for (int row = 0; row < rowsPerKey; row++) {
          assertEquals(interleaved ? key + row * keys : key * rowsPerKey + row, ids.get(row));
        }
      }
    });
    assertEquals(keys, groups[0]);
  }

  private static void measurePartitions(
      MaxComputeTunnelPartitions router, VectorSchemaRoot source, int keys, boolean interleaved, int trial)
      throws IOException {
    long[] checksum = {0};
    MaxComputeTunnelPartitions.Output output = (name, part) -> {
      try (part) {
        var ids = (BigIntVector) part.getVector(0);
        checksum[0] += ids.get(0) + ids.get(part.getRowCount() - 1);
      }
    };
    var memory = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long thread = Thread.currentThread().getId();
    long before = memory.getThreadAllocatedBytes(thread);
    long start = System.nanoTime();
    for (int i = 0; i < BATCHES; i++) router.group(source.slice(0, ROWS), output);
    long elapsed = System.nanoTime() - start;
    long allocated = memory.getThreadAllocatedBytes(thread) - before;
    assertEquals((ROWS - 1L) * keys * BATCHES, checksum[0]);
    if (trial >= 0) {
      System.out.printf(Locale.ROOT, "odps-partitions,%d,%s,%d,%d,%.3f,%d%n",
          keys, interleaved ? "interleaved" : "grouped", trial, BATCHES, elapsed / 1e6, allocated);
    }
  }

  private static void verify(
      VectorSchemaRoot batch, int[] destinations, Route route, int valueLength) {
    int[] groups = {0};
    route.split(batch, destinations, (destination, result) -> {
      try (result) {
        assertEquals(groups[0]++, destination);
        assertEquals(ROWS_PER_DESTINATION, result.getRowCount());
        var ids = (BigIntVector) result.getVector(0);
        var strings = (VarCharVector) result.getVector(1);
        for (int row = 0; row < ROWS_PER_DESTINATION; row++) {
          long id = (long) destination * ROWS_PER_DESTINATION + row;
          assertEquals(id, ids.get(row));
          assertEquals(id % 11 == 0 ? 0 : valueLength, strings.getValueLength(row));
        }
      }
    });
    assertEquals(DESTINATIONS, groups[0]);
  }

  private static void measure(
      int trial, VectorSchemaRoot batch, int[] destinations, boolean gather) {
    Route router = gather ? MaxComputeArrowRoutes::gather : MaxComputeArrowRoutes::split;
    long[] checksum = {0};
    MaxComputeArrowRoutes.Output output = (destination, part) -> {
      try (part) {
        var ids = (BigIntVector) part.getVector(0);
        checksum[0] += destination + ids.get(0) + ids.get(part.getRowCount() - 1);
      }
    };
    long start = System.nanoTime();
    for (int i = 0; i < BATCHES; i++) router.split(batch, destinations, output);
    long elapsed = System.nanoTime() - start;
    assertEquals((ROWS - 1L) * DESTINATIONS * BATCHES + 6L * BATCHES, checksum[0]);
    if (trial >= 0) {
      System.out.printf(
          Locale.ROOT, "odps-route,%s,%d,%d,%.3f%n",
          gather ? "gather" : "slice", trial, BATCHES, elapsed / 1e6);
    }
  }

  @FunctionalInterface
  private interface Route {
    void split(VectorSchemaRoot batch, int[] destinations, MaxComputeArrowRoutes.Output output);
  }
}
