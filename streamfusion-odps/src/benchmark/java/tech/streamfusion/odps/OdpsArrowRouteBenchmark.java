package tech.streamfusion.odps;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Locale;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import tech.streamfusion.operator.NativeAllocator;

@EnabledIfSystemProperty(named = "odps.benchmark.routing", matches = "true")
class OdpsArrowRouteBenchmark {
  private static final int DESTINATIONS = 4;
  private static final int ROWS_PER_DESTINATION = 1024;
  private static final int ROWS = DESTINATIONS * ROWS_PER_DESTINATION;
  private static final int BATCHES = 240;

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
      verify(batch, destinations, OdpsArrowRoutes::gather, value.length);
      verify(batch, destinations, OdpsArrowRoutes::split, value.length);
      for (int trial = -3; trial < 7; trial++) {
        boolean gatherFirst = Math.floorMod(trial, 2) == 0;
        measure(trial, batch, destinations, gatherFirst);
        measure(trial, batch, destinations, !gatherFirst);
      }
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
    Route router = gather ? OdpsArrowRoutes::gather : OdpsArrowRoutes::split;
    long[] checksum = {0};
    OdpsArrowRoutes.Output output = (destination, part) -> {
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
    void split(VectorSchemaRoot batch, int[] destinations, OdpsArrowRoutes.Output output);
  }
}
