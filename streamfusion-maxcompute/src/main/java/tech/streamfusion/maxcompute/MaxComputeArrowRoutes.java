package tech.streamfusion.maxcompute;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.VectorSchemaRoot;
import tech.streamfusion.Native;
import tech.streamfusion.operator.NativeAllocator;

/** Splits a retained Arrow batch by already-computed destinations, preserving per-route order. */
final class MaxComputeArrowRoutes {
  private MaxComputeArrowRoutes() {}

  @FunctionalInterface
  interface Output {
    void accept(int destination, VectorSchemaRoot owned);
  }

  static void split(VectorSchemaRoot root, int[] destinations, Output output) {
    if (destinations.length == root.getRowCount() && grouped(destinations)) {
      int start = 0;
      while (start < destinations.length) {
        int destination = destinations[start];
        int end = start + 1;
        while (end < destinations.length && destinations[end] == destination) end++;
        output.accept(destination, root.slice(start, end - start));
        start = end;
      }
    } else {
      gather(root, destinations, output);
    }
  }

  private static boolean grouped(int[] destinations) {
    if (destinations.length == 0) return true;
    if (destinations[0] < 0) return false;
    // The routers assign group numbers in order of first occurrence.
    for (int row = 1; row < destinations.length; row++) {
      if (destinations[row] < destinations[row - 1]) return false;
    }
    return true;
  }

  static void gather(VectorSchemaRoot root, int[] destinations, Output output) {
    var allocator = NativeAllocator.SHARED;
    long route;
    try (var array = ArrowArray.allocateNew(allocator);
        var schema = ArrowSchema.allocateNew(allocator)) {
      Data.exportVectorSchemaRoot(allocator, root, NativeAllocator.DICTIONARIES, array, schema);
      try {
        route =
            Native.routeByAssignedBuckets(
                array.memoryAddress(), schema.memoryAddress(), destinations);
      } finally {
        if (array.snapshot().release != 0) array.release();
        if (schema.snapshot().release != 0) schema.release();
      }
    }
    try {
      while (true) {
        try (var array = ArrowArray.allocateNew(allocator);
            var schema = ArrowSchema.allocateNew(allocator)) {
          int destination =
              Native.nextBucketRoute(route, array.memoryAddress(), schema.memoryAddress());
          if (destination < 0) return;
          output.accept(
              destination,
              Data.importVectorSchemaRoot(allocator, array, schema, NativeAllocator.DICTIONARIES));
        }
      }
    } finally {
      Native.closeBucketRoute(route);
    }
  }
}
