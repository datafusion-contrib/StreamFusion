package tech.streamfusion.odps;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.VectorSchemaRoot;
import tech.streamfusion.Native;
import tech.streamfusion.operator.NativeAllocator;

/** Splits a retained Arrow batch by already-computed destinations, preserving per-route order. */
final class OdpsArrowRoutes {
  private OdpsArrowRoutes() {}

  @FunctionalInterface
  interface Output {
    void accept(int destination, VectorSchemaRoot owned);
  }

  static void split(VectorSchemaRoot root, int[] destinations, Output output) {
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
