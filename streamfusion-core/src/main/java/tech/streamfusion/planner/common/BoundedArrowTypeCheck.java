package tech.streamfusion.planner.common;

import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory$;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.ArrowConversion;

/** Probes retained Arrow buffer ownership and availability of the bounded native engine. */
public final class BoundedArrowTypeCheck {
  private BoundedArrowTypeCheck() {}

  public static boolean supported(RelDataType rowType) {
    return supported(
        ArrowConversion.toArrowInputSchema(
            FlinkTypeFactory$.MODULE$.toLogicalRowType(rowType), false));
  }

  public static boolean keysSupported(RelDataType rowType, int[] columns, int[] flags) {
    return keysSupported(rowType, columns, flags, new int[0]);
  }

  public static boolean keysSupported(
      RelDataType rowType, int[] columns, int[] flags, int[] byteStrings) {
    var schema =
        ArrowConversion.toArrowInputSchema(
            FlinkTypeFactory$.MODULE$.toLogicalRowType(rowType), false);
    if (byteStrings.length != 0)
      schema = tech.streamfusion.arrow.ByteStringTransport.inputSchema(schema, byteStrings);
    try (var allocator = new RootAllocator();
        var exported = ArrowSchema.allocateNew(allocator)) {
      Data.exportSchema(allocator, schema, null, exported);
      try {
        return Native.supportsBoundedSorterKeys(exported.memoryAddress(), columns, flags);
      } finally {
        exported.release();
      }
    }
  }

  public static boolean supported(Schema schema) {
    try (var allocator = new RootAllocator();
        var exported = ArrowSchema.allocateNew(allocator)) {
      Data.exportSchema(allocator, schema, null, exported);
      try {
        return Native.supportsBoundedSorterSchema(exported.memoryAddress());
      } finally {
        exported.release();
      }
    }
  }
}
