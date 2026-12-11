package tech.streamfusion.arrow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.variant.BinaryVariantInternalBuilder;
import org.junit.jupiter.api.Test;

class ArrowVariantReadTest {
  @Test
  void distinguishesSqlNullFromJsonNullAndOwnsTheReadValue() throws Exception {
    var type =
        (RowType) DataTypes.ROW(DataTypes.FIELD("doc", DataTypes.VARIANT())).getLogicalType();
    var jsonNull = BinaryVariantInternalBuilder.parseJson("null", false);
    var object = BinaryVariantInternalBuilder.parseJson("{\"key\":0.0000000000000000001}", false);
    org.apache.flink.types.variant.Variant restored;
    try (var allocator = new RootAllocator();
        var root = VectorSchemaRoot.create(ArrowConversion.toArrowSchema(type), allocator)) {
      root.allocateNew();
      var variant = (StructVector) root.getVector(0);
      var value = variant.getChild("value", VarBinaryVector.class);
      var metadata = variant.getChild("metadata", VarBinaryVector.class);
      variant.setNull(0);
      variant.setIndexDefined(1);
      value.setSafe(1, jsonNull.getValue());
      metadata.setSafe(1, jsonNull.getMetadata());
      variant.setIndexDefined(2);
      value.setSafe(2, object.getValue());
      metadata.setSafe(2, object.getMetadata());
      root.setRowCount(3);

      var reader = ArrowConversion.createArrowReader(root, type);
      assertTrue(reader.read(0).isNullAt(0));
      var row = reader.read(1);
      assertFalse(row.isNullAt(0));
      assertTrue(row.getVariant(0).isNull());
      restored = reader.read(2).getVariant(0);
    }
    assertEquals(object, restored);
  }
}
