package tech.streamfusion.maxcompute;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Base64;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshotSerializationUtil;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.Test;
import tech.streamfusion.operator.ArrowBatch;
import tech.streamfusion.operator.ArrowBatchSerializer;

class MaxComputeCacheSerializerSnapshotTest {
  // Flink's version-2 wrapper and the previous version-3, parameterless snapshot.
  private static final byte[] LEGACY_METADATA =
      Base64.getDecoder()
          .decode(
              "AAAAAgBEdGVjaC5zdHJlYW1mdXNpb24ub2Rwcy5PZHBzQ2FjaGVkQXJyb3dXcml0ZXIk"
                  + "Q2FjaGVTZXJpYWxpemVyU25hcHNob3QAAAAD");

  @Test
  void restoresPreviousSnapshotMetadataWithoutRestoringTheOldAdapter() throws Exception {
    TypeSerializerSnapshot<RowData> previous =
        TypeSerializerSnapshotSerializationUtil.readSerializerSnapshot(
            new DataInputDeserializer(LEGACY_METADATA), getClass().getClassLoader());
    var current = new MaxComputeCacheSerializerSnapshot();
    assertEquals(
        "tech.streamfusion.odps.OdpsCachedArrowWriter$CacheSerializerSnapshot",
        previous.getClass().getName());
    assertTrue(previous.resolveSchemaCompatibility(current.restoreSerializer()).isCompatibleAsIs());
    assertTrue(current.resolveSchemaCompatibility(previous.restoreSerializer()).isCompatibleAsIs());
    assertEquals(current.restoreSerializer(), previous.restoreSerializer());
    assertEquals(
        MaxComputeCacheSerializerSnapshot.class,
        previous.restoreSerializer().snapshotConfiguration().getClass());

    var encoded = new DataOutputSerializer(128);
    TypeSerializerSnapshotSerializationUtil.writeSerializerSnapshot(encoded, previous);
    assertArrayEquals(LEGACY_METADATA, encoded.getCopyOfBuffer());
  }

  @Test
  void newSnapshotsUseOnlyTheMaxComputeName() throws Exception {
    var snapshot = MaxComputeCachedArrowWriter.cacheSerializer().snapshotConfiguration();
    var encoded = new DataOutputSerializer(128);
    TypeSerializerSnapshotSerializationUtil.writeSerializerSnapshot(encoded, snapshot);
    TypeSerializerSnapshot<RowData> restored =
        TypeSerializerSnapshotSerializationUtil.readSerializerSnapshot(
            new DataInputDeserializer(encoded.getCopyOfBuffer()), getClass().getClassLoader());
    assertEquals(MaxComputeCacheSerializerSnapshot.class, restored.getClass());
    assertTrue(
        restored.resolveSchemaCompatibility(snapshot.restoreSerializer()).isCompatibleAsIs());
  }

  @Test
  void restoredLegacySerializerPreservesNonemptyCachePayloads() throws Exception {
    TypeSerializerSnapshot<RowData> previous =
        TypeSerializerSnapshotSerializationUtil.readSerializerSnapshot(
            new DataInputDeserializer(LEGACY_METADATA), getClass().getClassLoader());
    var payload = new DataOutputSerializer(512);
    try (var allocator = new RootAllocator(1 << 20)) {
      var values = new BigIntVector("id", allocator);
      values.allocateNew(3);
      values.setSafe(0, 12);
      values.setNull(1);
      values.setSafe(2, -7);
      var root = VectorSchemaRoot.of(values);
      root.setRowCount(3);
      new ArrowBatchSerializer(false).serialize(new ArrowBatch(root), payload);
    }

    var serializer = previous.restoreSerializer();
    RowData restored = serializer.deserialize(new DataInputDeserializer(payload.getCopyOfBuffer()));
    var written = new DataOutputSerializer(512);
    serializer.serialize(restored, written);
    ArrowBatch batch =
        new ArrowBatchSerializer(false)
            .deserialize(new DataInputDeserializer(written.getCopyOfBuffer()));
    try (var root = batch.root()) {
      assertEquals(3, root.getRowCount());
      var values = (BigIntVector) root.getVector(0);
      assertEquals(12L, values.getObject(0));
      assertNull(values.getObject(1));
      assertEquals(-7L, values.getObject(2));
    }
  }
}
