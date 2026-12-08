package tech.streamfusion.odps;

import tech.streamfusion.maxcompute.MaxComputeCacheSerializerSnapshot;

/** Retains only the snapshot name stored by the previous MaxCompute file-cache serializer. */
final class OdpsCachedArrowWriter {
  private OdpsCachedArrowWriter() {}

  public static final class CacheSerializerSnapshot extends MaxComputeCacheSerializerSnapshot {
    public CacheSerializerSnapshot() {}
  }
}
