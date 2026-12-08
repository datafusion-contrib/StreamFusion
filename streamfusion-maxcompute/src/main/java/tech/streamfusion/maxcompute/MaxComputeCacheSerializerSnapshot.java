package tech.streamfusion.maxcompute;

import org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot;
import org.apache.flink.table.data.RowData;

/** Shared implementation for current snapshots and the legacy checkpoint class name. */
public class MaxComputeCacheSerializerSnapshot extends SimpleTypeSerializerSnapshot<RowData> {
  public MaxComputeCacheSerializerSnapshot() {
    super(MaxComputeCachedArrowWriter::cacheSerializer);
  }
}
