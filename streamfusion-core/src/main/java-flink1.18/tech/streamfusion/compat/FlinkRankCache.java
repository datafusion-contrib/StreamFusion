package tech.streamfusion.compat;

import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import org.apache.flink.shaded.guava31.com.google.common.cache.CacheBuilder;
import org.apache.flink.shaded.guava31.com.google.common.cache.RemovalCause;
import org.apache.flink.shaded.guava31.com.google.common.cache.RemovalNotification;
import org.apache.flink.table.data.binary.BinaryRowData;
import tech.streamfusion.operator.RankPartitionCache;

public final class FlinkRankCache {
  private FlinkRankCache() {}

  public static RankPartitionCache.Partitions create(
      int maximum, long ttlMillis, BiConsumer<Long, Boolean> onRemoval) {
    var cache = CacheBuilder.newBuilder()
        .maximumSize(maximum)
        .expireAfterWrite(ttlMillis, TimeUnit.MILLISECONDS)
        .removalListener((RemovalNotification<BinaryRowData, Long> event) ->
            onRemoval.accept(event.getValue(), event.getCause() == RemovalCause.SIZE))
        .build();
    return new RankPartitionCache.Partitions() {
      @Override
      public Long get(BinaryRowData key) { return cache.getIfPresent(key); }

      @Override
      public void put(BinaryRowData key, long token) { cache.put(key, token); }

      @Override
      public Collection<Long> liveTokens() { return cache.asMap().values(); }
    };
  }
}
